//! Give the range planner a bounded, ordered selection from one immutable pack.
//! Keep only index data between reads and expand one structural frame at a time.

use super::*;
use crate::tier::{CachedObjectRange, Payloads};
use std::ops::Range;
use std::time::Instant;

type Visitor<'a> = dyn FnMut(&IndexedFrameAppend, Option<IndexedIngestFrame>, bool, Vec<u32>) -> TelemetryResult<()>
    + 'a;

struct Selected {
    append: IndexedFrameAppend,
    cold: DecodedTierIngestFrame,
    last: bool,
    ordinals: Vec<u32>,
}

impl Selected {
    fn charge(&self, payload_bytes: usize) -> usize {
        // Allow for a provider response, cache-boundary copies and fragments
        // spanning responses. Shared template tables belong to the index reader.
        payload_bytes
            .saturating_mul(4)
            .saturating_add(self.cold.index.cache_bytes())
            .saturating_add(self.cold.payload_checksum.capacity())
            .saturating_add(self.append.tenant.len())
            .saturating_add(4 * size_of::<usize>()) // two Arc headers
            .saturating_add(self.ordinals.capacity().saturating_mul(size_of::<u32>()))
    }

    fn deliver(self, bytes: Bytes, visit: &mut Visitor<'_>) -> TelemetryResult<()> {
        if blake3::hash(&bytes).to_hex().as_str() != self.cold.payload_checksum {
            return Err(TelemetryError::CorruptTier(
                "tiered frame payload checksum failed".into(),
            ));
        }
        let frame = self.cold.with_payload(bytes);
        visit(&self.append, Some(frame), self.last, self.ordinals)
    }
}

struct Window {
    frames: Vec<Selected>,
    ranges: Vec<Range<u64>>,
    slots: usize,
    budget: usize,
    used: usize,
    deadline: Option<Instant>,
}

impl Window {
    fn new(cache: &SsdObjectCache, work: NativeQueryWorkLimits) -> Self {
        let admission = ReadAdmission::current();
        let room = work
            .max_encoded_block_bytes
            .min(work.max_control_object_bytes)
            .min(usize::try_from(cache.max_read_bytes()).unwrap_or(usize::MAX))
            .min(
                admission
                    .as_ref()
                    .map_or(usize::MAX, |a| a.reserved_bytes()),
            );
        // Use at most a quarter of the fragment for all descriptor capacities.
        // Limit lookahead even for readers with a very large reservation.
        const SLOT: usize =
            size_of::<Selected>() + size_of::<Range<u64>>() + size_of::<CachedObjectRange>();
        Self {
            frames: Vec::new(),
            ranges: Vec::new(),
            slots: (room / 4 / SLOT).min(512),
            budget: (room / 2).min(8 << 20),
            used: 0,
            deadline: admission.as_ref().map(|a| a.deadline()),
        }
    }

    fn flush(
        &mut self,
        payloads: &mut Payloads<'_, SharedTelemetryObjectStore>,
        visit: &mut Visitor<'_>,
    ) -> TelemetryResult<()> {
        for (i, frame) in self.frames.drain(..).enumerate() {
            if self
                .deadline
                .is_some_and(|deadline| Instant::now() >= deadline)
            {
                return Err(TelemetryError::QueryWorkerUnavailable(
                    "cold log read deadline exceeded".into(),
                ));
            }
            let bytes = payloads.take(&self.ranges, i)?;
            frame.deliver(bytes, visit)?;
        }
        self.ranges.clear();
        self.used = 0;
        Ok(())
    }

    fn push(
        &mut self,
        frame: Selected,
        range: Range<u64>,
        payloads: &mut Payloads<'_, SharedTelemetryObjectStore>,
        visit: &mut Visitor<'_>,
    ) -> TelemetryResult<()> {
        let charge = frame.charge((range.end - range.start) as usize);
        if self.frames.len() == self.slots || charge > self.budget - self.used {
            self.flush(payloads, visit)?;
        }
        if self.slots < 2 || charge > self.budget {
            return frame.deliver(payloads.single(range)?, visit);
        }
        if self.frames.len() == self.frames.capacity() {
            let reserve = self.frames.len().max(4).min(self.slots - self.frames.len());
            self.frames
                .try_reserve_exact(reserve)
                .map_err(|_| TelemetryError::RecordTooLarge)?;
            self.ranges
                .try_reserve_exact(reserve)
                .map_err(|_| TelemetryError::RecordTooLarge)?;
        }
        self.frames.push(frame);
        self.ranges.push(range);
        self.used += charge;
        Ok(())
    }
}

pub(in crate::stripe) fn visit_cold_frames(
    tier: &TelemetryObjectTier<SharedTelemetryObjectStore>,
    control_cache: &SsdObjectCache,
    payload_cache: &SsdObjectCache,
    query: &LogQuery,
    work: NativeQueryWorkLimits,
    mut visit: impl FnMut(&IndexedFrameAppend, Option<IndexedIngestFrame>, bool) -> TelemetryResult<()>,
) -> TelemetryResult<()> {
    read(
        tier,
        control_cache,
        payload_cache,
        query,
        work,
        false,
        &mut |append, frame, last, _| visit(append, frame, last),
    )
}

pub(in crate::stripe) fn visit_indexed_cold_frames(
    tier: &TelemetryObjectTier<SharedTelemetryObjectStore>,
    control_cache: &SsdObjectCache,
    payload_cache: &SsdObjectCache,
    query: &LogQuery,
    work: NativeQueryWorkLimits,
    mut visit: impl FnMut(&IndexedFrameAppend, IndexedIngestFrame, Vec<u32>) -> TelemetryResult<()>,
) -> TelemetryResult<()> {
    read(
        tier,
        control_cache,
        payload_cache,
        query,
        work,
        true,
        &mut |append, frame, _, ordinals| match frame {
            Some(frame) => visit(append, frame, ordinals),
            None => Ok(()),
        },
    )
}

fn read(
    tier: &TelemetryObjectTier<SharedTelemetryObjectStore>,
    control_cache: &SsdObjectCache,
    payload_cache: &SsdObjectCache,
    query: &LogQuery,
    work: NativeQueryWorkLimits,
    indexed: bool,
    visit: &mut Visitor<'_>,
) -> TelemetryResult<()> {
    let range = TierQueryRange {
        first_offset: query.start_offset.map(LogicalOffset::get),
        last_offset: query.end_offset.map(LogicalOffset::get),
        min_timestamp_unix_nanos: query.start_timestamp_unix_nanos,
        max_timestamp_unix_nanos: query.end_timestamp_unix_nanos,
        signal_identity: None,
    };
    // A leased scan pins offsets to its published watermark even when the
    // caller asked for the full partition. Keep its existing chunk reuse.
    let pages = &tier.root().pages;
    let full = !indexed
        && range
            .first_offset
            .is_none_or(|start| pages.first().is_some_and(|page| start <= page.first_offset))
        && range
            .last_offset
            .is_none_or(|end| pages.last().is_some_and(|page| end > page.last_offset))
        && range.min_timestamp_unix_nanos.is_none()
        && range.max_timestamp_unix_nanos.is_none()
        && query.limit.is_none()
        && query.after.is_none()
        && query
            .exact_fields
            .iter()
            .all(|field| field.key.as_ref() != "resource.loki.tenant");
    let mut window = Window::new(payload_cache, work);
    for_each_admitted_log_group(tier, control_cache, range, work, |group, key, metadata| {
        let mut payloads = payload_cache.payloads(tier.object_store(), key, metadata);
        group.frames(|append, cold, last| {
            if !append_matches_query_bounds(query, &append)
                || !log_append_tenant_matches(query, &append.tenant)
                || !timestamp_bounds_overlap(
                    query,
                    cold.min_timestamp_unix_nanos,
                    cold.max_timestamp_unix_nanos,
                )
            {
                // Even a skipped final frame can release a reordered append.
                if !indexed {
                    window.flush(&mut payloads, visit)?;
                    visit(&append, None, last, Vec::new())?;
                }
                return Ok(());
            }
            work.rows(cold.record_count as usize)?;
            let ordinals = if indexed {
                let candidates = indexed_frame_candidates_for_append(
                    query,
                    &cold.index,
                    cold.record_count,
                    &append.tenant,
                );
                if candidates.is_empty() {
                    return Ok(());
                }
                candidates
            } else {
                Vec::new()
            };
            work.encoded(
                usize::try_from(cold.payload_bytes).map_err(|_| TelemetryError::RecordTooLarge)?,
            )?;
            check_log_decoded_bytes(work, cold.structural_bytes, "decoded log frame bytes")?;
            let end = cold
                .payload_offset
                .checked_add(cold.payload_bytes)
                .ok_or(TelemetryError::RecordTooLarge)?;
            let range = cold.payload_offset..end;
            let frame = Selected {
                append,
                cold,
                last,
                ordinals,
            };
            if full {
                let bytes =
                    payload_cache.read_block(tier.object_store(), key, metadata, range, true)?;
                return frame.deliver(bytes, visit);
            }
            window.push(frame, range, &mut payloads, visit)
        })?;
        window.flush(&mut payloads, visit)
    })
}
