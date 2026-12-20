//! Give the range planner a bounded, ordered selection from one immutable pack.
//! Keep only index data between reads and expand one structural frame at a time.

mod plan;
mod prefetch;
use super::*;
use crate::tier::{CachedObjectRange, Payloads};
use prefetch::{Pipeline, Policy};
use std::ops::Range;
use std::time::Instant;

use crate::structural::pack::summary::{Dimensions, LayoutMask, READ_BYTES};

/// A limited reader fetches a single winning candidate at a time. The
/// callback compares conservative time/offset bounds with the current page.
pub(in crate::stripe) enum ProjectedRead<'a> {
    Forward(&'a mut Vec<u8>),
    /// Trace membership can use token candidates without ranking or sorting.
    Membership(&'a mut Vec<u8>),
    Page(Option<&'a dyn Fn(u64, u64) -> bool>),
}

pub(in crate::stripe) enum FrameInput<'a> {
    Payload(IndexedIngestFrame),
    Aggregate(Dimensions<'a>, u64, u64),
}

type Visitor<'a> = dyn FnMut(
        &IndexedFrameAppend,
        Option<FrameInput<'_>>,
        bool,
        Vec<u32>,
        LayoutMask,
    ) -> TelemetryResult<()>
    + 'a;

#[derive(Clone, Copy)]
pub(in crate::stripe) enum IndexedScan<'a> {
    Aggregate(&'a [AnalyticsGroupKey]),
    Ranked,
}

const MAX_CANDIDATE_GAP: u64 = 64 << 10;
const PAYLOAD_COPIES: usize = 4;
const MAX_SCAN_SPAN: usize = 8 << 20;

fn recycle_span(bytes: Bytes, limit: usize) -> Vec<u8> {
    let Ok(mut view) = bytes.try_into_mut() else {
        return Vec::new();
    };
    // A suffix into a larger cache hit can report only the tail capacity.
    // Clear it before conversion to avoid moving data we already consumed.
    view.clear();
    let allocation = Vec::from(view);
    if allocation.capacity() <= limit {
        allocation
    } else {
        Vec::new()
    }
}

// Only join a gapped selection if it saves at least three gaps averaging at
// most 16 KiB. Counts need at least 64 KiB of candidates and half the bytes
// selected. Ranked queries retain their existing one-third density rule.
fn candidate_span(ranges: &[Range<u64>], ranked: bool) -> Option<Range<u64>> {
    let span = ranges.first()?.start..ranges.last()?.end;
    let mut gaps = 0;
    let mut extra = 0_u64;
    for pair in ranges.windows(2) {
        let gap = pair[1].start.checked_sub(pair[0].end)?;
        if gap != 0 {
            gaps += 1;
            extra = extra.checked_add(gap)?;
        }
    }
    let useful = span.end.checked_sub(span.start)?.checked_sub(extra)?;
    let dense = if ranked {
        extra <= useful.saturating_mul(2)
    } else {
        useful >= 64 << 10 && extra <= useful
    };
    (gaps >= 3 && extra <= gaps * (16 << 10) && dense).then_some(span)
}

struct Selected {
    append: IndexedFrameAppend,
    cold: DecodedTierIngestFrame,
    last: bool,
    ordinals: Vec<u32>,
    layouts: LayoutMask,
}

impl Selected {
    fn charge(&self, payload_bytes: usize) -> usize {
        // Allow for a provider response, cache-boundary copies and fragments
        // spanning responses. Shared template tables belong to the index reader.
        payload_bytes
            .saturating_mul(PAYLOAD_COPIES)
            .saturating_add(self.cold.index.cache_bytes())
            .saturating_add(self.cold.payload_checksum.capacity())
            .saturating_add(self.append.tenant.len())
            .saturating_add(4 * size_of::<usize>()) // two Arc headers
            .saturating_add(self.ordinals.capacity().saturating_mul(size_of::<u32>()))
    }

    fn deliver(self, bytes: Bytes, visit: &mut Visitor<'_>) -> TelemetryResult<()> {
        #[cfg(feature = "s3-read-observations")]
        let checksum_clock = crate::read_profile::Stage::Checksum.start();
        if blake3::hash(&bytes).to_hex().as_str() != self.cold.payload_checksum {
            return Err(TelemetryError::CorruptTier(
                "tiered frame payload checksum failed".into(),
            ));
        }
        #[cfg(feature = "s3-read-observations")]
        drop(checksum_clock);
        let frame = self.cold.with_payload(bytes);
        visit(
            &self.append,
            Some(FrameInput::Payload(frame)),
            self.last,
            self.ordinals,
            self.layouts,
        )
    }
}

struct Window<'a> {
    selection: Option<IndexedScan<'a>>,
    newest: Option<&'a dyn Fn(u64, u64) -> bool>,
    scan: bool,
    buffer: &'a mut Vec<u8>,
    frames: Vec<Selected>,
    ranges: Vec<Range<u64>>,
    slots: usize,
    budget: usize,
    serial_budget: usize,
    used: usize,
    runs: usize,
    holes: u64,
    pipeline: Option<Pipeline<'a>>,
    deadline: Option<Instant>,
}

impl<'a> Window<'a> {
    fn new(
        cache: &'a SsdObjectCache,
        work: NativeQueryWorkLimits,
        selection: Option<IndexedScan<'a>>,
        newest: Option<&'a dyn Fn(u64, u64) -> bool>,
        scan: bool,
        policy: Policy,
        buffer: &'a mut Vec<u8>,
    ) -> Self {
        let admission = ReadAdmission::current();
        let fragment = work
            .max_encoded_block_bytes
            .min(work.max_control_object_bytes)
            .min(
                admission
                    .as_ref()
                    .map_or(usize::MAX, |a| a.reserved_bytes()),
            );
        let room = fragment.min(usize::try_from(cache.max_read_bytes()).unwrap_or(usize::MAX));
        // Use at most a quarter of the fragment for all descriptor capacities.
        // Limit lookahead even for readers with a very large reservation.
        const SLOT: usize =
            size_of::<Selected>() + size_of::<Range<u64>>() + size_of::<CachedObjectRange>();
        let scan = scan && room >= 16 << 20;
        let serial_budget = (room / 2).min(if scan { 40 << 20 } else { 8 << 20 });
        let mut budget = serial_budget;
        let mut descriptors = room / 4;
        let deadline = admission.as_ref().map(|a| a.deadline());
        let pipeline = (scan && policy != Policy::Serial).then(|| {
            // Divide one fragment between the current and queued windows.
            // Each includes all four copies of every admitted byte. Neither
            // may borrow from the decoder, output or write reservations.
            descriptors =
                descriptors.saturating_sub(size_of::<plan::Plan>() + size_of::<Pipeline<'_>>()) / 2;
            budget = budget.min(fragment / 4);
            Pipeline::new(cache, policy, budget, deadline)
        });
        Self {
            selection,
            newest,
            scan,
            buffer,
            frames: Vec::new(),
            ranges: Vec::new(),
            slots: (descriptors / SLOT).min(if scan { 4096 } else { 512 }),
            budget,
            serial_budget,
            used: 0,
            runs: 0,
            holes: 0,
            pipeline,
            deadline,
        }
    }

    fn flush(
        &mut self,
        payloads: &mut Payloads<'_, SharedTelemetryObjectStore>,
        visit: &mut Visitor<'_>,
    ) -> TelemetryResult<()> {
        check_log_read(self.deadline)?;
        if self.frames.is_empty() {
            return Ok(());
        }
        if let Some(pipeline) = &mut self.pipeline {
            self.runs = 0;
            self.holes = 0;
            if self.used <= self.budget {
                pipeline.submit(&mut self.frames, &self.ranges, self.buffer, payloads, visit)?;
                self.used = 0;
                self.ranges.clear();
                return Ok(());
            }
            // This run grew into the space for the previous GET after it settled.
            debug_assert!(self.used <= self.serial_budget);
            debug_assert!(self.ranges.windows(2).all(|w| w[0].end == w[1].start));
        }
        // The index is streamed in storage order. Sort just this admitted
        // window of descriptors and recheck the cutoff before each fetch.
        // Frames can interleave, so use the entire append's last offset.
        if self.newest.is_some() {
            self.frames.sort_unstable_by_key(|frame| {
                Reverse((
                    frame.cold.max_timestamp_unix_nanos,
                    frame.append.last_offset,
                ))
            });
        }
        let ranked = matches!(self.selection, Some(IndexedScan::Ranked));
        let span = if self.scan
            && self.ranges.len() > 1
            && self
                .ranges
                .windows(2)
                .all(|pair| pair[0].end == pair[1].start)
        {
            Some(self.ranges[0].start..self.ranges[self.ranges.len() - 1].end)
        } else if ranked || (self.scan && self.selection.is_some()) {
            candidate_span(&self.ranges, ranked)
        } else {
            None
        };
        let dense = if let Some(span) = span {
            let base = span.start;
            let bytes = payloads.span(
                span,
                self.scan.then(|| std::mem::take(self.buffer)),
                #[cfg(feature = "s3-client-observations")]
                &self.ranges,
            )?;
            Some((base, bytes))
        } else {
            None
        };
        for (i, frame) in self.frames.drain(..).enumerate() {
            check_log_read(self.deadline)?;
            let bytes = if let Some(competitive) = self.newest {
                if !competitive(
                    frame.cold.max_timestamp_unix_nanos,
                    frame.append.last_offset.get(),
                ) {
                    continue;
                }
                let start = frame.cold.payload_offset;
                // The addition was checked before admitting this descriptor.
                payloads.single(start..start + frame.cold.payload_bytes)?
            } else if let Some((base, data)) = &dense {
                let range = &self.ranges[i];
                data.slice((range.start - base) as usize..(range.end - base) as usize)
            } else {
                payloads.take(&self.ranges, i)?
            };
            frame.deliver(bytes, visit)?;
        }
        if self.scan
            && let Some((_, bytes)) = dense
        {
            *self.buffer = recycle_span(bytes, MAX_SCAN_SPAN.min(self.budget / PAYLOAD_COPIES));
        }
        self.ranges.clear();
        self.used = 0;
        Ok(())
    }

    fn finish(&mut self, visit: &mut Visitor<'_>) -> TelemetryResult<()> {
        if let Some(pipeline) = &mut self.pipeline {
            pipeline.finish(self.buffer, visit)?;
        }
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
        let gap = if self.selection.is_some()
            && (self.scan || matches!(self.selection, Some(IndexedScan::Ranked)))
        {
            self.ranges
                .last()
                .map_or(0, |r| range.start.saturating_sub(r.end))
        } else {
            0
        };
        // Spend the same reservation for a skipped byte as for a selected
        // one. A large gap or a tight budget starts a new window.
        let ahead = self.pipeline.is_some();
        let max_gap = if ahead { plan::GAP } else { MAX_CANDIDATE_GAP };
        let bridge = gap.min(max_gap) as usize * PAYLOAD_COPIES;
        if ahead
            && (range.is_empty()
                || self
                    .ranges
                    .last()
                    .is_some_and(|last| range.start < last.end))
        {
            return Err(TelemetryError::CorruptTier(
                "invalid payload frame order".into(),
            ));
        }
        // A contiguous run can use both slots. Once it does, a gap must
        // start a new window, even when the gap itself would be cheap.
        let ceiling = if gap == 0 && self.holes == 0 {
            self.serial_budget
        } else {
            self.budget
        };
        if self.frames.len() == self.slots
            || (self.scan
                && self.ranges.first().is_some_and(|first| {
                    range.end.saturating_sub(first.start) > MAX_SCAN_SPAN as u64
                }))
            || gap > max_gap
            || (ahead
                && gap != 0
                && (self.runs == plan::RUNS || self.holes.saturating_add(gap) > plan::HOLES))
            || self.used.saturating_add(charge).saturating_add(bridge) > ceiling
        {
            self.flush(payloads, visit)?;
        } else {
            self.used += bridge;
            if ahead {
                self.holes += gap;
            }
        }
        if self.slots < 2
            || charge > self.serial_budget
            || (ahead && range.end - range.start > MAX_SCAN_SPAN as u64)
        {
            self.finish(visit)?;
            if self.newest.is_some_and(|competitive| {
                !competitive(
                    frame.cold.max_timestamp_unix_nanos,
                    frame.append.last_offset.get(),
                )
            }) {
                return Ok(());
            }
            *self.buffer = Vec::new();
            return frame.deliver(payloads.single(range)?, visit);
        }
        if self.used <= self.budget && charge > self.budget - self.used {
            self.finish(visit)?;
        }
        if self.frames.len() == self.frames.capacity() {
            let reserve = self.frames.len().max(4).min(self.slots - self.frames.len());
            self.frames
                .try_reserve_exact(reserve)
                .map_err(|_| TelemetryError::RecordTooLarge)?;
            if self.newest.is_none() {
                self.ranges
                    .try_reserve_exact(reserve)
                    .map_err(|_| TelemetryError::RecordTooLarge)?;
            }
        }
        if ahead && (gap != 0 || self.frames.is_empty()) {
            self.runs += 1;
        }
        self.frames.push(frame);
        // A newest-first window reads the winning descriptors in time order.
        // Only forward reads need a second vector of ranges in file order.
        if self.newest.is_none() {
            self.ranges.push(range);
        }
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
    projection: &mut ProjectedRead<'_>,
    mut visit: impl FnMut(
        &IndexedFrameAppend,
        Option<(IndexedIngestFrame, LayoutMask)>,
        bool,
    ) -> TelemetryResult<()>,
) -> TelemetryResult<()> {
    read(
        tier,
        control_cache,
        payload_cache,
        query,
        work,
        match projection {
            ProjectedRead::Forward(buffer) | ProjectedRead::Membership(buffer) => {
                ReadMode::Projected(buffer)
            }
            ProjectedRead::Page(newest) => ReadMode::Page(*newest),
        },
        &mut |append, frame, last, _, layouts| match frame {
            Some(FrameInput::Payload(frame)) => visit(append, Some((frame, layouts)), last),
            None => visit(append, None, last),
            Some(FrameInput::Aggregate(..)) => unreachable!("projected scan requests payloads"),
        },
    )
}

pub(in crate::stripe) fn visit_indexed_cold_frames(
    tier: &TelemetryObjectTier<SharedTelemetryObjectStore>,
    control_cache: &SsdObjectCache,
    payload_cache: &SsdObjectCache,
    query: &LogQuery,
    work: NativeQueryWorkLimits,
    selection: IndexedScan<'_>,
    mut visit: impl FnMut(&IndexedFrameAppend, FrameInput<'_>, Vec<u32>) -> TelemetryResult<()>,
) -> TelemetryResult<()> {
    read(
        tier,
        control_cache,
        payload_cache,
        query,
        work,
        ReadMode::Indexed(selection),
        &mut |append, frame, _, ordinals, _| match frame {
            Some(frame) => visit(append, frame, ordinals),
            None => Ok(()),
        },
    )
}

enum ReadMode<'a> {
    Projected(&'a mut Vec<u8>),
    Page(Option<&'a dyn Fn(u64, u64) -> bool>),
    Indexed(IndexedScan<'a>),
}

fn read(
    tier: &TelemetryObjectTier<SharedTelemetryObjectStore>,
    control: &SsdObjectCache,
    payload_cache: &SsdObjectCache,
    query: &LogQuery,
    work: NativeQueryWorkLimits,
    mode: ReadMode<'_>,
    visit: &mut Visitor<'_>,
) -> TelemetryResult<()> {
    let mut scratch = Vec::new();
    let unordered_page = matches!(mode, ReadMode::Page(None));
    let (selection, newest, buffer) = match mode {
        ReadMode::Projected(buffer) => (None, None, buffer),
        ReadMode::Page(newest) => (None, newest, &mut scratch),
        ReadMode::Indexed(selection) => (Some(selection), None, &mut scratch),
    };
    let indexed = selection.is_some();
    let Some(range) = TierQueryRange::for_log_query(query) else {
        return Ok(());
    };
    // A leased scan pins offsets to its published watermark even when the
    // caller asked for the full partition. Keep its existing chunk reuse.
    let pages = &tier.root().pages;
    let filtered = !query.terms.is_empty()
        || query.predicate != LogPredicate::MatchAll
        || query
            .exact_fields
            .iter()
            .any(|f| f.key.as_ref() != "resource.loki.tenant");
    let full = !indexed
        && !filtered
        && range
            .first_offset
            .is_none_or(|start| pages.first().is_some_and(|page| start <= page.first_offset))
        && range
            .last_offset
            .is_none_or(|end| pages.last().is_some_and(|page| end >= page.last_offset))
        && range.min_timestamp_unix_nanos.is_none()
        && range.max_timestamp_unix_nanos.is_none()
        && query.limit.is_none()
        && query.after.is_none()
        && query
            .exact_fields
            .iter()
            .all(|field| field.key.as_ref() != "resource.loki.tenant");
    let scan = indexed || query.limit.is_none() && query.after.is_none() && !filtered;
    let policy = if matches!(selection, Some(IndexedScan::Aggregate(_)))
        && query.limit.is_none()
        && query.after.is_none()
        && tier.object_store().can_prefetch()
    {
        Policy::for_counts()?
    } else {
        Policy::Serial
    };
    let mut window = Window::new(payload_cache, work, selection, newest, scan, policy, buffer);
    let observer = tier.object_store().repack_scan();
    for_each_admitted_log_group(tier, control, range, work, newest, |group, key, meta| {
        let sequence = group.sequence;
        let mut selected_bytes = 0u64;
        let mut selected_frames = 0usize;
        let mut payloads = payload_cache.payloads(tier.object_store(), key, meta);
        group.frames(|append, cold, last, summary| {
            check_log_read(window.deadline)?;
            if newest.is_some_and(|competitive| {
                !competitive(cold.max_timestamp_unix_nanos, append.last_offset.get())
            }) {
                return Ok(());
            }
            if !append_matches_query_bounds(query, &append)
                || !timestamp_bounds_overlap(
                    query,
                    cold.min_timestamp_unix_nanos,
                    cold.max_timestamp_unix_nanos,
                )
            {
                // Do not span a visibility boundary when joining nearby
                // candidate ranges. The final frame also ends a reordered append.
                if !indexed || window.scan || matches!(selection, Some(IndexedScan::Ranked)) {
                    window.flush(&mut payloads, visit)?;
                }
                if !indexed && last {
                    visit(&append, None, last, Vec::new(), LayoutMask::NONE)?;
                }
                return Ok(());
            }
            work.rows(cold.record_count as usize)?;
            #[cfg(feature = "s3-read-observations")]
            let selection_clock = crate::read_profile::Stage::Selection.start();
            #[cfg(feature = "s3-read-observations")]
            let mut eligible = false;
            let layouts = if filtered && !cold.index.might_match(query) {
                LayoutMask::NONE
            } else if let Some(summary) = summary
                && work.max_decoded_sidecar_bytes >= READ_BYTES
                && (filtered || matches!(selection, Some(IndexedScan::Aggregate(_))))
            {
                // Absence holds in a subrange too. Positive counts require the
                // entire append to be visible, since cohorts may interleave.
                let aggregate = match selection {
                    Some(IndexedScan::Aggregate(keys))
                        if query.after.is_none()
                            && query
                                .start_offset
                                .is_none_or(|start| start <= append.first_offset)
                            && query.end_offset.is_none_or(|end| end > append.last_offset)
                            && query.timestamp_matches(cold.min_timestamp_unix_nanos)
                            && query.timestamp_matches(cold.max_timestamp_unix_nanos) =>
                    {
                        Some(keys)
                    }
                    _ => None,
                };
                #[cfg(feature = "s3-read-observations")]
                {
                    eligible = aggregate.is_some();
                }
                summary.select(
                    &cold.index,
                    query,
                    aggregate,
                    (cold.min_timestamp_unix_nanos, cold.max_timestamp_unix_nanos),
                    |dims, time, rows| {
                        visit(
                            &append,
                            Some(FrameInput::Aggregate(dims, time, rows)),
                            last,
                            Vec::new(),
                            LayoutMask::NONE,
                        )
                    },
                )?
            } else {
                LayoutMask::ALL
            };
            #[cfg(feature = "s3-read-observations")]
            {
                drop(selection_clock);
                crate::read_profile::frame(&cold, summary.is_some(), eligible, layouts);
            }
            if layouts == LayoutMask::NONE {
                // A skipped final frame still releases any earlier matches
                // waiting for this append's durable offset order.
                if !indexed && last {
                    window.flush(&mut payloads, visit)?;
                    visit(&append, None, last, Vec::new(), LayoutMask::NONE)?;
                }
                return Ok(());
            }
            let ordinals = if indexed {
                #[cfg(feature = "s3-read-observations")]
                let _cpu = crate::read_profile::Stage::Selection.start();
                let mut candidates = indexed_frame_candidates_for_append(
                    query,
                    &cold.index,
                    cold.record_count,
                    &append.tenant,
                );
                if layouts != LayoutMask::ALL {
                    candidates.retain(|&i| layouts.includes(&cold.index, i));
                }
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
            #[cfg(feature = "s3-read-observations")]
            crate::read_profile::selected(cold.payload_bytes, ordinals.len());
            if observer.is_some() {
                selected_bytes = selected_bytes.saturating_add(cold.payload_bytes);
                selected_frames += 1;
            }
            let frame = Selected {
                append,
                cold,
                last,
                ordinals,
                layouts,
            };
            if unordered_page {
                // The next match may complete the page. Never queue suffix reads.
                return frame.deliver(payloads.single(range)?, visit);
            }
            if full && !window.scan {
                let bytes =
                    payload_cache.read_block(tier.object_store(), key, meta, range, true)?;
                return frame.deliver(bytes, visit);
            }
            window.push(frame, range, &mut payloads, visit)
        })?;
        window.flush(&mut payloads, visit)?;
        if selected_frames > 1
            && let Some(scan) = &observer
        {
            scan.record(tier, sequence, meta.bytes, selected_bytes);
        }
        Ok(true)
    })?;
    window.finish(visit)
}

#[cfg(test)]
mod tests {
    use super::{Bytes, candidate_span, recycle_span};

    #[test]
    fn recycled_span_charges_the_allocation_including_a_sliced_prefix() {
        let suffix = Bytes::from(vec![0; 3 << 20]).slice((3 << 19)..);
        assert_eq!(recycle_span(suffix, 2 << 20).capacity(), 0);
        let shared = Bytes::from(vec![7; 1024]);
        assert_eq!(recycle_span(shared.clone(), 1024).capacity(), 0);
        let pointer = shared.as_ptr();
        let owned = recycle_span(shared, 1024);
        assert!(owned.is_empty());
        assert_eq!(owned.as_ptr(), pointer);
        assert_eq!(owned.capacity(), 1024);
    }

    #[test]
    fn count_spans_require_substantial_selected_bytes_and_small_holes() {
        let selected = |bytes: u64, gap: u64| {
            let ranges = (0..4)
                .map(|i| {
                    let start = i * (bytes + gap);
                    start..start + bytes
                })
                .collect::<Vec<_>>();
            candidate_span(&ranges, false)
        };
        assert_eq!(selected(16 << 10, 16 << 10), Some(0..(112 << 10)));
        assert_eq!(selected(16 << 10, 17 << 10), None);
        assert_eq!(selected(15 << 10, 100), None);
        assert_eq!(selected(16 << 10, 0), None);
        let sparse = (0..8)
            .map(|i| i * 20_000..i * 20_000 + 8_192)
            .collect::<Vec<_>>();
        assert_eq!(candidate_span(&sparse, false), None);
    }

    #[test]
    fn ranked_spans_require_dense_ordered_candidates() {
        let ranked_span = |ranges: &[std::ops::Range<u64>]| candidate_span(ranges, true);
        assert_eq!(ranked_span(&[]), None);
        assert_eq!(ranked_span(&[10..11, 12..13, 14..15]), None);
        assert_eq!(ranked_span(&[10..11, 12..13, 14..15, 16..17]), Some(10..17));
        assert_eq!(ranked_span(&[10..20, 12..13, 14..15, 16..17]), None);
        assert_eq!(ranked_span(&[0..1, 4..5, 8..9, 12..13]), None);
        let large_gaps = [0..20_000, 40_000..60_000, 80_000..100_000, 120_000..140_000];
        assert_eq!(ranked_span(&large_gaps), None);
    }
}
