//! Native log traversal retains one frame and an admitted ordered result set.

use super::*;
use crate::NativeQueryWorkLimits;
use crate::production::ReadAdmission;
use crate::query_work::LogQueryWorkBudget;
use crate::tier::QueryGroupLayout;
use crate::tier_ingest::{DecodedTierIngestFrame, TierIngestIndexReader};
use std::cmp::Ordering;

pub(super) fn for_each_admitted_tier_log_frame(
    tier: &TelemetryObjectTier<SharedTelemetryObjectStore>,
    cache: &SsdObjectCache,
    range: TierQueryRange,
    work: NativeQueryWorkLimits,
    mut visit: impl FnMut(
        &IndexedFrameAppend,
        DecodedTierIngestFrame,
        bool,
        &str,
        &ObjectMetadata,
    ) -> TelemetryResult<()>,
) -> TelemetryResult<()> {
    let deadline = ReadAdmission::current()
        .as_deref()
        .map(ReadAdmission::deadline);
    tier.for_each_query_group_cached_until(range, cache, None, Some(work), deadline, |group| {
        let mut layout = tier.query_group_layout(
            group,
            cache,
            Some(work),
            deadline,
            Some(work.max_control_object_bytes / 2),
        )?;
        let artifact = |kind| {
            layout
                .artifacts()
                .iter()
                .find(|artifact| artifact.kind == kind)
                .cloned()
                .ok_or_else(|| TelemetryError::CorruptTier("log group artifact is missing".into()))
        };
        let index = artifact(TierArtifactKind::QueryIndex)?;
        let payload = artifact(TierArtifactKind::PayloadPack)?;
        let metadata = ObjectMetadata {
            bytes: payload.bytes,
            version_token: payload.checksum.clone(),
            content_digest: payload.checksum.clone(),
        };
        let mut deliver = |bounds: &IndexedFrameAppend, frame, last| {
            visit(bounds, frame, last, &payload.object_key, &metadata)
        };
        if group.has_compact_manifest() && work.control(index.bytes).is_ok() {
            // A small query index still takes a single cache read. Pull one
            // frame per descriptor without materializing both whole vectors.
            let encoded =
                tier.read_artifact_cached(&index, work.max_control_object_bytes as u64, cache)?;
            let mut reader = TierIngestIndexReader::cached(&encoded, work, deadline.is_some())?;
            layout.visit_blocks(|_, block| {
                let decoded = reader.read_frame(block)?;
                let bounds = tier_log_append_bounds(
                    Arc::from(decoded.tenant),
                    decoded.first_offset,
                    decoded.last_offset,
                    decoded.record_count,
                );
                deliver(&bounds, decoded.frame, decoded.last_in_append)
            })?;
            return reader.finish();
        }
        if let QueryGroupLayout::Cached(manifest) = &layout
            && !group.has_compact_manifest()
            && (deadline.is_none() || work.control(index.bytes).is_ok())
        {
            work.control(index.bytes)?;
            let encoded =
                tier.read_artifact_cached(&index, work.max_control_object_bytes as u64, cache)?;
            let result = crate::tier_ingest::decode_tier_ingest_group_with_work_limits(
                &encoded,
                &manifest.blocks,
                Some(work),
            );
            match result {
                Ok(appends) => {
                    for append in appends {
                        let bounds = tier_log_append_bounds(
                            Arc::from(append.tenant),
                            append.first_offset,
                            append.last_offset,
                            append.record_count,
                        );
                        let mut frames = append.frames.into_iter().peekable();
                        while let Some(frame) = frames.next() {
                            deliver(&bounds, frame, frames.peek().is_none())?;
                        }
                    }
                    return Ok(());
                }
                Err(TelemetryError::InvalidQuery(_)) if deadline.is_some() => {}
                Err(error) => return Err(error),
            }
        }
        let deadline = deadline.ok_or(TelemetryError::InvalidQuery(
            "large legacy log indexes require a bounded read deadline".into(),
        ))?;
        // Allow half the control workspace to the page and a quarter to
        // an oversized manifest. The index range reader and its decoder
        // share the final quarter.
        let index_work_bytes = work.max_control_object_bytes / 4;
        let range_work_bytes = index_work_bytes / 4;
        let mut decode_work = work;
        decode_work.max_control_object_bytes = index_work_bytes - range_work_bytes;
        tier.read_verified_artifact(
            &index,
            MAX_TIER_QUERY_INDEX_READ_BYTES,
            range_work_bytes,
            deadline,
            |input| {
                let mut index_reader =
                    TierIngestIndexReader::open(input, index.bytes, decode_work)?;
                layout.visit_blocks(|_, block| {
                    let decoded = index_reader.read_frame(block)?;
                    let bounds = tier_log_append_bounds(
                        Arc::from(decoded.tenant),
                        decoded.first_offset,
                        decoded.last_offset,
                        decoded.record_count,
                    );
                    deliver(&bounds, decoded.frame, decoded.last_in_append)
                })?;
                index_reader.finish()
            },
        )
    })
}

fn tier_log_append_bounds(
    tenant: Arc<str>,
    first_offset: LogicalOffset,
    last_offset: LogicalOffset,
    record_count: u32,
) -> IndexedFrameAppend {
    IndexedFrameAppend {
        tenant,
        first_offset,
        last_offset,
        record_count,
        frames: Vec::new(),
        next_checkpoint: None,
    }
}

struct LogWinner<'a> {
    query: &'a LogQuery,
    matched: LogMatch,
}

impl PartialEq for LogWinner<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for LogWinner<'_> {}
impl PartialOrd for LogWinner<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for LogWinner<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.query
            .compare(&self.matched.record, &other.matched.record)
    }
}

struct LogWinners<'a> {
    query: &'a LogQuery,
    work: NativeQueryWorkLimits,
    budget: LogQueryWorkBudget,
    heap: BinaryHeap<LogWinner<'a>>,
}

impl<'a> LogWinners<'a> {
    fn new(query: &'a LogQuery, work: NativeQueryWorkLimits) -> Self {
        Self {
            query,
            work,
            budget: LogQueryWorkBudget::new(Some(work)),
            heap: BinaryHeap::new(),
        }
    }

    fn offer(&mut self, matched: LogMatch) -> TelemetryResult<()> {
        if self.query.limit == Some(0) {
            return Ok(());
        }
        let replacing = self
            .query
            .limit
            .is_some_and(|limit| self.heap.len() >= limit);
        if replacing
            && self.heap.peek().is_some_and(|worst| {
                self.query.compare(&matched.record, &worst.matched.record) != Ordering::Less
            })
        {
            return Ok(());
        }
        self.work
            .winners(self.heap.len().saturating_add(usize::from(!replacing)))?;
        self.budget.replace(
            replacing
                .then(|| self.heap.peek().map(|winner| &winner.matched.record))
                .flatten(),
            &matched.record,
            size_of::<&LogQuery>(),
        )?;
        if replacing {
            self.heap.pop();
        }
        self.heap.push(LogWinner {
            query: self.query,
            matched,
        });
        Ok(())
    }

    fn finish(self) -> Vec<LogMatch> {
        self.heap
            .into_sorted_vec()
            .into_iter()
            .map(|winner| winner.matched)
            .collect()
    }
}

pub(super) fn check_log_decoded_bytes(
    work: NativeQueryWorkLimits,
    bytes: usize,
    resource: &str,
) -> TelemetryResult<()> {
    if bytes > work.max_decoded_sidecar_bytes {
        return Err(TelemetryError::InvalidQuery(format!(
            "native query capacity exceeded for {resource}: {bytes} > {}",
            work.max_decoded_sidecar_bytes,
        )));
    }
    Ok(())
}

impl LogStripe {
    /// Installs bounded traversal and clears retained frame/posting caches when enabled.
    pub(crate) fn set_query_work_limits(&mut self, work: Option<NativeQueryWorkLimits>) {
        self.native_query_work = work;
        if work.is_some() {
            // A bounded query must not keep historical parsed frames/postings alive.
            self.indexed_frame_query_cache = Mutex::new(IndexedFrameQueryCache::default());
            self.exact_posting_cache = Mutex::new(ExactPostingCache::default());
            self.active_partition_cache = HashMap::new();
        }
    }

    pub(super) fn query_bounded(
        &self,
        query: &LogQuery,
        typed: bool,
        fields: bool,
    ) -> TelemetryResult<Vec<LogMatch>> {
        let work = self.native_query_work.ok_or(TelemetryError::InvalidConfig(
            "missing native log query limits",
        ))?;
        let mut winners = LogWinners::new(query, work);
        self.visit_bounded_log_matches(query, typed, fields, work, &mut |matched| {
            winners.offer(matched)
        })?;
        Ok(winners.finish())
    }

    pub(super) fn query_partitions_bounded(
        &self,
        queries: &[LogQuery],
        typed: bool,
        fields: bool,
    ) -> TelemetryResult<Vec<LogMatch>> {
        let Some(ordering) = queries.first() else {
            return Ok(Vec::new());
        };
        let work = self.native_query_work.ok_or(TelemetryError::InvalidConfig(
            "missing native log query limits",
        ))?;
        if self.tier.is_some()
            || (ordering.limit.is_some()
                && ordering.sort == crate::QuerySort::Timestamp
                && queries
                    .iter()
                    .all(|query| same_query_across_partition(ordering, query)))
        {
            if ordering.limit == Some(0) {
                return Ok(Vec::new());
            }
            let mut winners = LogWinners::new(ordering, work);
            for query in queries {
                self.visit_bounded_log_matches(query, typed, fields, work, &mut |matched| {
                    winners.offer(matched)
                })?;
            }
            return Ok(winners.finish());
        }
        // Preserve the unmerged per-partition shape of the checked legacy API,
        // admitting the complete collection rather than silently dropping rows.
        let mut matches = Vec::new();
        let mut budget = LogQueryWorkBudget::new(Some(work));
        for query in queries {
            for matched in self.query_bounded(query, typed, fields)? {
                work.winners(matches.len().saturating_add(1))?;
                budget.replace(None, &matched.record, 0)?;
                matches.push(matched);
            }
        }
        Ok(matches)
    }

    pub(super) fn visit_bounded_log_matches(
        &self,
        query: &LogQuery,
        typed: bool,
        fields: bool,
        work: NativeQueryWorkLimits,
        emit: &mut dyn FnMut(LogMatch) -> TelemetryResult<()>,
    ) -> TelemetryResult<()> {
        if query.limit == Some(0) || query.has_invalid_range() {
            return Ok(());
        }
        if let Some(partition) = self.partitions.get(&query.topic_partition) {
            for indexed in &partition.records {
                let original = &indexed.record;
                if !query.matches_index_bounds(original) {
                    continue;
                }
                if query.exact_fields.iter().any(|field| {
                    field.key.as_ref() == "resource.loki.tenant"
                        && !original.fields.iter().any(|observed| observed == field)
                }) {
                    continue;
                }
                check_log_decoded_bytes(work, original.message.len(), "decoded log body bytes")?;
                if !query.matches(original) {
                    continue;
                }
                let record = if typed {
                    original.clone()
                } else {
                    let mut projected = DurableLog::new_projected(
                        original.stream_shard_id,
                        original.record_ref.topic_partition,
                        original.record_ref.offset,
                        original.timestamp_unix_nanos,
                        Arc::clone(&original.message),
                        original.compression_cohort,
                    );
                    projected.severity_text = Arc::clone(&original.severity_text);
                    if fields {
                        projected.fields = Arc::clone(&original.fields);
                    }
                    projected
                };
                emit(LogMatch { record })?;
            }
        }
        // Native and legacy frame records may carry tenant only in the append
        // header. The outer gate below checks that authoritative value.
        let mut row_query = Cow::Borrowed(query);
        if query
            .exact_fields
            .iter()
            .any(|field| field.key.as_ref() == "resource.loki.tenant")
        {
            row_query
                .to_mut()
                .exact_fields
                .retain(|field| field.key.as_ref() != "resource.loki.tenant");
        }
        if let Some(partition) = self.indexed_frame_partitions.get(&query.topic_partition) {
            for append in partition.visible() {
                if !append_matches_query_bounds(query, append)
                    || !log_append_tenant_matches(query, &append.tenant)
                {
                    continue;
                }
                for frame in &append.frames {
                    if frame_matches_query_bounds(query, frame) {
                        self.visit_bounded_log_frame(
                            &row_query, append, frame, typed, fields, emit,
                        )?;
                    }
                }
            }
        }
        let Some(state) = &self.tier else {
            return Ok(());
        };
        let Some(tier) = state.tiers.get(&query.topic_partition) else {
            return Ok(());
        };
        visit_cold_frames(
            tier,
            &state.control_cache,
            &state.payload_cache,
            query,
            work,
            |bounds, frame, _| {
                if let Some(frame) = frame {
                    self.visit_bounded_log_frame(&row_query, bounds, &frame, typed, fields, emit)?;
                }
                Ok(())
            },
        )
    }

    fn visit_bounded_log_frame(
        &self,
        query: &LogQuery,
        append: &IndexedFrameAppend,
        frame: &IndexedIngestFrame,
        typed: bool,
        fields: bool,
        emit: &mut dyn FnMut(LogMatch) -> TelemetryResult<()>,
    ) -> TelemetryResult<()> {
        let cached = self.cached_indexed_frame(frame)?;
        let metadata = typed
            .then(|| self.cached_typed_metadata(&cached, frame.record_count()))
            .transpose()?;
        for (ordinal, relative) in cached.offsets.iter().enumerate() {
            if relative.get() >= u64::from(append.record_count) {
                return Err(TelemetryError::InvalidBlockEncoding(
                    "compressed ingest record ordinal is out of range",
                ));
            }
            let offset = append
                .first_offset
                .get()
                .checked_add(relative.get())
                .map(LogicalOffset::new)
                .ok_or(TelemetryError::OffsetExhausted(query.topic_partition))?;
            let position = DurableLog::new_projected(
                self.stream_shard_id,
                query.topic_partition,
                offset,
                cached.timestamps[ordinal],
                Arc::from(""),
                frame.cohort,
            );
            if !query.matches_index_bounds(&position) {
                continue;
            }
            // A structural template plus one row's variable bytes cannot exceed
            // the admitted frame. Project one ordinal so expanded messages never
            // accumulate for the whole frame before applying predicates/top-K.
            let ordinal = u32::try_from(ordinal).map_err(|_| TelemetryError::RecordTooLarge)?;
            for mut matched in self.decode_decompressed_frame_candidates(
                query,
                append,
                frame,
                &cached.structural,
                &cached.embedded_index,
                &cached.templates,
                &cached.offsets,
                &cached.timestamps,
                &cached.attribute_tables,
                &cached,
                std::slice::from_ref(&ordinal),
                typed,
                fields || !query.exact_fields.is_empty() || query.has_residual_predicate(),
                None,
                metadata.as_ref().map(|metadata| metadata.packed.as_ref()),
                false,
                false,
            )? {
                // The shared decoder normally receives an index-selected set;
                // this traversal offers every ordinal and must check all terms.
                if query.matches(&matched.record) {
                    if !typed && !fields {
                        matched.record.fields = Arc::new(Vec::new());
                    }
                    emit(matched)?;
                }
            }
        }
        Ok(())
    }
}

pub(super) fn visit_cold_frames(
    tier: &TelemetryObjectTier<SharedTelemetryObjectStore>,
    control_cache: &SsdObjectCache,
    payload_cache: &SsdObjectCache,
    query: &LogQuery,
    work: NativeQueryWorkLimits,
    mut visit: impl FnMut(&IndexedFrameAppend, Option<IndexedIngestFrame>, bool) -> TelemetryResult<()>,
) -> TelemetryResult<()> {
    let range = TierQueryRange {
        first_offset: query.start_offset.map(LogicalOffset::get),
        last_offset: query.end_offset.map(LogicalOffset::get),
        min_timestamp_unix_nanos: query.start_timestamp_unix_nanos,
        max_timestamp_unix_nanos: query.end_timestamp_unix_nanos,
        signal_identity: None,
    };
    // A leased scan pins offsets to its published watermark even when the
    // caller asked for the full partition.
    let pages = &tier.root().pages;
    let scan = range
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
    for_each_admitted_tier_log_frame(
        tier,
        control_cache,
        range,
        work,
        |bounds, cold, last, payload_key, metadata| {
            if !append_matches_query_bounds(query, bounds)
                || !log_append_tenant_matches(query, &bounds.tenant)
                || !timestamp_bounds_overlap(
                    query,
                    cold.min_timestamp_unix_nanos,
                    cold.max_timestamp_unix_nanos,
                )
            {
                return visit(bounds, None, last);
            }
            work.encoded(
                usize::try_from(cold.payload_bytes).map_err(|_| TelemetryError::RecordTooLarge)?,
            )?;
            work.rows(cold.record_count as usize)?;
            check_log_decoded_bytes(work, cold.structural_bytes, "decoded log frame bytes")?;
            let end = cold
                .payload_offset
                .checked_add(cold.payload_bytes)
                .ok_or(TelemetryError::RecordTooLarge)?;
            let bytes = payload_cache.read_block(
                tier.object_store(),
                payload_key,
                metadata,
                cold.payload_offset..end,
                scan,
            )?;
            if blake3::hash(&bytes).to_hex().as_str() != cold.payload_checksum {
                return Err(TelemetryError::CorruptTier(
                    "tiered frame payload checksum failed".into(),
                ));
            }
            let frame = cold.with_payload(bytes);
            visit(bounds, Some(frame), last)
        },
    )
}

pub(super) fn log_append_tenant_matches(query: &LogQuery, tenant: &str) -> bool {
    query
        .exact_fields
        .iter()
        .all(|field| field.key.as_ref() != "resource.loki.tenant" || field.value.as_ref() == tenant)
}
