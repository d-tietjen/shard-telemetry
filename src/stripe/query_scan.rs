//! A scan owns its catalog generation and a fixed high watermark per source.
//! Only bounded handoffs run on the ingestion worker. Decoding, object reads
//! and any wait for the consumer happen on the reader's threads.

mod page;

use super::query_bounded::{ProjectedRead, visit_cold_frames, visit_indexed_cold_frames};
use super::*;
use crate::NativeQueryWorkLimits;
use crate::production::ReadAdmission;
use crate::query_work::LogQueryWorkBudget;
use crate::structural::pack::summary::LayoutMask;

mod trace_join;

const WINDOW: usize = 128;

mod rank;
pub(crate) use rank::RankedCandidates;

pub(crate) enum ScanRequest {
    Open(TopicPartition),
    Frames(TopicPartition, u64, u64),
    Records(TopicPartition, u64, u64),
}

struct Published {
    tier: TelemetryObjectTier<SharedTelemetryObjectStore>,
    control: Arc<SsdObjectCache>,
    payload: Arc<SsdObjectCache>,
}

#[derive(Default)]
pub(crate) struct ScanWindow {
    frame_end: Option<u64>,
    record_end: Option<u64>,
    published: Option<Box<Published>>,
    appends: Vec<IndexedFrameAppend>,
    records: Vec<DurableLog>,
}

impl LogStripe {
    pub(crate) fn scan_window(&self, request: ScanRequest) -> TelemetryResult<ScanWindow> {
        let mut window = ScanWindow::default();
        let (partition, start, end) = match request {
            ScanRequest::Open(partition) => {
                window.record_end = self
                    .partitions
                    .get(&partition)
                    .and_then(|p| p.records.last())
                    .map(|record| record.record.record_ref.offset.get());
                window.frame_end = self
                    .indexed_frame_partitions
                    .get(&partition)
                    .and_then(|p| p.visible().next_back())
                    .map(|append| append.last_offset.get());
                (partition, 0, u64::MAX)
            }
            ScanRequest::Frames(partition, start, end) => (partition, start, end),
            ScanRequest::Records(partition, start, end) => {
                if let Some(index) = self.partitions.get(&partition) {
                    let from = index
                        .records
                        .partition_point(|r| r.record.record_ref.offset.get() < start);
                    let count = self.native_query_work.map_or(WINDOW, |work| {
                        WINDOW
                            .min(work.max_winner_records)
                            .min(work.max_winner_bytes / size_of::<DurableLog>())
                    });
                    if count == 0 {
                        return Err(capacity());
                    }
                    window.records = index.records[from..]
                        .iter()
                        .take(count)
                        .take_while(|r| r.record.record_ref.offset.get() <= end)
                        .map(|r| r.record.clone())
                        .collect();
                }
                return Ok(window);
            }
        };
        // A resident append can become immutable between pulls. Pin the new
        // root and resume exactly at the first offset still owed by this scan.
        if let Some(state) = &self.tier
            && let Some(tier) = state.tiers.get(&partition)
            && let Some(last) = tier.root().pages.last().map(|page| page.last_offset)
            && last >= start
        {
            window.frame_end = window.frame_end.max(Some(last.min(end)));
            window.published = Some(Box::new(Published {
                tier: tier.read_snapshot(),
                control: Arc::clone(&state.control_cache),
                payload: Arc::clone(&state.payload_cache),
            }));
        } else if matches!(request, ScanRequest::Frames(..))
            && let Some(index) = self.indexed_frame_partitions.get(&partition)
        {
            let mut left = self
                .native_query_work
                .map_or(usize::MAX, |w| w.max_control_object_bytes);
            for a in index.visible_from(start).take(WINDOW) {
                if a.first_offset.get() > end {
                    break;
                }
                let charge = size_of::<IndexedFrameAppend>()
                    .saturating_add(std::mem::size_of_val(a.frames.as_slice()));
                if charge > left {
                    if window.appends.is_empty() {
                        return Err(capacity());
                    }
                    break;
                }
                left -= charge;
                // The compressed bytes and embedded indexes remain shared.
                window.appends.push(IndexedFrameAppend {
                    tenant: Arc::clone(&a.tenant),
                    first_offset: a.first_offset,
                    last_offset: a.last_offset,
                    record_count: a.record_count,
                    frames: a.frames.clone(),
                    next_checkpoint: None,
                });
            }
        }
        Ok(window)
    }
}

type Pull = dyn Fn(ScanRequest) -> TelemetryResult<ScanWindow> + Send;
type Offer<'a> = &'a mut dyn FnMut(LogMatch, Option<f64>) -> TelemetryResult<()>;

struct RankWindow<'callback, 'window> {
    candidates: RankedCandidates<'callback>,
    scores: &'window mut [f64; WINDOW],
}

pub(crate) struct LogScan {
    window: ScanWindow,
    pull: Box<Pull>,
    shard: ShardId,
    partition: TopicPartition,
    work: NativeQueryWorkLimits,
}

impl LogScan {
    pub(super) fn work_limits(limits: Option<NativeQueryWorkLimits>) -> NativeQueryWorkLimits {
        // Legacy stores have no configured query quota. Keep the historical
        // format bounds while still streaming their rows in finite batches.
        limits.unwrap_or(NativeQueryWorkLimits {
            max_encoded_block_bytes: usize::MAX,
            max_decoded_sidecar_bytes: usize::MAX,
            max_decoded_records: usize::MAX,
            max_control_object_bytes: MAX_TIER_QUERY_INDEX_READ_BYTES as usize,
            max_winner_records: usize::MAX,
            max_winner_bytes: usize::MAX,
        })
    }

    pub(crate) fn open(
        partition: TopicPartition,
        shard: ShardId,
        limits: Option<NativeQueryWorkLimits>,
        pull: impl Fn(ScanRequest) -> TelemetryResult<ScanWindow> + Send + 'static,
    ) -> TelemetryResult<Self> {
        let work = Self::work_limits(limits);
        Ok(Self {
            window: pull(ScanRequest::Open(partition))?,
            pull: Box::new(pull),
            shard,
            partition,
            work,
        })
    }

    pub(crate) fn check_snapshot_count(n: usize, maximum: usize) -> TelemetryResult<()> {
        // Reserve for the snapshot header, sender and an attached generation
        // per partition before sending any requests to the owners.
        let charge = size_of::<Self>()
            + size_of::<Published>()
            + size_of::<TopicPartition>()
            + size_of::<[usize; 8]>();
        if n > maximum / charge {
            return Err(capacity());
        }
        Ok(())
    }

    pub(crate) fn batch_limits(&self) -> (usize, usize) {
        (self.work.max_winner_records, self.work.max_winner_bytes)
    }

    pub(crate) fn published(&self) -> bool {
        self.window.published.is_some()
    }

    /// A fully published partition needs no further owner commands. A hot
    /// tail or direct records share the physical owner's single read slot.
    pub(crate) fn pull_owner(&self) -> Option<ShardId> {
        let through = self
            .window
            .published
            .as_ref()
            .and_then(|p| p.tier.root().pages.last())
            .map(|p| p.last_offset);
        (self.window.record_end.is_some() || self.window.frame_end > through).then_some(self.shard)
    }

    pub(crate) fn visit(
        &self,
        query: &LogQuery,
        typed: bool,
        fields: bool,
        payload: &mut Vec<u8>,
        emit: &mut dyn FnMut(LogMatch) -> TelemetryResult<()>,
    ) -> TelemetryResult<()> {
        self.visit_inner(
            query,
            typed,
            fields,
            None,
            ProjectedRead::Forward(payload),
            &mut |row, _| emit(row),
        )
    }

    /// Ranking compares durable positions explicitly and consumes matches
    /// immediately. Skip the per-append reorder buffer even for mixed cohorts.
    pub(crate) fn visit_unordered(
        &self,
        query: &LogQuery,
        typed: bool,
        fields: bool,
        competitive: RankedCandidates<'_>,
        emit: Offer<'_>,
    ) -> TelemetryResult<()> {
        self.visit_inner(
            query,
            typed,
            fields,
            Some(RankWindow {
                candidates: competitive,
                scores: &mut [0.0; WINDOW],
            }),
            ProjectedRead::Forward(&mut Vec::new()),
            emit,
        )
    }

    fn visit_inner(
        &self,
        query: &LogQuery,
        typed: bool,
        fields: bool,
        competitive: Option<RankWindow<'_, '_>>,
        mut payload: ProjectedRead<'_>,
        emit: Offer<'_>,
    ) -> TelemetryResult<()> {
        debug_assert_eq!(query.topic_partition, self.partition);
        if query.has_invalid_range() {
            return Ok(());
        }
        let mut raw = RawCursor {
            pull: &*self.pull,
            query,
            end: self.window.record_end,
            next: query.start_offset.map_or(0, LogicalOffset::get),
            page: Vec::new().into_iter().peekable(),
        };
        let mut row_query = query.clone();
        row_query
            .exact_fields
            .retain(|f| f.key.as_ref() != "resource.loki.tenant");
        let mut decoder = Decoder::new(
            self.shard,
            self.work,
            &row_query,
            typed,
            fields,
            competitive,
            &payload,
        );
        let ordered = decoder.ordered;
        let mut offer = |matched: LogMatch, score| {
            if ordered {
                raw.through(matched.record.record_ref.offset.get(), &mut |row| {
                    emit(row, None)
                })?;
            }
            emit(matched, score)
        };
        if let Some(end) = self.window.frame_end {
            let end = query
                .end_offset
                .map_or(end, |offset| end.min(offset.get().saturating_sub(1)));
            let mut start = query.start_offset.map_or(0, LogicalOffset::get);
            // Borrow the original lease so both passes of a join see the
            // same catalog. Each pass owns its cursor and any later pulls.
            let mut initial = self.window.published.as_ref().map(|_| &self.window);
            while start <= end {
                decoder.check_deadline()?;
                // A publication between pulls can join already emitted rows
                // or later writes to a frame intersecting this window.
                decoder.window = start..=end;
                let pulled;
                let window = if let Some(initial) = initial.take() {
                    initial
                } else {
                    pulled = (self.pull)(ScanRequest::Frames(self.partition, start, end))?;
                    &pulled
                };
                let through = if let Some(snapshot) = &window.published {
                    let mut range = query.clone();
                    range.start_offset = Some(LogicalOffset::new(start));
                    range.end_offset = end.checked_add(1).map(LogicalOffset::new);
                    if decoder.indexed {
                        visit_indexed_cold_frames(
                            &snapshot.tier,
                            &snapshot.control,
                            &snapshot.payload,
                            &range,
                            self.work,
                            super::query_bounded::IndexedScan::Ranked,
                            |append, frame, ordinals| {
                                let super::query_bounded::FrameInput::Payload(frame) = frame else {
                                    unreachable!("ranked scan requests payloads")
                                };
                                decoder.decode(
                                    append,
                                    &frame,
                                    Some(ordinals),
                                    LayoutMask::ALL,
                                    &mut offer,
                                )
                            },
                        )?;
                    } else {
                        visit_cold_frames(
                            &snapshot.tier,
                            &snapshot.control,
                            &snapshot.payload,
                            &range,
                            self.work,
                            &mut payload,
                            |append, frame, last| {
                                decoder.frame(
                                    append,
                                    frame.as_ref().map(|(f, mask)| (f, *mask)),
                                    last,
                                    &mut offer,
                                )
                            },
                        )?;
                    }
                    snapshot
                        .tier
                        .root()
                        .pages
                        .last()
                        .expect("leased a nonempty root")
                        .last_offset
                } else {
                    let Some(last) = window.appends.last() else {
                        return Err(TelemetryError::CorruptTier(
                            "log scan lost its resident range".into(),
                        ));
                    };
                    for append in &window.appends {
                        if !log_append_tenant_matches(query, &append.tenant) {
                            continue;
                        }
                        for (i, frame) in append.frames.iter().enumerate() {
                            if let ProjectedRead::Page(Some(competitive)) = &payload
                                && !competitive(
                                    frame.max_timestamp_unix_nanos,
                                    append.last_offset.get(),
                                )
                            {
                                continue;
                            }
                            decoder.frame(
                                append,
                                frame_matches_query_bounds(query, frame)
                                    .then_some((frame, LayoutMask::ALL)),
                                i + 1 == append.frames.len(),
                                &mut offer,
                            )?;
                        }
                    }
                    last.last_offset.get()
                };
                if through >= end {
                    break;
                }
                start = through + 1;
            }
        }
        raw.through(u64::MAX, &mut |row| emit(row, None))
    }
}

// Legacy direct rows and indexed appends can coexist. Merge by durable
// offset with only one small direct-row window held by the reader.
struct RawCursor<'a> {
    pull: &'a Pull,
    query: &'a LogQuery,
    end: Option<u64>,
    next: u64,
    page: std::iter::Peekable<std::vec::IntoIter<DurableLog>>,
}

impl RawCursor<'_> {
    fn through(
        &mut self,
        bound: u64,
        emit: &mut dyn FnMut(LogMatch) -> TelemetryResult<()>,
    ) -> TelemetryResult<()> {
        while let Some(end) = self.end {
            if self.next > bound || self.next > end {
                break;
            }
            if self.page.peek().is_none() {
                if ReadAdmission::scan_stopped() {
                    return Err(TelemetryError::QueryWorkerUnavailable(
                        "scan consumer stopped".into(),
                    ));
                }
                let window = (self.pull)(ScanRequest::Records(
                    self.query.topic_partition,
                    self.next,
                    end,
                ))?;
                if window.records.is_empty() {
                    return Err(TelemetryError::InvalidQuery(
                        "log scan lost its direct records".into(),
                    ));
                }
                self.page = window.records.into_iter().peekable();
            }
            if self
                .page
                .peek()
                .is_some_and(|r| r.record_ref.offset.get() > bound)
            {
                break;
            }
            let record = self.page.next().expect("non-empty record window");
            let offset = record.record_ref.offset.get();
            if offset == end {
                self.end = None;
            } else {
                self.next = offset + 1;
            }
            if self.query.matches(&record) {
                emit(LogMatch { record })?;
            }
        }
        Ok(())
    }
}

fn capacity() -> TelemetryError {
    TelemetryError::InvalidQuery("native query capacity exceeded for log scan window".into())
}

struct Decoder<'a, 'c> {
    shard: ShardId,
    work: NativeQueryWorkLimits,
    query: &'a LogQuery,
    window: std::ops::RangeInclusive<u64>,
    typed: bool,
    fields: bool,
    competitive: Option<RankWindow<'c, 'a>>,
    ordered: bool,
    indexed: bool,
    deadline: Option<std::time::Instant>,
    structural: Vec<u8>,
    selected: Vec<u32>,
    reordered: Vec<LogMatch>,
    budget: LogQueryWorkBudget,
}

impl<'a, 'c> Decoder<'a, 'c> {
    fn new(
        shard: ShardId,
        work: NativeQueryWorkLimits,
        query: &'a LogQuery,
        typed: bool,
        fields: bool,
        competitive: Option<RankWindow<'c, 'a>>,
        projection: &ProjectedRead<'_>,
    ) -> Self {
        // Only a supported token shape may exclude entire payloads. Use the
        // original query here, before pinning a scan window's offset bounds.
        let ordered = competitive.is_none() && matches!(projection, ProjectedRead::Forward(_));
        let indexed = (competitive.is_some() || matches!(projection, ProjectedRead::Membership(_)))
            && (query
                .exact_message_token_conjunction()
                .is_some_and(|tokens| !tokens.is_empty())
                || query.exact_message_token_disjunction().is_some()
                || message_token_min_match_shape(&query.predicate).is_some());
        Self {
            indexed,
            shard,
            work,
            query,
            window: 0..=u64::MAX,
            typed,
            competitive,
            ordered,
            fields: fields
                || typed
                || !query.exact_fields.is_empty()
                || !message_predicate_is_message_only(&query.predicate),
            deadline: ReadAdmission::current().map(|read| read.deadline()),
            structural: Vec::new(),
            selected: Vec::new(),
            reordered: Vec::new(),
            budget: LogQueryWorkBudget::new(Some(work)),
        }
    }

    fn check_deadline(&self) -> TelemetryResult<()> {
        if ReadAdmission::scan_stopped() {
            return Err(TelemetryError::QueryWorkerUnavailable(
                "scan consumer stopped".into(),
            ));
        }
        if self
            .deadline
            .is_some_and(|deadline| std::time::Instant::now() >= deadline)
        {
            return Err(TelemetryError::QueryWorkerUnavailable(
                "log scan deadline exceeded".into(),
            ));
        }
        Ok(())
    }

    fn frame(
        &mut self,
        append: &IndexedFrameAppend,
        frame: Option<(&IndexedIngestFrame, LayoutMask)>,
        last: bool,
        emit: Offer<'_>,
    ) -> TelemetryResult<()> {
        if let Some((frame, layouts)) = frame {
            // The indexed cold visitor already supplies its candidate list.
            // Only resident frames need to look it up here.
            if self.indexed {
                self.work.rows(frame.record_count() as usize)?;
                let ordinals = indexed_frame_candidates_for_append(
                    self.query,
                    &frame.index,
                    frame.record_count(),
                    &append.tenant,
                );
                if !ordinals.is_empty() {
                    self.decode(append, frame, Some(ordinals), layouts, emit)?;
                }
                return Ok(());
            }
            self.decode(append, frame, None, layouts, emit)?;
        }
        // Cohorts in one append can be physically interleaved. Only those
        // appends need a bounded reorder buffer, never the whole partition.
        if last && !self.reordered.is_empty() {
            self.reordered
                .sort_unstable_by_key(|m| m.record.record_ref.offset);
            for matched in self.reordered.drain(..) {
                emit(matched, None)?;
            }
            self.budget = LogQueryWorkBudget::new(Some(self.work));
        }
        Ok(())
    }

    fn decode(
        &mut self,
        append: &IndexedFrameAppend,
        frame: &IndexedIngestFrame,
        mut ordinals: Option<Vec<u32>>,
        layouts: LayoutMask,
        emit: Offer<'_>,
    ) -> TelemetryResult<()> {
        self.check_deadline()?;
        self.work.encoded(frame.compressed.len())?;
        self.work.rows(frame.record_count() as usize)?;
        check_log_decoded_bytes(self.work, frame.structural_bytes, "decoded log frame bytes")?;
        crate::structural::pack::prepare_scan_buffer(&mut self.structural, frame, self.work)?;
        crate::ingest_pack::decompress_scan_frame(frame, &mut self.structural)?;
        let structural = self.structural.as_slice();
        crate::structural::validate_structural_query_work_limits(structural, self.work)?;
        let (offsets, timestamps) = decode_structural_positions(structural)?;
        if offsets.len() != frame.record_count() as usize
            || timestamps.len() != offsets.len()
            || offsets
                .iter()
                .any(|o| o.get() >= u64::from(append.record_count))
        {
            return Err(TelemetryError::InvalidBlockEncoding(
                "invalid scan frame positions",
            ));
        }
        let reorder =
            self.ordered && (frame.record_count() != append.record_count || !offsets.is_sorted());
        let n = if let Some(indices) = &mut ordinals {
            normalize_structural_candidate_ordinals(indices);
            if indices.last().is_some_and(|&i| i as usize >= offsets.len()) {
                return Err(TelemetryError::InvalidBlockEncoding(
                    "invalid scan candidate ordinal",
                ));
            }
            indices.len()
        } else {
            offsets.len()
        };
        let templates = decode_structural_templates(structural)?;
        let mut tables = None;
        let mut load_metadata = self.typed || self.query.predicate.needs_typed_severity();
        let mut typed = None;
        // Bound repeated template expansion independently of compressed size.
        let per_row = structural.len().saturating_add(size_of::<DurableLog>());
        let chunk = WINDOW
            .min(self.work.max_winner_records)
            .min((self.work.max_decoded_sidecar_bytes / per_row).max(1));
        // Restrict candidates before decoding messages, competing for rank
        // or charging the reorder buffer. Most frames are wholly visible.
        let check_window = append.first_offset.get() < *self.window.start()
            || append.last_offset.get() > *self.window.end();
        #[cfg(test)]
        observe_frame(self.structural.capacity());
        for start in (0..n).step_by(chunk) {
            self.check_deadline()?;
            self.selected.clear();
            for i in start..(start + chunk).min(n) {
                let ordinal = ordinals.as_ref().map_or(i as u32, |v| v[i]);
                if !layouts.includes(&frame.index, ordinal) {
                    continue;
                }
                if check_window {
                    let offset = append
                        .first_offset
                        .get()
                        .checked_add(offsets[ordinal as usize].get())
                        .ok_or(TelemetryError::OffsetExhausted(self.query.topic_partition))?;
                    if !self.window.contains(&offset) {
                        continue;
                    }
                }
                if self.query.timestamp_matches(timestamps[ordinal as usize]) {
                    self.selected.push(ordinal);
                }
            }
            if self.selected.is_empty() {
                continue;
            }
            // Rank only exact matches. Filter on messages first and compact
            // both vectors in place before materializing the typed fields.
            let mut verified = false;
            let messages = if let Some(competitive) = &mut self.competitive
                && self.query.exact_fields.is_empty()
            {
                let mut messages = decode_structural_messages_with_embedded_index_and_templates(
                    structural,
                    &self.selected,
                    &frame.index,
                    &templates,
                )?;
                verified = rank::Positions {
                    query: self.query,
                    base: append.first_offset.get(),
                    offsets: &offsets,
                    timestamps: &timestamps,
                }
                .select(
                    &mut competitive.candidates,
                    &mut self.selected,
                    &mut messages,
                    competitive.scores,
                )?;
                if messages.is_empty() {
                    continue;
                }
                Some(messages)
            } else {
                None
            };
            if self.fields && tables.is_none() {
                tables = Some(decode_structural_attribute_tables(structural)?);
            }
            if load_metadata {
                typed = decode_structural_typed_metadata(structural, offsets.len())?;
                load_metadata = false;
            }
            let rows = decode_structural_records_with_cached_frame_data_and_fields(
                structural,
                &self.selected,
                &frame.index,
                &templates,
                &offsets,
                &timestamps,
                self.typed,
                self.fields,
                messages.as_deref(),
                typed.as_ref().map(|(packed, _)| packed),
                tables.as_ref(),
                None,
            )?;
            for (index, decoded) in rows.into_iter().enumerate() {
                let record = LogStripe::decoded_frame_record(
                    self.shard, self.query, append, frame, decoded,
                )?;
                // A candidate ordinal alone is never an exact match.
                let eligible = if verified {
                    self.query.matches_index_bounds(&record)
                } else {
                    self.query.matches(&record)
                };
                if !eligible {
                    continue;
                }
                let matched = LogMatch { record };
                if reorder {
                    self.work.winners(self.reordered.len().saturating_add(1))?;
                    self.budget.replace(None, &matched.record, 0)?;
                    self.reordered.push(matched);
                } else {
                    let score = messages
                        .as_ref()
                        .and(self.competitive.as_ref())
                        .map(|window| window.scores[index]);
                    emit(matched, score)?;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
thread_local! {
    static SCAN_COUNTS: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}

#[cfg(test)]
fn observe_frame(bytes: usize) {
    SCAN_COUNTS.with(|counts| {
        let (visits, peak) = counts.get();
        counts.set((visits + 1, peak.max(bytes)));
    });
}

#[cfg(test)]
pub(crate) fn take_scan_counts() -> (usize, usize) {
    SCAN_COUNTS.with(std::cell::Cell::take)
}
