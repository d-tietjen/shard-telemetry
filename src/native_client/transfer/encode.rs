//! Select a representable slice before sending anything. Successful candidates
//! keep their original compressed bytes through transmission and retries.

use super::*;
use crate::ingest_pack::{
    IndexedIngestFrame, compress_structural, prepare_single_cohort_ingest_pack,
};
use crate::native_protocol::compact::ColumnBatch;
use crate::structural::{pack::Packer, typed_expansion};
use crate::{
    NativePartitionAppend, NativeQueryWorkLimits, StructuralRecordView, TelemetryEnvelope,
    TelemetryError, TelemetrySignal, encode_indexed_structural_records,
};

pub(super) struct Candidate<'a> {
    pub(super) routed: &'a RoutedLogs<'a>,
    pub(super) options: &'a NativeLogTransferConfig,
    pub(super) peer: Peer,
    pub(super) partition: TopicPartition,
    pub(super) budget: usize,
}

fn codec(error: TelemetryError) -> NativeClientError {
    NativeClientError::new(error.to_string())
}

impl Candidate<'_> {
    pub(super) fn frame(
        &self,
        start: usize,
        mut count: usize,
        id: u128,
        deadline: Instant,
    ) -> Result<Option<(NativeFrame, bool, usize)>, NativeClientError> {
        // The conversion allowance includes expanded static literals and typed
        // values. Reserve 16x that input for conversion, indexing, compression
        // and final framing. The other half belongs to the bounded page packer.
        if Instant::now() >= deadline {
            return Err(expired());
        }
        let Ok(rows) = self.routed.rows(start..start + count, self.budget / 32) else {
            return Ok(None);
        };
        count = rows.len();
        // A smaller prefix has the same ordinals and definitions. Borrow
        // the already paid rows instead of rendering their arguments again.
        loop {
            if Instant::now() >= deadline {
                return Err(expired());
            }
            if let Some((frame, typed)) = self.encode(&rows[..count], id)? {
                return Ok(Some((frame, typed, count)));
            }
            if count == 1 {
                return Ok(None);
            }
            count = count.div_ceil(2);
        }
    }

    fn encode(
        &self,
        rows: &[impl StructuralRecordView],
        id: u128,
    ) -> Result<Option<(NativeFrame, bool)>, NativeClientError> {
        let frame_limit = self
            .options
            .max_frame_bytes
            .min(MAX_NATIVE_FRAME_BYTES + NATIVE_FRAME_HEADER_BYTES)
            .min(self.budget / 8);
        let (payload, typed) = if let Some(mut allowance) = self.peer.columns {
            allowance.frame = allowance.frame.min(frame_limit);
            let Some(result) = self.columns(rows, allowance)? else {
                return Ok(None);
            };
            result
        } else {
            let prepared = match prepare_single_cohort_ingest_pack(rows, self.routed.cohort()) {
                Err(TelemetryError::RecordTooLarge) => return Ok(None),
                result => result.map_err(codec)?,
            };
            let envelope = TelemetryEnvelope::new(
                TelemetrySignal::Logs,
                Arc::clone(&self.options.tenant),
                rows.len() as u32,
                &[][..],
                prepared.payload,
            )
            .map_err(codec)?;
            let durable = match envelope.encoded_len() {
                Err(TelemetryError::TelemetryEnvelopeTooLarge) => return Ok(None),
                result => result.map_err(codec)?,
            };
            // STB1 prefix, topic ID, partition ID and both length words.
            let wire = NATIVE_FRAME_HEADER_BYTES + 36 + durable + prepared.transient_context.len();
            if wire > frame_limit {
                return Ok(None);
            }
            let batch = NativeTelemetryBatch {
                partitions: vec![NativePartitionAppend {
                    topic_partition: self.partition,
                    envelope,
                    transient_context: Some(prepared.transient_context.into()),
                }],
            };
            (batch.encode_native_append()?, false)
        };
        Ok(Some((
            NativeFrame::request(NativeOpcode::Append, id, payload)?,
            typed,
        )))
    }

    fn columns(
        &self,
        rows: &[impl StructuralRecordView],
        allowance: Allowance,
    ) -> Result<Option<(Vec<u8>, bool)>, NativeClientError> {
        let indexed = match encode_indexed_structural_records(rows) {
            Err(TelemetryError::RecordTooLarge) => return Ok(None),
            result => result.map_err(codec)?,
        };
        let (typed, expanded) = typed_expansion(&indexed.structural).map_err(codec)?;
        // A larger sender window cannot raise the storage reader's page
        // limit. Keep a single large row eligible for the plain format.
        if self.options.prefer_typed_pages
            && rows.len() > 1
            && typed > 0
            && expanded.max(indexed.structural.len()) > crate::structural::pack::MAX_FRAME
        {
            return Ok(None);
        }
        let retained = indexed
            .structural
            .capacity()
            .saturating_add(indexed.embedded_index.capacity())
            .saturating_add(indexed.index.cache_bytes())
            .saturating_add(typed)
            .saturating_add(zstd::zstd_safe::compress_bound(indexed.structural.len()));
        if retained > self.budget / 4
            || indexed.structural.len() > MAX_NATIVE_FRAME_BYTES
            || typed > MAX_NATIVE_FRAME_BYTES
        {
            return Ok(None);
        }
        let min = rows
            .iter()
            .map(StructuralRecordView::structural_timestamp_unix_nanos)
            .min()
            .expect("nonempty slice");
        let max = rows
            .iter()
            .map(StructuralRecordView::structural_timestamp_unix_nanos)
            .max()
            .expect("nonempty slice");
        let frame = IndexedIngestFrame {
            frame_id: 0,
            cohort: self.routed.cohort(),
            structural_bytes: indexed.structural.len(),
            min_timestamp_unix_nanos: min,
            max_timestamp_unix_nanos: max,
            compressed: compress_structural(&indexed.structural)
                .map_err(codec)?
                .into(),
            templates: None,
            index: Arc::new(indexed.index),
        };
        let plain = ColumnBatch {
            partition: self.partition.partition_id.get(),
            tenant: &self.options.tenant,
            rows: rows.len() as u32,
            cohort: frame.cohort,
            min,
            max,
            expanded: frame.structural_bytes,
            index: indexed.embedded_index_bytes,
            typed,
            compressed: &frame.compressed,
            dictionary: &[],
        };
        let scratch = self.budget / 2;
        let mut packer = Packer::with_pages(
            scratch,
            NativeQueryWorkLimits::for_fragment(scratch as u64, 1),
        );
        if let Some(page) = packer
            .transfer_page(&frame, &indexed.structural)
            .map_err(codec)?
        {
            let candidate = ColumnBatch {
                dictionary: page.dictionary,
                compressed: page.compressed,
                expanded: page.expanded,
                ..plain
            };
            if candidate.charge(allowance).is_ok() {
                return Ok(Some((candidate.encode()?, true)));
            }
        }
        if plain.charge(allowance).is_err() {
            return Ok(None);
        }
        Ok(Some((plain.encode()?, false)))
    }
}
