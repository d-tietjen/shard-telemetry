use std::cell::RefCell;
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

mod bounded_decompression;
mod bounded_frames;
#[cfg(unix)]
mod recovery_decompression;
#[cfg(unix)]
mod recovery_index;
#[cfg(unix)]
mod recovery_messages;
#[cfg(unix)]
mod recovery_metadata;
#[cfg(unix)]
mod recovery_offsets;
#[cfg(unix)]
mod recovery_packed_metadata;
#[cfg(unix)]
mod recovery_sections;
#[cfg(unix)]
mod recovery_timestamps;
pub(crate) use bounded_decompression::{FrameDecompressionLimits, FrameWork};
pub(crate) use bounded_frames::{
    IndexedFramePreparationLimits, PreparedIndexedIngestFrames, RetainedIndexedFrameError,
    prepare_indexed_ingest_frames_until,
};
#[cfg(unix)]
pub use recovery_decompression::{
    PreparedRecoveredLogFrame, RetainedRecoveredLogFrameError, decompress_recovered_log_frame_until,
};
#[cfg(unix)]
pub use recovery_index::{
    PreparedRecoveredStructuralIndex, RecoveredStructuralIndexLimits,
    RecoveredStructuralIndexUsage, RetainedRecoveredStructuralIndexError,
};
#[cfg(unix)]
pub use recovery_messages::{
    PreparedRecoveredMessages, RecoveredMessageBytes, RecoveredMessageLimits,
    RecoveredMessageUsage, RetainedRecoveredMessageError,
};
#[cfg(unix)]
pub use recovery_metadata::{
    PreparedRecoveredStructuralMetadataBytes, RecoveredStructuralMetadataByteUsage,
    RetainedRecoveredStructuralMetadataByteError,
};
#[cfg(unix)]
pub use recovery_offsets::{
    PreparedRecoveredStructuralOffsets, RecoveredStructuralOffsetLimits,
    RecoveredStructuralOffsetUsage, RetainedRecoveredStructuralOffsetError,
};
#[cfg(unix)]
pub use recovery_packed_metadata::{
    PreparedRecoveredPackedMetadata, RecoveredPackedInput, RecoveredPackedMetadataLimits,
    RecoveredPackedMetadataUsage, RecoveredPackedNode, RecoveredPackedNodeKind,
    RecoveredPackedRecord, RecoveredPackedRejection, RecoveredPackedValue,
    RetainedRecoveredPackedMetadataError,
};
#[cfg(unix)]
pub use recovery_sections::{
    PreparedRecoveredStructuralSections, RecoveredStructuralSection,
    RecoveredStructuralSectionLimits, RecoveredStructuralSectionUsage,
    RetainedRecoveredStructuralSectionError,
};

#[cfg(unix)]
pub use recovery_timestamps::{
    PreparedRecoveredStructuralTimestamps, RecoveredStructuralTimestampLimits,
    RecoveredStructuralTimestampUsage, RetainedRecoveredStructuralTimestampError,
};

use bytes::Bytes;
use shard_stream_core::LogicalOffset;

use crate::{
    CompressionCohortId, DecodedStructuralRecord, EmbeddedFrameIndex, OtlpLogEvent,
    StructuralLogMetadataRef, StructuralRecordView, TelemetryError, TelemetryResult,
    decode_embedded_frame_index, decode_structural_block, decode_structural_records,
    encoding_work::EncodeError, structural::decode_embedded_frame_index_section,
};

const INGEST_PACK_MAGIC: &[u8; 4] = b"SLW1";
const INGEST_PACK_HEADER_BYTES: usize = 12;
const INGEST_GROUP_HEADER_BYTES: usize = 40;
const TRANSIENT_PACK_MAGIC: &[u8; 4] = b"SLT1";
const TRANSIENT_PACK_HEADER_BYTES: usize = 8;
const TRANSIENT_GROUP_HEADER_BYTES: usize = 20;
const INGEST_PACK_ZSTD_LEVEL: i32 = 1;
const MAX_INGEST_STRUCTURAL_BYTES: usize = 64 * 1024 * 1024;

thread_local! {
    static INGEST_COMPRESSOR: RefCell<zstd::bulk::Compressor<'static>> =
        RefCell::new(zstd::bulk::Compressor::new(INGEST_PACK_ZSTD_LEVEL)
            .expect("ingest zstd level is valid"));
    static INGEST_DECOMPRESSOR: RefCell<zstd::bulk::Decompressor<'static>> =
        RefCell::new(zstd::bulk::Decompressor::new()
            .expect("ingest zstd decompressor initializes"));
}

struct IngestRecordView<'a> {
    ordinal: u32,
    event: &'a OtlpLogEvent,
}

impl StructuralRecordView for IngestRecordView<'_> {
    fn structural_offset(&self) -> LogicalOffset {
        LogicalOffset::new(u64::from(self.ordinal))
    }

    fn structural_timestamp_unix_nanos(&self) -> u64 {
        self.event.timestamp_unix_nanos
    }

    fn structural_message(&self) -> &str {
        &self.event.message
    }

    fn structural_field_count(&self) -> usize {
        self.event.fields.len()
    }

    fn structural_field(&self, index: usize) -> Option<(&str, &str)> {
        self.event
            .fields
            .get(index)
            .map(|field| (field.key.as_ref(), field.value.as_ref()))
    }

    fn structural_log_metadata(&self) -> Option<StructuralLogMetadataRef<'_>> {
        let event = self.event;
        crate::structural::typed_metadata_ref(
            event.observed_timestamp_unix_nanos,
            event.body.as_ref(),
            &event.attributes,
            &event.resource,
            &event.scope,
            event.severity_number,
            &event.severity_text,
            event.dropped_attributes_count,
            event.flags,
            event.trace_id,
            event.span_id,
            &event.event_name,
        )
    }
}

pub(crate) struct PreparedIngestPack {
    pub(crate) payload: Vec<u8>,
    /// Process-local query-index context for the live durable sink.
    ///
    /// The authoritative payload remains `payload`; this sidecar is only
    /// forwarded until the owner stripe indexes the append and is omitted
    /// during recovery.
    pub(crate) transient_context: Vec<u8>,
}

#[derive(Debug, Clone)]
pub(crate) struct IndexedIngestFrame {
    pub(crate) frame_id: u64,
    pub(crate) cohort: CompressionCohortId,
    pub(crate) structural_bytes: usize,
    pub(crate) min_timestamp_unix_nanos: u64,
    pub(crate) max_timestamp_unix_nanos: u64,
    pub(crate) compressed: Bytes,
    pub(crate) templates: Option<Arc<crate::structural::pack::Templates>>,
    pub(crate) index: Arc<EmbeddedFrameIndex>,
}

impl IndexedIngestFrame {
    // The verified index owns the count. Keeping a second copy would grow
    // the WAL admission charge even when no pack dictionary is attached.
    pub(crate) fn record_count(&self) -> u32 {
        self.index.record_count()
    }
}

#[cfg(test)]
pub(crate) fn encode_ingest_pack(events: &[OtlpLogEvent]) -> TelemetryResult<Vec<u8>> {
    prepare_ingest_pack(events).map(|prepared| prepared.payload)
}

pub(crate) fn prepare_ingest_pack(events: &[OtlpLogEvent]) -> TelemetryResult<PreparedIngestPack> {
    let mut payload = Vec::new();
    let transient_context = append_ingest_pack(&mut payload, events, usize::MAX)?;
    Ok(PreparedIngestPack {
        payload,
        transient_context,
    })
}

pub(crate) fn append_ingest_pack(
    out: &mut Vec<u8>,
    events: &[OtlpLogEvent],
    limit: usize,
) -> TelemetryResult<Vec<u8>> {
    let record_count = u32::try_from(events.len()).map_err(|_| TelemetryError::RecordTooLarge)?;
    if let Some(cohort) = events.first().map(|event| event.compression_cohort)
        && events
            .iter()
            .all(|event| event.compression_cohort == cohort)
    {
        let records = events
            .iter()
            .enumerate()
            .map(|(ordinal, event)| {
                Ok(IngestRecordView {
                    ordinal: u32::try_from(ordinal).map_err(|_| TelemetryError::RecordTooLarge)?,
                    event,
                })
            })
            .collect::<TelemetryResult<Vec<_>>>()?;
        return append_single_cohort_ingest_pack(out, &records, cohort, limit);
    }
    let mut cohorts = BTreeMap::<CompressionCohortId, Vec<IngestRecordView<'_>>>::new();
    for (ordinal, event) in events.iter().enumerate() {
        cohorts
            .entry(event.compression_cohort)
            .or_default()
            .push(IngestRecordView {
                ordinal: u32::try_from(ordinal).map_err(|_| TelemetryError::RecordTooLarge)?,
                event,
            });
    }
    append_groups(
        out,
        record_count,
        cohorts.iter().map(|(&id, rows)| (id, rows.as_slice())),
        cohorts.len(),
        limit,
        false,
    )
    .map_err(EncodeError::into_telemetry)
}

pub(crate) fn prepare_single_cohort_ingest_pack<R: StructuralRecordView>(
    records: &[R],
    cohort: CompressionCohortId,
) -> TelemetryResult<PreparedIngestPack> {
    let mut payload = Vec::new();
    let transient_context =
        append_single_cohort_ingest_pack(&mut payload, records, cohort, usize::MAX)?;
    Ok(PreparedIngestPack {
        payload,
        transient_context,
    })
}

pub(crate) fn append_single_cohort_ingest_pack<R: StructuralRecordView>(
    out: &mut Vec<u8>,
    records: &[R],
    cohort: CompressionCohortId,
    limit: usize,
) -> TelemetryResult<Vec<u8>> {
    append_single_cohort_with_cause(out, records, cohort, limit)
        .map_err(EncodeError::into_telemetry)
}

pub(crate) fn append_single_cohort_with_cause<R: StructuralRecordView>(
    out: &mut Vec<u8>,
    records: &[R],
    cohort: CompressionCohortId,
    limit: usize,
) -> Result<Vec<u8>, EncodeError> {
    let count = u32::try_from(records.len()).map_err(|_| TelemetryError::RecordTooLarge)?;
    let group = (!records.is_empty()).then_some((cohort, records));
    append_groups(
        out,
        count,
        group.into_iter(),
        usize::from(!records.is_empty()),
        limit,
        false,
    )
}

#[cfg(feature = "eden-logger")]
pub(crate) fn append_object_projection(
    out: &mut Vec<u8>,
    records: &[impl StructuralRecordView],
    cohort: CompressionCohortId,
    limit: usize,
) -> Result<Vec<u8>, EncodeError> {
    let count = u32::try_from(records.len()).map_err(|_| EncodeError::FormatLimit)?;
    append_groups(out, count, [(cohort, records)].into_iter(), 1, limit, true)
}

// A single prepaid vector replaces the per-cohort tree and its growing
// row lists. Original ordinals keep mixed-cohort reads in submission order.
pub(crate) fn append_object_logs(
    out: &mut Vec<u8>,
    events: &[OtlpLogEvent],
    mut limit: usize,
) -> TelemetryResult<Vec<u8>> {
    let count = u32::try_from(events.len()).map_err(|_| TelemetryError::RecordTooLarge)?;
    let mut rows = crate::encoding_work::object::reserve(events.len(), &mut limit)?;
    rows.extend(
        events
            .iter()
            .enumerate()
            .map(|(ordinal, event)| IngestRecordView {
                ordinal: ordinal as u32,
                event,
            }),
    );
    rows.sort_unstable_by_key(|r| (r.event.compression_cohort, r.ordinal));
    let groups = || rows.chunk_by(|a, b| a.event.compression_cohort == b.event.compression_cohort);
    append_groups(
        out,
        count,
        groups().map(|g| (g[0].event.compression_cohort, g)),
        groups().count(),
        limit,
        true,
    )
    .map_err(EncodeError::into_telemetry)
}

// Both single and mixed cohorts append into the caller's final buffer.
// The transient index has a separate lifetime from the durable bytes.
fn append_groups<'a, R: StructuralRecordView + 'a>(
    encoded: &mut Vec<u8>,
    record_count: u32,
    groups: impl Iterator<Item = (CompressionCohortId, &'a [R])>,
    group_count: usize,
    limit: usize,
    object: bool,
) -> Result<Vec<u8>, EncodeError> {
    let group_count = u16::try_from(group_count).map_err(|_| TelemetryError::RecordTooLarge)?;
    if object && limit < INGEST_PACK_HEADER_BYTES + TRANSIENT_PACK_HEADER_BYTES {
        return Err(EncodeError::Capacity);
    }
    let start = encoded.len();
    encoded
        .try_reserve_exact(INGEST_PACK_HEADER_BYTES)
        .map_err(|_| EncodeError::Capacity)?;
    encoded.extend_from_slice(INGEST_PACK_MAGIC);
    encoded.extend_from_slice(&record_count.to_le_bytes());
    encoded.extend_from_slice(&group_count.to_le_bytes());
    encoded.extend_from_slice(&0_u16.to_le_bytes());
    let mut context = Vec::with_capacity(TRANSIENT_PACK_HEADER_BYTES);
    context.extend_from_slice(TRANSIENT_PACK_MAGIC);
    context.extend_from_slice(&group_count.to_le_bytes());
    context.extend_from_slice(&0_u16.to_le_bytes());
    for (cohort, rows) in groups {
        append_ingest_group(
            encoded,
            &mut context,
            cohort,
            rows,
            limit,
            group_count == 1,
            object,
        )?;
    }
    if encoded.len() - start > crate::native_protocol::MAX_NATIVE_FRAME_BYTES
        || context.len() > crate::native_protocol::MAX_NATIVE_FRAME_BYTES
    {
        return Err(EncodeError::FormatLimit);
    }
    Ok(context)
}

pub(crate) fn compress_structural_into(
    structural: &[u8],
    out: &mut Vec<u8>,
) -> TelemetryResult<()> {
    out.clear();
    out.try_reserve_exact(zstd::zstd_safe::compress_bound(structural.len()))
        .map_err(|_| TelemetryError::RecordTooLarge)?;
    INGEST_COMPRESSOR.with_borrow_mut(|compressor| {
        compressor
            .compress_to_buffer(structural, out)
            .map(|_| ())
            .map_err(|error| TelemetryError::CompressionFailed(error.to_string()))
    })
}

pub(crate) fn compress_structural(structural: &[u8]) -> TelemetryResult<Vec<u8>> {
    INGEST_COMPRESSOR.with_borrow_mut(|compressor| {
        compressor
            .compress(structural)
            .map_err(|error| TelemetryError::CompressionFailed(error.to_string()))
    })
}

fn append_ingest_group<R: StructuralRecordView>(
    encoded: &mut Vec<u8>,
    transient_context: &mut Vec<u8>,
    cohort: CompressionCohortId,
    records: &[R],
    limit: usize,
    single: bool,
    object: bool,
) -> Result<(), EncodeError> {
    let live = encoded
        .capacity()
        .saturating_add(transient_context.capacity());
    let work = crate::encoding_work::remaining(limit, live).map_err(EncodeError::workspace)?;
    let (structural, transient_index) = if object {
        crate::structural::object::encode(records, work)?
    } else {
        let block = crate::structural::encode_indexed_records_with_limit(records, work)?;
        (block.structural, block.embedded_index)
    };
    let structural_len = structural.len();
    if structural_len > MAX_INGEST_STRUCTURAL_BYTES {
        return Err(EncodeError::FormatLimit);
    }
    let room = crate::encoding_work::remaining(
        work,
        structural
            .capacity()
            .saturating_add(transient_index.capacity()),
    )
    .map_err(EncodeError::workspace)?;
    let compressed = if object {
        crate::encoding_work::object::frame(&structural, room)
    } else {
        INGEST_COMPRESSOR.with_borrow_mut(|codec| {
            crate::encoding_work::compressed(
                &structural,
                codec,
                room,
                crate::encoding_work::Prefix::None,
            )
        })
    }
    .map_err(EncodeError::workspace)?;
    drop(structural);
    let rows = u32::try_from(records.len()).map_err(|_| TelemetryError::RecordTooLarge)?;
    let payload_bytes = INGEST_GROUP_HEADER_BYTES.saturating_add(compressed.len());
    let context_bytes = TRANSIENT_GROUP_HEADER_BYTES.saturating_add(transient_index.len());
    // A single cohort knows the final size. Mixed packs keep geometrical
    // growth until the current pair of buffers approaches the slot ceiling.
    let total = encoded
        .len()
        .saturating_add(payload_bytes)
        .saturating_add(transient_context.len())
        .saturating_add(context_bytes);
    if total > limit {
        return Err(EncodeError::Capacity);
    }
    // During growth both old buffers and the two source slices are live.
    if object
        && total
            .saturating_add(live)
            .saturating_add(compressed.capacity())
            .saturating_add(transient_index.capacity())
            > limit
    {
        return Err(EncodeError::Capacity);
    }
    if object || single || total > limit / 2 {
        encoded
            .try_reserve_exact(payload_bytes)
            .map_err(|_| EncodeError::Capacity)?;
        transient_context
            .try_reserve_exact(context_bytes)
            .map_err(|_| EncodeError::Capacity)?;
    }
    append_transient_group(
        transient_context,
        cohort,
        rows,
        structural_len,
        &transient_index,
    )?;
    let min_timestamp_unix_nanos = records
        .iter()
        .map(StructuralRecordView::structural_timestamp_unix_nanos)
        .min()
        .expect("ingest cohort groups are nonempty");
    let max_timestamp_unix_nanos = records
        .iter()
        .map(StructuralRecordView::structural_timestamp_unix_nanos)
        .max()
        .expect("ingest cohort groups are nonempty");
    append_encoded_group(
        encoded,
        cohort,
        rows,
        structural_len,
        &compressed,
        min_timestamp_unix_nanos,
        max_timestamp_unix_nanos,
    )
    .map_err(EncodeError::from)
}

fn append_transient_group(
    out: &mut Vec<u8>,
    cohort: CompressionCohortId,
    rows: u32,
    structural_bytes: usize,
    index: &[u8],
) -> TelemetryResult<()> {
    let word = |value: usize| u32::try_from(value).map_err(|_| TelemetryError::RecordTooLarge);
    out.extend_from_slice(&cohort.get().to_le_bytes());
    out.extend_from_slice(&rows.to_le_bytes());
    out.extend_from_slice(&word(structural_bytes)?.to_le_bytes());
    out.extend_from_slice(&word(index.len())?.to_le_bytes());
    out.extend_from_slice(index);
    Ok(())
}

fn append_encoded_group(
    out: &mut Vec<u8>,
    cohort: CompressionCohortId,
    rows: u32,
    structural_bytes: usize,
    compressed: &[u8],
    min: u64,
    max: u64,
) -> TelemetryResult<()> {
    let word = |value: usize| u32::try_from(value).map_err(|_| TelemetryError::RecordTooLarge);
    out.extend_from_slice(&cohort.get().to_le_bytes());
    out.extend_from_slice(&rows.to_le_bytes());
    out.extend_from_slice(&word(structural_bytes)?.to_le_bytes());
    out.extend_from_slice(&word(compressed.len())?.to_le_bytes());
    out.extend_from_slice(&payload_checksum(compressed).to_le_bytes());
    out.extend_from_slice(&min.to_le_bytes());
    out.extend_from_slice(&max.to_le_bytes());
    out.extend_from_slice(compressed);
    Ok(())
}

/// Wrap a verified native column transfer in the existing, self-contained WAL
/// representation. Original compressed frames are forwarded byte for byte.
pub(crate) fn single_encoded_group(
    cohort: CompressionCohortId,
    rows: u32,
    structural: &[u8],
    compressed: &[u8],
    min: u64,
    max: u64,
) -> TelemetryResult<PreparedIngestPack> {
    let (_, index) = crate::structural::structural_embedded_index_range(structural)?;
    let mut payload =
        Vec::with_capacity(INGEST_PACK_HEADER_BYTES + INGEST_GROUP_HEADER_BYTES + compressed.len());
    payload.extend_from_slice(INGEST_PACK_MAGIC);
    payload.extend_from_slice(&rows.to_le_bytes());
    payload.extend_from_slice(&1_u16.to_le_bytes());
    payload.extend_from_slice(&0_u16.to_le_bytes());
    append_encoded_group(
        &mut payload,
        cohort,
        rows,
        structural.len(),
        compressed,
        min,
        max,
    )?;
    let mut transient_context = Vec::with_capacity(
        TRANSIENT_PACK_HEADER_BYTES + TRANSIENT_GROUP_HEADER_BYTES + index.len(),
    );
    transient_context.extend_from_slice(TRANSIENT_PACK_MAGIC);
    transient_context.extend_from_slice(&1_u16.to_le_bytes());
    transient_context.extend_from_slice(&0_u16.to_le_bytes());
    append_transient_group(
        &mut transient_context,
        cohort,
        rows,
        structural.len(),
        &structural[index],
    )?;
    Ok(PreparedIngestPack {
        payload,
        transient_context,
    })
}

pub(crate) fn validate_ingest_pack(
    payload: &[u8],
    expected_record_count: u32,
) -> TelemetryResult<()> {
    validate_publishable_ingest_pack(payload, expected_record_count, None, None, 0, 0)
}

/// Declared charge for the input, the decoded index, seal scratch and
/// descriptors. Compute it from durable lengths, including on replay, before
/// materializing a second representation. Structural bytes include the index.
pub(crate) fn log_append_work(
    tenant: usize,
    frames: usize,
    payload: usize,
    structural: usize,
) -> usize {
    tenant
        .saturating_mul(2)
        .saturating_add(std::mem::size_of::<crate::stripe::IndexedFrameAppend>() * 2)
        .saturating_add(frames.saturating_mul(
            INGEST_GROUP_HEADER_BYTES
                + std::mem::size_of::<IndexedIngestFrame>()
                + std::mem::size_of::<crate::TierBlockEntry>()
                + std::mem::size_of::<EmbeddedFrameIndex>(),
        ))
        .saturating_add(payload)
        .saturating_add(structural.saturating_mul(3))
}

/// The WAL cannot split a single append at a frame boundary after admission.
pub(crate) fn validate_publishable_ingest_pack(
    payload: &[u8],
    expected_record_count: u32,
    limits: Option<crate::NativeQueryWorkLimits>,
    tier: Option<crate::ObjectTierConfig>,
    tenant_bytes: usize,
    pending_work: usize,
) -> TelemetryResult<()> {
    if let Some(limits) = limits {
        limits.encoded(payload.len())?;
        limits.rows(expected_record_count as usize)?;
    }
    let mut cursor = IngestPackCursor::new(payload, expected_record_count)?;
    let headers = INGEST_PACK_HEADER_BYTES + cursor.group_count * INGEST_GROUP_HEADER_BYTES;
    let compressed = payload.len().saturating_sub(headers);
    if let Some(tier) = tier
        && (cursor.group_count > tier.max_blocks_per_group
            || compressed as u64 > tier.max_group_payload_bytes)
    {
        return Err(TelemetryError::InvalidConfig(
            "one log append exceeds the object-tier group limit",
        ));
    }
    let mut structural_bytes = 0_usize;
    for _ in 0..cursor.group_count {
        let group = cursor.next_group()?;
        structural_bytes = structural_bytes.saturating_add(group.structural_bytes);
        if let Some(limits) = limits {
            limits.metric_values(structural_bytes)?;
        }
        validate_group(&group)?;
    }
    if let Some(cap) = tier.and_then(|tier| tier.log_pack_work_bytes) {
        let work = log_append_work(
            tenant_bytes,
            cursor.group_count,
            compressed,
            structural_bytes,
        );
        if work > cap / 2 || work > cap.saturating_sub(pending_work) {
            return Err(TelemetryError::InvalidConfig(
                "pending appends exceed the log pack work allowance",
            ));
        }
    }
    cursor.finish()
}

pub(crate) fn decode_ingest_pack(payload: &[u8]) -> TelemetryResult<Vec<OtlpLogEvent>> {
    let expected_record_count = payload
        .get(4..8)
        .and_then(|bytes| bytes.try_into().ok())
        .map(u32::from_le_bytes)
        .ok_or(TelemetryError::InvalidBlockEncoding(
            "compressed ingest pack header is truncated",
        ))?;
    let mut cursor = IngestPackCursor::new(payload, expected_record_count)?;
    let mut events = Vec::with_capacity(expected_record_count as usize);
    for _ in 0..cursor.group_count {
        let group = cursor.next_group()?;
        validate_group(&group)?;
        let structural = INGEST_DECOMPRESSOR.with_borrow_mut(|decompressor| {
            decompressor
                .decompress(group.compressed, group.structural_bytes)
                .map_err(|error| TelemetryError::CompressionFailed(error.to_string()))
        })?;
        if structural.len() != group.structural_bytes {
            return Err(TelemetryError::InvalidBlockEncoding(
                "compressed ingest structural length mismatch",
            ));
        }
        let records = decode_structural_block(&structural)?;
        if records.len() != group.record_count {
            return Err(TelemetryError::InvalidBlockEncoding(
                "compressed ingest group record count mismatch",
            ));
        }
        for record in records {
            let ordinal =
                u32::try_from(record.offset.get()).map_err(|_| TelemetryError::RecordTooLarge)?;
            if ordinal >= expected_record_count {
                return Err(TelemetryError::InvalidBlockEncoding(
                    "compressed ingest ordinal is out of range",
                ));
            }
            events.push((
                ordinal,
                OtlpLogEvent {
                    timestamp_unix_nanos: record.timestamp_unix_nanos,
                    observed_timestamp_unix_nanos: record.observed_timestamp_unix_nanos,
                    body: record.body,
                    message: record.message,
                    fields: record.fields,
                    attributes: record.attributes,
                    resource: record.resource,
                    scope: record.scope,
                    severity_number: record.severity_number,
                    severity_text: record.severity_text,
                    dropped_attributes_count: record.dropped_attributes_count,
                    flags: record.flags,
                    trace_id: record.trace_id,
                    span_id: record.span_id,
                    event_name: record.event_name,
                    compression_cohort: group.cohort,
                },
            ));
        }
    }
    cursor.finish()?;
    events.sort_unstable_by_key(|(ordinal, _)| *ordinal);
    if events.len() != expected_record_count as usize
        || events
            .iter()
            .enumerate()
            .any(|(expected, (ordinal, _))| *ordinal as usize != expected)
    {
        return Err(TelemetryError::InvalidBlockEncoding(
            "compressed ingest ordinals are not contiguous",
        ));
    }
    Ok(events.into_iter().map(|(_, event)| event).collect())
}

pub(crate) fn object_frame_count(
    payload: &[u8],
    context: &[u8],
    expected: u32,
) -> TelemetryResult<usize> {
    let cursor = IngestPackCursor::new(payload, expected)?;
    TransientPackCursor::new(context, cursor.group_count)?;
    Ok(cursor.group_count)
}

pub(crate) fn decode_indexed_ingest_frames(
    payload: Bytes,
    transient_context: Option<&[u8]>,
    expected_record_count: u32,
) -> TelemetryResult<Vec<IndexedIngestFrame>> {
    decode_indexed_ingest_frames_inner(payload, transient_context, expected_record_count, true)
}

/// Decodes a live append whose complete ingest pack was already validated by
/// the durable sink factory. The immutable payload is forwarded unchanged
/// after validation, so hashing every compressed group again only duplicates
/// CPU work on the live path. Recovery continues through
/// [`decode_indexed_ingest_frames`] and validates the persisted bytes.
pub(crate) fn decode_indexed_ingest_frames_after_validation(
    payload: Bytes,
    transient_context: Option<&[u8]>,
    expected_record_count: u32,
) -> TelemetryResult<Vec<IndexedIngestFrame>> {
    decode_indexed_ingest_frames_inner(payload, transient_context, expected_record_count, false)
}

fn decode_indexed_ingest_frames_inner(
    payload: Bytes,
    transient_context: Option<&[u8]>,
    expected_record_count: u32,
    validate_checksums: bool,
) -> TelemetryResult<Vec<IndexedIngestFrame>> {
    let mut cursor = IngestPackCursor::new(&payload, expected_record_count)?;
    let mut transient = transient_context
        .filter(|context| context.starts_with(TRANSIENT_PACK_MAGIC))
        .map(|context| TransientPackCursor::new(context, cursor.group_count))
        .transpose()?;
    let mut frames = Vec::with_capacity(cursor.group_count);
    for _ in 0..cursor.group_count {
        let group = cursor.next_group()?;
        if validate_checksums {
            validate_group(&group)?;
        } else if group.record_count == 0
            || group.structural_bytes == 0
            || group.structural_bytes > MAX_INGEST_STRUCTURAL_BYTES
            || group.min_timestamp_unix_nanos > group.max_timestamp_unix_nanos
        {
            return Err(TelemetryError::InvalidBlockEncoding(
                "invalid compressed ingest group",
            ));
        }
        let index = if let Some(transient) = transient.as_mut() {
            let live = transient.next_group()?;
            if live.cohort != group.cohort
                || live.record_count != group.record_count
                || live.structural_bytes != group.structural_bytes
            {
                return Err(TelemetryError::InvalidBlockEncoding(
                    "transient ingest group disagrees with durable group",
                ));
            }
            decode_embedded_frame_index_section(live.embedded_index, group.record_count)?
        } else {
            let structural = decompress_group(&group)?;
            decode_embedded_frame_index(&structural)?
        };
        if index.record_count() as usize != group.record_count {
            return Err(TelemetryError::InvalidBlockEncoding(
                "compressed ingest frame index record count mismatch",
            ));
        }
        frames.push(IndexedIngestFrame {
            frame_id: 0,
            cohort: group.cohort,
            structural_bytes: group.structural_bytes,
            min_timestamp_unix_nanos: group.min_timestamp_unix_nanos,
            max_timestamp_unix_nanos: group.max_timestamp_unix_nanos,
            compressed: payload.slice(group.compressed_range),
            templates: None,
            index: Arc::new(index),
        });
    }
    cursor.finish()?;
    if let Some(transient) = transient {
        transient.finish()?;
    }
    Ok(frames)
}

#[allow(dead_code)]
pub(crate) fn decode_indexed_ingest_records(
    frame: &IndexedIngestFrame,
    record_ordinals: &[u32],
) -> TelemetryResult<Vec<DecodedStructuralRecord>> {
    let structural = decompress_indexed_ingest_frame(frame)?;
    decode_structural_records(&structural, record_ordinals)
}

/// Reuse the scan's single structural scratch allocation across object ranges.
pub(crate) fn decompress_scan_frame(
    frame: &IndexedIngestFrame,
    structural: &mut Vec<u8>,
) -> TelemetryResult<()> {
    #[cfg(feature = "s3-read-observations")]
    let _cpu = crate::read_profile::Stage::Decompression.start();
    structural.clear();
    structural
        .try_reserve_exact(frame.structural_bytes)
        .map_err(|_| TelemetryError::RecordTooLarge)?;
    INGEST_DECOMPRESSOR.with_borrow_mut(|decompressor| {
        decompressor
            .decompress_to_buffer(&frame.compressed, &mut *structural)
            .map_err(|error| TelemetryError::CompressionFailed(error.to_string()))
    })?;
    #[cfg(feature = "s3-read-observations")]
    crate::read_profile::encoding(structural);
    if frame.templates.is_some() {
        crate::structural::pack::restore(frame, structural)?;
    }
    if structural.len() != frame.structural_bytes {
        return Err(TelemetryError::InvalidBlockEncoding(
            "compressed ingest structural length mismatch",
        ));
    }
    Ok(())
}

pub(crate) fn decompress_indexed_ingest_frame(
    frame: &IndexedIngestFrame,
) -> TelemetryResult<Vec<u8>> {
    let mut structural = Vec::new();
    decompress_scan_frame(frame, &mut structural)?;
    Ok(structural)
}

struct IngestGroup<'a> {
    cohort: CompressionCohortId,
    record_count: usize,
    structural_bytes: usize,
    checksum: u32,
    min_timestamp_unix_nanos: u64,
    max_timestamp_unix_nanos: u64,
    compressed: &'a [u8],
    compressed_range: Range<usize>,
}

struct IngestPackCursor<'a> {
    payload: &'a [u8],
    cursor: usize,
    group_count: usize,
    expected_record_count: u32,
    observed_record_count: u64,
}

impl<'a> IngestPackCursor<'a> {
    fn new(payload: &'a [u8], expected_record_count: u32) -> TelemetryResult<Self> {
        if payload.len() < INGEST_PACK_HEADER_BYTES
            || payload.get(..4) != Some(INGEST_PACK_MAGIC)
            || payload[10..12] != [0; 2]
        {
            return Err(TelemetryError::InvalidBlockEncoding(
                "invalid compressed ingest pack header",
            ));
        }
        let declared_record_count =
            u32::from_le_bytes(payload[4..8].try_into().expect("fixed range"));
        if declared_record_count != expected_record_count {
            return Err(TelemetryError::InvalidBlockEncoding(
                "compressed ingest record count mismatch",
            ));
        }
        Ok(Self {
            payload,
            cursor: INGEST_PACK_HEADER_BYTES,
            group_count: usize::from(u16::from_le_bytes(
                payload[8..10].try_into().expect("fixed range"),
            )),
            expected_record_count,
            observed_record_count: 0,
        })
    }

    fn next_group(&mut self) -> TelemetryResult<IngestGroup<'a>> {
        let header_end = self
            .cursor
            .checked_add(INGEST_GROUP_HEADER_BYTES)
            .filter(|end| *end <= self.payload.len())
            .ok_or(TelemetryError::InvalidBlockEncoding(
                "compressed ingest group header is truncated",
            ))?;
        let header = &self.payload[self.cursor..header_end];
        let record_count = u32::from_le_bytes(header[8..12].try_into().expect("fixed range"));
        let structural_bytes =
            u32::from_le_bytes(header[12..16].try_into().expect("fixed range")) as usize;
        let compressed_bytes =
            u32::from_le_bytes(header[16..20].try_into().expect("fixed range")) as usize;
        let payload_end = header_end
            .checked_add(compressed_bytes)
            .filter(|end| *end <= self.payload.len())
            .ok_or(TelemetryError::InvalidBlockEncoding(
                "compressed ingest group payload is truncated",
            ))?;
        self.cursor = payload_end;
        self.observed_record_count = self
            .observed_record_count
            .checked_add(u64::from(record_count))
            .ok_or(TelemetryError::RecordTooLarge)?;
        Ok(IngestGroup {
            cohort: CompressionCohortId::new(u64::from_le_bytes(
                header[0..8].try_into().expect("fixed range"),
            )),
            record_count: record_count as usize,
            structural_bytes,
            checksum: u32::from_le_bytes(header[20..24].try_into().expect("fixed range")),
            min_timestamp_unix_nanos: u64::from_le_bytes(
                header[24..32].try_into().expect("fixed range"),
            ),
            max_timestamp_unix_nanos: u64::from_le_bytes(
                header[32..40].try_into().expect("fixed range"),
            ),
            compressed: &self.payload[header_end..payload_end],
            compressed_range: header_end..payload_end,
        })
    }

    fn finish(&self) -> TelemetryResult<()> {
        if self.cursor != self.payload.len()
            || self.observed_record_count != u64::from(self.expected_record_count)
            || (self.expected_record_count > 0 && self.group_count == 0)
        {
            return Err(TelemetryError::InvalidBlockEncoding(
                "compressed ingest pack totals are invalid",
            ));
        }
        Ok(())
    }
}

fn validate_group(group: &IngestGroup<'_>) -> TelemetryResult<()> {
    if group.record_count == 0
        || group.structural_bytes == 0
        || group.structural_bytes > MAX_INGEST_STRUCTURAL_BYTES
        || group.min_timestamp_unix_nanos > group.max_timestamp_unix_nanos
        || payload_checksum(group.compressed) != group.checksum
    {
        return Err(TelemetryError::InvalidBlockEncoding(
            "invalid compressed ingest group",
        ));
    }
    Ok(())
}

fn decompress_group(group: &IngestGroup<'_>) -> TelemetryResult<Vec<u8>> {
    let structural = INGEST_DECOMPRESSOR.with_borrow_mut(|decompressor| {
        decompressor
            .decompress(group.compressed, group.structural_bytes)
            .map_err(|error| TelemetryError::CompressionFailed(error.to_string()))
    })?;
    if structural.len() != group.structural_bytes {
        return Err(TelemetryError::InvalidBlockEncoding(
            "compressed ingest structural length mismatch",
        ));
    }
    Ok(structural)
}

struct TransientGroup<'a> {
    cohort: CompressionCohortId,
    record_count: usize,
    structural_bytes: usize,
    embedded_index: &'a [u8],
}

struct TransientPackCursor<'a> {
    payload: &'a [u8],
    cursor: usize,
    group_count: usize,
    observed_groups: usize,
}

impl<'a> TransientPackCursor<'a> {
    fn new(payload: &'a [u8], expected_group_count: usize) -> TelemetryResult<Self> {
        if payload.len() < TRANSIENT_PACK_HEADER_BYTES
            || payload.get(..4) != Some(TRANSIENT_PACK_MAGIC)
            || payload[6..8] != [0; 2]
        {
            return Err(TelemetryError::InvalidBlockEncoding(
                "invalid transient ingest pack header",
            ));
        }
        let group_count = usize::from(u16::from_le_bytes(
            payload[4..6].try_into().expect("fixed range"),
        ));
        if group_count != expected_group_count {
            return Err(TelemetryError::InvalidBlockEncoding(
                "transient ingest group count mismatch",
            ));
        }
        Ok(Self {
            payload,
            cursor: TRANSIENT_PACK_HEADER_BYTES,
            group_count,
            observed_groups: 0,
        })
    }

    fn next_group(&mut self) -> TelemetryResult<TransientGroup<'a>> {
        let header_end = self
            .cursor
            .checked_add(TRANSIENT_GROUP_HEADER_BYTES)
            .filter(|end| *end <= self.payload.len())
            .ok_or(TelemetryError::InvalidBlockEncoding(
                "transient ingest group header is truncated",
            ))?;
        let header = &self.payload[self.cursor..header_end];
        let structural_bytes =
            u32::from_le_bytes(header[12..16].try_into().expect("fixed range")) as usize;
        let embedded_index_bytes =
            u32::from_le_bytes(header[16..20].try_into().expect("fixed range")) as usize;
        let payload_end = header_end
            .checked_add(embedded_index_bytes)
            .filter(|end| *end <= self.payload.len())
            .ok_or(TelemetryError::InvalidBlockEncoding(
                "transient ingest index payload is truncated",
            ))?;
        self.cursor = payload_end;
        self.observed_groups += 1;
        Ok(TransientGroup {
            cohort: CompressionCohortId::new(u64::from_le_bytes(
                header[0..8].try_into().expect("fixed range"),
            )),
            record_count: u32::from_le_bytes(header[8..12].try_into().expect("fixed range"))
                as usize,
            structural_bytes,
            embedded_index: &self.payload[header_end..payload_end],
        })
    }

    fn finish(&self) -> TelemetryResult<()> {
        if self.cursor != self.payload.len() || self.observed_groups != self.group_count {
            return Err(TelemetryError::InvalidBlockEncoding(
                "transient ingest pack totals are invalid",
            ));
        }
        Ok(())
    }
}

fn payload_checksum(payload: &[u8]) -> u32 {
    u32::from_le_bytes(
        blake3::hash(payload).as_bytes()[..4]
            .try_into()
            .expect("fixed checksum"),
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::MetadataField;

    #[test]
    fn object_codec_round_trip_cold_index_and_exact_workspace_boundary() {
        let events = (0..64)
            .map(|i| OtlpLogEvent {
                timestamp_unix_nanos: 1000 - i,
                observed_timestamp_unix_nanos: i,
                compression_cohort: CompressionCohortId::new(i % 2),
                message: if i % 2 == 0 {
                    "IMPORTANT token".into()
                } else {
                    "Delta Σ".into()
                },
                fields: Arc::new(vec![
                    MetadataField::new("service", "first"),
                    MetadataField::new("service", "second"),
                ]),
                body: Some(crate::TelemetryValue::Bytes(vec![0xff; 256].into())),
                ..OtlpLogEvent::default()
            })
            .collect::<Vec<_>>();
        let encode = |limit| {
            let mut payload = Vec::new();
            let context = append_object_logs(&mut payload, &events, limit)?;
            Ok::<_, TelemetryError>((payload, context))
        };
        let (mut low, mut high) = (0, 1 << 20);
        while high - low > 1 {
            let mid = (low + high) / 2;
            if encode(mid).is_ok() {
                high = mid
            } else {
                low = mid
            }
        }
        for limit in [low, high] {
            let observed = allocation_counter::measure(|| {
                assert_eq!(encode(limit).is_ok(), limit == high);
            });
            assert!(
                observed.bytes_max <= limit as u64,
                "{observed:?} limit={limit}"
            );
        }
        let (mut payload, context) = encode(high).expect("exact allowance");
        assert_eq!(
            decode_ingest_pack(&payload).expect("ordinary reader"),
            events
        );
        let cold = decode_indexed_ingest_frames(payload.clone().into(), None, 64).expect("cold");
        let live =
            decode_indexed_ingest_frames(payload.clone().into(), Some(&context), 64).expect("live");
        assert_eq!(cold.len(), 2);
        for (a, b) in cold.iter().zip(&live) {
            assert_eq!(a.index, b.index);
            assert_eq!(
                a.index.field_candidate_ordinals("service", "second").len(),
                32
            );
            let term = if a.cohort.get() == 0 {
                "important"
            } else {
                "σ"
            };
            assert_eq!(a.index.term_candidate_ordinals(term).len(), 32);
        }
        payload.pop();
        assert!(decode_ingest_pack(&payload).is_err());
    }

    #[test]
    fn compressed_ingest_pack_preserves_order_cohorts_and_exact_records() {
        let events = (0..32)
            .map(|ordinal| OtlpLogEvent {
                timestamp_unix_nanos: 100 + ordinal,
                message: Arc::from(format!("request id={ordinal} completed")),
                fields: Arc::new(vec![MetadataField::new(
                    "service",
                    if ordinal % 2 == 0 { "api" } else { "worker" },
                )]),
                compression_cohort: CompressionCohortId::new(ordinal % 3),
                ..OtlpLogEvent::default()
            })
            .collect::<Vec<_>>();
        let encoded = encode_ingest_pack(&events).expect("pack encodes");
        validate_ingest_pack(&encoded, events.len() as u32).expect("pack validates");
        let decoded = decode_ingest_pack(&encoded).expect("pack decodes");
        assert_eq!(decoded, events);
        assert!(encoded.len() < 16 * 1024);
    }

    #[test]
    fn homogeneous_ingest_pack_uses_one_indexed_group() {
        let events = (0..32)
            .map(|ordinal| OtlpLogEvent {
                timestamp_unix_nanos: 100 + ordinal,
                message: Arc::from(format!("request id={ordinal} completed")),
                compression_cohort: CompressionCohortId::new(7),
                ..OtlpLogEvent::default()
            })
            .collect::<Vec<_>>();
        let prepared = prepare_ingest_pack(&events).expect("homogeneous pack prepares");
        let frames = decode_indexed_ingest_frames(
            Bytes::from(prepared.payload),
            Some(&prepared.transient_context),
            events.len() as u32,
        )
        .expect("homogeneous pack indexes");
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].cohort, CompressionCohortId::new(7));
    }

    #[test]
    fn compressor_index_is_reused_live_and_recovered_from_durable_frames() {
        let events = (0..64)
            .map(|ordinal| OtlpLogEvent {
                timestamp_unix_nanos: 10_000 + ordinal,
                message: Arc::from(format!("request id={ordinal} completed successfully")),
                fields: Arc::new(vec![
                    MetadataField::new("service", if ordinal % 2 == 0 { "api" } else { "worker" }),
                    MetadataField::new("trace", format!("trace-{ordinal}")),
                ]),
                compression_cohort: CompressionCohortId::new(ordinal % 3),
                ..OtlpLogEvent::default()
            })
            .collect::<Vec<_>>();
        let prepared = prepare_ingest_pack(&events).expect("indexed pack prepares");
        let live = decode_indexed_ingest_frames(
            Bytes::from(prepared.payload.clone()),
            Some(&prepared.transient_context),
            events.len() as u32,
        )
        .expect("live indexes install");
        let live_after_validation = decode_indexed_ingest_frames_after_validation(
            Bytes::from(prepared.payload.clone()),
            Some(&prepared.transient_context),
            events.len() as u32,
        )
        .expect("validated live indexes install");
        assert_eq!(live.len(), live_after_validation.len());
        for (validated, fast) in live.iter().zip(&live_after_validation) {
            assert_eq!(validated.frame_id, fast.frame_id);
            assert_eq!(validated.cohort, fast.cohort);
            assert_eq!(validated.record_count(), fast.record_count());
            assert_eq!(validated.structural_bytes, fast.structural_bytes);
            assert_eq!(
                validated.min_timestamp_unix_nanos,
                fast.min_timestamp_unix_nanos
            );
            assert_eq!(
                validated.max_timestamp_unix_nanos,
                fast.max_timestamp_unix_nanos
            );
            assert_eq!(validated.compressed, fast.compressed);
            assert_eq!(validated.index, fast.index);
        }
        let recovered =
            decode_indexed_ingest_frames(Bytes::from(prepared.payload), None, events.len() as u32)
                .expect("durable indexes recover");
        assert_eq!(live.len(), 3);
        assert_eq!(live.len(), recovered.len());
        for (live, recovered) in live.iter().zip(&recovered) {
            assert_eq!(live.index, recovered.index);
            let candidates = live.index.term_candidate_ordinals("completed");
            let decoded = decode_indexed_ingest_records(live, &candidates)
                .expect("static term candidates selectively decode");
            assert_eq!(decoded.len(), live.record_count() as usize);
            let api_candidates = live.index.field_candidate_ordinals("service", "api");
            let api = decode_indexed_ingest_records(live, &api_candidates)
                .expect("field candidates selectively decode");
            assert!(api.iter().all(|record| record.fields.iter().any(|field| {
                field.key.as_ref() == "service" && field.value.as_ref() == "api"
            })));
        }
    }

    #[test]
    fn compressed_ingest_pack_rejects_corruption_and_wrong_counts() {
        let events = vec![OtlpLogEvent {
            timestamp_unix_nanos: 1,
            message: Arc::from("hello"),
            fields: Arc::new(Vec::new()),
            compression_cohort: CompressionCohortId::new(7),
            ..OtlpLogEvent::default()
        }];
        let mut encoded = encode_ingest_pack(&events).expect("pack encodes");
        assert!(validate_ingest_pack(&encoded, 2).is_err());
        let last = encoded.len() - 1;
        encoded[last] ^= 1;
        assert!(validate_ingest_pack(&encoded, 1).is_err());
        assert!(decode_ingest_pack(&encoded).is_err());
    }
}
