//! Opt-in native log transfer. Each request carries a complete immutable page
//! dictionary. Reconnects need no out-of-band cache or setup write.

use std::time::Instant;

use super::*;
pub(crate) use crate::structural::pack::MAX_ROWS;
use crate::structural::pack::{PAGE_SCRATCH, Templates};
use crate::{CompressionCohortId, TelemetryError, TelemetrySignal};

pub(crate) const PROBE: &[u8; 4] = b"STL2";
pub(crate) const OFFER: &[u8; 4] = b"STC2";
pub(crate) const MAGIC: &[u8; 4] = b"STB2";
const HEADER: usize = 88;

fn invalid() -> NativeProtocolError {
    NativeProtocolError::new("invalid native column batch")
}

fn codec(error: TelemetryError) -> NativeProtocolError {
    NativeProtocolError::new(error.to_string())
}

/// All byte ceilings include their own framing. The inbound window is shared
/// across connections and must cover the wire input and expansion together.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Allowance {
    pub(crate) frame: usize,
    pub(crate) inbound: usize,
    pub(crate) append: usize,
}

impl Allowance {
    pub(crate) fn offer(self, capabilities: &[u8]) -> Result<Vec<u8>, NativeProtocolError> {
        let mut out = Vec::with_capacity(16 + capabilities.len());
        out.extend_from_slice(OFFER);
        for size in [self.frame, self.inbound, self.append] {
            put_u32(&mut out, size, "log transfer limit")?;
        }
        out.extend_from_slice(capabilities);
        Ok(out)
    }

    #[cfg(feature = "eden-logger")]
    pub(crate) fn negotiate(
        bytes: &[u8],
    ) -> Result<(NativeCapabilities, Option<Self>), NativeProtocolError> {
        // A fallback needs a complete, affirmative STC1 response. Never
        // treat a truncated extension, error or trailing data as consent.
        fn capabilities(bytes: &[u8]) -> Result<NativeCapabilities, NativeProtocolError> {
            let bytes = bytes
                .strip_prefix(&CAPABILITIES_MAGIC)
                .ok_or_else(invalid)?;
            let mut cursor = std::io::Cursor::new(bytes);
            let caps = rmp_serde::from_read(&mut cursor).map_err(|_| invalid())?;
            if cursor.position() != bytes.len() as u64 {
                return Err(invalid());
            }
            Ok(caps)
        }
        if !bytes.starts_with(OFFER) {
            return capabilities(bytes).map(|caps| (caps, None));
        }
        let mut at = Cursor::at(bytes, 4);
        let allowance = Self {
            frame: at.u32("frame allowance")? as usize,
            inbound: at.u32("inbound allowance")? as usize,
            append: at.u32("append allowance")? as usize,
        };
        if allowance.frame <= NATIVE_FRAME_HEADER_BYTES
            || allowance.frame > MAX_NATIVE_FRAME_BYTES + NATIVE_FRAME_HEADER_BYTES
            || allowance.inbound == 0
            || allowance.append == 0
        {
            return Err(invalid());
        }
        Ok((capabilities(&bytes[at.offset..])?, Some(allowance)))
    }
}

/// No large allocations are needed to parse a request or calculate its charge.
pub(crate) struct ColumnBatch<'a> {
    pub(crate) partition: u32,
    pub(crate) tenant: &'a str,
    pub(crate) rows: u32,
    pub(crate) cohort: CompressionCohortId,
    pub(crate) min: u64,
    pub(crate) max: u64,
    pub(crate) expanded: usize,
    pub(crate) index: usize,
    pub(crate) typed: usize,
    pub(crate) dictionary: &'a [u8],
    pub(crate) compressed: &'a [u8],
}

impl<'a> ColumnBatch<'a> {
    pub(crate) fn parse(payload: &'a [u8]) -> Result<Self, NativeProtocolError> {
        if !payload.starts_with(MAGIC) {
            return Err(invalid());
        }
        let mut cursor = Cursor::at(payload, 4);
        let format = cursor.u16("log page format")?;
        let tenant_len = cursor.u16("tenant length")? as usize;
        let partition = cursor.u32("partition")?;
        let rows = cursor.u32("row count")?;
        let cohort = CompressionCohortId::new(cursor.u64("cohort")?);
        let min = cursor.u64("minimum timestamp")?;
        let max = cursor.u64("maximum timestamp")?;
        let expanded = cursor.u32("structural length")? as usize;
        let index = cursor.u32("index length")? as usize;
        let typed = cursor.u32("typed length")? as usize;
        let dict_len = cursor.u32("dictionary length")? as usize;
        if dict_len != 0 {
            Templates::dictionary_charge(dict_len, true).map_err(codec)?;
        }
        let identity = cursor.bytes(32, "dictionary identity")?;
        let tenant = cursor.string(tenant_len, "tenant")?;
        validate_tenant(tenant)?;
        let dictionary = cursor.bytes(dict_len, "dictionary")?;
        let compressed = &payload[cursor.offset..];
        if !matches!((format, dict_len), (0, 0) | (3, 1..))
            || identity != blake3::hash(dictionary).as_bytes()
            || !(1..=MAX_ROWS).contains(&(rows as usize))
            || min > max
            || index == 0
            || index > expanded
            || expanded > MAX_NATIVE_FRAME_BYTES
            || typed > MAX_NATIVE_FRAME_BYTES
            || compressed.is_empty()
            || zstd::zstd_safe::find_frame_compressed_size(compressed).ok()
                != Some(compressed.len())
        {
            return Err(invalid());
        }
        Ok(Self {
            partition,
            tenant,
            rows,
            cohort,
            min,
            max,
            expanded,
            index,
            typed,
            dictionary,
            compressed,
        })
    }

    fn index_budget(&self) -> usize {
        4096 + 16 * self.index + 64 * self.rows as usize
    }

    /// Compute the additional charge above the already-reserved payload.
    /// Both ends run this before accepting the page. No size is trusted to
    /// shrink the actual decoder bounds.
    pub(crate) fn charge(&self, allowance: Allowance) -> Result<usize, NativeProtocolError> {
        let payload = HEADER + self.tenant.len() + self.dictionary.len() + self.compressed.len();
        let (dictionary, compressed) = if self.dictionary.is_empty() {
            (0, self.compressed.len())
        } else {
            let charge =
                Templates::dictionary_charge(self.dictionary.len(), true).map_err(codec)?;
            crate::structural::pack::validate_expansion(self.expanded, self.rows, None)
                .map_err(codec)?;
            let bound = zstd::zstd_safe::compress_bound;
            (charge + PAGE_SCRATCH, bound(bound(self.expanded) + 10))
        };
        // STEL prefix, tenant, single SLW1 header and group descriptor.
        let durable = 64 + self.tenant.len() + 52 + compressed;
        // Reserve the restored page and staging tail, typed lane and
        // compressor, canonical group/envelope/batch copies (including gated
        // dispatch), bounded index output and the complete acknowledgement.
        let work = [
            NATIVE_FRAME_HEADER_BYTES + 76 + 4096,
            dictionary,
            self.index_budget(),
            self.index.saturating_mul(4),
            self.expanded.saturating_mul(4),
            self.typed.saturating_mul(2),
            durable.saturating_mul(8),
        ]
        .into_iter()
        .fold(0usize, usize::saturating_add);
        if payload + NATIVE_FRAME_HEADER_BYTES > allowance.frame
            || durable > allowance.append
            || payload.saturating_add(work) > allowance.inbound
        {
            return Err(NativeProtocolError::new(
                "column batch exceeds receiver allowance",
            ));
        }
        Ok(work)
    }

    #[cfg(feature = "eden-logger")]
    pub(crate) fn encode(&self) -> Result<Vec<u8>, NativeProtocolError> {
        let size = HEADER + self.tenant.len() + self.dictionary.len() + self.compressed.len();
        let mut out = Vec::with_capacity(size);
        out.extend_from_slice(MAGIC);
        let format: u16 = if self.dictionary.is_empty() { 0 } else { 3 };
        out.extend_from_slice(&format.to_le_bytes());
        put_u16(&mut out, self.tenant.len(), "tenant length")?;
        out.extend_from_slice(&self.partition.to_le_bytes());
        out.extend_from_slice(&self.rows.to_le_bytes());
        out.extend_from_slice(&self.cohort.get().to_le_bytes());
        out.extend_from_slice(&self.min.to_le_bytes());
        out.extend_from_slice(&self.max.to_le_bytes());
        for len in [self.expanded, self.index, self.typed, self.dictionary.len()] {
            put_u32(&mut out, len, "column length")?;
        }
        out.extend_from_slice(blake3::hash(self.dictionary).as_bytes());
        out.extend_from_slice(self.tenant.as_bytes());
        out.extend_from_slice(self.dictionary);
        out.extend_from_slice(self.compressed);
        debug_assert_eq!(size, out.len());
        Ok(out)
    }

    /// Re-enter the ordinary validated append path, retaining the hash of the
    /// original transfer for retry receipts. Only changed pages are repacked.
    pub(crate) fn into_append(
        self,
        deadline: Instant,
    ) -> Result<(NativeTelemetryBatch, Vec<u8>), NativeProtocolError> {
        let templates = if self.dictionary.is_empty() {
            None
        } else {
            Some(Templates::read_dictionary(self.dictionary.to_vec(), true).map_err(codec)?)
        };
        let data = zstd::bulk::decompress(self.compressed, self.expanded).map_err(|_| invalid())?;
        if templates.is_some() != data.starts_with(b"SLP3") {
            return Err(invalid());
        }
        let page = crate::structural::TransferPage {
            rows: self.rows,
            expanded: self.expanded,
            index_bytes: self.index,
            typed_bytes: self.typed,
            index_budget: self.index_budget(),
            templates,
            deadline,
        };
        let restored = crate::structural::restore_native_page(data, page).map_err(codec)?;
        let changed;
        let compressed = if self.dictionary.is_empty() {
            self.compressed
        } else {
            changed = crate::ingest_pack::compress_structural(&restored).map_err(codec)?;
            &changed
        };
        let pack = crate::ingest_pack::single_encoded_group(
            self.cohort,
            self.rows,
            &restored,
            compressed,
            self.min,
            self.max,
        )
        .map_err(codec)?;
        let envelope = TelemetryEnvelope::new(
            TelemetrySignal::Logs,
            self.tenant,
            self.rows,
            &[][..],
            pack.payload,
        )
        .map_err(codec)?;
        let encoded = envelope.encode().map_err(codec)?;
        let batch = NativeTelemetryBatch {
            partitions: vec![NativePartitionAppend {
                topic_partition: TopicPartition::new(
                    TelemetrySignal::Logs.topic_id(),
                    LogicalPartitionId::new(self.partition),
                ),
                envelope,
                transient_context: Some(pack.transient_context.into()),
            }],
        };
        Ok((batch, encoded))
    }
}
