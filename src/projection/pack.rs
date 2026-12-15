//! One zstd frame per column and row group, one packed object per append.
//! The manifest owns offsets and checksums. The small index binds the schema
//! and carries one null count per block for predicate pruning.

use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

use super::*;
use crate::{
    TierArtifactKind, TierArtifactSource, TierBlockEntry, TierCheckpoint, TierGroupSource,
};

pub(super) const MAGIC: &[u8; 8] = b"STPJ\x01\0\0\0";
const ZSTD_LEVEL: i32 = 1;
pub(super) const ROWS: usize = 1024;
pub(super) const FRAME_BYTES: usize = 256 * 1024;

fn io(error: std::io::Error) -> TelemetryError {
    TelemetryError::StorageIo(format!("projection staging: {error}"))
}

/// Staging files are never used to discover or serve a projection. Their
/// lifetime extends through the last streaming PUT, including error paths.
pub(super) struct Files(PathBuf);

impl Files {
    fn new(spool: &Path) -> TelemetryResult<Self> {
        // The owning data-directory lease and writer permit exclude any
        // concurrent use. Reuse the two paths after a crash. A previous
        // transaction references only uploaded immutable objects.
        fs::create_dir_all(spool).map_err(io)?;
        Ok(Self(spool.to_owned()))
    }
}

impl Drop for Files {
    fn drop(&mut self) {
        let _ = fs::remove_file(self.0.join("pack"));
        let _ = fs::remove_file(self.0.join("index"));
    }
}

/// Immutable while a view is attached. Each physical column maps to a
/// position in the block produced by that view's compiled SELECT.
#[derive(Debug)]
pub(super) struct Layout {
    pub(super) schema: ProjectionSchema,
    pub(super) digest: [u8; 32],
    pub(super) order: Vec<usize>,
}

pub(super) fn bind(
    schema: ProjectionSchema,
    digest: [u8; 32],
    columns: &[String],
) -> TelemetryResult<Layout> {
    let width = schema.columns.len();
    if columns.len() != width {
        return Err(invalid("projection batch must supply every column once"));
    }
    let mut order = vec![usize::MAX; width];
    for (i, name) in columns.iter().enumerate() {
        let column = schema.index(name)?;
        if order[column] != usize::MAX {
            return Err(invalid("duplicate projection batch column"));
        }
        order[column] = i;
    }
    Ok(Layout {
        schema,
        digest,
        order,
    })
}

impl ProjectionValue {
    // One presence byte followed by a little-endian fixed value or a
    // length-prefixed string or state. Validate before growing the staging buffer.
    fn encoded_size(&self) -> usize {
        match self {
            Self::Null => 1,
            Self::Bool(_) => 2,
            Self::Int32(_) | Self::UInt32(_) => 5,
            Self::Int64(_) | Self::UInt64(_) | Self::Float64(_) => 9,
            Self::String(value) => 5usize.saturating_add(value.len()),
            Self::State(value) => 5usize.saturating_add(value.as_bytes().len()),
        }
    }

    fn encode(&self, bytes: &mut Vec<u8>) {
        bytes.push(u8::from(!matches!(self, Self::Null)));
        match self {
            Self::Null => {}
            Self::Bool(value) => bytes.push(u8::from(*value)),
            Self::Int32(value) => bytes.extend_from_slice(&value.to_le_bytes()),
            Self::UInt32(value) => bytes.extend_from_slice(&value.to_le_bytes()),
            Self::Int64(value) => bytes.extend_from_slice(&value.to_le_bytes()),
            Self::UInt64(value) => bytes.extend_from_slice(&value.to_le_bytes()),
            Self::Float64(value) => bytes.extend_from_slice(&value.to_le_bytes()),
            Self::String(value) => {
                bytes.extend_from_slice(&(value.len() as u32).to_le_bytes());
                bytes.extend_from_slice(value.as_bytes());
            }
            Self::State(value) => {
                bytes.extend_from_slice(&(value.as_bytes().len() as u32).to_le_bytes());
                bytes.extend_from_slice(value.as_bytes());
            }
        }
    }
}

/// Grow a reusable buffer geometrically without letting a final doubling
/// overshoot its allowance. Arguments are element counts, including the
/// initialized prefix. A refusal leaves that prefix untouched.
pub(super) fn reserve_bounded<T>(
    buffer: &mut Vec<T>,
    needed: usize,
    limit: usize,
) -> TelemetryResult<()> {
    if needed > limit {
        return Err(invalid("projection buffer exceeds its allowance"));
    }
    if buffer.capacity() < needed {
        let target = buffer.capacity().saturating_mul(2).clamp(needed, limit);
        buffer
            .try_reserve_exact(target - buffer.len())
            .map_err(|_| invalid("unable to reserve projection buffer"))?;
    }
    Ok(())
}

// Size the largest single column during validation. The writer reuses one
// raw buffer and one compression buffer for every column in this group.
fn row_group(
    rows: &[Vec<ProjectionValue>],
    schema: &ProjectionSchema,
    order: &[usize],
    limit: usize,
) -> TelemetryResult<(usize, usize)> {
    let mut bytes = 0usize;
    let mut sizes = [0usize; MAX_COLUMNS];
    let mut widest = 0;
    for (i, row) in rows.iter().enumerate() {
        if row.len() != order.len() {
            return Err(invalid("projection batch row has the wrong width"));
        }
        let mut next = widest;
        for ((column, &input), size) in schema.columns.iter().zip(order).zip(&mut sizes) {
            if !row[input].valid_for(column) {
                return Err(invalid(format!(
                    "invalid projection value for {}",
                    column.name
                )));
            }
            let n = row[input].encoded_size();
            bytes = bytes.saturating_add(n);
            *size = size.saturating_add(n);
            next = next.max(*size);
        }
        if bytes > limit {
            if i == 0 {
                return Err(invalid("projection row exceeds frame capacity"));
            }
            return Ok((i, widest));
        }
        widest = next;
    }
    Ok((rows.len(), widest))
}

pub(super) fn stage(
    storage: &Storage,
    layout: &Layout,
    rows: &[Vec<ProjectionValue>],
    previous: ProjectionVersion,
    first_block: u64,
) -> TelemetryResult<Option<(TierGroupSource, Files)>> {
    let Layout {
        schema,
        digest,
        order,
    } = layout;
    if rows.is_empty() {
        return Ok(None);
    }
    let overflow = || invalid("projection batch exceeds target capacity");
    let generation = previous.generation.checked_add(1).ok_or_else(overflow)?;
    let next_offset = previous
        .rows
        .checked_add(rows.len() as u64)
        .ok_or_else(overflow)?;
    let config = storage.config;
    let work = storage.work;
    let max_rows = work.max_decoded_records.min(ROWS);
    let max_bytes = work
        .max_encoded_block_bytes
        .min(work.max_decoded_sidecar_bytes)
        .min(FRAME_BYTES)
        .min(storage.payload.max_read_bytes() as usize);
    // The block directory itself must fit within one bounded control buffer.
    let max_blocks = config
        .max_blocks_per_group
        .min(work.max_control_object_bytes / size_of::<TierBlockEntry>());
    if (rows.len().div_ceil(max_rows)).saturating_mul(order.len()) > max_blocks {
        return Err(overflow());
    }
    let files = Files::new(&storage.spool)?;
    let payload = files.0.join("pack");
    let index = files.0.join("index");
    let mut file = File::create(&payload).map_err(io)?;
    let header = MAGIC.len() + digest.len();
    let mut directory = Vec::new();
    reserve_bounded(
        &mut directory,
        header + order.len() * 4,
        work.max_control_object_bytes,
    )?;
    directory.extend_from_slice(MAGIC);
    directory.extend_from_slice(digest);
    let mut compressor = zstd::bulk::Compressor::new(ZSTD_LEVEL).map_err(io)?;
    let mut raw = Vec::new();
    let mut encoded = Vec::new();
    let mut blocks = Vec::new();
    let mut start = 0;
    let mut payload_offset = 0u64;
    while start < rows.len() {
        let remaining = &rows[start..];
        let (count, widest) = row_group(
            &remaining[..remaining.len().min(max_rows)],
            schema,
            order,
            max_bytes,
        )?;
        let entries = blocks.len().saturating_add(order.len());
        if entries > max_blocks {
            return Err(overflow());
        }
        reserve_bounded(&mut blocks, entries, max_blocks)?;
        reserve_bounded(
            &mut directory,
            header + entries * 4,
            work.max_control_object_bytes,
        )?;
        reserve_bounded(&mut raw, widest, max_bytes)?;
        let bound = zstd::zstd_safe::compress_bound(widest);
        if encoded.len() < bound {
            reserve_bounded(
                &mut encoded,
                bound,
                zstd::zstd_safe::compress_bound(max_bytes),
            )?;
            encoded.resize(bound, 0);
        }
        let first_offset = previous.rows + start as u64;
        for &input in order {
            raw.clear();
            let mut nulls = 0u32;
            for row in &remaining[..count] {
                let value = &row[input];
                nulls += u32::from(matches!(value, ProjectionValue::Null));
                value.encode(&mut raw);
            }
            directory.extend_from_slice(&nulls.to_le_bytes());
            debug_assert!(raw.len() <= widest);
            let size = compressor
                .compress_to_buffer(&raw, encoded.as_mut_slice())
                .map_err(io)?;
            let compressed = &encoded[..size];
            let payload_bytes = compressed.len() as u64;
            let end = payload_offset
                .checked_add(payload_bytes)
                .ok_or_else(overflow)?;
            if end > config.max_group_payload_bytes
                || compressed.len() > work.max_encoded_block_bytes
                || payload_bytes > storage.payload.max_read_bytes()
            {
                return Err(overflow());
            }
            file.write_all(compressed).map_err(io)?;
            blocks.push(TierBlockEntry {
                block_id: first_block
                    .checked_add(blocks.len() as u64)
                    .ok_or_else(overflow)?,
                source_compression_cohort: 0,
                placement_id: 0,
                dictionary_id: None,
                compression_codec: "zstd".into(),
                compression_level: ZSTD_LEVEL,
                first_offset,
                last_offset: first_offset + count as u64 - 1,
                record_count: count as u32,
                source_bytes: raw.len() as u64,
                structural_bytes: raw.len() as u64,
                stored_bytes: payload_bytes,
                min_timestamp_unix_nanos: 0,
                max_timestamp_unix_nanos: 0,
                compression_temperature: 0,
                compression_shape_hash: 0,
                compression_temperature_variance_q8: 0,
                max_compression_temperature_deviation: 0,
                payload_offset,
                payload_bytes,
                payload_checksum: blake3::hash(compressed).to_hex().to_string(),
                min_signal_identity: None,
                max_signal_identity: None,
                correlation_filter: None,
            });
            payload_offset = end;
        }
        start += count;
    }
    drop(file);
    storage.work.control(directory.len() as u64)?;
    fs::write(&index, &directory).map_err(io)?;
    let source = TierGroupSource {
        group_sequence: generation,
        checkpoint: TierCheckpoint {
            next_placement_sequence: generation,
            next_offset,
        },
        blocks,
        artifacts: vec![
            TierArtifactSource {
                kind: TierArtifactKind::PayloadPack,
                name: "columns".into(),
                path: payload,
            },
            TierArtifactSource {
                kind: TierArtifactKind::QueryIndex,
                name: "projection".into(),
                path: index,
            },
        ],
    };
    Ok(Some((source, files)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_wider_following_group_does_not_grow_the_current_column_buffers() {
        let schema = ProjectionSchema {
            name: "output".into(),
            columns: vec![
                ProjectionColumn {
                    name: "n".into(),
                    kind: ProjectionType::UInt64,
                    nullable: false,
                },
                ProjectionColumn {
                    name: "label".into(),
                    kind: ProjectionType::String,
                    nullable: true,
                },
            ],
        };
        let row = |n, len| {
            vec![
                ProjectionValue::String("x".repeat(len)),
                ProjectionValue::UInt64(n),
            ]
        };
        let rows = [row(1, 3), row(2, 10), row(3, 37)];
        let layout = |rows, limit| row_group(rows, &schema, &[1, 0], limit);
        assert_eq!(layout(&rows, 17).expect("one row"), (1, 9));
        assert_eq!(layout(&rows, 41).expect("two rows"), (2, 23));
        assert_eq!(layout(&rows[2..], 51).expect("tail"), (1, 42));
        assert!(layout(&rows[2..], 50).is_err());
        assert_eq!(layout(&rows, 92).expect("all rows"), (3, 65));
    }

    #[test]
    fn buffer_growth_reuses_capacity_and_clamps_the_last_doubling() {
        let mut bytes = Vec::<u8>::new();
        reserve_bounded(&mut bytes, 23, 41).expect("first");
        bytes.extend([7; 23]);
        let first = bytes.as_ptr();
        reserve_bounded(&mut bytes, 18, 41).expect("reuse");
        assert_eq!(bytes.as_ptr(), first);
        reserve_bounded(&mut bytes, 30, 41).expect("grow");
        assert_eq!(bytes.capacity(), 41);
        let grown = bytes.as_ptr();
        reserve_bounded(&mut bytes, 41, 41).expect("at limit");
        assert!(reserve_bounded(&mut bytes, 42, 41).is_err());
        assert_eq!(bytes.as_ptr(), grown);
        assert_eq!(bytes, [7; 23]);
    }
}
