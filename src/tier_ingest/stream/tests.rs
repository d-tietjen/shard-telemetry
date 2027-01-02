use std::io::{BufReader, Cursor};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::ingest_pack::IndexedIngestFrame;
use bytes::Bytes;
use shard_stream_core::{LogicalPartitionId, ShardId, TopicPartition};

use super::*;
use crate::{DurableLog, LOGS_TOPIC_ID, encode_indexed_structural_records};

static SEQUENCE: AtomicU64 = AtomicU64::new(0);

struct FixtureDirectory(PathBuf);

impl Drop for FixtureDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn fixture(extra_appends: u64) -> (Vec<u8>, Vec<TierBlockEntry>) {
    let sequence = SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let directory = FixtureDirectory(std::env::temp_dir().join(format!(
        "shard-telemetry-legacy-index-{}-{sequence}",
        std::process::id()
    )));
    fs::create_dir(&directory.0).expect("own fixture directory");
    let index = directory.0.join("query.sltqix");
    let packed = directory.0.join("payload.pack");
    let partition = TopicPartition::new(LOGS_TOPIC_ID, LogicalPartitionId::new(0));
    let cohort = CompressionCohortId::new(3);
    let frame = |frame_id, offset, timestamp, message: &str| {
        let record = DurableLog::new(
            ShardId::new(0),
            partition,
            LogicalOffset::new(offset),
            timestamp,
            message,
            cohort,
        );
        let indexed = encode_indexed_structural_records(&[record]).expect("real structural frame");
        IndexedIngestFrame {
            frame_id,
            cohort,
            structural_bytes: indexed.structural.len(),
            min_timestamp_unix_nanos: timestamp,
            max_timestamp_unix_nanos: timestamp,
            compressed: Bytes::from(
                zstd::bulk::compress(&indexed.structural, QUERY_INDEX_LEVEL)
                    .expect("payload frame"),
            ),
            templates: None,
            index: Arc::new(indexed.index),
        }
    };
    let mut appends = vec![
        IndexedFrameAppend {
            next_checkpoint: None,
            tenant: "tenant-a".into(),
            first_offset: LogicalOffset::new(5),
            last_offset: LogicalOffset::new(6),
            record_count: 2,
            frames: vec![
                frame(40, 5, 11, "first frame"),
                frame(42, 6, 12, "second frame"),
            ],
        },
        IndexedFrameAppend {
            next_checkpoint: None,
            tenant: "tenant-b".into(),
            first_offset: LogicalOffset::new(8),
            last_offset: LogicalOffset::new(8),
            record_count: 1,
            frames: vec![frame(50, 8, 16, "third frame")],
        },
    ];
    let repeated_tenant: Arc<str> = "legacy-tenant".repeat(5 * 1024).into();
    for ordinal in 0..extra_appends {
        let offset = 20 + ordinal;
        appends.push(IndexedFrameAppend {
            next_checkpoint: None,
            tenant: repeated_tenant.clone(),
            first_offset: LogicalOffset::new(offset),
            last_offset: LogicalOffset::new(offset),
            record_count: 1,
            frames: vec![frame(60 + ordinal, offset, offset, "other archived frame")],
        });
    }
    let blocks = write_tier_ingest_group(&appends, &packed, &index, None, None)
        .expect("legacy index writer");
    (fs::read(index).expect("read actual legacy index"), blocks)
}

fn work() -> NativeQueryWorkLimits {
    NativeQueryWorkLimits::for_ram_budget(32 * 1024 * 1024, 1)
}

type FixtureReader<'a> = TierIngestIndexReader<BufReader<Cursor<&'a [u8]>>>;

fn stream(encoded: &[u8], limits: NativeQueryWorkLimits) -> TelemetryResult<FixtureReader<'_>> {
    // Split fixed headers and the zstd stream across short buffered reads.
    TierIngestIndexReader::open(
        BufReader::with_capacity(7, Cursor::new(encoded)),
        encoded.len() as u64,
        limits,
    )
}

fn read_all(encoded: &[u8], blocks: &[TierBlockEntry]) -> TelemetryResult<()> {
    let mut input = stream(encoded, work())?;
    for block in blocks {
        input.read_frame(block)?;
    }
    input.finish()
}

#[test]
fn repack_checks_cached_index_expansion_without_changing_query_admission() {
    let (encoded, blocks) = fixture(0);
    let mut ordinary = TierIngestIndexReader::cached(&encoded, work(), false).expect("index");
    let mut maintenance = TierIngestIndexReader::cached(&encoded, work(), false).expect("index");
    let limit = ordinary.decoder_bytes + 128;
    ordinary.work.max_control_object_bytes = limit;
    maintenance.work.max_control_object_bytes = limit;
    ordinary.read_frame(&blocks[0]).expect("query frame");
    assert!(matches!(
        maintenance.read_repack_frame(&blocks[0]),
        Err(TelemetryError::InvalidQuery(_))
    ));
    assert!(maintenance.previous_block_id.is_none());
}

#[test]
fn streaming_indexes_reuse_admitted_field_storage_between_appends() {
    let (encoded, blocks) = fixture(3);
    let mut reader = stream(&encoded, work()).expect("stream");
    let mut previous = None;
    for block in &blocks {
        reader.read_frame(block).expect("read");
        if block.block_id >= 60 {
            let storage = (
                reader.streamed_field.as_ptr(),
                reader.streamed_field.capacity(),
            );
            assert!(storage.1 > 0);
            if let Some(held) = previous {
                assert_eq!(storage, held);
            }
            previous = Some(storage);
        }
    }
    reader.finish().expect("exact end");
}

#[test]
fn streams_legacy_frames_in_manifest_order_and_counts_each_append_once() {
    let (encoded, blocks) = fixture(0);
    let expected = decode_tier_ingest_group(&encoded, &blocks).expect("ordinary decoder");
    let mut reader = stream(&encoded, work()).expect("open bounded stream");
    let mut block_index = 0;
    let mut counted = Vec::new();
    for append in expected {
        for (index, original) in append.frames.iter().enumerate() {
            let actual = reader
                .read_frame(&blocks[block_index])
                .expect("verified frame");
            assert_eq!(actual.tenant, append.tenant);
            assert_eq!(actual.first_offset, append.first_offset);
            assert_eq!(actual.last_offset, append.last_offset);
            assert_eq!(actual.record_count, append.record_count);
            assert_eq!(actual.frame.frame_id, original.frame_id);
            assert_eq!(actual.frame.cohort, original.cohort);
            assert_eq!(actual.frame.record_count, original.record_count);
            assert_eq!(actual.frame.structural_bytes, original.structural_bytes);
            assert_eq!(
                actual.frame.min_timestamp_unix_nanos,
                original.min_timestamp_unix_nanos
            );
            assert_eq!(
                actual.frame.max_timestamp_unix_nanos,
                original.max_timestamp_unix_nanos
            );
            assert_eq!(actual.frame.payload_offset, original.payload_offset);
            assert_eq!(actual.frame.payload_bytes, original.payload_bytes);
            assert_eq!(actual.frame.payload_checksum, original.payload_checksum);
            assert_eq!(actual.frame.index, original.index);
            assert_eq!(actual.last_in_append, index + 1 == append.frames.len());
            if actual.last_in_append {
                counted.push((actual.tenant.to_owned(), actual.record_count));
            }
            block_index += 1;
        }
    }
    assert_eq!(
        counted,
        vec![("tenant-a".into(), 2), ("tenant-b".into(), 1)]
    );
    reader.finish().expect("exact stream end");
}

#[test]
fn inflated_group_can_exceed_the_codec_slice_if_each_frame_fits() {
    let (encoded, blocks) = fixture(32);
    let mut limits = work();
    limits.max_control_object_bytes = 1152 * 1024;
    assert!(matches!(
        decode_tier_ingest_group_with_work_limits(&encoded, &blocks, Some(limits)),
        Err(TelemetryError::InvalidQuery(_)),
    ));
    let mut bounded = stream(&encoded, limits).expect("one streaming window and frame fit");
    for block in &blocks {
        bounded.read_frame(block).expect("frame fits in the slice");
    }
    bounded
        .finish()
        .expect("full group verified at the smaller limit");
}

#[test]
fn rejects_missing_extra_and_disagreeing_manifest_blocks() {
    let (encoded, blocks) = fixture(0);
    assert!(read_all(&encoded, &blocks[..2]).is_err());
    let mut extra = blocks.clone();
    extra.push(blocks[0].clone());
    assert!(read_all(&encoded, &extra).is_err());

    let mut reordered = blocks.clone();
    reordered.swap(0, 1);
    assert!(read_all(&encoded, &reordered).is_err());
    let mut changed = blocks.clone();
    changed[1].record_count += 1;
    assert!(read_all(&encoded, &changed).is_err());
    let mut changed = blocks.clone();
    changed[1].payload_offset += 1;
    assert!(read_all(&encoded, &changed).is_err());
}

#[test]
fn requires_an_exact_compressed_extent_with_a_valid_zstd_epilogue() {
    let (encoded, blocks) = fixture(0);
    let raw = zstd::bulk::decompress(&encoded[QUERY_INDEX_HEADER_BYTES..], 8 * 1024)
        .expect("legacy inflated fixture");
    let mut checked = encoded[..QUERY_INDEX_HEADER_BYTES].to_vec();
    let mut compressor = zstd::stream::write::Encoder::new(&mut checked, QUERY_INDEX_LEVEL)
        .expect("checksum encoder");
    compressor.include_checksum(true).expect("zstd checksum on");
    compressor.write_all(&raw).expect("write frame body");
    compressor.finish().expect("write epilogue");
    read_all(&checked, &blocks).expect("checksummed vintage frame");
    let last = checked.last_mut().expect("checksum ending");
    *last ^= 1;
    assert!(read_all(&checked, &blocks).is_err());
    checked.pop();
    assert!(read_all(&checked, &blocks).is_err());

    let mut concatenated = encoded.clone();
    concatenated.extend_from_slice(&encoded[QUERY_INDEX_HEADER_BYTES..]);
    assert!(read_all(&concatenated, &blocks).is_err());
    let mut changed_length = encoded.clone();
    changed_length[QUERY_INDEX_MAGIC.len()..QUERY_INDEX_HEADER_BYTES]
        .copy_from_slice(&((raw.len() - 1) as u64).to_le_bytes());
    assert!(read_all(&changed_length, &blocks).is_err());
    changed_length[QUERY_INDEX_MAGIC.len()..QUERY_INDEX_HEADER_BYTES]
        .copy_from_slice(&((raw.len() + 1) as u64).to_le_bytes());
    assert!(read_all(&changed_length, &blocks).is_err());
}

#[test]
fn refuses_frame_allocation_and_zstd_window_outside_the_work_slice() {
    let (encoded, blocks) = fixture(0);
    let mut limits = work();
    limits.max_decoded_sidecar_bytes = 1;
    let mut reader = stream(&encoded, limits).expect("header fits, first frame does not");
    assert!(matches!(
        reader.read_frame(&blocks[0]),
        Err(TelemetryError::InvalidQuery(_))
    ));

    let raw = vec![0; 2 * 1024 * 1024];
    let mut wide = QUERY_INDEX_MAGIC.to_vec();
    wide.extend_from_slice(&(raw.len() as u64).to_le_bytes());
    let mut compressor = zstd::bulk::Compressor::new(1).expect("zstd compressor");
    compressor
        .set_parameter(zstd::zstd_safe::CParameter::WindowLog(20))
        .expect("request a 1 MiB back-reference window");
    wide.extend(compressor.compress(&raw).expect("a wide zstd frame"));
    assert!(
        matches!(stream(&wide, work()), Err(TelemetryError::CorruptTier(message))
        if message.contains("memory"))
    );
}

#[test]
fn shared_templates_mix_legacy_frames_and_bound_both_readers() {
    let sequence = SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let dir = FixtureDirectory(std::env::temp_dir().join(format!(
        "shared-log-index-{}-{sequence}",
        std::process::id()
    )));
    fs::create_dir(&dir.0).expect("own test directory");
    let payload = dir.0.join("payload");
    let ix = dir.0.join("index");
    let partition = TopicPartition::new(LOGS_TOPIC_ID, LogicalPartitionId::new(0));
    let cohort = CompressionCohortId::new(3);
    let mut appends = Vec::new();
    let mut originals = Vec::new();
    let mut next = 0;
    for id in 0..4u64 {
        let n = if id == 1 { 1 } else { 256 };
        let records: Vec<_> = (0..n)
            .map(|offset| {
                let message = if n == 1 {
                    "free form".to_string()
                } else if id == 2 {
                    // Same fragments and a new textual spelling for slot two.
                    format!(
                        "shared immutable message with value [{}] and code [{:05}]",
                        9_000_000_000 + next + offset,
                        200 + offset % 4
                    )
                } else {
                    format!(
                        "shared immutable message with value [{}] and code [{}]",
                        9_000_000_000 + next + offset,
                        200 + offset % 4
                    )
                };
                DurableLog::new(
                    ShardId::new(0),
                    partition,
                    LogicalOffset::new(offset),
                    next + offset + 1,
                    message,
                    cohort,
                )
            })
            .collect();
        let indexed = encode_indexed_structural_records(&records).expect("structural");
        let frame = IndexedIngestFrame {
            frame_id: id,
            cohort,
            structural_bytes: indexed.structural.len(),
            min_timestamp_unix_nanos: next + 1,
            max_timestamp_unix_nanos: next + n,
            compressed: crate::ingest_pack::compress_structural(&indexed.structural)
                .expect("compress")
                .into(),
            index: Arc::new(indexed.index),
            templates: None,
        };
        originals.push(indexed.structural);
        appends.push(IndexedFrameAppend {
            next_checkpoint: None,
            tenant: "one".into(),
            first_offset: LogicalOffset::new(next),
            last_offset: LogicalOffset::new(next + n - 1),
            record_count: n as u32,
            frames: vec![frame],
        });
        next += n;
    }
    let prior = write_group(
        &appends,
        Some(Destination::Files(&payload, &ix, None)),
        Some((work(), 4 << 20)),
        Layout::Pages,
        None,
        &mut Attempt::default(),
    )
    .expect("prior template layout")
    .expect("shared templates")
    .blocks;
    let v2 = fs::read(&ix).expect("prior template index");
    assert!(v2.starts_with(PACK_INDEX_MAGIC));
    let prior_payload = fs::read(&payload).expect("prior payload");
    read_all(&v2, &prior).expect("legacy shared template stream");
    decode_tier_ingest_group_with_work_limits(&v2, &prior, Some(work()))
        .expect("prior template reader");
    let blocks = write_tier_ingest_group(&appends, &payload, &ix, Some((work(), 4 << 20)), None)
        .expect("write");
    let bytes = Bytes::from(fs::read(&payload).expect("payload"));
    let index = fs::read(&ix).expect("index");
    assert!(index.starts_with(SUMMARY_INDEX_MAGIC));
    assert_eq!(prior_payload, bytes.as_ref());
    eprintln!(
        "same {next} rows and {} payload bytes, {} template index bytes and {} summary index bytes",
        bytes.len(),
        v2.len(),
        index.len()
    );
    let raw = zstd::bulk::decompress(
        &index[QUERY_INDEX_HEADER_BYTES..],
        work().max_control_object_bytes,
    )
    .expect("raw");
    assert_eq!(raw[0], 2, "template dictionary");
    let literal = b"shared immutable message";
    assert_eq!(
        raw.windows(literal.len()).filter(|w| *w == literal).count(),
        1
    );
    let ordinary = decode_tier_ingest_group_with_work_limits(&index, &blocks, Some(work()))
        .expect("regular reader");
    let mut reader = stream(&index, work()).expect("stream");
    for (i, block) in blocks.iter().enumerate() {
        let item = reader.read_frame(block).expect("streamed");
        assert_eq!(item.summary.is_some(), i != 1);
        let cold = &ordinary[i].frames[0];
        assert_eq!(cold.templates.is_some(), i != 1);
        if let Some(dict) = &cold.templates {
            assert!(Arc::ptr_eq(
                dict,
                ordinary[0].frames[0].templates.as_ref().expect("shared")
            ));
        }
        let start = block.payload_offset as usize;
        for frame in [cold, &item.frame] {
            let frame =
                frame.with_payload(bytes.slice(start..start + block.payload_bytes as usize));
            assert_eq!(
                crate::ingest_pack::decompress_indexed_ingest_frame(&frame).expect("restore"),
                originals[i]
            );
        }
    }
    reader.finish().expect("end");
    let mut limited = work();
    limited.max_decoded_sidecar_bytes = originals[0].len();
    assert!(decode_tier_ingest_group_with_work_limits(&index, &blocks, Some(limited)).is_err());
    assert!(
        stream(&index, limited)
            .expect("header")
            .read_frame(&blocks[0])
            .is_err()
    );
    let mut broken = raw;
    broken[..4].copy_from_slice(&u32::MAX.to_le_bytes());
    let mut corrupt = index[..QUERY_INDEX_HEADER_BYTES].to_vec();
    corrupt.extend(zstd::bulk::compress(&broken, 1).expect("corrupt"));
    assert!(stream(&corrupt, work()).is_err());
    assert!(decode_tier_ingest_group(&corrupt, &blocks).is_err());
    for tiny in [true, false] {
        let scratch = if tiny {
            128
        } else {
            appends[1].tenant = "other".into();
            4 << 20
        };
        let original =
            write_tier_ingest_group(&appends, &payload, &ix, Some((work(), scratch)), None)
                .expect("pass through");
        let legacy = fs::read(&ix).expect("legacy index");
        assert!(legacy.starts_with(QUERY_INDEX_MAGIC));
        read_all(&legacy, &original).expect("legacy stream");
        if tiny {
            let before = fs::metadata(&payload).expect("payload size").len() + legacy.len() as u64;
            let after = (bytes.len() + index.len()) as u64;
            println!(
                "payload and index for {next} rows, {before} bytes inline and {after} bytes shared"
            );
            assert!(after < before);
        }
    }
}

#[test]
fn page_index_mixes_frame_versions_and_ignores_stale_sizing_hints() {
    use crate::{
        CatalogPageRef, CatalogRoot, MetadataField, ResourceContext, ScopeContext,
        TelemetryAttribute, TelemetryValue, TierCheckpoint, decode_structural_block,
    };
    let seq = SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let dir = FixtureDirectory(
        std::env::temp_dir().join(format!("typed-log-index-{}-{seq}", std::process::id())),
    );
    fs::create_dir(&dir.0).expect("own fixture directory");
    let payload = dir.0.join("payload");
    let ix = dir.0.join("index");
    let partition = TopicPartition::new(LOGS_TOPIC_ID, LogicalPartitionId::new(0));
    let cohort = CompressionCohortId::new(8);
    let mut appends = Vec::new();
    let mut originals = Vec::new();
    let mut first = 100;
    for (id, n) in [(7, 1), (8, 256), (9, 256), (10, 256)] {
        let rows: Vec<_> = (0..n)
            .map(|i| {
                let offset = first + i;
                let mut row = DurableLog::new(
                    ShardId::new(0),
                    partition,
                    LogicalOffset::new(i),
                    offset,
                    format!(
                        "completed request [{}] with status [{}]",
                        9_000_000_000 + offset,
                        200 + i % 4
                    ),
                    cohort,
                );
                if id > 8 {
                    let code: Arc<str> =
                        format!("{:016x}", offset.wrapping_mul(0x3b9a_589c_5f33_c8b3)).into();
                    row.fields = Arc::new(vec![MetadataField::new(
                        "attr.transaction.id",
                        Arc::clone(&code),
                    )]);
                    row.attributes = Arc::new(vec![TelemetryAttribute::new(
                        "transaction.id",
                        TelemetryValue::String(code),
                    )]);
                    row.resource = Arc::new(ResourceContext {
                        attributes: Arc::new(vec![TelemetryAttribute::new(
                            "service.name",
                            TelemetryValue::String("payments".into()),
                        )]),
                        ..Default::default()
                    });
                    row.scope = Arc::new(ScopeContext {
                        name: "queue".into(),
                        attributes: Arc::new(vec![TelemetryAttribute::new(
                            "ok",
                            TelemetryValue::Boolean(true),
                        )]),
                        ..Default::default()
                    });
                }
                row
            })
            .collect();
        let source = encode_indexed_structural_records(&rows).expect("source");
        let frame = IndexedIngestFrame {
            frame_id: id,
            cohort,
            structural_bytes: source.structural.len(),
            min_timestamp_unix_nanos: first,
            max_timestamp_unix_nanos: first + n - 1,
            compressed: crate::ingest_pack::compress_structural(&source.structural)
                .expect("compress")
                .into(),
            templates: None,
            index: Arc::new(source.index),
        };
        originals.push(decode_structural_block(&source.structural).expect("original"));
        appends.push(IndexedFrameAppend {
            tenant: "one".into(),
            first_offset: LogicalOffset::new(first),
            last_offset: LogicalOffset::new(first + n - 1),
            record_count: n as u32,
            frames: vec![frame],
            next_checkpoint: None,
        });
        first += n;
    }
    let write = |grouping, hint| {
        let blocks =
            write_tier_ingest_group(&appends, &payload, &ix, grouping, hint).expect("pack");
        let bytes = Bytes::from(fs::read(&payload).expect("payload"));
        let index = fs::read(&ix).expect("index");
        (blocks, bytes, index)
    };
    // A tied payload requires charging the original index. A failed
    // comparison must decline the plan before allocating that index.
    let mut cost = cost::Cost::default();
    for append in &appends {
        let frame = &append.frames[0];
        cost.add(
            append,
            frame,
            frame.structural_bytes,
            frame.compressed.len() as u64,
        );
    }
    let mut raw = Vec::new();
    assert!(
        !cost
            .smaller_than_input(&appends, 0, &mut raw, 16)
            .expect("too little scratch")
    );
    assert_eq!(raw.capacity(), 0);
    assert!(
        cost.smaller_than_input(&appends, 0, &mut raw, 8 << 20)
            .expect("compressed index")
    );
    let (_, old, old_index) = write(None, None);
    let grouping = Some((work(), 8 << 20));
    let prior = write_group(
        &appends,
        Some(Destination::Files(&payload, &ix, None)),
        grouping,
        Layout::Pages,
        None,
        &mut Attempt::default(),
    )
    .expect("prior page layout")
    .expect("typed pages")
    .blocks;
    let v3 = fs::read(&ix).expect("prior page index");
    assert!(v3.starts_with(PAGE_INDEX_MAGIC));
    read_all(&v3, &prior).expect("legacy page stream");
    decode_tier_ingest_group_with_work_limits(&v3, &prior, Some(work()))
        .expect("prior page reader");
    let (blocks, bytes, index) = write(grouping, None);
    let (raw, layout) = decode_index_bytes(&index, None).expect("decode");
    assert!(layout == Layout::Summaries && raw[0] == 3, "typed pages");
    assert!(bytes.len() + index.len() < old.len() + old_index.len());
    let hint = LayoutHint::from_group(4, &appends, &blocks).expect("sizing");
    let checkpoint = TierCheckpoint {
        next_placement_sequence: 7,
        next_offset: 100,
    };
    let mut root = CatalogRoot {
        format_version: 1,
        generation: 5,
        shard_id: 0,
        topic_id: "1".into(),
        partition_id: 0,
        latest_checkpoint: Some(checkpoint),
        next_block_id: 7,
        pages: vec![CatalogPageRef {
            page_sequence: 1,
            page_key: "previous".into(),
            page_bytes: 1,
            page_checksum: "00".into(),
            first_group_sequence: 4,
            last_group_sequence: 4,
            last_checkpoint: checkpoint,
            group_count: 1,
            first_offset: 0,
            last_offset: 99,
            min_timestamp_unix_nanos: 0,
            max_timestamp_unix_nanos: 99,
            min_signal_identity: None,
            max_signal_identity: None,
            correlation_filter: None,
        }],
        retired_objects: Vec::new(),
    };
    assert!(hint.compatible(&root, &appends));
    root.pages[0].last_group_sequence += 1;
    assert!(!hint.compatible(&root, &appends));
    root.pages[0].last_group_sequence -= 1;
    root.next_block_id += 1;
    assert!(!hint.compatible(&root, &appends));
    let (retry, second, second_index) = write(grouping, Some(hint));
    assert_eq!(retry, blocks);
    assert_eq!(second, bytes);
    assert_eq!(second_index, index);

    let ordinary =
        decode_tier_ingest_group_with_work_limits(&index, &blocks, Some(work())).expect("bulk");
    let mut reader = stream(&index, work()).expect("stream");
    let mut kinds = Vec::new();
    for (i, block) in blocks.iter().enumerate() {
        let item = reader.read_frame(block).expect("header");
        let start = block.payload_offset as usize;
        let compressed = bytes.slice(start..start + block.payload_bytes as usize);
        let wire =
            zstd::bulk::decompress(&compressed, block.structural_bytes as usize).expect("format");
        kinds.push(wire[..4].to_vec());
        for frame in [&item.frame, &ordinary[i].frames[0]] {
            let frame = frame.with_payload(compressed.clone());
            let raw = crate::ingest_pack::decompress_indexed_ingest_frame(&frame).expect("restore");
            assert_eq!(
                decode_structural_block(&raw).expect("typed records"),
                originals[i]
            );
        }
    }
    reader.finish().expect("end");
    for expected in [b"STLG", b"SLP2", b"SLP3"] {
        assert!(kinds.iter().any(|kind| kind == expected), "{kinds:?}");
    }
    let mut body = zstd::bulk::decompress(
        &index[QUERY_INDEX_HEADER_BYTES..],
        work().max_control_object_bytes,
    )
    .expect("decompress");
    body[4..14].fill(255);
    let mut bad = index[..QUERY_INDEX_HEADER_BYTES].to_vec();
    bad.extend(zstd::bulk::compress(&body, QUERY_INDEX_LEVEL).expect("corrupt prefix"));
    assert!(stream(&bad, work()).is_err());
    assert!(decode_tier_ingest_group(&bad, &blocks).is_err());
}

#[test]
fn declared_page_savings_include_the_index_and_manifest_length_margin() {
    let group = |object_bytes, total| Group {
        blocks: Vec::new(),
        payload: None,
        index: None,
        object_bytes,
        total,
        declared: true,
    };
    let prior = group(1000, 1100);
    assert!(!group(1000, 1100).beats(&prior));
    assert!(!group(920, 1084).beats(&prior));
    assert!(!group(1001, 1068).beats(&prior));
    assert!(group(940, 1083).beats(&prior));
}
