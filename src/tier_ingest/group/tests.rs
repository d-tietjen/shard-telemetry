use super::*;
use crate::{DurableLog, LOGS_TOPIC_ID, MetadataField};
use shard_stream_core::{LogicalPartitionId, PlacementSequence, ShardId, TopicPartition};
use shard_stream_engine::DurableSinkCheckpoint;

fn single(id: u64, cohort: u64, message: &str, fields: Vec<MetadataField>) -> IndexedFrameAppend {
    let partition = TopicPartition::new(LOGS_TOPIC_ID, LogicalPartitionId::new(0));
    let cohort = CompressionCohortId::new(cohort);
    let mut row = DurableLog::new(
        ShardId::new(0),
        partition,
        LogicalOffset::new(0),
        id,
        message,
        cohort,
    );
    row.fields = Arc::new(fields);
    let source = encode_indexed_structural_records(&[row]).expect("source");
    let frame = IndexedIngestFrame {
        frame_id: id + 1,
        cohort,
        structural_bytes: source.structural.len(),
        min_timestamp_unix_nanos: id,
        max_timestamp_unix_nanos: id,
        compressed: crate::ingest_pack::compress_structural(&source.structural)
            .expect("payload")
            .into(),
        templates: None,
        index: Arc::new(source.index),
    };
    IndexedFrameAppend {
        tenant: "test".into(),
        first_offset: LogicalOffset::new(id),
        last_offset: LogicalOffset::new(id),
        record_count: 1,
        frames: vec![frame],
        next_checkpoint: Some(DurableSinkCheckpoint {
            topic_partition: partition,
            next_placement_sequence: PlacementSequence::new(id + 1),
            next_offset: LogicalOffset::new(id + 1),
        }),
    }
}

#[test]
fn repeated_keys_must_fit_the_readers_full_reorder_window() {
    let fields = vec![MetadataField::new("k".repeat(1024), "v"); 16];
    let appends: Vec<_> = (0..4)
        .map(|i| single(i, i % 2, "event", fields.clone()))
        .collect();
    let mut work = NativeQueryWorkLimits::for_ram_budget(128 << 20, 1);
    let plan = |limits| {
        Groups::default()
            .next(&appends, limits, 8 << 20, true)
            .expect("plan")
    };
    assert!(plan(work).is_some());
    // Each original row fits alone. Dictionary compression hides 15 of
    // the 16 occurrences of its key from a structural-length estimate.
    work.max_winner_bytes = 32 << 10;
    assert!(plan(work).is_none());
}

#[test]
fn wide_attribute_tables_decline_before_decoding_rows() {
    let fields = (0..2_000)
        .map(|n| MetadataField::new(format!("{n:04}"), "v"))
        .collect();
    let appends = [
        single(0, 0, "wide", fields),
        single(1, 1, "small", vec![]),
        single(2, 1, "small", vec![]),
    ];
    let work = NativeQueryWorkLimits::for_ram_budget(128 << 20, 1);
    let mut groups = Groups::default();
    assert!(
        groups
            .next(&appends, work, 128 << 10, true)
            .expect("plan")
            .is_none()
    );
    assert_eq!(groups.decoded.capacity(), 0);
}

#[test]
fn growing_postings_preserve_original_frames_at_the_control_limit() {
    // Repeating a literal creates term postings in a rebuilt frame.
    // Each frame fits, but two sets of postings exceed the reader cap.
    let mut seed = 123_u32;
    let mut message = String::new();
    for _ in 0..320 {
        for _ in 0..20 {
            seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
            message.push((b'a' + (seed >> 24) as u8 % 26) as char);
        }
        message.push(' ');
    }
    let appends: Vec<_> = (0..4).map(|i| single(i, i % 2, &message, vec![])).collect();
    let mut work = NativeQueryWorkLimits::for_ram_budget(128 << 20, 1);
    let scratch = 16 << 20;
    let (_, joined) = Groups::default()
        .next(&appends, work, scratch / 2, true)
        .expect("plan")
        .expect("profitable merge");
    assert_eq!(joined.frames.len(), 2);
    let mut raw = Vec::new();
    joined.frames[0].index.encode_into(&mut raw).expect("index");
    work.max_control_object_bytes = raw.len() + 128;
    let dir = std::env::temp_dir().join(format!("shard-log-regroup-{}", std::process::id()));
    fs::create_dir(&dir).expect("test directory");
    let index = dir.join("index");
    let blocks = write_tier_ingest_group(
        &appends,
        &dir.join("payload"),
        &index,
        Some((work, scratch)),
        None,
    )
    .expect("publish");
    let encoded = fs::read(&index).expect("index bytes");
    fs::remove_dir_all(dir).expect("cleanup");
    let read = decode_tier_ingest_group_with_work_limits(&encoded, &blocks, Some(work))
        .expect("cold read with publication limits");
    assert_eq!(read.len(), appends.len());
}
