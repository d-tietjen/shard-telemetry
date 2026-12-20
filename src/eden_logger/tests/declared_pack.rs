use super::*;
use crate::ingest_pack::IndexedIngestFrame;
use crate::stripe::IndexedFrameAppend;
use crate::tier_ingest::{
    TierIngestIndexReader, decode_tier_ingest_group, write_tier_ingest_group,
};
use shard_stream_core::LogicalOffset;

fn source(rows: u32, raw: bool) -> IndexedIngestFrame {
    let config = config();
    let (sink, _receiver) = Sink::new(config.limits).expect("pool");
    let template = sink.register(&DATA).expect("register");
    let mut batch = sink.batch(Source::default()).expect("batch");
    for i in 0..u64::from(rows) {
        let context = Context {
            timestamp_unix_nanos: 4000 + i,
            observed_timestamp_unix_nanos: 4001 + i,
            ..Context::default()
        };
        if raw {
            assert_eq!(
                batch.push_raw(
                    LogLevel::Info,
                    LogAudience::Internal,
                    context,
                    "raw status=200"
                ),
                Ok(Outcome::Staged)
            );
            continue;
        }
        let id = format!("node-{:016x}", i.wrapping_mul(0x9721_b694_7328_4cd3));
        let values = [
            Value::Text(&id),
            Value::U64(u64::MAX - i),
            Value::F64Bits(42.25_f64.to_bits()),
        ];
        assert_eq!(batch.push(&template, context, &values), Ok(Outcome::Staged));
    }
    let router = TelemetryRouter::new(NonZeroU16::new(1).expect("partition"));
    let mut partitions = prepare(router, &config, 10, &batch).expect("prepare");
    let partition = partitions.pop().expect("one partition");
    let mut frames = decode_indexed_ingest_frames(
        bytes::Bytes::copy_from_slice(&partition.envelope.payload),
        None,
        rows,
    )
    .expect("WAL frames");
    assert_eq!(frames.len(), 1);
    frames.pop().expect("one frame")
}

#[test]
fn declared_arguments_share_one_value_across_messages_and_typed_reads() {
    let frame = source(512, false);
    let original =
        decode_structural_block(&decompress_indexed_ingest_frame(&frame).expect("WAL input"))
            .expect("WAL rows");
    let mut appends = Vec::new();
    for i in 0..2u64 {
        let mut next = frame.clone();
        next.frame_id = i + 1;
        appends.push(IndexedFrameAppend {
            next_checkpoint: None,
            tenant: "test".into(),
            first_offset: LogicalOffset::new(i * 512),
            last_offset: LogicalOffset::new(i * 512 + 511),
            record_count: 512,
            frames: vec![next],
        });
    }
    let dir = std::env::temp_dir().join(format!("declared-pack-{}", std::process::id()));
    std::fs::create_dir(&dir).expect("new directory");
    let payload = dir.join("payload.pack");
    let index = dir.join("query-index");
    let work = NativeQueryWorkLimits::for_ram_budget(256 << 20, 1);
    let blocks = write_tier_ingest_group(&appends, &payload, &index, Some((work, 32 << 20)), None)
        .expect("publish");
    let wire = std::fs::read(&index).expect("query index");
    let bytes = bytes::Bytes::from(std::fs::read(&payload).expect("payload"));
    std::fs::remove_dir_all(dir).expect("remove fixture");
    eprintln!(
        "declared pack for 1024 logs used {} payload and {} index bytes",
        bytes.len(),
        wire.len()
    );
    assert_eq!(&wire[..8], b"SLTQIX6\0");
    let decoded = decode_tier_ingest_group(&wire, &blocks).expect("fresh reader");
    assert_eq!(decoded.len(), 2);
    let mut old = wire.clone();
    old[6] = b'4';
    assert!(decode_tier_ingest_group(&old, &blocks).is_err());
    for append in decoded {
        let entry = &append.frames[0];
        let start = entry.payload_offset as usize;
        let slice = bytes.slice(start..start + entry.payload_bytes as usize);
        let compact = zstd::bulk::decompress(&slice, 512 << 10).expect("compact page");
        assert_eq!(&compact[..4], b"SLP4");
        let restored =
            decompress_indexed_ingest_frame(&entry.with_payload(slice)).expect("restore");
        assert_eq!(
            decode_structural_block(&restored).expect("typed read"),
            original
        );
    }
}

#[test]
fn mixed_pages_reopen_through_a_stream_and_keep_wal_frames_under_pressure() {
    let dir = std::env::temp_dir().join(format!("mixed-log-pages-{}", std::process::id()));
    std::fs::create_dir(&dir).expect("new directory");
    let payload = dir.join("payload");
    let index = dir.join("index");
    let work = NativeQueryWorkLimits::for_ram_budget(256 << 20, 1);
    let mut appends = Vec::new();
    let mut first = 0;
    for (i, raw) in [false, true, false].into_iter().enumerate() {
        let count = if raw { 1 } else { 512 };
        let mut frame = source(count, raw);
        frame.frame_id = 1 + i as u64;
        appends.push(IndexedFrameAppend {
            next_checkpoint: None,
            tenant: "test".into(),
            first_offset: LogicalOffset::new(first),
            last_offset: LogicalOffset::new(first + u64::from(count) - 1),
            record_count: count,
            frames: vec![frame],
        });
        first += u64::from(count);
    }
    for (budget, magic) in [(128, b"SLTQIX1\0"), (32 << 20, b"SLTQIX6\0")] {
        let blocks =
            write_tier_ingest_group(&appends, &payload, &index, Some((work, budget)), None)
                .expect("seal");
        let wire = std::fs::read(&index).expect("index");
        let data = bytes::Bytes::from(std::fs::read(&payload).expect("payload"));
        assert_eq!(&wire[..8], magic);
        let mut stream = TierIngestIndexReader::open(
            std::io::BufReader::with_capacity(7, wire.as_slice()),
            wire.len() as u64,
            work,
        )
        .expect("fresh stream");
        assert_eq!(blocks.len(), appends.len());
        for (block, local) in blocks.iter().zip(&appends) {
            let frame = stream.read_frame(block).expect("index entry").frame;
            let start = frame.payload_offset as usize;
            let piece = data.slice(start..start + frame.payload_bytes as usize);
            let expected = &local.frames[0];
            if budget == 128 || local.record_count == 1 {
                assert_eq!(piece, expected.compressed);
            }
            let loaded =
                decompress_indexed_ingest_frame(&frame.with_payload(piece)).expect("read page");
            let original = decompress_indexed_ingest_frame(expected).expect("read WAL");
            assert_eq!(
                decode_structural_block(&loaded).expect("stored"),
                decode_structural_block(&original).expect("input")
            );
        }
        stream.finish().expect("exact end");
    }
    std::fs::remove_dir_all(dir).expect("remove fixture");
}
