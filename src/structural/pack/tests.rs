use super::*;
use crate::{CompressionCohortId, LOGS_TOPIC_ID, NativeQueryWorkLimits};
use shard_stream_core::{LogicalPartitionId, ShardId, TopicPartition};

fn sample() -> (IndexedIngestFrame, Vec<u8>) {
    let cohort = CompressionCohortId::new(5);
    let partition = TopicPartition::new(LOGS_TOPIC_ID, LogicalPartitionId::new(0));
    let records: Vec<_> = (0..537u64).map(|n| {
        let sequence = 9_000_000_000 + n;
        let message = match n {
            0 => "free form 🦀 long-tail".to_string(),
            1 => String::new(),
            2 | 3 => format!("limits [{}] [{}]",u64::MAX-n, i64::MIN+n as i64),
            4 | 5 => format!("boundary [{}]", if n==4 {u64::MAX.to_string()} else {i64::MIN.to_string()}),
            6 | 7 => format!("missing optional field [{n}]"),
            _ => format!("parsed input [{sequence}] for user [{n:06}] with latency [{}] status [{}] bytes [{n}.00]", -(n as i64), 200+n%5),
        };
        DurableLog::new(ShardId::new(0),partition,LogicalOffset::new(n),1000-n,message,cohort)
    }).collect();
    let indexed = encode_indexed_structural_records(&records).expect("structural");
    let frame = IndexedIngestFrame {
        frame_id: 5,
        cohort,
        record_count: records.len() as u32,
        structural_bytes: indexed.structural.len(),
        min_timestamp_unix_nanos: 464,
        max_timestamp_unix_nanos: 1000,
        compressed: crate::ingest_pack::compress_structural(&indexed.structural)
            .expect("compress")
            .into(),
        index: Arc::new(indexed.index),
        templates: None,
    };
    (frame, indexed.structural)
}

#[test]
fn typed_slots_preserve_exact_bytes_across_seek_boundaries() {
    let (mut frame, original) = sample();
    let work = NativeQueryWorkLimits::for_ram_budget(64 << 20, 1);
    assert!(!Packer::new(64, work).eligible(&frame));
    let mut packer = Packer::new(1 << 20, work);
    assert!(packer.eligible(&frame));
    let packed = packer
        .pack(&frame, &original)
        .expect("transpose")
        .expect("smaller");
    frame.compressed = bytes::Bytes::copy_from_slice(packed);
    frame.templates = Some(Templates::parse(packer.dictionary().to_vec()).expect("dictionary"));
    let decoded = crate::ingest_pack::decompress_indexed_ingest_frame(&frame).expect("expand");
    assert_eq!(decoded, original);
    let rows = decode_structural_block(&decoded).expect("materialize");
    assert_eq!(rows[0].message.as_ref(), "free form 🦀 long-tail");
    assert!(rows[256].message.contains("[000256]"));
    assert_eq!(rows[512].timestamp_unix_nanos, 488);
    assert!(rows[5].message.contains("-9223372036854775808"));
}

#[test]
fn reject_missing_slots_unknown_kinds_and_broken_references() {
    let (mut frame, original) = sample();
    let mut packer = Packer::new(1 << 20, NativeQueryWorkLimits::for_ram_budget(64 << 20, 1));
    assert!(
        packer
            .transpose(&original, &frame.index)
            .expect("transpose")
    );
    frame.templates = Some(Templates::parse(packer.dictionary().to_vec()).expect("dictionary"));
    let packed = packer.encoded;
    let mut at = prefix(&packed, MAGIC, &frame.index).expect("prefix");
    let _ = read_usize(&packed, &mut at).expect("size");
    let raw = at + frame.index.layout_count as usize - 1 + 4;
    let mut first = raw + 1;
    read_bytes(&packed, &mut first).expect("fallback");
    for pos in [at, raw, first] {
        let mut bad = packed.clone();
        bad[pos] = 255;
        assert!(restore(&frame, &mut bad).is_err());
    }
    let mut short = packed.clone();
    short[first + 1] = 0;
    assert!(restore(&frame, &mut short).is_err());
    let mut bad = packed;
    frame.structural_bytes += 1;
    assert!(restore(&frame, &mut bad).is_err());
}

#[test]
fn tag_collisions_and_full_tables_never_alias_or_grow() {
    let mut dict = Templates::default();
    for n in 0..MAX_DEFINITIONS {
        let mut bytes = vec![1];
        append_bytes(&mut bytes, format!("literal {n}").as_bytes()).expect("fragment");
        assert_eq!(
            dict.intern(&bytes, 0, 77, MAX_BYTES).expect("intern"),
            Some(n as u8)
        );
    }
    let charge = dict.retained_bytes();
    assert_eq!(
        dict.intern(b"\x01\x03new", 0, 77, MAX_BYTES).expect("full"),
        None
    );
    assert_eq!(
        dict.intern(b"\x01\x09literal 0", 0, 77, MAX_BYTES)
            .expect("hit"),
        Some(0)
    );
    assert_eq!(charge, dict.retained_bytes());
    let mut small = Templates::default();
    assert_eq!(small.intern(b"\x01\x03abc", 0, 1, 4).expect("cap"), None);
    assert_eq!(small.bytes.capacity(), 0);
    assert!(Templates::charge(MAX_BYTES + 1).is_err());
    assert!(Templates::parse(vec![1, 9, b'a']).is_err());
    let mut over = dict.bytes;
    over.extend_from_slice(&[1, 0]);
    assert!(Templates::parse(over).is_err());
}
