use super::*;
use crate::{CompressionCohortId, LOGS_TOPIC_ID, NativeQueryWorkLimits};
use shard_stream_core::{LogicalPartitionId, ShardId, TopicPartition};

fn sample() -> (IndexedIngestFrame, Vec<u8>) {
    let cohort = CompressionCohortId::new(5);
    let partition = TopicPartition::new(LOGS_TOPIC_ID, LogicalPartitionId::new(0));
    let records: Vec<_> = (0..537u64)
        .map(|n| {
            let sequence = 9_000_000_000 + n;
            let message = match n {
                0 => "free form 🦀 long-tail".to_string(),
                1 => String::new(),
                2 | 3 => format!("limits [{}] [{}]", u64::MAX - n, i64::MIN + n as i64),
                4 => format!("boundary [{}]", u64::MAX),
                5 => format!("boundary [{}]", i64::MIN),
                6 | 7 => format!("missing optional field [{n}]"),
                _ => {
                    let latency = -(n as i64);
                    let status = 200 + n % 5;
                    format!(
                        "parsed input [{sequence}] for user [{n:06}] with latency [{latency}] \
                     status [{status}] bytes [{n}.00]"
                    )
                }
            };
            DurableLog::new(
                ShardId::new(0),
                partition,
                LogicalOffset::new(n),
                1000 - n,
                message,
                cohort,
            )
        })
        .collect();
    let indexed = encode_indexed_structural_records(&records).expect("structural");
    let frame = IndexedIngestFrame {
        frame_id: 5,
        cohort,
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
        .pack(&frame, &original, false)
        .expect("transpose")
        .expect("smaller");
    frame.compressed = bytes::Bytes::copy_from_slice(packed);
    assert!(packer.templates.retained_bytes() < 1024);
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
fn template_only_members_of_a_page_pack_fit_the_same_reader_limit() {
    let (frame, _) = sample();
    let mut work = NativeQueryWorkLimits::for_ram_budget(64 << 20, 1);
    let at_limit = 2 * frame.structural_bytes + FIXED_BYTES + page::FIXED;
    work.max_decoded_sidecar_bytes = at_limit - 1;
    assert!(Packer::new(4 << 20, work).slots_eligible(&frame));
    assert!(!Packer::with_pages(8 << 20, work).eligible(&frame));
    let dict = Templates {
        contexts: Some(Box::default()),
        ..Templates::default()
    };
    assert!(
        dict.validate_frame(frame.structural_bytes, frame.record_count(), Some(work))
            .is_err()
    );
    work.max_decoded_sidecar_bytes = at_limit + 128;
    assert!(Packer::with_pages(8 << 20, work).slots_eligible(&frame));
    dict.validate_frame(frame.structural_bytes, frame.record_count(), Some(work))
        .expect("same limit");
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

#[test]
fn packed_scan_reuses_one_bounded_buffer_after_a_larger_legacy_frame() {
    let (mut frame, bytes) = sample();
    let mut work = NativeQueryWorkLimits::for_ram_budget(64 << 20, 1);
    let mut scan = Vec::new();
    let mut old = frame.clone();
    let row = DurableLog::new(
        ShardId::new(0),
        TopicPartition::new(LOGS_TOPIC_ID, LogicalPartitionId::new(0)),
        LogicalOffset::new(0),
        500,
        "a".repeat(2 * bytes.len() + FIXED_BYTES),
        frame.cohort,
    );
    let legacy = encode_indexed_structural_records(&[row]).expect("original layout");
    let legacy_len = legacy.structural.len();
    work.max_decoded_sidecar_bytes = legacy_len;
    old.index = Arc::new(legacy.index);
    old.compressed = crate::ingest_pack::compress_structural(&legacy.structural)
        .expect("legacy")
        .into();
    old.structural_bytes = legacy_len;
    crate::ingest_pack::decompress_scan_frame(&old, &mut scan).expect("larger frame");
    assert_eq!(scan, legacy.structural);
    let mut packer = Packer::new(1 << 20, NativeQueryWorkLimits::for_ram_budget(64 << 20, 1));
    let packed = packer
        .pack(&frame, &bytes, false)
        .expect("pack")
        .expect("smaller");
    frame.compressed = bytes::Bytes::copy_from_slice(packed);
    frame.templates = Some(Templates::parse(packer.dictionary().to_vec()).expect("templates"));
    prepare_scan_buffer(&mut scan, &frame, work).expect("admitted");
    assert_eq!(scan.capacity(), 0);
    crate::ingest_pack::decompress_scan_frame(&frame, &mut scan).expect("restore");
    assert_eq!(scan, bytes);
    let capacity = scan.capacity();
    assert!(capacity + FIXED_BYTES <= work.max_decoded_sidecar_bytes);
    prepare_scan_buffer(&mut scan, &frame, work).expect("reuse");
    crate::ingest_pack::decompress_scan_frame(&frame, &mut scan).expect("again");
    assert_eq!(scan.capacity(), capacity);
    assert_eq!(scan, bytes);
    work.max_decoded_sidecar_bytes = 2 * bytes.len() + FIXED_BYTES - 1;
    assert!(prepare_scan_buffer(&mut scan, &frame, work).is_err());
}

fn typed_sample() -> (IndexedIngestFrame, Vec<u8>) {
    let cohort = CompressionCohortId::new(42);
    let partition = TopicPartition::new(LOGS_TOPIC_ID, LogicalPartitionId::new(0));
    let resource = Arc::new(ResourceContext {
        schema_url: "https://example.org/resource/v1".into(),
        attributes: Arc::new(vec![
            TelemetryAttribute::new("service.name", TelemetryValue::String("edge".into())),
            TelemetryAttribute::new("slot", TelemetryValue::Integer(7)),
            TelemetryAttribute::new("slot", TelemetryValue::String("007".into())),
        ]),
        dropped_attributes_count: 3,
        ..Default::default()
    });
    let scope = Arc::new(ScopeContext {
        name: "custom-telemetry".into(),
        version: "3".into(),
        attributes: Arc::new(vec![
            TelemetryAttribute::new("sequence", TelemetryValue::Integer(i64::MIN)),
            TelemetryAttribute::new("ok", TelemetryValue::Boolean(true)),
        ]),
        ..Default::default()
    });
    let records: Vec<_> = (0..300u64)
        .map(|n| {
            let mut row = DurableLog::new(
                ShardId::new(0),
                partition,
                LogicalOffset::new(n),
                1_000 - n,
                format!("purchase completed for customer [{n}]"),
                cohort,
            );
            let id = format!("order-{:032x}", n.wrapping_mul(0x9721_b694_7328_4cd3));
            let mixed = match n % 9 {
                0 => None,
                1 => Some(TelemetryValue::Empty),
                2 => Some(TelemetryValue::Integer(-42)),
                3 => Some(TelemetryValue::String("0042".into())),
                4 => Some(TelemetryValue::DoubleBits(0x7ff8_0000_0000_0009)),
                5 => Some(TelemetryValue::Bytes(vec![1, 255, 0].into())),
                6 => Some(TelemetryValue::StringTableIndex(-42)),
                7 => Some(TelemetryValue::Array(Arc::new(vec![
                    TelemetryValue::from_f64(-0.0),
                    TelemetryValue::Empty,
                ]))),
                _ => Some(TelemetryValue::Map(Arc::clone(&resource.attributes))),
            };
            row.fields = Arc::new(vec![
                MetadataField::new("resource.service.name", "edge"),
                MetadataField::new("scope.ok", "true"),
                MetadataField::new("attr.id", id.clone()),
                MetadataField::new("attr.value", "0042"),
                MetadataField::new("attr.value", n.to_string()),
                MetadataField::new("other", format!("{n:016x}")),
            ]);
            let mut attrs = vec![
                TelemetryAttribute::new("id", TelemetryValue::String(id.into())),
                TelemetryAttribute {
                    key: "value".into(),
                    key_strindex: 7,
                    value: mixed,
                },
                TelemetryAttribute::new("value", TelemetryValue::Integer(n as i64)),
            ];
            if n % 7 == 0 {
                attrs.push(TelemetryAttribute::new(
                    "optional",
                    TelemetryValue::Boolean(false),
                ));
            }
            row.attributes = Arc::new(attrs);
            row.scope = Arc::clone(&scope);
            row.resource = Arc::clone(&resource);
            row
        })
        .collect();
    let indexed = encode_indexed_structural_records(&records).expect("encode");
    let frame = IndexedIngestFrame {
        frame_id: 1,
        cohort,
        structural_bytes: indexed.structural.len(),
        min_timestamp_unix_nanos: 701,
        max_timestamp_unix_nanos: 1000,
        compressed: crate::ingest_pack::compress_structural(&indexed.structural)
            .expect("zip")
            .into(),
        index: Arc::new(indexed.index),
        templates: None,
    };
    (frame, indexed.structural)
}

#[test]
fn compact_pages_restore_typed_values_search_projections_and_reused_contexts() {
    let (mut frame, bytes) = typed_sample();
    let original = decode_structural_block(&bytes).expect("baseline");
    let mut work = NativeQueryWorkLimits::for_ram_budget(256 << 20, 1);
    let mut packer = Packer::with_pages(8 << 20, work);
    let old = frame.compressed.len();
    let page = packer
        .pack(&frame, &bytes, false)
        .expect("page")
        .expect("compressed")
        .to_vec();
    assert!(packer.has_pages(), "expected field columns");
    let repeated = packer
        .pack(&frame, &bytes, false)
        .expect("repeat")
        .expect("compressed again");
    assert_eq!(repeated.as_slice(), page);
    assert!(packer.finish().expect("table"));
    let table = packer.dictionary();
    for key in ["custom-telemetry", "https://example.org/resource/v1"] {
        assert_eq!(
            table
                .windows(key.len())
                .filter(|w| *w == key.as_bytes())
                .count(),
            1,
            "resource and scope must be stored once per pack",
        );
    }
    assert!(
        page.len() + table.len() < old,
        "old {old}, new {}, table {}",
        page.len(),
        table.len()
    );
    frame.structural_bytes = packer.expanded_bytes();
    frame.compressed = page.into();
    frame.templates = Some(Templates::read_dictionary(table.to_vec(), true).expect("contexts"));
    let raw = crate::ingest_pack::decompress_indexed_ingest_frame(&frame).expect("expand");
    assert_eq!(
        decode_structural_block(&raw).expect("page records"),
        original
    );
    let selected = decode_structural_records(&raw, &[0, 1, 256, 299]).expect("sparse read");
    assert_eq!(selected, [0, 1, 256, 299].map(|i| original[i].clone()));
    let mut scan = Vec::new();
    work.max_decoded_sidecar_bytes = 2 * frame.structural_bytes + FIXED_BYTES + page::FIXED;
    prepare_scan_buffer(&mut scan, &frame, work).expect("exact budget");
    work.max_decoded_sidecar_bytes -= 1;
    assert!(prepare_scan_buffer(&mut scan, &frame, work).is_err());
    assert!(Templates::read_dictionary(table[1..].to_vec(), true).is_err());
    let mut packed =
        zstd::bulk::decompress(&frame.compressed, frame.structural_bytes).expect("packed");
    let mut at = 4;
    read_section(&packed, &mut at).expect("head");
    packed[at..at + 10].fill(0xff);
    assert!(restore(&frame, &mut packed).is_err());
}
