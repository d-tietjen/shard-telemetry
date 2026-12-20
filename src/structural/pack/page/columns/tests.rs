use super::*;

fn round_trip(mode: u8, kind: Kind, cells: &[&[u8]]) -> Option<Vec<u8>> {
    let mut plan = Columns::default();
    plan.reset(1 << 16);
    let mut raw = Vec::new();
    for cell in cells {
        plan.cell(kind, 1, &[], cell).expect("cell");
        if kind == Kind::Field {
            append_bytes(&mut raw, cell).expect("field");
        } else {
            raw.extend_from_slice(cell);
        }
    }
    let mut encoded = Vec::new();
    append_bytes(&mut encoded, &plan.layout).expect("layout");
    encoded.extend_from_slice(&[1, kind as u8, 0]);
    let column = &plan.columns[0];
    let values = Values {
        arena: &plan.arena,
        pos: column.first,
        n: column.count,
    };
    let mut candidate = vec![mode];
    if !write_values(kind, mode, values, &mut candidate, column.bytes).expect("candidate") {
        return None;
    }
    append_bytes(&mut encoded, &candidate).expect("write");
    let mut result = vec![0; raw.len()];
    let mut at = 0;
    if mode == DELTA {
        assert!(restore(&encoded, &mut 0, None, None, &mut result).is_err());
        restore_fields(&encoded, &mut at, &[], &mut result, true).expect("SLP4");
        assert!(restore_fields(&encoded[..at - 1], &mut 0, &[], &mut result, true).is_err());
    } else {
        restore(&encoded, &mut at, None, None, &mut result).expect("restore");
    }
    assert_eq!(result, raw);
    assert_eq!(at, encoded.len());
    assert!(restore(&encoded[..at - 1], &mut 0, None, None, &mut result).is_err());
    Some(encoded)
}

#[test]
fn ordinal_deltas_preserve_partition_gaps_and_decline_lossy_spellings() {
    let values = &[b"0".as_slice(), b"2", b"2", b"128", b"131", b"4294967295"];
    round_trip(DELTA, Kind::Field, values).expect("unsigned gaps");
    for last in [b"4".as_slice(), b"08", b"-1", b"4294967296", b"6ms"] {
        assert!(round_trip(DELTA, Kind::Field, &[b"5", last]).is_none());
    }
    let mut frame = round_trip(DELTA, Kind::Field, &[b"1", b"4294967295"]).expect("two ordinals");
    let first = frame.len() - 6;
    assert_eq!(frame[first], 1);
    frame[first] = 2;
    assert!(restore_fields(&frame, &mut 0, &[], &mut [0; 13], true).is_err());
}

#[test]
fn physical_lanes_require_lossless_spelling_and_exact_lengths() {
    for (mode, values) in [
        (
            SIGNED,
            &[
                b"-9223372036854775808".as_slice(),
                b"0",
                b"9223372036854775807",
            ],
        ),
        (UNSIGNED, &[b"0".as_slice(), b"25", b"18446744073709551615"]),
        (
            HEX,
            &[b"00000000".as_slice(), b"0123456789abcdef", b"abcdef01"],
        ),
        (
            UUID,
            &[b"12345678-9abc-def0-1234-56789abcdef0".as_slice(); 3],
        ),
    ] {
        round_trip(mode, Kind::Field, values).expect("lossless");
    }
    for (mode, value) in [
        (SIGNED, b"-0".as_slice()),
        (SIGNED, b"+1"),
        (SIGNED, b"0042"),
        (SIGNED, b"-9223372036854775809"),
        (UNSIGNED, b"-12"),
        (UNSIGNED, b"18446744073709551616"),
        (HEX, b"0123ABCD"),
        (UUID, b"12345678-9abc-def0-1234-56789ABCDEF0"),
    ] {
        assert!(round_trip(mode, Kind::Field, &[value]).is_none());
        round_trip(DIRECT, Kind::Field, &[value]).expect("literal");
    }
    let mut dictionary =
        round_trip(DICTIONARY, Kind::Field, &[b"repeated value".as_slice(); 12]).expect("codes");
    let end = dictionary.len();
    // One entry, twelve codes, one two-byte directory entry and the count.
    dictionary[end - 4] = 1;
    let mut out = [0; 180];
    assert!(restore(&dictionary, &mut 0, None, None, &mut out).is_err());
}

#[test]
fn sole_viable_column_needs_no_trial_compressor_or_second_buffer() {
    let mut plan = Columns::default();
    plan.reset(1 << 16);
    let mut raw = Vec::new();
    for i in 0..320 {
        let s = format!("resource/path/{i:05}");
        plan.cell(Kind::Field, 1, &[], s.as_bytes()).expect("cell");
        append_bytes(&mut raw, s.as_bytes()).expect("field");
    }
    assert_eq!(plan.columns[0].modes, 0);
    let mut encoded = Vec::new();
    plan.encode(&mut encoded).expect("encode");
    assert_eq!(plan.compressed.capacity(), 0);
    let mut result = vec![0; raw.len()];
    restore(&encoded, &mut 0, None, None, &mut result).expect("direct");
    assert_eq!(result, raw);
}

#[test]
fn pruned_columns_match_exhaustive_compressed_cost_including_ties() {
    for pair in [
        ["0", "18446744073709551615"],
        ["-9223372036854775808", "9223372036854775807"],
        ["00000000", "12345678"],
        ["12345678", "87654321"],
        ["000000000000000000000000000000000000", "abcdef01"],
        ["12345678-9abc-def0-1234-56789abcdef0"; 2],
        ["+1", "-0"],
        ["resource", ""],
        ["0007", "7"],
        ["0123ABCD", "abcdef01"],
        ["18446744073709551616", "-1"],
    ] {
        let mut plan = Columns::default();
        plan.reset(1 << 16);
        for cell in pair.iter().cycle().take(128) {
            plan.cell(Kind::Field, 1, &[], cell.as_bytes())
                .expect("cell");
        }
        let c = &plan.columns[0];
        let mut choices = Vec::new();
        for mode in [DIRECT, DICTIONARY, UNSIGNED, SIGNED, HEX, UUID] {
            let mut candidate = vec![mode];
            let values = Values {
                arena: &plan.arena,
                pos: c.first,
                n: c.count,
            };
            if write_values(c.kind, mode, values, &mut candidate, c.bytes).expect("encode") {
                if mode >= UNSIGNED {
                    assert_ne!(c.modes & (1 << mode), 0, "{mode} {pair:?}");
                }
                let cost = encoded_cost(&candidate, &mut Vec::new()).expect("score");
                choices.push((cost, candidate));
            }
        }
        let (_, expected) = choices.iter().min_by_key(|x| x.0).expect("direct");
        let mut encoded = Vec::new();
        plan.encode(&mut encoded).expect("page");
        let mut at = 0;
        assert_eq!(read_bytes(&encoded, &mut at).expect("layout"), plan.layout);
        assert_eq!(read_usize(&encoded, &mut at).expect("count"), 1);
        assert_eq!(
            read_byte(&encoded, &mut at).expect("kind"),
            Kind::Field as u8
        );
        assert!(read_bytes(&encoded, &mut at).expect("prefix").is_empty());
        assert_eq!(
            read_bytes(&encoded, &mut at).expect("mode"),
            expected,
            "{pair:?}"
        );
        assert_eq!(at, encoded.len());
    }
}

#[test]
fn native_columns_reconstruct_messagepack_before_typed_decode() {
    let min = rmp_serde::to_vec(&i64::MIN).expect("integer");
    let max = rmp_serde::to_vec(&i64::MAX).expect("integer");
    let bits = rmp_serde::to_vec(&0x7ff8_0000_0000_0009u64).expect("bits");
    let bytes = rmp_serde::to_vec(&(0..=255u8).collect::<Vec<_>>()).expect("bytes");
    round_trip(NATIVE, Kind::Integer, &[&min, &max]).expect("integers");
    round_trip(NATIVE, Kind::Bits, &[&bits, &[0]]).expect("double bits");
    round_trip(NATIVE, Kind::Binary, &[&[0x90], &bytes]).expect("bytes");
}

#[test]
fn unsupported_cardinality_and_scratch_limits_decline_before_growth() {
    let mut plan = Columns::default();
    plan.reset(1);
    assert!(plan.cell(Kind::Text, 3, &[], b"oversized").is_err());
    assert_eq!(plan.arena.capacity(), 0);
    plan.reset(1 << 16);
    for n in 0..MAX_COLUMNS {
        plan.cell(Kind::Field, n as u64, &[], b"x").expect("column");
    }
    assert!(
        plan.cell(Kind::Field, MAX_COLUMNS as u64, &[], b"y")
            .is_err()
    );
    assert_eq!(plan.columns.capacity(), MAX_COLUMNS);
}
