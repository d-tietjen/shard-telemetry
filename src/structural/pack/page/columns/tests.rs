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
    restore(&encoded, &mut at, None, None, &mut result).expect("restore");
    assert_eq!(result, raw);
    assert_eq!(at, encoded.len());
    assert!(restore(&encoded[..at - 1], &mut 0, None, None, &mut result).is_err());
    Some(encoded)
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
