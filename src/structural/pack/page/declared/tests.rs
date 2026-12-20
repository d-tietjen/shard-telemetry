use super::*;
use crate::TelemetryValue::{self, Array, Empty, Integer, String as Text};

fn declaration(kind: i64, render: i64, width: i64, missing: TelemetryValue) -> Vec<u8> {
    rmp_serde::to_vec(&Array(Arc::new(vec![
        Text("status=".into()),
        Text("code".into()),
        Integer(kind),
        Text("http".into()),
        missing,
        Integer(render),
        Integer(width),
        Text(".".into()),
    ])))
    .expect("encode definition")
}

fn table() -> Arc<Templates> {
    Templates::parse(b"\x02\x07status=\x01.".to_vec()).expect("literal sequence")
}

fn intern(bytes: &[u8], contexts: &mut Contexts) -> usize {
    let mut input = bytes;
    let id = schema::intern(&mut input, &table(), &[0], contexts, 4096).expect("intern");
    assert!(input.is_empty());
    id
}

#[test]
fn shared_literals_have_one_descriptor_per_distinct_declaration() {
    let mut builder = Builder {
        declared: true,
        limit: 4096,
        ..Builder::default()
    };
    let first = declaration(2, 0, 0, Empty);
    let second = declaration(2, 3, 16, Text("unknown".into()));
    let a = intern(&first, &mut builder.contexts);
    let b = intern(&second, &mut builder.contexts);
    assert_eq!(intern(&first, &mut builder.contexts), a);
    assert_ne!(a, b);
    assert_eq!(builder.contexts.entries.len(), 5);
    assert_eq!(
        builder.contexts.part(a, Part::Schema).expect("descriptor"),
        [0, 2 | 64, 0, 1]
    );
    builder.finish(&table().bytes).expect("dictionary");
    let encoded = &builder.dictionary;
    for word in [b"status=".as_slice(), b"code", b"http", b"unknown"] {
        assert_eq!(
            encoded.windows(word.len()).filter(|w| *w == word).count(),
            1
        );
    }
    let fresh = Templates::declared_dictionary(encoded).expect("reader");
    let symbols = fresh.contexts.as_ref().expect("symbols");
    // The larger destination is available only to a declared dictionary
    // with the full reader allowance, never to the native transfer codec.
    let mut limits = crate::NativeQueryWorkLimits::for_ram_budget(256 << 20, 1);
    let bytes = MAX_FRAME + 1;
    let charge = 2 * bytes + FIXED_BYTES + FIXED;
    limits.max_decoded_sidecar_bytes = charge;
    fresh
        .validate_frame(bytes, 1, Some(limits))
        .expect("full reservation");
    assert!(crate::structural::pack::validate_expansion(bytes, 1, Some(limits)).is_err());
    assert!(table().validate_frame(bytes, 1, Some(limits)).is_err());
    assert!(
        fresh
            .validate_frame(MAX_DECLARED_EXPANSION + 1, 1, None)
            .is_err()
    );
    limits.max_decoded_sidecar_bytes -= 1;
    assert!(fresh.validate_frame(bytes, 1, Some(limits)).is_err());
    for (id, original) in [(a, first), (b, second)] {
        let reader = schema::Schema::open(id, &fresh, symbols).expect("descriptor");
        let mut out = Output {
            bytes: &mut [0; 256],
            cursor: 0,
        };
        reader.restore(&mut out).expect("reconstruct");
        assert_eq!(&out.bytes[..out.cursor], original);
    }
    for end in 0..encoded.len() {
        assert!(Templates::declared_dictionary(&encoded[..end]).is_err());
    }
    assert!(Templates::read_dictionary(encoded.clone(), true).is_err());
}

#[test]
fn invalid_symbol_schema_and_layout_references_never_resolve() {
    let mut contexts = Contexts::default();
    let id = intern(&declaration(2, 0, 0, Empty), &mut contexts);
    let table = table();
    let start = contexts.entries[id].start as usize;
    assert!(schema::Schema::open(0, &table, &contexts).is_err());
    assert!(schema::Schema::open(usize::MAX, &table, &contexts).is_err());
    for (byte, value) in [(0, 1), (1, 7), (2, 127), (2, id as u8), (3, 127)] {
        let original = contexts.bytes[start + byte];
        contexts.bytes[start + byte] = value;
        assert!(validate(&table, &contexts).is_err());
        contexts.bytes[start + byte] = original;
    }
    validate(&table, &contexts).expect("intact");
    let mut input = declaration(2, 0, 0, Empty);
    let mut fresh = Contexts::default();
    assert!(schema::intern(&mut input.as_slice(), &table, &[0], &mut fresh, 1).is_err());
    assert!(fresh.entries.is_empty());
    input.clear();
    assert!(schema::intern(&mut input.as_slice(), &table, &[0], &mut fresh, 4096).is_err());
}

#[test]
fn projection_checks_exact_spelling_and_long_lengths_before_eliding_values() {
    let table = table();
    let mut contexts = Contexts::default();
    for (kind, render, width, typed, expected) in [
        (0, 0, 0, TelemetryValue::Boolean(true), "true".to_owned()),
        (1, 2, 8, Integer(-7), "-0000007".to_owned()),
        (2, 3, 16, Integer(-1), "ffffffffffffffff".to_owned()),
        (
            3,
            4,
            3,
            TelemetryValue::DoubleBits((-0.0f64).to_bits()),
            "-0.000".to_owned(),
        ),
        (4, 1, 0, Text("a\nb".into()), "\"a\\nb\"".to_owned()),
        (4, 0, 0, Text("π".repeat(128).into()), "π".repeat(128)),
        (4, 0, 0, Text("x".repeat(16_384).into()), "x".repeat(16_384)),
        (4, 0, 0, Text("".into()), String::new()),
        (
            5,
            0,
            0,
            TelemetryValue::Bytes(Arc::from([0, 1, 255])),
            "0001ff".to_owned(),
        ),
        (2, 0, 0, Empty, "unknown".to_owned()),
    ] {
        let id = intern(
            &declaration(kind, render, width, Text("unknown".into())),
            &mut contexts,
        );
        let schema = schema::Schema::open(id, &table, &contexts).expect("schema");
        let bytes = rmp_serde::to_vec(&typed).expect("value");
        schema
            .visit(|p| {
                let mut input = bytes.as_slice();
                projection::verify(p, &mut input, expected.as_bytes())?;
                assert!(input.is_empty());
                assert!(projection::verify(p, &mut bytes.as_slice(), b"wrong").is_err());
                let n = expected.len() + varint_length(expected.len() as u64);
                let mut storage = vec![0u8; n];
                let mut out = Output {
                    bytes: &mut storage,
                    cursor: 0,
                };
                projection::restore(p, &mut bytes.as_slice(), &mut out)?;
                assert_eq!(out.cursor, n);
                assert_eq!(read_bytes(out.bytes, &mut 0)?, expected.as_bytes());
                let mut short = Output {
                    bytes: &mut storage[..n - 1],
                    cursor: 0,
                };
                assert!(projection::restore(p, &mut bytes.as_slice(), &mut short).is_err());
                Ok(())
            })
            .expect("exact");
    }
}

#[test]
fn constant_column_is_a_single_value_with_exact_consumption() {
    let mut columns = columns::Columns::default();
    let mut contexts = Contexts::default();
    let name = b"\xa4code";
    contexts
        .intern(name, Part::Symbol, 256)
        .expect("symbol")
        .expect("id");
    let prefix = b"\x93\xa4code\x00\x81\xa7Integer";
    let cell = b"\xcd\x01\xf4";
    columns.reset(64 << 10);
    for _ in 0..512 {
        columns
            .cell(columns::Kind::Integer, 0, prefix, cell)
            .expect("cell");
    }
    let mut wire = Vec::new();
    columns
        .encode_typed(&mut wire, Some(&contexts))
        .expect("constant");
    assert!(!wire.windows(name.len()).any(|v| v == name));
    assert_eq!(wire.windows(cell.len()).filter(|v| *v == cell).count(), 1);
    let raw = [prefix.as_slice(), cell].concat().repeat(512);
    let mut dest = vec![0; raw.len()];
    columns::restore_declared(&wire, &mut 0, &contexts, &mut dest).expect("restore");
    assert_eq!(dest, raw);
    assert!(columns::restore(&wire, &mut 0, Some(&contexts), None, &mut dest).is_err());
    assert!(columns::restore_declared(&wire, &mut 0, &Contexts::default(), &mut dest).is_err());
    let count = wire.len() - cell.len() - 2;
    assert_eq!(wire[count..count + 2], [0x80, 0x04]);
    for delta in [3, 5] {
        wire[count + 1] = delta;
        assert!(columns::restore_declared(&wire, &mut 0, &contexts, &mut dest).is_err());
    }
}
