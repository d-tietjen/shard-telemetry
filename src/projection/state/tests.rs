//! Storage invariants are checked separately from the public result tests.

use super::*;
use crate::projection::read::Cell;

fn signature(function: Function, kind: Type) -> ProjectionStateType {
    let field = ProjectionColumn {
        name: "v".into(),
        kind,
        nullable: false,
    };
    ProjectionStateType::new(function, Some(&field)).expect("type")
}

fn raw(signature: ProjectionStateType, value: Cell<'_>) -> Vec<u8> {
    let sample = signature.sample(Some(value)).expect("sample");
    let ProjectionValue::State(state) = signature.encode(&sample) else {
        panic!("state")
    };
    state.as_bytes().to_vec()
}

#[test]
fn codec_rejects_invalid_signatures_widths_bounds_counts_and_nonfinite_payloads() {
    let sig = signature(Function::Min, Type::Int32);
    let valid = raw(sig, Cell::Int32(i32::MIN));
    assert!(sig.decode(&valid).is_ok());
    for len in 0..valid.len() {
        assert!(sig.decode(&valid[..len]).is_err());
    }
    for pos in 0..4 {
        let mut other = valid.clone();
        other[pos] ^= 1;
        assert!(sig.decode(&other).is_err());
    }
    let mut extra = valid.clone();
    extra.push(0);
    assert!(sig.decode(&extra).is_err());
    let mut impossible = valid.clone();
    impossible[12..].copy_from_slice(&i128::MAX.to_le_bytes());
    assert!(sig.decode(&impossible).is_err());
    let mut no_samples = valid;
    no_samples[4..12].fill(0);
    assert!(sig.decode(&no_samples).is_err());

    let sig = signature(Function::Avg, Type::UInt64);
    let mut impossible = raw(sig, Cell::UInt64(u64::MAX));
    impossible[12..].copy_from_slice(&u128::MAX.to_le_bytes());
    assert!(sig.decode(&impossible).is_err());
    let sig = signature(Function::Sum, Type::Float64);
    let mut infinite = raw(sig, Cell::Float64(1.0));
    infinite[12..].copy_from_slice(&f64::INFINITY.to_le_bytes());
    assert!(sig.decode(&infinite).is_err());
    let sig = signature(Function::Max, Type::String);
    let mut utf8 = raw(sig, Cell::String("a"));
    utf8[12] = 255;
    assert!(sig.decode(&utf8).is_err());
    let sig = signature(Function::Max, Type::Bool);
    let mut flag = raw(sig, Cell::Bool(true));
    flag[12] = 2;
    assert!(sig.decode(&flag).is_err());
}

#[test]
fn fixed_states_fit_the_existing_scalar_slot_and_keep_their_bytes() {
    // States cannot make the other values in every query larger.
    assert!(size_of::<ProjectionValue>() <= 4 * size_of::<usize>());
    let count = ProjectionStateType::new(Function::Count, None).expect("rows");
    let sample = count.sample(None).expect("sample");
    let ProjectionValue::State(encoded) = count.encode(&sample) else {
        panic!("count")
    };
    assert_eq!(encoded.as_bytes(), [1, 1, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0]);
    assert_eq!(encoded.heap_bytes(), 0);
    let mut allocated = 0;
    for (function, kind, input, bytes) in [
        (Function::Count, Type::UInt64, Cell::UInt64(3), 12),
        (Function::Max, Type::Bool, Cell::Bool(true), 13),
        (Function::Min, Type::Float64, Cell::Float64(1.5), 20),
        (Function::Avg, Type::Int32, Cell::Int32(-1), 28),
        (Function::Sum, Type::UInt64, Cell::UInt64(u64::MAX), 28),
        (Function::Max, Type::String, Cell::String("é"), 14),
    ] {
        let sig = signature(function, kind);
        let sample = sig.sample(Some(input)).expect("sample");
        let ProjectionValue::State(partial) = sig.encode(&sample) else {
            panic!("state")
        };
        let ProjectionValue::State(empty) = sig.encode(&Accumulator::default()) else {
            panic!("empty")
        };
        assert_eq!((empty.as_bytes().len(), empty.heap_bytes()), (12, 0));
        assert_eq!(partial.as_bytes().len(), bytes);
        assert_eq!(sig.decode(partial.as_bytes()).expect("round trip").count, 1);
        let cell = Cell::State(partial.as_bytes());
        assert_eq!(
            cell.bytes(),
            size_of::<ProjectionValue>() + partial.heap_bytes()
        );
        assert_eq!(partial.heap_bytes(), ProjectionState::heap_for(bytes));
        allocated += partial.heap_bytes();
        assert_eq!(ProjectionState::from_bytes(partial.as_bytes()), partial);
    }
    if cfg!(target_pointer_width = "64") {
        assert_eq!(allocated, 0)
    }
    eprintln!(
        "typed_states=6 value_bytes={} state_heap_bytes={allocated}",
        size_of::<ProjectionValue>()
    );
}

#[test]
fn inline_and_long_text_keep_the_same_frame_and_serde_sequence() {
    let sig = signature(Function::Max, Type::String);
    for len in [0, 1, 16, 17, 511] {
        let text = "a".repeat(len);
        let sample = sig.sample(Some(Cell::String(&text))).expect("sample");
        let ProjectionValue::State(state) = sig.encode(&sample) else {
            panic!("state")
        };
        let mut wire = vec![1, 4, 7, 0, 1, 0, 0, 0, 0, 0, 0, 0];
        wire.extend_from_slice(text.as_bytes());
        assert_eq!(state.as_bytes(), wire);
        assert_eq!(state.heap_bytes(), ProjectionState::heap_for(wire.len()));
        let json = serde_json::to_vec(&wire).expect("byte array");
        assert_eq!(serde_json::to_vec(&state).expect("encoded"), json);
        assert_eq!(
            serde_json::from_slice::<ProjectionState>(&json).expect("decoded"),
            state
        );
        let mut scalar = Accumulator::default();
        scalar
            .merge(sig, sig.decode(&wire).expect("partial"), Type::String, len)
            .expect("one owned string");
        assert_eq!(scalar.text_charge(Type::String), len);
        assert_eq!(
            scalar.finalize(sig).expect("final"),
            ProjectionValue::String(text)
        );
    }
}

#[test]
fn text_extrema_reuse_their_allocation_and_charge_spare_capacity() {
    use super::accumulator::Datum;
    use std::borrow::Cow;
    fn allocation(state: &Accumulator<'_>) -> (*const u8, usize) {
        let Datum::Text(Cow::Owned(text)) = &state.value else {
            panic!("expected owned text")
        };
        (text.as_ptr(), text.capacity())
    }
    for (function, first, same_size, shorter, longer) in [
        (Function::Max, "apple", "berry", "fig", "grape"),
        (Function::Min, "peach", "mango", "fig", "apple"),
    ] {
        let sig = signature(function, Type::String);
        let output = Type::AggregateFunction(sig);
        let mut state = Accumulator::default();
        let held_size = |len| ProjectionState::heap_for(codec::HEADER + len);
        let prefix = "abcdefghijklmn";
        let first = format!("{prefix}{first}");
        let needed = first.len() + held_size(first.len());
        state
            .merge(
                sig,
                sig.sample(Some(Cell::String(&first))).expect("first"),
                output,
                needed,
            )
            .expect("admit");
        let held = allocation(&state);
        for winner in [same_size, shorter] {
            let next = format!("{prefix}{winner}");
            let raw = raw(sig, Cell::String(&next));
            state
                .merge(sig, sig.decode(&raw).expect("state"), output, 0)
                .expect("reuse");
            assert_eq!(allocation(&state), held);
            assert_eq!(state.text_charge(output), held.1 + held_size(next.len()));
        }
        let longer = format!("{prefix}{longer}");
        let sample = || sig.sample(Some(Cell::String(&longer))).expect("longer");
        assert!(state.merge(sig, sample(), output, 1).is_err());
        assert_eq!(state.count, 3);
        assert_eq!(allocation(&state), held);
        assert_eq!(
            state.text_charge(output),
            held.1 + held_size(prefix.len() + shorter.len())
        );
        state
            .merge(sig, sample(), output, 2)
            .expect("encoded growth fits");
        assert_eq!(allocation(&state), held);
        assert_eq!(state.count, 4);
        assert_eq!(
            state.finalize(sig).expect("winner"),
            ProjectionValue::String(longer)
        );
    }
}

#[test]
fn a_shorter_winner_reuses_storage_across_the_inline_boundary() {
    use super::accumulator::Datum;
    let sig = signature(Function::Max, Type::String);
    let output = Type::AggregateFunction(sig);
    let mut state = Accumulator::default();
    let first = "a".repeat(17);
    let longer = "z".repeat(17);
    let short = "m";
    let needed = ProjectionState::heap_for(12 + first.len());
    let ptr = |state: &Accumulator<'_>| {
        let Datum::Text(text) = &state.value else {
            panic!("expected winner")
        };
        text.as_ptr()
    };
    state
        .merge(
            sig,
            sig.sample(Some(Cell::String(&first))).expect("first"),
            output,
            first.len() + needed,
        )
        .expect("admit");
    let allocation = ptr(&state);
    state
        .merge(
            sig,
            sig.sample(Some(Cell::String(short))).expect("second"),
            output,
            0,
        )
        .expect("reuse");
    assert_eq!(ptr(&state), allocation);
    let held = ProjectionState::heap_for(12 + short.len());
    assert_eq!(state.text_charge(output), first.len() + held);
    let next = || sig.sample(Some(Cell::String(&longer))).expect("third");
    assert!(state.merge(sig, next(), output, needed - held - 1).is_err());
    assert_eq!(state.count, 2);
    state
        .merge(sig, next(), output, needed - held)
        .expect("exact capacity");
    assert_eq!(ptr(&state), allocation);
    assert_eq!(
        state.finalize(sig).expect("result"),
        ProjectionValue::String(longer)
    );
}

#[test]
fn adding_an_unrepresentable_total_or_count_leaves_the_old_accumulator_intact() {
    let sig = ProjectionStateType::new(Function::Count, None).expect("count");
    let mut state = Accumulator {
        count: u64::MAX,
        ..Default::default()
    };
    assert!(
        state
            .merge(sig, sig.sample(None).expect("sample"), Type::UInt64, 0)
            .is_err()
    );
    assert_eq!(
        state.finalize(sig).expect("count"),
        ProjectionValue::UInt64(u64::MAX)
    );

    let sig = signature(Function::Sum, Type::Float64);
    let mut state = Accumulator::default();
    let sample = || sig.sample(Some(Cell::Float64(f64::MAX))).expect("sample");
    state.merge(sig, sample(), Type::Float64, 0).expect("first");
    assert!(state.merge(sig, sample(), Type::Float64, 0).is_err());
    assert_eq!(state.count, 1);
    assert_eq!(
        state.finalize(sig).expect("sum"),
        ProjectionValue::Float64(f64::MAX)
    );
}
