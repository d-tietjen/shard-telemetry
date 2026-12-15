use super::*;
use crate::{CaseSensitivity, LogPredicate};

#[test]
fn summary_fixed_space_fits_the_reserved_plans() {
    const { assert!(size_of::<[Shape<'_>; LAYOUTS]>() + size_of::<[Cell<'_>; CELLS]>() <= READ_BYTES) };
    const { assert!(READ_BYTES + MAX_SUMMARY <= BUILD_BYTES) };
}

fn decision(fragments: &[&str], predicate: &LogPredicate) -> Option<bool> {
    let mut bytes = Vec::new();
    write_varint(fragments.len() as u64, &mut bytes);
    for literal in fragments {
        append_bytes(&mut bytes, literal.as_bytes()).expect("literal");
    }
    Shape {
        literals: &bytes,
        slots: fragments.len() - 1,
        flags: DIGITS | TOKEN,
    }
    .predicate(predicate)
    .expect("decision")
}

#[test]
fn literal_positions_and_boolean_unknowns_are_conservative() {
    let token = |t: &'static str| LogPredicate::message_token(t, CaseSensitivity::Insensitive);
    let failed = token("FAILED");
    for message in [
        &["failed ", ""][..],
        &["", " failed"],
        &["", " failed ", ""],
    ] {
        assert_eq!(decision(message, &failed), Some(true));
        assert_eq!(decision(message, &token("missing")), Some(false));
        assert_eq!(decision(message, &LogPredicate::negate(token("123"))), None);
        assert_eq!(
            decision(message, &LogPredicate::or(vec![failed.clone(), token("1")])),
            Some(true)
        );
        assert_eq!(
            decision(
                message,
                &LogPredicate::and(vec![token("missing"), token("1")])
            ),
            Some(false)
        );
    }
    assert_eq!(decision(&["", ""], &failed), Some(false));
    assert_eq!(decision(&["failed_", ""], &failed), None);
    assert_eq!(decision(&["pré", " échec"], &token("échec")), None);
    assert_eq!(
        decision(
            &["failed"],
            &LogPredicate::message_fuzzy("f".repeat(1024), 1)
        ),
        None
    );
    let token = "a".repeat(128);
    assert_eq!(
        decision(&[&token], &LogPredicate::message_fuzzy(token.clone(), 1)),
        Some(true)
    );
    assert!(crate::query::bounded_levenshtein(
        &"a".repeat(129),
        &"a".repeat(129),
        0
    ));
}

#[test]
fn dimension_charges_precede_allocations_for_repeated_keys() {
    let mut work = crate::NativeQueryWorkLimits::for_ram_budget(64 << 20, 1);
    work.max_winner_bytes = 1024;
    let dims = Dimensions {
        scope: Some("worker"),
        ..Default::default()
    };
    assert!(
        dims.key(&[AnalyticsGroupKey::ScopeName; 1024], 1, work)
            .is_err()
    );
    let k = dims
        .key(&[AnalyticsGroupKey::ScopeName; 2], 1, work)
        .expect("repeated");
    assert!(Arc::ptr_eq(
        k[0].as_ref().expect("a"),
        k[1].as_ref().expect("b")
    ));
}
