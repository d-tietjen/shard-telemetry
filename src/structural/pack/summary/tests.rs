use super::*;
use crate::{CaseSensitivity, LogPredicate};

#[test]
fn summary_fixed_space_fits_the_reserved_plans() {
    const { assert!(size_of::<[Shape<'_>; LAYOUTS]>() + size_of::<[Cell<'_>; CELLS]>() <= READ_BYTES) };
    const { assert!(READ_BYTES + MAX_SUMMARY <= BUILD_BYTES) };
}

fn decision(fragments: &[&str], predicate: &LogPredicate) -> Option<bool> {
    resolve(fragments, predicate, DIGITS | TOKEN)
}

fn resolve(fragments: &[&str], predicate: &LogPredicate, flags: u8) -> Option<bool> {
    let mut bytes = Vec::new();
    write_varint(fragments.len() as u64, &mut bytes);
    for literal in fragments {
        append_bytes(&mut bytes, literal.as_bytes()).expect("literal");
    }
    Shape {
        literals: &bytes,
        slots: fragments.len() - 1,
        flags,
    }
    .predicate(predicate)
    .expect("decision")
}

#[test]
fn every_definite_decision_matches_the_exact_predicate() {
    use crate::query::message_only_predicate_matches;
    use CaseSensitivity::{Insensitive, Sensitive};
    let predicates = [
        LogPredicate::term("job"),
        LogPredicate::term("202"),
        LogPredicate::message_token("job", Sensitive),
        LogPredicate::message_token("job2", Insensitive),
        LogPredicate::message_token("202", Insensitive),
        LogPredicate::message_token_prefix("jo", Insensitive),
        LogPredicate::message_token_regex("^Job", Sensitive).expect("regex"),
        LogPredicate::message_phrase(["job", "ok"], 0, Insensitive),
        LogPredicate::message_phrase(["job", "ok"], 1, Insensitive),
        LogPredicate::message_fuzzy("job", 1),
        LogPredicate::message_contains("job ok"),
        LogPredicate::message_contains("b 2"),
    ];
    for start in ["", "Job", "Job ", "Job_", "job ok [", "Job ジ"] {
        for end in ["", " ok", "_ok", "ok", "] Job ok"] {
            for (slot, flags) in [("202", DIGITS | TOKEN), ("job2", TOKEN), ("-1.20", 0)] {
                let message = format!("{start}{slot}{end}");
                for test in &predicates {
                    if let Some(hit) = resolve(&[start, end], test, flags) {
                        assert_eq!(
                            Some(hit),
                            message_only_predicate_matches(test, &message),
                            "{test:?} on {message:?}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn incomplete_or_malformed_summary_never_emits_a_partial_answer() {
    use crate::{CompressionCohortId, LOGS_TOPIC_ID};
    use shard_stream_core::{LogicalPartitionId, ShardId, TopicPartition};
    let partition = TopicPartition::new(LOGS_TOPIC_ID, LogicalPartitionId::new(0));
    let rows: Vec<_> = (0..128)
        .map(|i| {
            DurableLog::new(
                ShardId::new(0),
                partition,
                LogicalOffset::new(i),
                i,
                format!("completed job [{i}] at edge"),
                CompressionCohortId::new(1),
            )
        })
        .collect();
    let block = encode_indexed_structural_records(&rows).expect("structural");
    let frame = IndexedIngestFrame {
        frame_id: 1,
        cohort: CompressionCohortId::new(1),
        structural_bytes: block.structural.len(),
        min_timestamp_unix_nanos: 0,
        max_timestamp_unix_nanos: 127,
        compressed: crate::ingest_pack::compress_structural(&block.structural)
            .expect("encoded")
            .into(),
        index: Arc::new(block.index),
        templates: None,
    };
    let mut bytes = [0; MAX_SUMMARY];
    let len = Packer::default()
        .write_summary(&frame, &block.structural, &mut bytes)
        .expect("inline");
    let mut rows = 0;
    let mut check = |data: &[u8]| {
        Summary::new(data, None).select(
            &frame.index,
            &LogQuery::new(partition),
            Some(&[AnalyticsGroupKey::Minute]),
            (0, 127),
            |_, _, n| {
                rows += n;
                Ok(())
            },
        )
    };
    for n in 0..len {
        assert!(check(&bytes[..n]).is_err());
    }
    for (i, value) in [(0, 0), (1, 0x40), (1, SHARED), (len - 1, 2)] {
        let mut bad = bytes;
        bad[i] = value;
        assert!(check(&bad[..len]).is_err());
    }
    assert_eq!(
        check(&bytes[..len]).expect("complete summary"),
        LayoutMask::NONE
    );
    assert_eq!(rows, 128);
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
