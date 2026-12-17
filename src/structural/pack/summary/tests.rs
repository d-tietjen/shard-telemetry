use super::*;
use crate::{CaseSensitivity, LogPredicate};

#[test]
fn summary_fixed_space_fits_the_reserved_plans() {
    const {
        assert!(MAX_SLOTS <= u8::MAX as usize);
        // Include both edit rows used by the longest inline fuzzy match.
        const FUZZY: usize = 2 * (crate::query::STACK_FUZZY_TERM_BYTES + 1) * size_of::<usize>();
        assert!(
            LAYOUTS
                * (size_of::<Shape<'_>>()
                    + size_of::<Cell<'_>>()
                    + size_of::<u32>()
                    + size_of::<Option<bool>>())
                + size_of::<&[u8]>()
                + FUZZY
                <= READ_BYTES
        )
    };
    const { assert!(READ_BYTES + MAX_SUMMARY <= BUILD_BYTES) };
}

fn mixed_frame() -> (IndexedIngestFrame, Vec<u8>, LogQuery) {
    mixed_services(false)
}

fn mixed_services(distinct: bool) -> (IndexedIngestFrame, Vec<u8>, LogQuery) {
    use crate::{CompressionCohortId, LOGS_TOPIC_ID};
    use shard_stream_core::{LogicalPartitionId, ShardId, TopicPartition};
    let partition = TopicPartition::new(LOGS_TOPIC_ID, LogicalPartitionId::new(0));
    let cohort = CompressionCohortId::new(1);
    let rows: Vec<_> = (0..128)
        .map(|i| {
            let message = match i {
                73 => "completed after reset".to_owned(),
                _ if i % 2 == 0 => format!("completed job [{i}]"),
                _ => format!("queued job [{i}]"),
            };
            let row = DurableLog::new(
                ShardId::new(0),
                partition,
                LogicalOffset::new(i),
                127 - i,
                message,
                cohort,
            );
            if distinct {
                row.with_field(SERVICE, format!("s{i}"))
            } else {
                row
            }
        })
        .collect();
    let block = encode_indexed_structural_records(&rows).expect("structural");
    let frame = IndexedIngestFrame {
        frame_id: 1,
        cohort,
        structural_bytes: block.structural.len(),
        min_timestamp_unix_nanos: 0,
        max_timestamp_unix_nanos: 127,
        compressed: crate::ingest_pack::compress_structural(&block.structural)
            .expect("encoded")
            .into(),
        index: Arc::new(block.index),
        templates: None,
    };
    (frame, block.structural, LogQuery::new(partition))
}

#[test]
fn mixed_word_counts_require_a_visible_frame_and_an_exact_filter() {
    let (frame, source, q) = mixed_services(true);
    let mut data = [0; 254];
    let n = Packer::default()
        .write_summary(&frame, &source, &mut data)
        .expect("summary");
    let mut at = 1;
    for _ in 0..2 {
        at += 1;
        definition(&data, &mut at).expect("inline");
    }
    words::read(&data, &mut at).expect("filter");
    assert!(data[at] > counts::TAG);
    let query = q.clone().with_predicate(LogPredicate::message_token(
        "CoMpLeTeD",
        CaseSensitivity::Insensitive,
    ));
    let check = |query: &LogQuery, keys: Option<&[AnalyticsGroupKey]>, high| {
        let mut hits = 0;
        let mask = Summary::new(&data[..n], None)
            .select(&frame.index, query, keys, (0, high), |_, _, rows| {
                hits += rows;
                Ok(())
            })
            .expect("valid");
        (hits, mask)
    };
    assert_eq!(check(&query, Some(&[]), 127), (65, LayoutMask::NONE));
    let minute = Some(&[AnalyticsGroupKey::Minute][..]);
    assert_eq!(check(&query, minute, 127), (65, LayoutMask::NONE));
    for (hits, mask) in [
        check(&query, None, 127),
        check(&query, minute, NANOS_PER_MINUTE),
        check(&query, Some(&[AnalyticsGroupKey::ScopeName]), 127),
        check(&query.clone().with_field(SERVICE, "s73"), Some(&[]), 127),
    ] {
        assert_eq!(hits, 0);
        assert!(mask.includes(&frame.index, 73));
    }
    assert!(
        counts::needle(&q.with_predicate(LogPredicate::message_token(
            "completed",
            CaseSensitivity::Sensitive
        )))
        .is_none()
    );
    assert!(counts::needle(&query.clone().with_term("after")).is_none());
    for cut in 0..n {
        assert!(
            Summary::new(&data[..cut], None)
                .validate(&frame.index)
                .is_err()
        );
    }
    let mut corrupt = data;
    corrupt[n - 2..n].copy_from_slice(&129u16.to_le_bytes());
    assert!(
        Summary::new(&corrupt[..n], None)
            .select(&frame.index, &query, Some(&[]), (0, 127), |_, _, _| panic!(
                "unvalidated count"
            ))
            .is_err()
    );
}

#[test]
fn mixed_layout_selection_never_decodes_a_counted_row_twice() {
    let (frame, source, q) = mixed_frame();
    let mut bytes = [0; 254];
    let n = Packer::default()
        .write_summary(&frame, &source, &mut bytes)
        .expect("summary");
    assert!(is_mixed(&bytes[..n]));
    let summary = Summary::new(&bytes[..n], None);
    let token = |s: &'static str| LogPredicate::message_token(s, CaseSensitivity::Insensitive);
    let check = |predicate, keys: Option<&[AnalyticsGroupKey]>, times| {
        let mut proven = 0;
        let mask = summary
            .select(
                &frame.index,
                &q.clone().with_predicate(predicate),
                keys,
                times,
                |_, _, rows| {
                    proven += rows;
                    Ok(())
                },
            )
            .expect("proof");
        let residual = (0..128)
            .filter(|&row| mask.includes(&frame.index, row))
            .collect::<Vec<_>>();
        (proven, residual)
    };
    let times = (0, 127);
    assert_eq!(check(token("completed"), Some(&[]), times), (64, vec![73]));
    assert_eq!(
        check(LogPredicate::negate(token("completed")), Some(&[]), times),
        (63, vec![73])
    );
    let odd: Vec<_> = (1..128).step_by(2).collect();
    assert_eq!(
        check(
            LogPredicate::or(vec![token("completed"), token("13")]),
            Some(&[]),
            times
        ),
        (64, odd)
    );
    let projected = check(token("completed"), None, times);
    assert_eq!(projected.0, 0);
    assert_eq!(projected.1.len(), 65);
    assert!(projected.1.contains(&73));
    let minute = Some([AnalyticsGroupKey::Minute].as_slice());
    assert_eq!(
        check(token("completed"), minute, (0, NANOS_PER_MINUTE)),
        projected
    );
    assert_eq!(check(token("job"), minute, times), (127, vec![]));
}

#[test]
fn mixed_layout_rejects_bad_extents_and_inconsistent_counts_before_emitting() {
    let (frame, source, q) = mixed_frame();
    let mut bytes = [0; 254];
    let n = Packer::default()
        .write_summary(&frame, &source, &mut bytes)
        .expect("summary");
    let reject = |bytes: &[u8]| {
        assert!(
            Summary::new(bytes, None)
                .select(&frame.index, &q, Some(&[]), (0, 127), |_, _, _| panic!(
                    "partial answer"
                ))
                .is_err()
        );
    };
    for i in 0..n {
        reject(&bytes[..i]);
    }
    let mut at = 1;
    for _ in 0..2 {
        at += 1;
        definition(&bytes, &mut at).expect("inline");
    }
    let mut bad = bytes;
    bad[at] = 17;
    reject(&bad[..n]);
    words::read(&bytes, &mut at).expect("filter");
    assert_eq!(bytes[at], 3);
    // Preserve the total but attribute one layout's rows to another.
    bad = bytes;
    bad[at + 1] = bytes[at + 6];
    reject(&bad[..n]);
    bad = bytes;
    bad[0] &= !MIXED;
    reject(&bad[..n]);
    // Keep only the layout proof if there is no room for dimensions.
    let size = Packer::default()
        .write_summary(&frame, &source, &mut bytes[..at + 1])
        .expect("layout only");
    assert_eq!(size, at + 1);
    assert_eq!(bytes[at], 0);
    let s = Summary::new(&bytes[..size], None);
    for (query, keys) in [
        (q.clone(), vec![AnalyticsGroupKey::SeverityText]),
        (q.clone().with_field(SERVICE, "edge"), vec![]),
    ] {
        assert_eq!(
            s.select(
                &frame.index,
                &query,
                Some(&keys),
                (0, 127),
                |_, _, _| panic!("missing dimensions")
            )
            .expect("fallback"),
            LayoutMask::ALL
        );
    }
    let mut rows = 0;
    assert_eq!(
        s.select(&frame.index, &q, Some(&[]), (0, 127), |_, _, n| {
            rows += n;
            Ok(())
        })
        .expect("count"),
        LayoutMask::NONE
    );
    assert_eq!(rows, 128);
}

#[test]
fn folding_residual_word_filters_never_rejects_a_real_token() {
    let words = [
        "ERROR", "job", "reTrY", "Timeout", "other", "trace", "worker", "ready",
    ];
    // A dense set forces the output allowance to choose every size.
    // The sparse case also covers folding based on occupancy alone.
    let dense = (0u8..128)
        .map(|i| format!("{}{}", char::from(b'a' + i / 26), char::from(b'a' + i % 26)))
        .collect::<Vec<_>>();
    for extra in [&[][..], dense.as_slice()] {
        for (size, expected) in [(2, 0), (17, 0), (18, 16), (34, 32), (66, 64), (130, 128)] {
            let mut filter = words::Words::new();
            filter.add(b"error:job,retry/TIMEOUT").expect("raw");
            filter.add(b"other.trace-worker/ready").expect("slot");
            for w in extra {
                filter.add(w.as_bytes()).expect("dense");
            }
            let mut data = [0; 130];
            let mut out = Output {
                bytes: &mut data[..size],
                cursor: 0,
            };
            filter.write(&mut out).expect("write");
            let bits = words::read(&data, &mut 0).expect("read");
            assert_eq!(
                bits.len(),
                if extra.is_empty() {
                    expected.min(16)
                } else {
                    expected
                }
            );
            for word in words
                .into_iter()
                .chain(["id7", "a_b", "Ä", ""])
                .chain(extra.iter().map(String::as_str))
            {
                assert!(!words::excludes(bits, word), "{word} at {size}");
            }
        }
    }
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
        slots: (fragments.len() - 1) as u8,
        flags,
    }
    .predicate(predicate, &[])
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
