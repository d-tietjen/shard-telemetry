use super::*;
use crate::AnalyticsColumn;

fn open(path: &Path, max_records: usize, max_bytes: usize) -> DurableTelemetryStore {
    let mut config =
        crate::EmbeddedTelemetryConfig::bounded_local(path, Duration::from_secs(60)).store;
    config.retention = None;
    config.shard_count = 2;
    config.tenant_partitions = 2;
    config.append_linger = Duration::ZERO;
    let mut work = crate::NativeQueryWorkLimits::for_ram_budget(256 << 20, 2);
    work.max_winner_records = max_records;
    work.max_winner_bytes = max_bytes;
    DurableTelemetryStore::open_with_local_limits(
        config,
        DurableTelemetryLimits {
            correlations: crate::CorrelationConfig::disabled(),
            native_query_work: Some(work),
            ..DurableTelemetryLimits::default()
        },
    )
    .expect("open bounded store")
}

fn directory(case: &str) -> std::path::PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time")
        .as_nanos();
    std::env::temp_dir().join(format!(
        "shard-telemetry-ranked-{case}-{}-{nonce}",
        std::process::id()
    ))
}

fn append(store: &DurableTelemetryStore, partition: u32, events: &[crate::OtlpLogEvent]) {
    let topic_partition = TopicPartition::new(LOKI_TOPIC_ID, LogicalPartitionId::new(partition));
    let batch = crate::NativeTelemetryBatch {
        partitions: vec![crate::NativePartitionAppend {
            topic_partition,
            envelope: crate::prepare_log_envelope("tenant-a", events).expect("envelope"),
            transient_context: None,
        }],
    };
    store.append_telemetry_batch(&batch, true).expect("append");
}

fn event(ts: u64, message: &str, service: &str) -> crate::OtlpLogEvent {
    crate::OtlpLogEvent {
        timestamp_unix_nanos: ts,
        message: Arc::from(message),
        body: Some(crate::TelemetryValue::String(Arc::from(message))),
        fields: Arc::new(vec![crate::MetadataField::new(
            "resource.service.name",
            service,
        )]),
        resource: Arc::new(crate::ResourceContext {
            attributes: Arc::new(vec![crate::TelemetryAttribute::new(
                "service.name",
                crate::TelemetryValue::String(Arc::from(service)),
            )]),
            ..crate::ResourceContext::default()
        }),
        ..crate::OtlpLogEvent::default()
    }
}

fn request(k: usize) -> AnalyticsScanRequest {
    let mut req = AnalyticsScanRequest::new("tenant-a");
    req.case_insensitive_message_tokens
        .push(Arc::from("charge"));
    req.order = Some(AnalyticsScanOrder::RelevanceDescending);
    req.limit = Some(k);
    req.columns = vec![
        AnalyticsColumn::Timestamp,
        AnalyticsColumn::Message,
        AnalyticsColumn::ResourceAttributesJson,
        AnalyticsColumn::Score,
    ];
    req
}

fn scan(store: &DurableTelemetryStore, req: &AnalyticsScanRequest) -> Vec<AnalyticsRow> {
    let mut rows = Vec::new();
    store
        .scan_analytics(req, &mut |batch| {
            rows.extend_from_slice(batch);
            Ok(())
        })
        .expect("only the ranked winners need to fit");
    rows
}

#[test]
fn ranked_window_scores_once_and_expands_only_the_best_positions() {
    let path = directory("positions");
    let store = open(&path, 128, 512 << 10);
    let events = (0..128)
        .map(|i| {
            let message = if i % 47 == 0 {
                "charge charge"
            } else {
                "charge"
            };
            event(1000 - i, message, &format!("service-{i}"))
        })
        .collect::<Vec<_>>();
    append(&store, 0, &events);
    let req = request(3);
    let scorer = crate::analytics::RelevanceScorer::from_request(&req);
    for cold in [false, true] {
        if cold {
            store.flush(Duration::from_secs(30)).expect("publish");
        }
        let partition = TopicPartition::new(LOKI_TOPIC_ID, LogicalPartitionId::new(0));
        for window_limit in [128, 3] {
            let scan = store.service.log_scan(partition).expect("snapshot");
            let query = apply_analytics_log_filters(LogQuery::new(partition), &req);
            let mut scored = 0;
            let mut selected = Vec::new();
            scan.visit_unordered(
                &query,
                true,
                true,
                crate::stripe::RankedCandidates {
                    window_limit,
                    score: &mut |message, _, _| {
                        scored += 1;
                        Some(scorer.score(message))
                    },
                },
                &mut |hit, score| {
                    let row = &hit.record;
                    assert_eq!(score, Some(scorer.score(&row.message)));
                    selected.push(row.record_ref.offset.get());
                    Ok(())
                },
            )
            .expect("rank");
            eprintln!(
                "published={cold} window_limit={window_limit} scored={scored} decoded={}",
                selected.len()
            );
            assert_eq!(scored, 128);
            if window_limit == 3 {
                assert_eq!(selected, [0, 47, 94]);
            } else {
                assert_eq!(selected, (0..128).collect::<Vec<_>>());
            }
        }
    }
    drop(store);
    fs::remove_dir_all(path).expect("cleanup");
}

#[test]
fn projected_winners_stay_bounded_as_the_match_count_grows() {
    let path = directory("count");
    let store = open(&path, 3, 64 * 1024);
    let req = request(3);
    append(
        &store,
        0,
        &[event(10, "charge", "api"), event(10, "charge", "web")],
    );
    append(&store, 1, &[event(5, "charge charge charge", "checkout")]);
    let expected = scan(&store, &req);
    assert_eq!(expected.len(), 3);
    assert_eq!(expected[0].timestamp_unix_nanos, 5);
    assert_eq!(expected[1].offset, 1);
    assert_eq!(expected[2].offset, 0);
    assert!(
        expected[0]
            .resource_attributes_json
            .as_deref()
            .is_some_and(|s| s.contains("checkout"))
    );
    for n in [32, 256] {
        let more: Vec<_> = (0..n)
            .map(|_| event(2, "charge accepted", "extra"))
            .collect();
        append(&store, 0, &more);
        assert_eq!(scan(&store, &req), expected);
    }
    append(&store, 1, &[event(11, "charge", "last")]);
    let rows = scan(&store, &req);
    assert_eq!(rows[0], expected[0]);
    assert_eq!(rows[1].timestamp_unix_nanos, 11);
    assert_eq!(rows[2], expected[1]);
    store.flush(Duration::from_secs(30)).expect("publish");
    drop(store);
    let store = open(&path, 3, 64 * 1024);
    assert_eq!(scan(&store, &req), rows);
    drop(store);
    fs::remove_dir_all(path).expect("cleanup");
}

#[test]
fn ranked_cutoff_uses_score_then_time_then_absolute_offset_across_appends() {
    let path = directory("cutoff");
    let store = open(&path, 2, 64 * 1024);
    let req = request(2);
    append(
        &store,
        0,
        &[event(50, "charge", "old"), event(50, "charge", "older")],
    );
    // The later append starts at a nonzero offset. Its first record wins a
    // tie even though its ordinal within the new frame is zero.
    append(
        &store,
        0,
        &[
            event(50, "charge", "tie"),
            event(49, "charge", "below"),
            event(1, "charge charge charge", "best"),
            event(60, "refund", "unrelated"),
        ],
    );
    for published in [false, true] {
        if published {
            store.flush(Duration::from_secs(30)).expect("publish");
        }
        let rows = scan(&store, &req);
        assert_eq!(rows.len(), 2);
        assert_eq!((rows[0].timestamp_unix_nanos, rows[0].offset), (1, 4));
        assert_eq!((rows[1].timestamp_unix_nanos, rows[1].offset), (50, 2));
        assert!(
            rows[1]
                .resource_attributes_json
                .as_deref()
                .is_some_and(|s| s.contains("tie"))
        );
    }
    drop(store);
    fs::remove_dir_all(path).expect("cleanup");
}

#[test]
fn projected_ranking_requires_a_limit_and_enforces_the_retained_row_ceiling() {
    use axum::response::IntoResponse;

    let path = directory("limit");
    let store = open(&path, 1, 64 * 1024);
    let mut req = request(2);
    append(&store, 0, &[event(1, "charge", "first")]);
    // The requested limit alone does not reserve space for nonexistent matches.
    assert_eq!(scan(&store, &req).len(), 1);
    append(&store, 1, &[event(2, "charge", "second")]);
    for (limit, expected) in [
        (Some(2), axum::http::StatusCode::TOO_MANY_REQUESTS),
        (None, axum::http::StatusCode::BAD_REQUEST),
    ] {
        req.limit = limit;
        let err = store
            .scan_analytics(&req, &mut |_| panic!("unexpected partial result"))
            .expect_err("invalid or over-budget result");
        assert_eq!(err.into_response().status(), expected);
    }
    assert_eq!(scan(&store, &request(1))[0].timestamp_unix_nanos, 2);
    drop(store);
    fs::remove_dir_all(path).expect("cleanup");
}

#[test]
fn ranked_projection_checks_exact_predicates_in_resident_and_published_frames() {
    let path = directory("predicate");
    let store = open(&path, 10, 64 * 1024);
    append(
        &store,
        0,
        &[
            event(1, "charge", "checkout"),
            event(2, "charge_again", "checkout"),
            event(3, "refund", "checkout"),
            event(4, "CHARGE", "payments"),
        ],
    );
    for published in [false, true] {
        if published {
            store.flush(Duration::from_secs(30)).expect("publish");
        }
        let mut req = request(10);
        let rows = scan(&store, &req);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].timestamp_unix_nanos, 4);
        assert_eq!(rows[1].timestamp_unix_nanos, 1);
        req.case_insensitive_message_tokens.clear();
        req.terms.push(Arc::from("refund"));
        let rows = scan(&store, &req);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].timestamp_unix_nanos, 3);
        req.predicate = LogPredicate::MatchNone;
        assert!(scan(&store, &req).is_empty());
    }
    drop(store);
    fs::remove_dir_all(path).expect("cleanup");
}

#[test]
fn severity_keeps_the_same_meaning_during_residual_filtering() {
    use crate::NumericComparison::{Equal, GreaterThanOrEqual};
    let path = directory("severity");
    let store = open(&path, 10, 64 * 1024);
    let key = "otel.severity_number";
    let mut rows = (1..=6)
        .map(|ts| event(ts, "charge", "checkout"))
        .collect::<Vec<_>>();
    rows[0].severity_number = 13;
    let add = |row: &mut crate::OtlpLogEvent, field: &str, value: &str| {
        Arc::make_mut(&mut row.fields).push(crate::MetadataField::new(field, value));
    };
    add(&mut rows[1], key, "17");
    add(&mut rows[2], "attr.loki.metadata.severity_number", "13");
    rows[3].severity_number = 17;
    add(&mut rows[3], key, "9");
    add(&mut rows[4], key, "0");
    // The last row has no severity. It must survive NOT (= 0).
    append(&store, 0, &rows);
    for published in [false, true] {
        if published {
            store.flush(Duration::from_secs(30)).expect("publish");
        }
        for ranked in [false, true] {
            let mut req = request(10);
            if !ranked {
                req.limit = None;
                req.order = None;
            }
            req.resource_attributes
                .push(crate::MetadataField::new("service.name", "checkout"));
            for (predicate, expected) in [
                (
                    LogPredicate::field_numeric(key, GreaterThanOrEqual, 13),
                    vec![1, 2, 3],
                ),
                (
                    LogPredicate::negate(LogPredicate::field_numeric(key, Equal, 0)),
                    vec![1, 2, 3, 4, 6],
                ),
            ] {
                req.predicate = predicate;
                let mut actual: Vec<_> = scan(&store, &req)
                    .iter()
                    .map(|r| r.timestamp_unix_nanos)
                    .collect();
                actual.sort_unstable();
                assert_eq!(actual, expected, "published={published} ranked={ranked}");
            }
        }
    }
    drop(store);
    fs::remove_dir_all(path).expect("cleanup");
}

#[test]
fn projected_winners_apply_residual_filters_before_the_cutoff() {
    let path = directory("residual");
    let store = open(&path, 2, 64 * 1024);
    append(
        &store,
        0,
        &[
            event(1, "charge accepted", "checkout"),
            event(2, "charge", "checkout"),
            event(3, "charge charge charge", "other"),
            event(4, "charge charge", "other"),
        ],
    );
    let mut req = request(1);
    req.resource_attributes
        .push(crate::MetadataField::new("service.name", "checkout"));
    let result = scan(&store, &req);
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].timestamp_unix_nanos, 2);
    drop(store);
    fs::remove_dir_all(path).expect("cleanup");
}

#[test]
fn projected_winners_score_the_message_even_if_it_is_not_returned() {
    let path = directory("score");
    let store = open(&path, 10, 64 * 1024);
    append(
        &store,
        0,
        &[
            event(1, "charge charge charge", "old"),
            event(8, "charge accepted", "new"),
        ],
    );
    let mut req = request(1);
    let expected = scan(&store, &req);
    req.columns.retain(|c| *c != AnalyticsColumn::Message);
    let rows = scan(&store, &req);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].timestamp_unix_nanos, 1);
    assert_eq!(rows[0].score, expected[0].score);
    assert!(rows[0].message.is_none());
    drop(store);
    fs::remove_dir_all(path).expect("cleanup");
}

#[test]
fn ranked_projection_counts_only_retained_bytes_and_never_emits_a_partial_result() {
    use axum::response::IntoResponse;

    let path = directory("bytes");
    let store = open(&path, 10, 8 * 1024);
    let huge = "x".repeat(12 * 1024);
    append(&store, 0, &[event(1, "charge", "first")]);
    append(&store, 0, &[event(2, "charge accepted", &huge)]);
    let req = request(1);
    assert_eq!(scan(&store, &req)[0].timestamp_unix_nanos, 1);

    // A genuine winner cannot be admitted, even when K itself is small.
    append(&store, 0, &[event(3, "charge charge charge", &huge)]);
    let error = store
        .scan_analytics(&req, &mut |_| panic!("partial result"))
        .expect_err("winning projection exceeds byte allowance");
    assert_eq!(
        error.into_response().status(),
        axum::http::StatusCode::TOO_MANY_REQUESTS
    );

    // The same query still fits if the large output column is omitted.
    let mut narrow = req;
    narrow.columns = vec![AnalyticsColumn::Offset, AnalyticsColumn::Score];
    assert_eq!(scan(&store, &narrow)[0].timestamp_unix_nanos, 3);
    drop(store);
    fs::remove_dir_all(path).expect("cleanup");
}

#[test]
fn ranked_projection_excludes_logical_deletes_before_selecting_winners() {
    let path = directory("deleted");
    let store = open(&path, 10, 64 * 1024);
    store
        .push(
            "tenant-a",
            ["charge accepted", "charge charge charge"]
                .into_iter()
                .enumerate()
                .map(|(i, line)| LokiEntry {
                    timestamp_unix_nanos: 100 + i as i64,
                    labels: BTreeMap::from([("app".to_owned(), "api".to_owned())]),
                    line: line.to_owned(),
                    structured_metadata: BTreeMap::new(),
                })
                .collect(),
        )
        .expect("push");
    let req = request(1);
    assert_eq!(scan(&store, &req)[0].timestamp_unix_nanos, 101);
    store
        .create_delete(
            "tenant-a",
            1,
            200,
            r#"{app="api"} |= "charge charge""#.to_owned(),
            1000,
        )
        .expect("logical delete");
    let rows = scan(&store, &req);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].timestamp_unix_nanos, 100);
    drop(store);
    fs::remove_dir_all(path).expect("cleanup");
}
