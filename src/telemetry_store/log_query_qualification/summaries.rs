//! Compare cold aggregate answers with the exact materializing reader.
use super::*;
use crate::{
    AnalyticsGroupKey, CaseSensitivity, EmbeddedMemoryProfile, LogPredicate, MetadataField,
    ScopeContext,
};

fn row(time: u64, n: u64) -> OtlpLogEvent {
    let accepted = n.is_multiple_of(2);
    let status = if accepted { "accepted" } else { "rejected" };
    OtlpLogEvent {
        timestamp_unix_nanos: time,
        message: format!("{status} request [{n}] at edge").into(),
        severity_text: if accepted { "INFO" } else { "WARN" }.into(),
        scope: Arc::new(ScopeContext {
            name: if n.is_multiple_of(4) {
                "first"
            } else {
                "second"
            }
            .into(),
            ..Default::default()
        }),
        fields: Arc::new(vec![MetadataField::new("resource.service.name", "router")]),
        ..Default::default()
    }
}

#[test]
fn cold_template_counts_and_typed_groups_skip_all_payloads() {
    let mut config = fixture("template-aggregates")
        .with_memory_profile(EmbeddedMemoryProfile::Writer, 256 << 20);
    config.object_tier.target_group_payload_bytes = 1 << 20;
    let time = (now() / 60_000_000_000 - 1) * 60_000_000_000;
    let store = open(&config);
    let mut partition = None;
    for batch in 0..4 {
        let rows = (batch * 128..(batch + 1) * 128)
            .map(|n| row(time + 511 - n, n))
            .collect();
        let ack = store
            .append_log_events("local", rows, true)
            .expect("append");
        partition = Some(ack.partitions[0].topic_partition);
    }
    store.flush(Duration::from_secs(10)).expect("flush");
    drop(store);
    let query = LogQuery::new(partition.expect("partition"))
        .with_field("resource.loki.tenant", "local")
        .with_field("resource.service.name", "router")
        .with_predicate(LogPredicate::message_token(
            "ACCEPTED",
            CaseSensitivity::Insensitive,
        ))
        .with_timestamp_range(time, time + 512);
    for profile in [EmbeddedMemoryProfile::Reader, EmbeddedMemoryProfile::Writer] {
        let mut config = config.clone().with_memory_profile(profile, 256 << 20);
        // Share only the immutable object directory. Reusing the first
        // reader's SSD cache would turn the comparison into a warm scan.
        config.store.data_directory = config.store.data_directory.join(format!("{profile:?}"));
        let store = open(&config);
        let cache = || {
            store
                .service
                .object_tier_cache_stats()
                .expect("tier")
                .payload
        };
        let before = cache();
        assert_eq!(public_totals(&store, "ACCEPTED"), (256, 256));
        let queries = std::slice::from_ref(&query);
        assert_eq!(store.service.count_queries(queries).expect("count"), 256);
        let keys = [
            AnalyticsGroupKey::SeverityText,
            AnalyticsGroupKey::ScopeName,
            AnalyticsGroupKey::Minute,
        ];
        let groups = store.service.group_queries(queries, &keys).expect("group");
        assert_eq!(groups.len(), 2);
        for scope in ["first", "second"] {
            let minute = (time / 60_000_000_000).to_string();
            let key = vec![Some("INFO".into()), Some(scope.into()), Some(minute.into())];
            assert_eq!(groups[&key], 128);
        }
        let after = cache();
        eprintln!(
            "{profile:?} 512 rows, matches=256 groups=2 payload bytes={} misses={} hits={}",
            after.source_bytes - before.source_bytes,
            after.misses - before.misses,
            after.hits - before.hits
        );
        assert_eq!(after.source_bytes, before.source_bytes);
        assert_eq!((after.misses, after.hits), (before.misses, before.hits));
        // Materialize the same selection after proving the cold aggregate.
        // All four frames contain hits, so this also checks payload accounting.
        let rows = store.service.query_all(&query).expect("materialize");
        assert_eq!(rows.len(), 256);
        let fetched = cache().source_bytes - after.source_bytes;
        let indexes = query_indexes(
            config
                .store
                .object_store_directory
                .as_ref()
                .expect("objects"),
        );
        eprintln!("{profile:?} materialized bytes={fetched} indexes={indexes:?}");
        assert!(fetched > 0);
    }
    fs::remove_dir_all(config.store.data_directory).expect("remove owned fixture");
}

fn public_totals(store: &DurableTelemetryStore, term: &str) -> (u64, u64) {
    let mut req = AnalyticsScanRequest::new("local");
    req.case_insensitive_message_tokens.push(term.into());
    req.columns = vec![crate::AnalyticsColumn::Offset];
    req.cardinality_only = true;
    let mut count = 0;
    store
        .scan_analytics_cardinality(&req, &mut |n| {
            count += n;
            Ok(())
        })
        .expect("public count");
    req.cardinality_only = false;
    req.group_by = vec![AnalyticsGroupKey::Minute];
    req.wire_format = crate::AnalyticsWireFormat::JsonLines;
    let mut grouped = 0;
    store
        .scan_analytics_grouped(&req, &mut |rows| {
            grouped += rows.iter().map(|r| r.count).sum::<u64>();
            Ok(())
        })
        .expect("public groups");
    (count, grouped)
}

#[test]
fn cold_aggregate_partial_filters_and_raw_fallback_match_materialized_rows() {
    use CaseSensitivity::Insensitive;
    use shard_stream_core::LogicalOffset;
    let mut config =
        fixture("aggregate-bounds").with_memory_profile(EmbeddedMemoryProfile::Writer, 256 << 20);
    config.object_tier.target_group_payload_bytes = 1 << 20;
    let time = (now() / 60_000_000_000 - 1) * 60_000_000_000;
    let store = open(&config);
    let mut expected = Vec::new();
    let mut partition = None;
    // Regroup two submissions. One raw message, one old single-row pack,
    // reversed times and duplicate values cross both kinds of boundary.
    for (start, end) in [(0, 1), (1, 65), (65, 129), (129, 257), (257, 385)] {
        let rows = (start..end)
            .map(|n| {
                let mut input = row(time + 190 - n, n);
                if n == 275 {
                    input.message = "raw interruption at edge".into();
                }
                if n >= 257 {
                    input.fields = Arc::new(vec![
                        MetadataField::new("attr.loki.metadata.scope_name", "override"),
                        MetadataField::new("attr.loki.metadata.severity_text", ""),
                        MetadataField::new("resource.service.name", "router"),
                        MetadataField::new("resource.service.name", "second"),
                    ]);
                }
                expected.push(input.clone());
                input
            })
            .collect();
        let ack = store
            .append_log_events("local", rows, true)
            .expect("append");
        partition = Some(ack.partitions[0].topic_partition);
        if end != 65 {
            store.flush(Duration::from_secs(20)).expect("publish");
        }
    }
    drop(store);
    let store = open(&config);
    let q =
        LogQuery::new(partition.expect("partition")).with_field("resource.loki.tenant", "local");
    let token = |s: &'static str| LogPredicate::message_token(s, Insensitive);
    let negated = LogPredicate::negate(token("accepted"));
    let phrase = LogPredicate::message_phrase(["request", "152", "at"], 0, Insensitive);
    let cases = [
        q.clone().with_predicate(negated.clone()),
        q.clone().with_predicate(LogPredicate::negate(token("152"))),
        q.clone().with_predicate(phrase.clone()),
        q.clone()
            .with_predicate(LogPredicate::or(vec![negated, phrase])),
        q.clone().with_predicate(LogPredicate::message_phrase(
            ["accepted", "request", "at"],
            1,
            Insensitive,
        )),
        q.clone().with_term("raw"),
        q.clone().with_field("resource.service.name", "second"),
        q.clone().with_timestamp_range(time - 24, time + 71),
        q.clone()
            .with_offset_range(LogicalOffset::new(45), LogicalOffset::new(175)),
        q.clone()
            .sort_by_timestamp()
            .after(crate::QueryCursor::new(time, LogicalOffset::new(190))),
        q.clone().with_field("resource.loki.tenant", "foreign"),
        q.clone(),
    ];
    let keys = [
        AnalyticsGroupKey::ScopeName,
        AnalyticsGroupKey::Minute,
        AnalyticsGroupKey::SeverityText,
    ];
    for query in cases {
        let rows = store
            .service
            .query_all(&query)
            .expect("exact materialization");
        let mut wanted = BTreeMap::new();
        for hit in &rows {
            let row = &hit.record;
            let expected = &expected[row.record_ref.offset.get() as usize];
            assert_eq!(row.message, expected.message);
            assert_eq!(row.timestamp_unix_nanos, expected.timestamp_unix_nanos);
            assert_eq!(row.severity_text, expected.severity_text);
            assert_eq!(row.scope, expected.scope);
            let key: Vec<_> = keys
                .iter()
                .map(|k| crate::analytics::durable_group_value(row, *k))
                .collect();
            *wanted.entry(key).or_insert(0u64) += 1;
        }
        if query == q {
            assert_eq!(rows.len(), expected.len());
            assert!(
                rows.iter()
                    .enumerate()
                    .all(|(i, r)| r.record.record_ref.offset.get() == i as u64)
            );
        }
        let queries = std::slice::from_ref(&query);
        assert_eq!(
            store.service.count_queries(queries).expect("aggregate"),
            rows.len() as u64,
            "{query:?}"
        );
        assert_eq!(
            store.service.group_queries(queries, &keys).expect("groups"),
            wanted,
            "{query:?}"
        );
    }
    drop(store);
    fs::remove_dir_all(config.store.data_directory).expect("remove owned fixture");
}

#[test]
fn mixed_cold_frames_match_an_unfiltered_scan_and_preserve_cursors() {
    use CaseSensitivity::Insensitive;
    let mut config =
        fixture("mixed-aggregates").with_memory_profile(EmbeddedMemoryProfile::Writer, 256 << 20);
    config.object_tier.target_group_payload_bytes = 1 << 20;
    let time = (now() / 60_000_000_000 - 1) * 60_000_000_000;
    let writer = open(&config);
    let mut partition = None;
    for batch in 0..2 {
        // The second submission arrives late. Repeated text, repeated
        // timestamps and distinct offsets must survive the summary path.
        let rows = (0..256)
            .map(|i| {
                let mut input = row(time + (1 - batch) * 64 + (255 - i) / 4, i % 8);
                if i == 73 {
                    input.message = "accepted after reset".into();
                }
                input
            })
            .collect();
        let ack = writer
            .append_log_events("local", rows, true)
            .expect("append");
        partition = Some(ack.partitions[0].topic_partition);
        writer.flush(Duration::from_secs(20)).expect("seal");
    }
    drop(writer);
    let q =
        LogQuery::new(partition.expect("partition")).with_field("resource.loki.tenant", "local");
    let token = |s: &'static str| LogPredicate::message_token(s, Insensitive);
    let keys = [
        AnalyticsGroupKey::Minute,
        AnalyticsGroupKey::SeverityText,
        AnalyticsGroupKey::ScopeName,
    ];
    let reader = open(&config);
    let stats = || {
        reader
            .service
            .object_tier_cache_stats()
            .expect("cache")
            .payload
    };
    let cold = stats();
    assert_eq!(public_totals(&reader, "request"), (510, 510));
    assert_eq!(stats().source_bytes, cold.source_bytes);
    assert_eq!(public_totals(&reader, "accepted"), (258, 258));
    assert!(stats().source_bytes > cold.source_bytes);
    drop(reader);
    let reader = open(&config);
    // Force materialization with no text, time or field pruning, then
    // compare every query against the ordinary per-record predicate.
    let all = reader.service.query_all(&q).expect("all");
    assert_eq!(all.len(), 512);
    let accepted = q.clone().with_predicate(token("accepted"));
    for query in [
        accepted.clone(),
        accepted.clone().with_timestamp_range(time + 31, time + 100),
        accepted
            .clone()
            .with_offset_range(LogicalOffset::new(73), LogicalOffset::new(319)),
        accepted
            .clone()
            .sort_by_timestamp()
            .after(crate::QueryCursor::new(time + 20, LogicalOffset::new(7))),
        q.clone()
            .with_predicate(LogPredicate::negate(token("accepted"))),
        q.clone()
            .with_predicate(LogPredicate::or(vec![token("accepted"), token("1")])),
        q.clone().with_predicate(LogPredicate::message_phrase(
            ["accepted", "after"],
            0,
            Insensitive,
        )),
        q.clone().with_predicate(token("reset")),
        q.clone().with_field("resource.service.name", "router"),
        q.clone().with_field("resource.service.name", "other"),
    ] {
        let mut expected = all
            .iter()
            .filter(|r| query.matches_with_append_tenant(&r.record, Some("local")))
            .collect::<Vec<_>>();
        expected.sort_unstable_by(|a, b| query.compare(&a.record, &b.record));
        let mut groups = BTreeMap::new();
        for hit in &expected {
            let key = keys
                .iter()
                .map(|&k| crate::analytics::durable_group_value(&hit.record, k))
                .collect::<Vec<_>>();
            *groups.entry(key).or_insert(0u64) += 1;
        }
        let queries = std::slice::from_ref(&query);
        assert_eq!(
            reader.service.count_queries(queries).expect("count"),
            expected.len() as u64,
            "{query:?}"
        );
        assert_eq!(
            reader
                .service
                .group_queries(queries, &keys)
                .expect("groups"),
            groups,
            "{query:?}"
        );
        let mut page = query.clone().with_limit(37);
        let mut seen = Vec::new();
        loop {
            let hits = reader.service.query_all(&page).expect("page");
            let Some(last) = hits.last() else { break };
            assert!(hits.len() <= 37);
            page = page.after(query.cursor_for(&last.record));
            seen.extend(hits.iter().map(|h| h.record.record_ref));
            assert!(seen.len() <= expected.len());
        }
        assert_eq!(
            seen,
            expected
                .iter()
                .map(|h| h.record.record_ref)
                .collect::<Vec<_>>(),
            "{query:?}"
        );
    }
    drop(reader);
    fs::remove_dir_all(config.store.data_directory).expect("remove owned fixture");
}

#[test]
fn expired_and_pending_rows_are_visible_only_inside_the_frozen_window() {
    let mut config = fixture("aggregate-visibility")
        .with_memory_profile(EmbeddedMemoryProfile::Writer, 256 << 20);
    config.object_tier.target_group_payload_bytes = 1 << 20;
    let time = now() - 60_000_000_000;
    let store = open(&config);
    let expired = (0..128).map(|i| row(time - 5_000_000_000_000, i)).collect();
    store
        .append_log_events("local", expired, true)
        .expect("expired pack");
    store
        .flush(Duration::from_secs(10))
        .expect("freeze expired prefix");
    for batch in 0..2 {
        let rows = (0..128)
            .map(|i| {
                row(
                    if batch == 0 && i < 32 {
                        time - 4_000_000_000_000
                    } else {
                        time
                    },
                    i,
                )
            })
            .collect();
        store
            .append_log_events("local", rows, true)
            .expect("append");
        if batch == 0 {
            store.flush(Duration::from_secs(10)).expect("freeze");
        }
    }
    assert_eq!(public_totals(&store, "accepted"), (112, 112));
    store.flush(Duration::from_secs(10)).expect("flush");
    assert_eq!(public_totals(&store, "accepted"), (112, 112));
    let report = store.compact_retention().expect("compact");
    assert_eq!(report.retired_object_groups, 1);
    assert!(report.retired_object_payload_bytes > 0);
    assert_eq!(public_totals(&store, "accepted"), (112, 112));
    drop(store);
    let store = open(&config);
    assert_eq!(public_totals(&store, "accepted"), (112, 112));
    drop(store);
    fs::remove_dir_all(config.store.data_directory).expect("remove owned fixture");
}
