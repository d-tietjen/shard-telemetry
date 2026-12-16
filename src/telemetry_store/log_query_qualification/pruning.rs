//! Exact sparse projections using fresh SSD caches for each selection.
use super::*;
use crate::{AnalyticsColumn, CaseSensitivity, EmbeddedMemoryProfile, LogPredicate, MetadataField};

const PACKS: u64 = 8;
const ROWS: u64 = 128;

fn input(time: u64, i: u64) -> OtlpLogEvent {
    let status = match i {
        384..400 => "Rare_Job",
        _ if i.is_multiple_of(2) => "accepted",
        _ => "rejected",
    };
    OtlpLogEvent {
        timestamp_unix_nanos: time + (i ^ 17),
        message: format!("{status} request [{i}] at edge").into(),
        severity_text: if i.is_multiple_of(2) { "INFO" } else { "WARN" }.into(),
        fields: Arc::new(vec![MetadataField::new("resource.service.name", "router")]),
        ..Default::default()
    }
}

fn prepared() -> (EmbeddedTelemetryConfig, u64) {
    let mut config =
        fixture("sparse-search").with_memory_profile(EmbeddedMemoryProfile::Writer, 256 << 20);
    config.object_tier.target_group_payload_bytes = 1 << 20;
    // Stable Pco and index byte counts across separate builds.
    config.store.retention = None;
    let time = 1_700_000_000_000_000_000;
    let store = open(&config);
    for pack in 0..PACKS {
        let rows = (pack * ROWS..(pack + 1) * ROWS)
            .map(|i| input(time, i))
            .collect();
        store
            .append_log_events("local", rows, true)
            .expect("append");
        store.flush(Duration::from_secs(10)).expect("publish");
    }
    drop(store);
    (config, time)
}

fn stored_bytes(path: &Path) -> u64 {
    fs::read_dir(path)
        .expect("fixture objects")
        .map(|entry| {
            let entry = entry.expect("object");
            if entry.file_type().expect("type").is_dir() {
                stored_bytes(&entry.path())
            } else {
                entry.metadata().expect("stored size").len()
            }
        })
        .sum()
}

#[test]
fn cold_log_windows_only_open_overlapping_groups() {
    let (config, time) = prepared();
    let boundary = time + 4 * ROWS;
    for (name, start, end, expected_reads) in [
        ("before", None, Some(time), 0),
        ("after", Some(time + PACKS * ROWS), None, 0),
        ("one", Some(boundary - 1), Some(boundary), 4),
        ("two", Some(boundary - 1), Some(boundary + 1), 7),
    ] {
        // Each reader starts with an empty local cache over the same eight packs.
        let mut local = config
            .clone()
            .with_memory_profile(EmbeddedMemoryProfile::Reader, 256 << 20);
        local.store.data_directory = local.store.data_directory.join(name);
        let store = open(&local);
        let mut request = AnalyticsScanRequest::new("local");
        request.start_timestamp_unix_nanos = start;
        request.end_timestamp_unix_nanos = end;
        request.columns = vec![AnalyticsColumn::Offset, AnalyticsColumn::Message];
        let mut actual = Vec::new();
        let stats = || store.service.object_store_stats().expect("object requests");
        let before = stats();
        let (alive, stop) = tokio::sync::watch::channel(());
        drop(alive);
        crate::production::ReadAdmission::with_scan_stop(stop, || {
            store
                .scan_analytics(&request, &mut |_| panic!("cancelled scan emitted a row"))
                .expect_err("even a disjoint scan must surface cancellation");
        });
        assert_eq!(stats(), before);
        store
            .scan_analytics(&request, &mut |rows| {
                actual.extend(rows.iter().map(|row| (row.offset, row.message.clone())));
                Ok(())
            })
            .expect("scan window");
        let after = stats();
        let expected = (0..PACKS * ROWS)
            .filter_map(|i| {
                let row = input(time, i);
                (start.is_none_or(|start| row.timestamp_unix_nanos >= start)
                    && end.is_none_or(|end| row.timestamp_unix_nanos < end))
                .then_some((i, Some(row.message)))
            })
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
        let reads =
            after.get_requests + after.range_requests - before.get_requests - before.range_requests;
        let bytes = after.get_bytes + after.range_bytes - before.get_bytes - before.range_bytes;
        eprintln!("{name} rows={} reads={reads} bytes={bytes}", actual.len());
        // One page, then a manifest, index and payload per overlapping group.
        assert_eq!(reads, expected_reads, "{name}");
    }
    fs::remove_dir_all(config.store.data_directory).expect("remove owned fixture");
}

#[test]
fn projection_prunes_cold_misses_and_fetches_only_rare_candidates() {
    use CaseSensitivity::Insensitive;
    let (config, time) = prepared();
    let indexes = query_indexes(
        config
            .store
            .object_store_directory
            .as_ref()
            .expect("objects"),
    );
    assert_eq!(indexes.len(), PACKS as usize);
    eprintln!(
        "stored object bytes={}",
        stored_bytes(
            config
                .store
                .object_store_directory
                .as_ref()
                .expect("objects")
        )
    );
    eprintln!(
        "{} rows, {} indexes, {} stored index bytes",
        PACKS * ROWS,
        indexes.len(),
        indexes.iter().map(|(_, (n, _))| n).sum::<usize>()
    );
    for profile in [EmbeddedMemoryProfile::Reader, EmbeddedMemoryProfile::Writer] {
        let scan = |name: &str, predicate: LogPredicate, expected: Vec<u64>| {
            let mut local = config.clone().with_memory_profile(profile, 256 << 20);
            local.store.data_directory = local
                .store
                .data_directory
                .join(format!("{profile:?}-{name}"));
            let store = open(&local);
            let mut req = AnalyticsScanRequest::new("local");
            req.columns = vec![AnalyticsColumn::Offset, AnalyticsColumn::Message];
            req.predicate = predicate;
            let stats = || {
                store
                    .service
                    .object_tier_cache_stats()
                    .expect("stats")
                    .payload
            };
            let before = stats();
            let traffic = store.service.object_store_stats().expect("traffic");
            crate::stripe::take_scan_counts();
            let mut hits = Vec::new();
            store
                .scan_analytics(&req, &mut |rows| {
                    for row in rows {
                        hits.push(row.offset);
                        assert_eq!(
                            row.message.as_deref(),
                            Some(input(time, row.offset).message.as_ref())
                        );
                    }
                    Ok(())
                })
                .expect("project");
            assert_eq!(hits, expected, "{name}");
            let after = stats();
            let (decoded, peak) = crate::stripe::take_scan_counts();
            let fetched = store.service.object_store_stats().expect("requests");
            let ranges = fetched.range_requests - traffic.range_requests;
            let gets = fetched.get_requests - traffic.get_requests;
            let total =
                fetched.get_bytes + fetched.range_bytes - traffic.get_bytes - traffic.range_bytes;
            let reads = after.misses - before.misses;
            let bytes = after.source_bytes - before.source_bytes;
            eprintln!(
                "{profile:?} {name} hits={} payload requests={reads} bytes={bytes}",
                hits.len()
            );
            eprintln!(
                "{profile:?} {name} decoded frames={decoded} scratch={peak} gets={gets} ranges={ranges} bytes={total}"
            );
            assert_eq!(decoded as u64, reads);
            (reads, bytes)
        };
        let dense = scan(
            "common",
            LogPredicate::message_token("request", Insensitive),
            (0..PACKS * ROWS).collect(),
        );
        let rare = scan(
            "rare",
            LogPredicate::message_token("rare_job", Insensitive),
            (384..400).collect(),
        );
        let none = scan(
            "absent",
            LogPredicate::message_token_prefix("unknown", Insensitive),
            vec![],
        );
        assert_eq!(none, (0, 0));
        assert_eq!(rare.0, 1);
        assert!(rare.0 < dense.0 && rare.1 * 4 < dense.1);
    }
    fs::remove_dir_all(config.store.data_directory).expect("remove owned fixture");
}

#[test]
fn partial_windows_and_unindexed_tokens_match_materialized_results() {
    use CaseSensitivity::{Insensitive, Sensitive};
    let (config, time) = prepared();
    let store = open(&config);
    let partition = store.tenant_partitions("local").expect("discovery")[0];
    let begin = time + 1;
    let end = time + ROWS * PACKS - 1;
    let query = LogQuery::new(partition)
        .with_field("resource.loki.tenant", "local")
        .with_timestamp_range(begin, end)
        .oldest_first();
    let token = |value: &'static str| LogPredicate::message_token(value, Insensitive);
    let filters = [
        token("rare_job"),
        LogPredicate::message_token("rare_job", Sensitive),
        LogPredicate::negate(token("Rare_Job")),
        LogPredicate::message_token_prefix("rare_", Insensitive),
        LogPredicate::message_fuzzy("rare_jqb", 1),
        LogPredicate::message_phrase(["request", "386", "at"], 0, Insensitive),
        LogPredicate::message_phrase(["request", "at"], 1, Insensitive),
        LogPredicate::message_phrase(["Rare_Job", "request"], 0, Sensitive),
        LogPredicate::message_contains("uest [38"),
        LogPredicate::message_token_regex("^RARE_", Insensitive).expect("token regex"),
        LogPredicate::or(vec![token("Rare_Job"), token("missing")]),
        LogPredicate::and(vec![
            token("request"),
            LogPredicate::negate(token("rejected")),
        ]),
    ];
    for filter in filters {
        let expected: Vec<_> = (0..PACKS * ROWS)
            .filter(|&i| {
                let row = input(time, i);
                (begin..end).contains(&row.timestamp_unix_nanos)
                    && crate::query::message_only_predicate_matches(&filter, &row.message)
                        .expect("message predicate")
            })
            .collect();
        let q = query.clone().with_predicate(filter);
        let rows = store.service.query_all(&q).expect("project");
        assert_eq!(
            rows.iter()
                .map(|r| r.record.record_ref.offset.get())
                .collect::<Vec<_>>(),
            expected,
            "{q:?}"
        );
        assert_eq!(
            store
                .service
                .count_queries(std::slice::from_ref(&q))
                .expect("count"),
            expected.len() as u64,
            "{q:?}"
        );
    }
    drop(store);
    fs::remove_dir_all(config.store.data_directory).expect("remove owned fixture");
}

#[test]
fn mixed_legacy_and_interleaved_appends_release_matches_on_a_skipped_final_frame() {
    use CaseSensitivity::Insensitive;
    let mut config =
        fixture("mixed-layouts").with_memory_profile(EmbeddedMemoryProfile::Writer, 256 << 20);
    config.object_tier.target_group_payload_bytes = 1 << 20;
    let store = open(&config);
    let time = now() - 60_000_000_000;
    let single = OtlpLogEvent {
        timestamp_unix_nanos: time,
        message: "Rare_Job 🚚 résumé".into(),
        ..Default::default()
    };
    let receipt = store
        .append_log_events("local", vec![single], true)
        .expect("singleton");
    store.flush(Duration::from_secs(10)).expect("legacy");
    let partition = receipt.partitions[0].topic_partition;
    let rows = (0..512)
        .map(|i| {
            let mut row = input(time, i);
            row.compression_cohort = crate::CompressionCohortId::new(i % 2);
            row.message = format!(
                "{} request [{i}] at edge",
                if i % 2 == 0 { "Rare_Job" } else { "ordinary" }
            )
            .into();
            row
        })
        .collect();
    store
        .append_log_events("local", rows, true)
        .expect("interleaved");
    store.flush(Duration::from_secs(10)).expect("publish");
    drop(store);
    let store = open(&config);
    let q = LogQuery::new(partition).with_field("resource.loki.tenant", "local");
    for (token, expected) in [("rare_job", 257), ("ordinary", 256), ("résumé", 1)] {
        let query = q
            .clone()
            .with_predicate(LogPredicate::message_token(token, Insensitive));
        let mut got = Vec::new();
        store
            .service
            .log_scan(partition)
            .expect("snapshot")
            .visit(&query, true, true, &mut Vec::new(), &mut |hit| {
                got.push(hit.record.record_ref.offset.get());
                Ok(())
            })
            .expect("stream");
        assert_eq!(got.len(), expected, "{token}");
        assert!(got.windows(2).all(|w| w[0] < w[1]));
        assert_eq!(
            store.service.count_queries(&[query]).expect("count"),
            expected as u64
        );
    }
    drop(store);
    fs::remove_dir_all(config.store.data_directory).expect("remove owned fixture");
}
