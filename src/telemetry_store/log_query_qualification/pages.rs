//! Limited pages against reopened object packs and exhaustive snapshot scans.

use super::*;
use crate::{AnalyticsColumn, EmbeddedMemoryProfile, NativePartitionAppend, ResourceContext};

type Row = (i64, u64, u32, Arc<str>);

fn config(name: &str, winners: usize) -> EmbeddedTelemetryConfig {
    let mut config = fixture(name);
    config.store.retention = None;
    config.store.tenant_partitions = 4;
    config.store.shard_count = 2;
    config = config.with_memory_profile(EmbeddedMemoryProfile::Writer, 256 << 20);
    config.local_limits.object_store_threads = Some(1);
    config
        .local_limits
        .native_query_work
        .as_mut()
        .expect("work")
        .max_winner_records = winners;
    config.object_tier.target_group_payload_bytes = 1 << 20;
    config.object_tier.groups_per_page = 2;
    config
}

fn append(store: &DurableTelemetryStore, partition: u32, input: &[(u64, &str)]) {
    append_for(store, "pages", partition, input);
}

fn append_for(store: &DurableTelemetryStore, tenant: &str, partition: u32, input: &[(u64, &str)]) {
    let events = input
        .iter()
        .map(|&(time, message)| {
            // A structural field need not agree with the typed resource.
            let service = if message == "other" {
                "other"
            } else {
                "checkout"
            };
            OtlpLogEvent {
                timestamp_unix_nanos: time,
                message: message.into(),
                fields: Arc::new(vec![
                    MetadataField::new("resource.service.name", "checkout"),
                    MetadataField::new("resource.loki.label.app", "api"),
                ]),
                resource: Arc::new(ResourceContext {
                    attributes: Arc::new(vec![TelemetryAttribute::new(
                        "service.name",
                        TelemetryValue::String(service.into()),
                    )]),
                    ..ResourceContext::default()
                }),
                ..OtlpLogEvent::default()
            }
        })
        .collect::<Vec<_>>();
    store
        .append_telemetry_partition(
            &NativePartitionAppend {
                topic_partition: TopicPartition::new(
                    LOKI_TOPIC_ID,
                    LogicalPartitionId::new(partition),
                ),
                envelope: crate::prepare_log_envelope(tenant, &events).expect("pack"),
                transient_context: None,
            },
            true,
        )
        .expect("append");
}

fn request() -> AnalyticsScanRequest {
    let mut request = AnalyticsScanRequest::new("pages");
    request.columns = vec![
        AnalyticsColumn::Timestamp,
        AnalyticsColumn::Message,
        AnalyticsColumn::Offset,
        AnalyticsColumn::Partition,
    ];
    request
}

fn key(row: &AnalyticsRow) -> Row {
    (
        row.timestamp_unix_nanos,
        row.offset,
        row.partition,
        row.message.clone().expect("message"),
    )
}

fn collect(store: &DurableTelemetryStore, request: &AnalyticsScanRequest) -> (Vec<Row>, usize) {
    let stats = || {
        store
            .service
            .object_tier_cache_stats()
            .expect("stats")
            .payload
    };
    let before = stats();
    crate::stripe::take_scan_counts();
    let mut rows = Vec::new();
    store
        .scan_analytics(request, &mut |batch| {
            rows.extend(batch.iter().map(key));
            Ok(())
        })
        .expect("scan");
    let frames = crate::stripe::take_scan_counts().0;
    let after = stats();
    eprintln!(
        "order={:?} limit={:?} rows={} frames={frames} payload misses={} bytes={}",
        request.order,
        request.limit,
        rows.len(),
        after.misses - before.misses,
        after.source_bytes - before.source_bytes
    );
    (rows, frames)
}

#[test]
fn log_window_keeps_late_and_hot_duplicates_across_owners_and_restart() {
    let config = config("log-window", 32);
    let store = open(&config);
    let publish = || store.flush(Duration::from_secs(30)).expect("publish");
    append(&store, 0, &[(99, "before"), (100, "same"), (100, "same")]);
    append(&store, 1, &[(101, "end")]);
    publish();
    append_for(&store, "other", 0, &[(100, "foreign")]);
    append_for(&store, "other", 2, &[(100, "foreign")]);
    append(&store, 1, &[(900, "later")]);
    publish();
    append(&store, 1, &[(100, "late")]);
    publish();
    append(&store, 0, &[(100, "same")]);
    append(&store, 3, &[(100, "hot")]);

    let verify = |store: &DurableTelemetryStore| {
        let mut req = request();
        req.start_timestamp_unix_nanos = Some(100);
        req.end_timestamp_unix_nanos = Some(101);
        let (mut hits, _) = collect(store, &req);
        hits.sort_unstable();
        assert_eq!(
            hits,
            [
                (100, 0, 3, Arc::from("hot")),
                (100, 1, 0, Arc::from("same")),
                (100, 2, 0, Arc::from("same")),
                (100, 2, 1, Arc::from("late")),
                (100, 4, 0, Arc::from("same")),
            ]
        );
        let count = |request: &AnalyticsScanRequest| {
            let mut total = 0;
            store
                .scan_analytics_cardinality(request, &mut |n| {
                    total += n;
                    Ok(())
                })
                .expect("exact count");
            total
        };
        assert_eq!(count(&req), 5);
        assert_eq!(count(&request()), 8);
        req.tenant = Arc::from("other");
        assert_eq!(count(&req), 2);
        assert_eq!(count(&AnalyticsScanRequest::new("missing")), 0);
    };
    verify(&store);
    publish();
    drop(store);
    let reader = open(&config);
    verify(&reader);
    drop(reader);
    fs::remove_dir_all(config.store.data_directory).expect("cleanup");
}

#[test]
fn newest_checks_time_offset_and_partition_after_typed_filters_and_deletes() {
    let config = config("newest-page", 32);
    let store = open(&config);
    let publish = || store.flush(Duration::from_secs(30)).expect("publish");
    for time in 1..=8 {
        append(&store, 0, &[(time, "history")]);
        publish();
    }
    append(&store, 0, &[(900, "winner"), (800, "same"), (800, "same")]);
    publish();
    // Late, older data must not terminate the walk. Neither a delete nor a
    // false positive from the index can raise the cutoff.
    append(&store, 0, &[(10, "late")]);
    publish();
    append(&store, 0, &[(1100, "other"), (1000, "deleted")]);
    append(&store, 1, &[(800, "same"), (800, "same")]);
    append(&store, 2, &[(800, "same"), (800, "same")]);
    append(&store, 3, &[(799, "old")]);
    publish();
    drop(store);

    let store = open(&config);
    let mut req = request();
    req.end_timestamp_unix_nanos = Some(901);
    for typed in [false, true] {
        if typed {
            req.end_timestamp_unix_nanos = None;
            req.resource_attributes
                .push(MetadataField::new("service.name", "checkout"));
            store
                .create_delete("pages", 1000, 1000, r#"{app="api"}"#.into(), 2000)
                .expect("delete");
        }
        req.limit = Some(4);
        req.order = Some(AnalyticsScanOrder::TimestampDescending);
        let (page, visited) = collect(&store, &req);
        req.limit = None;
        req.order = None;
        let (mut all, total) = collect(&store, &req);
        all.sort_unstable_by_key(|(time, offset, partition, _)| {
            Reverse((*time, *offset, *partition))
        });
        assert_eq!(all.len(), 17);
        assert_eq!(page, all[..4]);
        assert_eq!(
            page.iter().map(|r| (r.0, r.1, r.2)).collect::<Vec<_>>(),
            [(900, 8, 0), (800, 10, 0), (800, 9, 0), (800, 1, 2)]
        );
        assert!(
            visited > 0 && visited < total,
            "visited={visited}, total={total}"
        );
        req.order = Some(AnalyticsScanOrder::TimestampDescending);
        req.limit = Some(30);
        assert_eq!(collect(&store, &req).0, all);
    }
    drop(store);
    fs::remove_dir_all(config.store.data_directory).expect("cleanup");
}

#[test]
fn unordered_resumes_once_across_small_batches_and_releases_reads() {
    let config = config("unordered-page", 2);
    let store = open(&config);
    // Publish each append separately so compaction cannot combine adjacent
    // offsets. Each of the first three frames contains both services.
    for _ in 0..3 {
        append(&store, 0, &[(100, "other"), (100, "same")]);
        store
            .flush(Duration::from_secs(30))
            .expect("independent frame");
    }
    for _ in 0..4 {
        append(&store, 0, &[(100, "same")]);
        store
            .flush(Duration::from_secs(30))
            .expect("independent frame");
    }
    append(&store, 1, &[(100, "same"), (100, "same")]);
    store.flush(Duration::from_secs(30)).expect("publish");
    drop(store);
    let store = open(&config);
    let mut req = request();
    req.resource_attributes
        .push(MetadataField::new("service.name", "checkout"));
    req.limit = Some(5);
    let (page, frames) = collect(&store, &req);
    assert_eq!(page.len(), 5);
    assert_eq!(
        page.iter().map(|row| row.1).collect::<Vec<_>>(),
        [1, 3, 5, 6, 7]
    );
    assert_eq!(frames, 5, "five qualifying frames, no replay or suffix");
    assert!(page.iter().all(|row| row.3.as_ref() == "same"));

    req.limit = Some(20);
    let mut seen = Vec::new();
    store
        .scan_analytics(&req, &mut |rows| {
            assert!(rows.len() <= 2);
            if seen.is_empty() {
                append(&store, 1, &[(100, "later")]);
                store
                    .flush(Duration::from_secs(30))
                    .expect("concurrent publication");
            }
            seen.extend(rows.iter().map(key));
            Ok(())
        })
        .expect("stable short page");
    assert_eq!(seen.len(), 9);
    assert!(seen.iter().all(|row| row.3.as_ref() == "same"));
    assert_eq!(seen.iter().collect::<BTreeSet<_>>().len(), 9);

    let mut batches = 0;
    crate::stripe::take_scan_counts();
    let error = store
        .scan_analytics(&req, &mut |_| {
            batches += 1;
            Err(LokiApiError::bad_request("closed"))
        })
        .expect_err("cancel");
    assert_eq!(batches, 1);
    assert_eq!(
        crate::stripe::take_scan_counts().0,
        2,
        "no extra reads after disconnect"
    );
    assert_eq!(error.to_string(), "closed");
    let (mut retry, _) = collect(&store, &req);
    assert_eq!(retry.len(), 10);
    assert!(retry.iter().any(|row| row.3.as_ref() == "later"));
    req.limit = None;
    let (mut all, _) = collect(&store, &req);
    retry.sort_unstable();
    all.sort_unstable();
    assert_eq!(retry, all);
    req.limit = Some(3);
    req.order = Some(AnalyticsScanOrder::TimestampDescending);
    let error = store
        .scan_analytics(&req, &mut |_| panic!("no partial page"))
        .expect_err("winner record limit");
    assert!(error.to_string().contains("allowance"));
    drop(store);
    fs::remove_dir_all(config.store.data_directory).expect("cleanup");
}

#[test]
fn limited_pages_verify_selected_payloads_and_enforce_winner_bytes() {
    let mut config = config("limited-admission", 4);
    let store = open(&config);
    // A single pack of equal timestamps tests the offset bound inside a
    // descriptor window. Reading the first frame cannot prove the newest row.
    for _ in 0..8 {
        append(&store, 0, &[(100, "one")]);
    }
    store.flush(Duration::from_secs(30)).expect("publish");
    drop(store);
    let root = config.store.data_directory.clone();
    let payload = payload_path(
        config
            .store
            .object_store_directory
            .as_ref()
            .expect("objects"),
    )
    .expect("published payload");
    let original = fs::read(&payload).expect("owned payload");
    let corrupt = original.iter().map(|byte| byte ^ 1).collect::<Vec<_>>();

    let mut req = request();
    req.limit = Some(1);
    req.order = Some(AnalyticsScanOrder::TimestampDescending);
    let store = open(&config);
    fs::write(&payload, corrupt).expect("corrupt selected frame");
    let failure = store.scan_analytics(&req, &mut |_| panic!("no unverified rows"));
    fs::write(&payload, &original).expect("restore frame");
    let error = failure.expect_err("corrupt frame");
    assert!(error.to_string().contains("checksum"), "{error}");
    drop(store);

    config.store.data_directory = root.join("fresh");
    let initial = open(&config);
    let (newest, frames) = collect(&initial, &req);
    assert_eq!(newest, [(100, 7, 0, Arc::from("one"))]);
    assert_eq!(frames, 1, "lower offsets cannot beat the winner");
    req.order = None;
    let (unordered, frames) = collect(&initial, &req);
    assert_eq!(unordered.len(), 1);
    assert_eq!(frames, 1, "no lookahead for unordered pages");
    let (all, total) = collect(&initial, &request());
    assert_eq!(all.len(), 8);
    assert!(total > 1, "the pack must contain multiple candidate frames");
    drop(initial);
    config
        .local_limits
        .native_query_work
        .as_mut()
        .expect("work")
        .max_winner_bytes = 1;
    let store = open(&config);
    for order in [Some(AnalyticsScanOrder::TimestampDescending), None] {
        req.order = order;
        let error = store
            .scan_analytics(&req, &mut |_| panic!("unadmitted row"))
            .expect_err("insufficient winner bytes");
        assert!(error.to_string().contains("allowance"), "{error}");
    }
    drop(store);
    fs::remove_dir_all(root).expect("cleanup");
}
