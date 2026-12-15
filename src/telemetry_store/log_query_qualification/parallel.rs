//! Ordered projections, backpressure and cancellation on a reopened store.
use super::*;
use crate::{AnalyticsColumn, EmbeddedMemoryProfile};

fn payload_path(directory: &Path) -> Option<std::path::PathBuf> {
    fs::read_dir(directory)
        .expect("owned objects")
        .find_map(|entry| {
            let entry = entry.expect("owned object");
            if entry.file_type().expect("object type").is_dir() {
                payload_path(&entry.path())
            } else {
                entry
                    .file_name()
                    .to_string_lossy()
                    .starts_with("payload-")
                    .then(|| entry.path())
            }
        })
}

fn typed_event(trace: TraceId, time: u64, offset: u64) -> OtlpLogEvent {
    // Consecutive duplicates are distinct durable records. Alternate cohorts
    // between pairs so the physical page order differs from offset order.
    let value = offset / 2;
    OtlpLogEvent {
        timestamp_unix_nanos: time + value,
        trace_id: Some(trace),
        message: format!("event {value}").into(),
        body: Some(TelemetryValue::Integer(value as i64)),
        attributes: Arc::new(vec![
            TelemetryAttribute::new("key", TelemetryValue::Integer(value as i64)),
            TelemetryAttribute::new("key", TelemetryValue::String(value.to_string().into())),
            TelemetryAttribute::new("data", TelemetryValue::Bytes(Arc::from([0, 255]))),
        ]),
        compression_cohort: crate::CompressionCohortId::new(value % 2),
        ..OtlpLogEvent::default()
    }
}

fn assert_typed_row(row: &crate::AnalyticsRow, expected: &OtlpLogEvent) {
    let trace = expected.trace_id.expect("trace").to_string();
    assert_eq!(row.trace_id.as_deref(), Some(trace.as_str()));
    assert_eq!(row.message.as_ref(), Some(&expected.message));
    assert_eq!(
        row.body_json.as_deref(),
        Some(
            serde_json::to_string(&expected.body)
                .expect("body")
                .as_str()
        )
    );
    assert_eq!(
        row.attributes_json.as_deref(),
        Some(
            serde_json::to_string(&expected.attributes)
                .expect("attributes")
                .as_str()
        )
    );
}

#[test]
fn ranked_scan_matches_exhaustive_skew_ties_and_cancellation_on_reopen() {
    use crate::production::ReadAdmission;
    let mut config = fixture("ranked-reopen");
    config.store.shard_count = 4;
    config.store.tenant_partitions = 4;
    config.local_limits.object_store_threads = Some(4);
    config = config.with_memory_profile(EmbeddedMemoryProfile::Reader, 256 << 20);
    config.object_tier.target_group_payload_bytes = 1 << 20;
    let store = open(&config);
    let mut traces = BTreeMap::new();
    for tag in 1..=255 {
        let id = TraceId::from_bytes([tag; 16]).expect("trace");
        let partition = store.telemetry_router.log("rank", Some(id), &[]);
        traces.entry(partition.partition_id.get()).or_insert(id);
    }
    assert_eq!(traces.len(), 4);
    let time = now() - 60_000_000_000;
    for (&id, &trace) in &traces {
        let entries = (0..if id == 0 { 512 } else { 4 })
            .map(|offset| {
                let mut row = typed_event(trace, time, offset);
                row.message = if offset == 0 {
                    Arc::from("charge charge charge")
                } else if offset % 17 == 0 {
                    Arc::from("charge charge")
                } else if offset % 9 == 0 {
                    Arc::from("uncharged")
                } else {
                    Arc::from("charge")
                };
                row
            })
            .collect();
        store
            .append_log_events("rank", entries, true)
            .expect("append");
    }
    store.flush(Duration::from_secs(30)).expect("publish");
    drop(store);
    for threads in [4, 1] {
        config.local_limits.object_store_threads = Some(threads);
        let store = open(&config);
        let slots = || {
            store
                .scan_readers
                .as_ref()
                .map_or(0, |readers| readers.available())
        };
        let idle = slots();
        let mut req = AnalyticsScanRequest::new("rank");
        req.end_timestamp_unix_nanos = Some(time + 512);
        req.columns = vec![
            AnalyticsColumn::Timestamp,
            AnalyticsColumn::Message,
            AnalyticsColumn::BodyJson,
            AnalyticsColumn::AttributesJson,
            AnalyticsColumn::TraceId,
            AnalyticsColumn::Offset,
            AnalyticsColumn::Score,
        ];
        req.case_insensitive_message_tokens
            .push(Arc::from("charge"));
        let scorer = crate::analytics::RelevanceScorer::from_request(&req);
        let mut expected = Vec::new();
        let mut all = req.clone();
        all.case_insensitive_message_tokens.clear();
        if threads == 1 {
            assert_eq!(idle, 0);
        } else if std::thread::available_parallelism().is_ok_and(|n| n.get() > 1) {
            assert!(idle >= 2);
        }
        if threads == 4 {
            // Force one independent fetch to fail while the other
            // partitions are still readable. No partial result may escape.
            let objects = config
                .store
                .object_store_directory
                .as_ref()
                .expect("objects");
            let payload = payload_path(objects).expect("cold payload");
            let unavailable = payload.with_extension("unavailable");
            let mut failed = req.clone();
            failed.order = Some(AnalyticsScanOrder::RelevanceDescending);
            failed.limit = Some(3);
            fs::rename(&payload, &unavailable).expect("withhold payload");
            let started = Instant::now();
            let result = store.scan_analytics(&failed, &mut |_| panic!("partial result"));
            fs::rename(&unavailable, &payload).expect("restore payload");
            assert!(result.is_err());
            assert!(started.elapsed() < Duration::from_secs(10));
            assert_eq!(slots(), idle);
        }
        store
            .scan_analytics(&all, &mut |rows| {
                for row in rows {
                    let message = row.message.as_deref().expect("message");
                    if message != "uncharged" {
                        let mut row = row.clone();
                        row.score = Some(scorer.score(message));
                        expected.push(row);
                    }
                }
                Ok(())
            })
            .expect("exhaustive");
        expected.sort_by(|a, b| {
            b.score
                .partial_cmp(&a.score)
                .expect("score")
                .then(b.timestamp_unix_nanos.cmp(&a.timestamp_unix_nanos))
                .then(b.offset.cmp(&a.offset))
                .then(a.partition.cmp(&b.partition))
        });
        assert_eq!(expected.len(), 471);
        req.order = Some(AnalyticsScanOrder::RelevanceDescending);
        req.limit = Some(3);
        let (alive, stop) = tokio::sync::watch::channel(());
        drop(alive);
        ReadAdmission::with_scan_stop(stop, || {
            assert!(
                store
                    .scan_analytics(&req, &mut |_| panic!("partial result"))
                    .is_err()
            );
        });
        assert_eq!(slots(), idle);
        for k in [1, 3, 4, 7, 129] {
            let mut rows = Vec::new();
            req.limit = Some(k);
            store
                .scan_analytics(&req, &mut |batch| {
                    rows.extend_from_slice(batch);
                    Ok(())
                })
                .expect("ranked");
            assert_eq!(rows.len(), k);
            for (actual, want) in rows.iter().zip(&expected) {
                assert_eq!(actual, want);
            }
            assert_eq!(slots(), idle);
        }
        eprintln!(
            "ranking workers={threads} slots={idle} matches={} exact=1,3,4,7,129",
            expected.len()
        );
        if threads == 4 {
            // The response consumer can still publish before cancelling.
            req.limit = Some(1);
            let error = store
                .scan_analytics(&req, &mut |_| {
                    let mut row = typed_event(traces[&3], time, 1024);
                    row.message = Arc::from("charge charge charge charge");
                    store
                        .append_log_events("rank", vec![row], true)
                        .expect("live append");
                    Err(LokiApiError::bad_request("consumer closed"))
                })
                .expect_err("cancelled");
            assert_eq!(error.to_string(), "consumer closed");
            assert_eq!(slots(), idle);
            let mut seen = 0;
            req.end_timestamp_unix_nanos = None;
            store
                .scan_analytics(&req, &mut |rows| {
                    seen += rows.len();
                    assert_eq!(
                        rows[0].message.as_deref(),
                        Some("charge charge charge charge")
                    );
                    Ok(())
                })
                .expect("query after cancellation");
            assert_eq!(seen, 1);
        }
    }
    fs::remove_dir_all(config.store.data_directory).expect("cleanup");
}

#[test]
fn dense_scan_releases_cancelled_readers_and_never_holds_ingestion() {
    const PARTS: u32 = 4;
    const BATCH: u64 = 8;
    for (profile, cap, threads) in [
        (EmbeddedMemoryProfile::Writer, 256 << 20, 4),
        (EmbeddedMemoryProfile::Reader, 1 << 30, 4),
        (EmbeddedMemoryProfile::Reader, 64 << 20, 1),
    ] {
        let mut config = fixture("scan-backpressure");
        config.store.shard_count = PARTS;
        config.store.tenant_partitions = PARTS;
        config.local_limits.object_store_threads = Some(threads);
        config = config.with_memory_profile(profile, cap);
        config.object_tier.target_group_payload_bytes =
            config.object_tier.max_group_payload_bytes.min(1 << 20);
        config
            .local_limits
            .native_query_work
            .as_mut()
            .expect("work")
            .max_winner_records = BATCH as usize;
        let store = open(&config);
        let time = now() - 60_000_000_000;
        let mut traces = BTreeMap::new();
        for tag in 1..=255 {
            let id = TraceId::from_bytes([tag; 16]).expect("trace");
            let partition = store.telemetry_router.log("scan", Some(id), &[]);
            traces.entry(partition.partition_id.get()).or_insert(id);
        }
        assert_eq!(traces.len(), PARTS as usize);
        for &trace in traces.values() {
            for start in [0, BATCH, BATCH * 2] {
                let events = (start..start + BATCH)
                    .map(|offset| typed_event(trace, time, offset))
                    .collect();
                store
                    .append_log_events("scan", events, true)
                    .expect("append");
            }
        }
        store.flush(Duration::from_secs(30)).expect("publish");
        drop(store);

        let store = open(&config);
        let available = || store.scan_readers.as_ref().map_or(0, |r| r.available());
        let idle = available();
        if threads == 1 {
            assert_eq!(idle, 0);
        } else if std::thread::available_parallelism().is_ok_and(|n| n.get() > 1) {
            assert_eq!(idle, 2);
        }
        let mut req = AnalyticsScanRequest::new("scan");
        req.start_timestamp_unix_nanos = Some(time);
        req.end_timestamp_unix_nanos = Some(time + 1000);
        req.columns = vec![
            AnalyticsColumn::Offset,
            AnalyticsColumn::Message,
            AnalyticsColumn::BodyJson,
            AnalyticsColumn::AttributesJson,
            AnalyticsColumn::TraceId,
        ];
        // Fail discovery first, then a cold payload fetch. Each failure must
        // settle all admitted reads before the immediate retry.
        let objects = config
            .store
            .object_store_directory
            .as_ref()
            .expect("objects");
        let payload = payload_path(objects).expect("cold payload");
        let operations = || store.service.object_store_stats().expect("operations");
        for path in [objects, &payload] {
            let before = operations();
            let offline = path.with_extension("offline");
            fs::rename(path, &offline).expect("disconnect local object");
            let start = Instant::now();
            let failed = store.scan_analytics(&req, &mut |_| Ok(()));
            fs::rename(&offline, path).expect("restore local object");
            assert!(start.elapsed() < Duration::from_secs(10));
            assert!(failed.is_err());
            assert!(operations().failures > before.failures);
            assert_eq!(available(), idle);
        }

        let mut batches = 0;
        let error = store
            .scan_analytics(&req, &mut |rows| {
                batches += 1;
                assert_eq!(rows.len(), BATCH as usize);
                assert_eq!(available(), 0);
                if idle > 0 {
                    assert!(store.scan_analytics(&req, &mut |_| Ok(())).is_err());
                }
                std::thread::sleep(Duration::from_millis(5));
                // Backpressure must not hold a stripe worker or writer reserve.
                let extra = typed_event(traces[&(PARTS - 1)], time, BATCH * 3);
                store
                    .append_log_events("scan", vec![extra], true)
                    .expect("live append");
                store
                    .flush(Duration::from_secs(30))
                    .expect("live publication");
                Err(LokiApiError::bad_request("consumer closed"))
            })
            .expect_err("cancelled");
        assert_eq!(
            error.to_string(),
            "consumer closed",
            "{profile:?} after {batches} batches"
        );
        assert!(error.is_bad_request());
        assert_eq!(batches, 1);
        assert_eq!(available(), idle);

        let mut seen = 0;
        let before = operations();
        store
            .scan_analytics(&req, &mut |rows| {
                assert!(rows.len() <= BATCH as usize);
                for row in rows {
                    let partition = (seen / (BATCH * 3)).min(u64::from(PARTS - 1)) as u32;
                    let offset = seen - u64::from(partition) * BATCH * 3;
                    assert_eq!((row.partition, row.offset), (partition, offset));
                    let trace = traces[&partition];
                    let expected = typed_event(trace, time, offset);
                    assert_typed_row(row, &expected);
                    seen += 1;
                }
                Ok(())
            })
            .expect("complete retry");
        assert_eq!(seen, u64::from(PARTS) * 3 * BATCH + 1);
        assert_eq!(available(), idle);
        let after = operations();
        assert_eq!(before.put_requests, after.put_requests);
        assert_eq!(before.compare_and_swaps, after.compare_and_swaps);
        assert_eq!(before.delete_requests, after.delete_requests);
        drop(store);
        fs::remove_dir_all(config.store.data_directory).expect("cleanup");
    }
}

#[test]
fn dense_scan_reopens_mixed_legacy_and_compact_pages_in_durable_order() {
    const PARTS: u32 = 4;
    const ROWS: u64 = 512;
    let mut config = fixture("mixed-ordered-projection");
    config.store.shard_count = PARTS;
    config.store.tenant_partitions = PARTS;
    config.local_limits.object_store_threads = Some(4);
    config = config.with_memory_profile(EmbeddedMemoryProfile::Writer, 1 << 30);
    config.object_tier.target_group_payload_bytes = 1 << 20;
    config.object_tier.max_blocks_per_group = 32;
    let store = open(&config);
    let time = now() - 60_000_000_000;
    let mut traces = BTreeMap::new();
    for tag in 1..=255 {
        let trace = TraceId::from_bytes([tag; 16]).expect("trace");
        let part = store.telemetry_router.log("scan", Some(trace), &[]);
        traces.entry(part.partition_id.get()).or_insert(trace);
    }
    assert_eq!(traces.len(), PARTS as usize);
    let make = |trace, offset| {
        let mut row = typed_event(trace, time, offset);
        let value = offset / 2;
        let id: Arc<str> = format!("job-{:016x}", value.wrapping_mul(0x8956_1234_9238_7737)).into();
        Arc::make_mut(&mut row.attributes).push(TelemetryAttribute::new(
            "id",
            TelemetryValue::String(Arc::clone(&id)),
        ));
        row.fields = Arc::new(vec![crate::MetadataField::new("attr.id", id)]);
        row
    };
    // The first pair straddles the boundary between the single-row pack
    // and the columnar pack. All later pairs alternate compression cohorts.
    for &trace in traces.values() {
        store
            .append_log_events("scan", vec![make(trace, 0)], true)
            .expect("single");
    }
    store.flush(Duration::from_secs(30)).expect("legacy flush");
    for &trace in traces.values() {
        for first in (1..ROWS).step_by(32) {
            let rows = (first..(first + 32).min(ROWS))
                .map(|offset| make(trace, offset))
                .collect();
            store.append_log_events("scan", rows, true).expect("append");
        }
    }
    store.flush(Duration::from_secs(30)).expect("compact flush");
    drop(store);
    let indexes = query_indexes(config.store.object_store_directory.as_ref().expect("tier"));
    for version in [b'1', b'3'] {
        assert!(
            indexes.iter().filter(|(v, _)| *v == version).count() >= PARTS as usize,
            "{indexes:?}"
        );
    }
    for profile in [EmbeddedMemoryProfile::Writer, EmbeddedMemoryProfile::Reader] {
        let store = open(&config.clone().with_memory_profile(profile, 1 << 30));
        let before = store.service.object_store_stats().expect("stats");
        let mut request = AnalyticsScanRequest::new("scan");
        request.start_timestamp_unix_nanos = Some(time);
        request.end_timestamp_unix_nanos = Some(time + ROWS);
        request.columns = vec![
            AnalyticsColumn::Offset,
            AnalyticsColumn::Message,
            AnalyticsColumn::BodyJson,
            AnalyticsColumn::AttributesJson,
            AnalyticsColumn::TraceId,
        ];
        let idle = store.scan_readers.as_ref().map_or(0, |r| r.available());
        if std::thread::available_parallelism().is_ok_and(|n| n.get() > 1) {
            assert!(idle >= 2);
        }
        for _ in 0..2 {
            let mut seen = 0;
            store
                .scan_analytics(&request, &mut |rows| {
                    assert_eq!(store.scan_readers.as_ref().map_or(0, |r| r.available()), 0);
                    for row in rows {
                        let (part, offset) = ((seen / ROWS) as u32, seen % ROWS);
                        assert_eq!((row.partition, row.offset), (part, offset));
                        assert_typed_row(row, &make(traces[&part], offset));
                        seen += 1;
                    }
                    Ok(())
                })
                .expect("ordered scan");
            assert_eq!(seen, u64::from(PARTS) * ROWS);
            assert_eq!(
                store.scan_readers.as_ref().map_or(0, |r| r.available()),
                idle
            );
        }
        let after = store.service.object_store_stats().expect("stats");
        assert_eq!(before.put_requests, after.put_requests);
        assert_eq!(before.compare_and_swaps, after.compare_and_swaps);
        assert_eq!(before.delete_requests, after.delete_requests);
    }
    fs::remove_dir_all(config.store.data_directory).expect("cleanup");
}
