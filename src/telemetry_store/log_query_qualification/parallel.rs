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
                    assert_eq!(row.trace_id.as_deref(), Some(trace.to_string().as_str()));
                    assert_eq!(row.message, Some(expected.message));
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
