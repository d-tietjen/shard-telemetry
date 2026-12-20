//! Real cold log groups exercise native ordering, exact identities and refusal.

use super::*;
use crate::{
    CorrelationQuery, EmbeddedTelemetryConfig, LogQuery, NativeTelemetryAppendAck, OtlpLogEvent,
    TelemetryAttribute, TelemetryRecordRef, TelemetrySignal, TelemetryValue, TraceId,
};
use std::fs;
use std::io::Read;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

mod pages;
mod parallel;
mod pruning;
mod summaries;
mod trace_join;

fn now() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos(),
    )
    .expect("time")
}

fn fixture(name: &str) -> EmbeddedTelemetryConfig {
    let directory = std::env::temp_dir().join(format!(
        "shard-telemetry-{name}-{}-{}",
        std::process::id(),
        now()
    ));
    let mut config = EmbeddedTelemetryConfig::bounded_local(&directory, Duration::from_secs(3_600));
    config.store.shard_count = 1;
    config.store.tenant_partitions = 1;
    config.store.append_linger = Duration::ZERO;
    config = config.with_max_ram_bytes(64 * 1024 * 1024);
    config.object_tier.target_group_payload_bytes = 1;
    let work = config
        .local_limits
        .native_query_work
        .as_mut()
        .expect("work limits");
    work.max_winner_records = 2;
    work.max_winner_bytes = 32 * 1024;
    config
}

fn open(config: &EmbeddedTelemetryConfig) -> DurableTelemetryStore {
    let mut limits = config.local_limits.clone();
    if let Some(work) = limits.native_query_work {
        // Refusal cases tighten work after ingesting the original prefix.
        // Their reopened caches must honor the same declared read ceilings.
        for (cache, maximum) in [
            (&mut limits.payload_cache, work.max_encoded_block_bytes),
            (&mut limits.control_cache, work.max_control_object_bytes),
        ] {
            let maximum = u64::try_from(maximum).expect("work ceiling");
            cache.chunk_bytes = cache.chunk_bytes.min(maximum).max(1);
            cache.max_read_bytes = cache.max_read_bytes.min(maximum).max(cache.chunk_bytes);
        }
    }
    DurableTelemetryStore::open_with_object_tier_config_and_local_limits(
        config.store.clone(),
        config.object_tier,
        limits,
    )
    .expect("actual store")
}

fn event(time: u64, trace: TraceId, value: TelemetryValue) -> OtlpLogEvent {
    OtlpLogEvent {
        timestamp_unix_nanos: time,
        message: Arc::from("typed log query"),
        trace_id: Some(trace),
        attributes: Arc::new(vec![TelemetryAttribute::new("typed", value)]),
        ..OtlpLogEvent::default()
    }
}

fn refs(ack: &NativeTelemetryAppendAck) -> Vec<TelemetryRecordRef> {
    ack.partitions
        .iter()
        .flat_map(|part| {
            (part.first_offset..=part.last_offset).map(|offset| {
                TelemetryRecordRef::for_signal(
                    TelemetrySignal::Logs,
                    part.topic_partition,
                    LogicalOffset::new(offset),
                )
            })
        })
        .collect()
}

fn query_index_lengths(directory: &Path) -> Vec<(usize, usize)> {
    query_indexes(directory)
        .into_iter()
        .map(|(_, lengths)| lengths)
        .collect()
}

fn query_indexes(directory: &Path) -> Vec<(u8, (usize, usize))> {
    let mut lengths = Vec::new();
    for entry in fs::read_dir(directory).expect("owned directory") {
        let entry = entry.expect("owned entry");
        let path = entry.path();
        if entry.file_type().expect("owned file type").is_dir() {
            lengths.extend(query_indexes(&path));
            continue;
        }
        let mut file = fs::File::open(path).expect("owned file");
        let mut header = [0; 16];
        if file.read_exact(&mut header).is_ok()
            && matches!(
                &header[..8],
                b"SLTQIX1\0"
                    | b"SLTQIX2\0"
                    | b"SLTQIX3\0"
                    | b"SLTQIX4\0"
                    | b"SLTQIX5\0"
                    | b"SLTQIX6\0"
            )
        {
            // Summary indexes wrap the same payload dictionary kinds.
            // Keep checking the physical layout selected by the writer.
            let kind = if matches!(header[6], b'4' | b'5') {
                let mut kind = [0u8];
                zstd::Decoder::new(file.try_clone().expect("read header"))
                    .expect("zstd")
                    .read_exact(&mut kind)
                    .expect("inner layout");
                b'0' + kind[0]
            } else {
                header[6]
            };
            lengths.push((
                kind,
                (
                    usize::try_from(file.metadata().expect("index size").len()).expect("size"),
                    usize::try_from(u64::from_le_bytes(header[8..].try_into().expect("length")))
                        .expect("decoded size"),
                ),
            ));
        }
    }
    lengths
}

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

fn maximum_control_file_bytes(directory: &Path) -> usize {
    fs::read_dir(directory)
        .expect("owned object directory")
        .map(|entry| {
            let entry = entry.expect("owned object entry");
            let path = entry.path();
            if entry.file_type().expect("owned object type").is_dir() {
                maximum_control_file_bytes(&path)
            } else if path
                .extension()
                .is_some_and(|extension| extension == "json" || extension == "bin")
            {
                usize::try_from(entry.metadata().expect("actual control size").len())
                    .expect("control size")
            } else {
                0
            }
        })
        .max()
        .unwrap_or(0)
}

#[test]
fn bounded_logs_scan_unsorted_groups_and_exact_typed_cursor_pages_after_reopen() {
    let config = fixture("bounded-log-pages");
    let timestamp = now() - 120_000_000_000;
    let trace = TraceId::from_bytes([27; 16]).expect("trace");
    let attribute = TelemetryAttribute::new("typed", TelemetryValue::Integer(42));
    let store = open(&config);
    let mut all = BTreeMap::<&str, Vec<TelemetryRecordRef>>::new();
    let mut expected = BTreeMap::<&str, Vec<TelemetryRecordRef>>::new();
    let mut chronological = BTreeMap::<&str, Vec<(u64, TelemetryRecordRef)>>::new();
    for ordinal in 0..88 {
        let time = timestamp + ((ordinal * 17) % 89) * 1_000_000;
        for tenant in ["tenant-a", "tenant-b"] {
            let value = if ordinal < 72 {
                TelemetryValue::String(Arc::from("42"))
            } else {
                TelemetryValue::Integer(42)
            };
            let appended = refs(
                &store
                    .append_log_events(tenant, vec![event(time, trace, value)], true)
                    .expect("log append"),
            );
            all.entry(tenant)
                .or_default()
                .extend(appended.iter().copied());
            chronological
                .entry(tenant)
                .or_default()
                .extend(appended.iter().map(|record| (time, *record)));
            if ordinal >= 72 {
                expected.entry(tenant).or_default().extend(appended);
            }
        }
        store
            .flush(Duration::from_secs(30))
            .expect("independent cold groups");
    }
    let verify = |store: &DurableTelemetryStore| {
        for tenant in ["tenant-a", "tenant-b"] {
            let partition = all[tenant][0].topic_partition;
            let offset_query = LogQuery::new(partition)
                .with_field("resource.loki.tenant", tenant)
                .with_limit(2);
            let offset = store
                .service
                .query_all(&offset_query)
                .expect("bounded offset page");
            assert_eq!(
                offset
                    .iter()
                    .map(|matched| matched.record.record_ref)
                    .collect::<Vec<_>>(),
                all[tenant][..2]
            );
            let error = store
                .service
                .query_all(&offset_query.clone().with_limit(usize::MAX))
                .expect_err("requested limit cannot bypass winner admission");
            assert!(error.to_string().contains("native query capacity"));
            assert!(
                store
                    .service
                    .query_all(&offset_query.clone().with_term("absent-token"))
                    .expect("nonmatching terms do not consume the page")
                    .is_empty()
            );
            let newest = store
                .service
                .query_all(&offset_query.clone().newest_first())
                .expect("bounded newest offset page");
            assert_eq!(
                newest
                    .iter()
                    .map(|matched| matched.record.record_ref)
                    .collect::<Vec<_>>(),
                all[tenant]
                    .iter()
                    .rev()
                    .take(2)
                    .copied()
                    .collect::<Vec<_>>()
            );
            let mut timed = chronological[tenant].clone();
            timed.sort_unstable();
            let chronological_page = store
                .service
                .query_all(&offset_query.clone().sort_by_timestamp())
                .expect("bounded timestamp page");
            assert_eq!(
                chronological_page
                    .iter()
                    .map(|matched| matched.record.record_ref)
                    .collect::<Vec<_>>(),
                timed
                    .iter()
                    .take(2)
                    .map(|(_, record)| *record)
                    .collect::<Vec<_>>()
            );
            let newest = store
                .service
                .query_all(&offset_query.clone().sort_by_timestamp().newest_first())
                .expect("bounded newest timestamp page");
            assert_eq!(
                newest
                    .iter()
                    .map(|matched| matched.record.record_ref)
                    .collect::<Vec<_>>(),
                timed
                    .iter()
                    .rev()
                    .take(2)
                    .map(|(_, record)| *record)
                    .collect::<Vec<_>>()
            );
            let query = CorrelationQuery::new(tenant)
                .with_trace_id(trace)
                .for_signal(TelemetrySignal::Logs)
                .with_attribute(&attribute)
                .with_limit(1);
            let mut page = query.clone();
            let mut actual = Vec::new();
            loop {
                let results = store.query_correlations(&page).expect("typed cursor page");
                let Some(last) = results.last().copied() else {
                    break;
                };
                assert_eq!(results.len(), 1);
                page = query.clone().after(last);
                actual.extend(results);
            }
            assert_eq!(
                actual, expected[tenant],
                "string 42 and foreign-tenant records cannot consume the limit"
            );
        }
        assert!(
            store
                .query_correlations(
                    &CorrelationQuery::new("absent")
                        .with_trace_id(trace)
                        .for_signal(TelemetrySignal::Logs)
                        .with_attribute(&attribute)
                        .with_limit(1)
                )
                .expect("absent tenant")
                .is_empty()
        );
    };
    verify(&store);
    drop(store);
    let store = open(&config);
    assert_eq!(
        store
            .service
            .retained_payload_bytes()
            .expect("resident payloads"),
        0
    );
    let before = store
        .service
        .object_tier_cache_stats()
        .expect("cache stats");
    verify(&store);
    let after = store
        .service
        .object_tier_cache_stats()
        .expect("queried stats");
    assert!(
        after.payload.hits + after.payload.misses > before.payload.hits + before.payload.misses
    );
    drop(store);
    fs::remove_dir_all(config.store.data_directory).expect("remove owned fixture");
}

#[test]
fn limit_one_log_query_refuses_encoded_typed_expansion_and_winner_bytes_after_cold_reopen() {
    let mut config = fixture("bounded-log-refusal");
    config.local_limits.native_query_work = None;
    let trace = TraceId::from_bytes([28; 16]).expect("trace");
    let attribute = TelemetryAttribute::new("typed", TelemetryValue::Integer(42));
    let mut row = event(now() - 120_000_000_000, trace, TelemetryValue::Integer(42));
    row.body = Some(TelemetryValue::String(Arc::from("x".repeat(16 * 1024))));
    let store = open(&config);
    store
        .append_log_events("tenant-a", vec![row], true)
        .expect("legacy valid large typed body");
    store
        .flush(Duration::from_secs(30))
        .expect("cold publication");
    drop(store);
    let query = CorrelationQuery::new("tenant-a")
        .with_trace_id(trace)
        .for_signal(TelemetrySignal::Logs)
        .with_attribute(&attribute)
        .with_limit(1);
    let baseline = open(&config);
    assert_eq!(
        baseline
            .query_correlations(&query)
            .expect("unbudgeted control")
            .len(),
        1
    );
    drop(baseline);
    let work = crate::NativeQueryWorkLimits::for_ram_budget(64 * 1024 * 1024, 1);
    for boundary in ["encoded", "typed", "winner", "header"] {
        let mut limit = work;
        match boundary {
            "encoded" => limit.max_encoded_block_bytes = 1,
            "typed" => limit.max_decoded_sidecar_bytes = 4 * 1024,
            "winner" => limit.max_winner_bytes = 4 * 1024,
            "header" => limit.max_winner_bytes = 1,
            _ => unreachable!("four boundaries"),
        }
        config.local_limits.native_query_work = Some(limit);
        let store = open(&config);
        let before = store
            .service
            .object_tier_cache_stats()
            .expect("cold cache stats");
        let error = store
            .query_correlations(&query)
            .expect_err("limit1 cannot bypass work admission");
        assert!(
            error.to_string().contains("native query capacity"),
            "{boundary}: {error}"
        );
        let compatibility_query = CorrelationQuery::new("tenant-a")
            .with_trace_id(trace)
            .for_signal(TelemetrySignal::Logs)
            .with_limit(1);
        // Disabled navigation also runs exact typed matching for this query;
        // omitting an attribute cannot erase its oversized typed-body charge.
        assert!(
            store
                .query_correlations(&compatibility_query)
                .expect_err("checked no-attribute fallback preserves refusal")
                .to_string()
                .contains("native query capacity")
        );
        if boundary == "encoded" {
            let after = store
                .service
                .object_tier_cache_stats()
                .expect("refused cache stats");
            assert_eq!(
                before.payload.hits + before.payload.misses,
                after.payload.hits + after.payload.misses,
                "encoded refusal precedes payload prefetch"
            );
        }
        drop(store);
    }
    fs::remove_dir_all(config.store.data_directory).expect("remove owned fixture");
}

#[test]
fn cold_log_query_refuses_compressed_control_expansion_before_payload_read() {
    let mut config = fixture("bounded-log-control-expansion");
    config.local_limits.native_query_work = None;
    config.object_tier.target_group_payload_bytes = 64 * 1024;
    let tenant = "t".repeat(1024);
    let trace = TraceId::from_bytes([29; 16]).expect("trace");
    let time = now() - 120_000_000_000;
    let rows = (0..128)
        .map(|ordinal| {
            let mut row = event(time, trace, TelemetryValue::Integer(42));
            row.fields = Arc::new(vec![crate::MetadataField::new(
                "indexed",
                format!("{}-{ordinal}", "compressible".repeat(256)),
            )]);
            row
        })
        .collect::<Vec<_>>();
    let store = open(&config);
    let mut partition = None;
    // Each real append repeats the valid tenant in the raw query index.
    // Co-publishing them makes that expansion exceed surrounding controls.
    for _ in 0..8 {
        let acknowledgement = store
            .append_log_events(&tenant, rows.clone(), true)
            .expect("compressible indexed fields");
        partition = Some(refs(&acknowledgement)[0].topic_partition);
    }
    store.flush(Duration::from_secs(30)).expect("cold group");
    drop(store);
    let (encoded, decoded) = query_index_lengths(&config.store.data_directory)
        .into_iter()
        .max_by_key(|(_, decoded)| *decoded)
        .expect("actual immutable query index");
    assert!(
        encoded < decoded - 1,
        "fixture must compress the query index"
    );
    let control_bytes = maximum_control_file_bytes(
        config
            .store
            .object_store_directory
            .as_ref()
            .expect("actual local object store"),
    );
    assert!(
        control_bytes > 0 && control_bytes < decoded - 1,
        "fixture must reach decoded-index admission: controls={control_bytes}, decoded={decoded}"
    );
    let query = LogQuery::new(partition.expect("actual append partition"))
        .with_field("resource.loki.tenant", tenant)
        .with_limit(1);
    let baseline = open(&config);
    assert_eq!(
        baseline
            .service
            .query_all(&query)
            .expect("unbudgeted control")
            .len(),
        1
    );
    drop(baseline);
    let mut work = crate::NativeQueryWorkLimits::for_ram_budget(64 * 1024 * 1024, 1);
    work.max_control_object_bytes = decoded - 1;
    config.local_limits.native_query_work = Some(work);
    let store = open(&config);
    let before = store
        .service
        .object_tier_cache_stats()
        .expect("cold cache stats");
    let error = store
        .service
        .query_all(&query)
        .expect_err("declared control expansion");
    assert!(
        error.to_string().contains(&format!(
            "control object bytes: {decoded} > {}",
            decoded - 1
        )),
        "{error}"
    );
    let after = store
        .service
        .object_tier_cache_stats()
        .expect("refused cache stats");
    assert_eq!(
        before.payload.hits + before.payload.misses,
        after.payload.hits + after.payload.misses
    );
    drop(store);
    let mut work = crate::NativeQueryWorkLimits::for_ram_budget(64 * 1024 * 1024, 1);
    work.max_decoded_records = 1;
    config.local_limits.native_query_work = Some(work);
    let store = open(&config);
    let error = store
        .service
        .query_all(&query)
        .expect_err("limit1 still admits decoded rows");
    assert!(
        error.to_string().contains("decoded block rows: 128 > 1"),
        "{error}"
    );
    drop(store);
    fs::remove_dir_all(config.store.data_directory).expect("remove owned fixture");
}

#[test]
fn native_log_pages_discover_lazily_and_recheck_capacity_after_cold_reopen() {
    let mut config = fixture("bounded-native-log-discovery");
    config
        .local_limits
        .native_query_work
        .as_mut()
        .expect("work limits")
        .max_decoded_records = 2;
    let time = now() - 120_000_000_000;
    let trace = TraceId::from_bytes([30; 16]).expect("trace");
    let store = open(&config);
    let mut expected = Vec::new();
    let mut partition = None;
    for ordinal in 0..48 {
        let timestamp = time + ((ordinal * 17) % 53) * 1_000_000;
        for tenant in ["tenant-a", "tenant-b"] {
            let message = format!("{tenant}-{ordinal}");
            let mut row = event(timestamp, trace, TelemetryValue::Integer(42));
            row.message = Arc::from(message.as_str());
            let acknowledgement = store
                .append_log_events(tenant, vec![row], true)
                .expect("shared partition append");
            partition = Some(refs(&acknowledgement)[0].topic_partition);
            if tenant == "tenant-a" {
                expected.push((timestamp, message));
            }
        }
        store
            .flush(Duration::from_secs(30))
            .expect("many cold groups");
    }
    expected.sort_unstable();
    let request = crate::NativeLogPageQuery {
        query: crate::NativeQuery {
            tenant: "tenant-a".to_owned(),
            labels: BTreeMap::new(),
            terms: Vec::new(),
            start_timestamp_unix_nanos: Some(time),
            end_timestamp_unix_nanos: Some(time + 1_000_000_000),
            limit: 1,
            direction: crate::NativeQueryDirection::OldestFirst,
        },
        max_bytes: 4 * 1024,
        cursor: None,
    };
    let verify = |store: &DurableTelemetryStore| {
        let mut page = request.clone();
        let mut actual = Vec::new();
        loop {
            let result = store
                .query_native_page(&page)
                .expect("end-to-end native page");
            assert!(result.entries.len() <= 1);
            actual.extend(result.entries.into_iter().map(|entry| entry.line));
            let Some(cursor) = result.next_cursor else {
                break;
            };
            page.cursor = Some(cursor);
        }
        assert_eq!(
            actual,
            expected
                .iter()
                .map(|(_, message)| message.clone())
                .collect::<Vec<_>>()
        );
        assert_eq!(
            store
                .service
                .count_log_records(
                    Arc::from("tenant-a"),
                    vec![partition.expect("shared partition")]
                )
                .expect("aggregate tenant count"),
            48,
            "discovery counts remain exact beyond the page/retained-winner limit"
        );
    };
    verify(&store);
    drop(store);
    let store = open(&config);
    assert_eq!(
        store
            .service
            .retained_payload_bytes()
            .expect("cold payloads"),
        0
    );
    verify(&store);

    // An oversized frame outside the page window must not block the query.
    // An overlapping lookup must still enforce admission, even if the
    // tenant is absent and no payload would be read.
    let rows = (0..3)
        .map(|_| event(time + 2_000_000_000, trace, TelemetryValue::Integer(42)))
        .collect();
    store
        .append_log_events("tenant-c", rows, true)
        .expect("valid ingestion beyond query work");
    store
        .flush(Duration::from_secs(30))
        .expect("new independent cold group");
    let assert_refusal = |store: &DurableTelemetryStore| {
        let page = store
            .query_native_page(&request)
            .expect("disjoint oversized frame");
        assert_eq!(page.entries[0].line, expected[0].1);
        let mut overlap = request.clone();
        overlap.query.start_timestamp_unix_nanos = Some(time + 2_000_000_000);
        overlap.query.end_timestamp_unix_nanos = Some(time + 2_000_000_001);
        let before = store
            .service
            .object_tier_cache_stats()
            .expect("cache stats");
        let error = store
            .query_native_page(&overlap)
            .expect_err("discovery refuses new work");
        assert!(
            error.to_string().contains("decoded block rows: 3 > 2"),
            "{error}"
        );
        let after = store
            .service
            .object_tier_cache_stats()
            .expect("refused stats");
        assert_eq!(
            before.payload.hits + before.payload.misses,
            after.payload.hits + after.payload.misses,
            "discovery refuses before payload reads"
        );
    };
    assert_refusal(&store);
    drop(store);
    let store = open(&config);
    assert_refusal(&store);
    drop(store);
    let mut work = crate::NativeQueryWorkLimits::for_ram_budget(64 * 1024 * 1024, 1);
    work.max_control_object_bytes = query_index_lengths(&config.store.data_directory)
        .into_iter()
        .map(|(encoded, decoded)| encoded.max(decoded))
        .max()
        .expect("actual query-index sizes");
    config.local_limits.native_query_work = Some(work);
    let store = open(&config);
    let mut absent = request.clone();
    absent.query.tenant = "absent".to_owned();
    let error = store
        .query_native_page(&absent)
        .expect_err("catalog work refusal cannot become a successful absent-tenant page");
    assert!(
        error.to_string().contains("control object bytes"),
        "{error}"
    );
    drop(store);
    fs::remove_dir_all(config.store.data_directory).expect("remove owned fixture");
}

#[test]
fn log_scan_cursor_visits_each_published_frame_once_across_arrow_pages() {
    use crate::AnalyticsColumn::{Message, Offset, Timestamp};
    const ROWS: u64 = 1024;
    for groups in [1, 10] {
        let mut config = fixture("scan-pages").with_max_ram_bytes(1024 * 1024 * 1024);
        config.object_tier.target_group_payload_bytes = 1;
        let store = open(&config);
        let base = now() - 60_000_000_000;
        for group in 0..groups {
            let events = (0..ROWS)
                .map(|i| OtlpLogEvent {
                    timestamp_unix_nanos: base + (group * ROWS + i) * 37,
                    message: Arc::from("read exactly once"),
                    ..OtlpLogEvent::default()
                })
                .collect();
            store
                .append_log_events("scan", events, true)
                .expect("append");
        }
        store.flush(Duration::from_secs(30)).expect("publish");
        drop(store);
        let store = open(&config);
        let mut request = AnalyticsScanRequest::new("scan");
        request.columns = vec![Timestamp, Offset, Message];
        for temperature in ["cold", "warm"] {
            crate::stripe::take_scan_counts();
            let before = store.service.object_store_stats().expect("object store");
            let mut position = 0;
            let mut pages = Vec::new();
            let mut first = None;
            let start = Instant::now();
            store
                .scan_analytics(&request, &mut |rows| {
                    first.get_or_insert_with(|| start.elapsed());
                    pages.push(rows.len());
                    for row in rows {
                        assert_eq!(row.offset, position);
                        assert_eq!(row.timestamp_unix_nanos as u64, base + position * 37);
                        assert_eq!(row.message.as_deref(), Some("read exactly once"));
                        position += 1;
                    }
                    Ok(())
                })
                .expect("continuous scan");
            let after = store.service.object_store_stats().expect("object store");
            let (frames, peak) = crate::stripe::take_scan_counts();
            eprintln!(
                "{temperature} rows={position} frames={frames} pages={pages:?} first={first:?} scratch={peak} gets={} ranges={} bytes={}",
                after.get_requests - before.get_requests,
                after.range_requests - before.range_requests,
                after.get_bytes + after.range_bytes - before.get_bytes - before.range_bytes
            );
            assert_eq!(position, groups * ROWS);
            assert_eq!(frames as u64, groups);
            assert_eq!(pages[0], position.min(8192) as usize);
        }
        drop(store);
        fs::remove_dir_all(config.store.data_directory).expect("cleanup");
    }
}

#[test]
fn log_scan_cursor_freezes_watermarks_and_stops_on_disconnect() {
    let mut config = fixture("scan-cancel");
    config.object_tier.target_group_payload_bytes = 1024 * 1024;
    let store = open(&config);
    let base = now() - 60_000_000_000;
    let append = |id| {
        store
            .append_log_events(
                "scan",
                vec![OtlpLogEvent {
                    timestamp_unix_nanos: base + id,
                    message: Arc::from(format!("log {id}")),
                    ..OtlpLogEvent::default()
                }],
                true,
            )
            .expect("writer progresses");
    };
    for id in 0..6 {
        append(id);
    }
    let mut request = AnalyticsScanRequest::new("scan");
    request.start_timestamp_unix_nanos = Some(base + 1);
    let mut seen = Vec::new();
    store
        .scan_analytics(&request, &mut |batch| {
            assert!(batch.len() <= 2);
            if seen.is_empty() {
                append(6);
                store
                    .flush(Duration::from_secs(30))
                    .expect("export while scan is paused");
            }
            seen.extend(batch.iter().map(|r| r.offset));
            Ok(())
        })
        .expect("scan with a slow consumer");
    assert_eq!(seen, [1, 2, 3, 4, 5]);
    crate::stripe::take_scan_counts();
    let error = store
        .scan_analytics(&request, &mut |_| Err(LokiApiError::internal("disconnect")))
        .expect_err("cancel");
    assert!(error.to_string().contains("disconnect"));
    assert_eq!(crate::stripe::take_scan_counts().0, 2);
    // A delete selector forces residual filtering even for a small limit.
    // The first match must end the scan without fetching subsequent frames.
    store
        .create_delete("scan", 1, 2, r#"{app="other"}"#.to_owned(), 3)
        .expect("delete");
    request.limit = Some(1);
    let mut limited = Vec::new();
    store
        .scan_analytics(&request, &mut |batch| {
            limited.extend(batch.iter().map(|row| row.offset));
            Ok(())
        })
        .expect("early limit");
    assert_eq!(limited, [1]);
    assert_eq!(crate::stripe::take_scan_counts().0, 1);
    append(7);
    drop(store);
    fs::remove_dir_all(config.store.data_directory).expect("cleanup");
}

#[test]
fn log_scan_cursor_orders_mixed_cohorts_and_freezes_later_partitions() {
    let mut config = fixture("scan-partitions");
    config.store.tenant_partitions = 2;
    config.store.shard_count = 2;
    config = config.with_max_ram_bytes(256 * 1024 * 1024);
    config
        .local_limits
        .native_query_work
        .as_mut()
        .expect("work")
        .max_winner_records = 4;
    config.object_tier.target_group_payload_bytes = 1;
    let store = open(&config);
    let base = now() - 60_000_000_000;
    let mut traces = BTreeMap::new();
    for tag in 1..=255 {
        let id = TraceId::from_bytes([tag; 16]).expect("trace");
        let partition = store.telemetry_router.log("scan", Some(id), &[]);
        traces.entry(partition.partition_id.get()).or_insert(id);
    }
    assert_eq!(traces.len(), 2);
    for (&partition, &id) in &traces {
        let events = (0..4)
            .map(|ordinal| OtlpLogEvent {
                timestamp_unix_nanos: base + ordinal,
                message: Arc::from(format!("{partition}-{ordinal}")),
                trace_id: Some(id),
                compression_cohort: crate::CompressionCohortId::new(ordinal % 2),
                ..OtlpLogEvent::default()
            })
            .collect();
        store
            .append_log_events("scan", events, true)
            .expect("append");
    }
    store.flush(Duration::from_secs(30)).expect("publish both");
    let mut request = AnalyticsScanRequest::new("scan");
    request.columns = vec![
        crate::AnalyticsColumn::Offset,
        crate::AnalyticsColumn::Message,
    ];
    let mut seen = Vec::new();
    store
        .scan_analytics(&request, &mut |batch| {
            if seen.is_empty() {
                let other = 1 - batch[0].partition;
                store
                    .append_log_events(
                        "scan",
                        vec![OtlpLogEvent {
                            timestamp_unix_nanos: base + 4,
                            message: Arc::from("later"),
                            trace_id: Some(traces[&other]),
                            ..OtlpLogEvent::default()
                        }],
                        true,
                    )
                    .expect("concurrent append");
                store
                    .flush(Duration::from_secs(30))
                    .expect("other shard publishes");
            }
            for row in batch {
                assert_eq!(
                    row.message.as_deref(),
                    Some(format!("{}-{}", row.partition, row.offset).as_str())
                );
                seen.push((row.partition, row.offset));
            }
            Ok(())
        })
        .expect("partition snapshot");
    assert_eq!(
        seen,
        [
            (0, 0),
            (0, 1),
            (0, 2),
            (0, 3),
            (1, 0),
            (1, 1),
            (1, 2),
            (1, 3)
        ]
    );
    drop(store);
    fs::remove_dir_all(config.store.data_directory).expect("cleanup");
}

#[test]
fn seal_log_pack_at_frame_cap_before_flush_and_recover_exactly() {
    let mut config = fixture("log-frame-cap");
    config.object_tier.target_group_payload_bytes = 1024 * 1024;
    config.object_tier.max_blocks_per_group = 3;
    let store = open(&config);
    let base = now() - 1_000_000;
    let before = store.service.object_store_stats().expect("object store");
    let started = Instant::now();
    let mut counts = Vec::new();
    for i in 0..7 {
        let ack = store
            .append_log_events(
                "seal",
                vec![OtlpLogEvent {
                    timestamp_unix_nanos: base + i,
                    message: Arc::from("tiny"),
                    ..OtlpLogEvent::default()
                }],
                true,
            )
            .expect("indexed");
        assert_eq!(ack.partitions[0].first_offset, i);
        if i == 6 {
            assert_eq!(store.reclaim_source_packs().expect("selected prefix"), 6);
            let partition = ack.partitions[0].topic_partition;
            let marks = store.engine.watermarks(partition).expect("WAL");
            assert_eq!(marks.log_start, LogicalOffset::new(6));
            assert_eq!(marks.last_stable_offset, LogicalOffset::new(7));
        }
        counts.push(
            query_index_lengths(config.store.object_store_directory.as_ref().expect("tier")).len(),
        );
    }
    let after = store.service.object_store_stats().expect("object store");
    eprintln!(
        "tiny groups {counts:?}, puts {}, bytes {}, elapsed {:?}",
        after.put_requests - before.put_requests,
        after.put_bytes - before.put_bytes,
        started.elapsed()
    );
    store
        .flush(Duration::from_secs(30))
        .expect("tail publication");
    drop(store);
    let store = open(&config);
    let mut request = AnalyticsScanRequest::new("seal");
    request.columns = vec![
        crate::AnalyticsColumn::Timestamp,
        crate::AnalyticsColumn::Offset,
    ];
    let mut offsets = Vec::new();
    store
        .scan_analytics(&request, &mut |rows| {
            for row in rows {
                assert_eq!(row.timestamp_unix_nanos as u64, base + row.offset);
                offsets.push(row.offset);
            }
            Ok(())
        })
        .expect("readback");
    drop(store);
    fs::remove_dir_all(&config.store.data_directory).expect("cleanup");
    assert_eq!(offsets, (0..7).collect::<Vec<_>>());
    assert_eq!(counts, [0, 0, 1, 1, 1, 2, 2]);
}

#[test]
fn seal_log_pack_rejects_oversize_before_wal_and_seals_unsplittable_prefix() {
    let mut config = fixture("log-mixed-caps");
    config.object_tier.target_group_payload_bytes = 1024 * 1024;
    config.object_tier.max_blocks_per_group = 3;
    let store = open(&config);
    let base = now() - 1_000_000;
    let events = |n: u64| {
        (0..n)
            .map(|i| OtlpLogEvent {
                timestamp_unix_nanos: base + i,
                message: Arc::from("one frame per cohort"),
                compression_cohort: crate::CompressionCohortId::new(i),
                ..OtlpLogEvent::default()
            })
            .collect()
    };
    store
        .append_log_events("mixed", events(4), true)
        .expect_err("oversize");
    let objects = config.store.object_store_directory.as_ref().expect("tier");
    for (offset, groups, n) in [(0, 0, 2), (2, 1, 2), (4, 2, 1)] {
        let ack = store
            .append_log_events("mixed", events(n), true)
            .expect("append");
        assert_eq!(ack.partitions[0].first_offset, offset);
        assert_eq!(query_index_lengths(objects).len(), groups);
    }
    drop(store);
    fs::remove_dir_all(config.store.data_directory).expect("cleanup");
}

#[test]
fn seal_log_pack_quiet_owner_retries_after_outage_without_new_traffic() {
    let mut config = fixture("log-quiet");
    config.object_tier.target_group_payload_bytes = 1024 * 1024;
    config.object_tier.log_seal_interval = Duration::from_millis(100);
    let store = open(&config);
    let objects = config.store.object_store_directory.as_ref().expect("tier");
    let saved = objects.with_extension("offline");
    fs::rename(objects, &saved).expect("save object store");
    fs::write(objects, b"outage").expect("interrupt publication");
    let stats = || store.service.object_store_stats().expect("stats");
    let before = stats();
    let start = Instant::now();
    let ack = store
        .append_log_events(
            "quiet",
            vec![OtlpLogEvent {
                timestamp_unix_nanos: now(),
                message: Arc::from("quiet"),
                ..OtlpLogEvent::default()
            }],
            true,
        )
        .expect("indexed before background publication");
    assert_eq!(ack.partitions[0].first_offset, 0);
    while stats().failures == before.failures {
        assert!(start.elapsed() < Duration::from_secs(10));
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(start.elapsed() >= config.object_tier.log_seal_interval);
    assert_eq!(stats().compare_and_swaps, before.compare_and_swaps);
    assert_eq!(store.reclaim_source_packs().expect("offline prefix"), 0);
    fs::remove_file(objects).expect("end outage");
    fs::rename(&saved, objects).expect("restore");
    while stats().compare_and_swaps == before.compare_and_swaps {
        assert!(start.elapsed() < Duration::from_secs(10));
        std::thread::sleep(Duration::from_millis(10));
    }
    store.flush(Duration::from_secs(5)).expect("wait for owner");
    eprintln!("quiet recovery {:?} {:?}", start.elapsed(), stats());
    assert_eq!(query_index_lengths(objects).len(), 1);
    drop(store);
    fs::remove_dir_all(config.store.data_directory).expect("cleanup");
}

#[test]
fn seal_log_pack_work_pressure_is_reusable_across_fill_and_drain_cycles() {
    let mut config = fixture("log-work-pressure");
    config.object_tier.target_group_payload_bytes = 1024 * 1024;
    config.object_tier.log_pack_work_bytes = Some(16 * 1024);
    let store = open(&config);
    let base = now() - 10_000;
    let event = |i| OtlpLogEvent {
        timestamp_unix_nanos: base + i,
        message: Arc::from("short"),
        ..OtlpLogEvent::default()
    };
    let mut large = event(0);
    large.message = Arc::from("long".repeat(8192));
    store
        .append_log_events("work", vec![large], true)
        .expect_err("fits compressed but exceeds scratch");
    let path = config
        .store
        .object_store_directory
        .as_ref()
        .expect("objects");
    let mut previous = 0;
    for cycle in 0..4 {
        for index in 0..16 {
            let i = cycle * 16 + index;
            let ack = store
                .append_log_events("work", vec![event(i)], true)
                .expect("append after pressure");
            assert_eq!(ack.partitions[0].first_offset, i);
        }
        assert!(
            query_index_lengths(path).len() > previous,
            "seal before manual flush"
        );
        store.flush(Duration::from_secs(5)).expect("tail");
        previous = query_index_lengths(path).len();
    }
    drop(store);
    let store = open(&config);
    let mut request = AnalyticsScanRequest::new("work");
    request.columns = vec![crate::AnalyticsColumn::Offset];
    let mut count = 0;
    store
        .scan_analytics(&request, &mut |rows| {
            for row in rows {
                assert_eq!(row.offset, count);
                count += 1;
            }
            Ok(())
        })
        .expect("exact replay");
    assert_eq!(count, 64);
    drop(store);
    fs::remove_dir_all(config.store.data_directory).expect("cleanup");
}

#[test]
fn seal_log_pack_journal_replay_checks_cumulative_work_before_decoding() {
    let mut config = fixture("log-recovery-work");
    config.store.recovery_journal = true;
    config.object_tier.target_group_payload_bytes = 1024 * 1024;
    let store = open(&config);
    let time = now() - 100;
    for i in 0..32 {
        let ack = store
            .append_log_events(
                "recover",
                vec![OtlpLogEvent {
                    timestamp_unix_nanos: time + i,
                    message: Arc::from("short"),
                    ..OtlpLogEvent::default()
                }],
                true,
            )
            .expect("journal append");
        assert_eq!(ack.partitions[0].first_offset, i);
    }
    assert_eq!(store.reclaim_source_packs().expect("no publication"), 0);
    drop(store);

    let mut small = config.object_tier;
    small.log_pack_work_bytes = Some(16 * 1024);
    let result = DurableTelemetryStore::open_with_object_tier_config_and_local_limits(
        config.store.clone(),
        small,
        config.local_limits.clone(),
    );
    let error = result.expect_err("unpublished journal exceeds new head");
    assert!(error.to_string().contains("log pack work"), "{error}");

    // A refused recovery must leave the full acknowledged suffix intact.
    let store = open(&config);
    store
        .flush(Duration::from_secs(10))
        .expect("publish replay");
    let mut request = AnalyticsScanRequest::new("recover");
    request.columns = vec![crate::AnalyticsColumn::Offset];
    let mut next = 0;
    store
        .scan_analytics(&request, &mut |rows| {
            for row in rows {
                assert_eq!(row.offset, next);
                next += 1;
            }
            Ok(())
        })
        .expect("exact read");
    assert_eq!(next, 32);
    drop(store);
    fs::remove_dir_all(config.store.data_directory).expect("cleanup");
}

#[test]
fn compact_log_groups_preserve_offsets_scope_and_partial_flush() {
    use crate::AnalyticsColumn::{Message, Offset, Timestamp};
    let mut config =
        fixture("compact-logs").with_memory_profile(crate::EmbeddedMemoryProfile::Writer, 64 << 20);
    config.object_tier.target_group_payload_bytes = 1 << 20;
    config.object_tier.max_blocks_per_group = 8;
    let store = open(&config);
    let base = now() - 1_000_000_000;
    // Two scopes within one physical pack and one forced tail.
    for append in 0..9u64 {
        let scope = Arc::new(crate::ScopeContext {
            name: Arc::from(if append < 4 { "api" } else { "worker" }),
            ..crate::ScopeContext::default()
        });
        let events = (0..4)
            .map(|i| {
                let n = append * 4 + i;
                OtlpLogEvent {
                    timestamp_unix_nanos: base + (36 - n),
                    message: Arc::from(format!("request {n} finished")),
                    scope: Arc::clone(&scope),
                    ..OtlpLogEvent::default()
                }
            })
            .collect();
        let ack = store
            .append_log_events("small", events, true)
            .expect("indexed");
        assert_eq!(ack.partitions[0].first_offset, append * 4);
    }
    assert_eq!(store.reclaim_source_packs().expect("prefix only"), 32);
    store
        .flush(Duration::from_secs(10))
        .expect("publish partial tail");
    drop(store);
    let store = open(&config);
    let mut request = AnalyticsScanRequest::new("small");
    request.columns = vec![Timestamp, Offset, Message];
    let mut n = 0;
    crate::stripe::take_scan_counts();
    store
        .scan_analytics(&request, &mut |rows| {
            for row in rows {
                assert_eq!(row.offset, n);
                assert_eq!(row.timestamp_unix_nanos as u64, base + 36 - n);
                assert_eq!(
                    row.message.as_deref(),
                    Some(format!("request {n} finished").as_str())
                );
                n += 1;
            }
            Ok(())
        })
        .expect("scan after reopen");
    let frames = crate::stripe::take_scan_counts().0;
    drop(store);
    fs::remove_dir_all(config.store.data_directory).expect("cleanup");
    assert_eq!(n, 36);
    assert_eq!(
        frames, 3,
        "one compression frame per compatible run plus the tail"
    );
}

#[test]
fn shared_templates_query_both_schema_versions_and_legacy_after_restart() {
    use crate::AnalyticsColumn::{Message, Offset, Timestamp};
    let mut config = fixture("shared-log-columns")
        .with_memory_profile(crate::EmbeddedMemoryProfile::Writer, 64 << 20);
    config.object_tier.target_group_payload_bytes = 1 << 20;
    config.object_tier.max_blocks_per_group = 4;
    let base = now() - 1_000_000_000;
    let trace = TraceId::from_bytes([47; 16]).expect("trace");
    let span = crate::SpanId::from_bytes([81; 8]).expect("span");
    let store = open(&config);
    let first = event(base, trace, TelemetryValue::Integer(1));
    let partition = refs(
        &store
            .append_log_events("scope", vec![first.clone()], true)
            .expect("legacy append"),
    )[0]
    .topic_partition;
    store.flush(Duration::from_secs(10)).expect("legacy flush");
    let mut expected = vec![first];
    for batch in 0..4 {
        let scope = Arc::new(crate::ScopeContext {
            name: "http".into(),
            version: if batch < 2 { "v1" } else { "v2" }.into(),
            ..Default::default()
        });
        let mut rows = Vec::new();
        for _ in 0..128 {
            let n = expected.len() as u64;
            let mut row = event(base + n, trace, TelemetryValue::Integer(n as i64));
            row.message = format!(
                "parsed resource [{}] in zone [{:05}] from channel [{}]",
                9_000_000_000 + n,
                n,
                200 + n % 8
            )
            .into();
            row.span_id = Some(span);
            row.scope = Arc::clone(&scope);
            if batch >= 2 {
                Arc::make_mut(&mut row.attributes).push(TelemetryAttribute::new(
                    "region",
                    TelemetryValue::String("east".into()),
                ));
            }
            expected.push(row.clone());
            rows.push(row);
        }
        store
            .append_log_events("scope", rows, true)
            .expect("typed append");
    }
    store.flush(Duration::from_secs(10)).expect("packed flush");
    drop(store);
    let indexes = query_indexes(config.store.object_store_directory.as_ref().expect("tier"));
    assert!(indexes.iter().any(|(version, _)| *version == b'1'));
    assert!(indexes.iter().any(|(version, _)| *version == b'2'));
    let store = open(&config);
    let mut request = AnalyticsScanRequest::new("scope");
    request.columns = vec![Offset, Message, Timestamp];
    let mut visited = 0;
    store
        .scan_analytics(&request, &mut |rows| {
            for row in rows {
                assert_eq!(row.offset, visited as u64);
                assert_eq!(
                    row.message.as_deref(),
                    Some(expected[visited].message.as_ref())
                );
                assert_eq!(
                    row.timestamp_unix_nanos as u64,
                    expected[visited].timestamp_unix_nanos
                );
                visited += 1;
            }
            Ok(())
        })
        .expect("mixed scan");
    assert_eq!(visited, expected.len());
    let query = LogQuery::new(partition)
        .with_field("resource.loki.tenant", "scope")
        .with_term("parsed")
        .with_limit(512);
    let matches = store
        .service
        .query_all(&query)
        .expect("query across schemas");
    assert_eq!(matches.len(), 512);
    for (i, m) in matches.iter().enumerate() {
        let row = &expected[i + 1];
        assert_eq!(m.record.record_ref.offset.get(), i as u64 + 1);
        assert_eq!(m.record.message, row.message);
        assert_eq!(m.record.trace_id, Some(trace));
        assert_eq!(m.record.span_id, Some(span));
        assert_eq!(m.record.attributes, row.attributes);
        assert_eq!(m.record.scope, row.scope);
    }
    drop(store);
    // A reader without a native work plan uses the parsed object cache.
    config.local_limits.native_query_work = None;
    let cached = open(&config);
    for _ in 0..2 {
        let rows = cached
            .service
            .query_all(&query)
            .expect("parsed group cache");
        assert_eq!(rows.len(), 512);
        for (i, m) in rows.iter().enumerate() {
            assert_eq!(m.record.message, expected[i + 1].message);
            assert_eq!(m.record.scope, expected[i + 1].scope);
        }
    }
    drop(cached);
    fs::remove_dir_all(config.store.data_directory).expect("cleanup");
}

#[test]
fn shared_templates_replay_at_the_original_single_frame_work_boundary() {
    use crate::ingest_pack::{IndexedIngestFrame, decode_indexed_ingest_frames, log_append_work};
    use bytes::Bytes;
    use std::mem::size_of;
    // The 0.5.1 frame charge included a separate u32 record count. A
    // dictionary reference cannot increase the WAL admission footprint.
    type PreviousFrame = (
        u64,
        crate::CompressionCohortId,
        u32,
        usize,
        u64,
        u64,
        Bytes,
        Arc<crate::EmbeddedFrameIndex>,
    );
    assert_eq!(size_of::<IndexedIngestFrame>(), size_of::<PreviousFrame>());
    let mut config = fixture("original-log-admission");
    config.store.recovery_journal = true;
    config.object_tier.target_group_payload_bytes = 1 << 20;
    let tenant = "recover";
    let row = OtlpLogEvent {
        message: "legacy payload ".repeat(128).into(),
        timestamp_unix_nanos: now() - 100,
        ..Default::default()
    };
    let (envelope, _) =
        crate::signal_ingest::prepare_log_envelope_owned_with_context(tenant, vec![row.clone()])
            .expect("prepare");
    let frames = decode_indexed_ingest_frames(Bytes::copy_from_slice(&envelope.payload), None, 1)
        .expect("original WAL");
    assert_eq!(frames.len(), 1);
    let charge = log_append_work(
        tenant.len(),
        1,
        frames[0].compressed.len(),
        frames[0].structural_bytes,
    );
    config.object_tier.log_pack_work_bytes = Some(2 * (charge + 1));
    let store = open(&config);
    let ack = store
        .append_log_events(tenant, vec![row.clone()], true)
        .expect("admit");
    assert_eq!(store.reclaim_source_packs().expect("pending"), 0);
    drop(store);
    let store = open(&config);
    let request = LogQuery::new(ack.partitions[0].topic_partition).with_limit(1);
    let rows = store.service.query_all(&request).expect("replayed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].record.message, row.message);
    drop(store);
    fs::remove_dir_all(config.store.data_directory).expect("cleanup");
}

#[test]
fn typed_pages_keep_offsets_and_cohorts_across_flushes_and_cold_selective_reads() {
    use crate::{CompressionCohortId, MetadataField, ResourceContext, ScopeContext};

    let mut config =
        fixture("typed-pages").with_memory_profile(crate::EmbeddedMemoryProfile::Writer, 512 << 20);
    config.object_tier.target_group_payload_bytes = 1 << 20;
    config.object_tier.max_blocks_per_group = 32;
    let store = open(&config);
    let base = now() - 1_000_000;
    let trace = TraceId::from_bytes([23; 16]).expect("trace");
    let mut expected = Vec::new();
    let mut partition = None;
    for batch in 0u64..16 {
        let mut rows = Vec::new();
        for i in 0..16 {
            let n = batch * 16 + i;
            let cohort = n % 2;
            let id: Arc<str> =
                format!("job-{:032x}", n.wrapping_mul(0x8956_1234_9238_7737u64)).into();
            let mut row = event(base + 255 - n, trace, TelemetryValue::Integer(n as i64));
            row.compression_cohort = CompressionCohortId::new(cohort);
            row.message = format!("accepted job [{n}]").into();
            row.body = Some(TelemetryValue::String(Arc::clone(&row.message)));
            row.observed_timestamp_unix_nanos = base + n;
            row.flags = 1 << 21 | n as u32;
            row.scope = Arc::new(ScopeContext {
                name: "io.example.queue".into(),
                version: (batch / 8).to_string().into(),
                attributes: Arc::new(vec![TelemetryAttribute::new(
                    "enabled",
                    TelemetryValue::Boolean(true),
                )]),
                ..Default::default()
            });
            row.resource = Arc::new(ResourceContext {
                attributes: Arc::new(vec![
                    TelemetryAttribute::new("service.name", TelemetryValue::String("edge".into())),
                    TelemetryAttribute::new("shard", TelemetryValue::Integer(cohort as i64)),
                ]),
                ..Default::default()
            });
            Arc::make_mut(&mut row.attributes).extend([
                TelemetryAttribute::new("id", TelemetryValue::String(Arc::clone(&id))),
                TelemetryAttribute::new("typed", TelemetryValue::String("002".into())),
                TelemetryAttribute {
                    key: "typed".into(),
                    key_strindex: 12,
                    value: (n % 3 == 0).then_some(TelemetryValue::Empty),
                },
            ]);
            row.fields = Arc::new(vec![
                MetadataField::new("attr.id", id),
                MetadataField::new("attr.typed", "002"),
                MetadataField::new("attr.typed", n.to_string()),
                MetadataField::new("resource.service.name", "edge"),
                MetadataField::new("scope.enabled", "true"),
            ]);
            expected.push(row.clone());
            rows.push(row);
        }
        let ack = store
            .append_log_events("mixed", rows, true)
            .expect("append");
        assert_eq!(ack.partitions[0].first_offset, batch * 16);
        partition = Some(ack.partitions[0].topic_partition);
        if batch % 8 == 7 {
            store.flush(Duration::from_secs(10)).expect("flush");
        }
    }
    drop(store);
    let indexes = query_indexes(config.store.object_store_directory.as_ref().expect("tier"));
    assert!(
        indexes.iter().any(|(version, _)| *version == b'3'),
        "{indexes:?}"
    );
    let partition = partition.expect("partition");
    let store = open(&config);
    let query = LogQuery::new(partition)
        .with_field("resource.loki.tenant", "mixed")
        .with_field("attr.typed", "002")
        .with_limit(256);
    let range = query
        .clone()
        .with_offset_range(LogicalOffset::new(119), LogicalOffset::new(133))
        .newest_first()
        .with_limit(7);
    let filtered = store.service.query_all(&range).expect("range");
    assert_eq!(
        filtered
            .iter()
            .map(|m| m.record.record_ref.offset.get())
            .collect::<Vec<_>>(),
        (126..133).rev().collect::<Vec<_>>(),
    );
    let matches = store.service.query_all(&query).expect("mixed query");
    assert_eq!(matches.len(), expected.len());
    for (i, (found, original)) in matches.iter().zip(&expected).enumerate() {
        let record = &found.record;
        assert_eq!(record.record_ref.offset.get(), i as u64);
        assert_eq!(record.timestamp_unix_nanos, original.timestamp_unix_nanos);
        assert_eq!(
            record.observed_timestamp_unix_nanos,
            original.observed_timestamp_unix_nanos
        );
        assert_eq!(record.message, original.message);
        assert_eq!(record.attributes, original.attributes);
        assert_eq!(record.resource, original.resource);
        assert_eq!(record.scope, original.scope);
        assert_eq!(record.body, original.body);
        assert_eq!(record.flags, original.flags);
        assert_eq!(record.compression_cohort, original.compression_cohort);
        assert!(
            original
                .fields
                .iter()
                .all(|field| record.fields.contains(field))
        );
    }
    let mut request = AnalyticsScanRequest::new("mixed");
    request.columns = vec![
        crate::AnalyticsColumn::Offset,
        crate::AnalyticsColumn::Message,
    ];
    let mut offset = 0;
    crate::stripe::take_scan_counts();
    store
        .scan_analytics(&request, &mut |rows| {
            for row in rows {
                assert_eq!(row.offset, offset);
                assert_eq!(
                    row.message.as_deref(),
                    Some(expected[offset as usize].message.as_ref())
                );
                offset += 1;
            }
            Ok(())
        })
        .expect("cold scan");
    assert_eq!(offset, 256);
    assert!(
        crate::stripe::take_scan_counts().0 < 32,
        "cohorts should span submissions"
    );
    drop(store);
    fs::remove_dir_all(config.store.data_directory).expect("cleanup");
}

#[test]
fn publication_between_scan_pulls_excludes_consumed_and_later_offsets() {
    for ranked in [false, true] {
        let mut config = fixture("pull-boundary")
            .with_memory_profile(crate::EmbeddedMemoryProfile::Writer, 512 << 20);
        config.object_tier.target_group_payload_bytes = 1 << 20;
        config.object_tier.max_blocks_per_group = 512;
        let store = open(&config);
        let base = now() - 1_000_000;
        let append = |n: u64| {
            let row = OtlpLogEvent {
                timestamp_unix_nanos: base + n,
                message: format!("accepted request [{n}]").into(),
                compression_cohort: crate::CompressionCohortId::new(n % 2),
                ..Default::default()
            };
            store
                .append_log_events("pull", vec![row], true)
                .expect("append")
                .partitions[0]
                .topic_partition
        };
        let partition = append(0);
        for i in 1..132 {
            assert_eq!(append(i), partition);
        }
        let scan = store
            .service
            .log_scan(partition)
            .expect("open before flush");
        let query = LogQuery::new(partition).with_limit(200);
        let mut seen = Vec::new();
        let mut scored = Vec::new();
        let mut emit = |hit: LogMatch| {
            if seen.is_empty() {
                // The first 128 appends are pinned. The next pull must use
                // the published group, including its interleaved cohorts.
                for n in 132..136 {
                    append(n);
                }
                store.flush(Duration::from_secs(10)).expect("publish");
            }
            seen.push(hit.record.record_ref.offset.get());
            Ok(())
        };
        if ranked {
            scan.visit_unordered(
                &query,
                true,
                true,
                crate::stripe::RankedCandidates {
                    window_limit: usize::MAX,
                    score: &mut |_, _, offset| {
                        scored.push(offset);
                        Some(offset as f64)
                    },
                },
                &mut |hit, score| {
                    assert_eq!(score, Some(hit.record.record_ref.offset.get() as f64));
                    emit(hit)
                },
            )
            .expect("ranked scan");
            scored.sort_unstable();
            seen.sort_unstable();
            assert_eq!(scored, seen);
        } else {
            scan.visit(&query, true, true, &mut Vec::new(), &mut emit)
                .expect("ordered scan");
        }
        drop(store);
        fs::remove_dir_all(config.store.data_directory).expect("cleanup");
        assert_eq!(seen, (0..132).collect::<Vec<_>>());
    }
}

#[test]
fn fields_only_reorder_counts_projected_severity_after_reopen() {
    let mut config = fixture("projected-severity")
        .with_memory_profile(crate::EmbeddedMemoryProfile::Writer, 512 << 20);
    config
        .local_limits
        .native_query_work
        .as_mut()
        .expect("limits")
        .max_winner_bytes = 32 << 10;
    config.object_tier.target_group_payload_bytes = 1 << 20;
    config.object_tier.max_blocks_per_group = 32;
    let store = open(&config);
    let base = now() - 1_000_000;
    let text: Arc<str> = "x".repeat(6144).into();
    let mut partition = None;
    for n in 0..4 {
        let row = OtlpLogEvent {
            timestamp_unix_nanos: base + n,
            message: "service ready".into(),
            severity_text: "INFO".into(),
            fields: Arc::new(vec![crate::MetadataField::new(
                "attr.loki.metadata.severity_text",
                Arc::clone(&text),
            )]),
            compression_cohort: crate::CompressionCohortId::new(n % 2),
            ..Default::default()
        };
        let ack = store
            .append_log_events("projected", vec![row], true)
            .expect("append");
        partition = Some(ack.partitions[0].topic_partition);
    }
    store.flush(Duration::from_secs(10)).expect("publish");
    drop(store);
    let store = open(&config);
    let partition = partition.expect("partition");
    for typed in [false, true] {
        let mut offsets = Vec::new();
        store
            .service
            .log_scan(partition)
            .expect("scan")
            .visit(
                &LogQuery::new(partition),
                typed,
                true,
                &mut Vec::new(),
                &mut |matched| {
                    let record = matched.record;
                    assert_eq!(
                        record.severity_text.as_ref(),
                        if typed { "INFO" } else { &text }
                    );
                    offsets.push(record.record_ref.offset.get());
                    Ok(())
                },
            )
            .expect("each projected row fits its original window");
        assert_eq!(offsets, [0, 1, 2, 3]);
    }
    drop(store);
    fs::remove_dir_all(config.store.data_directory).expect("cleanup");
}

#[test]
fn alternating_single_event_submissions_share_one_frame_per_cohort() {
    let mut config = fixture("single-event-pages")
        .with_memory_profile(crate::EmbeddedMemoryProfile::Writer, 128 << 20);
    config.object_tier.target_group_payload_bytes = 1 << 20;
    config.object_tier.max_blocks_per_group = 64;
    let store = open(&config);
    let base = now() - 1_000_000;
    for n in 0..32u64 {
        let row = OtlpLogEvent {
            timestamp_unix_nanos: base + n,
            message: format!("accepted request [{n}] for shard [{}]", n % 2).into(),
            compression_cohort: crate::CompressionCohortId::new(n % 2),
            ..Default::default()
        };
        let ack = store
            .append_log_events("one", vec![row], true)
            .expect("append");
        assert_eq!(ack.partitions[0].first_offset, n);
    }
    store.flush(Duration::from_secs(10)).expect("publish tail");
    drop(store);
    let store = open(&config);
    let mut request = AnalyticsScanRequest::new("one");
    request.columns = vec![
        crate::AnalyticsColumn::Offset,
        crate::AnalyticsColumn::Message,
    ];
    let mut next = 0;
    crate::stripe::take_scan_counts();
    store
        .scan_analytics(&request, &mut |rows| {
            for row in rows {
                assert_eq!(row.offset, next);
                assert_eq!(
                    row.message.as_deref(),
                    Some(format!("accepted request [{next}] for shard [{}]", next % 2).as_str())
                );
                next += 1;
            }
            Ok(())
        })
        .expect("ordered scan");
    let frames = crate::stripe::take_scan_counts().0;
    drop(store);
    fs::remove_dir_all(config.store.data_directory).expect("cleanup");
    assert_eq!((next, frames), (32, 2));
}
