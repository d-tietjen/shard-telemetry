//! Real-store capacity regressions for exact fallback navigation and admission.

use opentelemetry_proto::tonic::{
    collector::trace::v1::ExportTraceServiceRequest,
    common::v1::{AnyValue, InstrumentationScope, KeyValue, any_value},
    resource::v1::Resource,
    trace::v1::{ResourceSpans, ScopeSpans, Span, span::Link},
};
use prost::Message;
use shard_stream_core::ShardId;

use super::*;
use crate::{
    CorrelationConfig, CorrelationQuery, DurableMetricPoint, EmbeddedTelemetryConfig,
    MetadataField, MetricExemplar, MetricIdentity, MetricKind, MetricValue, NumberValue,
    OtlpLogEvent, OtlpTelemetryDecoder, ResourceContext, ScopeContext, TelemetryAttribute,
    TelemetryRecordRef, TelemetrySignal, TelemetryValue, TraceId,
};

#[test]
fn bounded_resident_input_keeps_metadata_and_rejects_expansion_before_wal() {
    let now = unix_nanos_now();
    let directory = std::env::temp_dir().join(format!(
        "shard-telemetry-resident-admission-{}-{now}",
        std::process::id()
    ));
    let mut bounded =
        EmbeddedTelemetryConfig::bounded_local(&directory, Duration::from_secs(3_600));
    bounded.store.shard_count = 1;
    bounded.store.tenant_partitions = 256;
    bounded = bounded.with_max_ram_bytes(64 * 1024 * 1024);
    // A stricter declared decoder ceiling proves compressed expansion refusal
    // without spending the qualification run building a multi-megabyte token.
    let stricter = bounded
        .local_limits
        .native_resident
        .as_mut()
        .expect("resident policy");
    let decoded = 64 * 1024;
    let row_bytes = std::mem::size_of::<crate::DurableSpan>()
        .max(std::mem::size_of::<crate::DurableMetricPoint>())
        .max(1);
    stricter.append_work.max_decoded_sidecar_bytes = decoded;
    stricter.append_work.max_winner_bytes = decoded;
    stricter.append_work.max_decoded_records = (decoded / row_bytes).max(1);
    stricter.append_work.max_winner_records = (decoded / row_bytes).max(1);
    let resident = bounded
        .local_limits
        .native_resident
        .expect("resident policy");
    assert_eq!(resident.max_payload_bytes_per_partition, 32 * 1024);
    assert!(resident.append_work.max_winner_bytes > 2 * 1024);
    bounded.local_limits.signals.max_otlp_request_bytes = 64 * 1024 * 1024;
    let store = DurableTelemetryStore::open_with_object_tier_config_and_local_limits(
        bounded.store,
        bounded.object_tier,
        bounded.local_limits,
    )
    .expect("real bounded store with later raw-limit override");
    assert_eq!(
        store.maximum_append_bytes(),
        resident.append_work.max_encoded_block_bytes
    );
    let trace = TraceId::from_bytes([73; 16]).expect("trace");
    let mut point = navigation_metric(
        "tenant-a",
        now,
        trace,
        &TelemetryAttribute::new("typed", TelemetryValue::Integer(1)),
        &Arc::new(ResourceContext::default()),
        &Arc::new(ScopeContext::default()),
    );
    // A multi-source metadata payload larger than the old proposed 2-KiB
    // decoded ceiling must survive the real native codec and storage path.
    let coverage = (0..10)
        .map(|index| {
            serde_json::json!({
                "source": index, "digest": format!("{index:064x}"),
                "dimensions": "synthetic coverage dimension ".repeat(12),
            })
        })
        .collect::<Vec<_>>();
    let payload = serde_json::to_string(&coverage).expect("coverage metadata");
    assert!(payload.len() > 2 * 1024);
    point.metadata = Arc::new(vec![TelemetryAttribute::new(
        "fixture.coverage",
        TelemetryValue::String(Arc::from(payload.as_str())),
    )]);
    let partition = store
        .telemetry_router
        .metric(&point.identity.tenant, point.series_fingerprint());
    let first = store
        .append_metric_points(vec![point.clone()], true)
        .expect("ordinary metadata remains usable");
    let query = crate::MetricQuery {
        tenant: Arc::from("tenant-a"),
        limit: 10,
        ..Default::default()
    };
    let observed = store
        .query_metrics(&query)
        .expect("query accepted metadata");
    assert_eq!(observed.len(), 1);
    assert_eq!(observed[0].metadata, point.metadata);
    let before = store
        .fetch_telemetry_batches(partition, LogicalOffset::new(0), 1024 * 1024)
        .expect("original WAL");
    let mut expanded = point.clone();
    expanded.timestamp_unix_nanos += 1;
    expanded.metadata = Arc::new(vec![TelemetryAttribute::new(
        "fixture.coverage",
        TelemetryValue::String(Arc::from(
            "a".repeat(resident.append_work.max_decoded_sidecar_bytes + 1024),
        )),
    )]);
    let event = crate::OtlpMetricEvent::from_durable(expanded).expect("valid expanded source");
    let envelope =
        crate::prepare_metric_envelope(partition, vec![event]).expect("actual expanded envelope");
    assert!(
        envelope.encode().expect("encoded expansion").len() < store.maximum_append_bytes(),
        "fixture must test decompression/materialization rather than encoded size"
    );
    let batch = crate::NativeTelemetryBatch {
        partitions: vec![crate::NativePartitionAppend {
            topic_partition: partition,
            envelope,
            transient_context: None,
        }],
    };
    assert!(
        store
            .append_telemetry_batch(&batch, true)
            .expect_err("expanded native input fails before WAL")
            .is_bad_request()
    );
    let after = store
        .fetch_telemetry_batches(partition, LogicalOffset::new(0), 1024 * 1024)
        .expect("unchanged WAL");
    assert_eq!(before.len(), after.len());
    assert_eq!(
        store
            .query_metrics(&query)
            .expect("unchanged logical records"),
        observed
    );
    point.timestamp_unix_nanos += 2;
    let next = store
        .append_metric_points(vec![point], true)
        .expect("later valid point progresses");
    assert_eq!(
        next.partitions[0].first_offset,
        first.partitions[0].last_offset + 1
    );
    assert_eq!(
        store
            .query_metrics(&query)
            .expect("two accepted records")
            .len(),
        2
    );
    let log_partition = store.telemetry_router.log("tenant-a", Some(trace), &[]);
    let oversized_log = OtlpLogEvent {
        timestamp_unix_nanos: now,
        trace_id: Some(trace),
        message: Arc::from("a".repeat(resident.append_work.max_decoded_sidecar_bytes + 1024)),
        ..Default::default()
    };
    let log_envelope =
        crate::prepare_log_envelope("tenant-a", std::slice::from_ref(&oversized_log))
            .expect("compressed structural input");
    assert!(log_envelope.encode().expect("actual log STEL").len() < store.maximum_append_bytes());
    assert!(
        store
            .append_log_events("tenant-a", vec![oversized_log], true)
            .expect_err("structural expansion fails before WAL")
            .is_bad_request()
    );
    assert!(
        store
            .fetch_telemetry_batches(log_partition, LogicalOffset::new(0), 1024 * 1024)
            .expect("log WAL remains empty")
            .is_empty()
    );
    let accepted_log = store
        .append_log_events(
            "tenant-a",
            vec![OtlpLogEvent {
                timestamp_unix_nanos: now + 1,
                trace_id: Some(trace),
                message: Arc::from("valid after rejected expansion"),
                ..Default::default()
            }],
            true,
        )
        .expect("later log progresses");
    assert_eq!(accepted_log.partitions[0].first_offset, 0);
    drop(store);
    fs::remove_dir_all(directory).expect("cleanup");
}

#[test]
fn bounded_native_queries_scan_many_groups_with_exact_types_cursors_and_restart() {
    let now = unix_nanos_now();
    let trace = TraceId::from_bytes([17; 16]).expect("trace");
    let integer = TelemetryAttribute::new("typed", TelemetryValue::Integer(42));
    let string = TelemetryAttribute::new("typed", TelemetryValue::String(Arc::from("42")));
    let resource = Arc::new(ResourceContext::default());
    let scope = Arc::new(ScopeContext::default());
    for ram in [8 * 1024 * 1024, 64 * 1024 * 1024] {
        let directory = std::env::temp_dir().join(format!(
            "shard-telemetry-query-work-{}-{now}-{ram}",
            std::process::id()
        ));
        let mut bounded =
            EmbeddedTelemetryConfig::bounded_local(&directory, Duration::from_secs(3_600));
        bounded.store.shard_count = 2;
        bounded.store.tenant_partitions = 4;
        bounded = bounded.with_max_ram_bytes(ram);
        bounded.store.append_linger = Duration::ZERO;
        bounded.object_tier.target_group_payload_bytes = 1;
        let work = bounded
            .local_limits
            .native_query_work
            .as_mut()
            .expect("declared work");
        work.max_encoded_block_bytes = 2_048;
        bounded.local_limits.payload_cache.chunk_bytes = 2_048;
        bounded.local_limits.payload_cache.max_read_bytes = 2_048;
        let config = bounded.store;
        let tier = bounded.object_tier;
        let limits = bounded.local_limits;
        let store = DurableTelemetryStore::open_with_object_tier_config_and_local_limits(
            config.clone(),
            tier,
            limits.clone(),
        )
        .expect("real bounded store");
        let mut expected = BTreeMap::<&str, Vec<TelemetryRecordRef>>::new();
        for ordinal in 0..88_u64 {
            let attribute = if ordinal < 72 { &string } else { &integer };
            for tenant in ["tenant-a", "tenant-b"] {
                let events = work_span_events(
                    tenant,
                    trace,
                    ordinal + 1,
                    now - 120_000_000_000 + ordinal,
                    ordinal >= 72,
                );
                let span_refs =
                    acknowledgement_refs(&store.append_trace_events(events, true).expect("span"));
                let point = navigation_metric(
                    tenant,
                    now - 120_000_000_000 + ordinal,
                    trace,
                    attribute,
                    &resource,
                    &scope,
                );
                let metric_refs = acknowledgement_refs(
                    &store
                        .append_metric_points(vec![point], true)
                        .expect("metric"),
                );
                if ordinal >= 72 {
                    expected.entry(tenant).or_default().extend(span_refs);
                    expected.entry(tenant).or_default().extend(metric_refs);
                }
            }
            store
                .flush(Duration::from_secs(30))
                .expect("independent real age/group publication");
        }
        for tenant in ["tenant-a", "tenant-b"] {
            let mut replacement = navigation_metric(
                tenant,
                now - 120_000_000_000 + 75,
                trace,
                &integer,
                &resource,
                &scope,
            );
            replacement.value = MetricValue::Gauge(NumberValue::Integer(9));
            expected
                .entry(tenant)
                .or_default()
                .extend(acknowledgement_refs(
                    &store
                        .append_metric_points(vec![replacement], true)
                        .expect("later exact timestamp version"),
                ));
        }
        // Check resident/cold duplicates before publishing the newer version.
        for tenant in ["tenant-a", "tenant-b"] {
            let points = store
                .query_metrics(&crate::MetricQuery {
                    tenant: Arc::from(tenant),
                    limit: 100,
                    ..crate::MetricQuery::default()
                })
                .expect("resident/cold latest winners");
            assert_eq!(points.len(), 88);
            assert_eq!(
                points
                    .iter()
                    .find(|point| point.timestamp_unix_nanos == now - 120_000_000_000 + 75)
                    .expect("replacement timestamp")
                    .value,
                MetricValue::Gauge(NumberValue::Integer(9))
            );
        }
        store
            .flush(Duration::from_secs(30))
            .expect("newer version publication");
        for records in expected.values_mut() {
            records.sort_unstable();
        }
        let verify = |store: &DurableTelemetryStore| {
            for tenant in ["tenant-a", "tenant-b"] {
                let query = CorrelationQuery::new(tenant)
                    .with_trace_id(trace)
                    .with_attribute(&integer)
                    .with_limit(2);
                let mut page = query.clone();
                let mut actual = Vec::new();
                loop {
                    let records = store
                        .query_correlations(&page)
                        .expect("bounded complete cursor page");
                    let Some(last) = records.last().copied() else {
                        break;
                    };
                    assert!(records.len() <= 2);
                    page = query.clone().after(last);
                    actual.extend(records);
                }
                assert_eq!(actual, expected[tenant]);
                let absent = CorrelationQuery::new("tenant-absent")
                    .with_trace_id(trace)
                    .with_attribute(&integer)
                    .with_limit(1);
                assert!(
                    store
                        .query_correlations(&absent)
                        .expect("foreign tenant")
                        .is_empty()
                );
                assert_eq!(
                    store
                        .query_traces(&crate::TraceQuery {
                            tenant: Arc::from(tenant),
                            limit: 100,
                            ..crate::TraceQuery::default()
                        })
                        .expect("native trace winner scan")
                        .len(),
                    88
                );
                let points = store
                    .query_metrics(&crate::MetricQuery {
                        tenant: Arc::from(tenant),
                        limit: 100,
                        ..crate::MetricQuery::default()
                    })
                    .expect("native metric winner scan");
                assert_eq!(points.len(), 88);
                assert_eq!(
                    points
                        .iter()
                        .find(|point| point.timestamp_unix_nanos == now - 120_000_000_000 + 75)
                        .expect("cold replacement")
                        .value,
                    MetricValue::Gauge(NumberValue::Integer(9))
                );
            }
        };
        verify(&store);
        drop(store);
        let recovered = DurableTelemetryStore::open_with_object_tier_config_and_local_limits(
            config, tier, limits,
        )
        .expect("real bounded recovery");
        let before = recovered
            .service
            .object_tier_cache_stats()
            .expect("cache stats");
        verify(&recovered);
        let after = recovered
            .service
            .object_tier_cache_stats()
            .expect("cache stats");
        assert!(
            after.payload.hits + after.payload.misses > before.payload.hits + before.payload.misses
        );
        assert!(
            after.payload.used_bytes > 2_048,
            "a corpus larger than one-block ceiling remains queryable"
        );
        drop(recovered);
        fs::remove_dir_all(directory).expect("cleanup");
    }
}

pub(super) fn work_span_events(
    tenant: &str,
    trace: TraceId,
    id: u64,
    timestamp: u64,
    integer: bool,
) -> Vec<crate::OtlpSpanEvent> {
    let request = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![Span {
                    trace_id: trace.as_bytes().to_vec(),
                    span_id: id.to_be_bytes().to_vec(),
                    name: "work".into(),
                    start_time_unix_nano: timestamp,
                    end_time_unix_nano: timestamp + 1,
                    attributes: vec![KeyValue {
                        key: "typed".into(),
                        value: Some(AnyValue {
                            value: Some(if integer {
                                any_value::Value::IntValue(42)
                            } else {
                                any_value::Value::StringValue("42".into())
                            }),
                        }),
                        ..KeyValue::default()
                    }],
                    ..Span::default()
                }],
                ..ScopeSpans::default()
            }],
            ..ResourceSpans::default()
        }],
    };
    OtlpTelemetryDecoder
        .decode_traces(tenant, &request.encode_to_vec())
        .expect("trace fixture")
}

#[test]
fn native_query_capacity_rejects_oversized_work_without_returning_partial_success() {
    let now = unix_nanos_now();
    let directory = std::env::temp_dir().join(format!(
        "shard-telemetry-query-reject-{}-{now}",
        std::process::id()
    ));
    let mut bounded =
        EmbeddedTelemetryConfig::bounded_local(&directory, Duration::from_secs(3_600))
            .with_max_ram_bytes(8 * 1024 * 1024);
    bounded.store.append_linger = Duration::ZERO;
    bounded.object_tier.target_group_payload_bytes = 1;
    let config = bounded.store;
    let tier = bounded.object_tier;
    let limits = bounded.local_limits;
    let trace = TraceId::from_bytes([19; 16]).expect("trace");
    let attr = TelemetryAttribute::new("typed", TelemetryValue::Integer(42));
    let resource = Arc::new(ResourceContext::default());
    let scope = Arc::new(ScopeContext::default());
    let store = DurableTelemetryStore::open_with_object_tier_config_and_local_limits(
        config.clone(),
        tier,
        limits.clone(),
    )
    .expect("store");
    let large_description = (0..1_024)
        .map(|index| format!("{index:08x}"))
        .collect::<String>();
    store
        .append_metric_points(
            (0..8)
                .map(|ordinal| {
                    let mut point = navigation_metric(
                        "tenant-a",
                        now - 1_000_000_000 + ordinal,
                        trace,
                        &attr,
                        &resource,
                        &scope,
                    );
                    point.description = Arc::from(format!("{ordinal}:{large_description}"));
                    point
                })
                .collect(),
            true,
        )
        .expect("eight actual large-payload points");
    store
        .flush(Duration::from_secs(30))
        .expect("published native metric groups");
    drop(store);
    for kind in ["encoded", "rows", "sidecars", "winners", "winner_bytes"] {
        let mut restricted = limits.clone();
        let work = restricted
            .native_query_work
            .as_mut()
            .expect("work ceilings");
        match kind {
            "encoded" => {
                work.max_encoded_block_bytes = 1;
                restricted.payload_cache.chunk_bytes = 1;
                restricted.payload_cache.max_read_bytes = 1;
            }
            "rows" => work.max_decoded_records = 1,
            "sidecars" => work.max_decoded_sidecar_bytes = 1,
            "winners" => work.max_winner_records = 1,
            "winner_bytes" => work.max_winner_bytes = 16 * 1_024,
            _ => unreachable!(),
        }
        let store = DurableTelemetryStore::open_with_object_tier_config_and_local_limits(
            config.clone(),
            tier,
            restricted,
        )
        .expect("restricted store");
        let before = store.service.object_tier_cache_stats().expect("cache");
        let error = store
            .query_metrics(&crate::MetricQuery {
                tenant: Arc::from("tenant-a"),
                limit: 1,
                ..crate::MetricQuery::default()
            })
            .expect_err("capacity must fail the query, not return a partial page");
        assert!(
            error.to_string().contains("native query capacity"),
            "{kind}: {error}"
        );
        let after = store.service.object_tier_cache_stats().expect("cache");
        if kind == "encoded" || kind == "rows" {
            assert_eq!(
                before.payload.source_bytes, after.payload.source_bytes,
                "reject before payload read"
            );
            assert_eq!(before.payload.hits, after.payload.hits);
        }
        drop(store);
    }
    let store =
        DurableTelemetryStore::open_with_object_tier_config_and_local_limits(config, tier, limits)
            .expect("original work policy");
    assert_eq!(
        store
            .query_metrics(&crate::MetricQuery {
                tenant: Arc::from("tenant-a"),
                limit: 100,
                ..crate::MetricQuery::default()
            })
            .expect("query errors preserve durable points")
            .len(),
        8
    );
    drop(store);
    fs::remove_dir_all(directory).expect("cleanup");
}

#[test]
fn bounded_native_histogram_value_lane_is_rejected_before_decompression() {
    let now = unix_nanos_now();
    let directory = std::env::temp_dir().join(format!(
        "shard-telemetry-query-histogram-{}-{now}",
        std::process::id()
    ));
    let mut bounded =
        EmbeddedTelemetryConfig::bounded_local(&directory, Duration::from_secs(3_600))
            .with_max_ram_bytes(8 * 1024 * 1024);
    bounded.store.append_linger = Duration::ZERO;
    bounded.object_tier.target_group_payload_bytes = 1;
    let config = bounded.store;
    let tier = bounded.object_tier;
    let limits = bounded.local_limits;
    let trace = TraceId::from_bytes([23; 16]).expect("trace");
    let mut point = navigation_metric(
        "tenant-a",
        now,
        trace,
        &TelemetryAttribute::new("typed", TelemetryValue::Integer(42)),
        &Arc::new(ResourceContext::default()),
        &Arc::new(ScopeContext::default()),
    );
    point.identity = Arc::new(MetricIdentity {
        kind: MetricKind::ExplicitHistogram { temporality: 2 },
        ..point.identity.as_ref().clone()
    });
    point.value = MetricValue::ExplicitHistogram(crate::ExplicitHistogramValue {
        count: crate::HistogramCount::Integer(1_025),
        sum_bits: None,
        bucket_counts: Arc::new(vec![crate::HistogramCount::Integer(1); 1_025]),
        explicit_bounds_bits: Arc::new((0..1_024).map(|value| (value as f64).to_bits()).collect()),
        min_bits: None,
        max_bits: None,
        reset_hint: 0,
    });
    let series = point.series_fingerprint();
    let query = crate::MetricQuery {
        tenant: Arc::from("tenant-a"),
        series: Some(series),
        limit: 1,
        ..crate::MetricQuery::default()
    };
    let store = DurableTelemetryStore::open_with_object_tier_config_and_local_limits(
        config.clone(),
        tier,
        limits.clone(),
    )
    .expect("store");
    store
        .append_metric_points(vec![point.clone()], true)
        .expect("real histogram");
    store
        .flush(Duration::from_secs(30))
        .expect("histogram publication");
    drop(store);
    let mut restricted = limits.clone();
    restricted
        .native_query_work
        .as_mut()
        .expect("work")
        .max_decoded_sidecar_bytes = 512;
    let store = DurableTelemetryStore::open_with_object_tier_config_and_local_limits(
        config.clone(),
        tier,
        restricted,
    )
    .expect("bounded reader");
    let error = store
        .query_metrics(&query)
        .expect_err("one row cannot hide an oversized variable value lane");
    assert!(
        error.to_string().contains("decoded metric value bytes"),
        "{error}"
    );
    drop(store);
    let store =
        DurableTelemetryStore::open_with_object_tier_config_and_local_limits(config, tier, limits)
            .expect("original reader");
    let actual = store
        .query_metrics(&query)
        .expect("original policy preserves histogram");
    assert_eq!(actual.len(), 1);
    assert_eq!(actual[0].value, point.value);
    drop(store);
    fs::remove_dir_all(directory).expect("cleanup");
}

#[test]
fn disabled_navigation_preserves_typed_correlations_through_retention_and_cold_restart() {
    let now = unix_nanos_now();
    let trace = TraceId::from_bytes([1; 16]).expect("trace ID");
    let integer = TelemetryAttribute::new("typed", TelemetryValue::Integer(42));
    let string = TelemetryAttribute::new("typed", TelemetryValue::String(Arc::from("42")));
    let scope_attribute =
        TelemetryAttribute::new("scope.tag", TelemetryValue::String(Arc::from("scoped")));
    let resource = Arc::new(ResourceContext {
        attributes: Arc::new(vec![TelemetryAttribute::new(
            "application",
            TelemetryValue::String(Arc::from("shared")),
        )]),
        ..ResourceContext::default()
    });
    let scope = Arc::new(ScopeContext {
        name: Arc::from("qualification"),
        version: Arc::from("1"),
        attributes: Arc::new(vec![scope_attribute.clone()]),
        ..ScopeContext::default()
    });
    for ram in [8 * 1024 * 1024, 64 * 1024 * 1024] {
        let directory = std::env::temp_dir().join(format!(
            "shard-telemetry-disabled-navigation-{}-{now}-{ram}",
            std::process::id(),
        ));
        let mut bounded =
            EmbeddedTelemetryConfig::bounded_local(directory.clone(), Duration::from_secs(3_600))
                .with_max_ram_bytes(ram);
        bounded.store.append_linger = Duration::ZERO;
        bounded.object_tier.target_group_payload_bytes = 1;
        assert_eq!(
            bounded.local_limits.correlations,
            CorrelationConfig::disabled()
        );
        let config = bounded.store;
        let tier = bounded.object_tier;
        let limits = bounded.local_limits;
        let store = DurableTelemetryStore::open_with_object_tier_config_and_local_limits(
            config.clone(),
            tier,
            limits.clone(),
        )
        .expect("store");
        assert_eq!(store.telemetry_partition_count(), 1);
        for tenant in ["tenant-a", "tenant-b"] {
            store
                .append_log_events(
                    tenant,
                    vec![navigation_log(
                        now - 7_200_000_000_000,
                        trace,
                        &integer,
                        &resource,
                        &scope,
                    )],
                    true,
                )
                .expect("expired log");
            append_navigation_spans(&store, tenant, trace, now, true);
            store
                .append_metric_point(
                    navigation_metric(
                        tenant,
                        now - 7_200_000_000_000,
                        trace,
                        &integer,
                        &resource,
                        &scope,
                    ),
                    true,
                )
                .expect("expired metric");
        }
        // Expired records own separate published groups and cannot consume a
        // result limit or prevent later physical retention of their objects.
        store.flush(Duration::from_secs(30)).expect("expired flush");
        let mut expected = BTreeMap::<&str, Vec<TelemetryRecordRef>>::new();
        let mut string_refs = BTreeMap::<&str, Vec<TelemetryRecordRef>>::new();
        for tenant in ["tenant-a", "tenant-b"] {
            let distractors = (0..70)
                .map(|_| navigation_log(now - 10_000_000_000, trace, &string, &resource, &scope))
                .collect();
            let ack = store
                .append_log_events(tenant, distractors, true)
                .expect("string logs");
            string_refs.insert(tenant, acknowledgement_refs(&ack));
            let ack = store
                .append_log_events(
                    tenant,
                    vec![
                        navigation_log(now - 10_000_000_000, trace, &integer, &resource, &scope,);
                        2
                    ],
                    true,
                )
                .expect("integer logs");
            let mut retained = acknowledgement_refs(&ack);
            retained.extend(append_navigation_spans(&store, tenant, trace, now, false));
            let ack = store
                .append_metric_point(
                    navigation_metric(
                        tenant,
                        now - 10_000_000_000,
                        trace,
                        &integer,
                        &resource,
                        &scope,
                    ),
                    true,
                )
                .expect("retained metric");
            retained.extend(acknowledgement_refs(&ack));
            retained.sort_unstable();
            expected.insert(tenant, retained);
        }
        let queries = [
            CorrelationQuery::new("tenant-a").with_attribute(&integer),
            CorrelationQuery::new("tenant-a")
                .with_trace_id(trace)
                .with_attribute(&integer),
            CorrelationQuery::new("tenant-a")
                .with_resource_id(resource.id())
                .with_attribute(&integer),
            CorrelationQuery::new("tenant-a")
                .with_scope_id(scope.id())
                .with_attribute(&integer),
            CorrelationQuery::new("tenant-a")
                .with_trace_id(trace)
                .with_label("application", "shared")
                .with_attribute(&integer),
            CorrelationQuery::new("tenant-a")
                .with_attribute(&scope_attribute)
                .with_attribute(&integer),
        ];
        assert_navigation_results(&store, &queries, &expected, &string, &string_refs, now);
        store
            .flush(Duration::from_secs(30))
            .expect("retained flush");
        assert_navigation_results(&store, &queries, &expected, &string, &string_refs, now);
        drop(store);
        let recovered = DurableTelemetryStore::open_with_object_tier_config_and_local_limits(
            config.clone(),
            tier,
            limits.clone(),
        )
        .expect("cold restart");
        assert_eq!(
            recovered
                .service
                .retained_payload_bytes()
                .expect("resident payload"),
            0
        );
        let before = recovered
            .service
            .object_tier_cache_stats()
            .expect("cold cache");
        assert_navigation_results(&recovered, &queries, &expected, &string, &string_refs, now);
        let after = recovered
            .service
            .object_tier_cache_stats()
            .expect("queried cold cache");
        assert!(
            after.payload.hits + after.payload.misses > before.payload.hits + before.payload.misses
        );
        let report = recovered.compact_retention().expect("retention");
        assert!(report.retired_object_groups > 0);
        assert_navigation_results(&recovered, &queries, &expected, &string, &string_refs, now);
        drop(recovered);
        let maintained = DurableTelemetryStore::open_with_object_tier_config_and_local_limits(
            config, tier, limits,
        )
        .expect("restart after retention");
        assert_navigation_results(&maintained, &queries, &expected, &string, &string_refs, now);
        drop(maintained);
        fs::remove_dir_all(directory).expect("remove fixture");
    }
}

fn navigation_log(
    timestamp: u64,
    trace: TraceId,
    attribute: &TelemetryAttribute,
    resource: &Arc<ResourceContext>,
    scope: &Arc<ScopeContext>,
) -> OtlpLogEvent {
    OtlpLogEvent {
        timestamp_unix_nanos: timestamp,
        message: Arc::from("shared typed correlation"),
        attributes: Arc::new(vec![attribute.clone()]),
        resource: Arc::clone(resource),
        scope: Arc::clone(scope),
        trace_id: Some(trace),
        fields: Arc::new(vec![MetadataField::new(
            "resource.loki.label.application",
            "shared",
        )]),
        ..OtlpLogEvent::default()
    }
}

fn append_navigation_spans(
    store: &DurableTelemetryStore,
    tenant: &str,
    trace: TraceId,
    now: u64,
    expired: bool,
) -> Vec<TelemetryRecordRef> {
    let integer = KeyValue {
        key: "typed".to_owned(),
        value: Some(AnyValue {
            value: Some(any_value::Value::IntValue(42)),
        }),
        ..KeyValue::default()
    };
    let spans = if expired {
        vec![Span {
            trace_id: trace.as_bytes().to_vec(),
            span_id: vec![1; 8],
            name: "expired".to_owned(),
            start_time_unix_nano: now - 7_200_000_000_000,
            end_time_unix_nano: now - 7_199_000_000_000,
            attributes: vec![integer],
            ..Span::default()
        }]
    } else {
        vec![
            Span {
                trace_id: trace.as_bytes().to_vec(),
                span_id: vec![2; 8],
                name: "crossing".to_owned(),
                start_time_unix_nano: now - 5_400_000_000_000,
                end_time_unix_nano: now - 10_000_000_000,
                attributes: vec![integer.clone()],
                ..Span::default()
            },
            Span {
                trace_id: vec![9; 16],
                span_id: vec![3; 8],
                name: "linked".to_owned(),
                start_time_unix_nano: now - 10_000_000_000,
                end_time_unix_nano: now - 9_000_000_000,
                links: vec![Link {
                    trace_id: trace.as_bytes().to_vec(),
                    span_id: vec![2; 8],
                    attributes: vec![integer],
                    ..Link::default()
                }],
                ..Span::default()
            },
        ]
    };
    let request = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![KeyValue {
                    key: "application".to_owned(),
                    value: Some(AnyValue {
                        value: Some(any_value::Value::StringValue("shared".to_owned())),
                    }),
                    ..KeyValue::default()
                }],
                ..Resource::default()
            }),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope {
                    name: "qualification".to_owned(),
                    version: "1".to_owned(),
                    attributes: vec![KeyValue {
                        key: "scope.tag".to_owned(),
                        value: Some(AnyValue {
                            value: Some(any_value::Value::StringValue("scoped".to_owned())),
                        }),
                        ..KeyValue::default()
                    }],
                    ..InstrumentationScope::default()
                }),
                spans,
                ..ScopeSpans::default()
            }],
            ..ResourceSpans::default()
        }],
    };
    let events = OtlpTelemetryDecoder
        .decode_traces(tenant, &request.encode_to_vec())
        .expect("decode spans");
    acknowledgement_refs(
        &store
            .append_trace_events(events, true)
            .expect("append spans"),
    )
}

pub(super) fn navigation_metric(
    tenant: &str,
    timestamp: u64,
    trace: TraceId,
    attribute: &TelemetryAttribute,
    resource: &Arc<ResourceContext>,
    scope: &Arc<ScopeContext>,
) -> DurableMetricPoint {
    DurableMetricPoint {
        stream_shard_id: ShardId::new(0),
        record_ref: TelemetryRecordRef::for_signal(
            TelemetrySignal::Metrics,
            TopicPartition::new(crate::METRICS_TOPIC_ID, LogicalPartitionId::new(0)),
            LogicalOffset::new(0),
        ),
        identity: Arc::new(MetricIdentity {
            tenant: Arc::from(tenant),
            resource: Arc::clone(resource),
            scope: Arc::clone(scope),
            name: Arc::from("navigation"),
            unit: Arc::from("1"),
            kind: MetricKind::Gauge,
            point_attributes: Arc::new(Vec::new()),
        }),
        description: Arc::from(""),
        metadata: Arc::new(Vec::new()),
        start_time_unix_nanos: 0,
        timestamp_unix_nanos: timestamp,
        flags: 0,
        value: MetricValue::Gauge(NumberValue::Integer(1)),
        exemplars: Arc::new(vec![MetricExemplar {
            filtered_attributes: Arc::new(vec![attribute.clone()]),
            timestamp_unix_nanos: timestamp,
            value: NumberValue::Integer(1),
            span_id: None,
            trace_id: Some(trace),
        }]),
    }
}

fn acknowledgement_refs(ack: &crate::NativeTelemetryAppendAck) -> Vec<TelemetryRecordRef> {
    ack.partitions
        .iter()
        .flat_map(|partition| {
            (partition.first_offset..=partition.last_offset).map(|offset| {
                TelemetryRecordRef::for_signal(
                    [
                        TelemetrySignal::Logs,
                        TelemetrySignal::Traces,
                        TelemetrySignal::Metrics,
                    ]
                    .into_iter()
                    .find(|signal| signal.topic_id() == partition.topic_partition.topic_id)
                    .expect("signal"),
                    partition.topic_partition,
                    LogicalOffset::new(offset),
                )
            })
        })
        .collect()
}

fn assert_navigation_results(
    store: &DurableTelemetryStore,
    queries: &[CorrelationQuery],
    expected: &BTreeMap<&str, Vec<TelemetryRecordRef>>,
    string: &TelemetryAttribute,
    string_refs: &BTreeMap<&str, Vec<TelemetryRecordRef>>,
    now: u64,
) {
    for tenant in ["tenant-a", "tenant-b"] {
        let mut all = expected[tenant].clone();
        all.extend_from_slice(&string_refs[tenant]);
        all.sort_unstable();
        for original in queries.iter().skip(1) {
            let mut query = CorrelationQuery {
                tenant: Arc::from(tenant),
                ..original.clone()
            };
            // Remove only the integer constraint; trace, context and label
            // lookups must preserve the complete mixed-type result as well.
            query.attributes = Arc::new(
                query
                    .attributes
                    .iter()
                    .copied()
                    .filter(|fingerprint| *fingerprint != queries[0].attributes[0])
                    .collect(),
            );
            assert_eq!(
                store
                    .query_correlations(&query)
                    .expect("complete navigation"),
                all
            );
            let first = query.with_limit(2);
            assert_eq!(
                store
                    .query_correlations(&first)
                    .expect("label or context first page"),
                all[..2]
            );
            assert_eq!(
                store
                    .query_correlations(&first.after(all[1]))
                    .expect("label or context second page"),
                all[2..4]
            );
        }
        for original in queries {
            let query = CorrelationQuery {
                tenant: Arc::from(tenant),
                ..original.clone()
            };
            let records = &expected[tenant];
            assert_eq!(
                store
                    .query_correlations(&query)
                    .expect("exact typed result"),
                *records
            );
            let mut page = query.clone().with_limit(1);
            for record in records {
                assert_eq!(
                    store.query_correlations(&page).expect("cursor page"),
                    vec![*record]
                );
                page = page.after(*record);
            }
            assert!(
                store
                    .query_correlations(&page)
                    .expect("cursor end")
                    .is_empty()
            );
            for signal in [
                TelemetrySignal::Logs,
                TelemetrySignal::Traces,
                TelemetrySignal::Metrics,
            ] {
                let selected = records
                    .iter()
                    .copied()
                    .filter(|record| record.signal == signal)
                    .collect::<Vec<_>>();
                assert_eq!(
                    store
                        .query_correlations(&query.clone().for_signal(signal))
                        .expect("signal restriction"),
                    selected
                );
            }
            let mut historical = query.clone().for_signal(TelemetrySignal::Traces);
            historical.end_time_unix_nanos = Some(now - 4_800_000_000_000);
            assert_eq!(
                store
                    .query_correlations(&historical)
                    .expect("retained crossing span"),
                vec![
                    *records
                        .iter()
                        .find(|record| record.signal == TelemetrySignal::Traces)
                        .expect("crossing ref")
                ]
            );
            for absent in ["tenant-absent", ""] {
                assert!(
                    store
                        .query_correlations(&CorrelationQuery {
                            tenant: Arc::from(absent),
                            ..query.clone()
                        })
                        .expect("foreign tenant")
                        .is_empty()
                );
            }
        }
        assert_eq!(
            store
                .query_correlations(
                    &CorrelationQuery::new(tenant)
                        .with_attribute(string)
                        .for_signal(TelemetrySignal::Logs)
                )
                .expect("string identity"),
            string_refs[tenant]
        );
    }
}

#[test]
fn field_only_log_correlations_preserve_inclusive_time_bounds_through_cold_restart() {
    let now = unix_nanos_now();
    let timestamp = now - 10_000_000_000;
    let directory = std::env::temp_dir().join(format!(
        "shard-telemetry-field-boundary-{}-{now}",
        std::process::id(),
    ));
    let mut bounded =
        EmbeddedTelemetryConfig::bounded_local(directory.clone(), Duration::from_secs(3_600))
            .with_max_ram_bytes(8 * 1024 * 1024);
    bounded.store.append_linger = Duration::ZERO;
    bounded.object_tier.target_group_payload_bytes = 1;
    let config = bounded.store;
    let tier = bounded.object_tier;
    let limits = bounded.local_limits;
    let store = DurableTelemetryStore::open_with_object_tier_config_and_local_limits(
        config.clone(),
        tier,
        limits.clone(),
    )
    .expect("store");
    let events = [timestamp, timestamp + 1]
        .into_iter()
        .map(|timestamp_unix_nanos| OtlpLogEvent {
            timestamp_unix_nanos,
            message: Arc::from("field-only boundary"),
            fields: Arc::new(vec![MetadataField::new("legacy.label", "value")]),
            ..OtlpLogEvent::default()
        })
        .collect();
    let ack = store
        .append_log_events("tenant-a", events, true)
        .expect("field-only logs");
    let records = acknowledgement_refs(&ack);
    assert_eq!(records.len(), 2);
    let mut boundary = CorrelationQuery::new("tenant-a")
        .with_label("legacy.label", "value")
        .for_signal(TelemetrySignal::Logs);
    boundary.start_time_unix_nanos = Some(timestamp);
    boundary.end_time_unix_nanos = Some(timestamp);
    let verify = |store: &DurableTelemetryStore| {
        assert_eq!(
            store
                .query_correlations(&boundary)
                .expect("inclusive boundary"),
            vec![records[0]]
        );
        assert!(
            store
                .query_correlations(&boundary.clone().after(records[0]))
                .expect("boundary cursor end")
                .is_empty()
        );
        let mut maximum = boundary.clone();
        maximum.end_time_unix_nanos = Some(u64::MAX);
        assert_eq!(
            store
                .query_correlations(&maximum)
                .expect("maximum upper bound"),
            records
        );
    };
    verify(&store);
    store
        .flush(Duration::from_secs(30))
        .expect("publication flush");
    verify(&store);
    drop(store);
    let recovered =
        DurableTelemetryStore::open_with_object_tier_config_and_local_limits(config, tier, limits)
            .expect("cold restart");
    assert_eq!(
        recovered
            .service
            .retained_payload_bytes()
            .expect("resident payload"),
        0
    );
    verify(&recovered);
    drop(recovered);
    fs::remove_dir_all(directory).expect("remove fixture");
}

#[test]
fn oversized_envelopes_and_calls_are_bad_requests_before_any_partition_mutates() {
    let nonce = unix_nanos_now();
    let valid = OtlpLogEvent {
        timestamp_unix_nanos: nonce,
        message: Arc::from("valid"),
        ..OtlpLogEvent::default()
    };
    let large = OtlpLogEvent {
        message: Arc::from(
            (0..16_384)
                .map(|index| format!("{index:08x}"))
                .collect::<String>(),
        ),
        ..valid.clone()
    };
    let small = crate::prepare_log_envelope("tenant-a", std::slice::from_ref(&valid))
        .expect("small envelope");
    let big = crate::prepare_log_envelope("tenant-a", std::slice::from_ref(&large))
        .expect("large envelope");
    let small_bytes = small.encode().expect("small wire").len();
    let big_bytes = big.encode().expect("large wire").len();
    assert!(big_bytes > small_bytes * 2);
    let partitions = [0, 1].map(|partition| {
        TopicPartition::new(crate::LOGS_TOPIC_ID, LogicalPartitionId::new(partition))
    });
    for engine_limit in [true, false] {
        let directory = std::env::temp_dir().join(format!(
            "shard-telemetry-append-cap-{}-{nonce}-{engine_limit}",
            std::process::id(),
        ));
        let mut bounded = EmbeddedTelemetryConfig::new(DurableTelemetryConfig {
            data_directory: directory.clone(),
            object_store_directory: None,
            s3_object_store: None,
            recovery_journal: false,
            retention: None,
            shard_count: 1,
            tenant_partitions: 2,
            append_linger: Duration::ZERO,
            stripe: StripeConfig::default(),
            indexed_ack_timeout: Duration::from_secs(30),
        });
        bounded.local_limits.max_batch_bytes = if engine_limit { small_bytes } else { big_bytes };
        if !engine_limit {
            bounded.local_limits.signals.max_otlp_request_bytes = small_bytes * 2 - 1;
        }
        let store =
            DurableTelemetryStore::open_with_local_limits(bounded.store, bounded.local_limits)
                .expect("store");
        assert_eq!(
            store.maximum_append_bytes(),
            if engine_limit {
                small_bytes
            } else {
                small_bytes * 2 - 1
            }
        );
        let batch = crate::NativeTelemetryBatch {
            partitions: vec![
                crate::NativePartitionAppend {
                    topic_partition: partitions[0],
                    envelope: small.clone(),
                    transient_context: None,
                },
                crate::NativePartitionAppend {
                    topic_partition: partitions[1],
                    envelope: if engine_limit {
                        big.clone()
                    } else {
                        small.clone()
                    },
                    transient_context: None,
                },
            ],
        };
        assert!(
            store
                .append_telemetry_batch(&batch, true)
                .expect_err("oversized grouped call")
                .is_bad_request()
        );
        assert!(
            store
                .append_log_events("tenant-a", vec![large.clone()], true)
                .expect_err("oversized direct log")
                .is_bad_request()
        );
        for partition in partitions {
            assert!(
                store
                    .fetch_telemetry_batches(partition, LogicalOffset::new(0), 1024 * 1024)
                    .expect("unmutated WAL")
                    .is_empty()
            );
        }
        let rejected_retry = crate::NativeTelemetryBatch {
            partitions: vec![crate::NativePartitionAppend {
                topic_partition: partitions[0],
                envelope: big.clone(),
                transient_context: None,
            }],
        };
        assert!(
            store
                .append_telemetry_batch_with_retry_id(&rejected_retry, true, 7)
                .expect_err("oversized retry")
                .is_bad_request()
        );
        let accepted = crate::NativeTelemetryBatch {
            partitions: vec![crate::NativePartitionAppend {
                topic_partition: partitions[0],
                envelope: small.clone(),
                transient_context: None,
            }],
        };
        let ack = store
            .append_telemetry_batch_with_retry_id(&accepted, true, 7)
            .expect("valid reuse of unreserved retry ID");
        assert_eq!(ack.partitions[0].first_offset, 0);
        assert_eq!(ack.partitions[0].last_offset, 0);
        let ack = store
            .append_log_events("tenant-a", vec![valid.clone()], true)
            .expect("valid direct append");
        assert_eq!(acknowledgement_refs(&ack).len(), 1);
        drop(store);
        fs::remove_dir_all(directory).expect("remove fixture");
    }
}
