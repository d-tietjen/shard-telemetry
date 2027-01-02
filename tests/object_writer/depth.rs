//! Admission must reject a value the ordinary reader cannot reconstruct.
use super::*;
use shard_telemetry::{AnalyticsColumn, AnalyticsScanRequest, MetricExemplar, TelemetryEntityRef};

fn fields(value: TelemetryValue) -> Arc<Vec<TelemetryAttribute>> {
    Arc::new(vec![TelemetryAttribute::new("v", value)])
}

fn maps(n: usize) -> TelemetryValue {
    (0..n).fold(TelemetryValue::Boolean(true), |v, _| {
        TelemetryValue::Map(fields(v))
    })
}

fn arrays(n: usize) -> TelemetryValue {
    (0..n).fold(TelemetryValue::Boolean(true), |v, _| {
        TelemetryValue::Array(Arc::new(vec![v]))
    })
}

// The caller owns this deliberately invalid chain throughout admission.
// Unwrap one layer at a time and prove there are no retained handles.
// Ordinary drop of this many nested values could exhaust the test stack.
const DEEP: usize = 65_536;

fn release_arrays(mut value: TelemetryValue) {
    let mut n = 0;
    while let TelemetryValue::Array(items) = value {
        value = Arc::into_inner(items)
            .expect("producer is sole owner")
            .pop()
            .expect("single child");
        n += 1;
    }
    assert_eq!(value, TelemetryValue::Boolean(true));
    assert_eq!(n, DEEP);
}

fn release_fields(fields: Arc<Vec<TelemetryAttribute>>) {
    let field = Arc::into_inner(fields)
        .expect("producer fields")
        .pop()
        .expect("one field");
    release_arrays(field.value.expect("array"));
}

#[test]
fn invalid_native_span_stays_with_producer() {
    let mut span = typed_span(1);
    span.attributes = fields(arrays(DEEP));
    let result = OtlpSpanEvent::from_durable(&span);
    release_fields(span.attributes);
    assert!(result.is_err());
}

// Exactly the supported depth but 2^64 logical leaves in only 64 vectors.
fn shared_tree() -> TelemetryValue {
    (0..64).fold(TelemetryValue::Boolean(true), |v, _| {
        TelemetryValue::Array(Arc::new(vec![v.clone(), v]))
    })
}

#[test]
fn native_span_checks_shared_expansion_before_key_validation() {
    let mut span = typed_span(1);
    span.attributes = fields(shared_tree());
    assert!(matches!(
        OtlpSpanEvent::from_durable(&span),
        Err(shard_telemetry::TelemetryError::RecordTooLarge)
    ));
}

fn exemplar(now: u64, value: TelemetryValue) -> Arc<Vec<MetricExemplar>> {
    Arc::new(vec![MetricExemplar {
        timestamp_unix_nanos: now,
        filtered_attributes: fields(value),
        value: NumberValue::Integer(3),
        trace_id: None,
        span_id: None,
    }])
}

#[cfg(feature = "fast-telemetry")]
#[test]
fn snapshot_checks_resource_nesting_before_collecting_points() {
    use fast_telemetry::{Runtime, RuntimeConfig};
    use shard_telemetry::{FastTelemetryConfig, FastTelemetryObjectSource};

    let source = |n| {
        FastTelemetryObjectSource::new(
            Runtime::new(RuntimeConfig::default()),
            &FastTelemetryConfig::new("demo", "worker")
                .with_resource_attribute(TelemetryAttribute::new("v", maps(n))),
        )
    };
    assert!(source(64).is_ok());
    assert!(source(65).is_err());
    let oversized = FastTelemetryConfig::new("demo", "worker")
        .with_resource_attribute(TelemetryAttribute::new("shared", shared_tree()));
    assert!(
        FastTelemetryObjectSource::new(Runtime::new(RuntimeConfig::default()), &oversized).is_err()
    );
    let mut config = FastTelemetryConfig::new("demo", "worker");
    config.resource_attributes = fields(arrays(DEEP));
    let result = FastTelemetryObjectSource::new(Runtime::new(RuntimeConfig::default()), &config);
    release_fields(config.resource_attributes);
    assert!(result.is_err());
}

fn reject_logs(writer: &ObjectWriter, now: u64) -> Result<()> {
    let log = || OtlpLogEvent {
        timestamp_unix_nanos: now,
        message: "prefix".into(),
        ..Default::default()
    };
    let mut record = log();
    record.attributes = fields(maps(65));
    let mut resource = log();
    Arc::make_mut(&mut resource.resource).attributes = fields(arrays(65));
    let mut scope = log();
    Arc::make_mut(&mut scope.scope).attributes = fields(maps(65));

    // Both long chains fit a slot but hit rmp-serde's depth limit once
    // the surrounding log sequences are included.
    let bodies = [maps(65), arrays(65), maps(511), arrays(1022)].map(|body| OtlpLogEvent {
        body: Some(body),
        ..log()
    });
    for bad in bodies.into_iter().chain([record, resource, scope]) {
        let mut batch = writer.batch("demo")?;
        batch.push_log(&log())?;
        let err = batch.push_log(&bad).expect_err("value too deep");
        assert!(err.is_bad_request());
        assert!(batch.submit().is_err());
    }
    assert_eq!(writer.admission_stats().priority_nesting, 14);
    assert_eq!(writer.stats().refused, 14);
    Ok(())
}

fn reject_metrics(writer: &ObjectWriter, now: u64) -> Result<()> {
    let mut point = gauge(now, "nested", 1);
    Arc::make_mut(&mut point.identity).point_attributes = fields(maps(65));
    let mut resource = gauge(now, "nested", 1);
    Arc::make_mut(&mut Arc::make_mut(&mut resource.identity).resource).attributes =
        fields(maps(511));
    let mut scope = gauge(now, "nested", 1);
    Arc::make_mut(&mut Arc::make_mut(&mut scope.identity).scope).attributes = fields(arrays(65));
    let mut metadata = gauge(now, "nested", 1);
    metadata.metadata = fields(arrays(65));
    let mut sample = gauge(now, "nested", 1);
    sample.exemplars = exemplar(now, maps(65));
    for bad in [point, resource, scope, metadata, sample] {
        let mut batch = writer.best_effort_batch("demo")?;
        batch.push_metric(&gauge(now, "prefix", 9))?;
        let err = batch.push_metric(&bad).expect_err("value too deep");
        assert!(err.is_bad_request());
        assert!(batch.submit().is_err());
    }
    assert_eq!(writer.admission_stats().best_effort_nesting, 10);
    assert_eq!(writer.stats().refused, 24);
    Ok(())
}

fn rejected_values_stay_with_producer(writer: &ObjectWriter, now: u64) -> Result<()> {
    let mut logs = writer.batch("demo")?;
    let log = OtlpLogEvent {
        body: Some(arrays(DEEP)),
        ..Default::default()
    };
    let Some(TelemetryValue::Array(root)) = &log.body else {
        unreachable!()
    };
    let weak = Arc::downgrade(root);
    let result = logs.push_log(&log);
    let retained = weak.strong_count();
    release_arrays(log.body.expect("owned body"));
    assert_eq!(retained, 1);
    assert!(weak.upgrade().is_none());
    assert!(result.expect_err("log depth").is_bad_request());
    assert!(logs.submit().is_err());

    let mut metrics = writer.best_effort_batch("demo")?;
    let mut point = gauge(now, "too-deep", 1);
    point.metadata = fields(arrays(DEEP));
    let result = metrics.push_metric(&point);
    release_fields(point.metadata);
    assert!(result.expect_err("metric depth").is_bad_request());
    assert!(metrics.submit().is_err());
    assert_eq!(writer.admission_stats().priority_nesting, 15);
    assert_eq!(writer.admission_stats().best_effort_nesting, 11);
    assert_eq!(writer.stats().refused, 26);
    Ok(())
}

fn reject_expansion(writer: &ObjectWriter, now: u64) -> Result<()> {
    let mut logs = writer.batch("demo")?;
    let log = OtlpLogEvent {
        body: Some(shared_tree()),
        ..Default::default()
    };
    logs.push_log(&OtlpLogEvent::default())?;
    assert!(
        logs.push_log(&log)
            .expect_err("expanded log")
            .is_bad_request()
    );
    assert!(logs.submit().is_err());

    let mut metrics = writer.best_effort_batch("demo")?;
    let mut point = gauge(now, "expanded", 1);
    Arc::make_mut(&mut point.identity).point_attributes = fields(shared_tree());
    assert!(
        metrics
            .push_metric(&point)
            .expect_err("expanded sort key")
            .is_bad_request()
    );
    assert!(metrics.submit().is_err());

    let pressure = writer.admission_stats();
    assert_eq!(pressure.priority_slot_bytes, 2);
    assert_eq!(pressure.best_effort_slot_bytes, 1);
    assert_eq!(pressure.best_effort_projection, 0);
    assert_eq!(pressure.priority_nesting, 15);
    assert_eq!(pressure.best_effort_nesting, 11);
    assert_eq!(writer.stats().refused, 29);
    Ok(())
}

fn resource_with_keys(descriptive: bool, count: usize, width: usize) -> Arc<ResourceContext> {
    let key: Arc<str> = "v".repeat(width).into();
    let keys = Arc::new(vec![key; count]);
    let mut entity = TelemetryEntityRef {
        schema_url: "schema".into(),
        entity_type: "device".into(),
        id_keys: Arc::default(),
        description_keys: Arc::default(),
    };
    if descriptive {
        entity.description_keys = keys;
    } else {
        entity.id_keys = keys;
    }
    Arc::new(ResourceContext {
        entity_refs: Arc::new(vec![entity; count]),
        ..Default::default()
    })
}

fn reject_entity_keys(writer: &ObjectWriter, now: u64) -> Result<()> {
    // Keep the only projection allowance busy. Even a regression in the
    // preflight cannot actually hash a terabyte here. Slot refusal must
    // precede the competing reservation and its retryable error.
    let mut held = writer.batch("demo")?;
    held.push_metric(&gauge(now, "held", 0))?;
    let before = writer.admission_stats();
    for descriptive in [false, true] {
        // The second case exceeds the allowance only after adding several
        // occurrences. All keys and lists are individually small enough.
        for (count, width) in [(1024, 1 << 20), (16, 1024)] {
            let resource = resource_with_keys(descriptive, count, width);
            let weak = Arc::downgrade(&resource.entity_refs);
            let mut metric = gauge(now, "entity", 1);
            Arc::make_mut(&mut metric.identity).resource = Arc::clone(&resource);
            let mut batch = writer.batch("demo")?;
            batch.push_log(&OtlpLogEvent::default())?;
            let error = batch.push_metric(&metric).expect_err("expanded resource");
            assert!(error.is_bad_request());
            assert!(batch.submit().is_err());
            let log = OtlpLogEvent {
                resource: Arc::clone(&resource),
                ..Default::default()
            };
            let mut batch = writer.best_effort_batch("demo")?;
            assert!(
                batch
                    .push_log(&log)
                    .expect_err("expanded log resource")
                    .is_bad_request()
            );
            assert!(batch.submit().is_err());
            if count == 1024 {
                let mut span = typed_span(now);
                span.resource = Arc::clone(&resource);
                assert!(matches!(
                    OtlpSpanEvent::from_durable(&span),
                    Err(shard_telemetry::TelemetryError::RecordTooLarge)
                ));
            }
            assert_eq!(weak.strong_count(), 1);
            drop((metric, log, resource));
            assert!(weak.upgrade().is_none());
        }
    }
    // An empty list can retain oversized capacity without exposing any
    // logical entries to the initial expansion check.
    let mut point = gauge(now, "retained", 1);
    let capacity = writer.plan().slab_bytes / size_of::<TelemetryAttribute>() + 1;
    point.metadata = Arc::new(Vec::with_capacity(capacity));
    let mut batch = writer.batch("demo")?;
    assert!(
        batch
            .push_metric(&point)
            .expect_err("retained metadata")
            .is_bad_request()
    );
    assert!(batch.submit().is_err());
    let mut expected = before;
    expected.priority_slot_bytes += 9;
    expected.best_effort_slot_bytes += 4;
    assert_eq!(writer.admission_stats(), expected);
    assert_eq!(writer.stats().refused, 42);
    Ok(())
}

#[cfg(feature = "fast-telemetry")]
fn snapshot_expansion(now: u64) -> Result<()> {
    use fast_telemetry::{
        ExportMetrics, MetricKind as FastKind, MetricLabels, MetricMeta, MetricScope,
        MetricVisitor, Runtime, RuntimeConfig,
    };
    use shard_telemetry::{FastTelemetryConfig, FastTelemetryObjectSource};
    struct Samples;
    impl ExportMetrics for Samples {
        fn visit_metrics<V: MetricVisitor + ?Sized>(&self, visitor: &mut V) {
            for name in ["one", "two", "filtered"] {
                visitor.gauge_i64(
                    MetricMeta {
                        name,
                        help: "",
                        kind: FastKind::Gauge,
                        unit: None,
                    },
                    MetricLabels::none(),
                    1,
                );
            }
        }
    }

    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let writer = config(server.config.clone()).open()?;
    let runtime = Runtime::new(RuntimeConfig::default());
    let _samples = runtime.register_metrics(MetricScope::new("device"), Samples);
    let mut held = writer.batch("demo")?;
    held.push_metric(&gauge(now, "busy", 9))?;

    // The sidecar lower bound permits 2^25 - 2 array entries. The writer
    // must reject this resource before requesting any sort space.
    let dag = (0..24).fold(TelemetryValue::Boolean(true), |v, _| {
        TelemetryValue::Array(Arc::new(vec![v.clone(), v]))
    });
    let config = FastTelemetryConfig::new("demo", "worker").with_max_points_per_export(2);
    let large = config
        .clone()
        .with_resource_attribute(TelemetryAttribute::new("dag", dag));
    let mut source = FastTelemetryObjectSource::new(Arc::clone(&runtime), &large)?;
    let error = source
        .submit_at(&writer, now)
        .err()
        .expect("expanded resource");
    assert!(error.is_bad_request());
    assert_eq!(writer.stats().refused, 3);
    assert_eq!(writer.admission_stats().priority_slot_bytes, 2);
    assert_eq!(writer.admission_stats().priority_projection, 0);

    let mut source = FastTelemetryObjectSource::new(Arc::clone(&runtime), &config)?;
    let error = source
        .submit_at(&writer, now)
        .err()
        .expect("busy projection");
    assert!(error.is_backend_unavailable());
    assert_eq!(writer.stats().refused, 6);
    assert_eq!(writer.admission_stats().priority_projection, 2);
    assert_eq!(writer.stats().pending, 0);
    drop(held);

    let report = source.submit_at(&writer, now)?;
    assert_eq!(
        (
            report.observed_points,
            report.queued_points,
            report.dropped_points
        ),
        (3, 2, 1)
    );
    writer.flush()?;
    confirmed(report.receipt.expect("queued"), 0);
    let mut expected = shard_telemetry::ObjectLossStats::default();
    expected.admission.priority_slot_bytes = 2;
    expected.admission.priority_projection = 2;
    expected.refused_point_limit = 2;
    expected.dropped_point_limit = 1;
    assert_eq!(writer.loss_stats(TelemetrySignal::Metrics), expected);

    // Only the first identity passes the series cap. On the failed tick
    // that point alone reaches the full owner. Retry with room to queue it.
    let mut capped = FastTelemetryObjectSource::new(runtime, &config.with_max_series(1))?;
    let mut held = Vec::new();
    for _ in 0..writer.plan().slabs_per_owner {
        let mut fill = writer.batch("demo")?;
        fill.push_log(&OtlpLogEvent::default())?;
        held.push(fill);
    }
    assert!(capped.submit_at(&writer, now + 1).is_err());
    expected.admission.priority_full = 1;
    expected.refused_series_limit = 2;
    assert_eq!(writer.loss_stats(TelemetrySignal::Metrics), expected);
    drop(held);
    let report = capped.submit_at(&writer, now + 1)?;
    assert_eq!((report.queued_points, report.dropped_points), (1, 2));
    let shutdown = writer.shutdown();
    let end = shutdown.wait()?;
    confirmed(report.receipt.expect("queued"), 2);
    expected.dropped_series_limit = 2;
    assert_eq!(shutdown.loss_stats(TelemetrySignal::Metrics), expected);
    assert_eq!(
        shutdown.loss_stats(TelemetrySignal::Logs),
        Default::default()
    );
    assert_eq!(
        (end.confirmed, end.refused, end.pending, end.unknown),
        (3, 9, 0, 0)
    );
    Ok(())
}

pub(super) fn roundtrip(now: u64) -> Result<()> {
    #[cfg(feature = "fast-telemetry")]
    snapshot_expansion(now)?;
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let writer = config(server.config.clone()).open()?;
    reject_logs(&writer, now)?;
    reject_metrics(&writer, now)?;
    rejected_values_stay_with_producer(&writer, now)?;
    reject_expansion(&writer, now)?;
    reject_entity_keys(&writer, now)?;
    assert_eq!(writer.stats().pending, 0);
    assert_eq!(server.backend.snapshot()?.0.selections, 0);

    let mut log = OtlpLogEvent {
        timestamp_unix_nanos: now,
        message: "nested".into(),
        resource: resource_with_keys(true, 2, 8),
        body: Some(maps(64)),
        attributes: fields(arrays(64)),
        ..Default::default()
    };
    Arc::make_mut(&mut log.resource).attributes = fields(maps(64));
    Arc::make_mut(&mut log.scope).attributes = fields(arrays(64));
    let mut point = gauge(now, "nested", 42);
    let identity = Arc::make_mut(&mut point.identity);
    identity.point_attributes = fields(maps(64));
    identity.resource = log.resource.clone();
    identity.scope = log.scope.clone();
    point.metadata = fields(arrays(64));
    point.exemplars = exemplar(now, maps(64));
    let mut batch = writer.batch("demo")?;
    batch.push_log(&log)?;
    batch.push_metric(&point)?;
    let receipt = batch.submit()?;
    let end = writer.shutdown().wait()?;
    confirmed(receipt, 0);
    assert_eq!(
        (end.confirmed, end.refused, end.pending, end.unknown),
        (2, 42, 0, 0)
    );

    let (reader, path) = object_reader(server.config.clone(), now, "nesting")?;
    let mut q = AnalyticsScanRequest::new("demo");
    q.columns = vec![
        AnalyticsColumn::Offset,
        AnalyticsColumn::BodyJson,
        AnalyticsColumn::AttributesJson,
        AnalyticsColumn::ResourceId,
        AnalyticsColumn::ResourceAttributesJson,
        AnalyticsColumn::ScopeAttributesJson,
    ];
    let body = serde_json::to_string(&log.body)?;
    let record = serde_json::to_string(&log.attributes)?;
    let resource_id = log.resource.id().to_string();
    let resource = serde_json::to_string(&log.resource.attributes)?;
    let scope = serde_json::to_string(&log.scope.attributes)?;
    let mut count = 0;
    reader.scan_analytics(&q, &mut |rows| {
        for row in rows {
            assert_eq!(row.offset, 0);
            assert_eq!(row.resource_id.as_deref(), Some(resource_id.as_str()));
            assert_eq!(row.body_json.as_deref(), Some(body.as_str()));
            assert_eq!(row.attributes_json.as_deref(), Some(record.as_str()));
            assert_eq!(
                row.resource_attributes_json.as_deref(),
                Some(resource.as_str())
            );
            assert_eq!(row.scope_attributes_json.as_deref(), Some(scope.as_str()));
            count += 1;
        }
        Ok(())
    })?;
    assert_eq!(count, 1);
    let points = reader.query_metrics(&MetricQuery {
        tenant: "demo".into(),
        limit: 8,
        ..Default::default()
    })?;
    assert_eq!(points, [point]);
    drop(reader);
    std::fs::remove_dir_all(path)?;
    Ok(())
}
