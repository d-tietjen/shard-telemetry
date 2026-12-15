//! Trace joins over real, independently published log partitions.
use super::*;
use crate::{AnalyticsColumn, NativePartitionAppend, NativeTelemetryBatch, ResourceContext};

fn log(id: u8, time: u64, message: &str, label: bool, resource: bool) -> OtlpLogEvent {
    let mut fields = Vec::new();
    let mut attributes = Vec::new();
    if label {
        fields.push(MetadataField::new(
            "resource.loki.label.service_name",
            "payments",
        ));
    }
    if resource {
        fields.push(MetadataField::new("resource.service.name", "payments"));
        attributes.push(TelemetryAttribute::new(
            "service.name",
            TelemetryValue::String("payments".into()),
        ));
    }
    OtlpLogEvent {
        timestamp_unix_nanos: time,
        message: message.into(),
        trace_id: (id != 0).then(|| TraceId::from_bytes([id; 16]).expect("trace")),
        fields: Arc::new(fields),
        resource: Arc::new(ResourceContext {
            attributes: Arc::new(attributes),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn append(store: &DurableTelemetryStore, tenant: &str, partition: u32, events: &[OtlpLogEvent]) {
    let batch = NativeTelemetryBatch {
        partitions: vec![NativePartitionAppend {
            topic_partition: TopicPartition::new(LOKI_TOPIC_ID, LogicalPartitionId::new(partition)),
            envelope: crate::prepare_log_envelope(tenant, events).expect("log envelope"),
            transient_context: None,
        }],
    };
    store
        .append_telemetry_batch(&batch, true)
        .expect("durable logs");
}

fn request() -> AnalyticsScanRequest {
    let mut request = AnalyticsScanRequest::new("shop");
    request.columns = vec![AnalyticsColumn::Offset];
    request.cardinality_only = true;
    request.message_tokens.push("checkout".into());
    request.trace_join_service = Some("payments".into());
    request.start_timestamp_unix_nanos = Some(10);
    request.end_timestamp_unix_nanos = Some(20);
    request
}

#[test]
fn trace_join_counts_distinct_ids_across_owners_after_restart() {
    let mut config = fixture("trace-join");
    config.store.shard_count = 2;
    config.store.tenant_partitions = 2;
    config.store.retention = None;
    config
        .local_limits
        .native_query_work
        .as_mut()
        .expect("limits")
        .max_winner_records = 5;
    let store = open(&config);
    let outer = |id| log(id, 10, "checkout", false, false);
    let label = |id| log(id, 19, "paid", true, false);
    let resource = |id| log(id, 19, "paid", false, true);
    let mut field_only = resource(5);
    field_only.resource = Arc::default();
    let mut outer_field_only = log(1, 10, "checkout", false, true);
    outer_field_only.resource = Arc::default();
    append(
        &store,
        "shop",
        0,
        &[
            outer(1),
            outer_field_only,
            outer(2),
            outer(3),
            outer(0),
            label(0),
            resource(2),
            label(3),
            log(6, 9, "checkout", false, false),
        ],
    );
    append(
        &store,
        "shop",
        1,
        &[
            outer(3),
            outer(4),
            outer(5),
            field_only,
            label(1),
            resource(2),
            log(3, 11, "paid", true, true),
            log(4, 20, "paid", true, true),
            label(6),
            resource(7),
            resource(8),
            resource(9),
            label(10),
        ],
    );
    append(&store, "other", 1, &[label(5), outer(7)]);
    store.flush(Duration::from_secs(10)).expect("publish");
    drop(store);

    let store = open(&config);
    let request = request();
    let reads = || {
        let stats = store
            .service
            .object_tier_cache_stats()
            .expect("cache")
            .payload;
        stats.hits + stats.misses
    };
    let before = reads();
    crate::stripe::take_scan_counts();
    let mut counts = Vec::new();
    store
        .scan_analytics_cardinality(&request, &mut |count| {
            counts.push(count);
            Ok(())
        })
        .expect("trace join");
    let payload_reads = reads() - before;
    let (frames, _) = crate::stripe::take_scan_counts();
    let mut reference = Vec::new();
    crate::loki_api::scan_distinct_trace_cardinality_by_rows(&store, &request, &mut |count| {
        reference.push(count);
        Ok(())
    })
    .expect("exhaustive row scan");
    eprintln!(
        "trace join: result={counts:?} reference={reference:?} payload reads={payload_reads} decoded frames={frames}"
    );
    let mut structural = request.clone();
    structural.predicate = LogPredicate::field_equals("resource.service.name", "payments");
    let mut typed = Vec::new();
    store
        .scan_analytics_cardinality(&structural, &mut |count| {
            typed.push(count);
            Ok(())
        })
        .expect("outer resource predicate");
    let mut exhaustive = Vec::new();
    crate::loki_api::scan_distinct_trace_cardinality_by_rows(&store, &structural, &mut |count| {
        exhaustive.push(count);
        Ok(())
    })
    .expect("outer resource reference");
    eprintln!("typed trace join: result={typed:?} reference={exhaustive:?}");
    store
        .create_delete(
            "shop",
            18,
            20,
            r#"{service_name="payments"}"#.to_owned(),
            21,
        )
        .expect("hide the label side of trace one");
    let before_delete_scan = reads();
    let mut remaining = Vec::new();
    store
        .scan_analytics_cardinality(&request, &mut |count| {
            remaining.push(count);
            Ok(())
        })
        .expect("trace join with logical deletes");
    let delete_reads = reads() - before_delete_scan;
    let mut visible = Vec::new();
    crate::loki_api::scan_distinct_trace_cardinality_by_rows(&store, &request, &mut |count| {
        visible.push(count);
        Ok(())
    })
    .expect("exhaustive visible rows");
    eprintln!(
        "visible trace join: result={remaining:?} reference={visible:?} payload reads={delete_reads}"
    );
    drop(store);
    fs::remove_dir_all(config.store.data_directory).expect("remove trace fixture");
    assert_eq!(reference, [3]);
    assert_eq!(counts, reference);
    // One frame per tenant partition on each side, even when both
    // service representations and duplicate IDs are present.
    assert_eq!((payload_reads, frames), (4, 4));
    assert_eq!(visible, [2]);
    assert_eq!(remaining, visible);
    assert_eq!(delete_reads, 4);
    assert_eq!(exhaustive, [0]);
    assert_eq!(typed, exhaustive);
}

#[test]
fn trace_join_refuses_global_id_and_byte_overflow_without_partial_counts() {
    let mut config = fixture("trace-join-limits");
    config.store.shard_count = 2;
    config.store.tenant_partitions = 2;
    config.store.retention = None;
    let store = open(&config);
    let row = |id| log(id, 10, "checkout", true, true);
    append(&store, "shop", 0, &[row(1), row(1), row(2)]);
    append(&store, "shop", 1, &[row(2), row(3)]);
    store.flush(Duration::from_secs(10)).expect("publish");
    drop(store);

    for (records, bytes, reason) in [
        (2, 32 * 1024, "distinct winner rows"),
        (3, 256, "exact log trace ID set"),
    ] {
        let work = config
            .local_limits
            .native_query_work
            .as_mut()
            .expect("limits");
        work.max_winner_records = records;
        work.max_winner_bytes = bytes;
        let store = open(&config);
        let mut req = request();
        let error = store
            .scan_analytics_cardinality(&req, &mut |_| panic!("partial count"))
            .expect_err("global set exceeds the allowance");
        assert!(error.to_string().contains(reason), "{error}");
        req.resource_attributes
            .push(MetadataField::new("service.name", "payments"));
        let error = store
            .scan_analytics_cardinality(&req, &mut |_| panic!("partial count from residual scan"))
            .expect_err("typed filters must honor the same global limit");
        assert!(error.to_string().contains(reason), "{error}");
        req.trace_id = Some(TraceId::from_bytes([2; 16]).expect("specific trace"));
        let mut counts = Vec::new();
        store
            .scan_analytics_cardinality(&req, &mut |count| {
                counts.push(count);
                Ok(())
            })
            .expect("retry after capacity refusal");
        assert_eq!(counts, [1]);
        req.end_timestamp_unix_nanos = Some(10);
        assert!(
            store
                .scan_analytics_cardinality(&req, &mut |_| panic!("malformed range"))
                .expect_err("empty range")
                .is_bad_request()
        );
    }
    fs::remove_dir_all(config.store.data_directory).expect("remove trace fixture");
}
