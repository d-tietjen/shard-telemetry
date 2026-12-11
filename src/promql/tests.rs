use std::fs;
use std::time::{SystemTime, UNIX_EPOCH};

use super::*;
use crate::production::ReadAdmission;
use crate::{DurableTelemetryConfig, StripeConfig};

fn sample(labels: &[(&str, &str)], value: f64) -> PromqlSample {
    PromqlSample {
        labels: labels
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect(),
        timestamp_ms: 1,
        value,
    }
}

fn binary(expression: &str) -> BinaryExpr {
    match parse(expression).unwrap() {
        Expr::Binary(binary) => binary,
        _ => panic!("expected binary expression"),
    }
}

#[test]
fn comparisons_filter_unless_bool_is_requested() {
    assert_eq!(binary_float(">", 2.0, 1.0, false).unwrap(), Some(2.0));
    assert_eq!(binary_float(">", 0.0, 1.0, false).unwrap(), None);
    assert_eq!(binary_float(">", 0.0, 1.0, true).unwrap(), Some(0.0));
}

#[test]
fn counter_rate_accounts_for_resets() {
    let samples = vec![(0, 8.0), (1_000, 10.0), (2_000, 2.0), (3_000, 4.0)];
    assert_eq!(counter_rate(&samples, false), 2.0);
    assert_eq!(counter_rate(&samples, true), 2.0);
}

#[test]
fn subqueries_execute_through_the_bounded_evaluator() {
    let (store, directory) = test_store("subquery");
    let engine = PromqlEngine::new(store, Arc::from("tenant"), PromqlLimits::default());
    assert_eq!(
        engine.query("up[5m:1m]", 600_000).unwrap(),
        PromqlValue::Matrix(Vec::new())
    );
    drop(engine);
    fs::remove_dir_all(directory).unwrap();
}

fn test_store(name: &str) -> (Arc<DurableTelemetryStore>, std::path::PathBuf) {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let directory = std::env::temp_dir().join(format!(
        "shard-telemetry-promql-{name}-{}-{nonce}",
        std::process::id()
    ));
    let store = Arc::new(
        DurableTelemetryStore::open(DurableTelemetryConfig {
            data_directory: directory.clone(),
            object_store_directory: None,
            s3_object_store: None,
            recovery_journal: true,
            retention: None,
            shard_count: 1,
            tenant_partitions: 1,
            append_linger: Duration::ZERO,
            stripe: StripeConfig::default(),
            indexed_ack_timeout: Duration::from_secs(30),
        })
        .unwrap(),
    );
    (store, directory)
}

fn with_read_budget<T>(bytes: u32, query: impl FnOnce() -> T) -> T {
    let lifecycle = Arc::new(crate::ServiceLifecycle::new());
    lifecycle.mark_ready();
    let runtime = crate::ProductionRuntime::new(
        crate::SingleTenantConfig {
            tenant: Arc::from("tenant"),
            bearer_token: Arc::from("0123456789abcdef"),
            max_http_in_flight: 2,
            max_ingest_in_flight: 1,
            max_query_in_flight: 1,
            ingest_bytes_per_second: 0,
            ingest_burst_bytes: 0,
            max_tail_subscribers: 1,
            max_native_connections: 1,
            query_timeout: Duration::from_secs(30),
            native_auth_timeout: Duration::from_secs(5),
        },
        lifecycle,
    )
    .expect("production runtime")
    .with_read_memory_budget(bytes as usize, bytes)
    .expect("query memory budget");
    let admission = runtime.try_budgeted_read().expect("one query fits");
    ReadAdmission::with_current(Some(&admission), query)
}

#[test]
fn range_and_subquery_refuse_cumulative_results_without_truncating() {
    let (store, directory) = test_store("range-bytes");
    let engine = PromqlEngine::new(store, Arc::from("tenant"), PromqlLimits::default());
    let exact = engine.query_range("1", 0, 100, 100).expect("legacy range");
    assert_eq!(
        with_read_budget(4_096, || engine.query_range("1", 0, 100, 100))
            .expect("small bounded range fits"),
        exact,
    );

    let legacy = engine
        .query_range("1", 0, 1_000, 1)
        .expect("legacy range fits");
    let PromqlValue::Matrix(series) = legacy else {
        panic!("expected a range matrix");
    };
    assert_eq!(series[0].samples.len(), 1_001);
    let error = with_read_budget(4_096, || engine.query_range("1", 0, 1_000, 1))
        .expect_err("bounded range exceeds its accumulator allowance");
    assert!(error.to_string().contains("cumulative materialization"));

    let expression = "sum_over_time(vector(2)[5m:1s])";
    assert!(engine.query(expression, 600_000).is_ok());
    let error = with_read_budget(4_096, || engine.query(expression, 600_000))
        .expect_err("subquery exceeds the shared accumulator allowance");
    assert!(error.to_string().contains("cumulative materialization"));

    drop(engine);
    fs::remove_dir_all(directory).expect("remove owned store");
}

#[test]
fn discovery_charges_distinct_deep_points_across_selectors() {
    use shard_stream_core::{LogicalOffset, LogicalPartitionId, ShardId, TopicPartition};

    let (store, directory) = test_store("discovery-bytes");
    let points = ["budget_left", "budget_right"].map(|name| DurableMetricPoint {
        stream_shard_id: ShardId::new(0),
        record_ref: crate::TelemetryRecordRef::for_signal(
            crate::TelemetrySignal::Metrics,
            TopicPartition::new(crate::METRICS_TOPIC_ID, LogicalPartitionId::new(0)),
            LogicalOffset::new(0),
        ),
        identity: Arc::new(crate::MetricIdentity {
            tenant: Arc::from("tenant"),
            resource: Arc::default(),
            scope: Arc::default(),
            name: Arc::from(name),
            unit: Arc::default(),
            kind: crate::MetricKind::Gauge,
            point_attributes: Arc::default(),
        }),
        description: Arc::from("d".repeat(1_536)),
        metadata: Arc::default(),
        start_time_unix_nanos: 0,
        timestamp_unix_nanos: 1_000_000_000,
        flags: 0,
        value: MetricValue::Gauge(NumberValue::Integer(4)),
        exemplars: Arc::default(),
    });
    store
        .append_metric_points(Vec::from(points), true)
        .expect("durable metrics");
    let engine = PromqlEngine::new(store, Arc::from("tenant"), PromqlLimits::default());
    let first = ["budget_left".to_owned()];
    let both = ["budget_left".to_owned(), "budget_right".to_owned()];
    let duplicate = ["budget_left".to_owned(), "budget_left".to_owned()];
    let exact = engine
        .raw_points(&first, 0, 2_000)
        .expect("one exact point");
    assert_eq!(exact.len(), 1);
    assert_eq!(
        with_read_budget(12 * 1_024, || engine.raw_points(&duplicate, 0, 2_000))
            .expect("overlapping selectors keep one copy"),
        exact,
    );
    assert_eq!(
        engine
            .raw_points(&both, 0, 2_000)
            .expect("legacy union")
            .len(),
        2
    );
    let error = with_read_budget(12 * 1_024, || engine.raw_points(&both, 0, 2_000))
        .expect_err("distinct points jointly exceed the byte allowance");
    assert!(error.to_string().contains("cumulative materialization"));

    drop(engine);
    fs::remove_dir_all(directory).expect("remove owned store");
}

#[test]
fn vector_matching_honors_group_left_and_included_labels() {
    let expression = binary("left * on(job) group_left(zone) right");
    let left = vec![
        sample(
            &[("__name__", "left"), ("job", "api"), ("instance", "a")],
            2.0,
        ),
        sample(
            &[("__name__", "left"), ("job", "api"), ("instance", "b")],
            3.0,
        ),
    ];
    let right = vec![sample(
        &[("__name__", "right"), ("job", "api"), ("zone", "west")],
        4.0,
    )];
    let output = binary_vectors(left, right, &expression, "*").unwrap();
    assert_eq!(output.len(), 2);
    assert_eq!(output[0].value, 8.0);
    assert_eq!(output[1].value, 12.0);
    assert_eq!(
        output[0].labels.get("zone").map(String::as_str),
        Some("west")
    );
    assert!(!output[0].labels.contains_key("__name__"));
}

#[test]
fn vector_set_operators_keep_prometheus_side_semantics() {
    let left = vec![
        sample(&[("job", "api")], 1.0),
        sample(&[("job", "worker")], 2.0),
    ];
    let right = vec![
        sample(&[("job", "api")], 10.0),
        sample(&[("job", "db")], 30.0),
    ];
    let and = binary("left and on(job) right");
    assert_eq!(
        binary_vectors(left.clone(), right.clone(), &and, "and")
            .unwrap()
            .into_iter()
            .map(|sample| sample.value)
            .collect::<Vec<_>>(),
        vec![1.0]
    );
    let or = binary("left or on(job) right");
    assert_eq!(
        binary_vectors(left, right, &or, "or")
            .unwrap()
            .into_iter()
            .map(|sample| sample.value)
            .collect::<Vec<_>>(),
        vec![1.0, 2.0, 30.0]
    );
}
