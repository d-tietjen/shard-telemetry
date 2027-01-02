use super::*;

fn writer_config() -> ObjectWriterConfig {
    let config = S3ObjectStoreConfig {
        bucket: "test".into(),
        prefix: "archive".into(),
        region: Some("us-east-1".into()),
        endpoint: None,
        allow_http: false,
        virtual_hosted_style: false,
    };
    let limits =
        EmbeddedWriterOptions::new(64 << 20, crate::WriterPlacement::Automatic { max_cores: 1 });
    ObjectWriterConfig::new(config, limits)
}

#[test]
fn zero_or_impossible_object_writer_limits_are_refused() {
    let mut writer = writer_config();
    let charge = writer.plan().expect("valid").charged_bytes();
    assert!(charge <= 64 << 20);
    writer.capacity = ObjectWriterCapacity::new(charge - 1);
    assert!(writer.plan().is_err());
    writer.capacity = ObjectWriterCapacity::new(charge);
    assert!(writer.plan().is_ok());
    assert_eq!(writer.capacity.charged_bytes(), 0);
    writer.buffers.slab_bytes = usize::MAX;
    assert!(writer.plan().is_err());
    writer.buffers.slab_bytes = 256 << 10;
    writer.max_age = Duration::ZERO;
    assert!(writer.plan().is_err());
}

#[test]
fn startup_configuration_and_live_capacity_have_distinct_outcomes() {
    let mut cfg = writer_config();
    // Destination reservations are process-wide, including the concurrent worker panic test.
    cfg.destination.prefix = "startup-capacity".into();
    let bytes = cfg.plan().expect("valid plan").charged_bytes();
    cfg.capacity = ObjectWriterCapacity::new(bytes - 1);
    let invalid = cfg.clone().open().err().expect("invalid capacity");
    assert_eq!(
        invalid.object_writer_startup_failure(),
        Some(ObjectWriterStartupFailure::InvalidConfiguration)
    );
    assert!(invalid.is_bad_request());

    cfg.capacity = ObjectWriterCapacity::new(bytes);
    let reservation = cfg
        .capacity
        .reserve(&cfg.destination, bytes)
        .expect("reserve live capacity");
    let busy = cfg.open().err().expect("live destination");
    assert_eq!(
        busy.object_writer_startup_failure(),
        Some(ObjectWriterStartupFailure::RetryablePreflight)
    );
    assert!(busy.is_backend_unavailable());
    drop(reservation);
}

#[test]
fn catalog_preflight_requires_reconciliation_for_invalid_ownership() {
    let invalid = startup_preflight(TelemetryError::InvalidConfig("wrong owner count"));
    assert_eq!(
        invalid.object_writer_startup_failure(),
        Some(ObjectWriterStartupFailure::InvalidConfiguration)
    );
    let offline = startup_preflight(TelemetryError::ObjectStoreUnavailable("offline".into()));
    assert_eq!(
        offline.object_writer_startup_failure(),
        Some(ObjectWriterStartupFailure::RetryablePreflight)
    );
    let uncertain = startup_preflight(TelemetryError::CorruptTier("missing position".into()));
    assert_eq!(
        uncertain.object_writer_startup_failure(),
        Some(ObjectWriterStartupFailure::ReconcileOwnership)
    );
    assert!(!uncertain.is_backend_unavailable());
}

#[test]
fn worker_panic_waits_for_last_owner_before_reporting_failure() {
    let cfg = writer_config();
    let bytes = cfg.plan().expect("valid plan").charged_bytes();
    let reservation = cfg
        .capacity
        .reserve(&cfg.destination, bytes)
        .expect("reserve");
    let shutdown = reservation.observe(&Arc::default());
    let runtime = reservation.worker();
    let exporter = reservation.worker();
    drop(reservation);

    let failed = std::thread::spawn(move || {
        let _exporter = exporter;
        panic!("simulated exporter failure");
    });
    assert!(failed.join().is_err());
    assert!(shutdown.try_finish().expect("runtime still live").is_none());
    assert_eq!(cfg.capacity.charged_bytes(), bytes);

    drop(runtime);
    assert!(shutdown.try_finish().is_err());
    assert!(shutdown.wait().is_err());
    assert_eq!(cfg.capacity.charged_bytes(), 0);
}

#[test]
fn mixed_refusal_accounting_needs_no_allocations() {
    let stats = Stats::default();
    let admission = Admission {
        best_effort: false,
        pressure: Some(Pressure::Full),
    };
    let error = LokiApiError::unavailable("owner is full");
    let measured = allocation_counter::measure(|| {
        stats.refuse([2, 3, 5], Filtered::default(), admission, &error);
        assert_eq!(stats.snapshot().refused, 10);
        let full = |signal| stats.losses(signal).admission.priority_full;
        assert_eq!(full(TelemetrySignal::Logs), 2);
        assert_eq!(full(TelemetrySignal::Traces), 3);
        assert_eq!(full(TelemetrySignal::Metrics), 5);
    });
    assert_eq!(measured.bytes_total, 0);
}
