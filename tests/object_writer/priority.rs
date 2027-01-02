use super::*;
use shard_telemetry::ObjectLossStats;

pub(super) fn stalled(now: u64) -> Result<()> {
    #[cfg(feature = "eden-logger")]
    logger_format_limit(now)?;
    two_owners(now)?;
    separate_seals(now)?;
    export_at_capacity(now)?;
    let server = endpoint::Server::start(endpoint::Behavior {
        hold_upload: true,
        ..Default::default()
    })?;
    let mut cfg = config(server.config.clone());
    cfg.buffers.slabs_per_owner = 3;
    cfg.seal_bytes = 1;
    let writer = cfg.open()?;
    assert!(writer.plan().charged_bytes() <= 64 << 20);
    assert_eq!(writer.plan().slabs_per_owner, 3);

    let mut first = writer.best_effort_batch("demo")?;
    first.push_log(&OtlpLogEvent {
        timestamp_unix_nanos: now,
        message: "background".into(),
        ..Default::default()
    })?;
    let first = first.submit()?;
    server.waiting.recv_timeout(Duration::from_secs(5))?;

    // The second slot and the stalled upload leave just the reserve.
    // Holding the lower-priority metric fill must leave routing space too.
    let mut held = writer.best_effort_batch("demo")?;
    held.push_metric(&gauge(now, "background", 1))?;
    let mut dropped = writer.best_effort_batch("demo")?;
    let refusal = dropped
        .push_span(OtlpSpanEvent::from_durable(&typed_span(now))?)
        .expect_err("reserved slot");
    assert!(refusal.is_backend_unavailable());
    assert!(dropped.submit().is_err());

    let mut important = writer.batch("demo")?;
    important.push_metric(&gauge(now, "important", 2))?;
    let mut busy = writer.batch("demo")?;
    assert!(busy.push_metric(&gauge(now, "busy", 3)).is_err());
    assert!(busy.submit().is_err());
    let important = important.submit()?;
    // A fill with an existing lease can continue without another checkout.
    held.push_metric(&gauge(now + 1, "background", 4))?;
    let held = held.submit()?;
    for _ in 0..32 {
        for mut fill in [writer.batch("demo")?, writer.best_effort_batch("demo")?] {
            assert!(
                fill.push_log(&OtlpLogEvent::default())
                    .expect_err("full owner")
                    .is_backend_unavailable()
            );
            assert!(fill.submit().is_err());
        }
    }
    let waiting = writer.stats();
    assert_eq!(
        (waiting.pending, waiting.confirmed, waiting.refused),
        (4, 0, 66)
    );
    let pressure = writer.admission_stats();
    assert_eq!(pressure.best_effort_reserved, 1);
    assert_eq!(pressure.best_effort_full, 32);
    assert_eq!(pressure.priority_full, 32);
    assert_eq!(pressure.priority_projection, 1);
    let mut logs = ObjectLossStats::default();
    logs.admission.best_effort_full = 32;
    logs.admission.priority_full = 32;
    let mut traces = ObjectLossStats::default();
    traces.admission.best_effort_reserved = 1;
    let mut metrics = ObjectLossStats::default();
    metrics.admission.priority_projection = 1;
    assert_eq!(writer.loss_stats(TelemetrySignal::Logs), logs);
    assert_eq!(writer.loss_stats(TelemetrySignal::Traces), traces);
    assert_eq!(writer.loss_stats(TelemetrySignal::Metrics), metrics);
    assert!(matches!(
        important.try_next(),
        Err(std::sync::mpsc::TryRecvError::Empty)
    ));

    server.backend.release.notify_one();
    writer.flush()?;
    confirmed(first, 0);
    confirmed(important, 0);
    confirmed(held, 1);

    // Check retained bytes before sorting an oversized identity. Refuse
    // the entire prefix and leave the slot available to the next fill.
    let mut oversized = gauge(now, "large", 5);
    Arc::make_mut(&mut oversized.identity).point_attributes =
        Arc::new(vec![TelemetryAttribute::new(
            "large",
            TelemetryValue::Bytes(vec![0; 256 << 10].into()),
        )]);
    let mut rejected = writer.best_effort_batch("demo")?;
    rejected.push_log(&OtlpLogEvent::default())?;
    assert!(
        rejected
            .push_metric(&oversized)
            .expect_err("identity exceeds slot")
            .is_bad_request()
    );
    assert!(rejected.submit().is_err());
    let mut too_large = writer.best_effort_batch("demo")?;
    assert!(
        too_large
            .push_log(&OtlpLogEvent {
                message: "x".repeat(256 << 10).into(),
                ..Default::default()
            })
            .is_err()
    );
    assert!(too_large.submit().is_err());
    assert_eq!(writer.admission_stats().best_effort_slot_bytes, 3);
    logs.admission.best_effort_slot_bytes = 2;
    metrics.admission.best_effort_slot_bytes = 1;
    assert_eq!(writer.loss_stats(TelemetrySignal::Logs), logs);
    assert_eq!(writer.loss_stats(TelemetrySignal::Metrics), metrics);

    // A priority prefix can contain all three signals. The failed push
    // counts once even if the caller reuses the invalidated handle.
    let mut mixed = writer.batch("demo")?;
    mixed.push_span(OtlpSpanEvent::from_durable(&typed_span(now))?)?;
    mixed.push_log(&OtlpLogEvent::default())?;
    assert!(mixed.push_metric(&oversized).is_err());
    assert!(mixed.push_log(&OtlpLogEvent::default()).is_err());
    assert!(mixed.submit().is_err());
    logs.admission.priority_slot_bytes = 1;
    traces.admission.priority_slot_bytes = 1;
    metrics.admission.priority_slot_bytes = 1;
    assert_eq!(writer.admission_stats().priority_slot_bytes, 3);

    // A tenant mismatch rejects the prefix without charging pressure.
    for mut batch in [writer.batch("other")?, writer.best_effort_batch("other")?] {
        batch.push_log(&OtlpLogEvent::default())?;
        assert!(batch.push_metric(&gauge(now, "mismatch", 1)).is_err());
        assert!(batch.submit().is_err());
    }
    logs.priority_input = 1;
    logs.best_effort_input = 1;
    metrics.priority_input = 1;
    metrics.best_effort_input = 1;
    let mut resumed = writer.best_effort_batch("demo")?;
    resumed.push_span(OtlpSpanEvent::from_durable(&typed_span(now))?)?;
    // Descriptions are not part of a series sort key.
    let mut large = gauge(now, "small-key", 6);
    large.description = "x".repeat(70 << 10).into();
    let mut background = writer.best_effort_batch("demo")?;
    background.push_metric(&large)?;
    drop(background);
    let last = resumed.submit()?;
    assert_eq!(writer.admission_stats().best_effort_projection, 0);
    let shutdown = writer.shutdown();
    let status = shutdown.wait()?;
    confirmed(last, 0);
    assert_eq!(shutdown.loss_stats(TelemetrySignal::Logs), logs);
    assert_eq!(shutdown.loss_stats(TelemetrySignal::Traces), traces);
    assert_eq!(shutdown.loss_stats(TelemetrySignal::Metrics), metrics);
    assert_eq!(
        (
            status.pending,
            status.confirmed,
            status.refused,
            status.unknown
        ),
        (0, 5, 76, 0)
    );
    Ok(())
}

#[cfg(feature = "eden-logger")]
fn logger_format_limit(now: u64) -> Result<()> {
    use eden_logger::declared::{Context, Limits, Outcome, Sink, Source};
    use eden_logger::{LogAudience, LogLevel};
    use shard_telemetry::{EdenLogGroup, EdenLogOrigin, EdenLoggerConfig};

    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let mut cfg = config(server.config.clone());
    cfg.buffers.max_ram_bytes = 2 << 30;
    cfg.buffers.slab_bytes = 66 << 20;
    cfg.seal_bytes = 1;
    let limits = Limits {
        templates: 1,
        batches: 1,
        records: 2,
        values: 2,
        bytes: 256,
    };
    let logger = EdenLoggerConfig {
        tenant: "demo".into(),
        limits,
        max_batch_bytes: cfg.buffers.slab_bytes,
        max_buffer_bytes: EdenLoggerConfig::buffer_bytes(limits).expect("pool"),
        wait_for_index: false,
    };
    let writer = cfg.open()?;
    let (sink, _consumer) = Sink::new(limits).expect("sink");
    let mut batch = sink.batch(Source::default()).expect("logger slot");
    for timestamp_unix_nanos in [now, now + 1] {
        let ctx = Context {
            timestamp_unix_nanos,
            ..Default::default()
        };
        assert_eq!(
            batch.push_raw(LogLevel::Info, LogAudience::Internal, ctx, "ok"),
            Ok(Outcome::Staged)
        );
    }
    let origins = [EdenLogOrigin {
        source: 0,
        severity: None,
    }; 2];
    let submit = |id, scope_name: &str| {
        let sources = [Source {
            scope_name,
            ..Default::default()
        }];
        let group = EdenLogGroup::new(&batch, &sources, &origins).expect("valid group");
        writer.submit_logger(&logger, id, group)
    };

    // A 65 MiB scope fits the 66 MiB projection and slot, but cannot be
    // represented in the reader's 64 MiB uncompressed metadata lane.
    let Err(failure) = submit(1, &"x".repeat(65 << 20)) else {
        panic!("expected a fixed format limit");
    };
    assert!(failure.is_bad_request());
    let counts = writer.admission_stats();
    assert_eq!(counts.priority_format_limit, 2);
    assert_eq!(counts.priority_slot_bytes, 0);
    assert_eq!(counts.priority_projection, 0);
    assert_eq!(writer.stats().refused, 2);

    // The same rows with a short scope can still use the released slot.
    let receipt = submit(2, "parser")?;
    writer.flush()?;
    confirmed(receipt, 0);
    assert_eq!(writer.admission_stats(), counts);
    let totals = writer.shutdown().wait()?;
    assert_eq!((totals.confirmed, totals.refused), (2, 2));
    eprintln!("logger format limit refused two rows, short scope confirmed two");
    Ok(())
}

fn two_owners(now: u64) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let mut cfg = config(server.config.clone());
    cfg.buffers.placement = WriterPlacement::Automatic { max_cores: 2 };
    cfg.buffers.max_ram_bytes = 128 << 20;
    cfg.buffers.slabs_per_owner = 3;
    cfg.seal_bytes = 1;
    if cfg.plan()?.owner_cpus.len() < 2 {
        eprintln!("two-owner pressure requires two permitted physical cores");
        return Ok(());
    }
    let writer = cfg.open()?;
    assert_eq!(writer.plan().owner_cpus.len(), 2);
    assert!(writer.plan().charged_bytes() <= 128 << 20);
    let router = shard_telemetry::TelemetryRouter::new(std::num::NonZeroU16::new(2).expect("two"));
    let on = |owner: u32| OtlpLogEvent {
        timestamp_unix_nanos: now,
        trace_id: Some(
            (1_u128..500)
                .map(|n| TraceId::from_bytes(n.to_be_bytes()).expect("nonzero"))
                .find(|&id| router.log("demo", Some(id), &[]).partition_id.get() == owner)
                .expect("log route"),
        ),
        ..Default::default()
    };

    let mut first = writer.best_effort_batch("demo")?;
    let mut second = writer.best_effort_batch("demo")?;
    first.push_log(&on(1))?;
    second.push_log(&on(1))?;

    let mut span = typed_span(now);
    span.trace_id = (1_u128..500)
        .map(|n| TraceId::from_bytes(n.to_be_bytes()).expect("nonzero"))
        .find(|&id| router.trace("demo", id).partition_id.get() == 0)
        .expect("trace route");
    let mut mixed = writer.best_effort_batch("demo")?;
    mixed.push_span(OtlpSpanEvent::from_durable(&span)?)?;
    assert!(mixed.push_log(&on(1)).is_err());
    assert_eq!(writer.admission_stats().best_effort_reserved, 2);
    // Invalidation immediately returns the first owner's lease. Keep the
    // failed handle alive while claiming every position there.
    let mut free = Vec::new();
    for _ in 0..3 {
        let mut fill = writer.batch("demo")?;
        fill.push_log(&on(0))?;
        free.push(fill);
    }
    assert!(mixed.submit().is_err());
    drop(free);

    // Priority may use the reserve. Once it does, reject a mixed priority
    // fill at the full owner, counting the trace on the other owner too.
    let mut last = writer.batch("demo")?;
    last.push_log(&on(1))?;
    let mut blocked = writer.batch("demo")?;
    blocked.push_span(OtlpSpanEvent::from_durable(&span)?)?;
    assert!(blocked.push_log(&on(1)).is_err());
    assert!(blocked.submit().is_err());
    drop(last);
    let mut expected = ObjectLossStats::default();
    expected.admission.best_effort_reserved = 1;
    expected.admission.priority_full = 1;
    assert_eq!(writer.loss_stats(TelemetrySignal::Logs), expected);
    assert_eq!(writer.loss_stats(TelemetrySignal::Traces), expected);
    assert_eq!(
        writer.loss_stats(TelemetrySignal::Metrics),
        Default::default()
    );

    // Each contender holds its result until every checkout has run.
    let barrier = std::sync::Barrier::new(8);
    let admitted = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..8)
            .map(|_| {
                scope.spawn(|| {
                    let mut b = writer.batch("demo").expect("fill");
                    let log = on(1);
                    barrier.wait();
                    let admitted = b.push_log(&log).is_ok();
                    barrier.wait();
                    admitted
                })
            })
            .collect();
        threads
            .into_iter()
            .map(|t| usize::from(t.join().expect("contender")))
            .sum::<usize>()
    });
    assert_eq!(admitted, 1);
    assert_eq!(writer.admission_stats().priority_full, 9);
    assert_eq!(writer.stats().refused, 11);
    assert_eq!(writer.loss_stats(TelemetrySignal::Traces), expected);
    expected.admission.priority_full += 7;
    assert_eq!(writer.loss_stats(TelemetrySignal::Logs), expected);
    drop((first, second));
    #[cfg(feature = "eden-logger")]
    logger_projection(&writer, now)?;
    log_projection_preflight(&writer, now, &on(0))?;
    writer.shutdown().wait()?;
    eprintln!("two-owner priority contention and prefix release verified");
    Ok(())
}

fn log_projection_preflight(writer: &ObjectWriter, now: u64, prefix: &OtlpLogEvent) -> Result<()> {
    let mut totals = writer.stats();
    let mut pressure = writer.admission_stats();
    let valid = OtlpLogEvent {
        timestamp_unix_nanos: now,
        message: "retry".into(),
        ..Default::default()
    };
    let oversized = OtlpLogEvent {
        message: "x".repeat(writer.plan().slab_bytes).into(),
        ..valid.clone()
    };

    // Each trace-less fill holds one of two projection grants. A traced
    // prefix can still enter a third slot without reserving sort space.
    let mut first = writer.batch("demo")?;
    let mut second = writer.batch("demo")?;
    first.push_log(&valid)?;
    second.push_log(&valid)?;
    let mut bad = writer.batch("demo")?;
    bad.push_log(prefix)?;
    let error = bad.push_log(&oversized).expect_err("permanent size limit");
    assert!(error.is_bad_request());
    assert!(bad.submit().is_err());
    pressure.priority_slot_bytes += 2;
    totals.refused += 2;
    assert_eq!(writer.admission_stats(), pressure);

    let mut busy = writer.batch("demo")?;
    let error = busy.push_log(&valid).expect_err("competing projection");
    assert!(error.is_backend_unavailable());
    assert!(busy.submit().is_err());
    pressure.priority_projection += 1;
    totals.refused += 1;

    let mut low = writer.best_effort_batch("demo")?;
    assert!(
        low.push_log(&oversized)
            .expect_err("permanent size limit")
            .is_bad_request()
    );
    assert!(low.submit().is_err());
    pressure.best_effort_slot_bytes += 1;
    totals.refused += 1;
    assert_eq!(writer.admission_stats(), pressure);
    assert_eq!(writer.stats(), totals);
    assert_eq!(Arc::strong_count(&oversized.message), 1);

    drop((first, second));
    let mut retry = writer.batch("demo")?;
    retry.push_log(&valid)?;
    let receipt = retry.submit()?;
    let settled = writer.flush()?;
    let result = receipt.wait();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].rows, 1);
    assert!(matches!(result[0].outcome,
        ObjectDisposition::Selected { first_offset, next_offset, .. }
        if next_offset == first_offset + 1));
    totals.confirmed += 1;
    totals.packs += 1;
    assert_eq!(settled, totals);
    assert_eq!(writer.admission_stats(), pressure);
    eprintln!("two-owner log size refused before busy projection and valid retry selected");
    Ok(())
}

#[cfg(feature = "eden-logger")]
fn logger_projection(writer: &ObjectWriter, now: u64) -> Result<()> {
    use eden_logger::declared::{Context, Limits, Outcome, Sink, Source, Value};
    use eden_logger::{LogAudience, LogLevel};
    use shard_telemetry::{EdenLogGroup, EdenLogOrigin, EdenLoggerConfig};

    let limits = Limits {
        templates: 1,
        batches: 2,
        records: 2,
        values: 2,
        bytes: 320 << 10,
    };
    let mut config = EdenLoggerConfig {
        tenant: "demo".into(),
        limits,
        max_batch_bytes: 512 << 10,
        max_buffer_bytes: EdenLoggerConfig::buffer_bytes(limits).expect("logger pool"),
        wait_for_index: false,
    };
    let (sink, _consumer) = Sink::new(limits).expect("sink");
    let make = |text: &str| {
        let mut batch = sink.batch(Source::default()).expect("logger slot");
        let ctx = Context {
            timestamp_unix_nanos: now,
            ..Default::default()
        };
        assert_eq!(
            batch.push_raw(LogLevel::Info, LogAudience::Internal, ctx, text),
            Ok(Outcome::Staged)
        );
        batch
    };
    let small = make("ok");
    let large = make(&"x".repeat(300 << 10));
    let mut low = writer.best_effort_batch("demo")?;
    low.push_metric(&gauge(now, "background", 1))?;

    // A 512 KiB configured maximum with only 256 KiB free still admits
    // this small logger group. Enforce the reduced bound during conversion.
    let receipt = writer.submit_logger(&config, 1, EdenLogGroup::from(&small))?;
    writer.flush()?;
    confirmed(receipt, 0);
    let Err(busy) = writer.submit_logger(&config, 2, EdenLogGroup::from(&large)) else {
        panic!("large projection fits only after release");
    };
    assert!(busy.is_backend_unavailable());
    assert_eq!(writer.admission_stats().priority_projection, 1);

    // The source table is converted in full. An unused source gives this
    // small valid row a temporary sort peak above 256 KiB while its logical
    // size and the final frame both fit in one slot.
    let origins = [EdenLogOrigin {
        source: 0,
        severity: None,
    }];
    let blob = vec![23; 270 << 10];
    let sources = [
        Source::default(),
        Source {
            resource: &[("blob", Value::Bytes(&blob[..140 << 10]))],
            ..Source::default()
        },
    ];
    let retry = EdenLogGroup::new(&small, &sources, &origins).expect("valid sources");
    config.max_batch_bytes = 160 << 10;
    let Err(busy) = writer.submit_logger(&config, 8, retry) else {
        panic!("sort needs part of the held grant");
    };
    assert!(busy.is_backend_unavailable());
    assert_eq!(writer.admission_stats().priority_projection, 2);
    drop(low);
    let receipt = writer.submit_logger(&config, 8, retry)?;
    writer.flush()?;
    confirmed(receipt, 1);
    eprintln!("logger retried after competing projection released");

    // The larger source needs more than the entire projection pool.
    config.max_batch_bytes = 512 << 10;
    let oversized = [
        Source::default(),
        Source {
            resource: &[("blob", Value::Bytes(&blob))],
            ..Source::default()
        },
    ];
    let input = EdenLogGroup::new(&small, &oversized, &origins).expect("valid sources");
    let Err(too_large) = writer.submit_logger(&config, 9, input) else {
        panic!("projection exceeds full pool");
    };
    assert!(too_large.is_bad_request());
    assert_eq!(writer.admission_stats().priority_logger_heap_limit, 1);

    // With both allowances back, conversion succeeds and the single owner's
    // typed slot rejects that same 300 KiB payload instead.
    assert!(
        writer
            .submit_logger(&config, 3, EdenLogGroup::from(&large))
            .is_err()
    );
    assert_eq!(writer.admission_stats().priority_slot_bytes, 1);
    drop(large);

    // Both rows fit the projection. The encoder's term table for the
    // first row exceeds its allowance, rejecting the entire group.
    let mut words = make(&"a ".repeat(4096));
    let ctx = Context {
        timestamp_unix_nanos: now + 1,
        ..Default::default()
    };
    assert_eq!(
        words.push_raw(LogLevel::Info, LogAudience::Internal, ctx, "end"),
        Ok(Outcome::Staged)
    );
    assert!(
        writer
            .submit_logger(&config, 4, EdenLogGroup::from(&words))
            .is_err()
    );
    assert_eq!(writer.admission_stats().priority_slot_bytes, 3);

    // This attribute fits the slot until MessagePack expands the high
    // bytes into two-byte integers. It remains well below the format cap.
    let data = vec![0xff; 140 << 10];
    let sources = [Source {
        resource: &[("blob", Value::Bytes(&data))],
        ..Source::default()
    }];
    let group = EdenLogGroup::new(&small, &sources, &origins).expect("valid group");
    assert!(writer.submit_logger(&config, 5, group).is_err());
    assert_eq!(writer.admission_stats().priority_slot_bytes, 4);
    assert_eq!(writer.admission_stats().priority_format_limit, 0);
    config.max_batch_bytes = 1;
    let Err(invalid) = writer.submit_logger(&config, 6, EdenLogGroup::from(&small)) else {
        panic!("one-byte logical limit");
    };
    assert!(invalid.is_bad_request());
    let pressure = writer.admission_stats();
    assert_eq!(pressure.priority_projection, 2);
    assert_eq!(pressure.priority_logger_batch_limit, 1);
    assert_eq!(pressure.priority_logger_heap_limit, 1);

    config.max_buffer_bytes = 0;
    assert!(
        writer
            .submit_logger(&config, 7, EdenLogGroup::from(&small))
            .is_err()
    );
    assert_eq!(writer.admission_stats(), pressure);
    assert_eq!(writer.stats().refused, 20);
    assert_eq!(writer.loss_stats(TelemetrySignal::Logs).priority_input, 1);
    Ok(())
}

// With space to spare, adjacent classes must get independent validation and
// distinct physical ranges, even for corrections to the same identity.
fn separate_seals(now: u64) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let mut cfg = config(server.config.clone());
    cfg.max_age = Duration::from_secs(60);
    let writer = cfg.open()?;

    let mut low = writer.best_effort_batch("demo")?;
    low.push_log(&OtlpLogEvent {
        timestamp_unix_nanos: u64::MAX,
        message: "outside native timestamp range".into(),
        ..Default::default()
    })?;
    low.push_span(OtlpSpanEvent::from_durable(&typed_span(now))?)?;
    low.push_metric(&gauge(now, "corrected", 1))?;
    let low = low.submit()?;

    let mut high = writer.batch("demo")?;
    high.push_log(&OtlpLogEvent {
        timestamp_unix_nanos: now,
        message: "important".into(),
        ..Default::default()
    })?;
    let mut changed = typed_span(now);
    changed.name = "newer".into();
    high.push_span(OtlpSpanEvent::from_durable(&changed)?)?;
    high.push_metric(&gauge(now, "corrected", 2))?;
    let high = high.submit()?;

    let totals = writer.flush()?;
    assert_eq!((totals.confirmed, totals.refused, totals.packs), (5, 1, 5));
    let mut expected = ObjectLossStats::default();
    expected.best_effort_export.invalid_batch = 1;
    assert_eq!(writer.loss_stats(TelemetrySignal::Logs), expected);
    assert_eq!(
        writer.loss_stats(TelemetrySignal::Traces),
        Default::default()
    );
    assert_eq!(
        writer.loss_stats(TelemetrySignal::Metrics),
        Default::default()
    );
    assert_eq!(
        (totals.pending, totals.unknown, totals.best_effort_preempted),
        (0, 0, 0)
    );
    for (receipt, priority) in [(low, false), (high, true)] {
        let results = receipt.wait();
        assert_eq!(results.len(), 3);
        for row in results {
            assert_eq!(row.rows, 1);
            let log = row.partition.topic_id == TelemetrySignal::Logs.topic_id();
            if !priority && log {
                assert!(matches!(row.outcome, ObjectDisposition::Refused(_)));
            } else {
                let offset = u64::from(priority && !log);
                assert!(matches!(row.outcome, ObjectDisposition::Selected {
                    first_offset, next_offset, ..
                } if first_offset == offset && next_offset == offset + 1));
            }
        }
    }
    assert_eq!(writer.shutdown().wait()?, totals);
    let (reader, path) = object_reader(server.config.clone(), now, "priority")?;
    let spans = reader.query_traces(&TraceQuery {
        tenant: "demo".into(),
        limit: 4,
        ..Default::default()
    })?;
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0].name.as_ref(), "newer");
    let points = reader.query_metrics(&MetricQuery {
        tenant: "demo".into(),
        limit: 4,
        ..Default::default()
    })?;
    assert_eq!(points.len(), 1);
    assert_eq!(points[0].value, MetricValue::Gauge(NumberValue::Integer(2)));
    drop(reader);
    std::fs::remove_dir_all(path)?;
    Ok(())
}

fn export_at_capacity(now: u64) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior {
        hold_upload: true,
        ..Default::default()
    })?;
    let mut cfg = config(server.config.clone());
    cfg.buffers.slabs_per_owner = 3;
    cfg.seal_bytes = 1;
    let writer = cfg.open()?;
    let log = |n: u64| OtlpLogEvent {
        timestamp_unix_nanos: now + n,
        message: format!("background {n}").into(),
        ..Default::default()
    };
    let mut first = writer.best_effort_batch("demo")?;
    first.push_log(&log(0))?;
    let first = first.submit()?;
    server.waiting.recv_timeout(Duration::from_secs(5))?;

    // Fill every slot behind the in-flight upload. Only the two logs in
    // front of the priority log conflict. The metric still gets its turn.
    let mut low = writer.best_effort_batch("demo")?;
    low.push_log(&log(1))?;
    low.push_log(&log(2))?;
    low.push_metric(&gauge(now, "background", 1))?;
    let low = low.submit()?;
    let high = one(&writer, now, 3);
    assert_eq!(writer.stats().pending, 5);
    assert_eq!(writer.stats().best_effort_preempted, 0);
    server.backend.release.notify_one();
    let totals = writer.flush()?;
    confirmed(first, 0);
    confirmed(high, 1);
    let results = low.wait();
    assert_eq!(results.len(), 2);
    assert!(
        results
            .iter()
            .any(|r| r.partition.topic_id == TelemetrySignal::Logs.topic_id()
                && r.rows == 2
                && r.outcome
                    == ObjectDisposition::Refused("best-effort partition preempted at capacity"))
    );
    assert!(results.iter().any(
        |r| r.partition.topic_id == TelemetrySignal::Metrics.topic_id()
            && r.rows == 1
            && matches!(
                r.outcome,
                ObjectDisposition::Selected {
                    first_offset: 0,
                    next_offset: 1,
                    ..
                }
            )
    ));
    assert_eq!(
        (totals.pending, totals.unknown, totals.confirmed),
        (0, 0, 3)
    );
    assert_eq!((totals.refused, totals.best_effort_preempted), (2, 2));
    let mut expected = ObjectLossStats::default();
    expected.best_effort_export.preempted = 2;
    assert_eq!(writer.loss_stats(TelemetrySignal::Logs), expected);
    assert_eq!(
        writer.loss_stats(TelemetrySignal::Metrics),
        Default::default()
    );
    assert_eq!(writer.admission_stats(), Default::default());
    let resumed = one(&writer, now, 4);
    let shutdown = writer.shutdown();
    assert_eq!(shutdown.wait()?.confirmed, 4);
    assert_eq!(shutdown.loss_stats(TelemetrySignal::Logs), expected);
    confirmed(resumed, 2);
    assert_eq!(server.backend.snapshot()?.0.selections, 4);
    Ok(())
}
