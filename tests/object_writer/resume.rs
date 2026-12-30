//! Abrupt process loss around a real conditional request. The child may
//! neither create a local archive nor reopen one left behind by a prior run.
use super::*;

const ID: u128 = (1 << 100) + 71;

fn batch(writer: &ObjectWriter, now: u64, ordinal: u8, id: u128) -> Result<ObjectReceipt> {
    let mut b = mixed_batch(writer, now + u64::from(ordinal), 8 + ordinal);
    b.push_log(OtlpLogEvent {
        timestamp_unix_nanos: now + u64::from(ordinal),
        message: format!("checkout {ordinal}").into(),
        trace_id: Some(TraceId::from_bytes([7; 16])?),
        span_id: Some(SpanId::from_bytes([8 + ordinal; 8])?),
        ..Default::default()
    })?;
    Ok(b.submit_with_id(id)?)
}

pub(super) fn restricted_writer(phase: &str, s3: S3ObjectStoreConfig, now: u64) -> Result<()> {
    let mut cfg = config(s3);
    if phase == "initialize" {
        let writer = cfg.open()?;
        assert_eq!(writer.generation(), 1);
        writer.shutdown()?;
        return Ok(());
    }
    if phase == "interrupt" {
        let writer = cfg.resume()?;
        let _pending = batch(&writer, now, 0, ID)?;
        // The parent kills this process while shutdown drains the partial wave.
        writer.shutdown()?;
        return Err("writer completed despite the interruption gate".into());
    }
    cfg.max_age = Duration::from_millis(25);
    let writer = cfg.clone().resume()?;
    assert_eq!(writer.generation(), 3);
    assert!(batch(&writer, now, 1, ID).is_err(), "changed retry bytes");
    // A sparse admission reaches its age deadline with no subsequent traffic.
    confirmed(batch(&writer, now, 0, ID)?, 0);
    assert_eq!(writer.shutdown()?.pending, 0);

    let writer = cfg.resume()?;
    assert_eq!(writer.generation(), 4);
    confirmed(batch(&writer, now, 0, ID)?, 0);
    assert_eq!(writer.stats().packs, 0);
    let one = batch(&writer, now, 1, ID + 1)?;
    let retry = batch(&writer, now, 1, ID + 1)?;
    assert!(batch(&writer, now, 0, ID).is_err(), "expired retry ID");
    let status = writer.shutdown()?;
    confirmed(one, 1);
    confirmed(retry, 1);
    assert_eq!((status.pending, status.packs), (0, 3));
    Ok(())
}

fn check(server: &endpoint::Server, now: u64, rows: usize) -> Result<()> {
    let before = server.backend.snapshot()?.0;
    let root = std::env::temp_dir().join(format!("object-resume-{}-{now}", std::process::id()));
    std::fs::create_dir(&root)?;
    let cfg = EmbeddedTelemetryConfig::bounded(
        &root,
        Duration::from_secs(3600),
        EmbeddedEvictionPolicy::OffloadToS3(server.config.clone()),
    )
    .with_memory_profile(EmbeddedMemoryProfile::Reader, 256 << 20);
    let reader = EmbeddedTelemetryRuntime::open(cfg)?;
    assert!(reader.is_read_only());
    reader.mark_ready()?;
    let logs = reader.query_native(&NativeQuery {
        tenant: "demo".into(),
        labels: Default::default(),
        terms: vec![],
        start_timestamp_unix_nanos: None,
        end_timestamp_unix_nanos: None,
        limit: 10,
        direction: NativeQueryDirection::OldestFirst,
    })?;
    let mut spans = reader.query_traces(&TraceQuery {
        tenant: "demo".into(),
        limit: 10,
        ..Default::default()
    })?;
    let mut points = reader.query_metrics(&MetricQuery {
        tenant: "demo".into(),
        limit: 10,
        ..Default::default()
    })?;
    assert_eq!((logs.len(), spans.len(), points.len()), (rows, rows, rows));
    spans.sort_by_key(|s| s.record_ref.offset.get());
    points.sort_by_key(|p| p.record_ref.offset.get());
    for i in 0..rows {
        assert_eq!(logs[i].line, format!("checkout {i}"));
        assert_eq!(logs[i].timestamp_unix_nanos, (now + i as u64) as i64);
        assert_eq!(spans[i].record_ref.offset.get(), i as u64);
        assert_eq!(spans[i].start_time_unix_nanos, now + i as u64);
        assert_eq!(spans[i].name.as_ref(), "embedded span");
        assert_eq!(spans[i].duration_nanos, 1);
        assert_eq!(spans[i].trace_id, TraceId::from_bytes([7; 16])?);
        assert_eq!(spans[i].span_id, SpanId::from_bytes([8 + i as u8; 8])?);
        assert_eq!(points[i].record_ref.offset.get(), i as u64);
        assert_eq!(points[i].timestamp_unix_nanos, now + i as u64);
        assert_eq!(points[i].identity.name.as_ref(), "queued");
        assert_eq!(
            points[i].value,
            MetricValue::Gauge(NumberValue::Integer(42))
        );
    }
    reader.drain()?;
    drop(reader);
    std::fs::remove_dir_all(root)?;
    let after = server.backend.snapshot()?.0;
    assert!(after.payload_gets > before.payload_gets);
    assert_eq!((after.puts, after.deletes), (before.puts, before.deletes));
    Ok(())
}

#[derive(Clone, Copy, Debug)]
enum Interrupt {
    Upload,
    Selection,
    Reply,
}

fn interrupt(now: u64, phase: Interrupt) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior {
        hold_upload: matches!(phase, Interrupt::Upload),
        ..Default::default()
    })?;
    let cfg = config(server.config.clone());
    assert!(cfg.clone().resume().is_err());
    assert_eq!(server.backend.snapshot()?.0.puts, 0);
    assert!(restricted("initialize", &server, now).status()?.success());
    let init = server.backend.snapshot()?.0;
    assert_eq!((init.puts, init.fences, init.selections), (6, 3, 0));
    match phase {
        Interrupt::Upload => {}
        Interrupt::Selection => server
            .backend
            .hold_before_select
            .store(true, Ordering::Release),
        Interrupt::Reply => server
            .backend
            .hold_after_select
            .store(true, Ordering::Release),
    }
    let mut worker = restricted("interrupt", &server, now).spawn()?;
    let arrived = server.waiting.recv_timeout(Duration::from_secs(10));
    let killed = worker.kill();
    let exit = worker.wait()?;
    server.backend.release.notify_one();
    arrived?;
    killed?;
    assert!(!exit.success());
    let interrupted = server.backend.snapshot()?.0;
    assert_eq!(
        interrupted.selections,
        usize::from(matches!(phase, Interrupt::Reply))
    );
    assert!(restricted("replay", &server, now).status()?.success());
    let final_state = server.backend.snapshot()?.0;
    assert_eq!((final_state.selections, final_state.fences), (6, 12));
    assert_eq!(
        final_state.payload_gets, 0,
        "recovery fetched an archived payload"
    );
    check(&server, now, 2)?;
    eprintln!(
        "{phase:?}: interrupted drain after {} selections, two resumes, six rows verified",
        interrupted.selections
    );
    Ok(())
}

fn takeover(now: u64) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let cfg = config(server.config.clone());
    let old = cfg.clone().open()?;
    let first = batch(&old, now, 0, ID)?;
    old.flush()?;
    confirmed(first, 0);
    let original = server.backend.snapshot()?.0;
    server.backend.hide_current.store(true, Ordering::Release);
    assert!(cfg.clone().resume().is_err());
    assert_eq!(server.backend.snapshot()?.0.puts, original.puts);
    // Only the first CURRENT is rotated. All previous payloads remain selected.
    server
        .backend
        .fail_fence
        .store(original.fences + 2, Ordering::Release);
    assert!(cfg.clone().resume().is_err());
    assert_eq!(server.backend.snapshot()?.0.fences, original.fences + 1);
    check(&server, now, 1)?;
    let next = cfg.resume()?;
    assert_eq!(next.generation(), 3);
    let stale = batch(&old, now, 1, ID + 1)?;
    old.shutdown()?;
    let failures = stale.wait();
    assert_eq!(failures.len(), 3);
    assert!(
        failures
            .iter()
            .all(|r| matches!(r.outcome, ObjectDisposition::Refused(_)))
    );
    assert_eq!(
        server.backend.snapshot()?.0.payload_puts,
        original.payload_puts
    );
    let retry = batch(&next, now, 0, ID)?;
    next.shutdown()?;
    confirmed(retry, 0);
    check(&server, now, 1)
}

// Stop a real compare in the fixture after it left a live old owner.
// Its prefix is already selected. The takeover must prevent the delayed
// suffix from landing, even when its immutable objects were uploaded.
fn delayed_compare(now: u64, ordinal: usize) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let mut cfg = config(server.config.clone());
    cfg.max_age = Duration::from_millis(25);
    let old = cfg.clone().open()?;
    server
        .backend
        .delay_selection
        .store(ordinal, Ordering::Release);
    let pending = batch(&old, now, 0, ID)?;
    server.waiting.recv_timeout(Duration::from_secs(10))?;
    let next = cfg.resume();
    server.backend.release.notify_one();
    let next = next?;
    let before = old.shutdown()?;
    assert_eq!(
        (before.confirmed, before.pending),
        ((ordinal - 1) as u64, 0)
    );
    assert_eq!(pending.wait().len(), 3);
    assert_eq!(server.backend.snapshot()?.0.selections, ordinal - 1);
    let retry = batch(&next, now, 0, ID)?;
    let after = next.shutdown()?;
    confirmed(retry, 0);
    assert_eq!((after.confirmed, after.pending), (3, 0));
    let traffic = server.backend.snapshot()?.0;
    assert_eq!(
        (
            traffic.selections,
            traffic.payload_puts,
            traffic.payload_gets
        ),
        (3, 4, 0)
    );
    check(&server, now, 1)
}

fn replay_shared_group(now: u64) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let cfg = config(server.config.clone());
    let writer = cfg.clone().open()?;
    let first = one(&writer, now, 0);
    let submitted = batch(&writer, now + 1, 0, ID)?;
    let last = one(&writer, now, 2);
    writer.flush()?;
    confirmed(first, 0);
    confirmed(last, 2);
    let mut original = submitted.wait();
    original.sort_by_key(|r| r.partition);
    assert_eq!(original.len(), 3);
    for row in &original {
        let offset = u64::from(row.partition.topic_id == TelemetrySignal::Logs.topic_id());
        assert_eq!(
            row.outcome,
            ObjectDisposition::Selected {
                group_sequence: 0,
                first_offset: offset,
                next_offset: offset + 1,
            }
        );
    }
    // Later unkeyed groups must preserve this exact original subrange.
    let tail = one(&writer, now, 3);
    writer.shutdown()?;
    confirmed(tail, 3);
    let before = server.backend.snapshot()?.0;
    let writer = cfg.resume()?;
    let resumed = server.backend.snapshot()?.0;
    assert_eq!(
        (resumed.puts - before.puts, resumed.fences - before.fences),
        (3, 3)
    );
    assert_eq!(resumed.payload_gets, 0);
    eprintln!(
        "One-owner restart used {} metadata GETs and three conditional PUTs",
        resumed.gets - before.gets
    );
    let replay = batch(&writer, now + 1, 0, ID)?;
    assert_eq!(writer.shutdown()?.packs, 0);
    let mut repeated = replay.wait();
    repeated.sort_by_key(|r| r.partition);
    assert_eq!(repeated, original);
    let after = server.backend.snapshot()?.0;
    assert_eq!((after.puts, after.payload_gets), (resumed.puts, 0));
    Ok(())
}

fn invalid_position(now: u64) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let cfg = config(server.config.clone());
    let first = cfg.clone().open()?;
    let pending = batch(&first, now, 0, ID)?;
    first.shutdown()?;
    confirmed(pending, 0);
    let before = server.backend.snapshot()?.0;
    server.backend.rewrite_current(|v| {
        v["object_writer"]["owners"] = 2.into();
    })?;
    assert!(cfg.clone().resume().is_err());
    server.backend.rewrite_current(|v| {
        v["object_writer"]["owners"] = 1.into();
        v["object_writer"]["position"]["next_offset"] = 11.into();
    })?;
    assert!(cfg.clone().resume().is_err());
    server.backend.rewrite_current(|v| {
        v.as_object_mut()
            .expect("catalog pointer")
            .remove("object_writer");
    })?;
    assert!(cfg.resume().is_err());
    let after = server.backend.snapshot()?.0;
    assert_eq!(
        (after.puts, after.deletes, after.payload_gets),
        (before.puts, before.deletes, 0)
    );
    check(&server, now, 1)
}

fn rejected_upload(now: u64) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let mut cfg = config(server.config.clone());
    cfg.seal_bytes = 1;
    let keyed = |writer: &ObjectWriter, observed: u64| -> Result<ObjectReceipt> {
        let mut batch = writer.batch("demo")?;
        batch.push_log(OtlpLogEvent {
            timestamp_unix_nanos: now,
            observed_timestamp_unix_nanos: observed,
            message: "request".into(),
            ..Default::default()
        })?;
        Ok(batch.submit_with_id(ID)?)
    };
    let first = cfg.clone().open()?;
    server.backend.fail_upload.store(true, Ordering::Release);
    let failed = keyed(&first, now)?.wait();
    assert_eq!(failed.len(), 1);
    assert!(matches!(failed[0].outcome, ObjectDisposition::Refused(_)));
    confirmed(one(&first, now, 1), 0);
    first.shutdown()?;
    let writer = cfg.resume()?;
    assert!(keyed(&writer, now + 1).is_err());
    confirmed(keyed(&writer, now)?, 1);
    writer.shutdown()?;
    let traffic = server.backend.snapshot()?.0;
    assert_eq!(
        (
            traffic.selections,
            traffic.payload_puts,
            traffic.payload_gets
        ),
        (2, 3, 0)
    );
    Ok(())
}

pub(super) fn exercise(now: u64) -> Result<()> {
    rejected_upload(now)?;
    invalid_position(now)?;
    replay_shared_group(now)?;
    for ordinal in 1..=3 {
        delayed_compare(now, ordinal)?;
    }
    for phase in [Interrupt::Upload, Interrupt::Selection, Interrupt::Reply] {
        interrupt(now, phase)?;
    }
    takeover(now)
}
