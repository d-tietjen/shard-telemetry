//! Abrupt process loss around a real conditional request. The child may
//! neither create a local archive nor reopen one left behind by a prior run.
use super::*;
use shard_telemetry::ObjectWriterStartupFailure;

const ID: u128 = (1 << 100) + 71;

// The fixture has one listener for both owners. Give the takeover a distinct
// in-process destination key and capacity group while keeping the same archive.
fn independent_takeover(cfg: &ObjectWriterConfig) -> ObjectWriterConfig {
    let mut next = cfg.clone();
    let endpoint = next
        .destination
        .endpoint
        .as_deref()
        .expect("loopback endpoint");
    assert!(endpoint.contains("127.0.0.1"));
    next.destination.endpoint = Some(endpoint.replacen("127.0.0.1", "localhost", 1));
    next.capacity = Default::default();
    next
}

fn batch(writer: &ObjectWriter, now: u64, ordinal: u8, id: u128) -> Result<ObjectReceipt> {
    let mut b = mixed_batch(writer, now + u64::from(ordinal), 8 + ordinal);
    b.push_log(&OtlpLogEvent {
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
        writer.shutdown().wait()?;
        return Ok(());
    }
    if phase == "interrupt" {
        let writer = cfg.resume()?;
        let _pending = batch(&writer, now, 0, ID)?;
        // The parent kills this process while shutdown drains the partial wave.
        writer.shutdown().wait()?;
        return Err("writer completed despite the interruption gate".into());
    }
    cfg.max_age = Duration::from_millis(25);
    let writer = cfg.clone().resume()?;
    assert_eq!(writer.generation(), 3);
    assert!(batch(&writer, now, 1, ID).is_err(), "changed retry bytes");
    // A sparse admission reaches its age deadline with no subsequent traffic.
    confirmed(batch(&writer, now, 0, ID)?, 0);
    assert_eq!(writer.shutdown().wait()?.pending, 0);

    let writer = cfg.resume()?;
    assert_eq!(writer.generation(), 4);
    confirmed(batch(&writer, now, 0, ID)?, 0);
    assert_eq!(writer.stats().packs, 0);
    let one = batch(&writer, now, 1, ID + 1)?;
    let retry = batch(&writer, now, 1, ID + 1)?;
    assert!(batch(&writer, now, 0, ID).is_err(), "expired retry ID");
    let status = writer.shutdown().wait()?;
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
    assert!(rows == 0 || reader.is_read_only());
    reader.mark_ready()?;
    let logs = reader.query_native(&NativeQuery {
        tenant: "demo".into(),
        labels: Default::default(),
        terms: vec![],
        start_timestamp_unix_nanos: None,
        end_timestamp_unix_nanos: None,
        limit: u32::try_from(rows.max(10))?,
        direction: NativeQueryDirection::OldestFirst,
    })?;
    let mut spans = reader.query_traces(&TraceQuery {
        tenant: "demo".into(),
        limit: rows.max(10),
        ..Default::default()
    })?;
    let mut points = reader.query_metrics(&MetricQuery {
        tenant: "demo".into(),
        limit: rows.max(10),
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
    assert!(rows == 0 || after.payload_gets > before.payload_gets);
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
    assert_eq!((init.puts, init.fences, init.selections), (7, 4, 0));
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
    assert_eq!((final_state.selections, final_state.fences), (6, 13));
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
    let takeover_cfg = independent_takeover(&cfg);
    server.backend.hide_current.store(true, Ordering::Release);
    assert!(takeover_cfg.clone().resume().is_err());
    closing::await_release(&takeover_cfg.capacity);
    assert_eq!(server.backend.snapshot()?.0.puts, original.puts);
    // Only the first CURRENT is rotated. All previous payloads remain selected.
    server
        .backend
        .fail_fence
        .store(original.fences + 2, Ordering::Release);
    assert!(takeover_cfg.clone().resume().is_err());
    closing::await_release(&takeover_cfg.capacity);
    assert_eq!(server.backend.snapshot()?.0.fences, original.fences + 1);
    check(&server, now, 1)?;
    let next = takeover_cfg.resume()?;
    assert_eq!(next.generation(), 3);
    let stale = batch(&old, now, 1, ID + 1)?;
    old.shutdown().wait()?;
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
    next.shutdown().wait()?;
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
    let next = independent_takeover(&cfg).resume();
    server.backend.release.notify_one();
    let next = next?;
    let before = old.shutdown().wait()?;
    assert_eq!(
        (before.confirmed, before.pending),
        ((ordinal - 1) as u64, 0)
    );
    assert_eq!(pending.wait().len(), 3);
    assert_eq!(server.backend.snapshot()?.0.selections, ordinal - 1);
    let retry = batch(&next, now, 0, ID)?;
    let after = next.shutdown().wait()?;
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
    writer.shutdown().wait()?;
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
    assert_eq!(writer.shutdown().wait()?.packs, 0);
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
    first.shutdown().wait()?;
    confirmed(pending, 0);
    let before = server.backend.snapshot()?.0;
    server.backend.rewrite_current(|v| {
        v["object_writer"]["owners"] = 2.into();
    })?;
    let error = cfg.clone().resume().err().expect("wrong owner count");
    assert_eq!(
        error.object_writer_startup_failure(),
        Some(ObjectWriterStartupFailure::ReconcileOwnership)
    );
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

fn startup_outcomes() -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let cfg = config(server.config.clone());
    server.backend.offline.store(true, Ordering::Release);
    let offline = cfg.clone().open().err().expect("offline preflight");
    assert_eq!(
        offline.object_writer_startup_failure(),
        Some(ObjectWriterStartupFailure::RetryablePreflight)
    );
    assert!(offline.is_backend_unavailable());
    assert_eq!(server.backend.snapshot()?.0.fences, 0);
    closing::await_release(&cfg.capacity);
    server.backend.offline.store(false, Ordering::Release);

    server.backend.fail_fence.store(2, Ordering::Release);
    let partial = cfg.clone().open().err().expect("second fence failed");
    assert_eq!(
        partial.object_writer_startup_failure(),
        Some(ObjectWriterStartupFailure::ReconcileOwnership)
    );
    assert_eq!(server.backend.snapshot()?.0.fences, 1);
    closing::await_release(&cfg.capacity);
    let writer = cfg.clone().resume()?;

    let active = cfg.clone().resume().err().expect("active destination");
    assert_eq!(
        active.object_writer_startup_failure(),
        Some(ObjectWriterStartupFailure::RetryablePreflight)
    );
    assert!(active.is_backend_unavailable());
    writer.shutdown().wait()?;

    let existing = cfg.open().err().expect("existing archive");
    assert_eq!(
        existing.object_writer_startup_failure(),
        Some(ObjectWriterStartupFailure::InvalidConfiguration)
    );
    assert!(existing.is_bad_request());
    Ok(())
}

fn rejected_upload(now: u64) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let mut cfg = config(server.config.clone());
    cfg.seal_bytes = 1;
    let keyed = |writer: &ObjectWriter, observed: u64| -> Result<ObjectReceipt> {
        let mut batch = writer.batch("demo")?;
        batch.push_log(&OtlpLogEvent {
            timestamp_unix_nanos: now,
            observed_timestamp_unix_nanos: observed,
            message: "request".into(),
            ..Default::default()
        })?;
        Ok(batch.submit_with_id(ID)?)
    };
    cfg.clone().open()?.shutdown().wait()?;
    let initial = server.backend.snapshot()?.0;
    let first = cfg.clone().resume()?;
    let baseline_heads = server.backend.snapshot()?.0.heads - initial.heads;
    for _ in 0..3 {
        server.backend.fail_upload.store(true, Ordering::Release);
        let failed = keyed(&first, now)?.wait();
        assert_eq!(failed.len(), 1);
        assert!(matches!(failed[0].outcome, ObjectDisposition::Refused(_)));
    }
    confirmed(one(&first, now, 1), 0);
    first.shutdown().wait()?;
    let before = server.backend.snapshot()?.0;
    let writer = cfg.resume()?;
    let takeover = server.backend.snapshot()?.0.heads - before.heads;
    let (keys, bytes) = server.backend.unconfirmed()?;
    assert_eq!(keys, 15);
    assert_eq!(takeover, baseline_heads + keys);
    eprintln!(
        "Three interrupted attempts left {keys} keys in {bytes} bytes, takeover used {takeover} HEADs"
    );
    assert!(keyed(&writer, now + 1).is_err());
    confirmed(keyed(&writer, now)?, 1);
    writer.shutdown().wait()?;
    let traffic = server.backend.snapshot()?.0;
    assert_eq!(
        (
            traffic.selections,
            traffic.payload_puts,
            traffic.payload_gets
        ),
        (2, 5, 0)
    );
    assert_eq!(server.backend.unconfirmed()?.0, keys);
    Ok(())
}

// A failed conditional create after the first CURRENT used to strand a fresh
// archive: open refused the prefix and resume refused the missing suffix.
fn partial_initialization(now: u64, failed_fence: usize, use_resume: bool) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let mut cfg = config(server.config.clone());
    cfg.seal_bytes = 1;
    server
        .backend
        .fail_fence
        .store(failed_fence, Ordering::Release);
    assert!(cfg.clone().open().is_err());
    closing::await_release(&cfg.capacity);
    let partial = server.backend.snapshot()?.0;
    assert_eq!(partial.fences, failed_fence - 1);
    assert_eq!(partial.selections, 0);
    let writer = if use_resume {
        cfg.clone().resume()?
    } else {
        cfg.clone().open()?
    };
    assert_eq!(writer.generation(), 2);
    confirmed(batch(&writer, now, 0, ID)?, 0);
    writer.shutdown().wait()?;
    let selected = server.backend.snapshot()?.0;
    assert_eq!(selected.selections, 3);
    assert!(
        cfg.clone().open().is_err(),
        "completed archive reopened as fresh"
    );
    closing::await_release(&cfg.capacity);
    let resumed = cfg.clone().resume()?;
    assert_eq!(resumed.generation(), 3);
    confirmed(batch(&resumed, now, 0, ID)?, 0);
    assert_eq!(resumed.shutdown().wait()?.packs, 0);
    check(&server, now, 1)
}

// A fence request can leave after the client reports an error. The old
// conditional write must lose after another opener activates the anchor.
fn delayed_initialization(now: u64) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let mut cfg = config(server.config.clone());
    cfg.seal_bytes = 1;
    server.backend.fail_fence.store(2, Ordering::Release);
    assert!(cfg.clone().open().is_err());
    closing::await_release(&cfg.capacity);
    assert_eq!(server.backend.snapshot()?.0.fences, 1);
    server
        .backend
        .defer_next_fence
        .store(true, Ordering::Release);
    assert!(cfg.clone().open().is_err());
    closing::await_release(&cfg.capacity);
    assert!(server.backend.offline.load(Ordering::Acquire));
    server.backend.offline.store(false, Ordering::Release);
    let writer = cfg.clone().open()?;
    assert_eq!(writer.generation(), 2);
    server.backend.deliver_deferred_fence(false)?;
    confirmed(batch(&writer, now, 0, ID)?, 0);
    writer.shutdown().wait()?;
    let resumed = cfg.resume()?;
    confirmed(batch(&resumed, now, 0, ID)?, 0);
    assert_eq!(resumed.shutdown().wait()?.packs, 0);
    check(&server, now, 1)
}

pub(super) fn exercise(now: u64) -> Result<()> {
    startup_outcomes()?;
    for failed_fence in 2..=4 {
        for use_resume in [false, true] {
            partial_initialization(now, failed_fence, use_resume)?;
        }
    }
    delayed_initialization(now)?;
    lost_journal_reply(now)?;
    for payload in [false, true] {
        delayed_write(now, payload)?;
    }
    for remove_entry in [false, true] {
        inherited_receipt(now, remove_entry)?;
    }
    for populated in [false, true] {
        reader_before_replay(now, populated, false)?;
        reader_before_replay(now, populated, true)?;
    }
    page_boundary(now)?;
    rejected_upload(now)?;
    invalid_position(now)?;
    replay_shared_group(now)?;
    replay_with_fresh_spans(now)?;
    for ordinal in 1..=3 {
        delayed_compare(now, ordinal)?;
    }
    for phase in [Interrupt::Upload, Interrupt::Selection, Interrupt::Reply] {
        interrupt(now, phase)?;
    }
    takeover(now)
}

fn keyed_log(writer: &ObjectWriter, now: u64, line: &str) -> Result<ObjectReceipt> {
    let mut fill = writer.batch("demo")?;
    fill.push_log(&OtlpLogEvent {
        timestamp_unix_nanos: now,
        message: line.into(),
        ..Default::default()
    })?;
    Ok(fill.submit_with_id(ID)?)
}

// A claim delayed before its conditional write has never bound an ID. A
// payload delayed after the claim has. Both must lose their old selection.
fn delayed_write(now: u64, payload: bool) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let mut cfg = config(server.config.clone());
    cfg.seal_bytes = 1;
    let old = cfg.clone().open()?;
    let gate = if payload {
        &server.backend.hold_payload
    } else {
        &server.backend.hold_claim
    };
    gate.store(true, Ordering::Release);
    let first = keyed_log(&old, now, "original")?;
    server.waiting.recv_timeout(Duration::from_secs(10))?;
    let start = server.backend.snapshot()?.0;
    let next = independent_takeover(&cfg).resume()?;
    let regular_heads = server.backend.snapshot()?.0.heads - start.heads;
    if payload {
        assert!(keyed_log(&next, now, "different").is_err());
        confirmed(keyed_log(&next, now, "original")?, 0);
    }
    next.shutdown().wait()?;
    server.backend.release.notify_one();
    old.shutdown().wait()?;
    assert!(!matches!(
        first.wait()[0].outcome,
        ObjectDisposition::Selected { .. }
    ));
    let before = server.backend.snapshot()?.0;
    let writer = cfg.resume()?;
    if payload {
        assert!(
            server.backend.delayed_payload_accounted(),
            "lost exact ownership of the late payload"
        );
        let after = server.backend.snapshot()?.0;
        let (keys, bytes) = server.backend.unconfirmed()?;
        assert_eq!(keys, 5);
        assert_eq!(after.heads - before.heads, regular_heads + 5);
        assert_eq!(after.payload_gets, 0);
        eprintln!(
            "Takeover with five delayed keys used {} HEADs and {bytes} bytes in retirement records",
            after.heads - before.heads
        );
        confirmed(keyed_log(&writer, now, "original")?, 0);
        assert_eq!(writer.stats().packs, 0);
        confirmed(one(&writer, now, 1), 1);
        assert_eq!(server.backend.unconfirmed()?.0, 0);
        assert!(server.backend.delayed_payload_accounted());
    } else {
        confirmed(keyed_log(&writer, now, "different")?, 0);
    }
    writer.shutdown().wait()?;
    assert_eq!(
        server.backend.snapshot()?.0.selections,
        if payload { 2 } else { 1 }
    );
    Ok(())
}

// A journal can commit even when its PUT reply is lost. The preceding
// CURRENT claim must reserve its ID before that request leaves the writer.
fn lost_journal_reply(now: u64) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let mut cfg = config(server.config.clone());
    cfg.seal_bytes = 1;
    cfg.transport.max_retries = 1;
    let old = cfg.clone().open()?;
    server
        .backend
        .defer_next_control
        .store(true, Ordering::Release);
    server
        .backend
        .lose_next_journal_ack
        .store(true, Ordering::Release);
    let refused = keyed_log(&old, now, "original")?.wait();
    assert_eq!(refused.len(), 1);
    assert!(matches!(refused[0].outcome, ObjectDisposition::Refused(_)));
    assert!(server.backend.offline.load(Ordering::Acquire));
    server.backend.offline.store(false, Ordering::Release);
    let journal = server.backend.reserved_journal_claim()?;
    assert_eq!(old.shutdown().wait()?.confirmed, 0);

    let resumed = cfg.resume()?;
    assert_eq!(server.backend.reserved_journal_claim()?, journal);
    confirmed(keyed_log(&resumed, now, "original")?, 0);
    confirmed(keyed_log(&resumed, now, "original")?, 0);
    assert_eq!(server.backend.snapshot()?.0.selections, 1);
    resumed.shutdown().wait()?;
    Ok(())
}

fn trace(writer: &ObjectWriter, now: u64) -> Result<ObjectReceipt> {
    let mut fill = writer.batch("demo")?;
    let mut span = typed_span(now);
    span.span_id = SpanId::from_bytes([31; 8])?;
    fill.push_span(OtlpSpanEvent::from_durable(&span)?)?;
    Ok(fill.submit_with_id(ID + 1)?)
}

// A detached reader must see only the last selected root. Opening and
// draining cannot acquire, recover or delete a writer's retry state.
fn reader_before_replay(now: u64, populated: bool, rejected: bool) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let mut cfg = config(server.config.clone());
    cfg.seal_bytes = 1;
    let writer = cfg.clone().open()?;
    if populated {
        confirmed(batch(&writer, now, 0, ID)?, 0);
    }
    let rows = usize::from(populated);
    if rejected {
        server.backend.fail_upload.store(true, Ordering::Release);
        assert!(matches!(
            trace(&writer, now + 1)?.wait()[0].outcome,
            ObjectDisposition::Refused(_)
        ));
        writer.shutdown().wait()?;
        check(&server, now, rows)?;
    } else {
        server.backend.delay_selection.store(1, Ordering::Release);
        let receipt = trace(&writer, now + 1)?;
        server.waiting.recv_timeout(Duration::from_secs(10))?;
        let during = (|| -> Result<()> {
            check(&server, now, rows)?;
            let before = server.backend.snapshot()?.0;
            server
                .backend
                .fail_fence
                .store(before.fences + 2, Ordering::Release);
            assert!(independent_takeover(&cfg).resume().is_err());
            assert_eq!(server.backend.snapshot()?.0.fences, before.fences + 1);
            check(&server, now, rows)?;
            independent_takeover(&cfg).resume()?.shutdown().wait()?;
            Ok(())
        })();
        server.backend.release.notify_one();
        writer.shutdown().wait()?;
        during?;
        assert!(!matches!(
            receipt.wait()[0].outcome,
            ObjectDisposition::Selected { .. }
        ));
    }
    let next = cfg.resume()?;
    assert!(trace(&next, now + 2).is_err());
    confirmed(trace(&next, now + 1)?, rows as u64);
    next.shutdown().wait()?;
    Ok(())
}

fn inherited_receipt(now: u64, remove: bool) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let mut cfg = config(server.config.clone());
    cfg.seal_bytes = 1;
    let writer = cfg.clone().open()?;
    confirmed(keyed_log(&writer, now, "selected")?, 0);
    server.backend.delay_selection.store(1, Ordering::Release);
    let tail = one(&writer, now, 1);
    server.waiting.recv_timeout(Duration::from_secs(10))?;
    server.backend.rewrite_current(|v| {
        let slot = &mut v["object_writer"]["entries"][0];
        if !slot.is_null() {
            if remove {
                *slot = serde_json::Value::Null;
            } else {
                slot["selected"] = serde_json::Value::Null;
            }
        }
    })?;
    let before = server.backend.snapshot()?.0;
    let recovery = independent_takeover(&cfg).resume();
    let after = server.backend.snapshot()?.0;
    server.backend.release.notify_one();
    writer.shutdown().wait()?;
    assert!(!matches!(
        tail.wait()[0].outcome,
        ObjectDisposition::Selected { .. }
    ));
    assert!(recovery.is_err(), "lost inherited acknowledgement");
    assert_eq!((before.puts, before.deletes), (after.puts, after.deletes));
    Ok(())
}

fn page_boundary(now: u64) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    server.backend.allow_catalog_history();
    let mut cfg = config(server.config.clone());
    cfg.seal_bytes = 1;
    let mut writer = cfg.clone().open()?;
    for n in 0..129u8 {
        let id = ID + u128::from(n);
        let selected = batch(&writer, now, n, id)?.wait();
        assert_eq!(selected.len(), 3);
        for row in &selected {
            let sequence = u64::from(n);
            assert_eq!(
                row.outcome,
                ObjectDisposition::Selected {
                    group_sequence: sequence,
                    first_offset: sequence,
                    next_offset: sequence + 1,
                }
            );
        }
        if n >= 126 {
            assert_eq!(writer.shutdown().wait()?.pending, 0);
            writer = cfg.clone().resume()?;
            let mut original = selected;
            let mut repeated = batch(&writer, now, n, id)?.wait();
            original.sort_by_key(|row| row.partition);
            repeated.sort_by_key(|row| row.partition);
            assert_eq!(original, repeated);
            assert_eq!(writer.stats().packs, 0);
        }
    }
    writer.shutdown().wait()?;
    let before = server.backend.snapshot()?.0;
    assert_eq!(
        (before.selections, before.payload_puts, before.payload_gets),
        (387, 387, 0)
    );
    check(&server, now, 129)?;
    eprintln!(
        "Three signals crossed groups 127-129 at {} peak fixture bytes",
        server.backend.snapshot()?.0.peak_stored_bytes
    );
    Ok(())
}

// A completed retry still carries its original input slot. Only the two
// new spans participate in identity checks and encoding of the second seal.
fn replay_with_fresh_spans(now: u64) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let cfg = config(server.config.clone());
    let first = cfg.clone().open()?;
    let original = batch(&first, now, 0, ID)?;
    first.shutdown().wait()?;
    confirmed(original, 0);
    let next = cfg.resume()?;
    let replay = batch(&next, now, 0, ID)?;
    let second = batch(&next, now, 1, ID + 1)?;
    let third = batch(&next, now, 2, ID + 2)?;
    let status = next.shutdown().wait()?;
    confirmed(replay, 0);
    confirmed(second, 1);
    confirmed(third, 2);
    assert_eq!((status.packs, status.pending, status.refused), (3, 0, 0));
    check(&server, now, 3)
}
