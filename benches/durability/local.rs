//! Exercise the placed writer itself. A failed fill cannot submit a prefix
//! of that fill. Earlier independently acknowledged batches must survive.
use std::{
    fs::{self, File, TryLockError},
    io::{self, Write},
    path::Path,
    process,
    time::{Duration, Instant},
};

use shard_telemetry::{
    EmbeddedEvictionPolicy, EmbeddedTelemetryConfig, EmbeddedTelemetryRuntime as Runtime,
    EmbeddedWriterBatch, EmbeddedWriterConfig, EmbeddedWriterOptions, NativeQuery,
    NativeQueryDirection, OtlpLogEvent, WriterPlacement,
};

use super::{Args, Case, Event, RETENTION, Result, TENANT, Trial, WRITER_BYTES, child, json, log};

const INTERRUPTED: i32 = 73;
pub(super) const SLOTS: usize = 4;

pub(super) fn plan(
    args: &Args,
    root: &Path,
    policy: EmbeddedEvictionPolicy,
) -> Result<EmbeddedWriterConfig> {
    with_window(args, root, policy, RETENTION)
}

pub(super) fn options(args: &Args) -> EmbeddedWriterOptions {
    let mut options =
        EmbeddedWriterOptions::new(WRITER_BYTES, WriterPlacement::Automatic { max_cores: 1 });
    options.slabs_per_owner = SLOTS;
    options.slab_bytes = args.slab_kib << 10;
    options
}

fn with_window(
    args: &Args,
    root: &Path,
    policy: EmbeddedEvictionPolicy,
    window: Duration,
) -> Result<EmbeddedWriterConfig> {
    let mut cfg = EmbeddedTelemetryConfig::bounded(root.join("writer"), window, policy);
    cfg.store.append_linger = Duration::ZERO;
    let options = options(args);
    // A slot cannot exceed the configured per-shard append ceiling.
    // Larger benchmark slots still come out of the same managed budget.
    cfg.local_limits.max_batch_bytes = cfg.local_limits.max_batch_bytes.max(options.slab_bytes);
    cfg.local_limits.max_fetch_bytes = cfg.local_limits.max_fetch_bytes.max(options.slab_bytes);
    let writer = EmbeddedWriterConfig::from_config(cfg, options)?;
    if writer.plan().charged_bytes() > WRITER_BYTES || writer.plan().owner_cpus.len() != 1 {
        return Err("placement exceeded the requested budget".into());
    }
    Ok(writer)
}

pub(super) fn ready(cfg: EmbeddedWriterConfig) -> Result<Runtime> {
    let db = cfg.open()?;
    db.mark_ready()?;
    if db.is_read_only() {
        return Err("writer did not recover writable state".into());
    }
    Ok(db)
}

pub(super) fn verify(db: &Runtime, rows: usize) -> Result<()> {
    verify_at(db, rows, false)
}

fn verify_at(db: &Runtime, rows: usize, expired: bool) -> Result<()> {
    // Request an extra row to expose a duplicate at the very end.
    let got = db.query_native(&NativeQuery {
        tenant: TENANT.to_owned(),
        labels: Default::default(),
        terms: vec![],
        start_timestamp_unix_nanos: None,
        end_timestamp_unix_nanos: None,
        limit: u32::try_from(rows + 1)?,
        direction: NativeQueryDirection::OldestFirst,
    })?;
    if got.len() != rows {
        return Err(format!("read {} rows, expected {rows}", got.len()).into());
    }
    for (i, row) in got.iter().enumerate() {
        let expected = Event::new(i);
        let timestamp = if expired { i as u64 + 1 } else { expected.time };
        if row.timestamp_unix_nanos != timestamp as i64 || row.line != expected.render() {
            return Err(format!("changed or reordered log at {i}").into());
        }
    }
    Ok(())
}

fn submit(
    trial: &mut Trial,
    batch: EmbeddedWriterBatch<'_>,
    first: usize,
    count: usize,
    index: bool,
) -> Result<()> {
    let stage = if index {
        "submit-indexed"
    } else {
        "submit-local"
    };
    let ack = trial.stages.time(stage, count, || batch.submit(index))?;
    check_ack(&ack, first, count)
}

fn check_ack(
    ack: &shard_telemetry::NativeTelemetryAppendAck,
    first: usize,
    count: usize,
) -> Result<()> {
    let [part] = ack.partitions.as_slice() else {
        return Err("expected one ordered partition".into());
    };
    if part.topic_partition.topic_id != shard_telemetry::LOGS_TOPIC_ID
        || part.topic_partition.partition_id.get() != 0
        || part.first_offset != first as u64
        || part.last_offset + 1 != (first + count) as u64
    {
        return Err("writer acknowledged a different offset interval".into());
    }
    Ok(())
}

pub(super) fn append(
    trial: &mut Trial,
    db: &Runtime,
    events: impl Iterator<Item = OtlpLogEvent>,
    mut offset: usize,
    limit: usize,
    index: bool,
) -> Result<()> {
    let mut events = events.peekable();
    while events.peek().is_some() {
        let prepared: Vec<_> = events.by_ref().take(limit).collect();
        let n = prepared.len();
        let batch = trial.stages.time("admit", n, || -> Result<_> {
            let mut fill = db.writer_batch(TENANT)?;
            for event in prepared {
                fill.push_log(event)?;
            }
            Ok(fill)
        })?;
        submit(trial, batch, offset, n, index)?;
        offset += n;
    }
    Ok(())
}

// Only the final batch varies. Test the encoder's actual room independently
// of checkout pressure, keeping one successfully acknowledged prefix. A
// committed or ambiguous error must never be recorded as a refusal.
fn capacity(args: &Args, trial: &mut Trial, db: &Runtime) -> Result<()> {
    let probe = args.batch_rows.min(args.rows - 1);
    let prefix = args.rows - probe;
    append(trial, db, (0..prefix).map(log), 0, 64, true)?;
    let mut fill = db.writer_batch(TENANT)?;
    for i in prefix..args.rows {
        fill.push_log(log(i))?;
    }
    match trial
        .stages
        .time("submit-probe", probe, || fill.submit(true))
    {
        Ok(ack) => check_ack(&ack, prefix, probe)?,
        Err(e)
            if e.is_bad_request()
                && e.committed_source().is_none()
                && e.to_string() == shard_telemetry::TelemetryError::RecordTooLarge.to_string() =>
        {
            trial.refused = probe;
        }
        Err(e) => return Err(e.into()),
    }
    let retained = args.rows - trial.refused;
    verify(db, retained)?;
    trial.details = json!({"prefix":prefix,"probe_rows":probe,"probe_accepted":trial.refused==0});
    Ok(())
}

fn pressure(args: &Args, trial: &mut Trial, db: &Runtime) -> Result<()> {
    let mut held = Vec::with_capacity(SLOTS);
    for first in (0..args.rows).step_by(args.batch_rows) {
        let end = (first + args.batch_rows).min(args.rows);
        let events: Vec<_> = (first..end).map(log).collect();
        let n = events.len();
        let mut fill = db.writer_batch(TENANT)?;
        if held.len() == SLOTS {
            let event = events.into_iter().next().ok_or("empty batch")?;
            let Err(error) = trial.stages.time("refuse-full", 1, || fill.push_log(event)) else {
                return Err("a fifth simultaneous fill must be refused".into());
            };
            if !error.is_backend_unavailable()
                || error.committed_source().is_some()
                || !error.to_string().contains("no free slots")
                || fill.submit(true).is_ok()
            {
                return Err("slot refusal was ambiguous".into());
            }
            trial.refused += n;
        } else {
            trial.stages.time("admit-held", n, || -> Result<()> {
                for event in events {
                    fill.push_log(event)?;
                }
                Ok(())
            })?;
            held.push((fill, first, n));
        }
    }
    let peak = held.len();
    for (fill, first, n) in held {
        submit(trial, fill, first, n, true)?;
    }
    // A failure after a valid row must invalidate the entire unsubmitted batch.
    let mut abandoned = db.writer_batch(TENANT)?;
    abandoned.push_log(log(args.rows))?;
    let huge = OtlpLogEvent {
        message: "x".repeat(args.slab_kib << 10).into(),
        ..log(args.rows + 1)
    };
    if !abandoned.push_log(huge).is_err_and(|e| e.is_bad_request())
        || abandoned.submit(false).is_ok()
    {
        return Err("failed fill unexpectedly committed".into());
    }
    trial.details = json!({"peak_fills":peak,"slot_limit":SLOTS, "refused_fills":args.rows.div_ceil(args.batch_rows)-peak,
        "failed_fill_check":true});
    Ok(())
}

// Detached publishers can release the directory after the last runtime handle.
pub(super) fn wait_for_close(root: &Path) -> Result<()> {
    let file = File::options()
        .read(true)
        .write(true)
        .open(root.join("writer/LOCK"))?;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match file.try_lock() {
            Ok(()) => return Ok(()),
            Err(TryLockError::WouldBlock) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(2));
            }
            Err(e) => return Err(e.into()),
        }
    }
}

pub(super) fn embedded(args: &Args, case: Case, root: &Path) -> Result<Trial> {
    let cfg = plan(args, root, EmbeddedEvictionPolicy::Delete)?;
    if case == Case::Retention {
        // The newest group is the recovery anchor. Seal an older group first
        // and prove it exists before appending the live comparison stream.
        let old = ready(with_window(
            args,
            root,
            EmbeddedEvictionPolicy::Delete,
            Duration::MAX,
        )?)?;
        append(
            &mut Trial::default(),
            &old,
            (0..args.rows).map(|i| OtlpLogEvent {
                timestamp_unix_nanos: i as u64 + 1,
                ..log(i)
            }),
            0,
            args.batch_rows,
            true,
        )?;
        verify_at(&old, args.rows, true)?;
        old.drain()?;
        drop(old);
        wait_for_close(root)?;
    }
    let db = ready(cfg.clone())?;
    let mut trial = Trial {
        details: json!({}),
        ..Trial::default()
    };
    if case == Case::Capacity {
        capacity(args, &mut trial, &db)?;
    } else if case == Case::Pressure {
        pressure(args, &mut trial, &db)?;
    } else {
        let first = if case == Case::Retention {
            args.rows
        } else {
            0
        };
        append(
            &mut trial,
            &db,
            (0..args.rows).map(log),
            first,
            args.batch_rows,
            case != Case::Local,
        )?;
    }
    let accepted = args.rows - trial.refused;
    if case == Case::Retention {
        let report = trial
            .stages
            .time("retention", accepted, || db.compact_retention())?;
        if report.retired_object_payload_bytes == 0 || report.retired_object_groups == 0 {
            return Err("retention did not reclaim any data".into());
        }
        trial.details = json!({"advanced_offsets":report.advanced_offsets,
            "retired_groups":report.retired_object_groups,"retired_bytes":report.retired_object_payload_bytes});
        db.drain()?;
    } else {
        trial
            .stages
            .time("checkpoint-drain", accepted, || db.drain())?;
    }
    drop(db);
    wait_for_close(root)?;
    // Widen the window again to distinguish removal from query-time filtering.
    let reader = if case == Case::Retention {
        ready(with_window(
            args,
            root,
            EmbeddedEvictionPolicy::Delete,
            Duration::MAX,
        )?)?
    } else {
        trial
            .stages
            .time("checkpoint-reopen", accepted, || ready(cfg))?
    };
    verify(&reader, accepted)?;
    reader.drain()?;
    trial.details["local_rows"] = json!(accepted);
    trial.details["expired"] = json!(if case == Case::Retention {
        args.rows
    } else {
        0
    });
    trial.verified_rows = accepted;
    Ok(trial)
}

pub(super) fn stop_after_ack(args: &Args) -> Result<()> {
    fs::create_dir("writer")?;
    let db = ready(plan(args, Path::new("."), EmbeddedEvictionPolicy::Delete)?)?;
    let mut trial = Trial::default();
    let prefix = args.rows - 1;
    append(
        &mut trial,
        &db,
        (0..prefix).map(log),
        0,
        args.batch_rows,
        false,
    )?;
    let mut uncommitted = db.writer_batch(TENANT)?;
    uncommitted.push_log(log(prefix))?;
    let mut stdout = io::stdout().lock();
    serde_json::to_writer(&mut stdout, &(trial.stages, super::peak_rss()?))?;
    stdout.flush()?;
    // Exercise WAL recovery without Drop, drain or any shutdown checkpoint.
    process::exit(INTERRUPTED)
}

pub(super) fn interrupted(args: &Args, root: &Path) -> Result<Trial> {
    let first = child(args, root)?
        .arg("--case")
        .arg("interrupt")
        .env("BENCH_STOP_AFTER_ACK", "1")
        .output()?;
    if first.status.code() != Some(INTERRUPTED) {
        return Err(format!(
            "interrupted writer failed: {}",
            String::from_utf8_lossy(&first.stderr)
        )
        .into());
    }
    let (stages, child_peak_bytes) = serde_json::from_slice(&first.stdout)?;
    let mut trial = Trial {
        stages,
        child_peak_bytes,
        ..Trial::default()
    };
    let cfg = plan(args, root, EmbeddedEvictionPolicy::Delete)?;
    let prefix = args.rows - 1;
    let db = trial
        .stages
        .time("replay-open", prefix, || ready(cfg.clone()))?;
    verify(&db, prefix)?;
    // Only the unsubmitted suffix needs to be offered again.
    let mut tail = db.writer_batch(TENANT)?;
    tail.push_log(log(prefix))?;
    submit(&mut trial, tail, prefix, 1, true)?;
    db.drain()?;
    drop(db);
    wait_for_close(root)?;
    let final_read = ready(cfg)?;
    verify(&final_read, args.rows)?;
    final_read.drain()?;
    trial.verified_rows = args.rows;
    trial.details = json!({"replayed_prefix":prefix, "unsubmitted":1,"local_rows":args.rows});
    Ok(trial)
}
