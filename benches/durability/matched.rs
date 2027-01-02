//! Compare the same user-visible publication boundary on isolated loopback.
//! Keep one slot free so both writers seal at the caller's barrier.
use std::{path::Path, time::Instant};

use shard_telemetry::{
    EmbeddedEvictionPolicy, EmbeddedTelemetryRuntime, LOGS_TOPIC_ID, ObjectDisposition,
    ObjectReceipt, ObjectWriter, ObjectWriterConfig, ObjectWriterStats,
};

use super::{
    Args, Case, Result, TENANT, Trial, WRITER_BYTES, archive, endpoint::Server, json, local, log,
    peak_rss,
};

enum Writer {
    Wal(Box<EmbeddedTelemetryRuntime>),
    Object(Box<ObjectWriter>),
}

type Pending = Vec<(usize, usize, ObjectReceipt)>;

fn confirm(
    pending: &mut Pending,
    stats: ObjectWriterStats,
    end: usize,
    packs: usize,
) -> Result<()> {
    let expected = ObjectWriterStats {
        confirmed: end as u64,
        packs: packs as u64,
        ..Default::default()
    };
    if stats != expected {
        return Err(format!("incomplete publication {stats:?}").into());
    }
    for (first, next, receipt) in pending.drain(..) {
        if receipt.rows() != (next - first) as u64 {
            return Err("wrong admitted row count".into());
        }
        let reports = receipt.wait();
        let [part] = reports.as_slice() else {
            return Err("expected one log partition".into());
        };
        let selected = ObjectDisposition::Selected {
            group_sequence: (packs - 1) as u64,
            first_offset: first as u64,
            next_offset: next as u64,
        };
        if part.partition.topic_id != LOGS_TOPIC_ID
            || part.partition.partition_id.get() != 0
            || part.rows != (next - first) as u64
            || part.outcome != selected
        {
            return Err(format!("wrong selected range {part:?}").into());
        }
    }
    Ok(())
}

pub(super) fn run(args: &Args, case: Case, root: &Path, server: &Server) -> Result<Trial> {
    let policy = EmbeddedEvictionPolicy::OffloadToS3(server.config.clone());
    let writer = if case == Case::WalPublish {
        Writer::Wal(Box::new(local::ready(local::plan(
            args,
            root,
            policy.clone(),
        )?)?))
    } else {
        let mut cfg = ObjectWriterConfig::new(server.config.clone(), local::options(args));
        cfg.seal_bytes = cfg.buffers.slab_bytes * cfg.buffers.slabs_per_owner;
        Writer::Object(Box::new(cfg.open()?))
    };
    let (plan, submit) = match &writer {
        Writer::Wal(db) => (db.writer_plan().ok_or("missing WAL plan")?, "local-wal"),
        Writer::Object(w) => (w.plan(), "volatile"),
    };
    let charged = plan.charged_bytes();
    if charged > WRITER_BYTES
        || plan.owner_cpus.len() != 1
        || plan.slabs_per_owner != local::SLOTS
        || plan.slab_bytes != args.slab_kib << 10
    {
        return Err("writer placement or budget changed".into());
    }

    let mut trial = Trial::default();
    let mut pending = Pending::with_capacity(local::SLOTS - 1);
    let group_rows = (local::SLOTS - 1) * args.batch_rows;
    let (startup, _) = server.backend.snapshot()?;
    let start = Instant::now();
    let mut first = 0;
    let drain = loop {
        let end = (first + group_rows).min(args.rows);
        let group = first / group_rows;
        match &writer {
            Writer::Wal(db) => {
                local::append(
                    &mut trial,
                    db,
                    (first..end).map(log),
                    first,
                    args.batch_rows,
                    false,
                )?;
            }
            Writer::Object(w) => {
                for i in (first..end).step_by(args.batch_rows) {
                    let next = (i + args.batch_rows).min(end);
                    let events: Vec<_> = (i..next).map(log).collect();
                    let batch = trial.stages.time("admit", next - i, || -> Result<_> {
                        let mut fill = w.batch(TENANT)?;
                        for event in events {
                            fill.push_log(&event)?;
                        }
                        Ok(fill)
                    })?;
                    let receipt = trial
                        .stages
                        .time("queue-volatile", next - i, || batch.submit())?;
                    pending.push((i, next, receipt));
                }
                let expected = ObjectWriterStats {
                    pending: (end - first) as u64,
                    confirmed: first as u64,
                    packs: group as u64,
                    ..Default::default()
                };
                if w.stats() != expected {
                    return Err("admitted rows were not pending at the barrier".into());
                }
            }
        }
        if server.backend.snapshot()?.0.selections != group {
            return Err("unexpected catalog selection before barrier".into());
        }
        if end == args.rows {
            break Instant::now();
        }
        match &writer {
            Writer::Wal(db) => {
                trial
                    .stages
                    .time("publish-flush", end - first, || db.compact_retention())?;
            }
            Writer::Object(w) => {
                let stats = trial
                    .stages
                    .time("publish-flush", end - first, || w.flush())?;
                confirm(&mut pending, stats, end, group + 1)?;
            }
        }
        first = end;
    };

    let groups = args.rows.div_ceil(group_rows);
    let tail = args.rows - first;
    let settled = match writer {
        Writer::Wal(db) => {
            trial.stages.time("publish-drain", tail, || db.drain())?;
            let stats = db.publication_stats().ok_or("no publisher")?;
            if stats.published_groups != groups as u64
                || stats.failures != 0
                || stats.jobs != 0
                || stats.handoff_bytes != 0
                || stats.payload_bytes != 0
            {
                return Err(format!("incomplete WAL publication {stats:?}").into());
            }
            drop(db);
            local::wait_for_close(root)?;
            json!({
                "published_groups": stats.published_groups, "failures": stats.failures,
                "jobs": stats.jobs, "handoff_bytes": stats.handoff_bytes,
                "payload_bytes": stats.payload_bytes
            })
        }
        Writer::Object(w) => {
            let stats = trial
                .stages
                .time("publish-drain", tail, || w.shutdown().wait())?;
            confirm(&mut pending, stats, args.rows, groups)?;
            json!({
                "confirmed": stats.confirmed, "pending": stats.pending, "packs": stats.packs,
                "refused": stats.refused, "unknown": stats.unknown,
                "best_effort_preempted": stats.best_effort_preempted
            })
        }
    };
    let writer_peak = peak_rss()?;
    let (writes, selected) = server.backend.snapshot()?;
    let selected = selected.ok_or("no selection")?;
    if selected <= drain
        || writes.selections != groups
        || writes.payload_puts != groups
        || writes.payload_bytes == 0
        || writes.retries != 0
        || writes.failed_bytes != 0
        || writes.requests != writes.puts + writes.gets + writes.heads + writes.deletes
    {
        return Err(format!("unexpected loopback traffic {}", json!(writes)).into());
    }
    archive::verify_selected(args, root, policy, &mut trial)?;
    let (after, _) = server.backend.snapshot()?;
    if after.puts != writes.puts
        || after.deletes != writes.deletes
        || after.get_bytes <= writes.get_bytes
    {
        return Err("reader did not independently fetch the selected archive".into());
    }
    let elapsed = selected - start;
    trial.verified_rows = args.rows;
    trial.encoded_bytes = Some(writes.payload_bytes as u64);
    trial.details = json!({
        "backend": "bounded-loopback", "submit": submit, "archive_rows": args.rows,
        "managed_limit_bytes": WRITER_BYTES, "plan_bytes": charged,
        "writer_process_peak_bytes": writer_peak, "to_selection_ns": elapsed.as_nanos() as u64,
        "selected_rows_per_second": args.rows as f64 / elapsed.as_secs_f64(),
        "drain_to_selection_ns": (selected - drain).as_nanos() as u64, "drain_rows": tail,
        "publication_requests": writes.requests - startup.requests,
        "publication_put_bytes": writes.put_bytes - startup.put_bytes,
        "publication_get_bytes": writes.get_bytes - startup.get_bytes,
        "settled": settled, "writer": writes, "reader_requests": after.requests - writes.requests,
        "reader_bytes": after.get_bytes - writes.get_bytes
    });
    Ok(trial)
}
