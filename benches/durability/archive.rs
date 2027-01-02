//! Measure the production placed writer and S3 adapter with an in-process
//! bounded fixture. Only the independently opened reader proves visibility.
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};
use shard_telemetry::{
    EmbeddedEvictionPolicy, EmbeddedMemoryProfile, EmbeddedTelemetryConfig,
    EmbeddedTelemetryRuntime, S3ObjectStore, TelemetryObjectStore,
};
use std::{
    path::Path,
    time::{Duration, Instant},
};

use super::{
    Args, Case, RETENTION, Result, Trial, WRITER_BYTES, endpoint::Server, json, local, log,
};

pub(super) fn isolated(args: &Args, case: Case, dir: &Path) -> Result<serde_json::Value> {
    let output = super::child(args, dir)?
        .env("TMPDIR", dir)
        .env("BENCH_LOOPBACK", "1")
        .env("AWS_SKIP_SIGNATURE", "true")
        .env("MALLOC_ARENA_MAX", "2")
        .arg("--case")
        .arg(
            clap::ValueEnum::to_possible_value(&case)
                .ok_or("case")?
                .get_name(),
        )
        .output()?;
    if !output.status.success() {
        return Err(format!(
            "isolated writer failed: {}",
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }
    Ok(serde_json::from_slice(&output.stdout)?)
}

pub(super) fn run(args: &Args, case: Case, root: &Path) -> Result<Trial> {
    let signing = AmazonS3Builder::from_env().get_config_value(&AmazonS3ConfigKey::SkipSignature);
    if signing.as_deref() != Some("true")
        || std::env::vars_os().any(|(k, _)| {
            k != "TMPDIR"
                && k != "BENCH_LOOPBACK"
                && k != "AWS_SKIP_SIGNATURE"
                && k != "MALLOC_ARENA_MAX"
        })
    {
        return Err("archive benchmark must use its isolated environment".into());
    }
    let server = Server::start(super::endpoint::Behavior {
        retry: case == Case::Retry,
        hold_upload: case.overlaps(),
        upload_delay: if case.overlaps() || matches!(case, Case::Delayed | Case::Serial) {
            Duration::from_millis(args.delay_ms)
        } else {
            Duration::ZERO
        },
    })?;
    if matches!(case, Case::WalPublish | Case::ObjectPublish) {
        return super::matched::run(args, case, root, &server);
    }
    let policy = EmbeddedEvictionPolicy::OffloadToS3(server.config.clone());
    let db = local::ready(local::plan(args, root, policy.clone())?)?;
    let mut trial = Trial::default();
    let mut delayed_rows = 0;
    let mut maintenance_ns = None;
    let start = Instant::now();
    let mut foreground = None;
    let acknowledged;
    if case.overlaps() || case == Case::Serial {
        let first = args.rows / 2;
        delayed_rows = first;
        local::append(
            &mut trial,
            &db,
            (0..first).map(log),
            0,
            args.batch_rows,
            true,
        )?;
        let control = std::thread::scope(|scope| -> Result<_> {
            let task = scope.spawn(|| -> Result<_> {
                let mut stages = super::Stages::default();
                let begin = Instant::now();
                stages.time("maintenance", first, || db.compact_retention())?;
                Ok((stages, begin.elapsed().as_nanos() as u64))
            });
            let mut job = Some(task);
            let mut finish = || -> Result<_> {
                job.take()
                    .ok_or("missing maintenance")?
                    .join()
                    .map_err(|_| "maintenance panicked")?
            };
            let completed = if case == Case::Serial {
                Some(finish()?)
            } else {
                server.waiting.recv_timeout(Duration::from_secs(10))?;
                None
            };
            let begin = Instant::now();
            server.backend.release.notify_one();
            local::append(
                &mut trial,
                &db,
                (first..args.rows).map(log),
                first,
                args.batch_rows,
                case != Case::LocalOverlap,
            )?;
            let end = Instant::now();
            let elapsed = match completed {
                Some(ns) => ns,
                None => finish()?,
            };
            let selection = server
                .backend
                .snapshot()?
                .1
                .ok_or("missing maintenance selection")?;
            if (selection >= begin) != case.overlaps() {
                return Err("maintenance and foreground ordering not demonstrated".into());
            }
            Ok((elapsed, (end - begin).as_nanos() as u64, end))
        })?;
        let (maintenance, ns) = control.0;
        trial.stages.include(maintenance)?;
        maintenance_ns = Some(ns);
        foreground = Some(control.1);
        acknowledged = control.2;
    } else {
        local::append(
            &mut trial,
            &db,
            (0..args.rows).map(log),
            0,
            args.batch_rows,
            true,
        )?;
        acknowledged = Instant::now();
    }
    // The maintenance task can outlive the final local acknowledgement.
    // Its join and the selection probe are outside the foreground interval.
    let (before, _) = server.backend.snapshot()?;
    if before.selections != usize::from(delayed_rows > 0) {
        return Err("unexpected early archive selection".into());
    }
    let barrier = Instant::now();
    trial
        .stages
        .time("publish-drain", args.rows - delayed_rows, || db.drain())?;
    let stats = db.publication_stats().ok_or("no publisher")?;
    if stats.peak_jobs == 0
        || stats.peak_jobs > stats.max_jobs
        || stats.peak_handoff_bytes > stats.max_handoff_bytes
        || stats.peak_payload_bytes > stats.max_payload_bytes
        || stats.jobs != 0
        || stats.payload_bytes != 0
        || stats.handoff_bytes != 0
        || stats.failures != 0
    {
        return Err("unbounded or incomplete publication".into());
    }
    let (writes, current) = server.backend.snapshot()?;
    let selected = current.ok_or("missing current selection")?;
    if (case == Case::Delayed
        && selected.duration_since(barrier) < Duration::from_millis(args.delay_ms))
        || selected <= barrier
        || writes.selections != before.selections + 1
        || writes.payload_bytes == 0
        || writes.retries != usize::from(case == Case::Retry)
        || writes.payload_puts != writes.selections + writes.retries
        || stats.published_groups != writes.selections as u64
    {
        return Err(format!("unexpected publication counts {}", json!(writes)).into());
    }
    // Keep both full readbacks outside the visibility interval. A writer
    // query may itself fetch archived bytes after the local drain.
    let check_started = Instant::now();
    local::verify(&db, args.rows)?;
    let check_elapsed = check_started.elapsed();
    drop(db);
    local::wait_for_close(root)?;
    let (verified, _) = server.backend.snapshot()?;
    if verified.puts != writes.puts || verified.deletes != writes.deletes {
        return Err("verification changed the archive".into());
    }
    verify_selected(args, root, policy, &mut trial)?;
    let (after, _) = server.backend.snapshot()?;
    if after.puts != writes.puts
        || after.deletes != writes.deletes
        || after.get_bytes <= verified.get_bytes
    {
        return Err("independent confirmation did not read from the selected archive".into());
    }
    let mut probes = None;
    if case == Case::Archive {
        // Replay the actual two object bodies on isolated keys. This times
        // one provider call each, excluding the job queue and pack assembly.
        let (_, payload, pointer) = server.backend.bodies()?;
        let store = S3ObjectStore::open(server.config.clone())?;
        let data = "probe/frame";
        let next = "probe/selection";
        // The byte PUT below copies the slice and computes its digest. Time
        // those primitives separately on the selected frame as baselines.
        let copy = trial.stages.time("payload-copy", args.rows, || {
            bytes::Bytes::copy_from_slice(&payload)
        });
        if copy != payload || copy.as_ptr() == payload.as_ptr() {
            return Err("copy baseline did not reproduce an independent buffer".into());
        }
        drop(copy);
        let digest = trial
            .stages
            .time("payload-digest", args.rows, || blake3::hash(&payload));
        let uploaded = trial.stages.time("provider-upload", args.rows, || {
            store.put_bytes_if_absent(data, &payload)
        })?;
        if uploaded.content_digest != digest.to_hex().as_str() {
            return Err("probe digest changed".into());
        }
        trial.stages.time("provider-select", args.rows, || {
            store.compare_and_swap(next, None, &pointer)
        })?;
        if store.get(data, payload.len() as u64)? != payload
            || store.get(next, pointer.len() as u64)? != pointer
        {
            return Err("probe readback changed".into());
        }
        let (total, _) = server.backend.snapshot()?;
        if total.puts != after.puts + 2
            || total.gets != after.gets + 2
            || total.put_bytes != after.put_bytes + payload.len() + pointer.len()
        {
            return Err("unexpected probe traffic".into());
        }
        probes = Some(
            json!({"payload_bytes":payload.len(),"pointer_bytes":pointer.len(),
            "requests":total.requests-after.requests, "put_bytes":total.put_bytes-after.put_bytes,
            "get_bytes":total.get_bytes-after.get_bytes}),
        );
    }
    trial.verified_rows = args.rows;
    trial.encoded_bytes = Some(writes.payload_bytes as u64);
    trial.details = json!({
        "local_rows":args.rows, "archive_rows":args.rows,"checked_after_drain":check_started>=selected,
        "pending_before_drain":args.rows-delayed_rows, "selected_before_drain":delayed_rows,
        "to_last_ack_ns":(acknowledged-start).as_nanos() as u64,
        "drain_to_selection_ns":(selected-barrier).as_nanos() as u64,
        "post_ack_wait_ns":(barrier-acknowledged).as_nanos() as u64,
        "local_check_ns":check_elapsed.as_nanos() as u64,
        "check_started_ns":(check_started-start).as_nanos() as u64,
        "check_requests":verified.requests-writes.requests,
        "check_bytes":verified.get_bytes-writes.get_bytes,
        "to_selection_ns":(selected-start).as_nanos() as u64,
        "maintenance_ns":maintenance_ns,"foreground_ns":foreground,
        "foreground_rows":args.rows-delayed_rows,"writer":writes,
        "reader_requests":after.requests-verified.requests,"reader_bytes":after.get_bytes-verified.get_bytes,
        "reader_ranges":after.ranges-verified.ranges,"probe":probes,
        "jobs_peak":stats.peak_jobs,"jobs_limit":stats.max_jobs,
        "handoff_peak":stats.peak_handoff_bytes, "payload_peak":stats.peak_payload_bytes,
        "backpressure":stats.backpressure,"handoff_limit":stats.max_handoff_bytes,"payload_limit":stats.max_payload_bytes
    });
    Ok(trial)
}

pub(super) fn verify_selected(
    args: &Args,
    root: &Path,
    policy: EmbeddedEvictionPolicy,
    trial: &mut Trial,
) -> Result<()> {
    let empty = root.join("reader");
    let cfg = EmbeddedTelemetryConfig::bounded(&empty, RETENTION, policy)
        .with_memory_profile(EmbeddedMemoryProfile::Reader, WRITER_BYTES);
    if empty.exists() {
        return Err("reader directory already populated".into());
    }
    let reader = trial.stages.time("selected-open", args.rows, || {
        EmbeddedTelemetryRuntime::open(cfg)
    })?;
    reader.mark_ready()?;
    if !reader.is_read_only() {
        return Err("fresh reader found no selected generation".into());
    }
    local::verify(&reader, args.rows)?;
    reader.drain()?;
    drop(reader);
    Ok(())
}
