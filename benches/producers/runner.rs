//! Build a bounded stream for each worker. Keep decoding and the ordered
//! cross-batch comparison outside both CPU and wall timers.

use super::{Args, BResult, Prepared, Proof, Window, prepare};

pub(super) fn batches(
    stage: &str,
    first: usize,
    rows: usize,
    limit: usize,
    bytes: usize,
) -> BResult<Vec<Prepared>> {
    let mut batches = Vec::new();
    let mut done = 0;
    let mut total = 0;
    while done < rows {
        if batches.len() == 512 {
            return Err("over 512 live batches per worker, reduce --rows".into());
        }
        let batch = prepare(
            stage,
            Window {
                first: first + done,
                rows: (rows - done).min(limit),
                bytes,
            },
        )?;
        total += batch.input_bytes;
        if total > 16 << 20 {
            return Err("over 16 MiB of source per worker, reduce --rows".into());
        }
        done += batch.rows;
        batches.push(batch);
    }
    Ok(batches)
}

pub(super) fn run(batches: &mut [Prepared]) -> BResult<()> {
    for batch in batches {
        batch.work.run()?;
    }
    Ok(())
}

pub(super) fn verify(batches: &mut [Prepared]) -> BResult<(Proof, usize)> {
    let mut proof = Proof::default();
    let mut bytes = 0;
    for batch in batches {
        let before = (proof.rows, proof.hash.count());
        bytes += batch.work.check(&mut proof)?;
        if proof.rows - before.0 != batch.rows
            || proof.hash.count() - before.1 != batch.input_bytes as u64
        {
            return Err("verified rows or bytes differ from the source".into());
        }
    }
    Ok((proof, bytes))
}

#[cfg(not(target_os = "linux"))]
pub(super) fn measure(_: &Args, _: &str) -> BResult<()> {
    Err("the timed harness requires Linux CPU affinity and per-thread clocks".into())
}

#[cfg(target_os = "linux")]
pub(super) use linux::measure;

#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use rustix::thread::{CpuSet, sched_getaffinity, sched_setaffinity};
    use rustix::time::{ClockId, clock_gettime};
    use serde_json::json;
    use std::sync::mpsc;
    use std::time::Instant;

    fn cpu_ns() -> u64 {
        let t = clock_gettime(ClockId::ThreadCPUTime);
        t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
    }

    fn permitted(count: usize) -> BResult<Vec<usize>> {
        let mask = sched_getaffinity(None)?;
        let mut cores = std::collections::BTreeSet::new();
        let mut cpus = Vec::new();
        for id in (0..CpuSet::MAX_CPU).filter(|&n| mask.is_set(n)) {
            let siblings = std::fs::read_to_string(format!(
                "/sys/devices/system/cpu/cpu{id}/topology/thread_siblings_list"
            ))?;
            if !siblings.trim().is_empty() && cores.insert(siblings) {
                cpus.push(id);
                if cpus.len() == count {
                    return Ok(cpus);
                }
            }
        }
        Err(format!("only {} distinct physical cores available", cpus.len()).into())
    }

    // A trial covers the complete stream. Per-operation clock reads would
    // dominate short operations such as incrementing a sharded counter.
    struct Trial {
        start: Instant,
        end: Instant,
        cpu_ns: u64,
        allocations: Option<(u64, u64, u64)>,
        output_bytes: usize,
        verified: usize,
        digest: blake3::Hash,
    }

    fn sample(batches: &mut [Prepared], synchronize: impl Fn() -> BResult<()>) -> BResult<Trial> {
        synchronize()?;
        let cpu = cpu_ns();
        let start = Instant::now();
        let allocations = crate::capture(|| run(batches))?;
        let end = Instant::now();
        let cpu_ns = cpu_ns() - cpu;
        // Verification can decode whole blocks. Wait until every worker has
        // stopped its clock before spending CPU on that independent check.
        synchronize()?;
        let (proof, output_bytes) = verify(batches)?;
        Ok(Trial {
            start,
            end,
            cpu_ns,
            allocations,
            output_bytes,
            verified: proof.rows,
            digest: proof.hash.finalize(),
        })
    }

    struct Stream {
        input: usize,
        batches: usize,
        tail: usize,
        samples: Vec<Trial>,
    }

    fn execute(
        args: &Args,
        stage: &str,
        index: usize,
        cpu: usize,
        ready: mpsc::Sender<()>,
        go: mpsc::Receiver<()>,
    ) -> BResult<Stream> {
        let mut mask = CpuSet::new();
        mask.set(cpu);
        sched_setaffinity(None, &mask)?;
        let actual = sched_getaffinity(None)?;
        if actual.count() != 1 || !actual.is_set(cpu) {
            return Err("could not pin producer thread".into());
        }
        let mut jobs = batches(
            stage,
            index * args.rows,
            args.rows,
            args.batch_rows,
            args.batch_bytes,
        )?;
        let mut stream = Stream {
            input: jobs.iter().map(|b| b.input_bytes).sum(),
            batches: jobs.len(),
            tail: jobs.last().ok_or("empty stream")?.rows,
            samples: Vec::with_capacity(args.repeats),
        };
        let mut identity = None;
        for pass in 0..args.warmup + args.repeats {
            let trial = sample(&mut jobs, || {
                ready.send(())?;
                go.recv()?;
                Ok(())
            })?;
            let observed = (trial.digest, trial.output_bytes);
            if identity.get_or_insert(observed) != &observed {
                return Err(format!("inconsistent result in {stage} on CPU {cpu}").into());
            }
            if pass >= args.warmup {
                stream.samples.push(trial);
            }
        }
        Ok(stream)
    }

    // Dropping a channel releases waiting peers if any worker fails setup,
    // validation or execution. A fixed participant barrier could strand them.
    fn workers(args: &Args, stage: &str, cpus: &[usize]) -> BResult<Vec<Stream>> {
        std::thread::scope(|scope| {
            let mut gates = vec![];
            let mut handles = vec![];
            for (i, &cpu) in cpus.iter().enumerate() {
                let (start, go) = mpsc::sync_channel(1);
                let (ready, rx) = mpsc::channel();
                gates.push((rx, start));
                handles.push(scope.spawn(move || execute(args, stage, i, cpu, ready, go)));
            }
            for _ in 0..2 * (args.warmup + args.repeats) {
                let failed = gates
                    .iter()
                    .position(|(rx, _)| rx.recv().is_err())
                    .or_else(|| gates.iter().position(|(_, start)| start.send(()).is_err()));
                if let Some(i) = failed {
                    drop(gates);
                    handles
                        .swap_remove(i)
                        .join()
                        .map_err(|_| "worker panicked")??;
                    return Err("worker exited before finishing the load".into());
                }
            }
            drop(gates);
            handles
                .into_iter()
                .map(|h| h.join().map_err(|_| "worker panicked")?)
                .collect()
        })
    }

    pub(crate) fn measure(args: &Args, stage: &str) -> BResult<()> {
        if !(1..=16_384).contains(&args.rows)
            || !(1..=8192).contains(&args.batch_rows)
            || !(1..=8 << 20).contains(&args.batch_bytes)
            || !(1..=32).contains(&args.workers)
            || !(1..=100).contains(&args.warmup)
            || !(1..=1024).contains(&args.repeats)
        {
            return Err("invalid or excessive producer measurement limits".into());
        }
        let cpus = permitted(args.workers)?;
        let streams = workers(args, stage, &cpus)?;
        let mut samples = vec![];
        for pass in 0..args.repeats {
            let trial = || streams.iter().map(|s| &s.samples[pass]);
            let start = trial().map(|s| s.start).min().ok_or("no samples")?;
            let last = trial().map(|s| s.start).max().ok_or("no samples")?;
            let end = trial().map(|s| s.end).max().ok_or("no samples")?;
            let elapsed = (end - start).as_nanos();
            if elapsed == 0 {
                return Err("zero duration".into());
            }
            let alloc = trial()
                .map(|s| s.allocations)
                .collect::<Option<Vec<_>>>()
                .map(|a| {
                    json!({
                        "count":a.iter().map(|x|x.0).sum::<u64>(),
                        "requested_bytes":a.iter().map(|x|x.1).sum::<u64>(),
                        "peak_thread_bytes":a.iter().map(|x|x.2).max(),
                    })
                });
            samples.push(json!({
                "wall_ns":elapsed, "start_skew_ns":(last-start).as_nanos(),
                "active_ns":trial().map(|s|(s.end-s.start).as_nanos()).sum::<u128>(),
                "cpu_ns":trial().map(|s|s.cpu_ns).sum::<u64>(),
                "allocations":alloc,
            }));
        }
        let status = std::fs::read_to_string("/proc/self/status")?;
        let hwm: usize = status
            .lines()
            .find_map(|s| s.strip_prefix("VmHWM:"))
            .and_then(|s| s.split_whitespace().next())
            .ok_or("missing peak RSS")?
            .parse()?;
        let report = json!({
            "stage":stage,
            "revision_version": env!("CARGO_PKG_VERSION"), "debug":cfg!(debug_assertions),
            "counting":streams[0].samples[0].allocations.is_some(),
            "cpu_ids":cpus,"process_peak_bytes":hwm*1024,
            "workers":streams.iter().map(|s|json!({
                "source_bytes":s.input, "batches":s.batches, "last_rows":s.tail,
                "verified_rows":s.samples[0].verified, "output_bytes":s.samples[0].output_bytes,
                "logical_blake3":s.samples[0].digest.to_hex().to_string(),
            })).collect::<Vec<_>>(),
            "samples":samples
        });
        println!("{report}");
        Ok(())
    }
}
