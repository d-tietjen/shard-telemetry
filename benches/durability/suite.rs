//! One independent measurement, including verified recovery, per process.
//! The Python driver controls warmup, limits, repetitions and the load ramp.
use std::{
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use clap::{Parser, ValueEnum};
use rustix::thread::{CpuSet, sched_getaffinity, sched_setaffinity};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use shard_telemetry::OtlpLogEvent;

#[path = "archive.rs"]
mod archive;
#[path = "../support/checkout.rs"]
mod checkout;
#[path = "../support/endpoint.rs"]
mod endpoint;
#[path = "local.rs"]
mod local;
#[path = "matched.rs"]
mod matched;
#[path = "../support/measure.rs"]
mod measure;
#[path = "storage.rs"]
mod storage;

use checkout::Event;
use measure::Stages;

pub(super) type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const TENANT: &str = "checkout";
const RETENTION: Duration = Duration::from_secs(3650 * 24 * 3600);
const WRITER_BYTES: u64 = 256 << 20;

#[derive(Clone, Copy, Debug, ValueEnum, PartialEq, Eq)]
enum Case {
    Wal,
    Pack,
    Local,
    Indexed,
    Pressure,
    Capacity,
    Interrupt,
    Retention,
    Archive,
    WalPublish,
    ObjectPublish,
    Delayed,
    Retry,
    Serial,
    Overlap,
    LocalOverlap,
}

impl Case {
    fn overlaps(self) -> bool {
        matches!(self, Self::Overlap | Self::LocalOverlap)
    }
}

#[derive(Parser)]
struct Args {
    #[arg(long, value_enum)]
    case: Option<Case>,
    #[arg(long, default_value_t = 65)]
    rows: usize,
    #[arg(long, default_value_t = 16)]
    batch_rows: usize,
    #[arg(long, default_value_t = 256)]
    slab_kib: usize,
    #[arg(long, default_value_t = 10)]
    delay_ms: u64,
    #[arg(long, hide = true)]
    bench: bool,
}

impl Args {
    fn validate(&self) -> Result<()> {
        if !(2..=8192).contains(&self.rows)
            || !(1..=1024).contains(&self.batch_rows)
            || self.rows.div_ceil(self.batch_rows) > 512
            || !matches!(self.slab_kib, 256 | 512 | 1024 | 2048 | 4096)
            || !(1..=250).contains(&self.delay_ms)
        {
            return Err(
                "expected 2..8192 rows, batches of 1..1024, at most 512 batches, power-of-two slots of 256..4096 KiB, 1..250 ms"
                    .into(),
            );
        }
        Ok(())
    }
}

fn log(i: usize) -> OtlpLogEvent {
    let e = Event::new(i);
    OtlpLogEvent {
        timestamp_unix_nanos: e.time,
        message: e.render().into(),
        ..Default::default()
    }
}

// Only successful rows receive credit. An error after an ambiguous commit is
// fatal to the measurement. Expected refusals must occur before submission.
#[derive(Default, Serialize, Deserialize)]
struct Trial {
    stages: Stages,
    verified_rows: usize,
    refused: usize,
    encoded_bytes: Option<u64>,
    child_peak_bytes: u64,
    details: Value,
}

impl Trial {
    fn reconcile(&self, args: &Args, counted: bool) -> Result<()> {
        self.stages.check(counted)?;
        if self.verified_rows == 0
            || self.verified_rows + self.refused != args.rows
            || self.encoded_bytes == Some(0)
        {
            return Err("unverified demand or empty output".into());
        }
        Ok(())
    }
}

fn select_cpu() -> Result<usize> {
    let cpus = sched_getaffinity(None)?;
    let cpu = (0..CpuSet::MAX_CPU)
        .find(|&c| cpus.is_set(c))
        .ok_or("empty CPU set")?;
    let mut one = CpuSet::new();
    one.set(cpu);
    sched_setaffinity(None, &one)?;
    Ok(cpu)
}

fn peak_rss() -> Result<u64> {
    let status = fs::read_to_string("/proc/self/status")?;
    Ok(status
        .lines()
        .find_map(|l| l.strip_prefix("VmHWM:"))
        .and_then(|s| s.split_whitespace().next())
        .ok_or("missing peak RSS")?
        .parse::<u64>()?
        * 1024)
}

fn run(args: &Args, case: Case, path: &Path, counted: bool, cpu: usize) -> Result<Value> {
    let mut source = blake3::Hasher::new();
    for i in 0..args.rows {
        serde_json::to_writer(&mut source, &Event::new(i))?;
        source.update(b"\n");
    }
    let trial = match case {
        Case::Archive
        | Case::WalPublish
        | Case::ObjectPublish
        | Case::Delayed
        | Case::Retry
        | Case::Serial
        | Case::Overlap
        | Case::LocalOverlap => {
            if std::env::var_os("BENCH_LOOPBACK").is_none() {
                return archive::isolated(args, case, path);
            }
            archive::run(args, case, path)?
        }
        Case::Wal => storage::wal(args, path)?,
        Case::Pack => storage::pack(args, path)?,
        Case::Interrupt => local::interrupted(args, path)?,
        _ => local::embedded(args, case, path)?,
    };
    trial.reconcile(args, counted)?;
    Ok(json!({
        "revision_version":env!("CARGO_PKG_VERSION"), "debug":cfg!(debug_assertions),
        "case":case.to_possible_value().ok_or("unknown case")?.get_name(),
        "cpu_ids":[cpu], "counting":counted, "process_peak_bytes":peak_rss()?.max(trial.child_peak_bytes),
        "rows":args.rows, "batch_rows":args.batch_rows, "batches":args.rows.div_ceil(args.batch_rows),
        "slab_kib":args.slab_kib,
        "source_digest":source.finalize().to_hex().as_str(), "input_bytes":source.count(),
        "encoded_bytes":trial.encoded_bytes, "verified_rows":trial.verified_rows,
        "refused":trial.refused, "pending":0, "missing":0, "dropped":0, "duplicates":0,
        "stages":trial.stages, "details":trial.details
    }))
}

fn fresh() -> Result<PathBuf> {
    let path = std::env::temp_dir().join(format!(
        "durable-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    ));
    fs::create_dir(&path)?;
    Ok(path)
}

fn child(args: &Args, root: &Path) -> Result<Command> {
    let mut command = Command::new(std::env::current_exe()?);
    command
        .current_dir(root)
        .env_clear()
        .arg("--rows")
        .arg(args.rows.to_string())
        .arg("--batch-rows")
        .arg(args.batch_rows.to_string())
        .arg("--slab-kib")
        .arg(args.slab_kib.to_string())
        .arg("--delay-ms")
        .arg(args.delay_ms.to_string());
    Ok(command)
}

pub(super) fn main(counted: bool) -> Result<()> {
    let args = Args::parse();
    args.validate()?;
    let cpu = select_cpu()?;
    if let Some(case) = args.case {
        if case == Case::Interrupt && std::env::var_os("BENCH_STOP_AFTER_ACK").is_some() {
            return local::stop_after_ack(&args);
        }
        let root = fresh()?;
        let outcome = run(&args, case, &root, counted, cpu);
        fs::remove_dir_all(&root)?;
        serde_json::to_writer(io::stdout().lock(), &outcome?)?;
        io::stdout().flush()?;
    } else {
        for &case in Case::value_variants() {
            let root = fresh()?;
            let result = run(&args, case, &root, counted, cpu);
            fs::remove_dir_all(&root)?;
            result?;
            println!("{case:?} passed");
        }
    }
    Ok(())
}
