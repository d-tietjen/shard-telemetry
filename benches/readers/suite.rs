//! Run every sample in a new process. Catalog recovery, the first request and
//! a repeat have distinct timers. The oracle scans the source after timing.
use std::{
    collections::{BTreeMap, BTreeSet},
    fs, io,
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use clap::{Parser, ValueEnum};
use rustix::thread::{CpuSet, sched_getaffinity, sched_setaffinity};
use serde::Serialize;
use serde_json::{Value, json};
use shard_telemetry::{DurableTelemetryStore as Store, LokiStore, S3ObjectStore};

#[path = "answer.rs"]
mod answer;
#[path = "../support/checkout.rs"]
mod checkout;
#[path = "../support/endpoint.rs"]
mod endpoint;
#[path = "fixture.rs"]
mod fixture;
#[path = "index.rs"]
mod index;
#[path = "../support/measure.rs"]
mod measure;
#[path = "probes.rs"]
mod probes;
#[path = "requests.rs"]
mod requests;

use endpoint::{Server, Traffic};
use measure::Stages;

pub(super) type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const TENANT: &str = "checkout";
const TIMEOUT: Duration = Duration::from_secs(30);
const ENGINE: u64 = 256 << 20;
const SLOT: u32 = 48 << 20;

#[derive(Clone, Copy, Debug, ValueEnum, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
enum Case {
    Dense,
    Sparse,
    Window,
    Count,
    Group,
    View,
    Cache,
    Index,
    Cancel,
    Writer,
    Mixed,
}

impl Case {
    fn concurrent(self) -> bool {
        !matches!(
            self,
            Self::View | Self::Cache | Self::Index | Self::Cancel | Self::Writer
        )
    }

    fn writing(self) -> bool {
        matches!(self, Self::Mixed | Self::Writer)
    }
}

#[derive(Parser)]
struct Args {
    #[arg(long, value_enum)]
    case: Option<Case>,
    #[arg(long, default_value_t = 257, value_parser=clap::value_parser!(u32).range(128..=8192))]
    rows: u32,
    #[arg(long, default_value_t=1, value_parser=clap::value_parser!(u8).range(1..=16))]
    clients: u8,
    #[arg(long, default_value_t=2, value_parser=clap::value_parser!(u8).range(1..=4))]
    slots: u8,
    #[arg(long, default_value_t=1, value_parser=clap::value_parser!(u8).range(1..=4))]
    cores: u8,
    /// Save an additional, single-client S3 diagnostic run in a new directory.
    #[arg(long)]
    observe: Option<PathBuf>,
    #[arg(long, hide = true)]
    bench: bool,
}

#[derive(Default, Serialize)]
struct Trial {
    stages: Stages,
    traffic: BTreeMap<&'static str, Value>,
    details: BTreeMap<&'static str, Value>,
}

impl Trial {
    fn record(&mut self, name: &'static str, before: Traffic, after: Traffic) -> Result<()> {
        let requests = after.requests - before.requests;
        let gets = after.gets - before.gets;
        let heads = after.heads - before.heads;
        let puts = after.puts - before.puts;
        let deletes = after.deletes - before.deletes;
        if requests != gets + heads + puts + deletes || self.traffic.contains_key(name) {
            return Err("unsettled traffic or duplicate interval".into());
        }
        self.traffic.insert(
            name,
            json!({
                "requests":requests,"gets":gets,"heads":heads,"puts":puts,"deletes":deletes,
                "ranges":after.ranges-before.ranges, "get_bytes":after.get_bytes-before.get_bytes,
                "put_bytes":after.put_bytes-before.put_bytes,
            }),
        );
        Ok(())
    }

    fn measure<T>(
        &mut self,
        server: &Server,
        name: &'static str,
        units: usize,
        work: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let before = server.backend.snapshot()?.0;
        let out = self.stages.time(name, units, work)?;
        self.record(name, before, server.backend.snapshot()?.0)?;
        Ok(out)
    }
}

// Match the producer harness's topology rule. The server, adapter and all
// query workers share this affinity. Never count SMT siblings as extra cores.
fn place(count: usize) -> Result<Vec<usize>> {
    let mask = sched_getaffinity(None)?;
    let mut distinct = BTreeSet::new();
    let mut cpus = Vec::new();
    let mut chosen = CpuSet::new();
    for id in (0..CpuSet::MAX_CPU).filter(|&n| mask.is_set(n)) {
        let siblings = fs::read_to_string(format!(
            "/sys/devices/system/cpu/cpu{id}/topology/thread_siblings_list"
        ))?;
        if !siblings.trim().is_empty() && distinct.insert(siblings) {
            cpus.push(id);
            chosen.set(id);
            if cpus.len() == count {
                sched_setaffinity(None, &chosen)?;
                if sched_getaffinity(None)? != chosen {
                    return Err("CPU assignment changed".into());
                }
                return Ok(cpus);
            }
        }
    }
    Err("insufficient physical cores".into())
}

fn peak() -> Result<u64> {
    let status = fs::read_to_string("/proc/self/status")?;
    Ok(status
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))
        .and_then(|s| s.split_whitespace().next())
        .ok_or("missing high-water mark")?
        .parse::<u64>()?
        * 1024)
}

fn run(args: &Args, case: Case, counted: bool) -> Result<Value> {
    let cpus = place(args.cores as usize)?;
    let server = Server::start(Default::default())?;
    let n = args.rows as usize;
    let mut trial = Trial::default();
    let writer = fixture::seed(&server, n, case)?;
    let published = server.backend.snapshot()?.0;
    if published.payload_puts == 0 || published.selections == 0 {
        return Err("fixture did not commit any log data".into());
    }
    let mut store = if case.writing() {
        writer
    } else {
        drop(writer);
        if args.observe.is_some() {
            // The opening thread observes one adapter at a time. Only the
            // detached reader belongs in the SearchBench pair.
            S3ObjectStore::finish_client_observations()?;
            fs::rename("client.jsonl", "writer-client.jsonl")?;
            fs::rename("reads.jsonl", "writer-reads.jsonl")?;
        }
        trial.measure(&server, "catalog-open", 1, || {
            fixture::open(&server, "reader", true)
        })?
    };
    let before = server.backend.snapshot()?.0;
    if !case.writing() && before.get_bytes <= published.get_bytes {
        return Err("catalog did not fetch immutable data".into());
    }
    let mut expected_rows = n;
    match case {
        Case::View => probes::view(&mut trial, &server, &store, n)?,
        Case::Cache => probes::cache(&mut trial, &server)?,
        Case::Index => index::run(&mut trial, &server, n)?,
        _ => requests::run(&mut trial, &server, &store, args, case)?,
    }
    let after = server.backend.snapshot()?.0;
    if case.writing() {
        expected_rows += fixture::ADDITIONAL;
        fixture::verify(&store, expected_rows)?;
        store.flush(TIMEOUT)?;
        if server.backend.snapshot()?.0.selections <= after.selections {
            return Err("writer failed to advance the catalog".into());
        }
        drop(store);
        store = fixture::open(&server, "verify", true)?;
    } else if after.puts != published.puts || after.deletes != published.deletes {
        return Err("a detached query changed the archive".into());
    }
    let (digest, input_bytes) = fixture::verify(&store, expected_rows)?;
    drop(store);
    S3ObjectStore::finish_client_observations()?;
    let final_io = server.backend.snapshot()?.0;
    if !case.writing() && (final_io.puts != published.puts || final_io.deletes != published.deletes)
    {
        return Err("verification changed the archive".into());
    }
    trial.stages.check(counted)?;
    Ok(json!({
        "revision_version":env!("CARGO_PKG_VERSION"),"debug":cfg!(debug_assertions),
        "case":case,"counting":counted,"observed":args.observe.is_some(),
        "rows":n,"clients":args.clients,"slots":args.slots,"cpu_ids":cpus,
        "engine_limit_bytes":ENGINE, "read_slot_bytes":SLOT,
        "process_peak_bytes":peak()?, "input_bytes":input_bytes, "source_digest":digest,
        "verified_rows":expected_rows, "missing":0,"duplicates":0,"pending":0,"dropped":0,
        "seed":published,"final":final_io,"stages":trial.stages,
        "traffic":trial.traffic,"details":trial.details
    }))
}

fn isolated(args: &Args, case: Case, root: &Path) -> Result<Vec<u8>> {
    // The no-options smoke test includes a real admission refusal.
    let clients = if args.case.is_none() && case.concurrent() {
        args.slots + 1
    } else {
        args.clients
    };
    let mut command = Command::new(std::env::current_exe()?);
    command
        .env_clear()
        .current_dir(root)
        .env("READER_FIXTURE", "1")
        .env("AWS_SKIP_SIGNATURE", "true")
        .env("MALLOC_ARENA_MAX", "2")
        .env("TMPDIR", root)
        .arg("--case")
        .arg(case.to_possible_value().ok_or("case")?.get_name())
        .arg("--rows")
        .arg(args.rows.to_string())
        .arg("--clients")
        .arg(clients.to_string())
        .arg("--cores")
        .arg(args.cores.to_string())
        .arg("--slots")
        .arg(args.slots.to_string());
    if args.observe.is_some() {
        command
            .arg("--observe")
            .arg(".")
            .env("ST_S3_CLIENT_OBSERVATIONS", "client.jsonl")
            .env("ST_S3_READ_OBSERVATIONS", "reads.jsonl");
    }
    let output = command.output()?;
    if !output.status.success() {
        return Err(format!(
            "reader sample failed: {}",
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }
    let _: Value = serde_json::from_slice(&output.stdout)?;
    if let Some(dest) = &args.observe {
        fs::create_dir(dest)?;
        for file in ["client.jsonl", "reads.jsonl"] {
            fs::copy(root.join(file), dest.join(file))?;
        }
    }
    Ok(output.stdout)
}

pub(super) fn main(counted: bool) -> Result<()> {
    use io::Write;
    let args = Args::parse();
    if args.clients != 1 && !args.case.is_some_and(Case::concurrent) {
        return Err("select a concurrent case to vary clients".into());
    }
    if args.observe.is_some()
        && (args.clients != 1
            || counted
            || !matches!(
                args.case,
                Some(
                    Case::Dense
                        | Case::Sparse
                        | Case::Count
                        | Case::Window
                        | Case::Group
                        | Case::Cancel
                )
            ))
    {
        return Err("read traces require a single detached query pair".into());
    }
    if std::env::var_os("READER_FIXTURE").is_some() {
        if std::env::vars_os().any(|(k, _)| {
            !matches!(
                k.to_str(),
                Some(
                    "TMPDIR"
                        | "READER_FIXTURE"
                        | "MALLOC_ARENA_MAX"
                        | "AWS_SKIP_SIGNATURE"
                        | "ST_S3_CLIENT_OBSERVATIONS"
                        | "ST_S3_READ_OBSERVATIONS"
                )
            )
        }) {
            return Err("unexpected fixture environment".into());
        }
        let sample = run(&args, args.case.ok_or("case required")?, counted)?;
        serde_json::to_writer(io::stdout().lock(), &sample)?;
        return Ok(());
    }
    let cases = args.case.as_slice();
    for &case in if cases.is_empty() {
        Case::value_variants()
    } else {
        cases
    } {
        let root = std::env::temp_dir().canonicalize()?.join(format!(
            "reader-{}-{}",
            std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
        ));
        fs::create_dir(&root)?;
        let result = isolated(&args, case, &root);
        fs::remove_dir_all(&root)?;
        if args.case.is_some() {
            io::stdout().write_all(&result?)?;
        } else {
            result?;
            println!("{case:?} passed");
        }
    }
    Ok(())
}
