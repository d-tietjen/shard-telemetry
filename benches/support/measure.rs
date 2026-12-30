//! Shared by the reader and durability benchmarks. A stage can cover several
//! disjoint calls. Never add it to a containing stage.
use std::{collections::BTreeMap, time::Instant};

use rustix::time::{ClockId, clock_gettime};
use serde::{Deserialize, Serialize};

#[derive(Default, Serialize, Deserialize)]
pub(super) struct Stages(BTreeMap<String, Sample>);

#[derive(Default, Serialize, Deserialize)]
struct Sample {
    calls: usize,
    rows: usize,
    wall_ns: u64,
    cpu_ns: u64,
    caller_ns: u64,
    allocations: Option<Allocations>,
}

#[derive(Default, Serialize, Deserialize)]
struct Allocations {
    count: u64,
    requested_bytes: u64,
    peak_call_bytes: u64,
}

fn clock(id: ClockId) -> u64 {
    let t = clock_gettime(id);
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}

impl Stages {
    pub(super) fn time<T>(&mut self, name: &str, rows: usize, work: impl FnOnce() -> T) -> T {
        let process = clock(ClockId::ProcessCPUTime);
        let caller = clock(ClockId::ThreadCPUTime);
        let start = Instant::now();
        let (out, allocation) = crate::capture(work);
        let wall_ns = start.elapsed().as_nanos() as u64;
        let caller_ns = clock(ClockId::ThreadCPUTime) - caller;
        let cpu_ns = clock(ClockId::ProcessCPUTime) - process;
        let stage = self.0.entry(name.into()).or_default();
        stage.calls += 1;
        stage.rows += rows;
        stage.wall_ns += wall_ns;
        stage.cpu_ns += cpu_ns;
        stage.caller_ns += caller_ns;
        if let Some([count, requested, peak]) = allocation {
            let a = stage.allocations.get_or_insert_default();
            a.count += count;
            a.requested_bytes += requested;
            a.peak_call_bytes = a.peak_call_bytes.max(peak);
        }
        out
    }

    pub(super) fn include(&mut self, other: Self) -> super::Result<()> {
        for (name, stage) in other.0 {
            if self.0.insert(name, stage).is_some() {
                return Err("overlapping stage names".into());
            }
        }
        Ok(())
    }

    pub(super) fn check(&self, counted: bool) -> super::Result<()> {
        if self.0.is_empty()
            || self.0.values().any(|s| {
                s.calls == 0
                    || s.rows == 0
                    || s.wall_ns == 0
                    || s.cpu_ns == 0
                    || s.allocations.is_some() != counted
            })
        {
            return Err("empty or incomplete measurement".into());
        }
        Ok(())
    }
}
