//! Fixed-size histograms and process observations. Concurrent work is included.
use std::time::Instant;

use crate::Result;
use crate::allocator::{Heap, heap};
use rustix::time::{ClockId, clock_gettime};
use serde_json::{Value, json};

pub fn cpu_ns() -> u64 {
    let time = clock_gettime(ClockId::ProcessCPUTime);
    time.tv_sec as u64 * 1_000_000_000 + time.tv_nsec as u64
}

pub fn rss() -> Value {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let field = |key: &str| {
        let line = status.lines().find_map(|s| s.strip_prefix(key))?;
        line.split_ascii_whitespace()
            .next()?
            .parse::<u64>()
            .ok()?
            .checked_mul(1024)
    };
    json!({"resident_bytes":field("VmRSS:"), "peak_resident_bytes":field("VmHWM:")})
}

pub struct Clock {
    start: Instant,
    cpu: u64,
    begin: Heap,
}

impl Clock {
    pub fn start() -> Self {
        Self {
            start: Instant::now(),
            cpu: cpu_ns(),
            begin: heap(),
        }
    }

    pub fn elapsed_ns(&self) -> u64 {
        self.start.elapsed().as_nanos() as u64
    }

    pub fn report(&self) -> Value {
        let elapsed = self.elapsed_ns();
        let cpu = cpu_ns().saturating_sub(self.cpu);
        let finish = heap();
        json!({"elapsed_ns":elapsed,"process_cpu_ns":cpu,"heap_start":self.begin,"heap_finish":finish,"memory":rss()})
    }
}

#[derive(Default)]
pub struct Stage {
    elapsed_ns: u64,
    cpu: u64,
    allocations: u64,
    reallocations: u64,
    requested_bytes: u64,
    maximum_ns: u64,
    counts: [u64; 32],
    tail: [u64; 32],
}

impl Stage {
    pub fn record(&mut self, elapsed_ns: u64) {
        let i = (u64::BITS - elapsed_ns.saturating_sub(1).leading_zeros()).min(63) as usize;
        if i < 32 {
            self.counts[i] += 1
        } else {
            self.tail[i - 32] += 1
        }
        self.elapsed_ns += elapsed_ns;
        self.maximum_ns = self.maximum_ns.max(elapsed_ns);
    }

    pub fn measure<T>(&mut self, task: impl FnOnce() -> Result<T>) -> Result<T> {
        let now = Clock::start();
        let result = task();
        self.record(now.elapsed_ns());
        let finish = heap();
        self.cpu += cpu_ns().saturating_sub(now.cpu);
        self.allocations += finish.allocations - now.begin.allocations;
        self.reallocations += finish.reallocations - now.begin.reallocations;
        self.requested_bytes +=
            finish.bytes_with_positive_growth - now.begin.bytes_with_positive_growth;
        result
    }

    fn buckets(&self) -> impl Iterator<Item = &u64> {
        self.counts.iter().chain(&self.tail)
    }

    fn percentile(&self, p: u64) -> Option<u64> {
        let mut n = (self.buckets().sum::<u64>() * p).div_ceil(100);
        if n == 0 {
            return None;
        }
        for (index, &count) in self.buckets().enumerate() {
            if n <= count {
                return Some(if index == 63 {
                    self.maximum_ns
                } else {
                    (1 << index).min(self.maximum_ns)
                });
            }
            n -= count;
        }
        None
    }

    pub fn latency(&self) -> Value {
        json!({
            "elapsed_ns": self.elapsed_ns,
            "samples":self.buckets().sum::<u64>(), "p50_upper_ns":self.percentile(50),
            "p99_upper_ns":self.percentile(99), "maximum_ns":self.maximum_ns,
            "counts_by_ceil_log2_ns":self.buckets().copied().collect::<Vec<_>>()
        })
    }

    pub fn report(&self) -> Value {
        let mut report = self.latency();
        report["process_cpu_ns"] = self.cpu.into();
        report["allocations"] = self.allocations.into();
        report["reallocations"] = self.reallocations.into();
        report["bytes_with_positive_growth"] = self.requested_bytes.into();
        report
    }
}

pub fn rate(rows: u64, ns: u64, cores: u32) -> Option<f64> {
    (ns != 0 && cores != 0).then(|| rows as f64 * 1e9 / ns as f64 / f64::from(cores))
}
