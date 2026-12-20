//! One fixed set of counters per synchronous owner. No per-frame logging.
//! Measure the worker's CPU clock only across synchronous code, never across
//! an await, a worker handoff or an S3 request on a different thread.

use super::*;
use crate::structural::pack::summary::LayoutMask;
use crate::tier_ingest::DecodedTierIngestFrame;

#[derive(Default, Serialize)]
struct Work {
    index_cpu_ns: u64,
    selection_cpu_ns: u64,
    checksum_cpu_ns: u64,
    decompression_cpu_ns: u64,
    exact_cpu_ns: u64,
    predicate_cpu_ns: u64,
    predicates: u64,
    frames: u64,
    rows: u64,
    summaries: u64,
    count_eligible: u64,
    fully_resolved: u64,
    partially_resolved: u64,
    proven_rows: u64,
    selected_frames: u64,
    candidate_rows: u64,
    unresolved_bytes: u64,
    slp2: u64,
    slp3: u64,
    slp4: u64,
    other: u64,
}

thread_local! {
    static LOCAL: RefCell<Option<Work>> = const { RefCell::new(None) };
}

pub(crate) struct Scope {
    query: Option<Arc<Query>>,
    previous: Option<Work>,
}

impl Drop for Scope {
    fn drop(&mut self) {
        let work = LOCAL.replace(self.previous.take());
        if let (Some(query), Some(work)) = (&self.query, work) {
            #[derive(Serialize)]
            struct Row {
                kind: &'static str,
                id: u64,
                thread_clock: bool,
                work: Work,
            }
            query.capture.event(&Row {
                kind: "work",
                id: query.id,
                thread_clock: cfg!(target_os = "linux"),
                work,
            });
        }
    }
}

pub(crate) fn enter(query: Option<&Arc<Query>>) -> Scope {
    Scope {
        previous: LOCAL.replace(query.map(|_| Work::default())),
        query: query.cloned(),
    }
}

#[cfg(target_os = "linux")]
fn cpu() -> u64 {
    let t = rustix::time::clock_gettime(rustix::time::ClockId::ThreadCPUTime);
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}

#[cfg(not(target_os = "linux"))]
fn cpu() -> u64 {
    0
}

pub(crate) enum Stage {
    Index,
    Selection,
    Checksum,
    Decompression,
    Exact,
    Predicate,
}

struct Timer {
    start: Option<u64>,
    stage: Stage,
}

impl Stage {
    pub(crate) fn start(self) -> impl Drop {
        Timer {
            start: LOCAL.with_borrow(|w| w.as_ref().map(|_| cpu())),
            stage: self,
        }
    }
}

impl Drop for Timer {
    fn drop(&mut self) {
        let Some(start) = self.start else { return };
        let elapsed = cpu().saturating_sub(start);
        update(|w| {
            let field = match self.stage {
                Stage::Index => &mut w.index_cpu_ns,
                Stage::Selection => &mut w.selection_cpu_ns,
                Stage::Checksum => &mut w.checksum_cpu_ns,
                Stage::Decompression => &mut w.decompression_cpu_ns,
                // Exact includes record reconstruction and aggregation. Predicate
                // is nested in this pass and must not be added to it again.
                Stage::Exact => &mut w.exact_cpu_ns,
                Stage::Predicate => {
                    w.predicates += 1;
                    &mut w.predicate_cpu_ns
                }
            };
            *field += elapsed;
        });
    }
}

fn update(f: impl FnOnce(&mut Work)) {
    LOCAL.with_borrow_mut(|slot| {
        if let Some(work) = slot {
            f(work);
        }
    });
}

/// Count only rows whose layout has a definitive answer. Ordinal pruning
/// and the final filter can further narrow a frame that still needs bytes.
pub(crate) fn frame(
    cold: &DecodedTierIngestFrame,
    summary: bool,
    eligible: bool,
    mask: LayoutMask,
) {
    update(|w| {
        w.frames += 1;
        w.rows += u64::from(cold.record_count);
        w.summaries += u64::from(summary);
        w.count_eligible += u64::from(eligible);
        if mask == LayoutMask::NONE {
            w.fully_resolved += 1;
            w.proven_rows += u64::from(cold.record_count);
        } else if mask != LayoutMask::ALL {
            let proven = (0..cold.record_count)
                .filter(|&i| !mask.includes(&cold.index, i))
                .count() as u64;
            w.partially_resolved += u64::from(proven != 0);
            w.proven_rows += proven;
        }
    });
}

pub(crate) fn selected(bytes: u64, rows: usize) {
    update(|w| {
        w.unresolved_bytes += bytes;
        w.selected_frames += 1;
        w.candidate_rows += rows as u64;
    });
}

/// Classify only decoded frames. Never read a skipped payload for diagnostics.
pub(crate) fn encoding(wire: &[u8]) {
    update(|w| match wire.get(..4) {
        Some(b"SLP2") => w.slp2 += 1,
        Some(b"SLP3") => w.slp3 += 1,
        Some(b"SLP4") => w.slp4 += 1,
        _ => w.other += 1,
    });
}
