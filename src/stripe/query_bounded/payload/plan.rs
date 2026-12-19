//! Plan a forward window, never an archive. Adjacent frame ranges form one
//! run. Each suffix retains only its cheapest next cut, even if the client
//! admits thousands of frame descriptors.
use std::ops::Range;
use std::time::Instant;

pub(super) const RUNS: usize = 128;
pub(super) const HOLES: u64 = 4 << 20;
pub(super) const GAP: u64 = 2 << 20;
const MIB: u64 = 1 << 20;
// Header latency on the small ranges in the calibration stayed nearly
// flat through 256 KiB. Measure the slope above that point. Charging only
// the suffix above 2 MiB made each additional cut erase too much latency.
const HEADER_KNEE: u64 = MIB / 4;

#[derive(Clone, Copy, Default)]
struct Cut {
    frame: usize,
    next: usize,
    micros: u64,
}

pub(super) struct Plan {
    cuts: [Cut; RUNS + 1],
    cursor: usize,
}

impl Iterator for Plan {
    type Item = Range<usize>;

    fn next(&mut self) -> Option<Self::Item> {
        let cut = self.cuts[self.cursor];
        if cut.next == 0 {
            return None;
        }
        self.cursor = cut.next;
        Some(cut.frame..self.cuts[self.cursor].frame)
    }
}

/// Per-scan measurements stay on the stripe. The initial costs approximate
/// 25 ms to headers, 6 ms/MiB to transfer and 8 ms/MiB of extra header
/// latency above the small-request range.
/// Complete cold misses replace those estimates. Never sample cache hits or
/// the time a ready response waited for the previous frame to decode.
pub(super) struct Model {
    wait: u64,
    transfer: u64,
    header_slope: u64,
    overlap: u64,
    finished: Option<Instant>,
}

impl Default for Model {
    fn default() -> Self {
        Self {
            wait: 25_000,
            transfer: 6_000,
            header_slope: 8_000,
            overlap: 0,
            finished: None,
        }
    }
}

impl Model {
    pub(super) fn observe(&mut self, bytes: u64, timing: crate::s3_object_store::SpanTiming) {
        fn smooth(old: u64, sample: u64) -> u64 {
            (old * 7 + sample.min(10_000_000)) / 8
        }
        let wait = timing.headers.duration_since(timing.start).as_micros() as u64;
        if bytes <= MIB {
            self.wait = smooth(self.wait, wait);
        } else if bytes >= 2 * MIB {
            let extra = wait.saturating_sub(self.wait);
            self.header_slope = smooth(
                self.header_slope,
                extra.saturating_mul(MIB) / (bytes - HEADER_KNEE),
            );
        }
        if bytes >= MIB / 8 {
            let body = timing.end.duration_since(timing.headers).as_micros() as u64;
            self.transfer = smooth(self.transfer, body.saturating_mul(MIB) / bytes);
        }
        // Account for simultaneous requests. With two overlapping spans
        // only part of the next request's startup cost can be saved.
        if let Some(end) = self.finished {
            self.overlap = smooth(self.overlap, if timing.start < end { 1024 } else { 0 });
        }
        self.finished = Some(timing.end);
    }

    fn micros(&self, bytes: u64) -> u64 {
        let start = self.wait * 1024 / (1024 + self.overlap);
        let headers = bytes.saturating_sub(HEADER_KNEE) * self.header_slope;
        start + (bytes * self.transfer + headers) / MIB
    }

    /// Backwards shortest path over runs. Each candidate and its suffix
    /// have already been charged, including every skipped byte in the window.
    /// Do not buy gaps with unrelated dense ranges from a different GET.
    pub(super) fn plan(&self, ranges: &[Range<u64>], fixed_gap: bool) -> Plan {
        let mut cuts = [Cut::default(); RUNS + 1];
        let mut n = 0;
        for (i, range) in ranges.iter().enumerate() {
            if i == 0 || ranges[i - 1].end != range.start {
                cuts[n].frame = i;
                n += 1;
            }
        }
        cuts[n].frame = ranges.len();
        for i in (0..n).rev() {
            let start = ranges[cuts[i].frame].start;
            let mut holes = 0;
            let mut best = u64::MAX;
            for j in i + 1..=n {
                let end = ranges[cuts[j].frame - 1].end;
                if j > i + 1 {
                    let first = cuts[j - 1].frame;
                    let gap = ranges[first].start - ranges[first - 1].end;
                    if gap > GAP || fixed_gap && gap > MIB {
                        break;
                    }
                    holes += gap;
                }
                let bytes = end - start;
                let useful = bytes - holes;
                if holes > 0 && !fixed_gap && (useful < MIB / 16 || holes > useful * 2) {
                    continue;
                }
                let cost = self.micros(bytes) + cuts[j].micros;
                if cost < best || fixed_gap {
                    best = cost;
                    cuts[i].next = j;
                }
            }
            cuts[i].micros = best;
        }
        Plan { cuts, cursor: 0 }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn gapped_count_spans_respond_to_observed_latency_and_bandwidth() {
        let mut model = Model::default();
        let ranges = [0..MIB, MIB + MIB / 2..MIB * 5 / 2];
        assert!(model.plan(&ranges, false).eq(std::iter::once(0..2)));
        let start = Instant::now();
        for i in 0..64 {
            let start = start + Duration::from_millis(i);
            model.observe(
                MIB,
                crate::s3_object_store::SpanTiming {
                    start,
                    headers: start + Duration::from_micros(100),
                    end: start + Duration::from_millis(25),
                },
            );
        }
        assert!(model.overlap > 900);
        assert_eq!(model.plan(&ranges, false).collect::<Vec<_>>(), [0..1, 1..2]);
        assert_eq!(model.plan(&ranges, true).count(), 1);
    }

    #[test]
    fn gapped_count_spans_pay_for_headers_on_both_sides_of_a_split() {
        let mut model = Model::default();
        let origin = Instant::now();
        // Two concurrent reads. The larger body takes 33 ms longer to
        // start. Splitting it does not give either half free headers.
        for cycle in 0..48 {
            let small = origin + Duration::from_millis(cycle * 100);
            let large = small + Duration::from_millis(12);
            for (start, bytes, headers, end) in
                [(small, 32 << 10, 25, 26), (large, MIB * 9 / 2, 58, 83)]
            {
                model.observe(
                    bytes,
                    crate::s3_object_store::SpanTiming {
                        start,
                        headers: start + Duration::from_millis(headers),
                        end: start + Duration::from_millis(end),
                    },
                );
            }
        }
        let short_gap = [0..2 * MIB, 2 * MIB + (64 << 10)..MIB * 9 / 2];
        assert!(model.plan(&short_gap, false).eq(std::iter::once(0..2)));
        let wide_gap = [0..2 * MIB, MIB * 7 / 2..MIB * 11 / 2];
        assert_eq!(
            model.plan(&wide_gap, false).collect::<Vec<_>>(),
            [0..1, 1..2]
        );
    }

    #[test]
    fn gapped_count_spans_keep_sparse_lookups_and_frame_boundaries() {
        let model = Model::default();
        let sparse = [0..512, 128 << 10..(128 << 10) + 64, MIB..MIB + 32];
        assert_eq!(
            model.plan(&sparse, false).collect::<Vec<_>>(),
            [0..1, 1..2, 2..3]
        );
        assert_eq!(model.plan(&sparse, true).count(), 1);
        let runs: Vec<_> = (0..RUNS as u64)
            .flat_map(|n| {
                let start = n * (48 << 10);
                [start..start + 8192, start + 8192..start + 32768]
            })
            .collect();
        for fixed in [true, false] {
            let plan = model.plan(&runs, fixed).collect::<Vec<_>>();
            assert!(plan.len() < RUNS);
            assert!(plan.iter().all(|r| r.start % 2 == 0 && r.end % 2 == 0));
            assert!(plan.into_iter().flatten().eq(0..runs.len()));
        }
    }
}
