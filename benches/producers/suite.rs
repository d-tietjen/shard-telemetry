//! Each invocation measures a bounded set of prebuilt batches for one producer stage.
//! With no stage selected, Cargo runs the short correctness checks only.

use std::io::{self, Write};

use blake3::Hasher;
use clap::Parser;
use serde::Serialize;

#[path = "fast.rs"]
mod fast;
#[path = "logs.rs"]
mod logs;
#[path = "metrics.rs"]
mod metrics;
#[path = "runner.rs"]
mod runner;
#[path = "spans.rs"]
mod spans;

pub(super) type BResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Debug, Clone, Copy)]
struct Window {
    first: usize,
    rows: usize,
    bytes: usize,
}

// The canonical input is newline-delimited JSON. Charge the exact serialized
// length without retaining a parallel copy of the fixture.
#[derive(Default)]
struct Counter(usize);

impl Write for Counter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 += bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Window {
    fn collect<T: Serialize>(
        self,
        mut item: impl FnMut(usize) -> BResult<T>,
    ) -> BResult<(Vec<T>, usize)> {
        let mut rows = Vec::new();
        let mut bytes = 0;
        for ordinal in self.first..self.first + self.rows {
            let row = item(ordinal)?;
            let mut size = Counter(1);
            serde_json::to_writer(&mut size, &row)?;
            if bytes + size.0 > self.bytes {
                break;
            }
            bytes += size.0;
            rows.push(row);
        }
        if rows.is_empty() {
            return Err("one source row exceeds --batch-bytes".into());
        }
        Ok((rows, bytes))
    }
}

#[derive(Default)]
struct Proof {
    hash: Hasher,
    rows: usize,
}

impl Proof {
    fn row(&mut self, row: &impl Serialize) -> BResult<()> {
        serde_json::to_writer(&mut self.hash, row)?;
        self.hash.update(b"\n");
        self.rows += 1;
        Ok(())
    }
}

trait Work {
    fn run(&mut self) -> BResult<()>;
    /// Compare actual results before adding the logical rows to the ordered digest.
    /// Return the number of encoded bytes, or zero for a non-encoding stage.
    fn check(&mut self, proof: &mut Proof) -> BResult<usize>;
}

struct Prepared {
    rows: usize,
    input_bytes: usize,
    work: Box<dyn Work>,
}

impl Prepared {
    fn new(rows: usize, input_bytes: usize, worker: impl Work + 'static) -> BResult<Self> {
        if rows == 0 || input_bytes == 0 {
            return Err("empty producer input".into());
        }
        Ok(Self {
            rows,
            input_bytes,
            work: Box::new(worker),
        })
    }
}

type Factory = fn(&str, Window) -> BResult<Prepared>;
const GROUPS: &[(&[&str], Factory)] = &[
    (logs::STAGES, logs::prepare),
    (fast::STAGES, fast::prepare),
    (metrics::STAGES, metrics::prepare),
    (spans::STAGES, spans::prepare),
];

fn prepare(stage: &str, window: Window) -> BResult<Prepared> {
    let (_, build) = GROUPS
        .iter()
        .find(|(names, _)| names.contains(&stage))
        .ok_or("unknown stage, use --list")?;
    let batch = build(stage, window)?;
    if batch.rows > window.rows || batch.input_bytes > window.bytes {
        return Err("producer fixture exceeded its input window".into());
    }
    Ok(batch)
}

#[derive(Parser, Debug)]
#[command(
    version,
    about = "Measure one in-memory producer stage or check all fixtures"
)]
struct Args {
    #[arg(long, hide = true)]
    bench: bool,
    #[arg(long)]
    list: bool,
    #[arg(long)]
    stage: Option<String>,
    /// Number of source rows per independent producer.
    #[arg(long, default_value_t = 4099)]
    rows: usize,
    #[arg(long, default_value_t = 1024)]
    batch_rows: usize,
    #[arg(long, default_value_t = 1 << 20)]
    batch_bytes: usize,
    #[arg(long, default_value_t = 1)]
    workers: usize,
    #[arg(long, default_value_t = 2)]
    warmup: usize,
    #[arg(long, default_value_t = 9)]
    repeats: usize,
}

fn smoke(stages: &[&str]) -> BResult<()> {
    let mut seen = std::collections::BTreeSet::new();
    let mut log_digest = None;
    let mut span_digests = [None, None];
    let mut envelope_sizes = std::collections::BTreeMap::new();
    for &stage in stages {
        if !seen.insert(stage) {
            return Err(format!("duplicate stage {stage}").into());
        }
        let mut expected = None;
        // A single block, a partial tail, and reusing the same objects.
        for limit in [17, 7] {
            let mut batches = runner::batches(stage, 0, 17, limit, 1 << 20)?;
            for _ in 0..2 {
                runner::run(&mut batches)?;
                let (proof, bytes) = runner::verify(&mut batches)?;
                assert_eq!(proof.rows, 17);
                let digest = proof.hash.finalize();
                if logs::STAGES.contains(&stage) && log_digest.get_or_insert(digest) != &digest {
                    return Err(format!("log stages received different events at {stage}").into());
                }
                if spans::STAGES.contains(&stage) {
                    let skewed = stage.ends_with("-skewed");
                    if span_digests[usize::from(skewed)].get_or_insert(digest) != &digest {
                        return Err(
                            format!("span stages received different events at {stage}").into()
                        );
                    }
                    if stage.starts_with("span-prepared-encode")
                        || stage.starts_with("span-build-encode")
                    {
                        let size = envelope_sizes.entry((skewed, limit)).or_insert(bytes);
                        if bytes == 0 || *size != bytes {
                            return Err("prepared and full span envelopes differ in size".into());
                        }
                    }
                }
                if expected.get_or_insert(digest) != &digest {
                    return Err(format!("logical rows changed after rebatching {stage}").into());
                }
            }
        }
    }
    let tiny = Window {
        first: 0,
        rows: 2,
        bytes: 1,
    };
    assert!(tiny.collect(|_| Ok(1)).is_err());
    let (rows, bytes) = Window { bytes: 3, ..tiny }.collect(Ok)?;
    assert_eq!((rows, bytes), (vec![0], 2));
    let mut limited = runner::batches("fast-record-hot", 0, 17, 17, 7)?;
    assert_eq!(limited.len(), 6);
    assert!(runner::verify(&mut limited).is_err());
    runner::run(&mut limited)?;
    let (checked, _) = runner::verify(&mut limited)?;
    assert_eq!((checked.rows, checked.hash.count()), (17, 34));
    assert!(runner::batches("fast-record-hot", 0, 513, 1, 2).is_err());
    println!("verified {} producer stages", stages.len());
    Ok(())
}

pub(super) fn main() -> BResult<()> {
    let args = Args::parse();
    let stages: Vec<_> = GROUPS
        .iter()
        .flat_map(|(names, _)| names.iter().copied())
        .collect();
    if args.list {
        println!("{}", serde_json::to_string(&stages)?);
    } else if let Some(stage) = &args.stage {
        runner::measure(&args, stage)?;
    } else {
        smoke(&stages)?;
    }
    Ok(())
}
