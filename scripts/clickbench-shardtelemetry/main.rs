//! Public embedded projection writer and fresh archive reader for ClickBench.
use std::env;
use std::io::{BufRead, BufWriter, Read, Write};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use clap::{Parser, Subcommand};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use shard_telemetry::{
    EmbeddedEvictionPolicy, EmbeddedMemoryProfile as Profile, EmbeddedTelemetryConfig,
    EmbeddedTelemetryRuntime as Runtime, ProjectionBatch, ProjectionColumn, ProjectionFilter,
    ProjectionOp, ProjectionQuery, ProjectionSchema, ProjectionSnapshot, ProjectionType as Kind,
    ProjectionValue as Cell, ProjectionVersion, S3ObjectStoreConfig,
};

mod queries;
#[cfg(test)]
mod tests;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const ROWS: u64 = 99_997_497;
const BATCH: u64 = 4096;
const ORDINAL: &str = "_source_row";
const ALL: &str = "_all_hits";
const DDL: [u8; 32] = [
    0x40, 0xc3, 0xd9, 0x68, 0xef, 0x77, 0x8a, 0x6a, 0xfa, 0xee, 0xa0, 0x31, 0x2b, 0x2f, 0x29, 0x8e,
    0x35, 0x62, 0x8c, 0x03, 0x50, 0x06, 0x01, 0xf9, 0xab, 0x9b, 0xcf, 0x8f, 0x50, 0xc1, 0xa9, 0x6e,
];

#[derive(Parser)]
struct Args {
    #[arg(long)]
    ddl: PathBuf,
    #[arg(long)]
    directory: PathBuf,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Load,
    Readback,
    Query { number: u8 },
}

struct Layout {
    tables: [ProjectionSchema; 2],
    // Source order, destination and logical SQL type. SMALLINT widens only after validation.
    fields: Vec<(usize, String)>,
}

fn column(name: &str, kind: Kind) -> ProjectionColumn {
    ProjectionColumn {
        name: name.into(),
        kind,
        nullable: false,
    }
}

impl Layout {
    fn pinned(ddl: &str) -> Result<Self> {
        if Sha256::digest(ddl.as_bytes()).as_slice() != DDL {
            return Err("unexpected ClickBench schema digest".into());
        }
        Self::parse(ddl)
    }

    fn parse(ddl: &str) -> Result<Self> {
        let mut tables = ["hits", "hits_extra"].map(|name| ProjectionSchema {
            name: name.into(),
            columns: vec![column(ORDINAL, Kind::UInt64)],
        });
        // The native scalar count requires a group key. Charge it to every row.
        tables[0].columns.push(column(ALL, Kind::UInt32));
        let mut fields = Vec::new();
        for line in ddl
            .lines()
            .filter_map(|s| s.trim().strip_suffix(" NOT NULL,"))
        {
            let (name, sql) = line.split_once(' ').ok_or("invalid DDL column")?;
            let kind = match sql {
                "BIGINT" | "TIMESTAMP" => Kind::Int64,
                "INTEGER" | "SMALLINT" | "Date" => Kind::Int32,
                "TEXT" | "CHAR" | "VARCHAR(255)" => Kind::String,
                _ => return Err("unexpected logical type".into()),
            };
            // Keep every named query input together. The remaining columns are still
            // published and verified, with their original types.
            let primary =
                fields.len() < 54 || matches!(name, "DontCountHits" | "URLHash" | "RefererHash");
            let table = usize::from(!primary);
            tables[table].columns.push(column(name, kind));
            fields.push((table, sql.to_owned()));
        }
        if fields.len() != 105 || tables.iter().any(|t| t.columns.len() > 64) {
            return Err("unexpected projection layout".into());
        }
        Ok(Self { tables, fields })
    }

    fn split(&self, ordinal: u64, row: Vec<Value>) -> Result<[Vec<Cell>; 2]> {
        if row.len() != self.fields.len() {
            return Err("wrong source width".into());
        }
        let mut pair = [
            vec![Cell::UInt64(ordinal), Cell::UInt32(1)],
            vec![Cell::UInt64(ordinal)],
        ];
        for ((side, sql), value) in self.fields.iter().zip(row) {
            let cell = match (sql.as_str(), value) {
                ("TEXT" | "CHAR" | "VARCHAR(255)", Value::String(s)) => Cell::String(s),
                (kind, Value::Number(n)) => {
                    let n = n.as_i64().ok_or("expected a signed integer")?;
                    match kind {
                        "SMALLINT" => Cell::Int32(i16::try_from(n)?.into()),
                        "INTEGER" | "Date" => Cell::Int32(i32::try_from(n)?),
                        "BIGINT" | "TIMESTAMP" => Cell::Int64(n),
                        _ => return Err("expected text".into()),
                    }
                }
                _ => return Err("null or mistyped source value".into()),
            };
            pair[*side].push(cell);
        }
        Ok(pair)
    }

    fn join(&self, ordinal: u64, left: Vec<Cell>, right: Vec<Cell>) -> Result<Vec<Cell>> {
        let mut halves = [left.into_iter(), right.into_iter()];
        if halves
            .iter_mut()
            .any(|h| h.next() != Some(Cell::UInt64(ordinal)))
            || halves[0].next() != Some(Cell::UInt32(1))
        {
            return Err("missing, reordered or misaligned projection row".into());
        }
        let mut row = Vec::with_capacity(self.fields.len());
        for (side, _) in &self.fields {
            row.push(halves[*side].next().ok_or("short projection row")?);
        }
        if halves.iter_mut().any(|h| h.next().is_some()) {
            return Err("extra projection cell".into());
        }
        Ok(row)
    }
}

fn position(rows: u64) -> ProjectionVersion {
    ProjectionVersion {
        generation: rows.div_ceil(BATCH),
        rows,
    }
}

fn load(
    db: &Runtime,
    tenant: &str,
    layout: &Layout,
    mut input: impl BufRead,
    rows: u64,
) -> Result<()> {
    for schema in &layout.tables {
        db.create_projection(tenant, schema)?;
        if db.open_projection(tenant, &schema.name)?.version() != position(0) {
            return Err("nonempty projection, use a fresh prefix".into());
        }
    }
    let mut done = 0;
    let mut line = Vec::new();
    while done < rows {
        let before = position(done);
        let mut batches = layout.tables.each_ref().map(|s| ProjectionBatch {
            columns: s.columns.iter().map(|c| c.name.clone()).collect(),
            rows: Vec::new(),
        });
        for _ in 0..BATCH.min(rows - done) {
            line.clear();
            input.by_ref().take(1 << 20).read_until(b'\n', &mut line)?;
            if !line.ends_with(b"\n") {
                return Err("truncated or oversized input row".into());
            }
            let [left, right] = layout.split(done, serde_json::from_slice(&line)?)?;
            batches[0].rows.push(left);
            batches[1].rows.push(right);
            done += 1;
        }
        // Two conditional publications are not atomic. Never retry an ambiguous
        // append or issue a success receipt for a partially advanced pair.
        for (schema, batch) in layout.tables.iter().zip(&batches) {
            let ack = db.append_projection(tenant, &schema.name, before.generation, batch)?;
            if ack != position(done) {
                return Err("incomplete projection acknowledgement".into());
            }
        }
    }
    if !input.fill_buf()?.is_empty() {
        return Err("excess source rows".into());
    }
    db.drain()?;
    Ok(())
}

fn snapshots<'a>(
    db: &'a Runtime,
    tenant: &str,
    layout: &Layout,
    rows: u64,
) -> Result<[ProjectionSnapshot<'a>; 2]> {
    let open = |s: &ProjectionSchema| -> Result<_> {
        let snapshot = db.open_projection(tenant, &s.name)?;
        if snapshot.schema() != s || snapshot.version() != position(rows) {
            return Err("incomplete or incompatible published pair".into());
        }
        Ok(snapshot)
    };
    Ok([open(&layout.tables[0])?, open(&layout.tables[1])?])
}

fn readback(
    pair: &[ProjectionSnapshot<'_>; 2],
    layout: &Layout,
    mut output: impl Write,
) -> Result<()> {
    let mut left = pair[0].cursor(0)?;
    let mut right = pair[1].cursor(0)?;
    let mut next = 0;
    while let Some(a) = left.next_page(BATCH as usize)? {
        let b = right
            .next_page(BATCH as usize)?
            .ok_or("missing second projection")?;
        if a.version != b.version
            || a.rows.len() != b.rows.len()
            || left.position() != right.position()
        {
            return Err("projection pages disagree".into());
        }
        for (a, b) in a.rows.into_iter().zip(b.rows) {
            // Keep the native type tags for the independent verifier.
            serde_json::to_writer(&mut output, &(next, layout.join(next, a, b)?))?;
            output.write_all(b"\n")?;
            next += 1;
        }
    }
    if next != pair[0].version().rows || right.next_page(1)?.is_some() {
        return Err("projection readback length mismatch".into());
    }
    output.flush()?;
    Ok(())
}

fn cpu_ns() -> u64 {
    let cpu = rustix::time::clock_gettime(rustix::time::ClockId::ProcessCPUTime);
    cpu.tv_sec as u64 * 1_000_000_000 + cpu.tv_nsec as u64
}

fn peak_rss_kib() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let field = status.lines().find_map(|s| s.strip_prefix("VmHWM:"))?;
    field.split_whitespace().next()?.parse().ok()
}

fn main() -> Result<()> {
    let args = Args::parse();
    let layout = Layout::pinned(&std::fs::read_to_string(args.ddl)?)?;
    let tenant = env::var("ST_TENANT")?;
    let prefix = env::var("ST_S3_PREFIX")?;
    if tenant.trim().is_empty() || prefix.split('/').any(|p| matches!(p, "" | "." | "..")) {
        return Err("dedicated tenant and fresh S3 prefix required".into());
    }
    let archive = S3ObjectStoreConfig {
        bucket: env::var("ST_S3_BUCKET")?,
        region: Some(env::var("ST_S3_REGION")?),
        prefix,
        endpoint: None,
        allow_http: false,
        virtual_hosted_style: false,
    };
    let profile = if matches!(args.command, Command::Load) {
        Profile::Writer
    } else {
        Profile::Reader
    };
    let mut config = EmbeddedTelemetryConfig::bounded(
        &args.directory,
        Duration::from_secs(86400),
        EmbeddedEvictionPolicy::OffloadToS3(archive),
    )
    .with_memory_profile(profile, env::var("ST_MAX_RAM_BYTES")?.parse()?)
    .with_max_ssd_bytes(env::var("ST_MAX_SSD_BYTES")?.parse()?);
    config.store.retention = None;
    std::fs::create_dir(&args.directory)?;
    let start = Instant::now();
    let db = Runtime::open(config)?;
    db.mark_ready()?;
    let startup = start.elapsed().as_secs_f64();
    match args.command {
        Command::Load => {
            if db.is_read_only() {
                return Err("expected a fresh writable archive".into());
            }
            load(&db, &tenant, &layout, std::io::stdin().lock(), ROWS)?;
            let h = db.storage_health()?;
            if h.ssd_budget_exceeded {
                return Err("writer exceeded managed SSD allowance".into());
            }
            let stats = db
                .projection_object_stats()
                .ok_or("missing archive stats")?;
            println!(
                "{}",
                json!({
                    "startup":startup, "logical_rows":ROWS, "physical_rows":2*ROWS,
                    "writer_cpu_ns":cpu_ns(), "writer_peak_rss_kib":peak_rss_kib(),
                    "published_groups":2*position(ROWS).generation,
                    "projection_put_bytes":stats.put_bytes, "projection_puts":stats.put_requests,
                    "local_bytes":h.data_directory_bytes, "local_allocated_bytes":h.allocated_data_directory_bytes,
                    "wal_payload_bytes":h.retained_payload_bytes,
                })
            );
        }
        Command::Readback => {
            let pair = snapshots(&db, &tenant, &layout, ROWS)?;
            readback(&pair, &layout, BufWriter::new(std::io::stdout().lock()))?;
        }
        Command::Query { number } => {
            let pair = snapshots(&db, &tenant, &layout, ROWS)?;
            let mut output = std::io::stdout().lock();
            output.write_all(b"ready\n")?;
            output.flush()?;
            let mut input = std::io::stdin().lock();
            for _ in 0..3 {
                let mut request = [0];
                input.read_exact(&mut request)?;
                if request != [1] {
                    return Err("expected one query request".into());
                }
                let cpu = cpu_ns();
                let answer = match queries::execute(&pair[0], number) {
                    Ok(answer) => answer,
                    Err(error) => {
                        if error.to_string().contains("capacity") {
                            output.write_all(b"capacity\n")?;
                            output.flush()?;
                        }
                        return Err(error);
                    }
                };
                let used = cpu_ns().saturating_sub(cpu);
                serde_json::to_writer(
                    &mut output,
                    &json!({"answer":answer,
                    "cpu_ns":used, "peak_rss_kib":peak_rss_kib()}),
                )?;
                output.write_all(b"\n")?;
                output.flush()?;
            }
        }
    }
    if db.storage_health()?.ssd_budget_exceeded {
        return Err("managed SSD allowance exceeded".into());
    }
    Ok(())
}
