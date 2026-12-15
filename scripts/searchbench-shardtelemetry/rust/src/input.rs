//! A fixed, neutral sequence of the sixteen pinned Parquet columns.
use std::io::{BufRead, Read};

use serde::{Deserialize, Serialize};

use crate::{Error, Result};

pub const MIB: usize = 1 << 20;
pub const MAX_ROWS: usize = 65_536;
pub const MAX_PAIRS: usize = 262_144;
pub const MAX_STREAM_BATCH: usize = 64 * MIB;
pub type Pairs = Vec<(String, String)>;

#[derive(Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Reference {
    pub rows: u64,
    pub multiset_digest: String,
    pub min_timestamp_ns: u64,
    pub max_timestamp_ns: u64,
}

#[derive(Deserialize)]
pub struct Pin {
    pub version: u32,
    pub source_id: String,
    pub ordered_digest: String,
    pub batch_rows: usize,
    pub arrow_bytes: usize,
    pub max_request_bytes: usize,
    pub reference: Reference,
}

impl Pin {
    pub fn open(path: &std::path::Path) -> Result<Self> {
        let mut bytes = Vec::new();
        std::fs::File::open(path)?
            .take(MIB as u64 + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() > MIB {
            return Err("input manifest exceeds 1 MiB".into());
        }
        let pin: Pin = serde_json::from_slice(&bytes)?;
        if pin.version != 1
            || !(1..=MAX_ROWS).contains(&pin.batch_rows)
            || !(1..=16 * MIB).contains(&pin.max_request_bytes)
            || ![16 * MIB, 32 * MIB, 64 * MIB].contains(&pin.arrow_bytes)
            || pin.reference.rows == 0
            || pin.reference.min_timestamp_ns > pin.reference.max_timestamp_ns
            || pin.reference.multiset_digest.len() != 128
            || !pin
                .reference
                .multiset_digest
                .bytes()
                .all(|x| x.is_ascii_hexdigit())
            || blake3::Hash::from_hex(&pin.source_id).is_err()
            || blake3::Hash::from_hex(&pin.ordered_digest).is_err()
        {
            return Err("invalid input manifest or limits".into());
        }
        Ok(pin)
    }
}

// The JSON sequence uses verify_readback.SOURCE_COLUMNS in its original order.
// Maps are lists of pairs to preserve duplicate keys and their order.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Row {
    pub timestamp: u64,
    pub observed_ms: u64,
    pub trace: String,
    pub span: String,
    pub flags: u32,
    pub number: i32,
    pub severity: String,
    pub body: String,
    pub service: String,
    pub resource_url: String,
    pub scope_url: String,
    pub scope_name: String,
    pub scope_version: String,
    pub resource: Pairs,
    pub scope: Pairs,
    pub attributes: Pairs,
}

impl Row {
    pub fn observed(&self) -> Result<u64> {
        self.observed_ms
            .checked_mul(1_000_000)
            .ok_or_else(|| "observed timestamp overflow".into())
    }

    pub fn same_context(&self, other: &Row) -> bool {
        self.resource == other.resource
            && self.resource_url == other.resource_url
            && self.scope == other.scope
            && self.scope_name == other.scope_name
            && self.scope_version == other.scope_version
            && self.scope_url == other.scope_url
    }

    fn validate(&self) -> Result<()> {
        self.observed()?;
        let mut services = self
            .resource
            .iter()
            .filter(|(name, _)| name == "service.name");
        if services.next().map_or("", |(_, value)| value.as_str()) != self.service
            || services.next().is_some()
        {
            return Err("ServiceName differs from the unique service.name".into());
        }
        id::<16>(&self.trace)?;
        id::<8>(&self.span)?;
        Ok(())
    }
}

pub fn id<const N: usize>(s: &str) -> Result<Option<[u8; N]>> {
    if s.is_empty() {
        return Ok(None);
    }
    if s.len() != N * 2
        || !s
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    {
        return Err(
            "unsupported trace or span identifier, expected canonical lowercase hex".into(),
        );
    }
    let mut bytes = [0_u8; N];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&s[index * 2..index * 2 + 2], 16)?;
    }
    if bytes == [0; N] {
        return Err("unsupported zero trace or span identifier".into());
    }
    Ok(Some(bytes))
}

#[derive(Deserialize, Serialize, Debug)]
#[serde(deny_unknown_fields)]
pub struct Producer {
    pub setup_ns: u64,
    pub decode_ns: u64,
    pub encode_ns: u64,
    pub pipe_ns: u64,
    pub cpu_ns: u64,
    pub peak_rss_bytes: u64,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Frame {
    Batch {
        rows: usize,
        arrow_bytes: usize,
    },
    End {
        rows: u64,
        source_id: String,
        producer: Producer,
    },
}

pub struct Stream<R> {
    source: R,
    buffer: Vec<u8>,
    ordered: blake3::Hasher,
    pub rows: u64,
    pub streamed_bytes: u64,
    pub arrow_bytes: u64,
    pub producer: Option<Producer>,
}

impl<R: BufRead> Stream<R> {
    pub fn new(source: R) -> Self {
        let mut ordered = blake3::Hasher::new();
        ordered.update(b"shard-telemetry/input-order/v1\0");
        Self {
            source,
            buffer: Vec::new(),
            ordered,
            rows: 0,
            streamed_bytes: 0,
            arrow_bytes: 0,
            producer: None,
        }
    }

    fn line(&mut self) -> Result<()> {
        self.buffer.clear();
        let n = (&mut self.source)
            .take(MIB as u64 + 1)
            .read_until(b'\n', &mut self.buffer)?;
        if n > MIB || self.buffer.last() != Some(&b'\n') {
            return Err("incomplete input or line over 1 MiB".into());
        }
        self.streamed_bytes += n as u64;
        Ok(())
    }

    pub fn digest(&self) -> String {
        self.ordered.finalize().to_hex().to_string()
    }

    pub fn next(&mut self, pin: &Pin) -> Result<Option<Vec<Row>>> {
        self.line()?;
        let (n, decoded) = match serde_json::from_slice::<Frame>(&self.buffer)? {
            Frame::Batch { rows, arrow_bytes } => (rows, arrow_bytes),
            Frame::End {
                rows,
                source_id,
                producer,
            } => {
                if !self.source.fill_buf()?.is_empty()
                    || rows != self.rows
                    || rows != pin.reference.rows
                    || source_id != pin.source_id
                    || self.digest() != pin.ordered_digest
                {
                    return Err(
                        "source identity, order, count or stream terminator mismatch".into(),
                    );
                }
                self.producer = Some(producer);
                return Ok(None);
            }
        };
        if n == 0
            || n > pin.batch_rows
            || n > MAX_ROWS
            || decoded > pin.arrow_bytes
            || self.rows.saturating_add(n as u64) > pin.reference.rows
        {
            return Err("input batch outside pinned bounds".into());
        }
        self.arrow_bytes += decoded as u64;
        self.ordered.update(&self.buffer);
        let mut frame_bytes = 0;
        let mut pairs = 0;
        let mut rows = Vec::with_capacity(n);
        for _ in 0..n {
            self.line()?;
            frame_bytes += self.buffer.len();
            if frame_bytes > MAX_STREAM_BATCH || self.buffer.first() != Some(&b'[') {
                return Err("expected a bounded column sequence".into());
            }
            self.ordered.update(&self.buffer);
            let row: Row = serde_json::from_slice(&self.buffer).map_err(|error| -> Error {
                format!("unsupported typed source row {} (required strings, exact integers and ordered string pairs): {error}", self.rows).into()
            })?;
            row.validate()?;
            pairs += row.resource.len() + row.scope.len() + row.attributes.len();
            if pairs > MAX_PAIRS {
                return Err("input batch exceeds attribute allowance".into());
            }
            rows.push(row);
            self.rows += 1;
        }
        Ok(Some(rows))
    }
}
