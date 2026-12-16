//! One ordered fragment for the sender and its independent native read probe.
use std::fmt::Write as _;
use std::fs::File;
use std::io::{BufWriter, Cursor, Write};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use shard_telemetry::{NativeExchange, NativeExchangeKind, NativeExchangeObserver};

use crate::Result;

#[derive(Serialize)]
struct Event {
    kind: &'static str,
    sender_index: u64,
    operation: &'static str,
    phase: &'static str,
    component: &'static str,
    retry: bool,
    failed: bool,
    sent_bytes: u64,
    received_bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    request_body_bytes: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    response_body_bytes: Option<usize>,
}

#[derive(Default, Serialize)]
struct ReadTraffic {
    records: u64,
    sent_bytes: u64,
    received_bytes: u64,
}

struct Output {
    writer: BufWriter<File>,
    hash: Sha256,
    records: u64,
    active_reads: ReadTraffic,
}

impl Output {
    fn write(&mut self, mut event: Event) -> Result<()> {
        event.sender_index = self
            .records
            .checked_add(1)
            .ok_or("too many sender attempts")?;
        if event.phase == "active_reads" {
            let reads = &mut self.active_reads;
            reads.records += 1;
            reads.sent_bytes = reads
                .sent_bytes
                .checked_add(event.sent_bytes)
                .ok_or("read request bytes overflow")?;
            reads.received_bytes = reads
                .received_bytes
                .checked_add(event.received_bytes)
                .ok_or("read reply bytes overflow")?;
        } else if self.records == self.active_reads.records && event.component == "authentication" {
            event.phase = "startup";
        }
        // Static labels and integer fields only. Do not buffer the attempt list.
        let mut line = [0; 512];
        let mut cursor = Cursor::new(line.as_mut_slice());
        serde_json::to_writer(&mut cursor, &event)?;
        cursor.write_all(b"\n")?;
        let len = cursor.position() as usize;
        self.writer.write_all(&line[..len])?;
        self.hash.update(&line[..len]);
        self.records = event.sender_index;
        Ok(())
    }
}

pub(super) struct Recorder {
    output: Mutex<Output>,
    failed: AtomicBool,
}

impl std::fmt::Debug for Recorder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Recorder")
    }
}

impl Recorder {
    pub(super) fn new(path: &Path) -> Result<Self> {
        let mut options = File::options();
        options.create_new(true).write(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let output = Output {
            writer: BufWriter::with_capacity(64 << 10, options.open(path)?),
            hash: Sha256::new(),
            records: 0,
            active_reads: ReadTraffic::default(),
        };
        Ok(Self {
            output: Mutex::new(output),
            failed: AtomicBool::new(false),
        })
    }

    fn record(&self, event: Event) {
        // A failed observer cannot reclassify a delivered append as retryable.
        if !self.failed.load(Ordering::Relaxed)
            && !self
                .output
                .lock()
                .is_ok_and(|mut output| output.write(event).is_ok())
        {
            self.failed.store(true, Ordering::Relaxed);
        }
    }

    pub(super) fn check(&self) -> Result<()> {
        if self.failed.load(Ordering::Relaxed) {
            return Err("sender observation write failed".into());
        }
        Ok(())
    }

    pub(super) fn finish(&self, native: bool) -> Result<Value> {
        self.check()?;
        let mut output = self
            .output
            .lock()
            .map_err(|_| "sender observation unavailable")?;
        output.writer.flush()?;
        let mut hash = String::with_capacity(64);
        for byte in output.hash.clone().finalize() {
            write!(hash, "{byte:02x}")?;
        }
        let mut receipt = json!({
            "records":output.records, "sha256":hash,
            "client":if native { "native+hyper-http1" } else { "hyper-http1" },
        });
        if output.active_reads.records != 0 {
            receipt["active_reads"] = serde_json::to_value(&output.active_reads)?;
        }
        Ok(receipt)
    }

    pub(super) fn http(
        &self,
        payload: bool,
        sent: u64,
        received: u64,
        bodies: Option<(usize, usize)>,
    ) {
        self.record(Event {
            kind: "wire",
            sender_index: 0,
            operation: if payload { "OTLP" } else { "HTTP" },
            phase: if payload { "ingest" } else { "flush" },
            component: if payload { "payload" } else { "control" },
            retry: false,
            failed: bodies.is_none(),
            sent_bytes: sent,
            received_bytes: received,
            request_body_bytes: bodies.map(|b| b.0),
            response_body_bytes: bodies.map(|b| b.1),
        });
    }

    fn native(
        &self,
        exchange: NativeExchange,
        phase: &'static str,
        component: &'static str,
        retry: bool,
    ) {
        self.record(Event {
            kind: "wire",
            sender_index: 0,
            operation: "NATIVE",
            phase,
            component,
            retry,
            failed: exchange.failed,
            sent_bytes: exchange.sent_bytes,
            received_bytes: exchange.received_bytes,
            request_body_bytes: None,
            response_body_bytes: None,
        });
    }
}

impl NativeExchangeObserver for Recorder {
    fn observe(&self, exchange: NativeExchange) {
        use NativeExchangeKind::*;
        let (phase, component, retry) = match exchange.kind {
            Authentication => ("ingest", "authentication", false),
            Request => ("startup", "describe", false),
            LogNegotiation => ("ingest", "negotiation", false),
            LogSlice { retry } => ("ingest", "payload", retry),
        };
        self.native(exchange, phase, component, retry);
    }
}

// An ordinary request on this separate client can only be a page query.
#[derive(Debug)]
pub(super) struct ProbeObserver(pub(super) Arc<Recorder>);

impl NativeExchangeObserver for ProbeObserver {
    fn observe(&self, exchange: NativeExchange) {
        let component = match exchange.kind {
            NativeExchangeKind::Authentication => "authentication",
            NativeExchangeKind::Request => "payload",
            _ => return self.0.failed.store(true, Ordering::Relaxed),
        };
        self.0.native(exchange, "active_reads", component, false);
    }
}
