//! A single ordered source and one acknowledged submission at a time.
use std::io::BufRead;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
    mpsc,
};
use std::time::Duration;

use eden_logger::declared::{Receiver, Sink};
use serde::Serialize;
use serde_json::{Value, json};
use shard_telemetry::{
    EdenLogAck, EdenLogger, EdenLoggerConfig, EmbeddedTelemetryRuntime, NativeLogTransferError,
    NativeLogTransferFormat, NativePartitionAck,
};

use crate::Result;
use crate::config::{Arm, Config};
use crate::counters::{Clock, Stage, rate};
use crate::input::{Pin, Row, Stream};
use crate::mapping::{self, Coverage, Mapping, Output, Templates};
use crate::memory::{Plan, SENDER_BYTES, producer_limits};
use crate::reads::{Ingestion, Probe, Reader};
use crate::wire::Wire;

#[derive(Default, Serialize)]
struct Transfers {
    confirmed_ranges: u64,
    partial_confirmed_rows: u64,
    otlp_body_bytes: u64,
    otlp_peak_body_bytes: Option<usize>,
    otlp_body_limit_bytes: Option<usize>,
    native_frame_limit_bytes: Option<usize>,
    otlp_response_bytes: u64,
    negotiated_columns: u64,
    negotiated_envelopes: u64,
    typed_pages: u64,
    native_retries: u64,
    attempted_id: Option<String>,
}

#[derive(Default)]
struct Stats {
    startup: Stage,
    input: Stage,
    conversion: Stage,
    ack: Stage,
    stop_producer: Stage,
    flush: Stage,
    mapping: Mapping,
    coverage: Coverage,
    transfer: Transfers,
    acknowledged: Arc<AtomicU64>,
    read_results: Option<Value>,
    storage: Option<Value>,
    submitted_batches: u64,
    completed_source_batches: u64,
    through_last_ack_ns: u64,
    through_flush_ns: u64,
    submission_error: Option<String>,
    settlement_error: Option<String>,
}

pub fn receipt_rows(ranges: impl Iterator<Item = (u64, u64)>) -> Result<u64> {
    let mut rows = 0_u64;
    for (first, last) in ranges {
        rows = last
            .checked_sub(first)
            .and_then(|n| n.checked_add(1))
            .and_then(|n| rows.checked_add(n))
            .ok_or("invalid or overflowing acknowledged range")?;
    }
    Ok(rows)
}

fn confirmed_rows(acks: &[NativePartitionAck]) -> Result<u64> {
    receipt_rows(acks.iter().map(|ack| (ack.first_offset, ack.last_offset)))
}

impl Transfers {
    fn observe_body(&mut self, bytes: usize) {
        self.otlp_body_bytes += bytes as u64;
        self.otlp_peak_body_bytes = Some(bytes.max(self.otlp_peak_body_bytes.unwrap_or(0)));
    }

    fn confirm(&mut self, acks: &[NativePartitionAck], expected: usize) -> Result<()> {
        self.confirmed_ranges += acks.len() as u64;
        let rows = confirmed_rows(acks)?;
        if rows != expected as u64 {
            self.partial_confirmed_rows += rows;
            return Err("receipt does not cover the submitted rows".into());
        }
        Ok(())
    }

    fn partial(&mut self, acks: &[NativePartitionAck]) -> Result<()> {
        self.confirmed_ranges += acks.len() as u64;
        self.partial_confirmed_rows += confirmed_rows(acks)?;
        Ok(())
    }
}

struct Worker {
    logger: EdenLogger,
    receipts: mpsc::Receiver<(u128, EdenLogAck)>,
}

struct Destination {
    db: Option<Arc<EmbeddedTelemetryRuntime>>,
    worker: Option<Worker>,
    wire: Option<Wire>,
    staging: Option<(Sink, Receiver)>,
    templates: Templates,
    memory: Plan,
}

fn batch_id(pin: &Pin, first: u64) -> u128 {
    let mut hash = blake3::Hasher::new();
    hash.update(b"shard-telemetry/submission/v1\0");
    hash.update(pin.ordered_digest.as_bytes());
    hash.update(&first.to_le_bytes());
    let mut bytes = [0; 16];
    hash.finalize_xof().fill(&mut bytes);
    u128::from_le_bytes(bytes)
}

impl Destination {
    fn open(cfg: &Config, options: &crate::Load, pin: &Pin) -> Result<Self> {
        let arm = options.arm;
        let declared = options.declared_templates;
        if options.wire_observations.is_some() && !arm.remote() {
            return Err("--wire-observations requires a native or logger-otlp sender".into());
        }
        if declared && !matches!(arm, Arm::Declared | Arm::Native) {
            return Err("--declared-templates requires --arm declared or native".into());
        }
        let mut templates = Templates::default();
        let memory = Plan::from_config(cfg, pin)?;
        let limits = producer_limits(pin, declared);
        let db = (!arm.remote())
            .then(|| cfg.open_with_budget(memory.engine_bytes))
            .transpose()?;
        let mut worker = None;
        if let Some(db) = &db {
            if arm == Arm::Declared {
                let pool = EdenLoggerConfig::buffer_bytes(limits).ok_or("invalid pool size")?;
                let options = EdenLoggerConfig {
                    tenant: cfg.tenant.as_str().into(),
                    limits,
                    max_buffer_bytes: pool,
                    max_batch_bytes: SENDER_BYTES,
                    wait_for_index: true,
                };
                let (tx, receipts) = mpsc::sync_channel(1);
                let logger = db.attach(|| {
                    EdenLogger::start(db.clone(), options, move |key, _, ack| {
                        let _ = tx.send((key, ack));
                    })
                })?;
                templates = Templates::new(declared, pool, |t| logger.register(t))?;
                worker = Some(Worker { logger, receipts });
            }
            db.mark_ready()?;
        }
        let wire = arm
            .remote()
            .then(|| Wire::new(cfg, arm, options.wire_observations.as_deref()))
            .transpose()?;
        let staging = (arm == Arm::Native)
            .then(|| Sink::new(limits))
            .transpose()?;
        if let Some((sink, _)) = &staging {
            let pool = limits.storage_bytes().ok_or("invalid pool size")?;
            templates = Templates::new(declared, pool, |t| sink.register(t))?;
        }
        Ok(Self {
            db,
            worker,
            wire,
            staging,
            templates,
            memory,
        })
    }

    fn submit(
        &self,
        cfg: &Config,
        rows: &[Row],
        id: u128,
        stats: &mut Stats,
        calls: &impl Ingestion,
    ) -> Result<()> {
        let transfer = &mut stats.transfer;
        let expected = rows.len();
        if let Some(worker) = &self.worker {
            let batch = stats.conversion.measure(|| {
                let mut batch =
                    mapping::with_source(&rows[0], |s| Ok(worker.logger.batch(id, s)?))?;
                self.templates
                    .stage(rows, Output::Embedded(&mut batch), &mut stats.coverage)?;
                Ok(batch)
            })?;
            stats.ack.measure(|| {
                let (returned, ack) = calls.call(|| -> Result<_> {
                    batch.submit().map_err(|(e, _)| e)?;
                    Ok(worker
                        .receipts
                        .recv_timeout(Duration::from_secs(cfg.timeout_seconds))?)
                })?;
                if returned != id {
                    return Err("logger completion ID mismatch".into());
                }
                match ack {
                    EdenLogAck::Indexed(ack) => transfer.confirm(&ack.partitions, expected),
                    EdenLogAck::Wal(ack) => {
                        transfer.partial(&ack.partitions)?;
                        Err("expected an indexed durable acknowledgement".into())
                    }
                    EdenLogAck::Rejected(error) => Err(error.into()),
                    EdenLogAck::Uncertain {
                        confirmed, error, ..
                    } => {
                        transfer.partial(&confirmed.partitions)?;
                        Err(format!("uncertain logger append: {error}").into())
                    }
                }
            })?;
        } else if let Some(db) = &self.db {
            let events = stats
                .conversion
                .measure(|| rows.iter().map(mapping::direct).collect())?;
            stats.ack.measure(|| {
                let ack = calls.call(|| db.append_log_events(&cfg.tenant, events, true))?;
                transfer.confirm(&ack.partitions, expected)
            })?;
        } else if let Some(wire) = &self.wire {
            if let (Some((sink, _)), Some((client, options))) = (&self.staging, &wire.native) {
                let batch = stats.conversion.measure(|| {
                    let mut batch = mapping::with_source(&rows[0], |s| Ok(sink.batch(s)?))?;
                    self.templates
                        .stage(rows, Output::Native(&mut batch), &mut stats.coverage)?;
                    Ok(batch)
                })?;
                stats.ack.measure(|| {
                    let report = match calls.call(|| {
                        wire.runtime
                            .block_on(client.append_eden_batch(id, &batch, options))
                    }) {
                        Ok(r) => r,
                        Err(e) => {
                            match &e {
                                NativeLogTransferError::Setup(_) => (),
                                NativeLogTransferError::RowTooLarge { confirmed, .. } => {
                                    transfer.partial(confirmed)?
                                }
                                NativeLogTransferError::Interrupted {
                                    confirmed,
                                    attempted,
                                    ..
                                } => {
                                    transfer.partial(confirmed)?;
                                    transfer.attempted_id = attempted.map(|v| format!("{v:032x}"));
                                }
                            }
                            return Err(e.into());
                        }
                    };
                    match report.format {
                        NativeLogTransferFormat::Columns => transfer.negotiated_columns += 1,
                        NativeLogTransferFormat::Envelopes => transfer.negotiated_envelopes += 1,
                    }
                    transfer.typed_pages += report.typed_pages as u64;
                    transfer.native_retries += report.retries as u64;
                    transfer.confirm(&report.confirmed, expected)
                })?;
            } else {
                let payload = stats
                    .conversion
                    .measure(|| mapping::otlp(rows, cfg.max_request_bytes))?;
                transfer.observe_body(payload.len());
                let bytes = stats.ack.measure(|| calls.call(|| wire.send(payload)))?;
                transfer.otlp_response_bytes += bytes as u64;
            }
        } else {
            return Err("missing destination".into());
        }
        stats
            .acknowledged
            .fetch_add(expected as u64, Ordering::Release);
        Ok(())
    }

    fn settle(&mut self, stats: &mut Stats) -> Result<()> {
        if let Some(worker) = self.worker.take() {
            stats
                .stop_producer
                .measure(|| Ok(worker.logger.shutdown()?))?;
        }
        if let Some(db) = &self.db {
            stats.flush.measure(|| Ok(db.drain()?))?;
        } else if let Some(wire) = &self.wire {
            stats.flush.measure(|| wire.settle())?;
        }
        Ok(())
    }

    fn health(&self) -> Result<Option<Value>> {
        let Some(db) = &self.db else { return Ok(None) };
        let h = db.storage_health()?;
        Ok(Some(json!({
            "local_apparent_bytes":h.data_directory_bytes, "local_allocated_bytes":h.allocated_data_directory_bytes,
            "retained_payload_bytes":h.retained_payload_bytes,"backlog_items":h.backlog_items,
            "backlog_bytes":h.backlog_bytes,"maximum_append_bytes":db.maximum_append_bytes(),
            "publication":db.publication_stats().map(|p| json!({
                "published_groups":p.published_groups,"peak_jobs":p.peak_jobs,
                "peak_handoff_bytes":p.peak_handoff_bytes,"peak_payload_bytes":p.peak_payload_bytes,
                "failures":p.failures,"backpressure":p.backpressure,"pending_jobs":p.jobs,
            })),
        })))
    }
}

fn deliver<R: BufRead>(
    src: &mut Stream<R>,
    pin: &Pin,
    cfg: &Config,
    options: &crate::Load,
    target: &Destination,
    stats: &mut Stats,
    (clock, calls): (&Clock, &impl Ingestion),
) -> Result<()> {
    let arm = options.arm;
    while let Some(rows) = stats.input.measure(|| src.next(pin))? {
        if arm != Arm::Embedded {
            stats.conversion.measure(|| {
                stats
                    .mapping
                    .inspect(&rows, arm == Arm::LoggerOtlp, options.allow_mapped)
            })?;
        }
        let mut first = src.rows - rows.len() as u64;
        // Keep contiguous source runs intact. Do not sort by context or wait
        // for another input batch before settling a declared batch.
        for group in
            rows.chunk_by(|a, b| !matches!(arm, Arm::Declared | Arm::Native) || a.same_context(b))
        {
            let id = batch_id(pin, first);
            stats.transfer.attempted_id = Some(format!("{id:032x}"));
            stats.submitted_batches += 1;
            target.submit(cfg, group, id, stats, calls)?;
            stats.through_last_ack_ns = clock.elapsed_ns();
            stats.transfer.attempted_id = None;
            if let Some(wire) = &target.wire {
                wire.check_observer()?;
            }
            first += group.len() as u64;
        }
        stats.completed_source_batches += 1;
    }
    if stats.acknowledged.load(Ordering::Acquire) != pin.reference.rows {
        return Err("unconfirmed rows at end of stream".into());
    }
    Ok(())
}

pub fn run(options: &crate::Load, cfg: &Config, pin: &Pin) -> Result<()> {
    let mut stats = Stats::default();
    let process = Clock::start();
    let mut target = stats
        .startup
        .measure(|| Destination::open(cfg, options, pin))?;
    stats.transfer.otlp_body_limit_bytes =
        (options.arm == Arm::LoggerOtlp).then_some(cfg.max_request_bytes);
    stats.transfer.native_frame_limit_bytes = target
        .wire
        .as_ref()
        .and_then(|wire| wire.native.as_ref())
        .map(|(_, options)| options.max_frame_bytes);
    let probe = options
        .read_interval_ms
        .map(|ms| {
            Probe::start(
                ms,
                &cfg.tenant,
                pin.reference.rows,
                stats.acknowledged.clone(),
                match &target.wire {
                    Some(wire) => wire.reader(crate::config::client()?),
                    None => Reader::Embedded(target.db.clone().ok_or("missing embedded reader")?),
                },
            )
        })
        .transpose()?;
    let mut src = Stream::new(std::io::stdin().lock());
    let clock = Clock::start();
    let delivered = match &probe {
        Some(reader) => deliver(
            &mut src,
            pin,
            cfg,
            options,
            &target,
            &mut stats,
            (&clock, reader),
        ),
        None => deliver(
            &mut src,
            pin,
            cfg,
            options,
            &target,
            &mut stats,
            (&clock, &()),
        ),
    };
    if let Err(e) = delivered {
        stats.submission_error = Some(e.to_string());
    }
    if let Some(probe) = probe {
        match probe.finish() {
            Ok(results) => stats.read_results = Some(results),
            Err(e) => stats.submission_error = Some(e.to_string()),
        }
    }
    if let Err(e) = target.settle(&mut stats) {
        stats.settlement_error = Some(e.to_string());
    }
    stats.through_flush_ns = clock.elapsed_ns();
    let (capture, capture_error) =
        match target.wire.as_ref().map_or(Ok(None), Wire::finish_observer) {
            Ok(capture) => (capture, None),
            Err(error) => (None, Some(error.to_string())),
        };
    let process_result = process.report();
    stats.storage = target.health()?;
    // Keep observer teardown outside delivery timing. Detached workers can
    // retain the last adapter even after the embedded runtime is released.
    let s3_capture_error = if cfg.s3 && target.db.is_some() {
        drop(target.db.take());
        shard_telemetry::S3ObjectStore::finish_client_observations()
            .err()
            .map(|error| error.to_string())
    } else {
        None
    };
    let rows = stats.acknowledged.load(Ordering::Acquire);
    let completed = stats.submission_error.is_none()
        && stats.settlement_error.is_none()
        && s3_capture_error.is_none()
        && capture_error.is_none();
    let exact =
        completed && stats.mapping.changed_rows == 0 && stats.transfer.negotiated_envelopes == 0;
    println!(
        "{}",
        json!({
            "arm":options.arm,"settings":cfg,"source_id":pin.source_id,"reference":pin.reference,
            "ordered_digest":src.digest(),"arrow_bytes":src.arrow_bytes,"stream_bytes":src.streamed_bytes,
            "input_rows":src.rows,"acknowledged_rows":rows,"completed_source_batches":stats.completed_source_batches,
            "submitted_batches":stats.submitted_batches,"mapping":stats.mapping,"transfers":stats.transfer,
            "wire_capture":capture,"wire_capture_error":capture_error,
            "s3_capture_error":s3_capture_error,
            "template_input":target.templates.receipt(&stats.coverage),
            "memory":target.memory,
            "ack_boundary": if options.arm == Arm::LoggerOtlp { "otlp_acceptance" } else { "durable_indexed" },
            "completed":completed,"eligible_for_cold_verification":exact,"cold_verified":false,
            "submission_error":stats.submission_error,"settlement_error":stats.settlement_error,
            "through_last_ack_ns":stats.through_last_ack_ns,"through_flush_ns":stats.through_flush_ns,
            "ack_rows_per_second_per_core":rate(rows,stats.through_last_ack_ns,cfg.cores),
            "settled_rows_per_second_per_core":completed.then(|| rate(rows,stats.through_flush_ns,cfg.cores)),
            "process":process_result,"producer":src.producer,"startup":stats.startup.report(),
            "input":stats.input.report(),"conversion":stats.conversion.report(),"ack":stats.ack.report(),
            "stop_producer":stats.stop_producer.report(),"flush":stats.flush.report(),
            "reads":stats.read_results,"storage":stats.storage
        })
    );
    if !completed {
        return Err("load failed, preserve the run report and source".into());
    }
    Ok(())
}

#[test]
fn body_peak_is_an_observation_separate_from_limits_and_totals() {
    let mut transfer = Transfers::default();
    assert!(transfer.otlp_peak_body_bytes.is_none());
    assert!(transfer.native_frame_limit_bytes.is_none());
    transfer.otlp_body_limit_bytes = Some(200);
    for bytes in [10, 103, 11] {
        transfer.observe_body(bytes);
    }
    assert_eq!(transfer.otlp_peak_body_bytes, Some(103));
    assert_eq!(transfer.otlp_body_bytes, 124);
    assert_eq!(transfer.otlp_body_limit_bytes, Some(200));
}
