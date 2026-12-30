#[cfg(feature = "declared-log-packs")]
mod declared_pack;

use super::*;
use crate::ingest_pack::{decode_indexed_ingest_frames, decompress_indexed_ingest_frame};
use crate::structural::pack::{Packer, Templates};
use crate::{
    EmbeddedTelemetryConfig, NativeQueryWorkLimits, TelemetryRouter, TelemetryValue,
    decode_structural_block,
};
use ::eden_logger::declared::{Kind, Parameter, Render};
use std::num::NonZeroU16;
use std::sync::mpsc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn config() -> EdenLoggerConfig {
    let limits = Limits {
        templates: 2,
        batches: 2,
        records: 512,
        values: 4096,
        bytes: 64 << 10,
    };
    EdenLoggerConfig {
        tenant: "test".into(),
        limits,
        max_buffer_bytes: EdenLoggerConfig::buffer_bytes(limits).expect("pool"),
        max_batch_bytes: 2 << 20,
        wait_for_index: true,
    }
}

static DATA: Template = Template {
    id: "write",
    level: LogLevel::Info,
    audience: LogAudience::Internal,
    literals: &["device=", " written=", " bytes latency=", "ns"],
    parameters: &[
        Parameter {
            name: "device",
            kind: Kind::Text,
            render: Render::Display,
            unit: None,
            missing: None,
        },
        Parameter {
            name: "bytes",
            kind: Kind::U64,
            render: Render::Display,
            unit: Some("By"),
            missing: None,
        },
        Parameter {
            name: "latency",
            kind: Kind::F64,
            render: Render::Fixed(1),
            unit: Some("ns"),
            missing: None,
        },
    ],
};

#[test]
fn producer_queues_keep_one_budget_and_replay_identical_declared_rows() {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos() as u64;
    let dir = std::env::temp_dir().join(format!("logger-owners-{}-{now}", std::process::id()));
    let setup = crate::EmbeddedWriterConfig::bounded(
        &dir,
        Duration::from_secs(600),
        crate::EmbeddedEvictionPolicy::Delete,
        crate::EmbeddedWriterOptions::new(
            128 << 20,
            crate::WriterPlacement::Automatic { max_cores: 2 },
        ),
    )
    .expect("plan");
    let owners = setup.plan().owner_cpus.len();
    let db = Arc::new(setup.clone().open().expect("open"));
    let mut options = config();
    options.limits.batches = owners;
    let bytes = EdenLoggerConfig::owner_buffer_bytes(options.limits, owners).expect("total");
    options.max_buffer_bytes = bytes - 1;
    assert!(
        EdenLogger::start_per_owner(Arc::clone(&db), options.clone(), |_, _, _, _| {}).is_err()
    );
    options.max_buffer_bytes += 1;
    let (tx, rx) = mpsc::channel();
    let queues = EdenLogger::start_per_owner(
        Arc::clone(&db),
        options.clone(),
        move |owner, id, batch, ack| {
            let Value::Text(text) = batch
                .records()
                .next()
                .expect("row")
                .arguments()
                .next()
                .expect("argument")
                .1
            else {
                panic!("type")
            };
            tx.send((owner, id, text.as_ptr() as usize, ack))
                .expect("outcome");
        },
    )
    .expect("pool");
    db.mark_ready().expect("ready");
    assert_eq!(queues.len(), owners);
    let router = TelemetryRouter::new(NonZeroU16::new(owners as u16).expect("partitions"));
    let traces: Vec<_> = (0..owners)
        .map(|owner| {
            (1..500_u128)
                .map(|n| crate::TraceId::from_bytes(n.to_be_bytes()).expect("id"))
                .find(|&id| router.log("test", Some(id), &[]).partition_id.get() == owner as u32)
                .expect("routed")
                .to_string()
        })
        .collect();
    let fill = |batch: &mut EdenLogBatch<'_>, definition: &Registered| {
        for (i, trace) in traces.iter().enumerate() {
            let ctx = Context {
                timestamp_unix_nanos: now + i as u64,
                trace_id: Some(trace),
                ..Default::default()
            };
            assert_eq!(
                batch.push(
                    definition,
                    ctx,
                    &[
                        Value::Text("disk"),
                        Value::U64(123),
                        Value::F64Bits(3.5_f64.to_bits())
                    ]
                ),
                Ok(Outcome::Staged)
            );
        }
    };
    let mut leases = Vec::new();
    for (owner, queue) in queues.iter().enumerate() {
        let definition = queue.register(&DATA).expect("register");
        let mut batch = queue
            .batch(10 + owner as u128, Source::default())
            .expect("partial");
        assert!(matches!(
            queue.batch(20, Source::default()),
            Err(Error::Full)
        ));
        fill(&mut batch, &definition);
        leases.push(batch);
    }
    let mut inputs = Vec::new();
    for batch in leases {
        let Value::Text(text) = batch
            .records()
            .next()
            .expect("row")
            .arguments()
            .next()
            .expect("argument")
            .1
        else {
            panic!("type")
        };
        inputs.push(text.as_ptr() as usize);
        batch.submit().expect("send");
    }
    for queue in queues {
        queue.shutdown().expect("flush and join");
    }
    let mut acks = Vec::new();
    for (index, id, input, ack) in rx {
        assert_eq!(id, 10 + index as u128);
        assert_eq!(input, inputs[index]);
        let EdenLogAck::Indexed(receipt) = ack else {
            panic!("ack {ack:?}")
        };
        assert_eq!(receipt.partitions.len(), owners);
        acks.push((id, receipt));
    }
    assert_eq!(acks.len(), owners);
    db.drain().expect("drain");
    drop(db);
    // The old single-FIFO path must recognize the same whole-batch digest.
    let mut legacy = EmbeddedTelemetryConfig::bounded_local(&dir, Duration::from_secs(600));
    legacy.store.shard_count = owners as u32;
    legacy.store.tenant_partitions = owners as u32;
    let db = Arc::new(
        EmbeddedTelemetryRuntime::open(legacy.with_max_ram_bytes(128 << 20))
            .expect("legacy reopen"),
    );
    db.mark_ready().expect("ready");
    let (tx, rx) = mpsc::channel();
    let queue = EdenLogger::start(Arc::clone(&db), options, move |_, _, ack| {
        tx.send(ack).expect("ack")
    })
    .expect("legacy");
    let definition = queue.register(&DATA).expect("definition");
    for (id, expected) in acks {
        let mut lease = queue.batch(id, Source::default()).expect("retry lease");
        fill(&mut lease, &definition);
        lease.submit().expect("retry");
        let EdenLogAck::Indexed(actual) =
            rx.recv_timeout(Duration::from_secs(5)).expect("settlement")
        else {
            panic!("retry")
        };
        assert_eq!(actual, expected);
        let rows = db
            .query_eden_batch("test", id, owners as u32)
            .expect("ordered rows");
        assert_eq!(rows.len(), owners);
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(row.ordinal, i as u32);
            assert_eq!(row.trace_id(), Some(traces[i].as_str()));
            assert_eq!(row.arguments[1], EdenLogValue::U64(123));
            assert_eq!(
                row.template.as_ref().expect("declaration").id.as_ref(),
                DATA.id
            );
        }
    }
    queue.shutdown().expect("join");
    db.drain().expect("close");
    drop(db);
    std::fs::remove_dir_all(dir).expect("cleanup");
    eprintln!(
        "registered logger: {owners} producer pools, {bytes} reserved bytes, exact retry from legacy writer"
    );
}

#[test]
fn mixed_group_rejects_ambiguous_invalid_and_over_budget_origins() {
    let mut options = config();
    let (sink, _receiver) = Sink::new(options.limits).expect("pool");
    let mut input = sink.batch(Source::default()).expect("lease");
    let sources = [Source {
        scope_name: "parser",
        ..Source::default()
    }];
    let mut ambiguous = sink.batch(sources[0]).expect("other lease");
    for batch in [&mut input, &mut ambiguous] {
        assert_eq!(
            batch.push_raw(DATA.level, DATA.audience, Context::default(), "ok"),
            Ok(Outcome::Staged)
        );
    }
    let origin = EdenLogOrigin {
        source: 0,
        severity: None,
    };
    assert!(EdenLogGroup::new(&ambiguous, &sources, &[origin]).is_err());
    assert!(EdenLogGroup::new(&input, &sources, &[]).is_err());
    assert!(EdenLogGroup::new(&input, &[], &[origin]).is_err());
    assert!(
        EdenLogGroup::new(
            &input,
            &sources,
            &[EdenLogOrigin {
                source: 1,
                ..origin
            }]
        )
        .is_err()
    );
    for number in [-1, 25] {
        let invalid = EdenLogOrigin {
            severity: Some(EdenLogSeverity { number, text: "" }),
            ..origin
        };
        assert!(EdenLogGroup::new(&input, &sources, &[invalid]).is_err());
    }
    let router = TelemetryRouter::new(NonZeroU16::MIN);
    let origins = [origin];
    let group = EdenLogGroup::new(&input, &sources, &origins).expect("group");
    let large = "x".repeat(4096);
    options.max_batch_bytes = large.len();
    let long_severity = [EdenLogOrigin {
        severity: Some(EdenLogSeverity {
            number: 0,
            text: &large,
        }),
        ..origin
    }];
    let long_source = [Source {
        scope_name: &large,
        ..Source::default()
    }];
    for over in [
        EdenLogGroup::new(&input, &sources, &long_severity).expect("long severity"),
        EdenLogGroup::new(&input, &long_source, &origins).expect("long source"),
    ] {
        assert!(
            prepare(router, &options, 8, over)
                .expect_err("budget")
                .is_bad_request()
        );
    }
    assert!(prepare(router, &options, 8, group).is_ok());
    options.max_buffer_bytes -= 1;
    assert!(prepare(router, &options, 8, group).is_err());
    assert_eq!(input.records().len(), 1);
}

#[test]
fn conversion_budget_and_typed_pages_preserve_typed_values_across_checkpoints() {
    let mut config = config();
    let (sink, _reader) = Sink::new(config.limits).expect("pool");
    let definition = sink.register(&DATA).expect("register");
    let mut batch = sink
        .batch(Source {
            scope_name: "scheduler",
            resource: &[("service.name", Value::Text("worker"))],
            ..Source::default()
        })
        .expect("batch");
    for i in 0..512_u64 {
        // A high-cardinality ID projected as both a label and a typed
        // attribute makes shared typed pages cheaper than slots alone.
        let id = format!("task-{:032x}", i.wrapping_mul(0x9721_b694_7328_4cd3));
        let context = Context {
            timestamp_unix_nanos: 4000 + i,
            observed_timestamp_unix_nanos: 5000 + i,
            labels: &[("id", &id)],
            attributes: &[
                ("id", Value::Text(&id)),
                ("counter", Value::I64(i as i64)),
                ("delta", Value::I64(-(i as i64))),
            ],
            ..Context::default()
        };
        let values = [
            Value::Text(if i % 2 == 0 { "ssd-α" } else { "" }),
            Value::U64(u64::MAX - i),
            Value::F64Bits(i | (1 << 63)),
        ];
        assert_eq!(
            batch.push(&definition, context, &values),
            Ok(Outcome::Staged)
        );
    }
    let router = TelemetryRouter::new(NonZeroU16::new(1).expect("partition"));
    let mut partitions = prepare(router, &config, 10, &batch).expect("pack");
    let partition = partitions.pop().expect("one partition");
    let mut frame = decode_indexed_ingest_frames(
        bytes::Bytes::copy_from_slice(&partition.envelope.payload),
        None,
        512,
    )
    .expect("durable frame")
    .pop()
    .expect("one frame");
    let structural = decompress_indexed_ingest_frame(&frame).expect("expand");
    let original = decode_structural_block(&structural).expect("decode");
    let mut packer =
        Packer::with_pages(8 << 20, NativeQueryWorkLimits::for_ram_budget(256 << 20, 1));
    let page = packer
        .pack(&frame, &structural, false)
        .expect("pack")
        .expect("compact")
        .to_vec();
    assert!(packer.has_pages());
    assert!(packer.finish().expect("finalize"));
    frame.structural_bytes = packer.expanded_bytes();
    frame.compressed = page.into();
    frame.templates = Some(
        Templates::read_dictionary(packer.dictionary().to_vec(), true)
            .expect("shared templates and contexts"),
    );
    let restored = decompress_indexed_ingest_frame(&frame).expect("restore");
    let records = decode_structural_block(&restored).expect("read packed page");
    assert_eq!(records, original);
    for (i, (row, source)) in records.iter().zip(batch.records()).enumerate() {
        assert_eq!(row.message.as_ref(), source.to_string());
        for key in ["resource.service.name", "service.name"] {
            assert!(
                row.fields
                    .iter()
                    .any(|field| field.key.as_ref() == key && field.value.as_ref() == "worker")
            );
        }
        assert_eq!(
            row.attributes[2].value,
            Some(TelemetryValue::DoubleBits((i as u64) | (1 << 63)))
        );
    }
    config.max_batch_bytes = 512;
    assert!(
        prepare(router, &config, 11, &batch)
            .expect_err("budget")
            .is_bad_request()
    );
    assert_eq!(batch.records().len(), 512);
}

#[test]
fn lifecycle_budget_retry_conflict_and_shutdown_leave_no_unreported_appends() {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos() as u64;
    let directory =
        std::env::temp_dir().join(format!("logger-admission-{}-{now}", std::process::id()));
    let db = Arc::new(
        EmbeddedTelemetryRuntime::open(EmbeddedTelemetryConfig::bounded_local(
            &directory,
            Duration::from_secs(60),
        ))
        .expect("runtime"),
    );
    let mut options = config();
    let pool = options.limits.storage_bytes().expect("pool");
    assert_eq!(
        options.max_buffer_bytes,
        pool + options.limits.batches * size_of::<u128>()
    );
    options.max_buffer_bytes -= 1;
    assert!(EdenLogger::start(Arc::clone(&db), options, |_, _, _| {}).is_err());
    let (tx, rx) = mpsc::sync_channel(1);
    let logger = EdenLogger::start(Arc::clone(&db), config(), move |_, _, ack| {
        tx.send(ack).expect("send result");
    })
    .expect("setup");
    let ctx = Context {
        timestamp_unix_nanos: now,
        ..Context::default()
    };
    let submit = |id, text| {
        let mut batch = logger.batch(id, Source::default()).expect("lease");
        assert_eq!(
            batch.push_raw(DATA.level, DATA.audience, ctx, text),
            Ok(Outcome::Staged)
        );
        batch.submit().expect("staged");
        rx.recv_timeout(Duration::from_secs(10)).expect("settled")
    };
    assert!(matches!(
        submit(1, "before readiness"),
        EdenLogAck::Rejected(_)
    ));
    db.mark_ready().expect("ready");
    assert!(matches!(submit(1, "accepted"), EdenLogAck::Indexed(_)));
    assert!(matches!(submit(1, "conflict"), EdenLogAck::Rejected(e) if e.is_bad_request()));
    let mut rows = db.query_eden_batch("test", 1, 1).expect("one row");
    let mut log = rows.pop().expect("accepted").log;
    assert_eq!(log.message.as_ref(), "accepted");
    log.event_name = "invalid".into();
    log.body = Some(TelemetryValue::Array(Arc::new(vec![
        TelemetryValue::Integer(3),
    ])));
    assert!(recover(vec![log]).is_err());
    // Simulate a failed receipt write after a successful local append.
    // The caller must reconcile, even when the row is already indexed.
    let receipts = directory.join("native-append-receipts-v2");
    let parked = directory.join("parked-receipts");
    std::fs::rename(&receipts, &parked).expect("interrupt fixture journal");
    let outcome = submit(2, "receipt unavailable");
    std::fs::rename(&parked, &receipts).expect("restore fixture journal");
    let EdenLogAck::Uncertain {
        confirmed,
        partition,
        ..
    } = outcome
    else {
        panic!("unexpected receipt outcome: {outcome:?}");
    };
    assert!(confirmed.partitions.is_empty());
    let rows = db.query_eden_batch("test", 2, 1).expect("query index");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].log.record_ref.topic_partition, partition);
    assert_eq!(rows[0].log.message.as_ref(), "receipt unavailable");

    let mut rejected = logger.batch(3, Source::default()).expect("lease");
    assert_eq!(
        rejected.push_raw(DATA.level, DATA.audience, ctx, "intact"),
        Ok(Outcome::Staged)
    );
    logger.close();
    let (error, lease) = rejected.submit().expect_err("closed pool");
    assert_eq!(error, Error::Closed);
    assert_eq!(lease.records().next().expect("row").raw(), Some("intact"));
    drop(lease);
    logger.shutdown().expect("join");
    db.drain().expect("publish");
    drop(db);
    std::fs::remove_dir_all(directory).expect("cleanup");
}
