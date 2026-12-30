use super::*;

use crate::telemetry_store::capacity_qualification::{navigation_metric, work_span_events};
use crate::{
    EmbeddedEvictionPolicy, EmbeddedTelemetryRuntime, EmbeddedWriterConfig, EmbeddedWriterOptions,
    MetricQuery, ResourceContext, ScopeContext, TelemetryAttribute, TelemetryValue, TraceId,
    TraceQuery, WriterPlacement,
};

#[test]
fn direct_frame_encoding_matches_prepared_signals_and_keeps_codec_allocation() {
    fixture(1, |db, now, _| {
        let store = db.writer_test_store();
        let router = store.telemetry_router;
        let trace = trace_for(router, 0);
        let log = router.log("a", Some(trace), &[]);
        let span = router.trace("a", trace);
        let mut events = [
            event(now, trace, "single"),
            event(now + 1, trace, "another cohort"),
        ];
        events[1].compression_cohort = crate::CompressionCohortId::new(37);
        for input in [&events[..1], &events[..]] {
            let (expected, context) =
                crate::prepare_log_envelope_with_context("a", input).expect("legacy log");
            let mut rows = Rows::Logs(input.to_vec());
            let frame = rows.encode(log, "a", 64 << 10).expect("direct log");
            assert_eq!(frame.payload.as_ref(), expected.encode().expect("STEL"));
            assert_eq!(frame.context.as_deref(), Some(context.as_ref()));
        }

        let spans = work_span_events("a", trace, 1, now, true);
        let expected_span =
            crate::prepare_trace_envelope(span, spans.clone()).expect("legacy span");
        let point = navigation_metric(
            "a",
            now,
            trace,
            &TelemetryAttribute::new("key", TelemetryValue::Integer(2)),
            &Arc::default(),
            &Arc::default(),
        );
        let metric = router.metric("a", point.series_fingerprint());
        let expected_metric = crate::prepare_metric_envelope(
            metric,
            vec![crate::OtlpMetricEvent::from_durable(point.clone()).expect("point")],
        )
        .expect("legacy metric");
        let mut batch = store.append_submission_pool.batch().expect("writer");
        batch.spans(router, spans).expect("span");
        batch.point(router, point, None).expect("sample");
        batch
            .run(|slot| slot.encode(false, |topic, rows, limit| rows.encode(topic, "a", limit)))
            .expect("frame");
        let frames = batch.leases().flat_map(|lane| lane.slab.frames());
        for (topic, framed) in frames {
            let expected = if topic == span {
                &expected_span
            } else {
                assert_eq!(topic, metric);
                &expected_metric
            };
            assert_eq!(
                framed.payload.as_ref(),
                expected.encode().expect("reference")
            );
            assert!(framed.context.is_none());
        }

        let mut address = std::ptr::null();
        let frame = Encoded::build(crate::TelemetrySignal::Logs, "a", 1, &[], |out| {
            let context = crate::ingest_pack::append_ingest_pack(out, &events, 64 << 10)?;
            address = out.as_ptr();
            Ok(context)
        })
        .expect("direct frame");
        assert_eq!(address, frame.payload.as_ptr());
        assert!(crate::ingest_pack::append_ingest_pack(&mut Vec::new(), &events, 64).is_err());
        eprintln!(
            "STEL bytes match for single and mixed log cohorts, trace, metric and log sidecar. Final frame keeps the codec allocation."
        );
        drop(batch);
        db.drain().expect("drain");
    });
}

#[test]
fn placed_encoder_limits_metadata_and_term_work_before_writing() {
    fixture(1, |db, now, _| {
        let store = db.writer_test_store();
        let trace = trace_for(store.telemetry_router, 0);
        let mut bad = db.writer_batch("a").expect("batch");
        bad.push_log(event(now, trace, &"a ".repeat(8192)))
            .expect("payload fits");
        assert!(
            bad.submit(true)
                .expect_err("oversized term table")
                .is_bad_request()
        );

        let mut sample = navigation_metric(
            "a",
            now,
            trace,
            &TelemetryAttribute::new("key", TelemetryValue::Integer(2)),
            &Arc::default(),
            &Arc::default(),
        );
        sample.metadata = Arc::new(vec![TelemetryAttribute::new(
            "bytes",
            TelemetryValue::Bytes(vec![0xff; 48 << 10].into()),
        )]);
        let mut bad = db.writer_batch("a").expect("batch");
        bad.push_log(event(now, trace, "uncommitted"))
            .expect("smaller signal");
        bad.push_metric(sample.clone()).expect("typed bytes fit");
        assert!(
            bad.submit(true)
                .expect_err("MessagePack expansion")
                .is_bad_request()
        );

        // This identity is present twice during encoding, in the STEL
        // prefix and in the serialized sidecar. Neither can borrow the
        // other one's scratch space.
        let long = "r".repeat(48 << 10);
        let mut oversized = db.writer_batch(&long).expect("batch");
        oversized
            .push_metric(navigation_metric(
                &long,
                now,
                trace,
                &TelemetryAttribute::new("key", TelemetryValue::Integer(2)),
                &Arc::default(),
                &Arc::default(),
            ))
            .expect("metric itself fits");
        assert!(
            oversized
                .submit(true)
                .expect_err("live metric prefix")
                .is_bad_request()
        );
        let mut oversized = db.writer_batch(&long).expect("batch");
        oversized
            .push_span(work_span_events(&long, trace, 2, now, true).remove(0))
            .expect("span itself fits");
        assert!(
            oversized
                .submit(true)
                .expect_err("live trace prefix")
                .is_bad_request()
        );

        sample.metadata = Arc::default();
        sample.description = "q".repeat(48 << 10).into();
        let mut batch = db.writer_batch("a").expect("returned slot");
        batch.push_metric(sample).expect("repeated description");
        batch.push_log(event(now, trace, "committed")).expect("log");
        let ack = batch.submit(true).expect("small compressed destination");
        assert_eq!(ack.partitions.len(), 2);
        assert!(
            ack.partitions
                .iter()
                .all(|p| p.first_offset == 0 && p.last_offset == 0)
        );
        let found = db
            .query_metrics(&MetricQuery {
                tenant: "a".into(),
                limit: 2,
                ..Default::default()
            })
            .expect("readback");
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].description.as_ref(), "q".repeat(48 << 10));
        db.drain().expect("drain");
    });
}

#[test]
fn streamed_series_identity_matches_the_stored_byte_order() {
    let trace = TraceId::from_bytes([7; 16]).expect("trace");
    let field = TelemetryAttribute::new("z", TelemetryValue::Integer(9));
    let mut sample = navigation_metric(
        &"r".repeat(48 << 10),
        42,
        trace,
        &field,
        &Arc::default(),
        &Arc::default(),
    );
    let identity = Arc::make_mut(&mut sample.identity);
    identity.point_attributes = Arc::new(vec![
        field,
        TelemetryAttribute::new("a", TelemetryValue::Boolean(true)),
    ]);
    let mut bytes = Vec::new();
    let append = |out: &mut Vec<u8>, slice: &[u8]| {
        out.extend_from_slice(&(slice.len() as u64).to_le_bytes());
        out.extend_from_slice(slice);
    };
    append(&mut bytes, identity.tenant.as_bytes());
    identity.resource.append_identity(&mut bytes);
    identity.scope.append_identity(&mut bytes);
    append(&mut bytes, identity.name.as_bytes());
    append(&mut bytes, identity.unit.as_bytes());
    append(
        &mut bytes,
        &rmp_serde::to_vec(&identity.kind).expect("kind"),
    );
    for label in identity.point_attributes.iter().rev() {
        let mut encoded = Vec::new();
        label.append_canonical(&mut encoded);
        append(&mut bytes, &encoded);
    }
    assert_eq!(
        identity.fingerprint(),
        SeriesFingerprint::from_canonical(&bytes)
    );
}

fn fixture(cores: usize, test: impl FnOnce(EmbeddedTelemetryRuntime, u64, usize)) {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos() as u64;
    let path = std::env::temp_dir().join(format!("typed-{now}-{}", std::process::id()));
    let mut config =
        EmbeddedWriterOptions::new(128 << 20, WriterPlacement::Automatic { max_cores: cores });
    config.slab_bytes = 64 << 10;
    config.slabs_per_owner = 3;
    let setup = EmbeddedWriterConfig::bounded(
        &path,
        Duration::from_secs(600),
        EmbeddedEvictionPolicy::Delete,
        config,
    )
    .expect("plan");
    let n = setup.plan().owner_cpus.len();
    let db = setup.open().expect("open");
    db.mark_ready().expect("ready");
    test(db, now, n);
    std::fs::remove_dir_all(path).expect("remove slot test store");
}

fn trace_for(router: crate::TelemetryRouter, partition: usize) -> TraceId {
    trace_on(router, partition, partition)
}

// The signal has always been part of the routing hash. Choose inputs for
// both mappings explicitly without changing a store's durable topology.
fn trace_on(router: crate::TelemetryRouter, logs: usize, spans: usize) -> TraceId {
    (1..500_u128)
        .map(|i| TraceId::from_bytes(i.to_be_bytes()).expect("trace"))
        .find(|id| {
            router.trace("a", *id).partition_id.get() == spans as u32
                && router.log("a", Some(*id), &[]).partition_id.get() == logs as u32
        })
        .expect("route")
}

#[test]
fn native_batch_does_not_visit_an_unrelated_submission_core() {
    use std::sync::mpsc;
    fixture(2, |db, now, n| {
        if n < 2 {
            eprintln!("second physical CPU unavailable");
            return;
        }
        let store = db.writer_test_store();
        let router = store.telemetry_router;
        let trace = trace_for(router, 1);
        let log_topic = router.log("a", Some(trace), &[]);
        let span_topic = router.trace("a", trace);
        let partitions = vec![
            crate::NativePartitionAppend {
                topic_partition: span_topic,
                envelope: crate::prepare_trace_envelope(
                    span_topic,
                    work_span_events("a", trace, 1, now, true),
                )
                .expect("typed span"),
                transient_context: None,
            },
            crate::NativePartitionAppend {
                topic_partition: log_topic,
                envelope: crate::prepare_log_envelope("a", &[event(now, trace, "native")])
                    .expect("log"),
                transient_context: None,
            },
        ];
        let Submissions::Local(owners) = &store.append_submission_pool else {
            panic!("placed")
        };
        let (paused, wait) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        owners[0].worker.spawn(move || {
            paused.send(()).expect("paused");
            let _ = resume.recv_timeout(Duration::from_secs(10));
        });
        wait.recv_timeout(Duration::from_secs(5))
            .expect("pause owner 0");
        let ack = db
            .append_telemetry_batch_with_settings(
                &crate::NativeTelemetryBatch { partitions },
                true,
                Default::default(),
            )
            .expect("independent signals");
        release
            .send(())
            .expect("both writes must finish before owner 0 resumes");
        assert_eq!(
            ack.partitions
                .iter()
                .map(|p| p.topic_partition)
                .collect::<Vec<_>>(),
            [span_topic, log_topic]
        );
        db.drain().expect("drain");
        eprintln!(
            "native dual-signal batch settled on owner 1 while submission owner 0 was paused"
        );
    });
}

#[test]
fn direct_fill_respects_distinct_log_and_trace_destinations() {
    fixture(2, |db, now, n| {
        if n < 2 {
            return;
        }
        let store = db.writer_test_store();
        let router = store.telemetry_router;
        let trace = trace_on(router, 1, 0);
        let mut fill = db.writer_batch("a").expect("placed");
        fill.push_log(event(now, trace, "both")).expect("log");
        fill.push_span(work_span_events("a", trace, 1, now, true).remove(0))
            .expect("span");
        let ack = fill.submit(true).expect("cross-core");
        assert_eq!(ack.partitions.len(), 2);
        for topic in [router.log("a", Some(trace), &[]), router.trace("a", trace)] {
            let result = ack
                .partitions
                .iter()
                .find(|p| p.topic_partition == topic)
                .expect("signal route");
            assert_eq!((result.first_offset, result.last_offset), (0, 0));
            let rows = store
                .fetch_telemetry_batches(topic, LogicalOffset::new(0), 1 << 20)
                .expect("durable");
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].envelope.item_count, 1);
        }
        let spans = db
            .query_traces(&TraceQuery {
                tenant: "a".into(),
                trace_id: Some(trace),
                limit: 5,
                ..Default::default()
            })
            .expect("trace");
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].trace_id, trace);
        let logs = store
            .fetch_telemetry_batches(
                router.log("a", Some(trace), &[]),
                LogicalOffset::new(0),
                1 << 20,
            )
            .expect("logs");
        let decoded = crate::decode_log_envelope(&logs[0].envelope).expect("read");
        assert_eq!(decoded[0].trace_id, Some(trace));
        eprintln!("one direct fill recovered trace on owner 0 and log on owner 1");
        db.drain().expect("drain");
    });
}

fn event(now: u64, trace: TraceId, name: &str) -> OtlpLogEvent {
    OtlpLogEvent {
        timestamp_unix_nanos: now,
        trace_id: Some(trace),
        message: Arc::from(name),
        ..Default::default()
    }
}

#[test]
fn original_payload_and_owner_vector_survive_partial_handoff_without_regrowth() {
    fixture(2, |db, now, n| {
        let store = db.writer_test_store();
        let router = store.telemetry_router;
        let trace = trace_for(router, n - 1);
        let topic = router.log("a", Some(trace), &[]);
        let mut previous = None;
        for round in 0..5 {
            let mut batch = store.append_submission_pool.batch().expect("placed");
            let record = event(now + round, trace, "partial");
            let payload = record.message.as_ptr() as usize;
            batch.logs(router, vec![record], "a").expect("fill");
            let (buffer, body, growths) = batch.checkout(topic).expect("slot").buffers();
            assert_eq!(body as usize, payload);
            let observed = (buffer as usize, growths);
            if let Some(earlier) = previous {
                assert_eq!(earlier, observed);
            }
            previous = Some(observed);
            let cpu = db.writer_plan().expect("plan").owner_cpus[n - 1];
            batch
                .run(|slab| {
                    let (address, body, filled) = slab.buffers();
                    assert_eq!((address as usize, filled), observed);
                    assert_eq!(body as usize, payload);
                    #[cfg(target_os = "linux")]
                    if let Some(cpu) = cpu {
                        assert_eq!(rustix::thread::sched_getcpu(), cpu);
                    }
                    Ok(())
                })
                .expect("same allocation on worker");
            let ack = batch
                .submit(store, "a", true, Default::default())
                .expect("commit");
            assert_eq!(ack.partitions[0].first_offset, round);
        }
        eprintln!(
            "typed handoff: owners={n}, slot addresses stable on five fills, growth after warmup=0"
        );
        db.drain().expect("drain");
    });
}

#[test]
fn saturated_owner_and_failed_validation_return_every_slot_without_partial_append() {
    fixture(2, |db, now, n| {
        let store = db.writer_test_store();
        let router = store.telemetry_router;
        let trace = trace_for(router, 0);
        let mut leases = Vec::new();
        for _ in 0..3 {
            let mut batch = store.append_submission_pool.batch().expect("writer");
            batch
                .logs(router, vec![event(now, trace, "held")], "a")
                .expect("hold");
            leases.push(batch);
        }
        let write = |id| db.append_log_events("a", vec![event(now, id, "ok")], true);
        assert!(
            write(trace)
                .expect_err("three outstanding")
                .is_backend_unavailable()
        );
        if n > 1 {
            let other = trace_for(router, 1);
            let ack = write(other).expect("idle core can still publish");
            assert_eq!(ack.partitions[0].first_offset, 0);
        }
        drop(leases);
        assert!(
            db.append_log_events("a", vec![event(now, trace, &"x".repeat(64 << 10))], true)
                .expect_err("nested payload size")
                .is_bad_request()
        );
        let mut wrong = event(now, trace_for(router, n - 1), "invalid");
        wrong.fields = Arc::new(vec![MetadataField::new("resource.loki.tenant", "other")]);
        assert!(
            db.append_log_events("a", vec![event(now, trace, "never"), wrong], true)
                .is_err()
        );
        let ack = write(trace).expect("release on rejection");
        assert_eq!(ack.partitions[0].first_offset, 0);
        eprintln!("bounded handoff: owners={n}, 3 leases, fourth refused, first durable offset=0");
        db.drain().expect("drain");
        assert!(write(trace).is_err());
    });
}

#[test]
fn direct_fills_reject_expansion_before_routing_and_do_not_hold_shutdown() {
    fixture(2, |db, now, _| {
        let store = db.writer_test_store();
        let trace = trace_for(store.telemetry_router, 0);
        let large: Arc<str> = "x".repeat(128 << 10).into();
        let mut denied = db.writer_batch(&large).expect("empty fill");
        assert!(
            denied
                .push_log(event(now, trace, "x"))
                .expect_err("tenant charge")
                .is_bad_request()
        );
        assert!(denied.submit(true).is_err());
        let attribute = TelemetryAttribute::new("label", TelemetryValue::String(large));
        let mut inputs = store.append_submission_pool.batch().expect("slots");
        let record = OtlpLogEvent {
            resource: Arc::new(ResourceContext {
                attributes: Arc::new(vec![attribute.clone()]),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(inputs.logs(store.telemetry_router, [record], "a").is_err());
        let mut point = navigation_metric(
            "a",
            now,
            trace,
            &TelemetryAttribute::new("key", TelemetryValue::Integer(0)),
            &Arc::default(),
            &Arc::default(),
        );
        Arc::make_mut(&mut point.identity).point_attributes = Arc::new(vec![attribute]);
        assert!(inputs.point(store.telemetry_router, point, None).is_err());
        assert_eq!(inputs.leases().count(), 0);

        let mut fill = db.writer_batch("a").expect("begin");
        fill.push_log(event(now, trace, "kept")).expect("log");
        fill.push_span(work_span_events("a", trace, 1, now, true).remove(0))
            .expect("span");
        fill.push_metric(navigation_metric(
            "a",
            now,
            trace,
            &TelemetryAttribute::new("ok", TelemetryValue::Boolean(true)),
            &Arc::default(),
            &Arc::default(),
        ))
        .expect("sample");
        let ack = fill.submit(true).expect("three signals");
        assert_eq!(ack.partitions.len(), 3);
        assert!(
            ack.partitions
                .iter()
                .all(|a| a.first_offset == 0 && a.last_offset == 0)
        );
        let mut mixed = db.writer_batch("a").expect("begin");
        mixed
            .push_log(event(now, trace, "discard"))
            .expect("staged");
        assert!(
            mixed
                .push_span(work_span_events("b", trace, 1, now, true).remove(0))
                .is_err()
        );
        assert!(mixed.submit(true).is_err());
        let mut tail = db.writer_batch("a").expect("begin");
        tail.push_log(event(now + 1, trace, "not submitted"))
            .expect("idle");
        db.drain().expect("idle producer cannot block shutdown");
        assert!(tail.submit(true).is_err());
        assert!(db.writer_batch("a").is_err());
    });
}

#[test]
fn typed_native_frames_keep_input_order_and_share_sidecars() {
    fixture(2, |db, now, n| {
        let store = db.writer_test_store();
        let router = store.telemetry_router;
        let partitions: Vec<_> = (0..n)
            .rev()
            .map(|index| {
                let trace = trace_for(router, index);
                let (envelope, context) = crate::signal_ingest::prepare_log_envelope_with_context(
                    "a",
                    &[event(now, trace, "native")],
                )
                .expect("prepare");
                crate::NativePartitionAppend {
                    topic_partition: router.log("a", Some(trace), &[]),
                    envelope,
                    transient_context: Some(context),
                }
            })
            .collect();
        let input = crate::NativeTelemetryBatch { partitions };
        let first = &input.partitions[0];
        let frame = Encoded::native(first).expect("frame");
        assert_eq!(
            frame.context.as_ref().expect("sidecar").as_ptr(),
            first.transient_context.as_ref().expect("source").as_ptr()
        );
        assert_eq!(
            &frame.payload[..],
            first.envelope.encode().expect("standard")
        );
        assert_eq!(
            input.checked_wire_len().expect("checked"),
            input.encode().expect("frame").len()
        );
        let duplicate = crate::NativeTelemetryBatch {
            partitions: vec![first.clone(), first.clone()],
        };
        assert!(
            db.append_telemetry_batch_with_settings(&duplicate, true, Default::default())
                .is_err()
        );
        let ack = db
            .append_telemetry_batch_with_settings(&input, true, Default::default())
            .expect("native");
        assert_eq!(ack.partitions.len(), n);
        for (result, request) in ack.partitions.iter().zip(&input.partitions) {
            assert_eq!(result.topic_partition, request.topic_partition);
            assert_eq!(result.first_offset, 0);
        }
        db.drain().expect("drain");
    });
}

#[test]
fn mixed_typed_routes_preserve_signals_and_relative_offsets() {
    for cores in [1, 2] {
        fixture(cores, |db, now, n| {
            let store = db.writer_test_store();
            let router = store.telemetry_router;
            let attribute = TelemetryAttribute::new("example", TelemetryValue::Integer(123));
            let mut spans = Vec::new();
            let mut logs = Vec::new();
            let mut points = Vec::new();
            for index in 0..n {
                let trace = trace_for(router, index);
                for seq in 1..=2 {
                    let t = now + index as u64 * 10 + seq;
                    spans.extend(work_span_events("a", trace, seq, t, true));
                    logs.push(event(t, trace, if seq == 1 { "first" } else { "next" }));
                    points.push(navigation_metric(
                        "a",
                        t,
                        trace,
                        &attribute,
                        &Arc::new(ResourceContext::default()),
                        &Arc::new(ScopeContext::default()),
                    ));
                }
            }
            let log_ack = db.append_log_events("a", logs, true).expect("logs");
            let span_ack = db.append_trace_events(spans, true).expect("traces");
            let metric_ack = db.append_metric_points(points, true).expect("metrics");
            assert_eq!(metric_ack.partitions.len(), 1);
            assert_eq!(metric_ack.partitions[0].last_offset, 2 * n as u64 - 1);
            assert_eq!(log_ack.partitions.len(), n);
            assert_eq!(span_ack.partitions.len(), n);
            for index in 0..n {
                let trace = trace_for(router, index);
                let logs = log_ack.partitions[index];
                let spans = span_ack.partitions[index];
                assert_eq!(
                    logs.topic_partition.partition_id,
                    spans.topic_partition.partition_id
                );
                assert_eq!((spans.first_offset, spans.last_offset), (0, 1));
                let wal = store
                    .fetch_telemetry_batches(logs.topic_partition, LogicalOffset::new(0), 1 << 20)
                    .expect("WAL");
                let records = crate::decode_log_envelope(&wal[0].envelope).expect("decode");
                assert_eq!(
                    records
                        .iter()
                        .map(|r| r.message.as_ref())
                        .collect::<Vec<_>>(),
                    ["first", "next"]
                );
                assert!(records.iter().all(|log| log.trace_id == Some(trace)));
                let mut found = db
                    .query_traces(&TraceQuery {
                        tenant: "a".into(),
                        trace_id: Some(trace),
                        limit: 5,
                        ..Default::default()
                    })
                    .expect("query");
                found.sort_by_key(|s| s.record_ref.offset);
                assert_eq!(found.len(), 2);
                for (i, span) in found.iter().enumerate() {
                    assert_eq!(span.trace_id, trace);
                    assert_eq!(*span.span_id.as_bytes(), (i as u64 + 1).to_be_bytes());
                    assert_eq!(span.attributes[0].value, Some(TelemetryValue::Integer(42)));
                }
            }
            let mut found = db
                .query_metrics(&MetricQuery {
                    tenant: "a".into(),
                    limit: 10,
                    ..Default::default()
                })
                .expect("metrics");
            found.sort_by_key(|p| p.record_ref.offset);
            assert_eq!(found.len(), 2 * n);
            for (pos, point) in found.iter().enumerate() {
                assert_eq!(
                    point.exemplars[0].trace_id,
                    Some(trace_for(router, pos / 2))
                );
                assert_eq!(point.record_ref.offset.get(), pos as u64);
            }
            eprintln!(
                "typed readback: owners={n}, {} logs, {} spans, {} points, {} series",
                2 * n,
                2 * n,
                found.len(),
                metric_ack.partitions.len()
            );
            db.drain().expect("drain");
        });
    }
}
