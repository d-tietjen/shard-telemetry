use super::*;
use crate::{EdenLogGroup, EdenLogOrigin, EmbeddedTelemetryConfig, NativePartitionAppend};
use ::eden_logger::declared::{Context, Limits, Outcome, Sink, Source, Value};
use ::eden_logger::{LogAudience, LogLevel};

/// Refuse the second partition after the full batch has passed initial
/// admission and the first partition has written its durable receipt.
#[derive(Debug)]
struct BusyPartition;

impl TelemetryAppendGate for BusyPartition {
    fn check_append_partitions(&self, partitions: &[NativePartitionAppend]) -> Result<(), String> {
        match partitions {
            [one] if one.topic_partition.partition_id.get() == 1 => Err("busy partition".into()),
            _ => Ok(()),
        }
    }
}

#[test]
fn mixed_retry_resumes_after_the_confirmed_partition() {
    check_mixed_retry(false);
}

#[test]
fn mixed_retry_preserves_the_indexed_prefix_across_restart() {
    check_mixed_retry(true);
}

fn check_mixed_retry(restart: bool) {
    let now = unix_nanos_now();
    let dir = std::env::temp_dir().join(format!(
        "mixed-retry-{}-{now}-{restart}",
        std::process::id()
    ));
    let mut cfg = EmbeddedTelemetryConfig::bounded_local(&dir, Duration::from_secs(3600)).store;
    cfg.tenant_partitions = 2;
    let mut db = DurableTelemetryStore::open(cfg.clone()).expect("store");
    let limits = Limits {
        templates: 0,
        records: 16,
        batches: 1,
        values: 0,
        bytes: 256,
    };
    let options = EdenLoggerConfig {
        tenant: "demo".into(),
        limits,
        max_buffer_bytes: EdenLoggerConfig::buffer_bytes(limits).expect("pool"),
        max_batch_bytes: 64 << 10,
        wait_for_index: true,
    };
    let (sink, _receiver) = Sink::new(limits).expect("pool");
    let mut batch = sink.batch(Source::default()).expect("lease");
    // Route by the individual resource fingerprints, without any trace IDs.
    let attributes = std::array::from_fn::<_, 16, _>(|i| [("instance", Value::I64(i as i64))]);
    let sources = attributes.each_ref().map(|resource| Source {
        resource,
        ..Source::default()
    });
    let origins = std::array::from_fn::<_, 16, _>(|i| {
        let ctx = Context {
            timestamp_unix_nanos: now + i as u64,
            ..Context::default()
        };
        assert_eq!(
            batch.push_raw(LogLevel::Info, LogAudience::Internal, ctx, "event"),
            Ok(Outcome::Staged)
        );
        EdenLogOrigin {
            source: i as u32,
            severity: None,
        }
    });
    let input = EdenLogGroup::new(&batch, &sources, &origins).expect("origins");
    Arc::get_mut(&mut db.state).expect("sole owner").append_gate = Some(Arc::new(BusyPartition));
    let EdenLogAck::Uncertain {
        confirmed,
        partition,
        ..
    } = db.append_eden_batch(&options, 7, input)
    else {
        panic!("expected a partial append");
    };
    assert_eq!(partition.partition_id.get(), 1);
    assert_eq!(confirmed.partitions.len(), 1);
    assert_eq!(
        confirmed.partitions[0].topic_partition.partition_id.get(),
        0
    );
    let prefix = db.query_eden_batch("demo", 7, 16).expect("partial");
    assert!(!prefix.is_empty() && prefix.len() < origins.len());
    if restart {
        drop(db);
        db = DurableTelemetryStore::open(cfg).expect("reopen after a partial append");
        let recovered = db
            .query_eden_batch("demo", 7, 16)
            .expect("recovered prefix");
        assert_eq!(recovered, prefix);
    } else {
        Arc::get_mut(&mut db.state).expect("sole owner").append_gate = None;
    }
    let EdenLogAck::Indexed(retried) = db.append_eden_batch(&options, 7, input) else {
        panic!("identical retry must finish");
    };
    assert_eq!(retried.partitions.len(), 2);
    assert_eq!(retried.partitions[0], confirmed.partitions[0]);
    let rows = db.query_eden_batch("demo", 7, 16).expect("exactly once");
    assert_eq!(rows.len(), origins.len());
    for (i, row) in rows.iter().enumerate() {
        assert!(row.resource().eq(attributes[i]));
        let id = row.log.resource.id().get().to_le_bytes();
        assert_eq!(
            row.log.record_ref.topic_partition,
            db.telemetry_router.log("demo", None, &id)
        );
    }
    db.flush(Duration::from_secs(30)).expect("flush");
    drop(db);
    fs::remove_dir_all(dir).expect("cleanup");
}
