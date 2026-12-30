use super::*;
use crate::{NativeQuery, NativeQueryDirection};
use std::time::{SystemTime, UNIX_EPOCH};

impl EmbeddedTelemetryRuntime {
    pub(crate) fn writer_test_store(&self) -> &DurableTelemetryStore {
        &self.store
    }
}

const RAM: u64 = 128 << 20;
const RETENTION: Duration = Duration::from_secs(600);

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        Self(std::env::temp_dir().join(format!("writer-{}-{nonce}", std::process::id())))
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        if self.0.exists() {
            std::fs::remove_dir_all(&self.0).expect("remove writer fixture");
        }
    }
}

fn options(cores: usize) -> EmbeddedWriterOptions {
    EmbeddedWriterOptions::new(RAM, WriterPlacement::Automatic { max_cores: cores })
}

fn writer(
    dir: &TestDir,
    options: EmbeddedWriterOptions,
) -> Result<EmbeddedWriterConfig, LokiApiError> {
    EmbeddedWriterConfig::bounded(&dir.0, RETENTION, EmbeddedEvictionPolicy::Delete, options)
}

fn write(
    runtime: &EmbeddedTelemetryRuntime,
    tenant: &str,
    message: &str,
) -> crate::NativePartitionAck {
    let event = OtlpLogEvent {
        timestamp_unix_nanos: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos() as u64,
        message: Arc::from(message),
        ..OtlpLogEvent::default()
    };
    runtime
        .append_log_events(tenant, vec![event], true)
        .expect("durable indexed write")
        .partitions
        .remove(0)
}

fn lines(runtime: &EmbeddedTelemetryRuntime, tenant: &str) -> Vec<String> {
    runtime
        .query_native(&NativeQuery {
            tenant: tenant.to_string(),
            labels: Default::default(),
            terms: vec![],
            start_timestamp_unix_nanos: None,
            end_timestamp_unix_nanos: None,
            limit: 10,
            direction: NativeQueryDirection::OldestFirst,
        })
        .expect("read")
        .into_iter()
        .map(|row| row.line.to_string())
        .collect()
}

#[test]
fn refuses_an_unfunded_writer_before_startup() {
    let dir = TestDir::new();
    let mut limits = options(1);
    for (count, size) in [
        (2, 1024),
        (3, 0),
        (3, 32 << 20),
        (usize::MAX, 1),
        (4, usize::MAX),
    ] {
        limits.slabs_per_owner = count;
        limits.slab_bytes = size;
        assert!(writer(&dir, limits.clone()).is_err());
    }
    let mut small = options(1);
    small.max_ram_bytes = 2 << 20;
    assert!(writer(&dir, small).is_err());
    assert!(!dir.0.exists());
}

#[test]
fn s3_reserves_uploads_and_every_live_slot_from_one_cap() {
    let dir = TestDir::new();
    let destination = EmbeddedEvictionPolicy::OffloadToS3(S3ObjectStoreConfig {
        bucket: "telemetry".into(),
        prefix: "writer".into(),
        region: Some("us-east-1".into()),
        endpoint: None,
        allow_http: false,
        virtual_hosted_style: false,
    });
    let mut settings = options(2);
    settings.slabs_per_owner = 6;
    settings.slab_bytes = 64 << 10;
    let writer =
        EmbeddedWriterConfig::bounded(&dir.0, RETENTION, destination.clone(), settings.clone())
            .expect("bounded S3 plan");
    let plan = writer.plan();
    assert_eq!(
        plan.owner_bytes(),
        plan.owner_cpus.len() as u64 * 7 * (64 << 10)
    );
    assert!(
        plan.store.publication >= crate::S3ObjectStorePublicationLimits::MIN_UPLOAD_BYTES as u64
    );
    assert!(plan.store.queues > 0 && plan.store.append_work > 0 && plan.store.query_work > 0);
    assert!(plan.charged_bytes() <= settings.max_ram_bytes);
    settings.max_ram_bytes = crate::S3ObjectStorePublicationLimits::MIN_UPLOAD_BYTES as u64;
    assert!(EmbeddedWriterConfig::bounded(&dir.0, RETENTION, destination, settings).is_err());
    assert!(!dir.0.exists());
}

#[test]
fn one_slab_must_fit_every_effective_append_ceiling() {
    const LIMIT: usize = 64 << 10;
    for cause in ["request", "batch", "tier"] {
        let dir = TestDir::new();
        let mut config = EmbeddedTelemetryConfig::bounded_local(&dir.0, RETENTION);
        match cause {
            "request" => config.local_limits.signals.max_otlp_request_bytes = LIMIT,
            "batch" => config.local_limits.max_batch_bytes = LIMIT,
            "tier" => config = config.with_max_ssd_bytes(1 << 20),
            _ => unreachable!(),
        }
        let mut settings = options(1);
        settings.slab_bytes = LIMIT + 1;
        assert!(EmbeddedWriterConfig::from_config(config.clone(), settings.clone()).is_err());
        assert!(!dir.0.exists());
        settings.slab_bytes = LIMIT;
        let writer = EmbeddedWriterConfig::from_config(config, settings).expect("exact fit");
        let db = writer.open().expect("open at limit");
        assert_eq!(db.maximum_append_bytes(), LIMIT, "{cause}");
        db.mark_ready().expect("start");
        write(&db, "example", cause);
        db.drain().expect("stop");
    }
}

#[test]
fn preserves_explicit_partitions_and_the_single_shard_api() {
    let dir = TestDir::new();
    let mut original = EmbeddedTelemetryConfig::bounded_local(&dir.0, RETENTION);
    original.store.tenant_partitions = 3;
    let db =
        EmbeddedTelemetryRuntime::open(original.clone().with_max_ram_bytes(RAM)).expect("legacy");
    assert_eq!(db.writer_plan(), None);
    db.mark_ready().expect("start");
    let ack = write(&db, "example", "before");
    db.drain().expect("close");
    drop(db);

    let narrow = writer(&dir, options(1)).expect("plan");
    assert!(narrow.open().is_err());
    let pinned =
        EmbeddedWriterConfig::from_config(original, options(4)).expect("existing topology");
    assert_eq!(pinned.plan().owner_cpus.len(), 1);
    let db = pinned.open().expect("reopen");
    assert_eq!(db.telemetry_partition_count(), 3);
    db.mark_ready().expect("ready");
    let next = write(&db, "example", "after");
    assert_eq!(next.topic_partition, ack.topic_partition);
    assert_eq!(next.first_offset, ack.last_offset + 1);
    assert_eq!(lines(&db, "example"), ["before", "after"]);
    db.drain().expect("close");
}

#[cfg(target_os = "linux")]
#[test]
fn a_narrower_opening_mask_cannot_be_widened_by_a_saved_plan() {
    let dir = TestDir::new();
    let setup = writer(&dir, options(2)).expect("plan");
    if let [Some(first), Some(_)] = *setup.plan().owner_cpus {
        std::thread::spawn(move || {
            placement::pin(first).expect("narrow the opening thread");
            assert!(setup.open().is_err());
        })
        .join()
        .expect("isolated opening thread");
        assert!(!dir.0.exists());
    }
}

#[cfg(target_os = "linux")]
#[test]
fn distinct_live_cores_progress_independently_and_recover_the_same_offsets() {
    use rustix::thread::{sched_getaffinity, sched_getcpu};
    let dir = TestDir::new();
    let setup = writer(&dir, options(2)).expect("plan");
    let cpus = &setup.plan().owner_cpus;
    if cpus.len() != 2 {
        eprintln!("two permitted physical cores required for the parallel case");
        return;
    }
    assert_eq!(setup.plan().owner_bytes(), 2 * 5 * (256 << 10));
    assert!(setup.plan().charged_bytes() <= RAM);
    let opening_mask = sched_getaffinity(None).expect("mask");
    let db = setup.clone().open().expect("open");
    db.mark_ready().expect("ready");
    assert_eq!(db.writer_plan(), Some(setup.plan()));
    let service = db.store.log_repack_service();
    let (seen, actual) = mpsc::channel();
    let (resume, blocked) = mpsc::channel();
    let first = seen.clone();
    service.visit_owner(0, move || {
        first.send(sched_getcpu()).expect("observe owner 0");
        let _ = blocked.recv_timeout(Duration::from_secs(10));
    });
    let cpu0 = actual
        .recv_timeout(Duration::from_secs(5))
        .expect("first CPU");
    service.visit_owner(1, move || {
        seen.send(sched_getcpu()).expect("observe owner 1")
    });
    let cpu1 = actual
        .recv_timeout(Duration::from_secs(5))
        .expect("second CPU");
    assert_eq!(cpus.as_ref(), [Some(cpu0), Some(cpu1)]);
    assert_ne!(cpu0, cpu1);
    let router = crate::TelemetryRouter::new(std::num::NonZeroU16::new(2).expect("two"));
    let identity = OtlpLogEvent::default().resource.id().get().to_le_bytes();
    let tenant = |partition: u32| {
        (0..256)
            .map(|i| format!("tenant-{i}"))
            .find(|t| router.log(t, None, &identity).partition_id.get() == partition)
            .expect("routable tenant")
    };
    let tenants = [tenant(0), tenant(1)];
    let right = write(&db, &tenants[1], "right");
    assert_eq!(right.topic_partition.partition_id.get(), 1);
    resume
        .send(())
        .expect("completed before the first owner resumed");
    let left = write(&db, &tenants[0], "left");
    assert_eq!(left.topic_partition.partition_id.get(), 0);
    assert_eq!(
        sched_getaffinity(None).expect("caller").count(),
        opening_mask.count()
    );
    eprintln!(
        "index owners on CPUs {cpu0} and {cpu1}, charged {} of {RAM} bytes",
        setup.plan().charged_bytes()
    );
    db.drain().expect("drain");
    drop(db);

    let smaller = writer(&dir, options(1)).expect("one core");
    assert!(smaller.open().is_err());
    let swapped = EmbeddedWriterOptions::new(RAM, WriterPlacement::Explicit(vec![cpu1, cpu0]));
    let reopened = writer(&dir, swapped)
        .expect("replan")
        .open()
        .expect("reopen");
    reopened.mark_ready().expect("ready");
    for (id, previous) in [left, right].into_iter().enumerate() {
        let (actual, observed) = mpsc::channel();
        reopened
            .store
            .log_repack_service()
            .visit_owner(id as u32, move || {
                actual.send(sched_getcpu()).expect("observe reopened owner");
            });
        let cpu = observed
            .recv_timeout(Duration::from_secs(5))
            .expect("reopened CPU");
        assert_eq!(cpu, [cpu1, cpu0][id]);
        let next = write(&reopened, &tenants[id], "again");
        assert_eq!(next.topic_partition, previous.topic_partition);
        assert_eq!(next.first_offset, previous.last_offset + 1);
        assert_eq!(
            lines(&reopened, &tenants[id]),
            [["left", "again"], ["right", "again"]][id]
        );
    }
    reopened.drain().expect("stop");
}
