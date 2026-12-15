use super::*;
use shard_stream_core::LogicalPartitionId;

fn policy() -> LogRepackPolicy {
    LogRepackPolicy {
        minimum_scans: 2,
        request_cost_bytes: 1,
        minimum_billable_object_bytes: 0,
        retention_horizon: Duration::from_secs(3600),
    }
}

#[test]
fn repack_bills_each_object_separately_without_changing_physical_bytes() {
    let defaults = LogRepackPolicy::default();
    let floor = 128 * 1024;
    let sizes = [1, floor - 1, floor, floor + 1];
    assert_eq!(defaults.minimum_billable_object_bytes, 0);
    assert_eq!(defaults.billable(sizes), u128::from(3 * floor + 1));
    let billed = LogRepackPolicy {
        minimum_billable_object_bytes: floor,
        ..defaults
    };
    assert_eq!(billed.billable(sizes), u128::from(4 * floor + 1));
    assert_eq!(billed.billable([1, 1, 1]), u128::from(3 * floor));
    assert_eq!(billed.billable([3]), u128::from(floor));
}

#[test]
fn repack_queue_bounds_storage_deduplicates_and_yields_to_scans() {
    let create = |costs, grace, budget| {
        Queue::new(
            costs,
            grace,
            NativeQueryWorkLimits::for_ram_budget(64 << 20, 1),
            budget,
        )
    };
    let grace = Duration::from_secs(60);
    assert!(create(policy(), Duration::ZERO, 8 << 20).is_none());
    assert!(create(policy(), policy().retention_horizon, 8 << 20).is_none());
    assert!(create(policy(), grace, COPY_BUFFER_BYTES).is_none());
    let queue = Arc::new(create(policy(), grace, 8 << 20).expect("queue"));
    let item = Candidate {
        partition: TopicPartition::new(
            TelemetrySignal::Logs.topic_id(),
            LogicalPartitionId::new(1),
        ),
        generation: 3,
        sequence: 0,
        payload: 128,
        scanned: 128,
        scans: 1,
        first_seen: Instant::now(),
    };
    let scan = Scan::new(Arc::clone(&queue));
    let capacity = queue.pending.lock().expect("capacity").capacity();
    eprintln!(
        "repack sample_capacity={capacity} sample_array_bytes={} worker_allowance_bytes={}",
        capacity * size_of::<Candidate>(),
        queue.bytes
    );
    for _ in 0..1000 {
        queue.observe(item);
    }
    assert_eq!(queue.stats().queued, 1);
    queue.tick(|_| panic!("foreground scan active"));
    assert_eq!((queue.stats().deferred, queue.stats().queued), (1, 1));
    drop(scan);
    for sequence in 1..1024 {
        queue.observe(Candidate { sequence, ..item });
    }
    assert_eq!(queue.stats().queued, SLOTS);
    assert_eq!(queue.stats().dropped, 1024 - SLOTS as u64);
    assert_eq!(queue.pending.lock().expect("capacity").capacity(), capacity);
    queue.tick(|sample| {
        assert_eq!(sample.scans, MAX_SCANS);
        assert_eq!(sample.scanned, u64::from(MAX_SCANS) * item.payload);
        Ok(Outcome::Skipped)
    });
    assert_eq!(queue.stats().queued, SLOTS - 1);
    let guard = queue.pending.lock().expect("locked");
    queue.observe(item);
    drop(guard);
    assert_eq!(queue.stats().dropped, 1025 - SLOTS as u64);
    queue.observe(item);
    queue.observe(item);
    queue.tick(|_| {
        queue.observe(item);
        Ok(Outcome::Deferred)
    });
    queue.tick(|sample| {
        assert_eq!((sample.scans, sample.scanned), (3, 3 * item.payload));
        Ok(Outcome::Skipped)
    });
    assert_eq!(queue.stats().skipped, 2);
}
