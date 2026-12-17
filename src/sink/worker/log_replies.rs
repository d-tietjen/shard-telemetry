//! Hold one stripe reply while another fails. An immediate retry must find
//! both reserved read slots free, including after a partial dispatch.

use super::*;
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(5);

fn partition(id: u32) -> TopicPartition {
    TopicPartition::new(
        crate::LOGS_TOPIC_ID,
        shard_stream_core::LogicalPartitionId::new(id),
    )
}

#[derive(Clone, Copy, Debug)]
enum Request {
    Discover,
    Total,
    Filtered,
    Grouped,
}

impl Request {
    fn run(self, service: &TelemetryService) -> TelemetryResult<u64> {
        let partitions = [partition(0), partition(1)];
        let queries = partitions.map(LogQuery::new);
        match self {
            Self::Discover => service
                .active_log_partitions("logs".into(), TierQueryRange::default())
                .map(|p| p.len() as u64),
            Self::Total => service.count_log_records("logs".into(), partitions.to_vec()),
            Self::Filtered => service.count_queries(&queries),
            Self::Grouped => service
                .group_queries(&queries, &[crate::AnalyticsGroupKey::Minute])
                .map(|groups| groups[&vec![None]]),
        }
    }
}

fn take(rx: &SinkCommandReceiver) -> SinkCommand {
    rx.recv_until(Some(Instant::now() + WAIT), None)
        .expect("admitted command")
        .command
}

fn reply(command: SinkCommand, id: u32, count: TelemetryResult<u64>) {
    let owner = ShardId::new(id);
    match command {
        SinkCommand::CountLogs { response, .. } | SinkCommand::CountQueries { response, .. } => {
            response.send((owner, count)).expect("count reply")
        }
        SinkCommand::ActiveLogPartitions { response, .. } => response
            .send((owner, count.map(|_| vec![partition(id)])))
            .expect("discovery reply"),
        SinkCommand::GroupQueries { response, .. } => response
            .send((owner, count.map(|n| BTreeMap::from([(vec![None], n)]))))
            .expect("group reply"),
        _ => panic!("unexpected command"),
    }
}

fn service() -> (TelemetryService, SinkCommandReceiver, SinkCommandReceiver) {
    let factory = TelemetrySinkFactory::new(
        [ShardId::new(0), ShardId::new(1)],
        OtlpSinkConfig::default(),
    )
    .expect("factory");
    let service = factory.service();
    let register = |id| {
        let (tx, rx) = sink_command_channel(1, true);
        service
            .workers
            .write()
            .expect("workers")
            .insert(ShardId::new(id), tx);
        rx
    };
    let (a, b) = (register(0), register(1));
    (service, a, b)
}

#[test]
fn bounded_log_appends_have_no_shared_discovery_cache() {
    let factory = TelemetrySinkFactory::new(
        [ShardId::new(0)],
        OtlpSinkConfig {
            correlations: CorrelationConfig::disabled(),
            native_query_work: Some(crate::NativeQueryWorkLimits::for_ram_budget(64 << 20, 1)),
            ..OtlpSinkConfig::default()
        },
    )
    .expect("bounded factory");
    assert!(factory.service().active_log_partition_cache.is_none());
}

#[test]
fn discovery_allows_write_invalidation_and_discards_stale_cache_fill() {
    let (service, a, b) = service();
    let cache = service
        .active_log_partition_cache
        .as_ref()
        .expect("legacy cache");
    thread::scope(|scope| {
        let discovery = scope.spawn(|| Request::Discover.run(&service));
        let first = take(&a);
        let held = take(&b);
        reply(first, 0, Ok(1));
        // Simulate an append ahead of the outstanding query on its worker.
        // Defer the assertion until both replies are sent to avoid hanging
        // even if a regression holds the mutex across dispatch.
        let acquired = cache
            .try_lock()
            .map(|mut current| current.invalidate())
            .is_ok();
        reply(held, 1, Ok(1));
        assert_eq!(discovery.join().expect("join").expect("snapshot"), 2);
        assert!(acquired, "worker blocked by discovery");
        assert!(cache.lock().expect("cache").entries.is_empty());

        let retry = scope.spawn(|| Request::Discover.run(&service));
        reply(take(&a), 0, Ok(1));
        reply(take(&b), 1, Ok(1));
        assert_eq!(retry.join().expect("join").expect("fresh discovery"), 2);
        assert_eq!(
            cache.lock().expect("cache").entries["logs"],
            [partition(0), partition(1)]
        );
    });
}

#[test]
fn failed_log_reads_settle_siblings_before_return_and_retry() {
    for request in [
        Request::Total,
        Request::Filtered,
        Request::Grouped,
        Request::Discover,
    ] {
        let (service, a, b) = service();
        thread::scope(|scope| {
            let (done, result) = sync_channel(1);
            let reader = &service;
            scope.spawn(move || done.send(request.run(reader)).expect("report error"));
            let first = take(&a);
            let held = take(&b);
            reply(
                first,
                0,
                Err(TelemetryError::ObjectStoreUnavailable("catalog".into())),
            );
            assert!(
                matches!(
                    result.recv_timeout(Duration::from_millis(25)),
                    Err(RecvTimeoutError::Timeout)
                ),
                "{request:?} returned with another read active"
            );
            reply(held, 1, Ok(1));
            assert!(
                matches!(result.recv_timeout(WAIT), Ok(Err(TelemetryError::ObjectStoreUnavailable(s))) if s == "catalog")
            );
            let retry = scope.spawn(|| request.run(&service));
            reply(take(&a), 0, Ok(1));
            reply(take(&b), 1, Ok(1));
            assert_eq!(retry.join().expect("join").expect("retry"), 2);
        });
    }
}

#[test]
fn rejected_log_dispatch_waits_only_for_admitted_workers() {
    let (service, a, b) = service();
    let (response, _waiting) = sync_channel(1);
    service
        .worker_sender(ShardId::new(1))
        .expect("owner")
        .send(SinkCommand::RetainedPayloadBytes { response })
        .expect("occupy second queue");
    thread::scope(|scope| {
        let (done, result) = sync_channel(1);
        scope.spawn(move || done.send(Request::Grouped.run(&service)).expect("report"));
        let held = take(&a);
        assert!(matches!(
            result.recv_timeout(Duration::from_millis(25)),
            Err(RecvTimeoutError::Timeout)
        ));
        // An admitted owner can stop without sending its reply. The caller
        // must observe the disconnect and preserve the original rejection.
        drop(held);
        assert!(
            matches!(result.recv_timeout(WAIT), Ok(Err(TelemetryError::QueryWorkerUnavailable(s))) if s == "stripe read queue is full")
        );
        assert!(matches!(take(&b), SinkCommand::RetainedPayloadBytes { .. }));
    });
}
