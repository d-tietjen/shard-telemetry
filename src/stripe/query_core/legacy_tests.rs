use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use shard_stream_core::{LogicalPartitionId, PlacementSequence};

use super::*;
use crate::ingest_pack::prepare_ingest_pack;
use crate::production::ReadAdmission;
use crate::{AnalyticsScanRequest, QueryCursor, SingleTenantConfig};

static FIXTURE_SEQUENCE: AtomicU64 = AtomicU64::new(0);
const ROWS: u64 = 192;
const CONTROL_LIMIT: u64 = 64 * 1024;
const TENANT: &str = "legacy-query";

struct Fixture {
    directory: PathBuf,
    store: crate::LocalObjectStore,
    partition: TopicPartition,
    shard: ShardId,
}

impl Fixture {
    fn new() -> Self {
        Self::with_manifest(ROWS, true)
    }

    fn with_manifest(rows: u64, legacy: bool) -> Self {
        let sequence = FIXTURE_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let directory = std::env::temp_dir().join(format!(
            "shard-telemetry-legacy-projections-{}-{sequence}",
            std::process::id(),
        ));
        let store = crate::LocalObjectStore::open(directory.join("objects")).expect("local store");
        let fixture = Self {
            directory,
            store,
            partition: TopicPartition::new(crate::LOGS_TOPIC_ID, LogicalPartitionId::new(0)),
            shard: ShardId::new(0),
        };
        let mut writer = fixture.open(ObjectTierConfig::default());
        writer
            .tier
            .as_mut()
            .expect("attached tier")
            .tiers
            .get_mut(&fixture.partition)
            .expect("attached partition")
            .set_legacy_group_manifest_writes(legacy);
        let mut checkpoint = DurableSinkCheckpoint::initial(fixture.partition);
        for offset in 0..rows {
            let message: Arc<str> = Arc::from(match offset % 4 {
                0 => "error retry",
                1 => "error error",
                2 => "joined service",
                _ => "ignored",
            });
            let prepared = prepare_ingest_pack(&[OtlpLogEvent {
                timestamp_unix_nanos: offset / 8 + 1,
                body: Some(crate::TelemetryValue::String(Arc::clone(&message))),
                message,
                trace_id: Some(trace_for(offset)),
                ..OtlpLogEvent::default()
            }])
            .expect("typed log frame");
            let next = DurableSinkCheckpoint {
                topic_partition: fixture.partition,
                next_placement_sequence: PlacementSequence::new(offset + 1),
                next_offset: LogicalOffset::new(offset + 1),
            };
            writer
                .apply_checkpointed_ingest_pack(
                    Arc::from(TENANT),
                    fixture.partition,
                    LogicalOffset::new(offset),
                    1,
                    Bytes::from(prepared.payload),
                    None,
                    false,
                    (checkpoint, next),
                )
                .expect("legacy writer append");
            checkpoint = next;
        }
        assert_eq!(
            writer.flush_log_partitions().expect("legacy publication"),
            1
        );
        let group = writer.tier.as_ref().expect("attached tier").tiers[&fixture.partition]
            .latest_group()
            .expect("legacy page")
            .expect("legacy group");
        assert!(
            group
                .manifest_key
                .ends_with(if legacy { ".json" } else { ".bin" })
        );
        if legacy && rows == ROWS {
            assert!(group.manifest_bytes > CONTROL_LIMIT);
        }
        fixture
    }

    fn open(&self, config: ObjectTierConfig) -> LogStripe {
        let startup = crate::tier::CatalogStartup::new(self.store.clone().into(), 1)
            .expect("catalog startup");
        let cache = |name| {
            Arc::new(
                SsdObjectCache::open(self.directory.join(name), crate::SsdCacheConfig::default())
                    .expect("local cache"),
            )
        };
        let mut stripe = LogStripe::new(self.shard, StripeConfig::default()).expect("log stripe");
        stripe
            .attach_object_tier(
                &startup,
                self.directory.join("spool"),
                (cache("control"), cache("payload")),
                &[self.partition],
                config,
                false,
            )
            .expect("attach legacy tier");
        stripe
    }

    fn bounded(&self) -> LogStripe {
        self.open(ObjectTierConfig {
            max_control_object_bytes: CONTROL_LIMIT,
            ..ObjectTierConfig::default()
        })
    }

    fn query(&self) -> LogQuery {
        LogQuery::new(self.partition).with_field("resource.loki.tenant", TENANT)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

fn trace_for(offset: u64) -> TraceId {
    TraceId::from_bytes([(offset % 7 + 1) as u8; 16]).expect("nonzero trace ID")
}

fn admitted(test: impl FnOnce()) {
    let lifecycle = Arc::new(crate::ServiceLifecycle::new());
    lifecycle.mark_ready();
    let runtime = crate::ProductionRuntime::new(
        SingleTenantConfig {
            tenant: Arc::from(TENANT),
            bearer_token: Arc::from("0000000000000000"),
            max_http_in_flight: 2,
            max_ingest_in_flight: 1,
            max_query_in_flight: 1,
            ingest_bytes_per_second: 0,
            ingest_burst_bytes: 0,
            max_tail_subscribers: 1,
            max_native_connections: 1,
            query_timeout: Duration::from_secs(30),
            native_auth_timeout: Duration::from_secs(5),
        },
        lifecycle,
    )
    .expect("bounded test runtime")
    .with_read_memory_budget(16 * 1024 * 1024, 16 * 1024 * 1024)
    .expect("bounded read reserve");
    let admission = runtime.try_budgeted_read().expect("one read lease");
    ReadAdmission::with_current(Some(&admission), test);
}

#[test]
fn compact_manifest_single_row_reopens_under_the_same_small_index_limit() {
    for legacy in [true, false] {
        let fixture = Fixture::with_manifest(1, legacy);
        let mut reader = fixture.bounded();
        let mut work = NativeQueryWorkLimits::for_ram_budget(64 << 20, 1);
        work.max_control_object_bytes = CONTROL_LIMIT as usize;
        reader.set_query_work_limits(Some(work));
        let read = || {
            let rows = reader
                .query_bounded(&fixture.query(), false, true)
                .expect("single row cold query");
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].record.record_ref.offset.get(), 0);
            assert_eq!(rows[0].record.message.as_ref(), "error retry");
        };
        read();
        admitted(read);
    }
}

#[test]
fn bounded_legacy_relevance_keeps_scores_and_offset_ties_with_three_winners() {
    let fixture = Fixture::new();
    let mut request = AnalyticsScanRequest::new(TENANT);
    request
        .case_insensitive_message_tokens
        .push(Arc::from("error"));
    let scorer = crate::analytics::RelevanceScorer::from_request(&request);
    let query = fixture.query().with_predicate(LogPredicate::message_token(
        "error",
        CaseSensitivity::Insensitive,
    ));
    let mut reader = fixture.bounded();
    let mut work = NativeQueryWorkLimits::for_ram_budget(128 * 1024 * 1024, 1);
    work.max_winner_records = 3;
    work.max_winner_bytes = 4 * 1024;
    reader.set_query_work_limits(Some(work));
    admitted(|| {
        let rows = reader
            .query_partitions_checked_messages_top_k(std::slice::from_ref(&query), &scorer, 3)
            .expect("bounded legacy relevance");
        let offsets = rows
            .iter()
            .map(|row| row.record_ref.offset.get())
            .collect::<BTreeSet<_>>();
        assert_eq!(offsets, BTreeSet::from([181, 185, 189]));
        assert!(rows.iter().all(|row| {
            row.relevance.is_none() && row.message.as_deref() == Some("error error")
        }));
        assert!(matches!(
            reader.query_partitions_checked_messages_top_k(&[query], &scorer, 4),
            Err(TelemetryError::InvalidQuery(_)),
        ));
    });
}

#[test]
fn bounded_legacy_trace_ids_respect_offsets_and_stream_exact_join_membership() {
    let fixture = Fixture::new();
    let mut reader = fixture.bounded();
    let work = NativeQueryWorkLimits::for_ram_budget(128 * 1024 * 1024, 1);
    reader.set_query_work_limits(Some(work));
    admitted(|| {
        let mut page = fixture
            .query()
            .with_offset_range(LogicalOffset::new(1), LogicalOffset::new(12))
            .with_predicate(LogPredicate::message_token(
                "error",
                CaseSensitivity::Insensitive,
            ));
        page.after = Some(QueryCursor::new(0, LogicalOffset::new(4)));
        let result = reader
            .query_partitions_checked_trace_ids(&[page])
            .expect("exact page IDs");
        assert_eq!(
            result.into_iter().collect::<HashSet<_>>(),
            [5, 8, 9].map(trace_for).into_iter().collect::<HashSet<_>>(),
        );

        let all = fixture.query();
        let left = fixture
            .query()
            .with_offset_range(LogicalOffset::new(6), LogicalOffset::new(7));
        reader.set_query_work_limits(Some(NativeQueryWorkLimits {
            max_winner_records: 1,
            ..work
        }));
        assert!(matches!(
            reader.query_partitions_checked_trace_ids(std::slice::from_ref(&all)),
            Err(TelemetryError::InvalidQuery(_)),
        ));
        let scan = LogScan::open(
            fixture.partition,
            fixture.shard,
            reader.native_query_work,
            move |request| reader.scan_window(request),
        )
        .expect("lease legacy partition");
        assert_eq!(
            LogScan::count_trace_id_intersection(vec![scan], left, all, |_| Ok(true), |_| Ok(true))
                .expect("right side is streamed without a second set"),
            1,
        );
    });
}
