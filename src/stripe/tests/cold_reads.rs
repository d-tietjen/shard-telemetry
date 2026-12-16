//! Cold, bounded traversal through the same published packs as an embedded reader.
use super::*;
use crate::{LocalObjectStore, NativeQueryWorkLimits, SsdCacheConfig};
use shard_stream_core::PlacementSequence;

const ROWS: u64 = 64;
const SHARD: ShardId = ShardId::new(7);

struct Fixture {
    root: PathBuf,
    startup: crate::tier::CatalogStartup,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

impl Fixture {
    fn published() -> Self {
        Self::published_rows(ROWS)
    }

    fn published_rows(count: u64) -> Self {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let root = std::env::temp_dir().join(format!("cold-logs-{}-{nonce}", std::process::id()));
        let store = LocalObjectStore::open(root.join("objects")).expect("object store");
        let startup = crate::tier::CatalogStartup::new(store.into(), 1).expect("catalog");
        let fixture = Self { root, startup };
        let (mut writer, _) = fixture.open("writer");
        let mut checkpoint = DurableSinkCheckpoint::initial(partition());
        for i in 0..count {
            let kind = if i == 25 { "isolated" } else { "ordinary" };
            let lane = if i % 2 == 0 { "blue" } else { "gold" };
            let message = format!("{kind} log {i} {lane}");
            let pack = prepare_ingest_pack(&[OtlpLogEvent {
                timestamp_unix_nanos: 100 + i,
                message: message.into(),
                ..OtlpLogEvent::default()
            }])
            .expect("pack");
            let next = DurableSinkCheckpoint {
                topic_partition: partition(),
                next_placement_sequence: PlacementSequence::new(i + 1),
                next_offset: LogicalOffset::new(i + 1),
            };
            writer
                .apply_checkpointed_ingest_pack(
                    Arc::from("test"),
                    partition(),
                    LogicalOffset::new(i),
                    1,
                    pack.payload.into(),
                    None,
                    false,
                    (checkpoint, next),
                )
                .expect("append");
            checkpoint = next;
        }
        assert_eq!(writer.flush_log_partitions().expect("publish"), 1);
        fixture
    }

    fn open(&self, name: &str) -> (LogStripe, Arc<SsdObjectCache>) {
        let path = self.root.join(name);
        let cache = |kind| {
            Arc::new(
                SsdObjectCache::open(path.join(kind), SsdCacheConfig::default()).expect("cache"),
            )
        };
        let payload = cache("payload");
        let mut stripe = LogStripe::new(SHARD, StripeConfig::default()).expect("stripe");
        stripe
            .attach_object_tier(
                &self.startup,
                path.join("spool"),
                (cache("control"), Arc::clone(&payload)),
                &[partition()],
                ObjectTierConfig::default(),
                false,
            )
            .expect("attach");
        stripe.set_query_work_limits(Some(NativeQueryWorkLimits::for_ram_budget(64 << 20, 1)));
        (stripe, payload)
    }
}

fn interval(first: u64, end: u64) -> LogQuery {
    LogQuery::new(partition())
        .with_field("resource.loki.tenant", "test")
        .with_timestamp_range(100 + first, 100 + end)
        .oldest_first()
}

#[test]
fn page_head_survives_publication_and_reopen_without_fetching_losing_payloads() {
    let fixture = Fixture::published();
    let (mut stripe, cache) = fixture.open("new-writer");
    let newest = interval(0, ROWS + 2)
        .sort_by_timestamp()
        .newest_first()
        .with_limit(1);
    let offset = |stripe: &LogStripe, query: &LogQuery| {
        let rows = stripe.query_checked(query).expect("bounded query");
        assert_eq!(rows.len(), 1);
        rows[0].record.record_ref.offset.get()
    };
    let append = |stripe: &mut LogStripe, i, timestamp| {
        let checkpoint = |n| DurableSinkCheckpoint {
            topic_partition: partition(),
            next_placement_sequence: PlacementSequence::new(n),
            next_offset: LogicalOffset::new(n),
        };
        let pack = prepare_ingest_pack(&[OtlpLogEvent {
            timestamp_unix_nanos: timestamp,
            message: format!("continuation {i}").into(),
            ..OtlpLogEvent::default()
        }])
        .expect("pack");
        stripe
            .apply_checkpointed_ingest_pack(
                Arc::from("test"),
                partition(),
                LogicalOffset::new(i),
                1,
                pack.payload.into(),
                None,
                false,
                (checkpoint(i), checkpoint(i + 1)),
            )
            .expect("continue");
    };
    append(&mut stripe, ROWS, 100 + ROWS);
    let plan = stripe
        .log_plan(partition(), true)
        .expect("plan")
        .expect("group");
    let mut job = stripe
        .prepare_publication(partition(), plan, usize::MAX)
        .expect("seal");
    // Readers still see the sealed prefix while the publisher owns its copy.
    assert_eq!(offset(&stripe, &newest), ROWS);
    assert_eq!(cache.stats().source_bytes, 0);
    job.publish(|| usize::MAX).expect("publish");
    assert_eq!(offset(&stripe, &newest), ROWS);
    assert_eq!(cache.stats().source_bytes, 0);
    assert_eq!(offset(&stripe, &newest.clone().with_term("isolated")), 25);
    stripe.install_publication(job);
    // The later append wins by offset but loses by event time.
    append(&mut stripe, ROWS + 1, 100);
    assert_eq!(offset(&stripe, &newest), ROWS);
    assert_eq!(offset(&stripe, &newest.clone().sort_by_offset()), ROWS + 1);
    stripe.flush_log_partitions().expect("publish remaining");
    drop(stripe);

    let (reader, narrow) = fixture.open("reopened");
    assert_eq!(offset(&reader, &newest), ROWS);
    // The catalog visits the late event first in reverse append order.
    // The winning event needs a second fetch. All 64 earlier rows lose.
    let candidates = narrow.stats();
    assert_eq!(candidates.misses, 2);
    assert!(candidates.source_bytes > 0);
    assert_eq!(offset(&reader, &newest), ROWS);
    assert_eq!(narrow.stats().source_bytes, candidates.source_bytes);
    let filtered = newest.clone().with_term("isolated");
    assert_eq!(offset(&reader, &filtered), 25);
    let all = interval(0, ROWS + 2);
    assert_eq!(
        reader.query_checked(&all).expect("all").len() as u64,
        ROWS + 2
    );
    assert!(narrow.stats().source_bytes > 8 * candidates.source_bytes);
    // A count respects the page limit. Consumers that supply their own
    // selection function (ranking or trace membership) must see every row.
    assert_eq!(
        reader
            .count_query_partitions_checked(std::slice::from_ref(&newest))
            .expect("count"),
        1
    );
    let mut visited = 0;
    reader
        .visit_bounded_log_matches(
            &newest,
            false,
            false,
            reader.native_query_work.expect("bounded"),
            &mut |_| {
                visited += 1;
                Ok(())
            },
        )
        .expect("full visit");
    assert_eq!(visited, ROWS + 2);
}

#[test]
fn limited_projections_preserve_distinct_term_and_token_semantics_on_cache_reuse() {
    // First and last rows span three verification windows in one frame.
    let events: Vec<_> = (0..257)
        .map(|i| OtlpLogEvent {
            timestamp_unix_nanos: 100 + i,
            message: if i % 128 == 0 { "résumé_ok" } else { "other" }.into(),
            fields: Arc::new(vec![MetadataField::new("service", "edge")]),
            ..Default::default()
        })
        .collect();
    let prepared = prepare_ingest_pack(&events).expect("prepare");
    let mut stripe = LogStripe::new(SHARD, StripeConfig::default()).expect("stripe");
    stripe
        .apply_indexed_ingest_pack(
            partition(),
            LogicalOffset::new(40),
            events.len() as u32,
            Bytes::from(prepared.payload),
        )
        .expect("index");
    let token = |s: &'static str| LogPredicate::message_token(s, CaseSensitivity::Insensitive);
    let filtered = |literal: &'static str| {
        LogQuery::new(partition())
            .with_predicate(LogPredicate::and(vec![
                token("résumé_ok"),
                LogPredicate::message_contains(literal),
            ]))
            .with_limit(1)
    };
    let first = stripe.query_checked(&filtered("no match")).expect("first");
    let second = stripe.query_checked(&filtered("résumé_")).expect("second");
    let mut windows = Vec::new();
    for predicate in [LogPredicate::term("résumé"), token("résumé_OK")] {
        let query = LogQuery::new(partition())
            .with_predicate(predicate)
            .oldest_first();
        let _ = stripe
            .query_checked(&query.clone().with_limit(1))
            .expect("prime");
        let offset = |i: u64| LogicalOffset::new(40 + i);
        for request in [
            query.clone().with_offset_range(offset(1), offset(128)),
            query.clone().with_offset_range(offset(128), offset(257)),
            query
                .clone()
                .after(crate::QueryCursor::new(228, offset(128))),
            query
                .clone()
                .sort_by_timestamp()
                .after(crate::QueryCursor::new(228, offset(128))),
            query
                .clone()
                .with_offset_range(offset(1), offset(128))
                .with_limit(1),
        ] {
            let count = stripe.count_query_checked(&request).expect("window count");
            let projected = stripe.query_checked(&request).expect("window");
            windows.push((projected.len(), count));
        }
    }
    assert_eq!(
        (first.len(), second.len(), windows),
        (0, 1, [(0, 0), (2, 2), (1, 1), (1, 1), (0, 0)].repeat(2))
    );
    let at_edge = |term| LogPredicate::and(vec![LogPredicate::field_exists("service"), term]);
    let on_service =
        |term| LogPredicate::and(vec![LogPredicate::field_equals("service", "edge"), term]);
    // These rows have no tenant attribute. The header binds the whole
    // append, including cached candidates, for projections and aggregates.
    for (tenant, expected) in [("test-tenant", 254), ("elsewhere", 0)] {
        let query = LogQuery::new(partition())
            .with_field("resource.loki.tenant", tenant)
            .with_predicate(on_service(token("other")));
        let projected = stripe.query_checked(&query).expect("project");
        let count = stripe.count_query_checked(&query).expect("count");
        let groups = stripe
            .group_query_partitions_checked(
                std::slice::from_ref(&query),
                &[crate::AnalyticsGroupKey::Minute],
            )
            .expect("group");
        assert_eq!(
            (projected.len() as u64, count, groups.values().sum::<u64>()),
            (expected, expected, expected),
            "{tenant}"
        );
    }
    for (predicate, expected) in [
        (LogPredicate::term("résumé"), 3),
        (token("RÉSUMÉ_OK"), 0),
        (token("résumé_OK"), 3),
        (
            LogPredicate::or(vec![token("unknown"), LogPredicate::term("résumé")]),
            3,
        ),
        (LogPredicate::negate(token("RÉSUMÉ_OK")), 257),
        (at_edge(token("résumé_ok")), 3),
        (at_edge(token("RÉSUMÉ_OK")), 0),
        (on_service(token("résumé_ok")), 3),
        (on_service(token("RÉSUMÉ_OK")), 0),
        (on_service(LogPredicate::negate(token("résumé_OK"))), 254),
        (on_service(LogPredicate::term("résumé")), 3),
        (on_service(token("ok")), 0),
        (
            LogPredicate::message_phrase(["résumé_OK"], 0, CaseSensitivity::Insensitive),
            3,
        ),
    ] {
        let query = LogQuery::new(partition()).with_predicate(predicate);
        let limited = stripe
            .query_checked(&query.clone().with_limit(1))
            .expect("limit");
        let all = stripe.query_checked(&query).expect("repeat");
        let count = stripe.count_query_checked(&query).expect("count");
        assert_eq!(
            (limited.len(), all.len(), count),
            (expected.min(1), expected, expected as u64),
            "{query:?}"
        );
    }
}

#[test]
fn unflushed_terms_and_tokens_distinguish_underscores_and_unicode() {
    let mut stripe = LogStripe::new(SHARD, StripeConfig::default()).expect("stripe");
    for (offset, text) in [(0, "ok"), (1, "résumé_ok"), (2, "rare_job")] {
        stripe.apply_durable(record(offset, text)).expect("append");
    }
    let token = |s: &'static str| LogPredicate::message_token(s, CaseSensitivity::Insensitive);
    for (predicate, expected) in [
        (token("RÉSUMÉ_OK"), vec![]),
        (token("résumé_OK"), vec![1]),
        (token("ok"), vec![0]),
        (token("RARE_JOB"), vec![2]),
        (LogPredicate::term("ok"), vec![0, 1]),
        (LogPredicate::negate(token("ok")), vec![1, 2]),
        (
            LogPredicate::message_token_prefix("rare_", CaseSensitivity::Insensitive),
            vec![2],
        ),
        (
            LogPredicate::message_phrase(["rare_job"], 0, CaseSensitivity::Insensitive),
            vec![2],
        ),
    ] {
        let query = LogQuery::new(partition())
            .with_predicate(predicate)
            .oldest_first();
        let matches = stripe.query_checked(&query).expect("read");
        assert_eq!(
            matches
                .iter()
                .map(|m| m.record.record_ref.offset.get())
                .collect::<Vec<_>>(),
            expected,
            "{query:?}"
        );
        assert_eq!(
            stripe.count_query_checked(&query).expect("count"),
            expected.len() as u64,
            "{query:?}"
        );
    }
}

#[test]
fn dense_scan_crosses_the_small_descriptor_window_without_expanding_sparse_reads() {
    const MANY: u64 = 1_100;
    let fixture = Fixture::published_rows(MANY);
    let run = |name: &str, ram, term: &str, expected| {
        let (mut stripe, payload) = fixture.open(name);
        stripe.set_query_work_limits(Some(NativeQueryWorkLimits::for_ram_budget(ram, 1)));
        let scan = || {
            let query = interval(0, MANY).with_term(term);
            assert_eq!(
                stripe
                    .count_query_partitions_checked(&[query])
                    .expect("count"),
                expected
            );
        };
        scan();
        let cold = payload.stats();
        scan();
        assert_eq!(payload.stats().source_bytes, cold.source_bytes);
        cold
    };
    let small = run("small", 64 << 20, "log", MANY);
    let dense = run("dense", 1 << 30, "log", MANY);
    let sparse = run("sparse", 1 << 30, "isolated", 1);
    assert!(small.misses > dense.misses);
    assert_eq!(dense.misses, 1);
    assert_eq!(dense.source_bytes, small.source_bytes);
    assert_eq!(sparse.misses, 1);
    assert!(sparse.source_bytes * 100 < dense.source_bytes);
}

#[test]
fn cold_scan_joins_adjacent_frames_around_a_cached_island() {
    let fixture = Fixture::published();
    let (stripe, payload) = fixture.open("scan");
    let work = stripe.native_query_work;
    let stripe = Arc::new(Mutex::new(stripe));
    let scan = |first, end| {
        let stripe = stripe.clone();
        let mut offsets = Vec::new();
        LogScan::open(partition(), SHARD, work, move |request| {
            stripe.lock().expect("stripe").scan_window(request)
        })
        .expect("open")
        .visit(
            &interval(first, end),
            true,
            true,
            &mut Vec::new(),
            &mut |hit| {
                offsets.push(hit.record.record_ref.offset.get());
                Ok(())
            },
        )
        .expect("scan");
        assert_eq!(offsets, (first..end).collect::<Vec<_>>());
    };
    scan(25, 26);
    let single = payload.stats();
    assert_eq!(single.misses, 1);
    scan(8, 56);
    let dense = payload.stats();
    assert_eq!(
        dense.misses - single.misses,
        2,
        "one range each side of the hit"
    );
    assert!(single.source_bytes * 8 < dense.source_bytes);
    scan(8, 56);
    assert_eq!(payload.stats().misses, dense.misses);
}

#[test]
fn cold_counts_prune_isolated_hits_and_batch_dense_candidates() {
    let fixture = Fixture::published();
    let (stripe, payload) = fixture.open("counts");
    let count = |q| stripe.count_query_partitions_checked(&[q]).expect("count");
    assert_eq!(
        stripe
            .count_tenant_records("test", &[partition()])
            .expect("tenant"),
        ROWS
    );
    assert_eq!(count(interval(2, 18).with_term("isolated")), 0);
    assert_eq!(payload.stats().misses, 0);
    assert_eq!(count(interval(0, ROWS).with_term("isolated")), 1);
    let single = payload.stats();
    assert_eq!(single.misses, 1);
    assert_eq!(count(interval(8, 56).with_term("ordinary")), 47);
    let dense = payload.stats();
    assert_eq!(dense.misses - single.misses, 2);
    assert!(single.source_bytes * 8 < dense.source_bytes);
    assert_eq!(count(interval(8, 56).with_term("ordinary")), 47);
    assert_eq!(payload.stats().source_bytes, dense.source_bytes);
}

#[test]
fn cold_ranked_scans_keep_isolated_hits_small_and_read_interleaved_hits_together() {
    let fixture = Fixture::published();
    let (stripe, payload) = fixture.open("ranked");
    let work = stripe.native_query_work;
    let stripe = Arc::new(Mutex::new(stripe));
    let scan = |token: &str| {
        let stripe = stripe.clone();
        let mut query = interval(0, ROWS);
        query.predicate = crate::LogPredicate::MessageToken {
            value: Arc::from(token),
            case_sensitivity: crate::CaseSensitivity::Insensitive,
        };
        let mut offsets = Vec::new();
        LogScan::open(partition(), SHARD, work, move |request| {
            stripe.lock().expect("stripe").scan_window(request)
        })
        .expect("open")
        .visit_unordered(
            &query,
            true,
            true,
            RankedCandidates {
                window_limit: usize::MAX,
                score: &mut |_, _, _| Some(1.0),
            },
            &mut |hit, score| {
                assert_eq!(score, Some(1.0));
                offsets.push(hit.record.record_ref.offset.get());
                Ok(())
            },
        )
        .expect("ranked scan");
        offsets
    };
    assert!(scan("absent").is_empty());
    assert_eq!(payload.stats().misses, 0);
    assert_eq!(scan("isolated"), [25]);
    let single = payload.stats();
    assert_eq!(single.misses, 1);
    let expected = (0..ROWS).step_by(2).collect::<Vec<_>>();
    assert_eq!(scan("blue"), expected);
    let dense = payload.stats();
    assert!(single.source_bytes * 8 < dense.source_bytes);
    assert_eq!(
        dense.misses - single.misses,
        2,
        "one read per side of the cached frame"
    );
    assert_eq!(scan("blue"), expected);
    assert_eq!(payload.stats().source_bytes, dense.source_bytes);
}

#[test]
fn tiny_windows_keep_individual_frame_limits() {
    let fixture = Fixture::published();
    let (mut stripe, payload) = fixture.open("tiny");
    let mut work = stripe.native_query_work.expect("work");
    work.max_encoded_block_bytes = 1;
    stripe.set_query_work_limits(Some(work));
    let query = [interval(2, 7).with_term("ordinary")];
    assert!(stripe.count_query_partitions_checked(&query).is_err());
    assert_eq!(payload.stats().misses, 0);
    work.max_encoded_block_bytes = 1024;
    stripe.set_query_work_limits(Some(work));
    assert_eq!(
        stripe
            .count_query_partitions_checked(&query)
            .expect("small"),
        5
    );
    assert_eq!(payload.stats().misses, 5);
}

#[test]
fn cancelled_projection_stops_before_the_next_window() {
    let fixture = Fixture::published();
    let (stripe, payload) = fixture.open("cancel");
    let mut work = stripe.native_query_work.expect("work");
    work.max_encoded_block_bytes = 16 * 1024;
    let mut seen = 0;
    let scan = LogScan::open(partition(), SHARD, Some(work), move |req| {
        stripe.scan_window(req)
    })
    .expect("open");
    let result = scan.visit(&interval(0, ROWS), true, true, &mut Vec::new(), &mut |_| {
        seen += 1;
        Err(TelemetryError::QueryWorkerUnavailable("cancel".into()))
    });
    assert!(
        matches!(result, Err(TelemetryError::QueryWorkerUnavailable(reason)) if reason == "cancel")
    );
    assert_eq!(seen, 1);
    assert_eq!(payload.stats().misses, 1);
    assert!(payload.stats().source_bytes <= work.max_encoded_block_bytes as u64 / 8);
}

#[test]
fn reopened_reader_checks_each_payload_in_a_joined_response() {
    let fixture = Fixture::published();
    let (stripe, _) = fixture.open("inspect");
    let tier = &stripe.tier.as_ref().expect("tier").tiers[&partition()];
    let group = tier.latest_group().expect("page").expect("group");
    let manifest = tier.load_group(&group).expect("manifest");
    let pack = manifest
        .artifact(TierArtifactKind::PayloadPack)
        .expect("pack");
    let path = fixture.root.join("objects").join(&pack.object_key);
    let mut bytes = fs::read(&path).expect("payload");
    bytes[manifest.blocks[40].payload_offset as usize] ^= 1;
    drop(stripe);
    fs::write(path, bytes).expect("change a later frame");
    let (reader, payload) = fixture.open("reopened");
    let result = reader.count_query_partitions_checked(&[interval(30, 55).with_term("ordinary")]);
    assert!(
        matches!(result, Err(TelemetryError::CorruptTier(reason)) if reason.contains("payload checksum"))
    );
    assert_eq!(payload.stats().misses, 1);
}
