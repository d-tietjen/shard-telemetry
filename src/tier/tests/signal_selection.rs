use super::*;

#[test]
fn lost_object_selection_fences_the_durable_cursor_and_allows_keyed_retry() {
    let directory = TestDirectory::new("object-selection-loser");
    let store = FaultingStore::open(&directory.path.join("objects"));
    let topic = TopicPartition::new(TelemetrySignal::Logs.topic_id(), LogicalPartitionId::new(0));
    let mut tier = TelemetryObjectTier::open(store.clone(), ShardId::new(4), topic, tier_config(2))
        .expect("tier");
    tier.object_writer = Some(Box::new(object_writer::Cursor::initial("1".repeat(32), 1)));
    tier.fence_object_writer(1).expect("initial claim");

    let claim = object_writer::Claim {
        source: object_writer::Source::Batch,
        key: object_writer::Key {
            id: 71_u128.to_be_bytes(),
            digest: [7; 32],
        },
    };
    let range = object_writer::Selected {
        sequence: 0,
        first: 0,
        next: 10,
    };
    let source = group_source(&directory.path, 0, 0, 1_000);
    let checkpoint = source.checkpoint;
    store
        .faults
        .reject_current_compare
        .store(true, Ordering::Relaxed);
    assert!(
        tier.select_object_group(
            source.into(),
            None,
            checkpoint,
            std::iter::once((claim, range))
        )
        .is_err()
    );
    assert!(tier.deferred_selection.is_some());
    assert!(
        !tier
            .recheck_owned_selection(0, checkpoint)
            .expect("fence loser")
    );
    assert_eq!(tier.durable_checkpoint(), None);
    assert_eq!(tier.replay_object(claim).expect("unselected key"), None);

    let current = store
        .get(&format!("{}/CURRENT", tier.namespace), POINTER_READ_LIMIT)
        .expect("fenced claim");
    let selection: serde_json::Value = serde_json::from_slice(&current).expect("selection");
    assert_eq!(
        selection["object_writer"]["entries"][0]["selected"],
        serde_json::Value::Null
    );
    assert_eq!(
        selection["object_writer"]["staged"]
            .as_array()
            .expect("persisted staged keys")
            .len(),
        1
    );

    tier.select_object_group(
        group_source(&directory.path, 0, 0, 1_000).into(),
        None,
        checkpoint,
        std::iter::once((claim, range)),
    )
    .expect("same keyed retry");
    assert_eq!(
        tier.replay_object(claim).expect("selected key"),
        Some(range)
    );
    assert_eq!(tier.durable_checkpoint(), Some(checkpoint));
    let base = tier.checked_current_metadata().expect("selected CURRENT");
    tier.object_base(
        base.as_ref(),
        tier.object_writer.as_deref().expect("active cursor"),
    )
    .expect("keyed retry leaves a resumable pointer");
}

// Re-deliver exactly the bytes and precondition of a dispatched selection,
// moving only the lease clock. Exercise both a create and an update.
#[test]
fn owned_signal_selection_survives_a_compare_outliving_the_lease() {
    for signal in [
        TelemetrySignal::Logs,
        TelemetrySignal::Traces,
        TelemetrySignal::Metrics,
    ] {
        for first in [true, false] {
            for selected in [true, false] {
                let dir = TestDirectory::new("signal-compare");
                let store = FaultingStore::open(&dir.path.join("objects"));
                let topic = TopicPartition::new(signal.topic_id(), LogicalPartitionId::new(0));
                let open = || {
                    TelemetryObjectTier::open(store.clone(), ShardId::new(0), topic, tier_config(2))
                };
                let mut writer = open().expect("writer");
                if !first {
                    writer
                        .publish_group(group_source(&dir.path, 0, 0, 1000))
                        .expect("seed");
                }
                let sequence = u64::from(!first);
                let source = group_source(&dir.path, sequence, 10 * sequence, 2000);
                let checkpoint = source.checkpoint;
                let old_version = writer.current_version.clone();
                let current = format!("{}/CURRENT", writer.namespace);
                store
                    .faults
                    .reject_current_compare
                    .store(true, Ordering::Relaxed);
                assert!(writer.publish_sealed_group(source, None).is_err());
                let candidate = writer
                    .deferred_selection
                    .as_deref()
                    .expect("staged")
                    .encode()
                    .expect("candidate");
                let delayed =
                    || store.compare_and_swap(&current, old_version.as_deref(), &candidate);
                let key = writer.pending_key();
                let pending = store.head(&key).expect("head").expect("pending");
                let mut transaction = writer.read_transaction(&key, &pending, None).expect("body");
                // Exercise both the existing marker and the object-only
                // variant that must retain late immutable retries.
                transaction.owned_uploads = !first;
                transaction.reclaim_after_unix_millis = 1;
                writer.sealed_retry.as_mut().expect("retry").reclaim_after = 1;
                store
                    .compare_and_swap(
                        &key,
                        Some(&pending.version_token),
                        &encode_json(&transaction, "expired").expect("encode"),
                    )
                    .expect("expire");
                if selected {
                    delayed().expect("late winner");
                } else if first {
                    // A lost fence reply is still ambiguous. Nothing may be
                    // deleted until a subsequent opener confirms the fence.
                    store.faults.lose_current_ack.store(true, Ordering::Relaxed);
                    assert!(
                        writer
                            .resolve_owned_selection(sequence, checkpoint)
                            .is_err()
                    );
                    for key in &transaction.owned_objects {
                        assert!(store.head(key).expect("staged").is_some());
                    }
                    drop(open().expect("complete fenced cleanup"));
                }
                assert_eq!(
                    writer
                        .resolve_owned_selection(sequence, checkpoint)
                        .expect("resolve"),
                    selected
                );
                if !selected {
                    assert!(matches!(
                        delayed(),
                        Err(TelemetryError::StaleCatalog { .. })
                    ));
                }
                let reader = open().expect("open after delayed compare");
                assert_eq!(reader.root().generation, sequence + u64::from(selected));
                for key in &transaction.owned_objects {
                    assert_eq!(
                        store.head(key).expect("transaction key").is_some(),
                        selected || transaction.owned_uploads
                    );
                }
                let journal = format!(
                    "{}/transactions/{}/UNSETTLED",
                    writer.namespace, transaction.transaction_id
                );
                assert_eq!(
                    store.head(&journal).expect("journal").is_some(),
                    !selected && transaction.owned_uploads
                );
                if !selected {
                    writer
                        .publish_sealed_group(
                            group_source(&dir.path, sequence, sequence * 10, 3000),
                            None,
                        )
                        .expect("fresh selection");
                    assert_eq!(
                        open().expect("cold reader").durable_checkpoint(),
                        Some(checkpoint)
                    );
                }
            }
        }
    }
}

#[test]
fn expired_signal_upload_never_dispatches_a_selection() {
    for signal in [TelemetrySignal::Traces, TelemetrySignal::Metrics] {
        let dir = TestDirectory::new("expired-signal-upload");
        let store = FaultingStore::open(&dir.path.join("objects"));
        let topic = TopicPartition::new(signal.topic_id(), LogicalPartitionId::new(0));
        let mut tier =
            TelemetryObjectTier::open(store.clone(), ShardId::new(0), topic, tier_config(2))
                .expect("writer");
        tier.config.transaction_lease = std::time::Duration::from_nanos(1);
        assert!(
            tier.publish_sealed_group(group_source(&dir.path, 0, 0, 1000), None)
                .is_err()
        );
        assert!(tier.sealed_retry.is_none());
        assert!(
            store
                .head(&format!("{}/CURRENT", tier.namespace))
                .expect("head")
                .is_none()
        );
        let key = tier.pending_key();
        let pending = store.head(&key).expect("head").expect("versioned marker");
        assert!(
            tier.read_transaction(&key, &pending, None)
                .expect("marker")
                .released
        );
    }
}

#[test]
fn owned_stage_preserves_uploads_across_owner_loss_and_refuses_overflow() {
    let dir = TestDirectory::new("signal-ownership");
    let store = FaultingStore::open(&dir.path.join("objects"));
    let topic = TopicPartition::new(
        TelemetrySignal::Metrics.topic_id(),
        LogicalPartitionId::new(0),
    );
    let config = ObjectTierConfig {
        max_retired_objects: 5,
        ..tier_config(2)
    };
    let open = || TelemetryObjectTier::open(store.clone(), ShardId::new(0), topic, config);
    let mut tier = open().expect("owner");
    let transaction = owned_candidate(&tier);
    let path = format!(
        "{}/transactions/{}",
        tier.namespace, transaction.transaction_id
    );
    let mut malformed = transaction.clone();
    malformed.owned_objects.remove(0);
    assert!(tier.begin_transaction(&malformed, None, None).is_err());
    let key = tier.pending_key();
    assert!(store.head(&key).expect("no malformed claim").is_none());
    let version = tier
        .begin_transaction(&transaction, None, None)
        .expect("claim");
    tier.start_uploads();
    // A replacement opener has no authority to infer settlement. Even a
    // failed reconciliation by the live writer must leave the marker intact.
    assert!(open().is_err());
    store
        .faults
        .fail_pending_head
        .store(true, Ordering::Relaxed);
    assert!(tier.reconcile_owned_stage().is_err());
    assert_eq!(
        store
            .head(&key)
            .expect("head")
            .expect("marker")
            .version_token,
        version
    );
    tier.reconcile_owned_stage().expect("handoff");
    let marker = store.head(&key).expect("head").expect("released");
    assert!(
        tier.read_transaction(&key, &marker, None)
            .expect("body")
            .released
    );
    assert!(
        open()
            .expect("released")
            .has_writer_marker()
            .expect("prefix in use")
    );
    let journal = store
        .get(
            &format!("{path}/UNSETTLED"),
            config.max_control_object_bytes,
        )
        .expect("pinned journal");
    assert_eq!(
        decode_json::<CatalogTransaction>(&journal, "journal").expect("valid"),
        transaction
    );
    let attempted = tier.begin_transaction(&transaction, None, Some(marker.version_token.clone()));
    assert!(
        matches!(attempted, Err(TelemetryError::ObjectStoreUnavailable(error)) if error.contains("ownership limit"))
    );
    assert_eq!(store.head(&key).expect("unchanged").as_ref(), Some(&marker));
}

pub(super) fn owned_candidate<S: TelemetryObjectStore>(
    tier: &TelemetryObjectTier<S>,
) -> CatalogTransaction {
    let generation = tier.root.generation + 1;
    let id = tier.transaction_id(generation);
    let path = format!("{}/transactions/{id}", tier.namespace);
    let keys: Vec<_> = ["payload", "index", "manifest", "page", "root"]
        .into_iter()
        .map(|name| format!("{path}/{name}"))
        .collect();
    CatalogTransaction {
        format_version: TIER_FORMAT_VERSION,
        transaction_id: id,
        target_generation: generation,
        target_root_key: keys[4].clone(),
        reclaim_after_unix_millis: u64::MAX,
        owned_objects: keys,
        owned_uploads: true,
        owned_settled: false,
        released: false,
    }
}

#[test]
fn conclusive_failures_release_budget_and_late_single_put_restores_capacity() {
    single_put_recovery(false);
}

#[test]
fn rejected_journal_retry_releases_the_only_slot_after_late_payload() {
    single_put_recovery(true);
}

fn single_put_recovery(reject_journal: bool) {
    let dir = TestDirectory::new("stage-limit");
    let store = FaultingStore::open(&dir.path.join("objects"));
    let topic = TopicPartition::new(TelemetrySignal::Logs.topic_id(), LogicalPartitionId::new(0));
    let config = ObjectTierConfig {
        max_retired_objects: 5,
        ..tier_config(2)
    };
    let mut tier =
        TelemetryObjectTier::open(store.clone(), ShardId::new(0), topic, config).expect("writer");
    let key = tier.pending_key();
    let token = || {
        store
            .head(&key)
            .expect("head")
            .map(|metadata| metadata.version_token)
    };
    let bytes = b"a delayed object";
    let expected = ObjectMetadata {
        bytes: bytes.len() as u64,
        version_token: String::new(),
        content_digest: checksum_bytes(bytes),
    };
    for _ in 0..3 {
        let mut claim = owned_candidate(&tier);
        tier.begin_transaction(&claim, None, token())
            .expect("claim");
        tier.start_uploads();
        let mut attempts = owned_stage::Uploads::Settled;
        assert!(
            attempts
                .put(true, 0, &expected, || Err(TelemetryError::RecordTooLarge))
                .is_err()
        );
        tier.finish_uploads(&mut claim, attempts, false)
            .expect("no dispatch");
        store.faults.fail_delete.store(true, Ordering::Relaxed);
        assert!(tier.reconcile_owned_stage().is_err());
        tier.reconcile_owned_stage()
            .expect("cleanup after reconnect");
        assert_eq!(tier.unsettled_stages, 0);
    }
    let mut claim = owned_candidate(&tier);
    tier.begin_transaction(&claim, None, token())
        .expect("last slot");
    tier.start_uploads();
    let pending = owned_stage::Uploads::Single(owned_stage::Single {
        ordinal: 0,
        bytes: expected.bytes,
        digest: blake3::hash(bytes),
    });
    tier.finish_uploads(&mut claim, pending, false)
        .expect("one unacknowledged dispatch");
    let journal = format!(
        "{}/transactions/{}/UNSETTLED",
        tier.namespace, claim.transaction_id
    );
    if reject_journal {
        let pinned = token();
        store.faults.reject_journal.store(true, Ordering::Relaxed);
        assert!(matches!(
            tier.reconcile_owned_stage(),
            Err(TelemetryError::RecordTooLarge)
        ));
        assert_eq!(token(), pinned);
        assert!(store.head(&journal).expect("no dispatch").is_none());
        assert_eq!(tier.unsettled_stages, 0);
    }
    tier.reconcile_owned_stage().expect("handoff");
    let prior = token();
    let next = owned_candidate(&tier);
    assert!(tier.begin_transaction(&next, None, prior.clone()).is_err());
    assert_eq!(token(), prior);
    assert!(tier.unsettled_limit_reached());
    assert!(store.head(&journal).expect("journal").is_some());
    store
        .put_bytes_if_absent(&claim.owned_objects[0], bytes)
        .expect("delayed create");
    store.faults.fail_delete.store(true, Ordering::Relaxed);
    assert!(tier.begin_transaction(&next, None, prior.clone()).is_err());
    tier.begin_transaction(&next, None, prior)
        .expect("retry cleanup and claim");
    assert!(store.head(&journal).expect("journal deleted").is_none());
    assert!(
        store
            .head(&claim.owned_objects[0])
            .expect("object deleted")
            .is_none()
    );
    assert_eq!(tier.unsettled_stages, 0);
    tier.reconcile_owned_stage().expect("release test claim");
    tier.publish_group(group_source(&dir.path, 0, 0, 1000))
        .expect("fresh append");
}

#[test]
fn previous_signal_catalog_without_committed_marker_reopens_and_appends() {
    for signal in [TelemetrySignal::Metrics, TelemetrySignal::Traces] {
        let dir = TestDirectory::new("signal-upgrade");
        let store = FaultingStore::open(&dir.path.join("objects"));
        let topic = TopicPartition::new(signal.topic_id(), LogicalPartitionId::new(0));
        let open = || {
            TelemetryObjectTier::open(store.clone(), ShardId::new(0), topic, tier_config(2))
                .expect("open")
        };
        let mut prior = open();
        let first = group_source(&dir.path, 0, 0, 1000);
        let checkpoint = first.checkpoint;
        prior.publish_group(first).expect("WAL group");
        // Older trace/metric publishers deleted PENDING after selection.
        store
            .delete(&prior.pending_key())
            .expect("old marker protocol");
        drop(prior);
        let mut upgraded = open();
        assert_eq!(upgraded.durable_checkpoint(), Some(checkpoint));
        let second = group_source(&dir.path, 1, 10, 2000);
        let next = second.checkpoint;
        upgraded.publish_group(second).expect("versioned append");
        assert!(
            store
                .head(&upgraded.pending_key())
                .expect("marker")
                .is_some()
        );
        drop(upgraded);
        assert_eq!(open().durable_checkpoint(), Some(next));
    }
}

// Move only the catalog clock. HTTP timeouts and the loopback service retain
// real time. Restore the previous setting even when an assertion panics.
struct Clock(Option<u64>);

impl Clock {
    fn set(now: u64) -> Self {
        Self(CATALOG_TEST_TIME.replace(Some(now)))
    }
}

impl Drop for Clock {
    fn drop(&mut self) {
        CATALOG_TEST_TIME.set(self.0);
    }
}

fn owned_group(dir: &Path, uploads: &SharedTelemetryObjectStore, seq: u64) -> StagedGroup {
    let source = group_source(dir, seq, 10 * seq, 1000 * (seq + 1));
    let mut pack = uploads
        .plan_pack(false, || 4096)
        .expect("plan")
        .begin(1)
        .expect("pack");
    let bytes = fs::read(&source.artifacts[0].path).expect("sealed bytes");
    assert!(pack.retain(bytes.len(), || bytes.into()));
    let index = fs::read(&source.artifacts[1].path).expect("index");
    StagedGroup::in_memory(
        TelemetrySignal::Logs,
        seq,
        source.checkpoint,
        source.blocks,
        pack,
        index,
    )
}

#[test]
fn cold_reader_keeps_full_grace_after_a_late_owned_selection() {
    let dir = TestDirectory::new("late-retirement");
    let store = FaultingStore::open(&dir.path.join("objects"));
    let (_endpoint, uploads) = crate::s3_object_store::loopback_pack_store();
    let config = tier_config(4);
    let grace = config.retirement_grace.as_millis() as u64;
    let start = unix_time_millis();
    let _clock = Clock::set(start);
    let topic = TopicPartition::new(TelemetrySignal::Logs.topic_id(), LogicalPartitionId::new(0));
    let shard = ShardId::new(0);
    let mut writer =
        TelemetryObjectTier::open(store.clone(), shard, topic, config).expect("writer");
    writer
        .publish_group(group_source(&dir.path, 0, 0, 1000))
        .expect("seed");
    let old_root = writer.current_root_key.clone().expect("root");
    let old_page = writer.root.pages[0].page_key.clone();
    let current = format!("{}/CURRENT", writer.namespace);
    let base = writer.current_version.clone();
    let staged = owned_group(&dir.path, &uploads, 1);
    let checkpoint = staged.source.checkpoint;
    store
        .faults
        .reject_current_compare
        .store(true, Ordering::Relaxed);
    assert!(writer.publish_sealed_group(staged, None).is_err());
    let candidate = writer
        .deferred_selection
        .as_deref()
        .expect("staged selection")
        .encode()
        .expect("candidate");

    // The nominal pre-upload grace has elapsed. Open another handle without
    // reading any pages or sharing a Rust lease with the uploader.
    let selected_at = start + grace + 100;
    CATALOG_TEST_TIME.set(Some(selected_at));
    let (reader, _) =
        TelemetryObjectTier::open_bounded(store.clone(), shard, topic, config, 8 << 20)
            .expect("cold reader");
    assert_eq!(reader.root.pages[0].page_key, old_page);
    store
        .compare_and_swap(&current, base.as_deref(), &candidate)
        .expect("late compare wins");
    assert!(
        writer
            .recheck_owned_selection(1, checkpoint)
            .expect("adopt winner")
    );

    // A fresh cleanup handle must honor the persisted writer interval even
    // with its own grace disabled. It cannot rely on the live writer.
    let maintenance = TelemetryObjectTier::open(
        store.clone(),
        shard,
        topic,
        ObjectTierConfig {
            retirement_grace: std::time::Duration::ZERO,
            ..config
        },
    )
    .expect("cold maintenance");
    assert_eq!(maintenance.pending_retired_objects(), 2);
    drop(maintenance);
    let deadline = writer.root.retired_objects[0].delete_after_unix_millis;
    assert!(deadline >= selected_at + grace && deadline < u64::MAX);
    CATALOG_TEST_TIME.set(Some(selected_at + 1));
    writer
        .publish_sealed_group(owned_group(&dir.path, &uploads, 2), None)
        .expect("next append");
    CATALOG_TEST_TIME.set(Some(deadline - 1));
    writer.reclaim_retired_objects().expect("within grace");
    assert!(store.head(&old_root).expect("head").is_some());
    let groups = reader
        .candidate_groups(TierQueryRange::default())
        .expect("first page fetch");
    assert_eq!(groups.len(), 1);
    let manifest = reader.load_group(&groups[0]).expect("old manifest");
    let payload = manifest
        .artifact(TierArtifactKind::PayloadPack)
        .expect("payload");
    assert_eq!(
        reader.read_artifact(payload, 32).expect("old payload"),
        vec![0; 32]
    );
    drop(reader);
    CATALOG_TEST_TIME.set(Some(deadline));
    writer
        .reclaim_retired_objects()
        .expect("full grace elapsed");
    for key in [&old_root, &old_page] {
        assert!(store.head(key).expect("reclaimed").is_none());
    }
    // The two objects retired by the next append have their own grace.
    assert_eq!(writer.pending_retired_objects(), 2);
}

#[test]
fn expiry_during_marker_read_does_not_charge_a_protected_upload_twice() {
    let dir = TestDirectory::new("lease-during-read");
    let store = FaultingStore::open(&dir.path.join("objects"));
    let (_endpoint, uploads) = crate::s3_object_store::loopback_pack_store();
    let _clock = Clock::set(unix_time_millis());
    let topic = TopicPartition::new(TelemetrySignal::Logs.topic_id(), LogicalPartitionId::new(0));
    let mut tier = TelemetryObjectTier::open(
        store.clone(),
        ShardId::new(0),
        topic,
        ObjectTierConfig {
            max_retired_objects: 10,
            ..tier_config(4)
        },
    )
    .expect("writer");
    let staged = owned_group(&dir.path, &uploads, 0);
    let checkpoint = staged.source.checkpoint;
    store
        .faults
        .reject_current_compare
        .store(true, Ordering::Relaxed);
    assert!(tier.publish_sealed_group(staged, None).is_err());
    // Reproduce the armed state left by a retried page with its first
    // immutable create still in flight. No CURRENT has been installed.
    let key = tier.pending_key();
    let pending = store.head(&key).expect("head").expect("pending");
    let mut tx = tier.read_transaction(&key, &pending, None).expect("marker");
    tx.owned_uploads = true;
    tx.owned_settled = false;
    tier.finish_uploads(&mut tx, owned_stage::Uploads::Ambiguous, true)
        .expect("protect page");
    store
        .compare_and_swap(
            &key,
            Some(&pending.version_token),
            &encode_json(&tx, "armed").expect("encode"),
        )
        .expect("armed");
    assert_eq!(tier.unsettled_stages, 1);
    assert!(unix_time_millis() < tx.reclaim_after_unix_millis);
    store
        .faults
        .advance_on_pending_get
        .store(tx.reclaim_after_unix_millis, Ordering::Relaxed);
    assert!(!tier.resolve_owned_selection(0, checkpoint).expect("fenced"));
    assert_eq!(unix_time_millis(), tx.reclaim_after_unix_millis);
    assert_eq!(tier.unsettled_stages, 1);
    assert!(!tier.unsettled_limit_reached());
    tier.publish_sealed_group(owned_group(&dir.path, &uploads, 0), None)
        .expect("remaining slot");
    assert_eq!(tier.durable_checkpoint(), Some(checkpoint));
}
