use super::*;

fn initial() -> Cursor {
    Cursor::initial("1".repeat(32), 1)
}

fn page(sequence: u64, first_offset: u64, last_offset: u64) -> CatalogPageRef {
    CatalogPageRef {
        page_sequence: sequence,
        page_key: format!("test/page-{sequence}"),
        page_bytes: 1,
        page_checksum: "0".repeat(64),
        first_group_sequence: sequence,
        last_group_sequence: sequence,
        last_checkpoint: TierCheckpoint {
            next_offset: last_offset + 1,
            next_placement_sequence: sequence + 1,
        },
        group_count: 1,
        first_offset,
        last_offset,
        min_timestamp_unix_nanos: 0,
        max_timestamp_unix_nanos: 0,
        min_signal_identity: None,
        max_signal_identity: None,
        correlation_filter: None,
    }
}

#[test]
fn selected_receipts_must_match_page_bounds_and_not_overlap() {
    let partition = TopicPartition::new(
        TelemetrySignal::Logs.topic_id(),
        shard_stream_core::LogicalPartitionId::new(0),
    );
    let mut root = CatalogRoot::empty(ShardId::new(0), partition);
    root.pages = vec![page(0, 0, 1), page(1, 2, 3)];
    root.generation = 2;
    root.next_block_id = 2;
    root.latest_checkpoint = Some(root.pages[1].last_checkpoint);
    let mut cursor = initial();
    cursor.position = root.latest_checkpoint;
    let receipt = |id: u128, sequence: u64, first: u64, next: u64| {
        Some(Entry {
            key: Key {
                id: id.to_be_bytes(),
                digest: [id as u8; 32],
            },
            selected: Some(Selected {
                sequence,
                first,
                next,
            }),
        })
    };

    // The global frontier covers this offset, but the recorded page does not.
    cursor.entries[0] = receipt(1, 0, 2, 3);
    assert!(cursor.validate(&root, 1).is_err());
    cursor.entries[0] = receipt(1, 1, 1, 2);
    assert!(cursor.validate(&root, 1).is_err());
    cursor.entries[0] = receipt(1, 1, 2, 3);
    cursor.entries[1] = receipt(2, 1, 3, 4);
    cursor
        .validate(&root, 1)
        .expect("disjoint coalesced receipts");

    cursor.entries[1] = receipt(2, 1, 2, 4);
    assert!(cursor.validate(&root, 1).is_err());
    cursor.entries[1] = receipt(2, 1, 2, 3);
    assert!(cursor.validate(&root, 1).is_err());
}

#[test]
fn selected_receipts_follow_group_order_within_a_page() {
    let partition = TopicPartition::new(
        TelemetrySignal::Logs.topic_id(),
        shard_stream_core::LogicalPartitionId::new(0),
    );
    let mut root = CatalogRoot::empty(ShardId::new(0), partition);
    let mut shared_page = page(0, 0, 3);
    shared_page.last_group_sequence = 1;
    shared_page.group_count = 2;
    shared_page.last_checkpoint.next_placement_sequence = 2;
    root.pages.push(shared_page);
    root.generation = 2;
    root.next_block_id = 2;
    root.latest_checkpoint = Some(root.pages[0].last_checkpoint);
    let mut cursor = initial();
    cursor.position = root.latest_checkpoint;
    let receipt = |id: u128, sequence: u64, first: u64, next: u64| {
        Some(Entry {
            key: Key {
                id: id.to_be_bytes(),
                digest: [id as u8; 32],
            },
            selected: Some(Selected {
                sequence,
                first,
                next,
            }),
        })
    };

    cursor.entries[0] = receipt(1, 0, 0, 1);
    cursor.entries[1] = receipt(2, 1, 1, 4);
    cursor.validate(&root, 1).expect("ordered groups");
    cursor.entries[1] = receipt(2, 1, 0, 1);
    assert!(cursor.validate(&root, 1).is_err());
    cursor.entries[1] = None;
    cursor.entries[0] = receipt(1, 0, 3, 4);
    assert!(cursor.validate(&root, 1).is_err());
    cursor.entries[0] = receipt(1, 0, 2, 3);
    cursor.entries[1] = receipt(2, 1, 1, 2);
    assert!(cursor.validate(&root, 1).is_err());
}

#[test]
fn ambiguous_frontiers_and_routing_changes_are_rejected() {
    let partition = TopicPartition::new(
        TelemetrySignal::Logs.topic_id(),
        shard_stream_core::LogicalPartitionId::new(0),
    );
    let root = CatalogRoot::empty(ShardId::new(0), partition);
    let mut cursor = initial();
    cursor.validate(&root, 1).expect("empty owner");
    assert!(cursor.validate(&root, 2).is_err());
    cursor.version += 1;
    assert!(cursor.validate(&root, 1).is_err());
    cursor = initial();
    cursor.position = Some(TierCheckpoint {
        next_offset: 1,
        next_placement_sequence: 1,
    });
    assert!(cursor.validate(&root, 1).is_err());
    cursor = initial();
    cursor.entries[0] = Some(Entry {
        key: Key {
            id: 1_u128.to_be_bytes(),
            digest: [4; 32],
        },
        selected: Some(Selected {
            sequence: 0,
            first: 0,
            next: 1,
        }),
    });
    assert!(cursor.validate(&root, 1).is_err());
}

#[test]
fn pending_identity_survives_without_owning_the_range() {
    let mut selected = initial();
    let mut intent = selected.clone();
    let key = Key {
        id: u128::MAX.to_be_bytes(),
        digest: [0x31; 32],
    };
    intent.entries[0] = Some(Entry {
        key,
        selected: Some(Selected {
            sequence: 0,
            first: 0,
            next: 1,
        }),
    });
    selected
        .bind_unselected(&intent)
        .expect("pending transaction");
    assert_eq!(
        selected.entries[0],
        Some(Entry {
            key,
            selected: None
        })
    );
    let mut history = History::default();
    history.observe(&selected).expect("history");
    let retry = Claim {
        source: Source::Batch,
        key,
    };
    history.admit(retry).expect("unchanged retry");
    let other = Claim {
        key: Key {
            digest: [0x32; 32],
            ..key
        },
        ..retry
    };
    assert!(history.admit(other).is_err());
    let earlier = Claim {
        key: Key {
            id: (u128::MAX - 1).to_be_bytes(),
            ..key
        },
        ..retry
    };
    assert!(history.admit(earlier).is_err());
}

#[test]
fn staged_array_allocations_are_charged_before_decode() {
    let mut body = serde_json::to_vec(&serde_json::json!({
        "object_writer": { "staged": [{ "owned_objects": vec![""; 1024] }] }
    }))
    .expect("control body");
    body.shrink_to_fit();
    let budget = CatalogRecoveryBudget::new(body.len() * 5, 0).expect("budget");
    assert!(budget.check_json(&body, "catalog CURRENT").is_err());
    assert!(
        catalog_startup_budget::encoded_json_scratch(&body).expect("charge")
            >= body.len() * 5 + 1024 * size_of::<String>()
    );
}

#[test]
fn lost_journal_ack_keeps_slot_and_keys_across_takeover() {
    let partition = TopicPartition::new(
        TelemetrySignal::Logs.topic_id(),
        shard_stream_core::LogicalPartitionId::new(0),
    );
    let namespace = catalog_namespace(ShardId::new(0), partition);
    let (mut selection, _) =
        CatalogSelection::empty_fence(ShardId::new(0), partition, "fence".into())
            .expect("selection");
    selection.pointer.generation = 1;
    let prior = initial();
    let id = "a".repeat(32);
    let mut candidate = prior.clone();
    candidate.reserve_journal(&prior, &id, 1).expect("slot");
    candidate.seal(&selection.pointer).expect("proof");
    let bytes = encode_json(&candidate, "object writer").expect("encode");
    let mut recovered: Cursor = decode_json(&bytes, "object writer").expect("decode");
    recovered
        .verify(&selection.pointer, &namespace)
        .expect("durable proof");
    assert_eq!(recovered.unsettled, vec![id.clone()]);
    assert!(
        candidate
            .reserve_journal(&recovered, &"b".repeat(32), 1)
            .is_err()
    );

    // The journal PUT lost its reply after the claim reserved the ID. Its
    // keys are still staged on CURRENT, and takeover must keep both records.
    let path = format!("{namespace}/transactions/{id}");
    let root_key = format!("{path}/roots/root");
    recovered.staged.push(CatalogTransaction {
        format_version: TIER_FORMAT_VERSION,
        transaction_id: id.clone(),
        target_generation: 2,
        target_root_key: root_key.clone(),
        reclaim_after_unix_millis: u64::MAX,
        owned_objects: vec![
            format!("{path}/groups/payload"),
            format!("{path}/groups/index"),
            format!("{path}/groups/manifest"),
            format!("{path}/pages/page"),
            root_key,
        ],
        owned_uploads: false,
        owned_settled: false,
        released: false,
    });
    recovered.seal(&selection.pointer).expect("claim proof");
    let claim_bytes = encode_json(&recovered, "object writer").expect("claim");
    let claimed: Cursor = decode_json(&claim_bytes, "object writer").expect("restart");
    claimed
        .verify(&selection.pointer, &namespace)
        .expect("durable claim");
    selection.object_writer = Some(Box::new(claimed));
    prior.rotate(&mut selection).expect("takeover");
    let rotated = selection.object_writer.as_deref().expect("cursor");
    rotated
        .verify(&selection.pointer, &namespace)
        .expect("rotated proof");
    assert_eq!(rotated.unsettled, vec![id.clone()]);
    assert_eq!(rotated.staged.len(), 1);
    let mut root = CatalogRoot::empty(ShardId::new(0), partition);
    selection.carry_staged(&mut root);
    assert_eq!(root.retired_objects.len(), 5);
    assert!(
        root.retired_objects
            .iter()
            .all(|object| { object.delete_after_unix_millis == UNCONFIRMED_RETIREMENT })
    );

    let mut settled = recovered;
    settled.settle_journal(&id).expect("settled attempt");
    settled.seal(&selection.pointer).expect("settled proof");
    assert!(settled.unsettled.is_empty());
}

#[test]
fn unsettled_journal_arrays_are_charged_before_decode() {
    let body = serde_json::to_vec(&serde_json::json!({
        "object_writer": { "unsettled": vec![""; 1024] }
    }))
    .expect("control body");
    let budget = CatalogRecoveryBudget::new(body.len() * 5, 0).expect("budget");
    assert!(budget.check_json(&body, "catalog CURRENT").is_err());
    assert!(
        catalog_startup_budget::encoded_json_scratch(&body).expect("charge")
            >= body.len() * 5 + 1024 * size_of::<String>()
    );
}
