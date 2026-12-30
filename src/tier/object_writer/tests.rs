use super::*;

fn initial() -> Cursor {
    Cursor {
        version: VERSION,
        archive: "1".repeat(32),
        fence: None,
        owners: 1,
        generation: 1,
        position: None,
        entries: [None; SOURCES],
    }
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
