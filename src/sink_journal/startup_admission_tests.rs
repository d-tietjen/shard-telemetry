use std::num::NonZeroU32;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use shard_stream_core::{
    BatchId, LeaderEpoch, Placement, RecordId, Reservation, RingEpoch, VirtualLaneId,
};
use shard_stream_engine::DurableAppendDelivery;

use super::*;

const FILE_LIMIT: u64 = 1024 * 1024;
const PAYLOAD_BYTES: usize = 24 * 1024;
const RECOVERY_ALLOWANCE: usize = 16 * 1024;
const MAX_REPLAY_APPEND_BYTES: usize = 256;
const SHARD: ShardId = ShardId::new(2);

static SEQUENCE: AtomicU64 = AtomicU64::new(0);

struct JournalDirectory(PathBuf);

impl JournalDirectory {
    fn new() -> Self {
        let sequence = SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let directory = std::env::temp_dir().join(format!(
            "shard-telemetry-journal-replay-{}-{sequence}",
            std::process::id()
        ));
        fs::create_dir(&directory).expect("own journal directory");
        Self(directory)
    }

    fn path(&self) -> PathBuf {
        self.0.join(format!("shard-{}.journal", SHARD.get()))
    }
}

impl Drop for JournalDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn checkpoint(sequence: u64) -> DurableSinkCheckpoint {
    DurableSinkCheckpoint {
        topic_partition: TopicPartition::new(TopicId::new(21), LogicalPartitionId::new(3)),
        next_placement_sequence: PlacementSequence::new(sequence),
        next_offset: LogicalOffset::new(sequence),
    }
}

fn frame(journal: &mut Vec<u8>, sequence: u64, payload: &[u8]) {
    let mut body = Vec::new();
    for checkpoint in [checkpoint(sequence), checkpoint(sequence + 1)] {
        body.extend_from_slice(&checkpoint.topic_partition.topic_id.get().to_le_bytes());
        body.extend_from_slice(&checkpoint.topic_partition.partition_id.get().to_le_bytes());
        body.extend_from_slice(&checkpoint.next_placement_sequence.get().to_le_bytes());
        body.extend_from_slice(&checkpoint.next_offset.get().to_le_bytes());
    }
    body.extend_from_slice(&1_u32.to_le_bytes());
    body.extend_from_slice(&SHARD.get().to_le_bytes());
    body.extend_from_slice(&sequence.to_le_bytes());
    body.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    body.extend_from_slice(payload);
    journal.extend_from_slice(&(body.len() as u32).to_le_bytes());
    journal.extend_from_slice(&body);
    journal.extend_from_slice(blake3::hash(&body).as_bytes());
}

fn reopen(
    directory: &JournalDirectory,
    budget_bytes: usize,
    catalog_checkpoints: &HashMap<TopicPartition, DurableSinkCheckpoint>,
) -> TelemetryResult<(SinkJournal, Vec<RecoveredTransaction>)> {
    reopen_with_limit(directory, budget_bytes, catalog_checkpoints, budget_bytes)
}

fn reopen_with_limit(
    directory: &JournalDirectory,
    budget_bytes: usize,
    catalog_checkpoints: &HashMap<TopicPartition, DurableSinkCheckpoint>,
    max_pending_bytes: usize,
) -> TelemetryResult<(SinkJournal, Vec<RecoveredTransaction>)> {
    let budget = CatalogRecoveryBudget::new(budget_bytes, 0)?;
    SinkJournal::open_with_recovery_admission(
        &directory.0,
        SHARD,
        FILE_LIMIT,
        true,
        Some(JournalRecoveryAdmission {
            budget: &budget,
            catalog_checkpoints,
            max_append_bytes: MAX_REPLAY_APPEND_BYTES,
            max_pending_bytes,
            max_checkpoint_entries: 2,
        }),
    )
}

#[test]
fn covered_default_journal_history_streams_large_frames_and_only_replays_uncovered_bytes() {
    let directory = JournalDirectory::new();
    let mut journal = MAGIC.to_vec();
    for sequence in 0..16 {
        frame(&mut journal, sequence, &[3; PAYLOAD_BYTES]);
    }
    frame(&mut journal, 16, b"only the uncovered append");
    fs::write(directory.path(), &journal).expect("legacy journal fixture");
    let covered = checkpoint(16);
    let checkpoints = HashMap::from([(covered.topic_partition, covered)]);
    let (opened, replay) =
        reopen(&directory, RECOVERY_ALLOWANCE, &checkpoints).expect("bounded reopen");
    let [transaction] = replay.as_slice() else {
        panic!("expected one uncovered transaction");
    };
    assert_eq!(transaction.expected, checkpoint(16));
    assert_eq!(transaction.next, checkpoint(17));
    let [append] = transaction.appends.as_slice() else {
        panic!("expected one uncovered append");
    };
    assert_eq!(append.first_offset, LogicalOffset::new(16));
    assert_eq!(append.payload.as_ref(), b"only the uncovered append");
    assert_eq!(
        opened.state.lock().expect("recovered journal").checkpoints[&covered.topic_partition],
        checkpoint(17)
    );
    drop(opened);
    assert_eq!(
        fs::read(directory.path()).expect("unchanged journal"),
        journal
    );

    let last_payload_byte =
        MAGIC.len() + 4 + TRANSACTION_HEADER_BYTES + APPEND_HEADER_BYTES + PAYLOAD_BYTES - 1;
    journal[last_payload_byte] ^= 1;
    fs::write(directory.path(), &journal).expect("corrupt the final chunk of a covered frame");
    let error = reopen(&directory, RECOVERY_ALLOWANCE, &checkpoints)
        .expect_err("cover cannot bypass integrity validation");
    assert!(matches!(error, TelemetryError::CorruptSinkJournal(message)
        if message == "journal frame checksum is invalid"));
    assert_eq!(
        fs::read(directory.path()).expect("unchanged journal"),
        journal
    );
}

#[test]
fn bounded_replay_refuses_a_large_frame_or_append_without_truncating_it() {
    let directory = JournalDirectory::new();
    let mut journal = MAGIC.to_vec();
    frame(&mut journal, 0, &[5; PAYLOAD_BYTES]);
    fs::write(directory.path(), &journal).expect("legacy journal fixture");
    let frame_error = reopen(&directory, RECOVERY_ALLOWANCE, &HashMap::new())
        .expect_err("an uncovered frame must fit the recovery allowance");
    assert!(
        matches!(frame_error, TelemetryError::InvalidConfiguration(message)
        if message.contains("sink journal frame buffer"))
    );
    let append_error = reopen(&directory, 32 * 1024, &HashMap::new())
        .expect_err("an uncovered append must fit the individual limit");
    assert!(
        matches!(append_error, TelemetryError::InvalidConfiguration(message)
        if message.contains("exceeds replay limit"))
    );
    assert_eq!(
        fs::read(directory.path()).expect("unchanged journal"),
        journal
    );
}

#[test]
fn covered_replay_refuses_wrong_shard_even_with_a_valid_checksum() {
    let directory = JournalDirectory::new();
    let mut journal = MAGIC.to_vec();
    frame(&mut journal, 0, &[5; PAYLOAD_BYTES]);
    let body_start = MAGIC.len() + 4;
    let shard_start = body_start + TRANSACTION_HEADER_BYTES;
    let body_end = journal.len() - CHECKSUM_BYTES;
    journal[shard_start..shard_start + 4].copy_from_slice(&(SHARD.get() + 1).to_le_bytes());
    let checksum = blake3::hash(&journal[body_start..body_end]);
    journal[body_end..].copy_from_slice(checksum.as_bytes());
    fs::write(directory.path(), &journal).expect("write frame from another physical shard");
    let next = checkpoint(1);
    let checkpoints = HashMap::from([(next.topic_partition, next)]);
    let error = reopen(&directory, RECOVERY_ALLOWANCE, &checkpoints)
        .expect_err("covered append headers must still match the journal shard");
    assert!(matches!(error, TelemetryError::CorruptSinkJournal(message)
        if message == "journal frame belongs to another physical shard"));
    assert_eq!(
        fs::read(directory.path()).expect("unchanged journal"),
        journal
    );
}

#[test]
fn covered_replay_repairs_only_the_incomplete_final_frame() {
    let directory = JournalDirectory::new();
    let mut journal = MAGIC.to_vec();
    frame(&mut journal, 0, &[5; PAYLOAD_BYTES]);
    let last_complete_frame_end = journal.len();
    frame(&mut journal, 1, &[5; PAYLOAD_BYTES]);
    journal.pop();
    fs::write(directory.path(), &journal).expect("write journal with incomplete final checksum");
    let next = checkpoint(2);
    let checkpoints = HashMap::from([(next.topic_partition, next)]);
    let (opened, replay) = reopen(&directory, RECOVERY_ALLOWANCE, &checkpoints)
        .expect("repair incomplete final frame");
    assert!(replay.is_empty());
    assert_eq!(
        opened.state.lock().expect("recovered journal").checkpoints[&next.topic_partition],
        checkpoint(1)
    );
    assert_eq!(
        fs::read(directory.path()).expect("read repaired journal"),
        &journal[..last_complete_frame_end]
    );
}

fn append(
    mut expected: DurableSinkCheckpoint,
    partition: u32,
    payload: &'static [u8],
) -> (DurableSinkCheckpoint, DurableAppend, DurableSinkCheckpoint) {
    expected.topic_partition.partition_id = LogicalPartitionId::new(partition);
    let topic_partition = expected.topic_partition;
    let sequence = expected.next_placement_sequence.get();
    let offset = expected.next_offset.get();
    let reservation = Reservation {
        topic_id: topic_partition.topic_id,
        partition_id: topic_partition.partition_id,
        batch_id: BatchId::new(u128::from(sequence)),
        first_offset: LogicalOffset::new(offset),
        last_offset: LogicalOffset::new(offset),
        record_count: NonZeroU32::MIN,
        placement: Placement {
            virtual_lane_id: VirtualLaneId::new(0),
            ring_epoch: RingEpoch::new(1),
            leader_epoch: LeaderEpoch::new(0),
            sequence: PlacementSequence::new(sequence),
        },
    };
    let append = DurableAppend {
        event_id: RecordId::new(u128::from(sequence)),
        physical_shard_id: SHARD,
        reservation,
        producer_event_id: None,
        atomic_group: None,
        delivery: DurableAppendDelivery::Publish,
        payload: Bytes::from_static(payload),
        transient_context: None,
    };
    let next = DurableSinkCheckpoint {
        topic_partition,
        next_placement_sequence: PlacementSequence::new(sequence + 1),
        next_offset: LogicalOffset::new(offset + 1),
    };
    (expected, append, next)
}

#[test]
fn pending_allowance_survives_restart_until_exact_partition_coverage() {
    let directory = JournalDirectory::new();
    let payload = &[6_u8; MAX_REPLAY_APPEND_BYTES];
    let charge = SinkJournal::single_append_recovery_bytes(payload.len()).expect("frame charge");
    let limit = 2 * charge;
    let capacity = RECOVERY_ALLOWANCE;
    let no_catalog = HashMap::new();
    let (journal, _) =
        reopen_with_limit(&directory, capacity, &no_catalog, limit).expect("empty bounded journal");
    let (expected, first, next) = append(checkpoint(0), 3, payload);
    let (other_expected, other_first, other_next) = append(checkpoint(0), 4, payload);
    let (second_expected, second, second_next) = append(checkpoint(1), 3, payload);
    assert_eq!(
        journal
            .append(expected, &[first], next)
            .expect("first append"),
        LegacyJournalAppendOutcome::Appended
    );
    let mut first_frame = MAGIC.to_vec();
    frame(&mut first_frame, 0, payload);
    assert_eq!(
        fs::read(directory.path()).expect("stored frame"),
        first_frame,
        "the bounded streaming encoder preserves the legacy bytes",
    );
    assert_eq!(
        journal
            .append(
                other_expected,
                std::slice::from_ref(&other_first),
                other_next
            )
            .expect("another partition"),
        LegacyJournalAppendOutcome::Appended
    );
    drop(journal);
    let committed = fs::read(directory.path()).expect("existing bounded history");
    let error = reopen_with_limit(&directory, capacity, &no_catalog, charge)
        .expect_err("two individually valid frames cannot exceed one stripe's pending allowance");
    assert!(
        matches!(error, TelemetryError::InvalidConfiguration(message)
        if message.contains("pending replay exceeds"))
    );
    assert_eq!(
        fs::read(directory.path()).expect("intact history"),
        committed
    );

    let (journal, replay) =
        reopen_with_limit(&directory, capacity, &no_catalog, limit).expect("reopen at same cap");
    assert_eq!(replay.len(), 2);
    assert_eq!(
        journal
            .append(other_expected, &[other_first], other_next)
            .expect("idempotent retry at cap"),
        LegacyJournalAppendOutcome::Appended
    );
    for incomplete in [
        DurableSinkCheckpoint {
            next_offset: LogicalOffset::new(0),
            ..other_next
        },
        DurableSinkCheckpoint {
            next_placement_sequence: PlacementSequence::new(0),
            ..other_next
        },
    ] {
        journal
            .release_published(incomplete)
            .expect("partial catalog position");
        assert_eq!(
            journal
                .append(second_expected, std::slice::from_ref(&second), second_next)
                .expect("write should wait for complete catalog coverage"),
            LegacyJournalAppendOutcome::RequiresPublication {
                pending_bytes: limit,
                requested_bytes: charge,
                limit_bytes: limit,
            }
        );
        assert_eq!(
            fs::read(directory.path()).expect("intact history"),
            committed
        );
    }
    journal
        .release_published(other_next)
        .expect("confirmed complete catalog position");
    assert_eq!(
        journal
            .append(second_expected, &[second], second_next)
            .expect("capacity released by exact catalog position"),
        LegacyJournalAppendOutcome::Appended
    );
    drop(journal);
    let covered = HashMap::from([(other_next.topic_partition, other_next)]);
    let (_, replay) =
        reopen_with_limit(&directory, capacity, &covered, limit).expect("reopen after publication");
    assert_eq!(replay.len(), 2);
    assert_eq!(replay[0].next, next);
    assert_eq!(replay[1].next, second_next);
    assert!(
        replay
            .iter()
            .all(|transaction| transaction.appends[0].payload.as_ref() == payload)
    );
}

#[test]
fn frame_too_large_for_empty_pending_allowance_never_reaches_the_file() {
    let directory = JournalDirectory::new();
    let payload = &[6_u8; MAX_REPLAY_APPEND_BYTES];
    let limit = SinkJournal::single_append_recovery_bytes(payload.len()).expect("frame charge");
    let (journal, _) = reopen_with_limit(&directory, RECOVERY_ALLOWANCE, &HashMap::new(), limit)
        .expect("empty bounded journal");
    let (expected, first, _) = append(checkpoint(0), 3, payload);
    let (_, second, next) = append(checkpoint(1), 3, payload);
    let error = journal
        .append(expected, &[first, second], next)
        .expect_err("one transaction with two individually legal appends cannot fit");
    assert!(
        matches!(error, TelemetryError::InvalidConfiguration(message)
        if message.contains("pending recovery allowance"))
    );
    assert_eq!(
        fs::read(directory.path()).expect("only the journal header"),
        MAGIC
    );
}

#[test]
fn bounded_write_error_fences_further_appends_until_actual_recovery() {
    let directory = JournalDirectory::new();
    let (journal, _) =
        reopen(&directory, RECOVERY_ALLOWANCE, &HashMap::new()).expect("empty bounded journal");
    // Drive the real write error through a read-only file descriptor.
    journal.state.lock().expect("journal state").file =
        File::open(directory.path()).expect("read-only journal");
    let (expected, first, next) = append(checkpoint(0), 3, b"unchanged source payload");
    let error = journal
        .append(expected, std::slice::from_ref(&first), next)
        .expect_err("write must fail");
    assert!(matches!(error, TelemetryError::StorageIo(message)
        if message.contains("append transaction")));
    journal
        .release_published(next)
        .expect("terminal writer stays fenced");
    let error = journal
        .append(expected, std::slice::from_ref(&first), next)
        .expect_err("must recover after attempted mutation");
    assert!(matches!(error, TelemetryError::StorageIo(message)
        if message.contains("requires genuine recovery")));
    assert_eq!(
        fs::read(directory.path()).expect("only the journal header"),
        MAGIC
    );
    drop(journal);
    let (journal, replay) =
        reopen(&directory, RECOVERY_ALLOWANCE, &HashMap::new()).expect("fresh recovery");
    assert!(replay.is_empty());
    assert_eq!(
        journal
            .append(expected, &[first], next)
            .expect("source payload retried"),
        LegacyJournalAppendOutcome::Appended
    );
}
