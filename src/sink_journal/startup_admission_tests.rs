use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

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
    encode_checkpoint(&mut body, checkpoint(sequence));
    encode_checkpoint(&mut body, checkpoint(sequence + 1));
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
