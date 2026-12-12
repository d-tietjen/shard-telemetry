use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::mem::size_of;
use std::path::Path;
use std::sync::Mutex;

use bytes::Bytes;
use shard_stream_core::{
    LogicalOffset, LogicalPartitionId, PlacementSequence, ShardId, TopicId, TopicPartition,
};
use shard_stream_engine::{DurableAppend, DurableSinkCheckpoint};

use crate::tier::CatalogRecoveryBudget;
use crate::{TelemetryError, TelemetryResult};

mod pending;
use pending::PendingJournal;

#[cfg(test)]
mod startup_admission_tests;

#[cfg(unix)]
mod bounded;
#[cfg(unix)]
pub(crate) use bounded::{RetainedSinkJournalError, SinkJournalRecoveryLimits};
#[cfg(unix)]
mod anchored;
#[cfg(all(test, unix))]
pub(crate) use anchored::anchored_journal_cost;
#[cfg(all(test, any(target_os = "linux", target_os = "android")))]
pub(crate) use anchored::set_anchored_probe;
#[cfg(unix)]
pub use anchored::{AnchoredJournalLimits, AnchoredSinkJournal, RetainedAnchoredJournalError};
#[cfg(unix)]
mod replay;
#[cfg(unix)]
pub(crate) use replay::JournalReplayInput;
#[cfg(unix)]
mod transaction;
#[cfg(unix)]
pub(crate) use transaction::{
    JournalAppendKind, JournalAppendLimits, JournalAppendOutcome, JournalTransaction,
    RetainedJournalAppendError,
};

const MAGIC: &[u8; 8] = b"STELSNK1";
const APPLICATION_MAGIC: &[u8; 8] = b"STELAPP2";

/// Persisted producer domain. Application edges require a held global-map seal;
/// their sparse physical-lane rows supply no global completion on their own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum JournalFormat {
    Legacy,
    Application,
}
impl JournalFormat {
    fn magic(self) -> &'static [u8; 8] {
        match self {
            Self::Legacy => MAGIC,
            Self::Application => APPLICATION_MAGIC,
        }
    }
}
const CHECKSUM_BYTES: usize = 32;
const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
const BATCH_SYNC_BYTES: u64 = 1024 * 1024;
const CHECKPOINT_BYTES: usize = 16 + 4 + 8 + 8;
const TRANSACTION_HEADER_BYTES: usize = 2 * CHECKPOINT_BYTES + 4;
const APPEND_HEADER_BYTES: usize = 4 + 8 + 4;
const COVERED_FRAME_CHUNK_BYTES: usize = 8 * 1024;

#[derive(Debug)]
pub(crate) struct RecoveredAppend {
    pub(crate) topic_partition: TopicPartition,
    pub(crate) first_offset: LogicalOffset,
    pub(crate) payload: Bytes,
}

#[derive(Debug)]
pub(crate) struct RecoveredTransaction {
    pub(crate) expected: DurableSinkCheckpoint,
    pub(crate) next: DurableSinkCheckpoint,
    pub(crate) appends: Vec<RecoveredAppend>,
}

#[derive(Clone, Copy)]
pub(crate) struct JournalRecoveryAdmission<'a> {
    pub(crate) budget: &'a CatalogRecoveryBudget,
    pub(crate) catalog_checkpoints: &'a HashMap<TopicPartition, DurableSinkCheckpoint>,
    pub(crate) max_append_bytes: usize,
    pub(crate) max_pending_bytes: usize,
    pub(crate) max_checkpoint_entries: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LegacyJournalAppendOutcome {
    Appended,
    RequiresPublication {
        pending_bytes: usize,
        requested_bytes: usize,
        limit_bytes: usize,
    },
}

#[derive(Default)]
struct RecoveredJournal {
    checkpoints: HashMap<TopicPartition, DurableSinkCheckpoint>,
    transactions: Vec<RecoveredTransaction>,
    pending: Option<PendingJournal>,
}

#[derive(Debug)]
struct JournalState {
    file: File,
    bytes: u64,
    unsynced_bytes: u64,
    checkpoints: HashMap<TopicPartition, DurableSinkCheckpoint>,
    pending: Option<PendingJournal>,
    terminal_write_refused: bool,
}

/// Checksummed transaction journal for one physical sink stripe.
#[derive(Debug)]
pub(crate) struct SinkJournal {
    format: JournalFormat,
    shard_id: ShardId,
    max_bytes: u64,
    sync_each_append: bool,
    state: Mutex<JournalState>,
}

impl SinkJournal {
    pub(crate) const fn recovery_checkpoint_bytes(partition_count: usize) -> usize {
        // Leave room for checkpoint table growth while rehashing entries.
        partition_count.saturating_mul(
            4 * (size_of::<TopicPartition>() + size_of::<DurableSinkCheckpoint>() + 1),
        )
    }

    pub(crate) const fn recovery_scratch_bytes() -> usize {
        COVERED_FRAME_CHUNK_BYTES
            + size_of::<blake3::Hasher>()
            + TRANSACTION_HEADER_BYTES
            + APPEND_HEADER_BYTES
            + CHECKSUM_BYTES
    }

    pub(crate) fn single_append_recovery_bytes(payload_bytes: usize) -> TelemetryResult<usize> {
        let length = (TRANSACTION_HEADER_BYTES + APPEND_HEADER_BYTES)
            .checked_add(payload_bytes)
            .filter(|&length| length <= MAX_FRAME_BYTES)
            .ok_or(TelemetryError::RecordTooLarge)?;
        PendingJournal::frame_recovery_bytes(length, 1)
    }

    pub(crate) fn open(
        directory: &Path,
        shard_id: ShardId,
        max_bytes: u64,
        sync_each_append: bool,
    ) -> TelemetryResult<(Self, Vec<RecoveredTransaction>)> {
        Self::open_with_recovery_admission(directory, shard_id, max_bytes, sync_each_append, None)
    }

    pub(crate) fn open_with_recovery_admission(
        directory: &Path,
        shard_id: ShardId,
        max_bytes: u64,
        sync_each_append: bool,
        recovery: Option<JournalRecoveryAdmission<'_>>,
    ) -> TelemetryResult<(Self, Vec<RecoveredTransaction>)> {
        if max_bytes < MAGIC.len() as u64 {
            return Err(TelemetryError::InvalidConfig(
                "sink journal max bytes must fit its header",
            ));
        }
        if let Some(recovery) = recovery
            && (recovery.max_checkpoint_entries == 0
                || Self::single_append_recovery_bytes(recovery.max_append_bytes)?
                    > recovery.max_pending_bytes)
        {
            return Err(TelemetryError::InvalidConfig(
                "sink journal recovery allowance must fit the configured append and checkpoints",
            ));
        }
        fs::create_dir_all(directory).map_err(|error| journal_io("create directory", error))?;
        let path = directory.join(format!("shard-{}.journal", shard_id.get()));
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)
            .map_err(|error| journal_io("open", error))?;
        if file
            .metadata()
            .map_err(|error| journal_io("inspect", error))?
            .len()
            == 0
        {
            file.write_all(MAGIC)
                .and_then(|()| file.sync_data())
                .map_err(|error| journal_io("initialize", error))?;
        }
        let RecoveredJournal {
            checkpoints,
            transactions,
            pending,
        } = recover(&mut file, shard_id, max_bytes, recovery)?;
        let bytes = file
            .metadata()
            .map_err(|error| journal_io("inspect recovered", error))?
            .len();
        file.seek(SeekFrom::End(0))
            .map_err(|error| journal_io("seek append", error))?;
        Ok((
            Self {
                format: JournalFormat::Legacy,
                shard_id,
                max_bytes,
                sync_each_append,
                state: Mutex::new(JournalState {
                    file,
                    bytes,
                    unsynced_bytes: 0,
                    checkpoints,
                    pending,
                    terminal_write_refused: false,
                }),
            },
            transactions,
        ))
    }

    pub(crate) fn append(
        &self,
        expected: DurableSinkCheckpoint,
        appends: &[DurableAppend],
        next: DurableSinkCheckpoint,
    ) -> TelemetryResult<LegacyJournalAppendOutcome> {
        if self.format != JournalFormat::Legacy {
            return Err(TelemetryError::InvalidConfig(
                "application-edge journal requires the held global application transaction",
            ));
        }
        let length = transaction_body_length(expected, appends, next)?;
        let frame_bytes = 4_usize
            .checked_add(length as usize)
            .and_then(|value| value.checked_add(CHECKSUM_BYTES))
            .ok_or(TelemetryError::RecordTooLarge)?;
        let mut state = self
            .state
            .lock()
            .map_err(|_| TelemetryError::StorageIo("sink journal lock is poisoned".into()))?;
        if state.terminal_write_refused {
            return Err(TelemetryError::StorageIo(
                "sink journal requires genuine recovery after refused bounded write".into(),
            ));
        }
        let actual = state
            .checkpoints
            .get(&expected.topic_partition)
            .copied()
            .unwrap_or_else(|| DurableSinkCheckpoint::initial(expected.topic_partition));
        if checkpoint_covers(actual, next) {
            return Ok(LegacyJournalAppendOutcome::Appended);
        }
        if !checkpoint_allows_lane_gap(actual, expected) {
            return Err(TelemetryError::CorruptSinkJournal(
                "journal append does not continue its durable checkpoint chain".into(),
            ));
        }
        let next_bytes = state
            .bytes
            .checked_add(u64::try_from(frame_bytes).map_err(|_| TelemetryError::RecordTooLarge)?)
            .ok_or(TelemetryError::RecordTooLarge)?;
        if next_bytes > self.max_bytes {
            return Err(TelemetryError::SinkJournalFull {
                bytes: next_bytes,
                capacity: self.max_bytes,
            });
        }
        let new_checkpoint = !state.checkpoints.contains_key(&next.topic_partition);
        let checkpoint_count = state.checkpoints.len();
        if let Some(pending) = &mut state.pending {
            pending.check_checkpoint_count(new_checkpoint, checkpoint_count)?;
            pending.check_appends(appends, self.shard_id)?;
            let charge = PendingJournal::frame_recovery_bytes(length as usize, appends.len())?;
            if let Some(refusal) = pending.admit_live(charge)? {
                return Ok(refusal);
            }
            pending.track(next, charge);
            // A failed write or sync can leave bytes in the new frame. Keep
            // its charge and require recovery before this file is written again.
            state.terminal_write_refused = true;
            write_streamed_transaction(&mut state.file, expected, appends, next, length)
                .map_err(|error| journal_io("append transaction", error))?;
        } else {
            let payload = encode_transaction(expected, appends, next, length as usize);
            let checksum = blake3::hash(&payload);
            state
                .file
                .write_all(&length.to_le_bytes())
                .and_then(|()| state.file.write_all(&payload))
                .and_then(|()| state.file.write_all(checksum.as_bytes()))
                .map_err(|error| journal_io("append transaction", error))?;
        }
        state.unsynced_bytes = state.unsynced_bytes.saturating_add(frame_bytes as u64);
        if self.sync_each_append || state.unsynced_bytes >= BATCH_SYNC_BYTES {
            state
                .file
                .sync_data()
                .map_err(|error| journal_io("sync transaction batch", error))?;
            state.unsynced_bytes = 0;
        }
        state.bytes = next_bytes;
        state.checkpoints.insert(next.topic_partition, next);
        state.terminal_write_refused = false;
        Ok(LegacyJournalAppendOutcome::Appended)
    }

    /// Frees recovery allowance only when the caller has confirmed immutable
    /// catalog coverage of this partition and both checkpoint positions.
    pub(crate) fn release_published(&self, covered: DurableSinkCheckpoint) -> TelemetryResult<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| TelemetryError::StorageIo("sink journal lock is poisoned".into()))?;
        if !state.terminal_write_refused
            && let Some(pending) = &mut state.pending
        {
            pending.release(covered);
        }
        Ok(())
    }
}

fn recover(
    file: &mut File,
    shard_id: ShardId,
    max_bytes: u64,
    recovery: Option<JournalRecoveryAdmission<'_>>,
) -> TelemetryResult<RecoveredJournal> {
    let file_bytes = file
        .metadata()
        .map_err(|error| journal_io("inspect", error))?
        .len();
    if file_bytes > max_bytes {
        return Err(TelemetryError::SinkJournalFull {
            bytes: file_bytes,
            capacity: max_bytes,
        });
    }
    file.seek(SeekFrom::Start(0))
        .map_err(|error| journal_io("seek start", error))?;
    let mut magic = [0_u8; MAGIC.len()];
    file.read_exact(&mut magic)
        .map_err(|error| journal_io("read header", error))?;
    if &magic != MAGIC {
        return Err(TelemetryError::CorruptSinkJournal(
            "journal magic is invalid".into(),
        ));
    }

    let mut recovered = RecoveredJournal {
        pending: recovery.map(PendingJournal::new),
        ..RecoveredJournal::default()
    };
    let mut position = MAGIC.len() as u64;
    loop {
        let frame_start = position;
        let mut length_bytes = [0_u8; 4];
        match file.read_exact(&mut length_bytes) {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::UnexpectedEof => {
                file.set_len(frame_start)
                    .map_err(|error| journal_io("repair partial header", error))?;
                break;
            }
            Err(error) => return Err(journal_io("read frame header", error)),
        }
        let length = u32::from_le_bytes(length_bytes) as usize;
        if length == 0 || length > MAX_FRAME_BYTES {
            return Err(TelemetryError::CorruptSinkJournal(
                "journal frame length is invalid".into(),
            ));
        }
        let frame_end = frame_start
            .checked_add(4)
            .and_then(|value| value.checked_add(length as u64))
            .and_then(|value| value.checked_add(CHECKSUM_BYTES as u64))
            .ok_or(TelemetryError::RecordTooLarge)?;
        let mut transaction_header = [0; TRANSACTION_HEADER_BYTES];
        let prefix = if recovery.is_some() {
            if frame_end > file_bytes {
                file.set_len(frame_start)
                    .map_err(|error| journal_io("repair partial frame", error))?;
                break;
            }
            if length >= transaction_header.len() {
                file.read_exact(&mut transaction_header)
                    .map_err(|error| journal_io("read frame header", error))?;
                &transaction_header[..]
            } else {
                &[]
            }
        } else {
            &[]
        };
        let coverage = if let Some(recovery) = recovery
            && !prefix.is_empty()
        {
            // The prefix only selects the read path. Its checkpoint and all
            // remaining bytes still have to pass the full frame verification.
            let mut cursor = CHECKPOINT_BYTES;
            let next = decode_checkpoint(prefix, &mut cursor)?;
            recovery
                .catalog_checkpoints
                .get(&next.topic_partition)
                .filter(|&&checkpoint| checkpoint_covers(checkpoint, next))
                .map(|_| recovery)
        } else {
            None
        };
        let (expected, next, transaction) = if let Some(coverage) = coverage {
            let (expected, next) =
                verify_covered_transaction(file, prefix, length, shard_id, coverage.budget)?;
            (expected, next, None)
        } else {
            if let Some(recovery) = recovery
                && let Some(pending) = &mut recovered.pending
            {
                if prefix.is_empty() {
                    recovery.budget.check(length, "sink journal frame buffer")?;
                } else {
                    let (_, next, count) = decode_transaction_header(prefix, length)?;
                    let charge = PendingJournal::frame_recovery_bytes(length, count)?;
                    recovery.budget.check(
                        charge.saturating_add(prefix.len()),
                        "sink journal frame buffer",
                    )?;
                    pending.track_recovered(next, charge)?;
                    recovery
                        .budget
                        .retain(charge, "sink journal retained replay")?;
                }
            }
            let mut payload = vec![0_u8; length];
            payload[..prefix.len()].copy_from_slice(prefix);
            let mut checksum = [0_u8; CHECKSUM_BYTES];
            if let Err(error) = file
                .read_exact(&mut payload[prefix.len()..])
                .and_then(|()| file.read_exact(&mut checksum))
            {
                if error.kind() == ErrorKind::UnexpectedEof {
                    file.set_len(frame_start)
                        .map_err(|error| journal_io("repair partial frame", error))?;
                    break;
                }
                return Err(journal_io("read frame", error));
            }
            verify_checksum(blake3::hash(&payload), &checksum)?;
            let transaction = decode_transaction(Bytes::from(payload), shard_id, recovery)?;
            (transaction.expected, transaction.next, Some(transaction))
        };
        let previous = recovered
            .checkpoints
            .get(&expected.topic_partition)
            .copied();
        if let Some(actual) = previous
            && (actual.next_placement_sequence > expected.next_placement_sequence
                || actual.next_offset > expected.next_offset)
        {
            return Err(TelemetryError::CorruptSinkJournal(
                "journal checkpoint sequence or offset regressed".into(),
            ));
        }
        if let Some(pending) = &recovered.pending {
            pending.check_checkpoint_count(previous.is_none(), recovered.checkpoints.len())?;
        }
        if previous.is_none()
            && let Some(recovery) = recovery
        {
            recovery.budget.retain(
                SinkJournal::recovery_checkpoint_bytes(1),
                "sink journal checkpoints",
            )?;
        }
        recovered.checkpoints.insert(next.topic_partition, next);
        if let Some(transaction) = transaction {
            recovered.transactions.push(transaction);
        }
        position = frame_end;
    }
    file.seek(SeekFrom::End(0))
        .map_err(|error| journal_io("seek recovered end", error))?;
    Ok(recovered)
}

pub(crate) fn checkpoint_allows_lane_gap(
    actual: DurableSinkCheckpoint,
    expected: DurableSinkCheckpoint,
) -> bool {
    actual.topic_partition == expected.topic_partition
        && actual.next_placement_sequence == expected.next_placement_sequence
        && actual.next_offset <= expected.next_offset
}

fn checkpoint_covers(checkpoint: DurableSinkCheckpoint, candidate: DurableSinkCheckpoint) -> bool {
    checkpoint.topic_partition == candidate.topic_partition
        && checkpoint.next_placement_sequence >= candidate.next_placement_sequence
        && checkpoint.next_offset >= candidate.next_offset
}

fn transaction_body_length(
    expected: DurableSinkCheckpoint,
    appends: &[DurableAppend],
    next: DurableSinkCheckpoint,
) -> TelemetryResult<u32> {
    if expected.topic_partition != next.topic_partition {
        return Err(TelemetryError::CorruptSinkJournal(
            "transaction checkpoints refer to different partitions".into(),
        ));
    }
    let mut length = TRANSACTION_HEADER_BYTES;
    for append in appends {
        if append.topic_partition() != expected.topic_partition {
            return Err(TelemetryError::CorruptSinkJournal(
                "transaction append belongs to another partition".into(),
            ));
        }
        length = length
            .checked_add(APPEND_HEADER_BYTES)
            .and_then(|length| length.checked_add(append.payload.len()))
            .filter(|&length| length <= MAX_FRAME_BYTES)
            .ok_or(TelemetryError::RecordTooLarge)?;
    }
    u32::try_from(length).map_err(|_| TelemetryError::RecordTooLarge)
}

fn encode_transaction(
    expected: DurableSinkCheckpoint,
    appends: &[DurableAppend],
    next: DurableSinkCheckpoint,
    length: usize,
) -> Vec<u8> {
    let mut encoded = Vec::with_capacity(length);
    encoded.extend_from_slice(&encode_transaction_header(expected, next, appends.len()));
    for append in appends {
        encoded.extend_from_slice(&encode_append_header(append));
        encoded.extend_from_slice(&append.payload);
    }
    encoded
}

fn write_streamed_transaction(
    file: &mut File,
    expected: DurableSinkCheckpoint,
    appends: &[DurableAppend],
    next: DurableSinkCheckpoint,
    length: u32,
) -> std::io::Result<()> {
    let mut prefix = [0; 4 + TRANSACTION_HEADER_BYTES];
    prefix[..4].copy_from_slice(&length.to_le_bytes());
    prefix[4..].copy_from_slice(&encode_transaction_header(expected, next, appends.len()));
    file.write_all(&prefix)?;
    let mut hash = blake3::Hasher::new();
    hash.update(&prefix[4..]);
    for append in appends {
        let header = encode_append_header(append);
        file.write_all(&header)?;
        file.write_all(&append.payload)?;
        hash.update(&header);
        hash.update(&append.payload);
    }
    file.write_all(hash.finalize().as_bytes())
}

fn encode_transaction_header(
    expected: DurableSinkCheckpoint,
    next: DurableSinkCheckpoint,
    count: usize,
) -> [u8; TRANSACTION_HEADER_BYTES] {
    let mut header = [0; TRANSACTION_HEADER_BYTES];
    encode_checkpoint(&mut header[..CHECKPOINT_BYTES], expected);
    encode_checkpoint(&mut header[CHECKPOINT_BYTES..2 * CHECKPOINT_BYTES], next);
    header[2 * CHECKPOINT_BYTES..].copy_from_slice(&(count as u32).to_le_bytes());
    header
}

fn encode_checkpoint(encoded: &mut [u8], checkpoint: DurableSinkCheckpoint) {
    encoded[..16].copy_from_slice(&checkpoint.topic_partition.topic_id.get().to_le_bytes());
    encoded[16..20].copy_from_slice(&checkpoint.topic_partition.partition_id.get().to_le_bytes());
    encoded[20..28].copy_from_slice(&checkpoint.next_placement_sequence.get().to_le_bytes());
    encoded[28..].copy_from_slice(&checkpoint.next_offset.get().to_le_bytes());
}

fn encode_append_header(append: &DurableAppend) -> [u8; APPEND_HEADER_BYTES] {
    let mut header = [0; APPEND_HEADER_BYTES];
    header[..4].copy_from_slice(&append.physical_shard_id.get().to_le_bytes());
    header[4..12].copy_from_slice(&append.reservation.first_offset.get().to_le_bytes());
    header[12..].copy_from_slice(&(append.payload.len() as u32).to_le_bytes());
    header
}

fn decode_transaction(
    bytes: Bytes,
    shard_id: ShardId,
    recovery: Option<JournalRecoveryAdmission<'_>>,
) -> TelemetryResult<RecoveredTransaction> {
    let (expected, next, count) = decode_transaction_header(&bytes, bytes.len())?;
    let mut cursor = TRANSACTION_HEADER_BYTES;
    let mut appends = Vec::with_capacity(count);
    for _ in 0..count {
        let (first_offset, payload_bytes) = decode_append_header(&bytes, &mut cursor, shard_id)?;
        let end = cursor
            .checked_add(payload_bytes)
            .ok_or(TelemetryError::RecordTooLarge)?;
        if end > bytes.len() {
            return Err(TelemetryError::CorruptSinkJournal(
                "append payload is truncated".into(),
            ));
        }
        let payload = match recovery {
            Some(recovery) => {
                pending::check_replay_append_bytes(payload_bytes, recovery.max_append_bytes)?;
                bytes.slice(cursor..end)
            }
            None => Bytes::copy_from_slice(&bytes[cursor..end]),
        };
        appends.push(RecoveredAppend {
            topic_partition: expected.topic_partition,
            first_offset,
            payload,
        });
        cursor = end;
    }
    if cursor != bytes.len() {
        return Err(TelemetryError::CorruptSinkJournal(
            "journal frame has trailing bytes".into(),
        ));
    }
    Ok(RecoveredTransaction {
        expected,
        next,
        appends,
    })
}

fn verify_covered_transaction(
    file: &mut File,
    prefix: &[u8],
    length: usize,
    shard_id: ShardId,
    budget: &CatalogRecoveryBudget,
) -> TelemetryResult<(DurableSinkCheckpoint, DurableSinkCheckpoint)> {
    budget.check(
        SinkJournal::recovery_scratch_bytes(),
        "sink journal covered frame scratch",
    )?;
    let (expected, next, count) = decode_transaction_header(prefix, length)?;
    let mut remaining = length - prefix.len();
    let mut hash = blake3::Hasher::new();
    hash.update(prefix);
    let mut chunk = [0; COVERED_FRAME_CHUNK_BYTES];
    for _ in 0..count {
        if remaining < APPEND_HEADER_BYTES {
            return Err(TelemetryError::CorruptSinkJournal(
                "journal frame is truncated".into(),
            ));
        }
        let mut append_header = [0; APPEND_HEADER_BYTES];
        file.read_exact(&mut append_header)
            .map_err(|error| journal_io("read covered append header", error))?;
        hash.update(&append_header);
        let mut cursor = 0;
        let (_, payload_bytes) = decode_append_header(&append_header, &mut cursor, shard_id)?;
        remaining -= APPEND_HEADER_BYTES;
        if payload_bytes > remaining {
            return Err(TelemetryError::CorruptSinkJournal(
                "append payload is truncated".into(),
            ));
        }
        remaining -= payload_bytes;
        let mut unread = payload_bytes;
        while unread != 0 {
            let read_bytes = unread.min(chunk.len());
            file.read_exact(&mut chunk[..read_bytes])
                .map_err(|error| journal_io("read covered append payload", error))?;
            hash.update(&chunk[..read_bytes]);
            unread -= read_bytes;
        }
    }
    if remaining != 0 {
        return Err(TelemetryError::CorruptSinkJournal(
            "journal frame has trailing bytes".into(),
        ));
    }
    let mut checksum = [0; CHECKSUM_BYTES];
    file.read_exact(&mut checksum)
        .map_err(|error| journal_io("read covered frame checksum", error))?;
    verify_checksum(hash.finalize(), &checksum)?;
    Ok((expected, next))
}

fn verify_checksum(hash: blake3::Hash, checksum: &[u8; CHECKSUM_BYTES]) -> TelemetryResult<()> {
    if hash.as_bytes() != checksum {
        return Err(TelemetryError::CorruptSinkJournal(
            "journal frame checksum is invalid".into(),
        ));
    }
    Ok(())
}

fn decode_transaction_header(
    bytes: &[u8],
    length: usize,
) -> TelemetryResult<(DurableSinkCheckpoint, DurableSinkCheckpoint, usize)> {
    let mut cursor = 0;
    let expected = decode_checkpoint(bytes, &mut cursor)?;
    let next = decode_checkpoint(bytes, &mut cursor)?;
    if expected.topic_partition != next.topic_partition {
        return Err(TelemetryError::CorruptSinkJournal(
            "transaction checkpoints refer to different partitions".into(),
        ));
    }
    let count = read_u32(bytes, &mut cursor)? as usize;
    if count > (length - cursor) / APPEND_HEADER_BYTES {
        return Err(TelemetryError::CorruptSinkJournal(
            "journal append headers are truncated".into(),
        ));
    }
    Ok((expected, next, count))
}

fn decode_append_header(
    bytes: &[u8],
    cursor: &mut usize,
    shard_id: ShardId,
) -> TelemetryResult<(LogicalOffset, usize)> {
    let observed_shard = ShardId::new(read_u32(bytes, cursor)?);
    if observed_shard != shard_id {
        return Err(TelemetryError::CorruptSinkJournal(
            "journal frame belongs to another physical shard".into(),
        ));
    }
    let first_offset = LogicalOffset::new(read_u64(bytes, cursor)?);
    let payload_bytes = read_u32(bytes, cursor)? as usize;
    Ok((first_offset, payload_bytes))
}

fn decode_checkpoint(bytes: &[u8], cursor: &mut usize) -> TelemetryResult<DurableSinkCheckpoint> {
    let partition = TopicPartition::new(
        TopicId::new(read_u128(bytes, cursor)?),
        LogicalPartitionId::new(read_u32(bytes, cursor)?),
    );
    Ok(DurableSinkCheckpoint {
        topic_partition: partition,
        next_placement_sequence: PlacementSequence::new(read_u64(bytes, cursor)?),
        next_offset: LogicalOffset::new(read_u64(bytes, cursor)?),
    })
}

fn read_u32(bytes: &[u8], cursor: &mut usize) -> TelemetryResult<u32> {
    Ok(u32::from_le_bytes(read_array(bytes, cursor)?))
}

fn read_u64(bytes: &[u8], cursor: &mut usize) -> TelemetryResult<u64> {
    Ok(u64::from_le_bytes(read_array(bytes, cursor)?))
}

fn read_u128(bytes: &[u8], cursor: &mut usize) -> TelemetryResult<u128> {
    Ok(u128::from_le_bytes(read_array(bytes, cursor)?))
}

fn read_array<const N: usize>(bytes: &[u8], cursor: &mut usize) -> TelemetryResult<[u8; N]> {
    let end = cursor
        .checked_add(N)
        .ok_or(TelemetryError::RecordTooLarge)?;
    let value = bytes
        .get(*cursor..end)
        .ok_or_else(|| TelemetryError::CorruptSinkJournal("journal frame is truncated".into()))?
        .try_into()
        .expect("slice length is exact");
    *cursor = end;
    Ok(value)
}

fn journal_io(operation: &str, error: std::io::Error) -> TelemetryError {
    TelemetryError::StorageIo(format!("{operation} sink journal: {error}"))
}
