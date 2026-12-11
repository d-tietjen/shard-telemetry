use std::collections::BTreeMap;

use super::*;

type FrameBoundary = (TopicPartition, PlacementSequence, LogicalOffset);

/// Replay bytes which the selected catalog cannot yet supply after restart.
/// Only the boundary and charge stay resident on the writer.
#[derive(Debug)]
pub(super) struct PendingJournal {
    bytes: usize,
    limit: usize,
    max_append_bytes: usize,
    max_checkpoints: usize,
    frames: BTreeMap<FrameBoundary, usize>,
}

impl PendingJournal {
    pub(super) fn new(admission: JournalRecoveryAdmission<'_>) -> Self {
        Self {
            bytes: 0,
            limit: admission.max_pending_bytes,
            max_append_bytes: admission.max_append_bytes,
            max_checkpoints: admission.max_checkpoint_entries,
            frames: BTreeMap::new(),
        }
    }

    pub(super) fn frame_recovery_bytes(length: usize, appends: usize) -> TelemetryResult<usize> {
        // Typed appends slice the frame. Include replay vector growth and the
        // ordered boundaries, with room for spare tree slots and branch nodes.
        let ordering = 8 * size_of::<(ShardId, RecoveredTransaction)>();
        let pending = 16 * (size_of::<FrameBoundary>() + 3 * size_of::<usize>());
        appends
            .checked_mul(size_of::<RecoveredAppend>())
            .and_then(|descriptors| descriptors.checked_add(length))
            .and_then(|bytes| bytes.checked_add(ordering + pending))
            .ok_or(TelemetryError::RecordTooLarge)
    }

    pub(super) fn check_checkpoint_count(&self, new: bool, count: usize) -> TelemetryResult<()> {
        if new && count >= self.max_checkpoints {
            return Err(TelemetryError::InvalidConfiguration(format!(
                "sink journal needs more than {} recovery checkpoints",
                self.max_checkpoints,
            )));
        }
        Ok(())
    }

    pub(super) fn check_appends(
        &self,
        appends: &[DurableAppend],
        shard_id: ShardId,
    ) -> TelemetryResult<()> {
        for append in appends {
            if append.physical_shard_id != shard_id {
                return Err(TelemetryError::WrongStripe {
                    expected: shard_id,
                    observed: append.physical_shard_id,
                });
            }
            check_replay_append_bytes(append.payload.len(), self.max_append_bytes)?;
        }
        Ok(())
    }

    pub(super) fn admit_live(
        &self,
        charge: usize,
    ) -> TelemetryResult<Option<LegacyJournalAppendOutcome>> {
        if charge > self.limit {
            return Err(TelemetryError::InvalidConfiguration(format!(
                "sink journal frame requires {charge} bytes of pending recovery allowance, limit {}",
                self.limit,
            )));
        }
        Ok((charge > self.limit - self.bytes).then_some(
            LegacyJournalAppendOutcome::RequiresPublication {
                pending_bytes: self.bytes,
                requested_bytes: charge,
                limit_bytes: self.limit,
            },
        ))
    }

    pub(super) fn track_recovered(
        &mut self,
        next: DurableSinkCheckpoint,
        charge: usize,
    ) -> TelemetryResult<()> {
        if charge > self.limit - self.bytes {
            return Err(TelemetryError::InvalidConfiguration(format!(
                "sink journal pending replay exceeds its stripe allowance of {} bytes",
                self.limit,
            )));
        }
        self.track(next, charge);
        Ok(())
    }

    pub(super) fn track(&mut self, next: DurableSinkCheckpoint, charge: usize) {
        self.bytes += charge;
        let key = (
            next.topic_partition,
            next.next_placement_sequence,
            next.next_offset,
        );
        *self.frames.entry(key).or_default() += charge;
    }

    pub(super) fn release(&mut self, covered: DurableSinkCheckpoint) {
        let lower = (
            covered.topic_partition,
            PlacementSequence::new(0),
            LogicalOffset::new(0),
        );
        let upper = (
            covered.topic_partition,
            covered.next_placement_sequence,
            LogicalOffset::new(u64::MAX),
        );
        while let Some((&key, &bytes)) = self
            .frames
            .range(lower..=upper)
            .find(|(boundary, _)| boundary.2 <= covered.next_offset)
        {
            self.frames.remove(&key);
            self.bytes -= bytes;
        }
    }
}

pub(super) fn check_replay_append_bytes(bytes: usize, max_bytes: usize) -> TelemetryResult<()> {
    if bytes > max_bytes {
        return Err(TelemetryError::InvalidConfiguration(format!(
            "sink journal append of {bytes} bytes exceeds replay limit of {max_bytes} bytes",
        )));
    }
    Ok(())
}
