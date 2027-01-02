use super::pack::Boundary;
use super::*;
use crate::tier::SignalRecovery;

pub(super) struct Publisher {
    owner: usize,
    budget: Budget,
    partitions: Vec<Partition>,
}

struct Partition {
    tier: Tier,
    previous: Vec<u8>,
    deferred: Option<Deferred>,
}

// Never retain the producer's rows, receipt, pack or index across seals.
struct Deferred {
    sequence: u64,
    checkpoint: TierCheckpoint,
    recovery: Option<SignalRecovery>,
}

impl Publisher {
    pub fn open(
        owner: usize,
        budget: Budget,
        store: &SharedTelemetryObjectStore,
    ) -> TelemetryResult<Self> {
        let mut partitions = Vec::with_capacity(SIGNALS.len());
        for signal in SIGNALS {
            let topic = partition(owner, signal);
            let (tier, _) = Tier::open_bounded(
                store.clone(),
                ShardId::new(owner as u32),
                topic,
                budget.tier,
                budget.catalog,
            )?;
            if tier.has_writer_marker()? {
                return Err(TelemetryError::InvalidConfig(
                    "object writer requires a fresh archive without catalog markers",
                ));
            }
            partitions.push(Partition {
                tier,
                previous: Vec::new(),
                deferred: None,
            });
        }
        Ok(Self {
            owner,
            budget,
            partitions,
        })
    }

    pub fn run(mut self, rx: mpsc::Receiver<Command>, worker: &ThreadPool, slots: usize) {
        schedule::run(rx, slots, self.budget.seal, self.budget.age, |i, jobs| {
            self.publish(worker, i, jobs);
        });
    }

    fn publish(&mut self, worker: &ThreadPool, i: usize, jobs: &mut [Job]) {
        let state = &mut self.partitions[i];
        let rows = jobs.iter().map(|job| job.remaining[i]).sum::<u64>();
        debug_assert_ne!(rows, 0);
        let topic = partition(self.owner, SIGNALS[i]);
        let mut outcome = state.submit(worker, jobs, SIGNALS[i], topic, rows, self.budget);
        if matches!(outcome, Publication::Selected { .. }) {
            jobs[0].stats.pack();
        }
        for job in jobs {
            let rows = job.remaining[i];
            job.finish(i, outcome);
            if let Publication::Selected { first_offset, .. } = &mut outcome {
                *first_offset += rows;
            }
        }
    }
}

impl Partition {
    fn selected(&self, sequence: u64, checkpoint: TierCheckpoint) -> bool {
        self.tier.durable_checkpoint() == Some(checkpoint)
            && self
                .tier
                .root()
                .pages
                .last()
                .is_some_and(|p| p.last_group_sequence == sequence)
    }

    fn resume(&mut self) -> TelemetryResult<()> {
        let Some(prior) = &self.deferred else {
            return Ok(());
        };
        let selected = self
            .tier
            .recheck_owned_selection(prior.sequence, prior.checkpoint)?;
        if selected && !self.selected(prior.sequence, prior.checkpoint) {
            return Err(TelemetryError::CorruptTier(
                "deferred selection changed its boundary".into(),
            ));
        }
        let prior = self.deferred.take().expect("one prior seal");
        if selected && let Some(SignalRecovery::Inline(bytes)) = prior.recovery {
            self.previous = bytes;
        }
        Ok(())
    }

    fn boundary(&self, topic: TopicPartition, rows: u64, budget: Budget) -> Option<Boundary> {
        let prior = self.tier.durable_checkpoint().unwrap_or(TierCheckpoint {
            next_offset: 0,
            next_placement_sequence: 0,
        });
        let sequence = match self.tier.root().pages.last() {
            Some(p) => p.last_group_sequence.checked_add(1)?,
            None => 0,
        };
        Some(Boundary {
            topic,
            budget,
            first: prior.next_offset,
            sequence,
            first_block: self.tier.root().next_block_id,
            checkpoint: TierCheckpoint {
                next_offset: prior.next_offset.checked_add(rows)?,
                next_placement_sequence: prior.next_placement_sequence.checked_add(1)?,
            },
        })
    }

    fn submit(
        &mut self,
        worker: &ThreadPool,
        jobs: &mut [Job],
        signal: TelemetrySignal,
        topic: TopicPartition,
        rows: u64,
        budget: Budget,
    ) -> Publication {
        use Publication::{Refused, Selected, Unknown};
        if self.resume().is_err() {
            return Refused(Refusal::PreviousUnresolved);
        }
        let Some(bounds) = self.boundary(topic, rows, budget) else {
            return Refused(Refusal::OffsetExhausted);
        };
        let Some(plan) = self.tier.object_store().plan_pack(false, || budget.pack) else {
            return Refused(Refusal::TransportUnavailable);
        };
        let prev = &self.previous;
        let built = worker.install(|| bounds.build(jobs, signal, plan, prev));
        let pack = match built {
            Ok(pack) => pack,
            Err(TelemetryError::RecordTooLarge) => {
                return Refused(Refusal::PackLimit);
            }
            Err(_) => return Refused(Refusal::InvalidBatch),
        };
        let seq = bounds.sequence;
        let checkpoint = bounds.checkpoint;
        let published = self
            .tier
            .publish_sealed_group(pack.group, pack.recovery.as_ref());
        if published.is_err() {
            // A failed artifact upload precedes selection. Only a conditional
            // update with an uncertain reply can require selection recovery.
            if self.tier.sealed_retry_checkpoint().is_none() {
                if self.tier.unsettled_limit_reached() {
                    return Refused(Refusal::UnsettledLimit);
                }
                return Refused(Refusal::PublicationFailed);
            }
            match self.tier.resolve_owned_selection(seq, checkpoint) {
                Ok(true) => {}
                Ok(false) => return Refused(Refusal::Fenced),
                Err(_) => {
                    self.deferred = Some(Deferred {
                        sequence: seq,
                        checkpoint,
                        recovery: pack.recovery,
                    });
                    return Unknown;
                }
            }
        }
        if !self.selected(seq, checkpoint) {
            self.deferred = Some(Deferred {
                sequence: seq,
                checkpoint,
                recovery: pack.recovery,
            });
            return Unknown;
        }
        if let Some(SignalRecovery::Inline(bytes)) = pack.recovery {
            self.previous = bytes;
        }
        Selected {
            group_sequence: seq,
            first_offset: bounds.first,
        }
    }
}
