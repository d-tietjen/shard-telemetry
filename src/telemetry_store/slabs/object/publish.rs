use super::pack::Boundary;
use super::*;
use crate::MetricStripe;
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
    stopped: bool,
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
        recovery: &mut Recovery,
    ) -> TelemetryResult<Self> {
        let mut partitions = Vec::with_capacity(SIGNALS.len());
        for signal in SIGNALS {
            let topic = partition(owner, signal);
            let (mut tier, _) = Tier::open_bounded(
                store.clone(),
                ShardId::new(owner as u32),
                topic,
                budget.tier,
                budget.catalog,
            )?;
            let previous = recovery.discover(&mut tier)?;
            if !previous.is_empty() {
                // An unusable accumulator index must fail before takeover.
                let mut stripe = MetricStripe::new(budget.work / 4)?;
                stripe.restore_accumulator_checkpoints(&previous)?;
            }
            partitions.push(Partition {
                tier,
                previous,
                deferred: None,
                stopped: false,
            });
        }
        Ok(Self {
            owner,
            budget,
            partitions,
        })
    }

    pub fn fence(&mut self, generation: u64) -> TelemetryResult<()> {
        for partition in &mut self.partitions {
            partition.tier.fence_object_writer(generation)?;
        }
        Ok(())
    }

    pub fn verify(&self) -> TelemetryResult<()> {
        for partition in &self.partitions {
            partition.tier.check_object_writer()?;
        }
        Ok(())
    }

    pub fn activate(&mut self) -> TelemetryResult<()> {
        self.partitions[0].tier.activate_object_writer()
    }

    pub fn run(mut self, rx: mpsc::Receiver<Command>, worker: &ThreadPool, slots: usize) {
        schedule::run(rx, slots, self.budget.seal, self.budget.age, |i, jobs| {
            self.publish(worker, i, jobs);
        });
    }

    fn publish(&mut self, worker: &ThreadPool, i: usize, jobs: &mut [Job]) {
        // Keep an exact retry out of the same pack as its predecessor. The
        // scheduler will present the remaining jobs again after this prefix
        // reaches a terminal selection or refusal.
        let mut latest = [None; SIGNALS.len()];
        let mut end = jobs.len();
        for (index, job) in jobs.iter().enumerate() {
            if job.remaining[i] == 0 {
                continue;
            }
            if let Some(claim) = job.claim {
                let slot = &mut latest[claim.source as usize];
                if *slot == Some(claim.key) {
                    end = index;
                    break;
                }
                *slot = Some(claim.key);
            }
        }
        let jobs = &mut jobs[..end];
        let state = &mut self.partitions[i];
        if state.stopped || state.resume().is_err() {
            for job in jobs.iter_mut() {
                if job.remaining[i] != 0 {
                    job.finish(
                        i,
                        if job.claim.is_some() {
                            Publication::Unknown
                        } else {
                            Publication::Refused(Refusal::PreviousUnresolved)
                        },
                    );
                }
            }
            return;
        }
        for job in jobs.iter_mut() {
            let Some(claim) = job.claim else { continue };
            if job.remaining[i] == 0 {
                continue;
            }
            match state.tier.replay_object(claim) {
                Ok(None) => {}
                Ok(Some(range))
                    if range.next.checked_sub(range.first) == Some(job.remaining[i]) =>
                {
                    job.finish(
                        i,
                        Publication::Selected {
                            group_sequence: range.sequence,
                            first_offset: range.first,
                        },
                    );
                }
                _ => {
                    state.stopped = true;
                    job.finish(i, Publication::Unknown);
                }
            }
        }
        if state.stopped {
            for job in jobs.iter_mut() {
                if job.remaining[i] != 0 {
                    job.finish(
                        i,
                        if job.claim.is_some() {
                            Publication::Unknown
                        } else {
                            Publication::Refused(Refusal::PreviousUnresolved)
                        },
                    );
                }
            }
            return;
        }
        let rows = jobs.iter().map(|job| job.remaining[i]).sum::<u64>();
        if rows == 0 {
            return;
        }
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
        let mut first = bounds.first;
        let lane = SIGNALS
            .iter()
            .position(|s| *s == signal)
            .expect("writer signal");
        let entries = jobs.iter().filter_map(|job| {
            let count = job.remaining[lane];
            if count == 0 {
                return None;
            }
            let range = SelectedRange {
                sequence: seq,
                first,
                next: first + count,
            };
            first += count;
            job.claim.map(|claim| (claim, range))
        });
        let published =
            self.tier
                .select_object_group(pack.group, pack.recovery.as_ref(), checkpoint, entries);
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
