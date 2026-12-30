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
    stopped: bool,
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
                // An unusable accumulator index must fail before any takeover.
                let mut stripe = MetricStripe::new(budget.work / 4)?;
                stripe.restore_accumulator_checkpoints(&previous)?;
            }
            partitions.push(Partition {
                tier,
                previous,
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

    pub fn run(mut self, rx: mpsc::Receiver<Command>, worker: &ThreadPool, slots: usize) {
        let mut pending = Vec::<Job>::with_capacity(slots);
        let mut charge = 0;
        let mut latest = [None; 3];
        loop {
            // A busy owner must honor the same age bound as a quiet owner.
            // Use the oldest admission, even when it waited behind a PUT.
            let next = if let Some(oldest) = pending.first() {
                let left = self.budget.age.saturating_sub(oldest.admitted.elapsed());
                if charge >= self.budget.seal || pending.len() >= slots || left.is_zero() {
                    Err(mpsc::RecvTimeoutError::Timeout)
                } else {
                    rx.recv_timeout(left)
                }
            } else {
                rx.recv().map_err(|_| mpsc::RecvTimeoutError::Disconnected)
            };
            match next {
                Ok(Command::Slot(job)) => {
                    if let Some(claim) = job.claim {
                        let source = claim.source as usize;
                        // A duplicate in the current wave must observe its
                        // predecessor's selection, never become another row.
                        if latest[source] == Some(claim.key) {
                            self.publish(worker, &mut pending);
                            pending.clear();
                            charge = 0;
                            latest = [None; 3];
                        }
                        latest[source] = Some(claim.key);
                    }
                    charge += job.slot.charge();
                    pending.push(job);
                }
                other => {
                    if !pending.is_empty() {
                        self.publish(worker, &mut pending);
                        pending.clear();
                        charge = 0;
                        latest = [None; 3];
                    }
                    match other {
                        Err(mpsc::RecvTimeoutError::Disconnected) => return,
                        Ok(Command::Flush(tx)) => {
                            let _ = tx.try_send(());
                        }
                        _ => {}
                    }
                }
            }
        }
    }

    fn publish(&mut self, worker: &ThreadPool, jobs: &mut [Job]) {
        for (i, state) in self.partitions.iter_mut().enumerate() {
            for job in jobs.iter_mut() {
                let Some(claim) = job.claim else { continue };
                if job.remaining[i] == 0 || state.stopped {
                    continue;
                }
                match state.tier.replay_object(claim) {
                    Ok(None) => {}
                    Ok(Some(range)) if range.next - range.first == job.remaining[i] => {
                        job.finish(
                            i,
                            ObjectDisposition::Selected {
                                group_sequence: range.sequence,
                                first_offset: range.first,
                                next_offset: range.next,
                            },
                        );
                    }
                    _ => {
                        state.stopped = true;
                        job.finish(
                            i,
                            ObjectDisposition::Refused("unproven replay or stale object writer"),
                        );
                    }
                }
            }
            let rows = jobs.iter().map(|job| job.remaining[i]).sum::<u64>();
            if rows == 0 {
                continue;
            }
            let topic = partition(self.owner, SIGNALS[i]);
            let mut outcome = state.submit(worker, jobs, SIGNALS[i], topic, rows, self.budget);
            if matches!(outcome, ObjectDisposition::Selected { .. }) {
                jobs[0].stats.pack();
            }
            for job in jobs.iter_mut() {
                if job.remaining[i] == 0 {
                    continue;
                }
                if let ObjectDisposition::Selected {
                    group_sequence,
                    first_offset,
                    ..
                } = outcome
                {
                    let next_offset = first_offset + job.remaining[i];
                    job.finish(
                        i,
                        ObjectDisposition::Selected {
                            group_sequence,
                            first_offset,
                            next_offset,
                        },
                    );
                    outcome = ObjectDisposition::Selected {
                        group_sequence,
                        first_offset: next_offset,
                        next_offset,
                    };
                } else {
                    job.finish(i, outcome);
                }
            }
        }
    }
}

impl Partition {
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
    ) -> ObjectDisposition {
        use ObjectDisposition::{Refused, Selected, Unknown};
        if self.stopped {
            return Refused("previous selection unresolved");
        }
        let Some(bounds) = self.boundary(topic, rows, budget) else {
            return Refused("offset space exhausted");
        };
        let Some(plan) = self.tier.object_store().plan_pack(false, || budget.pack) else {
            return Refused("owned payload transport unavailable");
        };
        let prev = &self.previous;
        let built = worker.install(|| bounds.build(jobs, signal, plan, prev));
        let pack = match built {
            Ok(pack) => pack,
            Err(TelemetryError::RecordTooLarge) => {
                return Refused("pack or index exceeds its allowance");
            }
            Err(_) => return Refused("invalid signal batch"),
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
                return Refused("publication failed before selection");
            }
            if !matches!(self.tier.resolve_owned_selection(seq, checkpoint), Ok(true)) {
                self.stopped = true;
                return Unknown;
            }
        }
        if self.tier.durable_checkpoint() != Some(checkpoint)
            || self
                .tier
                .root()
                .pages
                .last()
                .is_none_or(|p| p.last_group_sequence != seq)
        {
            self.stopped = true;
            return Unknown;
        }
        if let Some(SignalRecovery::Inline(bytes)) = pack.recovery {
            self.previous = bytes;
        }
        Selected {
            group_sequence: seq,
            first_offset: bounds.first,
            next_offset: checkpoint.next_offset,
        }
    }
}
