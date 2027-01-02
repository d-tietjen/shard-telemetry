//! Owner-local scheduling. The existing slot pool bounds both the channel
//! and this single vector. Each operation publishes exactly one partition.
use super::*;

// Allow one mixed priority job to publish all its signals before a
// ready best-effort partition gets a turn. Failed seals spend a turn too.
const PRIORITY_BURST: usize = SIGNALS.len();

pub(super) fn run(
    rx: mpsc::Receiver<Command>,
    slots: usize,
    seal: usize,
    age: Duration,
    mut publish: impl FnMut(usize, &mut [Job]),
) {
    let mut jobs = Vec::with_capacity(slots);
    let mut ready = 0;
    let mut priority = 0;
    let mut barrier = None;
    let mut closed = false;
    let mut wait = None;

    loop {
        // Poll through the first barrier before picking the next seal,
        // including after a stalled PUT. No command after a marker enters
        // the scheduler until all its predecessors have returned their slots.
        if !closed && barrier.is_none() && jobs.len() < slots {
            let next = match wait {
                None => rx.recv().map_err(|_| mpsc::RecvTimeoutError::Disconnected),
                Some(Duration::ZERO) => rx.try_recv().map_err(|e| match e {
                    mpsc::TryRecvError::Empty => mpsc::RecvTimeoutError::Timeout,
                    mpsc::TryRecvError::Disconnected => mpsc::RecvTimeoutError::Disconnected,
                }),
                Some(left) => rx.recv_timeout(left),
            };
            match next {
                Ok(Command::Slot(job)) => {
                    jobs.push(job);
                    wait = Some(Duration::ZERO);
                    continue;
                }
                Ok(Command::Flush(tx)) => barrier = Some(tx),
                Err(mpsc::RecvTimeoutError::Disconnected) => closed = true,
                Err(mpsc::RecvTimeoutError::Timeout) => {}
            }
        }

        // Count the just-finished upload before recycling it. Held producer
        // fills and a short seal deadline alone never cause export drops.
        let saturated = jobs.len() == slots;
        recycle(&mut jobs, &mut ready);
        if jobs.is_empty() {
            if let Some(tx) = barrier.take() {
                let _ = tx.try_send(());
            }
            if closed {
                return;
            }
            priority = 0;
            wait = None;
            continue;
        }

        let oldest = jobs.iter().map(|job| job.admitted).min().expect("pending");
        let left = age.saturating_sub(oldest.elapsed());
        if saturated
            || closed
            || barrier.is_some()
            || left.is_zero()
            || jobs.iter().map(|job| job.slot.charge()).sum::<usize>() >= seal
        {
            // Preserve the trigger across all partitions of these jobs.
            // Later arrivals can compete without inheriting an old deadline.
            ready = jobs.len();
        } else if ready == 0 {
            wait = Some(left);
            continue;
        }

        let competing = jobs.iter().any(|job| job.best_effort);
        let signal = choose(&mut jobs, saturated, priority == PRIORITY_BURST);
        // Return any fully preempted slots before the next blocking operation.
        recycle(&mut jobs, &mut ready);
        let start = jobs
            .iter()
            .position(|job| job.remaining[signal] != 0)
            .expect("chosen partition");
        let best_effort = jobs[start].best_effort;
        if best_effort || !competing {
            priority = 0;
        } else {
            priority = (priority + 1).min(PRIORITY_BURST);
        }

        // A contiguous, single-class prefix prevents stale rows in a
        // partially completed job from entering another pack. Cross the
        // seal threshold by at most one slot, as charged by the planner.
        let mut charge = 0;
        let mut end = start;
        while end < jobs.len() && jobs[end].best_effort == best_effort && charge < seal {
            charge += jobs[end].slot.charge();
            end += 1;
        }
        publish(signal, &mut jobs[start..end]);
        wait = Some(Duration::ZERO);
    }
}

// Retain preserves channel order. Only the terminal jobs in the previously
// triggered prefix reduce its length.
fn recycle(jobs: &mut Vec<Job>, ready: &mut usize) {
    let pending = |job: &Job| job.remaining != [0; SIGNALS.len()];
    *ready = jobs[..*ready].iter().filter(|job| pending(job)).count();
    jobs.retain(pending);
}

fn choose(jobs: &mut [Job], saturated: bool, best_effort_turn: bool) -> usize {
    // Offsets must follow submission order, especially for corrections to
    // a gauge or span. Never publish an older value behind a newer value.
    if saturated
        && !best_effort_turn
        && let Some(first) = jobs.iter().position(|job| !job.best_effort)
    {
        let signal = jobs[first]
            .remaining
            .iter()
            .position(|&rows| rows != 0)
            .expect("priority job");
        for job in &mut jobs[..first] {
            if job.remaining[signal] != 0 {
                job.preempt(signal);
            }
        }
        return signal;
    }

    // Only the first outstanding submission on each partition is eligible.
    // Break ties within a class by the original channel order.
    (0..SIGNALS.len())
        .filter_map(|i| {
            let start = jobs.iter().position(|job| job.remaining[i] != 0)?;
            Some((jobs[start].best_effort != best_effort_turn, start, i))
        })
        .min()
        .expect("at least one pending partition")
        .2
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn priority_yields_and_never_passes_a_flush_marker() {
        let slots = PRIORITY_BURST + 3;
        let (tx, rx) = mpsc::sync_channel(slots + 1);
        let (done, barrier) = mpsc::sync_channel(1);
        let stats = Arc::new(Stats::default());
        let pool = Arc::new(Submissions::Shared(
            ThreadPoolBuilder::new()
                .num_threads(1)
                .build()
                .expect("pool"),
        ));
        let queue = |signal: usize, best_effort| {
            let mut slot = Slab::default();
            slot.begin(MIN_WRITER_SLOT_BYTES);
            let mut remaining = [0; SIGNALS.len()];
            remaining[signal] = 1;
            stats.admit(1);
            // Dropped receipts must not affect the scheduler.
            let (results, _) = mpsc::sync_channel(1);
            let job = Job {
                claim: None,
                admitted: Instant::now(),
                best_effort,
                tenant: "test".into(),
                owner: 0,
                pool: Arc::clone(&pool),
                slot,
                remaining,
                results,
                stats: Arc::clone(&stats),
            };
            assert!(tx.try_send(Command::Slot(job)).is_ok());
        };
        queue(1, true);
        for _ in 0..=PRIORITY_BURST {
            queue(0, false);
        }
        assert!(tx.try_send(Command::Flush(done.clone())).is_ok());
        queue(2, false);
        drop(tx);

        let mut priority = 0;
        let mut yielded = false;
        let mut after = false;
        let measured = allocation_counter::measure(|| {
            run(rx, slots, 1, Duration::from_secs(60), |i, jobs| {
                assert_eq!(jobs.len(), 1);
                if i == 2 {
                    assert!(yielded && priority > PRIORITY_BURST);
                    assert_eq!(barrier.try_recv(), Ok(()));
                    after = true;
                } else {
                    assert_eq!(barrier.try_recv(), Err(mpsc::TryRecvError::Empty));
                    if i == 1 {
                        assert!(priority > 0 && priority <= PRIORITY_BURST);
                        yielded = true;
                    } else {
                        priority += 1;
                    }
                }
                jobs[0].finish(i, Publication::Refused(Refusal::PublicationFailed));
            });
        });
        // Keep test channel disconnection outside the measured scheduler allocation.
        drop(done);
        // One bounded pending vector, even when every seal fails.
        assert_eq!(measured.bytes_total, (slots * size_of::<Job>()) as u64);
        assert!(after);
        let totals = stats.snapshot();
        assert_eq!(totals.refused, slots as u64);
        assert_eq!(
            (totals.best_effort_preempted, totals.pending, totals.unknown),
            (0, 0, 0)
        );
    }
}
