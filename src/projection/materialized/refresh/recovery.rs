//! CURRENT carries the exact selected attempt, including an incomplete
//! APPEND prefix. A small outcome on the existing per-view error key records
//! timing known only after selection. Stale outcomes cannot override data.

use super::*;

pub(in crate::projection::materialized) const POSITION_WIDTH: usize = 8;

#[derive(Clone, Copy, Debug)]
pub(super) struct Position {
    pub generation: u64,
    pub start: u64,
    pub serial: u64,
    pub anchor: u64,
    pub partial: bool,
}

impl Position {
    pub(super) fn from(progress: &Progress) -> Result<Self, LokiApiError> {
        // Only an interrupted retry or manual APPEND needs a suffix.
        // A regular first attempt and every finished attempt keep the
        // original five-word selection.
        let fields = match progress.next.as_slice() {
            [_, _, _, _, 1, _, slot, due] if (*slot == 0) == (*due == 0) => &progress.next[..5],
            next => next,
        };
        let position = match *fields {
            // Original replacement format and CREATE before the first run.
            [generation, start] => Self {
                generation,
                start,
                serial: generation,
                anchor: start
                    .checked_mul(1000)
                    .ok_or_else(|| api_error(corrupt()))?,
                partial: false,
            },
            [generation, start, serial, anchor, partial]
                if serial != 0 && partial <= 1 && anchor / 1000 >= start =>
            {
                Self {
                    generation,
                    start,
                    serial,
                    anchor,
                    partial: partial != 0,
                }
            }
            _ => return Err(api_error(corrupt())),
        };
        if position.generation != progress.target.generation {
            return Err(api_error(corrupt()));
        }
        Ok(position)
    }

    pub(super) fn encode(self, attempt: Attempt) -> Vec<u64> {
        if self.partial && (attempt.failures != 0 || attempt.manual_slot.is_some()) {
            // Save the failure count as it will stand if this prefix is
            // interrupted and the separate completion record never lands.
            return vec![
                self.generation,
                self.start,
                self.serial,
                self.anchor,
                1,
                attempt.failed_count(),
                attempt.manual_slot.unwrap_or(0),
                attempt.manual_slot.map_or(0, |_| attempt.manual_due),
            ];
        }
        vec![
            self.generation,
            self.start,
            self.serial,
            self.anchor,
            u64::from(self.partial),
        ]
    }
}

impl Attempt {
    fn failed_count(self) -> u64 {
        self.failures
            .saturating_add(u64::from(self.manual_slot.is_none()))
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub(in crate::projection::materialized) struct Upcoming {
    pub slot: u64,
    pub due: u64,
    pub failures: u64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Outcome {
    pub(super) generation: u64,
    pub(super) serial: u64,
    pub(super) anchor: u64,
    pub(super) completed: u64,
    pub(super) failures: u64,
    // An out-of-schedule failure does not consume a regular attempt.
    manual_slot: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    manual_due: Option<u64>,
    // Keep the period origin as well as the old deadline. A subsequent
    // MODIFY REFRESH must apply its new interval after a failed manual run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    manual_origin: Option<u64>,
    pub(super) error: Option<String>,
}

impl Outcome {
    pub(super) fn origin(&self, schedule: &RefreshSchedule, retrying: bool) -> u64 {
        let completed = self.manual_origin.unwrap_or(self.completed);
        if retrying || matches!(schedule.every, RefreshEvery::After(_)) {
            completed
        } else if self.failures > 0 {
            completed.max(self.manual_slot.unwrap_or(self.anchor))
        } else {
            self.manual_origin.unwrap_or(self.anchor)
        }
    }

    pub(super) fn upcoming(
        &self,
        id: &str,
        schedule: &RefreshSchedule,
    ) -> TelemetryResult<Upcoming> {
        if self.manual_slot == Some(0)
            || (!schedule.empty && self.serial == 0 && self.error.is_none())
        {
            return Ok(Upcoming {
                slot: 0,
                due: 0,
                failures: 0,
            });
        }
        if self.manual_origin.is_none()
            && let (Some(slot), Some(due)) = (self.manual_slot, self.manual_due)
        {
            return Ok(Upcoming {
                slot,
                due,
                failures: self.failures,
            });
        }
        if self.failures > 0
            && let Some(delay) = schedule.settings.retry(self.failures)
        {
            return Ok(Upcoming {
                slot: self.manual_slot.unwrap_or(self.anchor),
                due: self.origin(schedule, true).saturating_add(delay),
                failures: self.failures,
            });
        }
        if let Some(slot) = self.manual_slot
            && self.manual_origin.is_none()
        {
            // An older failed manual request stored just the original slot.
            return Ok(Upcoming {
                slot,
                due: schedule.deadline(id, slot)?,
                failures: 0,
            });
        }
        // A long EVERY attempt is followed by at most one overdue refresh.
        // A failed attempt with no retries skips the exhausted slot.
        let slot = schedule.next_slot(self.origin(schedule, false))?;
        let due = schedule.deadline(id, slot)?;
        Ok(Upcoming {
            slot,
            due,
            failures: 0,
        })
    }
}

fn outcome_key(id: &str) -> String {
    format!("catalog/materialized-v1/errors/{id}")
}

impl Storage {
    pub(in crate::projection::materialized) fn load_refresh(
        &self,
        definition: &Definition,
        schedule: &RefreshSchedule,
        progress: &mut Progress,
    ) -> Result<Arc<Task>, LokiApiError> {
        let id = &definition.id;
        let position = Position::from(progress)?;
        if (position.partial && (!schedule.append || position.generation == 0))
            || (!schedule.append && position.generation != position.serial)
            || (schedule.append && progress.next.len() == 2 && position.generation != 0)
        {
            return Err(api_error(corrupt()));
        }
        let now = self.views.clock_ms();
        // A crash after the CURRENT switch but before recording an AFTER
        // completion cannot replay that result. Conservatively start the delay
        // from recovery if we cannot prove the actual completion instant.
        let altered_completion =
            definition
                .refresh_completion
                .and_then(|(generation, serial, at)| {
                    (position.generation == generation && position.serial == serial).then_some(at)
                });
        let completed = if position.serial == 0 || !matches!(schedule.every, RefreshEvery::After(_))
        {
            position.anchor
        } else {
            altered_completion.unwrap_or(now)
        };
        let mut outcome = Outcome {
            generation: position.generation,
            serial: position.serial,
            anchor: position.anchor,
            completed,
            failures: u64::from(position.partial),
            manual_slot: None,
            manual_due: None,
            manual_origin: None,
            error: position
                .partial
                .then(|| "APPEND interrupted after a visible prefix".into()),
        };
        if let [_, _, _, _, 1, failures, slot, due] = progress.next.as_slice() {
            // A forced first run can leave a prefix while the original
            // dependency-gated initial attempt (slot zero) is still pending.
            let manual = *slot != 0 || *failures == 0;
            if manual && *slot == 0 && schedule.empty {
                return Err(api_error(corrupt()));
            }
            outcome.failures = *failures;
            outcome.manual_slot = manual.then_some(*slot);
            outcome.manual_due = manual.then_some(*due);
        }
        // Recovery time and a jittered nominal slot are both scheduler inputs,
        // never evidence that a refresh actually ran at that instant.
        let mut last_attempt = altered_completion
            .map(|at| at / 1000)
            .or_else(|| (position.serial != 0).then_some(position.start));
        let key = outcome_key(id);
        if self.objects.head(&key).map_err(api_error)?.is_some() {
            let data = self
                .objects
                .get(&key, self.work.max_control_object_bytes as u64)
                .map_err(api_error)?;
            if data.starts_with(b"[") {
                // Version one stored only partition, generation and message.
                let entries: Vec<(usize, u64, String)> =
                    serde_json::from_slice(&data).map_err(|_| api_error(corrupt()))?;
                if !schedule.append
                    && let Some((_, _, message)) = entries
                        .into_iter()
                        .find(|(i, g, _)| *i == 0 && *g == position.generation)
                {
                    last_attempt = None;
                    outcome.error = Some(message);
                    outcome.failures = 1;
                    // Legacy errors do not timestamp the failure. Preserve
                    // the old cadence from the last selection on restart.
                    outcome.completed = position.anchor;
                }
            } else {
                let saved: Outcome =
                    serde_json::from_slice(&data).map_err(|_| api_error(corrupt()))?;
                if saved.generation == position.generation && saved.serial == position.serial {
                    if saved.error.is_some() != (saved.failures > 0 || saved.manual_slot.is_some())
                        || (saved.manual_slot == Some(0)) != (saved.manual_due == Some(0))
                        || (saved.manual_slot == Some(0)
                            && (schedule.empty
                                || saved.failures != 0
                                || (saved.serial != 0 && !position.partial)))
                        || (saved.manual_due.is_some() && saved.manual_slot.is_none())
                        || (saved.manual_origin.is_some() && saved.manual_slot.is_none())
                        || (position.partial && saved.error.is_none())
                    {
                        return Err(api_error(corrupt()));
                    }
                    last_attempt = Some(saved.completed / 1000);
                    outcome = saved;
                }
            }
        }
        if let Some(message) = &outcome.error {
            progress.errors.insert(0, message.clone());
        }
        let upcoming = outcome.upcoming(id, schedule).ok();
        if upcoming.is_none() {
            progress.errors.insert(0, DEADLINE_ERROR.into());
        }
        Ok(Task::new(
            upcoming,
            now,
            progress.target,
            position,
            outcome,
            last_attempt,
        ))
    }

    pub(super) fn complete_refresh(
        &self,
        view: &Bound,
        task: &Task,
        schedule: &RefreshSchedule,
        attempt: Attempt,
        result: Result<ProjectionVersion, LokiApiError>,
    ) -> Result<(), LokiApiError> {
        let completed = self.views.clock_ms();
        let result = result.map_err(|e| e.to_string().chars().take(256).collect::<String>());
        let (position, target) = {
            let mut progress = view.progress()?;
            if let Err(error) = &result {
                progress.errors.insert(0, error.clone());
            }
            (Position::from(&progress)?, progress.target)
        };
        let id = &view.definition.id;
        let outcome = Outcome {
            generation: position.generation,
            serial: position.serial,
            anchor: if result.is_ok() {
                position.anchor
            } else {
                attempt.anchor
            },
            completed,
            failures: if result.is_err() {
                attempt.failed_count()
            } else {
                0
            },
            manual_slot: attempt.manual_slot.filter(|_| result.is_err()),
            manual_due: attempt
                .manual_slot
                .filter(|_| result.is_err())
                .map(|_| attempt.manual_due),
            manual_origin: attempt.manual_origin.filter(|_| result.is_err()),
            error: result.as_ref().err().cloned(),
        };
        // Completion is durable even when the next slot no longer fits.
        // Reopening must preserve both the selected result and the stopped view.
        if (result.is_err() || matches!(schedule.every, RefreshEvery::After(_)))
            && let Err(error) = self.save_outcome(id, schedule, &outcome)
        {
            // A selected APPEND must never be retried because the *subsequent*
            // completion record was unavailable. CURRENT remains authoritative.
            eprintln!("cannot persist refresh completion: {error}");
        }
        let upcoming = outcome.upcoming(id, schedule).ok();
        if upcoming.is_none() {
            view.progress()?.errors.insert(0, DEADLINE_ERROR.into());
        }
        task.finish(upcoming, outcome, target)
    }

    fn save_outcome(
        &self,
        id: &str,
        schedule: &RefreshSchedule,
        outcome: &Outcome,
    ) -> TelemetryResult<()> {
        let key = outcome_key(id);
        let data = match &outcome.error {
            Some(message) if schedule.legacy_replacement() => {
                serde_json::to_vec(&[(0, outcome.generation, message)])
            }
            _ => serde_json::to_vec(outcome),
        }
        .map_err(|_| corrupt())?;
        self.work.control(data.len() as u64)?;
        let prior = self.objects.head(&key)?;
        self.objects.compare_and_swap(
            &key,
            prior.as_ref().map(|meta| meta.version_token.as_str()),
            &data,
        )?;
        Ok(())
    }
}
