//! Calendar intervals in UTC. Fixed periods start on the Monday before
//! the Unix epoch. Whole-month periods start in January 1970.

use super::*;
use chrono::{DateTime, Datelike, Months, NaiveDate};

/// A composite interval. Calendar months advance before the fixed part.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RefreshInterval {
    /// Month and year components expressed in whole months.
    pub months: u32,
    /// Second through week components expressed in whole seconds.
    pub seconds: u64,
}

/// REFRESH EVERY aligns to a UTC period. AFTER starts from completion.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RefreshEvery {
    /// Fixed seconds aligned to Monday, 1969-12-29 at 00:00 UTC.
    Seconds(u64),
    /// Calendar months aligned to January 1970.
    Months(u32),
    /// Relative delay after the previous attempt completes.
    After(RefreshInterval),
}

/// Refresh-specific retry settings, independent of SELECT settings.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RefreshSettings {
    /// Retries after a failure. Use -1 to keep retrying indefinitely.
    pub refresh_retries: i64,
    /// Initial retry delay in milliseconds.
    pub refresh_retry_initial_backoff_ms: u64,
    /// Upper limit for the doubling retry delay in milliseconds.
    pub refresh_retry_max_backoff_ms: u64,
}

impl Default for RefreshSettings {
    fn default() -> Self {
        Self {
            refresh_retries: 0,
            refresh_retry_initial_backoff_ms: 100,
            refresh_retry_max_backoff_ms: 60_000,
        }
    }
}

impl RefreshSettings {
    pub(super) fn retry(self, failed: u64) -> Option<u64> {
        if self.refresh_retries >= 0 && failed > self.refresh_retries as u64 {
            return None;
        }
        let factor = 1u64 << failed.saturating_sub(1).min(62);
        Some(
            self.refresh_retry_initial_backoff_ms
                .saturating_mul(factor)
                .min(self.refresh_retry_max_backoff_ms),
        )
    }
}

fn is_default<T: Default + PartialEq>(value: &T) -> bool {
    value == &T::default()
}

/// A bounded full SELECT with one owner. Self-reads bind a declared schema.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RefreshSchedule {
    /// Aligned period or delay after completion.
    pub every: RefreshEvery,
    /// Optional offset from an EVERY boundary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset: Option<RefreshInterval>,
    /// Width of a centered random window around each nominal slot.
    #[serde(default, skip_serializing_if = "is_default")]
    pub randomize_for: RefreshInterval,
    /// Same-tenant scheduled views whose completed slots gate automatic EVERY runs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub depends_on: Vec<String>,
    /// Retry count and backoff.
    #[serde(default, skip_serializing_if = "is_default")]
    pub settings: RefreshSettings,
    /// Publish successive blocks without discarding earlier results.
    #[serde(default, skip_serializing_if = "is_default")]
    pub append: bool,
    /// Wait for the first slot instead of starting on creation.
    pub empty: bool,
    /// Optional exact SELECT schema. Required for self-reads.
    pub columns: Vec<ProjectionColumn>,
}

fn bad() -> TelemetryError {
    invalid("expected a positive representable refresh period")
}

impl RefreshInterval {
    // Only bounds and random window widths use minimum/maximum durations.
    // Actual schedule calculations always use the calendar below.
    fn seconds_bound(self, upper: bool) -> TelemetryResult<u64> {
        let (year, month) = if upper { (366, 31) } else { (365, 28) };
        let months = u64::from(self.months);
        let days = months / 12 * year + months % 12 * month;
        (days * 86_400).checked_add(self.seconds).ok_or_else(bad)
    }

    fn advance(self, at: i64) -> TelemetryResult<i64> {
        let mut result = at;
        if self.months != 0 {
            let time = DateTime::from_timestamp_millis(at).ok_or_else(bad)?;
            let first = time.with_day(1).ok_or_else(bad)?;
            // Carry the elapsed days into the destination month, including
            // overflow through a shorter February. Do not clamp to its last day.
            let month = first
                .checked_add_months(Months::new(self.months))
                .ok_or_else(bad)?;
            result = month.timestamp_millis() + (at - first.timestamp_millis());
        }
        let fixed = i64::try_from(self.seconds)
            .ok()
            .and_then(|s| s.checked_mul(1000))
            .ok_or_else(bad)?;
        result.checked_add(fixed).ok_or_else(bad)
    }
}

impl RefreshSchedule {
    pub(in crate::projection::materialized) fn validate_columns(&self) -> TelemetryResult<()> {
        // An omitted declaration infers the schema from the SELECT.
        if !self.columns.is_empty() {
            ProjectionSchema::validate_columns(&self.columns)?;
        }
        Ok(())
    }

    /// Start immediately, then run on the specified UTC schedule.
    #[must_use]
    pub fn new(every: RefreshEvery) -> Self {
        Self {
            every,
            offset: None,
            randomize_for: RefreshInterval::default(),
            depends_on: Vec::new(),
            settings: RefreshSettings::default(),
            append: false,
            empty: false,
            columns: Vec::new(),
        }
    }

    /// Start immediately, then wait for this interval after each completion.
    #[must_use]
    pub fn after(interval: RefreshInterval) -> Self {
        Self::new(RefreshEvery::After(interval))
    }

    // Uncustomized replacements keep the original two-word CURRENT and
    // error format. Their whole-second alignment needs no extra state.
    pub(super) fn legacy_replacement(&self) -> bool {
        !self.append
            && !matches!(self.every, RefreshEvery::After(_))
            && self.depends_on.is_empty()
            && self.offset.is_none()
            && self.randomize_for == RefreshInterval::default()
            && self.settings == RefreshSettings::default()
    }

    pub(in crate::projection) fn validate(&self, at: u64) -> TelemetryResult<()> {
        if !self.depends_on.is_empty() && matches!(self.every, RefreshEvery::After(_)) {
            return Err(invalid("DEPENDS ON requires REFRESH EVERY"));
        }
        if self.columns.len() > MAX_COLUMNS {
            return Err(invalid("too many declared refresh columns"));
        }
        if self.depends_on.len() > MAX_VIEWS {
            return Err(invalid("too many refresh dependencies"));
        }
        for (i, name) in self.depends_on.iter().enumerate() {
            validate_name(name)?;
            if self.depends_on[..i].contains(name) {
                return Err(invalid("duplicate refresh dependency"));
            }
        }
        if self.settings.refresh_retries < -1 {
            return Err(invalid("refresh_retries must be -1 or nonnegative"));
        }
        let minimum = match self.every {
            RefreshEvery::Seconds(s) => s,
            RefreshEvery::Months(months) => {
                RefreshInterval { months, seconds: 0 }.seconds_bound(false)?
            }
            RefreshEvery::After(period) => {
                if self.offset.is_some() {
                    return Err(invalid("OFFSET requires REFRESH EVERY"));
                }
                period.seconds_bound(false)?
            }
        };
        if minimum == 0 {
            return Err(bad());
        }
        if let Some(offset) = self.offset
            && offset.seconds_bound(true)? >= minimum
        {
            return Err(invalid("OFFSET must be shorter than the refresh period"));
        }
        self.randomize_for
            .seconds_bound(false)?
            .checked_mul(1000)
            .ok_or_else(bad)?;
        self.next_slot(at)?;
        Ok(())
    }

    /// First nominal millisecond strictly after the supplied time.
    pub(super) fn next_slot(&self, at: u64) -> TelemetryResult<u64> {
        self.boundary(at, true)
    }

    // A delayed automatic attempt also covers periods missed while blocked.
    // Do not mark a newer child period complete on an older parent's input.
    pub(super) fn current_slot(&self, at: u64) -> TelemetryResult<u64> {
        self.boundary(at, false)
    }

    fn boundary(&self, at: u64, next: bool) -> TelemetryResult<u64> {
        let time = i64::try_from(at).map_err(|_| bad())?;
        let offset = self.offset.unwrap_or_default();
        let slot = match self.every {
            RefreshEvery::After(period) => period.advance(time)?,
            RefreshEvery::Seconds(0) | RefreshEvery::Months(0) => return Err(bad()),
            RefreshEvery::Seconds(period) => {
                const EPOCH: i64 = -3 * 86_400_000;
                let period = i64::try_from(period)
                    .ok()
                    .and_then(|s| s.checked_mul(1000))
                    .ok_or_else(bad)?;
                let elapsed = time.checked_sub(EPOCH).ok_or_else(bad)?;
                let floor = time - elapsed % period;
                let shifted = offset.advance(floor)?;
                if (shifted > time) == next {
                    shifted
                } else if next {
                    offset.advance(floor.checked_add(period).ok_or_else(bad)?)?
                } else {
                    offset.advance(floor.checked_sub(period).ok_or_else(bad)?)?
                }
            }
            RefreshEvery::Months(period) => {
                let dt = DateTime::from_timestamp_millis(time).ok_or_else(bad)?;
                let month = (dt.year() - 1970) as u32 * 12 + dt.month0();
                let floor = month - month % period;
                let shifted = |month: u32| {
                    let date =
                        NaiveDate::from_ymd_opt(1970 + (month / 12) as i32, month % 12 + 1, 1)
                            .and_then(|d| d.and_hms_opt(0, 0, 0))
                            .ok_or_else(bad)?;
                    offset.advance(date.and_utc().timestamp_millis())
                };
                let candidate = shifted(floor)?;
                if (candidate > time) == next {
                    candidate
                } else if next {
                    shifted(floor.checked_add(period).ok_or_else(bad)?)?
                } else {
                    floor
                        .checked_sub(period)
                        .map(shifted)
                        .transpose()?
                        .unwrap_or_default()
                }
            }
        };
        if (slot > time) != next {
            return Err(bad());
        }
        Ok(slot.max(0) as u64)
    }

    // The random definition ID supplies independent entropy to each view.
    // Reusing a slot after restart always produces exactly the same deadline.
    pub(super) fn deadline(&self, id: &str, slot: u64) -> TelemetryResult<u64> {
        let width = self
            .randomize_for
            .seconds_bound(false)?
            .checked_mul(1000)
            .ok_or_else(bad)?;
        if width == 0 {
            return Ok(slot);
        }
        let mut seed = blake3::Hasher::new();
        seed.update(id.as_bytes());
        seed.update(&slot.to_le_bytes());
        let mut bytes = [0; 8];
        bytes.copy_from_slice(&seed.finalize().as_bytes()[..8]);
        let sample = u64::from_le_bytes(bytes) % (width + 1);
        let shifted = i128::from(slot) + i128::from(sample) - i128::from(width / 2);
        Ok(shifted.clamp(1, i128::from(u64::MAX)) as u64)
    }
}

#[cfg(test)]
mod tests;
