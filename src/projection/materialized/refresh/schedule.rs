//! UTC calendar alignment for periodic full selections.

use super::*;
use chrono::{DateTime, Datelike, NaiveDate};

/// REFRESH EVERY uses fixed UTC intervals or whole calendar months.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RefreshEvery {
    /// Fixed seconds aligned to Monday, 1969-12-29 at 00:00 UTC.
    Seconds(u64),
    /// Calendar months aligned to January 1970.
    Months(u32),
}

/// A full, atomic replacement with a single owner. A self-reference uses
/// the declared schema to bind its own initially empty target.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RefreshSchedule {
    /// Positive interval between aligned slots.
    pub every: RefreshEvery,
    /// Wait for the first scheduled slot instead of starting on creation.
    pub empty: bool,
    /// Optional exact SELECT schema. Required for self-reads.
    pub columns: Vec<ProjectionColumn>,
}

impl RefreshSchedule {
    pub(in crate::projection::materialized) fn validate_columns(&self) -> TelemetryResult<()> {
        // An omitted declaration infers the schema from the SELECT.
        if !self.columns.is_empty() {
            ProjectionSchema::validate_columns(&self.columns)?;
        }
        Ok(())
    }

    /// Start immediately, then replace on the specified UTC boundaries.
    #[must_use]
    pub fn new(every: RefreshEvery) -> Self {
        Self {
            every,
            empty: false,
            columns: Vec::new(),
        }
    }
}

impl RefreshEvery {
    /// Next strictly later slot. Align from the actual start of each run
    /// so a long-running refresh can miss slots without accumulating work.
    pub(in crate::projection) fn next(self, at: u64) -> TelemetryResult<u64> {
        let invalid_interval =
            || invalid("expected a positive representable REFRESH EVERY interval");
        match self {
            Self::Seconds(0) | Self::Months(0) => Err(invalid_interval()),
            Self::Seconds(period) => {
                let elapsed = at.checked_add(3 * 86_400).ok_or_else(invalid_interval)?;
                at.checked_add(period - elapsed % period)
                    .filter(|&t| i64::try_from(t).is_ok())
                    .ok_or_else(invalid_interval)
            }
            Self::Months(period) => {
                let dt =
                    DateTime::from_timestamp(i64::try_from(at).map_err(|_| invalid_interval())?, 0)
                        .ok_or_else(invalid_interval)?;
                let month = (dt.year() - 1970) as u32 * 12 + dt.month0();
                let next = month
                    .checked_add(period - month % period)
                    .ok_or_else(invalid_interval)?;
                let date = NaiveDate::from_ymd_opt(1970 + (next / 12) as i32, next % 12 + 1, 1)
                    .and_then(|d| d.and_hms_opt(0, 0, 0))
                    .ok_or_else(invalid_interval)?;
                Ok(date.and_utc().timestamp() as u64)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::RefreshEvery::*;

    #[test]
    fn refresh_slots_align_to_utc_and_skip_missed_periods() {
        assert_eq!(Seconds(60).next(59).expect("before"), 60);
        assert_eq!(Seconds(60).next(60).expect("at"), 120);
        assert_eq!(Seconds(60).next(397).expect("delayed start"), 420);
        assert_eq!(Seconds(604_800).next(0).expect("Monday"), 4 * 86_400);
        assert_eq!(Months(1).next(0).expect("February"), 31 * 86_400);
        assert_eq!(Months(12).next(0).expect("January 1971"), 365 * 86_400);
        assert_eq!(
            Months(1).next(1_706_745_600).expect("leap year"),
            1_709_251_200
        );
        assert!(Seconds(0).next(0).is_err());
        assert!(Seconds(u64::MAX).next(1).is_err());
        assert!(Months(u32::MAX).next(0).is_err());
    }
}
