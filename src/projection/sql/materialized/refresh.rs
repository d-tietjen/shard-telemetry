//! Parse the complete schedule and control statement before issuing work.

use super::*;
use std::fmt::{self, Display, Formatter};

impl Parser<'_> {
    pub(super) fn system(&mut self) -> TelemetryResult<Command> {
        let action = if self.keyword("REFRESH") {
            Command::Refresh
        } else if self.keyword("WAIT") {
            Command::Wait
        } else if self.keyword("CANCEL") {
            Command::Cancel
        } else {
            return Err(invalid("expected SYSTEM REFRESH, WAIT or CANCEL VIEW"));
        };
        self.expect("VIEW")?;
        let name = self.name()?;
        self.end()?;
        Ok(action(name))
    }

    pub(super) fn schedule(&mut self) -> TelemetryResult<RefreshSchedule> {
        self.expect("EVERY")?;
        let bad =
            || invalid("expected positive time intervals in either seconds or calendar months");
        let (mut seconds, mut months) = (0u64, 0u64);
        loop {
            self.0 = self.0.trim_start();
            let digits = self.0.bytes().take_while(u8::is_ascii_digit).count();
            let amount: u64 = self.0[..digits].parse().map_err(|_| bad())?;
            self.0 = &self.0[digits..];
            let unit = self.name()?.to_ascii_uppercase();
            let (total, multiplier) = match unit.strip_suffix('S').unwrap_or(&unit) {
                "SECOND" => (&mut seconds, 1),
                "MINUTE" => (&mut seconds, 60),
                "HOUR" => (&mut seconds, 3600),
                "DAY" => (&mut seconds, 86_400),
                "WEEK" => (&mut seconds, 604_800),
                "MONTH" => (&mut months, 1),
                "YEAR" => (&mut months, 12),
                _ => return Err(bad()),
            };
            if amount == 0 {
                return Err(bad());
            }
            *total = total
                .checked_add(amount.checked_mul(multiplier).ok_or_else(bad)?)
                .ok_or_else(bad)?;
            if !self
                .0
                .trim_start()
                .starts_with(|c: char| c.is_ascii_digit())
            {
                break;
            }
        }
        let every = match (seconds, months) {
            (0, n) => RefreshEvery::Months(u32::try_from(n).map_err(|_| bad())?),
            (n, 0) => RefreshEvery::Seconds(n),
            _ => return Err(bad()),
        };
        let mut schedule = RefreshSchedule::new(every);
        if self.symbol("(") {
            loop {
                if schedule.columns.len() == MAX_COLUMNS {
                    return Err(invalid("too many declared refresh columns"));
                }
                schedule.columns.push(self.declared_column()?);
                if !self.symbol(",") {
                    break;
                }
            }
            self.require_symbol(")")?;
        }
        Ok(schedule)
    }
}

impl Display for RefreshSchedule {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self.every {
            RefreshEvery::Seconds(n) => write!(f, "REFRESH EVERY {n} SECOND")?,
            RefreshEvery::Months(n) => write!(f, "REFRESH EVERY {n} MONTH")?,
        }
        if !self.columns.is_empty() {
            write!(f, " (")?;
            for (i, field) in self.columns.iter().enumerate() {
                if i != 0 {
                    write!(f, ", ")?;
                }
                write!(f, "{} ", field.name)?;
                if field.nullable {
                    write!(f, "Nullable({:?})", field.kind)?;
                } else {
                    write!(f, "{:?}", field.kind)?;
                }
            }
            write!(f, ")")?;
        }
        Ok(())
    }
}
