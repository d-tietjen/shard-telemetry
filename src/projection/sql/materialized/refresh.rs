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
        } else if self.keyword("STOP") {
            Command::Stop
        } else if self.keyword("START") {
            Command::Start
        } else {
            return Err(invalid(
                "expected SYSTEM STOP, START, REFRESH, WAIT or CANCEL VIEW",
            ));
        };
        self.expect("VIEW")?;
        let name = self.name()?;
        self.end()?;
        Ok(action(name))
    }

    pub(super) fn schedule(&mut self) -> TelemetryResult<RefreshSchedule> {
        let after = self.keyword("AFTER");
        if !after {
            self.expect("EVERY")?;
        }
        let period = self.refresh_interval()?;
        let kind = if after {
            RefreshEvery::After(period)
        } else {
            match (period.months, period.seconds) {
                (0, s) => RefreshEvery::Seconds(s),
                (m, 0) => RefreshEvery::Months(m),
                _ => return Err(invalid("EVERY cannot mix months and fixed units")),
            }
        };
        let mut schedule = RefreshSchedule::new(kind);
        if self.keyword("OFFSET") {
            schedule.offset = Some(self.refresh_interval()?);
        }
        if self.keyword("RANDOMIZE") {
            self.expect("FOR")?;
            schedule.randomize_for = self.refresh_interval()?;
        }
        if self.keyword("DEPENDS") {
            self.expect("ON")?;
            loop {
                if schedule.depends_on.len() == crate::projection::materialized::MAX_VIEWS {
                    return Err(invalid("too many refresh dependencies"));
                }
                schedule.depends_on.push(self.name()?);
                if !self.symbol(",") {
                    break;
                }
            }
        }
        if self.keyword("SETTINGS") {
            schedule.settings = self.refresh_settings()?;
        }
        schedule.append = self.keyword("APPEND");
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

    fn refresh_integer(&mut self) -> TelemetryResult<u64> {
        self.0 = self.0.trim_start();
        let digits = self.0.bytes().take_while(u8::is_ascii_digit).count();
        let value = self.0[..digits]
            .parse()
            .map_err(|_| invalid("expected unsigned refresh integer"))?;
        self.0 = &self.0[digits..];
        Ok(value)
    }

    fn refresh_interval(&mut self) -> TelemetryResult<RefreshInterval> {
        let bad = || invalid("expected a representable refresh interval");
        let (mut seconds, mut months) = (0u64, 0u64);
        let mut seen = 0u8;
        loop {
            let amount = self.refresh_integer()?;
            let unit = self.name()?.to_ascii_uppercase();
            let (total, multiplier, kind) = match unit.strip_suffix('S').unwrap_or(&unit) {
                "SECOND" => (&mut seconds, 1, 1),
                "MINUTE" => (&mut seconds, 60, 2),
                "HOUR" => (&mut seconds, 3600, 4),
                "DAY" => (&mut seconds, 86_400, 8),
                "WEEK" => (&mut seconds, 604_800, 16),
                "MONTH" => (&mut months, 1, 32),
                "YEAR" => (&mut months, 12, 64),
                _ => return Err(bad()),
            };
            if seen & kind != 0 {
                return Err(invalid("duplicate unit in refresh interval"));
            }
            seen |= kind;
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
        Ok(RefreshInterval {
            months: u32::try_from(months).map_err(|_| bad())?,
            seconds,
        })
    }

    fn refresh_settings(&mut self) -> TelemetryResult<RefreshSettings> {
        let mut settings = RefreshSettings::default();
        let mut seen = 0u8;
        loop {
            let name = self.name()?;
            self.require_symbol("=")?;
            let field = match name.as_str() {
                "refresh_retries" => {
                    let negative = self.symbol("-");
                    let value = i64::try_from(self.refresh_integer()?)
                        .map_err(|_| invalid("refresh_retries exceeds Int64"))?;
                    settings.refresh_retries = if negative { -value } else { value };
                    1
                }
                "refresh_retry_initial_backoff_ms" => {
                    settings.refresh_retry_initial_backoff_ms = self.refresh_integer()?;
                    2
                }
                "refresh_retry_max_backoff_ms" => {
                    settings.refresh_retry_max_backoff_ms = self.refresh_integer()?;
                    4
                }
                _ => return Err(invalid("unsupported refresh setting")),
            };
            if seen & field != 0 {
                return Err(invalid("duplicate refresh setting"));
            }
            seen |= field;
            if !self.symbol(",") {
                break;
            }
        }
        Ok(settings)
    }
}

impl Display for RefreshInterval {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        if self.months != 0 {
            write!(f, "{} MONTH", self.months)?;
            if self.seconds != 0 {
                write!(f, " ")?;
            }
        }
        if self.seconds != 0 || self.months == 0 {
            write!(f, "{} SECOND", self.seconds)?;
        }
        Ok(())
    }
}

impl Display for RefreshSchedule {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self.every {
            RefreshEvery::Seconds(n) => write!(f, "REFRESH EVERY {n} SECOND")?,
            RefreshEvery::Months(n) => write!(f, "REFRESH EVERY {n} MONTH")?,
            RefreshEvery::After(period) => write!(f, "REFRESH AFTER {period}")?,
        }
        if let Some(offset) = self.offset {
            write!(f, " OFFSET {offset}")?;
        }
        if self.randomize_for != RefreshInterval::default() {
            write!(f, " RANDOMIZE FOR {}", self.randomize_for)?;
        }
        if !self.depends_on.is_empty() {
            write!(f, " DEPENDS ON {}", self.depends_on.join(", "))?;
        }
        if self.settings != RefreshSettings::default() {
            let settings = self.settings;
            write!(
                f,
                " SETTINGS refresh_retries = {}, refresh_retry_initial_backoff_ms = {}, refresh_retry_max_backoff_ms = {}",
                settings.refresh_retries,
                settings.refresh_retry_initial_backoff_ms,
                settings.refresh_retry_max_backoff_ms
            )?;
        }
        if self.append {
            write!(f, " APPEND")?;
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
