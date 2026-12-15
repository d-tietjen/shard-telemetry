use super::RefreshEvery::*;
use super::*;

fn ms(date: &str) -> u64 {
    DateTime::parse_from_rfc3339(date)
        .expect("UTC")
        .timestamp_millis() as u64
}

fn check(schedule: &RefreshSchedule, from: &str, to: &str) {
    schedule.validate(ms(from)).expect("valid schedule");
    let slot = schedule.next_slot(ms(from)).expect("next");
    assert_eq!(slot, ms(to), "{schedule}");
    assert_eq!(schedule.next_slot(slot - 1).expect("just before"), slot);
    assert!(schedule.next_slot(slot).expect("at") > slot);
    assert_eq!(schedule.current_slot(slot).expect("current"), slot);
    assert!(schedule.current_slot(slot - 1).expect("prior") <= ms(from));
}

#[test]
fn refresh_slots_align_to_utc_and_skip_missed_periods() {
    let min = RefreshSchedule::new(Seconds(60));
    assert_eq!(min.next_slot(59_999).expect("before"), 60_000);
    assert_eq!(min.next_slot(60_000).expect("at"), 120_000);
    assert_eq!(min.next_slot(397_000).expect("delayed"), 420_000);
    assert_eq!(
        RefreshSchedule::new(Seconds(604_800))
            .next_slot(0)
            .expect("Monday"),
        4 * 86_400_000
    );
    assert_eq!(
        RefreshSchedule::new(Months(1))
            .next_slot(0)
            .expect("February"),
        31 * 86_400_000
    );
    assert_eq!(
        RefreshSchedule::new(Months(12)).next_slot(0).expect("year"),
        365 * 86_400_000
    );
    for bad in [Seconds(0), Months(0), Seconds(u64::MAX), Months(u32::MAX)] {
        assert!(RefreshSchedule::new(bad).validate(1).is_err());
    }
}

#[test]
fn refresh_every_documented_calendar_and_week_anchors() {
    let mut monthly = RefreshSchedule::new(Months(1));
    monthly.offset = Some(RefreshInterval {
        months: 0,
        seconds: 5 * 86400 + 7200,
    });
    check(&monthly, "2024-01-01T00:00:00Z", "2024-01-06T02:00:00Z");
    check(&monthly, "2024-02-06T02:00:00Z", "2024-03-06T02:00:00Z");
    check(&monthly, "2023-02-06T02:00:00Z", "2023-03-06T02:00:00Z");
    let mut fortnight = RefreshSchedule::new(Seconds(14 * 86400));
    fortnight.offset = Some(RefreshInterval {
        months: 0,
        seconds: 5 * 86400 + 15 * 3600 + 600,
    });
    check(&fortnight, "2024-01-01T00:00:00Z", "2024-01-06T15:10:00Z");
    check(&fortnight, "2024-01-06T15:10:00Z", "2024-01-20T15:10:00Z");
    let five = RefreshSchedule::new(Months(5));
    check(&five, "2024-01-01T00:00:00Z", "2024-03-01T00:00:00Z");
    check(&five, "2024-08-01T00:00:00Z", "2025-01-01T00:00:00Z");
    let nine = RefreshSchedule::new(Seconds(9 * 86400));
    check(&nine, "2024-01-01T00:00:00Z", "2024-01-03T00:00:00Z");
    check(&nine, "2024-01-03T00:00:00Z", "2024-01-12T00:00:00Z");
}

#[test]
fn refresh_after_carries_calendar_days_and_does_not_round_to_month_lengths() {
    let schedule = RefreshSchedule::after(RefreshInterval {
        months: 1,
        seconds: 3600,
    });
    for (start, end) in [
        ("2024-01-30T01:02:03Z", "2024-03-01T02:02:03Z"),
        ("2023-01-30T01:02:03Z", "2023-03-02T02:02:03Z"),
        ("2024-12-01T23:00:00Z", "2025-01-02T00:00:00Z"),
    ] {
        assert_eq!(schedule.next_slot(ms(start)).expect("after"), ms(end));
    }
}

#[test]
fn refresh_random_spread_is_centered_stable_and_bounded() {
    let mut schedule = RefreshSchedule::new(Seconds(86400));
    schedule.randomize_for.seconds = 3600;
    let mut early = false;
    let mut late = false;
    for index in 1..=64 {
        let nominal = index * 86_400_000 + 7_200_000;
        let due = schedule
            .deadline("independent view seed", nominal)
            .expect("due");
        assert_eq!(
            due,
            schedule
                .deadline("independent view seed", nominal)
                .expect("repeat")
        );
        assert!(due.abs_diff(nominal) <= 1_800_000);
        early |= due < nominal;
        late |= due > nominal;
    }
    assert!(early && late);
}

#[test]
fn refresh_retry_backoff_caps_without_overflow() {
    let mut settings = RefreshSettings::default();
    assert_eq!(settings.refresh_retries, 0);
    assert_eq!(settings.retry(1), None);
    settings.refresh_retries = -1;
    for (failure, delay) in [
        (1, 100),
        (2, 200),
        (10, 51_200),
        (11, 60_000),
        (u64::MAX, 60_000),
    ] {
        assert_eq!(settings.retry(failure), Some(delay));
    }
    settings.refresh_retry_initial_backoff_ms = u64::MAX;
    assert_eq!(settings.retry(u64::MAX), Some(60_000));
    settings.refresh_retry_max_backoff_ms = u64::MAX;
    assert_eq!(settings.retry(u64::MAX), Some(u64::MAX));
}

#[test]
fn refresh_extreme_calendar_arithmetic_and_typed_invalid_schedules_are_rejected() {
    let mut after = RefreshSchedule::after(RefreshInterval {
        months: u32::MAX,
        seconds: u64::MAX,
    });
    assert!(after.validate(0).is_err());
    after.every = After(RefreshInterval {
        months: u32::MAX,
        seconds: 0,
    });
    assert!(after.validate(0).is_err());
    after.every = After(RefreshInterval {
        months: 1,
        seconds: 1,
    });
    after.offset = Some(RefreshInterval::default());
    assert!(after.validate(0).is_err());
    let mut schedule = RefreshSchedule::new(Seconds(60));
    assert!(schedule.next_slot(i64::MAX as u64).is_err());
    schedule.settings.refresh_retries = -2;
    assert!(schedule.validate(0).is_err());
    schedule.settings = RefreshSettings::default();
    schedule.randomize_for.seconds = u64::MAX;
    assert!(schedule.validate(0).is_err());
}
