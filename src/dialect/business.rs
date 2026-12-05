//! Business-day interpretation for `business_day(created_at)` predicates.
//!
//! A business day is resolved in the session timezone against a versioned
//! calendar. The full interpretation context (timezone, calendar version, and
//! a snapshot of the calendar rules) travels with the cache key, the read
//! view, and the stored query evidence so that a cached result is only reused
//! under the same interpretation that produced it.

use std::collections::BTreeSet;

pub const SECONDS_PER_DAY: i64 = 86_400;
pub const MIN_TIMEZONE_MINUTES: i32 = -720;
pub const MAX_TIMEZONE_MINUTES: i32 = 840;

/// Versioned calendar content. Versions are never mutated in place: updating
/// the rules produces a new version, and old versions stay available so reads
/// that started before the update keep their original interpretation.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CalendarRules {
    /// When false (default), Saturdays and Sundays are not business days.
    pub weekend_is_business: bool,
    /// Epoch days that are not business days even though they fall on a
    /// otherwise-business weekday.
    pub holidays: BTreeSet<i64>,
}

impl CalendarRules {
    pub fn is_business_day(&self, epoch_day: i64) -> bool {
        (self.weekend_is_business || !is_weekend(epoch_day)) && !self.holidays.contains(&epoch_day)
    }

    /// The business day a civil day belongs to: the day itself when it is a
    /// business day, otherwise the next business day.
    pub fn roll_forward(&self, epoch_day: i64) -> i64 {
        let mut day = epoch_day;
        while !self.is_business_day(day) {
            day += 1;
        }
        day
    }
}

/// The identity slice of a business-day context. Two cache keys only match
/// when both the timezone and the calendar version match; the resolved
/// `current_business_day` value lives in the bound values of the key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct DayContextKey {
    pub timezone_minutes: i32,
    pub calendar_version: u64,
}

/// The full interpretation context for `business_day(...)`: session timezone,
/// calendar version, and a snapshot of that version's rules. Stored inside
/// query evidence so change classification re-evaluates rows with the same
/// interpretation the original execution used.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BusinessDayContext {
    pub timezone_minutes: i32,
    pub calendar_version: u64,
    pub calendar: CalendarRules,
}

impl BusinessDayContext {
    /// The business day (as an epoch day) a timestamp belongs to when read in
    /// the session timezone.
    pub fn business_day_of(&self, epoch_seconds: i64) -> i64 {
        let local = epoch_seconds + i64::from(self.timezone_minutes) * 60;
        self.calendar.roll_forward(local.div_euclid(SECONDS_PER_DAY))
    }

    /// The business day of a timestamp formatted as `YYYY-MM-DD`.
    pub fn business_day_date(&self, epoch_seconds: i64) -> String {
        format_epoch_day(self.business_day_of(epoch_seconds))
    }

    pub fn key(&self) -> DayContextKey {
        DayContextKey {
            timezone_minutes: self.timezone_minutes,
            calendar_version: self.calendar_version,
        }
    }
}

/// Epoch day 0 (1970-01-01) was a Thursday.
pub fn is_weekend(epoch_day: i64) -> bool {
    matches!(epoch_day.rem_euclid(7), 2 | 3)
}

pub fn format_epoch_day(epoch_day: i64) -> String {
    let (year, month, day) = civil_from_epoch_day(epoch_day);
    format!("{year:04}-{month:02}-{day:02}")
}

/// Days since 1970-01-01 for a proleptic Gregorian date.
pub fn epoch_day_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let adjusted = year - i64::from(month <= 2);
    let era = adjusted.div_euclid(400);
    let year_of_era = adjusted - era * 400;
    let month_prime = (month + 9).rem_euclid(12);
    let day_of_year = (153 * month_prime + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

/// The proleptic Gregorian `(year, month, day)` of an epoch day.
pub fn civil_from_epoch_day(epoch_day: i64) -> (i64, i64, i64) {
    let shifted = epoch_day + 719_468;
    let era = shifted.div_euclid(146_097);
    let day_of_era = shifted - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_prime + 2) / 5 + 1;
    let month = if month_prime < 10 {
        month_prime + 3
    } else {
        month_prime - 9
    };
    (year + i64::from(month <= 2), month, day)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn civil_conversion_round_trips() {
        assert_eq!(epoch_day_from_civil(1970, 1, 1), 0);
        assert_eq!(civil_from_epoch_day(0), (1970, 1, 1));
        for day in [-719_468, -1, 0, 1, 19_686, 20_391, 1_000_000] {
            let (y, m, d) = civil_from_epoch_day(day);
            assert_eq!(epoch_day_from_civil(y, m, d), day, "round trip {day}");
        }
        assert_eq!(format_epoch_day(epoch_day_from_civil(2026, 12, 5)), "2026-12-05");
    }

    #[test]
    fn weekends_and_holidays_roll_forward() {
        // 2026-12-05 is a Saturday, 2026-12-07 the following Monday.
        let saturday = epoch_day_from_civil(2026, 12, 5);
        let monday = epoch_day_from_civil(2026, 12, 7);
        assert!(is_weekend(saturday));
        assert!(!is_weekend(monday));
        let rules = CalendarRules::default();
        assert_eq!(rules.roll_forward(saturday), monday);
        assert_eq!(rules.roll_forward(monday), monday);
        let mut with_holiday = rules.clone();
        with_holiday.holidays.insert(monday);
        assert_eq!(with_holiday.roll_forward(saturday), monday + 1);
    }

    #[test]
    fn timezone_shifts_the_business_day() {
        // 2026-12-09 16:30 UTC is 2026-12-10 00:30 at UTC+8.
        let ts = epoch_day_from_civil(2026, 12, 9) * SECONDS_PER_DAY + 16 * 3600 + 30 * 60;
        let calendar = CalendarRules::default();
        let utc = BusinessDayContext {
            timezone_minutes: 0,
            calendar_version: 1,
            calendar: calendar.clone(),
        };
        let plus_eight = BusinessDayContext {
            timezone_minutes: 480,
            calendar_version: 1,
            calendar,
        };
        assert_eq!(utc.business_day_date(ts), "2026-12-09");
        assert_eq!(plus_eight.business_day_date(ts), "2026-12-10");
    }
}
