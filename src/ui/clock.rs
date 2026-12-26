//! Points in time as the cluster's own clock shows them, to compare with its logs.

use crate::api::ClusterConfig;

#[derive(Debug, Clone, Copy, Default)]
pub struct Clock {
    /// `None` until Flink has told its time zone; times are then left out rather than
    /// shown in another zone.
    utc_offset_ms: Option<i64>,
}

impl Clock {
    pub fn of(config: Option<&ClusterConfig>) -> Self {
        Self {
            utc_offset_ms: config.and_then(|config| config.utc_offset),
        }
    }

    pub fn is_known(self) -> bool {
        self.utc_offset_ms.is_some()
    }

    /// As `2026-12-26 09:51:36`, the format of Flink's logs.
    pub fn date(self, epoch_ms: i64) -> Option<String> {
        let local = epoch_ms.checked_add(self.utc_offset_ms?)?;
        if epoch_ms <= 0 {
            return None;
        }
        let seconds = local.div_euclid(1000);
        let (days, second) = (seconds.div_euclid(86_400), seconds.rem_euclid(86_400));
        let (year, month, day) = civil_from_days(days);
        let (hour, minute) = (second / 3600, second / 60 % 60);
        Some(format!(
            "{year}-{month:02}-{day:02} {hour:02}:{minute:02}:{:02}",
            second % 60
        ))
    }

    /// The date after a comma, or nothing.
    pub fn after_comma(self, epoch_ms: i64) -> String {
        self.date(epoch_ms)
            .map_or_else(String::new, |date| format!(", {date}"))
    }
}

/// Year, month and day of a number of days since 1970-01-01. Counts years from March, so
/// that a leap day is the last day of a year, in cycles of 400 years.
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    const DAYS_PER_CYCLE: i64 = 146_097;
    let shifted = days + 719_468;
    let cycle = shifted.div_euclid(DAYS_PER_CYCLE);
    let day_of_cycle = shifted.rem_euclid(DAYS_PER_CYCLE);
    let year_of_cycle =
        (day_of_cycle - day_of_cycle / 1460 + day_of_cycle / 36_524 - day_of_cycle / 146_096) / 365;
    let day_of_year =
        day_of_cycle - (365 * year_of_cycle + year_of_cycle / 4 - year_of_cycle / 100);
    let month_from_march = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_from_march + 2) / 5 + 1;
    let month = if month_from_march < 10 {
        month_from_march + 3
    } else {
        month_from_march - 9
    };
    let year = year_of_cycle + cycle * 400 + i64::from(month <= 2);
    (year, month, day)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn clock(hours: i64) -> Clock {
        Clock {
            utc_offset_ms: Some(hours * 3_600_000),
        }
    }

    #[test]
    fn shows_the_time_of_the_cluster() {
        let at = 1_798_278_716_974;
        assert_eq!(clock(0).date(at).unwrap(), "2026-12-26 09:51:56");
        assert_eq!(clock(9).date(at).unwrap(), "2026-12-26 18:51:56");
        assert_eq!(clock(-10).date(at).unwrap(), "2026-12-25 23:51:56");
        assert_eq!(clock(0).after_comma(at), ", 2026-12-26 09:51:56");
    }

    #[test]
    fn leaves_out_what_it_does_not_know() {
        assert_eq!(Clock::default().after_comma(1_798_278_716_974), "");
        assert_eq!(clock(0).date(0), None);
        assert_eq!(clock(0).date(-1), None);
        assert_eq!(clock(1).date(i64::MAX), None);
    }

    #[test]
    fn knows_leap_days_and_ends_of_years() {
        for (days, date) in [
            (0, (1970, 1, 1)),
            (11_016, (2000, 2, 29)),
            (11_017, (2000, 3, 1)),
            (20_088, (2024, 12, 31)),
            (47_540, (2100, 2, 28)),
            (47_541, (2100, 3, 1)),
        ] {
            assert_eq!(civil_from_days(days), date);
        }
    }
}
