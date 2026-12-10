//! Calendar, timezone, and streak helpers for Host usage aggregation.

use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

const HOUR_MS: i64 = 3_600_000;
pub(crate) const MINUTE_MS: i64 = 60_000;

pub(crate) fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

pub(crate) fn bucket_hour_ms(ts_ms: i64) -> i64 {
    ts_ms.div_euclid(HOUR_MS) * HOUR_MS
}

/// Converts milliseconds since Unix epoch + client timezone offset minutes into
/// `(local_days_since_epoch, year, month 1..=12, day 1..=31, hour 0..=23)`.
pub(crate) fn local_parts(ts_ms: i64, tz_offset_minutes: i32) -> (i64, i32, u8, u8, u8) {
    let offset_ms = i64::from(tz_offset_minutes.clamp(-840, 840)) * MINUTE_MS;
    let local_ms = ts_ms.saturating_add(offset_ms);
    let local_secs = local_ms.div_euclid(1_000);
    let days = local_secs.div_euclid(86_400);
    let sec_of_day = local_secs.rem_euclid(86_400);
    let hour = (sec_of_day / 3_600) as u8;
    let (y, m, d) = civil_from_days(days);
    (days, y, m, d, hour)
}

/// Howard Hinnant's exact civil-from-days algorithm (days since 1970-01-01).
pub(crate) fn civil_from_days(days: i64) -> (i32, u8, u8) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);
    (year as i32, m as u8, d as u8)
}

pub(crate) fn format_date(y: i32, m: u8, d: u8) -> String {
    format!("{y:04}-{m:02}-{d:02}")
}

pub(crate) fn month_abbr(m: u8) -> &'static str {
    match m {
        1 => "Jan",
        2 => "Feb",
        3 => "Mar",
        4 => "Apr",
        5 => "May",
        6 => "Jun",
        7 => "Jul",
        8 => "Aug",
        9 => "Sep",
        10 => "Oct",
        11 => "Nov",
        _ => "Dec",
    }
}

pub(crate) fn compute_streaks<T>(today_days: i64, daily: &BTreeMap<i64, T>) -> (u64, u64) {
    if daily.is_empty() {
        return (0, 0);
    }
    let mut longest = 0u64;
    let mut run = 0u64;
    let mut prev: Option<i64> = None;
    for &day in daily.keys() {
        if prev.is_some_and(|p| day == p + 1) {
            run += 1;
        } else {
            run = 1;
        }
        longest = longest.max(run);
        prev = Some(day);
    }
    let mut cursor = if daily.contains_key(&today_days) {
        today_days
    } else if daily.contains_key(&(today_days - 1)) {
        today_days - 1
    } else {
        return (0, longest);
    };
    let mut current = 0u64;
    while daily.contains_key(&cursor) {
        current += 1;
        cursor -= 1;
    }
    (current, longest)
}
