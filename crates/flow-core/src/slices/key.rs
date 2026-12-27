//! Canonical partition keys: the charset, the multi separator, and the one
//! place that formats and parses time keys.
//!
//! Time keys sort chronologically as bytes:
//!
//! - day and week: the civil start date, `2024-11-03`;
//! - month: `2024-11`;
//! - hour: the UTC start instant, `2024-11-03T05:00Z` (design Q1 option A;
//!   [`format_hour`] and [`parse_hour`] are the only code that knows it).
//!
//! Years are limited to `0001` to `9999` so text order is time order.

use crate::tick::{civil_from_days, days_from_civil};

/// The most bytes in one key, multi coordinates included.
pub const MAX_KEY_BYTES: usize = 128;

/// Joins the dimension keys of a multi coordinate, in declared order.
pub const MULTI_SEPARATOR: char = '|';

fn key_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b':' | b'-')
}

/// A single-dimension key: `[A-Za-z0-9_.:-]`, 1 to 128 bytes.
pub fn valid_key(text: &str) -> bool {
    !text.is_empty() && text.len() <= MAX_KEY_BYTES && text.bytes().all(key_byte)
}

/// A slice key: one key, or valid keys joined by `|`, at most 128 bytes in
/// all. The empty key (the whole asset) is not a slice key.
pub fn valid_slice(text: &str) -> bool {
    text.len() <= MAX_KEY_BYTES
        && text
            .split(MULTI_SEPARATOR)
            .all(|part| !part.is_empty() && part.bytes().all(key_byte))
}

/// Join multi dimension keys.
pub fn join(parts: &[&str]) -> String {
    parts.join("|")
}

/// Split a multi coordinate.
pub fn split(key: &str) -> Vec<&str> {
    key.split(MULTI_SEPARATOR).collect()
}

const MIN_DAYS: i64 = -719_162; // 0001-01-01
const MAX_DAYS: i64 = 2_932_896; // 9999-12-31

fn digits(text: &str) -> Option<i64> {
    (!text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()))
        .then(|| text.parse().ok())
        .flatten()
}

/// `YYYY-MM-DD` of a day count, or `None` outside years 1 to 9999.
pub fn format_date(days: i64) -> Option<String> {
    if !(MIN_DAYS..=MAX_DAYS).contains(&days) {
        return None;
    }
    let (y, m, d) = civil_from_days(days);
    Some(format!("{y:04}-{m:02}-{d:02}"))
}

/// The day count of a strict `YYYY-MM-DD`.
pub fn parse_date(text: &str) -> Option<i64> {
    let b = text.as_bytes();
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    let (y, m, d) = (
        digits(&text[0..4])?,
        digits(&text[5..7])?,
        digits(&text[8..10])?,
    );
    let month = u32::try_from(m).ok().filter(|m| (1..=12).contains(m))?;
    let day = u32::try_from(d)
        .ok()
        .filter(|d| (1..=month_days(y, month)).contains(d))?;
    (y >= 1).then(|| days_from_civil(y, month, day))
}

/// The number of days in a civil month.
pub fn month_days(year: i64, month: u32) -> u32 {
    let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
    match month {
        2 if leap => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// `YYYY-MM` of a month index (`year * 12 + month - 1`).
pub fn format_month(index: i64) -> Option<String> {
    let (year, month) = (index.div_euclid(12), index.rem_euclid(12) + 1);
    (1..=9999)
        .contains(&year)
        .then(|| format!("{year:04}-{month:02}"))
}

/// The month index of a strict `YYYY-MM`.
pub fn parse_month(text: &str) -> Option<i64> {
    let b = text.as_bytes();
    if b.len() != 7 || b[4] != b'-' {
        return None;
    }
    let (year, month) = (digits(&text[0..4])?, digits(&text[5..7])?);
    ((1..=12).contains(&month) && year >= 1).then_some(year * 12 + month - 1)
}

/// `YYYY-MM-DDTHH:MMZ` of a UTC instant on a whole minute.
pub fn format_hour(at_s: i64) -> Option<String> {
    if at_s.rem_euclid(60) != 0 {
        return None;
    }
    let date = format_date(at_s.div_euclid(86_400))?;
    let of_day = at_s.rem_euclid(86_400);
    Some(format!(
        "{date}T{:02}:{:02}Z",
        of_day / 3600,
        of_day / 60 % 60
    ))
}

/// The UTC instant of a strict `YYYY-MM-DDTHH:MMZ`.
pub fn parse_hour(text: &str) -> Option<i64> {
    let b = text.as_bytes();
    if b.len() != 17 || b[10] != b'T' || b[13] != b':' || b[16] != b'Z' {
        return None;
    }
    let days = parse_date(&text[0..10])?;
    let (h, m) = (digits(&text[11..13])?, digits(&text[14..16])?);
    (h < 24 && m < 60).then_some(days * 86_400 + h * 3600 + m * 60)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn charset_and_separator() {
        assert!(valid_key("us-east_1.a:b"));
        assert!(!valid_key(""));
        assert!(!valid_key("a|b"));
        assert!(!valid_key("a b"));
        assert!(!valid_key(&"x".repeat(129)));
        assert!(valid_key(&"x".repeat(128)));
        assert!(valid_slice("2024-11-03|us"));
        assert!(!valid_slice("2024-11-03||us"));
        assert!(!valid_slice("|us"));
        assert!(!valid_slice(""));
        assert_eq!(split(&join(&["a", "b"])), ["a", "b"]);
    }

    #[test]
    fn time_keys_round_trip_and_refuse() {
        let day = parse_date("2024-11-03").unwrap();
        assert_eq!(format_date(day).unwrap(), "2024-11-03");
        assert_eq!(parse_date("2023-02-29"), None);
        assert_eq!(parse_date("2024-2-03"), None);
        assert_eq!(parse_date("0000-01-01"), None);
        assert_eq!(format_date(MAX_DAYS + 1), None);
        assert_eq!(format_date(MIN_DAYS).unwrap(), "0001-01-01");
        assert_eq!(format_date(MAX_DAYS).unwrap(), "9999-12-31");
        let month = parse_month("2024-02").unwrap();
        assert_eq!(format_month(month).unwrap(), "2024-02");
        assert_eq!(parse_month("2024-13"), None);
        let hour = parse_hour("2024-11-03T05:00Z").unwrap();
        assert_eq!(hour, 1_730_610_000);
        assert_eq!(format_hour(hour).unwrap(), "2024-11-03T05:00Z");
        assert_eq!(format_hour(hour + 1), None);
        assert_eq!(parse_hour("2024-11-03T24:00Z"), None);
        assert_eq!(parse_hour("2024-11-03 05:00Z"), None);
        assert!(valid_key(&format_hour(hour).unwrap()));
    }
}
