//! Schedule ticks (R32-M4-05, AU-02): five-field cron over a pinned offset
//! table, and fixed `every` intervals on the UTC axis. Pure: no clock, no
//! ambient timezone. The offset table is the one `project plan` compiled
//! with `flow_model::calendar::PinnedCalendar`, so every evaluator on every
//! host computes the same instants.
//!
//! A tick is a UTC instant in whole seconds. Civil time maps to it by a
//! fixed rule:
//!
//! - a civil time that occurs once is that instant ([`CivilRule::Exact`]);
//! - a civil time inside a DST gap fires once, at the instant the gap ends
//!   ([`CivilRule::Gap`]); several civil times in one gap are one tick;
//! - a civil time inside a fold fires once, at its first occurrence
//!   ([`CivilRule::Fold`]).
//!
//! So the civil-to-UTC map is monotonic, and "the first tick after `u`" and
//! "the latest tick at or before `u`" are well defined; both are bounded
//! searches, never enumerations of a range.

use std::fmt;

/// Why a tick cannot be computed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TickError {
    /// The instant or civil time is outside the pinned offset table.
    Horizon,
}

impl fmt::Display for TickError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Horizon => f.write_str("outside the pinned calendar horizon"),
        }
    }
}

/// How a tick's civil time mapped to its instant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CivilRule {
    Exact,
    Gap,
    Fold,
}

impl CivilRule {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Exact => "exact",
            Self::Gap => "civil_gap",
            Self::Fold => "civil_fold",
        }
    }
}

/// One tick.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tick {
    /// The instant, Unix seconds.
    pub at_s: i64,
    /// The civil time the schedule named (cron), or the instant's civil
    /// time (`every`), as Unix-like local seconds; `None` for an `every`
    /// tick outside the offset table.
    pub local_s: Option<i64>,
    /// The UTC offset in force at the instant.
    pub offset_s: Option<i32>,
    pub rule: CivilRule,
}

/// A pinned UTC offset table: contiguous, ascending `[start, end)` UTC
/// intervals in seconds, each with its offset. `Fixed` is UTC with no
/// horizon.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Offsets {
    Fixed,
    Table(Vec<(i64, i64, i32)>),
}

impl Offsets {
    /// A table, checked: nonempty, each interval nonempty, contiguous,
    /// offsets within a day.
    pub fn table(intervals: Vec<(i64, i64, i32)>) -> Result<Self, &'static str> {
        if intervals.is_empty() {
            return Err("an offset table needs at least one interval");
        }
        for (index, (start, end, offset)) in intervals.iter().enumerate() {
            if start >= end || offset.unsigned_abs() >= 86_400 {
                return Err("an offset interval is empty or its offset is not within a day");
            }
            if index > 0 && intervals[index - 1].1 != *start {
                return Err("offset intervals must be contiguous and ascending");
            }
        }
        Ok(Self::Table(intervals))
    }

    /// The pinned `[start, end)` UTC seconds of a table; `None` for
    /// `Fixed`, which has no horizon.
    pub fn horizon(&self) -> Option<(i64, i64)> {
        match self {
            Self::Fixed => None,
            Self::Table(intervals) => Some((intervals.first()?.0, intervals.last()?.1)),
        }
    }

    /// The offset in force at UTC second `at`.
    pub fn offset_at(&self, at: i64) -> Result<i32, TickError> {
        match self {
            Self::Fixed => Ok(0),
            Self::Table(intervals) => {
                let index = intervals.partition_point(|(_, end, _)| *end <= at);
                match intervals.get(index) {
                    Some((start, _, offset)) if *start <= at => Ok(*offset),
                    _ => Err(TickError::Horizon),
                }
            }
        }
    }

    /// The instant of civil second `local` by the fixed gap and fold rule.
    pub fn resolve(&self, local: i64) -> Result<(i64, CivilRule), TickError> {
        let intervals = match self {
            Self::Fixed => return Ok((local, CivilRule::Exact)),
            Self::Table(intervals) => intervals,
        };
        let mut first = None;
        let mut count = 0;
        for (start, end, offset) in intervals {
            let utc = local - i64::from(*offset);
            if *start <= utc && utc < *end {
                count += 1;
                first.get_or_insert(utc);
            }
        }
        if let Some(utc) = first {
            let rule = if count > 1 {
                CivilRule::Fold
            } else {
                CivilRule::Exact
            };
            return Ok((utc, rule));
        }
        // A gap: the civil time lies after the local end of one interval
        // and before the local start of the next; it fires at that start.
        for pair in intervals.windows(2) {
            let (_, before_end, before) = pair[0];
            let (after_start, _, after) = pair[1];
            if before_end + i64::from(before) <= local && local < after_start + i64::from(after) {
                return Ok((after_start, CivilRule::Gap));
            }
        }
        Err(TickError::Horizon)
    }
}

/// A five-field cron expression: minute, hour, day of month, month, day of
/// week (0 to 7, both 0 and 7 are Sunday). Fields are numeric with `*`,
/// `,`, `-` and `/`. When both day fields are restricted (do not start
/// with `*`) a day matches either, as in Vixie cron.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cron {
    minutes: u64,
    hours: u32,
    doms: u32,
    months: u16,
    dows: u8,
    dom_star: bool,
    dow_star: bool,
}

/// The longest search for the next or previous matching civil day.
const SEARCH_DAYS: i64 = 366 * 8;

fn field(name: &str, text: &str, low: u32, high: u32) -> Result<u64, String> {
    let mut bits = 0u64;
    let refused = |why: String| {
        format!(
            "the {name} field {text:?} accepts *, numbers from {low} to {high}, ranges N-M, \
             steps /S and comma lists: {why}"
        )
    };
    for item in text.split(',') {
        let (range, step) = match item.split_once('/') {
            Some((range, text)) => {
                let step = text
                    .parse::<u32>()
                    .ok()
                    .filter(|step| {
                        (1..=high).contains(step) && text.bytes().all(|b| b.is_ascii_digit())
                    })
                    .ok_or_else(|| {
                        format!("the {name} step {text:?} is not a number from 1 to {high}")
                    })?;
                (range, step)
            }
            None => (item, 1),
        };
        let number = |text: &str| -> Result<u32, String> {
            text.parse::<u32>()
                .ok()
                .filter(|n| (low..=high).contains(n) && text.bytes().all(|b| b.is_ascii_digit()))
                .ok_or_else(|| refused(format!("{text:?} is not a number from {low} to {high}")))
        };
        let (from, to) = if range == "*" {
            (low, high)
        } else if let Some((a, b)) = range.split_once('-') {
            let (a, b) = (number(a)?, number(b)?);
            if a > b {
                return Err(refused(format!("the range {range:?} runs backwards")));
            }
            (a, b)
        } else {
            let a = number(range)?;
            (a, if item.contains('/') { high } else { a })
        };
        let mut value = from;
        while value <= to {
            bits |= 1 << value;
            value += step;
        }
    }
    Ok(bits)
}

const MONTH_DAYS: [u32; 12] = [31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];

impl Cron {
    /// Parse and check that the expression can ever match.
    pub fn parse(text: &str) -> Result<Self, String> {
        let fields: Vec<&str> = text.split_whitespace().collect();
        let [minute, hour, dom, month, dow] = fields[..] else {
            return Err(
                "a cron expression has five fields (minute hour day-of-month month day-of-week)"
                    .to_owned(),
            );
        };
        let mut dows = field("day-of-week", dow, 0, 7)?;
        if dows & (1 << 7) != 0 {
            dows = (dows | 1) & !(1 << 7);
        }
        let cron = Self {
            minutes: field("minute", minute, 0, 59)?,
            hours: field("hour", hour, 0, 23)? as u32,
            doms: field("day-of-month", dom, 1, 31)? as u32,
            months: field("month", month, 1, 12)? as u16,
            dows: dows as u8,
            dom_star: dom.starts_with('*'),
            dow_star: dow.starts_with('*'),
        };
        let possible = (1..=12u32).any(|month| {
            cron.months & (1 << month) != 0
                && (1..=MONTH_DAYS[month as usize - 1]).any(|day| cron.doms & (1 << day) != 0)
        });
        if !possible && (cron.dow_star || cron.dom_star) {
            return Err("the day-of-month and month fields never match a date".to_owned());
        }
        Ok(cron)
    }

    fn day_matches(&self, days: i64) -> bool {
        let (_, month, day) = civil_from_days(days);
        if self.months & (1 << month) == 0 {
            return false;
        }
        let dom = self.doms & (1 << day) != 0;
        let dow = self.dows & (1 << (days + 4).rem_euclid(7)) != 0;
        match (self.dom_star, self.dow_star) {
            (true, true) => true,
            (true, false) => dow,
            (false, true) => dom,
            (false, false) => dom || dow,
        }
    }

    fn first_time(&self, from_minute: i64) -> Option<i64> {
        (from_minute..1440)
            .find(|m| self.hours & (1 << (m / 60)) != 0 && self.minutes & (1 << (m % 60)) != 0)
    }

    fn last_time(&self, to_minute: i64) -> Option<i64> {
        (0..=to_minute)
            .rev()
            .find(|m| self.hours & (1 << (m / 60)) != 0 && self.minutes & (1 << (m % 60)) != 0)
    }

    /// The smallest matching civil minute strictly after civil second
    /// `local`, or `None` within the search bound.
    pub fn next_local(&self, local: i64) -> Option<i64> {
        let minute = local.div_euclid(60) + 1;
        let (day, of_day) = (minute.div_euclid(1440), minute.rem_euclid(1440));
        (day..day + SEARCH_DAYS).find_map(|d| {
            let start = if d == day { of_day } else { 0 };
            self.day_matches(d)
                .then(|| self.first_time(start))
                .flatten()
                .map(|m| d * 86_400 + m * 60)
        })
    }

    /// The largest matching civil minute strictly before civil second
    /// `local`, or `None` within the search bound.
    pub fn prev_local(&self, local: i64) -> Option<i64> {
        let minute = (local - 1).div_euclid(60);
        let (day, of_day) = (minute.div_euclid(1440), minute.rem_euclid(1440));
        (day - SEARCH_DAYS..=day).rev().find_map(|d| {
            let end = if d == day { of_day } else { 1439 };
            self.day_matches(d)
                .then(|| self.last_time(end))
                .flatten()
                .map(|m| d * 86_400 + m * 60)
        })
    }
}

/// What produces ticks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Spec {
    Cron(Cron),
    /// Every `interval_s` seconds, at multiples of it from the Unix epoch.
    Every {
        interval_s: i64,
    },
}

/// A schedule's tick function.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Schedule {
    pub spec: Spec,
    pub offsets: Offsets,
}

/// The widest civil-to-UTC slack the searches allow: more than any DST
/// shift.
const SLACK_S: i64 = 3 * 3600;

impl Schedule {
    fn every_tick(&self, at_s: i64) -> Tick {
        let offset = self.offsets.offset_at(at_s).ok();
        Tick {
            at_s,
            local_s: offset.map(|offset| at_s + i64::from(offset)),
            offset_s: offset,
            rule: CivilRule::Exact,
        }
    }

    fn cron_tick(&self, local: i64) -> Result<Tick, TickError> {
        let (at_s, rule) = self.offsets.resolve(local)?;
        Ok(Tick {
            at_s,
            local_s: Some(local),
            offset_s: Some(self.offsets.offset_at(at_s)?),
            rule,
        })
    }

    /// The first tick strictly after UTC second `after`; `None` when the
    /// expression never matches again.
    pub fn next_after(&self, after: i64) -> Result<Option<Tick>, TickError> {
        match &self.spec {
            Spec::Every { interval_s } => {
                let at = (after.div_euclid(*interval_s) + 1) * interval_s;
                Ok(Some(self.every_tick(at)))
            }
            Spec::Cron(cron) => {
                let mut local = after + i64::from(self.offsets.offset_at(after)?) - SLACK_S;
                loop {
                    let Some(next) = cron.next_local(local) else {
                        return Ok(None);
                    };
                    let tick = self.cron_tick(next)?;
                    if tick.at_s > after {
                        return Ok(Some(tick));
                    }
                    local = next;
                }
            }
        }
    }

    /// The latest tick at or before UTC second `at`.
    pub fn latest_through(&self, at: i64) -> Result<Option<Tick>, TickError> {
        match &self.spec {
            Spec::Every { interval_s } => Ok(Some(
                self.every_tick(at.div_euclid(*interval_s) * interval_s),
            )),
            Spec::Cron(cron) => {
                let local_at = at + i64::from(self.offsets.offset_at(at)?);
                let mut local = local_at + SLACK_S;
                loop {
                    let Some(prev) = cron.prev_local(local) else {
                        return Ok(None);
                    };
                    let tick = match self.cron_tick(prev) {
                        Ok(tick) => tick,
                        // Past the table's end: look earlier.
                        Err(TickError::Horizon) if prev > local_at => {
                            local = prev;
                            continue;
                        }
                        Err(error) => return Err(error),
                    };
                    if tick.at_s <= at {
                        return Ok(Some(tick));
                    }
                    local = prev;
                }
            }
        }
    }

    /// The tick before `tick`: the latest strictly before its instant.
    pub fn before(&self, at_s: i64) -> Result<Option<Tick>, TickError> {
        self.latest_through(at_s - 1)
    }
}

/// `(year, month, day)` of a day count from 1970-01-01 (proleptic
/// Gregorian).
pub fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

/// The day count from 1970-01-01 of a civil date.
pub fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let year = year - i64::from(month <= 2);
    let era = year.div_euclid(400);
    let yoe = year.rem_euclid(400);
    let month = i64::from(month);
    let doy = (153 * (if month > 2 { month - 3 } else { month + 9 }) + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn parts(seconds: i64) -> (i64, u32, u32, i64, i64, i64) {
    let (year, month, day) = civil_from_days(seconds.div_euclid(86_400));
    let of_day = seconds.rem_euclid(86_400);
    (
        year,
        month,
        day,
        of_day / 3600,
        of_day / 60 % 60,
        of_day % 60,
    )
}

/// A tick's request key: `YYYYMMDDTHHMMSSZ` in UTC.
pub fn key(at_s: i64) -> String {
    let (y, mo, d, h, mi, s) = parts(at_s);
    format!("{y:04}{mo:02}{d:02}T{h:02}{mi:02}{s:02}Z")
}

/// The instant of a request key made by [`key`].
pub fn parse_key(text: &str) -> Option<i64> {
    let b = text.as_bytes();
    if b.len() != 16 || b[8] != b'T' || b[15] != b'Z' {
        return None;
    }
    let iso = format!(
        "{}-{}-{}T{}:{}:{}Z",
        text.get(0..4)?,
        text.get(4..6)?,
        text.get(6..8)?,
        text.get(9..11)?,
        text.get(11..13)?,
        text.get(13..15)?
    );
    parse_rfc3339(&iso)
}

/// RFC 3339 UTC: `YYYY-MM-DDTHH:MM:SSZ`.
pub fn rfc3339(at_s: i64) -> String {
    let (y, mo, d, h, mi, s) = parts(at_s);
    format!("{y:04}-{mo:02}-{d:02}T{h:02}:{mi:02}:{s:02}Z")
}

/// A civil time without offset: `YYYY-MM-DDTHH:MM:SS`.
pub fn civil_label(local_s: i64) -> String {
    let (y, mo, d, h, mi, s) = parts(local_s);
    format!("{y:04}-{mo:02}-{d:02}T{h:02}:{mi:02}:{s:02}")
}

/// Parse `YYYY-MM-DDTHH:MM:SSZ` into Unix seconds.
pub fn parse_rfc3339(text: &str) -> Option<i64> {
    let b = text.as_bytes();
    if b.len() != 20 || b[4] != b'-' || b[7] != b'-' || b[10] != b'T' || b[13] != b':' {
        return None;
    }
    if b[16] != b':' || b[19] != b'Z' {
        return None;
    }
    let num = |range: std::ops::Range<usize>| -> Option<i64> {
        let part = text.get(range)?;
        part.bytes()
            .all(|b| b.is_ascii_digit())
            .then(|| part.parse().ok())?
    };
    let (y, mo, d) = (num(0..4)?, num(5..7)?, num(8..10)?);
    let (h, mi, s) = (num(11..13)?, num(14..16)?, num(17..19)?);
    let month = u32::try_from(mo).ok().filter(|m| (1..=12).contains(m))?;
    let leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    let max = if month == 2 && !leap {
        28
    } else {
        MONTH_DAYS[month as usize - 1]
    };
    let day = u32::try_from(d).ok().filter(|d| (1..=max).contains(d))?;
    if h > 23 || mi > 59 || s > 59 {
        return None;
    }
    Some(days_from_civil(y, month, day) * 86_400 + h * 3600 + mi * 60 + s)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(text: &str) -> i64 {
        parse_rfc3339(text).unwrap()
    }

    /// Europe/Berlin around 2027: CET +1h, CEST +2h from 2027-03-28 01:00Z
    /// to 2027-10-31 01:00Z.
    fn berlin() -> Offsets {
        Offsets::table(vec![
            (at("2027-01-01T00:00:00Z"), at("2027-03-28T01:00:00Z"), 3600),
            (at("2027-03-28T01:00:00Z"), at("2027-10-31T01:00:00Z"), 7200),
            (at("2027-10-31T01:00:00Z"), at("2028-01-01T00:00:00Z"), 3600),
        ])
        .unwrap()
    }

    fn cron(text: &str, offsets: Offsets) -> Schedule {
        Schedule {
            spec: Spec::Cron(Cron::parse(text).unwrap()),
            offsets,
        }
    }

    #[test]
    fn a_table_has_a_horizon_and_utc_none() {
        assert_eq!(
            berlin().horizon(),
            Some((at("2027-01-01T00:00:00Z"), at("2028-01-01T00:00:00Z")))
        );
        assert_eq!(Offsets::Fixed.horizon(), None);
    }

    #[test]
    fn civil_round_trips() {
        for days in [-1_000_000, -1, 0, 1, 19_000, 2_932_896] {
            let (y, m, d) = civil_from_days(days);
            assert_eq!(days_from_civil(y, m, d), days);
        }
        assert_eq!(key(at("2026-12-25T02:00:00Z")), "20261225T020000Z");
        assert_eq!(
            parse_key("20261225T020000Z"),
            Some(at("2026-12-25T02:00:00Z"))
        );
        assert_eq!(parse_key("2026122T020000Z"), None);
        assert_eq!(rfc3339(at("2028-02-29T23:59:59Z")), "2028-02-29T23:59:59Z");
        assert_eq!(parse_rfc3339("2027-02-29T00:00:00Z"), None);
        assert_eq!(parse_rfc3339("2026-12-25 02:00:00Z"), None);
    }

    #[test]
    fn cron_parses_and_refuses() {
        for good in [
            "* * * * *",
            "*/15 2-4 1,15 */2 1-5",
            "0 0 29 2 *",
            "0 0 * * 7",
        ] {
            Cron::parse(good).unwrap();
        }
        for bad in [
            "* * * *",
            "60 * * * *",
            "* 24 * * *",
            "* * 0 * *",
            "* * * 13 *",
            "* * * * 8",
            "*/0 * * * *",
            "5-1 * * * *",
            "0 0 31 2 *",
            "0 0 30 2 *",
            "a * * * *",
            "+1 * * * *",
        ] {
            assert!(Cron::parse(bad).is_err(), "{bad}");
        }
        // Both day fields restricted: either matches, so 31 Feb or Monday is fine.
        Cron::parse("0 0 31 2 1").unwrap();
    }

    #[test]
    fn cron_refusals_name_their_field() {
        for (bad, says) in [
            (
                "* * * *",
                "a cron expression has five fields (minute hour day-of-month",
            ),
            ("60 * * * *", "the minute field \"60\" accepts"),
            ("* 24 * * *", "the hour field \"24\""),
            ("* * 0 * *", "the day-of-month field \"0\""),
            ("* * * 13 *", "the month field \"13\""),
            ("* * * * MON", "the day-of-week field \"MON\""),
            (
                "*/0 * * * *",
                "the minute step \"0\" is not a number from 1 to 59",
            ),
            ("5-1 * * * *", "the minute field \"5-1\""),
        ] {
            let error = Cron::parse(bad).unwrap_err();
            assert!(error.contains(says), "{bad}: {error}");
        }
    }

    #[test]
    fn utc_cron_next_and_latest() {
        let s = cron("0 2 * * *", Offsets::Fixed);
        let t = s.next_after(at("2026-12-25T02:00:00Z")).unwrap().unwrap();
        assert_eq!(t.at_s, at("2026-12-26T02:00:00Z"));
        let t = s.next_after(at("2026-12-25T01:59:59Z")).unwrap().unwrap();
        assert_eq!(t.at_s, at("2026-12-25T02:00:00Z"));
        let t = s
            .latest_through(at("2026-12-25T02:00:00Z"))
            .unwrap()
            .unwrap();
        assert_eq!(t.at_s, at("2026-12-25T02:00:00Z"));
        let t = s
            .latest_through(at("2026-12-25T01:59:59Z"))
            .unwrap()
            .unwrap();
        assert_eq!(t.at_s, at("2026-12-24T02:00:00Z"));
        let t = s.before(at("2026-12-25T02:00:00Z")).unwrap().unwrap();
        assert_eq!(t.at_s, at("2026-12-24T02:00:00Z"));
        // Day-of-week: Mondays only. 2026-12-28 is a Monday.
        let s = cron("30 9 * * 1", Offsets::Fixed);
        let t = s.next_after(at("2026-12-25T00:00:00Z")).unwrap().unwrap();
        assert_eq!(t.at_s, at("2026-12-28T09:30:00Z"));
        // Leap day only.
        let s = cron("0 0 29 2 *", Offsets::Fixed);
        let t = s.next_after(at("2026-12-25T00:00:00Z")).unwrap().unwrap();
        assert_eq!(t.at_s, at("2028-02-29T00:00:00Z"));
    }

    #[test]
    fn a_gap_fires_once_at_its_end_and_a_fold_once_at_its_first_occurrence() {
        // 02:30 Berlin does not exist on 2027-03-28: it fires at 03:00 CEST.
        let s = cron("30 2 * * *", berlin());
        let t = s.next_after(at("2027-03-27T12:00:00Z")).unwrap().unwrap();
        assert_eq!(t.at_s, at("2027-03-28T01:00:00Z"));
        assert_eq!(t.rule, CivilRule::Gap);
        assert_eq!(t.offset_s, Some(7200));
        let next = s.next_after(t.at_s).unwrap().unwrap();
        assert_eq!(next.at_s, at("2027-03-29T00:30:00Z"));
        assert_eq!(next.rule, CivilRule::Exact);
        // Every quarter hour in the gap hour is one tick, the same as 03:00.
        let s = cron("*/15 2-3 * * *", berlin());
        let mut ticks = Vec::new();
        let mut after = at("2027-03-28T00:00:00Z");
        while let Some(t) = s.next_after(after).unwrap() {
            if t.at_s > at("2027-03-28T02:00:00Z") {
                break;
            }
            ticks.push((rfc3339(t.at_s), t.rule));
            after = t.at_s;
        }
        assert_eq!(
            ticks,
            vec![
                ("2027-03-28T01:00:00Z".to_owned(), CivilRule::Gap),
                ("2027-03-28T01:15:00Z".to_owned(), CivilRule::Exact),
                ("2027-03-28T01:30:00Z".to_owned(), CivilRule::Exact),
                ("2027-03-28T01:45:00Z".to_owned(), CivilRule::Exact),
            ]
        );
        // 02:30 occurs twice on 2027-10-31: only the first (CEST) fires.
        let s = cron("30 2 * * *", berlin());
        let t = s.next_after(at("2027-10-30T12:00:00Z")).unwrap().unwrap();
        assert_eq!(t.at_s, at("2027-10-31T00:30:00Z"));
        assert_eq!(t.rule, CivilRule::Fold);
        let next = s.next_after(t.at_s).unwrap().unwrap();
        assert_eq!(next.at_s, at("2027-11-01T01:30:00Z"));
        // The latest tick through a moment between the two occurrences.
        let t = s
            .latest_through(at("2027-10-31T01:45:00Z"))
            .unwrap()
            .unwrap();
        assert_eq!(t.at_s, at("2027-10-31T00:30:00Z"));
        // One tick per civil day across both changes.
        let s = cron("0 2 * * *", berlin());
        let mut after = at("2027-01-01T00:00:00Z");
        let mut days = 0;
        while let Some(t) = s.next_after(after).unwrap() {
            if t.at_s >= at("2027-12-31T00:00:00Z") {
                break;
            }
            days += 1;
            after = t.at_s;
        }
        assert_eq!(days, 364);
    }

    #[test]
    fn every_is_on_the_utc_axis_and_ignores_civil_time() {
        let s = Schedule {
            spec: Spec::Every { interval_s: 3600 },
            offsets: berlin(),
        };
        let mut after = at("2027-10-30T23:30:00Z");
        let mut ticks = Vec::new();
        for _ in 0..4 {
            let t = s.next_after(after).unwrap().unwrap();
            ticks.push(t.at_s);
            after = t.at_s;
        }
        let hours: Vec<i64> = ticks.windows(2).map(|w| w[1] - w[0]).collect();
        assert_eq!(hours, vec![3600, 3600, 3600]);
        assert_eq!(ticks[0], at("2027-10-31T00:00:00Z"));
        assert_eq!(
            s.latest_through(at("2027-10-31T00:59:59Z"))
                .unwrap()
                .unwrap()
                .at_s,
            ticks[0]
        );
    }

    #[test]
    fn the_horizon_is_an_error_not_a_guess() {
        let s = cron("0 2 * * *", berlin());
        assert_eq!(
            s.next_after(at("2027-12-31T12:00:00Z")),
            Err(TickError::Horizon)
        );
        assert_eq!(
            s.next_after(at("2026-06-01T00:00:00Z")),
            Err(TickError::Horizon)
        );
        assert!(Offsets::table(vec![]).is_err());
        assert!(Offsets::table(vec![(0, 10, 0), (11, 20, 0)]).is_err());
    }
}
