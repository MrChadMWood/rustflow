//! Time domains: hour, day, week and month partitions over a pinned offset
//! table.
//!
//! - **Day, week, month** windows are half-open UTC intervals between two
//!   civil boundaries, each resolved by [`Offsets::resolve`]: a boundary in a
//!   gap is the end of the gap, one in a fold is its first occurrence (the
//!   schedule rule). So days have 23, 24 or 25 hours, months are never a
//!   fixed length, and a civil day skipped entirely has no partition.
//! - **Hours** are the maximal UTC intervals in which the civil hour (after
//!   `offset_s`) and the UTC offset are both constant. A repeated civil hour
//!   is two partitions, a skipped hour is none, a half-hour shift gives one
//!   short partition.
//! - A window or key that needs the offset table past its ends is
//!   [`Code::Horizon`], never extrapolated.

use super::{
    diagnostic::{Code, Diagnostic, Error, fail},
    key,
};
use crate::tick::{CivilRule, Offsets, TickError, civil_from_days, days_from_civil};
use flow_model::calendar::PinnedCalendar;
use serde::{Deserialize, Serialize};

/// A time grain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Grain {
    Hour,
    Day,
    Week,
    Month,
}

impl Grain {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Hour => "hour",
            Self::Day => "day",
            Self::Week => "week",
            Self::Month => "month",
        }
    }
}

/// The civil day a week starts on. Required for weekly domains: there is
/// no ISO default.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WeekStart {
    Monday,
    Tuesday,
    Wednesday,
    Thursday,
    Friday,
    Saturday,
    Sunday,
}

impl WeekStart {
    /// The epoch day (from 1970-01-01, a Thursday) of the first such day.
    fn epoch_day(self) -> i64 {
        match self {
            Self::Thursday => 0,
            Self::Friday => 1,
            Self::Saturday => 2,
            Self::Sunday => 3,
            Self::Monday => 4,
            Self::Tuesday => 5,
            Self::Wednesday => 6,
        }
    }
}

/// A time domain's definition (its key space, without the offset table).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimeSpec {
    pub grain: Grain,
    pub timezone: String,
    /// Where a period starts after its civil boundary, in seconds: minutes
    /// past the hour for `hour` (below 3600), the time of day otherwise
    /// (below 86400; a day starting 06:00 is 21600). Whole minutes.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub offset_s: i64,
    #[serde(
        default,
        rename = "week-start",
        skip_serializing_if = "Option::is_none"
    )]
    pub week_start: Option<WeekStart>,
    /// The month anchor day, 1 to 31, clamped to each month's last day.
    /// Monthly only; absent means 1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub day: Option<u8>,
}

fn is_zero(value: &i64) -> bool {
    *value == 0
}

impl TimeSpec {
    pub fn new(grain: Grain, timezone: &str) -> Self {
        Self {
            grain,
            timezone: timezone.to_owned(),
            offset_s: 0,
            week_start: None,
            day: None,
        }
    }

    /// The checks that need no offset table: a timezone, the offset in
    /// whole minutes below one period of the grain below, `week-start`
    /// exactly for weekly and `day` (1 to 31) only for monthly domains.
    pub fn check(&self) -> Result<(), Diagnostic> {
        if self.timezone.is_empty() {
            return Err(invalid("a time domain needs a timezone"));
        }
        let limit = if self.grain == Grain::Hour {
            3600
        } else {
            86_400
        };
        if !(0..limit).contains(&self.offset_s) || self.offset_s % 60 != 0 {
            return Err(invalid(format!(
                "offset must be whole minutes from 0 below {limit} seconds for a {} domain",
                self.grain.as_str()
            )));
        }
        match (self.grain, self.week_start) {
            (Grain::Week, None) => return Err(invalid("a weekly domain needs week-start")),
            (Grain::Week, Some(_)) | (_, None) => (),
            (_, Some(_)) => return Err(invalid("week-start is for weekly domains only")),
        }
        match (self.grain, self.day) {
            (Grain::Month, Some(day)) if !(1..=31).contains(&day) => {
                Err(invalid("a month day is 1 to 31"))
            }
            (Grain::Month, _) | (_, None) => Ok(()),
            (_, Some(_)) => Err(invalid("day is for monthly domains only")),
        }
    }
}

/// A half-open UTC interval in Unix seconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Window {
    pub start_s: i64,
    pub end_s: i64,
}

impl Window {
    pub fn is_empty(self) -> bool {
        self.start_s >= self.end_s
    }

    pub fn intersects(self, other: Window) -> bool {
        self.start_s < other.end_s && other.start_s < self.end_s
    }
}

/// A time domain: a definition and its pinned offset table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimeDomain {
    spec: TimeSpec,
    /// Adjacent intervals with equal offsets merged.
    offsets: Offsets,
}

/// The most steps a window mapping may shift or widen by.
pub const MAX_WINDOW_STEPS: i64 = 10_000;

/// Bound on corrections when locating a civil period.
const LOCATE_STEPS: usize = 8;

fn horizon<T>(what: &str) -> Result<T, Error> {
    fail(
        Code::Horizon,
        format!("{what} is outside the pinned calendar horizon"),
    )
}

fn invalid(message: impl Into<String>) -> Diagnostic {
    Diagnostic::new(Code::DomainInvalid, message)
}

impl TimeDomain {
    /// A checked time domain. `Offsets::Fixed` is accepted only for `UTC`.
    pub fn new(spec: TimeSpec, offsets: Offsets) -> Result<Self, Diagnostic> {
        spec.check()?;
        let offsets = match offsets {
            Offsets::Fixed if spec.timezone != "UTC" => {
                return Err(invalid(format!(
                    "timezone {} needs a pinned offset table",
                    spec.timezone
                )));
            }
            Offsets::Fixed => Offsets::Fixed,
            Offsets::Table(intervals) => {
                let mut merged: Vec<(i64, i64, i32)> = Vec::with_capacity(intervals.len());
                for interval in intervals {
                    match merged.last_mut() {
                        Some(last) if last.2 == interval.2 && last.1 == interval.0 => {
                            last.1 = interval.1
                        }
                        _ => merged.push(interval),
                    }
                }
                Offsets::table(merged).map_err(invalid)?
            }
        };
        if spec.grain == Grain::Hour
            && let Offsets::Table(intervals) = &offsets
            && intervals
                .iter()
                .any(|(start, end, offset)| start % 60 != 0 || end % 60 != 0 || offset % 60 != 0)
        {
            return Err(invalid(
                "an hourly domain needs whole-minute offsets and transitions in its horizon",
            ));
        }
        Ok(Self { spec, offsets })
    }

    /// A time domain over a pinned calendar's offset table.
    pub fn from_calendar(spec: TimeSpec, calendar: &PinnedCalendar) -> Result<Self, Diagnostic> {
        let intervals = calendar
            .intervals()
            .iter()
            .map(|interval| {
                (
                    interval.start_utc,
                    interval.end_utc,
                    interval.offset_seconds,
                )
            })
            .collect();
        let offsets = Offsets::table(intervals).map_err(invalid)?;
        Self::new(spec, offsets)
    }

    pub fn spec(&self) -> &TimeSpec {
        &self.spec
    }

    pub fn grain(&self) -> Grain {
        self.spec.grain
    }

    /// The merged offset table.
    pub fn offsets(&self) -> &Offsets {
        &self.offsets
    }

    /// The UTC horizon `[start, end)` of the table; `None` for fixed UTC.
    pub fn horizon(&self) -> Option<(i64, i64)> {
        match &self.offsets {
            Offsets::Fixed => None,
            Offsets::Table(intervals) => Some((intervals[0].0, intervals[intervals.len() - 1].1)),
        }
    }

    /// Identity needs equal key spaces: equal definitions and offsets.
    pub fn same_key_space(&self, other: &TimeDomain) -> bool {
        self == other
    }

    /// The canonical key and window of `key`; refuses malformed keys, keys
    /// that are not a period start, and skipped civil periods.
    pub fn window(&self, key: &str) -> Result<Window, Error> {
        match self.spec.grain {
            Grain::Hour => {
                let Some(start) = key::parse_hour(key) else {
                    return self.bad_key(key);
                };
                let window = self.hour_containing(start)?;
                if window.start_s != start {
                    return fail(
                        Code::KeyInvalid,
                        format!("{key} does not start an hour partition"),
                    );
                }
                Ok(window)
            }
            _ => {
                let index = self.civil_index(key)?;
                let window = self.civil_window(index)?;
                if window.is_empty() {
                    return fail(
                        Code::KeyInvalid,
                        format!("{key} has no time in {}", self.spec.timezone),
                    );
                }
                Ok(window)
            }
        }
    }

    /// The partition containing UTC second `at_s`.
    pub fn containing(&self, at_s: i64) -> Result<(String, Window), Error> {
        match self.spec.grain {
            Grain::Hour => {
                let window = self.hour_containing(at_s)?;
                Ok((self.hour_key(window)?, window))
            }
            _ => {
                let offset = self.offset_at(at_s)?;
                let mut index = self.naive_index(at_s + i64::from(offset));
                for _ in 0..LOCATE_STEPS {
                    let window = self.civil_window(index)?;
                    if at_s < window.start_s {
                        index -= 1;
                    } else if at_s >= window.end_s {
                        index += 1;
                    } else {
                        return Ok((self.civil_key(index)?, window));
                    }
                }
                fail(
                    Code::Horizon,
                    format!("no partition located at {at_s} within the pinned calendar"),
                )
            }
        }
    }

    /// The partition after `key`.
    pub fn next(&self, key: &str) -> Result<(String, Window), Error> {
        self.shift(key, 1)
    }

    /// The previous calendar partition (`slices::previous` in the design).
    pub fn previous(&self, key: &str) -> Result<(String, Window), Error> {
        self.shift(key, -1)
    }

    /// The partition `by` partitions after (`by < 0`: before) `key`.
    /// Skipped civil periods are not counted. `|by|` is at most
    /// [`MAX_WINDOW_STEPS`].
    pub fn shift(&self, key: &str, by: i64) -> Result<(String, Window), Error> {
        let window = self.window(key)?;
        self.shift_window(key, window, by)
    }

    fn shift_window(&self, key: &str, window: Window, by: i64) -> Result<(String, Window), Error> {
        if by.abs() > MAX_WINDOW_STEPS {
            return fail(
                Code::MappingUnresolved,
                format!("a shift of {by} exceeds {MAX_WINDOW_STEPS} partitions"),
            );
        }
        match self.spec.grain {
            Grain::Hour => {
                let mut window = window;
                for _ in 0..by.abs() {
                    window = if by > 0 {
                        self.hour_containing(window.end_s)?
                    } else {
                        self.hour_containing(window.start_s - 1)?
                    };
                }
                Ok((self.hour_key(window)?, window))
            }
            _ => {
                let step = by.signum();
                let mut index = self.civil_index(key)?;
                let mut left = by.abs();
                let mut skipped = 0;
                let mut window = window;
                while left > 0 {
                    index += step;
                    window = self.civil_window(index)?;
                    if window.is_empty() {
                        skipped += 1;
                        if skipped > LOCATE_STEPS {
                            return horizon("a run of skipped periods");
                        }
                    } else {
                        left -= 1;
                    }
                }
                Ok((self.civil_key(index)?, window))
            }
        }
    }

    /// The first partition starting at or after `at_s`.
    pub fn first_at_or_after(&self, at_s: i64) -> Result<(String, Window), Error> {
        let mut probe = at_s;
        for _ in 0..LOCATE_STEPS {
            match self.containing(probe) {
                Ok((key, window)) if window.start_s >= at_s => return Ok((key, window)),
                Ok((key, window)) => return self.shift_window(&key, window, 1),
                // The period holding `at_s` reaches before the table: try
                // the instant the table's first full period may start.
                Err(error) if error.code() == Some(Code::Horizon) => {
                    probe = probe.saturating_add(match self.spec.grain {
                        Grain::Hour => 3600,
                        Grain::Day => 86_400,
                        Grain::Week => 7 * 86_400,
                        Grain::Month => 31 * 86_400,
                    })
                }
                Err(error) => return Err(error),
            }
        }
        horizon("the first partition")
    }

    fn bad_key<T>(&self, key: &str) -> Result<T, Error> {
        let shape = match self.spec.grain {
            Grain::Hour => "YYYY-MM-DDTHH:MMZ (UTC)",
            Grain::Day | Grain::Week => "YYYY-MM-DD",
            Grain::Month => "YYYY-MM",
        };
        fail(
            Code::KeyInvalid,
            format!(
                "{key:?} is not a {} key ({shape})",
                self.spec.grain.as_str()
            ),
        )
    }

    fn offset_at(&self, at_s: i64) -> Result<i32, Error> {
        self.offsets
            .offset_at(at_s)
            .or_else(|_| horizon(&format!("instant {at_s}")))
    }

    fn resolve(&self, local: i64) -> Result<i64, Error> {
        match self.offsets.resolve(local) {
            Ok((at, CivilRule::Exact | CivilRule::Gap | CivilRule::Fold)) => Ok(at),
            Err(TickError::Horizon) => horizon(&format!("civil second {local}")),
        }
    }

    fn hour_key(&self, window: Window) -> Result<String, Error> {
        key::format_hour(window.start_s).map_or_else(|| horizon("the hour key"), Ok)
    }

    /// The hour partition holding `at_s`: the civil hour bucket of its
    /// offset segment, cut at the segment's ends.
    fn hour_containing(&self, at_s: i64) -> Result<Window, Error> {
        let (segment_start, segment_end, offset, first, last) = match &self.offsets {
            Offsets::Fixed => (i64::MIN, i64::MAX, 0, false, false),
            Offsets::Table(intervals) => {
                let index = intervals.partition_point(|(_, end, _)| *end <= at_s);
                match intervals.get(index) {
                    Some((start, end, offset)) if *start <= at_s => (
                        *start,
                        *end,
                        *offset,
                        index == 0,
                        index + 1 == intervals.len(),
                    ),
                    _ => return horizon(&format!("instant {at_s}")),
                }
            }
        };
        let shift = self.spec.offset_s - i64::from(offset);
        let natural_start = (at_s - shift).div_euclid(3600) * 3600 + shift;
        let natural_end = natural_start + 3600;
        if (first && natural_start < segment_start) || (last && natural_end > segment_end) {
            return horizon(&format!("the hour holding {at_s}"));
        }
        Ok(Window {
            start_s: natural_start.max(segment_start),
            end_s: natural_end.min(segment_end),
        })
    }

    fn week_day(&self) -> i64 {
        self.spec.week_start.map_or(0, WeekStart::epoch_day)
    }

    fn month_anchor(&self, year: i64, month: u32) -> u32 {
        u32::from(self.spec.day.unwrap_or(1)).min(key::month_days(year, month))
    }

    /// The civil second a civil period starts.
    fn local_start(&self, index: i64) -> i64 {
        let day = match self.spec.grain {
            Grain::Day => index,
            Grain::Week => index * 7 + self.week_day(),
            Grain::Month => {
                let (year, month) = (index.div_euclid(12), index.rem_euclid(12) as u32 + 1);
                days_from_civil(year, month, self.month_anchor(year, month))
            }
            Grain::Hour => unreachable!("hours are not civil periods"),
        };
        day * 86_400 + self.spec.offset_s
    }

    /// The civil period holding civil second `local`.
    fn naive_index(&self, local: i64) -> i64 {
        let day = (local - self.spec.offset_s).div_euclid(86_400);
        match self.spec.grain {
            Grain::Day => day,
            Grain::Week => (day - self.week_day()).div_euclid(7),
            Grain::Month => {
                let (year, month, of_month) = civil_from_days(day);
                let index = year * 12 + i64::from(month) - 1;
                index - i64::from(of_month < self.month_anchor(year, month))
            }
            Grain::Hour => unreachable!("hours are not civil periods"),
        }
    }

    fn civil_window(&self, index: i64) -> Result<Window, Error> {
        Ok(Window {
            start_s: self.resolve(self.local_start(index))?,
            end_s: self.resolve(self.local_start(index + 1))?,
        })
    }

    fn civil_key(&self, index: i64) -> Result<String, Error> {
        let text = match self.spec.grain {
            Grain::Day => key::format_date(index),
            Grain::Week => key::format_date(index * 7 + self.week_day()),
            Grain::Month => key::format_month(index),
            Grain::Hour => unreachable!("hours are not civil periods"),
        };
        text.map_or_else(|| horizon("the period key"), Ok)
    }

    fn civil_index(&self, text: &str) -> Result<i64, Error> {
        let index = match self.spec.grain {
            Grain::Day => key::parse_date(text),
            Grain::Week => key::parse_date(text).and_then(|day| {
                let from = day - self.week_day();
                (from.rem_euclid(7) == 0).then_some(from.div_euclid(7))
            }),
            Grain::Month => key::parse_month(text),
            Grain::Hour => unreachable!("hours are not civil periods"),
        };
        index.map_or_else(|| self.bad_key(text), Ok)
    }
}
