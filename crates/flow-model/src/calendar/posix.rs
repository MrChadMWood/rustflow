//! Finite POSIX TZ footer semantics, without ambient time-zone lookup.
//! Parsing/compilation grants no TZif registration, identity or native authority.
//! The legacy TZif API does not enable these rules. The opt-in compiler supplies
//! a separate semantic identity; native TIME2 callers select that API explicitly.
use super::{OffsetInterval, admit_interval};
use crate::{Error, Limits};

#[derive(Clone, Copy, Debug)]
enum Day {
    Julian(u16),
    Ordinal(u16),
    MonthWeekday { month: u8, week: u8, weekday: u8 },
}

#[derive(Clone, Copy, Debug)]
struct Transition {
    day: Day,
    seconds: i32,
}

/// Validated portable rule content only. Offsets use UTC-to-local sign, unlike
/// the POSIX wire spelling. Daylight transitions use the pre-transition offset.
#[derive(Clone, Copy, Debug)]
pub struct PosixTimeZone {
    standard_offset: i32,
    daylight: Option<(i32, Transition, Transition)>,
}

struct Parser<'a, F> {
    bytes: &'a [u8],
    at: usize,
    extended: bool,
    integer_digits: usize,
    charge: &'a mut F,
}

impl<F: FnMut(usize) -> Result<(), Error>> Parser<'_, F> {
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.at).copied()
    }

    fn take(&mut self) -> Result<u8, Error> {
        (self.charge)(1)?;
        let value = self.peek().ok_or(Error("INVALID_POSIX_TIME_ZONE"))?;
        self.at += 1;
        Ok(value)
    }

    fn expect(&mut self, expected: u8) -> Result<(), Error> {
        if self.take()? != expected {
            return Err(Error("INVALID_POSIX_TIME_ZONE"));
        }
        Ok(())
    }

    fn number(&mut self, maximum: i32) -> Result<i32, Error> {
        let start = self.at;
        let mut value = 0i32;
        while self.peek().is_some_and(|byte| byte.is_ascii_digit()) {
            if self.at - start >= self.integer_digits {
                return Err(Error("RESOURCE_LIMIT"));
            }
            if self.at - start > maximum.ilog10() as usize {
                return Err(Error("INVALID_POSIX_TIME_ZONE"));
            }
            let digit = i32::from(self.take()? - b'0');
            value = value
                .checked_mul(10)
                .and_then(|n| n.checked_add(digit))
                .filter(|n| *n <= maximum)
                .ok_or(Error("INVALID_POSIX_TIME_ZONE"))?;
        }
        if self.at == start {
            return Err(Error("INVALID_POSIX_TIME_ZONE"));
        }
        Ok(value)
    }

    fn name(&mut self) -> Result<(), Error> {
        let quoted = self.peek() == Some(b'<');
        if quoted {
            self.take()?;
        }
        let start = self.at;
        while self.peek().is_some_and(|byte| {
            byte.is_ascii_alphabetic()
                || (quoted && (byte.is_ascii_digit() || matches!(byte, b'+' | b'-')))
        }) {
            self.take()?;
        }
        if self.at - start < 3 {
            return Err(Error("INVALID_POSIX_TIME_ZONE"));
        }
        if quoted {
            self.expect(b'>')?;
        }
        Ok(())
    }

    fn clock(&mut self, transition: bool) -> Result<i32, Error> {
        let signed = matches!(self.peek(), Some(b'+' | b'-'));
        if transition && signed && !self.extended {
            return Err(Error("INVALID_POSIX_TIME_ZONE"));
        }
        let sign = match self.peek() {
            Some(b'-') => {
                self.take()?;
                -1
            }
            Some(b'+') => {
                self.take()?;
                1
            }
            _ => 1,
        };
        let hours = self.number(if transition && self.extended { 167 } else { 24 })?;
        let mut seconds = hours * 3600;
        if self.peek() == Some(b':') {
            self.take()?;
            seconds += self.number(59)? * 60;
            if self.peek() == Some(b':') {
                self.take()?;
                seconds += self.number(59)?;
            }
        }
        Ok(sign * seconds)
    }

    fn transition(&mut self) -> Result<Transition, Error> {
        let day = match self.peek() {
            Some(b'M') => {
                self.take()?;
                let month = self.number(12)? as u8;
                self.expect(b'.')?;
                let week = self.number(5)? as u8;
                self.expect(b'.')?;
                let weekday = self.number(6)? as u8;
                if month == 0 || week == 0 {
                    return Err(Error("INVALID_POSIX_TIME_ZONE"));
                }
                Day::MonthWeekday {
                    month,
                    week,
                    weekday,
                }
            }
            Some(b'J') => {
                self.take()?;
                let value = self.number(365)? as u16;
                if value == 0 {
                    return Err(Error("INVALID_POSIX_TIME_ZONE"));
                }
                Day::Julian(value)
            }
            _ => Day::Ordinal(self.number(365)? as u16),
        };
        let seconds = if self.peek() == Some(b'/') {
            self.take()?;
            self.clock(true)?
        } else {
            7200
        };
        Ok(Transition { day, seconds })
    }
}

impl PosixTimeZone {
    /// Parse a TZif version-2 or version-3 footer's inner ASCII text. DST without
    /// explicit start/end rules refuses: there is no host-default rule lookup.
    pub fn parse(
        text: &str,
        tzif_version: u8,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        limits.validate()?;
        if text.len() > limits.bytes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        charge(text.len())?;
        if !matches!(tzif_version, b'2' | b'3') {
            return Err(Error("UNSUPPORTED_TZIF_VERSION"));
        }
        let mut parser = Parser {
            bytes: text.as_bytes(),
            at: 0,
            extended: tzif_version == b'3',
            integer_digits: limits.integer_digits,
            charge,
        };
        parser.name()?;
        let standard_offset = -parser.clock(false)?;
        if parser.peek().is_none() {
            return Ok(Self {
                standard_offset,
                daylight: None,
            });
        }
        parser.name()?;
        let daylight_offset = if parser.peek() == Some(b',') {
            standard_offset + 3600
        } else {
            -parser.clock(false)?
        };
        parser.expect(b',')?;
        let start = parser.transition()?;
        parser.expect(b',')?;
        let end = parser.transition()?;
        if parser.peek().is_some() {
            return Err(Error("INVALID_POSIX_TIME_ZONE"));
        }
        Ok(Self {
            standard_offset,
            daylight: Some((daylight_offset, start, end)),
        })
    }

    /// Compile only the requested finite UTC horizon. Limits and callbacks bound
    /// the entire operation, including year expansion, allocation and sorting.
    pub fn compile(
        &self,
        start_utc: i64,
        end_utc: i64,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Vec<OffsetInterval>, Error> {
        let mut output = Vec::new();
        self.append(start_utc, end_utc, limits, charge, &mut output)?;
        Ok(output)
    }

    pub(super) fn offset_bounds(&self) -> (i32, i32) {
        let daylight = self
            .daylight
            .map(|(offset, _, _)| offset)
            .unwrap_or(self.standard_offset);
        (
            self.standard_offset.min(daylight),
            self.standard_offset.max(daylight),
        )
    }

    // The parent builds one private calendar candidate. Appending directly keeps
    // its explicit and generated intervals under ONE aggregate storage bound.
    pub(super) fn append(
        &self,
        start_utc: i64,
        end_utc: i64,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
        output: &mut Vec<OffsetInterval>,
    ) -> Result<(), Error> {
        limits.validate()?;
        charge(1)?;
        if start_utc >= end_utc {
            return Err(Error("INVALID_CALENDAR_HORIZON"));
        }
        let Some((daylight_offset, start, end)) = self.daylight else {
            admit_interval(
                output,
                OffsetInterval {
                    start_utc,
                    end_utc,
                    offset_seconds: self.standard_offset,
                },
                limits,
                charge,
            )?;
            return Ok(());
        };
        // A transition plus its pre-transition offset spills by under ten days.
        // Adjacent years cover
        // both that spill and the southern-hemisphere state at the lower bound.
        let first_year = year_at(start_utc) - 1;
        let last_year = year_at(end_utc - 1) + 1;
        let count: usize = ((last_year - first_year + 1) * 2)
            .try_into()
            .map_err(|_| Error("RESOURCE_LIMIT"))?;
        if count > limits.nodes || count > limits.bytes / std::mem::size_of::<(i128, i32)>() {
            return Err(Error("RESOURCE_LIMIT"));
        }
        charge(
            count
                .checked_mul(std::mem::size_of::<(i128, i32)>())
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let mut events = Vec::with_capacity(count);
        for year in first_year..=last_year {
            charge(2)?;
            events.push((instant(year, start, self.standard_offset), daylight_offset));
            events.push((instant(year, end, daylight_offset), self.standard_offset));
        }
        charge(
            count
                .checked_mul(1 + count.max(1).ilog2() as usize)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        events.sort_unstable_by_key(|event| event.0);
        let mut previous = None;
        let mut current = self.standard_offset;
        let mut cursor = start_utc;
        for (time, offset) in events {
            charge(1)?;
            if previous == Some(time) {
                return Err(Error("INVALID_POSIX_TIME_ZONE"));
            }
            previous = Some(time);
            if time <= i128::from(start_utc) {
                current = offset;
            } else if time < i128::from(end_utc) {
                let time = i64::try_from(time).map_err(|_| Error("INVALID_CALENDAR_HORIZON"))?;
                admit_interval(
                    output,
                    OffsetInterval {
                        start_utc: cursor,
                        end_utc: time,
                        offset_seconds: current,
                    },
                    limits,
                    charge,
                )?;
                cursor = time;
                current = offset;
            }
        }
        admit_interval(
            output,
            OffsetInterval {
                start_utc: cursor,
                end_utc,
                offset_seconds: current,
            },
            limits,
            charge,
        )?;
        Ok(())
    }
}

fn leap(year: i128) -> bool {
    year.rem_euclid(4) == 0 && (year.rem_euclid(100) != 0 || year.rem_euclid(400) == 0)
}

// Proleptic Gregorian civil arithmetic in wide integers. No platform date or
// timezone API participates, including for negative epochs and i64 edge seconds.
fn days(year: i128, month: u8, day: u8) -> i128 {
    let year = year - i128::from(month <= 2);
    let era = year.div_euclid(400);
    let y = year - era * 400;
    let m = i128::from(month) + if month > 2 { -3 } else { 9 };
    era * 146097 + y * 365 + y / 4 - y / 100 + (153 * m + 2) / 5 + i128::from(day) - 1 - 719468
}

fn year_at(seconds: i64) -> i128 {
    let z = i128::from(seconds).div_euclid(86400) + 719468;
    let era = z.div_euclid(146097);
    let day = z - era * 146097;
    let y = (day - day / 1460 + day / 36524 - day / 146096) / 365;
    let ordinal = day - (365 * y + y / 4 - y / 100);
    let month = (5 * ordinal + 2) / 153;
    era * 400 + y + i128::from(month >= 10)
}

fn instant(year: i128, transition: Transition, old_offset: i32) -> i128 {
    let day = match transition.day {
        Day::Julian(n) => days(year, 1, 1) + i128::from(n - 1) + i128::from(leap(year) && n >= 60),
        Day::Ordinal(n) => days(year, 1, 1) + i128::from(n),
        Day::MonthWeekday {
            month,
            week,
            weekday,
        } => {
            let first = days(year, month, 1);
            let first_weekday = (first + 4).rem_euclid(7);
            let mut nth =
                1 + (i128::from(weekday) - first_weekday).rem_euclid(7) + i128::from(week - 1) * 7;
            let next = if month == 12 {
                days(year + 1, 1, 1)
            } else {
                days(year, month + 1, 1)
            };
            if first + nth > next {
                nth -= 7;
            }
            first + nth - 1
        }
    };
    day * 86400 + i128::from(transition.seconds) - i128::from(old_offset)
}
