//! Finite local-civil slots. This shape grants no calendar or registry authority.
use super::{Error, Limits, Value, admit, asset, time::seconds};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LocalGrain {
    Hour,
    Day,
    Month,
}

/// The local midnight that starts a week. No implicit ISO default.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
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
    /// Weekday residue on the civil epoch-day axis (1970-01-01 was Thursday).
    pub fn epoch_day_offset(self) -> i64 {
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

impl LocalGrain {
    /// Fixed local-clock widths only; a month has no constant width.
    pub fn fixed_seconds(self) -> Option<i64> {
        match self {
            Self::Hour => Some(3600),
            Self::Day => Some(86400),
            Self::Month => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Hour => "HOUR",
            Self::Day => "DAY",
            Self::Month => "MONTH",
        }
    }
}

/// Half-open local-clock range, not a fixed elapsed UTC duration. The containing
/// slot is always included; preceding slots need not have existing partitions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LocalWindow {
    start: i64,
    end: i64,
}

impl LocalWindow {
    /// The half-open civil week containing `anchor` (local epoch seconds).
    /// This is a data-only constructor, not a wire grain or schedule rule.
    pub fn containing_week(week_start: WeekStart, anchor: i64) -> Result<Self, Error> {
        const DAY: i128 = 86400;
        let weekday_from_epoch = i128::from(week_start.epoch_day_offset());
        let day = i128::from(anchor).div_euclid(DAY);
        let start = (day - (day - weekday_from_epoch).rem_euclid(7)) * DAY;
        Ok(Self {
            start: start.try_into().map_err(|_| Error("INVALID_TIME_WINDOW"))?,
            end: (start + 7 * DAY)
                .try_into()
                .map_err(|_| Error("INVALID_TIME_WINDOW"))?,
        })
    }

    pub fn containing(grain: LocalGrain, anchor: i64, preceding: i64) -> Result<Self, Error> {
        if preceding < 0 {
            return Err(Error("INVALID_TIME_WINDOW"));
        }
        let (start, end) = if let Some(width) = grain.fixed_seconds() {
            let width = i128::from(width);
            let aligned = i128::from(anchor).div_euclid(width) * width;
            (aligned - i128::from(preceding) * width, aligned + width)
        } else {
            use crate::calendar::civil::{month_start, year_month};
            let (year, month) = year_month(anchor);
            let index = year * 12 + i128::from(month) - 1;
            (
                month_start(index - i128::from(preceding)),
                month_start(index + 1),
            )
        };
        Ok(Self {
            start: start.try_into().map_err(|_| Error("INVALID_TIME_WINDOW"))?,
            end: end.try_into().map_err(|_| Error("INVALID_TIME_WINDOW"))?,
        })
    }

    pub fn start(self) -> i64 {
        self.start
    }

    pub fn end(self) -> i64 {
        self.end
    }
}

pub struct TimeWindowQuery<'a> {
    pub axis_binding_id: &'a str,
    pub grain: LocalGrain,
    pub anchor_local_seconds: i64,
    pub preceding_grains: i64,
    pub window: LocalWindow,
}

impl<'a> TimeWindowQuery<'a> {
    pub fn parse(
        input: &'a Value,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        charge(1)?;
        crate::value::exact_fields(
            input
                .as_object()
                .ok_or(Error("INVALID_TIME_WINDOW_QUERY"))?,
            &[
                "axis_binding_id",
                "grain",
                "anchor_local_seconds",
                "preceding_grains",
            ],
        )?;
        let text = |name| {
            input[name]
                .as_str()
                .ok_or(Error("INVALID_TIME_WINDOW_QUERY"))
        };
        let id = text("axis_binding_id")?;
        let grain = text("grain")?;
        let anchor = text("anchor_local_seconds")?;
        let preceding = text("preceding_grains")?;
        let work = [id, grain, anchor, preceding]
            .iter()
            .try_fold(128usize, |n, s| {
                s.len()
                    .checked_mul(2)
                    .and_then(|size| n.checked_add(size))
                    .ok_or(Error("RESOURCE_LIMIT"))
            })?;
        charge(work)?;
        admit(input, 5, 1, limits)?;
        asset::content_ref(id, "partition_time_axis")?;
        let grain = match grain {
            "HOUR" => LocalGrain::Hour,
            "DAY" => LocalGrain::Day,
            "MONTH" => {
                // Constant arithmetic bound, not a per-month allowance. No
                // iteration or allocation depends on preceding_grains.
                charge(256)?;
                LocalGrain::Month
            }
            _ => return Err(Error("INVALID_TIME_WINDOW_GRAIN")),
        };
        let anchor = seconds(anchor)?;
        let preceding = seconds(preceding)?;
        let window = LocalWindow::containing(grain, anchor, preceding)?;
        Ok(Self {
            axis_binding_id: id,
            grain,
            anchor_local_seconds: anchor,
            preceding_grains: preceding,
            window,
        })
    }
}
