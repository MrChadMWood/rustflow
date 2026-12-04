//! Data-only compilation of a finite sparse daily → weekly relation.
use flow_model::{
    Error, Limits,
    calendar::PinnedCalendar,
    partition::{
        MappingRelation, PinnedSpace, RelationBuilder,
        time::{TimeAxisFields, utc_value},
        window::{LocalGrain, LocalWindow, WeekStart},
    },
};
use std::collections::BTreeMap;

/// Each endpoint must be one time axis of UTC instants in an exact space.
pub struct Endpoint<'a> {
    pub space: &'a PinnedSpace,
    pub time: TimeAxisFields<'a>,
}

struct Week {
    daily_starts: [i64; 7],
    end_utc: i64,
    index: usize,
}

/// Map only declared daily members to declared weekly members, under the same
/// exact explicit-transition calendar contract. Target keys must name week
/// starts. A source key inside a selected week must name one of its daily
/// starts; unlisted days are not synthesized, even for an entirely empty week.
/// Does not prove dense coverage, materialization, registration, or admission.
pub fn sparse_daily_to_weekly(
    daily: Endpoint<'_>,
    weekly: Endpoint<'_>,
    week_start: WeekStart,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<MappingRelation, Error> {
    limits.validate()?;
    if daily.space.space().axes.len() != 1 || weekly.space.space().axes.len() != 1 {
        return Err(Error("EXPECTED_SINGLE_TIME_AXIS"));
    }
    // Both endpoints use the same compiler mode. Exact source and horizon
    // equality imply the same contract, but not the same space membership.
    charge(daily.time.source_hex().len() + 1)?;
    if daily.time.horizon() != weekly.time.horizon()
        || daily.time.source_hex() != weekly.time.source_hex()
    {
        return Err(Error("WEEKLY_CALENDAR_MISMATCH"));
    }
    let calendar = daily.time.compile(daily.space, limits, charge)?;
    weekly.time.validate_membership(weekly.space, charge)?;

    let mut weeks = BTreeMap::new();
    let weekly_axis = weekly.time.axis();
    for (index, member) in weekly.space.space().members.iter().enumerate() {
        charge(weekly_axis.len() + 1)?;
        let instant = utc_value(&member[weekly_axis], charge)?;
        let intervals = calendar.intervals();
        charge(search_work(intervals.len()))?;
        let segment = intervals.partition_point(|interval| interval.end_utc <= instant);
        let offset = intervals
            .get(segment)
            .ok_or(Error("CALENDAR_HORIZON_UNPROVEN"))?
            .offset_seconds;
        let local = instant
            .checked_add(i64::from(offset))
            .ok_or(Error("INVALID_TIME_WINDOW"))?;
        let window = LocalWindow::containing_week(week_start, local)?;
        if local != window.start() {
            return Err(Error("EXPECTED_WEEK_START"));
        }
        let week = resolve_week(&calendar, window, index, limits, charge)?;
        if instant != week.daily_starts[0] {
            return Err(Error("EXPECTED_WEEK_START"));
        }
        if weeks.len() >= limits.nodes / 9
            || weeks.len() >= limits.bytes / std::mem::size_of::<(i64, Week)>()
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        charge(search_work(weeks.len()) + std::mem::size_of::<(i64, Week)>())?;
        weeks.insert(instant, week);
    }

    charge(daily.space.id().len() + weekly.space.id().len() + 128)?;
    let mut relation = RelationBuilder::new(daily.space, weekly.space, limits)?;
    let daily_axis = daily.time.axis();
    for (index, member) in daily.space.space().members.iter().enumerate() {
        charge(daily_axis.len() + 1)?;
        let instant = utc_value(&member[daily_axis], charge)?;
        charge(search_work(weeks.len()))?;
        if let Some((_, week)) = weeks.range(..=instant).next_back()
            && instant < week.end_utc
        {
            charge(7)?;
            if !week.daily_starts.contains(&instant) {
                return Err(Error("EXPECTED_DAY_START"));
            }
            let position = relation.pairs().len();
            charge(
                relation
                    .copy_work(position)?
                    .checked_add(40)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            // Iteration is already in canonical source-member order and each
            // daily window belongs to at most one disjoint weekly window.
            relation.insert_at(position, (index, week.index))?;
        }
    }
    charge(relation.encoded_bytes())?;
    Ok(relation.finish())
}

fn resolve_week(
    calendar: &PinnedCalendar,
    week: LocalWindow,
    index: usize,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Week, Error> {
    let mut daily_starts = [0; 7];
    let mut local = week.start();
    let mut last_end = None;
    for start in &mut daily_starts {
        let day = LocalWindow::containing(LocalGrain::Day, local, 0)?;
        let intervals = calendar.resolve_local_window_unique_boundaries(day, limits, charge)?;
        let first = intervals.first().ok_or(Error("DISJOINT_CALENDAR_WINDOW"))?;
        if first.start_utc.checked_add(i64::from(first.offset_seconds)) != Some(day.start()) {
            return Err(Error("DISJOINT_CALENDAR_WINDOW"));
        }
        *start = first.start_utc;
        for interval in intervals {
            charge(1)?;
            if last_end.is_some_and(|end| end != interval.start_utc) {
                return Err(Error("DISJOINT_CALENDAR_WINDOW"));
            }
            last_end = Some(interval.end_utc);
        }
        local = day.end();
    }
    Ok(Week {
        daily_starts,
        end_utc: last_end.ok_or(Error("DISJOINT_CALENDAR_WINDOW"))?,
        index,
    })
}

fn search_work(len: usize) -> usize {
    // Conservative comparison allowance for the slice and B-tree searches.
    (len.max(1).ilog2() as usize + 1) * 16
}
