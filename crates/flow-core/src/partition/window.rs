//! Sparse local-civil window selection, not tuple generation or completeness.
use flow_model::{
    Error, Limits,
    calendar::OffsetInterval,
    partition::{PartitionSubset, PinnedSpace, SubsetBuilder, time::utc_value},
};

/// Intervals are a pure predicate, not calendar evidence. Native callers must
/// compile the exact registered binding and resolve its entire window first.
pub fn select(
    space: &PinnedSpace,
    axis: &str,
    intervals: &[OffsetInterval],
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<PartitionSubset, Error> {
    limits.validate()?;
    charge(axis.len().checked_add(128).ok_or(Error("RESOURCE_LIMIT"))?)?;
    flow_model::asset::identifier(axis, limits)?;
    let mut found = false;
    for candidate in &space.space().axes {
        charge(axis.len() + candidate.len())?;
        found |= candidate == axis;
    }
    if !found {
        return Err(Error("TIME_AXIS_NOT_IN_SPACE"));
    }
    let mut previous_end = None;
    for interval in intervals {
        charge(1)?;
        if interval.start_utc >= interval.end_utc
            || previous_end.is_some_and(|end| end > interval.start_utc)
        {
            return Err(Error("INVALID_TIME_WINDOW_INTERVALS"));
        }
        previous_end = Some(interval.end_utc);
    }
    charge(space.id().len() + 3)?;
    let mut subset = SubsetBuilder::new(space, limits)?;
    for (index, member) in space.space().members.iter().enumerate() {
        charge(axis.len() + 1)?;
        let utc = utc_value(
            member.get(axis).ok_or(Error("INVALID_TIME_AXIS_VALUE"))?,
            charge,
        )?;
        let mut selected = false;
        for interval in intervals {
            charge(1)?;
            if interval.start_utc <= utc && utc < interval.end_utc {
                selected = true;
                break;
            }
        }
        if selected {
            let position = subset.members().len();
            let digits = if index == 0 {
                1
            } else {
                index.ilog10() as usize + 1
            };
            charge(
                subset
                    .copy_work(position)?
                    .checked_add(digits + 4)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            subset.insert_at(position, index)?;
        }
    }
    charge(subset.encoded_bytes() + space.id().len())?;
    Ok(subset.finish())
}
