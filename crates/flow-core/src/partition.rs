//! Pure forward/inverse selection over an explicit sparse relation.
//! A membership revision mismatch refuses instead of rebinding old indices.
//! Metered entry points compose with the caller's existing operation meter.
//! Visits, comparisons, buffer shifts/growth and final representation admission
//! are charged before work; coordinate execution remains a separate boundary.
use flow_model::{
    Error, Limits,
    partition::{MappingRelation, PartitionSubset, PinnedSpace, RelationBuilder, SubsetBuilder},
};
pub mod backfill_campaign;
pub mod coverage;
pub mod ports;
pub mod predecessor;
pub mod stable_write;
pub mod weekly;
pub mod window;

/// Revision-local history continuity, not a mutable current-membership decision.
/// Explicit retirement and reactivation are both new immutable declarations.
pub fn validate_membership_successor(
    current: &flow_model::partition::membership::MembershipRevision,
    previous: Option<&flow_model::partition::membership::PinnedMembership>,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    use flow_model::partition::membership::CanonicalAxisSet;
    current.validate_with_meter(limits, charge)?;
    charge(current.axis.len() + 128)?;
    flow_model::asset::identifier(&current.axis, limits)?;
    match (&current.previous_revision_id, previous) {
        (None, None) => (),
        (Some(id), Some(parent)) => {
            charge(
                id.len() + parent.id().len() + parent.revision().axis.len() + current.axis.len(),
            )?;
            if id != parent.id() {
                return Err(Error("PARTITION_MEMBERSHIP_REVISION_MISMATCH"));
            }
            if current.axis != parent.revision().axis
                || current.value_type != parent.revision().value_type
            {
                return Err(Error("PARTITION_MEMBERSHIP_AXIS_MISMATCH"));
            }
        }
        _ => return Err(Error("PARTITION_MEMBERSHIP_REVISION_MISMATCH")),
    }
    let active =
        CanonicalAxisSet::prepare(current.value_type, &current.active_values, limits, charge)?;
    let retired =
        CanonicalAxisSet::prepare(current.value_type, &current.retired_values, limits, charge)?;
    for value in &current.active_values {
        if retired.contains(value, limits, charge)? {
            return Err(Error("OVERLAPPING_AXIS_MEMBERSHIP"));
        }
    }
    if let Some(previous) = previous {
        for value in previous
            .revision()
            .active_values
            .iter()
            .chain(&previous.revision().retired_values)
        {
            if !active.contains(value, limits, charge)?
                && !retired.contains(value, limits, charge)?
            {
                return Err(Error("PARTITION_MEMBERSHIP_HISTORY_LOST"));
            }
        }
    }
    Ok(())
}

pub fn forward(
    relation: &MappingRelation,
    selected: &PartitionSubset,
    source: &PinnedSpace,
    target: &PinnedSpace,
    limits: Limits,
    remaining_work: &mut usize,
) -> Result<PartitionSubset, Error> {
    forward_with_meter(relation, selected, source, target, limits, &mut |amount| {
        consume(remaining_work, amount)
    })
}

pub fn inverse(
    relation: &MappingRelation,
    selected: &PartitionSubset,
    source: &PinnedSpace,
    target: &PinnedSpace,
    limits: Limits,
    remaining_work: &mut usize,
) -> Result<PartitionSubset, Error> {
    inverse_with_meter(relation, selected, source, target, limits, &mut |amount| {
        consume(remaining_work, amount)
    })
}

fn consume(remaining: &mut usize, amount: usize) -> Result<(), Error> {
    *remaining = remaining
        .checked_sub(amount)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    Ok(())
}

pub fn forward_with_meter(
    relation: &MappingRelation,
    selected: &PartitionSubset,
    source: &PinnedSpace,
    target: &PinnedSpace,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<PartitionSubset, Error> {
    traverse(relation, selected, source, target, limits, charge, false)
}

pub fn inverse_with_meter(
    relation: &MappingRelation,
    selected: &PartitionSubset,
    source: &PinnedSpace,
    target: &PinnedSpace,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<PartitionSubset, Error> {
    traverse(relation, selected, source, target, limits, charge, true)
}

fn locate(
    indices: &[usize],
    index: usize,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Result<usize, usize>, Error> {
    let (mut low, mut high) = (0, indices.len());
    while low < high {
        charge(2)?;
        let middle = low + (high - low) / 2;
        match indices[middle].cmp(&index) {
            std::cmp::Ordering::Equal => return Ok(Ok(middle)),
            std::cmp::Ordering::Less => low = middle + 1,
            std::cmp::Ordering::Greater => high = middle,
        }
    }
    Ok(Err(low))
}

fn traverse(
    relation: &MappingRelation,
    selected: &PartitionSubset,
    source: &PinnedSpace,
    target: &PinnedSpace,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
    inverse: bool,
) -> Result<PartitionSubset, Error> {
    charge(1)?;
    limits.validate()?;
    let input = if inverse { target } else { source };
    let output = if inverse { source } else { target };
    charge(source.id().len() + target.id().len() + selected.space_revision_id().len())?;
    if relation.source_space_revision_id() != source.id()
        || relation.target_space_revision_id() != target.id()
        || selected.space_revision_id() != input.id()
    {
        return Err(Error("PARTITION_SPACE_REVISION_MISMATCH"));
    }
    charge(output.id().len() + 3)?;
    let mut result = SubsetBuilder::new(output, limits)?;
    for &(from, to) in relation.pairs() {
        charge(1)?;
        let (from, to) = if inverse { (to, from) } else { (from, to) };
        if locate(selected.member_indices(), from, charge)?.is_ok()
            && let Err(position) = locate(result.members(), to, charge)?
        {
            let digits = if to == 0 { 1 } else { to.ilog10() as usize + 1 };
            charge(
                result
                    .copy_work(position)?
                    .checked_add(digits + 4)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            result.insert_at(position, to)?;
        }
    }
    charge(
        result
            .encoded_bytes()
            .checked_add(output.id().len())
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    Ok(result.finish())
}

pub fn compose(
    first: &MappingRelation,
    second: &MappingRelation,
    source: &PinnedSpace,
    middle: &PinnedSpace,
    target: &PinnedSpace,
    limits: Limits,
    remaining_work: &mut usize,
) -> Result<MappingRelation, Error> {
    compose_with_meter(
        first,
        second,
        source,
        middle,
        target,
        limits,
        &mut |amount| consume(remaining_work, amount),
    )
}

pub fn compose_with_meter(
    first: &MappingRelation,
    second: &MappingRelation,
    source: &PinnedSpace,
    middle: &PinnedSpace,
    target: &PinnedSpace,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<MappingRelation, Error> {
    charge(1)?;
    limits.validate()?;
    charge(source.id().len() + middle.id().len() * 2 + target.id().len())?;
    if first.source_space_revision_id() != source.id()
        || first.target_space_revision_id() != middle.id()
        || second.source_space_revision_id() != middle.id()
        || second.target_space_revision_id() != target.id()
    {
        return Err(Error("PARTITION_SPACE_REVISION_MISMATCH"));
    }
    charge(source.id().len() + target.id().len() + 4)?;
    let mut result = RelationBuilder::new(source, target, limits)?;
    for &(from, intermediate) in first.pairs() {
        charge(1)?;
        let (mut low, mut high) = (0, second.pairs().len());
        while low < high {
            charge(2)?;
            let mid = low + (high - low) / 2;
            if second.pairs()[mid].0 < intermediate {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        for &(candidate, to) in &second.pairs()[low..] {
            charge(1)?;
            if candidate != intermediate {
                break;
            }
            let pair = (from, to);
            let (mut low, mut high) = (0, result.pairs().len());
            let mut duplicate = false;
            while low < high {
                charge(2)?;
                let mid = low + (high - low) / 2;
                match result.pairs()[mid].cmp(&pair) {
                    std::cmp::Ordering::Equal => {
                        duplicate = true;
                        break;
                    }
                    std::cmp::Ordering::Less => low = mid + 1,
                    std::cmp::Ordering::Greater => high = mid,
                }
            }
            if !duplicate {
                let digits = |index: usize| {
                    if index == 0 {
                        1
                    } else {
                        index.ilog10() as usize + 1
                    }
                };
                charge(
                    result
                        .copy_work(low)?
                        .checked_add(digits(from) + digits(to) + 8)
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
                result.insert_at(low, pair)?;
            }
        }
    }
    charge(
        result
            .encoded_bytes()
            .checked_add(source.id().len() + target.id().len())
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    Ok(result.finish())
}
/// Stable partition rejection codes in SOURCE terminal receipts. These are
/// deterministic selection failures, not authority to retire a SOURCE.
pub fn source_partition_rejection(code: &str) -> Option<Error> {
    Some(Error(match code {
        "UNKNOWN_TASK_PARTITION_PATH" => "UNKNOWN_TASK_PARTITION_PATH",
        "PARTITION_NOT_IN_SPACE" => "PARTITION_NOT_IN_SPACE",
        "PARTITION_SPACE_REVISION_MISMATCH" => "PARTITION_SPACE_REVISION_MISMATCH",
        "PARTITION_MAPPING_PAIR_EXCLUDED" => "PARTITION_MAPPING_PAIR_EXCLUDED",
        "PARTITION_MAPPING_REQUIRES_SELECTION" => "PARTITION_MAPPING_REQUIRES_SELECTION",
        "TIME_AXIS_SELECTION_MISMATCH" => "TIME_AXIS_SELECTION_MISMATCH",
        "INPUT_WINDOW_SPACE_MISMATCH" => "INPUT_WINDOW_SPACE_MISMATCH",
        "INPUT_WINDOW_TIME_MISMATCH" => "INPUT_WINDOW_TIME_MISMATCH",
        "INPUT_WINDOW_MEMBER_SET_MISMATCH" => "INPUT_WINDOW_MEMBER_SET_MISMATCH",
        "CALENDAR_HORIZON_UNPROVEN" => "CALENDAR_HORIZON_UNPROVEN",
        "PARTITION_REFERENCE_NOT_AT_SOURCE_CUT" => "PARTITION_REFERENCE_NOT_AT_SOURCE_CUT",
        _ => return predecessor::declaration_rejection(code),
    }))
}

/// Classify a live preparation failure, using the durable spelling for a
/// reference that was unavailable at the original SOURCE cut.
pub fn source_partition_preparation_rejection(code: &str) -> Option<Error> {
    match code {
        "PARTITION_REFERENCE_UNAVAILABLE_AT_CUT" => {
            Some(Error("PARTITION_REFERENCE_NOT_AT_SOURCE_CUT"))
        }
        "PARTITION_REFERENCE_NOT_AT_SOURCE_CUT" => None,
        _ => source_partition_rejection(code),
    }
}

#[cfg(test)]
#[test]
fn source_partition_rejection_keeps_live_and_durable_cut_codes_distinct() {
    let live = "PARTITION_REFERENCE_UNAVAILABLE_AT_CUT";
    let durable = "PARTITION_REFERENCE_NOT_AT_SOURCE_CUT";
    assert_eq!(
        source_partition_preparation_rejection(live),
        Some(Error(durable))
    );
    assert_eq!(source_partition_preparation_rejection(durable), None);
    assert_eq!(source_partition_rejection(live), None);
    assert_eq!(source_partition_rejection(durable), Some(Error(durable)));
    for code in [
        "PARTITION_MAPPING_PAIR_EXCLUDED",
        "MISSING_PREDECESSOR_STATE",
    ] {
        assert_eq!(
            source_partition_preparation_rejection(code),
            Some(Error(code))
        );
        assert_eq!(source_partition_rejection(code), Some(Error(code)));
    }
    for code in [
        "RESOURCE_LIMIT",
        "CORRUPT_STORE",
        "ARTIFACT_DEADLINE",
        "UNKNOWN",
        "PARTITION_MAPPING_PAIR_EXCLUDED_OTHER",
    ] {
        assert_eq!(source_partition_preparation_rejection(code), None);
        assert_eq!(source_partition_rejection(code), None);
    }
}
