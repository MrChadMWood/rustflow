//! Finite civil predecessor derivation. No native binding or execution authority.
pub mod condition;

use flow_model::{
    Error, Limits,
    calendar::PinnedCalendar,
    partition::{
        MappingRelation, PartitionSubset, PinnedSpace, RelationBuilder, SubsetBuilder,
        time::utc_value,
        window::{LocalGrain, LocalWindow},
    },
    workflow::predecessors::PredecessorState,
};

/// A finite, aligned civil range. Positive lag counts local grains, not elapsed
/// UTC durations. Construction grants no membership/calendar association proof.
#[derive(Clone, Copy, Debug)]
pub struct PredecessorRange {
    grain: LocalGrain,
    start: i64,
    end: i64,
    lag: i64,
}

impl PredecessorRange {
    pub fn grain(self) -> LocalGrain {
        self.grain
    }

    pub fn start(self) -> i64 {
        self.start
    }

    pub fn end(self) -> i64 {
        self.end
    }

    pub fn lag_grains(self) -> i64 {
        self.lag
    }

    pub fn new(grain: LocalGrain, start: i64, end: i64, lag: i64) -> Result<Self, Error> {
        let width = grain
            .fixed_seconds()
            .ok_or(Error("INVALID_PREDECESSOR_RANGE"))?;
        if start >= end || lag <= 0 || start.rem_euclid(width) != 0 || end.rem_euclid(width) != 0 {
            return Err(Error("INVALID_PREDECESSOR_RANGE"));
        }
        Ok(Self {
            grain,
            start,
            end,
            lag,
        })
    }
}

/// Explicit edges and boundary seed requirements, not a task execution plan.
#[derive(Debug)]
pub struct PredecessorPlan {
    pub relation: MappingRelation,
    pub seeds: PartitionSubset,
}

#[derive(Clone, Copy)]
struct State {
    index: usize,
    local: i64,
    utc: i64,
}

fn same_group(
    space: &PinnedSpace,
    axis: &str,
    left: usize,
    right: usize,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<bool, Error> {
    for name in &space.space().axes {
        charge(name.len() + axis.len())?;
        if name == axis {
            continue;
        }
        let a = &space.space().members[left][name];
        let b = &space.space().members[right][name];
        // Partition axis values have validated scalar tagged shapes. Charge
        // their complete strings before comparing; no canonical-copy allocation.
        for value in [a, b] {
            charge(1)?;
            for text in ["tag", "decimal", "value"] {
                if let Some(value) = value.get(text).and_then(|value| value.as_str()) {
                    charge(value.len())?;
                }
            }
        }
        if a != b {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Derive every selected target's exact predecessor or boundary seed requirement.
/// Strictly increasing UTC ranks prove acyclicity; sparse member indices do not.
pub fn derive(
    space: &PinnedSpace,
    axis: &str,
    calendar: &PinnedCalendar,
    range: PredecessorRange,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<PredecessorPlan, Error> {
    limits.validate()?;
    charge(axis.len() + space.id().len() + 128)?;
    flow_model::asset::identifier(axis, limits)?;
    let mut found = false;
    for name in &space.space().axes {
        charge(name.len() + axis.len())?;
        found |= name == axis;
    }
    if !found {
        return Err(Error("TIME_AXIS_NOT_IN_SPACE"));
    }
    for value in [range.start, range.end, range.lag] {
        charge(20)?;
        if value
            .unsigned_abs()
            .checked_ilog10()
            .map_or(1, |digits| digits as usize + 1)
            > limits.integer_digits
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
    }
    // Preflight one possible State per existing member, never per civil slot.
    let retained = space
        .len()
        .checked_mul(std::mem::size_of::<State>())
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if retained > limits.bytes || space.len() > limits.nodes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    charge(retained)?;
    let mut states: Vec<State> = Vec::with_capacity(space.len());
    let width = range
        .grain
        .fixed_seconds()
        .ok_or(Error("INVALID_PREDECESSOR_RANGE"))?;
    let preceding = ((i128::from(range.end) - i128::from(range.start)) / i128::from(width) - 1)
        .try_into()
        .map_err(|_| Error("INVALID_PREDECESSOR_RANGE"))?;
    let window = LocalWindow::containing(range.grain, range.end - width, preceding)?;
    calendar.validate_local_window(window, limits, charge)?;
    for (index, member) in space.space().members.iter().enumerate() {
        charge(axis.len() + 1)?;
        let utc = utc_value(
            member.get(axis).ok_or(Error("INVALID_TIME_AXIS_VALUE"))?,
            charge,
        )?;
        if utc
            .unsigned_abs()
            .checked_ilog10()
            .map_or(1, |digits| digits as usize + 1)
            > limits.integer_digits
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut local = None;
        for interval in calendar.intervals() {
            charge(1)?;
            if interval.start_utc <= utc && utc < interval.end_utc {
                local = Some(
                    utc.checked_add(i64::from(interval.offset_seconds))
                        .ok_or(Error("INVALID_PREDECESSOR_RANGE"))?,
                );
                break;
            }
        }
        let local = local.ok_or(Error("TIME_AXIS_OUTSIDE_HORIZON"))?;
        if local < range.start || local >= range.end {
            continue;
        }
        if local.rem_euclid(width) != 0 {
            return Err(Error("PREDECESSOR_MEMBER_NOT_GRAIN_START"));
        }
        // Omitting the other fold branch cannot make a civil state start unique.
        if calendar.resolve_local(local, charge)?.len() != 1 {
            return Err(Error("AMBIGUOUS_PREDECESSOR_STATE"));
        }
        for prior in &states {
            charge(1)?;
            if prior.local == local && same_group(space, axis, prior.index, index, charge)? {
                return Err(Error("AMBIGUOUS_PREDECESSOR_STATE"));
            }
        }
        charge(1)?;
        states.push(State { index, local, utc });
    }
    charge(space.id().len() * 3 + 6)?;
    let mut relation = RelationBuilder::new(space, space, limits)?;
    let mut seeds = SubsetBuilder::new(space, limits)?;
    for target in &states {
        charge(1)?;
        let previous = i128::from(target.local) - i128::from(range.lag) * i128::from(width);
        if previous < i128::from(range.start) {
            let position = seeds.members().len();
            charge(
                seeds
                    .copy_work(position)?
                    .checked_add(32)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            seeds.insert_at(position, target.index)?;
            continue;
        }
        let mut source = None;
        for candidate in &states {
            charge(1)?;
            if i128::from(candidate.local) == previous
                && same_group(space, axis, candidate.index, target.index, charge)?
            {
                source = Some(candidate);
                break;
            }
        }
        let source = source.ok_or(Error("MISSING_PREDECESSOR_STATE"))?;
        if source.utc >= target.utc {
            return Err(Error("NONCAUSAL_PREDECESSOR_STATE"));
        }
        let edge = (source.index, target.index);
        let mut position = 0;
        for pair in relation.pairs() {
            charge(1)?;
            if *pair >= edge {
                break;
            }
            position += 1;
        }
        charge(
            relation
                .copy_work(position)?
                .checked_add(64)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        relation.insert_at(position, edge)?;
    }
    charge(
        relation
            .encoded_bytes()
            .checked_add(seeds.encoded_bytes())
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    Ok(PredecessorPlan {
        relation: relation.finish(),
        seeds: seeds.finish(),
    })
}

/// Check ordinary named state tasks against an independently derived complete
/// plan. The group retains immutable syntax-validated task/input references;
/// native callers must authenticate that Definition, assignments, registered relation
/// and TIME roots at the original cut. This proves no producer execution/value.
pub fn verify_instantiation(
    plan: &PredecessorPlan,
    group: &flow_model::workflow::predecessors::PredecessorGroup<'_>,
    assignments: Option<&flow_model::workflow::partitions::TaskPartitionAssignments>,
    global: Option<&flow_model::partition::PartitionSelection>,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    limits.validate()?;
    let space = plan.relation.source_space_revision_id();
    charge(
        space.len()
            + plan.relation.target_space_revision_id().len()
            + plan.seeds.space_revision_id().len(),
    )?;
    if space != plan.relation.target_space_revision_id() || space != plan.seeds.space_revision_id()
    {
        return Err(Error("PARTITION_SPACE_REVISION_MISMATCH"));
    }
    let count = group.state_tasks().len();
    if count
        != plan
            .relation
            .pairs()
            .len()
            .checked_add(plan.seeds.member_indices().len())
            .ok_or(Error("RESOURCE_LIMIT"))?
    {
        return Err(Error("PREDECESSOR_STATE_SET_MISMATCH"));
    }
    let bytes = count
        .checked_mul(std::mem::size_of::<(usize, &PredecessorState<'_>)>())
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if bytes > limits.bytes || count > limits.nodes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    charge(bytes)?;
    let mut states: Vec<(usize, &PredecessorState<'_>)> = Vec::with_capacity(count);
    for state in group.states() {
        let path = state.path();
        let selected = if let Some(assignments) = assignments {
            assignments.effective(path, global, charge)?
        } else {
            global
        }
        .ok_or(Error("PARTITION_MAPPING_REQUIRES_SELECTION"))?;
        charge(
            selected.space_revision_id().len()
                + space.len()
                + selected.time_axis_binding_id().map(str::len).unwrap_or(0)
                + group.axis_binding_id().len(),
        )?;
        if selected.space_revision_id() != space {
            return Err(Error("PREDECESSOR_STATE_SPACE_MISMATCH"));
        }
        if selected.time_axis_binding_id() != Some(group.axis_binding_id()) {
            return Err(Error("PREDECESSOR_STATE_TIME_MISMATCH"));
        }
        let mut position = 0;
        for (index, _) in &states {
            charge(1)?;
            if *index == selected.member_index() {
                return Err(Error("DUPLICATE_PREDECESSOR_STATE"));
            }
            if *index > selected.member_index() {
                break;
            }
            position += 1;
        }
        charge(
            (states.len() - position)
                .checked_mul(std::mem::size_of::<(usize, &PredecessorState<'_>)>())
                .and_then(|n| n.checked_add(1))
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        states.insert(position, (selected.member_index(), state));
    }
    for (member, state) in &states {
        charge(1)?;
        let input = state.predecessor_input();
        let mut seed = false;
        for candidate in plan.seeds.member_indices() {
            charge(1)?;
            seed |= candidate == member;
        }
        if seed {
            if input.is_some() {
                return Err(Error("PREDECESSOR_SEED_HAS_INPUT"));
            }
            continue;
        }
        let mut source = None;
        for &(from, to) in plan.relation.pairs() {
            charge(1)?;
            if to == *member {
                source = Some(from);
                break;
            }
        }
        let source = source.ok_or(Error("PREDECESSOR_STATE_SET_MISMATCH"))?;
        let mut producer = None;
        for (index, state) in &states {
            charge(1)?;
            if *index == source {
                producer = Some(state.path());
                break;
            }
        }
        let producer = producer.ok_or(Error("PREDECESSOR_STATE_SET_MISMATCH"))?;
        let input = input.ok_or(Error("MISSING_PREDECESSOR_INPUT"))?;
        charge(
            producer.len()
                + input.producer_task_path().len()
                + group.state_output_name().len()
                + input.output_name().len()
                + group.mapping_relation_id().len()
                + input.mapping_relation_id().len(),
        )?;
        if input.producer_task_path() != producer
            || input.output_name() != group.state_output_name()
            || input.mapping_relation_id() != group.mapping_relation_id()
        {
            return Err(Error("PREDECESSOR_INPUT_MISMATCH"));
        }
    }
    Ok(())
}
/// Deterministic predecessor declaration failures, not physical execution or
/// uncertain/corrupt reads. SOURCE retirement must independently rederive them.
pub fn declaration_rejection(code: &str) -> Option<Error> {
    Some(Error(match code {
        "INVALID_PREDECESSOR_RANGE" => "INVALID_PREDECESSOR_RANGE",
        "PREDECESSOR_MEMBER_NOT_GRAIN_START" => "PREDECESSOR_MEMBER_NOT_GRAIN_START",
        "AMBIGUOUS_PREDECESSOR_STATE" => "AMBIGUOUS_PREDECESSOR_STATE",
        "MISSING_PREDECESSOR_STATE" => "MISSING_PREDECESSOR_STATE",
        "NONCAUSAL_PREDECESSOR_STATE" => "NONCAUSAL_PREDECESSOR_STATE",
        "PREDECESSOR_RELATION_MISMATCH" => "PREDECESSOR_RELATION_MISMATCH",
        "PREDECESSOR_STATE_SET_MISMATCH" => "PREDECESSOR_STATE_SET_MISMATCH",
        "PREDECESSOR_STATE_SPACE_MISMATCH" => "PREDECESSOR_STATE_SPACE_MISMATCH",
        "PREDECESSOR_STATE_TIME_MISMATCH" => "PREDECESSOR_STATE_TIME_MISMATCH",
        "DUPLICATE_PREDECESSOR_STATE" => "DUPLICATE_PREDECESSOR_STATE",
        "PREDECESSOR_SEED_HAS_INPUT" => "PREDECESSOR_SEED_HAS_INPUT",
        "MISSING_PREDECESSOR_INPUT" => "MISSING_PREDECESSOR_INPUT",
        "PREDECESSOR_INPUT_MISMATCH" => "PREDECESSOR_INPUT_MISMATCH",
        _ => return None,
    }))
}

#[cfg(test)]
#[test]
fn source_declaration_rejections_are_exact_not_prefix_or_uncertain_failures() {
    for code in [
        "INVALID_PREDECESSOR_RANGE",
        "PREDECESSOR_MEMBER_NOT_GRAIN_START",
        "AMBIGUOUS_PREDECESSOR_STATE",
        "MISSING_PREDECESSOR_STATE",
        "NONCAUSAL_PREDECESSOR_STATE",
        "PREDECESSOR_RELATION_MISMATCH",
        "PREDECESSOR_STATE_SET_MISMATCH",
        "PREDECESSOR_STATE_SPACE_MISMATCH",
        "PREDECESSOR_STATE_TIME_MISMATCH",
        "DUPLICATE_PREDECESSOR_STATE",
        "PREDECESSOR_SEED_HAS_INPUT",
        "MISSING_PREDECESSOR_INPUT",
        "PREDECESSOR_INPUT_MISMATCH",
    ] {
        assert_eq!(declaration_rejection(code), Some(Error(code)));
    }
    for code in [
        "CORRUPT_STORE",
        "ARTIFACT_DEADLINE",
        "RESOURCE_LIMIT",
        "PREDECESSOR_UNKNOWN",
        "BUILDER_EXIT_FAILED",
        "IPC_TRUNCATED",
    ] {
        assert_eq!(declaration_rejection(code), None);
    }
}
