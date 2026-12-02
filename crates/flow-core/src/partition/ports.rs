//! Finite planning over exact data ports. Neither graph structure nor a task
//! Result proves accepted asset evidence.
use flow_model::{
    Error, Limits, asset,
    native_task::InvocationId,
    partition::{PartitionSelection, PartitionSubset, PinnedSpace, time::InvocationTimePin},
    workflow::partitions::ports::{
        AssetSlice, Direction, MappedPortInput, MaterializationPin, PortCut, TaskOwner, TaskPort,
    },
};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

pub mod pins;

/// The store authenticates these domains at the same snapshot as the relation.
#[derive(Clone, Copy, Debug)]
pub struct Domain<'a> {
    pub space: &'a PinnedSpace,
    pub time: Option<&'a InvocationTimePin>,
}

impl Domain<'_> {
    fn validate(&self) -> Result<(), Error> {
        if self
            .time
            .is_some_and(|pin| pin.space_revision_id() != self.space.id())
        {
            return Err(Error("TIME_AXIS_SELECTION_MISMATCH"));
        }
        Ok(())
    }

    fn check(&self, selected: &PartitionSelection) -> Result<(), Error> {
        match self.time {
            Some(pin) => pin.fields().validate_selection(selected, self.space),
            None if selected.time_axis_binding_id().is_none() => {
                selected.member(self.space).map(|_| ())
            }
            None => Err(Error("TIME_AXIS_SELECTION_MISMATCH")),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct MappingDomains<'a> {
    pub source_asset_key_id: &'a str,
    pub source: Domain<'a>,
    pub target: Domain<'a>,
}

/// Trusted store lookup result in the plan's workspace. The authenticated
/// registry sequence is not author input; the record's content is also checked.
pub struct RegisteredRelation<'a> {
    pub namespace: &'a str,
    pub record: &'a Value,
    pub registered_at: u64,
}

#[derive(Debug)]
pub struct MappedSlices<'a> {
    binding: MappedPortInput<'a>,
    domains: MappingDomains<'a>,
    cut: PortCut<'a>,
    slices: Vec<AssetSlice>,
}

impl<'a> MappedSlices<'a> {
    pub fn binding(&self) -> MappedPortInput<'a> {
        self.binding
    }
    pub fn domains(&self) -> MappingDomains<'a> {
        self.domains
    }
    pub fn cut(&self) -> PortCut<'a> {
        self.cut
    }
    pub fn slices(&self) -> &[AssetSlice] {
        &self.slices
    }
}

/// Upstream is the relation source. The input chooses its downstream anchor
/// set independently of all output bindings, then traverses the relation in
/// reverse. An authenticated finite relation with no matching edges selects
/// zero members; an unavailable relation is a refusal, not an empty selection.
pub fn select_mapped<'a>(
    input: MappedPortInput<'a>,
    domains: MappingDomains<'a>,
    registered: RegisteredRelation<'_>,
    cut: PortCut<'a>,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<MappedSlices<'a>, Error> {
    limits.validate()?;
    cut.validate()?;
    if !input.upstream.is_asset_output() {
        return Err(Error("EXPECTED_ASSET_OUTPUT_PORT"));
    }
    if input.input.direction() != Direction::Input {
        return Err(Error("INVALID_ASSET_INPUT_BINDING"));
    }
    asset::content_ref(domains.source_asset_key_id, "asset_key")?;
    asset::content_ref(input.relation_revision, "partition_mapping")?;
    if registered.namespace != cut.namespace
        || registered.registered_at > cut.sequence
        || registered.record["record_id"] != input.relation_revision
    {
        return Err(Error("PORT_RELATION_NOT_AT_CUT"));
    }
    // Native stores already authenticate their record; charge the current
    // document bound before reusing the portable owned record validator here.
    charge(limits.bytes)?;
    let asset::AssetPayload::Mapping(declaration) = asset::parse_record(registered.record, limits)?
    else {
        return Err(Error("INVALID_PARTITION_MAPPING"));
    };
    domains.source.validate()?;
    domains.target.validate()?;
    if input.anchors.len() > limits.nodes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut indices = Vec::new();
    for anchor in input.anchors {
        charge(256)?;
        domains.target.check(anchor)?;
        indices.push(anchor.member_index());
    }
    let source = domains.source.space;
    let target = domains.target.space;
    let relation = declaration.resolve(source, target, limits, charge)?;
    let selected = PartitionSubset::new(target, &indices, limits)?;
    let subset = super::inverse_with_meter(&relation, &selected, source, target, limits, charge)?;
    let mut slices = Vec::new();
    for &index in subset.member_indices() {
        charge(512)?;
        let selection = PartitionSelection::for_member(source, index, domains.source.time)?;
        slices.push(AssetSlice::new(
            domains.source_asset_key_id,
            Some(selection),
        )?);
    }
    Ok(MappedSlices {
        binding: input,
        domains,
        cut,
        slices,
    })
}

#[derive(Debug)]
pub enum Selection<'a> {
    Exact(&'a [AssetSlice]),
    Mapped(&'a MappedSlices<'a>),
}

#[derive(Debug)]
pub struct InputBinding<'a> {
    pub input: &'a TaskPort,
    pub upstream: &'a TaskPort,
    pub selection: Selection<'a>,
}

#[derive(Debug)]
pub struct OutputBinding<'a> {
    pub output: &'a TaskPort,
    pub slices: &'a [AssetSlice],
}

/// Several invocations may share a task owner and have different exact slices.
#[derive(Debug)]
pub struct InvocationPorts<'a> {
    pub invocation: &'a InvocationId,
    pub owner: &'a TaskOwner,
    pub inputs: &'a [InputBinding<'a>],
    pub outputs: &'a [OutputBinding<'a>],
}

#[derive(Debug, PartialEq, Eq)]
pub enum Evidence<'a> {
    Planned { producer: &'a InvocationId },
    Accepted(MaterializationPin),
    Missing,
}

#[derive(Debug)]
pub struct InputPlan<'a> {
    pub binding: &'a InputBinding<'a>,
    pub requirements: Requirements<'a>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Requirements<'a> {
    NoDependencies,
    Required(Vec<(&'a AssetSlice, Evidence<'a>)>),
}

#[derive(Debug)]
pub struct PortPlan<'a> {
    cut: PortCut<'a>,
    batch: &'a [InvocationPorts<'a>],
    /// One input-plan list per invocation, in batch order.
    inputs: Vec<Vec<InputPlan<'a>>>,
}

impl<'a> PortPlan<'a> {
    pub fn cut(&self) -> PortCut<'a> {
        self.cut
    }
    pub fn batch(&self) -> &'a [InvocationPorts<'a>] {
        self.batch
    }
    pub fn inputs(&self) -> &[Vec<InputPlan<'a>>] {
        &self.inputs
    }
}

/// Resolve a finite batch against declared output ports from the authenticated
/// definitions. Per-port lists preserve their selection order. A planned producer
/// takes precedence over history; it must produce new evidence when it runs.
/// `accepted` is a trusted lookup of a materialization for this *exact* port,
/// slice and cut, not a latest-result or task-success lookup.
pub fn plan<'a>(
    batch: &'a [InvocationPorts<'a>],
    declared_outputs: &BTreeSet<TaskPort>,
    cut: PortCut<'a>,
    max_entries: usize,
    accepted: &mut impl FnMut(
        PortCut<'_>,
        &TaskPort,
        &AssetSlice,
    ) -> Result<Option<MaterializationPin>, Error>,
) -> Result<PortPlan<'a>, Error> {
    cut.validate()?;
    let mut budget = max_entries;
    let mut charge = |count| {
        budget = budget.checked_sub(count).ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(())
    };
    charge(batch.len())?;
    charge(declared_outputs.len())?;
    let mut producers = BTreeMap::new();
    let mut invocations = BTreeSet::new();
    for (index, node) in batch.iter().enumerate() {
        if !node.invocation.is_valid() || !invocations.insert(node.invocation) {
            return Err(Error("INVALID_PORT_INVOCATION"));
        }
        charge(node.outputs.len())?;
        let mut ports = BTreeSet::new();
        for binding in node.outputs {
            if !binding.output.is_asset_output()
                || binding.output.owner() != node.owner
                || !declared_outputs.contains(binding.output)
            {
                return Err(Error("INVALID_ASSET_OUTPUT_BINDING"));
            }
            if !ports.insert(binding.output) {
                return Err(Error("DUPLICATE_PORT_BINDING"));
            }
            charge(binding.slices.len())?;
            for slice in binding.slices {
                if producers.insert((binding.output, slice), index).is_some() {
                    return Err(Error("DUPLICATE_PLANNED_PORT_SLICE"));
                }
            }
        }
    }

    let mut plans = Vec::with_capacity(batch.len());
    let mut downstream = vec![Vec::new(); batch.len()];
    let mut degree = vec![0usize; batch.len()];
    for (index, node) in batch.iter().enumerate() {
        charge(node.inputs.len())?;
        let mut inputs = Vec::with_capacity(node.inputs.len());
        let mut ports = BTreeSet::new();
        for binding in node.inputs {
            if binding.input.direction() != Direction::Input || binding.input.owner() != node.owner
            {
                return Err(Error("INVALID_ASSET_INPUT_BINDING"));
            }
            if !ports.insert(binding.input) {
                return Err(Error("DUPLICATE_PORT_BINDING"));
            }
            if !binding.upstream.is_asset_output() || !declared_outputs.contains(binding.upstream) {
                return Err(Error("UNKNOWN_ASSET_OUTPUT_PORT"));
            }
            let slices = match binding.selection {
                Selection::Exact(slices) => slices,
                Selection::Mapped(selected)
                    if selected.cut == cut
                        && selected.binding.input == binding.input
                        && selected.binding.upstream == binding.upstream =>
                {
                    &selected.slices
                }
                Selection::Mapped(_) => return Err(Error("MAPPED_PORT_SELECTION_MISMATCH")),
            };
            charge(slices.len())?;
            let requirements = if slices.is_empty() {
                Requirements::NoDependencies
            } else {
                let mut seen = BTreeSet::new();
                let mut required = Vec::with_capacity(slices.len());
                for slice in slices {
                    if !seen.insert(slice) {
                        return Err(Error("DUPLICATE_PORT_SLICE"));
                    }
                    let evidence =
                        if let Some(&producer_index) = producers.get(&(binding.upstream, slice)) {
                            degree[index] += 1;
                            downstream[producer_index].push(index);
                            Evidence::Planned {
                                producer: batch[producer_index].invocation,
                            }
                        } else {
                            Evidence::Missing
                        };
                    required.push((slice, evidence));
                }
                Requirements::Required(required)
            };
            inputs.push(InputPlan {
                binding,
                requirements,
            });
        }
        plans.push(inputs);
    }
    let mut roots: VecDeque<_> = (0..batch.len())
        .filter(|&index| degree[index] == 0)
        .collect();
    let mut visited = 0;
    while let Some(index) = roots.pop_front() {
        visited += 1;
        for &dependent in &downstream[index] {
            degree[dependent] -= 1;
            if degree[dependent] == 0 {
                roots.push_back(dependent);
            }
        }
    }
    if visited != batch.len() {
        return Err(Error("PARTITION_PORT_CYCLE"));
    }
    for task in &mut plans {
        for input in task {
            if let Requirements::Required(required) = &mut input.requirements {
                for (slice, evidence) in required {
                    if *evidence == Evidence::Missing
                        && let Some(materialization) = accepted(cut, input.binding.upstream, slice)?
                    {
                        *evidence = Evidence::Accepted(materialization);
                    }
                }
            }
        }
    }
    Ok(PortPlan {
        cut,
        batch,
        inputs: plans,
    })
}
