//! Native finite predecessor derivation, independent of DAG/execution authority.
use super::*;
use flow_core::partition::predecessor::{PredecessorPlan, PredecessorRange};
use flow_model::partition::window::LocalGrain;

/// Authenticate every root at this exact proof context. The caller owns the
/// operation and cut; a warmed calendar cannot establish registration authority.
pub(super) fn resolve(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    binding_id: &str,
    range: PredecessorRange,
) -> Result<(read_operation::ReadValue, PredecessorPlan), Error> {
    flow_model::asset::content_ref(binding_id, "partition_time_axis")?;
    let record = assets::registered_view(c, p, owner, cut, binding_id)
        .map_err(|error| declared_root_error(c, p, binding_id, true, error))?;
    let binding = record.time_axis()?;
    let fields = binding.fields();
    let space = pinned_space(c, p, owner, cut, fields.space_revision_id())
        .map_err(time_axis::retained_binding_error)?;
    let pin = invocation_time_pin_view(c, p, owner, cut, binding_id, &space, true)
        .map_err(time_axis::retained_binding_error)?;
    let calendar = pin.calendar()?;
    let plan = flow_core::partition::predecessor::derive(
        &space,
        fields.axis(),
        &calendar,
        range,
        p.limits,
        &mut |n| read_operation::step(c, n),
    )?;
    Ok((pin, plan))
}

/// Complete declaration proof for admitted Definition predecessor assertions.
/// Execution/history callers must supply the authenticated immutable Definition
/// and its original invocation owner/cut; no producer execution is inferred.
/// Relations are local to this exact task-assignment traversal and have already
/// passed declared_relation at this same owner/cut. Unseen/seed-only relations
/// still require their complete native proof before insertion.
/// The caller has also proven every explicit assignment at this owner/cut.
/// Inherited global selection is proven on first use, never merely on presence.
#[allow(clippy::too_many_arguments)]
pub(super) fn verify_groups(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    definition: &Value,
    assignments: Option<&flow_model::workflow::partitions::TaskPartitionAssignments>,
    global: Option<&PartitionSelection>,
    relations: &mut std::collections::BTreeMap<String, flow_model::partition::MappingRelation>,
    global_proven: &mut bool,
) -> Result<(), Error> {
    let raw = definition["payload"]
        .get("partition_predecessors")
        .ok_or(Error("INVALID_PREDECESSOR_GROUPS"))?;
    let tasks = definition["payload"]["tasks"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?;
    // Construction authentication has admitted the complete immutable Definition
    // at these limits. Retain full associations without another subtree encoding.
    let groups = flow_model::workflow::predecessors::PredecessorGroups::parse_admitted(
        raw,
        tasks,
        p.limits,
        &mut |n| read_operation::step(c, n),
    )?;
    for (label, group) in groups.groups() {
        read_operation::step(c, label.len() + 1)?;
        let range = PredecessorRange::new(
            group.grain(),
            group.start(),
            group.end(),
            group.lag_grains(),
        )?;
        let (_, expected) = resolve(c, p, owner, cut, group.axis_binding_id(), range)?;
        let mapping_id = group.mapping_relation_id();
        read_operation::step(
            c,
            mapping_id
                .len()
                .checked_mul(relations.len() + 1)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let registered = match relations.entry(mapping_id.to_owned()) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(declared_relation(c, p, owner, cut, mapping_id, true)?)
            }
        };
        let comparisons = registered
            .pairs()
            .len()
            .checked_add(expected.relation.pairs().len())
            .and_then(|n| n.checked_mul(std::mem::size_of::<(usize, usize)>()))
            .and_then(|n| {
                n.checked_add(
                    registered.source_space_revision_id().len()
                        + registered.target_space_revision_id().len()
                        + expected.relation.source_space_revision_id().len()
                        + expected.relation.target_space_revision_id().len(),
                )
            })
            .ok_or(Error("RESOURCE_LIMIT"))?;
        read_operation::step(c, comparisons)?;
        if *registered != expected.relation {
            return Err(Error("PREDECESSOR_RELATION_MISMATCH"));
        }
        if !*global_proven {
            // Both path streams are canonical/sorted. Determine only whether a
            // global proof is needed; full per-state selection/association checks
            // still run in verify_instantiation below. No repeated O(states ×
            // assignments) lookup or temporary collection is necessary here.
            let mut explicit = assignments
                .into_iter()
                .flat_map(|items| items.assigned())
                .peekable();
            for path in group.state_tasks() {
                let inherited = loop {
                    let Some(candidate) = explicit.peek().map(|(candidate, _)| *candidate) else {
                        break true;
                    };
                    read_operation::step(
                        c,
                        candidate
                            .len()
                            .checked_add(path.len())
                            .and_then(|n| n.checked_add(1))
                            .ok_or(Error("RESOURCE_LIMIT"))?,
                    )?;
                    match candidate.cmp(path) {
                        std::cmp::Ordering::Less => {
                            explicit.next();
                        }
                        std::cmp::Ordering::Equal => {
                            explicit.next();
                            break false;
                        }
                        std::cmp::Ordering::Greater => break true,
                    }
                };
                if inherited {
                    prove_declared_selection(
                        c,
                        p,
                        owner,
                        cut,
                        global.ok_or(Error("PARTITION_MAPPING_REQUIRES_SELECTION"))?,
                    )?;
                    *global_proven = true;
                    break;
                }
            }
        }
        flow_core::partition::predecessor::verify_instantiation(
            &expected,
            group,
            assignments,
            global,
            p.limits,
            &mut |n| read_operation::step(c, n),
        )?;
    }
    Ok(())
}

impl Snapshot<'_> {
    /// Passive finite predecessor/seed preview at this snapshot cut. This does
    /// not attest that a Definition instantiates the derived relation or seeds.
    pub fn partition_predecessors(
        &self,
        binding_id: &str,
        range: PredecessorRange,
    ) -> Result<Value, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            self.asset_reader_live()?;
            let header = self.summary_fields()?;
            let owner = OwnerStamp {
                incarnation: header["incarnation"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .to_owned(),
                generation: header["generation"]
                    .as_str()
                    .and_then(|text| text.parse().ok())
                    .ok_or(Error("CORRUPT_STORE"))?,
            };
            let (pin, plan) = resolve(
                &self.connection,
                self.profile,
                &owner,
                self.cut,
                binding_id,
                range,
            )?;
            let metadata = pin.shared_invocation_pin(&self.connection)?;
            let calendar = pin.calendar()?;
            let (start_utc, end_utc) = metadata.horizon()?;
            let strings = [
                binding_id,
                metadata.space_revision_id(),
                metadata.axis(),
                calendar.contract_id(),
                calendar.source_digest(),
            ]
            .iter()
            .try_fold(0usize, |sum, text| {
                sum.checked_add(text.len()).ok_or(Error("RESOURCE_LIMIT"))
            })?;
            let work = strings
                .checked_mul(6)
                .and_then(|n| n.checked_add(plan.relation.pairs().len().checked_mul(128)?))
                .and_then(|n| n.checked_add(plan.seeds.member_indices().len().checked_mul(32)?))
                .and_then(|n| n.checked_add(2048))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            read_operation::step(&self.connection, work)?;
            let data = object!({
                "axis_binding_id":binding_id,"space_revision_id":metadata.space_revision_id(),
                "axis":metadata.axis(),"calendar_contract_id":calendar.contract_id(),
                "source_digest":calendar.source_digest(),
                "start_utc":start_utc.to_string(),"end_utc":end_utc.to_string(),
                "grain":match range.grain() { LocalGrain::Hour => "HOUR", LocalGrain::Day => "DAY" },
                "start_local_seconds":range.start().to_string(),"end_local_seconds":range.end().to_string(),
                "lag_grains":range.lag_grains().to_string(),
                "relation":plan.relation,"seed_requirements":plan.seeds,
                "read_cut":self.cut.to_string(),"authority":"REGISTERED_PREDECESSOR_PREVIEW",
                "workflow_consumption":"NOT_INFERRED","native_checks":"NOT_RUN","publication":"NOT_PUBLISHED"
            });
            self.asset_reader_live()?;
            read_operation::response(self.profile, &data)?;
            Ok(data)
        })();
        operation.finish(&self.connection, result)
    }
}
