//! Read the finite relation for one admitted workspace input. Only the
//! original workflow's assigned producer child can contribute evidence.
use super::*;
use flow_core::partition::ports::{
    self, Domain, Evidence, InputBinding, InvocationPorts, MappingDomains, RegisteredRelation,
    condition::{self, Activity, Candidate, Coverage, Decision, Quantifier, SliceFacts, Truth},
};
use flow_model::{native_task::InvocationId, workflow::partitions::ports::MappedPortInput};
use std::collections::BTreeSet;

/// All fields are selectors. No activity, coverage or acceptance order can be
/// supplied by the caller. `since` is exclusive, in the same workspace and
/// incarnation as `at`.
#[derive(Clone, Copy)]
pub struct MappedConditionQuery<'a> {
    pub at: MappedHistoryCut<'a>,
    pub since: u64,
    pub workflow: &'a str,
    pub task: &'a str,
    pub input: &'a str,
    pub asset_binding: &'a str,
    /// Optional comparison against the latest exact materialization at `at`.
    pub materialization: Option<&'a str>,
}

const UNSUPPORTED: Error = Error("MAPPED_CONDITION_SCOPE_UNSUPPORTED");
const CUT_UNAVAILABLE: Error = Error("MAPPED_CONDITION_CUT_UNAVAILABLE");
const EVIDENCE_MISMATCH: Error = Error("MAPPED_CONDITION_EVIDENCE_MISMATCH");

impl Snapshot<'_> {
    /// Explain one explicitly assigned mapped DATA input in one read-only
    /// transaction. This never creates requests or consults live workers.
    pub fn explain_mapped_condition(
        &self,
        query: MappedConditionQuery<'_>,
    ) -> Result<Value, Error> {
        self.mapped_condition_evidence(query)
            .map(|(report, _)| report)
    }

    /// Only the native reader can derive the logical update key. A passive
    /// report, or a digest of caller-supplied JSON, cannot stand in for this read.
    pub(crate) fn mapped_condition_evidence(
        &self,
        query: MappedConditionQuery<'_>,
    ) -> Result<(Value, Option<String>), Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            self.asset_reader_live()?;
            let tx = self.connection.unchecked_transaction().map_err(db_error)?;
            let (report, update) = self.explain_mapped_condition_inner(query)?;
            self.asset_reader_live()?;
            read_operation::response(self.profile, &report)?;
            tx.commit().map_err(db_error)?;
            Ok((report, update))
        })();
        operation.finish(&self.connection, result)
    }

    fn explain_mapped_condition_inner(
        &self,
        query: MappedConditionQuery<'_>,
    ) -> Result<(Value, Option<String>), Error> {
        let c = &self.connection;
        let p = self.profile;
        let cut = query.at.cut;
        cut.validate()?;
        let at = i64::try_from(cut.sequence).map_err(|_| CUT_UNAVAILABLE)?;
        if self.restored
            || !(1..=self.cut).contains(&at)
            || self.header["workspace_id"] != cut.namespace
            || self.header["incarnation"] != query.at.incarnation
        {
            return Err(CUT_UNAVAILABLE);
        }
        let baseline = i64::try_from(query.since).map_err(|_| CUT_UNAVAILABLE)?;
        if !(1..=at).contains(&baseline) {
            return Err(CUT_UNAVAILABLE);
        }
        let context = self.context_inspection();
        let owner = owner_at(ContextInspection { cut: at, ..context })?;
        let baseline_owner = owner_at(ContextInspection {
            cut: baseline,
            ..context
        })?;
        let initial =
            workflows::initial(c, p, query.workflow)?.ok_or(Error("WORKFLOW_NOT_FOUND"))?;
        let command = &initial["command"];
        let workflow_sequence = sequence(&initial["committed_sequence"])?;
        let workflow_owner = OwnerStamp {
            incarnation: text(&initial["incarnation"])?.into(),
            generation: sequence(&initial["owner_generation"])?,
        };
        if command["workspace"] != cut.namespace
            || workflow_owner.incarnation != owner.incarnation
            || baseline_owner.incarnation != owner.incarnation
            || workflow_sequence > baseline
            || !(workflow_owner.generation..=owner.generation).contains(&baseline_owner.generation)
        {
            return Err(CUT_UNAVAILABLE);
        }
        let definition = &initial["construction"]["definition"];
        let definition_id = text(&definition["record_id"])?;
        let consumer = TaskOwner::new(definition_id, query.task, p.limits)?;
        let input = TaskPort::input(&consumer, query.input, p.limits)?;
        let mut charge = |n| read_operation::step(c, n);
        let mut task = None;
        for declared in definition["payload"]["tasks"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
        {
            let path = text(&declared["path"])?;
            charge(path.len() + query.task.len() + 1)?;
            if path == query.task {
                task = Some(declared);
                break;
            }
        }
        let task = task.ok_or(UNSUPPORTED)?;
        if task.get("input_windows").is_some()
            || !definition["payload"]["keyed_expansions"].is_null()
            || !definition["payload"]["blueprint_provenance"].is_null()
            || initial["reuse"]["action"] == "REUSE"
        {
            return Err(UNSUPPORTED);
        }
        let edge = MappedDataInput::parse_admitted(
            task["bindings"].get(query.input).ok_or(UNSUPPORTED)?,
            p.limits,
            &mut charge,
        )?;
        let producer = edge.producer_task_path();
        let upstream = TaskPort::asset_output(
            &TaskOwner::new(definition_id, producer, p.limits)?,
            edge.output_name(),
            p.limits,
        )?;
        let child = |task: &str| initial["task_commands"][task].as_str().ok_or(UNSUPPORTED);
        let producer_command = child(producer)?;
        let consumer_command = child(query.task)?;
        let original_cut =
            source_commands::original_partition_cut(c, p, command, definition, workflow_sequence)?;
        let assignment = |task: &str| {
            let raw = command["arguments"]["task_partitions"]
                .get(task)
                .ok_or(UNSUPPORTED)?;
            partition_domains::resolve(
                c,
                p,
                &workflow_owner,
                original_cut,
                &object!({"arguments":{"partition":raw}}),
            )?
            .ok_or(UNSUPPORTED)
        };
        let source = assignment(producer)?;
        let target = assignment(query.task)?;
        asset::content_ref(query.asset_binding, "asset_binding")?;
        let binding = registered(c, p, &owner, at, query.asset_binding)?;
        let payload = &binding["payload"];
        let target_binding = &payload["target"];
        if target_binding["kind"] != "PRODUCED" {
            return Err(EVIDENCE_MISMATCH);
        }
        let producer_binding_id = text(&target_binding["producer_binding_id"])?;
        let producer_binding = assets::registered_view(c, p, &owner, at, producer_binding_id)?;
        if producer_binding["payload"]["definition_id"] != definition_id
            || producer_binding["payload"]["environment_id"]
                != initial["construction"]["bindings"]["environment_id"]
            || target_binding["output"]["task_path"] != producer
            || target_binding["output"]["output_name"] != upstream.name()
            || payload["partition"] != object!(source.coordinate())
        {
            return Err(EVIDENCE_MISMATCH);
        }
        let asset_key = text(&payload["asset_key_id"])?;

        let domain = |id| partition_domains::pinned_space(c, p, &workflow_owner, original_cut, id);
        let source_space = domain(source.selection().space_revision_id())?;
        let target_space = domain(target.selection().space_revision_id())?;
        let relation = edge.mapping_relation_id();
        let record = registered(c, p, &workflow_owner, original_cut, relation)?;
        let registered_at = birth(c, relation)?;
        let anchors = std::slice::from_ref(target.selection());
        let selected = ports::select_mapped(
            MappedPortInput {
                input: &input,
                upstream: &upstream,
                relation_revision: relation,
                anchors,
            },
            MappingDomains {
                source_asset_key_id: asset_key,
                source: Domain {
                    space: &source_space,
                    time: source.time_axis(),
                },
                target: Domain {
                    space: &target_space,
                    time: target.time_axis(),
                },
            },
            RegisteredRelation {
                namespace: cut.namespace,
                record: &record,
                registered_at,
            },
            cut,
            flow_model::Limits {
                bytes: record.encoded_bytes()?.min(p.limits.bytes),
                ..p.limits
            },
            &mut charge,
        )?;
        let assigned = AssetSlice::new(asset_key, Some(source.selection().clone()))?;
        if !selected.slices().contains(&assigned) {
            return Err(EVIDENCE_MISMATCH);
        }
        if let Some(id) = query.materialization {
            asset::content_ref(id, "materialization")?;
            if birth(c, id)? > cut.sequence {
                return Err(CUT_UNAVAILABLE);
            }
        }
        let (completion, launch) = child_facts(
            c,
            p,
            at,
            query.workflow,
            producer_command,
            &upstream,
            source.selection(),
        )?;
        let latest = match completion {
            Some(completed) => latest_materialization(
                c,
                p,
                &owner,
                (completed, at),
                producer_command,
                query.asset_binding,
            )?,
            None => None,
        };
        if let Some(expected) = query.materialization
            && latest.as_ref().is_none_or(|(id, _)| expected != id)
        {
            return Err(EVIDENCE_MISMATCH);
        }
        let materialization = latest
            .map(|(id, sequence)| {
                let pair = self.read_workflow_mapped_pair_inner(MappedPairQuery {
                    at: MappedHistoryCut {
                        cut: PortCut { sequence, ..cut },
                        ..query.at
                    },
                    workflow: query.workflow,
                    input: &input,
                    relation,
                    anchor: target.selection(),
                    materialization: &id,
                })?;
                if pair.asset_binding != query.asset_binding || pair.slice != assigned {
                    return Err(EVIDENCE_MISMATCH);
                }
                Ok((pair.accepted, sequence))
            })
            .transpose()?;
        let activity = match &launch {
            ChildActivity::Idle => Activity::Idle,
            ChildActivity::Permitted(id) => Activity::InFlight { reference: id },
            ChildActivity::Unknown => Activity::Unknown,
        };
        let invocation = InvocationId {
            run: text(&initial["records"]["run"]["record_id"])?.into(),
            revision: definition_id.into(),
            task: query.task.into(),
        };
        let inputs = [InputBinding {
            input: &input,
            upstream: &upstream,
            selection: ports::Selection::Mapped(&selected),
        }];
        let batch = [InvocationPorts {
            invocation: &invocation,
            owner: &consumer,
            inputs: &inputs,
            outputs: &[],
        }];
        let plan = ports::plan(
            &batch,
            &BTreeSet::from([upstream.clone()]),
            cut,
            p.query_rows,
            &mut |_, _, slice| {
                Ok(materialization
                    .as_ref()
                    .filter(|_| slice == &assigned)
                    .map(|(pin, _)| pin.clone()))
            },
        )?;
        let report = condition::explain(
            &plan,
            PortCut {
                sequence: query.since,
                ..cut
            },
            |cut, _, slice, evidence| {
                let exact_child = slice == &assigned;
                Ok(SliceFacts {
                    cut,
                    absence_proven: false,
                    materialized_at: match evidence {
                        Evidence::Accepted(_) => {
                            materialization.as_ref().map(|(_, sequence)| *sequence)
                        }
                        _ => None,
                    },
                    activity: if exact_child {
                        activity
                    } else {
                        Activity::Unknown
                    },
                })
            },
        )?;
        let update = report
            .eligible()
            .find_map(|candidate| match candidate.coverage {
                Coverage::NewlyAccepted { pin, .. } if candidate.slice == &assigned => Some(pin),
                _ => None,
            })
            .map(|pin| {
                // A retry or an overlapping delta can rediscover this exact
                // update. Neither the comparison cuts nor the target are part
                // of its identity: a changed target must conflict on that key.
                let operands = serde_json::to_vec(&(
                    "rustflow/mapped-sensor-update/v1",
                    cut.namespace,
                    owner.incarnation.as_str(),
                    query.workflow,
                    &input,
                    relation,
                    target.selection(),
                    query.asset_binding,
                    pin,
                ))
                .map_err(|_| EVIDENCE_MISMATCH)?;
                Ok(format!(
                    "mapped-update-v1:{}",
                    flow_model::identity::blob_digest(&operands)
                ))
            })
            .transpose()?;
        read_operation::native_owned_memory(c, 4096 + 4096 * report.candidates().len())?;
        let candidates: Vec<_> = report.candidates().iter().map(candidate_json).collect();
        Ok((
            object!({
                "version":1, "expression":report.expression(),
                "scope":"ORIGINAL_WORKFLOW_PRODUCER_CHILD",
                "workspace_id":cut.namespace, "incarnation":query.at.incarnation,
                "read_cut":cut.sequence.to_string(), "since":query.since.to_string(),
                "workflow_id":query.workflow, "workspace_plan":&initial["records"]["plan"]["record_id"],
                "consumer_command_id":consumer_command, "producer_command_id":producer_command,
                "input":input, "upstream":upstream, "relation":relation, "anchor":target.selection(),
                "asset_binding":query.asset_binding, "producer_assignment":source.selection(),
                "any_updated":truth(report.quantify_input(0, Quantifier::Any, Candidate::newly_accepted).ok_or(UNSUPPORTED)?),
                "any_in_flight":truth(report.quantify_input(0, Quantifier::Any, Candidate::in_flight).ok_or(UNSUPPORTED)?),
                "candidates":candidates, "execution_authorized":false
            }),
            update,
        ))
    }
}

fn owner_at(context: ContextInspection<'_>) -> Result<OwnerStamp, Error> {
    let published_cut: bool = context
        .connection
        .query_row(
            "SELECT EXISTS (SELECT 1 FROM read_projection_versions
         WHERE projection_name='metadata' AND projection_version='1' AND entity_key='workspace'
           AND valid_from=?1 AND tombstone=0)",
            [context.cut],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    if !published_cut {
        return Err(CUT_UNAVAILABLE);
    }
    let summary = context.summary_fields()?;
    Ok(OwnerStamp {
        incarnation: text(&summary["incarnation"])?.into(),
        generation: sequence(&summary["generation"])?,
    })
}

fn registered(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    id: &str,
) -> Result<read_operation::ReadValue, Error> {
    let record = assets::registered_view(c, p, owner, cut, id)?;
    assets::validate_registered_closure(c, p, owner, cut, id)?;
    Ok(record)
}

fn birth(c: &Connection, id: &str) -> Result<u64, Error> {
    let birth: i64 = c
        .query_row(
            "SELECT created_sequence FROM records WHERE record_id=?1",
            [id],
            |row| row.get(0),
        )
        .optional()
        .map_err(db_error)?
        .ok_or(CUT_UNAVAILABLE)?;
    u64::try_from(birth).map_err(|_| Error("CORRUPT_STORE"))
}

fn latest_materialization(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    (completed, at): (i64, i64),
    child: &str,
    binding: &str,
) -> Result<Option<(String, u64)>, Error> {
    // Registration follows completion and has its own fact before native
    // acceptance can be observed. The facts primary key supplies reverse cut
    // order without sorting or consulting records born after `at`.
    let mut statement = c
        .prepare(
            "SELECT substr(entity_id,1,256), length(CAST(entity_id AS BLOB)), sequence
             FROM facts
             WHERE sequence>?1 AND sequence<=?2 AND kind='ASSET_RECORD_REGISTERED'
               AND entity_id GLOB 'materialization:*'
             ORDER BY sequence DESC LIMIT ?3",
        )
        .map_err(db_error)?;
    let limit = i64::try_from(p.query_rows).map_err(|_| Error("RESOURCE_LIMIT"))?;
    let mut rows = statement
        .query(params![completed, at, limit])
        .map_err(db_error)?;
    while let Some(row) = rows.next().map_err(db_error)? {
        read_operation::step(c, 1)?;
        let length: i64 = row.get(1).map_err(db_error)?;
        if !(1..=256).contains(&length) {
            return Err(Error("CORRUPT_STORE"));
        }
        let id: String = row.get(0).map_err(db_error)?;
        let sequence: i64 = row.get(2).map_err(db_error)?;
        let sequence = u64::try_from(sequence).map_err(|_| Error("CORRUPT_STORE"))?;
        let original = birth(c, &id)?;
        if original > sequence {
            return Err(Error("CORRUPT_STORE"));
        }
        if original < sequence {
            continue; // Re-registering an immutable record is not an update.
        }
        let record = assets::registered_view(c, p, owner, at, &id)?;
        if record["payload"]["producer_command_id"] == child
            && record["payload"]["asset_binding_id"] == binding
        {
            return Ok(Some((id, original)));
        }
    }
    // Exhausting the bounded scan is never proof of missing coverage.
    Ok(None)
}

enum ChildActivity {
    Idle,
    Permitted(String),
    Unknown,
}

fn child_facts(
    c: &Connection,
    p: &OperationalProfile,
    cut: i64,
    workflow: &str,
    child: &str,
    upstream: &TaskPort,
    source: &PartitionSelection,
) -> Result<(Option<i64>, ChildActivity), Error> {
    let admission = runtime_admissions::load(c, p, child)?;
    let Some(admission) = admission else {
        return Ok((None, ChildActivity::Unknown));
    };
    if sequence(&admission["committed_sequence"])? > cut {
        return Ok((None, ChildActivity::Unknown));
    }
    if admission["command"]["arguments"]["workflow_id"] != workflow
        || admission["command"]["arguments"]["task_path"] != upstream.owner().task_path()
        || PartitionSelection::parse(&admission["command"]["arguments"]["partition"], p.limits)?
            != *source
    {
        return Err(EVIDENCE_MISMATCH);
    }
    let completion = task_completions::read(c, p, child)?;
    if let Some(receipt) = completion {
        let committed = sequence(&receipt["committed_sequence"])?;
        if committed <= cut {
            let quiescent = receipt["shutdown"] == "QUIESCENT";
            let named_output = quiescent
                && receipt["execution"] == "SUCCEEDED"
                && receipt["outputs"][upstream.name()]["presence"] == "PRESENT";
            let activity = if quiescent {
                ChildActivity::Idle
            } else {
                ChildActivity::Unknown
            };
            return Ok((named_output.then_some(committed), activity));
        }
    }
    let launch_id = text(&admission["launch_intent_id"])?;
    let (launch, _) = launch::read_body_at(c, p, launch_id, cut)?;
    if launch["admission_command_id"] != child
        || launch["incarnation"] != admission["incarnation"]
        || launch["owner_generation"] != admission["owner_generation"]
    {
        return Err(EVIDENCE_MISMATCH);
    }
    let activity = if launch["state"] == "PERMITTED" {
        ChildActivity::Permitted(launch_id.into())
    } else {
        ChildActivity::Unknown
    };
    Ok((None, activity))
}

fn candidate_json(candidate: &Candidate<'_>) -> Value {
    let (coverage, pin, at) = match &candidate.coverage {
        Coverage::Missing => ("missing", None, None),
        Coverage::Current { pin, at } => ("current", Some(*pin), Some(at.to_string())),
        Coverage::NewlyAccepted { pin, at } => ("newly_accepted", Some(*pin), Some(at.to_string())),
        Coverage::AcceptanceOrderUnknown { pin } => ("acceptance_order_unknown", Some(*pin), None),
        Coverage::CoverageUnknown => ("unknown", None, None),
        Coverage::PlannedProducer { .. } => ("planned_producer", None, None),
    };
    let (activity, reference) = match candidate.activity {
        Activity::Idle => ("idle", None),
        Activity::InFlight { reference } => ("in_flight", Some(reference)),
        Activity::Unknown => ("unknown", None),
    };
    let decision = match candidate.decision {
        Decision::Eligible => "eligible",
        Decision::FalseInFlight => "false_in_flight",
        Decision::FalseCurrent => "false_current",
        Decision::UnknownCoverage => "unknown_coverage",
        Decision::UnknownAcceptanceOrder => "unknown_acceptance_order",
        Decision::UnknownPlannedProducer => "unknown_planned_producer",
        Decision::UnknownActivity => "unknown_activity",
    };
    object!({
        "slice":candidate.slice, "coverage":coverage, "accepted":pin,
        "materialized_at":at, "activity":activity, "activity_reference":reference,
        "decision":decision
    })
}

fn truth(truth: Truth) -> Value {
    match truth {
        Truth::True => Value::Bool(true),
        Truth::False => Value::Bool(false),
        Truth::Unknown => Value::Null,
    }
}
