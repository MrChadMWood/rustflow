//! Historical read of one native workspace-assigned DATA pair, not a sparse
//! campaign selection or mapped execution authority.
use super::*;
use flow_model::{
    asset::{self, AssetPayload},
    partition::PartitionSelection,
    workflow::partitions::{
        MappedDataInput,
        ports::{AssetSlice, MaterializationPin, PortCut, PortKind, TaskOwner, TaskPort},
    },
};

#[path = "mapped_condition.rs"]
mod condition;
pub use condition::MappedConditionQuery;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MappedHistoryCut<'a> {
    pub cut: PortCut<'a>,
    pub incarnation: &'a str,
}

/// Selectors, not authority. The cut must be the selected materialization's
/// registration sequence; the relation and sole anchor must match the workflow.
#[derive(Clone, Copy)]
pub struct MappedPairQuery<'a> {
    pub at: MappedHistoryCut<'a>,
    pub workflow: &'a str,
    pub input: &'a TaskPort,
    pub relation: &'a str,
    pub anchor: &'a PartitionSelection,
    pub materialization: &'a str,
}

/// Provenance for the selected pair only; says nothing about other required or
/// missing slices, physical availability, or permission to submit a task.
#[derive(Debug, PartialEq, Eq)]
pub struct RetainedMappedPair {
    pub workspace: String,
    pub incarnation: String,
    pub evidence_sequence: u64,
    pub workflow: String,
    pub workspace_plan: String,
    pub consumer_command: String,
    pub input: TaskPort,
    pub upstream: TaskPort,
    pub relation: String,
    pub anchor: PartitionSelection,
    pub slice: AssetSlice,
    pub accepted: MaterializationPin,
    pub asset_binding: String,
    pub producer_attempt: String,
    pub result: String,
}

impl Snapshot<'_> {
    /// Reopen one historical pair in a live-layout local workspace, without
    /// changing this snapshot's opening cut or consulting current membership.
    /// No latest fallback, restored/archive route, writer or launch handoff.
    pub fn read_workflow_mapped_pair(
        &self,
        query: MappedPairQuery<'_>,
    ) -> Result<RetainedMappedPair, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            self.asset_reader_live()?;
            let tx = self.connection.unchecked_transaction().map_err(db_error)?;
            let pair = self.read_workflow_mapped_pair_inner(query)?;
            self.asset_reader_live()?;
            tx.commit().map_err(db_error)?;
            Ok(pair)
        })();
        operation.finish(&self.connection, result)
    }

    fn read_workflow_mapped_pair_inner(
        &self,
        query: MappedPairQuery<'_>,
    ) -> Result<RetainedMappedPair, Error> {
        let c = &self.connection;
        let p = self.profile;
        query.at.cut.validate()?;
        let cut = i64::try_from(query.at.cut.sequence).map_err(|_| Error("INVALID_PORT_CUT"))?;
        if self.restored
            || !(1..=self.cut).contains(&cut)
            || self.header["workspace_id"] != query.at.cut.namespace
            || self.header["incarnation"] != query.at.incarnation
        {
            return Err(Error("MAPPED_HISTORY_CUT_UNAVAILABLE"));
        }
        valid_intent(query.workflow)?;
        asset::content_ref(query.materialization, "materialization")?;
        asset::content_ref(query.relation, "partition_mapping")?;
        if query.input.kind() != PortKind::Input {
            return Err(Error("MAPPED_HISTORY_PORT_MISMATCH"));
        }
        let at_cut = c
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM records WHERE record_id=?1 AND created_sequence=?2)
                 AND EXISTS(SELECT 1 FROM workflows WHERE command_id=?3 AND intended_sequence<=?2)",
                params![query.materialization, cut, query.workflow],
                |row| row.get::<_, bool>(0),
            )
            .map_err(db_error)?;
        if !at_cut {
            return Err(Error("MAPPED_HISTORY_CUT_UNAVAILABLE"));
        }
        // This authenticates historical metadata/generation against the exact
        // cut, not the generation of the subsequently opened reader.
        let summary = ContextInspection {
            cut,
            ..self.context_inspection()
        }
        .summary_fields()?;
        let owner = OwnerStamp {
            incarnation: text(&summary["incarnation"])?.into(),
            generation: sequence(&summary["generation"])?,
        };
        let initial = workflows::initial(c, p, query.workflow)?.ok_or(Error("CORRUPT_STORE"))?;
        let command = &initial["command"];
        let definition = &initial["construction"]["definition"];
        let definition_id = text(&definition["record_id"])?;
        if command["workspace"] != query.at.cut.namespace
            || initial["incarnation"] != owner.incarnation
            || sequence(&initial["owner_generation"])? > owner.generation
            || sequence(&initial["committed_sequence"])? >= cut
            || definition_id != query.input.owner().definition_id()
        {
            return Err(Error("MAPPED_HISTORY_PORT_MISMATCH"));
        }
        let task_path = query.input.owner().task_path();
        let mut charge = |n| read_operation::step(c, n);
        let mut consumer = None;
        for task in definition["payload"]["tasks"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
        {
            charge(task_path.len() + text(&task["path"])?.len() + 1)?;
            if task["path"] == task_path {
                consumer = Some(task);
                break;
            }
        }
        let consumer = consumer.ok_or(Error("MAPPED_HISTORY_PORT_MISMATCH"))?;
        if consumer.get("input_windows").is_some()
            || !definition["payload"]["blueprint_provenance"].is_null()
            || !definition["payload"]["keyed_expansions"].is_null()
        {
            return Err(Error("MAPPED_HISTORY_UNSUPPORTED"));
        }
        let edge = MappedDataInput::parse_admitted(
            consumer["bindings"]
                .get(query.input.name())
                .ok_or(Error("MAPPED_HISTORY_PORT_MISMATCH"))?,
            p.limits,
            &mut charge,
        )?;
        if edge.mapping_relation_id() != query.relation {
            return Err(Error("MAPPED_HISTORY_RELATION_MISMATCH"));
        }
        let producer = edge.producer_task_path();
        let output = edge.output_name();
        let selections = &command["arguments"]["task_partitions"];
        let assignment = |task: &str| {
            PartitionSelection::parse(
                selections
                    .get(task)
                    .ok_or(Error("MAPPED_HISTORY_UNSUPPORTED"))?,
                p.limits,
            )
        };
        // initial() already authenticates this exact named relation and both
        // endpoint memberships/calendars at the original partition cut. It
        // does not authenticate any other port-specific anchor list.
        let anchor = assignment(task_path)?;
        if &anchor != query.anchor {
            return Err(Error("MAPPED_HISTORY_ANCHOR_MISMATCH"));
        }
        let source = assignment(producer)?;
        let producer_command = initial["task_commands"][producer]
            .as_str()
            .ok_or(Error("MAPPED_HISTORY_UNSUPPORTED"))?;
        let consumer_command = initial["task_commands"][task_path]
            .as_str()
            .ok_or(Error("MAPPED_HISTORY_UNSUPPORTED"))?;
        let record = assets::registered_view(c, p, &owner, cut, query.materialization)?;
        let payload = record.asset_payload()?;
        let AssetPayload::Materialization(receipt) = payload.as_ref() else {
            return Err(Error("CORRUPT_STORE"));
        };
        if receipt.producer_command_id != producer_command || receipt.definition_id != definition_id
        {
            return Err(Error("MAPPED_HISTORY_EVIDENCE_MISMATCH"));
        }
        // Re-derive the native materialization, including the exact completed
        // producer attempt, binding, named output and result at this cut.
        assets::validate_registered_closure(c, p, &owner, cut, query.materialization)?;
        let binding = assets::registered_view(c, p, &owner, cut, &receipt.asset_binding_id)?;
        let target = &binding["payload"]["target"];
        let completion =
            task_completions::read(c, p, producer_command)?.ok_or(Error("CORRUPT_STORE"))?;
        if target["kind"] != "PRODUCED"
            || target["output"]["task_path"] != producer
            || target["output"]["output_name"] != output
            || PartitionSelection::parse(
                &completion["command"]["arguments"]["partition"],
                p.limits,
            )? != source
        {
            return Err(Error("MAPPED_HISTORY_EVIDENCE_MISMATCH"));
        }
        let projection_bytes =
            2048 + definition_id.len() * 2 + producer.len() + task_path.len() + output.len();
        charge(projection_bytes)?;
        read_operation::native_owned_memory(
            c,
            projection_bytes + std::mem::size_of::<RetainedMappedPair>(),
        )?;
        Ok(RetainedMappedPair {
            workspace: text(&summary["workspace_id"])?.into(),
            incarnation: owner.incarnation,
            evidence_sequence: query.at.cut.sequence,
            workflow: query.workflow.into(),
            workspace_plan: text(&initial["records"]["plan"]["record_id"])?.into(),
            consumer_command: consumer_command.into(),
            input: query.input.clone(),
            upstream: TaskPort::asset_output(
                &TaskOwner::new(definition_id, producer, p.limits)?,
                output,
                p.limits,
            )?,
            relation: edge.mapping_relation_id().into(),
            anchor,
            slice: AssetSlice::new(&receipt.asset_key_id, Some(source))?,
            accepted: MaterializationPin::new(producer_command, query.materialization)?,
            asset_binding: receipt.asset_binding_id.clone(),
            producer_attempt: receipt.producer_attempt_id.clone(),
            result: receipt.result_id.clone(),
        })
    }
}

fn text(value: &Value) -> Result<&str, Error> {
    value.as_str().ok_or(Error("CORRUPT_STORE"))
}

fn sequence(value: &Value) -> Result<i64, Error> {
    text(value)?
        .parse::<i64>()
        .ok()
        .filter(|&n| n > 0)
        .ok_or(Error("CORRUPT_STORE"))
}
