//! Registered All inputs on the ordinary SQLite DAG. The derived revision
//! participates in native submit and exact resume, not just CLI readback.
use super::wire::{Plan, identifier};
use crate::{partition_registry, private_operator_config::read_private_config};
use flow_model::{
    Error,
    identity::{blob_digest, canonical},
    native_task::MAX_PREDECESSORS,
};
use flow_store::native_task::local_preview::MAX_TASKS;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
};

const INVALID: Error = Error("INVALID_ORDINARY_ALL_MAPPING");
const BINDING: Error = Error("ORDINARY_ALL_MAPPING_BINDING_MISMATCH");
const MAX_MEMBERS: usize = if MAX_PREDECESSORS as u32 >= MAX_TASKS {
    MAX_TASKS as usize - 1
} else {
    MAX_PREDECESSORS as usize
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct BoundAll {
    profile: PathBuf,
    pub(super) pin: String,
    plan_revision: String,
}

impl BoundAll {
    pub(super) fn validate(&self, plan: &Plan) -> Result<(), Error> {
        let uid = rustix::process::getuid();
        if uid != rustix::process::geteuid() {
            return Err(BINDING);
        }
        let checked = prepare(&self.profile, uid.as_raw(), plan)?;
        if checked.pin != self.pin || checked.plan_revision != self.plan_revision {
            return Err(BINDING);
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    version: u8,
    registry: PathBuf,
    workspace_id: String,
    read_cut: String,
    mapping_revision: String,
    anchor_index: usize,
    consumer: String,
    /// One row per member in the registered canonical order; explicit index
    /// checks prevent an omitted/reordered row from rebinding a different key.
    inputs: Vec<Input>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Input {
    member_index: usize,
    coordinate: BTreeMap<String, Value>,
    input: String,
    producer: String,
}

struct Prepared {
    pin: String,
    plan_revision: String,
    report: Value,
}

pub(super) fn revision(graph: &str, pin: &str) -> String {
    blob_digest(format!("rustflow/ordinary-all-plan/v1\0{graph}\0{pin}").as_bytes())
}

pub(in crate::runner) fn bind(path: &Path, uid: u32) -> Result<Value, Error> {
    let plan = Plan::read(std::io::stdin().lock()).map_err(|_| INVALID)?;
    let Prepared {
        pin,
        plan_revision,
        mut report,
    } = prepare(path, uid, &plan)?;
    report["pin"] = json!(pin);
    report["plan_revision"] = json!(plan_revision);
    Ok(report)
}

fn prepare(path: &Path, uid: u32, plan: &Plan) -> Result<Prepared, Error> {
    let profile: Profile = read_private_config(path, uid, 64 * 1024)?;
    let cut = profile.read_cut.parse::<i64>().map_err(|_| INVALID)?;
    if profile.version != 1
        || cut <= 0
        || profile.read_cut != cut.to_string()
        || !identifier(&profile.consumer)
        || profile.inputs.len() > MAX_MEMBERS
    {
        return Err(INVALID);
    }
    let mut expected = BTreeMap::new();
    let mut producers = BTreeSet::new();
    for (index, row) in profile.inputs.iter().enumerate() {
        if index != row.member_index
            || !identifier(&row.input)
            || !identifier(&row.producer)
            || row.producer == profile.consumer
            || !producers.insert(row.producer.as_str())
            || expected
                .insert(row.input.clone(), row.producer.clone())
                .is_some()
        {
            return Err(BINDING);
        }
    }
    let graph = plan.graph_revision().map_err(|_| INVALID)?;
    if plan.artifacts
        || plan.has_objects()
        || plan.has_named()
        || plan.has_deferral()
        || plan.placement.is_some()
        || plan.repair_source.is_some()
        || plan.requested_asset.is_some()
        || plan.requested_assets.is_some()
        || plan.completed_empty
        || plan.empty_asset.is_some()
        || plan.tasks.len() != expected.len() + 1
        || !plan.tasks.iter().any(|task| task.name == profile.consumer)
        || plan.tasks.iter().any(|task| {
            task.retry.is_some()
                || task.loss_policy.is_some()
                || task.deadline_at_ms.is_some()
                || task.trigger_rule.is_some()
                || !task.after.is_empty()
                || !task.assets.is_empty()
                || task.subsettable
                || if task.name == profile.consumer {
                    task.inputs != expected
                } else {
                    !task.inputs.is_empty() || !producers.contains(task.name.as_str())
                }
        })
    {
        return Err(BINDING);
    }
    partition_registry::read_registered(
        &profile.registry,
        &profile.workspace_id,
        |snapshot, limits| {
            let snapshot = snapshot.registered_all_upstream(
                &profile.workspace_id,
                cut,
                &profile.mapping_revision,
                profile.anchor_index,
                MAX_MEMBERS,
            )?;
            let members = snapshot["members"].as_array().ok_or(INVALID)?;
            if members.len() != profile.inputs.len() {
                return Err(BINDING);
            }
            let required: Vec<_> = members
                .iter()
                .zip(&profile.inputs)
                .map(|(coordinate, row)| {
                    if *coordinate != json!(row.coordinate) {
                        return Err(BINDING);
                    }
                    Ok(json!({
                        "member_index": row.member_index,
                        "coordinate": coordinate,
                        "input": row.input,
                        "producer": row.producer,
                    }))
                })
                .collect::<Result<_, _>>()?;
            let report = json!({
                "format": "rustflow/ordinary-all-input/v1",
                "snapshot": snapshot,
                "consumer": profile.consumer,
                "requirements": if required.is_empty() { "NO_DEPENDENCIES" } else { "REQUIRED" },
                "required_inputs": required,
            });
            let pin = blob_digest(&canonical(&report, limits)?);
            Ok(Prepared {
                plan_revision: revision(&graph, &pin),
                pin,
                report,
            })
        },
    )
}
