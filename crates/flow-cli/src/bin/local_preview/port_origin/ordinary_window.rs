//! Owner-pinned monthly selection over the stock ordinary SQLite DAG.
use super::Plan;
use crate::{
    private_operator_config::{read_private_config, validate_private_database},
    runner::wire::identifier,
};
use flow_core::partition::window;
use flow_model::{
    Error, Limits,
    asset::{AssetPayload, PartitionSpace},
    identity::{blob_digest, content_id},
    partition::{
        MappingRelation, PinnedSpace,
        time::TimeAxisFields,
        window::{LocalGrain, LocalWindow},
    },
};
use flow_store::native_task::{CommandError, SqliteTaskStore};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    path::Path,
};

const INVALID: Error = Error("INVALID_ORDINARY_MONTHLY_WINDOW");
const BINDING: Error = Error("ORDINARY_MONTHLY_WINDOW_BINDING_MISMATCH");
const NATIVE: Error = Error("ORDINARY_MONTHLY_WINDOW_READ_UNCONFIRMED");
const LIMITS: Limits = Limits {
    bytes: 16 * 1024,
    depth: 16,
    nodes: 4096,
    integer_digits: 20,
};
const MAX_MEMBERS: usize = 16;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    version: u8,
    consumer: String,
    tzif_hex: String,
    horizon_start_utc: i64,
    horizon_end_utc: i64,
    anchor_local_seconds: i64,
    preceding_months: i64,
    members: Vec<Member>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Member {
    utc_seconds: i64,
    producer: String,
    input: String,
}

pub(super) fn execute(verb: &str, args: &[OsString], uid: u32) -> Result<Value, Error> {
    let [path, operands @ ..] = args else {
        return Err(INVALID);
    };
    let profile: Profile = read_private_config(Path::new(path), uid, 64 * 1024)?;
    let (pin, expected, mut report) = profile.prepare()?;
    match (verb, operands) {
        ("bind-window" | "run-window", _) => {
            let plan = Plan::read(std::io::stdin().lock()).map_err(|_| INVALID)?;
            if plan.artifacts
                || plan.has_objects()
                || plan.has_named()
                || plan.has_deferral()
                || plan.placement.is_some()
                || plan.repair_source.is_some()
                || plan.tasks.iter().any(|task| {
                    task.retry.is_some()
                        || task.loss_policy.is_some()
                        || task.deadline_at_ms.is_some()
                        || task.trigger_rule.is_some()
                        || !task.after.is_empty()
                        || !task.assets.is_empty()
                })
                || !plan
                    .tasks
                    .iter()
                    .any(|task| task.name == profile.consumer && task.inputs == expected)
            {
                return Err(BINDING);
            }
            let revision = plan.digest().map_err(|_| INVALID)?;
            match (verb, operands) {
                ("bind-window", []) => {}
                ("run-window", [expected_pin, expected_revision])
                    if expected_pin.to_str() == Some(&pin)
                        && expected_revision.to_str() == Some(&revision) => {}
                _ => return Err(BINDING),
            }
            report["plan_revision"] = json!(revision);
        }
        ("inspect-window", [db, expected_pin, revision, incarnation]) => {
            if expected_pin.to_str() != Some(&pin) {
                return Err(BINDING);
            }
            let revision = revision.to_str().ok_or(INVALID)?;
            let incarnation = incarnation.to_str().ok_or(INVALID)?;
            let db = Path::new(db);
            validate_private_database(db, uid)?;
            let store = SqliteTaskStore::open_read_only(db).map_err(|_| NATIVE)?;
            let evidence = store
                .read_ordinary_window_inputs(incarnation, revision, &profile.consumer, &expected)
                .map_err(|error| match error {
                    CommandError::Rejected(_) => BINDING,
                    _ => NATIVE,
                })?;
            report["plan_revision"] = json!(revision);
            report["incarnation"] = json!(incarnation);
            report["output_evidence"] = json!(evidence);
        }
        _ => return Err(INVALID),
    }
    Ok(report)
}

impl Profile {
    fn prepare(&self) -> Result<(String, BTreeMap<String, String>, Value), Error> {
        if self.version != 1
            || !identifier(&self.consumer)
            || !(0..=1).contains(&self.preceding_months)
            || self.members.len() > MAX_MEMBERS
            || !self
                .members
                .windows(2)
                .all(|w| w[0].utc_seconds < w[1].utc_seconds)
            || self.members.iter().any(|row| {
                !identifier(&row.input)
                    || !identifier(&row.producer)
                    || row.producer == self.consumer
            })
            || self
                .members
                .iter()
                .map(|row| &row.producer)
                .collect::<BTreeSet<_>>()
                .len()
                != self.members.len()
        {
            return Err(INVALID);
        }
        let mut budget = 128 * 1024usize;
        let mut charge = |units| {
            budget = budget.checked_sub(units).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        };
        let month = LocalWindow::containing(LocalGrain::Month, self.anchor_local_seconds, 0)?;
        if month.start() != self.anchor_local_seconds {
            return Err(INVALID);
        }
        let civil = LocalWindow::containing(
            LocalGrain::Month,
            self.anchor_local_seconds,
            self.preceding_months,
        )?;
        // Native space members are ordered by canonical bytes (decimal text
        // for an int coordinate), rather than by UTC value.
        let indexed: BTreeMap<_, _> = self
            .members
            .iter()
            .map(|member| (member.utc_seconds.to_string(), member))
            .collect();
        let source = space("utc_seconds", indexed.keys().cloned())?;
        let target = space("month_start_local", [month.start().to_string()])?;
        let time_axis = json!({
            "space_revision_id": source.id(), "axis": "utc_seconds", "tzif_hex": self.tzif_hex,
            "start_utc": self.horizon_start_utc.to_string(), "end_utc": self.horizon_end_utc.to_string(),
        });
        let calendar = TimeAxisFields::parse(&time_axis, LIMITS, &mut charge)?
            .compile_with_future_rules(&source, LIMITS, &mut charge)?;
        let intervals =
            calendar.resolve_local_window_unique_boundaries(civil, LIMITS, &mut charge)?;
        let selected = window::select(&source, "utc_seconds", &intervals, LIMITS, &mut charge)?;
        let pairs: Vec<_> = selected
            .member_indices()
            .iter()
            .map(|&index| (index, 0))
            .collect();
        let relation = MappingRelation::new(&source, &target, &pairs, LIMITS)?;
        let relation = serde_json::to_value(&relation).map_err(|_| INVALID)?;
        let relation_revision = content_id("partition_mapping", &relation, LIMITS)?;
        let ordered: Vec<_> = indexed.values().collect();
        let mut bindings = BTreeMap::new();
        let mut required = Vec::new();
        for &index in selected.member_indices() {
            let member = ordered[index];
            if bindings
                .insert(member.input.clone(), member.producer.clone())
                .is_some()
            {
                return Err(BINDING);
            }
            required.push(
                json!({"source_member": index, "utc_seconds": member.utc_seconds,
                "input": member.input, "producer": member.producer}),
            );
        }
        let mut report = json!({
            "version": 1, "consumer": self.consumer, "execution_authorized": false,
            "calendar_contract_id": calendar.contract_id(), "source_digest": calendar.source_digest(),
            "window_start_local": civil.start(), "window_end_local": civil.end(), "utc_intervals": intervals,
            "source_space_revision": source.id(), "target_space_revision": target.id(),
            "time_axis_binding_id": content_id("partition_time_axis", &time_axis, LIMITS)?,
            "mapping_relation_revision": relation_revision,
            "required_inputs": required,
        });
        let pin = blob_digest(&flow_model::identity::canonical(
            &json!({
                "format": "rustflow/ordinary-monthly-window/v1", "profile": self, "selection": report,
            }),
            Limits {
                bytes: 96 * 1024,
                ..LIMITS
            },
        )?);
        report["window_pin"] = json!(pin);
        Ok((pin, bindings, report))
    }
}

fn space(axis: &str, decimals: impl IntoIterator<Item = String>) -> Result<PinnedSpace, Error> {
    let members = decimals
        .into_iter()
        .map(|decimal| BTreeMap::from([(axis.into(), json!({"tag":"int", "decimal": decimal}))]))
        .collect();
    let record = AssetPayload::Partitions(PartitionSpace {
        axes: vec![axis.into()],
        members,
        axis_definitions: BTreeMap::new(),
    })
    .record(LIMITS)?;
    PinnedSpace::from_record(&record, LIMITS)
}
