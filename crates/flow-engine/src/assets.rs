//! Asset materializations and check verdicts (G-04).
//!
//! A task may declare, per asset key it produces, the output slot that
//! holds the asset's value, and checks over those assets ([`TaskAssets`],
//! in [`crate::PlanSpec::assets`]). The declaration is stored on the
//! invocation at submission (`invocation.assets`). When a success is
//! accepted, the same transaction records one `materialization` row per
//! declared asset whose slot the success stored, and one `check_result`
//! row per declared check over a materialized asset: the verdict the
//! envelope reports ([`ReportedCheck`]), or `not_run` when it reports none.
//! Nothing is inferred from task code or a value's bytes: a materialization
//! is exactly an accepted value in a declared asset slot, and a verdict is
//! exactly what the task reported. A verdict never decides the outcome.

use crate::envelope::Envelope;
use flow_model::native_task::valid_key;
use flow_store_api::{
    AcceptanceRow, CheckResultRow, CheckSeverity, CheckVerdict, MaterializationRow, Mutation,
};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};
use std::collections::BTreeMap;

/// Most checks one task declares.
pub const MAX_CHECKS: usize = 64;
/// Longest check name, in bytes.
pub const MAX_CHECK_NAME_BYTES: usize = 128;

/// What a task's outputs materialize, and the checks over them.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskAssets {
    /// Asset key to the output slot that holds its value.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub outputs: BTreeMap<String, String>,
    /// Check name to the asset it examines and its severity.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub checks: BTreeMap<String, CheckSpec>,
    /// The invocation's partition document, written by submission only
    /// ([`crate::partition::TaskPartitions`]): a plan declares partitions
    /// in `PlanSpec.partitions`, never here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partitions: Option<crate::partition::TaskPartitions>,
}

impl TaskAssets {
    pub fn is_empty(&self) -> bool {
        self.outputs.is_empty() && self.checks.is_empty() && self.partitions.is_none()
    }

    /// The stored `invocation.assets` text: `{}` when none.
    pub fn text(&self) -> String {
        serde_json::to_string(self).expect("task assets serialize")
    }

    /// Parse stored `invocation.assets` text.
    pub fn parse(text: &str) -> Option<Self> {
        serde_json::from_str(text).ok()
    }

    /// The asset a slot materializes.
    pub fn asset_of(&self, slot: &str) -> Option<&str> {
        self.outputs
            .iter()
            .find(|(_, known)| known.as_str() == slot)
            .map(|(asset, _)| asset.as_str())
    }
}

/// One declared check: the asset it examines, and how a failure counts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckSpec {
    pub asset: String,
    #[serde(
        default = "error_severity",
        skip_serializing_if = "is_error",
        serialize_with = "severity_out",
        deserialize_with = "severity_in"
    )]
    pub severity: CheckSeverity,
}

fn error_severity() -> CheckSeverity {
    CheckSeverity::Error
}

fn is_error(severity: &CheckSeverity) -> bool {
    *severity == CheckSeverity::Error
}

fn severity_out<S: Serializer>(severity: &CheckSeverity, to: S) -> Result<S::Ok, S::Error> {
    to.serialize_str(severity.as_str())
}

fn severity_in<'de, D: Deserializer<'de>>(from: D) -> Result<CheckSeverity, D::Error> {
    let text = String::deserialize(from)?;
    CheckSeverity::parse(&text).ok_or_else(|| D::Error::custom("unknown severity"))
}

/// One verdict a successful body reports: `Pass`, `Fail` or `Error`
/// (could not be evaluated). `NotRun` is never reported; it is what a
/// declared check without a report records.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ReportedCheck {
    pub name: String,
    pub verdict: CheckVerdict,
}

/// Whether a check name is well formed.
pub fn valid_check_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_CHECK_NAME_BYTES
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-.".contains(&b))
}

/// Why a task's asset declaration is not admissible, or `None`.
pub fn problem(assets: &TaskAssets, slots: &[&str]) -> Option<String> {
    if assets.partitions.is_some() {
        return Some("partitions are declared in the plan's partitions facet".to_owned());
    }
    let mut used: Vec<&str> = Vec::new();
    for (asset, slot) in &assets.outputs {
        if !crate::structure::valid_asset_key(asset) {
            return Some(format!("asset key {asset:?} is not a valid asset key"));
        }
        if !slots.contains(&slot.as_str()) {
            return Some(format!(
                "asset {asset} names slot {slot}, which the task does not declare"
            ));
        }
        if used.contains(&slot.as_str()) {
            return Some(format!("slot {slot} materializes more than one asset"));
        }
        used.push(slot);
    }
    if assets.checks.len() > MAX_CHECKS {
        return Some(format!("at most {MAX_CHECKS} checks per task"));
    }
    for (name, check) in &assets.checks {
        if !valid_check_name(name) {
            return Some(format!("check name {name:?} is not valid"));
        }
        if !assets.outputs.contains_key(&check.asset) {
            return Some(format!(
                "check {name} examines {}, which the task does not materialize",
                check.asset
            ));
        }
    }
    None
}

/// The materializations and check results an accepted success records,
/// or `None` when the envelope's verdicts contradict the declaration (an
/// undeclared check, a repeated one, `not_run` reported, or a verdict over
/// an asset the success did not store). Nothing for a failure.
pub fn records(
    declared: &TaskAssets,
    acceptance: &AcceptanceRow,
    envelope: &Envelope,
) -> Option<Vec<Mutation>> {
    let mut mutations = Vec::new();
    let mut materialized: Vec<&str> = Vec::new();
    for (asset, slot) in &declared.outputs {
        let Some(output) = envelope.outputs.iter().find(|o| &o.slot == slot) else {
            continue;
        };
        materialized.push(asset);
        mutations.push(Mutation::InsertMaterialization(MaterializationRow {
            commit: acceptance.commit.clone(),
            asset: asset.clone(),
            partition: None,
            run: acceptance.invocation.run.clone(),
            task: acceptance.invocation.task.clone(),
            epoch: acceptance.epoch,
            attempt: acceptance.attempt.clone(),
            slot: slot.clone(),
            size: output.size(),
            digest: output.digest(),
            accepted_at_ms: acceptance.accepted_at_ms,
            coverage: flow_store_api::partitions::Coverage::Value,
            order_key: 0,
        }));
    }
    let mut seen: Vec<&str> = Vec::new();
    for reported in &envelope.checks {
        let check = declared.checks.get(&reported.name)?;
        if reported.verdict == CheckVerdict::NotRun
            || seen.contains(&reported.name.as_str())
            || !materialized.contains(&check.asset.as_str())
        {
            return None;
        }
        seen.push(&reported.name);
    }
    for (name, check) in &declared.checks {
        if !materialized.contains(&check.asset.as_str()) {
            continue;
        }
        let verdict = envelope
            .checks
            .iter()
            .find(|reported| &reported.name == name)
            .map_or(CheckVerdict::NotRun, |reported| reported.verdict);
        mutations.push(Mutation::InsertCheckResult(CheckResultRow {
            commit: acceptance.commit.clone(),
            check: name.clone(),
            asset: check.asset.clone(),
            partition: None,
            run: acceptance.invocation.run.clone(),
            task: acceptance.invocation.task.clone(),
            severity: check.severity,
            verdict,
            accepted_at_ms: acceptance.accepted_at_ms,
        }));
    }
    Some(mutations)
}

/// Whether every reported check is well formed on its own.
pub(crate) fn reported_well_formed(checks: &[ReportedCheck]) -> bool {
    checks.len() <= MAX_CHECKS
        && checks
            .iter()
            .all(|check| valid_check_name(&check.name) && check.verdict != CheckVerdict::NotRun)
}

/// The published identity of one engine materialization:
/// `materialization:` and the SHA-256 of `rustflow/engine-materialization/v1`,
/// the deployment namespace, the commit, the asset key and the partition
/// key (empty for the whole asset), NUL-separated. It names no value bytes.
pub fn materialization_id(
    namespace: &str,
    commit: &str,
    asset: &str,
    partition: Option<&str>,
) -> String {
    let digest = flow_model::identity::blob_digest(
        format!(
            "rustflow/engine-materialization/v1\0{namespace}\0{commit}\0{asset}\0{}",
            partition.unwrap_or("")
        )
        .as_bytes(),
    );
    format!("materialization:{digest}")
}

/// The contract identity of a declared check: the SHA-256 of
/// `rustflow/engine-check/v1`, the task, the check name and its asset.
pub fn check_contract(task: &str, check: &str, asset: &str) -> String {
    flow_model::identity::blob_digest(
        format!("rustflow/engine-check/v1\0{task}\0{check}\0{asset}").as_bytes(),
    )
}

/// Whether a slot name is usable for an asset value.
pub fn valid_slot(slot: &str) -> bool {
    valid_key(slot)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_stored_text_omits_what_is_not_declared() {
        assert_eq!(TaskAssets::default().text(), "{}");
        let assets = TaskAssets {
            outputs: BTreeMap::from([("s:a".into(), "asset.0".into())]),
            checks: BTreeMap::from([
                (
                    "positive".into(),
                    CheckSpec {
                        asset: "s:a".into(),
                        severity: CheckSeverity::Error,
                    },
                ),
                (
                    "labelled".into(),
                    CheckSpec {
                        asset: "s:a".into(),
                        severity: CheckSeverity::Warn,
                    },
                ),
            ]),
            partitions: None,
        };
        let text = assets.text();
        assert_eq!(
            text,
            r#"{"outputs":{"s:a":"asset.0"},"checks":{"labelled":{"asset":"s:a","severity":"warn"},"positive":{"asset":"s:a"}}}"#
        );
        assert_eq!(TaskAssets::parse(&text), Some(assets.clone()));
        assert_eq!(problem(&assets, &["asset.0"]), None);
        assert!(problem(&assets, &["return"]).is_some());
    }
}
