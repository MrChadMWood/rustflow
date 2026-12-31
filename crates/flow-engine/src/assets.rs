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
//!
//! Partitions (R32-M4-01, PT-04b). A slot holding a partitioned asset is
//! keyed ([`crate::plan::SlotContract::keyed`]): a success carries one
//! instance `SLOT@KEY` per slice it reports. Each reported slice is one
//! record, `(asset, key)`, with the slice's `order_key`:
//!
//! - `coverage = value` for an instance carried as a value;
//! - `coverage = empty` for an instance the envelope reports empty
//!   ([`Envelope::empty`]): accepted evidence that the slice has no value
//!   (no output row, slot `""`, size 0). A plain asset slot may be reported
//!   empty too, a whole-asset record of key `""`.
//!
//! Requested coverage is the invocation's required output slices (fixed at
//! submission, [`crate::partition::TaskSlices`]); actual coverage is the
//! records an acceptance wrote. A required keyed slot must report every
//! requested slice, as a value or empty; an optional one any subset, the
//! rest staying requested and unfilled. A key outside the requested slices
//! is a contract violation, except on a `reported` output port (sparse
//! landing), where the body names its slices: a key of the domain inside
//! the asset's extent, and for a dynamic domain a key that is not a member
//! becomes one in the same transaction
//! ([`crate::partition::completion::register_keys`]).
//!
//! Checks over a partitioned asset are per slice: a verdict names its key
//! ([`ReportedCheck::partition`]), and each declared check gets one
//! `check_result` per slice materialized with a value. An empty slice has
//! no value to examine: it records no verdict and none may be reported.

use crate::envelope::{Envelope, instance};
use crate::partition::completion::Recording;
use flow_model::native_task::valid_key;
use flow_store_api::partitions::Coverage;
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
    /// The template the invocation's accepted success expands, written by
    /// submission only ([`crate::expansion`]): a plan declares templates
    /// in `PlanSpec.expand`, never here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expands: Option<String>,
}

impl TaskAssets {
    pub fn is_empty(&self) -> bool {
        self.outputs.is_empty()
            && self.checks.is_empty()
            && self.partitions.is_none()
            && self.expands.is_none()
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
    /// The slice of a partitioned asset the verdict is over; `None` for
    /// an unpartitioned asset.
    pub partition: Option<String>,
}

impl ReportedCheck {
    /// A verdict over an unpartitioned asset.
    pub fn whole(name: &str, verdict: CheckVerdict) -> Self {
        Self {
            name: name.to_owned(),
            verdict,
            partition: None,
        }
    }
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
/// or `None` when the envelope contradicts the declaration: a value or
/// empty report in a slot that materializes no asset, a keyed instance of
/// an unpartitioned asset or a plain one of a partitioned asset, a key
/// outside the requested slices (or, on a reported port, outside the
/// domain and extent), a required keyed slot missing a requested slice, or
/// a verdict that is undeclared, repeated, `not_run`, or over a slice the
/// success did not store a value for. Nothing for a failure.
///
/// `recording` is the invocation's requested slices and the order keys of
/// the slices the envelope names; the engine prepares it for every
/// invocation with partitions
/// ([`crate::partition::completion::prepare`]).
pub fn records(
    declared: &TaskAssets,
    acceptance: &AcceptanceRow,
    envelope: &Envelope,
    recording: Option<&Recording>,
) -> Option<Vec<Mutation>> {
    let mut mutations = Vec::new();
    // Slices stored with a value, which checks examine.
    let mut materialized: Vec<(&str, Option<&str>)> = Vec::new();
    let reported = || {
        envelope
            .outputs
            .iter()
            .map(|output| (output.slot.as_str(), Some(output)))
            .chain(envelope.empty.iter().map(|name| (name.as_str(), None)))
    };
    // A value or empty report names a slot of a declared asset.
    for (name, output) in reported() {
        let (slot, _) = instance(name);
        if declared.asset_of(slot).is_none() && output.is_none() {
            return None;
        }
    }
    for (asset, slot) in &declared.outputs {
        let bound = declared
            .partitions
            .as_ref()
            .is_some_and(|partitions| partitions.bindings.contains_key(asset));
        let requested = match (bound, recording) {
            (false, _) => None,
            (true, Some(recording)) => Some(recording.outputs.get(asset)?),
            (true, None) => return None,
        };
        let mut covered: Vec<&str> = Vec::new();
        for (name, output) in reported() {
            let (base, key) = instance(name);
            if base != slot {
                continue;
            }
            let order_key = match (requested, key) {
                (None, None) => 0,
                (Some(requested), Some(key)) => {
                    if !requested.reported && !requested.requested.contains(key) {
                        return None;
                    }
                    covered.push(key);
                    *requested.order.get(key)?
                }
                _ => return None,
            };
            if output.is_some() {
                materialized.push((asset, key));
            }
            mutations.push(Mutation::InsertMaterialization(MaterializationRow {
                commit: acceptance.commit.clone(),
                asset: asset.clone(),
                partition: key.map(str::to_owned),
                run: acceptance.invocation.run.clone(),
                task: acceptance.invocation.task.clone(),
                epoch: acceptance.epoch,
                attempt: acceptance.attempt.clone(),
                slot: output.map_or_else(String::new, |output| output.slot.clone()),
                size: output.map_or(0, |output| output.size()),
                digest: output.map_or_else(String::new, |output| output.digest()),
                accepted_at_ms: acceptance.accepted_at_ms,
                coverage: if output.is_some() {
                    Coverage::Value
                } else {
                    Coverage::Empty
                },
                order_key,
            }));
        }
        if let Some(requested) = requested
            && requested.required
            && !requested.reported
            && requested
                .requested
                .iter()
                .any(|key| !covered.contains(&key.as_str()))
        {
            return None;
        }
    }
    let mut seen: Vec<(&str, Option<&str>)> = Vec::new();
    for reported in &envelope.checks {
        let check = declared.checks.get(&reported.name)?;
        let at = (reported.name.as_str(), reported.partition.as_deref());
        if reported.verdict == CheckVerdict::NotRun
            || seen.contains(&at)
            || !materialized.contains(&(check.asset.as_str(), reported.partition.as_deref()))
        {
            return None;
        }
        seen.push(at);
    }
    for (name, check) in &declared.checks {
        for (asset, key) in &materialized {
            if *asset != check.asset {
                continue;
            }
            let verdict = envelope
                .checks
                .iter()
                .find(|reported| &reported.name == name && reported.partition.as_deref() == *key)
                .map_or(CheckVerdict::NotRun, |reported| reported.verdict);
            mutations.push(Mutation::InsertCheckResult(CheckResultRow {
                commit: acceptance.commit.clone(),
                check: name.clone(),
                asset: check.asset.clone(),
                partition: key.map(str::to_owned),
                run: acceptance.invocation.run.clone(),
                task: acceptance.invocation.task.clone(),
                severity: check.severity,
                verdict,
                accepted_at_ms: acceptance.accepted_at_ms,
            }));
        }
    }
    Some(mutations)
}

/// Whether every reported check is well formed on its own.
pub(crate) fn reported_well_formed(checks: &[ReportedCheck], limits: &crate::Limits) -> bool {
    checks.len() <= MAX_CHECKS.saturating_mul(limits.port_slices)
        && checks.iter().all(|check| {
            valid_check_name(&check.name)
                && check.verdict != CheckVerdict::NotRun
                && check
                    .partition
                    .as_deref()
                    .is_none_or(flow_core::slices::key::valid_slice)
        })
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
            expands: None,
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
