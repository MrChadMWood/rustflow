//! Explicit semantic compatibility, independent of DDL source provenance.
use flow_model::{Error, Limits, identity, json, value};
use serde_json::Value;
#[cfg(test)]
#[path = "m7_compatibility_tests.rs"]
mod m7_compatibility_tests;
pub const HEADER_MAGIC: &[u8; 5] = b"lf/2\n";
pub const RETENTION_DELETION: &str = "managed-blob-retention-deletion";
/// Saved plans introduce durable retention roots and a distinct readiness policy.
pub const SAVED_WORKFLOW_PLANS: &str = "bound-workflow-plans";
pub const EXTERNAL_EFFECTS: &str = "external-effect-intents";
pub const EFFECT_RECONCILIATION_PUBLICATION: &str = "external-effect-reconciliation-publication";
pub const MANIFEST_SOURCE: &str = include_str!("../../../contracts/storage-contracts-v1.json");
pub const UNSTARTED_CANCEL: &str = "workflow-unstarted-cancel";
pub const CANCEL_OUTCOME: &str = "workflow-cancel-outcome";
pub const KEYED_DISCOVERY: &str = "keyed-discovery";
pub const EXPANSION_SEAL: &str = "workflow-keyed-expansion-seal";
pub const EXPANSION_CHILDREN: &str = "workflow-expansion-child-members";
pub const EXPANSION_FAMILIES: &str = "workflow-expansion-family-outcome";
pub const FINALIZATION_RECOVERY: &str = "workflow-finalization-recovery";
pub const CLOSED_FINALIZATION_RECOVERY: &str = "workflow-closed-finalization-recovery";
pub const TASK_UNKNOWN_RECONCILIATION: &str = "workflow-task-unknown-reconciliation";
pub const TASK_PROPOSAL_RETENTION: &str = "workflow-task-proposal-retention";
pub const TASK_RETAINED_PUBLICATION: &str = "workflow-retained-task-publication";
pub const SOURCE_FINALIZATION_RECOVERY: &str = "source-closed-finalization-recovery";
pub const SOURCE_INVOCATION_EXECUTION: &str = "source-invocation-execution";
pub const SOURCE_INVOCATION_RECOVERY: &str = "source-invocation-recovery";
pub const SOURCE_INTENTION_RECOVERY: &str = "source-workflow-intention-recovery";
pub const EXPANSION_CONTROL_JOIN: &str = "workflow-expansion-control-join";
pub const EXPANSION_COLLECTION_DATA: &str = "workflow-expansion-collection-data";
pub const ASSET_COLLECTION_CONSUMPTION: &str = "asset-materialization-collection-consumption";
pub const TERMINAL_HANDLERS: &str = "workflow-terminal-handlers";
pub const ALL_DONE_MIN_ONE_SUCCESS: &str = "workflow-all-done-min-one-success";
pub const ONE_FAILED: &str = "workflow-one-failed";
pub const EARLY_COMPLETION_JOINS: &str = "workflow-early-completion-joins";
pub const WORKFLOW_BRANCHES: &str = "workflow-direct-path-branches";
pub const DECLARED_EXPANSIONS: &str = "workflow-declared-keyed-expansions";
pub const DECLARED_EXPANSION_GENERATIONS: &str = "workflow-declared-expansion-generations";
pub const RESOURCE_SCOPE: &str = "workflow-resource-scope";
pub const INVOCATION_BUDGET: &str = "workflow-invocation-budget";
pub const INVOCATION_CLOCK_DOMAIN: &str = "workflow-invocation-clock-domain";
pub const INVOCATION_EXECUTION: &str = "workflow-invocation-execution";
pub const INVOCATION_RECOVERY: &str = "workflow-invocation-recovery";
pub const INVOCATION_MAPPED_RECOVERY: &str = "workflow-invocation-mapped-recovery";
pub const INVOCATION_CANCEL_RECOVERY: &str = "workflow-invocation-cancel-recovery";
pub const BUILDER_CYCLE_DIAGNOSTIC: &str = "builder-cycle-diagnostic";
pub const BLUEPRINT_PROVENANCE: &str = "blueprint-provenance";
pub const PREPARED_MODULE_IDENTITY: &str = "prepared-module-identity";
/// Civil MONTH window grammar; selected only at fresh explicit initialization.
pub const MONTHLY_CALENDAR_WINDOWS: &str = "monthly-calendar-windows";
/// Independent bounded schema evidence; selected only at fresh explicit initialization.
pub const OUTPUT_SCHEMA_CHECKS: &str = "output-schema-checks";
pub const EVENT_TIME_FRESHNESS: &str = "event-time-freshness-grant";
#[cfg(all(test, target_os = "linux"))]
pub(crate) const TEST_WORKFLOW_MAPPED_SELECTION: &str = "test-workflow-mapped-selection";

#[cfg(test)]
#[test]
fn monthly_windows_are_fresh_opt_in_and_require_exact_supported_meaning() {
    let legacy = manifest().unwrap();
    assert!(
        legacy["required_contracts"]
            .get(MONTHLY_CALENDAR_WINDOWS)
            .is_none()
    );
    validate_manifest(&legacy).unwrap();
    let mut selected = legacy.clone();
    selected["required_contracts"][MONTHLY_CALENDAR_WINDOWS] = serde_json::json!(1);
    validate_manifest(&selected).unwrap();
    for version in [
        serde_json::json!(null),
        serde_json::json!(true),
        serde_json::json!("1"),
        serde_json::json!(2),
    ] {
        selected["required_contracts"][MONTHLY_CALENDAR_WINDOWS] = version;
        assert_eq!(
            validate_manifest(&selected),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
    }
    assert_eq!(manifest().unwrap(), legacy);
}
pub fn manifest() -> Result<Value, Error> {
    // Explicit additive candidate successor. The retained base catalogue bytes
    // and existing workspace genesis/header digests are never rewritten.
    let mut manifest = json::parse(MANIFEST_SOURCE.as_bytes(), limits())?;
    manifest["required_contracts"][BUILDER_CYCLE_DIAGNOSTIC] = serde_json::json!(1);
    manifest["required_contracts"][BLUEPRINT_PROVENANCE] = serde_json::json!(1);
    Ok(manifest)
}

#[cfg(test)]
#[test]
fn cycle_diagnostic_successor_is_explicit_and_legacy_manifests_remain_readable() {
    let legacy = json::parse(MANIFEST_SOURCE.as_bytes(), limits()).unwrap();
    assert!(
        legacy["required_contracts"]
            .get(BUILDER_CYCLE_DIAGNOSTIC)
            .is_none()
    );
    validate_manifest(&legacy).unwrap();
    let mut current = manifest().unwrap();
    assert_eq!(
        current["required_contracts"][BUILDER_CYCLE_DIAGNOSTIC],
        serde_json::json!(1)
    );
    validate_manifest(&current).unwrap();
    current["required_contracts"][BUILDER_CYCLE_DIAGNOSTIC] = serde_json::json!(2);
    assert_eq!(
        validate_manifest(&current),
        Err(Error("UNSUPPORTED_STORE_CONTRACT"))
    );
}

#[cfg(test)]
#[test]
fn blueprint_capability_is_additive_and_versions_are_exact() {
    let mut legacy = manifest().unwrap();
    legacy["required_contracts"]
        .as_object_mut()
        .unwrap()
        .remove(BLUEPRINT_PROVENANCE);
    validate_manifest(&legacy).unwrap();
    for version in [
        serde_json::json!(2),
        serde_json::json!(null),
        serde_json::json!(false),
    ] {
        let mut unsupported = legacy.clone();
        unsupported["required_contracts"][BLUEPRINT_PROVENANCE] = version;
        assert_eq!(
            validate_manifest(&unsupported),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
    }
    // The blueprint successor activates no unrelated development capability.
    for name in [
        WORKFLOW_BRANCHES,
        DECLARED_EXPANSIONS,
        DECLARED_EXPANSION_GENERATIONS,
    ] {
        assert!(
            manifest().unwrap()["required_contracts"]
                .get(name)
                .is_none()
        );
    }
}
pub fn limits() -> Limits {
    Limits {
        bytes: 4096,
        depth: 16,
        nodes: 512,
        integer_digits: 32,
    }
}

#[cfg(test)]
#[test]
fn module_identity_capability_has_exact_version_and_legacy_absence() {
    let mut legacy = manifest().unwrap();
    assert!(
        legacy["required_contracts"]
            .get(PREPARED_MODULE_IDENTITY)
            .is_none()
    );
    legacy["required_contracts"]
        .as_object_mut()
        .unwrap()
        .remove(PREPARED_MODULE_IDENTITY);
    validate_manifest(&legacy).unwrap();
    let mut selected = legacy.clone();
    selected["required_contracts"][PREPARED_MODULE_IDENTITY] = serde_json::json!(1);
    validate_manifest(&selected).unwrap();
    for version in [
        serde_json::json!(null),
        serde_json::json!(true),
        serde_json::json!("1"),
        serde_json::json!(2),
    ] {
        let mut malformed = legacy.clone();
        malformed["required_contracts"][PREPARED_MODULE_IDENTITY] = version;
        assert_eq!(
            validate_manifest(&malformed),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
    }
}
pub fn validate_manifest(manifest: &Value) -> Result<(), Error> {
    identity::canonical(manifest, limits())?;
    let freshness = manifest["required_contracts"]
        .get(EVENT_TIME_FRESHNESS)
        .is_some();
    let mut fields = vec![
        "manifest_version",
        "record_identity_major",
        "required_contracts",
        "optional_contracts",
    ];
    if freshness {
        fields.push("event_time_freshness_grant");
    }
    value::exact_fields(
        manifest
            .as_object()
            .ok_or(Error("INVALID_STORE_CONTRACT"))?,
        &fields,
    )?;
    if manifest["manifest_version"] != 1 || manifest["record_identity_major"] != 1 {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    let mut supported = self::manifest()?;
    // Only the exact sealed unit-test manifest can add this required marker.
    // Continue through the same base and required-contract admission below.
    #[cfg(all(test, target_os = "linux"))]
    if manifest["required_contracts"]
        .get(TEST_WORKFLOW_MAPPED_SELECTION)
        .is_some()
    {
        if *manifest != test_mapped_selection_manifest()? {
            return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
        }
        supported["required_contracts"][TEST_WORKFLOW_MAPPED_SELECTION] = serde_json::json!(1);
    }
    supported["required_contracts"][PREPARED_MODULE_IDENTITY] = serde_json::json!(1);
    supported["required_contracts"][flow_model::prepared_identity::LAYOUT_CAPABILITY] =
        serde_json::json!(1);
    supported["required_contracts"][MONTHLY_CALENDAR_WINDOWS] = serde_json::json!(1);
    supported["required_contracts"][OUTPUT_SCHEMA_CHECKS] = serde_json::json!(1);
    supported["required_contracts"][EVENT_TIME_FRESHNESS] = serde_json::json!(1);
    supported["required_contracts"][flow_model::observation::CAPABILITY] =
        serde_json::json!(flow_model::observation::CAPABILITY_VERSION);
    supported["required_contracts"][flow_model::observation::indexed::CAPABILITY] =
        serde_json::json!(flow_model::observation::indexed::CAPABILITY_VERSION);
    supported["required_contracts"][RETENTION_DELETION] = serde_json::json!(1);
    supported["required_contracts"][SAVED_WORKFLOW_PLANS] = serde_json::json!(1);
    // Decode the explicitly gated development successor without activating its
    // writer for newly initialized stores before all execution consumers join.
    supported["required_contracts"][EXPANSION_CHILDREN] = serde_json::json!(1);
    supported["required_contracts"][EXTERNAL_EFFECTS] = serde_json::json!(1);
    supported["required_contracts"][EFFECT_RECONCILIATION_PUBLICATION] = serde_json::json!(1);
    supported["required_contracts"][EXPANSION_FAMILIES] = serde_json::json!(1);
    supported["required_contracts"][FINALIZATION_RECOVERY] = serde_json::json!(1);
    supported["required_contracts"][CLOSED_FINALIZATION_RECOVERY] = serde_json::json!(1);
    supported["required_contracts"][TASK_UNKNOWN_RECONCILIATION] = serde_json::json!(1);
    supported["required_contracts"][TASK_PROPOSAL_RETENTION] = serde_json::json!(1);
    supported["required_contracts"][TASK_RETAINED_PUBLICATION] = serde_json::json!(1);
    supported["required_contracts"][SOURCE_FINALIZATION_RECOVERY] = serde_json::json!(1);
    supported["required_contracts"][SOURCE_INVOCATION_EXECUTION] = serde_json::json!(1);
    supported["required_contracts"][SOURCE_INVOCATION_RECOVERY] = serde_json::json!(1);
    supported["required_contracts"][SOURCE_INTENTION_RECOVERY] = serde_json::json!(1);
    supported["required_contracts"][EXPANSION_CONTROL_JOIN] = serde_json::json!(1);
    supported["required_contracts"][EXPANSION_COLLECTION_DATA] = serde_json::json!(1);
    supported["required_contracts"][ASSET_COLLECTION_CONSUMPTION] = serde_json::json!(1);
    supported["required_contracts"][TERMINAL_HANDLERS] = serde_json::json!(1);
    supported["required_contracts"][ALL_DONE_MIN_ONE_SUCCESS] = serde_json::json!(1);
    supported["required_contracts"][ONE_FAILED] = serde_json::json!(1);
    supported["required_contracts"][EARLY_COMPLETION_JOINS] = serde_json::json!(1);
    supported["required_contracts"][WORKFLOW_BRANCHES] = serde_json::json!(1);
    supported["required_contracts"][DECLARED_EXPANSIONS] = serde_json::json!(1);
    supported["required_contracts"][DECLARED_EXPANSION_GENERATIONS] = serde_json::json!(1);
    supported["required_contracts"][RESOURCE_SCOPE] = serde_json::json!(1);
    supported["required_contracts"][INVOCATION_BUDGET] = serde_json::json!(1);
    supported["required_contracts"][INVOCATION_CLOCK_DOMAIN] = serde_json::json!(1);
    supported["required_contracts"][INVOCATION_EXECUTION] = serde_json::json!(1);
    supported["required_contracts"][INVOCATION_RECOVERY] = serde_json::json!(1);
    supported["required_contracts"][INVOCATION_MAPPED_RECOVERY] = serde_json::json!(1);
    supported["required_contracts"][INVOCATION_CANCEL_RECOVERY] = serde_json::json!(1);
    let required = manifest["required_contracts"]
        .as_object()
        .ok_or(Error("INVALID_STORE_CONTRACT"))?;
    for (name, version) in required {
        if supported["required_contracts"].get(name) != Some(version) {
            return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
        }
    }
    for (name, version) in supported["required_contracts"]
        .as_object()
        .ok_or(Error("INVALID_STORE_CONTRACT"))?
    {
        // Absence retains the legacy decoder, not new writing authority. The
        // cancellation writer separately requires this declared capability.
        if matches!(
            name.as_str(),
            UNSTARTED_CANCEL
                | flow_model::observation::CAPABILITY
                | flow_model::observation::indexed::CAPABILITY
                | RETENTION_DELETION
                | SAVED_WORKFLOW_PLANS
                | EXTERNAL_EFFECTS
                | EFFECT_RECONCILIATION_PUBLICATION
                | CANCEL_OUTCOME
                | KEYED_DISCOVERY
                | EXPANSION_SEAL
                | EXPANSION_CHILDREN
                | EXPANSION_FAMILIES
                | FINALIZATION_RECOVERY
                | CLOSED_FINALIZATION_RECOVERY
                | TASK_UNKNOWN_RECONCILIATION
                | TASK_PROPOSAL_RETENTION
                | TASK_RETAINED_PUBLICATION
                | SOURCE_FINALIZATION_RECOVERY
                | SOURCE_INVOCATION_EXECUTION
                | SOURCE_INVOCATION_RECOVERY
                | SOURCE_INTENTION_RECOVERY
                | EXPANSION_CONTROL_JOIN
                | EXPANSION_COLLECTION_DATA
                | ASSET_COLLECTION_CONSUMPTION
                | TERMINAL_HANDLERS
                | ALL_DONE_MIN_ONE_SUCCESS
                | ONE_FAILED
                | EARLY_COMPLETION_JOINS
                | WORKFLOW_BRANCHES
                | DECLARED_EXPANSIONS
                | DECLARED_EXPANSION_GENERATIONS
                | RESOURCE_SCOPE
                | INVOCATION_BUDGET
                | INVOCATION_CLOCK_DOMAIN
                | INVOCATION_EXECUTION
                | INVOCATION_RECOVERY
                | INVOCATION_MAPPED_RECOVERY
                | INVOCATION_CANCEL_RECOVERY
                | BUILDER_CYCLE_DIAGNOSTIC
                | BLUEPRINT_PROVENANCE
                | PREPARED_MODULE_IDENTITY
                | flow_model::prepared_identity::LAYOUT_CAPABILITY
                | MONTHLY_CALENDAR_WINDOWS
                | OUTPUT_SCHEMA_CHECKS
                | EVENT_TIME_FRESHNESS
        ) && !required.contains_key(name)
        {
            continue;
        }
        if required.get(name) != Some(version) {
            return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
        }
    }
    if required.contains_key(CANCEL_OUTCOME)
        && required.get(UNSTARTED_CANCEL) != Some(&serde_json::json!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if required.contains_key(SAVED_WORKFLOW_PLANS)
        && required.get(RETENTION_DELETION) != Some(&serde_json::json!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if required.contains_key(flow_model::observation::indexed::CAPABILITY)
        && (required.get(flow_model::observation::CAPABILITY)
            != Some(&serde_json::json!(
                flow_model::observation::CAPABILITY_VERSION
            ))
            || required.get(RETENTION_DELETION) != Some(&serde_json::json!(1)))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if required.contains_key(DECLARED_EXPANSIONS)
        && required.get(EXPANSION_FAMILIES) != Some(&serde_json::json!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if required.contains_key(DECLARED_EXPANSION_GENERATIONS)
        && [
            DECLARED_EXPANSIONS,
            EXPANSION_COLLECTION_DATA,
            INVOCATION_MAPPED_RECOVERY,
        ]
        .iter()
        .any(|name| required.get(*name) != Some(&serde_json::json!(1)))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if required.contains_key(INVOCATION_CLOCK_DOMAIN)
        && required.get(INVOCATION_BUDGET) != Some(&serde_json::json!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if required.contains_key(INVOCATION_EXECUTION)
        && required.get(INVOCATION_CLOCK_DOMAIN) != Some(&serde_json::json!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if required.contains_key(INVOCATION_RECOVERY)
        && required.get(INVOCATION_EXECUTION) != Some(&serde_json::json!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if required.contains_key(TASK_UNKNOWN_RECONCILIATION)
        && required.get(INVOCATION_RECOVERY) != Some(&serde_json::json!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if required.contains_key(TASK_PROPOSAL_RETENTION)
        && required.get(INVOCATION_RECOVERY) != Some(&serde_json::json!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if required.contains_key(TASK_RETAINED_PUBLICATION)
        && (required.get(TASK_PROPOSAL_RETENTION) != Some(&serde_json::json!(1))
            || required.get(CLOSED_FINALIZATION_RECOVERY) != Some(&serde_json::json!(1)))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if required.contains_key(EFFECT_RECONCILIATION_PUBLICATION)
        && [EXTERNAL_EFFECTS, TASK_RETAINED_PUBLICATION]
            .iter()
            .any(|name| required.get(*name) != Some(&serde_json::json!(1)))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if required.contains_key(INVOCATION_MAPPED_RECOVERY)
        && (required.get(INVOCATION_RECOVERY) != Some(&serde_json::json!(1))
            || required.get(EXPANSION_FAMILIES) != Some(&serde_json::json!(1)))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if required.contains_key(INVOCATION_CANCEL_RECOVERY)
        && (required.get(INVOCATION_RECOVERY) != Some(&serde_json::json!(1))
            || required.get(CANCEL_OUTCOME) != Some(&serde_json::json!(1)))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if (required.contains_key(EARLY_COMPLETION_JOINS) || required.contains_key(WORKFLOW_BRANCHES))
        && required.get(TERMINAL_HANDLERS) != Some(&serde_json::json!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if required.contains_key(ONE_FAILED)
        && required.get(TERMINAL_HANDLERS) != Some(&serde_json::json!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if required.contains_key(ALL_DONE_MIN_ONE_SUCCESS)
        && required.get(TERMINAL_HANDLERS) != Some(&serde_json::json!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if required.contains_key(ASSET_COLLECTION_CONSUMPTION)
        && required.get(EXPANSION_COLLECTION_DATA) != Some(&serde_json::json!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if required.contains_key(EXPANSION_COLLECTION_DATA)
        && required.get(EXPANSION_CONTROL_JOIN) != Some(&serde_json::json!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if required.contains_key(EXPANSION_CONTROL_JOIN)
        && required.get(EXPANSION_FAMILIES) != Some(&serde_json::json!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if required.contains_key(FINALIZATION_RECOVERY)
        && required.get(EXPANSION_FAMILIES) != Some(&serde_json::json!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if required.contains_key(CLOSED_FINALIZATION_RECOVERY)
        && required.get(FINALIZATION_RECOVERY) != Some(&serde_json::json!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if required.contains_key(EXPANSION_FAMILIES)
        && required.get(EXPANSION_CHILDREN) != Some(&serde_json::json!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if required.contains_key(EXPANSION_CHILDREN)
        && required.get(EXPANSION_SEAL) != Some(&serde_json::json!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if required.contains_key(EXPANSION_SEAL)
        && required.get(KEYED_DISCOVERY) != Some(&serde_json::json!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if required.contains_key(SOURCE_INVOCATION_EXECUTION)
        && required.get(INVOCATION_RECOVERY) != Some(&serde_json::json!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if required.contains_key(SOURCE_INVOCATION_RECOVERY)
        && (required.get(SOURCE_INVOCATION_EXECUTION) != Some(&serde_json::json!(1))
            || required.get(SOURCE_FINALIZATION_RECOVERY) != Some(&serde_json::json!(1)))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if required.contains_key(SOURCE_INTENTION_RECOVERY)
        && required.get(SOURCE_INVOCATION_RECOVERY) != Some(&serde_json::json!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if freshness {
        let mut standalone = self::manifest()?;
        standalone["required_contracts"][EVENT_TIME_FRESHNESS] = serde_json::json!(1);
        if manifest["required_contracts"] != standalone["required_contracts"]
            || manifest["optional_contracts"] != standalone["optional_contracts"]
        {
            return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
        }
        crate::workspace::freshness::Grant::parse(&manifest["event_time_freshness_grant"])?;
    }
    // Explicit optional labels are informational only and grant no decoding or
    // authority capability. Any required feature must be in required_contracts.
    for version in manifest["optional_contracts"]
        .as_object()
        .ok_or(Error("INVALID_STORE_CONTRACT"))?
        .values()
    {
        if version.as_u64().is_none_or(|version| version == 0) {
            return Err(Error("INVALID_STORE_CONTRACT"));
        }
    }
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
pub(crate) fn test_mapped_selection_manifest() -> Result<Value, Error> {
    let mut contracts = manifest()?;
    contracts["required_contracts"][TEST_WORKFLOW_MAPPED_SELECTION] = serde_json::json!(1);
    Ok(contracts)
}

pub fn digest(manifest: &Value) -> Result<String, Error> {
    validate_manifest(manifest)?;
    Ok(identity::blob_digest(&identity::canonical(
        manifest,
        limits(),
    )?))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn early_completion_pair_requires_only_its_explicit_handler_successor() {
        let mut candidate = manifest().unwrap();
        assert!(
            candidate["required_contracts"]
                .get(EARLY_COMPLETION_JOINS)
                .is_none()
        );
        candidate["required_contracts"][EARLY_COMPLETION_JOINS] = serde_json::json!(1);
        assert_eq!(
            validate_manifest(&candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
        candidate["required_contracts"][TERMINAL_HANDLERS] = serde_json::json!(1);
        validate_manifest(&candidate).unwrap();
        for independent in [ONE_FAILED, ALL_DONE_MIN_ONE_SUCCESS] {
            assert!(candidate["required_contracts"].get(independent).is_none());
        }
        for unsupported in [Value::Null, serde_json::json!(false), serde_json::json!(2)] {
            candidate["required_contracts"][EARLY_COMPLETION_JOINS] = unsupported;
            assert_eq!(
                validate_manifest(&candidate),
                Err(Error("UNSUPPORTED_STORE_CONTRACT"))
            );
        }
        candidate["required_contracts"]
            .as_object_mut()
            .unwrap()
            .remove(EARLY_COMPLETION_JOINS);
        candidate["optional_contracts"][EARLY_COMPLETION_JOINS] = serde_json::json!(1);
        validate_manifest(&candidate).unwrap();
        assert!(
            candidate["required_contracts"]
                .get(EARLY_COMPLETION_JOINS)
                .is_none()
        );
    }
    #[test]
    fn one_failed_requires_its_own_explicit_handler_successor() {
        let mut candidate = manifest().unwrap();
        assert!(candidate["required_contracts"].get(ONE_FAILED).is_none());
        candidate["required_contracts"][ONE_FAILED] = serde_json::json!(1);
        assert_eq!(
            validate_manifest(&candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
        candidate["required_contracts"][TERMINAL_HANDLERS] = serde_json::json!(1);
        validate_manifest(&candidate).unwrap();
        assert!(
            candidate["required_contracts"]
                .get(ALL_DONE_MIN_ONE_SUCCESS)
                .is_none()
        );
        for unsupported in [Value::Null, serde_json::json!(false), serde_json::json!(2)] {
            candidate["required_contracts"][ONE_FAILED] = unsupported;
            assert_eq!(
                validate_manifest(&candidate),
                Err(Error("UNSUPPORTED_STORE_CONTRACT"))
            );
        }
        candidate["required_contracts"]
            .as_object_mut()
            .unwrap()
            .remove(ONE_FAILED);
        candidate["optional_contracts"][ONE_FAILED] = serde_json::json!(1);
        validate_manifest(&candidate).unwrap();
        assert!(candidate["required_contracts"].get(ONE_FAILED).is_none());
    }
    #[test]
    fn all_done_min_one_success_requires_its_own_explicit_handler_successor() {
        let mut candidate = manifest().unwrap();
        assert!(
            candidate["required_contracts"]
                .get(ALL_DONE_MIN_ONE_SUCCESS)
                .is_none()
        );
        candidate["required_contracts"][ALL_DONE_MIN_ONE_SUCCESS] = serde_json::json!(1);
        assert_eq!(
            validate_manifest(&candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
        candidate["required_contracts"][TERMINAL_HANDLERS] = serde_json::json!(1);
        validate_manifest(&candidate).unwrap();
        for unsupported in [Value::Null, serde_json::json!(false), serde_json::json!(2)] {
            candidate["required_contracts"][ALL_DONE_MIN_ONE_SUCCESS] = unsupported;
            assert_eq!(
                validate_manifest(&candidate),
                Err(Error("UNSUPPORTED_STORE_CONTRACT"))
            );
        }
        candidate["required_contracts"]
            .as_object_mut()
            .unwrap()
            .remove(ALL_DONE_MIN_ONE_SUCCESS);
        validate_manifest(&candidate).unwrap();
        candidate["optional_contracts"][ALL_DONE_MIN_ONE_SUCCESS] = serde_json::json!(1);
        validate_manifest(&candidate).unwrap();
        assert!(
            candidate["required_contracts"]
                .get(ALL_DONE_MIN_ONE_SUCCESS)
                .is_none()
        );
    }
    #[test]
    fn asset_collection_consumption_is_separate_explicit_and_requires_collection_data() {
        let mut candidate = manifest().unwrap();
        assert!(
            candidate["required_contracts"]
                .get(ASSET_COLLECTION_CONSUMPTION)
                .is_none()
        );
        candidate["required_contracts"][ASSET_COLLECTION_CONSUMPTION] = serde_json::json!(1);
        assert_eq!(
            validate_manifest(&candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
        for dependency in [
            KEYED_DISCOVERY,
            EXPANSION_SEAL,
            EXPANSION_CHILDREN,
            EXPANSION_FAMILIES,
            EXPANSION_CONTROL_JOIN,
            EXPANSION_COLLECTION_DATA,
        ] {
            candidate["required_contracts"][dependency] = serde_json::json!(1);
        }
        validate_manifest(&candidate).unwrap();
        for dependency in [
            KEYED_DISCOVERY,
            EXPANSION_SEAL,
            EXPANSION_CHILDREN,
            EXPANSION_FAMILIES,
            EXPANSION_CONTROL_JOIN,
            EXPANSION_COLLECTION_DATA,
        ] {
            candidate["required_contracts"]
                .as_object_mut()
                .unwrap()
                .remove(dependency);
            assert_eq!(
                validate_manifest(&candidate),
                Err(Error("UNSUPPORTED_STORE_CONTRACT"))
            );
            candidate["required_contracts"][dependency] = serde_json::json!(1);
        }
        for unsupported in [serde_json::json!(false), serde_json::json!(2), Value::Null] {
            candidate["required_contracts"][ASSET_COLLECTION_CONSUMPTION] = unsupported;
            assert_eq!(
                validate_manifest(&candidate),
                Err(Error("UNSUPPORTED_STORE_CONTRACT"))
            );
        }
        candidate["required_contracts"]
            .as_object_mut()
            .unwrap()
            .remove(ASSET_COLLECTION_CONSUMPTION);
        candidate["optional_contracts"][ASSET_COLLECTION_CONSUMPTION] = serde_json::json!(1);
        validate_manifest(&candidate).unwrap();
        assert!(
            candidate["required_contracts"]
                .get(ASSET_COLLECTION_CONSUMPTION)
                .is_none()
        );
    }
    #[test]
    fn source_closed_finalization_is_unshipped_and_rejects_unknown_required_version() {
        let mut candidate = manifest().unwrap();
        assert!(
            candidate["required_contracts"]
                .get(SOURCE_FINALIZATION_RECOVERY)
                .is_none()
        );
        candidate["required_contracts"][SOURCE_FINALIZATION_RECOVERY] = serde_json::json!(1);
        validate_manifest(&candidate).unwrap();
        candidate["required_contracts"][SOURCE_FINALIZATION_RECOVERY] = serde_json::json!(2);
        assert_eq!(
            validate_manifest(&candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
    }
    #[test]
    fn retained_publication_is_unshipped_and_requires_retention_and_closed_finalization() {
        let mut candidate = manifest().unwrap();
        assert!(
            candidate["required_contracts"]
                .get(TASK_RETAINED_PUBLICATION)
                .is_none()
        );
        candidate["required_contracts"][TASK_RETAINED_PUBLICATION] = serde_json::json!(1);
        for key in [
            INVOCATION_BUDGET,
            INVOCATION_CLOCK_DOMAIN,
            INVOCATION_EXECUTION,
            INVOCATION_RECOVERY,
            TASK_PROPOSAL_RETENTION,
        ] {
            candidate["required_contracts"][key] = serde_json::json!(1);
        }
        assert_eq!(
            validate_manifest(&candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
        for key in [
            KEYED_DISCOVERY,
            EXPANSION_SEAL,
            EXPANSION_CHILDREN,
            EXPANSION_FAMILIES,
            FINALIZATION_RECOVERY,
            CLOSED_FINALIZATION_RECOVERY,
        ] {
            candidate["required_contracts"][key] = serde_json::json!(1);
        }
        validate_manifest(&candidate).unwrap();
        for dependency in [TASK_PROPOSAL_RETENTION, CLOSED_FINALIZATION_RECOVERY] {
            candidate["required_contracts"]
                .as_object_mut()
                .unwrap()
                .remove(dependency);
            assert_eq!(
                validate_manifest(&candidate),
                Err(Error("UNSUPPORTED_STORE_CONTRACT"))
            );
            candidate["required_contracts"][dependency] = serde_json::json!(1);
            validate_manifest(&candidate).unwrap();
        }
        assert!(
            manifest().unwrap()["required_contracts"]
                .get(EFFECT_RECONCILIATION_PUBLICATION)
                .is_none()
        );
        candidate["required_contracts"][EFFECT_RECONCILIATION_PUBLICATION] = serde_json::json!(1);
        assert_eq!(
            validate_manifest(&candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
        candidate["required_contracts"][EXTERNAL_EFFECTS] = serde_json::json!(1);
        validate_manifest(&candidate).unwrap();
        candidate["required_contracts"]
            .as_object_mut()
            .unwrap()
            .remove(TASK_RETAINED_PUBLICATION);
        assert_eq!(
            validate_manifest(&candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
        candidate["required_contracts"][TASK_RETAINED_PUBLICATION] = serde_json::json!(1);
        for unsupported in [serde_json::json!(2), serde_json::json!(false), Value::Null] {
            candidate["required_contracts"][EFFECT_RECONCILIATION_PUBLICATION] = unsupported;
            assert_eq!(
                validate_manifest(&candidate),
                Err(Error("UNSUPPORTED_STORE_CONTRACT"))
            );
        }
        candidate["required_contracts"]
            .as_object_mut()
            .unwrap()
            .remove(EFFECT_RECONCILIATION_PUBLICATION);
        candidate["required_contracts"][TASK_RETAINED_PUBLICATION] = serde_json::json!(2);
        assert_eq!(
            validate_manifest(&candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
    }
    #[test]
    fn proposal_retention_is_unshipped_and_requires_explicit_recovery_contract() {
        let mut candidate = manifest().unwrap();
        assert!(
            candidate["required_contracts"]
                .get(TASK_PROPOSAL_RETENTION)
                .is_none()
        );
        candidate["required_contracts"][TASK_PROPOSAL_RETENTION] = serde_json::json!(1);
        assert_eq!(
            validate_manifest(&candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
        for key in [
            INVOCATION_BUDGET,
            INVOCATION_CLOCK_DOMAIN,
            INVOCATION_EXECUTION,
            INVOCATION_RECOVERY,
        ] {
            candidate["required_contracts"][key] = serde_json::json!(1);
        }
        validate_manifest(&candidate).unwrap();
        candidate["required_contracts"][TASK_PROPOSAL_RETENTION] = serde_json::json!(2);
        assert_eq!(
            validate_manifest(&candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
    }
    #[test]
    fn task_unknown_is_unshipped_and_cannot_borrow_execution_recovery_implicitly() {
        let mut candidate = manifest().unwrap();
        assert!(
            candidate["required_contracts"]
                .get(TASK_UNKNOWN_RECONCILIATION)
                .is_none()
        );
        candidate["required_contracts"][TASK_UNKNOWN_RECONCILIATION] = serde_json::json!(1);
        assert_eq!(
            validate_manifest(&candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
        for key in [
            INVOCATION_BUDGET,
            INVOCATION_CLOCK_DOMAIN,
            INVOCATION_EXECUTION,
            INVOCATION_RECOVERY,
        ] {
            candidate["required_contracts"][key] = serde_json::json!(1);
        }
        validate_manifest(&candidate).unwrap();
        candidate["required_contracts"][TASK_UNKNOWN_RECONCILIATION] = serde_json::json!(2);
        assert_eq!(
            validate_manifest(&candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
    }
    #[test]
    fn closed_finalization_is_unshipped_and_requires_the_atomic_publication_lane() {
        let mut candidate = manifest().unwrap();
        assert!(
            candidate["required_contracts"]
                .get(CLOSED_FINALIZATION_RECOVERY)
                .is_none()
        );
        candidate["required_contracts"][CLOSED_FINALIZATION_RECOVERY] = serde_json::json!(1);
        assert_eq!(
            validate_manifest(&candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
        for key in [
            EXPANSION_CHILDREN,
            EXPANSION_FAMILIES,
            FINALIZATION_RECOVERY,
        ] {
            candidate["required_contracts"][key] = serde_json::json!(1);
        }
        validate_manifest(&candidate).unwrap();
        candidate["required_contracts"][CLOSED_FINALIZATION_RECOVERY] = serde_json::json!(2);
        assert_eq!(
            validate_manifest(&candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
    }
    #[test]
    fn successor_cancellation_is_unshipped_and_requires_recovery_and_cancellation_outcomes() {
        let mut candidate = manifest().unwrap();
        assert!(
            candidate["required_contracts"]
                .get(INVOCATION_CANCEL_RECOVERY)
                .is_none()
        );
        candidate["required_contracts"][INVOCATION_CANCEL_RECOVERY] = serde_json::json!(1);
        assert_eq!(
            validate_manifest(&candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
        for key in [
            INVOCATION_BUDGET,
            INVOCATION_CLOCK_DOMAIN,
            INVOCATION_EXECUTION,
            INVOCATION_RECOVERY,
        ] {
            candidate["required_contracts"][key] = serde_json::json!(1);
        }
        candidate["required_contracts"]
            .as_object_mut()
            .unwrap()
            .remove(CANCEL_OUTCOME);
        assert_eq!(
            validate_manifest(&candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
        candidate["required_contracts"][CANCEL_OUTCOME] = serde_json::json!(1);
        candidate["required_contracts"][UNSTARTED_CANCEL] = serde_json::json!(1);
        validate_manifest(&candidate).unwrap();
        candidate["required_contracts"][INVOCATION_CANCEL_RECOVERY] = serde_json::json!(2);
        assert_eq!(
            validate_manifest(&candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
    }
    #[test]
    fn mapped_invocation_recovery_is_unshipped_and_requires_both_native_lanes() {
        let mut candidate = manifest().unwrap();
        assert!(
            candidate["required_contracts"]
                .get(INVOCATION_MAPPED_RECOVERY)
                .is_none()
        );
        candidate["required_contracts"][INVOCATION_MAPPED_RECOVERY] = serde_json::json!(1);
        assert_eq!(
            validate_manifest(&candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
        for key in [
            INVOCATION_BUDGET,
            INVOCATION_CLOCK_DOMAIN,
            INVOCATION_EXECUTION,
            INVOCATION_RECOVERY,
        ] {
            candidate["required_contracts"][key] = serde_json::json!(1);
        }
        assert_eq!(
            validate_manifest(&candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
        for key in [EXPANSION_CHILDREN, EXPANSION_FAMILIES] {
            candidate["required_contracts"][key] = serde_json::json!(1);
        }
        validate_manifest(&candidate).unwrap();
        candidate["required_contracts"][INVOCATION_MAPPED_RECOVERY] = serde_json::json!(2);
        assert_eq!(
            validate_manifest(&candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
    }
    #[test]
    fn invocation_recovery_is_unshipped_and_requires_execution_authority() {
        let mut candidate = manifest().unwrap();
        assert!(
            candidate["required_contracts"]
                .get(INVOCATION_RECOVERY)
                .is_none()
        );
        for key in [
            INVOCATION_BUDGET,
            INVOCATION_CLOCK_DOMAIN,
            INVOCATION_RECOVERY,
        ] {
            candidate["required_contracts"][key] = serde_json::json!(1);
        }
        assert_eq!(
            validate_manifest(&candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
        candidate["required_contracts"][INVOCATION_EXECUTION] = serde_json::json!(1);
        validate_manifest(&candidate).unwrap();
        candidate["required_contracts"][INVOCATION_RECOVERY] = serde_json::json!(2);
        assert_eq!(
            validate_manifest(&candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
    }
    #[test]
    fn invocation_execution_is_unshipped_and_requires_bound_budget_contracts() {
        let mut candidate = manifest().unwrap();
        assert!(
            candidate["required_contracts"]
                .get(INVOCATION_EXECUTION)
                .is_none()
        );
        candidate["required_contracts"][INVOCATION_EXECUTION] = serde_json::json!(1);
        assert_eq!(
            validate_manifest(&candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
        candidate["required_contracts"][INVOCATION_CLOCK_DOMAIN] = serde_json::json!(1);
        assert_eq!(
            validate_manifest(&candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
        candidate["required_contracts"][INVOCATION_BUDGET] = serde_json::json!(1);
        validate_manifest(&candidate).unwrap();
        candidate["required_contracts"][INVOCATION_EXECUTION] = serde_json::json!(2);
        assert_eq!(
            validate_manifest(&candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
    }
    #[test]
    fn bound_invocation_clock_is_unshipped_and_requires_budget_contract() {
        let mut successor = manifest().unwrap();
        assert!(
            successor["required_contracts"]
                .get(INVOCATION_CLOCK_DOMAIN)
                .is_none()
        );
        successor["required_contracts"][INVOCATION_CLOCK_DOMAIN] = serde_json::json!(1);
        assert_eq!(
            validate_manifest(&successor),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
        successor["required_contracts"][INVOCATION_BUDGET] = serde_json::json!(1);
        validate_manifest(&successor).unwrap();
        successor["required_contracts"][INVOCATION_CLOCK_DOMAIN] = serde_json::json!(2);
        assert_eq!(
            validate_manifest(&successor),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
    }
    #[test]
    fn invocation_budget_is_explicit_unshipped_and_versioned() {
        let mut successor = manifest().unwrap();
        assert!(
            successor["required_contracts"]
                .get(INVOCATION_BUDGET)
                .is_none()
        );
        successor["required_contracts"][INVOCATION_BUDGET] = serde_json::json!(1);
        validate_manifest(&successor).unwrap();
        successor["required_contracts"][INVOCATION_BUDGET] = serde_json::json!(2);
        assert_eq!(
            validate_manifest(&successor),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
    }
    #[test]
    fn resource_scope_is_unshipped_and_versioned() {
        let mut successor = manifest().unwrap();
        assert!(
            successor["required_contracts"]
                .get(RESOURCE_SCOPE)
                .is_none()
        );
        successor["required_contracts"][RESOURCE_SCOPE] = serde_json::json!(1);
        validate_manifest(&successor).unwrap();
        successor["required_contracts"][RESOURCE_SCOPE] = serde_json::json!(2);
        assert_eq!(
            validate_manifest(&successor),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
    }
    #[test]
    fn control_join_is_unshipped_and_requires_native_families() {
        let mut successor = manifest().unwrap();
        assert!(
            successor["required_contracts"]
                .get(EXPANSION_CONTROL_JOIN)
                .is_none()
        );
        successor["required_contracts"][EXPANSION_CONTROL_JOIN] = serde_json::json!(1);
        assert_eq!(
            validate_manifest(&successor),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
        successor["required_contracts"][EXPANSION_CHILDREN] = serde_json::json!(1);
        successor["required_contracts"][EXPANSION_FAMILIES] = serde_json::json!(1);
        validate_manifest(&successor).unwrap();
        successor["required_contracts"][EXPANSION_CONTROL_JOIN] = serde_json::json!(2);
        assert_eq!(
            validate_manifest(&successor),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
    }
    #[test]
    fn expansion_seal_is_additive_and_requires_immutable_discovery() {
        let mut supported = manifest().unwrap();
        assert_eq!(
            supported["required_contracts"][EXPANSION_SEAL],
            serde_json::json!(1)
        );
        let mut legacy = supported.clone();
        legacy["required_contracts"]
            .as_object_mut()
            .unwrap()
            .remove(EXPANSION_SEAL);
        validate_manifest(&legacy).unwrap();
        supported["required_contracts"][EXPANSION_SEAL] = serde_json::json!(2);
        assert_eq!(
            validate_manifest(&supported),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
        let mut missing_discovery = manifest().unwrap();
        missing_discovery["required_contracts"]
            .as_object_mut()
            .unwrap()
            .remove(KEYED_DISCOVERY);
        assert_eq!(
            validate_manifest(&missing_discovery),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
    }
    #[test]
    fn unsupported_required_contracts_are_distinct_from_compatible_optional_labels() {
        let mut valid = manifest().unwrap();
        valid["optional_contracts"]["display-only"] = serde_json::json!(1);
        assert!(validate_manifest(&valid).is_ok());
        valid["required_contracts"]["provider-operation"] = serde_json::json!(3);
        assert_eq!(
            validate_manifest(&valid),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
        let mut unknown = manifest().unwrap();
        unknown["required_contracts"]["unknown-privilege"] = serde_json::json!(1);
        assert_eq!(
            validate_manifest(&unknown),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
    }

    #[test]
    fn cancellation_is_an_additive_required_capability_not_a_base_contract_waiver() {
        let mut legacy = manifest().unwrap();
        legacy["required_contracts"]
            .as_object_mut()
            .unwrap()
            .remove(CANCEL_OUTCOME);
        legacy["required_contracts"]
            .as_object_mut()
            .unwrap()
            .remove(UNSTARTED_CANCEL);
        assert!(validate_manifest(&legacy).is_ok());
        legacy["optional_contracts"][UNSTARTED_CANCEL] = serde_json::json!(1);
        assert!(validate_manifest(&legacy).is_ok());
        legacy["required_contracts"][UNSTARTED_CANCEL] = serde_json::json!(2);
        assert_eq!(
            validate_manifest(&legacy),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
        legacy["required_contracts"][UNSTARTED_CANCEL] = serde_json::json!(1);
        legacy["required_contracts"]
            .as_object_mut()
            .unwrap()
            .remove("workflow-members");
        assert_eq!(
            validate_manifest(&legacy),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
    }

    #[test]
    fn cancellation_outcome_requires_a_separate_declared_capability() {
        let mut v1 = manifest().unwrap();
        v1["required_contracts"]
            .as_object_mut()
            .unwrap()
            .remove(CANCEL_OUTCOME);
        assert!(validate_manifest(&v1).is_ok());
        v1["optional_contracts"][CANCEL_OUTCOME] = serde_json::json!(1);
        assert!(validate_manifest(&v1).is_ok());
        assert!(v1["required_contracts"].get(CANCEL_OUTCOME).is_none());
        v1["required_contracts"][CANCEL_OUTCOME] = serde_json::json!(2);
        assert_eq!(
            validate_manifest(&v1),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
        v1["required_contracts"][CANCEL_OUTCOME] = serde_json::json!(1);
        v1["required_contracts"]
            .as_object_mut()
            .unwrap()
            .remove(UNSTARTED_CANCEL);
        assert_eq!(
            validate_manifest(&v1),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
    }
}
