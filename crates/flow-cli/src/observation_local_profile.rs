//! The stock observation journal's owner boundary and fixed profile.
use flow_model::{
    Error,
    profile::{self, OperationalProfile},
};
use flow_runtime::operator_recovery::unix_inbox::trusted_parents;
use serde_json::Value;
use std::path::Path;

pub(crate) fn load(workspace: &Path) -> Result<OperationalProfile, Error> {
    let uid = rustix::process::geteuid().as_raw();
    trusted_parents(workspace, uid).map_err(|_| Error("UNSAFE_WORKSPACE_PATH"))?;
    profile::parse(include_bytes!("../observation-local-profile.json"), true)
}

pub(crate) fn supported_registration(r: &Value, profile: &OperationalProfile) -> bool {
    r["source"]["profile"] == "INDEXED_BATCHES/1"
        && r["source"]["locator_scope"] == "direct-local-files"
        && r["source"]["operational_profile_id"] == profile.profile_id
        && matches!(
            r["framing"].as_str(),
            Some(
                "openlineage-2-0-2-json/1"
                    | "openlineage-2-0-2-jsonl/1"
                    | "openlineage-2-0-2-envelope/1"
            )
        )
}

/// One exact managed S3 object version sealed by the owner, in the same
/// fixed profile and standard framings as the local route.
#[allow(
    dead_code,
    reason = "the observation operator is compiled into flow-local only"
)]
pub(crate) fn supported_sealed_registration(r: &Value, profile: &OperationalProfile) -> bool {
    r["source"]["profile"] == "SEALED_ATTEMPT/1"
        && r["source"]["locator_scope"] == "sealed-managed-s3/1"
        && r["head_policy"] == "sealed-managed-s3/1"
        && r["head_locator"] == "sealed-object"
        && r["source"]["operational_profile_id"] == profile.profile_id
        && matches!(
            r["framing"].as_str(),
            Some(
                "openlineage-2-0-2-json/1"
                    | "openlineage-2-0-2-jsonl/1"
                    | "openlineage-2-0-2-envelope/1"
            )
        )
}

pub(crate) fn independent_registrations(a: &Value, b: &Value) -> bool {
    let first = &a["registration"]["source"];
    let second = &b["registration"]["source"];
    let local = |root: &Value| root.get("device").is_some() && root.get("inode").is_some();
    first["source_id"] != second["source_id"]
        && first["producer_registration_id"] != second["producer_registration_id"]
        && if local(&a["root"]) && local(&b["root"]) {
            a["root"]["device"] != b["root"]["device"] || a["root"]["inode"] != b["root"]["inode"]
        } else {
            // A sealed object differs from a directory; two seals must name
            // different exact objects.
            a["root"] != b["root"]
        }
}
