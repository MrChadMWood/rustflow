//! Stock Linux owner commands for a bounded local OpenLineage catalog.
#[path = "commands/observation_indexed.rs"]
mod indexed;

use crate::{observation_local_profile, private_operator_config::read_private_file};
use flow_model::{
    Error, observation::indexed::standard_bundle_digest, profile::OperationalProfile,
};
use flow_runtime::operator_recovery::unix_inbox::trusted_parents;
use flow_store::Store;
use indexed::{Operation, registration};
use serde_json::{Value, json};
use std::{ffi::OsString, os::unix::fs::MetadataExt, path::Path};

const INVALID: Error = Error("INVALID_OBSERVATION_ARGUMENTS");
const UNSAFE_SOURCE: Error = Error("UNSAFE_OBSERVATION_SOURCE");

fn text(value: &OsString) -> Result<&str, Error> {
    value.to_str().ok_or(INVALID)
}

fn supported_registration(r: &Value, profile: &OperationalProfile) -> bool {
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

fn catalog_pair(
    workspace: &Path,
    profile: &OperationalProfile,
    intent: &str,
    sources: [&str; 2],
) -> Result<Value, Error> {
    Store::open(workspace, profile)?.observation_invocation(|store, budget| {
        let mut load = |id| {
            let receipt = store
                .observation_read(id, budget)?
                .ok_or(Error("OBSERVATION_SCOPE_MISMATCH"))?;
            let payload = &receipt["record"]["payload"];
            if payload["kind"] != "IGENERATION"
                || !supported_registration(&payload["data"]["registration"], profile)
            {
                return Err(Error("OBSERVATION_SCOPE_MISMATCH"));
            }
            Ok(receipt)
        };
        let [first, second] = [load(sources[0])?, load(sources[1])?];
        let [a, b] = [&first, &second].map(|receipt| &receipt["record"]["payload"]["data"]);
        let ra = &a["registration"]["source"];
        let rb = &b["registration"]["source"];
        // Distinct physical identity, producer attribution and root grant.
        // The comparison uses enrolled evidence without opening either root.
        if ra["source_id"] == rb["source_id"]
            || ra["producer_registration_id"] == rb["producer_registration_id"]
            || (a["root"]["device"] == b["root"]["device"]
                && a["root"]["inode"] == b["root"]["inode"])
        {
            return Err(Error("OBSERVATION_SCOPE_MISMATCH"));
        }
        store.indexed_catalog(intent, &sources.map(Value::from), budget)
    })
}

pub(crate) fn execute(args: &[OsString]) -> Result<Value, Error> {
    let [action, workspace, operands @ ..] = args else {
        return Err(INVALID);
    };
    let workspace = Path::new(workspace);
    let uid = rustix::process::geteuid().as_raw();
    let profile = observation_local_profile::load(workspace)?;
    let operation = match (text(action)?, operands) {
        ("init", [intent]) => {
            let receipt = Operation::Init(text(intent)?).run(workspace, &profile)?;
            return Ok(json!({
                "receipt": receipt,
                "operational_profile_id": profile.profile_id,
                "openlineage_bundle_digest": standard_bundle_digest(),
            }));
        }
        ("register", [intent, directory, file]) => {
            let raw = read_private_file(Path::new(file), uid, 4096)
                .map_err(|_| Error("INVALID_OBSERVATION_REGISTRATION"))?;
            let registration = registration(&raw, &profile)?;
            if !supported_registration(registration.value(), &profile) {
                return Err(Error("UNSUPPORTED_OBSERVATION_CONTRACT"));
            }
            let directory = Path::new(directory);
            trusted_parents(directory, uid).map_err(|_| UNSAFE_SOURCE)?;
            let meta = std::fs::symlink_metadata(directory).map_err(|_| UNSAFE_SOURCE)?;
            if !meta.is_dir() || meta.uid() != uid || meta.mode() & 0o7777 != 0o700 {
                return Err(UNSAFE_SOURCE);
            }
            return Operation::Register(text(intent)?, directory, &registration)
                .run(workspace, &profile);
        }
        ("catalog", [intent, source]) => {
            return Operation::Catalog(text(intent)?, &[json!(text(source)?)])
                .run(workspace, &profile);
        }
        ("catalog", [intent, first, second]) => {
            return catalog_pair(
                workspace,
                &profile,
                text(intent)?,
                [text(first)?, text(second)?],
            );
        }
        ("step", [intent, catalog, directory]) => {
            Operation::Step(text(intent)?, text(catalog)?, Path::new(directory))
        }
        ("inspect", [catalog]) => Operation::Inspect(text(catalog)?),
        ("lineage-snapshot", [catalog, source]) => {
            Operation::Lineage(text(catalog)?, text(source)?)
        }
        ("intent", [intent]) => Operation::Intent(text(intent)?),
        _ => return Err(INVALID),
    };
    operation.run(workspace, &profile)
}
