//! Stock Linux owner commands for one selected local OpenLineage catalog.
#[path = "commands/observation_indexed.rs"]
mod indexed;

use crate::private_operator_config::read_private_file;
use flow_model::{Error, observation::indexed::standard_bundle_digest, profile};
use flow_runtime::operator_recovery::unix_inbox::trusted_parents;
use indexed::{Operation, registration};
use serde_json::{Value, json};
use std::{ffi::OsString, os::unix::fs::MetadataExt, path::Path};

const INVALID: Error = Error("INVALID_OBSERVATION_ARGUMENTS");
const UNSAFE_SOURCE: Error = Error("UNSAFE_OBSERVATION_SOURCE");
const PROFILE: &[u8] = include_bytes!("../observation-local-profile.json");

fn text(value: &OsString) -> Result<&str, Error> {
    value.to_str().ok_or(INVALID)
}

pub(crate) fn execute(args: &[OsString]) -> Result<Value, Error> {
    let [action, workspace, operands @ ..] = args else {
        return Err(INVALID);
    };
    let workspace = Path::new(workspace);
    let uid = rustix::process::geteuid().as_raw();
    trusted_parents(workspace, uid).map_err(|_| Error("UNSAFE_WORKSPACE_PATH"))?;
    // Only this embedded observation profile is available at the stock port.
    let profile = profile::parse(PROFILE, true)?;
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
            let r = registration.value();
            if r["source"]["profile"] != "INDEXED_BATCHES/1"
                || r["source"]["locator_scope"] != "direct-local-files"
                || r["source"]["operational_profile_id"] != profile.profile_id
                || !matches!(
                    r["framing"].as_str(),
                    Some(
                        "openlineage-2-0-2-json/1"
                            | "openlineage-2-0-2-jsonl/1"
                            | "openlineage-2-0-2-envelope/1"
                    )
                )
            {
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
