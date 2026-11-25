//! Independent checks on registered immutable versions; no author/provider code.
use super::Success;
use flow_model::{Error, command, json, publication_policy::output_schema_check, value};
use std::{collections::BTreeMap, ffi::OsString, io::Read, path::PathBuf};

pub fn execute(arguments: &[OsString]) -> Result<Success, Error> {
    let mut args = arguments.iter();
    let action = args
        .next()
        .and_then(|s| s.to_str())
        .ok_or(Error("INVALID_ARGUMENTS"))?;
    if !matches!(action, "seal" | "register" | "run" | "inspect") {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    let subject = args.next().ok_or(Error("INVALID_ARGUMENTS"))?;
    let (mut profile, mut workspace, mut intent) = (None, None, None);
    let mut candidate = false;
    while let Some(flag) = args.next() {
        if flag == "--profile" && profile.is_none() {
            profile = Some(PathBuf::from(
                args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
            ));
        } else if flag == "--workspace" && workspace.is_none() && action != "seal" {
            workspace = Some(PathBuf::from(
                args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
            ));
        } else if flag == "--intent" && intent.is_none() && matches!(action, "register" | "run") {
            intent = Some(
                args.next()
                    .and_then(|s| s.to_str())
                    .ok_or(Error("INVALID_ARGUMENTS"))?
                    .to_owned(),
            );
        } else if flag == "--candidate-profile" && !candidate {
            candidate = true;
        } else {
            return Err(Error("INVALID_ARGUMENTS"));
        }
    }
    let profile = flow_inspect::profile::load(
        flow_runtime::source::open_regular(&profile.ok_or(Error("PROFILE_REQUIRED"))?)?,
        candidate,
    )?;
    let data = if action == "inspect" {
        flow_store::Snapshot::open(&workspace.ok_or(Error("WORKSPACE_REQUIRED"))?, &profile)?
            .check_record(subject.to_str().ok_or(Error("INVALID_ARGUMENTS"))?)?
    } else {
        let mut bytes = Vec::new();
        flow_runtime::source::open_regular(&PathBuf::from(subject))?
            .take(profile.limits.bytes as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| Error("READ_FAILED"))?;
        if bytes.len() > profile.limits.bytes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let input = json::parse(&bytes, profile.limits)?;
        if action == "seal" {
            output_schema_check::Declaration::parse(&input, profile.limits)?
                .record(profile.limits)?
        } else {
            // Decode the complete public request before opening a writer.
            let request = if action == "register" {
                output_schema_check::validate_record(&input, profile.limits)?;
                if input["record_type"] != "contract" {
                    return Err(Error("INVALID_CHECK_CONTRACT"));
                }
                None
            } else {
                value::exact_fields(
                    input.as_object().ok_or(Error("INVALID_CHECK_REQUEST"))?,
                    &["contract_id", "subjects"],
                )?;
                let id = input["contract_id"]
                    .as_str()
                    .ok_or(Error("INVALID_CHECK_REQUEST"))?;
                flow_model::asset::content_ref(id, "contract")?;
                let subjects: BTreeMap<String, String> =
                    serde_json::from_value(input["subjects"].clone())
                        .map_err(|_| Error("INVALID_CHECK_SUBJECTS"))?;
                for (name, id) in &subjects {
                    flow_model::asset::identifier(name, profile.limits)?;
                    flow_model::asset::content_ref(id, "materialization")?;
                }
                Some((id.to_owned(), subjects))
            };
            let intent = intent.ok_or(Error("INTENT_REQUIRED"))?;
            if !flow_model::identity::is_event_id("command", &intent) {
                return Err(Error("INVALID_INTENT"));
            }
            let mut store =
                flow_store::Store::open(&workspace.ok_or(Error("WORKSPACE_REQUIRED"))?, &profile)?;
            let owner = store.stamp();
            if let Some((id, subjects)) = request {
                store.run_native_check(&owner, &intent, &id, &subjects)?
            } else {
                serde_json::json!({"receipt":store.register_check_contract(&owner,&intent,&input)?,"publication":"NOT_PUBLISHED"})
            }
        }
    };
    if flow_model::identity::canonical(&data, profile.limits)?.len() > profile.query_bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut outcomes = command::no_domain_outcomes();
    if action != "seal" {
        outcomes["publication"] = "NOT_PUBLISHED".into();
    }
    if data["record"]["record_type"] == "check" {
        outcomes["checks"] = data["record"]["payload"]["verdict"].clone();
    }
    Ok(Success { data, outcomes })
}
