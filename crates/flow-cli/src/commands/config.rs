//! Explicit offline CFG-1 inspection; never imports code or owns execution.
use super::{Output, Success};
use flow_model::{Error, command, json};
use std::{ffi::OsString, io::Read, path::PathBuf};

pub fn execute(operation: &str, args: &[OsString]) -> Result<Output, Error> {
    let mut args = args.iter();
    let input = PathBuf::from(args.next().ok_or(Error("INVALID_ARGUMENTS"))?);
    let mut profile = None;
    let mut candidate = false;
    let mut explain = false;
    while let Some(flag) = args.next() {
        if flag == "--profile" && profile.is_none() {
            profile = Some(PathBuf::from(
                args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
            ));
        } else if flag == "--candidate-profile" && !candidate {
            candidate = true;
        } else if flag == "--explain" && operation == "config" && !explain {
            explain = true;
        } else {
            return Err(Error("INVALID_ARGUMENTS"));
        }
    }
    let profile = flow_inspect::profile::load(
        flow_runtime::source::open_regular(&profile.ok_or(Error("PROFILE_REQUIRED"))?)?,
        candidate,
    )?;
    let limits = flow_model::Limits {
        bytes: profile.query_bytes.min(profile.limits.bytes),
        ..profile.limits
    };
    let mut bytes = Vec::new();
    flow_runtime::source::open_regular(&input)?
        .take(limits.bytes.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))? as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| Error("READ_FAILED"))?;
    if bytes.len() > limits.bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let request = json::parse(&bytes, limits)?;
    let mut data = if operation == "bindings" {
        flow_core::binding::inspect(&request, limits, profile.limit("schema_work")?)?
    } else {
        flow_core::config::resolve(&request, limits, profile.limit("schema_work")?)?
    };
    if explain {
        let leaves = data["leaves"].as_object().ok_or(Error("INVALID_CONFIG"))?;
        let mut text = String::from("CFG-1 leaves (values omitted; paths are caller-supplied):\n");
        for (path, leaf) in leaves {
            // Escape even non-ASCII characters so untrusted paths cannot control a terminal.
            let presence = leaf["presence"].as_str().ok_or(Error("INVALID_CONFIG"))?;
            let layer = leaf["origin"]["layer"].as_str().unwrap_or("-");
            let kind = if leaf["value"]["tag"] == "null" {
                "null"
            } else if presence == "ABSENT" {
                "absent"
            } else {
                "present"
            };
            let mut append = |part: &str| -> Result<(), Error> {
                if text
                    .len()
                    .checked_add(part.len())
                    .ok_or(Error("RESOURCE_LIMIT"))?
                    > limits.bytes
                {
                    return Err(Error("RESOURCE_LIMIT"));
                }
                text.push_str(part);
                Ok(())
            };
            append("\"")?;
            for character in path.chars().flat_map(char::escape_default) {
                append(character.encode_utf8(&mut [0; 4]))?;
            }
            append(&format!("\"  {presence}  {kind}  layer={layer}\n"))?;
        }
        data = serde_json::json!({"text": text.trim_end()});
    }
    Ok(Output {
        success: Success {
            data,
            outcomes: command::no_domain_outcomes(),
        },
        output_limit: explain.then_some(profile.query_bytes),
    })
}
