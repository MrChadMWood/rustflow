//! Explicit offline CFG-1 inspection; never imports code or owns execution.
use super::Success;
use flow_model::{Error, command, json};
use std::{ffi::OsString, io::Read, path::PathBuf};

pub fn execute(operation: &str, args: &[OsString]) -> Result<Success, Error> {
    let mut args = args.iter();
    let input = PathBuf::from(args.next().ok_or(Error("INVALID_ARGUMENTS"))?);
    let mut profile = None;
    let mut candidate = false;
    while let Some(flag) = args.next() {
        if flag == "--profile" && profile.is_none() {
            profile = Some(PathBuf::from(
                args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
            ));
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
    let data = if operation == "bindings" {
        flow_core::binding::inspect(&request, limits, profile.limit("schema_work")?)?
    } else {
        flow_core::config::resolve(&request, limits, profile.limit("schema_work")?)?
    };
    Ok(Success {
        data,
        outcomes: command::no_domain_outcomes(),
    })
}
