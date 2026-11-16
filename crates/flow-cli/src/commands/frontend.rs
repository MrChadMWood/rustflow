//! Explicit passive files; no metadata workspace or execution authorization.
use super::Success;
use flow_model::{Error, command};
use std::{ffi::OsString, io::Read, path::PathBuf};
pub fn execute(operation: &str, args: &[OsString]) -> Result<Success, Error> {
    let mut args = args.iter();
    let input = PathBuf::from(args.next().ok_or(Error("INVALID_ARGUMENTS"))?);
    let mut inputs = vec![input];
    let mut profile = None;
    let mut candidate = false;
    let mut assets = false;
    while let Some(flag) = args.next() {
        if flag == "--profile" && profile.is_none() {
            profile = Some(PathBuf::from(
                args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
            ));
        } else if flag == "--input" {
            inputs.push(PathBuf::from(
                args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
            ));
        } else if flag == "--candidate-profile" && !candidate {
            candidate = true;
        } else if flag == "--asset-workflow" && operation == "validate-yaml" && !assets {
            assets = true;
        } else {
            return Err(Error("INVALID_ARGUMENTS"));
        }
    }
    let profile = flow_inspect::profile::load(
        flow_runtime::source::open_regular(&profile.ok_or(Error("PROFILE_REQUIRED"))?)?,
        candidate,
    )?;
    if assets && inputs.len() != 1 {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    if inputs.len() > profile.query_rows.min(profile.limit("graph_nodes")?) {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let cap = profile
        .limit("source_bytes")?
        .min(
            profile
                .limit("ipc_frame_bytes")?
                .checked_sub(4)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )
        .min(
            profile
                .limit("ipc_total_bytes")?
                .checked_sub(18)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        );
    let mut bytes = Vec::new();
    if inputs.len() == 1 {
        flow_runtime::source::open_regular(&inputs[0])?
            .take(cap.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))? as u64)
            .read_to_end(&mut bytes)
            .map_err(|_| Error("READ_FAILED"))?;
        if bytes.len() > cap {
            return Err(Error("RESOURCE_LIMIT"));
        }
        std::str::from_utf8(&bytes).map_err(|_| Error("INVALID_UTF8"))?;
    } else {
        if cap < 4 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        bytes.extend_from_slice(
            &u32::try_from(inputs.len())
                .map_err(|_| Error("RESOURCE_LIMIT"))?
                .to_be_bytes(),
        );
        for path in &inputs {
            let remaining = cap
                .checked_sub(bytes.len())
                .and_then(|n| n.checked_sub(4))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            let file = flow_runtime::source::open_regular(path)?;
            if file.metadata().map_err(|_| Error("READ_FAILED"))?.len() > remaining as u64 {
                return Err(Error("RESOURCE_LIMIT"));
            }
            let mut body = Vec::new();
            file.take(remaining.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))? as u64)
                .read_to_end(&mut body)
                .map_err(|_| Error("READ_FAILED"))?;
            if body.len() > remaining {
                return Err(Error("RESOURCE_LIMIT"));
            }
            std::str::from_utf8(&body).map_err(|_| Error("INVALID_UTF8"))?;
            bytes.extend_from_slice(
                &u32::try_from(body.len())
                    .map_err(|_| Error("RESOURCE_LIMIT"))?
                    .to_be_bytes(),
            );
            bytes.extend_from_slice(&body);
        }
    }
    let data = crate::frontend_helper::run(
        &bytes,
        if inputs.len() > 1 {
            if operation == "validate-yaml" {
                "yaml-batch"
            } else {
                "schema-batch"
            }
        } else if assets {
            "asset-yaml"
        } else if operation == "validate-yaml" {
            "yaml"
        } else {
            "schema"
        },
        &profile,
        &inputs[0].to_string_lossy(),
        &inputs,
    )?;
    Ok(Success {
        data,
        outcomes: command::no_domain_outcomes(),
    })
}
