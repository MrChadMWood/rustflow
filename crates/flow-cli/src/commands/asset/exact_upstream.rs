//! Explicit SQLite snapshot reader; it has no store writer or launch path.
use super::{Output, Success};
use flow_model::{Error, command};
use std::{ffi::OsString, path::Path};

pub(super) fn execute(arguments: &[OsString]) -> Result<Output, Error> {
    let (coordinate, flags) = arguments.split_first().ok_or(Error("INVALID_ARGUMENTS"))?;
    let coordinate = coordinate.to_str().ok_or(Error("PUBLICATION_SELECTOR"))?;
    let mut args = flags.iter();
    let (mut workspace, mut profile, mut acceptance, mut work_limit) = (None, None, None, None);
    let mut candidate = false;
    while let Some(flag) = args.next() {
        match flag.to_str() {
            Some("--workspace") if workspace.is_none() => {
                workspace = Some(args.next().ok_or(Error("INVALID_ARGUMENTS"))?);
            }
            Some("--profile") if profile.is_none() => {
                profile = Some(args.next().ok_or(Error("INVALID_ARGUMENTS"))?);
            }
            Some("--candidate-profile") if !candidate => candidate = true,
            Some("--at") if acceptance.is_none() => {
                acceptance = Some(
                    args.next()
                        .ok_or(Error("INVALID_ARGUMENTS"))?
                        .to_str()
                        .ok_or(Error("PUBLICATION_SELECTOR"))?,
                );
            }
            Some("--work-limit") if work_limit.is_none() => {
                let limit = flow_inspect::query::counter(
                    args.next()
                        .and_then(|arg| arg.to_str())
                        .ok_or(Error("INVALID_ARGUMENTS"))?,
                )?;
                work_limit = Some(usize::try_from(limit).map_err(|_| Error("RESOURCE_LIMIT"))?);
            }
            _ => return Err(Error("INVALID_ARGUMENTS")),
        }
    }
    let acceptance = acceptance.ok_or(Error("INVALID_ARGUMENTS"))?;
    let workspace = Path::new(workspace.ok_or(Error("WORKSPACE_REQUIRED"))?);
    let profile = flow_inspect::profile::load(
        flow_runtime::source::open_regular(Path::new(profile.ok_or(Error("PROFILE_REQUIRED"))?))?,
        candidate,
    )?;
    let snapshot = flow_store::Snapshot::open(workspace, &profile)?;
    let data = match work_limit {
        Some(limit) => {
            snapshot.exact_accepted_upstream_with_work_limit(coordinate, acceptance, limit)
        }
        None => snapshot.exact_accepted_upstream(coordinate, acceptance),
    }?;
    Ok(Output {
        success: Success {
            data,
            outcomes: command::no_domain_outcomes(),
        },
        output_limit: Some(profile.query_bytes),
    })
}
