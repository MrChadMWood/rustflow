//! Native backup/inactive restore; no scheduler or worker entry point.
use super::*;

pub fn execute(operation: &str, args: &[OsString]) -> Result<Success, Error> {
    let mut args = args.iter();
    let mut options = std::collections::BTreeMap::new();
    let mut candidate = false;
    let mut plan = false;
    while let Some(flag) = args.next() {
        let flag = flag.to_str().ok_or(Error("INVALID_ARGUMENTS"))?;
        match flag {
            "--candidate-profile" if !candidate => candidate = true,
            "--plan" if operation == "restore" && !plan => plan = true,
            "--profile" | "--workspace" | "--input" | "--output" => {
                if options
                    .insert(flag, args.next().ok_or(Error("INVALID_ARGUMENTS"))?)
                    .is_some()
                {
                    return Err(Error("INVALID_ARGUMENTS"));
                }
            }
            _ => return Err(Error("INVALID_ARGUMENTS")),
        }
    }
    let profile = options
        .remove("--profile")
        .ok_or(Error("PROFILE_REQUIRED"))?;
    let profile = flow_inspect::profile::load(
        File::open(profile).map_err(|_| Error("READ_FAILED"))?,
        candidate,
    )?;
    let source = options
        .remove(if operation == "backup" || plan {
            "--workspace"
        } else {
            "--input"
        })
        .map(PathBuf::from)
        .ok_or(Error("INVALID_ARGUMENTS"))?;
    let output = options.remove("--output").map(PathBuf::from);
    if !options.is_empty() || plan == output.is_some() {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    let data = if plan {
        flow_store::Snapshot::open(&source, &profile)?.restoration_plan()?
    } else if operation == "backup" {
        flow_store::backup(
            &source,
            output.as_deref().ok_or(Error("INVALID_ARGUMENTS"))?,
            &profile,
        )?
    } else {
        flow_store::restore(
            &source,
            output.as_deref().ok_or(Error("INVALID_ARGUMENTS"))?,
            &profile,
        )?
    };
    Ok(Success {
        data,
        outcomes: command::no_domain_outcomes(),
    })
}
