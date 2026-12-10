//! Legacy installed fixture for fixed completed-empty capture handoffs.

#[path = "trigger_launch_wheel/empty_capture.rs"]
mod empty_capture;

use crate::private_operator_config::{read_private_config, read_private_file};
use crate::schedule_operator::with_retained_admission;
use flow_model::Error;
use serde_json::Value;
use std::{ffi::OsString, fs, os::unix::fs::MetadataExt, path::Path};

const CONFIG: Error = Error("INVALID_DAILY_ROOT_FIXTURE_CONFIG");
const BINDING: Error = Error("DAILY_ROOT_FIXTURE_BINDING_MISMATCH");
const NATIVE: Error = Error("DAILY_ROOT_FIXTURE_NATIVE_UNCONFIRMED");
const NOT_CLAIMABLE: Error = Error("DAILY_ROOT_FIXTURE_NOT_CLAIMABLE");
const NAMESPACE: &str = "workspace:r128:921aff948744423cb1710b8034272dee";
const KEY: &str = "schedule-tick-v1:86400";

pub(crate) fn execute(args: &[OsString]) -> Result<Value, Error> {
    match args {
        [mode, path] if mode == "cut-empty" => empty_capture::cut(Path::new(path)),
        [mode, path] if mode == "launch-empty" || mode == "resolve-empty" => {
            empty_capture::execute(Path::new(path), mode == "launch-empty")
        }
        _ => Err(Error("INVALID_ARGUMENTS")),
    }
}

fn uid() -> u32 {
    rustix::process::geteuid().as_raw()
}

fn private_db_directory(db: &Path) -> Result<&Path, Error> {
    let root = db.parent().ok_or(CONFIG)?;
    let meta = fs::symlink_metadata(root).map_err(|_| CONFIG)?;
    if !meta.is_dir() || meta.uid() != uid() || meta.mode() & 0o777 != 0o700 {
        return Err(CONFIG);
    }
    Ok(root)
}
