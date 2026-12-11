//! The stock observation journal's owner boundary and fixed profile.
use flow_model::{
    Error,
    profile::{self, OperationalProfile},
};
use flow_runtime::operator_recovery::unix_inbox::trusted_parents;
use std::path::Path;

pub(crate) fn load(workspace: &Path) -> Result<OperationalProfile, Error> {
    let uid = rustix::process::geteuid().as_raw();
    trusted_parents(workspace, uid).map_err(|_| Error("UNSAFE_WORKSPACE_PATH"))?;
    profile::parse(include_bytes!("../observation-local-profile.json"), true)
}
