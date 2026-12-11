//! Installed owner entry point for one enrolled SQLite history scope.
use crate::private_operator_config::{read_private_config, validate_private_database};
use flow_model::{
    Error,
    native_task::{Deployment, MAX_DISCOVERY_PAGE, valid_key},
};
use flow_runtime::operator_recovery::unix_inbox::trusted_parents;
use flow_store::native_task::history_scope::{Locators, ScopeGuard, enroll};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    path::{Path, PathBuf},
};

const CONFIG: Error = Error("INVALID_HISTORY_PROFILE");

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    version: u32,
    namespace: String,
    incarnation: String,
    native_db: PathBuf,
    archive: PathBuf,
    destination: PathBuf,
    control: PathBuf,
    scope: Option<String>,
}

pub(crate) fn execute(args: &[OsString]) -> Result<Value, Error> {
    let (profile, limit) = match args {
        [mode, profile] if mode == "enroll" => (profile, None),
        [mode, profile, flag, limit] if mode == "export-next" && flag == "--limit" => (
            profile,
            Some(
                limit
                    .to_str()
                    .and_then(|value| value.parse::<u32>().ok())
                    .filter(|limit| (1..=MAX_DISCOVERY_PAGE).contains(limit))
                    .ok_or(CONFIG)?,
            ),
        ),
        _ => return Err(CONFIG),
    };
    let uid = rustix::process::geteuid().as_raw();
    let profile: Profile =
        read_private_config(Path::new(profile), uid, 24 * 1024).map_err(|_| CONFIG)?;
    if profile.version != 1
        || !valid_key(&profile.namespace)
        || !valid_key(&profile.incarnation)
        || profile.scope.is_some() != limit.is_some()
    {
        return Err(CONFIG);
    }
    validate_private_database(&profile.native_db, uid).map_err(|_| CONFIG)?;
    for path in [&profile.archive, &profile.destination, &profile.control] {
        trusted_parents(path, uid).map_err(|_| CONFIG)?;
    }
    let deployment = Deployment {
        namespace: profile.namespace,
        incarnation: profile.incarnation,
    };
    let paths = Locators {
        native: profile.native_db,
        archive: profile.archive,
        destination: profile.destination,
        control: profile.control,
    };
    if let Some((scope, limit)) = profile.scope.zip(limit) {
        let mut guard = ScopeGuard::acquire(paths, &scope, &deployment)
            .map_err(|_| Error("HISTORY_SCOPE_UNAVAILABLE"))?;
        match guard.export_next(limit) {
            Ok(Some(manifest)) => Ok(json!({"status": "acknowledged", "manifest": manifest})),
            Ok(None) => Ok(json!({"status": "no_work"})),
            Err(_) => Err(Error("HISTORY_EXPORT_UNCONFIRMED")),
        }
    } else {
        let scope = enroll(paths, &deployment).map_err(|_| Error("HISTORY_ENROLL_UNCONFIRMED"))?;
        Ok(json!({"status": "enrolled", "scope": scope}))
    }
}
