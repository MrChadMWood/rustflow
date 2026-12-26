//! Installed owner entry points for enrolled local history.
use crate::private_operator_config::{read_private_config, validate_private_database};
use flow_model::{
    Error,
    native_task::{Deployment, MAX_DISCOVERY_PAGE, valid_key},
};
use flow_runtime::operator_recovery::unix_inbox::trusted_parents;
use flow_store::native_task::history_scope::{Locators, RunHistoryExport, ScopeGuard, enroll};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    path::{Path, PathBuf},
};

const CONFIG: Error = Error("INVALID_HISTORY_PROFILE");

#[path = "history_operator/detached_batch.rs"]
mod detached_batch;
#[path = "history_operator/pack_page.rs"]
mod pack_page;
#[path = "history_operator/packed.rs"]
mod packed;
#[path = "history_operator/postgres.rs"]
mod postgres;
#[path = "history_operator/retention.rs"]
mod retention;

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

impl Profile {
    fn read(path: &Path) -> Result<Self, Error> {
        let uid = rustix::process::geteuid().as_raw();
        let profile: Self = read_private_config(path, uid, 24 * 1024).map_err(|_| CONFIG)?;
        if profile.version != 1
            || !valid_key(&profile.namespace)
            || !valid_key(&profile.incarnation)
        {
            return Err(CONFIG);
        }
        validate_private_database(&profile.native_db, uid).map_err(|_| CONFIG)?;
        for path in [&profile.archive, &profile.destination, &profile.control] {
            trusted_parents(path, uid).map_err(|_| CONFIG)?;
        }
        Ok(profile)
    }

    fn authority(self) -> (Locators, Deployment, Option<String>) {
        let deployment = Deployment {
            namespace: self.namespace,
            incarnation: self.incarnation,
        };
        let paths = Locators {
            native: self.native_db,
            archive: self.archive,
            destination: self.destination,
            control: self.control,
        };
        (paths, deployment, self.scope)
    }
}

fn acquire(paths: Locators, deployment: &Deployment, scope: &str) -> Result<ScopeGuard, Error> {
    ScopeGuard::acquire(paths, scope, deployment).map_err(|_| Error("HISTORY_SCOPE_UNAVAILABLE"))
}

pub(crate) fn execute(args: &[OsString]) -> Result<Value, Error> {
    #[cfg(not(test))]
    if let [mode, operands @ ..] = args
        && mode == "inspect-retention-postgres"
    {
        return crate::catalog_publication::postgres::inspect_retention(operands);
    }
    if let [mode, args @ ..] = args
        && matches!(
            mode.to_str(),
            Some(
                "enroll-postgres"
                    | "export-next-postgres"
                    | "read-ack-postgres"
                    | "pack-postgres"
                    | "pack-postgres-page"
            )
        )
    {
        return postgres::execute(mode, args);
    }
    if let [mode, operands @ ..] = args
        && mode == "inspect-batch"
    {
        return detached_batch::inspect(operands);
    }
    if let [mode, operands @ ..] = args {
        if mode == "pack" || mode == "pack-two" {
            return packed::pack(operands, mode == "pack-two");
        }
        if mode == "inspect-pack" {
            return packed::inspect(operands);
        }
    }
    if let [mode, profile, previous] = args
        && mode == "inspect-retention"
    {
        return retention::inspect(Path::new(profile), Path::new(previous));
    }
    if let [mode, profile, references] = args
        && mode == "inspect-roots"
    {
        return retention::inspect_roots(Path::new(profile), Path::new(references));
    }
    let (profile, selection) = match args {
        [mode, profile] if mode == "enroll" => (profile, None),
        [mode, profile, flag, limit, rest @ ..] if mode == "export-next" && flag == "--limit" => {
            let limit = limit
                .to_str()
                .and_then(|value| value.parse::<u32>().ok())
                .filter(|limit| (1..=MAX_DISCOVERY_PAGE).contains(limit))
                .ok_or(CONFIG)?;
            let run = match rest {
                [] => None,
                [flag, run] if flag == "--run" => {
                    Some(run.to_str().filter(|run| valid_key(run)).ok_or(CONFIG)?)
                }
                _ => return Err(CONFIG),
            };
            (profile, Some((limit, run)))
        }
        _ => return Err(CONFIG),
    };
    let (paths, deployment, scope) = Profile::read(Path::new(profile))?.authority();
    if scope.is_some() != selection.is_some() {
        return Err(CONFIG);
    }
    if let Some((scope, (limit, run))) = scope.zip(selection) {
        let mut guard = acquire(paths, &deployment, &scope)?;
        if let Some(run) = run {
            return match guard.export_next_for_run(limit, run) {
                Ok(RunHistoryExport::Acknowledged(manifest)) => {
                    Ok(json!({"status": "acknowledged", "run": run, "manifest": manifest}))
                }
                Ok(RunHistoryExport::NoWork) => Ok(json!({"status": "no_work", "run": run})),
                Ok(RunHistoryExport::RecoverFirst) => Err(Error("HISTORY_EXPORT_RECOVER_FIRST")),
                Ok(RunHistoryExport::RunTooLarge) => Err(Error("HISTORY_EXPORT_RUN_TOO_LARGE")),
                Err(_) => Err(Error("HISTORY_EXPORT_UNCONFIRMED")),
            };
        }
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

#[cfg(not(test))]
pub(crate) fn publish_catalog(args: &[OsString]) -> Result<Value, Error> {
    use crate::catalog_publication::catalog::{capture_window, managed};
    use flow_store::native_task::history_scope::CatalogRequest;

    const REQUEST: Error = Error("INVALID_MANAGED_CATALOG_REQUEST");
    let (profile, request, capture_pins) = match args {
        [profile, request] => (profile, request, None),
        [profile, request, flag, pins]
            if flag == "--capture-pins" || flag == "--attested-capture-pins" =>
        {
            (profile, request, Some((flag, pins)))
        }
        _ => return Err(REQUEST),
    };
    // Verify the optional reader before the scope is opened.
    crate::catalog_publication::catalog::ui_files::installed()?;
    let uid = rustix::process::geteuid().as_raw();
    let request: CatalogRequest =
        read_private_config(Path::new(request), uid, 8 * 1024).map_err(|_| REQUEST)?;
    if capture_pins.is_some()
        && (request.observation.is_some()
            || request.packed_layout.is_some()
            || request.supplied_inputs.is_some())
    {
        return Err(REQUEST);
    }
    let (paths, deployment, scope) = Profile::read(Path::new(profile))?.authority();
    let native = paths.native.clone();
    let mut guard = acquire(paths, &deployment, &scope.ok_or(CONFIG)?)?;
    match capture_pins {
        Some((flag, pins)) if flag == "--attested-capture-pins" => {
            managed::publish_attested_capture(&mut guard, &request, Path::new(pins))
        }
        Some((_, pins)) => {
            capture_window::publish_managed(&native, &mut guard, &request, Path::new(pins))
        }
        None => managed::acknowledgment(&request, managed::publish(&mut guard, &request)),
    }
}
