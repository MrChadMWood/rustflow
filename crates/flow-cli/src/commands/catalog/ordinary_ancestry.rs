//! Stock ordinary ancestry query; separate from static publication.
use flow_model::Error;
use flow_store::native_task::SqliteTaskStore;
use serde_json::{Value, json};
use std::{ffi::OsString, path::Path};

const UNAVAILABLE: Error = Error("ORDINARY_ANCESTRY_UNAVAILABLE");

pub(crate) fn execute(args: &[OsString]) -> Result<Value, Error> {
    let [selector, task, attempt] = args else {
        return Err(Error("INVALID_ARGUMENTS"));
    };
    let task = task.to_str().ok_or(Error("INVALID_ARGUMENTS"))?;
    let attempt = attempt.to_str().ok_or(Error("INVALID_ARGUMENTS"))?;
    if selector != "--postgres" {
        crate::private_operator_config::validate_private_database(
            Path::new(selector),
            rustix::process::geteuid().as_raw(),
        )
        .map_err(|_| Error("CATALOG_SOURCE_FAILED"))?;
    }
    // An execution-engine deployment is read from its outcomes and edges.
    if let Some(ancestry) =
        crate::runner::engine_upstream(selector, task, attempt).map_err(Error)?
    {
        return Ok(ancestry);
    }
    let ancestry = if selector == "--postgres" {
        let mut client = crate::runner::connect_catalog_postgres()
            .map_err(|_| Error("CATALOG_SOURCE_FAILED"))?;
        flow_store_postgres::PostgresTasks::read_ordinary_ancestry(&mut client, task, attempt)
            .map_err(|_| UNAVAILABLE)?
    } else {
        sqlite(Path::new(selector), task, attempt)?
    };
    Ok(json!({"scope": "ORDINARY_ACCEPTED_TASK_DATA", "ancestry": ancestry}))
}

fn sqlite(
    db: &Path,
    task: &str,
    attempt: &str,
) -> Result<flow_store::native_task::OrdinaryAncestry, Error> {
    crate::private_operator_config::validate_private_database(
        db,
        rustix::process::geteuid().as_raw(),
    )
    .map_err(|_| Error("CATALOG_SOURCE_FAILED"))?;
    let store = SqliteTaskStore::open_read_only(db).map_err(|_| Error("CATALOG_SOURCE_FAILED"))?;
    store
        .read_ordinary_ancestry(task, attempt)
        .map_err(|_| UNAVAILABLE)
}
