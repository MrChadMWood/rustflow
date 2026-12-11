//! Stock ordinary ancestry query; separate from static publication.
use flow_model::Error;
use flow_store::native_task::SqliteTaskStore;
use serde_json::{Value, json};
use std::{ffi::OsString, path::Path};

const UNAVAILABLE: Error = Error("ORDINARY_ANCESTRY_UNAVAILABLE");

pub(crate) fn execute(args: &[OsString]) -> Result<Value, Error> {
    let [db, task, attempt] = args else {
        return Err(Error("INVALID_ARGUMENTS"));
    };
    let task = task.to_str().ok_or(Error("INVALID_ARGUMENTS"))?;
    let attempt = attempt.to_str().ok_or(Error("INVALID_ARGUMENTS"))?;
    let db = Path::new(db);
    crate::private_operator_config::validate_private_database(
        db,
        rustix::process::geteuid().as_raw(),
    )
    .map_err(|_| Error("CATALOG_SOURCE_FAILED"))?;
    let store = SqliteTaskStore::open_read_only(db).map_err(|_| Error("CATALOG_SOURCE_FAILED"))?;
    let ancestry = store
        .read_ordinary_ancestry(task, attempt)
        .map_err(|_| UNAVAILABLE)?;
    Ok(json!({"scope": "ORDINARY_ACCEPTED_TASK_DATA", "ancestry": ancestry}))
}
