//! Stock ordinary ancestry query; separate from static publication.
use flow_model::{Error, Limits};
use flow_store::native_task::{SqliteTaskStore, local_preview::MAX_TASKS};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::BTreeMap, ffi::OsString, path::Path};

const PLAN: Error = Error("ORDINARY_PLAN_WITNESS_INVALID");
const UNAVAILABLE: Error = Error("ORDINARY_ANCESTRY_UNAVAILABLE");
const PLAN_LIMITS: Limits = Limits {
    bytes: 128 * 1024,
    nodes: 16 * 1024,
    depth: 12,
    integer_digits: 20,
};

#[derive(Deserialize)]
struct Plan {
    version: u8,
    tasks: Vec<Task>,
}

#[derive(Deserialize)]
struct Task {
    name: String,
    inputs: BTreeMap<String, String>,
}

pub(crate) fn execute(args: &[OsString]) -> Result<Value, Error> {
    let [db, task, attempt, plan] = args else {
        return Err(Error("INVALID_ARGUMENTS"));
    };
    let task = task.to_str().ok_or(Error("INVALID_ARGUMENTS"))?;
    let attempt = attempt.to_str().ok_or(Error("INVALID_ARGUMENTS"))?;
    let file = flow_runtime::source::open_regular(Path::new(plan))?;
    let bytes = flow_inspect::header::read_bounded(file, PLAN_LIMITS.bytes)?;
    let plan: Plan =
        serde_json::from_value(flow_model::json::parse(&bytes, PLAN_LIMITS)?).map_err(|_| PLAN)?;
    if plan.version != 1 || plan.tasks.len() > MAX_TASKS as usize {
        return Err(PLAN);
    }
    let count = plan.tasks.len();
    let bindings: BTreeMap<_, _> = plan
        .tasks
        .into_iter()
        .map(|task| (task.name, task.inputs))
        .collect();
    if bindings.len() != count {
        return Err(PLAN);
    }
    let db = Path::new(db);
    crate::private_operator_config::validate_private_database(
        db,
        rustix::process::geteuid().as_raw(),
    )
    .map_err(|_| Error("CATALOG_SOURCE_FAILED"))?;
    let store = SqliteTaskStore::open_read_only(db).map_err(|_| Error("CATALOG_SOURCE_FAILED"))?;
    let ancestry = store
        .read_ordinary_ancestry(task, attempt, &bindings)
        .map_err(|_| UNAVAILABLE)?;
    Ok(json!({"scope": "ORDINARY_ACCEPTED_TASK_DATA", "ancestry": ancestry}))
}
