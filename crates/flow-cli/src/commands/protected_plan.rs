//! Trusted Linux SQLite submission and exact matching for gated write-once plans.
use super::{
    Success,
    recovery::{read_private_config, validate_private_database},
};
use flow_model::{
    Error, command,
    native_task::{
        Deployment, Invocation, InvocationId, LossPolicy, Rejection, TRIGGER_RUN_PREFIX,
        TaskCommands, canonical_predecessors,
    },
    once_admission::OnceAdmission,
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_store::native_task::{CommandError, SqliteTaskStore};
use serde::Deserialize;
use serde_json::json;
use std::{
    ffi::OsString,
    path::{Path, PathBuf},
};

const INVALID: Error = Error("INVALID_PROTECTED_PLAN_CONFIG");
const MAX_CONFIG: u64 = 64 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    version: u8,
    native_db: PathBuf,
    namespace: String,
    incarnation: String,
    run: String,
    revision: String,
    task: String,
    definition: String,
    inputs: String,
    output_contract: String,
    predecessors: Vec<String>,
    writes: Vec<Scope>,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Scope {
    Asset {
        name: String,
        partition: Option<String>,
    },
    Resource {
        name: String,
    },
}

pub(super) fn execute(args: &[OsString]) -> Result<Success, Error> {
    let [mode, path] = args else {
        return Err(Error("INVALID_ARGUMENTS"));
    };
    let submit = match mode.to_str() {
        Some("submit") => true,
        Some("check") => false,
        _ => return Err(Error("INVALID_ARGUMENTS")),
    };
    let uid = rustix::process::geteuid().as_raw();
    let config: Config =
        read_private_config(Path::new(path), uid, MAX_CONFIG).map_err(|_| INVALID)?;
    let invocation = Invocation {
        id: InvocationId {
            run: config.run,
            revision: config.revision,
            task: config.task,
        },
        definition: config.definition,
        inputs: config.inputs,
        output_contract: config.output_contract,
        loss_policy: LossPolicy::Hold,
    };
    if config.version != 1
        || !invocation.is_valid()
        || invocation.id.run.starts_with(TRIGGER_RUN_PREFIX)
    {
        return Err(INVALID);
    }
    let key = |v: &str| StableKey::new(v).map_err(|_| INVALID);
    let namespace = key(&config.namespace)?;
    key(&config.incarnation)?;
    let deployment = Deployment {
        namespace: config.namespace,
        incarnation: config.incarnation,
    };
    let predecessors =
        canonical_predecessors(&invocation.id, &config.predecessors).ok_or(INVALID)?;
    let scopes = config
        .writes
        .into_iter()
        .map(|scope| match scope {
            Scope::Asset { name, partition } => Ok(WriteScope::Asset {
                asset: key(&name)?,
                partition: partition.as_deref().map(key).transpose()?,
            }),
            Scope::Resource { name } => Ok(WriteScope::Resource(key(&name)?)),
        })
        .collect::<Result<Vec<_>, Error>>()?;
    let writes = WriteSet::new(namespace, &scopes).map_err(|_| INVALID)?;
    OnceAdmission::for_writes(&writes).map_err(|_| INVALID)?;
    validate_private_database(&config.native_db, uid).map_err(|_| INVALID)?;
    let mut store = if submit {
        SqliteTaskStore::open(&config.native_db)
    } else {
        SqliteTaskStore::open_read_only(&config.native_db)
    }
    .map_err(|error| store_error(error, false))?;
    if store.deployment() != &deployment {
        return Err(INVALID);
    }
    let data = if submit {
        store
            .submit_planned_gated_once(&invocation, &predecessors, &writes)
            .map_err(|error| store_error(error, true))?;
        json!({"submitted":true})
    } else {
        let matched = store
            .recover_planned_gated_once(&invocation, &predecessors, &writes)
            .map_err(|error| store_error(error, false))?;
        json!({"matched":matched})
    };
    Ok(Success {
        data,
        outcomes: command::no_domain_outcomes(),
    })
}

fn store_error(error: CommandError, submit: bool) -> Error {
    match error {
        CommandError::Rejected(Rejection::Conflict) => Error("PLAN_CONFLICT"),
        CommandError::Rejected(Rejection::Inactive | Rejection::Stale) => {
            Error("PLAN_DEPLOYMENT_INACTIVE")
        }
        CommandError::Rejected(Rejection::Invalid) => INVALID,
        _ if submit => Error("PLAN_SUBMISSION_UNCONFIRMED"),
        _ => Error("PLAN_READ_FAILED"),
    }
}
