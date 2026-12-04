use super::adapter::OutcomeHook;
use flow_model::{
    Error,
    native_task::{Deployment, InvocationId, valid_key},
    native_trigger::CatalogTaskCut,
};
use flow_runtime::operator_recovery::unix_inbox::trusted_parents;
use rustix::fs::{Mode, OFlags};
use serde::Deserialize;
use serde_json::json;
use std::{
    fs::{self, File, Metadata},
    io::{Read, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

const MAX_CONFIG: u64 = 4096;
const INVALID: Error = Error("INVALID_OUTCOME_HOOK_CONFIG");

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    version: u8,
    native_db: PathBuf,
    namespace: String,
    incarnation: String,
    producer_run: String,
    producer_revision: String,
    producer_task: String,
    trigger: String,
    target_task: String,
    target_definition: String,
    target_inputs: String,
    target_output_contract: String,
}

fn private_parent(path: &Path, uid: u32) -> Result<(), Error> {
    trusted_parents(path, uid).map_err(|_| INVALID)?;
    let parent = fs::symlink_metadata(path.parent().ok_or(INVALID)?).map_err(|_| INVALID)?;
    if !parent.is_dir() || parent.uid() != uid || parent.mode() & 0o7777 != 0o700 {
        return Err(INVALID);
    }
    Ok(())
}

fn private_file(meta: &Metadata, uid: u32) -> Result<(), Error> {
    if !meta.is_file() || meta.uid() != uid || meta.mode() & 0o7777 != 0o600 {
        return Err(INVALID);
    }
    Ok(())
}

fn read_config(path: &Path, uid: u32) -> Result<Config, Error> {
    private_parent(path, uid)?;
    let file: File = rustix::fs::open(
        path,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
        Mode::empty(),
    )
    .map_err(|_| INVALID)?
    .into();
    private_file(&file.metadata().map_err(|_| INVALID)?, uid)?;
    let mut bytes = Vec::new();
    file.take(MAX_CONFIG + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| INVALID)?;
    if bytes.len() as u64 > MAX_CONFIG
        || bytes.iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'{')
    {
        return Err(INVALID);
    }
    serde_json::from_slice(&bytes).map_err(|_| INVALID)
}

pub(super) fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args_os().skip(1);
    let (Some(mode), Some(path), None) = (args.next(), args.next(), args.next()) else {
        return Err(Error("USAGE: outcome_hook {observe-once|deliver-once} OWNER_CONFIG").into());
    };
    let observe = match mode.to_str() {
        Some("observe-once") => true,
        Some("deliver-once") => false,
        _ => {
            return Err(
                Error("USAGE: outcome_hook {observe-once|deliver-once} OWNER_CONFIG").into(),
            );
        }
    };
    let uid = rustix::process::geteuid().as_raw();
    let config = read_config(Path::new(&path), uid)?;
    if config.version != 1 || !valid_key(&config.namespace) || !valid_key(&config.incarnation) {
        return Err(INVALID.into());
    }
    let deployment = Deployment {
        namespace: config.namespace,
        incarnation: config.incarnation,
    };
    let producer = InvocationId {
        run: config.producer_run,
        revision: config.producer_revision,
        task: config.producer_task,
    };
    let target = CatalogTaskCut {
        task: config.target_task,
        definition: config.target_definition,
        inputs: config.target_inputs,
        output_contract: config.target_output_contract,
    };
    let hook = OutcomeHook::new(&config.native_db, &deployment, &producer, &target)
        .map_err(|_| INVALID)?;
    if hook.trigger() != config.trigger {
        return Err(INVALID.into());
    }
    private_parent(&config.native_db, uid)?;
    // SQLite opens the database and its WAL sidecars by name. The parent
    // check excludes untrusted writers; never operate on a final symlink.
    private_file(
        &fs::symlink_metadata(&config.native_db).map_err(|_| INVALID)?,
        uid,
    )?;
    let result = if observe {
        match hook.record()? {
            Some(evaluation) => json!({
                "state": "recorded",
                "trigger": evaluation.trigger,
                "request_key": evaluation.requests[0].key,
            }),
            None => json!({"state": "no_success"}),
        }
    } else {
        match hook.deliver()? {
            Some(invocation) => json!({"state": "delivered", "invocation": invocation}),
            None => json!({"state": "not_delivered"}),
        }
    };
    writeln!(std::io::stdout().lock(), "{result}")?;
    Ok(())
}
