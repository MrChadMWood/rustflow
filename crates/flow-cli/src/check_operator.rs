//! Stock operator selector for one privately provisioned local evaluation.
use crate::private_operator_config::{read_private_config, validate_private_database};
use flow_model::{
    Error,
    check::{CheckContract, CheckSubject},
    identity::is_event_id,
    native_task::{Receipt, TaskCommands},
    protected_admission::StableKey,
    result_bundle::EmptyOutputSlot,
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{CommandError, LocalTextCheck, SqliteTaskStore, local_preview::NAMESPACE},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    fs,
    os::unix::fs::MetadataExt,
    path::PathBuf,
    time::{Duration, Instant},
};

const REFUSED: Error = Error("CHECK_OPERATOR_REFERENCE_REFUSED");
const UNCONFIRMED: Error = Error("CHECK_OPERATOR_UNCONFIRMED");

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reference {
    version: u8,
    name: String,
    owner_uid: u32,
    native_db: PathBuf,
    artifact_root: PathBuf,
    asset: String,
    producer: Receipt,
    evaluation_commit: String,
    subject: CheckSubject,
    definition: CheckContract,
    report_output: EmptyOutputSlot,
}

pub(crate) fn execute(args: &[OsString]) -> Result<Value, Error> {
    let [verb, name] = args else {
        return Err(Error("INVALID_ARGUMENTS"));
    };
    if verb != "evaluate" {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    let name = name.to_str().ok_or(REFUSED)?;
    let uid = rustix::process::getuid().as_raw();
    if uid != rustix::process::geteuid().as_raw()
        || !crate::named_operator::valid_retained_name(name)
    {
        return Err(REFUSED);
    }
    let image = std::env::current_exe().map_err(|_| REFUSED)?;
    if !image.ends_with("flow_sdk/_bin/flow-local") {
        return Err(REFUSED);
    }
    let root = image.parent().ok_or(REFUSED)?.join(".check");
    let metadata = fs::symlink_metadata(&root).map_err(|_| REFUSED)?;
    if !metadata.is_dir() || metadata.uid() != uid || metadata.mode() & 0o077 != 0 {
        return Err(REFUSED);
    }
    let reference: Reference =
        read_private_config(&root.join("reference.json"), uid, 64 * 1024).map_err(|_| REFUSED)?;
    let namespace = &reference.producer.completion.fence.deployment.namespace;
    if reference.version != 1
        || reference.name != name
        || reference.owner_uid != uid
        || !is_event_id("workspace", namespace)
        || !reference.artifact_root.is_absolute()
    {
        return Err(REFUSED);
    }
    validate_private_database(&reference.native_db, uid).map_err(|_| REFUSED)?;
    if fs::symlink_metadata(&reference.native_db)
        .map_err(|_| REFUSED)?
        .nlink()
        != 1
    {
        return Err(REFUSED);
    }
    let mut store = SqliteTaskStore::open(&reference.native_db).map_err(|_| UNCONFIRMED)?;
    if store.deployment() != &reference.producer.completion.fence.deployment {
        return Err(REFUSED);
    }
    let check = LocalTextCheck {
        evaluation_commit: StableKey::new(&reference.evaluation_commit).map_err(|_| REFUSED)?,
        subject_commit: StableKey::new(&reference.producer.completion.commit)
            .map_err(|_| REFUSED)?,
        subject: reference.subject,
        definition: reference.definition,
        report_output: reference.report_output,
    };
    let retained = if namespace == NAMESPACE {
        store.read_preview_local_text_check(&reference.asset)
    } else {
        store.read_scheduled_capture_local_text_check_at(check.evaluation_commit.as_str())
    }
    .map_err(|_| UNCONFIRMED)?;
    if retained.is_none() {
        store
            .admit_preview_local_text_check(&reference.producer, &reference.asset, &check)
            .map_err(|_| UNCONFIRMED)?;
    }
    let receipt = store
        .evaluate_preview_local_text_check_with_cas(
            &reference.producer,
            &reference.asset,
            &check,
            || {
                LocalArtifacts::open(&reference.artifact_root, namespace)
                    .map_err(CommandError::Artifact)
            },
            Instant::now() + Duration::from_secs(30),
        )
        .map_err(|_| UNCONFIRMED)?
        .ok_or(UNCONFIRMED)?;
    Ok(json!({"version": 1, "name": name, "receipt": receipt}))
}
