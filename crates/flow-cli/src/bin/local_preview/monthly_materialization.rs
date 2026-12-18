//! Stock prepared monthly execution through the ordinary child and lease owner.

use super::{child, lease, store};
use flow_model::{
    Error,
    identity::blob_digest,
    native_task::{Recovery, TaskCommands},
    profile::OperationalProfile,
};
use flow_runtime::{
    python_worker::TASK_SOURCE,
    sdk_bundle::{RECEIVER, SdkPackage, seal_bytes},
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{
        SqliteTaskStore,
        local_preview::{MAX_ARTIFACT_BYTES, NAMESPACE},
        preview_materialization::monthly::{MonthlyInput, StagedMonthlyMaterialization},
    },
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::File,
    os::fd::OwnedFd,
    path::Path,
    time::{Duration, Instant},
};

const REFUSED: Error = Error("MONTHLY_MATERIALIZATION_REFUSED");
const HELD: Error = Error("MONTHLY_MATERIALIZATION_UNCONFIRMED");

// The ordinary wrapper resolves the captured callable and enforces output
// metadata. The same bounded JSON encoder used by ordinary object results
// turns its proposed value into the materialization's bytes.
const JSON_CODEC: &str = include_str!("../../../../../python/flow_sdk/_local_object.py");

fn prepare(
    staged: &StagedMonthlyMaterialization,
    profile: &OperationalProfile,
    sdk: &SdkPackage,
) -> Result<(Value, Vec<OwnedFd>), Error> {
    let implementation = staged.implementation();
    if implementation["sdk_digest"] != sdk.description()["sha256"]
        || implementation["executor_digest"] != blob_digest(TASK_SOURCE.as_bytes())
    {
        return Err(REFUSED);
    }
    let source = std::str::from_utf8(staged.source().bytes()).map_err(|_| REFUSED)?;
    let manifest = flow_model::prepared_project::parse(source, profile.limits)?.ok_or(REFUSED)?;
    let archive = flow_model::prepared_project::archive_bytes(&manifest)?;
    let archive_digest = manifest["archive_digest"].as_str().ok_or(REFUSED)?;
    let mut inline = BTreeMap::new();
    let mut file = None;
    for (name, input) in staged.inputs() {
        match input {
            MonthlyInput::Inline(value) => {
                inline.insert(name, value);
            }
            MonthlyInput::File { bytes, result_id } => {
                let digest = blob_digest(bytes);
                let sealed = seal_bytes(bytes, &digest)?;
                file = Some((
                    sealed,
                    json!({"name": name, "result_id": result_id,
                    "sha256": digest, "size_bytes": bytes.len()}),
                ));
            }
        }
    }
    let (file, descriptor) = file.ok_or(REFUSED)?;
    let descriptors = vec![
        sdk.sealed_file()?.into(),
        seal_bytes(&archive, archive_digest)?.into(),
        file.into(),
    ];
    let callable = &implementation["definition"];
    let frame = json!({
        "task": {
            "source_utf8": source, "source_record": staged.source().record(),
            "implementation_identity": callable["source_identity"],
            "implementation_descriptor": implementation["prepared"],
            "callable": {"module": callable["module"], "qualname": callable["qualname"]},
        },
        "abi": implementation["abi"], "interpreter_digest": implementation["interpreter_digest"],
        "configuration": implementation["configuration"], "partition_key": staged.partition_key(),
        "inline": inline, "file": descriptor, "output_limit": MAX_ARTIFACT_BYTES,
        "archive": {"sha256": archive_digest, "size_bytes": archive.len()}, "sdk": sdk.description(),
        "builtin_sources": {"executor": TASK_SOURCE, "json_codec": JSON_CODEC, "receiver": RECEIVER},
    });
    // Reserve space for the eventual fenced admission before opening a writer.
    if serde_json::to_vec(&frame).map_err(|_| REFUSED)?.len()
        > super::wire::MAX_REQUEST_BYTES - 4096
    {
        return Err(REFUSED);
    }
    Ok((frame, descriptors))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn run(
    workspace: &Path,
    db: &Path,
    existing: bool,
    staged: &StagedMonthlyMaterialization,
    profile: &OperationalProfile,
    python: &Path,
    image: &File,
    cwd: &Path,
    sdk: &SdkPackage,
) -> Result<(), Error> {
    let (mut frame, descriptors) = prepare(staged, profile, sdk)?;
    let task_limit = Duration::from_millis(profile.limit("task_deadline_ms")? as u64);
    let mut store = if existing {
        SqliteTaskStore::open(db).map_err(|_| REFUSED)?
    } else {
        store::initialize_sqlite(db).map_err(|_| REFUSED)?
    };
    let deployment = store.deployment().clone();
    store
        .submit_monthly_materialization(&deployment, staged)
        .map_err(|_| REFUSED)?;
    if matches!(
        store
            .recover_expired(&staged.invocation().id)
            .map_err(|_| REFUSED)?,
        Recovery::Held | Recovery::ExclusionReleased
    ) {
        return Err(HELD);
    }
    let artifacts = LocalArtifacts::initialize(workspace, NAMESPACE)?;
    let worker = store
        .register_worker("local-prepared-monthly")
        .map_err(|_| REFUSED)?;
    let mut control = store::open_sqlite_worker(db, &deployment).map_err(|_| REFUSED)?;
    let started = Instant::now();
    let stop_at = started + task_limit;
    let attempt = store
        .claim_monthly_materialization(&deployment, staged, &worker, child::LEASE_MS)
        .map_err(|_| REFUSED)?
        .ok_or(HELD)?;
    let claim = attempt.admission();
    let result = (|| {
        frame["claim"] = json!(claim);
        let bytes = serde_json::to_vec(&frame).map_err(|_| HELD)?;
        let (response, timing) = lease::supervise(
            &mut control,
            claim,
            started,
            flow_model::preview_submission::PreviewBudgets::DEFAULT,
            |watch| {
                child::exchange(
                    child::Launch::PreparedMonthly { python, image, cwd },
                    "",
                    &bytes,
                    descriptors,
                    || Instant::now() < stop_at && watch.check().is_ok(),
                    None,
                )
            },
        )
        .map_err(|_| HELD)?;
        let boundary = response
            .iter()
            .position(|&byte| byte == b'\n')
            .ok_or(HELD)?;
        let fence: flow_model::native_task::Fence =
            serde_json::from_slice(&response[..boundary]).map_err(|_| HELD)?;
        if fence != claim.fence {
            return Err(HELD);
        }
        let timing = timing
            .for_completion(&mut control, claim, None, true)
            .map_err(|_| HELD)?;
        store
            .complete_monthly_materialization(
                &attempt,
                &response[boundary + 1..],
                &artifacts,
                timing.verification_deadline(),
            )
            .map_err(|_| HELD)?;
        Ok(())
    })();
    if result.is_err() {
        // An observed child failure, incomplete reply, or lost SQLite
        // acknowledgement cannot prove that the callable had no effects.
        let _ = store.hold_monthly_materialization(&attempt);
    }
    result
}
