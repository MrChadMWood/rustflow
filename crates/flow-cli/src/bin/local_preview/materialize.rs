//! Explicit one-output preview over the native scoped publication commands.

use super::{
    Args, Backend, Error, MAX_ARTIFACT_BYTES, Mode, Plan, Result, child, store,
    wire::{AttemptReply, Request, WireValue},
    write_response,
};
use flow_model::{
    native_task::{Completion, OutcomeStatus, TaskCommands},
    result_bundle::ResultBundle,
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{
        local_preview::{NAMESPACE, failed_outcome, valid_preview_asset_key},
        preview_materialization::PreviewMaterialization,
    },
};
use std::{
    collections::BTreeMap,
    ffi::OsString,
    io,
    path::PathBuf,
    time::{Duration, Instant},
};

pub(super) fn run(args: impl Iterator<Item = OsString>) -> Result<u8> {
    let Args::Execute {
        mode: Mode::Run,
        backend: Backend::Sqlite(db),
        artifact_root: Some(root),
        python,
        workers: 1,
    } = Args::parse(std::iter::once(OsString::from("run")).chain(args))?
    else {
        return Err(Error::Usage);
    };
    let plan = Plan::read(io::stdin().lock())?;
    let [task] = plan.tasks.as_slice() else {
        return Err(Error::Contract);
    };
    let [asset] = task.assets.as_slice() else {
        return Err(Error::Contract);
    };
    if !plan.artifacts
        || plan.placement.is_some()
        || plan.repair_source.is_some()
        || !task.inputs.is_empty()
        || !task.after.is_empty()
        || task.retry.is_some()
    {
        return Err(Error::Contract);
    }
    child::verify_asset_declarations(&python, &plan)?;
    let publication = PreviewMaterialization::new(&task.name, &plan.digest()?, asset)?;
    store::require_fresh_sqlite(&db)?;
    let cas = LocalArtifacts::initialize(&root, NAMESPACE).map_err(|_| Error::Artifact)?;
    let mut store = store::initialize_sqlite(&db)?;
    store.submit_preview_materialization(&publication)?;
    let worker = store.register_worker("local-materializer")?;
    let started = Instant::now();
    let claim = store
        .claim(&publication.invocation.id, &worker, child::LEASE_MS)?
        .ok_or(Error::Materialization)?;
    let request = Request {
        version: 1,
        source: &plan.source,
        task: &task.name,
        inputs: BTreeMap::new(),
        artifacts: true,
    };
    let bytes = match child::run(&python, &request, started, claim.lease_until_ms) {
        Ok(AttemptReply::Succeeded(WireValue::Bytes(bytes))) => {
            WireValue::Bytes(bytes).into_bytes()
        }
        Ok(AttemptReply::Succeeded(WireValue::Scalar(_)) | AttemptReply::Failed) => None,
        _ => {
            // This run has exactly one claim and no retry route. Cancellation
            // fences acceptance and retains the scope; it does not attest stop.
            store
                .cancel(&publication.invocation.id)
                .map_err(|_| Error::Materialization)?;
            return Err(Error::Materialization);
        }
    };
    let commit = format!("local:{}", claim.fence.attempt);
    let deadline = started + Duration::from_secs(30);
    let bundle = bytes
        .map(|bytes| {
            let reference = cas
                .install(bytes.as_slice(), MAX_ARTIFACT_BYTES, deadline)
                .map_err(|_| Error::Materialization)?;
            publication
                .bundle(reference)
                .map_err(|_| Error::Materialization)
        })
        .transpose()?;
    let completion = Completion {
        fence: claim.fence,
        commit,
        status: if bundle.is_some() {
            OutcomeStatus::Succeeded
        } else {
            OutcomeStatus::Failed
        },
        outcome: bundle
            .as_ref()
            .map_or_else(failed_outcome, ResultBundle::outcome_digest),
    };
    let receipt = match &bundle {
        Some(bundle) => store.complete_local_materializations(
            &completion,
            bundle,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline,
        ),
        None => store.complete(&completion),
    }
    .map_err(|_| Error::Materialization)?;
    if receipt.completion != completion {
        return Err(Error::Materialization);
    }
    let report = store
        .inspect_preview_materialization(asset)
        .map_err(|_| Error::Materialization)?;
    write_response(&report)?;
    Ok(u8::from(bundle.is_none()))
}

pub(super) fn inspect(mut args: impl Iterator<Item = OsString>) -> Result<u8> {
    let asset = args
        .next()
        .and_then(|value| value.into_string().ok())
        .filter(|asset| valid_preview_asset_key(asset))
        .ok_or(Error::Usage)?;
    if args.next().as_deref() != Some(std::ffi::OsStr::new("--db")) {
        return Err(Error::Usage);
    }
    let db = args
        .next()
        .filter(|value| !value.is_empty() && !value.as_encoded_bytes().starts_with(b"--"))
        .map(PathBuf::from)
        .ok_or(Error::Usage)?;
    if args.next().is_some() {
        return Err(Error::Usage);
    }
    let report = store::open_sqlite_read_only(&db)?.inspect_preview_materialization(&asset)?;
    write_response(&report)?;
    Ok(0)
}
