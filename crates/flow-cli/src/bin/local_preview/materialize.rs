//! Explicit one-output preview over the native scoped publication commands.

use super::{
    Args, Backend, Error, MAX_ARTIFACT_BYTES, Mode, Plan, Result, SocketEndpoint, child, store,
    wire::{AttemptReply, Request, WireValue},
    write_response,
};
use flow_model::{
    native_task::{Admission, Completion, InvocationId, OutcomeStatus, Receipt, TaskCommands},
    result_bundle::ResultBundle,
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{
        SqliteTaskStore,
        local_preview::{NAMESPACE, failed_outcome, valid_preview_asset_key},
        preview_materialization::{PreviewMaterialization, PreviewMaterializationReport},
    },
};
use flow_store_postgres::PostgresTasks;
use std::{
    collections::BTreeMap,
    ffi::OsString,
    io,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

pub(super) fn run(args: impl Iterator<Item = OsString>) -> Result<u8> {
    let Args::Execute {
        mode: Mode::Run,
        backend,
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
    let [asset, ..] = task.assets.as_slice() else {
        return Err(Error::Contract);
    };
    if task.assets.len() > 4
        || !plan.artifacts
        || plan.placement.is_some()
        || plan.repair_source.is_some()
        || !task.inputs.is_empty()
        || !task.after.is_empty()
        || task.retry.is_some()
    {
        return Err(Error::Contract);
    }
    child::verify_asset_declarations(&python, &plan)?;
    let publication = PreviewMaterialization::new_batch(&task.name, &plan.digest()?, &task.assets)?;
    let completion = match &backend {
        Backend::Sqlite(db) => {
            store::require_fresh_sqlite(db)?;
            let cas = initialize_cas(&root)?;
            let mut store = store::initialize_sqlite(db)?;
            store.submit_preview_materialization(&publication)?;
            publish(store, &publication, &cas, &plan, &python)?
        }
        Backend::Postgres => {
            let endpoint = SocketEndpoint::from_env()?;
            PostgresTasks::require_fresh_preview_materialization(&mut endpoint.connect(true)?)?;
            let cas = initialize_cas(&root)?;
            let store = PostgresTasks::initialize_preview_materialization(
                endpoint.connect(false)?,
                &publication,
            )?;
            publish(store, &publication, &cas, &plan, &python)?
        }
    };
    let succeeded = completion.status == OutcomeStatus::Succeeded;
    let report = inspect_backend(&backend, asset).map_err(|_| Error::Materialization)?;
    if report.task != task.name
        || report.asset != *asset
        || report.status != if succeeded { "succeeded" } else { "failed" }
        || !match (&report.materialization, &report.materializations) {
            (None, None) => !succeeded,
            (Some(row), None) => {
                succeeded && task.assets.len() == 1 && row.commit == completion.commit
            }
            (None, Some(rows)) => {
                succeeded
                    && task.assets.len() > 1
                    && rows.keys().eq(&task.assets)
                    && rows.values().all(|row| row.commit == completion.commit)
            }
            _ => false,
        }
    {
        return Err(Error::Materialization);
    }
    write_response(&report)?;
    Ok(u8::from(!succeeded))
}

fn initialize_cas(root: &Path) -> Result<LocalArtifacts> {
    LocalArtifacts::initialize(root, NAMESPACE).map_err(|_| Error::Artifact)
}

trait MaterializationStore: TaskCommands {
    fn claim_materialization(
        &mut self,
        id: &InvocationId,
        worker: &str,
    ) -> Result<Option<Admission>>;
    fn accept_local(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        cas: &LocalArtifacts,
        deadline: Instant,
    ) -> Result<Receipt>;
}

macro_rules! materialization_store {
    ($store:ty, $claim:ident) => {
        impl MaterializationStore for $store {
            fn claim_materialization(
                &mut self,
                id: &InvocationId,
                worker: &str,
            ) -> Result<Option<Admission>> {
                self.$claim(id, worker, child::LEASE_MS)
                    .map_err(|_| Error::Materialization)
            }
            fn accept_local(
                &mut self,
                completion: &Completion,
                bundle: &ResultBundle,
                cas: &LocalArtifacts,
                deadline: Instant,
            ) -> Result<Receipt> {
                self.complete_local_materializations(
                    completion,
                    bundle,
                    cas,
                    MAX_ARTIFACT_BYTES,
                    deadline,
                )
                .map_err(|_| Error::Materialization)
            }
        }
    };
}
materialization_store!(SqliteTaskStore, claim);
materialization_store!(PostgresTasks, claim_preview_materialization);

fn publish<S: MaterializationStore>(
    mut store: S,
    publication: &PreviewMaterialization,
    cas: &LocalArtifacts,
    plan: &Plan,
    python: &Path,
) -> Result<Completion>
where
    Error: From<S::Error>,
{
    let worker = store.register_worker("local-materializer")?;
    let started = Instant::now();
    let claim = store
        .claim_materialization(&publication.invocation.id, &worker)?
        .ok_or(Error::Materialization)?;
    let request = Request {
        version: 1,
        source: &plan.source,
        task: &publication.invocation.id.task,
        inputs: BTreeMap::new(),
        artifacts: true,
        materialization_assets: if publication.assets().len() > 1 {
            publication.assets()
        } else {
            &[]
        },
    };
    let bytes = match child::run(python, &request, started, claim.lease_until_ms) {
        Ok(AttemptReply::Succeeded(WireValue::Bytes(bytes))) => Some(BTreeMap::from([(
            publication.assets()[0].clone(),
            bytes.into_bytes(),
        )])),
        Ok(AttemptReply::Materialized(outputs)) => Some(outputs),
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
        .map(|outputs| {
            // The worker wire validates every key and the aggregate before
            // installing anything. A failed install can leave an orphan, but
            // no reference reaches acceptance until every install succeeds.
            let references = outputs
                .into_iter()
                .map(|(asset, bytes)| {
                    cas.install(bytes.as_slice(), MAX_ARTIFACT_BYTES, deadline)
                        .map(|reference| (asset, reference))
                        .map_err(|_| Error::Materialization)
                })
                .collect::<Result<_>>()?;
            publication
                .bundle_batch(references)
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
        Some(bundle) => store.accept_local(&completion, bundle, cas, deadline),
        None => store
            .complete(&completion)
            .map_err(|_| Error::Materialization),
    }?;
    if receipt.completion != completion {
        return Err(Error::Materialization);
    }
    Ok(completion)
}

fn inspect_args(mut args: impl Iterator<Item = OsString>) -> Result<(String, Backend)> {
    let asset = args
        .next()
        .and_then(|value| value.into_string().ok())
        .filter(|asset| valid_preview_asset_key(asset))
        .ok_or(Error::Usage)?;
    let backend = match args.next().as_deref().and_then(|value| value.to_str()) {
        Some("--db") => Backend::Sqlite(
            args.next()
                .filter(|value| !value.is_empty() && !value.as_encoded_bytes().starts_with(b"--"))
                .map(PathBuf::from)
                .ok_or(Error::Usage)?,
        ),
        Some("--postgres") => Backend::Postgres,
        _ => return Err(Error::Usage),
    };
    if args.next().is_some() {
        return Err(Error::Usage);
    }
    Ok((asset, backend))
}

pub(super) fn inspect(args: impl Iterator<Item = OsString>) -> Result<u8> {
    let (asset, backend) = inspect_args(args)?;
    let report = inspect_backend(&backend, &asset)?;
    write_response(&report)?;
    Ok(0)
}

fn inspect_backend(backend: &Backend, asset: &str) -> Result<PreviewMaterializationReport> {
    match backend {
        Backend::Sqlite(db) => {
            Ok(store::open_sqlite_read_only(db)?.inspect_preview_materialization(asset)?)
        }
        Backend::Postgres => Ok(PostgresTasks::inspect_preview_materialization(
            &mut SocketEndpoint::from_env()?.connect(true)?,
            asset,
        )?),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn passive_inspection_requires_one_exact_asset_and_backend() {
        let parse = |args: &[&str]| inspect_args(args.iter().copied().map(OsString::from));
        assert!(matches!(
            parse(&["sales:daily/totals", "--postgres"]),
            Ok((_, Backend::Postgres))
        ));
        assert!(matches!(
            parse(&["sales:daily/totals", "--db", "totals.sqlite"]),
            Ok((_, Backend::Sqlite(_)))
        ));
        for args in [
            &["sales:daily/totals"][..],
            &["sales:daily/totals", "--postgres", "--db", "totals.sqlite"],
            &["sales:daily/totals", "--db", "--postgres"],
            &[
                "sales:daily/totals",
                "--postgres",
                "--artifact-root",
                "/cas",
            ],
            &["sales:daily/totals@today", "--postgres"],
        ] {
            assert!(matches!(parse(args), Err(Error::Usage)), "{args:?}");
        }
    }
}
