//! Private handoff of a *completed* bounded poll from a trusted operator.
//! This route does not execute a source query or attest a destination effect.
use super::{Error, Result, read_private_json, trusted_parents, validate_file, write_response};
use crate::capture_batch::CaptureBatch;
use flow_core::capture_order::InitialBoundary;
use flow_model::{
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_task::{
        Completion, Deployment, EmptyCapture, Invocation, InvocationId, LossPolicy, OutcomeStatus,
        STOCK_INBOX_CAPTURE_RUN as RUN, STOCK_MANUAL_ORDERS_POLL, TaskCommands,
    },
};
use flow_runtime::orders_snapshot;
use flow_store::native_task::capture_event_time::{self, HeldCapture};
use flow_store::{native_artifacts::LocalArtifacts, native_task::SqliteTaskStore};
use serde::Deserialize;
use serde_json::json;
use std::{
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

pub(super) const MAX_BATCH_BYTES: usize = 64 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    version: u8,
    native_db: PathBuf,
    namespace: String,
    incarnation: String,
    source: String,
    expected_revision: i64,
    next_cursor: String,
    window: String,
    schema: String,
    poll: Poll,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Poll {
    Empty,
    Batch {
        artifact_root: PathBuf,
        utf8: String,
    },
}

pub(super) fn accept(path: &Path, uid: u32) -> Result<u8> {
    let config: Config = read_private_json(path, uid)?;
    if config.version != 1 {
        return Err(Error::InboxConfig);
    }
    let deployment = Deployment {
        namespace: config.namespace,
        incarnation: config.incarnation,
    };
    let capture = EmptyCapture {
        source: config.source,
        expected_revision: config.expected_revision,
        next_cursor: config.next_cursor,
        window: config.window,
        schema: config.schema,
    };
    validate_file(&config.native_db, uid)?;
    let store = super::super::store::open_sqlite_worker(&config.native_db, &deployment)?;
    let batch = match config.poll {
        Poll::Empty => None,
        Poll::Batch {
            artifact_root,
            utf8,
        } => Some((artifact_root, utf8.into_bytes())),
    };
    record(store, capture, batch, uid)
}

pub(super) fn record(
    store: SqliteTaskStore,
    capture: EmptyCapture,
    batch: Option<(PathBuf, Vec<u8>)>,
    uid: u32,
) -> Result<u8> {
    if capture
        .source
        .starts_with(flow_store::native_task::capture_order::SEALED_JSON_SOURCE_PREFIX)
    {
        return Err(Error::InboxConfig);
    }
    record_completed(
        store,
        capture,
        batch,
        uid,
        blob_digest(RUN.as_bytes()),
        None,
    )
}

pub(super) fn record_typed_poll(
    store: SqliteTaskStore,
    observed: orders_snapshot::Completed,
    root: PathBuf,
    uid: u32,
) -> Result<u8> {
    record_completed(
        store,
        observed.capture,
        observed.rows.map(|rows| (root, rows.into_bytes())),
        uid,
        blob_digest(STOCK_MANUAL_ORDERS_POLL),
        None,
    )
}

pub(super) fn record_attested(
    store: SqliteTaskStore,
    artifacts: PathBuf,
    uid: u32,
    mut held: HeldCapture,
) -> Result<u8> {
    let rows = std::mem::take(&mut held.rows);
    record_completed(
        store,
        held.capture.clone(),
        Some((artifacts, rows)),
        uid,
        held.pins().definition(),
        Some(held),
    )
}

pub(super) fn commit_key(capture: &EmptyCapture) -> Result<String> {
    Ok(format!(
        "{RUN}:{}",
        capture.contract_digest().ok_or(Error::InboxConfig)?
    ))
}

pub(super) fn attested_id(capture: &EmptyCapture) -> Result<InvocationId> {
    Ok(InvocationId {
        run: RUN.into(),
        revision: capture.contract_digest().ok_or(Error::InboxConfig)?,
        task: capture_event_time::TASK.into(),
    })
}

fn record_completed(
    mut store: SqliteTaskStore,
    capture: EmptyCapture,
    batch: Option<(PathBuf, Vec<u8>)>,
    uid: u32,
    definition: String,
    event_time: Option<HeldCapture>,
) -> Result<u8> {
    let revision = capture.revision().ok_or(Error::InboxConfig)?;
    let pin = capture.contract_digest().ok_or(Error::InboxConfig)?;
    let commit = commit_key(&capture)?;
    let mut invocation = Invocation {
        id: if event_time.is_some() {
            attested_id(&capture)?
        } else {
            InvocationId {
                run: RUN.into(),
                revision: pin.clone(),
                task: "poll".into(),
            }
        },
        definition,
        inputs: capture.outcome_digest().ok_or(Error::InboxConfig)?,
        output_contract: pin,
        // A lost attempt is not proof of completion or authority to repeat.
        loss_policy: LossPolicy::Hold,
    };
    let retained = store.lookup(&commit)?;
    if retained.is_none()
        && store.checkpoint(&capture.source)?.revision != capture.expected_revision
    {
        return Err(Error::CompletionStale);
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    let namespace = &store.deployment().namespace;
    let prepared = match batch {
        None => None,
        Some((artifact_root, bytes)) => {
            if !(1..=MAX_BATCH_BYTES).contains(&bytes.len()) {
                return Err(Error::InboxConfig);
            }
            // Construct the exact reference before submitting; changed data
            // cannot create a competing proposal under the same poll identity.
            let artifact = ArtifactRef::local(namespace, &blob_digest(&bytes), bytes.len() as u64)
                .map_err(|_| Error::Artifact)?;
            let batch = CaptureBatch::new(namespace, &capture.source, artifact)
                .map_err(|_| Error::InboxConfig)?;
            invocation.output_contract = batch.outputs.digest();
            invocation.inputs = capture
                .batch_outcome_digest(&batch.bundle.outcome_digest())
                .ok_or(Error::InboxConfig)?;
            Some((artifact_root, bytes, batch))
        }
    };
    if let Some(receipt) = retained {
        if receipt.completion.fence.invocation != invocation.id
            || receipt.completion.status != OutcomeStatus::Succeeded
            || receipt.completion.outcome != invocation.inputs
        {
            return Err(Error::InboxConfig);
        }
        // Replay is a passive proof of the original outcome, even when its
        // artifact storage has been disconnected. Check the capture record,
        // since a successful ordinary receipt alone cannot prove progress.
        let exact = if let Some((_, _, batch)) = &prepared {
            batch.matches_retained(&store, &capture, &commit)?
        } else {
            store
                .read_completed_empty_capture(
                    &capture.source,
                    InitialBoundary {
                        revision,
                        commit: &commit,
                    },
                    &capture.window,
                )?
                .as_ref()
                == Some(&receipt)
        };
        if !exact {
            return Err(Error::InboxConfig);
        }
        if let Some(held) = &event_time {
            store.check_capture_prefix_replay(&capture, &commit, held.pins())?;
        }
        return report(&store, &commit, revision, &capture.schema);
    }
    let prepared = if let Some((root, bytes, batch)) = prepared {
        trusted_parents(&root, uid).map_err(|_| Error::InboxConfig)?;
        let cas = LocalArtifacts::open(&root, namespace).map_err(|_| Error::Artifact)?;
        store.submit_capture_batch(
            &invocation,
            &batch.outputs,
            &capture.source,
            capture.expected_revision,
        )?;
        let limit = bytes.len() as u64;
        if cas
            .install(bytes.as_slice(), limit, deadline)
            .map_err(|_| Error::Artifact)?
            != batch.artifact
        {
            return Err(Error::Artifact);
        }
        Some((cas, batch.bundle, limit))
    } else {
        store.submit(&invocation)?;
        None
    };
    let worker = store.register_worker("local-inbox-capture")?;
    let admission = store
        .claim(&invocation.id, &worker, 60_000)?
        .ok_or(Error::CompletionUnknown)?;
    let completion = Completion {
        fence: admission.fence,
        commit,
        status: OutcomeStatus::Succeeded,
        outcome: invocation.inputs,
    };
    let receipt = match (prepared, event_time) {
        (Some((cas, bundle, _)), Some(held)) => {
            store.complete_attested_capture_batch(&completion, &bundle, held, &cas, deadline)
        }
        (Some((cas, bundle, limit)), None) => store.complete_local_capture_batch(
            &completion,
            &bundle,
            &capture,
            &cas,
            limit,
            deadline,
        ),
        (None, None) => store.complete_empty_capture(&completion, &capture),
        (None, Some(_)) => return Err(Error::InboxConfig),
    }?;
    report(
        &store,
        &receipt.completion.commit,
        revision,
        &capture.schema,
    )
}

pub(super) fn report(
    store: &SqliteTaskStore,
    commit: &str,
    revision: i64,
    schema: &str,
) -> Result<u8> {
    let inputs: Vec<_> = store
        .materializations(commit)?
        .into_iter()
        .map(|value| value.id)
        .collect();
    write_response(&json!({
        "version":1, "status":"accepted", "commit":commit,
        "revision":revision, "schema":schema, "materializations":inputs
    }))?;
    Ok(0)
}
