//! Private handoff of a *completed* bounded poll from a trusted operator.
//! This route does not execute a source query or attest a destination effect.
use super::{Error, Result, read_private_json, trusted_parents, validate_file, write_response};
use flow_model::{
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_task::{
        Completion, Deployment, EmptyCapture, Invocation, InvocationId, LossPolicy, OutcomeStatus,
        TaskCommands,
    },
    result_bundle::{
        Coverage, EmptyOutputSlot, MaterializedOutputContract, OutputEvidence, ProposedOutcome,
        ResultBundle,
    },
};
use flow_store::native_artifacts::LocalArtifacts;
use serde::Deserialize;
use serde_json::json;
use std::{
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const RUN: &str = "local-preview-inbox-capture-v1";
const MAX_BATCH_BYTES: usize = 64 * 1024;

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
    let revision = capture.revision().ok_or(Error::InboxConfig)?;
    let pin = capture.contract_digest().ok_or(Error::InboxConfig)?;
    let commit = format!("{RUN}:{pin}");
    let mut invocation = Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: pin.clone(),
            task: "poll".into(),
        },
        definition: blob_digest(RUN.as_bytes()),
        inputs: capture.outcome_digest().ok_or(Error::InboxConfig)?,
        output_contract: pin,
        // A lost attempt is not proof of completion or authority to repeat.
        loss_policy: LossPolicy::Hold,
    };
    validate_file(&config.native_db, uid)?;
    let mut store = super::super::store::open_sqlite_worker(&config.native_db, &deployment)?;
    let retained = store.lookup(&commit)?;
    if retained.is_none()
        && store.checkpoint(&capture.source)?.revision != capture.expected_revision
    {
        return Err(Error::CompletionStale);
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    let prepared = match config.poll {
        Poll::Empty => None,
        Poll::Batch {
            artifact_root,
            utf8,
        } => {
            let bytes = utf8.into_bytes();
            if !(1..=MAX_BATCH_BYTES).contains(&bytes.len()) {
                return Err(Error::InboxConfig);
            }
            trusted_parents(&artifact_root, uid).map_err(|_| Error::InboxConfig)?;
            let cas = LocalArtifacts::open(&artifact_root, &deployment.namespace)
                .map_err(|_| Error::Artifact)?;
            // Construct the exact reference before submitting; changed data
            // cannot create a competing proposal under the same poll identity.
            let artifact = ArtifactRef::local(
                &deployment.namespace,
                &blob_digest(&bytes),
                bytes.len() as u64,
            )
            .map_err(|_| Error::Artifact)?;
            let landing = blob_digest(format!("{RUN}\0landing\0{}", capture.source).as_bytes());
            let slot = EmptyOutputSlot {
                coordinate: format!("asset_coordinate:{landing}"),
                binding: format!("asset_binding:{}", blob_digest(RUN.as_bytes())),
                asset: format!("landing:{landing}"),
            };
            let outputs = MaterializedOutputContract::new(vec![slot.clone()])
                .map_err(|_| Error::InboxConfig)?;
            let bundle = ResultBundle::new(
                &deployment.namespace,
                ProposedOutcome::Succeeded {
                    returned: None,
                    checks: vec![],
                    outputs: vec![OutputEvidence {
                        coordinate: slot.coordinate,
                        binding: slot.binding,
                        coverage: Coverage::Materialized(artifact.clone()),
                    }],
                },
            )
            .map_err(|_| Error::InboxConfig)?;
            invocation.output_contract = outputs.digest();
            invocation.inputs = capture
                .batch_outcome_digest(&bundle.outcome_digest())
                .ok_or(Error::InboxConfig)?;
            if retained.is_none() {
                store.submit_capture_batch(
                    &invocation,
                    &outputs,
                    &capture.source,
                    capture.expected_revision,
                )?;
                if cas
                    .install(bytes.as_slice(), bytes.len() as u64, deadline)
                    .map_err(|_| Error::Artifact)?
                    != artifact
                {
                    return Err(Error::Artifact);
                }
            }
            Some((cas, bundle, bytes.len() as u64))
        }
    };
    let completion = if let Some(receipt) = retained {
        if receipt.completion.fence.invocation != invocation.id
            || receipt.completion.outcome != invocation.inputs
        {
            return Err(Error::InboxConfig);
        }
        receipt.completion
    } else {
        if prepared.is_none() {
            store.submit(&invocation)?;
        }
        let worker = store.register_worker("local-inbox-capture")?;
        let admission = store
            .claim(&invocation.id, &worker, 60_000)?
            .ok_or(Error::CompletionUnknown)?;
        Completion {
            fence: admission.fence,
            commit,
            status: OutcomeStatus::Succeeded,
            outcome: invocation.inputs,
        }
    };
    let receipt = match prepared {
        Some((cas, bundle, limit)) => store.complete_local_capture_batch(
            &completion,
            &bundle,
            &capture,
            &cas,
            limit,
            deadline,
        ),
        None => store.complete_empty_capture(&completion, &capture),
    }?;
    let inputs: Vec<_> = store
        .materializations(&receipt.completion.commit)?
        .into_iter()
        .map(|value| value.id)
        .collect();
    write_response(&json!({
        "version":1, "status":"accepted", "commit":receipt.completion.commit,
        "revision":revision, "schema":capture.schema, "materializations":inputs
    }))?;
    Ok(0)
}
