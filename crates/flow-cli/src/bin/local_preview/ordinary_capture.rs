//! Owner-issued stock source work executed under an ordinary SQLite task claim.
use super::super::{read_private_json, validate_file};
use super::{Error, Result, SqliteTaskStore, orders_snapshot, store, write_response};
use crate::capture_batch::CaptureBatch;
use flow_model::{
    identity::blob_digest,
    native_task::{
        Cancellation, Checkpoint, Completion, Deployment, EmptyCapture, Invocation, InvocationId,
        LossPolicy, OutcomeStatus, Receipt, STOCK_ORDINARY_ORDERS_POLL, TaskCommands, valid_digest,
    },
    result_bundle::NativeMaterialization,
};
use flow_store::native_artifacts::LocalArtifacts;
use serde::Deserialize;
use serde_json::json;
use std::{
    path::Path,
    time::{Duration, Instant},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Plan {
    version: u8,
    deployment: Deployment,
    expected_revision: i64,
    after: u64,
    through: u64,
    snapshot_sha256: String,
    schema: String,
    coverage: Coverage,
    declaration_sha256: Option<String>,
}

#[derive(Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Coverage {
    Batch,
    Empty,
}

struct Issued {
    plan: Plan,
    predecessor: Checkpoint,
    invocation: Invocation,
    capture: EmptyCapture,
    commit: String,
}

impl Issued {
    fn load(reader: &SqliteTaskStore, path: &Path, uid: u32) -> Result<Self> {
        use orders_snapshot::{STREAM, V1, V2, cursor, schema, window};
        let plan: Plan = read_private_json(path, uid)?;
        let has_valid_declaration = match (plan.version, plan.declaration_sha256.as_deref()) {
            (1, None) => true,
            (2, Some(pin)) => valid_digest(pin),
            _ => false,
        };
        if !has_valid_declaration
            || &plan.deployment != reader.deployment()
            || plan.through <= plan.after
            || (plan.expected_revision == 0) != (plan.after == 0)
            || !valid_digest(&plan.snapshot_sha256)
            || ![schema(&V1), schema(&V2)].contains(&plan.schema)
        {
            return Err(Error::CaptureConfig);
        }
        let predecessor = Checkpoint {
            revision: plan.expected_revision,
            cursor: (plan.after != 0).then(|| cursor(plan.after)),
        };
        let capture = EmptyCapture {
            source: STREAM.into(),
            expected_revision: plan.expected_revision,
            next_cursor: cursor(plan.through),
            window: window(plan.after, plan.through, &plan.snapshot_sha256),
            schema: plan.schema.clone(),
        };
        let empty_contract = capture.contract_digest().ok_or(Error::CaptureConfig)?;
        let output_contract = match plan.coverage {
            Coverage::Empty => empty_contract,
            Coverage::Batch => CaptureBatch::output_contract(STREAM)
                .map_err(|_| Error::CaptureConfig)?
                .digest(),
        };
        // Stable across profile/byte substitutions at the same source position.
        let id = InvocationId::stock_ordinary_orders(plan.expected_revision);
        let commit = format!("{}:accepted", id.run);
        let definition = match &plan.declaration_sha256 {
            None => id.revision.clone(),
            Some(pin) => {
                let mut bound = STOCK_ORDINARY_ORDERS_POLL.to_vec();
                bound.push(0);
                bound.extend_from_slice(pin.as_bytes());
                blob_digest(&bound)
            }
        };
        let invocation = Invocation {
            id,
            definition,
            inputs: capture.outcome_digest().ok_or(Error::CaptureConfig)?,
            output_contract,
            loss_policy: LossPolicy::Hold,
        };
        Ok(Self {
            plan,
            predecessor,
            invocation,
            capture,
            commit,
        })
    }

    fn receipt(
        &self,
        reader: &SqliteTaskStore,
    ) -> Result<Option<(Receipt, Vec<NativeMaterialization>)>> {
        Ok(reader.read_ordinary_orders_capture(&self.invocation, &self.capture, &self.commit)?)
    }

    fn report(&self, receipt: &Receipt, records: &[NativeMaterialization]) -> Result<u8> {
        write_response(&json!({
            "version": 1, "status": "accepted", "commit": self.commit,
            "source": self.capture.source, "revision": self.capture.revision(),
            "window": self.capture.window, "schema": self.capture.schema,
            "materializations": records.iter().map(|record| &record.id).collect::<Vec<_>>(),
            "receipt": receipt,
        }))?;
        Ok(0)
    }

    fn observe(&self, path: &Path, uid: u32) -> Result<Option<String>> {
        validate_file(path, uid).map_err(|_| Error::CaptureSnapshot)?;
        let observation = orders_snapshot::observe(
            path,
            &self.plan.snapshot_sha256,
            &self.predecessor,
            self.plan.after,
            self.plan.through,
        )
        .map_err(|_| Error::CaptureSnapshot)?;
        if observation.capture != self.capture
            || observation.rows.is_some() != (self.plan.coverage == Coverage::Batch)
        {
            return Err(Error::CaptureSnapshot);
        }
        Ok(observation.rows)
    }
}

pub(super) fn inspect(reader: &SqliteTaskStore, plan: &Path, uid: u32) -> Result<u8> {
    let issued = Issued::load(reader, plan, uid)?;
    if let Some((receipt, records)) = issued.receipt(reader)? {
        return issued.report(&receipt, &records);
    }
    let point = reader.read_catalog_invocation(&issued.invocation.id)?;
    let status = match point {
        Some(point) if point.accepted.is_some() => return Err(Error::CompletionUnknown),
        Some(point) if point.recovery_hold.is_some() => "held",
        Some(_) => "unsettled",
        None => "unissued",
    };
    write_response(&json!({
        "version": 1, "status": status, "invocation": issued.invocation.id,
        "source": issued.capture.source, "expected_revision": issued.capture.expected_revision,
        "window": issued.capture.window, "schema": issued.capture.schema,
    }))?;
    Ok(0)
}

pub(super) fn read_input(
    reader: &SqliteTaskStore,
    plan: &Path,
    materialization: &str,
    uid: u32,
) -> Result<flow_store::native_task::OrdinaryCaptureInput> {
    let issued = Issued::load(reader, plan, uid)?;
    Ok(reader.read_ordinary_capture_input(
        &issued.invocation,
        &issued.capture,
        &issued.commit,
        materialization,
    )?)
}

pub(super) fn poll(
    reader: SqliteTaskStore,
    db: &Path,
    root: &Path,
    plan: &Path,
    snapshot: &Path,
    uid: u32,
    declaration: Option<&[u8]>,
) -> Result<u8> {
    let issued = Issued::load(&reader, plan, uid)?;
    if let Some(bytes) = declaration
        && issued.plan.declaration_sha256.as_deref() != Some(&blob_digest(bytes))
    {
        return Err(Error::CaptureConfig);
    }
    if let Some((receipt, records)) = issued.receipt(&reader)? {
        return issued.report(&receipt, &records);
    }
    if reader
        .read_catalog_invocation(&issued.invocation.id)?
        .is_some()
    {
        return Err(Error::CompletionUnknown);
    }
    if issued.plan.declaration_sha256.is_some() && declaration.is_none() {
        return Err(Error::CaptureConfig);
    }
    let deployment = reader.deployment().clone();
    drop(reader);
    let mut writer = store::open_sqlite_worker(db, &deployment)?;
    if writer.checkpoint(&issued.capture.source)? != issued.predecessor {
        return Err(Error::CompletionStale);
    }
    match issued.plan.coverage {
        Coverage::Empty => writer.submit(&issued.invocation)?,
        Coverage::Batch => writer.submit_capture_batch(
            &issued.invocation,
            &CaptureBatch::output_contract(&issued.capture.source)
                .map_err(|_| Error::CaptureConfig)?,
            &issued.capture.source,
            issued.predecessor.revision,
        )?,
    }
    let worker = writer.register_worker("ordinary-orders-reader")?;
    let admitted = writer
        .claim(&issued.invocation.id, &worker, 60_000)?
        .ok_or(Error::CompletionUnknown)?;
    if admitted.invocation != issued.invocation
        || admitted.fence.invocation != issued.invocation.id
        || admitted.fence.deployment != deployment
        || !admitted.predecessors.is_empty()
    {
        return Err(Error::CompletionUnknown);
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    let prepare = || {
        if writer.checkpoint(&issued.capture.source)? != issued.predecessor {
            return Err(Error::CompletionStale);
        }
        let Some(rows) = issued.observe(snapshot, uid)? else {
            return Ok(None);
        };
        let cas = LocalArtifacts::open(root, &deployment.namespace).map_err(|_| Error::Artifact)?;
        let artifact = cas
            .install(rows.as_bytes(), orders_snapshot::LIMIT, deadline)
            .map_err(|_| Error::Artifact)?;
        let batch = CaptureBatch::new(&deployment.namespace, &issued.capture.source, artifact)
            .map_err(|_| Error::CaptureConfig)?;
        Ok::<_, Error>(Some((cas, batch)))
    };
    let prepared = match prepare() {
        Ok(prepared) => prepared,
        Err(error) => {
            // No completion was sent; retain the claimed attempt, without
            // releasing its exclusion or authorizing another source read.
            if writer.cancel(&issued.invocation.id)? != Cancellation::HeldForRecovery {
                return Err(Error::CompletionUnknown);
            }
            return Err(error);
        }
    };
    let outcome = match &prepared {
        Some((_, batch)) => issued
            .capture
            .batch_outcome_digest(&batch.bundle.outcome_digest()),
        None => issued.capture.outcome_digest(),
    }
    .ok_or(Error::CaptureConfig)?;
    let completion = Completion {
        fence: admitted.fence,
        commit: issued.commit.clone(),
        status: OutcomeStatus::Succeeded,
        outcome,
    };
    // Once completion has been sent, only the original native receipt can
    // resolve its outcome. No cancellation or source read on an unknown reply.
    let receipt = match prepared {
        Some((cas, batch)) => writer.complete_local_capture_batch(
            &completion,
            &batch.bundle,
            &issued.capture,
            &cas,
            orders_snapshot::LIMIT,
            deadline,
        )?,
        None => writer.complete_empty_capture(&completion, &issued.capture)?,
    };
    let Some((resolved, records)) = issued.receipt(&writer)? else {
        return Err(Error::CompletionUnknown);
    };
    if receipt != resolved {
        return Err(Error::CompletionUnknown);
    }
    issued.report(&resolved, &records)
}
