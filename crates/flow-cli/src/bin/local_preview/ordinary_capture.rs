//! Owner-issued source work executed under an ordinary native task claim.
use super::super::{read_private_json, validate_file};
use super::{Error, Result, SqliteTaskStore, orders_snapshot, store, write_response};
use crate::capture_batch::CaptureBatch;
use flow_model::{
    identity::blob_digest,
    native_task::{
        Admission, Cancellation, Checkpoint, Completion, Deployment, EmptyCapture, Fence,
        Invocation, InvocationId, LossPolicy, OutcomeStatus, Receipt, STOCK_ORDINARY_ORDERS_POLL,
        TaskCommands, valid_digest,
    },
    result_bundle::{MaterializedOutputContract, NativeMaterialization, ResultBundle},
};
use flow_store::native_artifacts::LocalArtifacts;
use flow_store::native_artifacts::unbounded_deadline;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    path::Path,
    time::{Duration, Instant},
};

#[path = "ordinary_capture/postgres.rs"]
pub(super) mod postgres;
#[path = "ordinary_capture/sealed_json.rs"]
mod sealed_json;
#[path = "ordinary_capture/sealed_json_inbox.rs"]
pub(super) mod sealed_json_inbox;
pub(super) use sealed_json::scheduled;

#[derive(Deserialize)]
#[serde(untagged)]
enum SqlitePlan {
    Orders(Plan),
    SealedJson(sealed_json::Plan),
}

pub(super) enum Declaration {
    Orders(Vec<u8>),
    SealedJson(Vec<u8>),
}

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
    scheduled_day: Option<i64>,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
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
        Self::from_sqlite_plan(read_private_json(path, uid)?, reader.deployment())
    }

    fn from_sqlite_plan(plan: Plan, deployment: &Deployment) -> Result<Self> {
        if plan.scheduled_day.is_some() {
            return Err(Error::CaptureConfig);
        }
        Self::from_plan(plan, deployment)
    }

    fn from_plan(plan: Plan, deployment: &Deployment) -> Result<Self> {
        use orders_snapshot::{STREAM, V1, V2, cursor, schema, window};
        let has_valid_declaration = match (plan.version, plan.declaration_sha256.as_deref()) {
            (1, None) => true,
            (2, Some(pin)) => valid_digest(pin),
            _ => false,
        };
        if !has_valid_declaration
            || &plan.deployment != deployment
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
        report_receipt(&self.capture, receipt, records)
    }

    fn report_status(&self, status: &str) -> Result<u8> {
        report_status(&self.capture, &self.invocation.id, status)
    }

    fn check_declaration(&self, declaration: Option<&[u8]>) -> Result<()> {
        if let Some(bytes) = declaration
            && self.plan.declaration_sha256.as_deref() != Some(&blob_digest(bytes))
        {
            return Err(Error::CaptureConfig);
        }
        Ok(())
    }

    fn require_declaration(&self, declaration: Option<&[u8]>) -> Result<()> {
        if self.plan.declaration_sha256.is_some() && declaration.is_none() {
            return Err(Error::CaptureConfig);
        }
        Ok(())
    }

    fn check_admission(&self, admitted: &Admission, deployment: &Deployment) -> Result<()> {
        check_admission(&self.invocation, admitted, deployment)
    }

    fn prepare(
        &self,
        snapshot: &Path,
        root: &Path,
        uid: u32,
        deadline: Instant,
    ) -> Result<Option<(LocalArtifacts, CaptureBatch)>> {
        let Some(rows) = self.observe(snapshot, uid)? else {
            return Ok(None);
        };
        let namespace = &self.plan.deployment.namespace;
        let cas = LocalArtifacts::open(root, namespace).map_err(|_| Error::Artifact)?;
        let artifact = cas
            .install(rows.as_bytes(), orders_snapshot::LIMIT, deadline)
            .map_err(|_| Error::Artifact)?;
        let batch = CaptureBatch::new(namespace, &self.capture.source, artifact)
            .map_err(|_| Error::CaptureConfig)?;
        Ok(Some((cas, batch)))
    }

    fn completion(&self, fence: Fence, batch: Option<&CaptureBatch>) -> Result<Completion> {
        completion(
            &self.capture,
            &self.commit,
            fence,
            batch.map(|batch| &batch.bundle),
        )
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
    let issued = match read_private_json(plan, uid)? {
        SqlitePlan::Orders(plan) => Issued::from_sqlite_plan(plan, reader.deployment())?,
        SqlitePlan::SealedJson(plan) => {
            return sealed_json::Issued::new(plan, reader.deployment())?.inspect(reader);
        }
    };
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
    issued.report_status(status)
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

pub(super) fn inspect_landing(
    reader: &SqliteTaskStore,
    plan: &Path,
    commit: &str,
    materialization: &str,
    artifacts: &Path,
    uid: u32,
) -> Result<u8> {
    let exact = read_input(reader, plan, materialization, uid)?;
    if exact.receipt().completion.commit != commit {
        return Err(Error::CaptureConfig);
    }
    report_landing(
        exact.capture(),
        exact.receipt(),
        &exact.landing()?,
        artifacts,
    )
}

fn report_landing(
    capture: &EmptyCapture,
    receipt: &Receipt,
    landing: &NativeMaterialization,
    artifacts: &Path,
) -> Result<u8> {
    let cas = LocalArtifacts::open(artifacts, &receipt.completion.fence.deployment.namespace)
        .map_err(|_| Error::Artifact)?;
    let bytes = cas
        .read_verified(
            &landing.artifact,
            orders_snapshot::LIMIT,
            unbounded_deadline(),
        )
        .map_err(|_| Error::Artifact)?;
    let schema =
        flow_runtime::capture_inbox::observe_orders_landing_schema(&bytes, &capture.schema)
            .ok_or(Error::CaptureSnapshot)?;
    let mut report = receipt_report(capture, receipt, std::slice::from_ref(landing));
    report["landing"] = json!({
        "materialization": landing.id,
        "artifact": landing.artifact.to_value(),
        "schema": schema,
    });
    write_response(&report)?;
    Ok(0)
}

pub(super) fn poll(
    reader: SqliteTaskStore,
    db: &Path,
    root: &Path,
    plan: &Path,
    snapshot: &Path,
    uid: u32,
    declaration: Option<Declaration>,
) -> Result<u8> {
    let issued = match read_private_json(plan, uid)? {
        SqlitePlan::Orders(plan) => Issued::from_sqlite_plan(plan, reader.deployment())?,
        SqlitePlan::SealedJson(plan) => {
            return sealed_json::Issued::new(plan, reader.deployment())?.poll(
                reader,
                db,
                root,
                snapshot,
                uid,
                declaration,
            );
        }
    };
    let declaration = match &declaration {
        None => None,
        Some(Declaration::Orders(bytes)) => Some(bytes.as_slice()),
        Some(Declaration::SealedJson(_)) => return Err(Error::CaptureConfig),
    };
    issued.check_declaration(declaration)?;
    if let Some((receipt, records)) = issued.receipt(&reader)? {
        return issued.report(&receipt, &records);
    }
    if reader
        .read_catalog_invocation(&issued.invocation.id)?
        .is_some()
    {
        return Err(Error::CompletionUnknown);
    }
    issued.require_declaration(declaration)?;
    let deployment = reader.deployment().clone();
    drop(reader);
    let mut writer = store::open_sqlite_worker(db, &deployment)?;
    let outputs = if issued.plan.coverage == Coverage::Batch {
        Some(
            CaptureBatch::output_contract(&issued.capture.source)
                .map_err(|_| Error::CaptureConfig)?,
        )
    } else {
        None
    };
    let receipt = execute_sqlite(
        &mut writer,
        Claim {
            invocation: &issued.invocation,
            predecessor: &issued.predecessor,
            capture: &issued.capture,
            commit: &issued.commit,
            outputs: outputs.as_ref(),
            worker: "ordinary-orders-reader",
        },
        |deadline| {
            Ok(issued
                .prepare(snapshot, root, uid, deadline)?
                .map(|(cas, batch)| (cas, batch.bundle)))
        },
    )?;
    let Some((resolved, records)) = issued.receipt(&writer)? else {
        return Err(Error::CompletionUnknown);
    };
    if receipt != resolved {
        return Err(Error::CompletionUnknown);
    }
    issued.report(&resolved, &records)
}

struct Claim<'a> {
    invocation: &'a Invocation,
    predecessor: &'a Checkpoint,
    capture: &'a EmptyCapture,
    commit: &'a str,
    outputs: Option<&'a MaterializedOutputContract>,
    worker: &'a str,
}

fn execute_sqlite(
    writer: &mut SqliteTaskStore,
    claim: Claim<'_>,
    prepare: impl FnOnce(Instant) -> Result<Option<(LocalArtifacts, ResultBundle)>>,
) -> Result<Receipt> {
    let Claim {
        invocation,
        predecessor,
        capture,
        commit,
        outputs,
        worker,
    } = claim;
    if writer.checkpoint(&capture.source)? != *predecessor {
        return Err(Error::CompletionStale);
    }
    match outputs {
        None => writer.submit(invocation)?,
        Some(outputs) => writer.submit_capture_batch(
            invocation,
            outputs,
            &capture.source,
            predecessor.revision,
        )?,
    }
    let worker = writer.register_worker(worker)?;
    let admitted = writer
        .claim(&invocation.id, &worker, 60_000)?
        .ok_or(Error::CompletionUnknown)?;
    check_admission(invocation, &admitted, writer.deployment())?;
    complete_sqlite_claim(writer, capture, predecessor, commit, admitted, prepare)
}

fn complete_sqlite_claim(
    writer: &mut SqliteTaskStore,
    capture: &EmptyCapture,
    predecessor: &Checkpoint,
    commit: &str,
    admitted: Admission,
    prepare: impl FnOnce(Instant) -> Result<Option<(LocalArtifacts, ResultBundle)>>,
) -> Result<Receipt> {
    let deadline = unbounded_deadline();
    let prepare = || {
        if writer.checkpoint(&capture.source)? != *predecessor {
            return Err(Error::CompletionStale);
        }
        prepare(deadline)
    };
    let prepared = match prepare() {
        Ok(prepared) => prepared,
        Err(error) => {
            // No completion was sent; retain the claimed attempt, without
            // releasing its exclusion or authorizing another source read.
            if writer.cancel(&admitted.invocation.id)? != Cancellation::HeldForRecovery {
                return Err(Error::CompletionUnknown);
            }
            return Err(error);
        }
    };
    let completion = completion(
        capture,
        commit,
        admitted.fence,
        prepared.as_ref().map(|(_, bundle)| bundle),
    )?;
    // Once completion has been sent, only the original native receipt can
    // resolve its outcome. No cancellation or source read on an unknown reply.
    Ok(match prepared {
        Some((cas, bundle)) => writer.complete_local_capture_batch(
            &completion,
            &bundle,
            capture,
            &cas,
            orders_snapshot::LIMIT,
            deadline,
        ),
        None => writer.complete_empty_capture(&completion, capture),
    }?)
}

fn check_admission(
    invocation: &Invocation,
    admitted: &Admission,
    deployment: &Deployment,
) -> Result<()> {
    if &admitted.invocation != invocation
        || admitted.fence.invocation != invocation.id
        || &admitted.fence.deployment != deployment
        || !admitted.predecessors.is_empty()
    {
        return Err(Error::CompletionUnknown);
    }
    Ok(())
}

fn completion(
    capture: &EmptyCapture,
    commit: &str,
    fence: Fence,
    bundle: Option<&ResultBundle>,
) -> Result<Completion> {
    let outcome = match bundle {
        Some(bundle) => capture.batch_outcome_digest(&bundle.outcome_digest()),
        None => capture.outcome_digest(),
    }
    .ok_or(Error::CaptureConfig)?;
    Ok(Completion {
        fence,
        commit: commit.into(),
        status: OutcomeStatus::Succeeded,
        outcome,
    })
}

fn report_receipt(
    capture: &EmptyCapture,
    receipt: &Receipt,
    records: &[NativeMaterialization],
) -> Result<u8> {
    write_response(&receipt_report(capture, receipt, records))?;
    Ok(0)
}

fn receipt_report(
    capture: &EmptyCapture,
    receipt: &Receipt,
    records: &[NativeMaterialization],
) -> Value {
    json!({
        "version": 1, "status": "accepted", "commit": receipt.completion.commit,
        "source": capture.source, "revision": capture.revision(),
        "window": capture.window, "schema": capture.schema,
        "materializations": records.iter().map(|record| &record.id).collect::<Vec<_>>(),
        "receipt": receipt,
    })
}

fn report_status(capture: &EmptyCapture, id: &InvocationId, status: &str) -> Result<u8> {
    write_response(&json!({
        "version": 1, "status": status, "invocation": id,
        "source": capture.source, "expected_revision": capture.expected_revision,
        "window": capture.window, "schema": capture.schema,
    }))?;
    Ok(0)
}
