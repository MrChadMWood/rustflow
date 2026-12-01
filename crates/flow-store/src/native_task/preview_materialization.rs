//! Installed Linux SQLite preview for one declared, unpartitioned asset.
//! Native claim, coverage, receipt and outbox remain the sole admission and
//! publication model. This module binds and reads the narrow preview contract.
//! The dedicated graph does not support retries, continuation, or restore.
//! An accepted failure publishes no artifact and keeps its write reservation.

use super::{
    local_preview::{MAX_ARTIFACT_BYTES, NAMESPACE, require_fresh, valid_preview_asset_key},
    *,
};
use flow_model::{
    Limits,
    artifact_ref::ArtifactRef,
    asset::{AssetKey, DeploymentScope},
    identity::{blob_digest, content_id},
    release::AssetCoordinate,
    result_bundle::{
        Coverage, EmptyOutputSlot, MaterializedOutputContract, NativeMaterialization,
        OutputEvidence, ProposedOutcome, ResultBundle,
    },
};
use serde::Serialize;
use serde_json::{Value, json};

pub const RUN: &str = "local-materialization-v1";
const ID_LIMITS: Limits = Limits {
    bytes: 4096,
    nodes: 256,
    depth: 64, // The 128-byte key admits up to 63 one-character path segments.
    integer_digits: 20,
};

pub struct PreviewMaterialization {
    pub invocation: Invocation,
    key: String,
    slot: EmptyOutputSlot,
    contract: MaterializedOutputContract,
}

impl PreviewMaterialization {
    /// The exact output contract and whole-asset write declaration authority.
    pub fn contract(&self) -> &MaterializedOutputContract {
        &self.contract
    }

    /// The validated human-readable key used to derive the output contract.
    pub fn asset(&self) -> &str {
        &self.key
    }
    /// Bind one exact no-input invocation. Asset and coordinate identities do
    /// not depend on the producer revision; the output binding does.
    pub fn new(task: &str, revision: &str, asset: &str) -> Result<Self> {
        require(valid_key(task) && valid_digest(revision) && valid_preview_asset_key(asset))?;
        let (namespace, path) = asset.split_once(':').ok_or(Rejection::Invalid)?;
        let key = AssetKey::new(
            namespace,
            &path.split('/').map(str::to_owned).collect::<Vec<_>>(),
            ID_LIMITS,
        )
        .map_err(|_| Rejection::Invalid)?;
        let asset_id =
            content_id("asset_key", &json!(key), ID_LIMITS).map_err(|_| Rejection::Invalid)?;
        let coordinate = AssetCoordinate {
            asset_key_id: asset_id.clone(),
            scope: DeploymentScope {
                name: vec!["local_preview".into()],
                account_scope: "local".into(),
                resource_scope: "preview".into(),
            },
            partition: None,
        }
        .id(ID_LIMITS)
        .map_err(|_| Rejection::Invalid)?;
        let binding = content_id(
            "asset_binding",
            &json!({"preview":RUN,"coordinate":coordinate,"revision":revision,"task":task}),
            ID_LIMITS,
        )
        .map_err(|_| Rejection::Invalid)?;
        let slot = EmptyOutputSlot {
            asset: asset_id,
            coordinate,
            binding,
        };
        let contract =
            MaterializedOutputContract::new(vec![slot.clone()]).map_err(|_| Rejection::Invalid)?;
        Ok(Self {
            invocation: Invocation {
                id: InvocationId {
                    run: RUN.into(),
                    revision: revision.into(),
                    task: task.into(),
                },
                definition: revision.into(),
                inputs: blob_digest(b"rustflow/local-materialization/v1/no-inputs"),
                output_contract: contract.digest(),
                loss_policy: LossPolicy::Hold,
            },
            key: asset.into(),
            slot,
            contract,
        })
    }

    /// Make a proposal from exact local artifact metadata. Native completion
    /// must independently verify durability and commit under the live fence.
    pub fn bundle(&self, reference: ArtifactRef) -> Result<ResultBundle> {
        require(valid_reference(&reference))?;
        ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: None,
                outputs: vec![OutputEvidence {
                    binding: self.slot.binding.clone(),
                    coordinate: self.slot.coordinate.clone(),
                    coverage: Coverage::Materialized(reference),
                }],
                checks: vec![],
            },
        )
        .map_err(|_| Rejection::Invalid.into())
    }
}

#[derive(Debug, Serialize)]
pub struct PreviewMaterializationReport {
    pub version: u8,
    pub task: String,
    pub asset: String,
    pub status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub materialization: Option<PreviewMaterializationEvidence>,
}

#[derive(Debug, Serialize)]
pub struct PreviewMaterializationEvidence {
    pub id: String,
    pub commit: String,
    pub artifact: Value,
}

impl SqliteTaskStore {
    /// Create-only publication of the preview graph, contract and write
    /// declaration. Use ordinary native claim and verified local completion.
    pub fn submit_preview_materialization(&mut self, plan: &PreviewMaterialization) -> Result<()> {
        let id = &plan.invocation.id;
        let expected = PreviewMaterialization::new(&id.task, &id.revision, &plan.key)?;
        require(self.deployment.namespace == NAMESPACE && plan.invocation == expected.invocation)?;
        let contract = expected.contract.canonical_json();
        let writes = expected
            .contract
            .writes(NAMESPACE)
            .map_err(|_| Rejection::Invalid)?;
        let submit = Self::prepare_bound_submission(
            &plan.invocation,
            None,
            &[],
            Some(&writes),
            Some(&contract),
            Some(placement::CompletionPin::PreviewMaterialization),
        )?;
        self.write(|tx, deployment| {
            require_fresh(tx)?;
            let highwater: i64 =
                tx.query_row("SELECT highwater FROM write_generation", [], |r| r.get(0))?;
            if highwater != 0 {
                return Err(Rejection::Conflict.into());
            }
            submit(tx, deployment)
        })
    }

    /// Inspect one exact reserved graph with native receipt and outbox metadata.
    /// Does not verify CAS bytes, mutate lease state, or grant dispatch.
    pub fn inspect_preview_materialization(
        &self,
        asset: &str,
    ) -> Result<PreviewMaterializationReport> {
        require(self.deployment.namespace == NAMESPACE && valid_preview_asset_key(asset))?;
        let tx = self.conn.unchecked_transaction()?;
        let report = inspect(&tx, &self.deployment, asset)?;
        tx.commit()?;
        Ok(report)
    }
}

fn valid_reference(reference: &ArtifactRef) -> bool {
    reference.workspace_id() == NAMESPACE
        && reference.s3_object().is_none()
        && reference.byte_count() <= MAX_ARTIFACT_BYTES
}

/// Recognize the bounded preview shape; this does not validate ownership,
/// output binding, or object durability.
pub fn preview_output(bundle: &ResultBundle) -> Option<&ArtifactRef> {
    let [output] = bundle.materialized_outputs()? else {
        return None;
    };
    match &output.coverage {
        Coverage::Materialized(reference)
            if bundle.workspace() == NAMESPACE && valid_reference(reference) =>
        {
            Some(reference)
        }
        _ => None,
    }
}

pub(super) fn exists(tx: &Connection) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM invocation WHERE run = ?1)",
        [RUN],
        |r| r.get(0),
    )?)
}

fn inspect(
    tx: &Connection,
    deployment: &Deployment,
    asset: &str,
) -> Result<PreviewMaterializationReport> {
    let mut graph = tx.prepare("SELECT run, revision, task FROM invocation LIMIT 2")?;
    let mut rows = graph.query([])?;
    let id = read_id(rows.next()?.ok_or(Rejection::Conflict)?)?;
    if id.run != RUN || rows.next()?.is_some() {
        return Err(Rejection::Conflict.into());
    }
    let plan = PreviewMaterialization::new(&id.task, &id.revision, asset)?;
    let stored = read_invocation(tx, &id)?.ok_or(CommandError::Format)?;
    let writes = plan
        .contract
        .writes(NAMESPACE)
        .map_err(|_| CommandError::Format)?;
    let (active, exact): (bool, bool) = tx.query_row(
        include_str!("preview_materialization.sql"),
        params![
            deployment.namespace,
            deployment.incarnation,
            plan.contract.canonical_json()
        ],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    if stored.invocation != plan.invocation
        || stored.predecessors != "[]"
        || stored.retry.is_some()
        || stored.placement.is_some()
        || !exact
        || !write_scope::matches_declaration(tx, &id, Some(&writes))?
    {
        return Err(CommandError::Format);
    }

    let attempt = tx
        .query_row(
            "SELECT a.state, a.deadline, a.id, a.worker
         FROM attempt a JOIN worker w ON w.incarnation = a.worker
         WHERE (a.run,a.revision,a.task,a.epoch) = (?1,?2,?3,?4)
           AND a.deployment = ?5 AND w.deployment = a.deployment
           AND a.placement_revision IS NULL AND a.dispatch_gate IS NULL",
            params![
                id.run,
                id.revision,
                id.task,
                stored.epoch,
                deployment.incarnation
            ],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                ))
            },
        )
        .optional()?;
    let released: Option<bool> = tx.query_row(
        "SELECT released FROM write_reservation WHERE (run,revision,task,epoch) = (?1,?2,?3,?4) AND generation = 1",
        params![id.run, id.revision, id.task, stored.epoch], |r| r.get(0),
    ).optional()?;
    if attempt.as_ref().is_some_and(|(_, deadline, id, worker)| {
        *deadline <= 0 || !valid_key(id) || !valid_key(worker)
    }) {
        return Err(CommandError::Format);
    }
    let mut materialization = None;
    let status = match (
        stored.epoch,
        stored.state.as_str(),
        attempt.as_ref(),
        released,
    ) {
        (0, "ready", None, None) => "pending",
        (1, "claimed", Some((state, deadline, _, _)), Some(false)) if state == "dispatch" => {
            if active && *deadline > now(tx)? {
                "in_flight"
            } else {
                "held"
            }
        }
        (1, "held" | "cancel_held", Some((state, _, _, _)), Some(false)) if state == "held" => {
            "held"
        }
        (1, "accepted", Some((state, _, attempt_id, worker)), Some(released))
            if state == "accepted" =>
        {
            let (commit, bytes): (String, Option<Vec<u8>>) = tx.query_row(
                "SELECT a.commit_id, a.bundle FROM accepted a JOIN outcome_outbox o USING (commit_id)
                 WHERE (a.run,a.revision,a.task,a.epoch) = (?1,?2,?3,1)
                 AND a.captured = 0 AND a.consumption IS NULL AND a.reconciled = 0
                 AND o.pending IN (0,1)",
                params![id.run, id.revision, id.task], |r| Ok((r.get(0)?, r.get(1)?)),
            ).optional()?.ok_or(CommandError::Format)?;
            if !valid_key(&commit) {
                return Err(CommandError::Format);
            }
            let completion = lookup(tx, NAMESPACE, &commit)?
                .ok_or(CommandError::Format)?
                .completion;
            let fence = completion.fence;
            if fence.invocation != id
                || &fence.deployment != deployment
                || fence.epoch != 1
                || &fence.attempt != attempt_id
                || &fence.worker_incarnation != worker
            {
                return Err(CommandError::Format);
            }
            match (completion.status, bytes, released) {
                (OutcomeStatus::Failed, None, false) => "failed",
                (OutcomeStatus::Succeeded, Some(bytes), true) => {
                    let bundle = bundle::decode_retained_bundle(
                        &bytes,
                        true,
                        &completion.outcome,
                        NAMESPACE,
                    )?;
                    if preview_output(&bundle).is_none() || !plan.contract.matches(&bundle) {
                        return Err(CommandError::Format);
                    }
                    let mut records = NativeMaterialization::from_accepted_bundle(&commit, &bundle);
                    let record = records.pop().ok_or(CommandError::Format)?;
                    materialization = Some(PreviewMaterializationEvidence {
                        id: record.id,
                        commit: record.commit,
                        artifact: record.artifact.to_value(),
                    });
                    "succeeded"
                }
                _ => return Err(CommandError::Format),
            }
        }
        _ => return Err(CommandError::Format),
    };
    Ok(PreviewMaterializationReport {
        version: 1,
        task: id.task,
        asset: asset.into(),
        status,
        materialization,
    })
}

#[cfg(test)]
mod tests;
