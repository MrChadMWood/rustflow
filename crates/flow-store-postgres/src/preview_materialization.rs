//! One installed Linux materialization over native claim and acceptance.
//! The database is create-only; no worker can resume it. A failed or lost
//! attempt retains its reservation. SQL and CAS are not one transaction:
//! durable bytes left by a failed acceptance are not materializations.
use super::*;
use flow_model::result_bundle::ResultBundle;
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{
        local_preview::{NAMESPACE, failed_outcome, valid_preview_asset_key},
        preview_materialization::{
            PreviewMaterialization, PreviewMaterializationEvidence, PreviewMaterializationReport,
            preview_output,
        },
    },
};
use std::time::Instant;

pub(super) use flow_store::native_task::preview_materialization::RUN;

impl PostgresTasks {
    /// Atomically initialize the schema and a single materialization graph in
    /// a fresh, precreated dedicated PostgreSQL 16+ database. No CAS I/O.
    pub fn initialize_preview_materialization(
        mut client: Client,
        plan: &PreviewMaterialization,
    ) -> Result<Self, Error> {
        let id = &plan.invocation.id;
        let expected = PreviewMaterialization::new(&id.task, &id.revision, plan.asset())
            .map_err(|_| Rejection::Invalid)?;
        validate(plan.invocation == expected.invocation)?;
        let contract = expected.contract();
        let writes = contract.writes(NAMESPACE).map_err(|_| Rejection::Invalid)?;
        let mut tx = transaction(&mut client)?;
        local_preview::require_preview_server(&mut tx)?;
        if tx
            .query_one(
                "SELECT to_regnamespace('flow_native_v1') IS NOT NULL
                OR EXISTS (SELECT 1 FROM pg_catalog.pg_class c
                    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
                      AND n.nspname !~ '^pg_(temp|toast_temp)_[0-9]+$')",
                &[],
            )?
            .try_get::<_, bool>(0)?
        {
            return Err(Error::UnsupportedFormat);
        }
        let deployment = Deployment {
            namespace: NAMESPACE.into(),
            incarnation: tx
                .query_one("SELECT pg_catalog.gen_random_uuid()::text", &[])?
                .try_get(0)?,
        };
        Self::initialize_schema(&mut tx, &deployment)?;
        tx.batch_execute(include_str!("preview_materialization.sql"))?;
        if !placement::submit_bound_in(
            &mut tx,
            &expected.invocation,
            None,
            &[],
            Some(&writes),
            Some(&contract.canonical_json()),
            None,
        )? {
            return Err(Error::Invariant);
        }
        tx.execute(
            "INSERT INTO flow_native_v1.preview_materialization_v1 (incarnation, asset) VALUES ($1, $2)",
            &[&deployment.incarnation, &plan.asset()],
        )?;
        tx.commit()?;
        Ok(Self {
            client: RefCell::new(client),
            deployment,
        })
    }

    /// Take the fresh, one-shot claim. Ordinary discovery and claim do not
    /// expose this graph, and an expired attempt does not become dispatchable.
    pub fn claim_preview_materialization(
        &mut self,
        id: &InvocationId,
        worker_incarnation: &str,
        lease_ms: u32,
    ) -> Result<Option<Admission>, Error> {
        self.claim_inner(
            id,
            worker_incarnation,
            lease_ms,
            protected::ClaimRoute::PreviewMaterialization,
        )
    }

    /// Accept the exact local output under the live native fence. Verify the
    /// trusted immutable CAS outside SQL; replay only reads retained evidence.
    pub fn complete_local_materializations(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        cas: &LocalArtifacts,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<Receipt, Error> {
        validate(
            self.deployment.namespace == NAMESPACE
                && completion.fence.invocation.run == RUN
                && valid_fence(&completion.fence)
                && valid_key(&completion.commit)
                && bundle.status() == completion.status
                && bundle.outcome_digest() == completion.outcome,
        )?;
        let reference = preview_output(bundle).ok_or(Rejection::Invalid)?;
        if self.lookup(&completion.commit)?.is_some() {
            return self.replay_local_bundle(completion, bundle);
        }
        cas.verify_durable(reference, byte_limit, deadline)
            .map_err(Error::Artifact)?;
        self.complete_verified_local_materialization(completion, bundle)
    }

    /// Passively inspect one exact asset using one read-only database snapshot.
    /// A past deadline is displayed as held without updating the attempt.
    pub fn inspect_preview_materialization(
        client: &mut Client,
        asset: &str,
    ) -> Result<PreviewMaterializationReport, Error> {
        validate(valid_preview_asset_key(asset))?;
        let mut tx = read_transaction(client)?;
        local_preview::require_preview_server(&mut tx)?;
        if !has_marker(&mut tx)? {
            return Err(Error::UnsupportedFormat);
        }
        check_format(&mut tx)?;
        let row = tx
            .query_opt(
                "SELECT d.incarnation, d.active FROM flow_native_v1.deployment d
             JOIN flow_native_v1.preview_materialization_v1 m USING (singleton, incarnation)
             WHERE d.singleton AND d.namespace = $1 AND m.asset = $2",
                &[&NAMESPACE, &asset],
            )?
            .ok_or(Rejection::Conflict)?;
        let deployment = Deployment {
            namespace: NAMESPACE.into(),
            incarnation: row.try_get(0)?,
        };
        let active = row.try_get(1)?;
        let graph = tx.query(
            "SELECT run, revision, task FROM flow_native_v1.invocation LIMIT 2",
            &[],
        )?;
        let [row] = graph.as_slice() else {
            return Err(Error::Invariant);
        };
        let id = invocation_id(row);
        let invocation = read_invocation(&mut tx, &id, false)?.ok_or(Error::Invariant)?;
        let head = placement::read_head_state(&mut tx)?;
        let plan = verify_route(&mut tx, &deployment, &invocation, &head)?;
        let report = inspect(&mut tx, &deployment, &invocation, &plan, active)?;
        tx.commit()?;
        Ok(report)
    }
}

pub(super) fn has_marker(tx: &mut Transaction<'_>) -> Result<bool, Error> {
    Ok(tx
        .query_one(
            "SELECT to_regclass('flow_native_v1.preview_materialization_v1') IS NOT NULL",
            &[],
        )?
        .try_get(0)?)
}

/// Detect the reserved route even in a partial dump missing the marker.
pub(super) fn has_route(tx: &mut Transaction<'_>) -> Result<bool, Error> {
    Ok(has_marker(tx)?
        || tx
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM flow_native_v1.invocation WHERE run = $1)",
                &[&RUN],
            )?
            .try_get(0)?)
}

pub(super) fn verify_route(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    invocation: &LockedInvocation,
    head: &placement::Head,
) -> Result<PreviewMaterialization, Error> {
    let id = &invocation.invocation.id;
    if deployment.namespace != NAMESPACE
        || id.run != RUN
        || !valid_deployment(deployment)
        || head.revision.is_some()
        || head.installed_preview
        || !has_marker(tx)?
        || local_preview::has_marker(tx)?
    {
        return Err(Rejection::Conflict.into());
    }
    let row = tx
        .query_opt(
            "SELECT m.asset, i.required_outputs, i.scope_count = 1 AND i.capture_contract IS NULL
                  AND i.consumption_contract IS NULL AND i.protected_consumption IS NULL
         FROM flow_native_v1.invocation i CROSS JOIN flow_native_v1.preview_materialization_v1 m
         WHERE (i.run, i.revision, i.task) = ($1, $2, $3) AND m.singleton AND m.incarnation = $4",
            &[&id.run, &id.revision, &id.task, &deployment.incarnation],
        )?
        .ok_or(Error::Invariant)?;
    let plan = PreviewMaterialization::new(&id.task, &id.revision, row.try_get(0)?)
        .map_err(|_| Error::Invariant)?;
    let writes = plan
        .contract()
        .writes(NAMESPACE)
        .map_err(|_| Error::Invariant)?;
    if invocation.invocation != plan.invocation
        || invocation.placement.is_some()
        || !invocation.predecessors.is_empty()
        || invocation.retry.is_some()
        || invocation.protected
        || invocation.gated_dispatch
        || invocation.once_only
        || !row.try_get::<_, bool>(2)?
        || row.try_get::<_, Option<&str>>(1)? != Some(plan.contract().canonical_json().as_str())
        || !write_scope::matches_declaration(tx, id, Some(&writes))?
    {
        return Err(Error::Invariant);
    }
    Ok(plan)
}

fn inspect(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    invocation: &LockedInvocation,
    plan: &PreviewMaterialization,
    active: bool,
) -> Result<PreviewMaterializationReport, Error> {
    let id = &invocation.invocation.id;
    let row = tx.query_one(
        "SELECT t.id, t.worker, t.state, t.deadline_ms, r.released, a.commit_id,
          (SELECT count(*) FROM flow_native_v1.attempt) = i.epoch
          AND (SELECT count(*) FROM flow_native_v1.write_reservation) = i.epoch
          AND (SELECT count(*) FROM flow_native_v1.acceptance) = (i.state = 'complete')::int
          AND (SELECT count(*) FROM flow_native_v1.outcome_outbox) = (i.state = 'complete')::int
          AND (SELECT count(*) FROM flow_native_v1.deployment_incarnation) = 1 AS exact
         FROM flow_native_v1.invocation i
         LEFT JOIN (flow_native_v1.attempt t JOIN flow_native_v1.worker w ON w.incarnation = t.worker)
            ON (i.run, i.revision, i.task, i.epoch) = (t.run, t.revision, t.task, t.epoch)
             AND w.deployment = $4 AND t.placement_revision IS NULL AND t.dispatch_gate IS NULL
         LEFT JOIN flow_native_v1.write_reservation r
            ON (t.run, t.revision, t.task, t.epoch) = (r.run, r.revision, r.task, r.epoch)
         LEFT JOIN (flow_native_v1.acceptance a JOIN flow_native_v1.outcome_outbox o USING (commit_id))
            ON a.attempt = t.id AND NOT a.captured AND NOT a.reconciled AND a.consumption IS NULL
         WHERE (i.run, i.revision, i.task) = ($1, $2, $3)",
        &[&id.run, &id.revision, &id.task, &deployment.incarnation],
    )?;
    if !row.try_get::<_, bool>(6)? {
        return Err(Error::Invariant);
    }
    let attempt: Option<&str> = row.try_get(0)?;
    let worker: Option<&str> = row.try_get(1)?;
    let state: Option<&str> = row.try_get(2)?;
    let deadline: Option<i64> = row.try_get(3)?;
    let released: Option<bool> = row.try_get(4)?;
    let commit: Option<&str> = row.try_get(5)?;
    if attempt.is_some_and(|id| !valid_key(id))
        || worker.is_some_and(|id| !valid_key(id))
        || deadline.is_some_and(|deadline| deadline <= 0)
    {
        return Err(Error::Invariant);
    }
    let mut materialization = None;
    let status = match (
        invocation.epoch,
        invocation.state.as_str(),
        state,
        released,
        commit,
    ) {
        (0, "ready", None, None, None) => "pending",
        (1, "active", Some("active"), Some(false), None) => {
            if active && deadline.ok_or(Error::Invariant)? > clock_ms(tx)? {
                "in_flight"
            } else {
                "held"
            }
        }
        (1, "held" | "cancel_held", Some("held"), Some(false), None) => "held",
        (1, "complete", Some("complete"), Some(released), Some(commit)) if valid_key(commit) => {
            let accepted = tx.query_one(LOOKUP, &[&commit])?;
            let bytes: Option<&[u8]> = accepted.try_get(11)?;
            let completed = receipt(accepted.clone(), NAMESPACE).completion;
            let fence = &completed.fence;
            if fence.deployment != *deployment
                || fence.invocation != *id
                || fence.epoch != 1
                || Some(fence.attempt.as_str()) != attempt
                || Some(fence.worker_incarnation.as_str()) != worker
            {
                return Err(Error::Invariant);
            }
            match (completed.status, bytes, released) {
                (OutcomeStatus::Failed, None, false) if completed.outcome == failed_outcome() => {
                    "failed"
                }
                (OutcomeStatus::Succeeded, Some(bytes), true) => {
                    let bundle = bundle::decode_bytes(bytes, &completed.outcome, NAMESPACE)?;
                    if preview_output(&bundle).is_none() || !plan.contract().matches(&bundle) {
                        return Err(Error::Invariant);
                    }
                    let mut records = NativeMaterialization::from_accepted_bundle(commit, &bundle);
                    let record = records.pop().ok_or(Error::Invariant)?;
                    materialization = Some(PreviewMaterializationEvidence {
                        id: record.id,
                        commit: record.commit,
                        artifact: record.artifact.to_value(),
                    });
                    "succeeded"
                }
                _ => return Err(Error::Invariant),
            }
        }
        _ => return Err(Error::Invariant),
    };
    Ok(PreviewMaterializationReport {
        version: 1,
        task: id.task.clone(),
        asset: plan.asset().into(),
        status,
        materialization,
    })
}
