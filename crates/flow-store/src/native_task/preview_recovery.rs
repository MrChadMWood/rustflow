//! Recovery for unconfigured workflows and settled scheduled capture, with
//! passive-only copy and validation for bounded ordered sensor, checked
//! materialization, owner-attested capture, configured built-in objects and
//! stock named pairs, their settled selected-consumer links, and settled
//! manual orders histories.
//!
//! Recovery requires the current SQLite schema. Linked targets must retain
//! both the deployment's link digest and the matching link row so that recovery
//! cannot silently skip inherited references.

use super::{
    backfill_campaign::history as campaign_history,
    local_preview::{NAMESPACE, TaskState, preview_artifact, preview_value_artifact},
    materialization::local_text_check::{PREVIEW_CHECK_RUN, capture},
    preview_rerun_target::{read_link, read_validated_link},
    restore, *,
};
use crate::native_artifacts::LocalArtifacts;
use flow_model::{
    artifact_ref::ArtifactRef, native_task::STOCK_ORDERS_STREAM,
    result_bundle::stock_capture_landing_slot,
};
use std::{io, path::PathBuf, time::Instant};

mod checkpoint_history;
mod placed_objects;

impl SqliteTaskStore {
    /// Resolve one stock manual or scheduled landing for byte repair.
    /// The proof closes its read snapshot before the caller opens any bytes.
    pub fn read_orders_landing_for_repair(
        &self,
        source: &str,
        revision: i64,
        commit: &str,
        materialization: &str,
    ) -> Result<ArtifactRef> {
        require(
            self.conn.is_readonly(rusqlite::MAIN_DB)?
                && self.deployment.namespace != NAMESPACE
                && source == STOCK_ORDERS_STREAM
                && revision > 0
                && valid_key(commit)
                && flow_model::asset::content_ref(materialization, "materialization").is_ok(),
        )?;
        let tx = self.conn.unchecked_transaction()?;
        let artifact = if super::manual_orders_capture::present(&tx)? {
            super::manual_orders_capture::read_landing_for_repair(
                &tx,
                &self.deployment,
                revision,
                commit,
                materialization,
            )?
        } else {
            read_scheduled_landing_for_repair(
                &tx,
                &self.deployment,
                revision,
                commit,
                materialization,
            )?
        };
        tx.commit()?;
        Ok(artifact)
    }

    /// Read the current attached authority and active flag for a supported
    /// preview. This validates metadata, not the availability of artifact bytes.
    pub fn local_preview_recovery_status(&self) -> Result<(Deployment, bool)> {
        let tx = self.conn.unchecked_transaction()?;
        let active = check_authority(&tx, &self.deployment, &self.deployment.incarnation)?;
        validate_preview(&tx, &self.deployment)?;
        tx.commit()?;
        Ok((self.deployment.clone(), active))
    }

    /// Fence the expected active preview file. Does not stop workers or undo
    /// external effects, and does not require access to the artifact store.
    pub fn deactivate_local_preview(&mut self, expected: &str) -> Result<Deployment> {
        self.write(|tx, deployment| {
            check_authority(tx, deployment, expected)?;
            validate_preview(tx, deployment)?;
            if capture::present(tx, &deployment.namespace)? {
                tx.execute(
                    "UPDATE attempt SET state = 'held' WHERE run = ?1 AND state = 'dispatch'",
                    [PREVIEW_CHECK_RUN],
                )?;
                tx.execute(
                    "UPDATE invocation SET state = 'held' WHERE run = ?1 AND state = 'claimed'",
                    [PREVIEW_CHECK_RUN],
                )?;
            }
            tx.execute("UPDATE deployment SET active = 0 WHERE singleton = 1", [])?;
            Ok(deployment.clone())
        })
    }

    /// Publish a verified inactive metadata copy without overwriting an existing
    /// target. The target's parent and the local CAS must be trusted. The CAS is
    /// not copied; referenced objects must remain immutable and retained.
    /// Attested history requires the landing and both holds provisioned beside
    /// the target database and uses only those target objects for validation.
    pub fn copy_local_preview(
        source: &Path,
        target: &Path,
        expected: &str,
        cas: Option<&LocalArtifacts>,
    ) -> Result<Deployment> {
        let source = Self::open_read_only(source)?;
        let snapshot = source.conn.unchecked_transaction()?;
        require_inactive(&snapshot, &source.deployment, expected)?;
        restore::copy_snapshot(snapshot, target, |copy| {
            validate_inactive(copy, &source.deployment, expected, cas, Some(target), true)?;
            // A leftover journal is not part of this copy. Do not publish a
            // fresh main file beside a pre-existing SQLite sidecar.
            for suffix in ["-wal", "-shm", "-journal"] {
                let mut name = target.as_os_str().to_owned();
                name.push(suffix);
                match std::fs::symlink_metadata(name) {
                    Ok(_) => return Err(Rejection::Conflict.into()),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
                    Err(error) => return Err(CommandError::Io(error)),
                }
            }
            if ordinary_deferral::present(copy)? {
                return checkpoint_history::stage(copy, &source.deployment);
            }
            if campaign_history::present(copy)? {
                let tx = copy.unchecked_transaction()?;
                let deployment = restore::stage_inactive_incarnation(&tx, &source.deployment)?;
                tx.commit()?;
                return Ok(deployment);
            }
            Ok(source.deployment.clone())
        })
    }

    /// Verify an expected inactive preview and all required artifact bytes
    /// without changing authority. This is not an activation grant.
    pub fn validate_local_preview_restore(
        &mut self,
        expected: &str,
        cas: Option<&LocalArtifacts>,
    ) -> Result<Deployment> {
        let path = self.conn.path().map(PathBuf::from);
        let tx = self.conn.transaction()?;
        validate_inactive(&tx, &self.deployment, expected, cas, path.as_deref(), false)?;
        tx.commit()?;
        Ok(self.deployment.clone())
    }

    /// Activate under a new incarnation after revalidating the expected
    /// inactive preview and required bytes with exclusive writer authority.
    /// The caller must keep the trusted CAS immutable and exclude it from
    /// collection. Existing handles remain fenced; reopen after success.
    pub fn activate_local_preview_restore(
        &mut self,
        expected: &str,
        cas: Option<&LocalArtifacts>,
    ) -> Result<Deployment> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Exclusive)?;
        // A settled or waiting checkpoint cut activates after its full proof
        // below; one with an absolute cutoff stays passive.
        if ordinary_deferral::present(&tx)? && !checkpoint_history::activatable(&tx)? {
            return Err(Rejection::Conflict.into());
        }
        super::capture_event_time::refuse_restore(&tx)?;
        super::manual_orders_capture::refuse(&tx)?;
        // Managed-object, configured and stock named cuts activate only after
        // their full proof below. Linked named targets stay passive.
        if campaign_history::present(&tx)?
            || super::ordered_consumption::present(&tx)?
            || super::preview_materialization::exists(&tx)?
            || capture::present(&tx, &self.deployment.namespace)?
            || (predecessors::object_graph(&tx)? && read_link(&tx)?.is_some())
        {
            return Err(Rejection::Conflict.into());
        }
        validate_inactive(&tx, &self.deployment, expected, cas, None, false)?;
        let deployment = restore::activate(&tx, &self.deployment.namespace)?;
        tx.commit()?;
        Ok(deployment)
    }
}

fn check_authority(conn: &Connection, attached: &Deployment, expected: &str) -> Result<bool> {
    if !flow_model::identity::is_event_id("workspace", &attached.namespace)
        || attached.incarnation != expected
    {
        return Err(Rejection::Conflict.into());
    }
    let active: Option<bool> = conn.query_row(
        "SELECT active FROM deployment WHERE singleton = 1 AND namespace = ?1 AND incarnation = ?2",
        params![attached.namespace, expected],
        |row| row.get(0),
    ).optional()?;
    active.ok_or_else(|| Rejection::Conflict.into())
}

fn require_inactive(conn: &Connection, attached: &Deployment, expected: &str) -> Result<()> {
    if check_authority(conn, attached, expected)? {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

fn validate_inactive(
    conn: &Connection,
    attached: &Deployment,
    expected: &str,
    cas: Option<&LocalArtifacts>,
    path: Option<&Path>,
    durable: bool,
) -> Result<()> {
    require_inactive(conn, attached, expected)?;
    let references = match validate_preview(conn, attached)? {
        PreviewEvidence::Artifacts(references) => references,
        PreviewEvidence::AttestedCapture(proof) => {
            return proof.verify(path.ok_or(Rejection::Invalid)?, cas, durable);
        }
    };
    if !references.is_empty() {
        let cas = cas.ok_or(CommandError::Artifact(flow_model::Error(
            "ARTIFACT_UNAVAILABLE",
        )))?;
        let deadline = Instant::now() + Duration::from_secs(30);
        for reference in references {
            // Each supported projection bounds the reference before this read.
            cas.copy_verified(&reference, io::sink(), reference.byte_count(), deadline)
                .map_err(CommandError::Artifact)?;
        }
    }
    Ok(())
}

enum PreviewEvidence {
    Artifacts(Vec<ArtifactRef>),
    AttestedCapture(Box<super::capture_event_time::RestorableCapture>),
}

fn validate_preview_schema(conn: &Connection) -> Result<()> {
    if super::keyed_children::present(conn)? {
        return Err(Rejection::Conflict.into());
    }
    let app: i32 = conn.pragma_query_value(None, "application_id", |row| row.get(0))?;
    let version: i32 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if (app, version) != (APPLICATION_ID, FORMAT_VERSION) {
        return Err(CommandError::Format);
    }
    restore::validate_schema(conn)
}

pub(super) fn validate_inactive_named_link_metadata(
    conn: &Connection,
    deployment: &Deployment,
    expected: &str,
) -> Result<()> {
    require_inactive(conn, deployment, expected)?;
    validate_preview_schema(conn)?;
    validate_linked_named_graph(conn, deployment)?;
    Ok(())
}

pub(super) fn validate_inactive_attested_capture_metadata(
    conn: &Connection,
    deployment: &Deployment,
) -> Result<()> {
    require_inactive(conn, deployment, &deployment.incarnation)?;
    validate_preview_schema(conn)?;
    super::capture_event_time::read_recovery_history(conn, deployment)?;
    Ok(())
}

fn validate_preview(conn: &Connection, deployment: &Deployment) -> Result<PreviewEvidence> {
    validate_preview_schema(conn)?;
    // A configured object-input checkpoint grants no passive-copy authority,
    // including before the first segment has written its checkpoint.
    if ordinary_deferral::placed_root(conn)?.is_some() && predecessors::object_graph(conn)? {
        return Err(CommandError::Format);
    }
    if campaign_history::present(conn)? {
        let references = campaign_history::validate_history(conn, deployment)?;
        restore::validate_campaign_preview_history(conn)?;
        return Ok(PreviewEvidence::Artifacts(references));
    }
    if super::manual_orders_capture::present(conn)? {
        return super::manual_orders_capture::read(conn, deployment)
            .map(PreviewEvidence::Artifacts);
    }
    if super::named_returns::local_graph(conn)? {
        return read_stock_named_graph(conn, deployment)
            .map(|(_, references)| PreviewEvidence::Artifacts(references));
    }
    if super::capture_event_time::present(conn)? {
        let proof = super::capture_event_time::read_recovery_history(conn, deployment)?;
        return Ok(PreviewEvidence::AttestedCapture(Box::new(proof)));
    }
    validate_existing_preview(conn, deployment).map(PreviewEvidence::Artifacts)
}

fn validate_existing_preview(
    conn: &Connection,
    deployment: &Deployment,
) -> Result<Vec<ArtifactRef>> {
    if ordinary_deferral::present(conn)? {
        checkpoint_history::read(conn, deployment)?;
        return Ok(Vec::new());
    }
    if let Some((installed, head)) = super::preview_placement::mode(conn)? {
        return placed_objects::validate(conn, deployment, Some((&installed, head)));
    }
    if predecessors::object_graph(conn)? {
        if read_link(conn)?.is_none() {
            return placed_objects::validate(conn, deployment, None);
        }
        return validate_linked_named_graph(conn, deployment);
    }
    if deployment.namespace != NAMESPACE {
        return validate_capture_preview(conn, deployment, false);
    }
    let check = super::preview_materialization::read_bound_preview_check(conn, deployment)?;
    let tasks = if check.is_some() {
        Vec::new()
    } else {
        let (_, tasks) = read_unconfigured_graph(conn)?;
        if tasks.is_empty() {
            return Err(Rejection::Conflict.into());
        }
        tasks
    };
    restore::validate_history(conn)?;
    let mut history_keys = conn.prepare(
        "SELECT incarnation FROM deployment_history
         UNION ALL SELECT incarnation FROM worker
         UNION ALL SELECT logical_id FROM worker
         UNION ALL SELECT id FROM attempt",
    )?;
    let mut rows = history_keys.query([])?;
    while let Some(row) = rows.next()? {
        if !valid_key(row.get_ref(0)?.as_str().map_err(|_| CommandError::Format)?) {
            return Err(CommandError::Format);
        }
    }
    if let Some(binding) = check {
        let mut references = vec![binding.subject.artifact];
        if let super::PreviewTextCheckState::Accepted { report, .. } = binding.state {
            references.push(report);
        }
        return Ok(references);
    }
    let mut references = Vec::new();
    for task in &tasks {
        if let TaskState::Succeeded { bundle, .. } = &task.state
            && let Some(reference) = preview_artifact(bundle)
        {
            references.push(reference.clone());
        }
    }
    if let Some(link) = read_validated_link(conn)? {
        // All retained predecessors are evidence, even when only a control
        // edge needs their success. Recomputed receipts are history only.
        for task in link.tasks {
            for retained in task.retained.into_values() {
                if let Some(reference) = preview_value_artifact(&retained.value)
                    && !references.contains(&reference)
                {
                    references.push(reference);
                }
            }
        }
    }
    Ok(references)
}

fn validate_linked_named_graph(
    conn: &Connection,
    deployment: &Deployment,
) -> Result<Vec<ArtifactRef>> {
    // A decoder projection alone does not establish a supported passive cut.
    // Read the complete linked named proof and check the ordinary target's
    // single original, settled admission before collecting its selected DATA.
    let link = read_validated_link(conn)?
        .filter(|link| link.named_input.is_some())
        .ok_or(Rejection::Conflict)?;
    let plan = ordinary_object::read(conn)?.ok_or(CommandError::Format)?;
    let (_, snapshot) = read_unconfigured_graph(conn)?;
    let [target] = snapshot.as_slice() else {
        return Err(CommandError::Format);
    };
    require(
        matches!(&target.state, TaskState::Succeeded { bundle, .. } if bundle.is_inline_ordinary())
            || matches!(
                target.state,
                TaskState::Failed { .. } | TaskState::ObjectFailed { .. }
            ),
    )?;
    require(conn.query_row(
        "SELECT (SELECT count(*) FROM deployment_history) = 1
            AND EXISTS (SELECT 1 FROM deployment_history WHERE sequence = 1 AND incarnation = ?1)
            AND NOT EXISTS (SELECT 1 FROM worker WHERE deployment <> ?1)
            AND NOT EXISTS (SELECT 1 FROM preview_environment)
            AND NOT EXISTS (SELECT 1 FROM worker_checkpoint)
            AND EXISTS (SELECT 1 FROM accepted a JOIN attempt t USING (run, revision, task, epoch)
                WHERE a.commit_id = 'local:' || t.id AND t.epoch = 1 AND t.deadline > 0
                  AND t.deployment = ?1 AND t.state = 'accepted')",
        [&deployment.incarnation],
        |row| row.get::<_, bool>(0),
    )?)?;
    restore::validate_passive_object_history(conn, &plan)?;
    let (producer, retained) = link.tasks[0]
        .retained
        .first_key_value()
        .ok_or(CommandError::Format)?;
    // The complete bundle authenticates the slot; only the selected
    // reference (already checked by the manifest) is required on disk.
    Ok(vec![
        link.retained_object(producer, retained)
            .ok_or(CommandError::Format)?,
    ])
}

fn read_stock_named_graph(
    conn: &Connection,
    deployment: &Deployment,
) -> Result<(Vec<super::local_preview::TaskSnapshot>, Vec<ArtifactRef>)> {
    require(deployment.namespace == NAMESPACE)?;
    let placement = preview_placement::mode(conn)?;
    if placement.is_none() {
        require(preview_retry::unconfigured_route(conn)?)?;
    }
    let (revision, tasks) = SqliteTaskStore::read_local_preview(conn)?;
    // StockNamedSucceeded requires the sealed plan, a complete pinned bundle,
    // and verification of each retained consumer link when a receipt exists.
    let producer = tasks
        .iter()
        .find(|row| row.predecessors.is_empty())
        .ok_or(Rejection::Conflict)?;
    let TaskState::StockNamedSucceeded {
        bundle, contract, ..
    } = &producer.state
    else {
        return Err(Rejection::Conflict.into());
    };
    require(flow_model::result_bundle::NamedReturnContract::is_builtin_pair(contract.slots()))?;
    let mut cancelled = 0;
    for consumer in tasks.iter().filter(|row| row.name != producer.name) {
        match &consumer.state {
            TaskState::Succeeded { bundle, .. } if bundle.is_inline_ordinary() => {}
            // Never dispatched. It can run only after deliberate activation.
            TaskState::Queued => {}
            TaskState::Cancelled if placement.is_some() => cancelled += 1,
            _ => return Err(Rejection::Conflict.into()),
        }
    }
    require(cancelled == 0 || (cancelled == 1 && tasks.len() == 3))?;
    if let Some((installed, head)) = &placement {
        require(revision.as_deref() == Some(installed.graph_revision.as_str()))?;
        let names = tasks.iter().map(|task| task.name.clone()).collect();
        placed_objects::validate_admissions(conn, &names, &installed.graph_revision, *head)?;
    }
    check_settled_stock_named_metadata(conn, deployment, placement.is_some(), true)?;
    let references = bundle.artifacts().cloned().collect();
    Ok((tasks, references))
}

pub(super) fn read_inactive_placed_named_history(
    conn: &Connection,
    deployment: &Deployment,
) -> Result<Vec<super::local_preview::TaskSnapshot>> {
    require_inactive(conn, deployment, &deployment.incarnation)?;
    validate_preview_schema(conn)?;
    require(preview_placement::mode(conn)?.is_some())?;
    Ok(read_stock_named_graph(conn, deployment)?.0)
}

/// Checks shared by stock named passive copy and selected source planning
/// after each has verified its own allowed terminal outcomes and slot pins.
pub(super) fn validate_settled_stock_named_metadata(
    conn: &Connection,
    deployment: &Deployment,
) -> Result<()> {
    check_settled_stock_named_metadata(conn, deployment, false, false)
}

fn check_settled_stock_named_metadata(
    conn: &Connection,
    deployment: &Deployment,
    placed: bool,
    restorable: bool,
) -> Result<()> {
    // Only a placed cancellation, or (for a recovery cut) a queued task that
    // was never dispatched, may be at epoch zero. A recovery cut may span
    // earlier restore activations; selected source planning keeps its single
    // original authority. The native history scan below ties every attempt
    // and acceptance to its invocation epoch and recorded incarnation.
    require(conn.query_row(
        "SELECT CASE WHEN ?3 THEN EXISTS (SELECT 1 FROM deployment_history WHERE incarnation = ?1)
                ELSE (SELECT count(*) FROM deployment_history) = 1
                    AND EXISTS (SELECT 1 FROM deployment_history WHERE sequence = 1 AND incarnation = ?1)
                    AND NOT EXISTS (SELECT 1 FROM worker WHERE deployment <> ?1)
                    AND NOT EXISTS (SELECT 1 FROM attempt WHERE deployment <> ?1) END
            AND NOT EXISTS (SELECT 1 FROM preview_environment)
            AND NOT EXISTS (SELECT 1 FROM worker_checkpoint)
            AND NOT EXISTS (SELECT 1 FROM invocation
                WHERE NOT (epoch = 1 OR (?2 AND state = 'cancelled' AND epoch = 0)
                    OR (?3 AND state = 'ready' AND epoch = 0)))
            AND NOT EXISTS (SELECT 1 FROM attempt WHERE epoch <> 1
                OR NOT EXISTS (SELECT 1 FROM deployment_history h WHERE h.incarnation = attempt.deployment)
                OR state <> 'accepted' OR deadline <= 0 OR named_input IS NOT NULL)
            AND NOT EXISTS (SELECT 1 FROM accepted a JOIN attempt t USING (run, revision, task, epoch)
                WHERE a.commit_id <> 'local:' || t.id
                    OR (a.named_input IS NOT NULL) = a.named_bundle)",
        params![&deployment.incarnation, placed, restorable],
        |row| row.get::<_, bool>(0),
    )?)?;
    check_ordinary_graph(conn, placed, false, true)?;
    restore::validate_stock_named_history(conn)
}

fn validate_capture_preview(
    conn: &Connection,
    deployment: &Deployment,
    binding_second_scope: bool,
) -> Result<Vec<ArtifactRef>> {
    // Each registration has exactly one accepted capture or one explicit
    // stock cancellation. The history validator proves the latter's shape.
    let ordered = super::ordered_consumption::present(conn)?;
    let checks = capture::read_bound_checks(conn, deployment)?;
    let check_id = checks.first().map(|binding| &binding.evaluation.id);
    if let Some(correction) = checks.get(1) {
        require(matches!(
            correction.state,
            super::PreviewTextCheckState::Accepted { .. }
        ))?;
    }
    let held = if ordered {
        super::ordered_consumption::validate_passive_history(
            conn,
            deployment,
            &checks,
            binding_second_scope,
        )?
    } else {
        None
    };
    let approved_routes: bool = conn.query_row(
        "SELECT (SELECT count(*) FROM source_capture) = (
                SELECT count(*) FROM daily_schedule_registration s
                JOIN catalog_task_cut c ON s.target_digest = c.digest
                WHERE NOT (
                    s.latest_request IS NULL
                    AND (c.definition = ?1 OR (c.definition = ?5 AND c.output_contract = ?2))
                    AND EXISTS (SELECT 1 FROM trigger_request_intent i
                                WHERE i.trigger_key = s.trigger_key AND i.skip_evaluation_id IS NOT NULL)
                ))
            AND EXISTS (SELECT 1 FROM daily_schedule_registration)
            AND NOT EXISTS (SELECT 1 FROM catalog_task_cut c
                JOIN daily_schedule_registration s ON s.target_digest = c.digest
                WHERE c.definition = ?9)
            AND NOT EXISTS (SELECT 1 FROM worker_checkpoint)
            AND NOT EXISTS (SELECT 1 FROM invocation i
                LEFT JOIN accepted a USING (run, revision, task)
                WHERE (?4 IS NULL OR i.run <> ?4)
                  AND (?6 IS NULL OR (i.run, i.revision, i.task) <> (?6, ?7, ?8))
                  AND (a.commit_id IS NULL OR NOT (a.captured = 1 AND a.reconciled = 0
                       AND (i.definition = ?1 OR i.output_contract = ?2)
                       OR (?3 AND a.consumption IS NOT NULL))))",
        params![
            checkpoint::scheduled_batch_definition(),
            checkpoint::scheduled_empty_output_pin(),
            ordered,
            check_id.map(|id| &id.run),
            flow_model::identity::blob_digest(flow_model::native_task::STOCK_ORDERS_EMPTY_READER),
            held.as_ref().map(|id| &id.run),
            held.as_ref().map(|id| &id.revision),
            held.as_ref().map(|id| &id.task),
            trigger::catalog::scheduled_sealed_json::definition(),
        ],
        |row| row.get(0),
    )?;
    require(approved_routes)?;
    if ordered {
        restore::validate_ordered_preview_history(conn, deployment, check_id, held.as_ref())?;
    } else if let Some(id) = check_id {
        restore::validate_checked_capture_preview_history(conn, id)?;
    } else {
        restore::validate_history(conn)?;
    }

    let mut references = Vec::new();
    let mut captures = conn.prepare(
        "SELECT run, revision, task, commit_id, bundled FROM accepted WHERE captured = 1",
    )?;
    let mut rows = captures.query([])?;
    while let Some(row) = rows.next()? {
        require(trigger::has_capture_admission(
            conn,
            &InvocationId {
                run: row.get(0)?,
                revision: row.get(1)?,
                task: row.get(2)?,
            },
        )?)?;
        if row.get::<_, bool>(4)? {
            let commit: String = row.get(3)?;
            let bundle = SqliteTaskStore::read_bundle_at(conn, &deployment.namespace, &commit)?
                .ok_or(CommandError::Format)?;
            references.extend(bundle.artifacts().cloned());
        }
    }
    for check in checks {
        if let super::PreviewTextCheckState::Accepted { report, .. } = check.state {
            references.push(report);
        }
    }
    Ok(references)
}

fn read_scheduled_landing_for_repair(
    conn: &Connection,
    deployment: &Deployment,
    revision: i64,
    commit: &str,
    materialization: &str,
) -> Result<ArtifactRef> {
    require(preview_retry::unconfigured_route(conn)?)?;
    if super::ordered_consumption::present(conn)? || capture::present(conn, &deployment.namespace)?
    {
        // Repair uses an already inactive recovery cut. It cannot fence an
        // evaluator or resolve a retained ordered hold.
        require_inactive(conn, deployment, &deployment.incarnation)?;
    }
    // Authenticate the complete recovery history before selecting any bytes.
    validate_capture_preview(conn, deployment, false)?;
    let (batch, receipt) = SqliteTaskStore::select_capture_landing_at(
        conn,
        deployment,
        STOCK_ORDERS_STREAM,
        revision,
        commit,
    )?;
    let [landing] = batch.materializations.as_slice() else {
        return Err(CommandError::Format);
    };
    let slot = stock_capture_landing_slot(STOCK_ORDERS_STREAM);
    require(
        landing.id == materialization
            && landing.coordinate == slot.coordinate
            && landing.binding == slot.binding,
    )?;
    let producer =
        read_invocation(conn, &receipt.completion.fence.invocation)?.ok_or(CommandError::Format)?;
    let asset = trigger::read_stock_batch_asset(conn, &receipt, &producer.invocation)?;
    require(asset == slot.asset)?;
    Ok(landing.artifact.clone())
}

/// Prove the settled source graph before adding the check or upgrading an
/// accepted checked graph to include an ordered scope, in the same write.
pub(super) fn require_settled_capture_source(
    conn: &Connection,
    deployment: &Deployment,
) -> Result<()> {
    require(check_authority(conn, deployment, &deployment.incarnation)?)?;
    if deployment.namespace == NAMESPACE || super::ordered_consumption::present(conn)? {
        return Err(Rejection::Conflict.into());
    }
    super::capture_event_time::refuse_restore(conn)?;
    // The manual reader proves only a passive archive, never consumer admission.
    super::manual_orders_capture::refuse(conn)?;
    validate_preview(conn, deployment).map(|_| ())
}

/// Prove the same stock capture graph when joining a checked scope that
/// has been bound but has no sensor history. Copy and repair still require
/// original progress in every ordered scope.
pub(super) fn require_unstarted_checked_order(
    conn: &Connection,
    deployment: &Deployment,
) -> Result<()> {
    require(check_authority(conn, deployment, &deployment.incarnation)?)?;
    validate_preview_schema(conn)?;
    validate_capture_preview(conn, deployment, true).map(|_| ())
}

/// Before appending the correction's approval, both original scopes must
/// have settled history. This checks metadata in the same native write.
pub(super) fn require_settled_checked_order(
    conn: &Connection,
    deployment: &Deployment,
) -> Result<()> {
    require(check_authority(conn, deployment, &deployment.incarnation)?)?;
    validate_preview_schema(conn)?;
    validate_capture_preview(conn, deployment, false).map(|_| ())
}

/// Shared metadata checks for unconfigured preview recovery and retained
/// environment attribution; neither reads source files nor artifact bytes.
pub(super) fn read_unconfigured_graph(
    conn: &Connection,
) -> Result<(Option<String>, Vec<super::local_preview::TaskSnapshot>)> {
    read_ordinary_graph(conn, false)
}

fn read_ordinary_graph(
    conn: &Connection,
    placed: bool,
) -> Result<(Option<String>, Vec<super::local_preview::TaskSnapshot>)> {
    check_ordinary_graph(conn, placed, false, false)?;
    SqliteTaskStore::read_local_preview(conn)
}

pub(super) fn check_ordinary_graph(
    conn: &Connection,
    placed: bool,
    checkpoint: bool,
    stock_named: bool,
) -> Result<()> {
    let invalid: bool = conn.query_row(
        include_str!("preview_recovery.sql"),
        params![placed, checkpoint, stock_named],
        |row| row.get(0),
    )?;
    if invalid {
        return Err(CommandError::Format);
    }
    Ok(())
}

pub(super) use checkpoint_history::read as read_checkpoint_history;

#[cfg(test)]
mod tests;
