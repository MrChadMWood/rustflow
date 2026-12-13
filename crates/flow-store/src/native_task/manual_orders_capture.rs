//! Passive recovery and byte-repair proof of a bounded stock manual orders capture history.

use super::*;
use flow_core::capture_order::InitialBoundary;
use flow_model::{
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_task::{
        AcceptedCaptureBatch, MAX_CAPTURE_BATCH_PAGE, STOCK_INBOX_CAPTURE_RUN as RUN,
        STOCK_MANUAL_ORDERS_POLL, STOCK_ORDERS_SNAPSHOT_LIMIT, STOCK_ORDERS_STREAM as SOURCE,
    },
    result_bundle::{MaterializedOutputContract, stock_capture_landing_slot},
};

fn definition() -> String {
    blob_digest(STOCK_MANUAL_ORDERS_POLL)
}

pub(super) fn present(conn: &Connection) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM invocation WHERE run = ?1 AND definition = ?2)",
        params![RUN, definition()],
        |row| row.get(0),
    )?)
}

pub(super) fn refuse(conn: &Connection) -> Result<()> {
    require(!present(conn)?)
}

pub(super) fn read(conn: &Connection, deployment: &Deployment) -> Result<Vec<ArtifactRef>> {
    Ok(read_landings(conn, deployment)?
        .into_iter()
        .flat_map(|batch| batch.materializations)
        .map(|landing| landing.artifact)
        .collect())
}

impl SqliteTaskStore {
    /// Select a byte-repair reference from the same settled stock history
    /// accepted for passive copy. Filesystem verification and repair belong
    /// to the caller, after this read snapshot has closed.
    pub fn read_manual_orders_landing_for_repair(
        &self,
        source: &str,
        revision: i64,
        commit: &str,
        materialization: &str,
    ) -> Result<ArtifactRef> {
        require(
            self.conn.is_readonly(rusqlite::MAIN_DB)?
                && source == SOURCE
                && revision > 0
                && valid_key(commit)
                && flow_model::asset::content_ref(materialization, "materialization").is_ok(),
        )?;
        let tx = self.conn.unchecked_transaction()?;
        let artifact = read_landings(&tx, &self.deployment)?
            .into_iter()
            .find(|batch| batch.commit == commit && batch.capture.revision() == Some(revision))
            .into_iter()
            .flat_map(|batch| batch.materializations)
            .find(|landing| landing.id == materialization)
            .ok_or(Rejection::Conflict)?
            .artifact;
        tx.commit()?;
        Ok(artifact)
    }
}

fn read_landings(conn: &Connection, deployment: &Deployment) -> Result<Vec<AcceptedCaptureBatch>> {
    require(
        deployment.namespace != local_preview::NAMESPACE
            && preview_retry::unconfigured_route(conn)?
            && !predecessors::object_graph(conn)?,
    )?;
    let slot = stock_capture_landing_slot(SOURCE);
    let contract =
        MaterializedOutputContract::new(vec![slot.clone()]).map_err(CommandError::Artifact)?;
    let head = checkpoint::read_checkpoint(conn, SOURCE)?.revision;
    // Count every accepted window, including completed-empty ones, against the
    // same bound as a capture page. A lone poll is outside this history route.
    require((2..=i64::from(MAX_CAPTURE_BATCH_PAGE)).contains(&head))?;
    require(conn.query_row(
        "SELECT (SELECT count(*) FROM (SELECT 1 FROM invocation LIMIT (?7 + 1))) = ?7
            AND (SELECT count(*) FROM (SELECT 1 FROM source_capture LIMIT (?7 + 1))) = ?7
            AND (SELECT count(*) FROM deployment_history) = 1
            AND NOT EXISTS (SELECT 1 FROM daily_schedule_registration)
            AND NOT EXISTS (SELECT 1 FROM trigger_evaluation)
            AND NOT EXISTS (SELECT 1 FROM catalog_task_cut)
            AND NOT EXISTS (SELECT 1 FROM worker_checkpoint)
            AND NOT EXISTS (SELECT 1 FROM preview_all_done)
            AND (SELECT count(*) FROM source_capture c
                   JOIN accepted a USING (commit_id)
                   JOIN invocation i ON (i.run, i.revision, i.task, i.epoch) =
                                        (a.run, a.revision, a.task, a.epoch)
                   JOIN attempt t ON (t.run, t.revision, t.task, t.epoch) =
                                     (a.run, a.revision, a.task, a.epoch)
                   JOIN worker w ON w.incarnation = t.worker AND w.deployment = t.deployment
                  WHERE c.source = ?1
                    AND i.run = ?2 AND i.task = 'poll' AND i.definition = ?3
                    AND a.commit_id = (?2 || ':' || i.revision) AND i.inputs = a.digest
                    AND i.state = 'accepted' AND t.state = 'accepted'
                    AND i.retry_safe = 0 AND i.retry_delay_ms IS NULL
                    AND i.predecessors = '[]' AND i.placement IS NULL
                    AND i.protected_binding IS NULL
                   AND t.epoch = 1 AND t.deployment = ?4 AND t.deadline > 0
                   AND t.placement_revision IS NULL AND t.dispatch_gate IS NULL
                   AND w.logical_id = 'local-inbox-capture'
                   AND a.succeeded = 1 AND a.captured = 1 AND a.reconciled = 0
                   AND a.consumption IS NULL AND a.cutoff_accepted_at_ms IS NULL
                    AND ((a.bundled = 1 AND c.batch_digest IS NOT NULL
                         AND i.capture_contract = i.revision AND i.scope_count = 1
                         AND i.output_contract = ?5 AND i.required_outputs = ?6)
                      OR (a.bundled = 0 AND c.batch_digest IS NULL
                         AND i.capture_contract IS NULL AND i.scope_count = 0
                         AND i.output_contract = i.revision AND i.required_outputs IS NULL))
                 ) = ?7",
        params![
            SOURCE,
            RUN,
            definition(),
            deployment.incarnation,
            contract.digest(),
            contract.canonical_json(),
            head,
        ],
        |row| row.get::<_, bool>(0),
    )?)?;
    restore::validate_manual_orders_history(conn)?;

    let writes = contract
        .writes(&deployment.namespace)
        .map_err(CommandError::Artifact)?;
    let mut history = conn.prepare(
        "SELECT revision, commit_id, window, batch_digest IS NOT NULL
         FROM source_capture WHERE source = ?1 ORDER BY revision",
    )?;
    let mut rows = history.query([SOURCE])?;
    let mut landings = Vec::new();
    while let Some(row) = rows.next()? {
        let revision = row.get(0)?;
        let commit: &str = row.get_ref(1)?.as_str().map_err(|_| CommandError::Format)?;
        if row.get::<_, bool>(3)? {
            let (batch, receipt) = SqliteTaskStore::select_capture_landing_at(
                conn, deployment, SOURCE, revision, commit,
            )?;
            let [landing] = batch.materializations.as_slice() else {
                return Err(CommandError::Format);
            };
            require(
                landing.coordinate == slot.coordinate
                    && landing.binding == slot.binding
                    && (1..=STOCK_ORDERS_SNAPSHOT_LIMIT).contains(&landing.artifact.byte_count())
                    && write_scope::matches_declaration(
                        conn,
                        &receipt.completion.fence.invocation,
                        Some(&writes),
                    )?,
            )?;
            landings.push(batch);
        } else {
            let window = row.get_ref(2)?.as_str().map_err(|_| CommandError::Format)?;
            capture_order::completed_empty(
                conn,
                &deployment.namespace,
                SOURCE,
                InitialBoundary { revision, commit },
                window,
            )?
            .ok_or(CommandError::Format)?;
        }
    }
    Ok(landings)
}
