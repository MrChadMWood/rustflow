//! Inactive copy and fresh-incarnation activation of native SQLite metadata.

use super::materialization::local_text_check::capture;
use super::*;
use rusqlite::{
    Transaction,
    backup::{Backup, StepResult},
};
use std::{
    fs,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::PathBuf,
    time::Instant,
};

impl SqliteTaskStore {
    /// Fence this file against further native writes. Does not stop user code
    /// or fence another independently writable copy.
    pub fn deactivate(&mut self) -> Result<()> {
        self.write(|tx, _| {
            tx.execute("UPDATE deployment SET active = 0 WHERE singleton = 1", [])?;
            Ok(())
        })
    }

    /// Copy an already inactive database into a fresh path, validate the copied
    /// metadata, and publish without replacing an existing destination.
    /// The destination's parent must be trusted and already provisioned.
    /// On Linux, settled stock scheduled captures retain their original
    /// receipt fences and source history. The backup does not copy the CAS.
    /// Installed configured and dedicated materialization previews do not
    /// support restore, nor do ordinary object previews or private named graphs.
    pub fn restore_inactive(source: &Path, destination: &Path) -> Result<Self> {
        let mut source = Self::open(source)?;
        let snapshot = source
            .conn
            .transaction_with_behavior(TransactionBehavior::Deferred)?;
        #[cfg(target_os = "linux")]
        super::ordinary_deferral::refuse_present(&snapshot)?;
        #[cfg(target_os = "linux")]
        super::capture_event_time::refuse_restore(&snapshot)?;
        let active: bool = snapshot.query_row(
            "SELECT active FROM deployment WHERE singleton = 1",
            [],
            |r| r.get(0),
        )?;
        if active
            || super::ordered_consumption::present(&snapshot)?
            || super::executable_origin::present(&snapshot)?
            || super::preview_materialization::exists(&snapshot)?
            || capture::present(&snapshot, &source.deployment.namespace)?
            || predecessors::object_graph(&snapshot)?
            || super::named_returns::local_graph(&snapshot)?
        {
            return Err(Rejection::Conflict.into());
        }
        copy_snapshot(snapshot, destination, |copy| {
            validate_schema(copy)?;
            if copy.query_row(
                "SELECT active FROM deployment WHERE singleton = 1",
                [],
                |row| row.get::<_, bool>(0),
            )? {
                return Err(CommandError::Format);
            }
            validate_history(copy)
        })?;
        Self::open(destination)
    }

    /// Deliberately activate an inactive file with a fresh incarnation. An old
    /// handle remains fenced; reopen the file to use the new authority.
    pub fn activate_restored(&mut self) -> Result<Deployment> {
        self.activate_inactive(fresh_incarnation, || Ok(()))
    }

    fn activate_inactive(
        &mut self,
        incarnation: impl FnOnce(&Connection) -> Result<String>,
        verify_target: impl Fn() -> Result<()>,
    ) -> Result<Deployment> {
        #[cfg(all(test, target_os = "linux"))]
        if !matches!(self.schema, NativeSchema::Configured) {
            return Err(Rejection::Conflict.into());
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let active: Option<bool> = tx
            .query_row(
                "SELECT active FROM deployment WHERE singleton = 1
            AND namespace = ?1 AND incarnation = ?2",
                params![self.deployment.namespace, self.deployment.incarnation],
                |r| r.get(0),
            )
            .optional()?;
        if active != Some(false)
            || super::preview_materialization::exists(&tx)?
            || capture::present(&tx, &self.deployment.namespace)?
            || predecessors::object_graph(&tx)?
            || super::named_returns::local_graph(&tx)?
        {
            return Err(Rejection::Conflict.into());
        }
        validate_schema(&tx)?;
        validate_history(&tx)?;
        verify_target()?;
        let deployment =
            activate_with_incarnation(&tx, &self.deployment.namespace, incarnation(&tx)?)?;
        verify_target()?;
        tx.commit()?;
        Ok(deployment)
    }
}

// Deliberately not a method taking an arbitrary store or a raw deployment.
// Only the owner-private fixture can construct a handoff under the scope lock.
#[cfg(all(test, target_os = "linux"))]
pub(super) fn activate_scoped(
    handoff: &super::history_scope::restore_handoff::Handoff<'_>,
) -> Result<Deployment> {
    let mut target = handoff.open_inactive_target()?;
    target.activate_inactive(|tx| handoff.activation_pin(tx), || handoff.verify())
}

pub(super) fn copy_snapshot<T>(
    snapshot: Transaction<'_>,
    destination: &Path,
    validate: impl FnOnce(&Connection) -> Result<T>,
) -> Result<T> {
    let parent = destination
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let suffix: String =
        snapshot.query_row("SELECT lower(hex(randomblob(16)))", [], |r| r.get(0))?;
    let dir = parent.join(format!(".rustflow-restore-{suffix}"));
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&dir)
        .map_err(CommandError::Io)?;
    let stage = Stage(dir);
    let file = stage.0.join("store");
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&file)
        .map_err(CommandError::Io)?;
    let mut copy = connect(&file)?;
    {
        let backup = Backup::new(&snapshot, &mut copy)?;
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if Instant::now() >= deadline {
                return Err(CommandError::Io(std::io::Error::from(
                    std::io::ErrorKind::TimedOut,
                )));
            }
            match backup.step(128)? {
                StepResult::Done => break,
                StepResult::More => (),
                _ => std::thread::sleep(Duration::from_millis(5)),
            }
        }
    }
    snapshot.commit()?;
    let validated = validate(&copy)?;
    let mode: String = copy.query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))?;
    check_wal(&mode)?;
    copy.close().map_err(|(_, error)| error)?;
    // Publishing only the main file is safe only after SQLite cleanly closes
    // its private destination and no journal sidecar remains.
    for name in ["store-wal", "store-shm", "store-journal"] {
        if stage.0.join(name).try_exists().map_err(CommandError::Io)? {
            return Err(CommandError::Format);
        }
    }
    fs::File::open(&file)
        .and_then(|f| f.sync_all())
        .map_err(CommandError::Io)?;
    fs::hard_link(&file, destination).map_err(CommandError::Io)?;
    fs::File::open(parent)
        .and_then(|f| f.sync_all())
        .map_err(CommandError::Io)?;
    Ok(validated)
}

pub(super) fn activate(tx: &Connection, namespace: &str) -> Result<Deployment> {
    activate_with_incarnation(tx, namespace, fresh_incarnation(tx)?)
}

pub(super) fn fresh_incarnation(conn: &Connection) -> Result<String> {
    Ok(conn.query_row("SELECT lower(hex(randomblob(16)))", [], |r| r.get(0))?)
}

/// Record a new passive identity without rebinding any original admissions.
/// The caller owns the transaction around this cut and its validation.
#[cfg(target_os = "linux")]
pub(super) fn stage_inactive_incarnation(
    tx: &Connection,
    source: &Deployment,
) -> Result<Deployment> {
    let incarnation = fresh_incarnation(tx)?;
    require_unrecorded(tx, &incarnation)?;
    require(
        tx.execute(
            "INSERT INTO deployment_history (incarnation,generation_floor)
         SELECT ?1,highwater FROM write_generation
         WHERE (SELECT count(*) FROM deployment_history) = 1",
            [&incarnation],
        )? == 1,
    )?;
    require(tx.execute(
        "UPDATE deployment SET incarnation = ?1 WHERE NOT active AND (namespace,incarnation) = (?2,?3)",
        params![incarnation, source.namespace, source.incarnation],
    )? == 1)?;
    Ok(Deployment {
        namespace: source.namespace.clone(),
        incarnation,
    })
}

fn activate_with_incarnation(
    tx: &Connection,
    namespace: &str,
    incarnation: String,
) -> Result<Deployment> {
    if super::ordered_consumption::present(tx)?
        || super::executable_origin::present(tx)?
        || capture::present(tx, namespace)?
    {
        return Err(Rejection::Conflict.into());
    }
    require_unrecorded(tx, &incarnation)?;
    // A snapshot cannot prove a prior worker stopped or an effect did not
    // happen. Preserve the epochs, attempt identity and historical results.
    tx.execute(
        "UPDATE attempt SET state = 'held' WHERE state = 'dispatch'",
        [],
    )?;
    // A continuation whose first segment ended with a retained checkpoint is
    // not uncertain: the ended writer keeps its old fence as history, and the
    // continuation is claimed afresh under the new incarnation. So is a
    // retry-safe re-entry after a lost continuation whose lease expired.
    tx.execute(
        "UPDATE invocation SET state = 'held' WHERE state = 'claimed'
            OR (state = 'ready' AND epoch > 0 AND retry_delay_ms IS NULL
                AND NOT EXISTS (SELECT 1 FROM attempt a
                    WHERE (a.run, a.revision, a.task, a.epoch)
                        = (invocation.run, invocation.revision, invocation.task, invocation.epoch)
                      AND (a.state = 'deferred' OR (a.state = 'expired' AND EXISTS (
                          SELECT 1 FROM ordinary_deferral d
                          WHERE (d.run, d.revision, d.task)
                              = (invocation.run, invocation.revision, invocation.task))))))",
        [],
    )?;
    tx.execute(
        "UPDATE deployment SET incarnation = ?1, active = 1 WHERE singleton = 1",
        [&incarnation],
    )?;
    tx.execute(
            "INSERT INTO deployment_history (incarnation,generation_floor) SELECT ?1,highwater FROM write_generation WHERE singleton = 1",
            [&incarnation],
        )?;
    Ok(Deployment {
        namespace: namespace.to_owned(),
        incarnation,
    })
}

pub(super) fn require_unrecorded(conn: &Connection, incarnation: &str) -> Result<()> {
    let recorded: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM deployment_history WHERE incarnation = ?1)
         OR EXISTS(SELECT 1 FROM deployment WHERE incarnation = ?1)",
        [incarnation],
        |row| row.get(0),
    )?;
    if recorded {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

/// Integrity and foreign key checks describe the schema that is present; they
/// do not notice missing indexes, triggers or constraints. Compare the owned
/// catalog to the one SQLite creates from the same DDL used at initialization.
pub(super) fn validate_schema(conn: &Connection) -> Result<()> {
    validate_schema_for(conn, NativeSchema::Configured)
}

pub(super) fn validate_schema_for(conn: &Connection, schema: NativeSchema) -> Result<()> {
    const CATALOG: &str = "SELECT type, name, tbl_name, sql FROM main.sqlite_schema
         ORDER BY type COLLATE BINARY, name COLLATE BINARY";
    let fresh = Connection::open_in_memory()?;
    schema.install(&fresh)?;
    #[cfg(target_os = "linux")]
    if matches!(schema, NativeSchema::Configured)
        && conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM main.sqlite_schema
                WHERE type = 'table' AND name = 'mapped_window_sink_claim')",
            [],
            |row| row.get::<_, bool>(0),
        )?
        && super::mapped_window_sink::present(conn)?
    {
        // This exact extension is installed together with the mapped pin.
        // The earlier pin-only shape has no claim or acceptance authority.
        fresh.execute_batch(super::mapped_window_sink::CLAIM_SCHEMA)?;
    }
    #[cfg(target_os = "linux")]
    if matches!(schema, NativeSchema::Configured) && super::keyed_children::present(conn)? {
        fresh.execute_batch(super::keyed_children::SCHEMA)?;
    }
    // The standalone single-output key, installed by its first submission.
    if super::preview_materialization::has_key_table(conn)? {
        fresh.execute_batch(super::preview_materialization::KEY_SCHEMA)?;
    }
    let mut reference = fresh.prepare(CATALOG)?;
    let mut stored = conn.prepare(CATALOG)?;
    let mut expected = reference.query([])?;
    let mut actual = stored.query([])?;
    loop {
        match (expected.next()?, actual.next()?) {
            (None, None) => return Ok(()),
            (Some(want), Some(have)) => {
                for col in 0..4 {
                    if want.get_ref(col)? != have.get_ref(col)? {
                        return Err(CommandError::Format);
                    }
                }
            }
            _ => return Err(CommandError::Format),
        }
    }
}

pub(super) fn validate_history(conn: &Connection) -> Result<()> {
    validate_history_at(conn, None, None, None, None)
}

/// Used only by the selective SQLite preview route after classifying its
/// approved captures and exact ordered history. It does not authorize generic
/// copy or fresh activation.
pub(super) fn validate_ordered_preview_history(
    conn: &Connection,
    deployment: &Deployment,
    check: Option<&InvocationId>,
    held: Option<&InvocationId>,
) -> Result<()> {
    validate_history_at(conn, Some((deployment, held)), check, None, None)
}

pub(super) fn validate_checked_capture_preview_history(
    conn: &Connection,
    check: &InvocationId,
) -> Result<()> {
    validate_history_at(conn, None, Some(check), None, None)
}

/// The passive preview has checked the one settled manual capture and its
/// exact attachment. Generic copy and activation must still refuse it.
#[cfg(target_os = "linux")]
pub(super) fn validate_attested_capture_preview_history(conn: &Connection) -> Result<()> {
    validate_history_at(
        conn,
        None,
        None,
        None,
        Some(PassivePreview::AttestedCapture),
    )
}

#[cfg(target_os = "linux")]
/// Validate the contiguous capture revisions and native receipt/history invariants
/// after the passive reader has classified the exact stock manual route.
pub(super) fn validate_manual_orders_history(conn: &Connection) -> Result<()> {
    validate_history_at(conn, None, None, None, Some(PassivePreview::ManualOrders))
}

/// The bounded passive object route has already checked its projection and
/// historical admissions. Generic restore still refuses object plans.
pub(super) fn validate_passive_object_history(
    conn: &Connection,
    plan: &ordinary_object::RetainedPlan,
) -> Result<()> {
    validate_history_at(conn, None, None, Some(plan), None)
}

/// The passive preview has checked its settled scalar projection and prefix.
#[cfg(target_os = "linux")]
pub(super) fn validate_checkpoint_preview_history(conn: &Connection) -> Result<()> {
    validate_history_at(conn, None, None, None, Some(PassivePreview::Checkpoint))
}

#[cfg(target_os = "linux")]
pub(super) fn validate_campaign_preview_history(conn: &Connection) -> Result<()> {
    validate_history_at(conn, None, None, None, Some(PassivePreview::DailyCampaign))
}

/// The passive named-pair reader has already checked its exact local projection.
#[cfg(target_os = "linux")]
pub(super) fn validate_stock_named_history(conn: &Connection) -> Result<()> {
    validate_history_at(conn, None, None, None, Some(PassivePreview::StockNamed))
}

enum PassivePreview {
    #[cfg(target_os = "linux")]
    AttestedCapture,
    #[cfg(target_os = "linux")]
    ManualOrders,
    #[cfg(target_os = "linux")]
    Checkpoint,
    #[cfg(target_os = "linux")]
    DailyCampaign,
    #[cfg(target_os = "linux")]
    StockNamed,
}

fn validate_history_at(
    conn: &Connection,
    ordered: Option<(&Deployment, Option<&InvocationId>)>,
    check: Option<&InvocationId>,
    passive_objects: Option<&ordinary_object::RetainedPlan>,
    #[cfg_attr(not(target_os = "linux"), allow(unused_variables))] passive: Option<PassivePreview>,
) -> Result<()> {
    #[cfg(target_os = "linux")]
    let checkpoint_preview = matches!(passive, Some(PassivePreview::Checkpoint));
    #[cfg(not(target_os = "linux"))]
    let checkpoint_preview = false;
    #[cfg(target_os = "linux")]
    let stock_named_preview = matches!(passive, Some(PassivePreview::StockNamed));
    #[cfg(not(target_os = "linux"))]
    let stock_named_preview = false;
    #[cfg(target_os = "linux")]
    let campaign_preview = matches!(passive, Some(PassivePreview::DailyCampaign));
    #[cfg(not(target_os = "linux"))]
    let campaign_preview = false;
    #[cfg(target_os = "linux")]
    if !checkpoint_preview {
        super::ordinary_deferral::refuse_present(conn)?;
    }
    #[cfg(target_os = "linux")]
    if !matches!(passive, Some(PassivePreview::ManualOrders)) {
        super::manual_orders_capture::refuse(conn)?;
    }
    #[cfg(target_os = "linux")]
    if super::keyed_children::present(conn)? {
        return Err(Rejection::Conflict.into());
    }
    if (ordered.is_none() && super::ordered_consumption::present(conn)?)
        || super::executable_origin::present(conn)?
        || (passive_objects.is_none() && predecessors::object_graph(conn)?)
    {
        return Err(Rejection::Conflict.into());
    }
    let integrity: String = conn.query_row("PRAGMA integrity_check(1)", [], |r| r.get(0))?;
    let mut foreign = conn.prepare("PRAGMA foreign_key_check")?;
    if integrity != "ok" || foreign.query([])?.next()?.is_some() {
        return Err(CommandError::Format);
    }
    let bad: bool = conn.query_row("SELECT EXISTS(
        SELECT 1 FROM invocation i WHERE i.epoch != coalesce((SELECT max(a.epoch) FROM attempt a
            WHERE (a.run, a.revision, a.task) = (i.run, i.revision, i.task)), 0)
        OR (i.state = 'claimed') != EXISTS(SELECT 1 FROM attempt a
            WHERE (a.run, a.revision, a.task, a.epoch) = (i.run, i.revision, i.task, i.epoch) AND a.state = 'dispatch')
        OR (i.state = 'accepted') != EXISTS(SELECT 1 FROM accepted a
            WHERE (a.run, a.revision, a.task, a.epoch) = (i.run, i.revision, i.task, i.epoch))
        UNION ALL SELECT 1 FROM accepted a JOIN attempt t USING (run, revision, task, epoch)
            WHERE t.state != 'accepted' OR NOT EXISTS(SELECT 1 FROM outcome_outbox o WHERE o.commit_id = a.commit_id)
        UNION ALL SELECT 1 FROM attempt a JOIN invocation i USING (run, revision, task)
            WHERE (a.state = 'dispatch' AND (i.state != 'claimed' OR a.epoch != i.epoch))
               OR (a.state = 'accepted' AND (i.state != 'accepted' OR a.epoch != i.epoch))
        UNION ALL SELECT 1 FROM attempt a JOIN worker w ON w.incarnation = a.worker WHERE w.deployment != a.deployment
        UNION ALL SELECT 1 FROM worker w WHERE NOT EXISTS(SELECT 1 FROM deployment_history h WHERE h.incarnation = w.deployment)
        UNION ALL SELECT 1 FROM deployment d WHERE NOT EXISTS(SELECT 1 FROM deployment_history h WHERE h.incarnation = d.incarnation)
        UNION ALL SELECT 1 FROM accepted a WHERE a.captured != EXISTS(
            SELECT 1 FROM source_capture c WHERE c.commit_id = a.commit_id)
        UNION ALL SELECT 1 FROM accepted a JOIN invocation i USING (run, revision, task)
            LEFT JOIN source_capture c USING (commit_id)
            WHERE (c.commit_id IS NOT NULL AND (c.batch_digest IS NOT NULL) != (a.bundle IS NOT NULL))
               OR (a.succeeded = 1 AND (i.capture_contract IS NOT NULL) != (c.batch_digest IS NOT NULL))
               OR (a.cutoff_accepted_at_ms IS NULL) != (i.deadline_at_ms IS NULL)
    )", [], |r| r.get(0))?;
    if bad {
        return Err(CommandError::Format);
    }
    super::lifecycle::validate_history(conn)?;
    #[cfg(target_os = "linux")]
    if conn.pragma_query_value(None, "user_version", |row| row.get::<_, i32>(0))? == FORMAT_VERSION
    {
        if !matches!(passive, Some(PassivePreview::AttestedCapture)) {
            super::capture_event_time::refuse_restore(conn)?;
        }
        super::checkpoint::validate_landing_clocks(conn)?;
        require(campaign_preview == super::backfill_campaign::history::present(conn)?)?;
        // Scoped sensor intents have no inactive restore/activation contract.
        // In particular, a pending intent must not gain dispatch authority
        // merely by copying it into a fresh incarnation.
        if conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM sensor_target_slice)",
            [],
            |row| row.get::<_, bool>(0),
        )? {
            return Err(Rejection::Conflict.into());
        }
        // The retained mapped admission has no inactive-history consumer yet.
        if super::mapped_window_sink::present(conn)? {
            return Err(CommandError::Format);
        }
    }
    super::write_scope::validate_history(conn)?;
    let namespace: String = conn.query_row("SELECT namespace FROM deployment", [], |r| r.get(0))?;
    if let Some((deployment, held)) = ordered {
        require(deployment.namespace == namespace && (held.is_none() || check.is_none()))?;
        if let Some(id) = held {
            trigger::validate_schedule_history_with_passive_exception(
                conn,
                &namespace,
                Some(trigger::PassiveException::DispatchedHold(id)),
            )?;
        } else {
            trigger::validate_schedule_history(conn, &namespace)?;
        }
    } else if let Some(id) = check {
        trigger::validate_schedule_history_with_passive_exception(
            conn,
            &namespace,
            Some(trigger::PassiveException::Check(id)),
        )?;
    } else {
        trigger::validate_schedule_history(conn, &namespace)?;
    }
    if checkpoint_preview {
        // The checkpoint projection already checked ordinary inputs, attempt
        // prefix and results; generic retry recovery does not consume deferrals.
    } else if let Some(plan) = passive_objects {
        super::preview_retry::validate_history(conn, &namespace, Some(plan))?;
    } else if !stock_named_preview && predecessors::closed_preview_graph(conn)? {
        if namespace != super::local_preview::NAMESPACE {
            return Err(CommandError::Format);
        }
        super::preview_recovery::read_unconfigured_graph(conn)?;
    } else if super::preview_retry::has_extended_retry(conn)? {
        if namespace != super::local_preview::NAMESPACE {
            return Err(CommandError::Format);
        }
        SqliteTaskStore::read_local_preview(conn)?;
    } else {
        #[cfg(target_os = "linux")]
        super::ordinary_inputs::read(conn)?;
        super::preview_retry::validate_history(conn, &namespace, None)?;
    }
    super::worker_checkpoint::validate_history(conn, &namespace)?;
    super::preview_rerun_target::validate_history(conn)?;
    if !checkpoint_preview {
        super::local_preview::environment::read(conn, &namespace)?;
    }
    super::hold::validate_history(conn, &namespace)?;
    super::held_resolution::validate_history(conn, &namespace)?;
    super::protected::validate_history(conn, &namespace)?;
    super::once::validate_history(conn, &namespace)?;
    super::once_provenance::validate_history(conn, &namespace)?;
    super::once_recovery::validate_history(conn, &namespace)?;
    #[cfg(target_os = "linux")]
    super::preview_once::validate_history(conn, &namespace)?;
    super::non_start::validate_history(conn, &namespace)?;
    super::repeat::validate_history(conn, &namespace)?;
    super::coverage::validate_history(conn, &namespace, campaign_preview)?;
    super::consumption::validate_history(conn, &namespace, ordered.is_some())?;
    super::combined_provenance::validate_history(conn, &namespace)?;
    super::reconciliation::validate_history(conn, &namespace)?;
    super::retention_gap::validate_history(conn, &namespace)?;
    super::named_returns::validate_history(conn, &namespace)?;
    let mut bundles = conn.prepare(
        "SELECT a.bundle, a.succeeded, coalesce(c.batch_digest, a.digest), c.batch_digest IS NOT NULL
            FROM accepted a JOIN invocation i USING (run,revision,task)
            LEFT JOIN source_capture c USING (commit_id) WHERE a.bundled = 1 AND i.combined_plan IS NULL
              AND i.output_contract != ?1 AND i.named_only = 0",
    )?;
    // Coverage history validates late bundles against their separate route.
    let mut rows = bundles.query([flow_model::result_bundle::late_reported_output_contract()])?;
    while let Some(row) = rows.next()? {
        let bundle = super::bundle::decode_retained_bundle(
            row.get_ref(0)?
                .as_blob()
                .map_err(|_| CommandError::Format)?,
            row.get(1)?,
            row.get_ref(2)?.as_str().map_err(|_| CommandError::Format)?,
            &namespace,
        )?;
        if row.get::<_, bool>(3)? && super::materialization::local_outputs(&bundle).is_none() {
            return Err(CommandError::Format);
        }
    }
    let mut captures = conn.prepare(
        "SELECT c.source, c.revision, c.cursor, c.window, c.schema, a.succeeded,
        a.digest, i.output_contract, c.batch_digest, i.capture_contract, i.run, i.revision, i.task
        FROM source_capture c JOIN accepted a ON a.commit_id = c.commit_id
        JOIN invocation i ON (i.run, i.revision, i.task) = (a.run, a.revision, a.task)
        ORDER BY c.source, c.revision",
    )?;
    let mut rows = captures.query([])?;
    let mut previous = (String::new(), 0_i64);
    while let Some(row) = rows.next()? {
        let revision: i64 = row.get(1)?;
        let capture = flow_model::native_task::EmptyCapture {
            source: row.get(0)?,
            expected_revision: revision.checked_sub(1).ok_or(CommandError::Format)?,
            next_cursor: row.get(2)?,
            window: row.get(3)?,
            schema: row.get(4)?,
        };
        let expected = if capture.source == previous.0 {
            previous.1.checked_add(1)
        } else {
            Some(1)
        };
        let outcome: String = row.get(6)?;
        let contract: String = row.get(7)?;
        let batch: Option<String> = row.get(8)?;
        let pinned: Option<String> = row.get(9)?;
        let (expected_digest, matches_contract) = match batch {
            Some(batch) => (
                capture.batch_outcome_digest(&batch),
                capture.contract_digest().as_deref() == pinned.as_deref(),
            ),
            None => {
                let matches = if super::checkpoint::scheduled_empty_contract(&contract) {
                    // This marker stands in for the contract only on the exact
                    // typed root already checked by validate_schedule_history.
                    pinned.is_none()
                        && trigger::has_capture_admission(
                            conn,
                            &InvocationId {
                                run: row.get(10)?,
                                revision: row.get(11)?,
                                task: row.get(12)?,
                            },
                        )?
                } else {
                    capture.contract_digest().as_deref() == Some(contract.as_str())
                };
                (capture.outcome_digest(), matches)
            }
        };
        if expected != Some(revision)
            || !row.get::<_, bool>(5)?
            || expected_digest.as_deref() != Some(outcome.as_str())
            || !matches_contract
        {
            return Err(CommandError::Format);
        }
        previous = (capture.source, revision);
    }
    Ok(())
}

struct Stage(PathBuf);

impl Drop for Stage {
    fn drop(&mut self) {
        for name in ["store", "store-journal", "store-wal", "store-shm"] {
            let _ = fs::remove_file(self.0.join(name));
        }
        let _ = fs::remove_dir(&self.0);
    }
}

#[cfg(test)]
mod tests;
