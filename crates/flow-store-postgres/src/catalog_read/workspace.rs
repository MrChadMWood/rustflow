//! One PostgreSQL source of a multi-run workspace catalog (R32-M5-02).
//!
//! Every invocation and attempt of one deployment, its worker registry,
//! accepted receipts and bundles, recovery holds and trigger evaluations,
//! read in one REPEATABLE READ read-only snapshot: a single consistent cut.
//! DATA edges come from the same retained routes as on SQLite: the
//! dependent materialization DAG's supplied inputs, or the stock preview's
//! sealed ordinary input bindings (named parameters between exact accepted
//! receipts; supplied bindings do not prove reads). Any other deployment's
//! retained predecessor lists become `declared` edges: those routes keep no
//! parameter names, so DATA inputs and ordering are not distinguished.
use super::*;
use flow_store::native_task::{
    CatalogWorkspaceAttempt, CatalogWorkspaceEvaluation, CatalogWorkspaceHold,
    CatalogWorkspaceHoldRelease, CatalogWorkspaceInvocation, CatalogWorkspaceLifecycle,
    CatalogWorkspacePlanBudgets, CatalogWorkspaceReceipt, CatalogWorkspaceSource,
    CatalogWorkspaceTrigger, CatalogWorkspaceWorker, MAX_WORKSPACE_ATTEMPTS,
    MAX_WORKSPACE_EVALUATIONS, MAX_WORKSPACE_HOLDS, MAX_WORKSPACE_INVOCATIONS,
    MAX_WORKSPACE_WORKERS, WorkspaceAttemptState, WorkspaceInvocationState,
    local_preview::{NAMESPACE, OrdinaryInputBindings, RUN},
};
use std::collections::BTreeMap;

impl PostgresTasks {
    /// Read every invocation, attempt, receipt, hold and trigger evaluation
    /// of one deployment (bounded; refuses rather than truncates).
    pub fn read_workspace_catalog_source(
        client: &mut Client,
        deployment: &Deployment,
    ) -> Result<CatalogWorkspaceSource, Error> {
        validate(valid_deployment(deployment))?;
        let mut tx = read_transaction(client)?;
        pin(&mut tx, deployment)?;
        let captured_at_ms = u64::try_from(clock_ms(&mut tx)?).map_err(|_| Error::Invariant)?;
        let source = read_workspace_at(&mut tx, deployment, captured_at_ms)?;
        tx.commit()?;
        Ok(source)
    }
}

fn limit(max: usize) -> i64 {
    max as i64 + 1
}

fn present(tx: &mut Transaction<'_>, table: &str) -> Result<bool, Error> {
    Ok(tx
        .query_one(
            "SELECT pg_catalog.to_regclass($1) IS NOT NULL",
            &[&format!("flow_native_v1.{table}")],
        )?
        .try_get(0)?)
}

fn id_at(row: &Row, at: usize) -> Result<InvocationId, Error> {
    Ok(InvocationId {
        run: row.try_get(at)?,
        revision: row.try_get(at + 1)?,
        task: row.try_get(at + 2)?,
    })
}

fn read_workspace_at(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    captured_at_ms: u64,
) -> Result<CatalogWorkspaceSource, Error> {
    let workers = tx
        .query(
            "SELECT incarnation, logical_id, host, slot::bigint, slots::bigint,
                    registered_at_ms
             FROM flow_native_v1.worker ORDER BY incarnation LIMIT $1",
            &[&limit(MAX_WORKSPACE_WORKERS)],
        )?
        .iter()
        .map(|row| {
            Ok(CatalogWorkspaceWorker {
                incarnation: row.try_get(0)?,
                logical_id: row.try_get(1)?,
                host: row.try_get(2)?,
                slot: row.try_get(3)?,
                slots: row.try_get(4)?,
                registered_at_ms: row.try_get(5)?,
            })
        })
        .collect::<Result<Vec<_>, Error>>()?;
    validate(workers.len() <= MAX_WORKSPACE_WORKERS)?;
    let mut invocations = Vec::new();
    for row in tx.query(
        "SELECT i.run, i.revision, i.task, i.definition, i.state, i.epoch, i.predecessors,
                CASE WHEN i.ordinary_retry_delay_ms IS NULL THEN NULL
                     ELSE i.ordinary_retry_max::bigint END,
                l.submitted_at_ms
         FROM flow_native_v1.invocation i
         LEFT JOIN flow_native_v1.invocation_lifecycle l USING (run, revision, task)
         ORDER BY i.run, i.revision, i.task LIMIT $1",
        &[&limit(MAX_WORKSPACE_INVOCATIONS)],
    )? {
        let state: String = row.try_get(4)?;
        invocations.push(CatalogWorkspaceInvocation {
            id: id_at(&row, 0)?,
            definition: row.try_get(3)?,
            state: WorkspaceInvocationState::from_postgres(&state).ok_or(Error::Invariant)?,
            epoch: row.try_get(5)?,
            predecessors: row.try_get(6)?,
            retry_max: row.try_get(7)?,
            submitted_at_ms: row.try_get(8)?,
        });
    }
    validate(invocations.len() <= MAX_WORKSPACE_INVOCATIONS)?;
    let mut attempts = Vec::new();
    let mut at = 0;
    for row in tx.query(
        "SELECT a.run, a.revision, a.task, a.id, a.epoch, a.worker, a.state,
                a.retry_recorded_ms, a.retry_eligible_ms,
                l.ready_at_ms, l.claimed_at_ms, l.ended_at_ms, l.last_renewed_at_ms, l.renewals,
                l.ended_as, l.reported, l.worker_started_at_ms, l.worker_finished_at_ms,
                l.cpu_ms, l.peak_rss_bytes, l.failure_message
         FROM flow_native_v1.attempt a
         LEFT JOIN flow_native_v1.attempt_lifecycle l ON l.attempt = a.id
         ORDER BY a.run, a.revision, a.task, a.epoch LIMIT $1",
        &[&limit(MAX_WORKSPACE_ATTEMPTS)],
    )? {
        let id = id_at(&row, 0)?;
        while invocations.get(at).is_some_and(|i| i.id < id) {
            at += 1;
        }
        validate(invocations.get(at).is_some_and(|i| i.id == id))?;
        let state: String = row.try_get(6)?;
        attempts.push(CatalogWorkspaceAttempt {
            id: row.try_get(3)?,
            invocation: at,
            epoch: row.try_get(4)?,
            worker: row.try_get(5)?,
            state: WorkspaceAttemptState::from_postgres(&state).ok_or(Error::Invariant)?,
            retry_failed_at_ms: row.try_get(7)?,
            retry_eligible_at_ms: row.try_get(8)?,
            lifecycle: CatalogWorkspaceLifecycle {
                ready_at_ms: row.try_get(9)?,
                claimed_at_ms: row.try_get(10)?,
                ended_at_ms: row.try_get(11)?,
                last_renewed_at_ms: row.try_get(12)?,
                renewals: row.try_get(13)?,
                ended_as: row.try_get(14)?,
                reported: row.try_get(15)?,
                worker_started_at_ms: row.try_get(16)?,
                worker_finished_at_ms: row.try_get(17)?,
                cpu_ms: row.try_get(18)?,
                peak_rss_bytes: row.try_get(19)?,
                failure: row.try_get(20)?,
            },
        });
    }
    validate(attempts.len() <= MAX_WORKSPACE_ATTEMPTS)?;
    let mut receipts = Vec::new();
    let mut bundled = Vec::new();
    for row in tx.query(
        "SELECT a.run, a.revision, a.task, a.commit_id, t.epoch, a.succeeded, a.outcome,
                a.attempt, t.worker, a.cutoff_accepted_at_ms, a.bundled
         FROM flow_native_v1.acceptance a
         JOIN flow_native_v1.attempt t ON (t.run, t.revision, t.task, t.id) = (a.run, a.revision, a.task, a.attempt)
         ORDER BY a.run, a.revision, a.task LIMIT $1",
        &[&limit(MAX_WORKSPACE_INVOCATIONS)],
    )? {
        if row.try_get::<_, bool>(10)? {
            bundled.push(receipts.len());
        }
        receipts.push(CatalogWorkspaceReceipt {
            invocation: id_at(&row, 0)?,
            commit: row.try_get(3)?,
            epoch: row.try_get(4)?,
            succeeded: row.try_get(5)?,
            outcome: row.try_get(6)?,
            attempt: row.try_get(7)?,
            worker: row.try_get(8)?,
            cutoff_accepted_at_ms: row.try_get(9)?,
        });
    }
    validate(receipts.len() <= MAX_WORKSPACE_INVOCATIONS)?;
    let triggers_present = present(tx, "trigger_logical_run")?;
    let trigger_runs: BTreeMap<String, String> = if triggers_present {
        tx.query(
            "SELECT run_id, trigger_key FROM flow_native_v1.trigger_logical_run
             ORDER BY run_id LIMIT $1",
            &[&limit(MAX_WORKSPACE_EVALUATIONS)],
        )?
        .iter()
        .map(|row| Ok((row.try_get(0)?, row.try_get(1)?)))
        .collect::<Result<_, Error>>()?
    } else {
        BTreeMap::new()
    };
    validate(trigger_runs.len() <= MAX_WORKSPACE_EVALUATIONS)?;
    let holds = read_holds(tx)?;
    let triggers = read_triggers(tx)?;
    let plan_budgets = read_plan_budgets(tx, deployment)?;
    let mut source = CatalogWorkspaceSource {
        deployment: deployment.clone(),
        backend: "postgres",
        captured_at_ms,
        // flow_native_v1 records lifecycle in the transitions themselves.
        lifecycle: true,
        workers,
        invocations,
        attempts,
        receipts,
        partitions: Vec::new(),
        checks: Vec::new(),
        edges: Vec::new(),
        data_bindings: "retained_predecessors",
        holds,
        triggers,
        trigger_runs,
        plan_budgets,
        structures: Vec::new(),
        run_flows: BTreeMap::new(),
        facts: Default::default(),
    };
    validate(source.validate())?;
    for n in bundled {
        let receipt = source.receipts[n].clone();
        if !receipt.succeeded {
            continue;
        }
        let Some(bundle) = crate::bundle::read_bundle(tx, &receipt.commit, deployment)? else {
            continue;
        };
        source
            .add_bundle(&receipt, &bundle)
            .map_err(|_| Error::Invariant)?;
        // Authored keys and check names of an ordinary asset task.
        if let Some(contract) = crate::ordinary_assets::read(tx, &receipt.invocation)? {
            source
                .add_asset_contract(&receipt.invocation, &contract)
                .map_err(|_| Error::Invariant)?;
        }
    }
    // Authored keys of a standalone or graph materialization.
    if let Some((producer, labels)) = preview_materialization::catalog_asset_labels(tx, deployment)?
    {
        source
            .add_asset_keys(&producer, &labels)
            .map_err(|_| Error::Invariant)?;
    }
    let invalid = |_| Error::Invariant;
    let mut edges = Vec::new();
    if let Some(reports) = preview_materialization::catalog_dag_reports(tx, deployment)? {
        source.data_bindings = "materialization_dag";
        for report in &reports {
            source.add_dag_report(report).map_err(invalid)?;
        }
        edges.append(&mut source.edges);
    } else if let Some(bindings) = read_ordinary_inputs(tx, deployment, &source)? {
        source.data_bindings = "ordinary_inputs";
        for (consumer, inputs) in &bindings {
            for (input, upstream) in inputs {
                edges.extend(
                    source
                        .ordinary_input_edge(RUN, consumer, input, upstream)
                        .map_err(invalid)?,
                );
            }
        }
    } else {
        edges = source.retained_predecessor_edges().map_err(invalid)?;
    }
    edges.sort_unstable();
    edges.dedup();
    source.edges = edges;
    Ok(source)
}

/// The stock preview's sealed ordinary input bindings, when this deployment
/// is that preview and retains them. A route whose bindings this passive
/// read refuses keeps its retained predecessors instead, never guessed.
fn read_ordinary_inputs(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    source: &CatalogWorkspaceSource,
) -> Result<Option<OrdinaryInputBindings>, Error> {
    if !preview(tx, deployment)? || !source.invocations.iter().any(|i| i.id.run == RUN) {
        return Ok(None);
    }
    let objects = ordinary_object::read(tx, deployment)?;
    match local_preview::ordinary_inputs::read(tx, deployment, objects.as_ref()) {
        Ok(read) => Ok(read.map(|(_, bindings)| bindings)),
        Err(Error::Rejected(_)) => Ok(None),
        Err(error) => Err(error),
    }
}

/// Whether this deployment is the stock local preview of its database.
fn preview(tx: &mut Transaction<'_>, deployment: &Deployment) -> Result<bool, Error> {
    if deployment.namespace != NAMESPACE || !present(tx, "local_preview_v1")? {
        return Ok(false);
    }
    Ok(tx
        .query_opt(
            "SELECT 1 FROM flow_native_v1.local_preview_v1 WHERE singleton AND incarnation = $1",
            &[&deployment.incarnation],
        )?
        .is_some())
}

/// The budgets recorded beside the stock preview's plan, with that plan's
/// one revision: the same record SQLite keeps in `preview_budgets`.
fn read_plan_budgets(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
) -> Result<Vec<CatalogWorkspacePlanBudgets>, Error> {
    if !preview(tx, deployment)? {
        return Ok(Vec::new());
    }
    let Some(budgets) = local_preview::read_budgets(tx)? else {
        return Ok(Vec::new());
    };
    // Budgets are recorded only after the one unlinked plan was submitted.
    let revisions = tx.query(
        "SELECT DISTINCT revision FROM flow_native_v1.invocation WHERE run = $1 LIMIT 2",
        &[&RUN],
    )?;
    let [revision] = revisions.as_slice() else {
        return Err(Error::Invariant);
    };
    Ok(vec![CatalogWorkspacePlanBudgets {
        run: RUN.into(),
        revision: revision.try_get(0)?,
        task_ms: budgets.task_ms,
        exchange_ms: budgets.exchange_ms,
        staging_ms: budgets.staging_ms,
    }])
}

fn read_holds(tx: &mut Transaction<'_>) -> Result<Vec<CatalogWorkspaceHold>, Error> {
    let mut holds = Vec::new();
    for row in tx.query(
        "SELECT r.run, r.revision, r.task, r.generation, a.id, r.released, i.state, c.succeeded,
                h.release_generation, h.authority, h.actor, h.reason, h.evidence IS NOT NULL
         FROM flow_native_v1.write_reservation r
         JOIN flow_native_v1.invocation i USING (run, revision, task)
         JOIN flow_native_v1.attempt a
           ON (a.run, a.revision, a.task, a.epoch) = (r.run, r.revision, r.task, r.epoch)
         LEFT JOIN flow_native_v1.acceptance c
           ON (c.run, c.revision, c.task, c.attempt) = (r.run, r.revision, r.task, a.id)
         LEFT JOIN flow_native_v1.write_exclusion_release h ON h.hold_generation = r.generation
         WHERE NOT r.released OR h.hold_generation IS NOT NULL
         ORDER BY r.generation LIMIT $1",
        &[&limit(MAX_WORKSPACE_HOLDS)],
    )? {
        let state: String = row.try_get(6)?;
        let succeeded: Option<bool> = row.try_get(7)?;
        let released: bool = row.try_get(5)?;
        let reason = match (state.as_str(), succeeded) {
            ("held", _) => "prior_dispatch_unresolved",
            ("cancel_held", _) => "cancelled_after_admission",
            ("complete", Some(false)) => "accepted_failure",
            ("active" | "ready" | "retry_waiting" | "deferral_waiting", _) if !released => continue,
            (_, _) if released => "released",
            _ => return Err(Error::Invariant),
        };
        let release = match row.try_get::<_, Option<i64>>(8)? {
            Some(generation) => Some(CatalogWorkspaceHoldRelease {
                generation,
                authority: row.try_get(9)?,
                actor: row.try_get(10)?,
                reason: row.try_get(11)?,
                assessed: row.try_get(12)?,
            }),
            None => None,
        };
        validate(released == release.is_some())?;
        holds.push(CatalogWorkspaceHold {
            generation: row.try_get(3)?,
            invocation: id_at(&row, 0)?,
            attempt: row.try_get(4)?,
            reason,
            release,
            writes: Vec::new(),
        });
    }
    validate(holds.len() <= MAX_WORKSPACE_HOLDS)?;
    for hold in &mut holds {
        let id = &hold.invocation;
        hold.writes = tx
            .query(
                "SELECT kind, name, slice FROM flow_native_v1.declared_write
                 WHERE (run, revision, task) = ($1, $2, $3) ORDER BY kind, name, slice LIMIT 257",
                &[&id.run, &id.revision, &id.task],
            )?
            .iter()
            .map(|row| Ok((row.try_get(0)?, row.try_get(1)?, row.try_get(2)?)))
            .collect::<Result<_, Error>>()?;
        validate(hold.writes.len() <= 256)?;
    }
    Ok(holds)
}

fn read_triggers(tx: &mut Transaction<'_>) -> Result<Vec<CatalogWorkspaceTrigger>, Error> {
    fn entry(
        triggers: &mut BTreeMap<String, CatalogWorkspaceTrigger>,
        key: String,
    ) -> &mut CatalogWorkspaceTrigger {
        triggers
            .entry(key.clone())
            .or_insert_with(|| CatalogWorkspaceTrigger {
                key,
                kind: None,
                target_task: None,
                evaluations: Vec::new(),
            })
    }
    let mut triggers = BTreeMap::new();
    if !present(tx, "trigger_evaluation")? {
        return Ok(Vec::new());
    }
    let mut by_id = BTreeMap::<(String, String), usize>::new();
    let rows = tx.query(
        "SELECT trigger_key, evaluation_id, revision FROM flow_native_v1.trigger_evaluation
         ORDER BY trigger_key, revision LIMIT $1",
        &[&limit(MAX_WORKSPACE_EVALUATIONS)],
    )?;
    validate(rows.len() <= MAX_WORKSPACE_EVALUATIONS)?;
    for row in rows {
        let key: String = row.try_get(0)?;
        let id: String = row.try_get(1)?;
        let trigger = entry(&mut triggers, key.clone());
        by_id.insert((key, id.clone()), trigger.evaluations.len());
        trigger.evaluations.push(CatalogWorkspaceEvaluation {
            id,
            revision: row.try_get(2)?,
            requests: Vec::new(),
        });
    }
    let logical = present(tx, "trigger_logical_run")?;
    let query = if logical {
        "SELECT r.trigger_key, r.evaluation_id, r.request_key, l.run_id
         FROM flow_native_v1.trigger_evaluation_request r
         LEFT JOIN flow_native_v1.trigger_logical_run l USING (trigger_key, request_key)
         ORDER BY r.trigger_key, r.evaluation_id, r.ordinal LIMIT $1"
    } else {
        "SELECT r.trigger_key, r.evaluation_id, r.request_key, NULL::text
         FROM flow_native_v1.trigger_evaluation_request r
         ORDER BY r.trigger_key, r.evaluation_id, r.ordinal LIMIT $1"
    };
    for row in tx.query(query, &[&(MAX_WORKSPACE_EVALUATIONS as i64 * 64 + 1)])? {
        let (key, id): (String, String) = (row.try_get(0)?, row.try_get(1)?);
        let n = *by_id.get(&(key.clone(), id)).ok_or(Error::Invariant)?;
        triggers.get_mut(&key).ok_or(Error::Invariant)?.evaluations[n]
            .requests
            .push((row.try_get(2)?, row.try_get(3)?));
    }
    if present(tx, "daily_schedule_registration")? {
        for row in tx.query(
            "SELECT d.trigger_key, c.task FROM flow_native_v1.daily_schedule_registration d
             JOIN flow_native_v1.catalog_task_cut c ON c.digest = d.target_digest
             ORDER BY d.trigger_key",
            &[],
        )? {
            let trigger = entry(&mut triggers, row.try_get(0)?);
            trigger.kind = Some("schedule");
            trigger.target_task = Some(row.try_get(1)?);
        }
    }
    Ok(triggers.into_values().collect())
}
