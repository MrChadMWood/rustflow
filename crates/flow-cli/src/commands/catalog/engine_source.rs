//! The v2 execution store as one workspace catalog source.
//!
//! [`flow_store_api::read::snapshot`] reads the core v2 tables (runs,
//! invocations, edges, attempts, acceptances, outputs) through the one shared
//! reader on either backend; this maps that snapshot onto the existing
//! `rustflow.read/2` projector input, so an engine run renders in the same
//! static generation and web UI as before. Only the source queries changed.
//!
//! Mapping: v2 invocation states settle the public status directly (no
//! re-derivation from predecessors); an accepted attempt is the receipt;
//! named DATA edges between accepted successes are `ordinary_inputs`
//! lineage. A linked run's bound task is a success with no attempt or
//! receipt of its own; `rflow catalog upstream` names the run it is bound
//! from. CONTROL edges stay predecessors only. Declared asset roles
//! (structural columns) are read from each run's stored plan document.
//! Recorded asset materializations (`materialization`) are the
//! materialized outputs, with the keyed version ID of their value and its
//! size, and recorded check results (`check_result`) the checks, with
//! their declared names and severities. The v2 store has no recovery holds
//! or triggers in this source yet: those collections are empty.
//!
//! [`sqlite`] and [`postgres`] let the workspace exports read an engine
//! deployment beside PreviewStore sources: `export-workspace` takes each file in
//! the format it has, and `export-workspace-postgres` reads the deployment a
//! profile pins from whichever schema holds it.
use flow_engine::generation::{Export as GeneratedExport, FlowExports};
use flow_model::native_lifecycle::AttemptReport;
use flow_model::native_task::{Deployment, OutcomeStatus};
use flow_store::native_task::{
    CatalogWorkspaceAttempt, CatalogWorkspaceBinding, CatalogWorkspaceCheck, CatalogWorkspaceEdge,
    CatalogWorkspaceInvocation, CatalogWorkspaceLifecycle, CatalogWorkspacePartition,
    CatalogWorkspaceReceipt, CatalogWorkspaceSource, CatalogWorkspaceStructure,
    CatalogWorkspaceWorker, WorkspaceAttemptState, WorkspaceInvocationState, WorkspaceOutputKind,
};
use flow_store_api::read::{self, Scope, Sessions, Snapshot};
use flow_store_api::{AttemptState, EdgeKind, Intent, InvocationState, StoreError};
use std::collections::BTreeMap;

const UNAVAILABLE: flow_model::Error = flow_model::Error("CATALOG_SELECTION_UNAVAILABLE");
const SOURCE: flow_model::Error = flow_model::Error("CATALOG_SOURCE_FAILED");

/// One read-only snapshot of a whole deployment.
fn deployment_snapshot(store: &mut dyn Sessions) -> Result<Snapshot, flow_model::Error> {
    read::session(store, Intent::Read, |session| {
        read::snapshot(session, Scope::Deployment, MAX_ROWS)
    })
    .map_err(|_| SOURCE)?
    .ok_or(UNAVAILABLE)
}

/// The workspace source of an execution-engine SQLite deployment, or `None`
/// when the file has another format (a PreviewStore store, read by its own
/// reader). The file is identified and read without writing it.
pub(crate) fn sqlite(
    db: &std::path::Path,
) -> Result<Option<CatalogWorkspaceSource>, flow_model::Error> {
    let mut store = match flow_store::v2::SqliteStore::open_read_only(db) {
        Ok(store) => store,
        Err(StoreError::Format { .. }) => return Ok(None),
        Err(_) => return Err(SOURCE),
    };
    source(&deployment_snapshot(&mut store)?, "sqlite").map(Some)
}

/// The workspace source of the execution-engine deployment `deployment` in
/// the PostgreSQL database of `client`, or the client back when that
/// database holds no such engine deployment (the old schema's reader then
/// looks for it). An engine schema the reader may not use is not searched.
#[cfg(unix)]
#[cfg_attr(
    test,
    allow(dead_code, reason = "reached from the installed flow-local exporter")
)]
pub(crate) fn postgres(
    mut client: postgres::Client,
    deployment: &Deployment,
) -> Result<Result<CatalogWorkspaceSource, postgres::Client>, flow_model::Error> {
    use flow_store_api::schema::POSTGRES_SCHEMA;
    let usable: bool = client
        .query_one(
            "SELECT COALESCE(has_schema_privilege(to_regnamespace($1)::oid, 'USAGE'), false)",
            &[&POSTGRES_SCHEMA],
        )
        .and_then(|row| row.try_get(0))
        .map_err(|_| SOURCE)?;
    if !usable {
        return Ok(Err(client));
    }
    let pinned = client
        .query_opt(
            &format!(
                "SELECT namespace, incarnation FROM \"{POSTGRES_SCHEMA}\".deployment \
                 WHERE singleton = 1"
            ),
            &[],
        )
        .map_err(|_| SOURCE)?
        .map(|row| (row.get::<_, String>(0), row.get::<_, String>(1)));
    if pinned.as_ref().is_none_or(|(namespace, incarnation)| {
        *namespace != deployment.namespace || *incarnation != deployment.incarnation
    }) {
        return Ok(Err(client));
    }
    let mut store = flow_store_postgres::v2::PostgresStore::open(client, POSTGRES_SCHEMA)
        .map_err(|_| SOURCE)?;
    let snapshot = deployment_snapshot(&mut store)?;
    // The deployment cannot change between the check and the snapshot
    // unless it was replaced; a replaced deployment is not the pinned one.
    if snapshot.deployment.namespace != deployment.namespace
        || snapshot.deployment.incarnation != deployment.incarnation
    {
        return Err(UNAVAILABLE);
    }
    source(&snapshot, "postgres").map(Ok)
}

/// Rows per table one source may hold; the reader refuses beyond it.
pub(crate) const MAX_ROWS: usize = 1 << 21;

/// What a catalog export of `snapshot` publishes: the runs the flows'
/// `generate.*` overrides leave in the catalog, with the failure class
/// alone for a flow with `failure-text.export: class`
/// ([`flow_engine::generation::FlowExports::view`]), mapped as by
/// [`source`]. With `with_source` (`generate.source-in-exports`) each task
/// keeps its source text, except in a plan revision a run of a flow with
/// `source-in-exports: false` used; without it no task does.
pub(crate) fn export(
    snapshot: &Snapshot,
    backend: &'static str,
    with_source: bool,
) -> Result<CatalogWorkspaceSource, flow_model::Error> {
    let flows = FlowExports::of_documents(&snapshot.flows).map_err(|_| UNAVAILABLE)?;
    let view = flows.view(snapshot, GeneratedExport::Catalog);
    let hidden: std::collections::BTreeSet<&str> = view
        .runs
        .iter()
        .filter(|run| !with_source || flows.of(run.flow.as_deref()).no_source)
        .map(|run| run.revision.as_str())
        .collect();
    let mut source = map(&view, backend)?;
    for task in &mut source.facts.tasks {
        if hidden.contains(task.revision.as_str()) {
            task.source = None;
        }
    }
    Ok(source)
}

/// Map one deployment snapshot; `backend` is `sqlite` or `postgres`. Every
/// run is mapped and no task keeps its source text: the workspace exports
/// that read an engine deployment beside PreviewStore sources apply no flow
/// override ([`export`] does).
pub(crate) fn source(
    snapshot: &Snapshot,
    backend: &'static str,
) -> Result<CatalogWorkspaceSource, flow_model::Error> {
    let mut source = map(snapshot, backend)?;
    for task in &mut source.facts.tasks {
        task.source = None;
    }
    Ok(source)
}

/// Map one deployment snapshot, each task with its source text.
fn map(
    snapshot: &Snapshot,
    backend: &'static str,
) -> Result<CatalogWorkspaceSource, flow_model::Error> {
    let created: BTreeMap<(&str, &str), i64> = snapshot
        .runs
        .iter()
        .map(|r| ((r.run.as_str(), r.revision.as_str()), r.created_at_ms))
        .collect();
    let mut invocations = Vec::with_capacity(snapshot.invocations.len());
    let mut attempts = Vec::with_capacity(snapshot.attempts.len());
    let mut receipts = Vec::with_capacity(snapshot.acceptances.len());
    let mut sorted: Vec<_> = snapshot.invocations.iter().collect();
    sorted.sort_by(|a, b| a.id.cmp(&b.id));
    for (at, row) in sorted.into_iter().enumerate() {
        let (run, task) = (row.id.run.as_str(), row.id.task.as_str());
        let accepted = snapshot
            .acceptance(run, task)
            .filter(|a| a.invocation == row.id);
        let state = match (row.state, accepted) {
            (InvocationState::Succeeded | InvocationState::Failed, Some(_)) => {
                WorkspaceInvocationState::Accepted
            }
            (InvocationState::Failed, None) => WorkspaceInvocationState::Failed,
            // Only a binding settles a success without an acceptance.
            (InvocationState::Succeeded, None) => WorkspaceInvocationState::Bound,
            (InvocationState::Waiting, None) => WorkspaceInvocationState::Waiting,
            (InvocationState::Ready, None) => WorkspaceInvocationState::Eligible,
            (InvocationState::Running, None) => WorkspaceInvocationState::Claimed,
            (InvocationState::Deferred, None) => WorkspaceInvocationState::DeferralWaiting,
            (InvocationState::RetryWait, None) => WorkspaceInvocationState::RetryWaiting,
            (InvocationState::Skipped, None) => WorkspaceInvocationState::Skipped,
            (InvocationState::UpstreamFailed, None) => WorkspaceInvocationState::UpstreamFailed,
            (InvocationState::Cancelled, None) => WorkspaceInvocationState::Cancelled,
            (InvocationState::Held, None) => WorkspaceInvocationState::Held,
            _ => return Err(UNAVAILABLE),
        };
        let retry_max = row
            .retry
            .as_deref()
            .map(|policy| {
                serde_json::from_str::<serde_json::Value>(policy)
                    .ok()
                    .and_then(|p| p["max_retries"].as_i64())
                    .ok_or(UNAVAILABLE)
            })
            .transpose()?;
        invocations.push(CatalogWorkspaceInvocation {
            id: row.id.clone(),
            definition: row.definition.clone(),
            state,
            epoch: row.epoch,
            predecessors: snapshot
                .edges_into(run, task)
                .iter()
                .map(|e| e.predecessor.clone())
                .collect(),
            retry_max,
            submitted_at_ms: created.get(&(run, row.id.revision.as_str())).copied(),
        });
        let tried = snapshot.attempts_of(run, task);
        for (n, a) in tried.iter().enumerate() {
            let is_accepted = accepted.is_some_and(|r| r.attempt == a.id);
            let state = match (a.state, is_accepted) {
                (AttemptState::Succeeded | AttemptState::Failed, true) => {
                    WorkspaceAttemptState::Accepted
                }
                (AttemptState::Failed, false) => WorkspaceAttemptState::RetryFailed,
                (AttemptState::Running, false) => WorkspaceAttemptState::Dispatch,
                (AttemptState::Expired, false) => WorkspaceAttemptState::Expired,
                (AttemptState::Held, false) => WorkspaceAttemptState::Held,
                _ => return Err(UNAVAILABLE),
            };
            // Telemetry only: a malformed report is shown as unrecorded.
            let report = (!a.report.is_empty())
                .then(|| serde_json::from_slice::<AttemptReport>(&a.report).ok())
                .flatten();
            let last = n + 1 == tried.len();
            let retry = state == WorkspaceAttemptState::RetryFailed;
            attempts.push(CatalogWorkspaceAttempt {
                id: a.id.clone(),
                invocation: at,
                epoch: a.epoch,
                worker: a.worker_incarnation.clone(),
                state,
                retry_failed_at_ms: retry.then_some(a.ended_at_ms).flatten(),
                retry_eligible_at_ms: (retry && last && row.state == InvocationState::RetryWait)
                    .then_some(row.not_before_ms),
                lifecycle: CatalogWorkspaceLifecycle {
                    ready_at_ms: None,
                    claimed_at_ms: Some(a.started_at_ms),
                    ended_at_ms: a.ended_at_ms,
                    last_renewed_at_ms: None,
                    renewals: None,
                    // In the projector's ended-as vocabulary.
                    ended_as: match state {
                        WorkspaceAttemptState::Accepted => Some("accepted"),
                        WorkspaceAttemptState::RetryFailed => Some("retry_failed"),
                        WorkspaceAttemptState::Expired => Some("expired"),
                        WorkspaceAttemptState::Held => Some("held"),
                        _ => None,
                    }
                    .map(str::to_owned),
                    reported: Some(report.is_some()),
                    worker_started_at_ms: report.as_ref().and_then(|r| r.started_at_ms),
                    worker_finished_at_ms: report.as_ref().and_then(|r| r.finished_at_ms),
                    cpu_ms: report.as_ref().and_then(|r| r.cpu_ms),
                    peak_rss_bytes: report.as_ref().and_then(|r| r.peak_rss_bytes),
                    failure: report
                        .and_then(|r| r.failure_message)
                        .or_else(|| a.failure_class.clone()),
                },
            });
        }
        if let Some(r) = accepted {
            let attempt = tried
                .iter()
                .find(|a| a.id == r.attempt)
                .ok_or(UNAVAILABLE)?;
            receipts.push(CatalogWorkspaceReceipt {
                invocation: r.invocation.clone(),
                attempt: r.attempt.clone(),
                epoch: r.epoch,
                commit: r.commit.clone(),
                // Keyed: the outcome digest is computed from the values'
                // content digests.
                outcome: snapshot.versions.outcome(&r.outcome),
                succeeded: r.status == OutcomeStatus::Succeeded,
                worker: attempt.worker_incarnation.clone(),
                cutoff_accepted_at_ms: None,
            });
        }
    }
    // Named DATA inputs between accepted successes of the same run.
    let success = |run: &str, task: &str| {
        snapshot
            .acceptance(run, task)
            .filter(|a| a.status == OutcomeStatus::Succeeded)
    };
    let mut edges = Vec::new();
    for e in snapshot.edges.iter().filter(|e| e.kind == EdgeKind::Data) {
        let (Some(consumer), Some(upstream), Some(input)) = (
            success(&e.run, &e.task),
            success(&e.run, &e.predecessor),
            e.parameter.as_ref(),
        ) else {
            continue;
        };
        if consumer.invocation.revision != upstream.invocation.revision {
            return Err(UNAVAILABLE);
        }
        edges.push(CatalogWorkspaceEdge {
            consumer: consumer.invocation.clone(),
            consumer_commit: consumer.commit.clone(),
            input: Some(input.clone()),
            upstream: upstream.invocation.clone(),
            upstream_commit: upstream.commit.clone(),
        });
    }
    edges.sort();
    let (partitions, checks) = asset_records(snapshot)?;
    let source = CatalogWorkspaceSource {
        deployment: Deployment {
            namespace: snapshot.deployment.namespace.clone(),
            incarnation: snapshot.deployment.incarnation.clone(),
        },
        backend,
        captured_at_ms: u64::try_from(snapshot.read_at_ms).map_err(|_| UNAVAILABLE)?,
        lifecycle: true,
        workers: snapshot
            .workers
            .iter()
            .map(|w| CatalogWorkspaceWorker {
                incarnation: w.incarnation.clone(),
                logical_id: w.logical_id.clone(),
                host: Some(w.host.clone()),
                slot: None,
                slots: None,
                registered_at_ms: Some(w.registered_at_ms),
            })
            .collect(),
        invocations,
        attempts,
        receipts,
        partitions,
        checks,
        edges,
        data_bindings: "ordinary_inputs",
        holds: Vec::new(),
        triggers: Vec::new(),
        trigger_runs: BTreeMap::new(),
        plan_budgets: Vec::new(),
        structures: structures(snapshot)?,
        run_flows: snapshot
            .runs
            .iter()
            .filter_map(|r| r.flow.clone().map(|flow| (r.run.clone(), flow)))
            .collect(),
        facts: super::plan_facts::facts(snapshot)?,
    };
    if !source.validate() {
        return Err(UNAVAILABLE);
    }
    Ok(source)
}

/// The recorded materializations and check results of the snapshot.
fn asset_records(
    snapshot: &Snapshot,
) -> Result<(Vec<CatalogWorkspacePartition>, Vec<CatalogWorkspaceCheck>), flow_model::Error> {
    use flow_model::result_bundle::CheckSeverity as Declared;
    use flow_store_api::{CheckSeverity, CheckVerdict};
    let namespace = snapshot.deployment.namespace.as_str();
    let producer = |run: &str, task: &str| {
        snapshot
            .acceptance(run, task)
            .map(|a| a.invocation.clone())
            .ok_or(UNAVAILABLE)
    };
    let mut partitions = Vec::with_capacity(snapshot.materializations.len());
    for m in &snapshot.materializations {
        // Accepted empty evidence is coverage, never a value.
        let empty = m.coverage == flow_store_api::partitions::Coverage::Empty;
        partitions.push(CatalogWorkspacePartition {
            asset: Some(m.asset.clone()),
            partition: m.partition.clone(),
            kind: if empty {
                WorkspaceOutputKind::CompletedEmpty
            } else {
                WorkspaceOutputKind::Materialized
            },
            materialization: flow_engine::assets::materialization_id(
                namespace,
                &m.commit,
                &m.asset,
                m.partition.as_deref(),
            ),
            commit: m.commit.clone(),
            binding: m.asset.clone(),
            coordinate: m.slot.clone(),
            producer: producer(&m.run, &m.task)?,
            // Keyed, never the content digest.
            version: (!empty).then(|| snapshot.versions.id(&m.digest)),
            bytes: if empty {
                None
            } else {
                Some(u64::try_from(m.size).map_err(|_| UNAVAILABLE)?)
            },
            calendar_contract: None,
        });
    }
    let mut checks = Vec::with_capacity(snapshot.check_results.len());
    for c in &snapshot.check_results {
        checks.push(CatalogWorkspaceCheck {
            commit: c.commit.clone(),
            evaluator: producer(&c.run, &c.task)?,
            contract: flow_engine::assets::check_contract(&c.task, &c.check, &c.asset),
            materialization: flow_engine::assets::materialization_id(
                namespace,
                &c.commit,
                &c.asset,
                c.partition.as_deref(),
            ),
            verdict: match c.verdict {
                CheckVerdict::Pass => "pass",
                CheckVerdict::Fail => "fail",
                CheckVerdict::Error => "error",
                CheckVerdict::NotRun => "not_run",
            },
            name: Some(c.check.clone()),
            severity: Some(match c.severity {
                CheckSeverity::Error => Declared::Error,
                CheckSeverity::Warn => Declared::Warn,
            }),
        });
    }
    if partitions.len() > flow_store::native_task::MAX_WORKSPACE_OUTPUTS
        || checks.len() > flow_store::native_task::MAX_WORKSPACE_OUTPUTS
    {
        return Err(UNAVAILABLE);
    }
    Ok((partitions, checks))
}

/// Declared asset roles, bindings, descriptions, owners and tags of every
/// stored plan in the snapshot, sorted by (asset, revision). A plan without
/// structure adds nothing.
fn structures(snapshot: &Snapshot) -> Result<Vec<CatalogWorkspaceStructure>, flow_model::Error> {
    #[derive(serde::Deserialize)]
    struct Document {
        #[serde(default)]
        structure: flow_engine::structure::Structure,
    }
    let mut out = Vec::new();
    for (revision, document) in &snapshot.plans {
        let structure = serde_json::from_slice::<Document>(document)
            .map_err(|_| UNAVAILABLE)?
            .structure;
        for (asset, declared) in &structure.assets {
            let mut bound = Vec::new();
            for (task, bindings) in &structure.bindings {
                for binding in bindings.iter().filter(|b| &b.asset == asset) {
                    bound.push(CatalogWorkspaceBinding {
                        task: task.clone(),
                        parameter: binding.parameter.clone(),
                        uses: binding.uses.clone(),
                        uses_origin: binding.uses_origin.as_str(),
                    });
                }
            }
            out.push(CatalogWorkspaceStructure {
                asset: asset.clone(),
                revision: revision.clone(),
                roles: declared.roles.clone(),
                bound,
                description: declared.description.clone(),
                owners: declared
                    .owners
                    .iter()
                    .map(|owner| (owner.name.clone(), owner.kind.clone()))
                    .collect(),
                tags: declared
                    .tags
                    .iter()
                    .map(|tag| (tag.key.clone(), tag.value.clone()))
                    .collect(),
            });
        }
    }
    out.sort_by(|a, b| (&a.asset, &a.revision).cmp(&(&b.asset, &b.revision)));
    Ok(out)
}
