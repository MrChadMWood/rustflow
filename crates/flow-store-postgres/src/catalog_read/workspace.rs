//! One PostgreSQL source of a multi-run workspace catalog (R32-M5-02).
//!
//! Every accepted run of one deployment, read in one REPEATABLE READ
//! read-only snapshot: a single consistent cut across all runs. Retained
//! predecessor lists become `declared` edges between exact accepted receipts:
//! the route keeps no parameter names, so DATA inputs and ordering are not
//! distinguished and neither proves a read.
use super::*;
use flow_model::result_bundle::NativeMaterialization;
use flow_store::native_task::{
    CatalogWorkspaceEdge, CatalogWorkspacePartition, CatalogWorkspaceReceipt, CatalogWorkspaceRun,
    CatalogWorkspaceSource, MAX_WORKSPACE_RECEIPTS, MAX_WORKSPACE_RUNS,
};

impl PostgresTasks {
    /// Read every accepted run (bounded; refuses rather than truncates),
    /// its accepted materializations and retained predecessor edges.
    pub fn read_workspace_catalog_source(
        client: &mut Client,
        deployment: &Deployment,
    ) -> Result<CatalogWorkspaceSource, Error> {
        validate(valid_deployment(deployment))?;
        let mut tx = read_transaction(client)?;
        let captured_at = pin(&mut tx, deployment)?;
        let captured_at_ms = u64::try_from(clock_ms(&mut tx)?).map_err(|_| Error::Invariant)?;
        let mut source = read_workspace_at(&mut tx, deployment, captured_at)?;
        source.captured_at_ms = captured_at_ms;
        tx.commit()?;
        Ok(source)
    }
}

fn read_workspace_at(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    captured_at: u64,
) -> Result<CatalogWorkspaceSource, Error> {
    let total: i64 = tx
        .query_one(
            "SELECT count(*) FROM (SELECT 1 FROM flow_native_v1.acceptance LIMIT $1) s",
            &[&(MAX_WORKSPACE_RECEIPTS as i64 + 1)],
        )?
        .try_get(0)?;
    validate(total > 0 && total as usize <= MAX_WORKSPACE_RECEIPTS)?;
    let names = tx
        .query(
            "SELECT DISTINCT run FROM flow_native_v1.acceptance ORDER BY run LIMIT $1",
            &[&(MAX_WORKSPACE_RUNS as i64 + 1)],
        )?
        .iter()
        .map(|row| row.try_get::<_, String>(0))
        .collect::<Result<Vec<_>, _>>()?;
    validate(names.len() <= MAX_WORKSPACE_RUNS && names.iter().all(|run| valid_key(run)))?;
    let mut runs = Vec::with_capacity(names.len());
    let mut partitions = Vec::new();
    for run in names {
        let read = read_at(tx, deployment, &run, &[], captured_at)?;
        let mut receipts = Vec::with_capacity(read.tasks.len());
        for task in read.tasks {
            let c = task.receipt.completion;
            validate(c.fence.deployment == *deployment)?;
            receipts.push(CatalogWorkspaceReceipt {
                invocation: c.fence.invocation,
                attempt: c.fence.attempt,
                epoch: c.fence.epoch,
                commit: c.commit,
                outcome: c.outcome,
                succeeded: c.status == OutcomeStatus::Succeeded,
                worker: c.fence.worker_incarnation,
                attempts: task.attempts,
            });
        }
        let mut tasks: Vec<_> = receipts.iter().map(|r| &r.invocation.task).collect();
        tasks.sort_unstable();
        validate(tasks.windows(2).all(|w| w[0] != w[1]))?;
        for receipt in receipts.iter().filter(|r| r.succeeded) {
            let Some(bundle) = crate::bundle::read_bundle(tx, &receipt.commit, deployment)? else {
                continue;
            };
            validate(bundle.outcome_digest() == receipt.outcome)?;
            for m in NativeMaterialization::from_accepted_bundle(&receipt.commit, &bundle) {
                partitions.push(CatalogWorkspacePartition {
                    asset: None,
                    partition: None,
                    materialization: m.id,
                    commit: m.commit,
                    binding: m.binding,
                    coordinate: m.coordinate,
                    producer: receipt.invocation.clone(),
                    calendar_contract: None,
                });
            }
        }
        runs.push(CatalogWorkspaceRun { run, receipts });
    }
    let mut edges = Vec::new();
    for run in &runs {
        for consumer in run.receipts.iter().filter(|r| r.succeeded) {
            let id = &consumer.invocation;
            let row = tx
                .query_opt(
                    "SELECT predecessors FROM flow_native_v1.invocation
                     WHERE (run, revision, task) = ($1, $2, $3)",
                    &[&id.run, &id.revision, &id.task],
                )?
                .ok_or(Error::Invariant)?;
            let predecessors: Vec<String> = row.try_get(0)?;
            for task in predecessors {
                // An accepted success admitted only after its predecessors
                // succeeded in the same revision.
                let upstream = run
                    .receipts
                    .iter()
                    .find(|r| r.invocation.task == task && r.invocation.revision == id.revision)
                    .filter(|r| r.succeeded)
                    .ok_or(Error::Invariant)?;
                edges.push(CatalogWorkspaceEdge {
                    consumer: id.clone(),
                    consumer_commit: consumer.commit.clone(),
                    input: None,
                    upstream: upstream.invocation.clone(),
                    upstream_commit: upstream.commit.clone(),
                });
            }
        }
    }
    edges.sort_unstable();
    edges.dedup();
    Ok(CatalogWorkspaceSource {
        deployment: deployment.clone(),
        backend: "postgres",
        captured_at_ms: captured_at * 1000,
        runs,
        partitions,
        data_bindings: "retained_predecessors",
        edges,
    })
}
