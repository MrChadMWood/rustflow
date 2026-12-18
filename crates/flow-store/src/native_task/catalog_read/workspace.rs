//! One native source of a multi-run workspace catalog (R32-M5-02 / M5-04).
//!
//! Every accepted run, its accepted materializations (with the human asset and
//! partition keys the route retained) and its retained DATA bindings are read
//! in one read-only SQLite snapshot. Nothing here is scheduling authority:
//! supplied bindings do not prove reads, and absent evidence is not settlement.
use super::*;
use flow_model::result_bundle::NativeMaterialization;
use serde::Serialize;

/// Bounded discovery: refuse rather than truncate.
pub const MAX_WORKSPACE_RUNS: usize = 16;
pub const MAX_WORKSPACE_RECEIPTS: usize = 256;

#[derive(Debug, Serialize)]
pub struct CatalogWorkspaceReceipt {
    pub invocation: InvocationId,
    pub attempt: String,
    pub epoch: i64,
    pub commit: String,
    pub outcome: String,
    pub succeeded: bool,
    /// Worker incarnation in the accepted attempt's fence.
    pub worker: String,
    /// Every retained attempt for the invocation, in epoch order.
    pub attempts: Vec<(String, String)>,
}

#[derive(Debug, Serialize)]
pub struct CatalogWorkspaceRun {
    pub run: String,
    pub receipts: Vec<CatalogWorkspaceReceipt>,
}

/// One accepted materialization. `asset`/`partition` are the human keys the
/// native route retained; `None` asset means only the native binding is known,
/// and `None` partition with a known asset means the whole (unpartitioned) asset.
#[derive(Debug, Serialize)]
pub struct CatalogWorkspacePartition {
    pub asset: Option<String>,
    pub partition: Option<String>,
    pub materialization: String,
    pub commit: String,
    pub binding: String,
    pub coordinate: String,
    pub producer: InvocationId,
    /// Calendar contract of a civil-day partition dimension, when retained.
    pub calendar_contract: Option<String>,
}

/// One retained edge between two accepted receipts of the same run.
/// `input` names the DATA parameter, or is `None` for a retained predecessor
/// whose kind (DATA input or ordering) the route did not keep.
#[derive(Debug, Serialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct CatalogWorkspaceEdge {
    pub consumer: InvocationId,
    pub consumer_commit: String,
    pub input: Option<String>,
    pub upstream: InvocationId,
    pub upstream_commit: String,
}

#[derive(Debug, Serialize)]
pub struct CatalogWorkspaceSource {
    pub deployment: Deployment,
    /// Native store kind: `sqlite` or `postgres`.
    pub backend: &'static str,
    /// Read time (Unix milliseconds); excluded from the evidence cut.
    pub captured_at_ms: u64,
    pub runs: Vec<CatalogWorkspaceRun>,
    pub partitions: Vec<CatalogWorkspacePartition>,
    pub edges: Vec<CatalogWorkspaceEdge>,
    /// Which retained route supplied the edges, or `not-retained`.
    pub data_bindings: &'static str,
}

impl CatalogWorkspaceSource {
    fn receipt(&self, run: &str, task: &str) -> Option<&CatalogWorkspaceReceipt> {
        self.runs
            .iter()
            .find(|r| r.run == run)?
            .receipts
            .iter()
            .find(|r| r.invocation.task == task)
    }

    fn edge(
        &self,
        consumer: &Completion,
        input: &str,
        upstream: &Completion,
    ) -> Result<CatalogWorkspaceEdge> {
        let (c, u) = (&consumer.fence.invocation, &upstream.fence.invocation);
        // Both endpoints must be the selected accepted successes of one run.
        let accepted = |id: &InvocationId, commit: &str| {
            self.receipt(&id.run, &id.task)
                .is_some_and(|r| r.succeeded && r.commit == commit && &r.invocation == id)
        };
        require(
            c.run == u.run
                && c.revision == u.revision
                && c != u
                && valid_key(input)
                && accepted(c, &consumer.commit)
                && accepted(u, &upstream.commit),
        )?;
        Ok(CatalogWorkspaceEdge {
            consumer: c.clone(),
            consumer_commit: consumer.commit.clone(),
            input: Some(input.into()),
            upstream: u.clone(),
            upstream_commit: upstream.commit.clone(),
        })
    }

    fn label(
        &mut self,
        materialization: &str,
        asset: &str,
        partition: Option<String>,
        calendar_contract: Option<&str>,
    ) -> Result<()> {
        let row = self
            .partitions
            .iter_mut()
            .find(|row| row.materialization == materialization)
            .ok_or(CommandError::Format)?;
        // A second, different label for one materialization is contradictory.
        require(row.asset.is_none() || row.asset.as_deref() == Some(asset))?;
        row.asset = Some(asset.into());
        row.partition = partition;
        row.calendar_contract = calendar_contract.map(Into::into);
        Ok(())
    }
}

impl SqliteTaskStore {
    /// Read one workspace catalog source in a single read-only snapshot.
    /// Run discovery uses the `accepted (run, revision, task)` index; every
    /// accepted bundle is projected, and route-retained names label rows.
    pub fn read_workspace_catalog_source(&self) -> Result<CatalogWorkspaceSource> {
        require(self.conn.is_readonly(rusqlite::MAIN_DB)?)?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let source = self.read_workspace_catalog_at(&tx)?;
        tx.commit()?;
        Ok(source)
    }

    fn read_workspace_catalog_at(
        &self,
        tx: &rusqlite::Transaction<'_>,
    ) -> Result<CatalogWorkspaceSource> {
        let namespace = &self.deployment.namespace;
        let captured_at_ms = u64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_err(|_| CommandError::Format)?
                .as_millis(),
        )
        .map_err(|_| CommandError::Format)?;
        let captured_at = captured_at_ms / 1000;
        let total: i64 = tx.query_row(
            "SELECT count(*) FROM (SELECT 1 FROM accepted LIMIT ?1)",
            [MAX_WORKSPACE_RECEIPTS as i64 + 1],
            |row| row.get(0),
        )?;
        require(total > 0 && total as usize <= MAX_WORKSPACE_RECEIPTS)?;
        let names = tx
            .prepare("SELECT DISTINCT run FROM accepted ORDER BY run LIMIT ?1")?
            .query_map([MAX_WORKSPACE_RUNS as i64 + 1], |row| {
                row.get::<_, String>(0)
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        require(names.len() <= MAX_WORKSPACE_RUNS && names.iter().all(|run| valid_key(run)))?;
        let mut runs = Vec::with_capacity(names.len());
        for run in names {
            let read = self.read_accepted_catalog_at(tx, &run, &[], captured_at)?;
            let mut receipts = Vec::with_capacity(read.tasks.len());
            for task in read.tasks {
                let completion = task.receipt.completion;
                require(completion.fence.deployment == self.deployment)?;
                receipts.push(CatalogWorkspaceReceipt {
                    invocation: completion.fence.invocation,
                    attempt: completion.fence.attempt,
                    epoch: completion.fence.epoch,
                    commit: completion.commit,
                    outcome: completion.outcome,
                    succeeded: completion.status == OutcomeStatus::Succeeded,
                    worker: completion.fence.worker_incarnation,
                    attempts: task.attempts,
                });
            }
            // Task entities are (run, task); a second accepted revision of the
            // same task in one run would make that identity ambiguous.
            let mut tasks: Vec<_> = receipts.iter().map(|r| &r.invocation.task).collect();
            tasks.sort_unstable();
            require(tasks.windows(2).all(|w| w[0] != w[1]))?;
            runs.push(CatalogWorkspaceRun { run, receipts });
        }
        let mut partitions = Vec::new();
        for receipt in runs.iter().flat_map(|run| &run.receipts) {
            if !receipt.succeeded {
                continue;
            }
            let Some(bundle) = Self::read_bundle_at(tx, namespace, &receipt.commit)? else {
                continue;
            };
            require(bundle.outcome_digest() == receipt.outcome)?;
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
        let mut source = CatalogWorkspaceSource {
            deployment: self.deployment.clone(),
            backend: "sqlite",
            captured_at_ms,
            runs,
            partitions,
            edges: Vec::new(),
            data_bindings: "not_retained",
        };
        let mut edges = Vec::new();
        if let Some(evidence) = mapped_window_sink::catalog_two_day(tx, &self.deployment)? {
            source.data_bindings = "mapped_window_sink";
            let pin = &evidence.requested_coverage;
            if let Some(accepted) = &evidence.accepted_coverage {
                for (day, m) in pin.days.iter().zip(&accepted.days) {
                    let key = format!("civil-day:{}", day.day_start_local_seconds);
                    source.label(
                        &m.id,
                        &pin.civil_asset,
                        Some(key),
                        Some(&pin.calendar_contract_id),
                    )?;
                }
                source.label(
                    &accepted.unpartitioned.id,
                    &pin.unpartitioned_asset,
                    None,
                    None,
                )?;
                let consumer = &accepted.receipt.completion;
                for (input, upstream) in &evidence.inputs {
                    // An accepted sink consumed every bound input.
                    let upstream = upstream.as_ref().ok_or(CommandError::Format)?;
                    edges.push(source.edge(consumer, input, upstream)?);
                }
            }
        } else if let Some(assets) = preview_materialization::catalog_dag_assets(tx)? {
            source.data_bindings = "materialization_dag";
            for asset in assets {
                let report = preview_materialization::inspect(tx, &self.deployment, &asset)?;
                let Some(m) = report.materialization else {
                    continue;
                };
                source.label(&m.id, &asset, None, None)?;
                for input in report.supplied_inputs.into_iter().flatten() {
                    let completion = |task: &str, commit: &str| -> Result<Completion> {
                        let receipt = lookup(tx, namespace, commit)?.ok_or(CommandError::Format)?;
                        require(receipt.completion.fence.invocation.task == task)?;
                        Ok(receipt.completion)
                    };
                    let consumer = completion(&input.consumer, &input.consumer_commit)?;
                    let upstream = completion(&input.upstream, &input.upstream_commit)?;
                    edges.push(source.edge(&consumer, &input.input, &upstream)?);
                }
            }
        } else if source.runs.iter().any(|run| run.run == local_preview::RUN) {
            // The local preview route retains one canonical keyword-to-producer
            // map per invocation. A route that keeps no such map (or refuses
            // this passive read) leaves DATA bindings unevaluated, never guessed.
            match Self::read_preview_with_inputs(tx, None, now(tx)?) {
                Ok(read) => {
                    if let Some(inputs) = read.inputs {
                        source.data_bindings = "ordinary_inputs";
                        for (consumer, map) in inputs {
                            let Some(c) = source.receipt(local_preview::RUN, &consumer) else {
                                continue;
                            };
                            if !c.succeeded {
                                continue;
                            }
                            let c =
                                lookup(tx, namespace, &c.commit)?.ok_or(CommandError::Format)?;
                            for (input, producer) in map {
                                let u = source
                                    .receipt(local_preview::RUN, &producer)
                                    .ok_or(CommandError::Format)?;
                                let u = lookup(tx, namespace, &u.commit)?
                                    .ok_or(CommandError::Format)?;
                                edges.push(source.edge(&c.completion, &input, &u.completion)?);
                            }
                        }
                    }
                }
                Err(CommandError::Rejected(_)) => {}
                Err(error) => return Err(error),
            }
        }
        edges.sort_unstable();
        edges.dedup();
        source.edges = edges;
        Ok(source)
    }
}

#[cfg(test)]
mod tests;
