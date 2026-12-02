//! An exact, bounded accepted-run selection, not an execution-state catalogue.
use super::*;
use flow_model::native_history::OutcomeBatch;

pub const MAX_CATALOG_BATCHES: usize = 8;

pub struct CatalogAcceptedTask {
    pub receipt: Receipt,
    pub attempts: Vec<(String, String)>,
}

pub struct CatalogAcceptedRun {
    pub deployment: Deployment,
    pub captured_at: u64,
    pub tasks: Vec<CatalogAcceptedTask>,
    /// Exact named preview materializations requested by the caller. No object
    /// bytes, locations, completed-empty evidence or declared-only assets.
    pub assets: Vec<(String, String)>,
    pub archives: Vec<OutcomeBatch>,
}

impl SqliteTaskStore {
    /// Read accepted tasks, their attempts and explicitly selected named assets
    /// under one SQLite read transaction. Refuse rather than truncate. The
    /// run-prefix unique index on accepted and the attempt PK bound discovery.
    pub fn read_accepted_catalog_run(
        &self,
        run: &str,
        assets: &[String],
    ) -> Result<CatalogAcceptedRun> {
        self.read_accepted_catalog_run_with_batches(run, assets, &[])
    }

    /// Explicit same-run batches only. Never use the batch IDs as a cursor or
    /// infer completeness from their presence. The caller must verify the
    /// external bytes against these SQL pins before publishing them.
    pub fn read_accepted_catalog_run_with_batches(
        &self,
        run: &str,
        assets: &[String],
        batches: &[String],
    ) -> Result<CatalogAcceptedRun> {
        require(
            valid_key(run)
                && assets.len() <= 4
                && (assets.is_empty() || run == preview_materialization::RUN),
        )?;
        require(
            batches.len() <= MAX_CATALOG_BATCHES
                && batches.iter().all(|id| valid_digest(id))
                && batches.windows(2).all(|ids| ids[0] < ids[1]),
        )?;
        require(
            assets
                .iter()
                .all(|key| local_preview::valid_preview_asset_key(key)),
        )?;
        let tx = self.conn.unchecked_transaction()?;
        // First read fixes the snapshot and verifies the loaded deployment is
        // still current. Never use a separately read header as a cut.
        require_active(&tx, &self.deployment)?;
        let captured_at = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| CommandError::Format)?
            .as_secs();
        let mut selection = self.read_accepted_catalog_at(&tx, run, assets, captured_at)?;
        self.read_catalog_batches_at(&tx, &mut selection, batches)?;
        tx.commit()?;
        Ok(selection)
    }

    pub(super) fn read_catalog_batches_at(
        &self,
        tx: &Connection,
        selection: &mut CatalogAcceptedRun,
        ids: &[String],
    ) -> Result<()> {
        let receipts: std::collections::BTreeMap<_, _> = selection
            .tasks
            .iter()
            .map(|task| {
                let c = &task.receipt.completion;
                (c.commit.as_str(), c)
            })
            .collect();
        let mut seen = std::collections::BTreeSet::new();
        let mut batches = Vec::new();
        for id in ids {
            let batch = outbox::load_batch(tx, &selection.deployment.namespace, id)?
                .ok_or(Rejection::Conflict)?;
            require(batch.manifest.is_some())?;
            for e in &batch.events {
                let c = receipts
                    .get(e.event_id.as_str())
                    .ok_or(Rejection::Conflict)?;
                require(
                    e.invocation == c.fence.invocation
                        && e.epoch == c.fence.epoch
                        && e.succeeded == (c.status == OutcomeStatus::Succeeded)
                        && e.outcome_digest == c.outcome
                        && seen.insert(e.event_id.clone()),
                )?;
            }
            batches.push(batch);
        }
        selection.archives = batches;
        Ok(())
    }

    pub(super) fn read_accepted_catalog_at(
        &self,
        tx: &Connection,
        run: &str,
        assets: &[String],
        captured_at: u64,
    ) -> Result<CatalogAcceptedRun> {
        const LIMIT: usize = 64;
        let commits = tx
            .prepare(
                "SELECT commit_id FROM accepted WHERE run = ?1 ORDER BY revision, task LIMIT 65",
            )?
            .query_map([run], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        require(!commits.is_empty() && commits.len() <= LIMIT)?;
        let mut tasks = Vec::new();
        let mut total = 0;
        for commit in &commits {
            let receipt =
                lookup(tx, &self.deployment.namespace, commit)?.ok_or(CommandError::Format)?;
            let fence = &receipt.completion.fence;
            let id = &fence.invocation;
            let attempts = tx.prepare("SELECT id, state, epoch FROM attempt WHERE (run, revision, task) = (?1, ?2, ?3) ORDER BY epoch LIMIT 65")?
                .query_map(params![id.run, id.revision, id.task], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, i64>(2)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            total += attempts.len();
            require(total <= LIMIT)?;
            if attempts.iter().any(|(id, _, _)| !valid_key(id))
                || attempts.last().is_none_or(|(key, state, epoch)| {
                    key != &fence.attempt || state != "accepted" || *epoch != fence.epoch
                })
            {
                return Err(CommandError::Format);
            }
            let attempts = attempts
                .into_iter()
                .map(|(key, state, _)| {
                    let status = if key == fence.attempt {
                        if receipt.completion.status == OutcomeStatus::Succeeded {
                            "accepted success"
                        } else {
                            "accepted failure"
                        }
                        .to_owned()
                    } else {
                        state
                    };
                    (key, status)
                })
                .collect();
            tasks.push(CatalogAcceptedTask { receipt, attempts });
        }
        let mut named = Vec::new();
        for asset in assets {
            let report = preview_materialization::inspect(tx, &self.deployment, asset)?;
            let evidence = report
                .materialization
                .as_ref()
                .or_else(|| report.materializations.as_ref()?.get(asset))
                .or_else(|| report.mixed_outputs.as_ref()?.materialized.get(asset))
                .ok_or(Rejection::Conflict)?;
            // Join by native acceptance identity, not workflow or asset label.
            require(commits.contains(&evidence.commit))?;
            named.push((asset.clone(), evidence.id.clone()));
        }
        Ok(CatalogAcceptedRun {
            deployment: self.deployment.clone(),
            captured_at,
            tasks,
            assets: named,
            archives: Vec::new(),
        })
    }
}
