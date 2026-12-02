//! An exact, bounded accepted-run selection, not an execution-state catalogue.
use super::*;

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
        require(
            valid_key(run)
                && assets.len() <= 4
                && (assets.is_empty() || run == preview_materialization::RUN),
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
        let selection = self.read_accepted_catalog_at(&tx, run, assets, captured_at)?;
        tx.commit()?;
        Ok(selection)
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
        })
    }
}
