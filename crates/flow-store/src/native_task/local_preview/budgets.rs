//! The ordinary plan's separately configured task, exchange and staging
//! budgets, recorded once beside the plan so source-free inspection and a
//! restored store see the values the runner enforces. The plan revision
//! already pins them; this record only makes them readable without source.

use super::*;
use flow_model::preview_submission::PreviewBudgets;

impl SqliteTaskStore {
    /// Record the budgets of the submitted ordinary plan. An exact replay is
    /// accepted; a different value for the same plan is a conflict.
    pub fn record_local_preview_budgets(
        &mut self,
        revision: &str,
        budgets: PreviewBudgets,
    ) -> Result<()> {
        require(budgets.is_valid() && self.deployment.namespace == NAMESPACE)?;
        self.write(|tx, _| {
            let submitted: bool = tx.query_row(
                "SELECT EXISTS (SELECT 1 FROM invocation WHERE run = ?1 AND revision = ?2)",
                params![RUN, revision],
                |row| row.get(0),
            )?;
            if !submitted {
                return Err(Rejection::Conflict.into());
            }
            match read(tx)? {
                Some((stored_revision, stored)) => {
                    if stored_revision == revision && stored == budgets {
                        Ok(())
                    } else {
                        Err(Rejection::Conflict.into())
                    }
                }
                None => {
                    tx.execute(
                        "INSERT INTO preview_budgets (singleton, revision, task_ms, exchange_ms, staging_ms)
                         VALUES (1, ?1, ?2, ?3, ?4)",
                        params![revision, budgets.task_ms, budgets.exchange_ms, budgets.staging_ms],
                    )?;
                    Ok(())
                }
            }
        })
    }

    /// The recorded plan budgets, if the plan configured any.
    pub fn local_preview_budgets(&self) -> Result<Option<PreviewBudgets>> {
        let tx = self.conn.unchecked_transaction()?;
        let budgets = read(&tx)?.map(|(_, budgets)| budgets);
        tx.commit()?;
        Ok(budgets)
    }
}

fn read(tx: &Connection) -> Result<Option<(String, PreviewBudgets)>> {
    let row = tx
        .query_row(
            "SELECT revision, task_ms, exchange_ms, staging_ms FROM preview_budgets",
            [],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    PreviewBudgets {
                        task_ms: row.get(1)?,
                        exchange_ms: row.get(2)?,
                        staging_ms: row.get(3)?,
                    },
                ))
            },
        )
        .optional()?;
    if let Some((_, budgets)) = &row {
        require(budgets.is_valid())?;
    }
    Ok(row)
}
