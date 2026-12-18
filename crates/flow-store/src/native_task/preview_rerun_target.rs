//! Create and verify a linked SQLite preview execution without touching the parent store.

use super::{
    local_preview::{NamedRerunBackend, PreviewRerun},
    preview_retry::{validate_request, verify_pins},
    *,
};
use flow_model::{
    identity::blob_digest,
    preview_submission::{PreviewSubmission, validate_preview_plan},
};

// Match native_task.sql. This also bounds decoding when SQL checks were bypassed.
const MAX_LINK_BYTES: usize = 1_048_576;

impl SqliteTaskStore {
    /// Atomically create the selected graph, retained-input link and deployment marker.
    /// The caller must have planned from an exact, read-only parent snapshot.
    /// This operation does not read the parent, dispatch tasks, or allow replay.
    pub fn submit_local_preview_rerun(&mut self, plan: &PreviewRerun) -> Result<()> {
        plan.validate()?;
        require(sqlite_source(plan))?;
        require(plan.parent != self.deployment)?;
        let invocations = plan.invocations()?;
        let tasks = submissions(plan, &invocations, &self.deployment)?;
        let bytes = serde_json::to_vec(plan).map_err(|_| Rejection::Invalid)?;
        require(bytes.len() <= MAX_LINK_BYTES)?;
        let digest = blob_digest(&bytes);

        self.write(|tx, deployment| {
            super::local_preview::require_fresh(tx)?;
            for task in tasks {
                Self::prepare_bound_submission(
                    task.invocation,
                    None,
                    task.predecessors,
                    None,
                    None,
                    // An object link pins each task's exact retry policy
                    // (fixed or bounded budget) on its fresh target graph.
                    if plan.objects.is_some() {
                        Some(placement::CompletionPin::FreshPreview(task.retry))
                    } else {
                        task.retry.map(placement::CompletionPin::PreviewRetry)
                    },
                )?(tx, deployment)?;
            }
            if tx.execute(
                "UPDATE deployment SET preview_rerun_digest = ?1
                 WHERE singleton = 1 AND preview_rerun_digest IS NULL",
                [&digest],
            )? != 1
                || tx.execute("INSERT INTO preview_rerun_link VALUES (1, ?1)", [&bytes])? != 1
            {
                return Err(CommandError::Format);
            }
            Ok(())
        })
    }

    /// Read history from one passive snapshot, including on an inactive restore.
    /// A link is returned only if it still reconstructs the exact target graph.
    pub fn local_preview_rerun_link(&self) -> Result<Option<PreviewRerun>> {
        let tx = self.conn.unchecked_transaction()?;
        let link = read_validated_link(&tx)?;
        tx.commit()?;
        Ok(link)
    }

    /// Verify the active attached target, its retained link for the exact parent
    /// revision, and its current ordinary task state in one passive snapshot.
    /// Does not open the parent, verify source bytes, or grant dispatch authority.
    pub fn verify_local_preview_linked_resume(
        &self,
        parent_revision: &str,
    ) -> Result<PreviewRerun> {
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let link = read_validated_link(&tx)?.ok_or(Rejection::Conflict)?;
        if link.parent_revision != parent_revision {
            return Err(Rejection::Conflict.into());
        }
        if Self::read_local_preview(&tx)?.1.len() != link.tasks.len() {
            return Err(CommandError::Format);
        }
        tx.commit()?;
        Ok(link)
    }
}

/// Read the bounded, structurally validated link in the caller's snapshot.
/// A missing row means ordinary history only when the independent marker is NULL.
pub(super) fn read_link(tx: &Connection) -> Result<Option<PreviewRerun>> {
    let kind: Option<String> = tx
        .query_row(
            "SELECT type FROM main.sqlite_schema WHERE name = 'preview_rerun_link'",
            [],
            |row| row.get(0),
        )
        .optional()?;
    if kind.as_deref() != Some("table") {
        return Err(CommandError::Format);
    }

    // Bound the marker even if SQL checks were bypassed. An invalid non-NULL
    // value must not be mistaken for the ordinary (unlinked) route.
    let marker: Option<String> = tx.query_row(
        "SELECT CASE WHEN preview_rerun_digest IS NULL THEN NULL
                     WHEN typeof(preview_rerun_digest) = 'text'
                          AND length(CAST(preview_rerun_digest AS BLOB)) = 71
                     THEN preview_rerun_digest ELSE '' END
         FROM main.deployment WHERE singleton = 1",
        [],
        |row| row.get(0),
    )?;

    // Filter oversized or non-BLOB values in SQL, before exposing payload bytes.
    let mut stmt = tx.prepare(
        "SELECT singleton, CASE WHEN typeof(plan) = 'blob' AND length(plan) BETWEEN 1 AND ?1
                           THEN plan END FROM main.preview_rerun_link LIMIT 2",
    )?;
    let mut rows = stmt.query([MAX_LINK_BYTES as i64])?;
    let Some(row) = rows.next()? else {
        return if marker.is_none() {
            Ok(None)
        } else {
            Err(CommandError::Format)
        };
    };
    if row.get::<_, i64>(0)? != 1 {
        return Err(CommandError::Format);
    }
    let bytes = row
        .get_ref(1)?
        .as_blob()
        .map_err(|_| CommandError::Format)?;
    if marker.as_deref() != Some(blob_digest(bytes).as_str()) {
        return Err(CommandError::Format);
    }
    let link: PreviewRerun = serde_json::from_slice(bytes).map_err(|_| CommandError::Format)?;
    link.validate().map_err(|_| CommandError::Format)?;
    if !sqlite_source(&link) {
        return Err(CommandError::Format);
    }
    // Reject duplicate map keys, ignored fields, and noncanonical encodings.
    if serde_json::to_vec(&link).map_err(|_| CommandError::Format)? != bytes
        || rows.next()?.is_some()
    {
        return Err(CommandError::Format);
    }
    Ok(Some(link))
}

fn sqlite_source(link: &PreviewRerun) -> bool {
    link.named_input
        .as_ref()
        .is_none_or(|pin| pin.backend() == NamedRerunBackend::Sqlite)
}

pub(super) fn validate_history(conn: &Connection) -> Result<()> {
    read_validated_link(conn).map(|_| ())
}

pub(super) fn read_validated_link(tx: &Connection) -> Result<Option<PreviewRerun>> {
    super::keyed_children::attachment(tx)?;
    let Some(link) = read_link(tx)? else {
        return Ok(None);
    };
    validate_link_graph(tx, &link)?;
    Ok(Some(link))
}

pub(super) fn validate_link_graph(tx: &Connection, link: &PreviewRerun) -> Result<()> {
    let (deployment, parent_is_target): (Deployment, bool) = tx.query_row(
        "SELECT namespace, incarnation, incarnation = ?1 OR EXISTS (
             SELECT 1 FROM deployment_history WHERE incarnation = ?1)
         FROM deployment WHERE singleton = 1",
        [&link.parent.incarnation],
        |row| {
            Ok((
                Deployment {
                    namespace: row.get(0)?,
                    incarnation: row.get(1)?,
                },
                row.get(2)?,
            ))
        },
    )?;
    let invocations = link.invocations().map_err(|_| CommandError::Format)?;
    let tasks = submissions(link, &invocations, &deployment).map_err(|_| CommandError::Format)?;
    let count: u32 = tx.query_row(
        "SELECT count(*) FROM (SELECT 1 FROM invocation LIMIT ?1)",
        [tasks.len() as u32 + 1],
        |row| row.get(0),
    )?;
    if parent_is_target || count as usize != tasks.len() {
        return Err(CommandError::Format);
    }
    // Reject incompatible routes and bound fields before verify_pins reads them.
    // The graph check is deliberately independent of attempts/outcome progress.
    let incompatible: bool = tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM placement_policy)
             OR EXISTS (SELECT 1 FROM preview_object_plan)
             OR EXISTS (SELECT 1 FROM declared_write)
             OR EXISTS (SELECT 1 FROM write_reservation)
             OR EXISTS (SELECT 1 FROM invocation WHERE
                 length(CAST(definition AS BLOB)) != 71 OR length(CAST(inputs AS BLOB)) != 71
                 OR length(CAST(output_contract AS BLOB)) != 71
                 OR length(CAST(predecessors AS BLOB)) > 8385
                 OR placement IS NOT NULL OR scope_count != 0 OR gated_dispatch != 0
                 OR required_outputs IS NOT NULL OR capture_contract IS NOT NULL
                 OR consumption_contract IS NOT NULL OR protected_binding IS NOT NULL
                 OR protected_consumption IS NOT NULL OR gated_recipe IS NOT NULL
                 OR once_only != 0 OR combined_plan IS NOT NULL)",
        [],
        |row| row.get(0),
    )?;
    if incompatible {
        return Err(CommandError::Format);
    }
    for task in tasks {
        verify_pins(tx, task.invocation, task.predecessors, task.retry, None)
            .map_err(|_| CommandError::Format)?;
    }
    if link.named_input.is_some() {
        super::preview_recovery::check_ordinary_graph(tx, false, false, false)?;
        super::ordinary_deferral::refuse_present(tx)?;
        if super::executable_origin::present(tx)?
            || super::named_returns::local_graph(tx)?
            || tx.query_row(
                "SELECT ordinary_input_bindings IS NOT NULL
                    OR EXISTS (SELECT 1 FROM attempt WHERE epoch <> 1 OR named_input IS NOT NULL)
                    OR EXISTS (SELECT 1 FROM accepted WHERE named_input IS NOT NULL OR named_bundle = 1)
                 FROM deployment WHERE singleton = 1",
                [],
                |row| row.get::<_, bool>(0),
            )?
        {
            return Err(CommandError::Format);
        }
    }
    Ok(())
}

fn submissions<'a>(
    plan: &'a PreviewRerun,
    invocations: &'a [Invocation],
    deployment: &Deployment,
) -> Result<Vec<PreviewSubmission<'a>>> {
    require(
        (if plan.owned_capture().is_some() {
            deployment.namespace == local_preview::NAMESPACE
        } else {
            plan.parent.namespace == deployment.namespace
        }) && invocations.len() == plan.tasks.len(),
    )?;
    let mut tasks = Vec::with_capacity(invocations.len());
    for (invocation, task) in invocations.iter().zip(&plan.tasks) {
        require(invocation.id.task == task.name && invocation.id.revision != plan.parent_revision)?;
        if plan.objects.is_none() {
            validate_request(deployment, invocation, task.retry)?;
        }
        tasks.push(PreviewSubmission {
            invocation,
            predecessors: &task.predecessors,
            retry: task.retry,
        });
    }
    validate_preview_plan(&tasks)?;
    Ok(tasks)
}

#[cfg(test)]
mod tests;
