//! Recovery for the installed, unconfigured Linux preview only.
//!
//! Recovery requires the current SQLite schema. Linked targets must retain
//! both the deployment's link digest and the matching link row so that recovery
//! cannot silently skip inherited references.

use super::{
    local_preview::{
        MAX_ARTIFACT_BYTES, NAMESPACE, TaskState, preview_artifact, preview_value_artifact,
    },
    preview_rerun_target::read_validated_link,
    restore, *,
};
use crate::native_artifacts::LocalArtifacts;
use flow_model::artifact_ref::ArtifactRef;
use std::{collections::BTreeSet, time::Instant};

impl SqliteTaskStore {
    /// Read the current attached authority and active flag for a supported
    /// preview. This validates metadata, not the availability of artifact bytes.
    pub fn local_preview_recovery_status(&self) -> Result<(Deployment, bool)> {
        let tx = self.conn.unchecked_transaction()?;
        let active = check_authority(&tx, &self.deployment, &self.deployment.incarnation)?;
        validate_preview(&tx)?;
        tx.commit()?;
        Ok((self.deployment.clone(), active))
    }

    /// Fence the expected active preview file. Does not stop workers or undo
    /// external effects, and does not require access to the artifact store.
    pub fn deactivate_local_preview(&mut self, expected: &str) -> Result<Deployment> {
        self.write(|tx, deployment| {
            check_authority(tx, deployment, expected)?;
            validate_preview(tx)?;
            tx.execute("UPDATE deployment SET active = 0 WHERE singleton = 1", [])?;
            Ok(deployment.clone())
        })
    }

    /// Publish a verified inactive metadata copy without overwriting an existing
    /// target. The target's parent and the local CAS must be trusted. The CAS is
    /// not copied; referenced objects must remain immutable and retained.
    pub fn copy_local_preview(
        source: &Path,
        target: &Path,
        expected: &str,
        cas: Option<&LocalArtifacts>,
    ) -> Result<Deployment> {
        let source = Self::open_read_only(source)?;
        let snapshot = source.conn.unchecked_transaction()?;
        require_inactive(&snapshot, &source.deployment, expected)?;
        restore::copy_snapshot(snapshot, target, |copy| {
            validate_inactive(copy, &source.deployment, expected, cas)?;
            // A leftover journal is not part of this copy. Do not publish a
            // fresh main file beside a pre-existing SQLite sidecar.
            for suffix in ["-wal", "-shm", "-journal"] {
                let mut name = target.as_os_str().to_owned();
                name.push(suffix);
                match std::fs::symlink_metadata(name) {
                    Ok(_) => return Err(Rejection::Conflict.into()),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
                    Err(error) => return Err(CommandError::Io(error)),
                }
            }
            Ok(source.deployment.clone())
        })
    }

    /// Verify an expected inactive preview and all required artifact bytes
    /// without changing authority. This is not an activation grant.
    pub fn validate_local_preview_restore(
        &mut self,
        expected: &str,
        cas: Option<&LocalArtifacts>,
    ) -> Result<Deployment> {
        let tx = self.conn.transaction()?;
        validate_inactive(&tx, &self.deployment, expected, cas)?;
        tx.commit()?;
        Ok(self.deployment.clone())
    }

    /// Activate under a new incarnation after revalidating the expected
    /// inactive preview and required bytes with exclusive writer authority.
    /// The caller must keep the trusted CAS immutable and exclude it from
    /// collection. Existing handles remain fenced; reopen after success.
    pub fn activate_local_preview_restore(
        &mut self,
        expected: &str,
        cas: Option<&LocalArtifacts>,
    ) -> Result<Deployment> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Exclusive)?;
        validate_inactive(&tx, &self.deployment, expected, cas)?;
        let deployment = restore::activate(&tx, NAMESPACE)?;
        tx.commit()?;
        Ok(deployment)
    }
}

fn check_authority(conn: &Connection, attached: &Deployment, expected: &str) -> Result<bool> {
    if attached.namespace != NAMESPACE || attached.incarnation != expected {
        return Err(Rejection::Conflict.into());
    }
    let active: Option<bool> = conn.query_row(
        "SELECT active FROM deployment WHERE singleton = 1 AND namespace = ?1 AND incarnation = ?2",
        params![NAMESPACE, expected],
        |row| row.get(0),
    ).optional()?;
    let active = active.ok_or(Rejection::Conflict)?;
    if conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM preview_placement) OR EXISTS (SELECT 1 FROM placement_policy)",
        [],
        |row| row.get::<_, bool>(0),
    )? {
        return Err(Rejection::Conflict.into());
    }
    Ok(active)
}

fn require_inactive(conn: &Connection, attached: &Deployment, expected: &str) -> Result<()> {
    if check_authority(conn, attached, expected)? {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

fn validate_inactive(
    conn: &Connection,
    attached: &Deployment,
    expected: &str,
    cas: Option<&LocalArtifacts>,
) -> Result<()> {
    require_inactive(conn, attached, expected)?;
    let references = validate_preview(conn)?;
    if !references.is_empty() {
        let cas = cas.ok_or(CommandError::Artifact(flow_model::Error(
            "ARTIFACT_UNAVAILABLE",
        )))?;
        let deadline = Instant::now() + Duration::from_secs(30);
        for reference in references {
            cas.read_verified(&reference, MAX_ARTIFACT_BYTES, deadline)
                .map_err(CommandError::Artifact)?;
        }
    }
    Ok(())
}

fn validate_preview(conn: &Connection) -> Result<Vec<ArtifactRef>> {
    let app: i32 = conn.pragma_query_value(None, "application_id", |row| row.get(0))?;
    let version: i32 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if (app, version) != (APPLICATION_ID, FORMAT_VERSION) {
        return Err(CommandError::Format);
    }
    restore::validate_schema(conn)?;
    let (_, tasks) = read_unconfigured_graph(conn)?;
    if tasks.is_empty() {
        return Err(Rejection::Conflict.into());
    }
    restore::validate_history(conn)?;
    let mut history_keys = conn.prepare(
        "SELECT incarnation FROM deployment_history
         UNION ALL SELECT incarnation FROM worker
         UNION ALL SELECT logical_id FROM worker
         UNION ALL SELECT id FROM attempt",
    )?;
    let mut rows = history_keys.query([])?;
    while let Some(row) = rows.next()? {
        if !valid_key(row.get_ref(0)?.as_str().map_err(|_| CommandError::Format)?) {
            return Err(CommandError::Format);
        }
    }
    let mut references = Vec::new();
    for task in &tasks {
        if let TaskState::Succeeded { bundle, .. } = &task.state
            && let Some(reference) = preview_artifact(bundle)
        {
            references.push(reference.clone());
        }
    }
    if let Some(link) = read_validated_link(conn)? {
        // All retained predecessors are evidence, even when only a control
        // edge needs their success. Recomputed receipts are history only.
        for task in link.tasks {
            for retained in task.retained.into_values() {
                if let Some(reference) = preview_value_artifact(&retained.value)
                    && !references.contains(&reference)
                {
                    references.push(reference);
                }
            }
        }
    }
    Ok(references)
}

/// Shared metadata checks for unconfigured preview recovery and retained
/// environment attribution; neither reads source files nor artifact bytes.
pub(super) fn read_unconfigured_graph(
    conn: &Connection,
) -> Result<(Option<String>, Vec<super::local_preview::TaskSnapshot>)> {
    let invalid: bool =
        conn.query_row(include_str!("preview_recovery.sql"), [], |row| row.get(0))?;
    if invalid {
        return Err(CommandError::Format);
    }
    let (revision, tasks) = SqliteTaskStore::read_local_preview(conn)?;
    // Check that every predecessor exists and precedes its consumer in some
    // topological ordering, regardless of the order of row keys.
    let mut visited = BTreeSet::new();
    while visited.len() < tasks.len() {
        let before = visited.len();
        for task in &tasks {
            if task
                .predecessors
                .iter()
                .all(|key| visited.contains(key.as_str()))
            {
                visited.insert(task.name.as_str());
            }
        }
        if visited.len() == before {
            return Err(CommandError::Format);
        }
    }
    Ok((revision, tasks))
}

#[cfg(test)]
mod tests;
