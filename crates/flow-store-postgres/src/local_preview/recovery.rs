//! Installed local recovery for an unconfigured, dedicated preview database.
//!
//! Load a complete offline dump, including the preview's mode marker, linked
//! manifest (if any), indexes and outbox trigger. Restore refuses missing
//! objects; it does not repair a partial load or modify the local artifact root.

use super::*;
use flow_model::artifact_ref::ArtifactRef;
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::local_preview::{MAX_ARTIFACT_BYTES, preview_value_artifact},
};
use std::time::{Duration, Instant};

impl PostgresTasks {
    /// Report the exact identity and active bit of an unconfigured preview.
    /// This is not validation of the retained history or the artifact root.
    pub fn local_preview_recovery_status(client: &mut Client) -> Result<(Deployment, bool), Error> {
        let mut tx = read_transaction(client)?;
        let status = recovery_identity(&mut tx)?;
        tx.commit()?;
        Ok(status)
    }

    /// Fence the source before taking an offline dump. A live attempt becomes
    /// held, not stopped. Ready work and known-failure retry schedules remain.
    /// This is idempotent for the exact inactive incarnation.
    pub fn deactivate_local_preview(
        client: &mut Client,
        expected: &str,
    ) -> Result<Deployment, Error> {
        let mut tx = transaction(client)?;
        let (source, active) = lock_preview(&mut tx, expected)?;
        recovery_history(&mut tx, &source, active)?;
        if active {
            tx.batch_execute(
                "UPDATE flow_native_v1.attempt SET state = 'held' WHERE state = 'active';
                 UPDATE flow_native_v1.invocation SET state = 'held' WHERE state = 'active';
                 UPDATE flow_native_v1.deployment SET active = false WHERE singleton;",
            )?;
        }
        tx.commit()?;
        Ok(source)
    }

    /// Validate an already-inactive copy loaded by the operator, including
    /// its required local objects. No state is changed; keep the copy isolated.
    pub fn validate_local_preview_restore(
        client: &mut Client,
        expected: &str,
        cas: Option<&LocalArtifacts>,
    ) -> Result<Deployment, Error> {
        validate(valid_key(expected))?;
        let mut tx = read_transaction(client)?;
        let (copied, active) = recovery_identity(&mut tx)?;
        require_inactive(&copied, expected, active)?;
        verify_objects(recovery_history(&mut tx, &copied, false)?, cas)?;
        tx.commit()?;
        Ok(copied)
    }

    /// Revalidate and activate the isolated copy under a random new identity.
    /// The operator must keep the old source inactive, choose one authoritative
    /// copy and prevent changes or collection of required local CAS objects
    /// through activation and retention. A commit error may be ambiguous;
    /// inspect status before exposing the database or retrying.
    pub fn activate_local_preview_restore(
        client: &mut Client,
        expected: &str,
        cas: Option<&LocalArtifacts>,
    ) -> Result<Deployment, Error> {
        let mut tx = transaction(client)?;
        let (copied, active) = lock_preview(&mut tx, expected)?;
        require_inactive(&copied, expected, active)?;
        // The deployment lock excludes native writers through commit. CAS
        // durability/immutability is a separate operator-owned boundary.
        verify_objects(recovery_history(&mut tx, &copied, false)?, cas)?;
        let incarnation: String = tx
            .query_one("SELECT pg_catalog.gen_random_uuid()::text", &[])?
            .try_get(0)?;
        if tx.execute(
            "INSERT INTO flow_native_v1.deployment_incarnation (id) VALUES ($1)
             ON CONFLICT DO NOTHING",
            &[&incarnation],
        )? != 1
            || tx.execute(
                "UPDATE flow_native_v1.local_preview_v1 SET incarnation = $1
                 WHERE singleton AND incarnation = $2",
                &[&incarnation, &copied.incarnation],
            )? != 1
            || tx.execute(
                "UPDATE flow_native_v1.deployment SET incarnation = $1, active = true
                 WHERE singleton AND NOT active AND incarnation = $2",
                &[&incarnation, &copied.incarnation],
            )? != 1
        {
            return Err(Rejection::Conflict.into());
        }
        let fresh = Deployment {
            incarnation,
            ..copied
        };
        // Also exclude an accidental collision with a linked parent identity.
        rerun_target::read_validated_link(&mut tx)?;
        tx.commit()?;
        Ok(fresh)
    }
}

fn recovery_identity(tx: &mut Transaction<'_>) -> Result<(Deployment, bool), Error> {
    require_preview_server(tx)?;
    let status = preview_identity(tx)?;
    let head = placement::read_head_state(tx)?;
    if ordered_consumption::present(tx)?
        || head.installed_preview
        || head.revision.is_some()
        || ordinary_object::blocks_restore(tx)?
    {
        return Err(Error::UnsupportedFormat);
    }
    Ok(status)
}

fn lock_preview(tx: &mut Transaction<'_>, expected: &str) -> Result<(Deployment, bool), Error> {
    validate(valid_key(expected))?;
    // Check the deployment again after taking the lock: a configuration or
    // another operator could have committed while the lock was contended.
    let (deployment, _) = recovery_identity(tx)?;
    if deployment.incarnation != expected {
        return Err(Rejection::Inactive.into());
    }
    let active = restore::lock_deployment(tx, &deployment)?;
    let current = recovery_identity(tx)?;
    if current != (deployment.clone(), active) {
        return Err(Rejection::Inactive.into());
    }
    Ok(current)
}

fn require_inactive(copied: &Deployment, expected: &str, active: bool) -> Result<(), Error> {
    if copied.incarnation != expected {
        return Err(Rejection::Inactive.into());
    }
    if active {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

fn recovery_history(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    active: bool,
) -> Result<BTreeMap<String, ArtifactRef>, Error> {
    if !tx
        .query_one(include_str!("recovery.sql"), &[&active])?
        .try_get::<_, bool>(0)?
    {
        return Err(Error::Invariant);
    }
    restore::validate_task_history(tx, deployment)?;
    let tasks = read_tasks(tx, deployment, None)?;
    if tasks.is_empty() {
        return Err(Error::Invariant);
    }
    let mut refs = BTreeMap::new();
    for task in tasks {
        if let TaskState::Succeeded { bundle, .. } = &task.state
            && let Some(reference) = preview_artifact(bundle)
        {
            remember(&mut refs, reference.clone())?;
        }
    }
    if let Some(link) = rerun_target::read_validated_link(tx)? {
        // Recomputed results bind historical pins but are not target inputs.
        for retained in link
            .tasks
            .into_iter()
            .flat_map(|task| task.retained.into_values())
        {
            if retained.value.is_object() {
                let reference = preview_value_artifact(&retained.value).ok_or(Error::Invariant)?;
                remember(&mut refs, reference)?;
            }
        }
    }
    Ok(refs)
}

fn remember(refs: &mut BTreeMap<String, ArtifactRef>, reference: ArtifactRef) -> Result<(), Error> {
    if refs
        .insert(reference.blob_digest().to_owned(), reference.clone())
        .is_some_and(|previous| previous != reference)
    {
        return Err(Error::Invariant);
    }
    Ok(())
}

fn verify_objects(
    refs: BTreeMap<String, ArtifactRef>,
    cas: Option<&LocalArtifacts>,
) -> Result<(), Error> {
    let deadline = Instant::now() + Duration::from_secs(5);
    for reference in refs.values() {
        cas.ok_or(Error::Artifact(flow_model::Error("ARTIFACT_ROOT_REQUIRED")))?
            .verify_durable(reference, MAX_ARTIFACT_BYTES, deadline)
            .map_err(Error::Artifact)?;
    }
    Ok(())
}
