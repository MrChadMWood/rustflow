//! Installed recovery for dedicated preview databases. Unconfigured and
//! configured scalar graphs, stock local-CAS JSON cuts (configured or not) and
//! stock named JSON cuts can be activated under a fresh incarnation. Linked
//! JSON and scalar cutoff graphs support passive validation, and owned scalar
//! graphs passive rekey. Settled or waiting checkpoint graphs can be rekeyed
//! passively and, without an absolute cutoff, activated.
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
use std::{
    io,
    time::{Duration, Instant},
};

mod checkpoint_history;
mod linked_json;
mod named_json;
mod owned_scalar;
mod placed_json;
mod scalar_cutoff;

#[derive(PartialEq, Eq)]
struct Preview {
    deployment: Deployment,
    active: bool,
    placed: Option<i64>,
    owned: bool,
    cutoff: bool,
    linked_json: bool,
    checkpoint: bool,
    named_json: bool,
    managed_json: bool,
    /// Accepted bytes live in a configured versioned S3 bucket, not the CAS.
    s3: bool,
}

/// Where restore verification reads the retained object bytes: the trusted
/// local CAS, or a trusted reader of the exact versions in the configured
/// versioned bucket. Both check exact identity, length and digest; neither
/// decodes an object.
#[derive(Clone, Copy)]
pub enum RetainedObjects<'a> {
    Local(Option<&'a LocalArtifacts>),
    VersionedS3(&'a dyn Fn(&ArtifactRef, u64, Instant) -> Result<(), flow_model::Error>),
}

impl Preview {
    /// A stock local-CAS JSON cut, configured or not, or a configured scalar
    /// cut, whose activation needs its complete placement and object proof
    /// rather than the unconfigured scalar recovery history.
    fn json_cut(&self) -> bool {
        self.managed_json
            || (self.placed.is_some()
                && !(self.named_json
                    || self.checkpoint
                    || self.owned
                    || self.cutoff
                    || self.linked_json))
    }

    /// A settled or waiting scalar checkpoint cut without an absolute cutoff.
    /// Its waiting continuation is claimed afresh under the new incarnation.
    fn checkpoint_cut(&self) -> bool {
        self.checkpoint && !self.cutoff
    }

    fn passive_only(&self) -> bool {
        self.placed.is_some()
            || self.managed_json
            || self.cutoff
            || self.linked_json
            || self.checkpoint
            || self.named_json
    }

    fn validate_history(
        &self,
        tx: &mut Transaction<'_>,
    ) -> Result<BTreeMap<String, ArtifactRef>, Error> {
        if self.owned {
            owned_scalar::read(tx, &self.deployment, self.active)?;
            Ok(BTreeMap::new())
        } else if self.named_json {
            let cut = if let Some(head) = self.placed {
                named_json::read_placed(tx, &self.deployment, head, self.active)?
            } else {
                named_json::read(tx, &self.deployment, self.active)?
            };
            Ok(cut.references)
        } else if self.checkpoint {
            checkpoint_history::read(tx, &self.deployment, self.active)?;
            Ok(BTreeMap::new())
        } else if self.json_cut() {
            placed_json::validate_settled(tx, &self.deployment, self.placed)
        } else if self.cutoff {
            scalar_cutoff::validate_settled(tx, &self.deployment)?;
            Ok(BTreeMap::new())
        } else if self.linked_json {
            linked_json::validate_settled(tx, &self.deployment)
        } else {
            recovery_history(tx, &self.deployment, self.active)
        }
    }
}

impl PostgresTasks {
    /// Give a quarantined, already-inactive offline copy a fresh identity.
    /// Connect to the loaded copy, and keep its required immutable CAS bytes
    /// retained from verification through publication and subsequent custody.
    pub fn stage_local_preview_copy(
        client: &mut Client,
        expected: &str,
        cas: Option<&LocalArtifacts>,
    ) -> Result<Deployment, Error> {
        if let Some(cas) = cas {
            return stage_named_json_copy(client, expected, cas);
        }
        let mut tx = transaction(client)?;
        let preview = lock_preview(&mut tx, expected)?;
        require_inactive(&preview.deployment, expected, preview.active)?;
        if !preview.checkpoint && !preview.owned {
            return Err(Error::UnsupportedFormat);
        }
        preview.validate_history(&mut tx)?;
        let fresh = rekey_preview(&mut tx, preview.deployment, false)?;
        if preview.owned {
            owned_scalar::read(&mut tx, &fresh, false)?;
        } else {
            checkpoint_history::read(&mut tx, &fresh, false)?;
        }
        tx.commit()?;
        Ok(fresh)
    }

    /// Report the exact identity and active bit. For passive-only routes this
    /// checks the settled metadata, without reading the artifact root.
    pub fn local_preview_recovery_status(client: &mut Client) -> Result<(Deployment, bool), Error> {
        let mut tx = read_transaction(client)?;
        if let Some(status) = super::preprovision::status(&mut tx)? {
            tx.commit()?;
            return Ok(status);
        }
        let preview = recovery_identity(&mut tx)?;
        if preview.passive_only() {
            preview.validate_history(&mut tx)?;
        }
        tx.commit()?;
        Ok((preview.deployment, preview.active))
    }

    /// Fence the source before taking an offline dump. A live attempt becomes
    /// held, not stopped. Ready work and known-failure retry schedules remain.
    /// Passive-only routes require settled history instead. This is
    /// idempotent for the exact inactive incarnation.
    pub fn deactivate_local_preview(
        client: &mut Client,
        expected: &str,
    ) -> Result<Deployment, Error> {
        let mut tx = transaction(client)?;
        let source = lock_preview(&mut tx, expected)?;
        source.validate_history(&mut tx)?;
        if !source.passive_only() && source.active {
            tx.batch_execute(
                "UPDATE flow_native_v1.attempt SET state = 'held' WHERE state = 'active';
                 UPDATE flow_native_v1.invocation SET state = 'held' WHERE state = 'active';",
            )?;
        }
        if source.active {
            tx.execute(
                "UPDATE flow_native_v1.deployment SET active = false WHERE singleton",
                &[],
            )?;
        }
        tx.commit()?;
        Ok(source.deployment)
    }

    /// Validate an already-inactive copy loaded by the operator, including
    /// its required local objects. No state is changed; keep the copy isolated.
    pub fn validate_local_preview_restore(
        client: &mut Client,
        expected: &str,
        cas: Option<&LocalArtifacts>,
    ) -> Result<Deployment, Error> {
        Self::validate_retained_restore(client, expected, RetainedObjects::Local(cas))
    }

    /// Validate an inactive copy whose objects are read from the given store.
    pub fn validate_retained_restore(
        client: &mut Client,
        expected: &str,
        objects: RetainedObjects<'_>,
    ) -> Result<Deployment, Error> {
        validate(valid_key(expected))?;
        let mut tx = read_transaction(client)?;
        let copied = recovery_identity(&mut tx)?;
        require_inactive(&copied.deployment, expected, copied.active)?;
        // An unfenced restored copy must be deactivated first.
        require_inactive(
            &copied.deployment,
            expected,
            deployment_activity(&mut tx)?.0,
        )?;
        let references = copied.validate_history(&mut tx)?;
        tx.commit()?;
        // Validation proves the pinned bytes for the captured inactive cut.
        // It is not an activation grant and does not hold SQL open during CAS reads.
        if copied.placed.is_some() || copied.linked_json || copied.named_json || copied.managed_json
        {
            verify_retained(&references, copied.s3, objects)?;
        } else {
            verify_objects(references, local_only(copied.s3, objects)?)?;
        }
        Ok(copied.deployment)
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
        Self::activate_retained_restore(client, expected, RetainedObjects::Local(cas))
    }

    /// Activate an inactive copy after verifying its objects in the given store.
    pub fn activate_retained_restore(
        client: &mut Client,
        expected: &str,
        objects: RetainedObjects<'_>,
    ) -> Result<Deployment, Error> {
        let mut tx = transaction(client)?;
        let preview = lock_preview(&mut tx, expected)?;
        if preview.json_cut() || preview.named_json || preview.checkpoint_cut() {
            require_inactive(&preview.deployment, expected, preview.active)?;
            // Hold the deployment lock while proving the exact retained
            // bytes, so no native writer can change the cut being activated.
            verify_retained(&preview.validate_history(&mut tx)?, preview.s3, objects)?;
            let mut activated = preview;
            activated.deployment = rekey_preview(&mut tx, activated.deployment, true)?;
            activated.active = true;
            // The fresh authority reads the same history, attributed to the
            // incarnations that admitted it.
            activated.validate_history(&mut tx)?;
            tx.commit()?;
            return Ok(activated.deployment);
        }
        if preview.passive_only() {
            return Err(Error::UnsupportedFormat);
        }
        let copied = preview.deployment;
        require_inactive(&copied, expected, preview.active)?;
        // The deployment lock excludes native writers through commit. CAS
        // durability/immutability is a separate operator-owned boundary.
        verify_objects(
            recovery_history(&mut tx, &copied, false)?,
            local_only(preview.s3, objects)?,
        )?;
        let fresh = rekey_preview(&mut tx, copied, true)?;
        // Also exclude an accidental collision with a linked parent identity.
        rerun_target::read_validated_link(&mut tx)?;
        tx.commit()?;
        Ok(fresh)
    }
}

fn stage_named_json_copy(
    client: &mut Client,
    expected: &str,
    cas: &LocalArtifacts,
) -> Result<Deployment, Error> {
    validate(valid_key(expected))?;
    let mut tx = read_transaction(client)?;
    let preview = recovery_identity(&mut tx)?;
    require_inactive(&preview.deployment, expected, preview.active)?;
    require_inactive(
        &preview.deployment,
        expected,
        deployment_activity(&mut tx)?.0,
    )?;
    if !preview.named_json || preview.placed.is_some() {
        return Err(Error::UnsupportedFormat);
    }
    let cut = named_json::read(&mut tx, &preview.deployment, false)?;
    validate(cut.origin == preview.deployment)?;
    tx.commit()?;
    verify_json_objects(&cut.references, Some(cas))?;

    let mut tx = transaction(client)?;
    let locked = lock_preview(&mut tx, expected)?;
    if locked != preview || named_json::read(&mut tx, &locked.deployment, false)? != cut {
        return Err(Rejection::Conflict.into());
    }
    let fresh = rekey_preview(&mut tx, locked.deployment, false)?;
    if named_json::read(&mut tx, &fresh, false)? != cut {
        return Err(Error::Invariant);
    }
    tx.commit()?;
    Ok(fresh)
}

fn passive_origin(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    active: bool,
) -> Result<Deployment, Error> {
    let incarnations = tx.query(
        "SELECT id FROM flow_native_v1.deployment_incarnation ORDER BY (id <> $1) LIMIT 3",
        &[&deployment.incarnation],
    )?;
    let original = match incarnations.as_slice() {
        [current] if current.try_get::<_, &str>(0)? == deployment.incarnation => current,
        [current, prior] if !active && current.try_get::<_, &str>(0)? == deployment.incarnation => {
            prior
        }
        _ => return Err(Error::Invariant),
    };
    let origin = Deployment {
        namespace: deployment.namespace.clone(),
        incarnation: original.try_get(0)?,
    };
    validate(valid_deployment(&origin))?;
    Ok(origin)
}

fn rekey_preview(
    tx: &mut Transaction<'_>,
    copied: Deployment,
    activate: bool,
) -> Result<Deployment, Error> {
    let incarnation: String = tx
        .query_one("SELECT pg_catalog.gen_random_uuid()::text", &[])?
        .try_get(0)?;
    if tx.execute(
        "INSERT INTO flow_native_v1.deployment_incarnation (id)
             SELECT $1 WHERE $2 OR (SELECT count(*) FROM flow_native_v1.deployment_incarnation) = 1
             ON CONFLICT DO NOTHING",
        &[&incarnation, &activate],
    )? != 1
        || tx.execute(
            "UPDATE flow_native_v1.local_preview_v1 SET incarnation = $1
                 WHERE singleton AND incarnation = $2",
            &[&incarnation, &copied.incarnation],
        )? != 1
        || tx.execute(
            concat!(
                "UPDATE flow_native_v1.deployment SET incarnation = $1, active = $3,
                        physical_binding = CASE WHEN $3 THEN ",
                physical_binding!(),
                " ELSE physical_binding END
                  WHERE singleton AND NOT active AND incarnation = $2"
            ),
            &[&incarnation, &copied.incarnation, &activate],
        )? != 1
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(Deployment {
        incarnation,
        ..copied
    })
}

fn recovery_identity(tx: &mut Transaction<'_>) -> Result<Preview, Error> {
    require_preview_server(tx)?;
    let (deployment, active) = preview_identity(tx)?;
    let head = placement::read_head_state(tx)?;
    let placed = head
        .preview_revision()
        .map_err(|_| Error::UnsupportedFormat)?;
    let cutoff = has_cutoff_evidence(tx)?;
    let checkpoint = ordinary_deferral::has_evidence(tx)?;
    let named_json = stock_named::present(tx)?;
    if outbox::local_history_bound(tx)?
        || ordered_consumption::present(tx)?
        || has_ordinary_loss_recovery(tx)?
        || predecessors::has_controls(tx)?
        || (cutoff && (placed.is_some() || rerun_target::check_link_presence(tx)?))
        || (checkpoint && (rerun_target::check_link_presence(tx)? || ordinary_object::exists(tx)?))
        || (named_json && (cutoff || checkpoint))
        || (head.owned_domains && (cutoff || checkpoint || named_json))
        // Owned managed-object graphs have no exercised passive copy route.
        // Trusted pickle and packaged custom codecs are verified by digest
        // like JSON; recovery never decodes or imports them.
        || (head.owned_domains && ordinary_object::exists(tx)?)
    {
        return Err(Error::UnsupportedFormat);
    }
    // Accepted bytes in a configured versioned bucket restore only through the
    // stock managed or configured object cut, verified against exact versions.
    let s3 = ordinary_object::has_configured_s3(tx, &deployment)?;
    if s3 && (cutoff || checkpoint || named_json || head.owned_domains) {
        return Err(Error::UnsupportedFormat);
    }
    let linked_json =
        placed.is_none() && rerun_target::read_link(tx)?.is_some_and(|link| link.objects.is_some());
    let managed_json =
        placed.is_none() && !linked_json && !named_json && ordinary_object::exists(tx)?;
    if managed_json && (cutoff || checkpoint || rerun_target::check_link_presence(tx)?) {
        return Err(Error::UnsupportedFormat);
    }
    Ok(Preview {
        deployment,
        active,
        placed,
        owned: head.owned_domains,
        cutoff,
        linked_json,
        checkpoint,
        named_json,
        managed_json,
        s3,
    })
}

fn lock_preview(tx: &mut Transaction<'_>, expected: &str) -> Result<Preview, Error> {
    validate(valid_key(expected))?;
    // Check the deployment again after taking the lock: a configuration or
    // another operator could have committed while the lock was contended.
    let observed = recovery_identity(tx)?;
    if observed.deployment.incarnation != expected {
        return Err(Rejection::Inactive.into());
    }
    // Recovery commands act on the stored flag. A physically unbound restore
    // is inactive for every command, but still needs explicit deactivation
    // (which holds its copied live attempts) before validation or activation.
    let flag = restore::lock_deployment_flag(tx, &observed.deployment)?;
    let mut current = recovery_identity(tx)?;
    if current != observed {
        return Err(Rejection::Inactive.into());
    }
    current.active = flag;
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
        .query_one(include_str!("recovery.sql"), &[&active, &false, &false])?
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

pub(super) use checkpoint_history::read as read_checkpoint_history;
pub(super) use named_json::read_tasks as read_named_history;
pub(super) use owned_scalar::read as read_owned_history;

pub(crate) fn validate_inactive_named_link_metadata(
    tx: &mut Transaction<'_>,
    target: &Deployment,
) -> Result<(), Error> {
    let preview = recovery_identity(tx)?;
    validate(preview.deployment == *target && !preview.active && preview.linked_json)?;
    validate(rerun_target::read_link(tx)?.is_some_and(|link| link.named_input.is_some()))?;
    linked_json::validate_settled(tx, target)?;
    Ok(())
}

pub(crate) fn validate_inactive_placed_named_metadata(
    tx: &mut Transaction<'_>,
    target: &Deployment,
) -> Result<(), Error> {
    let preview = recovery_identity(tx)?;
    validate(preview.deployment == *target && !preview.active && preview.named_json)?;
    named_json::read_placed(
        tx,
        target,
        preview.placed.ok_or(Rejection::Conflict)?,
        false,
    )?;
    Ok(())
}

pub(crate) fn read_passive_named_ancestry_at(
    tx: &mut Transaction<'_>,
    copy: &Deployment,
    origin_incarnation: &str,
    root: &InvocationId,
    attempt: &str,
    run: &flow_store::native_task::CatalogAcceptedRun,
) -> Result<flow_store::native_task::OrdinaryAncestry, Error> {
    let preview = recovery_identity(tx)?;
    validate(preview.deployment == *copy && !preview.active && preview.named_json)?;
    let cut = named_json::read(tx, copy, false)?;
    validate(cut.origin.incarnation == origin_incarnation && cut.origin != *copy)?;
    cut.project_ancestry(copy, root, attempt, run)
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

fn verify_json_objects(
    references: &BTreeMap<String, ArtifactRef>,
    cas: Option<&LocalArtifacts>,
) -> Result<(), Error> {
    verify_retained(references, false, RetainedObjects::Local(cas))
}

/// Read every retained reference from the store that holds it. A local cut
/// never reads S3 and an S3 cut never reads the local CAS.
fn verify_retained(
    references: &BTreeMap<String, ArtifactRef>,
    s3: bool,
    objects: RetainedObjects<'_>,
) -> Result<(), Error> {
    if s3 != matches!(objects, RetainedObjects::VersionedS3(_)) {
        return Err(Error::Artifact(flow_model::Error("OBJECT_STORE_MISMATCH")));
    }
    let deadline = Instant::now() + Duration::from_secs(30);
    for reference in references.values() {
        match objects {
            RetainedObjects::Local(cas) if !s3 => cas
                .ok_or(Error::Artifact(flow_model::Error("ARTIFACT_ROOT_REQUIRED")))?
                .copy_verified(reference, io::sink(), reference.byte_count(), deadline),
            RetainedObjects::VersionedS3(verify) if s3 && reference.s3_object().is_some() => {
                verify(reference, reference.byte_count(), deadline)
            }
            _ => return Err(Error::Artifact(flow_model::Error("OBJECT_STORE_MISMATCH"))),
        }
        .map_err(Error::Artifact)?;
    }
    Ok(())
}

fn local_only(s3: bool, objects: RetainedObjects<'_>) -> Result<Option<&LocalArtifacts>, Error> {
    match objects {
        RetainedObjects::Local(cas) if !s3 => Ok(cas),
        _ => Err(Error::Artifact(flow_model::Error("OBJECT_STORE_MISMATCH"))),
    }
}
