//! Passive evidence for one exact retired-from-serving root and its successor.

use super::*;
use crate::{
    native_history::BatchArchiveReferences,
    native_task::{outbox::load_batch, require_active},
};

/// References in the catalog destination and the enrolled archive respectively.
#[derive(Debug)]
pub struct CatalogArchiveRoot {
    pub batch: OutcomeBatch,
    pub catalog_copy: ObjectPin,
    pub archive: BatchArchiveReferences,
}

#[derive(Debug)]
pub struct PublishedRoot {
    pub root: ObjectPin,
    pub pages: Vec<ObjectPin>,
    pub archives: Vec<CatalogArchiveRoot>,
    /// The verified layout transitively pins the packed Parquet object.
    pub packed_layout: Option<ObjectPin>,
}

#[derive(Debug)]
pub enum PendingExport {
    /// No unacknowledged reservation in this SQL snapshot. Not a file claim.
    Absent,
    /// Exact reservation and visible matching objects, without SQL ACK.
    Pinned {
        batch: OutcomeBatch,
        archive: BatchArchiveReferences,
    },
    /// A missing manifest, invalid objects, or an unreadable reservation.
    /// Preserve the exact reservation when SQL could prove it.
    Indeterminate {
        batch: Option<OutcomeBatch>,
        cause: CommandError,
    },
}

/// A bounded, positive reference report, never a reachability inventory or
/// permission to retire anything. Pins are evidence, not live reader leases.
#[derive(Debug)]
pub struct RetentionReport {
    pub previous: PublishedRoot,
    pub head: PublishedRoot,
    pub pending_export: PendingExport,
}

/// Verify an exact previously observed root and its immediate, completed
/// successor on a quiescent managed SQLite scope. `Err` means indeterminate
/// scope or switch proof, never that a root or reservation is absent.
///
/// Holds the existing destination lock for the read, opens both databases
/// read-only and does not run publication, recovery, sync or ACK. SQLite WAL
/// may use its normal coordination sidecars. No new lock file is created.
pub fn read_retention_report(
    paths: Locators,
    scope: &str,
    deployment: &Deployment,
    observed: &ObjectPin,
) -> Result<RetentionReport> {
    validate_scope(scope, deployment)?;
    let opened = OpenScope::open(paths, false)?;
    let binding = opened.binding(scope, deployment)?;
    let native = opened.native(deployment, true)?;
    read_report(&opened, &binding, &native, deployment, observed, || {
        require(opened.binding(scope, deployment)? == binding)
    })
}

#[cfg(test)]
impl ScopeGuard {
    /// Check the restore anchor and current serving head without walking
    /// generations. A post-restore publication has its own predecessor;
    /// the restore-time head need not still be served.
    pub(in crate::native_task::history_scope) fn read_selected_head(
        &self,
        native: &SqliteTaskStore,
        replay: Option<&CatalogRequest>,
    ) -> Result<Option<PublishedRoot>> {
        let restored = self.rebound.as_ref().ok_or(CommandError::Format)?;
        let sidecar = self.opened.sidecar(OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let facts = sidecar.unchecked_transaction()?;
        self.opened.verify_enrollment(&facts, &self.binding)?;
        let snapshot = native.conn.unchecked_transaction()?;
        let deployment = &native.deployment;
        require_active(&snapshot, deployment)?;
        let dst = &self.opened.guard.dir;
        let verify = |intent, deployment| {
            verify_published(dst, &self.archive, &snapshot, deployment, intent)
        };
        let anchor = restored
            .head
            .as_ref()
            .map(|pin| {
                let intent = completed_intent(&facts, root_generation(pin)?)?;
                require(intent.2.root == *pin)?;
                verify(intent, &self.deployment)
            })
            .transpose()?;
        let mut statement = facts
            .prepare("SELECT generation FROM catalog_completion ORDER BY sequence DESC LIMIT 2")?;
        let mut rows = statement.query([])?;
        let latest = if let Some(row) = rows.next()? {
            let id: String = row.get(0)?;
            let intent = completed_intent(&facts, &id)?;
            let at_anchor = restored.head.as_ref() == Some(&intent.2.root);
            let previous = rows
                .next()?
                .map(|row| completed_intent(&facts, &row.get::<_, String>(0)?))
                .transpose()?;
            if let Some((request, capture, candidate, _)) = &previous {
                let expected = if at_anchor || restored.head.as_ref() == Some(&candidate.root) {
                    &self.deployment
                } else {
                    deployment
                };
                require(
                    capture.deployment == *expected
                        && root_generation(&candidate.root)? == request.generation,
                )?;
            } else {
                require(at_anchor || anchor.is_none())?;
            }
            require(intent.0.expected.as_ref() == previous.as_ref().map(|p| &p.2.root))?;
            if at_anchor {
                anchor
            } else {
                Some(verify(intent, deployment)?)
            }
        } else {
            require(anchor.is_none())?;
            None
        };
        let pin = latest.as_ref().map(|root| &root.root);
        let served = if head_matches(dst, pin)? {
            pin.cloned()
        } else {
            // Never infer a pending candidate from served bytes. Only the
            // writer may name its exact registered request for replay.
            let replay = replay.ok_or(CommandError::Format)?;
            let intent =
                retained_intent(&facts, &replay.generation)?.ok_or(CommandError::Format)?;
            require(!intent.3 && intent.0 == *replay && replay.expected.as_ref() == pin)?;
            replay.validate()?;
            let candidate = verify(intent, deployment)?;
            Some(candidate.root)
        };
        snapshot.commit()?;
        require_active(&native.conn, deployment)?;
        self.verify_authority()?;
        require(head_matches(dst, served.as_ref())?)?;
        Ok(latest)
    }

    /// The only mixed-incarnation predecessor admitted by the fixture is the
    /// exact root in the completed handoff. No adoption from served bytes.
    pub(in crate::native_task::history_scope) fn retention_after_rebind(
        &self,
        observed: &ObjectPin,
    ) -> Result<RetentionReport> {
        let intent = self.rebound.as_ref().ok_or(CommandError::Format)?;
        let native = self.open_active_native(true)?;
        let previous_deployment = if intent.head.as_ref() == Some(observed) {
            &self.deployment
        } else {
            &native.deployment
        };
        read_report(
            &self.opened,
            &self.binding,
            &native,
            previous_deployment,
            observed,
            || self.verify_authority(),
        )
    }
}

fn read_report(
    opened: &OpenScope,
    binding: &[u8],
    native: &SqliteTaskStore,
    previous_deployment: &Deployment,
    observed: &ObjectPin,
    verify_endpoint: impl Fn() -> Result<()>,
) -> Result<RetentionReport> {
    let previous_id = root_generation(observed)?;
    let sidecar = opened.sidecar(OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let facts = sidecar.unchecked_transaction()?;
    opened.verify_enrollment(&facts, binding)?;
    verify_endpoint()?;
    let snapshot = native.conn.unchecked_transaction()?;
    let deployment = &native.deployment;
    require_active(&snapshot, deployment)?;

    // Read the two completion keys directly: a broken intent join must not
    // hide an incomplete latest completion and fall back to an older head.
    let mut statement = facts
        .prepare("SELECT generation FROM catalog_completion ORDER BY sequence DESC LIMIT 2")?;
    let mut rows = statement.query([])?;
    let head_id: String = rows.next()?.ok_or(CommandError::Format)?.get(0)?;
    let prior: String = rows.next()?.ok_or(CommandError::Format)?.get(0)?;
    require(prior == previous_id && head_id != prior && valid_generation(&head_id))?;
    let dst = &opened.guard.dir;
    let head_intent = completed_intent(&facts, &head_id)?;
    require(
        head_intent.0.expected.as_ref() == Some(observed)
            && head_matches(dst, Some(&head_intent.2.root))?,
    )?;
    let previous_intent = completed_intent(&facts, previous_id)?;
    require(&previous_intent.2.root == observed)?;

    let archive = HistoryArchive::from_bound_directory(opened.archive.try_clone()?);
    let previous = verify_published(
        dst,
        &archive,
        &snapshot,
        previous_deployment,
        previous_intent,
    )?;
    let head = verify_published(dst, &archive, &snapshot, deployment, head_intent)?;
    let pending_export = read_pending_export(&snapshot, &deployment.namespace, &archive);
    snapshot.commit()?;
    require_active(&native.conn, deployment)?;
    verify_endpoint()?;
    require(head_matches(dst, Some(&head.root))?)?;
    Ok(RetentionReport {
        previous,
        head,
        pending_export,
    })
}

fn verify_published(
    dst: &File,
    archive: &HistoryArchive,
    native: &Connection,
    deployment: &Deployment,
    (request, capture, candidate, _): Intent,
) -> Result<PublishedRoot> {
    require(capture.deployment == *deployment && request.batches.len() == capture.archives.len())?;
    let mut archives = Vec::with_capacity(request.batches.len());
    for (id, retained) in request.batches.iter().zip(&capture.archives) {
        let batch = load_batch(native, &deployment.namespace, id)?.ok_or(CommandError::Format)?;
        let (actual, _) = catalog_archive(archive, &request.generation, &batch)?;
        // The verified original bytes derive the exact generation-local copy
        // pin. verify_candidate below checks that copy against the same pin.
        require(&actual == retained)?;
        archives.push(CatalogArchiveRoot {
            batch,
            catalog_copy: actual.copy,
            archive: BatchArchiveReferences {
                manifest: actual.manifest,
                parquet: actual.parquet,
            },
        });
    }
    if request.packed_layout.is_some() || capture.packed_layout.is_some() {
        let batches = archives
            .iter()
            .map(|entry| entry.batch.clone())
            .collect::<Vec<_>>();
        packed::verify_layout(
            archive,
            &request,
            &capture,
            &batches,
            SidecarFormat::Managed,
        )?;
    }
    verify_candidate(dst, &request.generation, &capture, &candidate)?;
    Ok(PublishedRoot {
        root: candidate.root,
        pages: candidate.pages,
        archives,
        packed_layout: capture.packed_layout,
    })
}

fn read_pending_export(
    native: &Connection,
    namespace: &str,
    archive: &HistoryArchive,
) -> PendingExport {
    let batch = match pending_batch(native, namespace) {
        Ok(None) => return PendingExport::Absent,
        Ok(Some(batch)) => batch,
        Err(cause) => return PendingExport::Indeterminate { batch: None, cause },
    };
    let cause = match archive.read_batch_references(&batch) {
        Ok(Some(archive)) => return PendingExport::Pinned { batch, archive },
        Ok(None) => io::Error::new(io::ErrorKind::NotFound, "no visible pending batch manifest"),
        Err(error) => error,
    };
    PendingExport::Indeterminate {
        batch: Some(batch),
        cause: cause.into(),
    }
}

fn pending_batch(conn: &Connection, namespace: &str) -> Result<Option<OutcomeBatch>> {
    let mut statement =
        conn.prepare("SELECT id FROM history_batch WHERE manifest_hash IS NULL LIMIT 2")?;
    let mut rows = statement.query([])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let id: String = row.get(0)?;
    require(rows.next()?.is_none())?;
    let batch = load_batch(conn, namespace, &id)?.ok_or(CommandError::Format)?;
    require(batch.manifest.is_none())?;
    Ok(Some(batch))
}
