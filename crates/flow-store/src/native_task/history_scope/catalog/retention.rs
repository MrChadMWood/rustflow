//! Read-only archive dependency evidence for a managed SQLite scope.

use super::*;
use crate::{
    native_history::{BatchArchiveReferences, manifest_batch_id},
    native_task::{outbox::load_batch, require_active},
};
use std::collections::BTreeMap;

const MAX_RETAINED_ROOTS: usize = 16;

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
    pub packed_parquet: Option<ObjectPin>,
}

/// Exact archive references retained by an operator or supported consumer.
/// These are positive obligations, not discovery of every live reader.
#[derive(Debug)]
pub enum HistoryReference {
    /// A reader or snapshot retaining an exact completed catalog generation.
    Generation(ObjectPin),
    /// A consumer or snapshot retaining an exact original SQL ACK.
    Batch(ObjectPin),
    /// Original ACK operands of a resumable stock pack, optionally with the
    /// retained layout receipt. Without it, output reachability is unknown.
    /// A detached packed reader with the receipt can use the same reference.
    Pack {
        acknowledgements: Vec<ObjectPin>,
        layout: Option<ObjectPin>,
    },
}

/// Caller-owned, independent named obligations for a single enrolled scope.
/// Not a durable lease service. The caller must retain/replay these obligations
/// across its own restarts. Removing one name never removes a second holder.
#[derive(Default)]
pub struct RetainedHistoryPins(BTreeMap<String, HistoryReference>);

impl RetainedHistoryPins {
    pub fn pin(&mut self, id: &str, reference: HistoryReference) -> Result<()> {
        require(valid_key(id) && self.0.len() < MAX_RETAINED_ROOTS && !self.0.contains_key(id))?;
        self.0.insert(id.into(), reference);
        Ok(())
    }

    pub fn unpin(&mut self, id: &str) -> Result<()> {
        require(self.0.remove(id).is_some())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HistoryRoot {
    CompletedHead,
    CatalogRecovery,
    ExportRecovery,
    Retained(String),
    Acknowledged(String),
}

#[derive(Debug)]
pub struct HistoryRootReferences {
    pub root: HistoryRoot,
    pub batches: Vec<String>,
    pub archive_objects: Vec<ObjectPin>,
    pub generation: Option<ObjectPin>,
    /// An exact pack replay request may have staged or linked output whose
    /// pin the caller does not have. Its original operands remain rooted.
    pub pack_output_unknown: bool,
}

/// Positive proofs at the locked cut. Missing attribution is **not** evidence
/// of unreachability, and this type has no eviction or deletion outcome.
#[derive(Debug)]
pub struct ArchiveRootInventory {
    pub roots: Vec<HistoryRootReferences>,
}

impl ScopeGuard {
    /// Account for one managed SQLite cut using the scope's writer lock,
    /// read-only sidecar and native snapshots, and exact object verification.
    /// `acknowledgements` names additional original batches under review;
    /// it does not bound what other original ACKs the archive still supports.
    /// Invalid, missing or unregistered evidence refuses the inventory.
    pub fn archive_root_inventory(
        &self,
        acknowledgements: &[ObjectPin],
        retained: &RetainedHistoryPins,
    ) -> Result<ArchiveRootInventory> {
        require(
            self.opened.format == SidecarFormat::Managed
                && acknowledgements.len() <= MAX_RETAINED_ROOTS,
        )?;
        let native = self.open_active_native(true)?;
        self.opened.inventory(
            &self.binding,
            &native,
            &self.archive,
            acknowledgements,
            retained,
            || self.verify_authority(),
        )
    }
}

/// Verify positive archive references for a stopped managed SQLite scope.
/// Requires the existing destination lock and exact enrollment; both databases
/// open read-only. Inspection never enrolls or recovers publication state.
pub fn read_archive_root_inventory(
    paths: Locators,
    scope: &str,
    deployment: &Deployment,
    acknowledgements: &[ObjectPin],
    retained: &RetainedHistoryPins,
) -> Result<ArchiveRootInventory> {
    validate_scope(scope, deployment)?;
    require(acknowledgements.len() <= MAX_RETAINED_ROOTS)?;
    let opened = OpenScope::open(paths, false)?;
    let binding = opened.binding(scope, deployment)?;
    let native = opened.native(deployment, true)?;
    let archive = HistoryArchive::from_bound_directory(opened.archive.try_clone()?);
    opened.inventory(
        &binding,
        &native,
        &archive,
        acknowledgements,
        retained,
        || require(opened.binding(scope, deployment)? == binding),
    )
}

impl OpenScope {
    fn inventory(
        &self,
        binding: &[u8],
        native: &SqliteTaskStore,
        archive: &HistoryArchive,
        acknowledgements: &[ObjectPin],
        retained: &RetainedHistoryPins,
        verify_endpoint: impl Fn() -> Result<()>,
    ) -> Result<ArchiveRootInventory> {
        let sidecar = self.sidecar(OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let facts = sidecar.unchecked_transaction()?;
        self.verify_enrollment(&facts, binding)?;
        let snapshot = native.conn.unchecked_transaction()?;
        require_active(&snapshot, &native.deployment)?;
        let dst = &self.guard.dir;
        let deployment = &native.deployment;
        let verify = |intent| verify_published(dst, archive, &snapshot, deployment, intent);
        let verify_generation = |pin: &ObjectPin| {
            let intent = completed_intent(&facts, root_generation(pin)?)?;
            require(&intent.2.root == pin)?;
            verify(intent)
        };

        let mut roots = Vec::new();
        let complete = last_head(&facts)?;
        let candidate = pending_switch(&facts)?;
        let mut served = complete.clone();
        if let Some(intent) = candidate {
            require(intent.0.expected == complete)?;
            if head_matches(dst, Some(&intent.2.root))? {
                served = Some(intent.2.root.clone());
            }
            roots.push(generation_references(
                HistoryRoot::CatalogRecovery,
                verify(intent)?,
            ));
        }
        require(head_matches(dst, served.as_ref())?)?;
        if let Some(pin) = complete {
            // Even after rename, the last completed root is the recovery
            // predecessor until the replacement's completion is recorded.
            roots.push(generation_references(
                HistoryRoot::CompletedHead,
                verify_generation(&pin)?,
            ));
        }

        let verify_ack = |ack: &ObjectPin| -> Result<_> {
            let id = manifest_batch_id(ack)?;
            let batch =
                load_batch(&snapshot, &deployment.namespace, &id)?.ok_or(CommandError::Format)?;
            require(batch.manifest.as_ref() == Some(ack))?;
            let refs = archive
                .read_batch_references(&batch)?
                .ok_or(CommandError::Format)?;
            Ok((batch, refs))
        };
        for ack in acknowledgements {
            let (batch, refs) = verify_ack(ack)?;
            let source = HistoryRoot::Acknowledged(batch.batch_id.clone());
            roots.push(batch_references(source, batch, refs));
        }
        for (id, reference) in &retained.0 {
            let source = HistoryRoot::Retained(id.clone());
            roots.push(match reference {
                HistoryReference::Generation(pin) => {
                    generation_references(source, verify_generation(pin)?)
                }
                HistoryReference::Batch(ack) => {
                    let (batch, refs) = verify_ack(ack)?;
                    batch_references(source, batch, refs)
                }
                HistoryReference::Pack {
                    acknowledgements,
                    layout,
                } => {
                    let mut batches = Vec::new();
                    let mut archive_objects = Vec::new();
                    for (_, ack) in ordered_acks(acknowledgements)? {
                        let (batch, refs) = verify_ack(ack)?;
                        batches.push(batch);
                        archive_objects.extend([refs.manifest, refs.parquet]);
                    }
                    if let Some(pin) = layout {
                        let (_, proof) = packed::read_stock_layout(archive, pin, &batches)?;
                        archive_objects.extend([pin.clone(), proof.parquet_pin().clone()]);
                    }
                    HistoryRootReferences {
                        root: source,
                        batches: batches.into_iter().map(|batch| batch.batch_id).collect(),
                        archive_objects,
                        generation: None,
                        pack_output_unknown: layout.is_none(),
                    }
                }
            });
        }
        match read_pending_export(&snapshot, &deployment.namespace, archive) {
            PendingExport::Absent => (),
            PendingExport::Pinned { batch, archive } => {
                roots.push(batch_references(
                    HistoryRoot::ExportRecovery,
                    batch,
                    archive,
                ));
            }
            PendingExport::Indeterminate { cause, .. } => return Err(cause),
        }
        snapshot.commit()?;
        require_active(&native.conn, deployment)?;
        verify_endpoint()?;
        require(head_matches(dst, served.as_ref())?)?;
        Ok(ArchiveRootInventory { roots })
    }
}

fn pending_switch(facts: &Connection) -> Result<Option<Intent>> {
    // Start with the durable key, not the (potentially broken) capture join.
    let mut statement = facts.prepare(
        "SELECT i.generation FROM catalog_intent AS i
         LEFT JOIN catalog_completion AS c USING (generation)
         WHERE c.generation IS NULL LIMIT 2",
    )?;
    let mut rows = statement.query([])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let id: String = row.get(0)?;
    require(rows.next()?.is_none())?;
    let intent = retained_intent(facts, &id)?.ok_or(CommandError::Format)?;
    require(!intent.3 && intent.0.generation == id && root_generation(&intent.2.root)? == id)?;
    intent.0.validate()?;
    Ok(Some(intent))
}

fn generation_references(root: HistoryRoot, published: PublishedRoot) -> HistoryRootReferences {
    let mut batches = Vec::new();
    let mut archive_objects = Vec::new();
    for entry in published.archives {
        batches.push(entry.batch.batch_id);
        archive_objects.extend([entry.archive.manifest, entry.archive.parquet]);
    }
    archive_objects.extend(published.packed_layout);
    archive_objects.extend(published.packed_parquet);
    HistoryRootReferences {
        root,
        batches,
        archive_objects,
        generation: Some(published.root),
        pack_output_unknown: false,
    }
}

fn batch_references(
    root: HistoryRoot,
    batch: OutcomeBatch,
    refs: BatchArchiveReferences,
) -> HistoryRootReferences {
    HistoryRootReferences {
        root,
        batches: vec![batch.batch_id],
        archive_objects: vec![refs.manifest, refs.parquet],
        generation: None,
        pack_output_unknown: false,
    }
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
    let packed_parquet = if request.packed_layout.is_some() || capture.packed_layout.is_some() {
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
        )?
        .map(|proof| proof.parquet_pin().clone())
    } else {
        None
    };
    verify_candidate(dst, &request.generation, &capture, &candidate)?;
    Ok(PublishedRoot {
        root: candidate.root,
        pages: candidate.pages,
        archives,
        packed_layout: capture.packed_layout,
        packed_parquet,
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
