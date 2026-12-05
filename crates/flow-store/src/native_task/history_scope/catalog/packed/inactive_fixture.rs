//! Verify a detached, inactive format-5 selection, not a scoped restore.
//! No marker, intent, rebind, or activation authority is created.

use super::*;
use crate::native_task::{history_scope::restore_handoff as scoped_restore, restore};

/// `guard` supplies trusted, read-only access to the original completed facts.
/// The candidate is an isolated, quiescent copy, not a second enrollment.
/// This example supports exactly one ordinary predecessor and one packed
/// successor, plus one visible pre-ACK export.
pub(in crate::native_task::history_scope) fn check_copy(
    guard: &ScopeGuard,
    native: &Path,
    destination: &Path,
    archive: &Path,
    completed: &ObjectPin,
    run: &str,
) -> Result<Rows> {
    checked_selection(guard, native, destination, archive, completed, run).map(|(rows, _)| rows)
}

#[derive(Serialize)]
pub(in crate::native_task::history_scope) struct Selection {
    predecessor: ObjectPin,
    completed: ObjectPin,
    // Domain/version comes from the enclosing seal. Both completed facts
    // include the request, capture (original ACK, Parquet and copied ACK
    // pins), root and page pins. The checked layout transitively pins data.
    chain: String,
    layout: ObjectPin,
    reservation: String,
}

pub(in crate::native_task::history_scope) fn checked_selection(
    guard: &ScopeGuard,
    native: &Path,
    destination: &Path,
    archive: &Path,
    completed: &ObjectPin,
    run: &str,
) -> Result<(Rows, Selection)> {
    require(guard.opened.format == SidecarFormat::PackedCatalogFixture)?;
    let original = guard.open_active_native(true)?;
    let sidecar = guard.opened.sidecar(OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let facts = sidecar.unchecked_transaction()?;
    guard.opened.verify_enrollment(&facts, &guard.binding)?;
    require(!pending(&facts)?)?;
    let mut statement =
        facts.prepare("SELECT generation FROM catalog_completion ORDER BY sequence LIMIT 3")?;
    let ids = statement
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let [previous, selected] = ids.as_slice() else {
        return Err(CommandError::Format);
    };
    let old = completed_intent(&facts, previous)?;
    let packed = completed_intent(&facts, selected)?;
    require(
        old.0.expected.is_none()
            && old.0.packed_layout.is_none()
            && old.1.packed_layout.is_none()
            && packed.0.expected.as_ref() == Some(&old.2.root)
            && packed.0.run == run
            && packed.2.root == *completed
            && packed.0.packed_layout == packed.1.packed_layout,
    )?;
    let layout = packed
        .1
        .packed_layout
        .as_ref()
        .ok_or(CommandError::Format)?;

    let copy = scoped_restore::preparation::open_closed_target(native)?;
    let dst = open_directory(destination)?;
    let archive = HistoryArchive::open(archive)?;
    let original_read = original.conn.unchecked_transaction()?;
    let namespace = &original.deployment.namespace;
    let batch =
        scoped_restore::pending_in(&original_read, namespace)?.ok_or(CommandError::Format)?;
    let pending_pins = guard
        .archive
        .read_batch_references(&batch)?
        .ok_or(CommandError::Format)?;
    let target = copy.unchecked_transaction()?;
    require(!target.query_row(
        "SELECT active FROM deployment WHERE singleton = 1 AND namespace = ?1 AND incarnation = ?2",
        [
            &original.deployment.namespace,
            &original.deployment.incarnation,
        ],
        |r| r.get::<_, bool>(0),
    )?)?;
    restore::validate_schema(&target)?;
    restore::validate_history(&target)?;
    require(scoped_restore::pending_in(&target, namespace)?.as_ref() == Some(&batch))?;
    let verify = |(request, capture, candidate, _): &Intent| {
        require(
            capture.deployment == original.deployment
                && request.batches.len() == capture.archives.len(),
        )?;
        verify_candidate(&dst, &request.generation, capture, candidate)?;
        request
            .batches
            .iter()
            .zip(&capture.archives)
            .map(|(id, retained)| {
                let copied = load_batch(&target, namespace, id)?.ok_or(CommandError::Format)?;
                require(load_batch(&original_read, namespace, id)?.as_ref() == Some(&copied))?;
                let (actual, _) = catalog_archive(&archive, &request.generation, &copied)?;
                require(&actual == retained)?;
                Ok(copied)
            })
            .collect::<Result<Vec<_>>>()
    };
    verify(&old)?;
    let batches = verify(&packed)?;
    require(
        load_batch(&target, namespace, &batch.batch_id)?.as_ref() == Some(&batch)
            && archive.read_batch_references(&batch)?.as_ref() == Some(&pending_pins),
    )?;
    let rows = read_layout(&archive, layout, &batches)?;
    let (projected_layout, acks, projection) =
        static_fixture::read_run(destination, completed, run)?;
    require(
        projected_layout == *layout
            && acks
                .iter()
                .zip(&batches)
                .all(|(pin, batch)| batch.manifest.as_ref() == Some(pin))
            && projection == rows,
    )?;
    guard.verify()?;
    let digest = |bytes: Vec<u8>| blob_digest(&bytes);
    Ok((
        projection,
        Selection {
            predecessor: old.2.root.clone(),
            completed: completed.clone(),
            chain: digest(scoped_restore::encode(&(&old, &packed))?),
            layout: layout.clone(),
            reservation: digest(scoped_restore::encode(&(
                &batch.source,
                &batch.batch_id,
                scoped_restore::Reservation::members(&batch)?,
                pending_pins.manifest,
                pending_pins.parquet,
            ))?),
        },
    ))
}
