//! Private Linux fixture reader for sidecar format 5. The layout is the
//! sole row source; the original ACKs/copies remain proof, not scan inputs.

use super::*;
use crate::native_task::require_active;
use flow_model::native_history::OutcomeEvent;

pub(in crate::native_task::history_scope) mod inactive_fixture;
pub(in crate::native_task::history_scope) mod static_fixture;

pub(in crate::native_task::history_scope) const ROOT_FORMAT: &str =
    "rustflow.packed-catalog-fixture/1";

type Rows = [Vec<OutcomeEvent>; 2];

pub(super) fn verify_layout(
    archive: &HistoryArchive,
    request: &CatalogRequest,
    capture: &Capture,
    batches: &[OutcomeBatch],
) -> Result<()> {
    require(request.packed_layout == capture.packed_layout)?;
    if let Some(layout) = &capture.packed_layout {
        read_layout(archive, layout, batches)?;
    }
    Ok(())
}

fn read_layout(
    archive: &HistoryArchive,
    pin: &ObjectPin,
    batches: &[OutcomeBatch],
) -> Result<Rows> {
    Ok(archive.read_packed(pin, batches.try_into().map_err(|_| CommandError::Format)?)?)
}

/// Select the completed, actually served generation in a newly opened
/// scope. An unresolved switch, unregistered head, or invalid packed
/// layout is an error, never a reason to try an original/earlier root.
pub(in crate::native_task::history_scope) fn read_head(
    paths: Locators,
    scope: &str,
    deployment: &Deployment,
) -> Result<(ObjectPin, Rows)> {
    validate_scope(scope, deployment)?;
    let opened = OpenScope::open_format(paths, false, SidecarFormat::PackedCatalogFixture)?;
    let binding = opened.binding(scope, deployment)?;
    let sidecar = opened.sidecar(OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let facts = sidecar.unchecked_transaction()?;
    opened.verify_enrollment(&facts, &binding)?;
    require(!pending(&facts)?)?;
    let mut latest = facts
        .prepare("SELECT generation FROM catalog_completion ORDER BY sequence DESC LIMIT 2")?;
    let mut completed = latest.query_map([], |row| row.get::<_, String>(0))?;
    let id = completed.next().transpose()?.ok_or(CommandError::Format)?;
    let predecessor = completed
        .next()
        .transpose()?
        .map(|id| completed_intent(&facts, &id).map(|(_, _, c, _)| c.root))
        .transpose()?;
    let (request, capture, candidate, _) = completed_intent(&facts, &id)?;
    require(
        request.expected == predecessor
            && capture.deployment == *deployment
            && request.packed_layout == capture.packed_layout
            && request.batches.len() == capture.archives.len(),
    )?;
    let layout = capture.packed_layout.as_ref().ok_or(CommandError::Format)?;
    let dst = &opened.guard.dir;
    require(head_matches(dst, Some(&candidate.root))?)?;
    let generation = verify_candidate(dst, &id, &capture, &candidate)?;

    let native = opened.native(deployment, true)?;
    let snapshot = native.conn.unchecked_transaction()?;
    require_active(&snapshot, deployment)?;
    let copies = open_subdir(&generation, "manifests")?;
    let mut batches = Vec::with_capacity(request.batches.len());
    for (batch_id, retained) in request.batches.iter().zip(&capture.archives) {
        let batch =
            load_batch(&snapshot, &deployment.namespace, batch_id)?.ok_or(CommandError::Format)?;
        let bytes = read_pin(&copies, file_name(&retained.copy.path)?, &retained.copy)?;
        require(archive_record(&id, &batch, &bytes)? == *retained)?;
        batches.push(batch);
    }
    let archive = HistoryArchive::from_bound_directory(opened.archive.try_clone()?);
    let rows = read_layout(&archive, layout, &batches)?;
    snapshot.commit()?;
    require_active(&native.conn, deployment)?;
    require(
        opened.binding(scope, deployment)? == binding && head_matches(dst, Some(&candidate.root))?,
    )?;
    Ok((candidate.root, rows))
}
