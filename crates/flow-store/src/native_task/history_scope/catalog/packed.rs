//! A managed packed projection uses the verified layout as its only row
//! source. The original ACKs and copies retain their independent identities.

use super::*;
use crate::native_history::compaction::PackedFileProof;
#[cfg(test)]
use crate::native_task::require_active;
use flow_model::{native_history::OutcomeEvent, native_task::InvocationId};

#[cfg(test)]
pub(in crate::native_task::history_scope) mod inactive_fixture;
#[cfg(test)]
pub(in crate::native_task::history_scope) mod static_fixture;

#[cfg(test)]
pub(in crate::native_task::history_scope) const ROOT_FORMAT: &str =
    "rustflow.packed-catalog-fixture/1";

const PAGE_FORMAT: &str = "rustflow.static-catalog/1";

#[cfg(test)]
type Rows = [Vec<OutcomeEvent>; 2];

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Group {
    batch_id: String,
    outcomes: Vec<ProjectedOutcome>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ProjectedOutcome {
    event_id: String,
    invocation: InvocationId,
    epoch: String,
    succeeded: bool,
    outcome_digest: String,
}

impl From<OutcomeEvent> for ProjectedOutcome {
    fn from(event: OutcomeEvent) -> Self {
        Self {
            event_id: event.event_id,
            invocation: event.invocation,
            epoch: event.epoch.to_string(),
            succeeded: event.succeeded,
            outcome_digest: event.outcome_digest,
        }
    }
}

fn member(generation: &str, dir: &str, bytes: &[u8]) -> Result<Value> {
    let digest = blob_digest(bytes);
    Ok(json!({"path":member_path(generation, dir, &digest)?,
        "sha256":&digest[7..],"size":bytes.len()}))
}

fn encode_page(generation: &str, kind: &str, data: Value) -> Result<(String, Vec<u8>, Value)> {
    let bytes = serde_json::to_vec(&json!({"format":PAGE_FORMAT,"generation":generation,
        "type":kind,"kind":"run","data":data}))
    .map_err(|_| CommandError::Format)?;
    require(!bytes.is_empty() && bytes.len() <= MAX_BYTES)?;
    let reference = member(generation, "pages", &bytes)?;
    let path = reference["path"].as_str().ok_or(CommandError::Format)?;
    Ok((path.into(), bytes, reference))
}

fn selection_cut(
    deployment: &Deployment,
    run: &str,
    acks: &[(&str, &ObjectPin)],
) -> Result<String> {
    let bytes = serde_json::to_vec(&json!([
        "rustflow.sqlite-packed-static-selection/1",
        deployment,
        run,
        acks
    ]))
    .map_err(|_| CommandError::Format)?;
    Ok(blob_digest(&bytes)[7..].into())
}

pub(super) fn project(
    req: &CatalogRequest,
    read: CatalogAcceptedRun,
    manifests: &[Vec<u8>],
    rows: Vec<Vec<OutcomeEvent>>,
    frontend: Option<CatalogFrontend>,
) -> Result<CatalogCandidate> {
    let generation = &req.generation;
    let run = &req.run;
    let layout = req.packed_layout.as_ref().ok_or(CommandError::Format)?;
    require(
        req.assets.is_empty() && rows.len() == read.archives.len() && rows.len() == manifests.len(),
    )?;
    let groups = rows
        .into_iter()
        .zip(&read.archives)
        .map(|(events, batch)| {
            require(events.iter().all(|event| event.invocation.run == *run))?;
            Ok(Group {
                batch_id: batch.batch_id.clone(),
                outcomes: events.into_iter().map(ProjectedOutcome::from).collect(),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let (detail_path, detail, detail_ref) = encode_page(
        generation,
        "detail",
        json!({"id":run,"label":run,"source_url":null,"attempts":null,
            "status":"Selected packed outcomes only; unlisted outcomes unknown",
            "lineage":null,"packed_history":groups}),
    )?;
    let (index_path, index, index_ref) = encode_page(
        generation,
        "index",
        json!([{"id":run,"label":run,"detail":detail_ref}]),
    )?;
    let archives = manifests
        .iter()
        .map(|bytes| member(generation, "manifests", bytes))
        .collect::<Result<Vec<_>>>()?;
    let acks = read
        .archives
        .iter()
        .map(|batch| {
            let manifest = batch.manifest.as_ref().ok_or(CommandError::Format)?;
            Ok((batch.batch_id.as_str(), manifest))
        })
        .collect::<Result<Vec<_>>>()?;
    let cut = selection_cut(&read.deployment, run, &acks)?;
    let format = PAGE_FORMAT;
    #[cfg(test)]
    let format = if frontend.is_none() {
        ROOT_FORMAT
    } else {
        format
    };
    Ok(CatalogCandidate {
        frontend,
        root: json!({"format":format,"mode":"export","generation":generation,
            "native":{"workspace":read.deployment.namespace,"incarnation":read.deployment.incarnation,
                "read_cut":cut,"cut_kind":"selected-native-sha256"},
            "freshness":{"captured_at":read.captured_at,"stale_after_seconds":null},
            "coverage":{"native":"partial","archive":"partial","observed":"unknown",
                "archive_watermark":null,"observed_watermark":null,
                "note":"Selected packed outcomes only. Original ACK copies are evidence, not row sources. No completeness or watermark claimed."},
            "observation":null,"archives":archives,"packed_layout":layout,
            "indexes":{"asset":[],"run":[{"first":run,"last":run,"ref":index_ref}],"observed":[]}}),
        pages: vec![(index_path, index), (detail_path, detail)],
    })
}

pub(super) fn read_stock_layout(
    archive: &HistoryArchive,
    pin: &ObjectPin,
    batches: &[OutcomeBatch],
) -> Result<(Vec<Vec<OutcomeEvent>>, PackedFileProof)> {
    let acks = batches
        .iter()
        .map(|batch| batch.manifest.clone().ok_or(CommandError::Format))
        .collect::<Result<Vec<_>>>()?;
    let (groups, proof) = archive.read_pinned_pack_with_proof(pin, &acks)?;
    require(groups.len() == batches.len())?;
    let rows = groups
        .into_iter()
        .zip(batches)
        .map(|(group, batch)| {
            require(group.manifest.matches(batch) && group.events == batch.events)?;
            Ok(group.events)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((rows, proof))
}

pub(super) fn verify_layout(
    archive: &HistoryArchive,
    request: &CatalogRequest,
    capture: &Capture,
    batches: &[OutcomeBatch],
    format: SidecarFormat,
) -> Result<Option<PackedFileProof>> {
    require(request.packed_layout == capture.packed_layout)?;
    if let Some(layout) = &capture.packed_layout {
        #[cfg(test)]
        {
            require(capture.packed_fixture == format.packed_fixture())?;
            if format.packed_fixture() {
                let (_, proof) = archive.read_fixture_pack(
                    layout,
                    batches.try_into().map_err(|_| CommandError::Format)?,
                )?;
                return Ok(Some(proof));
            }
        }
        require(format == SidecarFormat::Managed)?;
        let (_, proof) = read_stock_layout(archive, layout, batches)?;
        return Ok(Some(proof));
    }
    Ok(None)
}

#[cfg(test)]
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
#[cfg(test)]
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
