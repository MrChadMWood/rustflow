//! The capture facts of one reader snapshot (CAP-06): every source with its
//! polls and the reported schemas they name, every consumer with its
//! applications and the counts of its current generation, and every
//! OpenLineage import with its occurrences and their claims.
//!
//! An application names its version by the keyed materialization ID, so
//! the catalog links it to the materialization it read; a claim names the
//! occurrences it rests on. Imported claims are observations: none is
//! native authority.

use flow_store::native_task::{
    CatalogWorkspaceApplication, CatalogWorkspaceCapture, CatalogWorkspaceCaptureSource,
    CatalogWorkspaceConsumer, CatalogWorkspaceImport, CatalogWorkspaceOccurrence,
    CatalogWorkspacePoll,
};
use flow_store_api::read::Snapshot;

pub(crate) fn capture(snapshot: &Snapshot) -> CatalogWorkspaceCapture {
    let records = &snapshot.capture;
    let namespace = &snapshot.deployment.namespace;
    let sources = records
        .sources
        .iter()
        .map(|s| {
            let polls: Vec<CatalogWorkspacePoll> = records
                .polls_of(&s.name)
                .iter()
                .map(|p| CatalogWorkspacePoll {
                    revision: p.revision,
                    coverage: p.coverage.as_str().to_owned(),
                    commit: p.commit.clone(),
                    run: p.run.clone(),
                    task: p.task.clone(),
                    epoch: p.epoch,
                    cursor: p.cursor.clone(),
                    range: p.range.clone(),
                    gap: p.gap.clone(),
                    schema: p.schema_digest.clone(),
                    schema_changed: p.schema_changed,
                    landed: p.landed,
                    actor: p.actor.clone(),
                    reason: p.reason.clone(),
                    accepted_at_ms: p.accepted_at_ms,
                })
                .collect();
            let mut digests: Vec<&str> = polls
                .iter()
                .filter_map(|p| p.schema.as_deref())
                .chain(s.schema_digest.as_deref())
                .collect();
            digests.sort_unstable();
            digests.dedup();
            let schemas = digests
                .into_iter()
                .filter_map(|digest| {
                    let row = snapshot.schemas.get(digest)?;
                    Some((row.digest.clone(), row.format.clone(), row.body.clone()))
                })
                .collect();
            CatalogWorkspaceCaptureSource {
                name: s.name.clone(),
                revision: s.revision,
                cursor: s.cursor.clone(),
                flow: s.flow.clone(),
                task: s.task.clone(),
                schema: s.schema_digest.clone(),
                created_at_ms: s.created_at_ms,
                changed_at_ms: s.changed_at_ms,
                polls,
                schemas,
            }
        })
        .collect();
    let consumers = records
        .consumers
        .iter()
        .map(|(c, counts)| CatalogWorkspaceConsumer {
            name: c.name.clone(),
            asset: c.asset.clone(),
            task: c.task.clone(),
            parameter: c.parameter.clone(),
            generation: c.generation,
            versions: c.versions.as_str().to_owned(),
            order: c.order.as_str().to_owned(),
            start_ms: c.start_ms,
            limit: c.limit,
            allow_empty: c.allow_empty,
            revision: c.revision,
            created_at_ms: c.created_at_ms,
            changed_at_ms: c.changed_at_ms,
            counts: (
                counts.pending,
                counts.admitted,
                counts.confirmed,
                counts.skipped,
            ),
            applications: records
                .applications_of(&c.name)
                .iter()
                .map(|a| CatalogWorkspaceApplication {
                    generation: a.generation,
                    asset: a.asset.clone(),
                    partition: a.partition.clone(),
                    commit: a.commit.clone(),
                    materialization: flow_engine::assets::materialization_id(
                        namespace,
                        &a.commit,
                        &a.asset,
                        a.partition.as_deref(),
                    ),
                    state: a.state.as_str().to_owned(),
                    reason: a.reason.clone(),
                    run: a.run.clone(),
                    task: a.task.clone(),
                    epoch: a.epoch,
                    operation: a.operation.clone(),
                    sequence: a.sequence,
                    version_at_ms: a.version_at_ms,
                    admitted_at_ms: a.admitted_at_ms,
                    decided_at_ms: a.decided_at_ms,
                    confirmed_commit: a.confirmed_commit.clone(),
                    changed_rows: a.changed_rows,
                    receipt: a.receipt.clone(),
                })
                .collect(),
        })
        .collect();
    let imports = records
        .imports
        .iter()
        .map(|i| {
            let mine: Vec<_> = records
                .occurrences
                .iter()
                .filter(|o| o.import == i.import)
                .collect();
            let projected: Vec<flow_engine::lineage_import::Projected<'_>> = mine
                .iter()
                .filter_map(|o| {
                    Some(flow_engine::lineage_import::Projected {
                        id: o.id(),
                        ordinal: o.ordinal,
                        projection: o.projection.as_deref()?,
                    })
                })
                .collect();
            CatalogWorkspaceImport {
                name: i.import.clone(),
                location_kind: if i.location.starts_with("s3://") {
                    "s3"
                } else {
                    "directory"
                }
                .to_owned(),
                objects: i.objects,
                consumed: i.consumed,
                invalid: i.invalid,
                raw: i.raw,
                claims: flow_engine::lineage_import::claims(&projected).to_string(),
                occurrences: mine
                    .iter()
                    .map(|o| CatalogWorkspaceOccurrence {
                        id: o.id(),
                        object: o.object.clone(),
                        position: o.position,
                        length: o.length,
                        ordinal: o.ordinal,
                        sha256: o.sha256.clone(),
                        kind: o.kind.clone(),
                        error: o.error.clone(),
                        event_type: o.event_type.clone(),
                        event_time: o.event_time.clone(),
                        producer: o.producer.clone(),
                        run_id: o.run_id.clone(),
                        state: o.state.clone(),
                        text: o
                            .raw
                            .as_ref()
                            .and_then(|raw| String::from_utf8(raw.clone()).ok()),
                        imported_at_ms: o.imported_at_ms,
                    })
                    .collect(),
            }
        })
        .collect();
    CatalogWorkspaceCapture {
        sources,
        consumers,
        imports,
    }
}
