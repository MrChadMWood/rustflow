use super::{Batch, CompletedEmpty, Gap, Original, Pending, Projection, Scope};
use crate::commands::{
    Success,
    catalog::{Details, NativeBackend, export_selected_with_invocations},
};
use flow_model::{
    Error,
    native_consumption::ConsumptionScope,
    native_selection::{CaptureSelectionRequest, SelectedCapture},
};
use flow_store::native_task::{CatalogCaptureWindowSelection, SqliteTaskStore};
use std::path::Path;

const UNAVAILABLE: Error = Error("CATALOG_CAPTURE_WINDOW_UNAVAILABLE");
const MAX_PENDING_MATERIALIZATIONS: usize = 64;

fn batch(input: &SelectedCapture) -> Result<Batch, Error> {
    let batch = &input.batch;
    Ok(Batch {
        revision: batch.capture.revision().ok_or(UNAVAILABLE)?.to_string(),
        commit: batch.commit.clone(),
        window: batch.capture.window.clone(),
        source_schema: batch.capture.schema.clone(),
        reader: input.reader.clone(),
        materializations: batch
            .materializations
            .iter()
            .map(|m| m.id.clone())
            .collect(),
    })
}

// Open and close the native snapshot here: a caller can request a historical
// cut but cannot supply any of its evidence, not even a genuine pending page.
// Everything observable (including gaps) comes from this one native read.
fn export(
    db: &Path,
    destination: &Path,
    run: &str,
    pins: &CatalogCaptureWindowSelection<'_>,
    pending: &CaptureSelectionRequest<'_>,
    expected: Expected<'_>,
) -> Result<Success, Error> {
    let store = SqliteTaskStore::open_read_only(db).map_err(|_| Error("CATALOG_SOURCE_FAILED"))?;
    let (read, point) = store
        .read_catalog_export_with_capture_window(run, pins, pending)
        .map_err(|_| UNAVAILABLE)?;
    drop(store);

    let [original] = point.original.batches() else {
        return Err(UNAVAILABLE);
    };
    let page = &point.pending.selection;
    let scope = ConsumptionScope::new(
        &read.deployment.namespace,
        pending.consumer,
        pending.target,
        pending.target_incarnation,
        pending.generation,
    )?;
    if point.original.digest() != expected.original
        || page.digest() != expected.pending
        || page.scope() != &scope
        || page
            .batches()
            .iter()
            .map(|b| b.batch.materializations.len())
            .sum::<usize>()
            > MAX_PENDING_MATERIALIZATIONS
        || point.pending.gaps.iter().any(|g| g.recorded_ms < 0)
    {
        return Err(UNAVAILABLE);
    }
    let empty = point.completed_empty;
    let projection = Projection {
        source: empty.source.clone(),
        source_revision_cut: empty.revision().ok_or(UNAVAILABLE)?.to_string(),
        original: Original {
            batch: batch(original)?,
            outcome_digest: point.producer_receipt.completion.outcome,
            selection_digest: point.original.digest().into(),
        },
        completed_empty: CompletedEmpty {
            commit: point.empty_receipt.completion.commit,
            window: empty.window,
            source_schema: empty.schema,
            outcome_digest: point.empty_receipt.completion.outcome,
            landing_materialization: (),
        },
        pending: Pending {
            scope: Scope {
                consumer: pending.consumer.into(),
                target: pending.target.into(),
                target_incarnation: pending.target_incarnation.into(),
                generation: pending.generation.to_string(),
                digest: scope.digest(),
            },
            policy_digest: point.pending_policy,
            selection_digest: page.digest().into(),
            after: point.pending_after.to_string(),
            limit: point.pending_limit,
            next_after: page.next_after().map(|n| n.to_string()),
            batches: page.batches().iter().map(batch).collect::<Result<_, _>>()?,
            gaps: point
                .pending
                .gaps
                .into_iter()
                .map(|gap| Gap {
                    materialization: gap.materialization,
                    capture_commit: gap.capture_commit,
                    actor: gap.decision.actor,
                    decision_digest: gap.decision.digest,
                    recorded_ms: gap.recorded_ms.to_string(),
                })
                .collect(),
        },
    };
    export_selected_with_invocations(
        NativeBackend::Sqlite,
        destination,
        run,
        read,
        None,
        None,
        Details {
            capture_window: Some(projection),
            ..Details::default()
        },
    )
}

struct Expected<'a> {
    original: &'a str,
    pending: &'a str,
}

mod operator;
pub(in crate::commands::catalog) use operator::execute;

#[cfg(test)]
mod browser_fixture;
