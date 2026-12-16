use super::super::{
    Details, NativeBackend, exact_check, exact_consumption, export_selected_with_invocations,
    invocation_detail, managed, project_with_invocations,
};
use super::{Batch, CompletedEmpty, Gap, Original, Pending, Projection, Recency, Scope};
use flow_model::{
    Error,
    native_consumption::ConsumptionScope,
    native_selection::{CaptureSelectionRequest, SelectedCapture},
};
use flow_store::native_task::{
    CatalogAcceptedRun, CatalogCaptureWindow, CatalogCaptureWindowCheckSelection,
    CatalogCaptureWindowDeliverySelection, CatalogCaptureWindowSelection, CatalogConsumptionPoint,
    CatalogConsumptionSelection, CatalogCrossRunCaptureDeliverySelection,
    CatalogExactCheckSelection, CatalogExportCaptureDelivery, CatalogOrderedPassSelection,
    CommandError, SqliteTaskStore,
    history_scope::{CatalogCapturePublication, CatalogRequest, ScopeGuard},
};
use serde_json::{Value, json};
use std::path::Path;

const UNAVAILABLE: Error = Error("CATALOG_CAPTURE_WINDOW_UNAVAILABLE");
const MAX_PENDING_MATERIALIZATIONS: usize = 64;

mod lineage;
#[cfg(test)]
mod sealed_json_fixture;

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
    check: Option<CheckPins>,
) -> Result<Value, Error> {
    let store = SqliteTaskStore::open_read_only(db).map_err(|_| Error("CATALOG_SOURCE_FAILED"))?;
    let (read, point, check) = if let Some(CheckPins {
        selection,
        result_id,
    }) = check
    {
        let (read, point) = store
            .read_catalog_export_with_capture_window_check(
                run,
                pins,
                pending,
                &CatalogCaptureWindowCheckSelection {
                    check: &selection,
                    result_id: &result_id,
                    original_selection_digest: expected.original,
                    pending_selection_digest: expected.pending,
                },
            )
            .map_err(|_| UNAVAILABLE)?;
        drop(store);
        // The native join verified that this original batch owns the exact
        // checked materialization, even when the evaluation is absent.
        let [original] = point.capture.original.batches() else {
            return Err(UNAVAILABLE);
        };
        let (subject, _) = &point.check;
        let check = exact_check::project(
            run,
            &read,
            &CatalogExactCheckSelection {
                evaluation_commit: point.evaluation_commit,
                ..selection
            },
            &subject.binding,
            &subject.coordinate,
            &point.check,
            Some(&original.batch.capture.schema),
        )?;
        (read, point.capture, Some(check))
    } else {
        let (read, point) = store
            .read_catalog_export_with_capture_window(run, pins, pending)
            .map_err(|_| UNAVAILABLE)?;
        drop(store);
        (read, point, None)
    };
    let projection = project(&read, point, pending, expected)?;
    export_selected_with_invocations(
        NativeBackend::Sqlite,
        destination,
        run,
        read,
        None,
        None,
        Details {
            capture_window: Some(projection),
            exact_check: check,
            ..Details::default()
        },
    )
}

fn project(
    read: &CatalogAcceptedRun,
    point: CatalogCaptureWindow,
    pending: &CaptureSelectionRequest<'_>,
    expected: Expected<'_>,
) -> Result<Projection, Error> {
    let [original] = point.original.batches() else {
        return Err(UNAVAILABLE);
    };
    let capture_recency = point
        .recency
        .map(|recency| {
            let [landing] = original.batch.materializations.as_slice() else {
                return Err(UNAVAILABLE);
            };
            Ok(Recency {
                commit: original.batch.commit.clone(),
                materialization: landing.id.clone(),
                at_ms: recency.at_ms.to_string(),
                max_age_ms: recency.max_age_ms.to_string(),
                accepted_ms: recency.accepted_ms.to_string(),
                fresh_until_ms: recency.fresh_until_ms.to_string(),
                status: recency.status,
            })
        })
        .transpose()?;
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
    Ok(Projection {
        source: empty.source.clone(),
        source_revision_cut: empty.revision().ok_or(UNAVAILABLE)?.to_string(),
        bound_check: point.bound_check,
        capture_recency,
        original: Original {
            batch: batch(original)?,
            outcome_digest: point.producer_receipt.completion.outcome,
            selection_digest: point.original.digest().into(),
            occurrence: None,
        },
        completed_empty: CompletedEmpty {
            commit: point.empty_receipt.completion.commit,
            window: empty.window,
            source_schema: empty.schema,
            outcome_digest: point.empty_receipt.completion.outcome,
            landing_materialization: (),
            occurrence: None,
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
    })
}

fn publish_sealed_json_inbox(
    db: &Path,
    destination: &Path,
    pins: &CatalogCaptureWindowSelection<'_>,
    pending: &CaptureSelectionRequest<'_>,
    confirmed: &CatalogConsumptionSelection,
    confirmation_commit: &str,
    pending_digest: &str,
) -> Result<Value, Error> {
    let store = SqliteTaskStore::open_read_only(db).map_err(|_| Error("CATALOG_SOURCE_FAILED"))?;
    let (read, point) = store
        .read_catalog_sealed_json_inbox(pins, pending, confirmed, confirmation_commit)
        .map_err(|_| UNAVAILABLE)?;
    drop(store);
    let expected = Expected {
        original: &point.confirmation.input_selection_digest,
        pending: pending_digest,
    };
    let mut window = project(&read, point.window, pending, expected)?;
    window.original.occurrence = point.batch_occurrence.map(Into::into);
    window.completed_empty.occurrence = point.empty_occurrence.map(Into::into);
    export_selected_with_invocations(
        NativeBackend::Sqlite,
        destination,
        &confirmed.consumer_invocation.run,
        read,
        None,
        None,
        Details {
            capture_window: Some(window),
            consumption: Some(exact_consumption::project(&point.confirmation)?),
            ..Details::default()
        },
    )
}

enum DeliverySelection<'a> {
    SameRun(CatalogCaptureWindowDeliverySelection<'a>),
    CrossRun {
        pins: CatalogCrossRunCaptureDeliverySelection<'a>,
        source_observation: Option<&'a lineage::SourceObservation>,
        target_observation_db: Option<&'a Path>,
        transform_declaration: Option<&'a Path>,
    },
}

fn publish_delivery(
    db: &Path,
    destination: &Path,
    run: &str,
    pins: &CatalogCaptureWindowSelection<'_>,
    pending: &CaptureSelectionRequest<'_>,
    expected: Expected<'_>,
    delivery: DeliverySelection<'_>,
) -> Result<Value, Error> {
    let store = SqliteTaskStore::open_read_only(db).map_err(|_| Error("CATALOG_SOURCE_FAILED"))?;
    let result = match &delivery {
        DeliverySelection::SameRun(p) => {
            store.read_catalog_export_with_capture_delivery(run, pins, pending, p)
        }
        DeliverySelection::CrossRun { pins: p, .. } => {
            store.read_catalog_export_with_cross_run_capture_delivery(run, pins, pending, p)
        }
    };
    let selected = result.map_err(|_| UNAVAILABLE)?;
    drop(store);
    let (read, details) = delivery_details(db, selected, pending, expected, &delivery)?;
    export_selected_with_invocations(
        NativeBackend::Sqlite,
        destination,
        run,
        read,
        None,
        None,
        details,
    )
}

fn publish_independent(
    db: &Path,
    destination: &Path,
    run: &str,
    pins: &CatalogCaptureWindowDeliverySelection<'_>,
) -> Result<Value, Error> {
    let store = SqliteTaskStore::open_read_only(db).map_err(|_| Error("CATALOG_SOURCE_FAILED"))?;
    let (read, point) = store
        .read_catalog_independent_delivery(run, pins)
        .map_err(|_| UNAVAILABLE)?;
    drop(store);
    let delivery = |point: &CatalogConsumptionPoint, reader: &str| -> Result<Value, Error> {
        let request = point.requested.capture.as_request();
        let evidence = exact_consumption::project(point)?;
        Ok(json!({
            "reader": reader,
            "scope": Scope {
                consumer: request.consumer.into(),
                target: request.target.into(),
                target_incarnation: request.target_incarnation.into(),
                generation: request.generation.to_string(),
                digest: evidence["scope_digest"].as_str().ok_or(UNAVAILABLE)?.into(),
            },
            "consumption": evidence,
        }))
    };
    let independent_delivery = json!({
        "format": "rustflow.catalog-independent-delivery/1",
        "producer_run": point.confirmed.producer_receipt.completion.fence.invocation.run,
        "source_schema": point.source_schema,
        "confirmed": delivery(&point.confirmed, &point.confirmed_reader)?,
        "held": delivery(&point.held, &point.held_reader)?,
        "hold": invocation_detail::project_point(&point.hold.invocation, Some(&point.hold)),
    });
    export_selected_with_invocations(
        NativeBackend::Sqlite,
        destination,
        run,
        read,
        None,
        None,
        Details {
            independent_delivery: Some(independent_delivery),
            ..Details::default()
        },
    )
}

fn publish_managed_delivery(
    db: &Path,
    (guard, request): (&mut ScopeGuard, &CatalogRequest),
    profile_digest: &str,
    window: &CatalogCaptureWindowSelection<'_>,
    pending: &CaptureSelectionRequest<'_>,
    expected: Expected<'_>,
    delivery: DeliverySelection<'_>,
) -> Result<Value, Error> {
    let DeliverySelection::CrossRun { pins, .. } = &delivery else {
        return Err(UNAVAILABLE);
    };
    let selected = CatalogCapturePublication {
        profile_digest,
        window,
        pending,
        delivery: pins,
    };
    let result = guard.publish_capture_catalog(request, selected, |selection, manifests| {
        let (read, details) = delivery_details(db, selection, pending, expected, &delivery)
            .map_err(|_| CommandError::Format)?;
        let projection = project_with_invocations(
            NativeBackend::Sqlite,
            &request.generation,
            &request.run,
            &read,
            manifests.to_vec(),
            None,
            details,
        )
        .map_err(|_| CommandError::Format)?;
        managed::candidate(&request.generation, projection)
    });
    managed::acknowledgment(request, result)
}

fn publish_ordered_pass(
    guard: &mut ScopeGuard,
    request: &CatalogRequest,
    profile_digest: &str,
    pins: &CatalogOrderedPassSelection<'_>,
) -> Result<Value, Error> {
    let result = guard.publish_ordered_pass_catalog(
        request,
        profile_digest,
        pins,
        |read, point, manifests| {
            let details = Details {
                consumption: Some(
                    exact_consumption::project(&point.consumption)
                        .map_err(|_| CommandError::Format)?,
                ),
                ordered_pass: Some(json!({
                    "format": "rustflow.catalog-ordered-pass/1",
                    "role": "required_for_admission",
                    "check": point.check,
                    "trigger": point.trigger,
                    "admission": point.admission,
                    "observations": {
                        "completed_empty": "not_selected",
                        "pending": "not_selected",
                        "destination": "not_observed",
                    },
                })),
                ..Details::default()
            };
            let projection = project_with_invocations(
                NativeBackend::Sqlite,
                &request.generation,
                &request.run,
                &read,
                manifests.to_vec(),
                None,
                details,
            )
            .map_err(|_| CommandError::Format)?;
            managed::candidate(&request.generation, projection)
        },
    );
    managed::acknowledgment(request, result)
}

fn delivery_details(
    db: &Path,
    (read, window, confirmed, held): CatalogExportCaptureDelivery,
    pending: &CaptureSelectionRequest<'_>,
    expected: Expected<'_>,
    delivery: &DeliverySelection<'_>,
) -> Result<(CatalogAcceptedRun, Details), Error> {
    let (source_observation, target_observation_db, transform_declaration) = match delivery {
        DeliverySelection::SameRun(_) => (None, None, None),
        DeliverySelection::CrossRun {
            source_observation,
            target_observation_db,
            transform_declaration,
            ..
        } => (
            *source_observation,
            *target_observation_db,
            *transform_declaration,
        ),
    };
    let capture_lineage = source_observation
        .map(|source| {
            lineage::project(
                db,
                &window,
                &confirmed,
                source,
                target_observation_db,
                transform_declaration,
            )
        })
        .transpose()?;
    let exact_check = window
        .bound_check
        .as_ref()
        .map(|check| {
            let (subject, source_schema) = window
                .original
                .batches()
                .iter()
                .chain(window.pending.selection.batches())
                .find_map(|selected| {
                    selected
                        .batch
                        .materializations
                        .iter()
                        .find(|materialization| {
                            materialization.commit == check.subject_commit
                                && materialization.check_subject() == check.subject
                        })
                        .map(|subject| (subject, selected.batch.capture.schema.as_str()))
                })
                .ok_or(UNAVAILABLE)?;
            exact_check::project_bound_capture(subject, check, source_schema)
        })
        .transpose()?;
    let invocation = invocation_detail::project_point(&held.invocation, Some(&held));
    let mut details = Details {
        capture_window: Some(project(&read, window, pending, expected)?),
        consumption: Some(exact_consumption::project(&confirmed)?),
        capture_lineage,
        exact_check,
        ..Details::default()
    };
    match delivery {
        DeliverySelection::SameRun(_) => {
            details.invocations = Some(json!({
                "format": "rustflow.catalog-invocation-evidence/1", "points": [invocation],
            }))
        }
        DeliverySelection::CrossRun { pins: p, .. } => {
            details.cross_run_delivery = Some(json!({
                "format": "rustflow.catalog-cross-run-delivery-evidence/1",
                "producer_run": p.delivery.producer_run,
                "empty_run": p.empty_run,
                "held_producer_run": p.held_producer_run,
                "held_producer_commit": p.delivery.held.producer_commit,
                "held": invocation,
            }))
        }
    }
    Ok((read, details))
}

struct CheckPins {
    selection: CatalogExactCheckSelection,
    result_id: String,
}

struct Expected<'a> {
    original: &'a str,
    pending: &'a str,
}

mod operator;
pub(crate) use operator::{execute, export_delivery, publish_managed};

#[cfg(test)]
mod browser_fixture;
