//! Private source-built composition. There is no CLI/config selector: the
//! disposable fixture is the trusted owner of these exact pins.
use super::{Details, Error, NativeBackend, Success, export_selected_with_invocations};
use flow_model::native_consumption::ConsumptionScope;
use flow_store::native_task::{
    CatalogConsumptionEvidence, CatalogConsumptionSelection, SqliteTaskStore,
};
use serde_json::json;
use std::path::Path;

const UNAVAILABLE: Error = Error("CATALOG_SELECTION_UNAVAILABLE");
const BINDING: Error = Error("CATALOG_CONSUMPTION_BINDING");

fn publish(
    db: &Path,
    destination: &Path,
    run: &str,
    pins: &CatalogConsumptionSelection,
    binding: &str,
    coordinate: &str,
) -> Result<Success, Error> {
    let store = SqliteTaskStore::open_read_only(db).map_err(|_| Error("CATALOG_SOURCE_FAILED"))?;
    let (read, _, point) = store
        .read_catalog_export_with_consumption(run, &[], &[], &[], pins)
        .map_err(|_| UNAVAILABLE)?;
    drop(store);
    let materialization = point.materialization;
    // Narrow run detail: the exact producing receipt must belong to the
    // selected run alongside the exact output binding and coordinate.
    if materialization.binding != binding
        || materialization.coordinate != coordinate
        || !read
            .tasks
            .iter()
            .any(|row| row.receipt == point.producer_receipt)
    {
        return Err(BINDING);
    }
    let request = point.requested.capture.as_request();
    let scope = ConsumptionScope::new(
        &read.deployment.namespace,
        request.consumer,
        request.target,
        request.target_incarnation,
        request.generation,
    )?;
    let retained = match point.evidence {
        CatalogConsumptionEvidence::Unknown => None,
        CatalogConsumptionEvidence::Confirmed(confirmed) => Some(json!({
            "commit": confirmed.consumer_receipt.completion.commit,
            "outcome_digest": confirmed.consumer_receipt.completion.outcome,
        })),
    };
    // Allowlist metadata. Do not serialize the native receipt, confirmation,
    // request configuration, artifact locator, or destination evidence.
    let evidence = json!({
        "format": "rustflow.fixture-catalog-consumption/1",
        "source": request.source,
        "source_revision_cut": request.cut.to_string(),
        "scope_digest": scope.digest(),
        "input_selection_digest": point.input_selection_digest,
        "producer_commit": point.producer_receipt.completion.commit,
        "materialization": materialization.id,
        "binding": materialization.binding,
        "coordinate": materialization.coordinate,
        "consumer_invocation": point.requested.consumer_invocation,
        "operation": point.requested.operation,
        "retained_confirmation": retained,
    });
    export_selected_with_invocations(
        NativeBackend::Sqlite,
        destination,
        run,
        read,
        None,
        None,
        Details {
            fixture_consumption: Some(evidence),
            ..Details::default()
        },
    )
}

mod browser_fixture;
