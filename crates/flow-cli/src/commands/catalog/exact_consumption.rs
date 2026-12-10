//! A local operator's explicit pins for one retained native consumption point.
use super::{Details, Error, NativeBackend, Success, export_selected_with_invocations};
use flow_model::{
    asset::content_ref,
    native_consumption::ConsumptionScope,
    native_selection::{CaptureSelectionRequest, ExactCaptureRequest},
    native_task::{Deployment, InvocationId, valid_digest, valid_key},
};
use flow_store::native_task::{
    CatalogConsumptionEvidence, CatalogConsumptionPoint, CatalogConsumptionSelection,
    SqliteTaskStore,
};
use rustix::fs::{Mode, OFlags, open};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    ffi::{OsStr, OsString},
    fs::File,
    num::NonZeroU64,
    path::Path,
};

const INVALID: Error = Error("INVALID_CATALOG_CONSUMPTION_PINS");
const UNAVAILABLE: Error = Error("CATALOG_SELECTION_UNAVAILABLE");
const BINDING: Error = Error("CATALOG_CONSUMPTION_BINDING");
const FORMAT: &str = "rustflow.catalog-consumption-pins/1";
const MAX_BYTES: usize = 8 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Pins {
    format: String,
    workspace: String,
    incarnation: String,
    run: String,
    source: String,
    source_revision_cut: i64,
    after: i64,
    limit: u32,
    schema_digest: String,
    reader_digest: String,
    consumer: String,
    target: String,
    target_incarnation: String,
    generation: NonZeroU64,
    policy_digest: String,
    input_selection_digest: String,
    producer_commit: String,
    materialization: String,
    binding: String,
    coordinate: String,
    consumer_run: String,
    consumer_revision: String,
    consumer_task: String,
    operation: String,
}

pub(super) fn execute(
    db: &Path,
    destination: &Path,
    run: &OsStr,
    args: &[OsString],
) -> Result<Success, Error> {
    let [flag, path] = args else {
        return Err(Error("INVALID_ARGUMENTS"));
    };
    if flag != "--exact-consumption" {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    let run = run.to_str().filter(|run| valid_key(run)).ok_or(INVALID)?;
    // Bound reads of a caller-provisioned regular file. In particular, opening
    // a FIFO must not wait for a writer, and the final path cannot be a symlink.
    let file = File::from(
        open(
            Path::new(path),
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOFOLLOW,
            Mode::empty(),
        )
        .map_err(|_| INVALID)?,
    );
    if !file.metadata().map_err(|_| INVALID)?.is_file() {
        return Err(INVALID);
    }
    let bytes = flow_inspect::header::read_bounded(file, MAX_BYTES).map_err(|_| INVALID)?;
    let pins: Pins = serde_json::from_slice(&bytes).map_err(|_| INVALID)?;
    if pins.format != FORMAT
        || ![
            &pins.workspace,
            &pins.incarnation,
            &pins.run,
            &pins.producer_commit,
            &pins.operation,
        ]
        .into_iter()
        .all(|key| valid_key(key))
        || pins.after >= pins.source_revision_cut
        || !valid_digest(&pins.input_selection_digest)
        || content_ref(&pins.binding, "asset_binding").is_err()
        || content_ref(&pins.coordinate, "asset_coordinate").is_err()
    {
        return Err(INVALID);
    }
    if pins.run != run {
        return Err(BINDING);
    }
    let consumer_invocation = InvocationId {
        run: pins.consumer_run,
        revision: pins.consumer_revision,
        task: pins.consumer_task,
    };
    if !consumer_invocation.is_valid() {
        return Err(INVALID);
    }
    let selection = CatalogConsumptionSelection {
        deployment: Deployment {
            namespace: pins.workspace,
            incarnation: pins.incarnation,
        },
        capture: ExactCaptureRequest::from_request(&CaptureSelectionRequest {
            consumer: &pins.consumer,
            target: &pins.target,
            target_incarnation: &pins.target_incarnation,
            generation: pins.generation,
            policy: &pins.policy_digest,
            source: &pins.source,
            cut: pins.source_revision_cut,
            after: pins.after,
            limit: pins.limit,
            readers: &BTreeMap::from([(pins.schema_digest, pins.reader_digest)]),
            exact_inputs: Some(std::slice::from_ref(&pins.materialization)),
        })
        .map_err(|_| INVALID)?,
        producer_commit: pins.producer_commit,
        consumer_invocation,
        operation: pins.operation,
    };
    let store = SqliteTaskStore::open_read_only(db).map_err(|_| Error("CATALOG_SOURCE_FAILED"))?;
    let (read, _, point) = store
        .read_catalog_export_with_consumption(run, &[], &[], &[], &selection)
        .map_err(|_| UNAVAILABLE)?;
    drop(store);
    // Even an Unknown result must reconstruct the independently pinned plan.
    if point.input_selection_digest != pins.input_selection_digest {
        return Err(UNAVAILABLE);
    }
    let materialization = &point.materialization;
    // Narrow run detail: the exact producing receipt must belong to the
    // selected run alongside the exact output binding and coordinate.
    if materialization.binding != pins.binding
        || materialization.coordinate != pins.coordinate
        || !read
            .tasks
            .iter()
            .any(|row| row.receipt == point.producer_receipt)
    {
        return Err(BINDING);
    }
    let evidence = project(&point)?;
    export_selected_with_invocations(
        NativeBackend::Sqlite,
        destination,
        run,
        read,
        None,
        None,
        Details {
            consumption: Some(evidence),
            ..Details::default()
        },
    )
}

pub(super) fn project(point: &CatalogConsumptionPoint) -> Result<Value, Error> {
    let request = point.requested.capture.as_request();
    let materialization = &point.materialization;
    let scope = ConsumptionScope::new(
        &point.requested.deployment.namespace,
        request.consumer,
        request.target,
        request.target_incarnation,
        request.generation,
    )?;
    let retained = match &point.evidence {
        CatalogConsumptionEvidence::Unknown => None,
        CatalogConsumptionEvidence::Confirmed(confirmed) => Some(json!({
            "commit": confirmed.consumer_receipt.completion.commit,
            "outcome_digest": confirmed.consumer_receipt.completion.outcome,
        })),
    };
    // Allowlist metadata. Do not serialize the native receipt, confirmation,
    // request configuration, artifact locator, or destination evidence.
    Ok(json!({
        "format": "rustflow.catalog-consumption-evidence/1",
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
    }))
}

#[cfg(test)]
mod browser_fixture;
