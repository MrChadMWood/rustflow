//! Cross-process probe called by the separately installed timer fixture.
//! The envelope is trusted test input, not an operator or runner protocol.

use super::*;
use flow_model::{
    native_selection::{CaptureSelection, CaptureSelectionRequest, ExactCaptureRequest},
    native_task::trigger_run_id,
};
use std::collections::BTreeMap;

const SCHEDULE: &str = "daily";
const TICK: &str = "schedule-tick-v1:86400";

fn preflight(
    store: &SqliteTaskStore,
    occurrence: &str,
    receipt: &Receipt,
    request: &CaptureSelectionRequest<'_>,
    expected_selection: &str,
) -> Result<CaptureSelection> {
    let completion = &receipt.completion;
    if &completion.fence.deployment != store.deployment()
        || completion.status != OutcomeStatus::Succeeded
    {
        return Err(Rejection::Conflict.into());
    }
    let evaluation = store
        .lookup_trigger_evaluation(SCHEDULE, occurrence)?
        .ok_or(Rejection::Stale)?;
    let run = store
        .lookup_trigger_run(SCHEDULE, TICK)?
        .ok_or(Rejection::Stale)?;
    // Request-key deduplication is not proof of the admitting occurrence.
    // The provisioner's resolve checked typed admission; here independently
    // compare the immutable native admission's evaluation ID.
    let (admitted_occurrence, ordinal, evidence, schedule_pin, target): (
        String,
        i64,
        Vec<u8>,
        Vec<u8>,
        String,
    ) = store.conn.query_row(
        "SELECT a.evaluation_id, a.ordinal, a.evidence, r.schedule_pin, r.target_digest
         FROM daily_schedule_admission a JOIN daily_schedule_registration r USING (trigger_key)
         WHERE a.trigger_key = ?1 AND a.request_key = ?2",
        [SCHEDULE, TICK],
        |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        },
    )?;
    let verified = flow_core::schedule::admission_evidence(
        &store.deployment().namespace,
        &schedule_pin,
        &target,
        ordinal,
        &evaluation,
        TICK,
    );
    let catalog_task = crate::native_task::trigger::catalog::read_cut(&store.conn, &target)?
        .and_then(|cut| cut.invocation(&run.id))
        .ok_or(Rejection::Stale)?;
    if admitted_occurrence != occurrence
        || verified.as_ref().map(<[u8; 32]>::as_slice) != Some(evidence.as_slice())
        || !evaluation.requests.contains(&run.request)
        || catalog_task.id != completion.fence.invocation
        || store.lookup(&completion.commit)?.as_ref() != Some(receipt)
    {
        return Err(Rejection::Conflict.into());
    }
    let selection = store.plan_capture_inputs(request)?;
    let [input] = selection.batches() else {
        return Err(Rejection::Conflict.into());
    };
    let [_] = input.batch.materializations.as_slice() else {
        return Err(Rejection::Conflict.into());
    };
    if input.batch.commit != completion.commit || selection.digest() != expected_selection {
        return Err(Rejection::Conflict.into());
    }
    Ok(selection)
}

#[test]
#[ignore = "called with the original format-70 database and pins by the installed timer fixture"]
fn read_original_format70_capture() {
    assert_eq!(FORMAT_VERSION, 70);
    let path = std::env::var_os("RUSTFLOW_TEST_INSTALLED_CAPTURE_DB").unwrap();
    let path = Path::new(&path);
    let pins = std::env::var("RUSTFLOW_TEST_INSTALLED_CAPTURE_PINS").unwrap();
    let (occurrence, receipt, raw, digest): (String, Receipt, String, String) =
        serde_json::from_str(&pins).unwrap();
    let recipe = ExactCaptureRequest::parse_retained(&raw).unwrap();
    let request = recipe.as_request();
    let store = SqliteTaskStore::open_read_only(path).unwrap();
    assert_eq!(
        store.checkpoint(request.source).unwrap().revision,
        request.cut
    );
    let exact = preflight(&store, &occurrence, &receipt, &request, &digest).unwrap();
    let [input] = exact.batches() else {
        unreachable!()
    };
    let [material] = input.batch.materializations.as_slice() else {
        unreachable!()
    };

    assert!(matches!(
        preflight(
            &store,
            "not-the-designated-occurrence",
            &receipt,
            &request,
            &digest
        ),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let mut substituted = receipt.clone();
    substituted.completion.outcome = blob_digest(b"another outcome");
    assert!(matches!(
        preflight(&store, &occurrence, &substituted, &request, &digest),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let replacement_readers = BTreeMap::from([(
        input.batch.capture.schema.clone(),
        blob_digest(b"another reader for the same schema"),
    )]);
    let replacement = CaptureSelectionRequest {
        readers: &replacement_readers,
        ..request
    };
    // Valid history and a well-formed reader map are not the original pin.
    assert_ne!(
        store.plan_capture_inputs(&replacement).unwrap().digest(),
        digest
    );
    assert!(matches!(
        preflight(&store, &occurrence, &receipt, &replacement, &digest),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let future_cut = CaptureSelectionRequest {
        cut: request.cut + 1,
        ..request
    };
    assert!(matches!(
        preflight(&store, &occurrence, &receipt, &future_cut, &digest),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));

    // Feed the native exact result into the same evaluator selection code as
    // the format-77 journey; this prepares metadata, NOT a published cut,
    // authenticated evaluator grant, accepted intent, or load invocation.
    let observation_pin = |selection_digest: &str| {
        blob_digest(
            &serde_json::to_vec(&(
                "rustflow/test/installed-capture-sensor-observation/v1",
                &occurrence,
                &receipt,
                selection_digest,
            ))
            .unwrap(),
        )
    };
    let original_observation = observation_pin(exact.digest());
    let replacement_observation =
        observation_pin(store.plan_capture_inputs(&replacement).unwrap().digest());
    let observation = [ObservationWindow {
        start: request.after.try_into().unwrap(),
        end: request.cut.try_into().unwrap(),
        evidence: &original_observation,
    }];
    let cut = CatalogTaskCut {
        task: "load-original-installed-batch".into(),
        definition: definition_pin("fixture load installed capture"),
        inputs: exact.digest().into(),
        output_contract: blob_digest(b"fixture load output"),
    };
    let allowed = [TriggerRequest::for_catalog_task("load-captured-batch", &cut).unwrap()];
    let sensor = "read-installed-capture";
    let sensor_occurrence = "read-original-installed-batch";
    let cursor = store.trigger_cursor(sensor).unwrap();
    let definition = definition_pin("fixture observe installed capture");
    let evaluator = identity("fixture-read-only-installed-capture", &definition);
    let selection = SelectionInput {
        deployment: store.deployment(),
        trigger: sensor,
        occurrence: sensor_occurrence,
        cursor: &cursor,
        evaluator: SelectedEvaluator {
            id: &evaluator,
            definition: &definition,
        },
        feed: request.source,
        windows: &observation,
        max_requests: 1,
        allowed: &allowed,
    };
    let prepared = EvaluatorSelection::check(selection).unwrap();
    assert_ne!(
        prepared.invocation(),
        EvaluatorSelection::check(SelectionInput {
            windows: &[ObservationWindow {
                evidence: &replacement_observation,
                ..observation[0]
            }],
            ..selection
        })
        .unwrap()
        .invocation(),
    );
    let load_id = trigger_run_id(&store.deployment().namespace, sensor, &allowed[0].key).unwrap();
    let root = cut.invocation(&load_id).unwrap();
    assert!(store.read_catalog_invocation(&root.id).unwrap().is_none());
    assert!(store.read_catalog_invocation(&evaluator).unwrap().is_none());
    assert!(
        store
            .lookup_trigger_evaluation(sensor, sensor_occurrence)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .lookup_trigger_run(sensor, &allowed[0].key)
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        SqliteTaskStore::open_sensor_fixture(path, true),
        Err(CommandError::Format)
    ));
    println!(
        "ORIGINAL_FORMAT70_SELECTION occurrence={} commit={} cut={} materialization={} schema={} reader={} selection={} same_store=FORMAT_REFUSED",
        occurrence,
        input.batch.commit,
        request.cut,
        material.id,
        input.batch.capture.schema,
        input.reader,
        exact.digest(),
    );
}
