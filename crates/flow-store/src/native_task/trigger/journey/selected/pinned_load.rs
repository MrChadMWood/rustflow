//! Consumer-side composition only. The candidate supplies the typed recipe
//! separately; no production loader, typed catalog resolver or writer is added.

use super::*;
use crate::native_task::trigger::catalog;
use flow_model::{
    native_selection::{CaptureSelection, CaptureSelectionRequest, ExactCaptureRequest},
    result_bundle::{Coverage, EmptyOutputSlot, MaterializedOutputContract, OutputEvidence},
};
use std::{collections::BTreeMap, num::NonZeroU64};

const SOURCE: &str = "orders";
const LOAD_KEY: &str = "load-original";
const BATCH_BYTES: &[u8] = b"fixture orders payload";

fn capture(
    store: &mut SqliteTaskStore,
    cas: &LocalArtifacts,
    worker: &str,
    commit: &str,
    schema: &str,
    empty: bool,
) {
    let capture = EmptyCapture {
        source: SOURCE.into(),
        expected_revision: store.checkpoint(SOURCE).unwrap().revision,
        next_cursor: blob_digest(commit.as_bytes()),
        window: blob_digest(b"same logical orders window"),
        schema: schema.into(),
    };
    if empty {
        let fence = ordinary_claim(
            store,
            worker,
            commit,
            blob_digest(b"poll"),
            capture.contract_digest().unwrap(),
        );
        store
            .complete_empty_capture(
                &Completion {
                    fence,
                    commit: commit.into(),
                    status: OutcomeStatus::Succeeded,
                    outcome: capture.outcome_digest().unwrap(),
                },
                &capture,
            )
            .unwrap();
        return;
    }
    let slot = EmptyOutputSlot {
        coordinate: format!("asset_coordinate:{}", blob_digest(b"orders coordinate")),
        binding: format!("asset_binding:{}", blob_digest(b"orders binding")),
        asset: SOURCE.into(),
    };
    let contract = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
    let invocation = Invocation {
        id: InvocationId {
            run: commit.into(),
            revision: "v1".into(),
            task: "capture".into(),
        },
        definition: blob_digest(b"fixture capture"),
        inputs: blob_digest(b"poll"),
        output_contract: contract.digest(),
        loss_policy: LossPolicy::Hold,
    };
    let artifact = cas
        .install(BATCH_BYTES, BATCH_BYTES.len() as u64, deadline())
        .unwrap();
    let bundle = ResultBundle::new(
        RESTART_WORKSPACE,
        ProposedOutcome::Succeeded {
            returned: None,
            checks: vec![],
            outputs: vec![OutputEvidence {
                coordinate: slot.coordinate,
                binding: slot.binding,
                coverage: Coverage::Materialized(artifact),
            }],
        },
    )
    .unwrap();
    store
        .submit_capture_batch(&invocation, &contract, SOURCE, capture.expected_revision)
        .unwrap();
    let admission = store
        .claim(&invocation.id, worker, 60_000)
        .unwrap()
        .unwrap();
    store
        .complete_local_capture_batch(
            &Completion {
                fence: admission.fence,
                commit: commit.into(),
                status: OutcomeStatus::Succeeded,
                outcome: capture
                    .batch_outcome_digest(&bundle.outcome_digest())
                    .unwrap(),
            },
            &bundle,
            &capture,
            cas,
            BATCH_BYTES.len() as u64 + 1,
            deadline(),
        )
        .unwrap();
}

fn load_cut(selection: &CaptureSelection) -> CatalogTaskCut {
    CatalogTaskCut {
        task: "load-orders".into(),
        definition: blob_digest(b"fixture singleton ordinary load-orders v1"),
        inputs: selection.digest().into(),
        output_contract: blob_digest(b"fixture load result"),
    }
}

/// Read-only candidate handoff: the durable intent supplies the expected cut,
/// never the latest catalog entry or a digest asserted by the recipe supplier.
fn recover_input(
    store: &SqliteTaskStore,
    intent: &DiscoveredTriggerRequest,
    retained: Option<&str>,
) -> Result<(CatalogTaskCut, CaptureSelection)> {
    let pin = intent.request.catalog_cut()?.ok_or(Rejection::Invalid)?;
    let cut = catalog::read_cut(&store.conn, pin)?.ok_or(Rejection::Stale)?;
    let recipe = ExactCaptureRequest::parse_retained(retained.ok_or(Rejection::Stale)?)
        .map_err(CommandError::Selection)?;
    if recipe.as_request().exact_inputs.map(<[_]>::len) != Some(1) {
        return Err(Rejection::Invalid.into());
    }
    let selection = store.plan_capture_inputs(&recipe.as_request())?;
    if load_cut(&selection) != cut {
        return Err(Rejection::Conflict.into());
    }
    Ok((cut, selection))
}

#[test]
fn sensor_pinned_load_reopens_exact_capture_and_refuses_substitution() {
    // Unlike the older format-specific cases, a skipped run must not be
    // mistaken for positive evidence here.
    assert_eq!(FORMAT_VERSION, 70);
    let scratch = Scratch::new("sensor-pinned-load");
    let path = scratch.path().join("sensor.sqlite");
    let recipe_path = scratch.path().join("fixture-input.json");
    let mut store = SqliteTaskStore::initialize_sensor_fixture(&path, RESTART_WORKSPACE).unwrap();
    let cas = LocalArtifacts::initialize(scratch.path(), RESTART_WORKSPACE).unwrap();
    let worker = store.register_worker("fixture-worker").unwrap();
    let original_schema = blob_digest(b"schema-v1");
    let original_reader = blob_digest(b"reader-v1");
    let corrected_schema = blob_digest(b"schema-v2");
    let readers = BTreeMap::from([
        (original_schema.clone(), original_reader.clone()),
        (corrected_schema.clone(), blob_digest(b"reader-v2")),
    ]);
    let discovery = CaptureSelectionRequest {
        consumer: "orders-loader",
        target: "warehouse",
        target_incarnation: "warehouse-v1",
        generation: NonZeroU64::MIN,
        policy: &blob_digest(b"fixture processing policy"),
        source: SOURCE,
        cut: 2,
        after: 0,
        limit: 2,
        readers: &readers,
        exact_inputs: None,
    };
    capture(
        &mut store,
        &cas,
        &worker,
        "original",
        &original_schema,
        false,
    );
    capture(
        &mut store,
        &cas,
        &worker,
        "empty-poll",
        &original_schema,
        true,
    );
    assert_eq!(store.checkpoint(SOURCE).unwrap().revision, discovery.cut);
    assert!(store.materializations("empty-poll").unwrap().is_empty());
    let backlog = store.plan_pending_capture_inputs(&discovery).unwrap();
    let [selected] = backlog.batches() else {
        panic!("expected one original pending batch after the empty poll");
    };
    let [materialization] = selected.batch.materializations.as_slice() else {
        panic!("expected exactly one accepted materialization");
    };
    assert_eq!(selected.batch.commit, "original");
    assert_eq!(selected.batch.capture.schema, original_schema);
    assert_eq!(selected.reader, original_reader);
    let ids = [materialization.id.clone()];
    let exact = CaptureSelectionRequest {
        exact_inputs: Some(&ids),
        ..discovery
    };
    let frozen = store.plan_capture_inputs(&exact).unwrap();
    assert_eq!(frozen.batches(), backlog.batches());
    assert_eq!(frozen.scope(), backlog.scope());
    let cut = load_cut(&frozen);
    store.publish_catalog_task_cut(&cut).unwrap();
    let allowed = [TriggerRequest::for_catalog_task(LOAD_KEY, &cut).unwrap()];
    // Stand in for custody of the typed request preimage. This file is not a
    // production catalog/trigger feature and its contents are not trusted.
    fs::write(
        &recipe_path,
        ExactCaptureRequest::from_request(&exact)
            .unwrap()
            .canonical_json(),
    )
    .unwrap();

    let deployment = store.deployment().clone();
    let cursor = store.trigger_cursor(RESTART_TRIGGER).unwrap();
    let definition = definition_pin("capture evaluator v1");
    let evaluator = identity("poll-capture", &definition);
    let windows = [ObservationWindow {
        start: 0,
        end: 2,
        evidence: backlog.digest(),
    }];
    let selection = EvaluatorSelection::check(SelectionInput {
        deployment: &deployment,
        trigger: RESTART_TRIGGER,
        occurrence: RESTART_EVALUATION,
        cursor: &cursor,
        evaluator: SelectedEvaluator {
            id: &evaluator,
            definition: &definition,
        },
        feed: SOURCE,
        windows: &windows,
        max_requests: 1,
        allowed: &allowed,
    })
    .unwrap();
    let fence = claim(&mut store, &worker, selection.invocation());
    let (completion, bundle) = offer(&cas, &fence, EVALUATOR_COMMIT, &allowed);
    selection
        .complete(
            &mut store,
            selection.invocation(),
            &completion,
            &bundle,
            &cas,
            deadline(),
        )
        .unwrap(); // Discard evaluation reply; recover by occurrence after reopen.
    drop(store);

    let mut store = SqliteTaskStore::open_sensor_fixture(&path, false).unwrap();
    capture(
        &mut store,
        &cas,
        &worker,
        "corrected",
        &corrected_schema,
        false,
    );
    let head = store.checkpoint(SOURCE).unwrap();
    assert_eq!(head.revision, 3);
    let corrected = store.materializations("corrected").unwrap().remove(0);
    assert_ne!(corrected.id, materialization.id);
    assert_eq!(corrected.coordinate, materialization.coordinate);
    assert_eq!(corrected.artifact, materialization.artifact);
    let newer = CaptureSelectionRequest {
        cut: head.revision,
        ..discovery
    };
    assert_eq!(
        store
            .plan_pending_capture_inputs(&newer)
            .unwrap()
            .batches()
            .len(),
        2
    );
    let corrected_ids = [corrected.id];
    let corrected_exact = CaptureSelectionRequest {
        exact_inputs: Some(&corrected_ids),
        ..newer
    };
    let alternate_cut = load_cut(&store.plan_capture_inputs(&corrected_exact).unwrap());
    store.publish_catalog_task_cut(&alternate_cut).unwrap();
    drop(store);

    let reader = SqliteTaskStore::open_sensor_fixture(&path, true).unwrap();
    let accepted = reader
        .lookup_trigger_evaluation(RESTART_TRIGGER, RESTART_EVALUATION)
        .unwrap()
        .unwrap();
    let pending = reader.pending_trigger_requests(1).unwrap();
    let [intent] = pending.as_slice() else {
        panic!("expected retained load intent");
    };
    assert_eq!(intent.trigger, accepted.trigger);
    assert_eq!(
        accepted.requests.as_slice(),
        std::slice::from_ref(&intent.request)
    );
    assert_eq!(intent.request, allowed[0]);
    assert_eq!(
        reader.lookup(EVALUATOR_COMMIT).unwrap(),
        Some(Receipt {
            completion: completion.clone()
        })
    );
    assert!(matches!(
        recover_input(&reader, intent, None),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let changed_reader =
        BTreeMap::from([(original_schema.clone(), blob_digest(b"substitute reader"))]);
    for substitute in [
        corrected_exact,
        CaptureSelectionRequest {
            cut: head.revision,
            ..exact
        },
        CaptureSelectionRequest {
            readers: &changed_reader,
            ..exact
        },
    ] {
        // Each substitute can resolve valid native history; a frozen intent
        // still cannot adopt it (even an identical artifact or same old ID).
        assert_ne!(
            reader.plan_capture_inputs(&substitute).unwrap().digest(),
            frozen.digest()
        );
        let raw = ExactCaptureRequest::from_request(&substitute)
            .unwrap()
            .canonical_json();
        assert!(matches!(
            recover_input(&reader, intent, Some(&raw)),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    }
    let raw = fs::read_to_string(&recipe_path).unwrap();
    let (recovered_cut, input) = recover_input(&reader, intent, Some(&raw)).unwrap();
    assert_eq!(input, frozen);
    assert_eq!(recovered_cut, cut);
    assert_eq!(
        reader
            .lookup_trigger_run(&intent.trigger, &intent.request.key)
            .unwrap(),
        None
    );
    drop(reader);

    // Existing subprocess exits from the SQLite WAL hook before replying.
    // It discovers the original intent from the DB, with no recipe or wake.
    lose_restart_reply(&path, RestartMode::Atomic, None);
    let reader = SqliteTaskStore::open_sensor_fixture(&path, true).unwrap();
    let reopened_page = reader.pending_trigger_requests(1).unwrap();
    assert_eq!(reopened_page, pending);
    let [intent] = reopened_page.as_slice() else {
        panic!("expected the original pending intent after the lost reply");
    };
    let run = reader
        .lookup_trigger_run(&intent.trigger, &intent.request.key)
        .unwrap()
        .unwrap();
    assert_eq!(run.request, intent.request);
    assert_eq!(
        recover_input(
            &reader,
            intent,
            Some(&fs::read_to_string(&recipe_path).unwrap())
        )
        .unwrap()
        .1,
        frozen
    );
    drop(reader);

    let mut store = SqliteTaskStore::open_sensor_fixture(&path, false).unwrap();
    let substitute = TriggerRequest::for_catalog_task(LOAD_KEY, &alternate_cut).unwrap();
    assert!(matches!(
        store.create_or_get_trigger_run(&intent.trigger, &substitute),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        store
            .create_or_get_trigger_run(&intent.trigger, &intent.request)
            .unwrap(),
        run
    );
    assert_eq!(
        selection.replay(&mut store, &completion, &bundle).unwrap(),
        Receipt { completion }
    );
    let root = store.plan_catalog_trigger_task(&run).unwrap().unwrap();
    assert_eq!(root, recovered_cut.invocation(&run.id).unwrap());
    assert_eq!(root.inputs, input.digest());
    store.acknowledge_trigger_request(&run).unwrap();
    // A root and delivery ACK are not a destination dispatch or consumption ACK.
    assert_eq!(store.plan_catalog_trigger_task(&run).unwrap(), Some(root));
    assert!(store.pending_trigger_requests(1).unwrap().is_empty());
    assert_eq!(store.discover_trigger_requests(0, 2).unwrap(), pending);
    assert_eq!(
        store.plan_pending_capture_inputs(&discovery).unwrap(),
        backlog
    );
    assert_eq!(store.checkpoint(SOURCE).unwrap(), head);
    assert_eq!(store.trigger_cursor(RESTART_TRIGGER).unwrap().revision, 1);
}
