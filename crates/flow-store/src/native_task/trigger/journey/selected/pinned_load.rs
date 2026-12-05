//! Consumer-side composition only. An external fixture issuer supplies the
//! exact typed record and its expected pin; native trigger state retains neither.

use super::*;
use crate::native_task::trigger::catalog;
use flow_model::{
    native_selection::{CaptureSelection, CaptureSelectionRequest, ExactCaptureRequest},
    result_bundle::{Coverage, EmptyOutputSlot, MaterializedOutputContract, OutputEvidence},
};
use std::{
    collections::BTreeMap,
    io::{self, Read},
    num::NonZeroU64,
    process::Stdio,
};

const SOURCE: &str = "orders";
const LOAD_KEY: &str = "load-original";
const BATCH_BYTES: &[u8] = b"fixture orders payload";
const PREFLIGHT_DB: &str = "RUSTFLOW_TEST_SENSOR_LOAD_DB";
const ISSUED_CUT: &str = "RUSTFLOW_TEST_SENSOR_LOAD_ISSUED_CUT";
const ISSUED_RECORD: &str = "RUSTFLOW_TEST_SENSOR_LOAD_ISSUED_RECORD";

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

/// Trusted test harness provisioning for this deployment/trigger/occurrence/key,
/// independent of the supplied record. These are not new native retained fields.
#[derive(Clone, Copy)]
struct IssuedPins<'a> {
    cut: &'a str,
    record: &'a str,
}

/// Read-only check of the retained occurrence -> request -> run -> plan chain.
/// A reconstructed root is metadata only, not admission or delivery.
fn load_preflight(
    store: &SqliteTaskStore,
    issued: IssuedPins<'_>,
    retained: Option<&str>,
) -> Result<(Invocation, ExactCaptureRequest, CaptureSelection)> {
    let evaluation = store
        .lookup_trigger_evaluation(RESTART_TRIGGER, RESTART_EVALUATION)?
        .ok_or(Rejection::Stale)?;
    let request = evaluation
        .requests
        .iter()
        .find(|request| request.key == LOAD_KEY)
        .ok_or(Rejection::Stale)?;
    let run = store
        .lookup_trigger_run(RESTART_TRIGGER, LOAD_KEY)?
        .ok_or(Rejection::Stale)?;
    let pin = request.catalog_cut()?.ok_or(Rejection::Invalid)?;
    if run.request != *request || pin != issued.cut {
        return Err(Rejection::Conflict.into());
    }
    let cut = catalog::read_cut(&store.conn, pin)?.ok_or(Rejection::Stale)?;
    let raw = retained.ok_or(Rejection::Stale)?;
    let recipe = ExactCaptureRequest::parse_retained(raw).map_err(CommandError::Selection)?;
    // Selection identity does not cover unused reader entries or every
    // request field. Check the byte pin separately, never supplied by `raw`.
    if blob_digest(raw.as_bytes()) != issued.record {
        return Err(Rejection::Conflict.into());
    }
    if recipe.as_request().exact_inputs.map(<[_]>::len) != Some(1) {
        return Err(Rejection::Invalid.into());
    }
    let selection = store.plan_capture_inputs(&recipe.as_request())?;
    if load_cut(&selection) != cut {
        return Err(Rejection::Conflict.into());
    }
    let root = cut.invocation(&run.id).ok_or(CommandError::Format)?;
    Ok((root, recipe, selection))
}

#[test]
fn subprocess_preflights_retained_sensor_load() {
    let Some(path) = std::env::var_os(PREFLIGHT_DB) else {
        return;
    };
    let store = SqliteTaskStore::open_sensor_fixture(Path::new(&path), true).unwrap();
    assert_eq!(store.deployment().namespace, RESTART_WORKSPACE);
    let issued_cut = std::env::var(ISSUED_CUT).unwrap();
    let issued_record = std::env::var(ISSUED_RECORD).unwrap();
    let issued = IssuedPins {
        cut: &issued_cut,
        record: &issued_record,
    };
    // The record transport is separate from the trusted fixture configuration.
    // Bound the read as well as the canonical parser.
    let mut raw = String::new();
    io::stdin()
        .take(ExactCaptureRequest::MAX_BYTES as u64 + 1)
        .read_to_string(&mut raw)
        .unwrap();
    let report = match load_preflight(&store, issued, (!raw.is_empty()).then_some(raw.as_str())) {
        Ok((root, recipe, selection)) => {
            let [batch] = selection.batches() else {
                panic!("expected one exact batch");
            };
            let [materialization] = batch.batch.materializations.as_slice() else {
                panic!("expected one exact materialization");
            };
            assert_eq!(root.inputs, selection.digest());
            format!(
                "{} {} {} {} {}",
                root.id.run,
                root.id.revision,
                selection.digest(),
                blob_digest(recipe.canonical_json().as_bytes()),
                materialization.id,
            )
        }
        Err(CommandError::Rejected(Rejection::Stale)) => "missing".into(),
        Err(CommandError::Rejected(Rejection::Conflict)) => "conflict".into(),
        Err(CommandError::Selection(_)) => "invalid-record".into(),
        other => panic!("unexpected preflight result: {other:?}"),
    };
    println!("LOAD_PREFLIGHT {report}");
}

fn check_fresh_preflight(db: &Path, issued: IssuedPins<'_>, record: Option<&Path>, expected: &str) {
    let (_, module) = module_path!().split_once("::").unwrap();
    let input = record.map_or_else(Stdio::null, |path| {
        Stdio::from(fs::File::open(path).unwrap())
    });
    let child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            &format!("{module}::subprocess_preflights_retained_sensor_load"),
            "--nocapture",
        ])
        .env(PREFLIGHT_DB, db)
        .env(ISSUED_CUT, issued.cut)
        .env(ISSUED_RECORD, issued.record)
        .stdin(input)
        .output()
        .unwrap();
    assert!(child.status.success(), "{child:?}");
    let stdout = String::from_utf8(child.stdout).unwrap();
    assert_eq!(
        stdout
            .lines()
            .filter_map(|line| line.split_once("LOAD_PREFLIGHT ").map(|(_, report)| report))
            .collect::<Vec<_>>(),
        [expected],
        "{stdout}"
    );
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
    // The trusted fixture publisher issues a pin for the exact canonical
    // request under this cut. The separate scratch file is only byte custody.
    let recipe = ExactCaptureRequest::from_request(&exact).unwrap();
    let original_record = recipe.canonical_json();
    let record_pin = blob_digest(original_record.as_bytes());
    let cut_pin = cut.digest().unwrap();
    let issued = IssuedPins {
        cut: &cut_pin,
        record: &record_pin,
    };
    fs::write(&recipe_path, original_record).unwrap();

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
    assert_eq!(reader.ready(None, 1).unwrap().scanned, 0);

    let changed_path = scratch.path().join("changed-input.json");
    check_fresh_preflight(&path, issued, None, "missing");
    check_fresh_preflight(
        &path,
        IssuedPins {
            cut: &alternate_cut.digest().unwrap(),
            ..issued
        },
        Some(&recipe_path),
        "conflict",
    );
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
        fs::write(&changed_path, &raw).unwrap();
        check_fresh_preflight(&path, issued, Some(&changed_path), "conflict");
        // Even a hypothetical issuer mistake (matching byte pin for the
        // wrong record) cannot override the durable native selection digest.
        check_fresh_preflight(
            &path,
            IssuedPins {
                record: &blob_digest(raw.as_bytes()),
                ..issued
            },
            Some(&changed_path),
            "conflict",
        );
    }

    // This is a valid but different typed request yielding the *same*
    // selection. Only the separately issued exact-record pin can reject it.
    let different_limit = CaptureSelectionRequest { limit: 1, ..exact };
    assert_eq!(
        reader.plan_capture_inputs(&different_limit).unwrap(),
        frozen
    );
    let different_recipe = ExactCaptureRequest::from_request(&different_limit).unwrap();
    assert_ne!(different_recipe, recipe);
    fs::write(&changed_path, different_recipe.canonical_json()).unwrap();
    check_fresh_preflight(&path, issued, Some(&changed_path), "conflict");
    fs::write(&changed_path, "not a canonical capture request").unwrap();
    check_fresh_preflight(&path, issued, Some(&changed_path), "invalid-record");

    let root = cut.invocation(&run.id).unwrap();
    check_fresh_preflight(
        &path,
        issued,
        Some(&recipe_path),
        &format!(
            "{} {} {} {} {}",
            root.id.run,
            root.id.revision,
            frozen.digest(),
            issued.record,
            materialization.id,
        ),
    );
    // Refusals and successful preflight are equally read-only. In particular,
    // nothing is ready to launch and the original input is still pending.
    assert_eq!(reader.ready(None, 1).unwrap().scanned, 0);
    assert_eq!(reader.pending_trigger_requests(1).unwrap(), pending);
    assert_eq!(
        reader.plan_pending_capture_inputs(&discovery).unwrap(),
        backlog
    );
    assert_eq!(
        reader
            .lookup_trigger_run(&intent.trigger, &intent.request.key)
            .unwrap(),
        Some(run.clone())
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
    assert_eq!(
        store.plan_catalog_trigger_task(&run).unwrap().as_ref(),
        Some(&root)
    );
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
