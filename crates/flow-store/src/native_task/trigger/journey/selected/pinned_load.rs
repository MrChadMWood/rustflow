//! Consumer-side composition only. The operator retains the binding and CAS
//! reference together; native trigger state is not the source of that authority.

use super::*;
use crate::native_task::{read_invocation, trigger::catalog};
use flow_model::{
    artifact_ref::ArtifactRef,
    native_selection::{CaptureSelection, CaptureSelectionRequest, ExactCaptureRequest},
    native_task::{Deployment, trigger_run_id},
    result_bundle::{Coverage, EmptyOutputSlot, MaterializedOutputContract, OutputEvidence},
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, num::NonZeroU64, os::unix::fs::PermissionsExt};

pub(in crate::native_task::trigger) mod atomic_handoff;
mod protected_handoff;

const SOURCE: &str = "orders";
const LOAD_KEY: &str = "load-original";
const BATCH_BYTES: &[u8] = b"fixture orders payload";
const PREFLIGHT_DB: &str = "RUSTFLOW_TEST_SENSOR_LOAD_DB";
const OWNER_CAS: &str = "RUSTFLOW_TEST_SENSOR_LOAD_OWNER_CAS";
const OPERATOR_RECORD: &str = "RUSTFLOW_TEST_SENSOR_LOAD_OPERATOR_RECORD";
const OWNER: &str = "workspace:r128:00000000000000000000000000000010";
const OTHER_OWNER: &str = "workspace:r128:00000000000000000000000000000011";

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

fn load_cut(selection: &CaptureSelection, output_contract: String) -> CatalogTaskCut {
    CatalogTaskCut {
        task: "load-orders".into(),
        definition: blob_digest(b"fixture singleton ordinary load-orders v1"),
        inputs: selection.digest().into(),
        output_contract,
    }
}

#[derive(Clone, Copy)]
struct LoadIntent<'a> {
    trigger: &'a str,
    occurrence: &'a str,
    key: &'a str,
}

const LOAD: LoadIntent<'static> = LoadIntent {
    trigger: RESTART_TRIGGER,
    occurrence: RESTART_EVALUATION,
    key: LOAD_KEY,
};

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
struct LoadBinding {
    deployment: Deployment,
    trigger: String,
    occurrence: String,
    key: String,
    root: InvocationId,
}

/// One trusted operator-retained value, not input supplied by the evaluator
/// or by the object being read. The existing ArtifactRef identifies the
/// exact bytes and custody namespace, not the identity of whoever sent it.
#[derive(Clone)]
struct RetainedLoad {
    binding: LoadBinding,
    recipe: ArtifactRef,
}

#[derive(Clone, Copy)]
struct OwnerCustody<'a> {
    namespace: &'a str,
    root: &'a Path,
}

/// Compare the operator's binding to the independently selected native
/// occurrence and root, then reopen the exact typed bytes in the selected
/// owner's CAS. The projected root is metadata only, not admission/delivery.
fn load_preflight(
    store: &SqliteTaskStore,
    intent: LoadIntent<'_>,
    owner: OwnerCustody<'_>,
    retained: Option<&RetainedLoad>,
) -> Result<(Invocation, ExactCaptureRequest, CaptureSelection)> {
    let retained = retained.ok_or(Rejection::Stale)?;
    let binding = &retained.binding;
    if retained.recipe.workspace_id() != owner.namespace
        || &binding.deployment != store.deployment()
        || binding.trigger != intent.trigger
        || binding.occurrence != intent.occurrence
        || binding.key != intent.key
    {
        return Err(Rejection::Conflict.into());
    }
    let evaluation = store
        .lookup_trigger_evaluation(intent.trigger, intent.occurrence)?
        .ok_or(Rejection::Stale)?;
    let request = evaluation
        .requests
        .iter()
        .find(|request| request.key == intent.key)
        .ok_or(Rejection::Stale)?;
    let run = store
        .lookup_trigger_run(intent.trigger, intent.key)?
        .ok_or(Rejection::Stale)?;
    let pin = request.catalog_cut()?.ok_or(Rejection::Invalid)?;
    if run.request != *request {
        return Err(Rejection::Conflict.into());
    }
    let cut = catalog::read_cut(&store.conn, pin)?.ok_or(Rejection::Stale)?;
    let root = cut.invocation(&run.id).ok_or(CommandError::Format)?;
    if root.id != binding.root {
        return Err(Rejection::Conflict.into());
    }
    let recipe = read_owned_recipe(owner, &retained.recipe)?;
    if recipe.as_request().exact_inputs.map(<[_]>::len) != Some(1) {
        return Err(Rejection::Invalid.into());
    }
    let selection = store.plan_capture_inputs(&recipe.as_request())?;
    if selection.digest() != root.inputs {
        return Err(Rejection::Conflict.into());
    }
    Ok((root, recipe, selection))
}

fn read_owned_recipe(
    owner: OwnerCustody<'_>,
    reference: &ArtifactRef,
) -> Result<ExactCaptureRequest> {
    if reference.workspace_id() != owner.namespace {
        return Err(Rejection::Conflict.into());
    }
    let cas = LocalArtifacts::open(owner.root, owner.namespace).map_err(CommandError::Artifact)?;
    let raw = cas
        .read_verified(reference, ExactCaptureRequest::MAX_BYTES as u64, deadline())
        .map_err(CommandError::Artifact)?;
    let raw = std::str::from_utf8(&raw).map_err(|_| Rejection::Invalid)?;
    ExactCaptureRequest::parse_retained(raw).map_err(CommandError::Selection)
}

#[test]
fn subprocess_preflights_retained_sensor_load() {
    let Some(path) = std::env::var_os(PREFLIGHT_DB) else {
        return;
    };
    let store = SqliteTaskStore::open_sensor_fixture(Path::new(&path), true).unwrap();
    assert_eq!(store.deployment().namespace, RESTART_WORKSPACE);
    let owner_path = std::env::var_os(OWNER_CAS).unwrap();
    let owner = OwnerCustody {
        namespace: OWNER,
        root: Path::new(&owner_path),
    };
    // Test-process transport only, not a durable wire format or a way to
    // authenticate an operator. Only the harness supplies this trusted value.
    let retained = std::env::var(OPERATOR_RECORD).ok().map(|record| {
        let (binding, recipe): (LoadBinding, String) = serde_json::from_str(&record).unwrap();
        RetainedLoad {
            binding,
            recipe: ArtifactRef::parse(recipe.as_bytes()).unwrap(),
        }
    });
    let report = match load_preflight(&store, LOAD, owner, retained.as_ref()) {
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
        Err(CommandError::Artifact(error)) => error.0.into(),
        other => panic!("unexpected preflight result: {other:?}"),
    };
    println!("LOAD_PREFLIGHT {report}");
}

fn check_fresh_preflight(
    db: &Path,
    owner_cas: &Path,
    retained: Option<&RetainedLoad>,
    expected: &str,
) {
    let (_, module) = module_path!().split_once("::").unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap());
    child
        .args([
            "--exact",
            &format!("{module}::subprocess_preflights_retained_sensor_load"),
            "--nocapture",
        ])
        .env(PREFLIGHT_DB, db)
        .env(OWNER_CAS, owner_cas)
        .env_remove(OPERATOR_RECORD);
    if let Some(retained) = retained {
        let recipe = String::from_utf8(retained.recipe.canonical_bytes().unwrap()).unwrap();
        child.env(
            OPERATOR_RECORD,
            serde_json::to_string(&(&retained.binding, recipe)).unwrap(),
        );
    }
    let child = child.output().unwrap();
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

fn retain_recipe(cas: &LocalArtifacts, raw: &str) -> ArtifactRef {
    cas.install(
        raw.as_bytes(),
        ExactCaptureRequest::MAX_BYTES as u64,
        deadline(),
    )
    .unwrap()
}

#[test]
fn sensor_pinned_load_reopens_exact_capture_and_refuses_substitution() {
    exercise_sensor_load(Exercise::Ordinary, None);
}

#[test]
fn sensor_pinned_load_checks_typed_same_root_protected_admission_prerequisite() {
    exercise_sensor_load(Exercise::Lookalike, None);
}

#[test]
fn sensor_pinned_load_atomically_admits_original_gated_root() {
    exercise_sensor_load(Exercise::AtomicGated, None);
}

#[test]
fn sensor_pinned_load_authorizes_only_original_gated_attempt() {
    exercise_sensor_load(Exercise::GatedWorker, None);
}

#[test]
fn sensor_pinned_load_requires_exact_capture_pass_before_reservation() {
    exercise_sensor_load(Exercise::VersionCheck, None);
}

#[test]
#[ignore = "requires an exact-built orders_merge_operator and a private TMPDIR under a non-root UID"]
fn sensor_pinned_load_refuses_split_role_stock_entry() {
    let binary = std::env::var_os("RUSTFLOW_TEST_INSTALLED_MERGE_ENGINE").unwrap();
    let binary = Path::new(&binary);
    assert!(binary.is_absolute() && binary.is_file());
    exercise_sensor_load(Exercise::GatedWorker, Some(binary));
}

#[test]
#[ignore = "run with the mapped orders_merge_split_roles launcher in sensor-association mode"]
fn sensor_pinned_load_checks_owner_role_association() {
    assert_eq!(
        fs::read_to_string("/merge-fixture").unwrap(),
        "sensor association\n"
    );
    assert_eq!(rustix::process::geteuid().as_raw(), 0);
    exercise_sensor_load(Exercise::OwnerRoleAssociation, None);
}

#[test]
#[ignore = "run with the mapped orders_merge_split_roles launcher in sensor-pass-runtime mode"]
fn sensor_pinned_load_checks_original_pass_held_lookup() {
    assert_eq!(
        fs::read_to_string("/merge-fixture").unwrap(),
        "sensor association\n"
    );
    assert_eq!(rustix::process::geteuid().as_raw(), 0);
    assert!(std::env::var_os("RUSTFLOW_TEST_SENSOR_HELD_LOOKUP").is_some());
    exercise_sensor_load(Exercise::PassHeldLookup, None);
}

#[test]
#[ignore = "run in the mapped orders_merge_split_roles launcher with --sensor-fresh-writer"]
fn sensor_pinned_load_recovers_fresh_original_zero_row_receipt() {
    assert_eq!(
        fs::read_to_string("/merge-fixture").unwrap(),
        "sensor fresh writer\n"
    );
    assert_eq!(rustix::process::geteuid().as_raw(), 0);
    exercise_sensor_load(Exercise::FreshWriter, None);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Exercise {
    Ordinary,
    Lookalike,
    AtomicGated,
    GatedWorker,
    OwnerRoleAssociation,
    VersionCheck,
    PassHeldLookup,
    FreshWriter,
}

fn exercise_sensor_load(exercise: Exercise, merge_sidecar: Option<&Path>) {
    let protected = exercise != Exercise::Ordinary;
    let executes = matches!(
        exercise,
        Exercise::GatedWorker | Exercise::OwnerRoleAssociation | Exercise::PassHeldLookup
    );
    let atomic = executes
        || matches!(
            exercise,
            Exercise::AtomicGated | Exercise::VersionCheck | Exercise::FreshWriter
        );
    // Unlike the older format-specific cases, a skipped run must not be
    // mistaken for positive evidence here.
    assert_eq!(FORMAT_VERSION, 70);
    let scratch = Scratch::new("sensor-pinned-load");
    let path = scratch.path().join("sensor.sqlite");
    let owner_scratch = Scratch::new("sensor-request-owner");
    let owner_root = owner_scratch.path();
    let mut store = SqliteTaskStore::initialize_sensor_fixture(&path, RESTART_WORKSPACE).unwrap();
    let cas = LocalArtifacts::initialize(scratch.path(), RESTART_WORKSPACE).unwrap();
    let owner_cas = LocalArtifacts::initialize(owner_root, OWNER).unwrap();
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
    let destination = protected.then(|| protected_handoff::DestinationPin::for_fixture(&frozen));
    let ordinary_contract = || blob_digest(b"fixture load result");
    let cut = load_cut(
        &frozen,
        destination.as_ref().map_or_else(
            ordinary_contract,
            protected_handoff::DestinationPin::contract,
        ),
    );
    store.publish_catalog_task_cut(&cut).unwrap();
    // The catalog issuer pre-binds one exact recipe to the root. The logical
    // ID is deterministic, so this does not require creating a run/task.
    let recipe = ExactCaptureRequest::from_request(&exact).unwrap();
    let original_record = recipe.canonical_json();
    let deployment = store.deployment().clone();
    let required_check = matches!(
        exercise,
        Exercise::VersionCheck | Exercise::PassHeldLookup | Exercise::FreshWriter
    )
    .then(|| atomic_handoff::required_check(materialization));
    let key = if atomic {
        atomic_handoff::provision(
            &deployment,
            &recipe,
            destination.as_ref().unwrap(),
            required_check.as_ref(),
        )
        .request_key(&cut.digest().unwrap())
        .unwrap()
    } else {
        LOAD_KEY.into()
    };
    let allowed = [TriggerRequest::for_catalog_task(&key, &cut).unwrap()];
    let root = cut
        .invocation(&trigger_run_id(&deployment.namespace, LOAD.trigger, &key).unwrap())
        .unwrap();
    let retained = RetainedLoad {
        binding: LoadBinding {
            deployment: deployment.clone(),
            trigger: LOAD.trigger.into(),
            occurrence: LOAD.occurrence.into(),
            key,
            root: root.id.clone(),
        },
        recipe: retain_recipe(&owner_cas, &original_record),
    };
    // Trusted fixture provisioning happens before the evaluator offers any
    // intent. It does not submit a destination task or create another run.
    let declaration = destination
        .as_ref()
        .map(|destination| destination.clone().bind(&retained));
    drop(owner_cas);

    let cursor = store.trigger_cursor(RESTART_TRIGGER).unwrap();
    let definition = definition_pin("capture evaluator v1");
    let evaluator = identity("poll-capture", &definition);
    let windows = [ObservationWindow {
        start: 0,
        end: 2,
        evidence: backlog.digest(),
    }];
    let selection_input = SelectionInput {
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
    };
    let selection = (!atomic).then(|| EvaluatorSelection::check(selection_input).unwrap());
    let (completion, bundle) = if let Some(selection) = &selection {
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
            .unwrap();
        (completion, bundle)
    } else {
        let detached = TriggerEvaluation {
            trigger: selection_input.trigger.into(),
            id: selection_input.occurrence.into(),
            expected_revision: cursor.revision,
            next_cursor: vec![2],
            requests: allowed.to_vec(),
        };
        assert!(matches!(
            store.accept_trigger_evaluation(&detached),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        let unissued = identity("unissued-capture-evaluator", &definition);
        let unissued = EvaluatorSelection::check(SelectionInput {
            evaluator: SelectedEvaluator {
                id: &unissued,
                definition: &definition,
            },
            ..selection_input
        })
        .unwrap();
        let fence = claim(&mut store, &worker, unissued.invocation());
        let (completion, bundle) = offer(&cas, &fence, "unissued-commit", &allowed);
        assert!(matches!(
            unissued.complete(
                &mut store,
                unissued.invocation(),
                &completion,
                &bundle,
                &cas,
                deadline(),
            ),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert!(store.lookup("unissued-commit").unwrap().is_none());
        assert_eq!(store.trigger_cursor(LOAD.trigger).unwrap(), cursor);

        let mut owner = authority::Authority::vacant(&deployment, LOAD.trigger, 0);
        let (_, issued) = owner.issue(selection_input).unwrap();
        let fence = claim(&mut store, &worker, &issued);
        let (completion, bundle) = offer(&cas, &fence, EVALUATOR_COMMIT, &allowed);
        owner
            .complete(&mut store, &issued, &completion, &bundle, &cas, deadline())
            .unwrap();
        (completion, bundle)
    }; // Discard evaluation reply; recover by occurrence after reopen.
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
    let corrected_selection = store.plan_capture_inputs(&corrected_exact).unwrap();
    let alternate_cut = load_cut(
        &corrected_selection,
        if protected {
            protected_handoff::DestinationPin::for_fixture(&corrected_selection).contract()
        } else {
            ordinary_contract()
        },
    );
    store.publish_catalog_task_cut(&alternate_cut).unwrap();
    if atomic {
        atomic_handoff::check(atomic_handoff::Fixture {
            store,
            path: &path,
            owner: OwnerCustody {
                namespace: OWNER,
                root: owner_root,
            },
            retained: &retained,
            root: &root,
            request: &allowed[0],
            worker: &worker,
            destination: destination.as_ref().unwrap(),
            correction: &corrected_exact,
            worker_cas: executes.then_some(&cas),
            version_check: required_check.as_ref().map(|slot| (slot, &cas)),
            merge_sidecar,
            owner_role_association: matches!(
                exercise,
                Exercise::OwnerRoleAssociation | Exercise::PassHeldLookup
            ),
            fresh_writer: exercise == Exercise::FreshWriter,
        });
        return;
    }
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

    let check = |retained: Option<&RetainedLoad>, expected: &str| {
        check_fresh_preflight(&path, owner_root, retained, expected);
    };
    let original_report = format!(
        "{} {} {} {} {}",
        root.id.run,
        root.id.revision,
        frozen.digest(),
        retained.recipe.blob_digest(),
        materialization.id,
    );
    assert_eq!(run.id, root.id.run);
    check(Some(&retained), &original_report);
    check(None, "missing");

    // Same bytes, genuine object, different owner scope. Nothing about the
    // hash or the native intent lets a different owner satisfy the selection.
    let other_cas = LocalArtifacts::initialize(owner_root, OTHER_OWNER).unwrap();
    let wrong_owner = RetainedLoad {
        recipe: retain_recipe(&other_cas, &original_record),
        ..retained.clone()
    };
    assert_eq!(
        wrong_owner.recipe.blob_digest(),
        retained.recipe.blob_digest()
    );
    check(Some(&wrong_owner), "conflict");

    let mut wrong_root = retained.clone();
    wrong_root.binding.root = alternate_cut.invocation(&run.id).unwrap().id;
    check(Some(&wrong_root), "conflict");
    wrong_root.binding.root = cut
        .invocation(&trigger_run_id(&deployment.namespace, LOAD.trigger, "other-load").unwrap())
        .unwrap()
        .id;
    check(Some(&wrong_root), "conflict");
    let mut wrong_occurrence = retained.clone();
    wrong_occurrence.binding.occurrence = "other-evaluation".into();
    check(Some(&wrong_occurrence), "conflict");
    let mut wrong_deployment = retained.clone();
    wrong_deployment.binding.deployment.incarnation = "other-incarnation".into();
    check(Some(&wrong_deployment), "conflict");

    let owner_cas = LocalArtifacts::open(owner_root, OWNER).unwrap();
    let changed_reader =
        BTreeMap::from([(original_schema.clone(), blob_digest(b"substitute reader"))]);
    for substitute in [
        &corrected_exact,
        &CaptureSelectionRequest {
            cut: head.revision,
            ..exact
        },
        &CaptureSelectionRequest {
            readers: &changed_reader,
            ..exact
        },
    ] {
        // Each substitute can resolve valid native history; a frozen intent
        // still cannot adopt it (even an identical artifact or same old ID).
        assert_ne!(
            reader.plan_capture_inputs(substitute).unwrap().digest(),
            frozen.digest()
        );
        let raw = ExactCaptureRequest::from_request(substitute)
            .unwrap()
            .canonical_json();
        // Even a hypothetical issuer mistake (an actual stored object pinned
        // to the wrong binding) cannot override the native selection digest.
        check(
            Some(&RetainedLoad {
                recipe: retain_recipe(&owner_cas, &raw),
                ..retained.clone()
            }),
            "conflict",
        );
    }
    check(
        Some(&RetainedLoad {
            recipe: retain_recipe(&owner_cas, "not a canonical capture request"),
            ..retained.clone()
        }),
        "invalid-record",
    );

    // A valid different recipe can yield the same native selection. It is
    // installed in the right namespace but is not an eligible replacement.
    let different_limit = CaptureSelectionRequest { limit: 1, ..exact };
    assert_eq!(
        reader.plan_capture_inputs(&different_limit).unwrap(),
        frozen
    );
    let different_record = ExactCaptureRequest::from_request(&different_limit)
        .unwrap()
        .canonical_json();
    let alternate = retain_recipe(&owner_cas, &different_record);
    assert_ne!(alternate, retained.recipe);
    assert_eq!(alternate.byte_count(), retained.recipe.byte_count());
    drop(owner_cas);

    // Scratch-only fault injection. With the exact object absent, neither the
    // equal-selection alternate nor the other owner's equal bytes suffice.
    let object = owner_root
        .join(OWNER)
        .join(retained.recipe.local_blob_name().unwrap());
    let saved_original = owner_root.join("saved-original");
    fs::rename(&object, &saved_original).unwrap();
    check(Some(&retained), "ARTIFACT_UNAVAILABLE");
    // Even at the selected location, canonical same-length alternate bytes
    // fail the existing verified read before parsing or replanning.
    fs::write(&object, different_record).unwrap();
    fs::set_permissions(&object, fs::Permissions::from_mode(0o400)).unwrap();
    check(Some(&retained), "ARTIFACT_DIGEST_MISMATCH");
    fs::rename(saved_original, object).unwrap();
    check(Some(&retained), &original_report);

    // Refusals and successful preflight are equally read-only. In particular,
    // the projected root was not inserted or made ready and the original input
    // is still pending.
    assert!(read_invocation(&reader.conn, &root.id).unwrap().is_none());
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

    if let Some(declaration) = declaration {
        protected_handoff::check(
            &path,
            OwnerCustody {
                namespace: OWNER,
                root: owner_root,
            },
            &retained,
            &root,
            &declaration,
            &corrected_exact,
            alternate,
        );
        let reader = SqliteTaskStore::open_sensor_fixture(&path, true).unwrap();
        assert_eq!(reader.pending_trigger_requests(1).unwrap(), pending);
        assert_eq!(
            reader.plan_pending_capture_inputs(&discovery).unwrap(),
            backlog
        );
        assert_eq!(reader.checkpoint(SOURCE).unwrap(), head);
        assert_eq!(
            reader.lookup_trigger_run(LOAD.trigger, LOAD.key).unwrap(),
            Some(run)
        );
        return;
    }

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
        selection
            .unwrap()
            .replay(&mut store, &completion, &bundle)
            .unwrap(),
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
