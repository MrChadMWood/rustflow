use super::*;
use crate::native_artifacts::LocalArtifacts;
use crate::test_scratch::Scratch;
use std::{fs, os::unix::fs::PermissionsExt, time::Instant};

mod check_binding;
mod completed_empty;
mod mixed;
mod partial_physical;
mod placed;
mod restore_target;
mod staging_retry;
mod workspace_catalog;

const ASSET: &str = "warehouse:preview/rows";
const SIBLING: &str = "warehouse:preview/summary";
const UNSELECTED: &str = "warehouse:preview/unselected";

fn plan() -> PreviewMaterialization {
    PreviewMaterialization::new("producer", &blob_digest(b"revision"), ASSET).unwrap()
}

fn batch_plan(assets: &[&str]) -> PreviewMaterialization {
    PreviewMaterialization::new_batch(
        "producer",
        &blob_digest(b"revision"),
        &assets
            .iter()
            .map(|key| (*key).to_owned())
            .collect::<Vec<_>>(),
    )
    .unwrap()
}

fn subset_plan(assets: &[&str], requested: &str) -> Result<PreviewMaterialization> {
    PreviewMaterialization::new_subset(
        "producer",
        &blob_digest(b"revision"),
        &assets.iter().map(|key| (*key).into()).collect::<Vec<_>>(),
        requested,
    )
}

fn subset_batch_plan(assets: &[&str], requested: &[&str]) -> Result<PreviewMaterialization> {
    PreviewMaterialization::new_subset_batch(
        "producer",
        &blob_digest(b"revision"),
        &assets.iter().map(|key| (*key).into()).collect::<Vec<_>>(),
        &requested
            .iter()
            .map(|key| (*key).into())
            .collect::<Vec<_>>(),
    )
}

fn batch_refs(cas: &LocalArtifacts) -> BTreeMap<String, ArtifactRef> {
    [SIBLING, ASSET]
        .into_iter()
        .map(|key| {
            (
                key.into(),
                cas.install(key.as_bytes(), MAX_ARTIFACT_BYTES, deadline())
                    .unwrap(),
            )
        })
        .collect()
}

fn storage(scratch: &Scratch) -> LocalArtifacts {
    let root = scratch.path().join("cas");
    fs::create_dir(&root).unwrap();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
    LocalArtifacts::initialize(&root, NAMESPACE).unwrap()
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(10)
}

fn followers() -> [(String, Vec<String>); 3] {
    [
        ("join".into(), vec!["right".into(), "left".into()]),
        ("right".into(), vec!["producer".into()]),
        ("left".into(), vec!["producer".into()]),
    ]
}

const PREREQUISITE: &str = "prepare";

fn gated_followers() -> [(String, Vec<String>); 2] {
    [
        ("last".into(), vec!["middle".into(), PREREQUISITE.into()]),
        (
            "middle".into(),
            vec!["producer".into(), PREREQUISITE.into()],
        ),
    ]
}

fn assert_producer_unstarted(
    store: &mut SqliteTaskStore,
    plan: &PreviewMaterialization,
    worker: &str,
) {
    assert!(
        store
            .claim(&plan.invocation.id, worker, 60_000)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .conn
            .query_row(
                "SELECT NOT EXISTS (SELECT 1 FROM attempt WHERE task = 'producer')
         AND NOT EXISTS (SELECT 1 FROM write_reservation)
         AND (SELECT highwater FROM write_generation) = 0",
                [],
                |r| r.get::<_, bool>(0)
            )
            .unwrap()
    );
    let report = store.inspect_preview_materialization(ASSET).unwrap();
    assert_eq!(report.status, "pending");
    assert!(report.materialization.is_none());
    assert!(report.materializations.is_none());
}

fn two_scalar_roots() -> [String; 2] {
    ["right".into(), "left".into()]
}

#[test]
fn dependent_scalar_claims_validate_original_bindings_and_bundles_before_reserving() {
    use flow_model::result_bundle::ReturnValue;

    let scratch = Scratch::new("preview-materialization-dependent-scalar");
    let mut store = SqliteTaskStore::initialize(&scratch.path().join("native"), NAMESPACE).unwrap();
    let producer = plan();
    let chain = DependentScalarPlan::new(
        &producer,
        "first",
        "second",
        &BTreeMap::from([("value".into(), "first".into())]),
        &BTreeMap::from([("amount".into(), "second".into())]),
    )
    .unwrap();
    store
        .submit_preview_dependent_scalar_materialization_dag(&producer, chain)
        .unwrap();
    let worker = store.register_worker("worker").unwrap();
    let first = producer.follower("first").id;
    let second = producer.follower("second").id;
    assert!(store.claim(&second, &worker, 60_000).unwrap().is_none());
    assert_producer_unstarted(&mut store, &producer, &worker);
    let first_claim = store.claim(&first, &worker, 60_000).unwrap().unwrap();
    let first_receipt =
        complete_scalar(&mut store, first_claim, "initial", ReturnValue::Bool(false));

    let raw: String = store
        .conn
        .query_row("SELECT plan FROM preview_materialization_dag", [], |row| {
            row.get(0)
        })
        .unwrap();
    let shared = InstalledMaterializationGraphPlan::parse(&producer, &raw).unwrap();
    assert!(shared.dependent_chain().is_some());
    assert_eq!(shared.canonical().unwrap(), raw);
    let crossed = raw.replace("\"value\":\"first\"", "\"other\":\"first\"");
    assert_ne!(raw, crossed);
    store
        .conn
        .execute(
            "UPDATE preview_materialization_dag SET plan = ?1",
            [crossed],
        )
        .unwrap();
    assert!(store.claim(&second, &worker, 60_000).is_err());
    store
        .conn
        .execute("UPDATE preview_materialization_dag SET plan = ?1", [raw])
        .unwrap();

    let second_claim = store.claim(&second, &worker, 60_000).unwrap().unwrap();
    assert_eq!(second_claim.predecessors[0].commit, first_receipt.commit);
    complete_scalar(
        &mut store,
        second_claim,
        "prepared",
        ReturnValue::Integer(31),
    );
    store
        .conn
        .execute(
            "UPDATE accepted SET bundle = (SELECT bundle FROM accepted WHERE commit_id = 'initial')
         WHERE commit_id = 'prepared'",
            [],
        )
        .unwrap();
    assert!(
        store
            .claim(&producer.invocation.id, &worker, 60_000)
            .is_err()
    );
    assert!(store.inspect_preview_materialization(ASSET).is_err());
    assert!(
        store
            .conn
            .query_row(
                "SELECT NOT EXISTS (SELECT 1 FROM write_reservation)
         AND NOT EXISTS (SELECT 1 FROM attempt WHERE task = 'producer')
         AND (SELECT highwater FROM write_generation) = 0",
                [],
                |row| row.get::<_, bool>(0),
            )
            .unwrap()
    );
}

fn complete_scalar(
    store: &mut SqliteTaskStore,
    admission: Admission,
    commit: &str,
    returned: flow_model::result_bundle::ReturnValue,
) -> Completion {
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(returned),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let completion = Completion {
        fence: admission.fence,
        commit: commit.into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    store.complete_bundle(&completion, &bundle).unwrap();
    completion
}

#[test]
fn two_scalar_dag_rejects_invalid_shapes_and_installs_atomically() {
    let scratch = Scratch::new("preview-materialization-two-scalar-submit");
    let path = scratch.path().join("native");
    let plan = plan();
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let peer = SqliteTaskStore::open_read_only(&path).unwrap();
    for roots in [
        vec![],
        vec!["left".into()],
        vec!["left".into(), "right".into(), "extra".into()],
        vec!["left".into(), "left".into()],
        vec!["left".into(), "producer".into()],
        vec!["left".into(), "".into()],
    ] {
        assert!(matches!(
            store.submit_preview_two_scalar_materialization_dag(&plan, &roots, &[]),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
    }
    let roots = two_scalar_roots();
    for followers in [
        vec![("left".into(), vec!["producer".into()])],
        vec![("last".into(), vec!["left".into(), "right".into()])],
        vec![("last".into(), vec!["producer".into(), "unknown".into()])],
        vec![("last".into(), vec!["producer".into(), "producer".into()])],
        vec![
            ("one".into(), vec!["producer".into()]),
            ("two".into(), vec!["producer".into()]),
        ],
    ] {
        assert!(matches!(
            store.submit_preview_two_scalar_materialization_dag(&plan, &roots, &followers),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
    }
    assert!(!exists(&peer.conn).unwrap());
    assert!(!dag::installed(&peer.conn).unwrap());
    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER refuse_dag AFTER INSERT ON preview_materialization_dag
         BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
        )
        .unwrap();
    assert!(matches!(
        store.submit_preview_two_scalar_materialization_dag(&plan, &roots, &[]),
        Err(CommandError::Sqlite(_))
    ));
    assert!(!exists(&peer.conn).unwrap());
    assert!(!dag::installed(&peer.conn).unwrap());
    store.conn.execute_batch("DROP TRIGGER refuse_dag").unwrap();

    store
        .submit_preview_two_scalar_materialization_dag(&plan, &roots, &[])
        .unwrap();
    let raw: String = store
        .conn
        .query_row("SELECT plan FROM preview_materialization_dag", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert!(RetainedMaterializationDag::parse(&plan, &raw).is_err());
    assert!(MaterializationGraphPlan::parse(&plan, &raw).is_err());
    let shared = InstalledMaterializationGraphPlan::parse(&plan, &raw).unwrap();
    assert_eq!(
        shared.scalar_gate(&plan.invocation.id, &plan.invocation.id),
        2
    );
    assert!(!shared.has_artifact_input());
    assert_eq!(shared.producer_after(), ["left", "right"]);
    assert_eq!(shared.canonical().unwrap(), raw);
    assert!(InstalledMaterializationGraphPlan::parse(&batch_plan(&[SIBLING]), &raw).is_err());
    assert_eq!(
        peer.inspect_preview_materialization(ASSET).unwrap().status,
        "pending"
    );
    let reversed = raw.replace(r#"["left","right"]"#, r#"["right","left"]"#);
    assert_ne!(raw, reversed);
    assert!(InstalledMaterializationGraphPlan::parse(&plan, &reversed).is_err());
    store
        .conn
        .execute(
            "UPDATE preview_materialization_dag SET plan = ?1",
            [reversed],
        )
        .unwrap();
    assert!(matches!(
        peer.inspect_preview_materialization(ASSET),
        Err(CommandError::Format)
    ));
    let worker = store.register_worker("worker").unwrap();
    store
        .conn
        .execute_batch(
            "DELETE FROM preview_materialization_dag;
             UPDATE invocation SET predecessors = '[]' WHERE task = 'producer';",
        )
        .unwrap();
    assert!(matches!(
        store.claim(&plan.invocation.id, &worker, 60_000),
        Err(CommandError::Format)
    ));
}

#[test]
fn two_scalar_dag_gates_reservation_and_retains_exact_batch_evidence() {
    use flow_model::result_bundle::ReturnValue;

    let scratch = Scratch::new("preview-materialization-two-scalar-success");
    let path = scratch.path().join("native");
    let cas = storage(&scratch);
    let plan = batch_plan(&[ASSET, SIBLING]);
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let [right, left] = two_scalar_roots();
    store
        .submit_preview_two_scalar_materialization_dag(
            &plan,
            &[right.clone(), left.clone()],
            &[(
                "last".into(),
                vec![right.clone(), "producer".into(), left.clone()],
            )],
        )
        .unwrap();
    let mut peer = SqliteTaskStore::open(&path).unwrap();
    let worker = store.register_worker("first-worker").unwrap();
    let peer_worker = peer.register_worker("second-worker").unwrap();
    let first = store
        .claim(&plan.follower(&right).id, &worker, 60_000)
        .unwrap()
        .unwrap();
    let second = peer
        .claim(&plan.follower(&left).id, &peer_worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(first.invocation, plan.follower(&right));
    assert_eq!(second.invocation, plan.follower(&left));
    assert!(first.predecessors.is_empty() && second.predecessors.is_empty());
    assert_producer_unstarted(&mut peer, &plan, &peer_worker);
    let artifact = artifact_return(
        cas.install(&b"bytes"[..], MAX_ARTIFACT_BYTES, deadline())
            .unwrap(),
    );
    let wrong_shape = Completion {
        fence: first.fence.clone(),
        commit: "non-scalar".into(),
        status: OutcomeStatus::Succeeded,
        outcome: artifact.outcome_digest(),
    };
    assert!(
        store
            .complete_local_bundle(
                &wrong_shape,
                &artifact,
                &cas,
                MAX_ARTIFACT_BYTES,
                deadline()
            )
            .is_err()
    );
    assert!(peer.lookup(&wrong_shape.commit).unwrap().is_none());
    let right_receipt =
        complete_scalar(&mut store, first, "right-receipt", ReturnValue::Bool(false));
    assert_producer_unstarted(&mut peer, &plan, &peer_worker);
    let left_receipt = complete_scalar(&mut peer, second, "left-receipt", ReturnValue::Null);

    // A success flag and digest without the exact accepted scalar bundle are
    // not enough, even though the generic predecessor query finds both rows.
    store.conn.execute("UPDATE accepted SET bundle = (SELECT bundle FROM accepted WHERE task = 'right') WHERE task = 'left'", []).unwrap();
    assert!(matches!(
        peer.claim(&plan.invocation.id, &peer_worker, 60_000),
        Err(CommandError::Format)
    ));
    assert!(matches!(
        peer.inspect_preview_materialization(ASSET),
        Err(CommandError::Format)
    ));
    let null = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Null),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    store
        .conn
        .execute(
            "UPDATE accepted SET bundle = ?1 WHERE task = 'left'",
            [null.canonical_bytes()],
        )
        .unwrap();
    assert!(store.conn.query_row("SELECT (SELECT count(*) FROM write_reservation) = 0 AND (SELECT highwater FROM write_generation) = 0", [], |r| r.get::<_, bool>(0)).unwrap());

    let producer = peer
        .claim(&plan.invocation.id, &peer_worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(
        producer.predecessors,
        [&left_receipt, &right_receipt].map(|receipt| PredecessorEvidence {
            task: receipt.fence.invocation.task.clone(),
            commit: receipt.commit.clone(),
            outcome: receipt.outcome.clone(),
        })
    );
    assert_eq!(
        peer.inspect_preview_materialization(ASSET).unwrap().status,
        "in_flight"
    );
    let last = plan.follower("last");
    assert!(store.claim(&last.id, &worker, 60_000).unwrap().is_none());
    let bundle = plan.bundle_batch(batch_refs(&cas)).unwrap();
    let produced = Completion {
        fence: producer.fence,
        commit: "producer-receipt".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    peer.complete_local_materializations(&produced, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    let follower = store.claim(&last.id, &worker, 60_000).unwrap().unwrap();
    assert_eq!(
        follower
            .predecessors
            .iter()
            .map(|p| p.commit.as_str())
            .collect::<Vec<_>>(),
        ["left-receipt", "producer-receipt", "right-receipt"]
    );
    complete_scalar(&mut store, follower, "follower-receipt", ReturnValue::Null);
    drop(peer);
    drop(store);
    let reopened = SqliteTaskStore::open_read_only(&path).unwrap();
    let exact = serde_json::to_value(plan.evidence(&produced.commit, &bundle).unwrap()).unwrap();
    for asset in [ASSET, SIBLING] {
        let report = reopened.inspect_preview_materialization(asset).unwrap();
        assert_eq!(report.status, "succeeded");
        assert_eq!(
            serde_json::to_value(report.materializations).unwrap(),
            exact
        );
    }
}

#[test]
fn two_scalar_dag_failed_or_lost_root_blocks_the_producer() {
    for (succeeded, blocked, failed) in [("left", "right", true), ("right", "left", false)] {
        let scratch = Scratch::new("preview-materialization-two-scalar-blocked");
        let path = scratch.path().join("native");
        let plan = plan();
        let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
        store
            .submit_preview_two_scalar_materialization_dag(&plan, &two_scalar_roots(), &[])
            .unwrap();
        let worker = store.register_worker("worker").unwrap();
        let admission = store
            .claim(&plan.follower(succeeded).id, &worker, 60_000)
            .unwrap()
            .unwrap();
        complete_scalar(
            &mut store,
            admission,
            "scalar-success",
            flow_model::result_bundle::ReturnValue::Null,
        );
        let id = plan.follower(blocked).id;
        let admission = store.claim(&id, &worker, 60_000).unwrap().unwrap();
        if failed {
            store
                .complete(&Completion {
                    fence: admission.fence,
                    commit: "scalar-failure".into(),
                    status: OutcomeStatus::Failed,
                    outcome: local_preview::failed_outcome(),
                })
                .unwrap();
        } else {
            store
                .conn
                .execute("UPDATE attempt SET deadline = 1 WHERE task = ?1", [blocked])
                .unwrap();
            assert!(matches!(
                store.recover_expired(&id).unwrap(),
                Recovery::Held
            ));
        }
        assert_producer_unstarted(&mut store, &plan, &worker);
    }
}

#[test]
fn shared_retained_dag_checks_canonical_shape_and_producer_assets() {
    let producer = batch_plan(&["ns:a", "ns:b"]);
    let different_assets = batch_plan(&["ns:a", "ns:c"]);
    let root = RetainedMaterializationDag::Root(
        PreviewMaterializationDag::new(&producer, &followers()).unwrap(),
    );
    let gated = RetainedMaterializationDag::gated(&producer, "prepare", &[]).unwrap();
    for plan in [root, gated] {
        let raw = plan.canonical().unwrap();
        let decoded = RetainedMaterializationDag::parse(&producer, &raw).unwrap();
        assert_eq!(decoded.producer_after(), plan.producer_after());
        assert_eq!(decoded.followers(), plan.followers());
        assert!(RetainedMaterializationDag::parse(&producer, &format!("{raw}\n")).is_err());
        assert!(RetainedMaterializationDag::parse(&different_assets, &raw).is_err());
    }
}

fn artifact_return(reference: ArtifactRef) -> ResultBundle {
    ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(flow_model::result_bundle::ReturnValue::Artifact(reference)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap()
}

#[test]
fn artifact_input_dag_has_a_canonical_role_and_accepts_inline_scalar() {
    let scratch = Scratch::new("preview-materialization-artifact-input-scalar");
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let plan = plan();
    assert!(matches!(
        store.submit_preview_artifact_input_materialization_dag(
            &plan,
            PREREQUISITE,
            &[("bypass".into(), vec![PREREQUISITE.into()])]
        ),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert!(!exists(&store.conn).unwrap());
    assert!(!dag::installed(&store.conn).unwrap());
    let prerequisite = plan.artifact_prerequisite(PREREQUISITE);
    assert_eq!(
        prerequisite.output_contract,
        local_preview::artifact_output_contract()
    );
    assert_ne!(
        prerequisite.definition,
        plan.follower(PREREQUISITE).definition
    );
    assert_ne!(
        prerequisite.definition,
        batch_plan(&[SIBLING])
            .artifact_prerequisite(PREREQUISITE)
            .definition
    );
    assert!(store.submit(&prerequisite).is_err());
    store
        .submit_preview_artifact_input_materialization_dag(&plan, PREREQUISITE, &[])
        .unwrap();
    let raw: String = store
        .conn
        .query_row("SELECT plan FROM preview_materialization_dag", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert!(RetainedMaterializationDag::parse(&plan, &raw).is_err());
    let decoded = MaterializationGraphPlan::parse(&plan, &raw).unwrap();
    assert!(decoded.has_artifact_input());
    assert_eq!(decoded.producer_after(), [PREREQUISITE]);
    assert!(decoded.followers().is_empty());
    assert_eq!(decoded.canonical().unwrap(), raw);
    assert!(MaterializationGraphPlan::parse(&batch_plan(&[SIBLING]), &raw).is_err());
    assert!(MaterializationGraphPlan::parse(&plan, &format!("{raw}\n")).is_err());
    let worker = store.register_worker("worker").unwrap();
    assert_producer_unstarted(&mut store, &plan, &worker);
    let admission = store
        .claim(&prerequisite.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(admission.invocation, prerequisite);
    let scalar = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(flow_model::result_bundle::ReturnValue::Bool(false)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    store
        .complete_bundle(
            &Completion {
                fence: admission.fence,
                commit: "scalar-input".into(),
                status: OutcomeStatus::Succeeded,
                outcome: scalar.outcome_digest(),
            },
            &scalar,
        )
        .unwrap();
    assert_eq!(
        store.inspect_preview_materialization(ASSET).unwrap().status,
        "pending"
    );
    assert!(
        store
            .claim(&plan.invocation.id, &worker, 60_000)
            .unwrap()
            .is_some()
    );
    store.deactivate().unwrap();
    assert!(SqliteTaskStore::restore_inactive(&path, &scratch.path().join("restored")).is_err());
    assert!(store.activate_restored().is_err());
    let peer = SqliteTaskStore::open_read_only(&path).unwrap();
    for changed in [
        format!("{raw}\n"),
        RetainedMaterializationDag::gated(&plan, PREREQUISITE, &[])
            .unwrap()
            .canonical()
            .unwrap(),
    ] {
        store
            .conn
            .execute(
                "UPDATE preview_materialization_dag SET plan = ?1",
                [changed],
            )
            .unwrap();
        assert!(matches!(
            peer.inspect_preview_materialization(ASSET),
            Err(CommandError::Format)
        ));
    }
}

#[test]
fn artifact_input_dag_gates_on_verified_receipt_and_inspects_metadata_without_cas() {
    let scratch = Scratch::new("preview-materialization-artifact-input-success");
    let path = scratch.path().join("native");
    let cas = storage(&scratch);
    let plan = batch_plan(&[ASSET, SIBLING]);
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    store
        .submit_preview_artifact_input_materialization_dag(&plan, PREREQUISITE, &gated_followers())
        .unwrap();
    let mut peer = SqliteTaskStore::open(&path).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let peer_worker = peer.register_worker("peer").unwrap();
    let prerequisite = plan.artifact_prerequisite(PREREQUISITE);
    let admission = store
        .claim(&prerequisite.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(admission.invocation, prerequisite);
    assert!(admission.predecessors.is_empty());

    let input = [0xAB; MAX_ARTIFACT_BYTES as usize];
    let reference =
        ArtifactRef::local(NAMESPACE, &blob_digest(&input), MAX_ARTIFACT_BYTES).unwrap();
    let bundle = artifact_return(reference.clone());
    let completion = Completion {
        fence: admission.fence,
        commit: "artifact-input".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    assert!(store.complete(&completion).is_err());
    assert!(store.complete_bundle(&completion, &bundle).is_err());
    assert!(matches!(
        store.complete_local_bundle(&completion, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline()),
        Err(CommandError::Artifact(_))
    ));
    assert!(peer.lookup(&completion.commit).unwrap().is_none());
    assert_producer_unstarted(&mut peer, &plan, &peer_worker);

    let oversized = cas
        .install(
            &[0; MAX_ARTIFACT_BYTES as usize + 1][..],
            MAX_ARTIFACT_BYTES + 1,
            deadline(),
        )
        .unwrap();
    let oversized = artifact_return(oversized);
    let oversized_completion = Completion {
        outcome: oversized.outcome_digest(),
        ..completion.clone()
    };
    assert!(matches!(
        store.complete_local_bundle(
            &oversized_completion,
            &oversized,
            &cas,
            MAX_ARTIFACT_BYTES + 1,
            deadline()
        ),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert_producer_unstarted(&mut peer, &plan, &peer_worker);
    assert_eq!(
        cas.install(input.as_slice(), MAX_ARTIFACT_BYTES, deadline())
            .unwrap(),
        reference
    );
    let receipt = store
        .complete_local_bundle(&completion, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    assert_eq!(
        peer.lookup_bundle(&completion.commit)
            .unwrap()
            .unwrap()
            .canonical_bytes(),
        bundle.canonical_bytes()
    );
    assert!(
        peer.materializations(&completion.commit)
            .unwrap()
            .is_empty()
    );

    let producer = peer
        .claim(&plan.invocation.id, &peer_worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(
        producer.predecessors,
        [PredecessorEvidence {
            task: PREREQUISITE.into(),
            commit: completion.commit.clone(),
            outcome: completion.outcome.clone(),
        }]
    );
    let half = (MAX_ARTIFACT_BYTES / 2) as usize;
    let outputs = [(ASSET, vec![1; half]), (SIBLING, vec![2; half])]
        .into_iter()
        .map(|(key, bytes)| {
            let reference = cas
                .install(bytes.as_slice(), MAX_ARTIFACT_BYTES, deadline())
                .unwrap();
            (key.to_owned(), reference)
        })
        .collect();
    let output = plan.bundle_batch(outputs).unwrap();
    let produced = Completion {
        fence: producer.fence,
        commit: "producer-output".into(),
        status: OutcomeStatus::Succeeded,
        outcome: output.outcome_digest(),
    };
    peer.complete_local_materializations(&produced, &output, &cas, MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    let follower = store
        .claim(&plan.follower("middle").id, &worker, 60_000)
        .unwrap()
        .unwrap();
    let request = Completion {
        fence: follower.fence,
        commit: "follower-artifact".into(),
        ..completion.clone()
    };
    assert!(matches!(
        store.complete_local_bundle(&request, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline()),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));

    fs::remove_file(
        scratch
            .path()
            .join("cas")
            .join(NAMESPACE)
            .join(reference.local_blob_name().unwrap()),
    )
    .unwrap();
    let replay = store
        .complete_local_bundle(&completion, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    assert_eq!(replay.completion, receipt.completion);
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    for key in [ASSET, SIBLING] {
        let report = reader.inspect_preview_materialization(key).unwrap();
        assert_eq!(report.status, "succeeded");
        assert_eq!(report.asset, key);
        assert!(report.materialization.is_none());
        let batch = report.materializations.unwrap();
        assert_eq!(batch.len(), 2);
        assert_eq!(batch[ASSET].commit, produced.commit);
        assert_eq!(batch[SIBLING].commit, produced.commit);
        assert_ne!(batch[ASSET].id, batch[SIBLING].id);
    }

    // Even canonical bundle bytes with a matching digest cannot install
    // out-of-bound artifact metadata into an accepted prerequisite receipt.
    store
        .conn
        .execute(
            "UPDATE accepted SET bundle = ?1, digest = ?2 WHERE commit_id = ?3",
            params![
                oversized.canonical_bytes(),
                oversized.outcome_digest(),
                completion.commit
            ],
        )
        .unwrap();
    assert!(matches!(
        reader.inspect_preview_materialization(ASSET),
        Err(CommandError::Format)
    ));
}

#[test]
fn gated_dag_refuses_invalid_graphs_without_installing_rows() {
    let scratch = Scratch::new("preview-materialization-gated-invalid");
    let path = scratch.path().join("native");
    let plan = plan();
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    for (prerequisite, followers) in [
        ("producer", vec![]),
        ("", vec![]),
        (
            PREREQUISITE,
            vec![(PREREQUISITE.into(), vec!["producer".into()])],
        ),
        (PREREQUISITE, vec![("other-root".into(), vec![])]),
        (
            PREREQUISITE,
            vec![("not-descended".into(), vec![PREREQUISITE.into()])],
        ),
        (PREREQUISITE, followers().to_vec()),
    ] {
        assert!(matches!(
            store.submit_preview_gated_materialization_dag(&plan, prerequisite, &followers),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
        assert!(!exists(&store.conn).unwrap());
        assert!(!dag::installed(&store.conn).unwrap());
    }
    let peer = SqliteTaskStore::open_read_only(&path).unwrap();
    store.conn.execute_batch(
        "CREATE TEMP TRIGGER refuse_producer AFTER INSERT ON invocation WHEN NEW.task = 'producer'
         BEGIN SELECT RAISE(ABORT, 'fixture'); END;"
    ).unwrap();
    assert!(matches!(
        store.submit_preview_gated_materialization_dag(&plan, PREREQUISITE, &[]),
        Err(CommandError::Sqlite(_))
    ));
    assert!(!exists(&peer.conn).unwrap());
    assert!(!dag::installed(&peer.conn).unwrap());
    store
        .conn
        .execute_batch("DROP TRIGGER refuse_producer")
        .unwrap();
    store
        .submit_preview_gated_materialization_dag(&plan, PREREQUISITE, &[])
        .unwrap();
    assert_eq!(
        peer.inspect_preview_materialization(ASSET).unwrap().status,
        "pending"
    );
}

#[test]
fn gated_dag_failed_or_lost_prerequisite_never_admits_the_producer() {
    for fail in [true, false] {
        let scratch = Scratch::new("preview-materialization-gated-blocked");
        let path = scratch.path().join("native");
        let plan = plan();
        let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
        store
            .submit_preview_gated_materialization_dag(&plan, PREREQUISITE, &gated_followers())
            .unwrap();
        let mut peer = SqliteTaskStore::open(&path).unwrap();
        let worker = store.register_worker("prerequisite-worker").unwrap();
        let peer_worker = peer.register_worker("producer-worker").unwrap();
        let prerequisite = plan.follower(PREREQUISITE);
        let admission = store
            .claim(&prerequisite.id, &worker, 60_000)
            .unwrap()
            .unwrap();
        assert_eq!(admission.invocation, prerequisite);
        assert!(admission.predecessors.is_empty());
        assert_producer_unstarted(&mut peer, &plan, &peer_worker);

        let completion = Completion {
            fence: admission.fence,
            commit: "prerequisite-failure".into(),
            status: OutcomeStatus::Failed,
            outcome: local_preview::failed_outcome(),
        };
        if fail {
            store.complete(&completion).unwrap();
            assert!(
                peer.materializations(&completion.commit)
                    .unwrap()
                    .is_empty()
            );
        } else {
            store
                .conn
                .execute("UPDATE attempt SET deadline = 1", [])
                .unwrap();
            assert_producer_unstarted(&mut peer, &plan, &peer_worker);
            assert!(matches!(
                store.recover_expired(&prerequisite.id).unwrap(),
                Recovery::Held
            ));
            assert!(store.complete(&completion).is_err());
            assert!(peer.lookup(&completion.commit).unwrap().is_none());
        }
        assert_producer_unstarted(&mut peer, &plan, &peer_worker);
        assert!(
            peer.claim(&prerequisite.id, &peer_worker, 60_000)
                .unwrap()
                .is_none()
        );
        for (task, _) in gated_followers() {
            assert!(
                peer.claim(&plan.follower(&task).id, &peer_worker, 60_000)
                    .unwrap()
                    .is_none()
            );
        }
        store.deactivate().unwrap();
        assert!(
            SqliteTaskStore::restore_inactive(&path, &scratch.path().join("restored")).is_err()
        );
        assert!(store.activate_restored().is_err());
        let reopened = SqliteTaskStore::open_read_only(&path).unwrap();
        let report = reopened.inspect_preview_materialization(ASSET).unwrap();
        assert_eq!(report.status, "pending");
        assert!(report.materialization.is_none() && report.materializations.is_none());
    }
}

#[test]
fn gated_dag_requires_committed_scalar_success_before_reserving_and_keeps_exact_evidence() {
    use flow_model::result_bundle::ReturnValue;

    let scratch = Scratch::new("preview-materialization-gated-success");
    let cas = storage(&scratch);
    let path = scratch.path().join("native");
    let plan = batch_plan(&[ASSET, SIBLING]);
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let prerequisite = plan.follower(PREREQUISITE);
    assert!(store.submit(&prerequisite).is_err());
    assert!(
        store
            .submit_after(&plan.invocation, None, &[PREREQUISITE.into()])
            .is_err()
    );
    store
        .submit_preview_gated_materialization_dag(&plan, PREREQUISITE, &gated_followers())
        .unwrap();
    let mut unrelated = prerequisite.clone();
    unrelated.id.run = "another-run".into();
    assert!(matches!(
        store.submit(&unrelated),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));

    let mut peer = SqliteTaskStore::open(&path).unwrap();
    let worker = store.register_worker("prerequisite-worker").unwrap();
    let peer_worker = peer.register_worker("producer-worker").unwrap();
    let prepare = store
        .claim(&prerequisite.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    let scalar = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Bool(false)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let completion = Completion {
        fence: prepare.fence,
        commit: "prerequisite-success".into(),
        status: OutcomeStatus::Succeeded,
        outcome: scalar.outcome_digest(),
    };
    assert!(store.complete(&completion).is_err());
    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER refuse_prepare AFTER UPDATE OF state ON invocation
         WHEN NEW.task = 'prepare' AND NEW.state = 'accepted'
         BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
        )
        .unwrap();
    assert!(matches!(
        store.complete_bundle(&completion, &scalar),
        Err(CommandError::Sqlite(_))
    ));
    assert!(peer.lookup(&completion.commit).unwrap().is_none());
    assert_producer_unstarted(&mut peer, &plan, &peer_worker);
    store
        .conn
        .execute_batch("DROP TRIGGER refuse_prepare")
        .unwrap();
    store.complete_bundle(&completion, &scalar).unwrap();
    assert_eq!(
        peer.inspect_preview_materialization(ASSET).unwrap().status,
        "pending"
    );
    let producer = peer
        .claim(&plan.invocation.id, &peer_worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(producer.invocation, plan.invocation);
    assert_eq!(
        producer.predecessors,
        vec![PredecessorEvidence {
            task: PREREQUISITE.into(),
            commit: completion.commit.clone(),
            outcome: completion.outcome.clone(),
        }]
    );
    assert_eq!(
        peer.inspect_preview_materialization(ASSET).unwrap().status,
        "in_flight"
    );
    {
        // A structurally valid failed receipt must not justify an existing
        // producer attempt, even when every attempt and outbox row is present.
        let mut fixture = store.conn.savepoint().unwrap();
        fixture.execute(
            "UPDATE accepted SET succeeded = 0, bundled = 0, bundle = NULL WHERE commit_id = ?1",
            [&completion.commit],
        ).unwrap();
        assert!(matches!(
            inspect(&fixture, peer.deployment(), ASSET),
            Err(CommandError::Format)
        ));
        fixture.rollback().unwrap();
    }
    let middle = plan.follower("middle");
    let last = plan.follower("last");
    assert!(store.claim(&middle.id, &worker, 60_000).unwrap().is_none());

    let bundle = plan.bundle_batch(batch_refs(&cas)).unwrap();
    let produced = Completion {
        fence: producer.fence,
        commit: "producer-success".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    peer.complete_local_materializations(&produced, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    assert!(store.claim(&last.id, &worker, 60_000).unwrap().is_none());
    let middle = store.claim(&middle.id, &worker, 60_000).unwrap().unwrap();
    assert_eq!(
        middle
            .predecessors
            .iter()
            .map(|p| p.commit.as_str())
            .collect::<Vec<_>>(),
        ["prerequisite-success", "producer-success"]
    );
    store
        .complete_bundle(
            &Completion {
                fence: middle.fence,
                commit: "middle-success".into(),
                status: OutcomeStatus::Succeeded,
                outcome: scalar.outcome_digest(),
            },
            &scalar,
        )
        .unwrap();
    assert!(store.claim(&last.id, &worker, 60_000).unwrap().is_some());
    let reopened = SqliteTaskStore::open_read_only(&path).unwrap();
    let exact = serde_json::to_value(plan.evidence(&produced.commit, &bundle).unwrap()).unwrap();
    for asset in [ASSET, SIBLING] {
        let report =
            serde_json::to_value(reopened.inspect_preview_materialization(asset).unwrap()).unwrap();
        assert_eq!(report["status"], "succeeded");
        assert_eq!(report["materializations"], exact);
    }

    store
        .conn
        .execute(
            "UPDATE invocation SET predecessors = '[]' WHERE task = 'producer'",
            [],
        )
        .unwrap();
    assert!(matches!(
        reopened.inspect_preview_materialization(ASSET),
        Err(CommandError::Format)
    ));
}

#[test]
fn dag_submission_is_atomic_and_only_accepts_a_connected_control_graph() {
    let scratch = Scratch::new("preview-materialization-dag-submit");
    let path = scratch.path().join("native");
    let plan = batch_plan(&[ASSET, SIBLING]);
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let peer = SqliteTaskStore::open_read_only(&path).unwrap();
    for invalid in [
        vec![],
        vec![("left".into(), vec![])],
        vec![("producer".into(), vec!["producer".into()])],
        vec![("left".into(), vec!["missing".into()])],
        vec![
            ("left".into(), vec!["right".into(), "producer".into()]),
            ("right".into(), vec!["left".into()]),
        ],
        vec![("left".into(), vec!["producer".into(), "producer".into()])],
        vec![followers()[2].clone(), followers()[2].clone()],
    ] {
        assert!(matches!(
            store.submit_preview_materialization_dag(&plan, &invalid),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
    }
    assert!(
        store
            .submit_after(&plan.follower("left"), None, &["producer".into()])
            .is_err()
    );
    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER refuse_join AFTER INSERT ON invocation WHEN NEW.task = 'join'
         BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
        )
        .unwrap();
    assert!(matches!(
        store.submit_preview_materialization_dag(&plan, &followers()),
        Err(CommandError::Sqlite(_))
    ));
    assert!(!exists(&peer.conn).unwrap());
    assert!(!dag::installed(&peer.conn).unwrap());
    assert_eq!(
        peer.conn
            .query_row("SELECT count(*) FROM declared_write", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    store
        .conn
        .execute_batch("DROP TRIGGER refuse_join")
        .unwrap();
    store
        .submit_preview_materialization_dag(&plan, &followers())
        .unwrap();
    assert_eq!(
        peer.inspect_preview_materialization(SIBLING)
            .unwrap()
            .status,
        "pending"
    );
    assert!(
        peer.inspect_preview_materialization("warehouse:preview/other")
            .is_err()
    );
    assert!(store.submit_preview_materialization(&plan).is_err());
    assert!(
        store
            .submit_after(&plan.follower("left"), None, &["producer".into()])
            .is_err()
    );
    let mut unrelated = plan.follower("other");
    unrelated.id.run = "another-run".into();
    assert!(matches!(
        store.submit(&unrelated),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));

    // Even a well-formed SQLite predecessor list must agree with the pin.
    store
        .conn
        .execute(
            "UPDATE invocation SET predecessors = '[\"producer\"]' WHERE task = 'join'",
            [],
        )
        .unwrap();
    assert!(matches!(
        peer.inspect_preview_materialization(ASSET),
        Err(CommandError::Format)
    ));
    let worker = store.register_worker("worker").unwrap();
    assert!(matches!(
        store.claim(&plan.follower("join").id, &worker, 60_000),
        Err(CommandError::Format)
    ));
}

#[test]
fn dag_root_acceptance_gates_claims_and_remains_exact_after_follower_failure() {
    use flow_model::result_bundle::ReturnValue;

    let scratch = Scratch::new("preview-materialization-dag-accept");
    let cas = storage(&scratch);
    let path = scratch.path().join("native");
    let plan = batch_plan(&[ASSET, SIBLING]);
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    store
        .submit_preview_materialization_dag(&plan, &followers())
        .unwrap();
    let mut peer = SqliteTaskStore::open(&path).unwrap();
    let worker = store.register_worker("producer-worker").unwrap();
    let peer_worker = peer.register_worker("follower-worker").unwrap();
    let claim = |peer: &mut SqliteTaskStore, task| {
        peer.claim(&plan.follower(task).id, &peer_worker, 60_000)
            .unwrap()
    };
    assert!(claim(&mut peer, "left").is_none());
    let root = store
        .claim(&plan.invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    let refs = batch_refs(&cas);
    let bundle = plan.bundle_batch(refs.clone()).unwrap();
    let completion = Completion {
        fence: root.fence,
        commit: "root-receipt".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    assert!(store.complete(&completion).is_err());
    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER refuse_root AFTER UPDATE OF state ON invocation
         WHEN NEW.task = 'producer' AND NEW.state = 'accepted'
         BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
        )
        .unwrap();
    assert!(matches!(
        store.complete_local_materializations(
            &completion,
            &bundle,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline()
        ),
        Err(CommandError::Sqlite(_))
    ));
    assert!(peer.lookup(&completion.commit).unwrap().is_none());
    assert!(claim(&mut peer, "left").is_none());
    store
        .conn
        .execute_batch("DROP TRIGGER refuse_root")
        .unwrap();
    store
        .complete_local_materializations(&completion, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    let root_reports = [ASSET, SIBLING].map(|asset| {
        serde_json::to_value(peer.inspect_preview_materialization(asset).unwrap()).unwrap()
    });
    let exact = serde_json::to_value(plan.evidence(&completion.commit, &bundle).unwrap()).unwrap();
    assert_eq!(root_reports[0]["materializations"], exact);
    assert_eq!(root_reports[1]["materializations"], exact);
    assert!(claim(&mut peer, "join").is_none());
    let left = claim(&mut peer, "left").unwrap();
    assert_eq!(left.invocation, plan.follower("left"));
    assert_eq!(left.predecessors[0].commit, completion.commit);
    let scalar = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Bool(false)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let mut left_completion = Completion {
        fence: left.fence,
        commit: "left-receipt".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    assert!(matches!(
        peer.complete_local_materializations(
            &left_completion,
            &bundle,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline()
        ),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    let artifact_return = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(refs[ASSET].clone())),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    left_completion.outcome = artifact_return.outcome_digest();
    assert!(matches!(
        peer.complete_local_bundle(
            &left_completion,
            &artifact_return,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline()
        ),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    left_completion.outcome = scalar.outcome_digest();
    assert!(peer.complete(&left_completion).is_err());
    peer.complete_bundle(&left_completion, &scalar).unwrap();
    assert_eq!(
        peer.lookup_bundle("left-receipt")
            .unwrap()
            .unwrap()
            .canonical_bytes(),
        scalar.canonical_bytes()
    );
    assert!(claim(&mut peer, "join").is_none());
    let right = claim(&mut peer, "right").unwrap();
    peer.complete(&Completion {
        fence: right.fence,
        commit: "right-failure".into(),
        status: OutcomeStatus::Failed,
        outcome: local_preview::failed_outcome(),
    })
    .unwrap();
    assert!(claim(&mut peer, "join").is_none());
    assert!(peer.materializations("left-receipt").unwrap().is_empty());
    assert!(peer.materializations("right-failure").unwrap().is_empty());
    assert!(peer.local_preview_recovery_status().is_err());

    store.deactivate().unwrap();
    assert!(SqliteTaskStore::restore_inactive(&path, &scratch.path().join("restored")).is_err());
    assert!(store.activate_restored().is_err());
    assert!(
        store
            .validate_local_preview_restore(&store.deployment().incarnation.clone(), None)
            .is_err()
    );
    drop(cas);
    fs::rename(scratch.path().join("cas"), scratch.path().join("offline")).unwrap();
    let reopened = SqliteTaskStore::open_read_only(&path).unwrap();
    for (asset, expected) in [ASSET, SIBLING].into_iter().zip(root_reports) {
        assert_eq!(
            serde_json::to_value(reopened.inspect_preview_materialization(asset).unwrap()).unwrap(),
            expected
        );
    }
}

#[test]
fn dag_failed_or_held_root_never_unlocks_followers() {
    for fail in [true, false] {
        let scratch = Scratch::new("preview-materialization-dag-blocked");
        let mut store =
            SqliteTaskStore::initialize(&scratch.path().join("native"), NAMESPACE).unwrap();
        let plan = plan();
        store
            .submit_preview_materialization_dag(&plan, &followers())
            .unwrap();
        let worker = store.register_worker("worker").unwrap();
        let root = store
            .claim(&plan.invocation.id, &worker, 60_000)
            .unwrap()
            .unwrap();
        let expected = if fail {
            store
                .complete(&Completion {
                    fence: root.fence,
                    commit: "failure".into(),
                    status: OutcomeStatus::Failed,
                    outcome: local_preview::failed_outcome(),
                })
                .unwrap();
            "failed"
        } else {
            store
                .conn
                .execute("UPDATE attempt SET deadline = 1", [])
                .unwrap();
            assert!(matches!(
                store.recover_expired(&plan.invocation.id).unwrap(),
                Recovery::Held
            ));
            "held"
        };
        assert!(store.inspect_hold(&plan.invocation.id).unwrap().is_some());
        for (task, _) in followers() {
            assert!(
                store
                    .claim(&plan.follower(&task).id, &worker, 60_000)
                    .unwrap()
                    .is_none()
            );
        }
        let report = store.inspect_preview_materialization(ASSET).unwrap();
        assert_eq!(report.status, expected);
        assert!(report.materialization.is_none());
        assert!(report.materializations.is_none());
    }
}

#[test]
fn batch_contract_is_exact_canonical_and_bounded() {
    for assets in [
        vec![],
        vec![ASSET, ASSET],
        vec![ASSET, "malformed"],
        vec![ASSET, SIBLING, "a:b", "a:c", "a:d"],
    ] {
        let assets = assets.into_iter().map(str::to_owned).collect::<Vec<_>>();
        assert!(
            PreviewMaterialization::new_batch("producer", &blob_digest(b"revision"), &assets)
                .is_err()
        );
    }
    let plan = batch_plan(&[SIBLING, ASSET]);
    assert_eq!(plan.assets(), [ASSET, SIBLING]);
    assert_eq!(plan.asset(), ASSET);
    assert_eq!(plan.invocation, batch_plan(&[ASSET, SIBLING]).invocation);
    let scratch = Scratch::new("preview-batch-shape");
    let cas = storage(&scratch);
    let mut refs = batch_refs(&cas);
    let good = plan.bundle_batch(refs.clone()).unwrap();
    let partial = refs.remove(ASSET).unwrap();
    assert!(plan.bundle_batch(refs.clone()).is_err());
    assert!(plan.bundle(partial.clone()).is_err());
    refs.insert("other:rows".into(), partial.clone());
    assert!(plan.bundle_batch(refs.clone()).is_err());
    refs.insert(ASSET.into(), partial);
    assert!(plan.bundle_batch(refs).is_err());
    assert!(preview_output(&good).is_none());
    assert!(plan.evidence("commit", &good).is_ok());
    assert!(
        batch_plan(&[ASSET, "other:rows"])
            .evidence("commit", &good)
            .is_err()
    );

    let ref_1k = cas
        .install([1; 1024].as_slice(), MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    let exact = BTreeMap::from([(ASSET.into(), ref_1k.clone()), (SIBLING.into(), ref_1k)]);
    assert!(preview_outputs(&plan.bundle_batch(exact.clone()).unwrap()).is_some());
    let large = cas
        .install([2; 1025].as_slice(), MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    let mut over = exact;
    over.insert(SIBLING.into(), large);
    assert!(plan.bundle_batch(over.clone()).is_err());
    let mut outputs = preview_outputs(&good).unwrap().to_vec();
    outputs[0].coverage = Coverage::Materialized(over.remove(SIBLING).unwrap());
    outputs[1].coverage = Coverage::Materialized(over.remove(ASSET).unwrap());
    let oversize = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: None,
            outputs,
            checks: vec![],
        },
    )
    .unwrap();
    assert!(plan.contract.matches(&oversize));
    assert!(preview_outputs(&oversize).is_none());
    assert!(plan.evidence("commit", &oversize).is_err());
}

#[test]
fn rejects_nonfresh_or_invalid_and_rolls_back_the_entire_plan() {
    let scratch = Scratch::new("preview-materialize-submit");
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let mut invalid = plan();
    for key in [
        "rows",
        "warehouse:rows/",
        "warehouse:rows[part]",
        "warehouse:../rows",
    ] {
        assert!(
            PreviewMaterialization::new("producer", &invalid.invocation.id.revision, key).is_err()
        );
    }
    assert!(store.submit(&invalid.invocation).is_err());
    assert!(
        store
            .submit_materialized_outputs(&invalid.invocation, &invalid.contract)
            .is_err()
    );
    invalid.invocation.inputs = blob_digest(b"wrong input");
    assert!(store.submit_preview_materialization(&invalid).is_err());
    let plan = plan();
    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER refuse_scope AFTER INSERT ON declared_write
        BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
        )
        .unwrap();
    assert!(matches!(
        store.submit_preview_materialization(&plan),
        Err(CommandError::Sqlite(_))
    ));
    let peer = SqliteTaskStore::open_read_only(&path).unwrap();
    assert!(!exists(&peer.conn).unwrap());
    assert!(peer.inspect_preview_materialization(ASSET).is_err());
    store
        .conn
        .execute_batch("DROP TRIGGER refuse_scope")
        .unwrap();
    store.submit_preview_materialization(&plan).unwrap();
    assert!(matches!(
        store.submit_preview_materialization(&plan),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        serde_json::to_value(peer.inspect_preview_materialization(ASSET).unwrap()).unwrap(),
        json!({"version":1,"task":"producer","asset":ASSET,"status":"pending"})
    );
    assert!(
        peer.inspect_preview_materialization("other:preview/rows")
            .is_err()
    );

    let mut occupied =
        SqliteTaskStore::initialize(&scratch.path().join("occupied"), NAMESPACE).unwrap();
    occupied.register_worker("worker").unwrap();
    assert!(matches!(
        occupied.submit_preview_materialization(&plan),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(!exists(&occupied.conn).unwrap());
}

#[test]
fn acceptance_is_atomic_and_read_only_after_reopen_without_cas() {
    let scratch = Scratch::new("preview-materialize-accept");
    let cas = storage(&scratch);
    let path = scratch.path().join("native");
    let plan = plan();
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    store.submit_preview_materialization(&plan).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let admission = store
        .claim(&plan.invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    let reference = cas
        .install(b"preview bytes".as_slice(), MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    let bundle = plan.bundle(reference.clone()).unwrap();
    let completion = Completion {
        fence: admission.fence,
        commit: "preview-accepted".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    assert!(store.complete(&completion).is_err());
    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER refuse_accept AFTER UPDATE OF state ON invocation
        WHEN NEW.state = 'accepted' BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
        )
        .unwrap();
    assert!(matches!(
        store.complete_local_materializations(
            &completion,
            &bundle,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline()
        ),
        Err(CommandError::Sqlite(_))
    ));
    let peer = SqliteTaskStore::open_read_only(&path).unwrap();
    assert_eq!(
        peer.inspect_preview_materialization(ASSET).unwrap().status,
        "in_flight"
    );
    assert!(peer.lookup(&completion.commit).unwrap().is_none());
    assert!(peer.pending_outcomes(1).unwrap().is_empty());
    store
        .conn
        .execute_batch("DROP TRIGGER refuse_accept")
        .unwrap();
    store
        .complete_local_materializations(&completion, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    let published = store
        .materializations(&completion.commit)
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(
        store.pending_outcomes(1).unwrap(),
        [completion.commit.as_str()]
    );
    assert!(store.acknowledge_outcome(&completion.commit).unwrap());
    drop(peer);
    drop(cas);
    fs::rename(
        scratch.path().join("cas"),
        scratch.path().join("offline-cas"),
    )
    .unwrap();
    let reopened = SqliteTaskStore::open_read_only(&path).unwrap();
    assert_eq!(
        serde_json::to_value(reopened.inspect_preview_materialization(ASSET).unwrap()).unwrap(),
        json!({"version":1,"task":"producer","asset":ASSET,"status":"succeeded",
            "materialization":{"id":published.id,"commit":completion.commit,"artifact":reference.to_value()}})
    );
    store
        .conn
        .execute("DELETE FROM outcome_outbox", [])
        .unwrap();
    assert!(reopened.inspect_preview_materialization(ASSET).is_err());
}

#[test]
fn batch_graph_and_acceptance_roll_back_and_either_key_reads_the_full_batch() {
    let scratch = Scratch::new("preview-batch-accept");
    let cas = storage(&scratch);
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let peer = SqliteTaskStore::open_read_only(&path).unwrap();
    let plan = batch_plan(&[SIBLING, ASSET]);
    store.conn.execute_batch(
        "CREATE TEMP TRIGGER refuse_keys AFTER UPDATE OF preview_materialization_assets ON invocation
         BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
    ).unwrap();
    assert!(matches!(
        store.submit_preview_materialization(&plan),
        Err(CommandError::Sqlite(_))
    ));
    assert!(!exists(&peer.conn).unwrap());
    assert_eq!(
        peer.conn
            .query_row("SELECT count(*) FROM declared_write", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    store
        .conn
        .execute_batch("DROP TRIGGER refuse_keys")
        .unwrap();
    store.submit_preview_materialization(&plan).unwrap();
    for asset in plan.assets() {
        let report = peer.inspect_preview_materialization(asset).unwrap();
        assert_eq!(report.status, "pending");
        assert!(report.materializations.is_none());
    }
    assert!(peer.inspect_preview_materialization("other:rows").is_err());
    let worker = store.register_worker("worker").unwrap();
    let admission = store
        .claim(&plan.invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    let refs = batch_refs(&cas);
    let bundle = plan.bundle_batch(refs.clone()).unwrap();
    let completion = Completion {
        fence: admission.fence,
        commit: "batch-accepted".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    let partial = batch_plan(&[ASSET]).bundle(refs[ASSET].clone()).unwrap();
    assert!(matches!(
        store.complete_local_materializations(
            &Completion {
                outcome: partial.outcome_digest(),
                ..completion.clone()
            },
            &partial,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline()
        ),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let mut missing_refs = refs.clone();
    missing_refs.insert(
        SIBLING.into(),
        ArtifactRef::local(NAMESPACE, &blob_digest(b"missing"), 7).unwrap(),
    );
    let unverified = plan.bundle_batch(missing_refs).unwrap();
    assert!(matches!(
        store.complete_local_materializations(
            &Completion {
                outcome: unverified.outcome_digest(),
                ..completion.clone()
            },
            &unverified,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline()
        ),
        Err(CommandError::Artifact(_))
    ));
    assert!(
        peer.materializations(&completion.commit)
            .unwrap()
            .is_empty()
    );
    assert!(peer.pending_outcomes(8).unwrap().is_empty());

    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER refuse_batch AFTER UPDATE OF state ON invocation
         WHEN NEW.state = 'accepted' BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
        )
        .unwrap();
    assert!(matches!(
        store.complete_local_materializations(
            &completion,
            &bundle,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline()
        ),
        Err(CommandError::Sqlite(_))
    ));
    assert!(peer.lookup(&completion.commit).unwrap().is_none());
    assert!(
        peer.materializations(&completion.commit)
            .unwrap()
            .is_empty()
    );
    assert!(peer.pending_outcomes(8).unwrap().is_empty());
    for asset in plan.assets() {
        let report = peer.inspect_preview_materialization(asset).unwrap();
        assert_eq!(report.status, "in_flight");
        assert!(report.materializations.is_none());
    }
    store
        .conn
        .execute_batch("DROP TRIGGER refuse_batch")
        .unwrap();
    store
        .complete_local_materializations(&completion, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    store
        .complete_local_materializations(&completion, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    assert_eq!(
        store.pending_outcomes(8).unwrap(),
        [completion.commit.as_str()]
    );
    assert_eq!(store.materializations(&completion.commit).unwrap().len(), 2);
    assert!(
        store
            .conn
            .query_row("SELECT released FROM write_reservation", [], |row| row
                .get::<_, bool>(0))
            .unwrap()
    );
    drop(peer);
    drop(cas);
    fs::rename(
        scratch.path().join("cas"),
        scratch.path().join("offline-cas"),
    )
    .unwrap();
    let reopened = SqliteTaskStore::open_read_only(&path).unwrap();
    let evidence = plan.evidence(&completion.commit, &bundle).unwrap();
    assert_ne!(evidence[ASSET].id, evidence[SIBLING].id);
    for asset in plan.assets() {
        let report = reopened.inspect_preview_materialization(asset).unwrap();
        let actual = serde_json::to_value(report).unwrap();
        assert_eq!(
            actual,
            json!({"version":1,"task":"producer","asset":asset,"status":"succeeded","materializations":evidence})
        );
        assert_eq!(
            actual["materializations"][asset]["artifact"],
            refs[asset].to_value()
        );
    }
    for changed in [Some(json!([ASSET, "other:rows"]).to_string()), None] {
        store
            .conn
            .execute(
                "UPDATE invocation SET preview_materialization_assets = ?1",
                [changed],
            )
            .unwrap();
        assert!(matches!(
            reopened.inspect_preview_materialization(ASSET),
            Err(CommandError::Format)
        ));
    }
}

#[test]
fn subset_pins_the_sorted_declaration_and_exact_single_contract() {
    let subset = subset_plan(&[SIBLING, ASSET], ASSET).unwrap();
    let reordered = subset_plan(&[ASSET, SIBLING], ASSET).unwrap();
    let other_request = subset_plan(&[ASSET, SIBLING], SIBLING).unwrap();
    let other_declaration = subset_plan(&[ASSET, "other:rows"], ASSET).unwrap();
    assert_eq!(subset.invocation, reordered.invocation);
    assert_eq!(
        subset.invocation.inputs,
        blob_digest(
            b"rustflow/local-materialization/v1/subset\0{\"declared_assets\":[\"warehouse:preview/rows\",\"warehouse:preview/summary\"],\"requested_assets\":[\"warehouse:preview/rows\"]}"
        )
    );
    assert_ne!(subset.invocation.inputs, other_request.invocation.inputs);
    assert_ne!(
        subset.invocation.inputs,
        other_declaration.invocation.inputs
    );
    assert_ne!(subset.invocation.inputs, plan().invocation.inputs);
    assert_eq!(subset.contract().digest(), plan().contract().digest());
    assert_eq!(subset.assets(), [ASSET]);
    assert_eq!(subset.asset(), ASSET);
    assert_eq!(
        subset.selection().unwrap(),
        &PreviewMaterializationSelection {
            declared_assets: vec![ASSET.into(), SIBLING.into()],
            requested_assets: vec![ASSET.into()],
        },
    );
    for keys in [
        vec![],
        vec![ASSET],
        vec![SIBLING],
        vec![ASSET, ASSET],
        vec![ASSET, "invalid"],
        vec![ASSET, SIBLING, "a:b", "c:d", "e:f"],
    ] {
        assert!(subset_plan(&keys, ASSET).is_err());
    }
}

#[test]
fn subset_batch_pins_a_canonical_proper_subset_and_fits_maximum_keys() {
    let declared = [SIBLING, UNSELECTED, ASSET];
    let pair = subset_batch_plan(&declared, &[SIBLING, ASSET]).unwrap();
    assert_eq!(pair.assets(), [ASSET, SIBLING]);
    assert_eq!(
        pair.selection().unwrap().declared_assets,
        [ASSET, SIBLING, UNSELECTED]
    );
    assert_eq!(
        pair.invocation,
        subset_batch_plan(&[UNSELECTED, ASSET, SIBLING], &[ASSET, SIBLING])
            .unwrap()
            .invocation
    );
    let all_required = batch_plan(&[ASSET, SIBLING]);
    assert_eq!(pair.contract().digest(), all_required.contract().digest());
    assert_ne!(pair.invocation.inputs, all_required.invocation.inputs);
    for invalid in [
        &[][..],
        &[ASSET, ASSET],
        &[ASSET, "other:rows"],
        &[ASSET, "not a key"],
        &[ASSET, SIBLING, UNSELECTED],
    ] {
        assert!(subset_batch_plan(&declared, invalid).is_err());
    }
    assert!(subset_batch_plan(&[ASSET, SIBLING], &[ASSET, SIBLING]).is_err());
    assert!(subset_batch_plan(&[ASSET, SIBLING, SIBLING], &[ASSET, SIBLING]).is_err());

    let scratch = Scratch::new("preview-subset-batch-max");
    let mut store = SqliteTaskStore::initialize(&scratch.path().join("native"), NAMESPACE).unwrap();
    let keys =
        ['a', 'b', 'c', 'd'].map(|prefix| format!("{prefix}{}:{}", "a".repeat(62), "a".repeat(64)));
    let plan = PreviewMaterialization::new_subset_batch(
        "producer",
        &blob_digest(b"revision"),
        &keys,
        &keys[2..],
    )
    .unwrap();
    assert_eq!(plan.retained_assets().unwrap().unwrap().len(), 828);
    store.submit_preview_materialization(&plan).unwrap();
    assert_eq!(
        store
            .inspect_preview_materialization(&keys[3])
            .unwrap()
            .status,
        "pending"
    );
    assert_eq!(
        store
            .inspect_preview_materialization(&keys[0])
            .unwrap()
            .status,
        "unrequested"
    );
}

#[test]
fn subset_batch_rolls_back_and_reserves_only_the_pair() {
    let scratch = Scratch::new("preview-subset-batch");
    let cas = storage(&scratch);
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let peer = SqliteTaskStore::open_read_only(&path).unwrap();
    let plan = subset_batch_plan(&[SIBLING, UNSELECTED, ASSET], &[SIBLING, ASSET]).unwrap();
    assert!(
        store
            .submit_preview_materialization_dag(&plan, &followers())
            .is_err()
    );
    store.conn.execute_batch(
        "CREATE TEMP TRIGGER refuse_pair AFTER UPDATE OF preview_materialization_assets ON invocation
         BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
    ).unwrap();
    assert!(matches!(
        store.submit_preview_materialization(&plan),
        Err(CommandError::Sqlite(_))
    ));
    assert!(peer.conn.query_row(
        "SELECT NOT EXISTS (SELECT 1 FROM invocation) AND NOT EXISTS (SELECT 1 FROM declared_write)",
        [], |row| row.get::<_, bool>(0),
    ).unwrap());
    store
        .conn
        .execute_batch("DROP TRIGGER refuse_pair")
        .unwrap();
    store.submit_preview_materialization(&plan).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let admission = store
        .claim(&plan.invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    let reserved = peer.conn.prepare(
        "SELECT d.name FROM declared_write d JOIN write_reservation r USING (run, revision, task)
         WHERE d.kind = 'asset' AND d.slice = '' AND r.epoch = 1 AND r.generation = 1 AND r.released = 0
         ORDER BY d.name",
    ).unwrap().query_map([], |row| row.get::<_, String>(0)).unwrap()
        .collect::<std::result::Result<Vec<_>, _>>().unwrap();
    let mut scopes = plan
        .slots
        .iter()
        .map(|slot| slot.asset.clone())
        .collect::<Vec<_>>();
    scopes.sort_unstable();
    assert_eq!(reserved, scopes);

    let refs = batch_refs(&cas);
    let bundle = plan.bundle_batch(refs.clone()).unwrap();
    let completion = Completion {
        fence: admission.fence,
        commit: "subset-pair-accepted".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    let partial = batch_plan(&[ASSET]).bundle(refs[ASSET].clone()).unwrap();
    let mut extra_refs = refs.clone();
    extra_refs.insert(UNSELECTED.into(), extra_refs[ASSET].clone());
    let extra = batch_plan(&[ASSET, SIBLING, UNSELECTED])
        .bundle_batch(extra_refs)
        .unwrap();
    for wrong_bundle in [&partial, &extra] {
        assert!(matches!(
            store.complete_local_materializations(
                &Completion {
                    outcome: wrong_bundle.outcome_digest(),
                    ..completion.clone()
                },
                wrong_bundle,
                &cas,
                MAX_ARTIFACT_BYTES,
                deadline(),
            ),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    }
    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER refuse_accept AFTER UPDATE OF state ON invocation
         WHEN NEW.state = 'accepted' BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
        )
        .unwrap();
    assert!(matches!(
        store.complete_local_materializations(
            &completion,
            &bundle,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline(),
        ),
        Err(CommandError::Sqlite(_))
    ));
    assert!(peer.lookup(&completion.commit).unwrap().is_none());
    assert!(peer.pending_outcomes(1).unwrap().is_empty());
    for key in plan.assets() {
        let report = peer.inspect_preview_materialization(key).unwrap();
        assert_eq!(report.status, "in_flight");
        assert!(report.materializations.is_none());
    }
    store
        .conn
        .execute_batch("DROP TRIGGER refuse_accept")
        .unwrap();
    store
        .complete_local_materializations(&completion, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    assert_eq!(
        peer.pending_outcomes(8).unwrap(),
        [completion.commit.as_str()]
    );
    assert_eq!(peer.materializations(&completion.commit).unwrap().len(), 2);
    drop(cas);
    fs::rename(
        scratch.path().join("cas"),
        scratch.path().join("offline-cas"),
    )
    .unwrap();
    let evidence = plan.evidence(&completion.commit, &bundle).unwrap();
    let catalog = peer.read_accepted_catalog_run(RUN, plan.assets()).unwrap();
    assert_eq!(catalog.tasks[0].receipt.completion, completion);
    assert_eq!(
        catalog.assets,
        evidence
            .iter()
            .map(|(key, record)| (key.clone(), record.id.clone()))
            .collect::<Vec<_>>()
    );
    for key in plan.assets() {
        assert_eq!(
            serde_json::to_value(peer.inspect_preview_materialization(key).unwrap()).unwrap(),
            json!({"version":1,"task":"producer","asset":key,"status":"succeeded",
                "selection":plan.selection(),"materializations":evidence})
        );
        assert_eq!(
            peer.preview_materialization_restore_target(key).unwrap(),
            (
                plan.invocation.id.task.clone(),
                completion.commit.clone(),
                refs[key].clone(),
            )
        );
    }
    assert_eq!(
        serde_json::to_value(peer.inspect_preview_materialization(UNSELECTED).unwrap()).unwrap(),
        json!({"version":1,"task":"producer","asset":UNSELECTED,"status":"unrequested",
            "selection":plan.selection()})
    );
    assert!(matches!(
        peer.preview_materialization_restore_target(UNSELECTED),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));

    // Even a canonical, digest-matching receipt for only one member is not proof.
    store
        .conn
        .execute(
            "UPDATE accepted SET bundle = ?1, digest = ?2",
            params![partial.canonical_bytes(), partial.outcome_digest()],
        )
        .unwrap();
    for key in [ASSET, SIBLING, UNSELECTED, "other:rows"] {
        assert!(matches!(
            peer.inspect_preview_materialization(key),
            Err(CommandError::Format)
        ));
    }
    for key in plan.assets() {
        assert!(matches!(
            peer.preview_materialization_restore_target(key),
            Err(CommandError::Format)
        ));
    }
}

#[test]
fn subset_batch_claim_rechecks_selection_and_scopes_and_restore_stays_refused() {
    let scratch = Scratch::new("preview-subset-batch-fence");
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let plan = subset_batch_plan(&[ASSET, SIBLING, UNSELECTED], &[ASSET, SIBLING]).unwrap();
    store.submit_preview_materialization(&plan).unwrap();
    let worker = store.register_worker("worker").unwrap();
    for changed in [
        Some(json!({"declared_assets":[ASSET,SIBLING,UNSELECTED],"requested_assets":[SIBLING,ASSET]}).to_string()),
        subset_batch_plan(&[ASSET, SIBLING, UNSELECTED], &[ASSET, UNSELECTED]).unwrap().retained_assets().unwrap(),
        batch_plan(&[ASSET, SIBLING]).retained_assets().unwrap(),
        None,
    ] {
        store.conn.execute("UPDATE invocation SET preview_materialization_assets = ?1", [changed]).unwrap();
        assert!(matches!(store.claim(&plan.invocation.id, &worker, 60_000), Err(CommandError::Format)));
        assert!(matches!(store.inspect_preview_materialization(UNSELECTED), Err(CommandError::Format)));
    }
    store
        .conn
        .execute(
            "UPDATE invocation SET preview_materialization_assets = ?1",
            [plan.retained_assets().unwrap()],
        )
        .unwrap();
    let unselected =
        PreviewMaterialization::slot("producer", &plan.invocation.id.revision, UNSELECTED).unwrap();
    store
        .conn
        .execute(
            "UPDATE declared_write SET name = ?1 WHERE name = ?2",
            params![unselected.asset, plan.slots[1].asset],
        )
        .unwrap();
    assert!(matches!(
        store.claim(&plan.invocation.id, &worker, 60_000),
        Err(CommandError::Format)
    ));
    assert!(matches!(
        store.inspect_preview_materialization(ASSET),
        Err(CommandError::Format)
    ));
    assert!(store.conn.query_row(
        "SELECT NOT EXISTS (SELECT 1 FROM attempt) AND (SELECT highwater FROM write_generation) = 0",
        [], |row| row.get::<_, bool>(0),
    ).unwrap());
    store
        .conn
        .execute(
            "UPDATE declared_write SET name = ?1 WHERE name = ?2",
            params![plan.slots[1].asset, unselected.asset],
        )
        .unwrap();
    store.deactivate().unwrap();
    let target = scratch.path().join("forbidden-copy");
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &target),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(!target.exists());
    assert!(matches!(
        store.activate_restored(),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
}

#[test]
fn subset_rejects_all_dags_and_rolls_back_selection_installation() {
    let scratch = Scratch::new("preview-subset-submit");
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let peer = SqliteTaskStore::open_read_only(&path).unwrap();
    let subset = subset_plan(&[ASSET, SIBLING], ASSET).unwrap();
    for result in [
        store.submit_preview_materialization_dag(&subset, &followers()),
        store.submit_preview_gated_materialization_dag(&subset, PREREQUISITE, &[]),
        store.submit_preview_artifact_input_materialization_dag(&subset, PREREQUISITE, &[]),
        store.submit_preview_two_scalar_materialization_dag(&subset, &two_scalar_roots(), &[]),
    ] {
        assert!(matches!(
            result,
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
    }
    assert!(store.submit(&subset.invocation).is_err());
    store.conn.execute_batch(
        "CREATE TEMP TRIGGER refuse_selection AFTER UPDATE OF preview_materialization_assets ON invocation
         BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
    ).unwrap();
    assert!(matches!(
        store.submit_preview_materialization(&subset),
        Err(CommandError::Sqlite(_))
    ));
    assert!(
        peer.conn
            .query_row(
                "SELECT NOT EXISTS (SELECT 1 FROM invocation)
         AND NOT EXISTS (SELECT 1 FROM declared_write)
         AND NOT EXISTS (SELECT 1 FROM preview_materialization_dag)
         AND (SELECT highwater FROM write_generation) = 0",
                [],
                |row| row.get::<_, bool>(0),
            )
            .unwrap()
    );
    store
        .conn
        .execute_batch("DROP TRIGGER refuse_selection")
        .unwrap();
    store.submit_preview_materialization(&subset).unwrap();
    let incarnation = store.deployment().incarnation.clone();
    assert!(store.deactivate_local_preview(&incarnation).is_err());
    store.deactivate().unwrap();
    let target = scratch.path().join("forbidden-copy");
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &target),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(!target.exists());
    assert!(matches!(
        store.activate_restored(),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        peer.inspect_preview_materialization(SIBLING)
            .unwrap()
            .status,
        "unrequested"
    );
}

#[test]
fn subset_reserves_and_accepts_only_the_requested_output() {
    let scratch = Scratch::new("preview-subset-accept");
    let cas = storage(&scratch);
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let peer = SqliteTaskStore::open_read_only(&path).unwrap();
    let subset = subset_plan(&[SIBLING, ASSET], ASSET).unwrap();
    store.submit_preview_materialization(&subset).unwrap();
    let report = |asset| peer.inspect_preview_materialization(asset).unwrap();
    assert_eq!(report(ASSET).status, "pending");
    assert_eq!(report(SIBLING).status, "unrequested");
    let worker = store.register_worker("worker").unwrap();
    let admission = store
        .claim(&subset.invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(report(ASSET).status, "in_flight");
    assert_eq!(report(SIBLING).status, "unrequested");
    let expected_scope =
        PreviewMaterialization::slot("producer", &subset.invocation.id.revision, ASSET)
            .unwrap()
            .asset;
    assert!(peer.conn.query_row(
        "SELECT count(*) = 1 AND min(d.kind) = 'asset' AND min(d.name) = ?1 AND min(d.slice) = ''
                AND min(r.released) = 0 FROM declared_write d JOIN write_reservation r USING (run,revision,task)",
        [&expected_scope], |row| row.get::<_, bool>(0),
    ).unwrap());
    let refs = batch_refs(&cas);
    assert!(subset.bundle_batch(refs.clone()).is_err());
    let extra = batch_plan(&[ASSET, SIBLING])
        .bundle_batch(refs.clone())
        .unwrap();
    let bundle = subset.bundle(refs[ASSET].clone()).unwrap();
    let completion = Completion {
        fence: admission.fence,
        commit: "subset-accepted".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    assert!(matches!(
        store.complete_local_materializations(
            &Completion {
                outcome: extra.outcome_digest(),
                ..completion.clone()
            },
            &extra,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline(),
        ),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));

    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER refuse_subset AFTER UPDATE OF state ON invocation
         WHEN NEW.state = 'accepted' BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
        )
        .unwrap();
    assert!(matches!(
        store.complete_local_materializations(
            &completion,
            &bundle,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline(),
        ),
        Err(CommandError::Sqlite(_))
    ));
    assert!(peer.lookup(&completion.commit).unwrap().is_none());
    assert!(peer.pending_outcomes(1).unwrap().is_empty());
    assert_eq!(report(ASSET).status, "in_flight");
    store
        .conn
        .execute_batch("DROP TRIGGER refuse_subset")
        .unwrap();
    store
        .complete_local_materializations(&completion, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    let retained = peer.lookup_bundle(&completion.commit).unwrap().unwrap();
    assert_eq!(retained.outcome_digest(), bundle.outcome_digest());
    let materializations = peer.materializations(&completion.commit).unwrap();
    assert_eq!(materializations.len(), 1);
    assert_eq!(
        peer.pending_outcomes(1).unwrap(),
        [completion.commit.as_str()]
    );
    assert!(
        peer.conn
            .query_row("SELECT released FROM write_reservation", [], |row| row
                .get::<_, bool>(0))
            .unwrap()
    );
    drop(cas);
    fs::rename(
        scratch.path().join("cas"),
        scratch.path().join("offline-cas"),
    )
    .unwrap();
    let selection = subset.selection().unwrap();
    assert_eq!(
        serde_json::to_value(report(ASSET)).unwrap(),
        json!({
            "version":1,"task":"producer","asset":ASSET,"status":"succeeded","selection":selection,
            "materialization":{"id":materializations[0].id,"commit":completion.commit,"artifact":refs[ASSET].to_value()}
        })
    );
    assert_eq!(
        serde_json::to_value(report(SIBLING)).unwrap(),
        json!({
            "version":1,"task":"producer","asset":SIBLING,"status":"unrequested","selection":selection
        })
    );
    assert!(matches!(
        peer.inspect_preview_materialization("other:rows"),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));

    store
        .conn
        .execute("DELETE FROM outcome_outbox", [])
        .unwrap();
    for key in [ASSET, SIBLING, "other:rows"] {
        assert!(matches!(
            peer.inspect_preview_materialization(key),
            Err(CommandError::Format)
        ));
    }
}

#[test]
fn subset_tampering_is_not_a_missing_key_or_claimable_plan() {
    let scratch = Scratch::new("preview-subset-tamper");
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let subset = subset_plan(&[ASSET, SIBLING], ASSET).unwrap();
    store.submit_preview_materialization(&subset).unwrap();
    let worker = store.register_worker("worker").unwrap();
    for changed in [
        Some(
            json!({"declared_assets":["other:rows", ASSET],"requested_assets":[ASSET]}).to_string(),
        ),
        Some(
            serde_json::to_string(&PreviewMaterializationSelection {
                declared_assets: vec![SIBLING.into(), ASSET.into()],
                requested_assets: vec![ASSET.into()],
            })
            .unwrap(),
        ),
        Some(
            subset_plan(&[ASSET, SIBLING], SIBLING)
                .unwrap()
                .retained_assets()
                .unwrap()
                .unwrap(),
        ),
        None,
    ] {
        store
            .conn
            .execute(
                "UPDATE invocation SET preview_materialization_assets = ?1",
                [changed],
            )
            .unwrap();
        for key in [ASSET, SIBLING, "unknown:rows"] {
            assert!(matches!(
                store.inspect_preview_materialization(key),
                Err(CommandError::Format)
            ));
        }
        assert!(matches!(
            store.claim(&subset.invocation.id, &worker, 60_000),
            Err(CommandError::Format)
        ));
    }
    assert!(store.conn.query_row(
        "SELECT NOT EXISTS (SELECT 1 FROM attempt) AND (SELECT highwater FROM write_generation) = 0",
        [], |row| row.get::<_, bool>(0),
    ).unwrap());
}

#[test]
fn expired_claim_cannot_publish_and_restore_refuses_before_copy_or_activation() {
    let scratch = Scratch::new("preview-materialize-fence");
    let cas = storage(&scratch);
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let plan = batch_plan(&[ASSET, SIBLING]);
    store.submit_preview_materialization(&plan).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let admission = store
        .claim(&plan.invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    let bundle = plan.bundle_batch(batch_refs(&cas)).unwrap();
    let completion = Completion {
        fence: admission.fence,
        commit: "too-late".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    store
        .conn
        .execute("UPDATE attempt SET deadline = 1", [])
        .unwrap();
    let peer = SqliteTaskStore::open_read_only(&path).unwrap();
    assert_eq!(
        peer.inspect_preview_materialization(ASSET).unwrap().status,
        "held"
    );
    assert_eq!(
        peer.conn
            .query_row("SELECT state FROM attempt", [], |r| r.get::<_, String>(0))
            .unwrap(),
        "dispatch"
    );
    assert!(matches!(
        store.complete_local_materializations(
            &completion,
            &bundle,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline()
        ),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(store.pending_outcomes(1).unwrap().is_empty());
    assert_eq!(
        store.recover_expired(&plan.invocation.id).unwrap(),
        Recovery::Held
    );
    let original = store.deployment().clone();
    assert!(store.local_preview_recovery_status().is_err());
    assert!(
        store
            .deactivate_local_preview(&original.incarnation)
            .is_err()
    );
    store.deactivate().unwrap();
    let target = scratch.path().join("forbidden-copy");
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &target),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(!target.exists());
    assert!(matches!(
        store.activate_restored(),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        SqliteTaskStore::open_read_only(&path).unwrap().deployment(),
        &original
    );
    assert_eq!(
        peer.inspect_preview_materialization(SIBLING)
            .unwrap()
            .status,
        "held"
    );
    assert!(
        store
            .activate_local_preview_restore(&original.incarnation, Some(&cas))
            .is_err()
    );
    assert!(store.lookup(&completion.commit).unwrap().is_none());
}

#[test]
fn known_failure_is_terminal_but_does_not_release_the_reservation() {
    let scratch = Scratch::new("preview-materialize-failure");
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let plan = batch_plan(&[ASSET, SIBLING]);
    store.submit_preview_materialization(&plan).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let admission = store
        .claim(&plan.invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    let completion = Completion {
        fence: admission.fence,
        commit: "failed".into(),
        status: OutcomeStatus::Failed,
        outcome: local_preview::failed_outcome(),
    };
    store.complete(&completion).unwrap();
    assert!(
        store
            .materializations(&completion.commit)
            .unwrap()
            .is_empty()
    );
    for asset in plan.assets() {
        assert_eq!(
            serde_json::to_value(store.inspect_preview_materialization(asset).unwrap()).unwrap(),
            json!({"version":1,"task":"producer","asset":asset,"status":"failed"})
        );
    }
    assert!(
        !store
            .conn
            .query_row("SELECT released FROM write_reservation", [], |r| r
                .get::<_, bool>(0))
            .unwrap()
    );
    assert_eq!(
        store
            .conn
            .query_row("SELECT scope_count FROM invocation", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        2
    );
    assert_eq!(
        store
            .conn
            .query_row("SELECT count(*) FROM declared_write", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        2
    );
    assert!(
        store
            .claim(&plan.invocation.id, &worker, 60_000)
            .unwrap()
            .is_none()
    );
}
