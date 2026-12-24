use super::*;
use crate::{native_artifacts::LocalArtifacts, test_scratch::Scratch};
use flow_model::{
    artifact_ref::ArtifactRef,
    check::Verdict,
    identity::blob_digest,
    ordinary_object::{CodecId, ObjectCodec},
    result_bundle::{
        CheckSeverity, Coverage, OutputEvidence, ProposedCheck, ProposedOutcome, ResultBundle,
        ReturnValue,
    },
};
use local_preview::TaskState;
use std::time::{Duration, Instant};

fn revision() -> String {
    blob_digest(b"ordinary asset graph")
}

fn invocation(name: &str, contract: String) -> Invocation {
    let revision = revision();
    Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.clone(),
            task: name.into(),
        },
        definition: revision,
        inputs: local_preview::input_bindings_digest(&BTreeMap::new()).unwrap(),
        output_contract: contract,
        loss_policy: LossPolicy::Hold,
    }
}

fn contract(
    task: &str,
    assets: &[&str],
    subset: bool,
    checks: &[(&str, &str)],
) -> AssetOutputContract {
    super::super::preview_materialization::PreviewMaterialization::ordinary_contract(
        task,
        &revision(),
        &assets.iter().map(|key| key.to_string()).collect::<Vec<_>>(),
        subset,
        &checks
            .iter()
            .map(|(name, asset)| (name.to_string(), asset.to_string(), CheckSeverity::Error))
            .collect::<Vec<_>>(),
    )
    .unwrap()
}

fn objects() -> ObjectPlan {
    ObjectPlan {
        outputs: BTreeMap::from([(
            "object".into(),
            ObjectCodec {
                id: CodecId::Json,
                version: 1,
                max_bytes: 1024,
                module: None,
            },
        )]),
    }
}

struct Graph {
    objects: ObjectPlan,
    assets: OrdinaryAssetTasks,
    invocations: Vec<Invocation>,
    predecessors: Vec<Vec<String>>,
}

impl Graph {
    /// object -> required (after object); subset is a root; scalar after required.
    fn new() -> Self {
        let objects = objects();
        let required = contract(
            "required",
            &["ns:b", "ns:a"],
            false,
            &[("a_nonempty", "ns:a")],
        );
        let subset = contract("subset", &["ns:c", "ns:d"], true, &[("d_schema", "ns:d")]);
        let invocations = vec![
            invocation("object", objects.digest()),
            invocation("required", required.digest()),
            invocation("subset", subset.digest()),
            invocation("scalar", objects.digest()),
        ];
        Self {
            objects,
            assets: BTreeMap::from([("required".into(), required), ("subset".into(), subset)]),
            invocations,
            predecessors: vec![
                vec![],
                vec!["object".into()],
                vec![],
                vec!["required".into()],
            ],
        }
    }

    fn submissions(&self) -> Vec<PreviewSubmission<'_>> {
        self.invocations
            .iter()
            .zip(&self.predecessors)
            .map(|(invocation, predecessors)| PreviewSubmission {
                invocation,
                predecessors,
                retry: None,
            })
            .collect()
    }
}

fn asset_bundle(
    contract: &AssetOutputContract,
    commit: &str,
    produced: &[(&str, ArtifactRef)],
    verdict: Verdict,
) -> ResultBundle {
    let outputs: Vec<_> = produced
        .iter()
        .map(|(key, artifact)| {
            let index = contract.keys().iter().position(|k| k == key).unwrap();
            let slot = &contract.slots()[index];
            OutputEvidence {
                binding: slot.binding.clone(),
                coordinate: slot.coordinate.clone(),
                coverage: Coverage::Materialized(artifact.clone()),
            }
        })
        .collect();
    let checks = outputs
        .iter()
        .flat_map(|output| contract.expected_checks(NAMESPACE, commit, output))
        .map(|(contract, subject)| ProposedCheck {
            contract,
            subject,
            verdict: verdict.clone(),
        })
        .collect();
    ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: None,
            outputs,
            checks,
        },
    )
    .unwrap()
}

fn completion(fence: &Fence, bundle: &ResultBundle) -> Completion {
    Completion {
        fence: fence.clone(),
        commit: format!("local:{}", fence.attempt),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    }
}

fn state<'a>(store: &'a [local_preview::TaskSnapshot], task: &str) -> &'a TaskState {
    &store.iter().find(|t| t.name == task).unwrap().state
}

#[test]
fn asset_tasks_record_required_subset_and_checks_beside_object_passing() {
    let scratch = Scratch::new("ordinary-asset-plan");
    let mut store =
        SqliteTaskStore::initialize(&scratch.path().join("tasks.db"), NAMESPACE).unwrap();
    let cas = LocalArtifacts::initialize(scratch.path(), NAMESPACE).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let graph = Graph::new();
    let tasks = graph.submissions();
    let inputs: OrdinaryInputBindings = graph
        .invocations
        .iter()
        .map(|i| (i.id.task.clone(), BTreeMap::new()))
        .collect();

    // A shared object pin on an asset task, or an object codec for an asset
    // task, is refused before any state.
    let mut wrong = graph.assets.clone();
    wrong.insert("scalar".into(), graph.assets["required"].clone());
    assert!(
        store
            .submit_local_asset_plan(&tasks, Some(&graph.objects), Some(&inputs), &wrong)
            .is_err()
    );
    store
        .submit_local_asset_plan(&tasks, Some(&graph.objects), Some(&inputs), &graph.assets)
        .unwrap();
    store
        .verify_local_asset_plan(&tasks, Some(&graph.objects), Some(&inputs), &graph.assets)
        .unwrap();
    // Changing completeness changes the pinned contract and conflicts.
    let mut changed = graph.assets.clone();
    changed.insert(
        "subset".into(),
        contract("subset", &["ns:c", "ns:d"], false, &[("d_schema", "ns:d")]),
    );
    assert!(
        store
            .verify_local_asset_plan(&tasks, Some(&graph.objects), Some(&inputs), &changed)
            .is_err()
    );
    assert_eq!(
        store.local_asset_contract("required").unwrap().as_ref(),
        Some(&graph.assets["required"])
    );
    assert!(store.local_asset_contract("object").unwrap().is_none());

    let worker = store.register_worker("asset-worker").unwrap();
    // The asset task waits for its object predecessor.
    assert!(
        store
            .claim(&graph.invocations[1].id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );

    // Object passing: a returned object carries no asset coverage, and an
    // object task cannot publish outputs.
    let object = store
        .claim(&graph.invocations[0].id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    let blob = cas
        .install(br#"{"rows":3}"#.as_slice(), 1024, deadline)
        .unwrap();
    let stray = asset_bundle(
        &graph.assets["subset"],
        "local:x",
        &[("ns:c", blob.clone())],
        Verdict::Pass,
    );
    let mut forged = completion(&object.fence, &stray);
    forged.commit = "local:x".into();
    assert!(
        store
            .complete_local_materializations(&forged, &stray, &cas, 4096, deadline)
            .is_err()
    );
    let returned = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(blob)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let object_commit = completion(&object.fence, &returned);
    store
        .complete_local_bundle(&object_commit, &returned, &cas, 1024, deadline)
        .unwrap();
    assert!(
        store
            .materializations(&object_commit.commit)
            .unwrap()
            .is_empty()
    );

    // Required: a subset is refused; the complete batch with its declared
    // check verdict commits atomically.
    let required = &graph.assets["required"];
    let claim = store
        .claim(&graph.invocations[1].id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    let commit = format!("local:{}", claim.fence.attempt);
    let a = cas.install(b"alpha".as_slice(), 2048, deadline).unwrap();
    let b = cas.install(b"beta".as_slice(), 2048, deadline).unwrap();
    let partial = asset_bundle(required, &commit, &[("ns:a", a.clone())], Verdict::Pass);
    let refused = store.complete_local_materializations(
        &completion(&claim.fence, &partial),
        &partial,
        &cas,
        4096,
        deadline,
    );
    assert!(
        matches!(refused, Err(CommandError::Rejected(Rejection::Conflict))),
        "{refused:?}"
    );
    // A verdict naming another commit's materialization is refused.
    let borrowed = asset_bundle(
        required,
        "local:elsewhere",
        &[("ns:a", a.clone()), ("ns:b", b.clone())],
        Verdict::Pass,
    );
    assert!(
        store
            .complete_local_materializations(
                &completion(&claim.fence, &borrowed),
                &borrowed,
                &cas,
                4096,
                deadline
            )
            .is_err()
    );
    let full = asset_bundle(
        required,
        &commit,
        &[("ns:a", a), ("ns:b", b)],
        Verdict::Fail,
    );
    store
        .complete_local_materializations(
            &completion(&claim.fence, &full),
            &full,
            &cas,
            4096,
            deadline,
        )
        .unwrap();
    let records = store.materializations(&commit).unwrap();
    assert_eq!(records.len(), 2);
    let checks = store.checks(&commit).unwrap();
    assert_eq!(checks.len(), 1);
    assert_eq!(checks[0].verdict, Verdict::Fail);
    assert_eq!(checks[0].contract, required.checks()[0].contract);

    // Subset: one declared asset is credited; the other stays unfilled and
    // its check is not expected.
    let subset = &graph.assets["subset"];
    let claim = store
        .claim(&graph.invocations[2].id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    let subset_commit = format!("local:{}", claim.fence.attempt);
    let c = cas.install(b"gamma".as_slice(), 2048, deadline).unwrap();
    let only_c = asset_bundle(subset, &subset_commit, &[("ns:c", c)], Verdict::Pass);
    store
        .complete_local_materializations(
            &completion(&claim.fence, &only_c),
            &only_c,
            &cas,
            4096,
            deadline,
        )
        .unwrap();
    let records = store.materializations(&subset_commit).unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(subset.key_of(&records[0].coordinate), Some("ns:c"));
    assert!(store.checks(&subset_commit).unwrap().is_empty());

    // The control follower of the asset task runs after its acceptance.
    let scalar = store
        .claim(&graph.invocations[3].id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    let value = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Integer(7)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    store
        .complete_bundle(&completion(&scalar.fence, &value), &value)
        .unwrap();

    let snapshot = store.local_preview_snapshot().unwrap();
    assert!(matches!(
        state(&snapshot, "object"),
        TaskState::ObjectSucceeded { .. }
    ));
    assert!(matches!(
        state(&snapshot, "scalar"),
        TaskState::Succeeded { .. }
    ));
    let TaskState::AssetSucceeded {
        commit: accepted,
        contract,
        bundle,
        ..
    } = state(&snapshot, "required")
    else {
        panic!("required asset task is not accepted");
    };
    assert_eq!((accepted, contract), (&commit, required));
    assert_eq!(bundle.outcome_digest(), full.outcome_digest());
    assert!(matches!(
        state(&snapshot, "subset"),
        TaskState::AssetSucceeded { contract, .. } if contract == subset
    ));
    // Every declared scope was reserved, including the unfilled subset key.
    let reserved: i64 = store
        .conn
        .query_row("SELECT count(*) FROM declared_write", [], |r| r.get(0))
        .unwrap();
    assert_eq!(reserved, 4);
    assert!(!store.local_preview_has_work().unwrap());

    // The workspace catalog carries each authored key, check name and
    // severity, not only their content identities.
    let source = SqliteTaskStore::open_read_only(&scratch.path().join("tasks.db"))
        .unwrap()
        .read_workspace_catalog_source()
        .unwrap();
    let mut keys: Vec<_> = source
        .partitions
        .iter()
        .map(|p| p.asset.as_deref().unwrap())
        .collect();
    keys.sort_unstable();
    assert_eq!(keys, ["ns:a", "ns:b", "ns:c"]);
    let [check] = source.checks.as_slice() else {
        panic!("one check: {:?}", source.checks)
    };
    assert_eq!(check.name.as_deref(), Some("a_nonempty"));
    assert_eq!(check.severity, Some(CheckSeverity::Error));
}

#[test]
fn local_bytes_plan_accepts_asset_tasks_and_refuses_unsupported_pins() {
    let scratch = Scratch::new("ordinary-asset-scalar-plan");
    let mut store =
        SqliteTaskStore::initialize(&scratch.path().join("tasks.db"), NAMESPACE).unwrap();
    let only = contract("producer", &["ns:a"], false, &[]);
    let root = invocation("root", local_preview::artifact_output_contract());
    let producer = invocation("producer", only.digest());
    let predecessors = vec!["root".to_string()];
    let tasks = [
        PreviewSubmission {
            invocation: &root,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &producer,
            predecessors: &predecessors,
            retry: None,
        },
    ];
    let assets = BTreeMap::from([("producer".to_string(), only.clone())]);
    // Inline-scalar plans have no artifact store for outputs.
    let inline = invocation("root", local_preview::output_contract());
    let inline_tasks = [
        PreviewSubmission {
            invocation: &inline,
            predecessors: &[],
            retry: None,
        },
        tasks[1],
    ];
    assert!(
        store
            .submit_local_asset_plan(&inline_tasks, None, None, &assets)
            .is_err()
    );
    // An asset task takes no classified retry.
    let mut retried = tasks;
    retried[1].retry = Some(flow_model::ordinary_retry::RetryPolicy {
        delay_ms: 10,
        max_retries: 1,
        backoff: flow_model::ordinary_retry::RetryBackoff::Fixed,
    });
    assert!(
        store
            .submit_local_asset_plan(&retried, None, None, &assets)
            .is_err()
    );
    store
        .submit_local_asset_plan(&tasks, None, None, &assets)
        .unwrap();
    // The graph is fresh-only.
    assert!(
        store
            .submit_local_asset_plan(&tasks, None, None, &assets)
            .is_err()
    );
    let snapshot = store.local_preview_snapshot().unwrap();
    assert_eq!(snapshot.len(), 2);
    assert!(snapshot.iter().all(|task| task.state == TaskState::Queued));
}
