//! Ordinary `rflow run` asset tasks beside object passing in one fresh,
//! unconfigured PostgreSQL local preview, accepted on the owned control route.
#![cfg(target_os = "linux")]

use std::{
    collections::BTreeMap,
    fs::DirBuilder,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use flow_model::{
    artifact_ref::ArtifactRef,
    check::Verdict,
    identity::blob_digest,
    native_task::{
        Admission, Completion, Fence, Invocation, InvocationId, LossPolicy, OutcomeStatus,
        Rejection, TaskCommands,
    },
    ordinary_object::{CodecId, ObjectCodec, ObjectPlan},
    ordinary_retry::{RetryBackoff, RetryPolicy},
    preview_submission::PreviewSubmission,
    result_bundle::{
        AssetOutputContract, CheckSeverity, Coverage, OutputEvidence, ProposedCheck,
        ProposedOutcome, ResultBundle, ReturnValue,
    },
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{
        OrdinaryAssetTasks,
        local_preview::{
            NAMESPACE, OrdinaryInputBindings, RUN, TaskSnapshot, TaskState,
            artifact_output_contract, failed_outcome, input_bindings_digest, output_contract,
        },
        preview_materialization::PreviewMaterialization,
    },
};
use flow_store_postgres::{
    Error, PostgresTasks,
    owned_control::{Acceptance, Control},
};
use postgres::{Client, Config, NoTls};

fn connect(url: &str) -> Client {
    let mut config: Config = url.parse().expect("local fixture config");
    config
        .connect_timeout(Duration::from_secs(5))
        .options("-c lock_timeout=3000 -c statement_timeout=10000");
    config.connect(NoTls).expect("local fixture connection")
}

fn call<T>(result: Result<T, Error>) -> T {
    match result {
        Err(Error::Database(err)) => panic!("fixture query failed: {:?}", err.as_db_error()),
        result => result.unwrap(),
    }
}

fn until() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

struct Scratch(PathBuf);

impl Scratch {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "rustflow-pg-ordinary-assets-{label}-{}",
            std::process::id()
        ));
        DirBuilder::new().mode(0o700).create(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Owned-control fixture on the private socket with its own CAS.
struct Fixture {
    url: String,
    socket: String,
    config: tokio_postgres::Config,
    _scratch: Scratch,
    cas: LocalArtifacts,
}

impl Fixture {
    fn new(var: &str, label: &str) -> Self {
        let url = std::env::var(var).expect("fresh fixture config");
        let socket = std::env::var("RUSTFLOW_TEST_POSTGRES_SOCKET").unwrap();
        let mut config = url.parse::<tokio_postgres::Config>().unwrap();
        config.ssl_mode(tokio_postgres::config::SslMode::Disable);
        let scratch = Scratch::new(label);
        let cas = LocalArtifacts::initialize(&scratch.0, NAMESPACE).unwrap();
        Self {
            url,
            socket,
            config,
            _scratch: scratch,
            cas,
        }
    }

    fn store(&self) -> PostgresTasks {
        call(PostgresTasks::initialize_local_preview(connect(&self.url)))
    }

    fn control(&self, store: &PostgresTasks) -> Control {
        call(Control::attach(
            Path::new(&self.socket),
            &self.config,
            store.deployment().clone(),
            until(),
        ))
    }

    /// A refusal retires an owner; every decision below uses a fresh one.
    fn acceptance(&self, store: &PostgresTasks) -> Acceptance {
        call(Acceptance::attach(
            Path::new(&self.socket),
            &self.config,
            store.deployment().clone(),
            until(),
        ))
    }

    fn install(&self, bytes: &[u8]) -> ArtifactRef {
        self.cas.install(bytes, 4096, until()).unwrap()
    }

    fn complete_assets(
        &self,
        store: &PostgresTasks,
        fence: &Fence,
        bundle: &ResultBundle,
    ) -> Result<Completion, Error> {
        let completion = completion(fence, bundle);
        self.acceptance(store).complete_preview_asset_outputs(
            &completion,
            bundle,
            &self.cas,
            until(),
            until,
        )?;
        Ok(completion)
    }
}

fn revision() -> String {
    blob_digest(b"postgres ordinary asset graph")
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
        inputs: input_bindings_digest(&BTreeMap::new()).unwrap(),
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
    PreviewMaterialization::ordinary_contract(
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

fn returned(value: ReturnValue) -> ResultBundle {
    ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(value),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap()
}

fn commit(fence: &Fence) -> String {
    format!("local:{}", fence.attempt)
}

fn completion(fence: &Fence, bundle: &ResultBundle) -> Completion {
    Completion {
        fence: fence.clone(),
        commit: commit(fence),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    }
}

fn state<'a>(tasks: &'a [TaskSnapshot], name: &str) -> &'a TaskState {
    &tasks.iter().find(|task| task.name == name).unwrap().state
}

#[track_caller]
fn conflict<T: std::fmt::Debug>(result: Result<T, Error>) {
    assert!(
        matches!(result, Err(Error::Rejected(Rejection::Conflict))),
        "{result:?}"
    );
}

fn claim(control: &mut Control, worker: &str, id: &InvocationId) -> Option<Admission> {
    call(control.claim_ordinary(id, worker, 30_000, until()))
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
        let shared = PostgresTasks::local_json_output_contract(&objects);
        let required = contract(
            "required",
            &["ns:b", "ns:a"],
            false,
            &[("a_nonempty", "ns:a")],
        );
        let subset = contract("subset", &["ns:c", "ns:d"], true, &[("d_schema", "ns:d")]);
        let invocations = vec![
            invocation("object", shared.clone()),
            invocation("required", required.digest()),
            invocation("subset", subset.digest()),
            invocation("scalar", shared),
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

    fn inputs(&self) -> OrdinaryInputBindings {
        self.invocations
            .iter()
            .map(|i| (i.id.task.clone(), BTreeMap::new()))
            .collect()
    }
}

#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database and its private socket"]
fn asset_tasks_record_required_subset_and_checks_beside_object_passing() {
    let fixture = Fixture::new("RUSTFLOW_TEST_POSTGRES_ORDINARY_ASSETS", "objects");
    let mut store = fixture.store();
    let graph = Graph::new();
    let tasks = graph.submissions();
    let inputs = graph.inputs();

    // An asset contract on a shared-pin task, or an object codec for an
    // asset task, is refused before any state.
    let mut wrong = graph.assets.clone();
    wrong.insert("scalar".into(), graph.assets["required"].clone());
    assert!(
        store
            .submit_local_asset_plan(&tasks, Some(&graph.objects), Some(&inputs), &wrong)
            .is_err()
    );
    let mut coded = graph.objects.clone();
    coded
        .outputs
        .insert("required".into(), graph.objects.outputs["object"].clone());
    assert!(
        store
            .submit_local_asset_plan(&tasks, Some(&coded), Some(&inputs), &graph.assets)
            .is_err()
    );
    let mut admin = connect(&fixture.url);
    let empty: i64 = admin
        .query_one("SELECT count(*) FROM flow_native_v1.invocation", &[])
        .unwrap()
        .get(0);
    assert_eq!(empty, 0);

    call(store.submit_local_asset_plan(&tasks, Some(&graph.objects), Some(&inputs), &graph.assets));
    // The graph is fresh-only.
    assert!(
        store
            .submit_local_asset_plan(&tasks, Some(&graph.objects), Some(&inputs), &graph.assets)
            .is_err()
    );
    let cut = call(store.verify_local_asset_plan(
        &tasks,
        Some(&graph.objects),
        Some(&inputs),
        &graph.assets,
    ));
    assert_eq!(cut.len(), 4);
    assert!(cut.iter().all(|task| task.state == TaskState::Queued));
    // Changing completeness changes the pinned contract and conflicts.
    let mut changed = graph.assets.clone();
    changed.insert(
        "subset".into(),
        contract("subset", &["ns:c", "ns:d"], false, &[("d_schema", "ns:d")]),
    );
    // (The changed digest no longer matches the submitted invocation.)
    assert!(
        store
            .verify_local_asset_plan(&tasks, Some(&graph.objects), Some(&inputs), &changed)
            .is_err()
    );
    assert!(
        store
            .verify_local_asset_plan(&tasks, Some(&graph.objects), None, &graph.assets)
            .is_err()
    );
    assert_eq!(
        call(store.local_asset_contract("required")).as_ref(),
        Some(&graph.assets["required"])
    );
    assert!(call(store.local_asset_contract("object")).is_none());

    let mut control = fixture.control(&store);
    let worker = call(control.register_preview_worker("asset-worker", until()));
    // The asset task waits for its object predecessor.
    assert!(claim(&mut control, &worker, &graph.invocations[1].id).is_none());

    // Object passing: a returned object carries no asset coverage, and an
    // object task cannot publish outputs on the asset route.
    let object = claim(&mut control, &worker, &graph.invocations[0].id).unwrap();
    let blob = fixture.install(br#"{"rows":3}"#);
    let stray = asset_bundle(
        &graph.assets["subset"],
        &commit(&object.fence),
        &[("ns:c", blob.clone())],
        Verdict::Pass,
    );
    conflict(fixture.complete_assets(&store, &object.fence, &stray));
    let value = returned(ReturnValue::Artifact(blob));
    let object_commit = completion(&object.fence, &value);
    call(fixture.acceptance(&store).complete_preview_json_object(
        &object_commit,
        &value,
        (&fixture.cas, 1024),
        until(),
        until,
    ));
    assert!(call(store.materializations(&object_commit.commit)).is_empty());

    // Required: a subset is refused; the complete batch with its declared
    // check verdict commits atomically.
    let required = &graph.assets["required"];
    let admitted = claim(&mut control, &worker, &graph.invocations[1].id).unwrap();
    // The claim admits the object predecessor's exact receipt.
    assert_eq!(admitted.predecessors.len(), 1);
    let required_commit = commit(&admitted.fence);
    let a = fixture.install(b"alpha");
    let b = fixture.install(b"beta");
    let partial = asset_bundle(
        required,
        &required_commit,
        &[("ns:a", a.clone())],
        Verdict::Pass,
    );
    conflict(fixture.complete_assets(&store, &admitted.fence, &partial));
    // A verdict naming another commit's materialization is refused.
    let borrowed = asset_bundle(
        required,
        "local:elsewhere",
        &[("ns:a", a.clone()), ("ns:b", b.clone())],
        Verdict::Pass,
    );
    conflict(fixture.complete_assets(&store, &admitted.fence, &borrowed));
    // An unverifiable blob is refused before any envelope is retained.
    let missing = ArtifactRef::local(NAMESPACE, &blob_digest(b"never installed"), 15).unwrap();
    let absent = asset_bundle(
        required,
        &required_commit,
        &[("ns:a", a.clone()), ("ns:b", missing)],
        Verdict::Pass,
    );
    assert!(matches!(
        fixture.complete_assets(&store, &admitted.fence, &absent),
        Err(Error::Artifact(_))
    ));
    // A returned value is not an asset completion on this route.
    let value = returned(ReturnValue::Integer(1));
    assert!(matches!(
        fixture.complete_assets(&store, &admitted.fence, &value),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    let full = asset_bundle(
        required,
        &required_commit,
        &[("ns:a", a), ("ns:b", b)],
        Verdict::Fail,
    );
    let accepted = call(fixture.complete_assets(&store, &admitted.fence, &full));
    let records = call(store.materializations(&required_commit));
    assert_eq!(records.len(), 2);
    let checks = call(store.checks(&required_commit));
    assert_eq!(checks.len(), 1);
    assert_eq!(checks[0].verdict, Verdict::Fail);
    assert_eq!(checks[0].contract, required.checks()[0].contract);
    // An independent owner reads back the exact original without blob I/O.
    let receipt = call(fixture.acceptance(&store).lookup_preview_asset_outputs(
        &accepted,
        &full,
        until(),
    ))
    .unwrap();
    assert_eq!(receipt.completion, accepted);
    // A different envelope under the same commit is not the original.
    let mut other = accepted.clone();
    other.outcome = partial.outcome_digest();
    assert!(!matches!(
        fixture
            .acceptance(&store)
            .lookup_preview_asset_outputs(&other, &partial, until()),
        Ok(Some(_))
    ));

    // Subset: one declared asset is credited; the other stays unfilled and
    // its check is not expected.
    let subset = &graph.assets["subset"];
    let admitted = claim(&mut control, &worker, &graph.invocations[2].id).unwrap();
    let subset_commit = commit(&admitted.fence);
    let c = fixture.install(b"gamma");
    let only_c = asset_bundle(subset, &subset_commit, &[("ns:c", c)], Verdict::Pass);
    call(fixture.complete_assets(&store, &admitted.fence, &only_c));
    let records = call(store.materializations(&subset_commit));
    assert_eq!(records.len(), 1);
    assert_eq!(subset.key_of(&records[0].coordinate), Some("ns:c"));
    assert!(call(store.checks(&subset_commit)).is_empty());

    // The control follower of the asset task runs after its acceptance. The
    // asset receipt is control evidence only, never a data input.
    let scalar = claim(&mut control, &worker, &graph.invocations[3].id).unwrap();
    assert_eq!(scalar.predecessors.len(), 1);
    let pinned =
        call(control.lookup_preview_json_predecessor(&required_commit, false, until())).unwrap();
    assert_eq!(pinned.0.completion, accepted);
    assert!(pinned.1.is_none());
    let mut control = fixture.control(&store);
    conflict(control.lookup_preview_json_predecessor(&required_commit, true, until()));
    let value = returned(ReturnValue::Integer(7));
    call(fixture.acceptance(&store).complete_preview_json_inline(
        &completion(&scalar.fence, &value),
        Some(&value),
        until(),
    ));

    let snapshot = call(store.local_preview_snapshot());
    assert!(matches!(
        state(&snapshot, "object"),
        TaskState::ObjectSucceeded { .. }
    ));
    assert!(matches!(
        state(&snapshot, "scalar"),
        TaskState::Succeeded { .. }
    ));
    let TaskState::AssetSucceeded {
        commit: snapshot_commit,
        contract,
        bundle,
        ..
    } = state(&snapshot, "required")
    else {
        panic!("required asset task is not accepted");
    };
    assert_eq!((snapshot_commit, contract), (&required_commit, required));
    assert_eq!(bundle.outcome_digest(), full.outcome_digest());
    assert!(matches!(
        state(&snapshot, "subset"),
        TaskState::AssetSucceeded { contract, .. } if contract == subset
    ));
    // Every declared scope was reserved, including the unfilled subset key.
    let declared: i64 = admin
        .query_one("SELECT count(*) FROM flow_native_v1.declared_write", &[])
        .unwrap()
        .get(0);
    assert_eq!(declared, 4);
    // The retained graph still verifies after completion.
    call(store.verify_local_asset_plan(&tasks, Some(&graph.objects), Some(&inputs), &graph.assets));
    assert!(!call(store.local_preview_has_work()));
    let reader = call(PostgresTasks::open_local_preview(connect(&fixture.url)));
    assert!(call(reader.local_preview_snapshot()) == snapshot);

    // The workspace catalog source exports exactly the recorded coverage
    // and verdicts (the same projection the SQLite reader makes): object and
    // scalar receipts carry none, the subset's unfilled key is absent, each
    // recorded materialization carries its authored key, and the sealed
    // (empty) input bindings are the DATA route.
    let source = call(PostgresTasks::read_workspace_catalog_source(
        &mut connect(&fixture.url),
        store.deployment(),
    ));
    assert_eq!(source.data_bindings, "ordinary_inputs");
    assert!(source.edges.is_empty() && source.plan_budgets.is_empty());
    let mut exported: Vec<_> = source
        .partitions
        .iter()
        .map(|p| {
            assert!(p.partition.is_none());
            assert!(p.version.is_some() && p.bytes.is_some());
            (
                p.producer.task.as_str(),
                p.commit.as_str(),
                p.materialization.clone(),
            )
        })
        .collect();
    exported.sort();
    let mut keys: Vec<_> = source
        .partitions
        .iter()
        .map(|p| p.asset.as_deref().unwrap())
        .collect();
    keys.sort_unstable();
    assert_eq!(keys, ["ns:a", "ns:b", "ns:c"]);
    let mut recorded: Vec<_> = [("required", &required_commit), ("subset", &subset_commit)]
        .into_iter()
        .flat_map(|(task, commit)| {
            call(store.materializations(commit))
                .into_iter()
                .map(move |m| (task, commit.as_str(), m.id))
        })
        .collect();
    recorded.sort();
    assert_eq!(exported, recorded);
    let [check] = source.checks.as_slice() else {
        panic!("one exported check result: {:?}", source.checks);
    };
    assert_eq!(
        (
            check.commit.as_str(),
            check.verdict,
            check.evaluator.task.as_str()
        ),
        (required_commit.as_str(), "fail", "required")
    );
    assert_eq!(check.contract, required.checks()[0].contract);
    assert_eq!(check.name.as_deref(), Some("a_nonempty"));
    assert_eq!(check.severity, Some(CheckSeverity::Error));
    assert!(
        exported
            .iter()
            .any(|(_, _, id)| *id == check.materialization)
    );
}

#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database and its private socket"]
fn local_bytes_plan_accepts_asset_tasks_and_refuses_unsupported_pins() {
    let fixture = Fixture::new("RUSTFLOW_TEST_POSTGRES_ORDINARY_ASSET_BYTES", "bytes");
    let mut store = fixture.store();
    let only = contract("producer", &["ns:a"], false, &[]);
    let other_contract = contract("other", &["ns:e"], false, &[]);
    let root = invocation("root", artifact_output_contract());
    let producer = invocation("producer", only.digest());
    let other = invocation("other", other_contract.digest());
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
        PreviewSubmission {
            invocation: &other,
            predecessors: &[],
            retry: None,
        },
    ];
    let assets = BTreeMap::from([
        ("producer".to_string(), only.clone()),
        ("other".to_string(), other_contract),
    ]);
    // Inline-scalar plans have no artifact store for outputs.
    let inline = invocation("root", output_contract());
    let inline_tasks = [
        PreviewSubmission {
            invocation: &inline,
            predecessors: &[],
            retry: None,
        },
        tasks[1],
        tasks[2],
    ];
    assert!(
        store
            .submit_local_asset_plan(&inline_tasks, None, None, &assets)
            .is_err()
    );
    // An asset task takes no classified retry.
    let mut retried = tasks;
    retried[1].retry = Some(RetryPolicy {
        delay_ms: 10,
        max_retries: 1,
        backoff: RetryBackoff::Fixed,
    });
    assert!(
        store
            .submit_local_asset_plan(&retried, None, None, &assets)
            .is_err()
    );
    // An object descriptor map cannot name an asset task.
    let coded = ObjectPlan {
        outputs: BTreeMap::from([("producer".into(), objects().outputs["object"].clone())]),
    };
    assert!(
        store
            .submit_local_asset_plan(&tasks, Some(&coded), None, &assets)
            .is_err()
    );
    call(store.submit_local_asset_plan(&tasks, None, None, &assets));
    assert!(
        store
            .submit_local_asset_plan(&tasks, None, None, &assets)
            .is_err()
    );
    let snapshot = call(store.local_preview_snapshot());
    assert_eq!(snapshot.len(), 3);
    assert!(snapshot.iter().all(|task| task.state == TaskState::Queued));
    call(store.verify_local_asset_plan(&tasks, None, None, &assets));

    let mut control = fixture.control(&store);
    let worker = call(control.register_preview_worker("asset-bytes", until()));
    let first = claim(&mut control, &worker, &root.id).unwrap();
    let blob = fixture.install(b"root bytes");
    let value = returned(ReturnValue::Artifact(blob));
    call(fixture.acceptance(&store).complete_preview_bytes(
        &completion(&first.fence, &value),
        &value,
        &fixture.cas,
        until(),
        until,
    ));
    // The asset task fails with the redacted failure; no coverage, and its
    // declared write stays reserved (held exclusion is the hold-on-failure).
    let admitted = claim(&mut control, &worker, &producer.id).unwrap();
    let failed = Completion {
        fence: admitted.fence.clone(),
        commit: commit(&admitted.fence),
        status: OutcomeStatus::Failed,
        outcome: failed_outcome(),
    };
    call(
        fixture
            .acceptance(&store)
            .complete_installed_inline(&failed, None, until),
    );
    assert!(call(store.materializations(&failed.commit)).is_empty());
    let snapshot = call(store.local_preview_snapshot());
    assert!(matches!(
        state(&snapshot, "root"),
        TaskState::Succeeded { .. }
    ));
    assert!(matches!(
        state(&snapshot, "producer"),
        TaskState::Failed { .. }
    ));
    // An asset task returning a value on the inline route is refused at
    // acceptance; nothing is accepted for it.
    let admitted = claim(&mut control, &worker, &other.id).unwrap();
    let value = returned(ReturnValue::Integer(3));
    conflict(fixture.acceptance(&store).complete_installed_inline(
        &completion(&admitted.fence, &value),
        Some(&value),
        until,
    ));
    let snapshot = call(store.local_preview_snapshot());
    assert!(matches!(state(&snapshot, "other"), TaskState::InFlight));
}
