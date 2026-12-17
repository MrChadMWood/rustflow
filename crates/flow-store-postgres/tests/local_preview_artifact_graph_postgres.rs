#![cfg(target_os = "linux")]

use std::{
    collections::BTreeMap,
    fs::DirBuilder,
    os::unix::fs::DirBuilderExt,
    path::PathBuf,
    thread,
    time::{Duration, Instant},
};

use flow_core::worker_policy::{DefinitionRevision, WorkerFacts};
use flow_model::{
    identity::blob_digest,
    native_task::{
        Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus, Rejection, TaskCommands,
    },
    ordinary_retry::RetryPolicy,
    preview_submission::PreviewSubmission,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::local_preview::{
        MAX_ARTIFACT_BYTES, NAMESPACE, PreviewRerunError, RUN, TaskState, artifact_output_contract,
        output_contract, preview_artifact, preview_value_artifact,
    },
};
use flow_store_postgres::{Error, PolicySnapshot, PostgresTasks, TaskPlacement};
use postgres::{Client, Config, NoTls};

fn connect(url: &str) -> Client {
    let mut config: Config = url.parse().expect("local fixture config");
    config
        .connect_timeout(Duration::from_secs(5))
        .options("-c lock_timeout=3000 -c statement_timeout=10000");
    config.connect(NoTls).expect("local fixture connection")
}

fn reader(url: &str) -> PostgresTasks {
    let mut read = connect(url);
    read.batch_execute("SET default_transaction_read_only = on")
        .unwrap();
    PostgresTasks::open_local_preview(read).unwrap()
}

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let dir =
            std::env::temp_dir().join(format!("rustflow-pg-artifact-graph-{}", std::process::id()));
        DirBuilder::new().mode(0o700).create(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn complete_artifact(
    store: &mut PostgresTasks,
    id: &InvocationId,
    worker: &str,
    cas: &LocalArtifacts,
    bytes: &[u8],
) -> (Completion, ResultBundle) {
    let deadline = Instant::now() + Duration::from_secs(5);
    let reference = cas.install(bytes, MAX_ARTIFACT_BYTES, deadline).unwrap();
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(reference)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let claim = loop {
        if let Some(claim) = store.claim(id, worker, 60_000).unwrap() {
            break claim;
        }
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(1));
    };
    let completion = Completion {
        fence: claim.fence,
        commit: format!("accepted-{}", id.task),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    store
        .complete_local_bundle(&completion, &bundle, cas, MAX_ARTIFACT_BYTES, deadline)
        .unwrap();
    (completion, bundle)
}

#[test]
#[ignore = "requires two dedicated fresh disposable PostgreSQL 16+ databases"]
fn artifact_graph_reopens_with_exact_retained_and_recomputed_lineage() {
    let source_url = std::env::var("RUSTFLOW_TEST_POSTGRES_ARTIFACT_GRAPH_SOURCE")
        .expect("source fixture config");
    let target_url = std::env::var("RUSTFLOW_TEST_POSTGRES_ARTIFACT_GRAPH_TARGET")
        .expect("target fixture config");
    let mut source = PostgresTasks::initialize_local_preview(connect(&source_url)).unwrap();
    let revision = blob_digest(b"artifact graph");
    let [producer, consumer] = ["producer", "consumer"].map(|key| Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.clone(),
            task: key.into(),
        },
        definition: revision.clone(),
        inputs: blob_digest(key.as_bytes()),
        output_contract: artifact_output_contract(),
        loss_policy: LossPolicy::Hold,
    });
    let plan = [
        PreviewSubmission {
            invocation: &producer,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &consumer,
            predecessors: std::slice::from_ref(&producer.id.task),
            retry: Some(RetryPolicy::fixed(1)),
        },
    ];
    let bindings = BTreeMap::from_iter(plan.iter().map(|task| {
        let name = task.invocation.id.task.clone();
        (
            name.clone(),
            TaskPlacement {
                runtime: None,
                task: name,
                capabilities: ["executor:python".into()].into(),
            },
        )
    }));
    let policy = PolicySnapshot {
        tasks: bindings.keys().cloned().collect(),
        workers: BTreeMap::from([(
            "local".into(),
            WorkerFacts {
                slot: "local".into(),
                capabilities: ["executor:python".into()].into(),
                supported: plan
                    .iter()
                    .map(|task| DefinitionRevision {
                        task: task.invocation.id.task.clone(),
                        revision: revision.clone(),
                    })
                    .collect(),
                ..WorkerFacts::default()
            },
        )]),
        ..PolicySnapshot::default()
    };
    assert!(matches!(
        source.configure_local_preview(&plan, &bindings, None, &policy),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    assert_eq!(source.local_preview_placement_revision().unwrap(), None);

    let scalar_producer = Invocation {
        output_contract: output_contract(),
        ..producer.clone()
    };
    let scalar_consumer = Invocation {
        output_contract: output_contract(),
        ..consumer.clone()
    };
    let scalar_plan = [
        PreviewSubmission {
            invocation: &scalar_producer,
            ..plan[0]
        },
        PreviewSubmission {
            invocation: &scalar_consumer,
            ..plan[1]
        },
    ];
    assert!(matches!(
        source.submit_local_preview_plan(&[scalar_plan[0], plan[1]]),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    source.submit_local_preview_plan(&plan).unwrap();
    let reader_source = reader(&source_url);
    reader_source.verify_local_preview_plan(&plan).unwrap();
    assert!(matches!(
        reader_source.verify_local_preview_plan(&scalar_plan),
        Err(Error::Rejected(Rejection::Conflict))
    ));

    let scratch = Scratch::new();
    let cas = LocalArtifacts::initialize(&scratch.0, NAMESPACE).unwrap();
    let worker = source.register_worker("artifact-graph-worker").unwrap();
    let (prior_producer, producer_bundle) = complete_artifact(
        &mut source,
        &producer.id,
        &worker,
        &cas,
        &[0xA5; MAX_ARTIFACT_BYTES as usize],
    );
    let first = source
        .claim(&consumer.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    assert!(source.record_preview_retry(&first.fence).unwrap());
    let (prior_consumer, consumer_bundle) = complete_artifact(
        &mut source,
        &consumer.id,
        &worker,
        &cas,
        b"old consumer bytes",
    );
    assert_eq!(prior_consumer.fence.epoch, 2);
    drop(source);

    let old_consumer = preview_artifact(&consumer_bundle).unwrap();
    std::fs::remove_file(
        scratch
            .0
            .join(NAMESPACE)
            .join(old_consumer.local_blob_name().unwrap()),
    )
    .unwrap();
    let read = reader(&source_url);
    read.verify_local_preview_plan(&plan).unwrap();
    assert!(!read.local_preview_has_work().unwrap());
    for task in read.local_preview_snapshot().unwrap() {
        let TaskState::Succeeded { bundle, .. } = task.state else {
            panic!("missing accepted result")
        };
        let expected = if task.name == "producer" {
            &producer_bundle
        } else {
            &consumer_bundle
        };
        assert_eq!(bundle.canonical_bytes(), expected.canonical_bytes());
    }

    let link = read
        .prepare_local_preview_rerun(&plan, &["consumer".into()])
        .unwrap();
    assert!(link.artifacts);
    assert!(link.tasks[0].predecessors.is_empty());
    let retained = &link.tasks[0].retained["producer"];
    assert_eq!(retained.commit, prior_producer.commit);
    assert_eq!(retained.outcome, prior_producer.outcome);
    assert_eq!(
        preview_value_artifact(&retained.value).as_ref(),
        preview_artifact(&producer_bundle)
    );
    let recomputed = &link.recomputed["consumer"];
    assert_eq!(recomputed.commit, prior_consumer.commit);
    assert_eq!(recomputed.outcome, prior_consumer.outcome);
    assert_eq!(
        preview_value_artifact(&recomputed.value).as_ref(),
        Some(old_consumer)
    );
    let target_invocations = link.invocations().unwrap();
    assert_eq!(
        target_invocations[0].output_contract,
        artifact_output_contract()
    );
    let mut without_history = link.clone();
    without_history.recomputed.clear();
    let different = without_history.invocations().unwrap();
    assert_ne!(target_invocations[0].id.revision, different[0].id.revision);
    assert_eq!(target_invocations[0].inputs, different[0].inputs);

    // The trusted caller checks required bytes before creating the target. No
    // old recomputed bytes are required for the linked metadata or a new claim.
    assert_eq!(
        cas.read_verified(
            &preview_value_artifact(&retained.value).unwrap(),
            MAX_ARTIFACT_BYTES,
            Instant::now() + Duration::from_secs(5),
        )
        .unwrap(),
        [0xA5; MAX_ARTIFACT_BYTES as usize],
    );
    let mut target =
        PostgresTasks::initialize_local_preview_rerun(connect(&target_url), &link).unwrap();
    assert_ne!(target.deployment(), &link.parent);
    let target_worker = target.register_worker("linked-graph-worker").unwrap();
    let (_, target_bundle) = complete_artifact(
        &mut target,
        &target_invocations[0].id,
        &target_worker,
        &cas,
        b"new consumer bytes",
    );
    drop(target);
    let read_target = reader(&target_url);
    assert_eq!(
        read_target.local_preview_rerun_link().unwrap().as_ref(),
        Some(&link)
    );
    assert_eq!(
        read_target
            .verify_local_preview_linked_resume(&revision)
            .unwrap(),
        link
    );
    assert!(
        matches!(read_target.local_preview_snapshot().unwrap().as_slice(), [task] if matches!(&task.state, TaskState::Succeeded { bundle, .. } if bundle.canonical_bytes() == target_bundle.canonical_bytes()))
    );
    let selected = [PreviewSubmission {
        invocation: &target_invocations[0],
        predecessors: &link.tasks[0].predecessors,
        retry: link.tasks[0].retry,
    }];
    assert!(matches!(
        read_target.prepare_local_preview_rerun(&selected, &["consumer".into()]),
        Err(Error::PreviewSelection(PreviewRerunError::LinkedSource))
    ));
    assert!(matches!(
        PostgresTasks::stage_restore(&mut connect(&target_url), read_target.deployment()),
        Err(Error::UnsupportedFormat)
    ));

    let mut admin = connect(&target_url);
    let prior = read_target.deployment().clone();
    let expected = &prior.incarnation;
    assert_eq!(
        PostgresTasks::deactivate_local_preview(&mut admin, expected).unwrap(),
        prior
    );
    assert!(matches!(
        PostgresTasks::validate_local_preview_restore(&mut admin, expected, None),
        Err(Error::Artifact(_))
    ));
    // The deleted parent recomputation output is deliberately not required.
    assert_eq!(
        PostgresTasks::validate_local_preview_restore(&mut admin, expected, Some(&cas)).unwrap(),
        prior
    );
    let inherited = preview_value_artifact(&retained.value).unwrap();
    let accepted = preview_artifact(&target_bundle).unwrap();
    for (reference, bytes) in [
        (&inherited, &[0xA5; MAX_ARTIFACT_BYTES as usize][..]),
        (accepted, &b"new consumer bytes"[..]),
    ] {
        std::fs::remove_file(
            scratch
                .0
                .join(NAMESPACE)
                .join(reference.local_blob_name().unwrap()),
        )
        .unwrap();
        assert!(matches!(
            PostgresTasks::activate_local_preview_restore(&mut admin, expected, Some(&cas)),
            Err(Error::Artifact(_))
        ));
        assert_eq!(
            PostgresTasks::local_preview_recovery_status(&mut admin).unwrap(),
            (prior.clone(), false)
        );
        let restored = cas
            .install(
                bytes,
                MAX_ARTIFACT_BYTES,
                Instant::now() + Duration::from_secs(5),
            )
            .unwrap();
        assert_eq!(&restored, reference);
    }
    let fresh =
        PostgresTasks::activate_local_preview_restore(&mut admin, expected, Some(&cas)).unwrap();
    assert_ne!(fresh, prior);
    let reopened = reader(&target_url);
    assert_eq!(reopened.deployment(), &fresh);
    assert_eq!(
        reopened
            .verify_local_preview_linked_resume(&revision)
            .unwrap(),
        link
    );
    assert_eq!(
        reopened.lookup_bundle("accepted-consumer").unwrap(),
        Some(target_bundle)
    );
}
