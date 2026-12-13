use std::{collections::BTreeMap, sync::Barrier, thread, time::Duration};

use flow_model::{
    identity::blob_digest,
    native_task::{Completion, Deployment, OutcomeStatus, Recovery, Rejection, TaskCommands},
    ordinary_retry::RetryPolicy,
    preview_submission::PreviewSubmission,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::native_task::local_preview::{
    NAMESPACE, PreviewRepair, PreviewRerun, PreviewRerunTask, PreviewRetained, TaskState,
};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, Config, NoTls};

fn connect(url: &str) -> Client {
    let mut config: Config = url.parse().expect("local fixture config");
    config
        .connect_timeout(Duration::from_secs(5))
        .options("-c lock_timeout=3000 -c statement_timeout=10000");
    config.connect(NoTls).expect("local fixture connection")
}

fn link() -> PreviewRerun {
    let result = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Bool(false)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    PreviewRerun {
        parent: Deployment {
            namespace: NAMESPACE.into(),
            incarnation: "fixture-parent".into(),
        },
        parent_revision: blob_digest(b"fixture source"),
        tasks: vec![
            PreviewRerunTask {
                name: "consumer".into(),
                source_inputs: blob_digest(b"consumer parameters"),
                predecessors: vec![],
                retry: Some(RetryPolicy::fixed(100)),
                retained: BTreeMap::from([(
                    "producer".into(),
                    PreviewRetained {
                        commit: "fixture-acceptance".into(),
                        outcome: result.outcome_digest(),
                        value: serde_json::Value::Bool(false),
                    },
                )]),
            },
            PreviewRerunTask {
                name: "downstream".into(),
                source_inputs: blob_digest(b"downstream parameters"),
                predecessors: vec!["consumer".into()],
                retry: None,
                retained: BTreeMap::new(),
            },
        ],
        repair: None,
        artifacts: false,
        recomputed: BTreeMap::new(),
        asset_selection: None,
        objects: None,
        supplied_inputs: None,
        named_input: None,
    }
}

#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database"]
fn local_preview_rerun_target_is_atomic_validated_and_not_restorable() {
    let url = &std::env::var("RUSTFLOW_TEST_POSTGRES_RERUN_TARGET").expect("fresh fixture config");
    let mut admin = connect(url);
    let mut plan = link();
    let mut invalid_history = plan.clone();
    invalid_history.artifacts = true;
    // Recomputed history is for exact artifact successes, not scalars.
    invalid_history.recomputed.insert(
        "consumer".into(),
        plan.tasks[0].retained["producer"].clone(),
    );
    assert!(matches!(
        PostgresTasks::initialize_local_preview_rerun(connect(url), &invalid_history),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    let source = blob_digest(b"def consumer(): return None\ndef downstream(): return 2\n");
    let mut omitted = plan.clone();
    omitted.repair = Some(PreviewRepair::new(
        vec!["consumer".into(), "producer".into()],
        source.clone(),
    ));
    assert!(matches!(
        PostgresTasks::initialize_local_preview_rerun(connect(url), &omitted),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    let original_revision = plan.revision().unwrap();
    plan.repair = Some(PreviewRepair::new(
        vec!["downstream".into(), "consumer".into()],
        source,
    ));
    assert_ne!(plan.revision().unwrap(), original_revision);
    assert!(matches!(
        PostgresTasks::open_local_preview(connect(url)),
        Err(Error::UnsupportedFormat)
    ));

    // Neither concurrent initializer can adopt the other or add a second graph.
    let barrier = Barrier::new(2);
    let [first, second] = thread::scope(|s| {
        let start = || {
            let client = connect(url);
            barrier.wait();
            PostgresTasks::initialize_local_preview_rerun(client, &plan)
        };
        let first = s.spawn(start);
        let second = s.spawn(start);
        [first.join().unwrap(), second.join().unwrap()]
    });
    let mut target = match (first, second) {
        (Ok(store), Err(_)) | (Err(_), Ok(store)) => store,
        _ => panic!("exactly one fresh initializer may succeed"),
    };
    let identity = target.deployment().clone();
    assert_ne!(identity, plan.parent);

    let mut read = connect(url);
    read.batch_execute("SET default_transaction_read_only = on")
        .unwrap();
    let read = PostgresTasks::open_local_preview(read).unwrap();
    assert_eq!(read.deployment(), &identity);
    assert_eq!(read.local_preview_rerun_link().unwrap(), Some(plan.clone()));
    let tasks = read.local_preview_snapshot().unwrap();
    assert_eq!(tasks.len(), 2);
    assert!(
        tasks
            .iter()
            .all(|task| matches!(task.state, TaskState::Queued))
    );
    assert_eq!(tasks[0].name, "consumer");
    assert_eq!(tasks[1].predecessors, ["consumer"]);
    let invocations = plan.invocations().unwrap();
    let submissions: Vec<_> = invocations
        .iter()
        .zip(&plan.tasks)
        .map(|(invocation, task)| PreviewSubmission {
            invocation,
            predecessors: &task.predecessors,
            retry: task.retry,
        })
        .collect();
    assert!(matches!(
        read.verify_local_preview_plan(&submissions),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        read.prepare_local_preview_rerun(&submissions, &["consumer".into()]),
        Err(Error::PreviewSelection(
            flow_store::native_task::local_preview::PreviewRerunError::LinkedSource
        ))
    ));
    assert!(matches!(
        read.verify_local_preview_linked_resume(&original_revision),
        Err(Error::Rejected(Rejection::Conflict))
    ));

    let worker = target.register_worker("fixture-original").unwrap();
    let claim = target
        .claim(&invocations[0].id, &worker, 60_000)
        .unwrap()
        .unwrap();
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Null),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let commit = "fixture-completed";
    let digest = bundle.outcome_digest();
    target
        .complete_bundle(
            &Completion {
                commit: commit.into(),
                fence: claim.fence,
                status: OutcomeStatus::Succeeded,
                outcome: digest.clone(),
            },
            &bundle,
        )
        .unwrap();
    target
        .claim(&invocations[1].id, &worker, 60_000)
        .unwrap()
        .unwrap();
    drop(target);
    admin
        .execute(
            "UPDATE flow_native_v1.attempt SET deadline_ms = 1 WHERE task = 'downstream'",
            &[],
        )
        .unwrap();

    // No parent database exists. A read-only restart must validate without
    // changing progress or waiting on a writer's row locks.
    let mut lock = admin.transaction().unwrap();
    lock.query_one("SELECT 1 FROM flow_native_v1.deployment FOR UPDATE", &[])
        .unwrap();
    lock.query_one(
        "SELECT 1 FROM flow_native_v1.invocation WHERE task = 'consumer' FOR UPDATE",
        &[],
    )
    .unwrap();
    assert_eq!(
        read.verify_local_preview_linked_resume(&plan.parent_revision)
            .unwrap(),
        plan
    );
    lock.rollback().unwrap();
    let mut restarted = PostgresTasks::open_local_preview(connect(url)).unwrap();
    assert_eq!(
        restarted.recover_expired(&invocations[1].id).unwrap(),
        Recovery::Held
    );
    assert_eq!(
        read.verify_local_preview_linked_resume(&plan.parent_revision)
            .unwrap(),
        plan
    );
    assert!(restarted.ready(None, 64).unwrap().ready.is_empty());
    assert_eq!(
        read.lookup_bundle(commit)
            .unwrap()
            .unwrap()
            .canonical_bytes(),
        bundle.canonical_bytes()
    );

    // History can reconstruct the graph despite damaged current evidence;
    // execution verification cannot treat that as a valid restart.
    admin
        .execute(
            "UPDATE flow_native_v1.acceptance SET outcome = $1 WHERE commit_id = $2",
            &[&blob_digest(b"not the result"), &commit],
        )
        .unwrap();
    assert_eq!(read.local_preview_rerun_link().unwrap(), Some(plan.clone()));
    assert!(
        read.verify_local_preview_linked_resume(&plan.parent_revision)
            .is_err()
    );
    admin
        .execute(
            "UPDATE flow_native_v1.acceptance SET outcome = $1 WHERE commit_id = $2",
            &[&digest, &commit],
        )
        .unwrap();

    // A destination resolving to the parent database may not alter it.
    let mut wrong_target = plan.clone();
    wrong_target.parent = identity.clone();
    assert!(matches!(
        PostgresTasks::initialize_local_preview_rerun(connect(url), &wrong_target),
        Err(Error::UnsupportedFormat)
    ));
    assert!(matches!(
        PostgresTasks::stage_restore(&mut admin, &identity),
        Err(Error::UnsupportedFormat)
    ));
    assert_eq!(read.local_preview_rerun_link().unwrap(), Some(plan.clone()));

    let bytes = serde_json::to_vec(&plan).unwrap();
    admin
        .execute(
            "UPDATE flow_native_v1.preview_rerun_link SET plan = plan || decode('20', 'hex')",
            &[],
        )
        .unwrap();
    assert!(matches!(
        read.local_preview_rerun_link(),
        Err(Error::Invariant)
    ));
    assert!(matches!(
        read.verify_local_preview_linked_resume(&plan.parent_revision),
        Err(Error::Invariant)
    ));
    admin
        .execute(
            "UPDATE flow_native_v1.preview_rerun_link SET plan = $1",
            &[&bytes],
        )
        .unwrap();
    admin.execute(
        "UPDATE flow_native_v1.invocation SET ordinary_retry_delay_ms = 101 WHERE task = 'consumer'",
        &[],
    ).unwrap();
    assert!(matches!(
        read.local_preview_rerun_link(),
        Err(Error::Invariant)
    ));
    assert!(matches!(
        read.verify_local_preview_linked_resume(&plan.parent_revision),
        Err(Error::Invariant)
    ));

    // Activation is also blocked if an operator already staged the copy.
    admin
        .execute("UPDATE flow_native_v1.deployment SET active = false", &[])
        .unwrap();
    assert!(matches!(
        read.verify_local_preview_linked_resume(&plan.parent_revision),
        Err(Error::UnsupportedFormat)
    ));
    let fresh = Deployment {
        namespace: NAMESPACE.into(),
        incarnation: "fixture-activation".into(),
    };
    assert!(matches!(
        PostgresTasks::validate_restore(&mut admin, &identity),
        Err(Error::UnsupportedFormat)
    ));
    assert!(matches!(
        PostgresTasks::activate_restore(&mut admin, &identity, &fresh),
        Err(Error::UnsupportedFormat)
    ));

    // Repair the intentionally modified pin; an intact inactive linked
    // preview must validate through its dedicated restore path.
    admin.execute(
        "UPDATE flow_native_v1.invocation SET ordinary_retry_delay_ms = 100 WHERE task = 'consumer'",
        &[],
    ).unwrap();
    #[cfg(target_os = "linux")]
    assert_eq!(
        PostgresTasks::validate_local_preview_restore(&mut admin, &identity.incarnation, None)
            .unwrap(),
        identity
    );

    for damage in [
        "DELETE FROM flow_native_v1.preview_rerun_link",
        "DROP TABLE flow_native_v1.preview_rerun_link",
    ] {
        admin.batch_execute(damage).unwrap();
        assert!(matches!(
            PostgresTasks::inspect_local_preview(&mut admin),
            Err(Error::Invariant)
        ));
        assert!(matches!(
            PostgresTasks::validate_restore(&mut admin, &identity),
            Err(Error::Invariant)
        ));
        assert!(matches!(
            PostgresTasks::activate_restore(&mut admin, &identity, &fresh),
            Err(Error::Invariant)
        ));
        #[cfg(target_os = "linux")]
        for command in [
            PostgresTasks::validate_local_preview_restore,
            PostgresTasks::activate_local_preview_restore,
        ] {
            assert!(matches!(
                command(&mut admin, &identity.incarnation, None),
                Err(Error::Invariant)
            ));
        }
        assert!(
            !admin
                .query_one("SELECT active FROM flow_native_v1.deployment", &[])
                .unwrap()
                .get::<_, bool>(0)
        );
        if damage.starts_with("DELETE") {
            admin
                .execute(
                    "INSERT INTO flow_native_v1.preview_rerun_link (plan) VALUES ($1)",
                    &[&bytes],
                )
                .unwrap();
        }
    }
}
