use std::{sync::Barrier, thread, time::Duration};

use flow_model::{
    identity::blob_digest,
    native_task::{
        Admission, Completion, Deployment, Invocation, InvocationId, LossPolicy, OutcomeStatus,
        Recovery, Rejection, TaskCommands,
    },
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::native_task::local_preview::{
    MAX_TASKS, NAMESPACE, RUN, TaskSnapshot, TaskState, failed_outcome, output_contract,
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

fn call<T>(result: Result<T, Error>) -> T {
    match result {
        // These are public SQL/schema fixture data, not connection config.
        Err(Error::Database(err)) => panic!("fixture query failed: {:?}", err.as_db_error()),
        result => result.unwrap(),
    }
}

fn task(name: &str) -> Invocation {
    let revision = blob_digest(b"test local preview definition");
    Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.clone(),
            task: name.into(),
        },
        definition: revision,
        inputs: blob_digest(name.as_bytes()),
        output_contract: output_contract(),
        loss_policy: LossPolicy::Hold,
    }
}

fn succeed(store: &mut PostgresTasks, admitted: Admission, value: ReturnValue) -> ResultBundle {
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(value),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    call(store.complete_bundle(
        &Completion {
            commit: format!("local:{}", admitted.fence.attempt),
            fence: admitted.fence,
            status: OutcomeStatus::Succeeded,
            outcome: bundle.outcome_digest(),
        },
        &bundle,
    ));
    bundle
}

fn state<'a>(tasks: &'a [TaskSnapshot], name: &str) -> &'a TaskState {
    &tasks.iter().find(|task| task.name == name).unwrap().state
}

#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database"]
fn local_preview_exact_reopen_and_retained_evidence() {
    let url = &std::env::var("RUSTFLOW_TEST_POSTGRES_PREVIEW").expect("fresh fixture config");
    let mut admin = connect(url);
    assert!(matches!(
        PostgresTasks::open_local_preview(connect(url)),
        Err(Error::UnsupportedFormat)
    ));

    // Competing fresh starts must not adopt the winner or change its identity.
    let barrier = Barrier::new(2);
    let [first, second] = thread::scope(|s| {
        let start = || {
            let client = connect(url);
            barrier.wait();
            PostgresTasks::initialize_local_preview(client)
        };
        let first = s.spawn(start);
        let second = s.spawn(start);
        [first.join().unwrap(), second.join().unwrap()]
    });
    let mut first = match (first, second) {
        (Ok(store), Err(_)) | (Err(_), Ok(store)) => store,
        _ => panic!("exactly one fresh initializer may succeed"),
    };
    assert_eq!(first.deployment().namespace, NAMESPACE);
    let is_v4: bool = admin.query_one(
        "SELECT $1::text ~ '^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$'",
        &[&first.deployment().incarnation],
    ).unwrap().get(0);
    assert!(is_v4);
    assert!(matches!(
        PostgresTasks::initialize_local_preview(connect(url)),
        Err(Error::UnsupportedFormat)
    ));

    let mut second = call(PostgresTasks::open_local_preview(connect(url)));
    assert_eq!(first.deployment(), second.deployment());
    assert!(!call(second.local_preview_has_work()));
    assert!(matches!(
        second.local_preview_snapshot(),
        Err(Error::Invariant)
    ));
    let one = call(first.register_worker("fixture-one"));
    let two = call(second.register_worker("fixture-two"));
    assert_ne!(one, two);
    let root = task("root");
    let dependent = task("dependent");
    let fail = task("fail");
    let blocked = task("blocked");
    let lost = task("lost");
    for invocation in [&root, &fail, &lost] {
        call(first.submit(invocation));
    }
    call(first.submit_after(&dependent, None, std::slice::from_ref(&root.id.task)));
    call(first.submit_after(&blocked, None, std::slice::from_ref(&fail.id.task)));
    let mut read = connect(url);
    read.batch_execute("SET default_transaction_read_only = on")
        .unwrap();
    let read = call(PostgresTasks::open_local_preview(read));
    assert!(call(read.local_preview_has_work()));
    assert!(call(second.claim(&dependent.id, &two, 60000)).is_none());
    let admitted = call(first.claim(&root.id, &one, 60000)).unwrap();
    assert!(call(second.claim(&root.id, &two, 60000)).is_none());
    let root_bundle = succeed(&mut first, admitted, ReturnValue::Bool(false));
    let admitted = call(second.claim(&dependent.id, &two, 60000)).unwrap();
    assert_eq!(admitted.predecessors.len(), 1);
    assert_eq!(admitted.predecessors[0].task, "root");
    assert_eq!(
        admitted.predecessors[0].outcome,
        root_bundle.outcome_digest()
    );
    let dependent_bundle = succeed(&mut second, admitted, ReturnValue::Null);
    let admitted = call(first.claim(&fail.id, &one, 60000)).unwrap();
    call(first.complete(&Completion {
        commit: format!("local:{}", admitted.fence.attempt),
        fence: admitted.fence,
        status: OutcomeStatus::Failed,
        outcome: failed_outcome(),
    }));
    call(second.claim(&lost.id, &two, 60000)).unwrap();
    assert!(call(read.local_preview_has_work()));
    assert!(matches!(
        state(&call(read.local_preview_snapshot()), "lost"),
        TaskState::InFlight
    ));

    // Advance only this fixture's persisted deadline, without waiting for a clock race.
    admin
        .execute(
            "UPDATE flow_native_v1.attempt SET deadline_ms = 1 WHERE task = 'lost'",
            &[],
        )
        .unwrap();
    drop(second);
    assert!(!call(read.local_preview_has_work()));
    assert!(matches!(
        state(&call(read.local_preview_snapshot()), "lost"),
        TaskState::Held
    ));
    let retained_state: String = admin
        .query_one(
            "SELECT state FROM flow_native_v1.attempt WHERE task = 'lost'",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(retained_state, "active");
    assert_eq!(call(first.recover_expired(&lost.id)), Recovery::Held);
    drop(first);

    // A source-free read uses MVCC: even a row-level writer lock neither
    // blocks inspection nor permits it to change or grant work.
    let mut lock = admin.transaction().unwrap();
    lock.query_one("SELECT 1 FROM flow_native_v1.deployment FOR UPDATE", &[])
        .unwrap();
    lock.query_one(
        "SELECT 1 FROM flow_native_v1.invocation WHERE task = 'root' FOR UPDATE",
        &[],
    )
    .unwrap();
    let rows = call(read.local_preview_snapshot());
    lock.rollback().unwrap();
    assert_eq!(rows.len(), 5);
    for (name, owner, expected) in [
        ("root", &one, root_bundle),
        ("dependent", &two, dependent_bundle),
    ] {
        let TaskState::Succeeded { worker, bundle } = state(&rows, name) else {
            panic!("missing accepted {name}")
        };
        assert_eq!(worker, owner);
        assert_eq!(bundle.canonical_bytes(), expected.canonical_bytes());
    }
    assert!(matches!(state(&rows, "fail"), TaskState::Failed {worker} if worker == &one));
    assert!(matches!(state(&rows, "blocked"), TaskState::Queued));
    assert!(matches!(state(&rows, "lost"), TaskState::Held));

    let failure = failed_outcome();
    for (damage, repair, value) in [
        (
            "UPDATE flow_native_v1.invocation SET inputs = 'not-a-pin' WHERE task = 'root'",
            "UPDATE flow_native_v1.invocation SET inputs = $1 WHERE task = 'root'",
            Some(root.inputs.as_str()),
        ),
        (
            "UPDATE flow_native_v1.invocation SET definition = inputs WHERE task = 'root'",
            "UPDATE flow_native_v1.invocation SET definition = revision WHERE task = 'root'",
            None,
        ),
        (
            "UPDATE flow_native_v1.invocation SET retry_safe = true WHERE task = 'root'",
            "UPDATE flow_native_v1.invocation SET retry_safe = false WHERE task = 'root'",
            None,
        ),
        (
            "UPDATE flow_native_v1.attempt SET dispatch_gate = 'authorized' WHERE task = 'root'",
            "UPDATE flow_native_v1.attempt SET dispatch_gate = NULL WHERE task = 'root'",
            None,
        ),
        (
            "UPDATE flow_native_v1.acceptance SET bundle = bundle || decode('20','hex') WHERE task = 'root'",
            "UPDATE flow_native_v1.acceptance SET bundle = substring(bundle FOR octet_length(bundle)-1) WHERE task = 'root'",
            None,
        ),
        (
            "UPDATE flow_native_v1.acceptance SET outcome = repeat('a', 64) WHERE task = 'fail'",
            "UPDATE flow_native_v1.acceptance SET outcome = $1 WHERE task = 'fail'",
            Some(failure.as_str()),
        ),
    ] {
        admin.execute(damage, &[]).unwrap();
        assert!(
            matches!(read.local_preview_snapshot(), Err(Error::Invariant)),
            "{damage}"
        );
        assert!(
            matches!(read.local_preview_has_work(), Err(Error::Invariant)),
            "{damage}"
        );
        if let Some(value) = value {
            admin.execute(repair, &[&value]).unwrap();
        } else {
            admin.execute(repair, &[]).unwrap();
        }
        assert!(!call(read.local_preview_has_work()));
    }

    let mut writer = call(PostgresTasks::open_local_preview(connect(url)));
    for extra in 0..=MAX_TASKS - 5 {
        call(writer.submit(&task(&format!("extra_{extra}"))));
    }
    assert!(matches!(
        read.local_preview_snapshot(),
        Err(Error::Invariant)
    ));

    admin.batch_execute(
        "INSERT INTO flow_native_v1.deployment_incarnation (id) VALUES ('unexpected-incarnation');
         UPDATE flow_native_v1.deployment SET incarnation = 'unexpected-incarnation';",
    ).unwrap();
    assert!(matches!(
        read.local_preview_snapshot(),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    assert!(matches!(
        PostgresTasks::open_local_preview(connect(url)),
        Err(Error::UnsupportedFormat)
    ));
}

#[test]
#[ignore = "requires a second dedicated fresh disposable PostgreSQL 16+ database"]
fn local_preview_refuses_existing_native_namespace_without_repurposing() {
    let url = &std::env::var("RUSTFLOW_TEST_POSTGRES_PREVIEW_OTHER")
        .expect("second fresh fixture config");
    let mut admin = connect(url);
    // Even matching namespace and native schema are not proof of preview initialization.
    let other = Deployment {
        namespace: NAMESPACE.into(),
        incarnation: "general-native".into(),
    };
    call(PostgresTasks::initialize(&mut admin, &other));
    assert!(matches!(
        PostgresTasks::initialize_local_preview(connect(url)),
        Err(Error::UnsupportedFormat)
    ));
    assert!(matches!(
        PostgresTasks::open_local_preview(connect(url)),
        Err(Error::UnsupportedFormat)
    ));
    assert_eq!(
        call(PostgresTasks::attach(connect(url), other.clone())).deployment(),
        &other
    );
    let no_marker: bool = admin
        .query_one(
            "SELECT to_regclass('flow_native_v1.local_preview_v1') IS NULL",
            &[],
        )
        .unwrap()
        .get(0);
    assert!(no_marker);
}
