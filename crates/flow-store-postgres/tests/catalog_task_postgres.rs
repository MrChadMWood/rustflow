use std::{
    collections::{BTreeMap, BTreeSet},
    thread,
    time::{Duration, Instant},
};

use flow_core::worker_policy::{DefinitionRevision, WorkerFacts};
use flow_model::native_task::{
    Completion, Deployment, LossPolicy, OutcomeStatus, Rejection, TaskCommands, trigger_run_id,
};
use flow_store_postgres::{
    CatalogTaskCut, Error, PolicySnapshot, PostgresTasks, TaskPlacement, TriggerEvaluation,
    TriggerRequest, TriggerRun,
};
use postgres::{Client, Config, NoTls};

fn deployment() -> Deployment {
    Deployment {
        namespace: "catalog-task-test".into(),
        incarnation: "catalog-task-fixture-v1".into(),
    }
}

fn session() -> Client {
    let mut profile: Config = std::env::var("RUSTFLOW_TEST_POSTGRES")
        .expect("fresh disposable PostgreSQL database required")
        .parse()
        .expect("PostgreSQL fixture profile");
    profile.connect_timeout(Duration::from_secs(5));
    profile.options("-c statement_timeout=15000 -c idle_in_transaction_session_timeout=20000");
    profile.connect(NoTls).expect("connect to fixture")
}

fn pid(client: &mut Client) -> i32 {
    client
        .query_one("SELECT pg_backend_pid()", &[])
        .unwrap()
        .get(0)
}

fn dispatcher() -> (i32, PostgresTasks) {
    let mut client = session();
    (
        pid(&mut client),
        PostgresTasks::attach(client, deployment()).unwrap(),
    )
}

fn wait_blocked(observer: &mut Client, waiter: i32, blocker: i32) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if observer
            .query_one(
                "SELECT $2 = ANY(pg_blocking_pids($1))",
                &[&waiter, &blocker],
            )
            .unwrap()
            .get(0)
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "backend {waiter} did not wait on {blocker}"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

fn digest(pin: char) -> String {
    format!("sha256:{}", pin.to_string().repeat(64))
}

#[test]
#[ignore = "disposable PostgreSQL database required; run tools/test-native-postgres.sh"]
fn exact_catalog_task_waits_then_replays_under_intent_lock() {
    let mut admin = session();
    PostgresTasks::initialize(&mut admin, &deployment()).unwrap();
    let admin_pid = pid(&mut admin);
    let mut observer = session();
    let (_, mut store) = dispatcher();
    let pinned = CatalogTaskCut {
        task: "load".into(),
        definition: digest('a'),
        inputs: digest('b'),
        output_contract: digest('c'),
    };
    let other_cut = CatalogTaskCut {
        inputs: digest('d'),
        ..pinned.clone()
    };
    let request = TriggerRequest::for_catalog_task("a-pinned", &pinned).unwrap();
    let other_request = TriggerRequest::for_catalog_task("b-independent", &other_cut).unwrap();
    let trigger = "sensor";
    store
        .accept_trigger_evaluation(&TriggerEvaluation {
            trigger: trigger.into(),
            id: "evaluation".into(),
            expected_revision: 0,
            next_cursor: vec![1],
            requests: vec![request.clone(), other_request.clone()],
        })
        .unwrap();
    let fabricated = TriggerRun {
        id: trigger_run_id(&deployment().namespace, trigger, &request.key).unwrap(),
        trigger: trigger.into(),
        request: request.clone(),
    };
    assert!(matches!(
        store.plan_catalog_trigger_task(&fabricated),
        Err(Error::Rejected(Rejection::Stale))
    ));
    let run = store.create_or_get_trigger_run(trigger, &request).unwrap();
    assert_eq!(run, fabricated);
    let expected = pinned.invocation(&run.id).unwrap();
    assert_eq!(expected.loss_policy, LossPolicy::Hold);
    let other = store
        .create_or_get_trigger_run(trigger, &other_request)
        .unwrap();
    let expected_other = other_cut.invocation(&other.id).unwrap();
    assert_eq!(
        store.publish_catalog_task_cut(&other_cut).unwrap(),
        expected_other.id.revision
    );

    assert_eq!(store.plan_catalog_trigger_task(&run).unwrap(), None);
    assert!(matches!(
        store.acknowledge_trigger_request(&run),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert!(store.ready(None, 10).unwrap().ready.is_empty());
    let placement = TaskPlacement {
        runtime: None,
        task: pinned.task.clone(),
        capabilities: BTreeSet::new(),
    };
    for submission in [
        store.submit(&expected),
        store.submit_placed(&expected, &placement),
        store.submit_after(&expected, Some(&placement), &[]),
    ] {
        assert!(matches!(
            submission,
            Err(Error::Rejected(Rejection::Invalid))
        ));
    }
    for forged in [
        TriggerRun {
            id: other.id.clone(),
            ..run.clone()
        },
        TriggerRun {
            request: TriggerRequest::for_catalog_task(&request.key, &other_cut).unwrap(),
            ..run.clone()
        },
    ] {
        assert!(matches!(
            store.plan_catalog_trigger_task(&forged),
            Err(Error::Rejected(Rejection::Conflict))
        ));
        assert!(matches!(
            store.acknowledge_trigger_request(&forged),
            Err(Error::Rejected(Rejection::Conflict))
        ));
    }
    assert_eq!(store.pending_trigger_requests(10).unwrap().len(), 2);
    assert!(store.ready(None, 10).unwrap().ready.is_empty());
    drop(store);

    // A new dispatcher recovers the same pending run after catalog lag.
    let (_, mut store) = dispatcher();
    assert_eq!(
        store.lookup_trigger_run(trigger, &request.key).unwrap(),
        Some(run.clone())
    );
    assert_eq!(
        store.publish_catalog_task_cut(&pinned).unwrap(),
        expected.id.revision
    );
    assert_eq!(
        store.publish_catalog_task_cut(&pinned).unwrap(),
        expected.id.revision
    );
    assert!(matches!(
        store.acknowledge_trigger_request(&run),
        Err(Error::Rejected(Rejection::Stale))
    ));

    // A valid digest-shaped key does not confer authority on changed cut bytes.
    let replace_cut_inputs = |client: &mut Client, inputs: &str| {
        assert_eq!(
            client
                .execute(
                    "UPDATE flow_native_v1.catalog_task_cut SET inputs = $2 WHERE digest = $1",
                    &[&expected.id.revision, &inputs]
                )
                .unwrap(),
            1
        );
    };
    replace_cut_inputs(&mut admin, &other_cut.inputs);
    assert!(matches!(
        store.plan_catalog_trigger_task(&run),
        Err(Error::Invariant)
    ));
    assert!(matches!(
        store.publish_catalog_task_cut(&pinned),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    replace_cut_inputs(&mut admin, &pinned.inputs);

    // Stop the first planner after INSERT, before commit. The same intent's
    // replay waits, but another intent on the same trigger still makes progress.
    admin.batch_execute(
        "CREATE FUNCTION flow_native_v1.test_catalog_gate() RETURNS trigger LANGUAGE plpgsql AS $$
           BEGIN
             PERFORM pg_advisory_xact_lock(48312);
             RETURN NULL;
           END;
         $$;
         CREATE TRIGGER test_catalog_gate AFTER INSERT ON flow_native_v1.invocation
           FOR EACH ROW WHEN (NEW.inputs = 'sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb')
           EXECUTE FUNCTION flow_native_v1.test_catalog_gate();",
    ).unwrap();
    let (left_pid, left) = dispatcher();
    let (right_pid, right) = dispatcher();
    let mut gate = admin.transaction().unwrap();
    gate.query_one("SELECT pg_advisory_xact_lock(48312)", &[])
        .unwrap();
    let left_run = run.clone();
    let planning = thread::spawn(move || left.plan_catalog_trigger_task(&left_run));
    wait_blocked(&mut observer, left_pid, admin_pid);
    let right_run = run.clone();
    let replaying = thread::spawn(move || right.plan_catalog_trigger_task(&right_run));
    wait_blocked(&mut observer, right_pid, left_pid);
    assert!(store.ready(None, 10).unwrap().ready.is_empty());
    assert_eq!(
        store.plan_catalog_trigger_task(&other).unwrap(),
        Some(expected_other.clone())
    );
    store.acknowledge_trigger_request(&other).unwrap();
    assert_eq!(
        store.ready(None, 10).unwrap().ready,
        vec![expected_other.id]
    );
    let pending = store.pending_trigger_requests(10).unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].request, run.request);
    gate.commit().unwrap();
    assert_eq!(planning.join().unwrap().unwrap(), Some(expected.clone()));
    assert_eq!(replaying.join().unwrap().unwrap(), Some(expected.clone()));

    // A mismatching persisted task cannot be adopted, replayed, or acknowledged.
    let stored_placement: Vec<u8> = observer
        .query_one(
            "SELECT placement FROM flow_native_v1.invocation WHERE run = $1",
            &[&run.id],
        )
        .unwrap()
        .get(0);
    assert_eq!(stored_placement, placement.encode_for_submit().unwrap());
    let replace_placement = |client: &mut Client, bytes: Option<&[u8]>| {
        assert_eq!(
            client
                .execute(
                    "UPDATE flow_native_v1.invocation SET placement = $2 WHERE run = $1",
                    &[&run.id, &bytes]
                )
                .unwrap(),
            1
        );
    };
    replace_placement(&mut admin, None);
    assert!(matches!(
        store.plan_catalog_trigger_task(&run),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.acknowledge_trigger_request(&run),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert_eq!(store.pending_trigger_requests(10).unwrap(), pending);
    replace_placement(&mut admin, Some(&stored_placement));
    store.acknowledge_trigger_request(&run).unwrap();
    store.acknowledge_trigger_request(&run).unwrap();
    assert!(store.pending_trigger_requests(10).unwrap().is_empty());

    let worker = store.register_worker("loader").unwrap();
    store
        .activate_placement(
            None,
            &PolicySnapshot {
                tasks: BTreeSet::from([pinned.task.clone()]),
                workers: BTreeMap::from([(
                    worker.clone(),
                    WorkerFacts {
                        slot: "loader".into(),
                        supported: BTreeSet::from([DefinitionRevision {
                            task: pinned.task.clone(),
                            revision: pinned.definition.clone(),
                        }]),
                        ..WorkerFacts::default()
                    },
                )]),
                ..PolicySnapshot::default()
            },
        )
        .unwrap();
    let admission = store.claim(&expected.id, &worker, 60_000).unwrap().unwrap();
    assert_eq!(admission.invocation, expected);
    assert!(admission.predecessors.is_empty());
    let completion = Completion {
        fence: admission.fence,
        commit: "catalog-result".into(),
        status: OutcomeStatus::Succeeded,
        outcome: digest('e'),
    };
    store.complete(&completion).unwrap();
    drop(store);
    let (_, mut fresh) = dispatcher();
    assert_eq!(
        fresh.plan_catalog_trigger_task(&run).unwrap(),
        Some(expected.clone())
    );
    assert!(
        fresh
            .claim(&expected.id, &worker, 60_000)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        fresh
            .lookup(&completion.commit)
            .unwrap()
            .unwrap()
            .completion,
        completion
    );
    assert!(fresh.pending_trigger_requests(10).unwrap().is_empty());
}
