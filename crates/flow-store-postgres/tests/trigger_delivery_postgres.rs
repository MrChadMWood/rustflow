use std::{
    process::{self, Command},
    thread,
    time::{Duration, Instant},
};

use flow_model::native_task::{Deployment, MAX_DISCOVERY_PAGE, Rejection, TaskCommands};
use flow_store_postgres::{Error, PostgresTasks, TriggerEvaluation, TriggerRequest, TriggerRun};
use postgres::{Client, Config, NoTls};

const HIGH: &str = "z-crash";
const LOW: &str = "a-late";
const CRASH_CHILD: &str = "RUSTFLOW_TEST_POSTGRES_TRIGGER_DELIVERY_CHILD";
const EXIT_AFTER_CREATE: i32 = 86;

fn deployment() -> Deployment {
    Deployment {
        namespace: "trigger-delivery-test".into(),
        incarnation: "trigger-delivery-fixture-v1".into(),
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

fn backend_pid(client: &mut Client) -> i32 {
    client
        .query_one("SELECT pg_backend_pid()", &[])
        .unwrap()
        .get(0)
}

fn wait_for_blocker(observer: &mut Client, pid: i32, expected: i32) {
    let start = Instant::now();
    loop {
        let blockers: Vec<i32> = observer
            .query_one("SELECT pg_blocking_pids($1)", &[&pid])
            .unwrap()
            .get(0);
        if blockers.contains(&expected) {
            return;
        }
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "backend {pid} never waited for {expected}; last blockers: {blockers:?}"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

fn dispatcher() -> (i32, PostgresTasks) {
    let mut client = session();
    let pid = backend_pid(&mut client);
    (pid, PostgresTasks::attach(client, deployment()).unwrap())
}

fn request(payload: &[u8]) -> TriggerRequest {
    TriggerRequest {
        key: "work".into(),
        payload: payload.into(),
    }
}

fn evaluation(trigger: &str, revision: i64, request: &TriggerRequest) -> TriggerEvaluation {
    TriggerEvaluation {
        trigger: trigger.into(),
        id: format!("evaluation-{revision}"),
        expected_revision: revision,
        next_cursor: vec![],
        requests: vec![request.clone()],
    }
}

fn high_request() -> TriggerRequest {
    request(b"x\0y\xff")
}

#[test]
#[ignore = "helper subprocess of trigger_delivery_races_and_recovers_after_dispatcher_exit"]
fn subprocess_exits_after_create_before_ack() {
    if std::env::var_os(CRASH_CHILD).is_none() {
        return;
    }
    let (_, store) = dispatcher();
    let pending = store.pending_trigger_requests(1).unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].trigger, HIGH);
    assert_eq!(pending[0].request, high_request());
    store
        .create_or_get_trigger_run(&pending[0].trigger, &pending[0].request)
        .unwrap();
    // Lose the response to the dispatcher that will recover. Do not run
    // destructors (including closing the PostgreSQL session gracefully).
    process::exit(EXIT_AFTER_CREATE);
}

#[test]
#[ignore = "disposable PostgreSQL database required; run tools/test-native-postgres.sh"]
fn trigger_delivery_races_and_recovers_after_dispatcher_exit() {
    let mut admin = session();
    PostgresTasks::initialize(&mut admin, &deployment()).unwrap();
    let admin_pid = backend_pid(&mut admin);
    let mut observer = session();
    let (_, store) = dispatcher();
    let sensor_trigger = "ordered-merge-sensor-v1:fixture";
    let reserved = TriggerRequest {
        key: "ordered-merge-input-v1:fixture".into(),
        payload: b"typed handoff".to_vec(),
    };
    for (trigger, intent) in [(sensor_trigger, high_request()), (HIGH, reserved)] {
        assert!(matches!(
            store.accept_trigger_evaluation(&evaluation(trigger, 0, &intent)),
            Err(Error::Rejected(Rejection::Invalid))
        ));
        assert!(matches!(
            store.create_or_get_trigger_run(trigger, &intent),
            Err(Error::Rejected(Rejection::Conflict))
        ));
        assert_eq!(store.trigger_cursor(trigger).unwrap().revision, 0);
        assert!(
            store
                .lookup_trigger_run(trigger, &intent.key)
                .unwrap()
                .is_none()
        );
    }
    let high = TriggerRun {
        id:
            "trigger-run-v1:sha256:6ead320e885d6a25675a5ad2116bda8ed2b3254653d84045c3d32db5a9b202fe"
                .into(),
        trigger: HIGH.into(),
        request: high_request(),
    };
    let low = TriggerRun {
        id:
            "trigger-run-v1:sha256:223920882e79175d9f85b72e8ccfd82b38237f2c9dfa359e2a0da45ef00f56a2"
                .into(),
        trigger: LOW.into(),
        request: request(b"late\0\xfe"),
    };
    let wrong_bytes = request(b"x\0y\xfe");

    assert!(matches!(
        store.create_or_get_trigger_run(HIGH, &high.request),
        Err(Error::Rejected(Rejection::Stale))
    ));
    store
        .accept_trigger_evaluation(&evaluation(HIGH, 0, &high.request))
        .unwrap();
    assert!(matches!(
        store.acknowledge_trigger_request(&high),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        store.create_or_get_trigger_run(HIGH, &wrong_bytes),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert_eq!(store.lookup_trigger_run(HIGH, "work").unwrap(), None);
    drop(store);

    let child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "subprocess_exits_after_create_before_ack",
        ])
        .env(CRASH_CHILD, "1")
        .output()
        .unwrap();
    assert_eq!(child.status.code(), Some(EXIT_AFTER_CREATE), "{child:?}");

    // Hold the lower key after all its intent writes have happened, but
    // before its evaluation commits. Acknowledge the higher key first.
    admin.batch_execute(
        "CREATE FUNCTION flow_native_v1.test_delivery_gate() RETURNS trigger LANGUAGE plpgsql AS $$
           BEGIN
             PERFORM pg_advisory_xact_lock(48125);
             RETURN NULL;
           END;
         $$;
         CREATE TRIGGER test_gate_late_intent AFTER UPDATE OF revision ON flow_native_v1.trigger_head
           FOR EACH ROW WHEN (NEW.trigger_key = 'a-late')
           EXECUTE FUNCTION flow_native_v1.test_delivery_gate();",
    ).unwrap();
    let (accept_pid, acceptor) = dispatcher();
    let late_evaluation = evaluation(LOW, 0, &low.request);
    let mut gate = admin.transaction().unwrap();
    gate.query_one("SELECT pg_advisory_xact_lock(48125)", &[])
        .unwrap();
    let accepting = thread::spawn(move || acceptor.accept_trigger_evaluation(&late_evaluation));
    wait_for_blocker(&mut observer, accept_pid, admin_pid);

    let (_, recovery) = dispatcher();
    let pending = recovery.pending_trigger_requests(1).unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].trigger, HIGH);
    assert_eq!(pending[0].request, high.request);
    let recovered = recovery.lookup_trigger_run(HIGH, "work").unwrap().unwrap();
    assert_eq!(recovered, high);
    assert_eq!(
        recovery
            .create_or_get_trigger_run(&pending[0].trigger, &pending[0].request)
            .unwrap(),
        recovered
    );
    for forged in [
        TriggerRun {
            id: low.id.clone(),
            ..high.clone()
        },
        TriggerRun {
            request: wrong_bytes.clone(),
            ..high.clone()
        },
    ] {
        assert!(matches!(
            recovery.acknowledge_trigger_request(&forged),
            Err(Error::Rejected(Rejection::Conflict))
        ));
    }
    assert_eq!(
        recovery
            .pending_trigger_requests(MAX_DISCOVERY_PAGE)
            .unwrap(),
        pending
    );
    recovery.acknowledge_trigger_request(&recovered).unwrap();
    assert!(recovery.pending_trigger_requests(1).unwrap().is_empty());
    gate.commit().unwrap();
    assert_eq!(accepting.join().unwrap().unwrap().revision, 1);
    drop(recovery);

    // Both dispatchers must independently find the late, lower key even
    // though delivery of the higher key has already been acknowledged.
    let (left_pid, left) = dispatcher();
    let (right_pid, right) = dispatcher();
    assert_eq!(left.lookup_trigger_run(LOW, "work").unwrap(), None);
    let one_request = |store: &PostgresTasks| {
        let mut page = store.pending_trigger_requests(1).unwrap();
        assert_eq!(page.len(), 1);
        let intent = page.pop().unwrap();
        assert_eq!(intent.trigger, LOW);
        assert_eq!(intent.request, low.request);
        intent
    };
    let left_intent = one_request(&left);
    let right_intent = one_request(&right);

    admin
        .batch_execute(
            "CREATE TRIGGER test_gate_run_create AFTER INSERT ON flow_native_v1.trigger_logical_run
           FOR EACH ROW EXECUTE FUNCTION flow_native_v1.test_delivery_gate();",
        )
        .unwrap();
    let mut gate = admin.transaction().unwrap();
    gate.query_one("SELECT pg_advisory_xact_lock(48125)", &[])
        .unwrap();
    let creating = thread::spawn(move || {
        left.create_or_get_trigger_run(&left_intent.trigger, &left_intent.request)
    });
    wait_for_blocker(&mut observer, left_pid, admin_pid);
    let replaying = thread::spawn(move || {
        right.create_or_get_trigger_run(&right_intent.trigger, &right_intent.request)
    });
    wait_for_blocker(&mut observer, right_pid, left_pid);
    let (_, fresh) = dispatcher();
    assert_eq!(fresh.lookup_trigger_run(LOW, "work").unwrap(), None);
    one_request(&fresh);
    gate.commit().unwrap();
    assert_eq!(creating.join().unwrap().unwrap(), low);
    assert_eq!(replaying.join().unwrap().unwrap(), low);

    assert_eq!(
        fresh.lookup_trigger_run(LOW, "work").unwrap(),
        Some(low.clone())
    );
    assert_eq!(one_request(&fresh).request, low.request);
    fresh.acknowledge_trigger_request(&high).unwrap();
    assert_eq!(one_request(&fresh).request, low.request);
    fresh.acknowledge_trigger_request(&low).unwrap();
    fresh
        .accept_trigger_evaluation(&evaluation(HIGH, 1, &high.request))
        .unwrap();
    assert!(fresh.pending_trigger_requests(1).unwrap().is_empty());
    assert!(matches!(
        fresh.create_or_get_trigger_run(HIGH, &wrong_bytes),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert_eq!(fresh.lookup_trigger_run(HIGH, "work").unwrap(), Some(high));
    for limit in [0, MAX_DISCOVERY_PAGE + 1] {
        assert!(matches!(
            fresh.pending_trigger_requests(limit),
            Err(Error::Rejected(Rejection::Invalid))
        ));
    }

    // Count all invocations, not just ready ones: logical delivery never
    // submits tasks, and a lost response or race never adds another run.
    let counts = observer
        .query_one(
            "SELECT (SELECT count(*) FROM flow_native_v1.trigger_logical_run),
                (SELECT count(*) FROM flow_native_v1.invocation)",
            &[],
        )
        .unwrap();
    assert_eq!((counts.get::<_, i64>(0), counts.get::<_, i64>(1)), (2, 0));
    assert!(fresh.ready(None, 1).unwrap().ready.is_empty());
}
