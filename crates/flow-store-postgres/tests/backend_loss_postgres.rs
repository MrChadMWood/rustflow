use std::{
    thread,
    time::{Duration, Instant},
};

use flow_model::identity::blob_digest;
use flow_model::native_task::{
    Deployment, Invocation, InvocationId, LossPolicy, Recovery, Rejection, TaskCommands,
};
use flow_runtime::native_worker::{RunError, run_ordinary};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Config, NoTls};

fn invocation(task: &str, loss_policy: LossPolicy) -> Invocation {
    Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "revision".into(),
            task: task.into(),
        },
        definition: blob_digest(task.as_bytes()),
        inputs: blob_digest(b"pinned input"),
        output_contract: blob_digest(b"ordinary"),
        loss_policy,
    }
}

#[test]
#[ignore = "disposable PostgreSQL database required; run tools/test-native-postgres.sh"]
fn lost_worker_session_cannot_publish_or_dispatch_again() {
    let mut config: Config = std::env::var("RUSTFLOW_TEST_POSTGRES")
        .unwrap()
        .parse()
        .unwrap();
    config
        .connect_timeout(Duration::from_secs(5))
        .options("-c statement_timeout=10000");
    let connect = || config.connect(NoTls).unwrap();
    let deployment = Deployment {
        namespace: "backend-loss".into(),
        incarnation: "first".into(),
    };
    let mut admin = connect();
    PostgresTasks::initialize(&mut admin, &deployment).unwrap();

    let mut doomed = connect();
    let pid: i32 = doomed
        .query_one("SELECT pg_backend_pid()", &[])
        .unwrap()
        .get(0);
    let mut doomed = PostgresTasks::attach(doomed, deployment.clone()).unwrap();
    let owner = doomed.register_worker("owner").unwrap();
    let held = invocation("uncertain", LossPolicy::Hold);
    let safe = invocation("independent", LossPolicy::RetrySafe);
    doomed.submit(&held).unwrap();
    doomed.submit(&safe).unwrap();

    // Admission has committed and the callback is already executing when the
    // database drops this worker's real transport before completion starts.
    let error = run_ordinary(
        &mut doomed,
        &held.id,
        &owner,
        1_000,
        |_| {
            let gone: bool = admin
                .query_one("SELECT pg_terminate_backend($1, 5000)", &[&pid])
                .unwrap()
                .get(0);
            assert!(gone);
            false
        },
        |_| Ok::<_, ()>(b"false".to_vec()),
    )
    .unwrap_err();
    let RunError::Complete {
        request,
        source: Error::Database(_),
    } = error
    else {
        panic!("expected an unconfirmed completion on a lost session, got {error:?}");
    };
    let second_error = run_ordinary(
        &mut doomed,
        &safe.id,
        &owner,
        60_000,
        |_| panic!("task must not dispatch without confirmed admission"),
        |_: &bool| -> Result<Vec<u8>, ()> { unreachable!() },
    )
    .unwrap_err();
    assert!(matches!(second_error, RunError::Claim(Error::Database(_))));

    let mut healthy = PostgresTasks::attach(connect(), deployment).unwrap();
    assert!(healthy.lookup(&request.commit).unwrap().is_none());
    assert!(healthy.pending_outcomes(1).unwrap().is_empty());
    let unchanged = admin
        .query_one(
            "SELECT state, epoch FROM flow_native_v1.invocation
             WHERE (run, revision, task) = ($1, $2, $3)",
            &[&safe.id.run, &safe.id.revision, &safe.id.task],
        )
        .unwrap();
    assert_eq!(unchanged.get::<_, String>(0), "ready");
    assert_eq!(unchanged.get::<_, i64>(1), 0);
    let other = healthy.register_worker("other").unwrap();
    // A replacement discovers the lease on the server clock without a hint or
    // fixture edit to the stored deadline. Loss does not authorize repetition.
    let until = Instant::now() + Duration::from_secs(5);
    let expired = loop {
        if let Some(id) = healthy.expired(1).unwrap().pop() {
            break id;
        }
        assert!(Instant::now() < until, "the real lease did not expire");
        thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(expired, held.id);
    assert_eq!(healthy.recover_expired(&expired).unwrap(), Recovery::Held);
    assert!(healthy.claim(&held.id, &other, 60_000).unwrap().is_none());
    assert!(matches!(
        healthy.complete(&request),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert_eq!(healthy.lookup(&request.commit).unwrap(), None);
    let accepted = run_ordinary(
        &mut healthy,
        &safe.id,
        &other,
        60_000,
        |_| false,
        |_| Ok::<_, ()>(b"false".to_vec()),
    )
    .unwrap()
    .unwrap();
    assert!(!accepted.value);
    assert_eq!(accepted.receipt.completion.fence.epoch, 1);
    assert_eq!(
        healthy.pending_outcomes(1).unwrap(),
        [accepted.receipt.completion.commit]
    );
}
