use flow_model::identity::blob_digest;
use flow_model::native_task::{
    Deployment, Invocation, InvocationId, LossPolicy, Recovery, TaskCommands,
};
use flow_runtime::native_worker::{RunError, run_ordinary};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, NoTls};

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
    let url = std::env::var("RUSTFLOW_TEST_POSTGRES").unwrap();
    let connect = || Client::connect(&url, NoTls).unwrap();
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
        60_000,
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
    let other = healthy.register_worker("other").unwrap();
    // Force eligibility by changing only the fixture's persisted deadline.
    admin
        .execute(
            "UPDATE flow_native_v1.attempt SET deadline_ms = 0 WHERE id = $1",
            &[&request.fence.attempt],
        )
        .unwrap();
    assert_eq!(healthy.recover_expired(&held.id).unwrap(), Recovery::Held);
    assert!(healthy.claim(&held.id, &other, 60_000).unwrap().is_none());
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
    assert_eq!(
        healthy.pending_outcomes(1).unwrap(),
        [accepted.receipt.completion.commit]
    );
}
