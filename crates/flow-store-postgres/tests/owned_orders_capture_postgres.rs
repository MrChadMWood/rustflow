#![cfg(target_os = "linux")]

use flow_model::{
    identity::blob_digest,
    native_task::{
        Checkpoint, Completion, Deployment, EmptyCapture, Invocation, InvocationId, LossPolicy,
        OutcomeStatus, Rejection, STOCK_ORDERS_STREAM, TaskCommands,
    },
    result_bundle::{
        Coverage, MaterializedOutputContract, OutputEvidence, ProposedOutcome, ResultBundle,
        stock_capture_landing_slot,
    },
};
use flow_store::native_artifacts::LocalArtifacts;
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, NoTls};
use std::{
    fs::{self, DirBuilder},
    os::unix::fs::DirBuilderExt,
    path::PathBuf,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL database in RUSTFLOW_TEST_POSTGRES"]
fn owned_orders_completion_requires_the_original_source_position_and_route() {
    let dsn = std::env::var("RUSTFLOW_TEST_POSTGRES").unwrap();
    let deployment = Deployment {
        namespace: "workspace:r128:71d70f8ac2ce4b4fb6d5943e26407912".into(),
        incarnation: "owned-orders-fixture".into(),
    };
    let mut client = Client::connect(&dsn, NoTls).unwrap();
    PostgresTasks::initialize(&mut client, &deployment).unwrap();
    let mut store = PostgresTasks::attach(client, deployment).unwrap();
    let worker = store.register_worker("owned-orders-fixture").unwrap();
    let capture = |revision| EmptyCapture {
        source: STOCK_ORDERS_STREAM.into(),
        expected_revision: revision,
        next_cursor: blob_digest(format!("cursor {revision}").as_bytes()),
        window: blob_digest(format!("window {revision}").as_bytes()),
        schema: blob_digest(b"orders schema"),
    };
    let dispatch =
        |store: &mut PostgresTasks, head: &Checkpoint, capture: &EmptyCapture, id: InvocationId| {
            let invocation = Invocation {
                id,
                definition: blob_digest(b"pinned orders definition"),
                inputs: PostgresTasks::owned_orders_inputs(head, capture).unwrap(),
                output_contract: capture.contract_digest().unwrap(),
                loss_policy: LossPolicy::Hold,
            };
            store.submit(&invocation).unwrap();
            let claim = store
                .claim(&invocation.id, &worker, 60_000)
                .unwrap()
                .unwrap();
            let completion = Completion {
                commit: format!("{}:accepted", invocation.id.run),
                fence: claim.fence,
                status: OutcomeStatus::Succeeded,
                outcome: capture.outcome_digest().unwrap(),
            };
            (invocation, completion)
        };

    let initial = Checkpoint::default();
    let first = capture(0);
    let (invocation, command) = dispatch(
        &mut store,
        &initial,
        &first,
        InvocationId::stock_ordinary_orders(0),
    );
    assert!(matches!(
        store.complete_empty_capture(&command, &first),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.complete(&command),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert_eq!(store.checkpoint(STOCK_ORDERS_STREAM).unwrap(), initial);
    let accepted = store
        .complete_local_owned_orders_capture(&command, &initial, &first, None, Instant::now())
        .unwrap();
    let state = store
        .read_local_owned_orders_capture(&invocation, &initial, &first)
        .unwrap();
    assert_eq!(state.accepted(), Some((&accepted, [].as_slice())));

    let next = capture(1);
    let exact = store.checkpoint(STOCK_ORDERS_STREAM).unwrap();
    let wrong = Checkpoint {
        revision: exact.revision,
        cursor: Some(blob_digest(b"crossed cursor")),
    };
    let (_, crossed) = dispatch(
        &mut store,
        &wrong,
        &next,
        InvocationId::stock_ordinary_orders(1),
    );
    assert!(matches!(
        store.complete_local_owned_orders_capture(&crossed, &wrong, &next, None, Instant::now()),
        Err(Error::Rejected(Rejection::Stale))
    ));

    // The same bytes and capture contract do not authorize the local proof
    // route for a different invocation identity.
    let namespace = store.deployment().namespace.clone();
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().canonicalize().unwrap().join(format!(
        "rustflow-owned-capture-{}-{nonce}",
        std::process::id()
    ));
    DirBuilder::new().mode(0o700).create(&path).unwrap();
    let scratch = Scratch(path);
    let cas = LocalArtifacts::initialize(&scratch.0, &namespace).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let artifact = cas
        .install(br#"[{"seq":1}]"#.as_slice(), 4096, deadline)
        .unwrap();
    let slot = stock_capture_landing_slot(STOCK_ORDERS_STREAM);
    let contract = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
    let bundle = ResultBundle::new(
        &namespace,
        ProposedOutcome::Succeeded {
            returned: None,
            checks: vec![],
            outputs: vec![OutputEvidence {
                coordinate: slot.coordinate,
                binding: slot.binding,
                coverage: Coverage::Materialized(artifact),
            }],
        },
    )
    .unwrap();
    let unrelated = Invocation {
        id: InvocationId {
            run: "unrelated".into(),
            ..InvocationId::stock_ordinary_orders(1)
        },
        definition: blob_digest(b"pinned orders definition"),
        inputs: PostgresTasks::owned_orders_inputs(&exact, &next).unwrap(),
        output_contract: contract.digest(),
        loss_policy: LossPolicy::Hold,
    };
    store
        .submit_capture_batch(&unrelated, &contract, STOCK_ORDERS_STREAM, exact.revision)
        .unwrap();
    let claim = store
        .claim(&unrelated.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    let command = Completion {
        commit: format!("{}:accepted", unrelated.id.run),
        fence: claim.fence,
        status: OutcomeStatus::Succeeded,
        outcome: next.batch_outcome_digest(&bundle.outcome_digest()).unwrap(),
    };
    assert!(
        store
            .complete_local_owned_orders_capture(
                &command,
                &exact,
                &next,
                Some((&bundle, &cas)),
                deadline
            )
            .is_err()
    );
    assert!(store.lookup(&crossed.commit).unwrap().is_none());
    assert!(store.lookup(&command.commit).unwrap().is_none());
    assert_eq!(store.checkpoint(STOCK_ORDERS_STREAM).unwrap(), exact);
}
