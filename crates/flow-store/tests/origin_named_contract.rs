//! Contract fixtures for the existing private named edge, not an origin-enabled route.
#![cfg(target_os = "linux")]

use flow_core::partition::ports::{
    Evidence, InputBinding, InvocationPorts, OutputBinding, PortPlanBasis, Requirements, Selection,
    plan, plan_new_submission,
};
use flow_model::{
    Error, Limits,
    identity::blob_digest,
    native_task::{Invocation, InvocationId, LossPolicy, Rejection, TaskCommands},
    ordinary_object::{CodecId, ObjectCodec},
    result_bundle::{
        NamedReturnBundle, NamedReturnContract, ProposedOutcome, ResultBundle, ReturnValue,
    },
    workflow::partitions::ports::{AssetSlice, PortCut, TaskOwner, TaskPort},
};
use flow_store::native_artifacts::unbounded_deadline;
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{
        CommandError, LocalNamedInput, SqliteTaskStore,
        local_preview::{NAMESPACE, RUN, output_contract},
        named_return_evidence::matches_invocation,
    },
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::Write,
    os::unix::fs::DirBuilderExt,
    path::PathBuf,
};

const LIMITS: Limits = Limits {
    bytes: 1024,
    depth: 16,
    nodes: 64,
    integer_digits: 20,
};

fn owner(revision: &str, task: &str) -> TaskOwner {
    TaskOwner::new(&format!("definition:{revision}"), task, LIMITS).unwrap()
}

fn invocation(revision: &str, task: &str, outputs: String) -> Invocation {
    Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.into(),
            task: task.into(),
        },
        definition: revision.into(),
        inputs: blob_digest(b"rustflow/local-preview/bindings/v1\0{}"),
        output_contract: outputs,
        loss_policy: LossPolicy::Hold,
    }
}

struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("m402-origin-named-{}", std::process::id()));
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path)
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

#[test]
fn planned_named_input_uses_exact_accepted_attempt_and_slot() {
    let root = Scratch::new();
    let db = root.0.join("native.sqlite");
    let mut store = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
    let cas_root = root.0.join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas_root).unwrap();
    let cas = LocalArtifacts::initialize(&cas_root, NAMESPACE).unwrap();
    let deadline = unbounded_deadline();

    // Existing private native basis only. The fixture feeds encoded JSON at
    // the attempt-owned writer seam; it does not construct an admitted origin.
    let revision = blob_digest(b"fixture-only named executable revision");
    let codec = ObjectCodec {
        id: CodecId::Json,
        version: 1,
        max_bytes: 16,
        module: None,
    };
    let contract_for = |task, codec: ObjectCodec| {
        NamedReturnContract::new(
            task,
            vec![("left".into(), codec.clone()), ("right".into(), codec)],
        )
        .unwrap()
    };
    let contract = contract_for(owner(&revision, "producer"), codec.clone());
    let producer = invocation(&revision, "producer", contract.digest());
    assert!(matches_invocation(&contract, &producer));
    let scalar_producer = invocation(&revision, "producer", output_contract());
    assert!(!matches_invocation(&contract, &scalar_producer));
    let workspace_owner = owner(&blob_digest(b"separate workspace Definition"), "producer");
    let workspace_contract = contract_for(workspace_owner, codec.clone());
    let wrong_owner = invocation(&revision, "producer", workspace_contract.digest());
    assert!(!matches_invocation(&workspace_contract, &wrong_owner));

    let right = LocalNamedInput::new("payload", &producer.id, &contract, "right").unwrap();
    let left = LocalNamedInput::new("payload", &producer.id, &contract, "left").unwrap();
    assert_ne!(right.digest(), left.digest());
    assert!(LocalNamedInput::new("payload", &producer.id, &contract, "result").is_err());
    let mut consumer = invocation(&revision, "consumer", output_contract());
    consumer.inputs = right.digest();
    let mut different_revision = consumer.clone();
    different_revision.id.revision = blob_digest(b"not the same planned submission");
    different_revision.definition = different_revision.id.revision.clone();
    assert!(
        store
            .submit_local_named_dependency(&producer, &contract, &different_revision, &right)
            .is_err()
    );
    assert!(
        store
            .submit_local_named_dependency(&scalar_producer, &contract, &consumer, &right)
            .is_err()
    );
    store
        .submit_local_named_dependency(&producer, &contract, &consumer, &right)
        .unwrap();

    let worker = store.register_worker("fixture-worker").unwrap();
    assert!(store.ready(None, 10).unwrap().ready.is_empty());
    assert!(
        store
            .claim(&producer.id, &worker, 60_000)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .claim_local_named_consumer(&consumer, &right, &worker, 60_000)
            .unwrap()
            .is_none()
    );
    let other_contract = contract_for(
        contract.task().clone(),
        ObjectCodec {
            max_bytes: 17,
            ..codec.clone()
        },
    );
    let mut other_output = producer.clone();
    other_output.output_contract = other_contract.digest();
    assert!(matches!(
        store.claim_local_named_plan(&other_output, &other_contract, &worker, 60_000),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let mut producer_attempt = store
        .claim_local_named_plan(&producer, &contract, &worker, 60_000)
        .unwrap()
        .unwrap();
    for (fd, bytes) in producer_attempt
        .writers()
        .unwrap()
        .into_iter()
        .zip([b"false".as_slice(), b"null"])
    {
        fs::File::from(fd).write_all(bytes).unwrap();
    }
    producer_attempt
        .install(
            &BTreeMap::from([("left".into(), 5), ("right".into(), 4)]),
            &cas,
            deadline,
        )
        .unwrap();
    let accepted = store
        .complete_local_named_staged(&producer_attempt, &cas, deadline)
        .unwrap();
    assert_eq!(
        &accepted.completion.fence,
        &producer_attempt.admission().fence
    );
    let (receipt, bundle) = store
        .lookup_named_bundle(&accepted.completion.commit)
        .unwrap()
        .unwrap();
    assert_eq!(receipt, accepted);

    let port = TaskPort::named_output(contract.task(), "right", LIMITS).unwrap();
    let asset = TaskPort::asset_output(contract.task(), "right", LIMITS).unwrap();
    assert!(contract.resolve_port(&bundle, &asset).is_err());
    assert!(
        contract
            .resolve_port(&bundle, &TaskPort::result(contract.task()))
            .is_err()
    );
    let (selected_codec, selected_ref) = contract.resolve_port(&bundle, &port).unwrap();
    assert_eq!(selected_codec, &codec);
    assert!(
        NamedReturnBundle::new_named(
            NAMESPACE,
            &contract,
            vec![("right".into(), selected_ref.clone())]
        )
        .is_err()
    );
    assert!(
        store
            .lookup_bundle(&receipt.completion.commit)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .materializations(&receipt.completion.commit)
            .unwrap()
            .is_empty()
    );

    assert!(matches!(
        store.claim_local_named_consumer(&consumer, &left, &worker, 60_000),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    // Fault injection in this disposable DB only: unchanged commit, outcome,
    // invocation and bundle now point to a different native attempt identity.
    let raw = rusqlite::Connection::open(&db).unwrap();
    let original = &receipt.completion.fence.attempt;
    assert_eq!(
        raw.execute(
            "UPDATE attempt SET id = 'wrong-attempt' WHERE id = ?1",
            [original]
        )
        .unwrap(),
        1
    );
    assert!(matches!(
        store.claim_local_named_consumer(&consumer, &right, &worker, 60_000),
        Err(CommandError::Format)
    ));
    assert_eq!(
        raw.query_row("SELECT count(*) FROM attempt", [], |row| row
            .get::<_, i64>(0))
            .unwrap(),
        1
    );
    assert_eq!(
        raw.execute(
            "UPDATE attempt SET id = ?1 WHERE id = 'wrong-attempt'",
            [original]
        )
        .unwrap(),
        1
    );

    let attempt = store
        .claim_local_named_consumer(&consumer, &right, &worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(
        attempt.admission().predecessors[0].commit,
        receipt.completion.commit
    );
    assert_eq!(attempt.argument(), (selected_codec, selected_ref));
    let payload: serde_json::Value = serde_json::from_slice(
        &cas.read_verified(attempt.argument().1, codec.max_bytes, deadline)
            .unwrap(),
    )
    .unwrap();
    assert!(payload.is_null(), "must not consume the false sibling");
    let output = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Integer(if payload.is_null() { 42 } else { 0 })),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let terminal = store
        .complete_local_named_consumer(&attempt, Some(&output), None)
        .unwrap();
    let link: Vec<u8> = raw
        .query_row(
            "SELECT named_input FROM accepted WHERE commit_id = ?1",
            [&terminal.completion.commit],
            |row| row.get(0),
        )
        .unwrap();
    let link: serde_json::Value = serde_json::from_slice(&link).unwrap();
    assert_eq!(link["producer"], serde_json::json!(receipt));
    assert_eq!(link["consumer"], serde_json::json!(terminal.completion));
    assert_eq!(link["port"], serde_json::json!(port));
    assert_eq!(link["reference"], selected_ref.to_value());
    assert_eq!(link["input"], right.digest());
    // Replay authenticates the retained native link, not storage availability.
    drop(cas);
    fs::remove_dir_all(&cas_root).unwrap();
    assert_eq!(
        store
            .complete_local_named_consumer(&attempt, Some(&output), None)
            .unwrap(),
        terminal
    );
    store
        .verify_local_named_dependency(&producer, &contract, &consumer, &right)
        .unwrap();
    drop(store);
    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    assert_eq!(
        reader.lookup(&terminal.completion.commit).unwrap(),
        Some(terminal.clone())
    );
    assert_eq!(
        reader.lookup_bundle(&terminal.completion.commit).unwrap(),
        Some(output)
    );
}

#[test]
fn an_asset_port_without_an_in_batch_producer_needs_real_cut_evidence() {
    let revision = blob_digest(b"fixture-only plan");
    let producer = invocation(&revision, "producer", output_contract());
    let consumer = invocation(&revision, "consumer", output_contract());
    let source_owner = owner(&revision, "producer");
    let target_owner = owner(&revision, "consumer");
    let output = TaskPort::asset_output(&source_owner, "right", LIMITS).unwrap();
    let named = TaskPort::named_output(&source_owner, "right", LIMITS).unwrap();
    let input = TaskPort::input(&target_owner, "payload", LIMITS).unwrap();
    let slices = [AssetSlice::new(
        &format!("asset_key:{}", blob_digest(b"fixture-asset")),
        None,
    )
    .unwrap()];
    let outputs = [OutputBinding {
        output: &output,
        slices: &slices,
    }];
    let inputs = [InputBinding {
        input: &input,
        upstream: &output,
        selection: Selection::Exact(&slices),
    }];
    let batch = [
        InvocationPorts {
            invocation: &producer.id,
            owner: &source_owner,
            inputs: &[],
            outputs: &outputs,
        },
        InvocationPorts {
            invocation: &consumer.id,
            owner: &target_owner,
            inputs: &inputs,
            outputs: &[],
        },
    ];
    let declared = BTreeSet::from([output.clone()]);
    let planned = plan_new_submission(&batch, &declared, NAMESPACE, 64).unwrap();
    assert_eq!(
        planned.basis(),
        PortPlanBasis::NewSubmission {
            namespace: NAMESPACE
        }
    );
    assert_eq!(
        planned.inputs()[1][0].requirements,
        Requirements::Required(vec![(
            &slices[0],
            Evidence::Planned {
                producer: &producer.id
            }
        )])
    );
    assert!(matches!(
        plan_new_submission(&batch[1..], &declared, NAMESPACE, 64),
        Err(Error("PORT_DEPENDENCY_OUTSIDE_SUBMISSION"))
    ));

    // Even if declared to the asset planner, a named output cannot stand in
    // for an asset producer port. Nor can an asset receipt stand in for JSON.
    let named_inputs = [InputBinding {
        input: &input,
        upstream: &named,
        selection: Selection::Exact(&slices),
    }];
    let wrong_kind = [InvocationPorts {
        invocation: &consumer.id,
        owner: &target_owner,
        inputs: &named_inputs,
        outputs: &[],
    }];
    assert!(matches!(
        plan_new_submission(&wrong_kind, &BTreeSet::from([named.clone()]), NAMESPACE, 64),
        Err(Error("UNKNOWN_ASSET_OUTPUT_PORT"))
    ));

    // A shaped cut alone is not evidence. A reader refusing an unavailable
    // cut cannot be translated to "empty" or "latest".
    let cut = PortCut {
        namespace: NAMESPACE,
        sequence: 1,
    };
    assert!(matches!(
        plan(
            &batch[1..],
            &declared,
            cut,
            64,
            &mut |requested, port, slice| {
                assert_eq!(requested, cut);
                assert_eq!((port, slice), (&output, &slices[0]));
                Err(Error("FIXTURE_HISTORICAL_CUT_UNAVAILABLE"))
            }
        ),
        Err(Error("FIXTURE_HISTORICAL_CUT_UNAVAILABLE"))
    ));
}
