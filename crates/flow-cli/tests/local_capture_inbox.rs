#![cfg(target_os = "linux")]

use flow_model::{
    identity::blob_digest,
    native_consumption::{ConsumptionScope, ProtectedConsumptionIntent, protected_admission},
    native_selection::{CaptureSelectionRequest, ExactCaptureRequest},
    native_task::{
        Cancellation, Checkpoint, Completion, EmptyCapture, Invocation, InvocationId, LossPolicy,
        OutcomeStatus, TaskCommands,
    },
    native_trigger::TriggerEvaluation,
    protected_admission::{StableKey, WriteScope, WriteSet},
    result_bundle::{
        Coverage, EmptyOutputSlot, MaterializedOutputContract, OutputEvidence, ProposedOutcome,
        ResultBundle,
    },
};
use flow_store::{
    destination_inbox::Inbox,
    native_artifacts::LocalArtifacts,
    native_task::{SqliteTaskStore, local_preview::NAMESPACE},
};
use serde_json::json;
use std::{
    fs,
    num::NonZeroU64,
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn installed_entry_uses_existing_pins_and_metadata_only_resolution() {
    let engine = std::env::var_os("RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE")
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_flow-local").into());
    inbox_journey(Path::new(&engine));
}

#[test]
#[ignore = "requires the independently verified wheel-installed flow-local executable"]
fn wheel_installed_ordered_capture_and_read_only_resolution() {
    let engine = PathBuf::from(
        std::env::var_os("RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE")
            .expect("exact wheel-installed executable required"),
    );
    assert!(engine.is_absolute() && engine.ends_with("flow_sdk/_bin/flow-local"));
    assert!(fs::symlink_metadata(&engine).unwrap().is_file());
    assert_ne!(
        engine.canonicalize().unwrap(),
        Path::new(env!("CARGO_BIN_EXE_flow-local"))
            .canonicalize()
            .unwrap()
    );
    inbox_journey(&engine);
}

// Compare durable bytes; SQLite readers may update rebuildable WAL shared memory.
fn durable_database_bytes(path: &Path) -> [Option<Vec<u8>>; 3] {
    ["", "-wal", "-journal"].map(|suffix| {
        let mut name = path.as_os_str().to_owned();
        name.push(suffix);
        match fs::read(name) {
            Ok(bytes) => Some(bytes),
            Err(error) if !suffix.is_empty() && error.kind() == std::io::ErrorKind::NotFound => {
                None
            }
            Err(error) => panic!("database snapshot failed: {error}"),
        }
    })
}

fn inbox_journey(engine: &Path) {
    let parent = std::env::temp_dir().canonicalize().unwrap();
    let root = Scratch(parent.join(format!("rf-inbox-cli-{}", std::process::id())));
    fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
    let db = root.0.join("native.sqlite");
    let cas_path = root.0.join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas_path).unwrap();
    let cas = LocalArtifacts::initialize(&cas_path, NAMESPACE).unwrap();
    let mut store = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
    // Separate native trigger state, deliberately using the same key as the source.
    // This trusted fixture writes an evaluation, not an installed trigger invocation.
    let trigger = store
        .accept_trigger_evaluation(&TriggerEvaluation {
            trigger: "orders".into(),
            id: "evaluate-orders".into(),
            expected_revision: 0,
            next_cursor: b"observed orders".to_vec(),
            requests: vec![],
        })
        .unwrap();
    assert_eq!(trigger.revision, 1);
    assert_eq!(store.checkpoint("orders").unwrap(), Checkpoint::default());
    let worker = store.register_worker("capture-test").unwrap();
    let slot = EmptyOutputSlot {
        coordinate: format!("asset_coordinate:{}", blob_digest(b"orders")),
        binding: format!("asset_binding:{}", blob_digest(b"binding")),
        asset: "landing:orders".into(),
    };
    let outputs = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
    let deadline = || Instant::now() + Duration::from_secs(5);
    let artifact = cas.install(&b"{}"[..], 2, deadline()).unwrap();
    let schema = blob_digest(b"schema");
    let bundle = ResultBundle::new(
        NAMESPACE,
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
    let accept_capture = |store: &mut SqliteTaskStore, expected: i64, batch, schema: &str| {
        let capture = EmptyCapture {
            source: "orders".into(),
            expected_revision: expected,
            next_cursor: blob_digest(&expected.to_le_bytes()),
            window: blob_digest(b"window"),
            schema: schema.into(),
        };
        let invocation = Invocation {
            id: InvocationId {
                run: "capture".into(),
                revision: "fixture".into(),
                task: format!("poll-{expected}"),
            },
            definition: blob_digest(b"definition"),
            inputs: blob_digest(b"inputs"),
            output_contract: if batch {
                outputs.digest()
            } else {
                capture.contract_digest().unwrap()
            },
            loss_policy: LossPolicy::Hold,
        };
        if batch {
            store
                .submit_capture_batch(&invocation, &outputs, "orders", expected)
                .unwrap();
        } else {
            store.submit(&invocation).unwrap();
        }
        let fence = store
            .claim(&invocation.id, &worker, 60_000)
            .unwrap()
            .unwrap()
            .fence;
        let completion = Completion {
            fence,
            commit: format!("capture-{expected}"),
            status: OutcomeStatus::Succeeded,
            outcome: if batch {
                capture
                    .batch_outcome_digest(&bundle.outcome_digest())
                    .unwrap()
            } else {
                capture.outcome_digest().unwrap()
            },
        };
        let receipt = if batch {
            store
                .complete_local_capture_batch(&completion, &bundle, &capture, &cas, 2, deadline())
                .unwrap()
        } else {
            store.complete_empty_capture(&completion, &capture).unwrap()
        };
        assert_eq!(receipt.completion, completion);
        let head = store.checkpoint("orders").unwrap();
        assert_eq!(head.revision, expected + 1);
        assert_eq!(head.cursor.as_deref(), Some(capture.next_cursor.as_str()));
        (receipt, capture)
    };
    let (first_receipt, _) = accept_capture(&mut store, 0, true, &schema);
    let (gap_receipt, _) = accept_capture(&mut store, 1, false, &schema);
    let (producer_receipt, producer_capture) = accept_capture(&mut store, 2, true, &schema);
    accept_capture(&mut store, 3, true, &schema);
    let cut = store.checkpoint("orders").unwrap().revision;
    assert_eq!(cut, 4);
    let policy = blob_digest(b"policy");
    let readers = [(schema, blob_digest(b"reader"))].into();
    let request = |consumer, after, exact_inputs| CaptureSelectionRequest {
        consumer,
        target: "warehouse",
        target_incarnation: "warehouse-v1",
        generation: NonZeroU64::MIN,
        policy: &policy,
        source: "orders",
        cut,
        after,
        limit: 1,
        readers: &readers,
        exact_inputs,
    };
    let pending_at = |store: &SqliteTaskStore, cut, after, consumer| {
        store
            .plan_pending_capture_inputs(&CaptureSelectionRequest {
                cut,
                limit: 4,
                ..request(consumer, after, None)
            })
            .unwrap()
    };
    let pending_before = pending_at(&store, cut, 0, "ordered");
    let empty_schema = blob_digest(b"new schema observed only during empty capture");
    let (empty_receipt, empty_capture) = accept_capture(&mut store, cut, false, &empty_schema);
    drop(store);
    let mut store = SqliteTaskStore::open(&db).unwrap();
    let head = store.checkpoint("orders").unwrap();
    assert_eq!(head.revision, cut + 1);
    assert_eq!(
        head.cursor.as_deref(),
        Some(empty_capture.next_cursor.as_str())
    );
    assert_eq!(store.trigger_cursor("orders").unwrap(), trigger);
    assert!(store.pending_trigger_requests(4).unwrap().is_empty());
    // Reopen and replay the actual empty acknowledgement, including its window
    // and schema evidence. The newer schema deliberately has no landing reader.
    assert_eq!(
        store
            .complete_empty_capture(&empty_receipt.completion, &empty_capture)
            .unwrap(),
        empty_receipt
    );
    for receipt in [&gap_receipt, &empty_receipt] {
        let commit = &receipt.completion.commit;
        assert_eq!(store.lookup(commit).unwrap().as_ref(), Some(receipt));
        assert!(store.lookup_bundle(commit).unwrap().is_none());
        assert!(store.materializations(commit).unwrap().is_empty());
    }
    // Replay capture-2 at head 5, not a fresh attempt at expected revision 2.
    assert_eq!(
        store
            .complete_local_capture_batch(
                &producer_receipt.completion,
                &bundle,
                &producer_capture,
                &cas,
                2,
                deadline(),
            )
            .unwrap(),
        producer_receipt
    );
    assert_eq!(store.checkpoint("orders").unwrap(), head);
    let retained_pending = pending_at(&store, cut, 0, "ordered");
    let current_pending = pending_at(&store, head.revision, 0, "ordered");
    assert_eq!(retained_pending.digest(), pending_before.digest());
    assert_eq!(current_pending.batches(), pending_before.batches());
    assert!(
        pending_at(&store, head.revision, cut, "ordered")
            .batches()
            .is_empty()
    );
    let batches = store.capture_batches("orders", cut, 0, 3).unwrap().batches;
    assert_eq!(batches[0].commit, first_receipt.completion.commit);
    assert_eq!(batches[1].commit, producer_receipt.completion.commit);
    assert_eq!(batches[1].capture, producer_capture);
    let [pending_first, pending_next, pending_last] = retained_pending.batches() else {
        panic!("expected only the three accepted nonempty batches");
    };
    assert_eq!(pending_first.batch, batches[0]);
    assert_eq!(pending_next.batch, batches[1]);
    assert_eq!(pending_last.batch, batches[2]);
    // Derive the exact input to submit from the pending scan, not from the head.
    let first = [pending_first.batch.materializations[0].id.clone()];
    let later = [batches[1].materializations[0].id.clone()];
    let last = [batches[2].materializations[0].id.clone()];
    assert_eq!(
        batches[0].materializations[0].artifact,
        batches[1].materializations[0].artifact
    );
    assert_ne!(first, later); // accepted materialization identity, not a payload hash
    let scope_for = |consumer| {
        ConsumptionScope::new(
            NAMESPACE,
            consumer,
            "warehouse",
            "warehouse-v1",
            NonZeroU64::MIN,
        )
        .unwrap()
    };
    let ordered_scope = scope_for("ordered");
    let other_scope = scope_for("independent");
    let writes_for = |resource| {
        WriteSet::new(
            StableKey::new(NAMESPACE).unwrap(),
            &[WriteScope::Resource(StableKey::new(resource).unwrap())],
        )
        .unwrap()
    };
    let ordered_path = root.0.join("ordered.sqlite");
    let other_path = root.0.join("independent.sqlite");
    let ordered_inbox = Inbox::initialize(
        &ordered_path,
        &ordered_scope.digest(),
        &writes_for("ordered"),
    )
    .unwrap();
    let other_inbox = Inbox::initialize(
        &other_path,
        &other_scope.digest(),
        &writes_for("independent"),
    )
    .unwrap();
    let config = root.0.join("delivery.json");
    let deployment = store.deployment().clone();
    let descriptor = |consumer, resource, path: &Path, revision, after, ids| {
        json!({"version":1,"native_db":db,"inbox_db":path,"artifact_root":cas_path,
        "namespace":NAMESPACE,"incarnation":deployment.incarnation,"revision":revision,"task":"deliver",
        "selection":ExactCaptureRequest::from_request(&request(consumer, after, Some(ids))).unwrap().canonical_json(),
        "destination_scope":scope_for(consumer).digest(),"resource":resource,"byte_limit":4096})
    };
    let mut origin = descriptor("ordered", "ordered", &ordered_path, "first-run", 0, &first);
    origin["order"] = json!({"kind":"initial","first":{"commit":"capture-0","revision":1}});
    let mut next = descriptor("ordered", "ordered", &ordered_path, "next-run", 1, &later);
    next["order"] = json!({"kind":"after","prior":{"commit":"capture-0","revision":1},"first":{"commit":"capture-2","revision":3}});
    let other = descriptor(
        "independent",
        "independent",
        &other_path,
        "other-run",
        0,
        &first,
    );
    let alternate = descriptor(
        "ordered",
        "ordered",
        &ordered_path,
        "alternate-run",
        1,
        &later,
    );
    let call = |descriptor: &serde_json::Value, mode: &str, expected: i32| {
        fs::write(&config, serde_json::to_vec(descriptor).unwrap()).unwrap();
        fs::set_permissions(&config, fs::Permissions::from_mode(0o600)).unwrap();
        let output = Command::new(engine)
            .args(["operator-inbox-delivery", mode])
            .arg(&config)
            .current_dir(&root.0)
            .env_remove("PYTHONPATH")
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(expected),
            "{mode}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        if expected == 2 {
            serde_json::Value::Null
        } else {
            serde_json::from_slice(&output.stdout).unwrap()
        }
    };
    call(&next, "run", 2); // missing exact invocation cannot create a recipe
    assert_eq!(call(&origin, "bind", 0)["status"], "bound");
    let mut wrong = next.clone();
    wrong["order"]["prior"]["commit"] = json!("missing-commit");
    call(&wrong, "submit", 2);
    let mut missing = next.clone();
    missing["order"].as_object_mut().unwrap().remove("prior");
    call(&missing, "submit", 2);
    call(&next, "submit", 0);
    assert_eq!(call(&next, "run", 1)["status"], "not_admitted");
    assert_eq!(call(&next, "resolve", 1)["status"], "unconfirmed");
    assert_eq!(ordered_inbox.effect_count().unwrap(), 0);
    assert!(
        store
            .consumed_input(&ordered_scope, &later[0])
            .unwrap()
            .is_none()
    );
    call(&alternate, "submit", 0);
    assert_eq!(call(&alternate, "run", 1)["status"], "not_admitted");
    call(&other, "submit", 0);
    assert_eq!(call(&other, "run", 0)["status"], "accepted");
    assert_eq!(other_inbox.effect_count().unwrap(), 1);
    assert_eq!(
        pending_at(&store, cut, 0, "independent").batches(),
        &retained_pending.batches()[1..]
    );
    assert_eq!(
        pending_at(&store, cut, 0, "ordered").digest(),
        retained_pending.digest()
    );
    assert_eq!(call(&next, "run", 1)["status"], "not_admitted");
    assert_eq!(ordered_inbox.effect_count().unwrap(), 0);
    let origin_selection = store
        .plan_capture_inputs(&request("ordered", 0, Some(&first)))
        .unwrap();
    let origin_operation = ordered_scope.application_digest(&first[0]).unwrap();
    let origin_intent =
        ProtectedConsumptionIntent::for_selection(&origin_selection, &origin_operation).unwrap();
    assert_eq!(ordered_inbox.lookup(&origin_intent).unwrap(), None);
    assert_eq!(
        store.consumed_input(&ordered_scope, &first[0]).unwrap(),
        None
    );
    call(&origin, "submit", 0);
    let origin_receipt = call(&origin, "run", 0);
    assert_eq!(origin_receipt["status"], "accepted");
    assert_eq!(
        store
            .consumed_input(&ordered_scope, &first[0])
            .unwrap()
            .as_deref(),
        origin_receipt["commit"].as_str()
    );
    assert_eq!(ordered_inbox.effect_count().unwrap(), 1);
    let receipt = call(&next, "run", 0);
    assert_eq!(receipt["status"], "accepted");
    assert_eq!(
        store
            .consumed_input(&ordered_scope, &later[0])
            .unwrap()
            .as_deref(),
        receipt["commit"].as_str()
    );
    let retained = store
        .lookup(receipt["commit"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(retained.completion.fence.epoch, 1); // waiting spent no attempt or repeat key
    assert_eq!(ordered_inbox.effect_count().unwrap(), 2);
    assert_eq!(store.checkpoint("orders").unwrap(), head);
    drop(ordered_inbox);
    drop(store);
    let mut store = SqliteTaskStore::open(&db).unwrap();
    let ordered_inbox = Inbox::open_reader(
        &ordered_path,
        &ordered_scope.digest(),
        &writes_for("ordered"),
    )
    .unwrap();
    let destination = ordered_inbox.lookup(&origin_intent).unwrap().unwrap();
    assert_eq!(destination.applied(), &first);
    assert_eq!(destination.changed_rows(), 1);
    let origin_commit = origin_receipt["commit"].as_str().unwrap();
    let accepted_origin = store.lookup(origin_commit).unwrap().unwrap();
    assert_eq!(
        accepted_origin.completion.outcome,
        destination.outcome_digest()
    );
    assert_eq!(
        store
            .consumed_input(&ordered_scope, &first[0])
            .unwrap()
            .as_deref(),
        Some(origin_commit)
    );
    assert_eq!(
        pending_at(&store, head.revision, 0, "ordered").batches(),
        &retained_pending.batches()[2..]
    );
    let ordered_bytes = durable_database_bytes(&ordered_path);
    let native_bytes = durable_database_bytes(&db);
    // Fresh process with the original exact retained cut; no second application.
    let mut moved_cut = origin.clone();
    moved_cut["selection"] = json!(
        ExactCaptureRequest::from_request(&CaptureSelectionRequest {
            cut: head.revision,
            ..request("ordered", 0, Some(&first))
        })
        .unwrap()
        .canonical_json()
    );
    call(&moved_cut, "run", 2); // same input is not the same retained recipe
    assert_eq!(call(&origin, "run", 0), origin_receipt);
    assert_eq!(
        ordered_inbox.lookup(&origin_intent).unwrap(),
        Some(destination)
    );
    let mut changed = next.clone();
    changed["order"]["prior"]["commit"] = json!("wrong");
    call(&changed, "resolve", 2);
    let mut unqualified = next.clone();
    unqualified.as_object_mut().unwrap().remove("order");
    call(&unqualified, "run", 2); // cannot recover this ordered invocation as unordered
    next["artifact_root"] = json!(root.0.join("unavailable-cas"));
    next["inbox_db"] = json!(root.0.join("unavailable-inbox"));
    let mut changed = next.clone();
    changed["resource"] = json!("different-resource");
    call(&changed, "resolve", 2);
    let mut changed = next.clone();
    changed["selection"] = origin["selection"].clone();
    call(&changed, "resolve", 2);
    assert_eq!(call(&next, "resolve", 0), receipt);
    assert_eq!(call(&next, "run", 0), receipt);
    assert!(
        durable_database_bytes(&db) == native_bytes,
        "resolution changed native durable bytes"
    );
    assert!(
        durable_database_bytes(&ordered_path) == ordered_bytes,
        "resolution changed inbox durable bytes"
    );
    assert_eq!(ordered_inbox.effect_count().unwrap(), 2);

    let mut lost = descriptor("ordered", "ordered", &ordered_path, "lost-run", 3, &last);
    lost["order"] = json!({"kind":"after","prior":{"commit":"capture-2","revision":3},"first":{"commit":"capture-3","revision":4}});
    let mut stale = lost.clone();
    stale["order"]["prior"] = origin["order"]["first"].clone();
    call(&stale, "submit", 2); // capture-0 is real but not adjacent to capture-3
    call(&lost, "submit", 0);
    let alternate_revision = "lost-alternate-run";
    let mut alternate = lost.clone();
    alternate["revision"] = json!(alternate_revision);
    call(&alternate, "submit", 0);
    let id = InvocationId {
        run: "local-preview-inbox-v1".into(),
        revision: "lost-run".into(),
        task: "deliver".into(),
    };
    let selection = store
        .plan_capture_inputs(&request("ordered", 3, Some(&last)))
        .unwrap();
    let operation = ordered_scope.application_digest(&last[0]).unwrap();
    let writes = writes_for("ordered");
    let intent = ProtectedConsumptionIntent::for_selection(&selection, &operation).unwrap();
    let declaration = protected_admission(&selection, &operation, writes.clone()).unwrap();
    let fence = store
        .reserve_ordered_gated_consumption(&id, &worker, 500, &declaration, &intent)
        .unwrap()
        .unwrap();
    assert!(store.authorize_gated_dispatch(&fence).unwrap());
    // Durable inbox application followed by loss before native acceptance.
    Inbox::open_writer(&ordered_path, &ordered_scope.digest(), &writes)
        .unwrap()
        .apply(&intent, &writes)
        .unwrap();
    let until = deadline();
    while !store.expired(10).unwrap().contains(&id) {
        assert!(Instant::now() < until);
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(
        store.recover_expired(&id).unwrap(),
        flow_model::native_task::Recovery::Held
    );
    let original_hold = store.inspect_hold(&id).unwrap().unwrap();
    let native_bytes = durable_database_bytes(&db);
    let ordered_bytes = durable_database_bytes(&ordered_path);
    assert_eq!(call(&lost, "resolve", 1)["status"], "unconfirmed");
    assert_eq!(
        call(&lost, "observe", 1)["status"],
        "held_delivery_verified"
    );
    assert_eq!(durable_database_bytes(&db), native_bytes);
    assert_eq!(durable_database_bytes(&ordered_path), ordered_bytes);
    assert_eq!(call(&lost, "run", 1)["status"], "not_admitted");
    assert_eq!(call(&alternate, "run", 1)["status"], "not_admitted");
    assert_eq!(
        store
            .cancel(&InvocationId {
                revision: alternate_revision.into(),
                ..id.clone()
            })
            .unwrap(),
        Cancellation::CancelledBeforeDispatch // still ready at epoch zero
    );
    assert!(
        store
            .consumed_input(&ordered_scope, &last[0])
            .unwrap()
            .is_none()
    );
    assert_eq!(store.inspect_hold(&id).unwrap(), Some(original_hold));
    assert_eq!(store.checkpoint("orders").unwrap(), head);
    assert_eq!(store.trigger_cursor("orders").unwrap(), trigger);
    assert_eq!(ordered_inbox.effect_count().unwrap(), 3);
}
