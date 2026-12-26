#![cfg(target_os = "linux")]

#[path = "local_capture_inbox/dense_calendar.rs"]
mod dense_calendar;
#[path = "local_capture_inbox/empty_predicate.rs"]
mod empty_predicate;
#[path = "local_capture_inbox/poll_observation.rs"]
mod poll_observation;
#[path = "local_capture_inbox/sealed_json.rs"]
mod sealed_json;

use flow_inspect::catalog::{self, MemberKind, PageKind};
use flow_model::{
    identity::blob_digest,
    native_consumption::{ConsumptionScope, ProtectedConsumptionIntent, protected_admission},
    native_selection::{CaptureSelectionRequest, ExactCaptureRequest},
    native_task::{
        Cancellation, Checkpoint, EmptyCapture, InvocationId, MAX_LEASE_MS, TaskCommands,
    },
    native_trigger::TriggerEvaluation,
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_store::{
    destination_inbox::Inbox,
    native_artifacts::LocalArtifacts,
    native_task::{SqliteTaskStore, local_preview::NAMESPACE},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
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
    inbox_journey(Path::new(&engine), None, "orders", "{}");
}

#[test]
fn existing_recorder_and_exact_inbox_accept_non_orders_rows() {
    inbox_journey(
        Path::new(env!("CARGO_BIN_EXE_flow-local")),
        None,
        "inventory-feed",
        r#"[{"sku":"A-17","available":2}]"#,
    );
}

#[test]
#[ignore = "requires the independently verified wheel-installed flow-local executable"]
fn wheel_installed_ordered_capture_and_read_only_resolution() {
    inbox_journey(&installed_engine(), None, "orders", "{}");
}

#[test]
#[ignore = "requires the verified flow and flow-local from the same stock wheel installation"]
fn wheel_installed_ordered_capture_and_stopped_catalog() {
    let engine = installed_engine();
    let flow = PathBuf::from(
        std::env::var_os("RUSTFLOW_TEST_INSTALLED_CATALOG_FLOW")
            .expect("verified wheel-installed flow console script required"),
    );
    assert!(flow.is_absolute() && flow.ends_with("bin/rflow"));
    assert!(fs::symlink_metadata(&flow).unwrap().is_file());
    assert_eq!(flow.ancestors().nth(2), engine.ancestors().nth(6));
    for (executable, pin) in [
        (&engine, "RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE_SHA256"),
        (&flow, "RUSTFLOW_TEST_INSTALLED_CATALOG_FLOW_SHA256"),
    ] {
        let expected = std::env::var(pin).expect("trusted artifact SHA-256 required");
        let digest = blob_digest(&fs::read(executable).unwrap());
        assert_eq!(digest.strip_prefix("sha256:"), Some(expected.as_str()));
        println!("{pin}={expected}");
    }
    inbox_journey(&engine, Some(&flow), "orders", "{}");
}

fn installed_engine() -> PathBuf {
    let engine = PathBuf::from(
        std::env::var_os("RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE")
            .expect("exact wheel-installed executable required"),
    );
    assert!(engine.is_absolute() && engine.ends_with("rflow/_bin/flow-local"));
    assert!(fs::symlink_metadata(&engine).unwrap().is_file());
    assert_ne!(
        engine.canonicalize().unwrap(),
        Path::new(env!("CARGO_BIN_EXE_flow-local"))
            .canonicalize()
            .unwrap()
    );
    engine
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

fn inbox_journey(engine: &Path, exporter: Option<&Path>, source: &str, payload: &str) {
    let parent = std::env::temp_dir().canonicalize().unwrap();
    let root = Scratch(parent.join(format!("rf-inbox-cli-{}-{source}", std::process::id())));
    fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
    let db = root.0.join("native.sqlite");
    let cas_path = root.0.join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas_path).unwrap();
    LocalArtifacts::initialize(&cas_path, NAMESPACE).unwrap();
    let mut store = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
    let deployment = store.deployment().clone();
    // Separate native trigger state, deliberately using the same key as the source.
    // This trusted fixture writes an evaluation, not an installed trigger invocation.
    let trigger = store
        .accept_trigger_evaluation(&TriggerEvaluation {
            trigger: source.into(),
            id: format!("evaluate-{source}"),
            expected_revision: 0,
            next_cursor: format!("observed {source}").into_bytes(),
            requests: vec![],
        })
        .unwrap();
    assert_eq!(trigger.revision, 1);
    assert_eq!(store.checkpoint(source).unwrap(), Checkpoint::default());
    let config = root.0.join("operation.json");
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
            assert!(output.stdout.is_empty());
            serde_json::Value::Null
        } else {
            serde_json::from_slice(&output.stdout).unwrap()
        }
    };
    let poll = |expected: i64, batch, schema: &str| {
        let capture = EmptyCapture {
            source: source.into(),
            expected_revision: expected,
            next_cursor: blob_digest(&expected.to_le_bytes()),
            window: blob_digest(b"window"),
            schema: schema.into(),
        };
        let result = if batch {
            json!({"kind":"batch","artifact_root":cas_path,"utf8":payload})
        } else {
            json!({"kind":"empty"})
        };
        let descriptor = json!({
            "version":1,"native_db":db,"namespace":NAMESPACE,"incarnation":deployment.incarnation,
            "source":capture.source,"expected_revision":expected,"next_cursor":capture.next_cursor,
            "window":capture.window,"schema":schema,"poll":result
        });
        (descriptor, capture)
    };
    let accept_capture = |store: &SqliteTaskStore, expected, batch, schema: &str| {
        let (descriptor, capture) = poll(expected, batch, schema);
        let response = call(&descriptor, "capture", 0);
        assert_eq!(response["status"], "accepted");
        assert_eq!(response["revision"], expected + 1);
        assert_eq!(response["schema"], schema);
        let commit = response["commit"].as_str().unwrap().to_owned();
        let receipt = store.lookup(&commit).unwrap().unwrap();
        let retained = store.materializations(&commit).unwrap();
        assert_eq!(retained.len(), usize::from(batch));
        assert_eq!(
            response["materializations"],
            json!(retained.iter().map(|m| m.id.as_str()).collect::<Vec<_>>())
        );
        if batch {
            assert_eq!(
                retained[0].artifact.blob_digest(),
                blob_digest(payload.as_bytes())
            );
        } else {
            assert_eq!(
                receipt.completion.outcome,
                capture.outcome_digest().unwrap()
            );
        }
        let head = store.checkpoint(source).unwrap();
        assert_eq!(head.revision, expected + 1);
        assert_eq!(head.cursor.as_deref(), Some(capture.next_cursor.as_str()));
        (commit, response, capture)
    };
    let schema = blob_digest(b"schema");
    let second_schema = blob_digest(b"second landing schema");
    let (first_commit, _, _) = accept_capture(&store, 0, true, &schema);
    let (gap_commit, _, _) = accept_capture(&store, 1, false, &schema);
    let (producer_commit, producer_response, producer_capture) =
        accept_capture(&store, 2, true, &second_schema);
    let (last_commit, _, _) = accept_capture(&store, 3, true, &second_schema);
    let cut = store.checkpoint(source).unwrap().revision;
    assert_eq!(cut, 4);
    let policy = blob_digest(b"policy");
    let readers: std::collections::BTreeMap<_, _> = [
        (schema.clone(), blob_digest(b"reader")),
        (second_schema.clone(), blob_digest(b"second reader")),
    ]
    .into();
    let request = |consumer, after, exact_inputs| CaptureSelectionRequest {
        consumer,
        target: "warehouse",
        target_incarnation: "warehouse-v1",
        generation: NonZeroU64::MIN,
        policy: &policy,
        source,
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
    let pending_config = |cut, after, limit, consumer| {
        json!({
            "version":1, "native_db":db, "namespace":NAMESPACE, "incarnation":deployment.incarnation,
            "source":source, "cut":cut, "after":after, "limit":limit,
            "consumer":consumer, "target":"warehouse", "target_incarnation":"warehouse-v1",
            "generation":1, "policy":policy,
            "readers":readers.iter().map(|(schema, reader)| json!({"schema":schema,"reader":reader})).collect::<Vec<_>>(),
        })
    };
    let fixed_config = pending_config(cut, 0, 4, "ordered");
    let pending_before = pending_at(&store, cut, 0, "ordered");
    let installed_before = call(&fixed_config, "pending", 0);
    let empty_schema = blob_digest(b"new schema observed only during empty capture");
    let (empty_descriptor, _) = poll(cut, false, &empty_schema);
    let mut invalid = empty_descriptor.clone();
    invalid["schema"] = json!("not-a-digest");
    call(&invalid, "capture", 2);
    let mut missing = empty_descriptor.clone();
    missing.as_object_mut().unwrap().remove("poll");
    call(&missing, "capture", 2);
    let mut wrong_deployment = empty_descriptor.clone();
    wrong_deployment["incarnation"] = json!("wrong");
    call(&wrong_deployment, "capture", 2);
    let (skips_revision, _) = poll(cut + 1, false, &empty_schema);
    call(&skips_revision, "capture", 2);
    assert_eq!(store.checkpoint(source).unwrap().revision, cut);
    let (empty_commit, empty_response, empty_capture) =
        accept_capture(&store, cut, false, &empty_schema);
    drop(store);
    let store = SqliteTaskStore::open(&db).unwrap();
    let head = store.checkpoint(source).unwrap();
    assert_eq!(head.revision, cut + 1);
    assert_eq!(
        head.cursor.as_deref(),
        Some(empty_capture.next_cursor.as_str())
    );
    assert_eq!(store.trigger_cursor(source).unwrap(), trigger);
    assert!(store.pending_trigger_requests(4).unwrap().is_empty());
    // Reopen and replay the actual empty acknowledgement, including its window
    // and schema evidence. The newer schema deliberately has no landing reader.
    assert_eq!(call(&empty_descriptor, "capture", 0), empty_response);
    for commit in [&gap_commit, &empty_commit] {
        assert!(store.lookup(commit).unwrap().is_some());
        assert!(store.lookup_bundle(commit).unwrap().is_none());
        assert!(store.materializations(commit).unwrap().is_empty());
    }
    // Replay capture-2 at head 5, not a fresh attempt at expected revision 2.
    let (producer_descriptor, _) = poll(2, true, &second_schema);
    let mut changed_batch = producer_descriptor.clone();
    changed_batch["poll"]["utf8"] = json!("{\"changed\":true}");
    call(&changed_batch, "capture", 2);
    let mut changed_schema = empty_descriptor.clone();
    changed_schema["schema"] = json!(schema);
    call(&changed_schema, "capture", 2);
    assert_eq!(call(&producer_descriptor, "capture", 0), producer_response);
    assert_eq!(store.checkpoint(source).unwrap(), head);
    let retained_pending = pending_at(&store, cut, 0, "ordered");
    let current_pending = pending_at(&store, head.revision, 0, "ordered");
    assert_eq!(retained_pending.digest(), pending_before.digest());
    assert_eq!(current_pending.batches(), pending_before.batches());
    assert!(
        pending_at(&store, head.revision, cut, "ordered")
            .batches()
            .is_empty()
    );
    let native_bytes = durable_database_bytes(&db);
    // No CAS at its configured location and no destination or delivery
    // invocation has been provisioned. The exact read is metadata only.
    let parked_cas = root.0.join("parked-cas");
    fs::rename(&cas_path, &parked_cas).unwrap();
    let fixed_page = call(&fixed_config, "pending", 0);
    assert_eq!(fixed_page, installed_before);
    assert_eq!(fixed_page["status"], "pending_page");
    assert_eq!(fixed_page["source"], source);
    assert_eq!(fixed_page["cut"], cut);
    assert_eq!(fixed_page["digest"], retained_pending.digest());
    assert_eq!(fixed_page["scope"], retained_pending.scope().digest());
    assert_eq!(fixed_page["next_after"], serde_json::Value::Null);
    let current_page = call(
        &pending_config(head.revision, 0, 4, "ordered"),
        "pending",
        0,
    );
    assert_eq!(current_page["batches"], fixed_page["batches"]);
    assert_eq!(current_page["digest"], current_pending.digest());
    assert_ne!(current_page["digest"], fixed_page["digest"]);
    let empty_tail = call(
        &pending_config(head.revision, cut, 4, "ordered"),
        "pending",
        0,
    );
    assert_eq!(empty_tail["batches"], json!([]));
    assert_eq!(empty_tail["next_after"], serde_json::Value::Null);
    let mut invalid = fixed_config.clone();
    invalid["readers"]
        .as_array_mut()
        .unwrap()
        .retain(|pin| pin["schema"] == schema);
    call(&invalid, "pending", 2); // missing reader, no partial response for batch 1
    let mut invalid = fixed_config.clone();
    let duplicate = invalid["readers"][0].clone();
    invalid["readers"].as_array_mut().unwrap().push(duplicate);
    call(&invalid, "pending", 2); // ambiguous pin must not collapse to a map entry
    let mut invalid = fixed_config.clone();
    invalid["source"] = json!("another-source");
    call(&invalid, "pending", 2); // the positive cut belongs to the original source
    let mut invalid = fixed_config.clone();
    invalid["cut"] = json!(head.revision + 1);
    call(&invalid, "pending", 2);
    invalid["cut"] = serde_json::Value::Null;
    call(&invalid, "pending", 2); // no fallback to live head
    let mut invalid = fixed_config.clone();
    invalid["incarnation"] = json!("wrong");
    call(&invalid, "pending", 2);
    let mut invalid = fixed_config.clone();
    invalid["limit"] = json!(flow_model::native_task::MAX_CAPTURE_BATCH_PAGE + 1);
    call(&invalid, "pending", 2);
    assert_eq!(durable_database_bytes(&db), native_bytes);
    fs::rename(&parked_cas, &cas_path).unwrap();

    let batches = store.capture_batches(source, cut, 0, 3).unwrap().batches;
    assert_eq!(batches[0].commit, first_commit);
    assert_eq!(batches[1].commit, producer_commit);
    assert_eq!(batches[1].capture, producer_capture);
    let [pending_first, pending_next, pending_last] = retained_pending.batches() else {
        panic!("expected only the three accepted nonempty batches");
    };
    assert_eq!(pending_first.batch, batches[0]);
    assert_eq!(pending_next.batch, batches[1]);
    assert_eq!(pending_last.batch, batches[2]);
    assert_eq!(pending_first.reader, readers[&schema]);
    assert_eq!(pending_next.reader, readers[&second_schema]);
    assert_eq!(pending_last.reader, readers[&second_schema]);
    assert_eq!(
        fixed_page["batches"],
        json!(retained_pending.batches().iter().map(|selected| json!({
            "revision": selected.batch.capture.revision().unwrap(),
            "commit": selected.batch.commit,
            "schema": selected.batch.capture.schema,
            "reader": selected.reader,
            "materializations":selected.batch.materializations.iter().map(|m| &m.id).collect::<Vec<_>>(),
        })).collect::<Vec<_>>())
    );
    // Explicitly pin delivery to the installed read's first input, not the
    // live head or a pending digest mistaken for an exact delivery recipe.
    let first = [fixed_page["batches"][0]["materializations"][0]
        .as_str()
        .unwrap()
        .to_owned()];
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
    let descriptor = |consumer, resource, path: &Path, revision, after, ids| {
        json!({"version":1,"native_db":db,"inbox_db":path,"artifact_root":cas_path,
        "namespace":NAMESPACE,"incarnation":deployment.incarnation,"revision":revision,"task":"deliver",
        "selection":ExactCaptureRequest::from_request(&request(consumer, after, Some(ids))).unwrap().canonical_json(),
        "destination_scope":scope_for(consumer).digest(),"resource":resource,"byte_limit":4096})
    };
    let mut origin = descriptor("ordered", "ordered", &ordered_path, "first-run", 0, &first);
    origin["order"] = json!({"kind":"initial","first":{"commit":first_commit,"revision":1}});
    let mut next = descriptor("ordered", "ordered", &ordered_path, "next-run", 1, &later);
    next["order"] = json!({"kind":"after","prior":{"commit":first_commit,"revision":1},"first":{"commit":producer_commit,"revision":3}});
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
    let native_bytes = durable_database_bytes(&db);
    let mut not_a_discovery_request = fixed_config.clone();
    not_a_discovery_request["exact_inputs"] = json!(later);
    call(&not_a_discovery_request, "pending", 2);
    // M3 is real and inside the cut, but outside this exact delivery page.
    let wrong_input = descriptor(
        "independent",
        "independent",
        &other_path,
        "wrong-input",
        0,
        &later,
    );
    call(&wrong_input, "submit", 2);
    assert_eq!(durable_database_bytes(&db), native_bytes);
    assert_eq!(other_inbox.effect_count().unwrap(), 0);
    let mut alleged_noop = origin.clone();
    alleged_noop["changed_rows"] = json!(0);
    call(&alleged_noop, "submit", 2); // caller-supplied success/no-op is not evidence
    call(&next, "run", 2); // missing exact invocation cannot create a recipe
    assert_eq!(call(&origin, "bind", 0)["status"], "bound");
    let mut wrong = next.clone();
    wrong["order"]["prior"]["commit"] = json!("missing-commit");
    call(&wrong, "submit", 2);
    let mut missing = next.clone();
    missing["order"].as_object_mut().unwrap().remove("prior");
    call(&missing, "submit", 2);
    let mut missing_reader = next.clone();
    let first_reader_only = [(schema.clone(), readers[&schema].clone())].into();
    missing_reader["selection"] = json!(
        ExactCaptureRequest::from_request(&CaptureSelectionRequest {
            readers: &first_reader_only,
            ..request("ordered", 1, Some(&later))
        })
        .unwrap()
        .canonical_json()
    );
    call(&missing_reader, "submit", 2);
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
    let native_bytes = durable_database_bytes(&db);
    let other_bytes = durable_database_bytes(&other_path);
    let ordered_bytes = durable_database_bytes(&ordered_path);
    assert_eq!(call(&fixed_config, "pending", 0), fixed_page);
    let independent = pending_config(cut, 0, 4, "independent");
    let independent_page = call(&independent, "pending", 0);
    assert_ne!(independent_page["scope"], fixed_page["scope"]);
    let tail = &fixed_page["batches"].as_array().unwrap()[1..];
    assert_eq!(independent_page["batches"], json!(tail));
    // A fully consumed scanned page is not end of backlog.
    let first_page = call(&pending_config(cut, 0, 1, "independent"), "pending", 0);
    assert_eq!(first_page["batches"], json!([]));
    assert_eq!(first_page["next_after"], 1);
    assert_eq!(
        call(&pending_config(cut, 1, 4, "independent"), "pending", 0)["batches"],
        json!(tail)
    );
    let mut different_target = independent.clone();
    different_target["target_incarnation"] = json!("warehouse-v2");
    let different_target_page = call(&different_target, "pending", 0);
    assert_ne!(different_target_page["scope"], independent_page["scope"]);
    assert_eq!(different_target_page["batches"], fixed_page["batches"]);
    let mut different_policy = independent;
    different_policy["policy"] = json!(blob_digest(b"different policy"));
    let different_policy_page = call(&different_policy, "pending", 0);
    assert_eq!(different_policy_page["scope"], independent_page["scope"]);
    assert_ne!(different_policy_page["digest"], independent_page["digest"]);
    assert_eq!(
        different_policy_page["batches"],
        independent_page["batches"]
    );
    assert_eq!(durable_database_bytes(&db), native_bytes);
    assert_eq!(durable_database_bytes(&other_path), other_bytes);
    assert_eq!(durable_database_bytes(&ordered_path), ordered_bytes);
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
    assert_eq!(store.checkpoint(source).unwrap(), head);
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
    lost["order"] = json!({"kind":"after","prior":{"commit":producer_commit,"revision":3},"first":{"commit":last_commit,"revision":4}});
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
    let worker = store.register_worker("lost-delivery-fixture").unwrap();
    // The lease outlives the test on a loaded host; it ends only where the
    // test expires it below, never because the steps in between were slow.
    let fence = store
        .reserve_ordered_gated_consumption(&id, &worker, MAX_LEASE_MS, &declaration, &intent)
        .unwrap()
        .unwrap();
    assert!(store.authorize_gated_dispatch(&fence).unwrap());
    // Durable inbox application followed by loss before native acceptance.
    Inbox::open_writer(&ordered_path, &ordered_scope.digest(), &writes)
        .unwrap()
        .apply(&intent, &writes)
        .unwrap();
    assert!(!store.expired(10).unwrap().contains(&id));
    // Lose the lease deterministically: move its database-clock deadline
    // into the past instead of waiting for the store clock to pass it.
    let raw = rusqlite::Connection::open(&db).unwrap();
    assert_eq!(
        raw.execute(
            "UPDATE attempt SET deadline = 0 WHERE id = ?1 AND state = 'dispatch'",
            [&fence.attempt]
        )
        .unwrap(),
        1
    );
    drop(raw);
    assert_eq!(store.expired(10).unwrap(), std::slice::from_ref(&id));
    assert_eq!(
        store.recover_expired(&id).unwrap(),
        flow_model::native_task::Recovery::Held
    );
    let original_hold = store.inspect_hold(&id).unwrap().unwrap();
    let native_bytes = durable_database_bytes(&db);
    let ordered_bytes = durable_database_bytes(&ordered_path);
    // A held input is still unconfirmed; seeing it here cannot lift the hold.
    assert_eq!(
        call(&fixed_config, "pending", 0)["batches"],
        json!(&fixed_page["batches"].as_array().unwrap()[2..])
    );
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
    assert_eq!(
        store.inspect_hold(&id).unwrap().as_ref(),
        Some(&original_hold)
    );
    assert_eq!(store.checkpoint(source).unwrap(), head);
    assert_eq!(store.trigger_cursor(source).unwrap(), trigger);
    assert_eq!(ordered_inbox.effect_count().unwrap(), 3);

    let Some(exporter) = exporter else { return };
    // Use the already provisioned independent destination while the ordered
    // delivery is held. Select M4 there so M3 remains independently pending.
    let independent_next = descriptor(
        "independent",
        "independent",
        &other_path,
        "other-after-hold",
        3,
        &last,
    );
    assert_eq!(other_inbox.effect_count().unwrap(), 1);
    let ordered_before_independent = durable_database_bytes(&ordered_path);
    call(&independent_next, "submit", 0);
    let independent_receipt = call(&independent_next, "run", 0);
    assert_eq!(independent_receipt["status"], "accepted");
    assert_eq!(other_inbox.effect_count().unwrap(), 2);
    assert_eq!(ordered_inbox.effect_count().unwrap(), 3);
    assert!(
        durable_database_bytes(&ordered_path) == ordered_before_independent,
        "independent delivery changed the ordered inbox"
    );
    assert_eq!(
        store
            .consumed_input(&other_scope, &last[0])
            .unwrap()
            .as_deref(),
        independent_receipt["commit"].as_str()
    );
    assert!(
        store
            .consumed_input(&ordered_scope, &last[0])
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store.inspect_hold(&id).unwrap().as_ref(),
        Some(&original_hold)
    );

    let producer = &batches[1].materializations[0];
    let window = CaptureSelectionRequest {
        cut: head.revision,
        ..request("ordered", 1, Some(&later))
    };
    let pending = CaptureSelectionRequest {
        cut: head.revision,
        limit: 4,
        ..request("ordered", 0, None)
    };
    let original_at_empty = store.plan_capture_inputs(&window).unwrap();
    let pending_at_empty = store.pending_capture_page(&pending).unwrap();
    assert_eq!(
        pending_at_empty.selection.batches(),
        &retained_pending.batches()[2..]
    );
    let independent = pending_at(&store, cut, 0, "independent");
    assert_eq!(independent.batches(), &retained_pending.batches()[1..2]);
    let consumer = &retained.completion.fence.invocation;
    assert_eq!(consumer.run, id.run);
    let select = |request: &CaptureSelectionRequest<'_>, digest: &str| {
        json!({
            "consumer": request.consumer, "target": request.target, "target_incarnation": request.target_incarnation,
            "generation": request.generation, "policy_digest": request.policy,
            "after": request.after, "limit": request.limit, "readers": request.readers.iter().collect::<Vec<_>>(),
            "selection_digest": digest,
        })
    };
    let pins = json!({
        "format": "rustflow.catalog-capture-window-delivery-pins/1",
        "workspace": deployment.namespace, "incarnation": deployment.incarnation,
        "run": consumer.run, "source": window.source, "source_revision_cut": window.cut,
        "producer_commit": producer_commit, "materialization": producer.id,
        "empty_commit": empty_commit, "empty_window": empty_capture.window,
        "original": select(&window, original_at_empty.digest()),
        "pending": select(&pending, pending_at_empty.selection.digest()),
        "delivery": {
            "producer_run": store.lookup(&producer_commit).unwrap().unwrap().completion.fence.invocation.run,
            "confirmation_commit": retained.completion.commit,
            "confirmed": {
                "revision": consumer.revision, "task": consumer.task, "recipe": next["selection"],
                "operation": ordered_scope.application_digest(&producer.id).unwrap(), "producer_commit": producer_commit,
            },
            "held": {
                "revision": id.revision, "task": id.task, "recipe": lost["selection"],
                "operation": operation, "producer_commit": last_commit,
            },
            "held_attempt": original_hold.summary.attempt, "hold_generation": original_hold.summary.generation,
        },
    });
    // Use independent retained receipts to verify the digest of the published
    // selection, including all accepted rows of the consumer run.
    let accepted: Vec<_> = store
        .read_accepted_catalog_run(&consumer.run, &[])
        .unwrap()
        .tasks
        .into_iter()
        .map(|task| {
            let c = task.receipt.completion;
            json!([
                c.fence.invocation.revision,
                c.fence.invocation.task,
                c.commit,
                c.outcome,
                c.status
            ])
        })
        .collect();
    let confirmed_plan = store
        .plan_capture_inputs(&request("ordered", 1, Some(&later)))
        .unwrap();
    drop(ordered_inbox);
    drop(other_inbox);
    drop(store);
    let parked = root.0.join("offline-inputs");
    fs::DirBuilder::new().mode(0o700).create(&parked).unwrap();
    let before = [&db, &ordered_path, &other_path].map(|path| durable_database_bytes(path));
    fs::rename(&cas_path, parked.join(cas_path.file_name().unwrap())).unwrap();
    for source in [&ordered_path, &other_path] {
        for suffix in ["", "-wal", "-journal", "-shm"] {
            let mut name = source.file_name().unwrap().to_owned();
            name.push(suffix);
            let path = root.0.join(&name);
            if path.exists() {
                fs::rename(&path, parked.join(&name)).unwrap();
            }
        }
    }
    let databases = [
        db.clone(),
        parked.join("ordered.sqlite"),
        parked.join("independent.sqlite"),
    ];
    let assert_durable = || {
        for (path, expected) in databases.iter().zip(&before) {
            let mut current = durable_database_bytes(path);
            if path == &db && expected[1].is_none() && current[1].as_deref() == Some(&[]) {
                // A read-only SQLite opener may create a WAL for coordination.
                // Its empty file contains no durable frames.
                current[1] = None;
            }
            assert!(current == *expected, "durable bytes changed at {path:?}");
        }
    };
    let output = root.0.join("catalog");
    fs::create_dir(&output).unwrap();
    let run = |pins: &Value| export_catalog(exporter, &db, &output, &config, &consumer.run, pins);
    let exported = run(&pins).unwrap();
    assert_durable();
    let frozen = catalog_bytes(&output);
    let root_bytes = &frozen[Path::new("catalog-v1.json")];
    let generation = exported["generation"].as_str().unwrap();
    assert_eq!(fs::read_dir(output.join("generations")).unwrap().count(), 1);
    assert_eq!(
        &frozen[&PathBuf::from(format!("generations/{generation}/root.json"))],
        root_bytes
    );
    let root: Value = serde_json::from_slice(root_bytes).unwrap();
    assert_eq!(root["generation"], generation);
    assert_eq!(root["format"], catalog::FORMAT);
    assert_eq!(root["native"], exported["native"]);
    assert_eq!(root["native"]["workspace"], deployment.namespace);
    assert_eq!(root["native"]["incarnation"], deployment.incarnation);
    let read_page = |kind, reference: &Value| {
        let path = catalog::member_path(generation, MemberKind::Page, reference).unwrap();
        catalog::read_page(&frozen[Path::new(path)][..], generation, kind, reference).unwrap()
    };
    let [shard] = root["indexes"]["run"].as_array().unwrap().as_slice() else {
        panic!("expected exactly one sealed run shard");
    };
    assert_eq!(shard["first"], consumer.run);
    assert_eq!(shard["last"], consumer.run);
    let rows = read_page(PageKind::RunIndex, &shard["ref"]);
    let [row] = rows.as_array().unwrap().as_slice() else {
        panic!("expected one run")
    };
    let detail = read_page(PageKind::RunDetail, &row["detail"]);
    assert_eq!(detail["id"], consumer.run);
    let read_cut = blob_digest(
        &serde_json::to_vec(&json!([
            "rustflow.sqlite-accepted-catalog/1",
            deployment,
            detail,
            accepted,
            [],
            []
        ]))
        .unwrap(),
    );
    assert_eq!(
        root["native"]["read_cut"],
        read_cut.strip_prefix("sha256:").unwrap()
    );
    let window_detail = &detail["capture_window"];
    assert_eq!(
        window_detail["source_revision_cut"],
        head.revision.to_string()
    );
    assert_eq!(window_detail["completed_empty"]["commit"], empty_commit);
    assert_eq!(
        window_detail["completed_empty"]["source_schema"],
        empty_capture.schema
    );
    assert!(window_detail["completed_empty"]["landing_materialization"].is_null());
    assert_eq!(
        window_detail["original"]["batch"]["materializations"],
        json!(later)
    );
    assert_eq!(
        window_detail["original"]["batch"]["source_schema"],
        second_schema
    );
    assert_eq!(
        window_detail["original"]["batch"]["reader"],
        readers[&second_schema]
    );
    let backlog = &window_detail["pending"];
    assert_eq!(
        backlog["selection_digest"],
        pending_at_empty.selection.digest()
    );
    assert_eq!(backlog["scope"]["digest"], ordered_scope.digest());
    let [batch] = backlog["batches"].as_array().unwrap().as_slice() else {
        panic!("expected only the held batch")
    };
    assert_eq!(batch["commit"], last_commit);
    assert_eq!(batch["materializations"], json!(last));
    let confirmation = &detail["consumption_evidence"];
    assert_eq!(confirmation["source_revision_cut"], cut.to_string());
    assert_eq!(
        confirmation["input_selection_digest"],
        confirmed_plan.digest()
    );
    assert_eq!(confirmation["producer_commit"], producer_commit);
    assert_eq!(confirmation["materialization"], producer.id);
    assert_eq!(confirmation["consumer_invocation"], json!(consumer));
    assert_eq!(
        confirmation["retained_confirmation"],
        json!({
            "commit": retained.completion.commit, "outcome_digest": retained.completion.outcome,
        })
    );
    let [held] = detail["invocation_evidence"]["points"]
        .as_array()
        .unwrap()
        .as_slice()
    else {
        panic!("expected exactly one held invocation")
    };
    assert_eq!(held["invocation"], json!(id));
    assert!(held["accepted"].is_null());
    assert_eq!(
        held["recovery_hold"]["attempt"],
        original_hold.summary.attempt
    );
    assert_eq!(
        held["recovery_hold"]["reservation_generation"],
        original_hold.summary.generation.to_string()
    );
    assert_eq!(
        held["recovery_hold"]["reason"]["kind"],
        "prior_dispatch_unresolved"
    );
    for (pointer, substitute) in [
        (
            "/delivery/confirmed/recipe",
            json!(
                ExactCaptureRequest::from_request(&window)
                    .unwrap()
                    .canonical_json()
            ),
        ),
        ("/delivery/held_attempt", json!("wrong-original-attempt")),
        ("/delivery/held/recipe", next["selection"].clone()),
    ] {
        let mut crossed = pins.clone();
        *crossed.pointer_mut(pointer).unwrap() = substitute;
        assert_eq!(
            run(&crossed).unwrap_err(),
            "CATALOG_CAPTURE_WINDOW_UNAVAILABLE"
        );
        assert!(
            catalog_bytes(&output) == frozen,
            "publication changed for {pointer}"
        );
        assert_eq!(fs::read_dir(output.join("generations")).unwrap().count(), 1);
        assert_durable();
    }
    let mut window_only = pins.clone();
    window_only["format"] = json!("rustflow.catalog-capture-window-pins/1");
    window_only.as_object_mut().unwrap().remove("delivery");
    assert_eq!(
        run(&window_only).unwrap_err(),
        "INVALID_CATALOG_CAPTURE_WINDOW_PINS"
    );
    fs::set_permissions(&config, fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(
        run(&pins).unwrap_err(),
        "INVALID_CATALOG_CAPTURE_WINDOW_PINS"
    );
    fs::set_permissions(&config, fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(catalog_bytes(&output), frozen);
    assert_durable();
    for source in [&cas_path, &ordered_path, &other_path] {
        assert!(!source.exists());
    }
    // A browser probe can serve this detached copy after the test exits and
    // the private native scratch is gone. The publisher lock stays private.
    if let Some(path) = std::env::var_os("RUSTFLOW_TEST_NATIVE_CATALOG_STATIC_OUTPUT") {
        let detached = PathBuf::from(path);
        assert!(detached.is_absolute());
        assert!(!detached.starts_with(db.parent().unwrap()));
        fs::DirBuilder::new().mode(0o700).create(&detached).unwrap();
        assert_eq!(frozen.len(), 9); // four frontend files, two roots, two pages, one lock
        for (path, bytes) in frozen {
            if path != Path::new(".rustflow-history.lock") {
                let file = detached.join(path);
                fs::create_dir_all(file.parent().unwrap()).unwrap();
                fs::write(file, bytes).unwrap();
            }
        }
    }
    println!(
        "Installed ordered inbox: pinned generation {generation}, native cut {read_cut}, delivery cut {cut}, empty cut {}",
        head.revision
    );
}

fn export_catalog(
    flow: &Path,
    db: &Path,
    output: &Path,
    config: &Path,
    run: &str,
    pins: &Value,
) -> Result<Value, String> {
    fs::write(config, serde_json::to_vec(pins).unwrap()).unwrap();
    let result = Command::new(flow)
        .args(["catalog", "export-capture"])
        .arg(db)
        .arg(output)
        .args([run, "--pins"])
        .arg(config)
        .current_dir(config.parent().unwrap())
        .env_remove("PYTHONPATH")
        .output()
        .unwrap();
    if result.status.success() {
        assert!(result.stderr.is_empty(), "{result:?}");
        Ok(serde_json::from_slice(&result.stdout).unwrap())
    } else {
        assert_eq!(result.status.code(), Some(2));
        assert!(result.stdout.is_empty(), "{result:?}");
        let stderr = String::from_utf8(result.stderr).unwrap();
        Err(stderr
            .trim_end()
            .strip_prefix("flow-local: ")
            .unwrap()
            .to_owned())
    }
}

fn catalog_bytes(output: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn visit(root: &Path, dir: &Path, files: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                visit(root, &path, files);
            } else {
                assert!(entry.file_type().unwrap().is_file());
                files.insert(
                    path.strip_prefix(root).unwrap().into(),
                    fs::read(&path).unwrap(),
                );
            }
        }
    }
    let mut files = BTreeMap::new();
    visit(output, output, &mut files);
    files
}
