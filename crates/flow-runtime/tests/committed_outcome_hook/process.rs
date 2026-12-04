use super::*;
use flow_model::{native_task::Receipt, native_trigger::TriggerRequest};
use serde_json::{Value, json};
use std::{
    fs::File,
    os::unix::fs::{OpenOptionsExt, PermissionsExt, symlink},
    path::Path,
    process::{Command, Output, Stdio},
};

fn operator() -> PathBuf {
    let path = PathBuf::from(
        std::env::var_os("RUSTFLOW_TEST_OUTCOME_HOOK_EXAMPLE")
            .expect("set RUSTFLOW_TEST_OUTCOME_HOOK_EXAMPLE to the built outcome_hook example"),
    );
    assert!(path.is_absolute() && path.is_file());
    path
}

fn profile(fixture: &Fixture, store: &SqliteTaskStore) -> Value {
    // The provisioner pins the slot from the producer key before any attempt.
    let source = &fixture.producer.id;
    let pin = blob_digest(b"original-run\0producer-v1\0producer");
    assert_eq!(
        (&*source.run, &*source.revision, &*source.task),
        ("original-run", "producer-v1", "producer")
    );
    json!({
        "version": 1,
        "native_db": fixture.db(),
        "namespace": store.deployment().namespace,
        "incarnation": store.deployment().incarnation,
        "producer_run": source.run,
        "producer_revision": source.revision,
        "producer_task": source.task,
        "trigger": format!("outcome-hook-v1:{pin}"),
        "target_task": fixture.target.task,
        "target_definition": fixture.target.definition,
        "target_inputs": fixture.target.inputs,
        "target_output_contract": fixture.target.output_contract,
    })
}

fn write_private(path: &Path, bytes: &[u8]) {
    use std::io::Write;
    File::options()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)
        .unwrap()
        .write_all(bytes)
        .unwrap();
}

fn invoke(exe: &Path, mode: &str, config: &Path) -> Command {
    let mut command = Command::new(exe);
    command.args([mode.as_ref(), config.as_os_str()]);
    command.stdin(Stdio::null());
    command
}

fn result(output: Output) -> Value {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

fn refused(output: Output, reason: &str) {
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains(reason),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn lose_response(mut command: Command) {
    let output = command
        .stdout(File::options().write(true).open("/dev/full").unwrap())
        .output()
        .unwrap();
    // The process leaves with an I/O error after its native commit, not an
    // application acknowledgment. Its successor uses only the original file.
    refused(output, "No space left on device");
}

fn accepted_producer(store: &mut SqliteTaskStore, producer: &Invocation) -> Receipt {
    store.submit(producer).unwrap();
    let worker = store.register_worker("producer-worker").unwrap();
    run_ordinary(
        store,
        &producer.id,
        &worker,
        LEASE_MS,
        |admission| {
            assert_eq!(&admission.invocation, producer);
            false
        },
        serde_json::to_vec,
    )
    .unwrap()
    .unwrap()
    .receipt
}

fn fail_task(store: &mut SqliteTaskStore, expected: &Invocation) -> Receipt {
    let worker = store.register_worker("fixture-failing-worker").unwrap();
    let admission = store
        .claim(&expected.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(&admission.invocation, expected);
    assert!(admission.predecessors.is_empty());
    let body = || Err::<(), _>("local fixture task failed");
    store
        .complete(&Completion {
            fence: admission.fence,
            commit: "fixture-failure".into(),
            status: OutcomeStatus::Failed,
            outcome: blob_digest(body().unwrap_err().as_bytes()),
        })
        .unwrap()
}

#[test]
#[ignore = "requires source-built outcome_hook example; see native-task-commands.md"]
fn process_replays_observation_and_delivery_without_repeating_either_task() {
    let exe = operator();
    let fixture = Fixture::new("entry-replay");
    let db = fixture.db();
    let mut store = SqliteTaskStore::initialize(&db, "outcome-hook").unwrap();
    let config = fixture.root.join("hook.json");
    let pins = profile(&fixture, &store);
    write_private(&config, &serde_json::to_vec(&pins).unwrap());
    assert_eq!(
        result(invoke(&exe, "observe-once", &config).output().unwrap()),
        json!({"state":"no_success"})
    );
    let original = accepted_producer(&mut store, &fixture.producer);
    assert_eq!(original.completion.status, OutcomeStatus::Succeeded);
    assert_eq!(original.completion.outcome, blob_digest(b"false"));
    drop(store);

    let deliver = || invoke(&exe, "deliver-once", &config);
    let observe = || invoke(&exe, "observe-once", &config);
    let not_delivered = json!({"state":"not_delivered"});
    assert_eq!(result(deliver().output().unwrap()), not_delivered);
    lose_response(observe());
    let trigger = pins["trigger"].as_str().unwrap();
    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    assert_eq!(reader.trigger_cursor(trigger).unwrap().revision, 1);
    assert_eq!(reader.pending_trigger_requests(2).unwrap().len(), 1);
    drop(reader);
    let recorded = json!({
        "state":"recorded",
        "trigger": pins["trigger"],
        "request_key": original.completion.commit,
    });
    assert_eq!(result(observe().output().unwrap()), recorded);
    assert_eq!(result(deliver().output().unwrap()), not_delivered);

    let mut store = SqliteTaskStore::open(&db).unwrap();
    assert_eq!(store.trigger_cursor(trigger).unwrap().revision, 1);
    let pending = store.pending_trigger_requests(2).unwrap();
    assert_eq!(pending.len(), 1);
    let run = store
        .lookup_trigger_run(trigger, &original.completion.commit)
        .unwrap()
        .unwrap();
    assert!(store.ready(None, 2).unwrap().ready.is_empty());
    // A different published cut cannot satisfy the pending request.
    let mut alternate = fixture.target.clone();
    alternate.definition = blob_digest(b"other definition");
    store.publish_catalog_task_cut(&alternate).unwrap();
    assert_eq!(result(deliver().output().unwrap()), not_delivered);
    assert_eq!(store.pending_trigger_requests(2).unwrap(), pending);
    store.publish_catalog_task_cut(&fixture.target).unwrap();
    drop(store);

    lose_response(deliver());
    let target = fixture.target.invocation(&run.id).unwrap();
    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    assert_eq!(
        reader.ready(None, 2).unwrap().ready.as_slice(),
        std::slice::from_ref(&target.id)
    );
    assert!(reader.pending_trigger_requests(2).unwrap().is_empty());
    drop(reader);
    let delivered = json!({"state":"delivered", "invocation":target});
    assert_eq!(result(deliver().output().unwrap()), delivered);
    assert_ne!(target.id.run, fixture.producer.id.run);
    let mut store = SqliteTaskStore::open(&db).unwrap();
    let failure = fail_task(&mut store, &target);
    drop(store);
    assert_eq!(result(observe().output().unwrap()), recorded);
    assert_eq!(result(deliver().output().unwrap()), delivered);

    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    for receipt in [original, failure] {
        let id = &receipt.completion.fence.invocation;
        let history = reader.read_accepted_catalog_run(&id.run, &[]).unwrap();
        assert_eq!(history.tasks.len(), 1);
        assert_eq!(history.tasks[0].receipt, receipt);
        assert_eq!(history.tasks[0].attempts.len(), 1);
    }
    assert!(reader.ready(None, 2).unwrap().ready.is_empty());
    assert_eq!(reader.discover_trigger_requests(0, 2).unwrap().len(), 1);
    assert!(reader.pending_trigger_requests(2).unwrap().is_empty());
    assert_eq!(reader.pending_outcomes(3).unwrap().len(), 2);
}

#[test]
#[ignore = "requires source-built outcome_hook example; see native-task-commands.md"]
fn process_refuses_untrusted_config_and_never_delivers_failed_producer() {
    let exe = operator();
    let fixture = Fixture::new("entry-refusal");
    let mut store = SqliteTaskStore::initialize(&fixture.db(), "outcome-hook").unwrap();
    let config = fixture.root.join("hook.json");
    let mut pins = profile(&fixture, &store);
    let valid = serde_json::to_vec(&pins).unwrap();
    write_private(&config, &valid);
    store.publish_catalog_task_cut(&fixture.target).unwrap();
    store.submit(&fixture.producer).unwrap();
    let failure = fail_task(&mut store, &fixture.producer);
    let mut other = fixture.producer.clone();
    other.id.revision = "different-revision".into();
    let other_receipt = accepted_producer(&mut store, &other);
    assert_eq!(other_receipt.completion.status, OutcomeStatus::Succeeded);
    drop(store);

    let observe = || invoke(&exe, "observe-once", &config);
    refused(
        observe().arg("offered-request.json").output().unwrap(),
        "USAGE",
    );
    let link = fixture.root.join("symlink.json");
    symlink(&config, &link).unwrap();
    refused(
        invoke(&exe, "observe-once", &link).output().unwrap(),
        "INVALID_OUTCOME_HOOK_CONFIG",
    );
    fs::set_permissions(&config, fs::Permissions::from_mode(0o644)).unwrap();
    refused(observe().output().unwrap(), "INVALID_OUTCOME_HOOK_CONFIG");
    fs::set_permissions(&config, fs::Permissions::from_mode(0o600)).unwrap();
    write_private(&config, &vec![b' '; 4097]);
    refused(observe().output().unwrap(), "INVALID_OUTCOME_HOOK_CONFIG");
    pins["request"] = json!({"trigger":"other", "task":"other"});
    write_private(&config, &serde_json::to_vec(&pins).unwrap());
    refused(observe().output().unwrap(), "INVALID_OUTCOME_HOOK_CONFIG");
    pins.as_object_mut().unwrap().remove("request");
    pins["trigger"] = json!("different-slot");
    write_private(&config, &serde_json::to_vec(&pins).unwrap());
    refused(observe().output().unwrap(), "INVALID_OUTCOME_HOOK_CONFIG");
    pins = serde_json::from_slice(&valid).unwrap();
    pins["incarnation"] = json!("different-incarnation");
    write_private(&config, &serde_json::to_vec(&pins).unwrap());
    refused(observe().output().unwrap(), "Stale");
    write_private(&config, &valid);

    assert_eq!(
        result(observe().output().unwrap()),
        json!({"state":"no_success"})
    );
    assert_eq!(
        result(invoke(&exe, "deliver-once", &config).output().unwrap()),
        json!({"state":"not_delivered"})
    );
    let reader = SqliteTaskStore::open_read_only(&fixture.db()).unwrap();
    assert!(reader.discover_trigger_requests(0, 2).unwrap().is_empty());
    assert!(reader.ready(None, 2).unwrap().ready.is_empty());
    assert_eq!(
        reader.lookup(&failure.completion.commit).unwrap(),
        Some(failure)
    );
}

#[test]
#[ignore = "requires source-built outcome_hook example; see native-task-commands.md"]
fn process_rejects_a_retained_offer_for_another_cut() {
    let exe = operator();
    let fixture = Fixture::new("entry-offer");
    let db = fixture.db();
    let mut store = SqliteTaskStore::initialize(&db, "outcome-hook").unwrap();
    let config = fixture.root.join("hook.json");
    write_private(
        &config,
        &serde_json::to_vec(&profile(&fixture, &store)).unwrap(),
    );
    accepted_producer(&mut store, &fixture.producer);
    let hook = OutcomeHook::new(
        &db,
        store.deployment(),
        &fixture.producer.id,
        &fixture.target,
    )
    .unwrap();
    let mut offer = hook.observe().unwrap().unwrap();
    let mut alternate = fixture.target.clone();
    alternate.definition = blob_digest(b"offered substitution");
    store.publish_catalog_task_cut(&alternate).unwrap();
    store.publish_catalog_task_cut(&fixture.target).unwrap();
    offer.requests[0] =
        TriggerRequest::for_catalog_task(&offer.requests[0].key, &alternate).unwrap();
    // Simulate retained but wrong intent using the trusted native test writer.
    // A matching commit key by itself does not authorize this offered cut.
    store.accept_trigger_evaluation(&offer).unwrap();
    drop(store);

    for mode in ["observe-once", "deliver-once"] {
        refused(invoke(&exe, mode, &config).output().unwrap(), "Conflict");
    }
    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    assert_eq!(reader.pending_trigger_requests(2).unwrap().len(), 1);
    assert!(
        reader
            .lookup_trigger_run(&offer.trigger, &offer.requests[0].key)
            .unwrap()
            .is_none()
    );
    assert!(reader.ready(None, 2).unwrap().ready.is_empty());
}
