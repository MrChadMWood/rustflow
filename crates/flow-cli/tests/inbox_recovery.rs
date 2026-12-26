#![cfg(target_os = "linux")]

use flow_model::{
    identity::blob_digest,
    native_consumption::{ProtectedConsumptionIntent, contract_digest, protected_admission},
    native_hold::HoldDetails,
    native_selection::CaptureSelectionRequest,
    native_task::{
        Completion, Deployment, EmptyCapture, Invocation, InvocationId, LossPolicy, OutcomeStatus,
        TaskCommands,
    },
    protected_admission::{StableKey, WriteScope, WriteSet},
    result_bundle::{
        Coverage, EmptyOutputSlot, MaterializedOutputContract, OutputEvidence, ProposedOutcome,
        ResultBundle,
    },
};
use flow_store::{
    destination_inbox::Inbox, native_artifacts::LocalArtifacts, native_task::SqliteTaskStore,
};
use serde_json::{Value, json};
use std::{
    fs::{self, OpenOptions},
    io::{Read, Write},
    net::Shutdown,
    num::NonZeroU64,
    os::unix::{
        fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
        net::{UnixListener, UnixStream},
    },
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    time::{Duration, Instant},
};

fn flow() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_rflow"));
    command.arg("recovery");
    command
}

struct NoDestinationCalls;

impl flow_runtime::protected_consumption::DestinationLookup for NoDestinationCalls {
    fn lookup_original(
        &mut self,
        _: &ProtectedConsumptionIntent,
        _: &WriteSet,
    ) -> Option<flow_model::native_consumption::ConsumptionConfirmation> {
        panic!("abandoned repeat reached destination lookup")
    }

    fn verify_confirmation(
        &mut self,
        _: &flow_model::native_consumption::ConsumptionConfirmation,
    ) -> Result<(), flow_model::Error> {
        panic!("abandoned repeat reached destination verification")
    }
}

impl flow_runtime::protected_consumption::ProtectedDestination for NoDestinationCalls {
    fn apply_once(
        &mut self,
        _: &ProtectedConsumptionIntent,
        _: &flow_model::native_selection::CaptureSelection,
        _: &WriteSet,
    ) -> Option<flow_model::native_consumption::ConsumptionConfirmation> {
        panic!("abandoned repeat reached destination apply")
    }
}

fn result(out: Output, ok: bool) -> Value {
    assert_eq!(
        out.status.success(),
        ok,
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    assert!(out.stderr.is_empty());
    serde_json::from_slice(&out.stdout).unwrap()
}

struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn start(config: &Path, socket: &Path, mode: u32) -> Server {
    start_action(config, socket, mode, "serve-inbox-once")
}

fn start_action(config: &Path, socket: &Path, mode: u32, action: &str) -> Server {
    let mut server = Server(
        flow()
            .arg(action)
            .arg(config)
            .arg("--json")
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    while !fs::symlink_metadata(socket).is_ok_and(|m| m.permissions().mode() & 0o7777 == mode) {
        assert!(
            server.0.try_wait().unwrap().is_none(),
            "service stopped before listening"
        );
        assert!(Instant::now() < deadline, "service did not become ready");
        std::thread::sleep(Duration::from_millis(10));
    }
    server
}

fn assert_invalid_config(config: &Path, socket: &Path, service: &str, value: &Value) {
    fs::write(config, serde_json::to_vec(value).unwrap()).unwrap();
    let mut process = Server(
        flow()
            .arg(service)
            .arg(config)
            .arg("--json")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = process.0.try_wait().unwrap() {
            assert!(!status.success());
            break;
        }
        assert!(
            !socket.exists(),
            "invalid config unexpectedly bound a socket"
        );
        assert!(Instant::now() < deadline, "invalid config was not rejected");
        std::thread::sleep(Duration::from_millis(10));
    }
    let response: Value = serde_json::from_reader(process.0.stdout.take().unwrap()).unwrap();
    assert_eq!(response["error"]["code"], "INVALID_RECOVERY_CONFIG");
    assert!(!socket.exists());
}

#[test]
fn cli_records_keep_held_and_finds_abandon_after_lost_reply() {
    held_resolution_journey(None);
}

#[test]
#[ignore = "requires RUSTFLOW_TEST_PYTHON pointing to Python 3.13"]
fn python_sdk_records_keep_held_and_finds_abandon_after_lost_reply() {
    let python = std::env::var_os("RUSTFLOW_TEST_PYTHON").expect("set RUSTFLOW_TEST_PYTHON");
    held_resolution_journey(Some(&python));
}

fn held_resolution_journey(python: Option<&std::ffi::OsStr>) {
    const SERVICE: &str = "serve-held-resolution-once";
    const RECORD: &str = "record-held-resolution";
    const UNKNOWN: &str = "HELD_RESOLUTION_UNKNOWN_CHECK_HISTORY";
    const LEASE: u32 = 60_000;
    let parent = Path::new("/tmp/opencode");
    let parent = if parent.is_dir() {
        parent.to_owned()
    } else {
        std::env::temp_dir()
    }
    .canonicalize()
    .unwrap();
    let scratch = parent.join(format!(
        "rf-held-{}-{}",
        std::process::id(),
        python.is_some()
    ));
    fs::DirBuilder::new().mode(0o700).create(&scratch).unwrap();
    let scratch = Scratch(scratch);
    let db = scratch.0.join("native.sqlite");
    let config = scratch.0.join("operator.json");
    let socket = scratch.0.join("operator.sock");

    let mut store = SqliteTaskStore::initialize(&db, "space").unwrap();
    let authority = store.deployment().clone();
    let key = |value| StableKey::new(value).unwrap();
    let writes = WriteSet::new(
        key("space"),
        &[
            WriteScope::Resource(key("ledger")),
            WriteScope::Resource(key("warehouse")),
        ],
    )
    .unwrap();
    let invocation = |run: &str| Invocation {
        id: InvocationId {
            run: run.into(),
            revision: "rev".into(),
            task: "load".into(),
        },
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"inputs"),
        output_contract: blob_digest(b"output"),
        loss_policy: LossPolicy::Hold,
    };
    let original = invocation("original");
    let id = &original.id;
    let worker = store.register_worker("worker").unwrap();
    store.submit_scoped(&original, &writes).unwrap();
    store.claim(id, &worker, LEASE).unwrap().unwrap();
    store.cancel(id).unwrap();
    let held = store.inspect_hold(id).unwrap().unwrap();
    let summary = &held.summary;

    let uid = rustix::process::geteuid().as_raw();
    let uid_arg = uid.to_string();
    let generation = summary.generation.to_string();
    let subject = [id.run.as_str(), id.revision.as_str(), id.task.as_str()];
    let exact = [
        uid_arg.as_str(),
        &authority.namespace,
        &authority.incarnation,
        subject[0],
        subject[1],
        subject[2],
        &summary.attempt,
        &generation,
    ];
    let client = |action: &str, endpoint: &Path, selector: &[&str]| {
        let mut cmd = flow();
        cmd.arg(action).arg(endpoint).args(selector).arg("--json");
        cmd
    };
    let sdk_client = |python: &std::ffi::OsStr, endpoint: &Path, outcome: &str| {
        let mut command = Command::new(python);
        command
            .args([
                "-I",
                "-B",
                "-c",
                r#"
import json, sys
sdk, flow, db, socket, outcome, uid, namespace, incarnation, run, revision, task, attempt, generation = sys.argv[1:]
assert sys.version_info[:2] == (3, 13), sys.version
sys.path.insert(0, sdk)
from rflow import (
    HeldResolutionUnknown, InboxHoldSelector, held_resolution_history, record_held_resolution,
)

selector = InboxHoldSelector(namespace, incarnation, run, revision, task, attempt, int(generation))

def history():
    return held_resolution_history(db, run, revision, task, native_executable=flow)

assert [record['action'] for record in history()] == ([] if outcome == 'acknowledged' else ['keep_held'])
try:
    assert record_held_resolution(socket, int(uid), selector, native_executable=flow) is None
except HeldResolutionUnknown:
    assert outcome == 'unknown'
else:
    assert outcome == 'acknowledged'

# A separate passive read checks the audit without retrying the mutation.
print(json.dumps(history()))
"#,
            ])
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python"))
            .arg(env!("CARGO_BIN_EXE_rflow"))
            .arg(&db)
            .arg(endpoint)
            .arg(outcome)
            .args(exact)
            .stderr(Stdio::inherit());
        command
    };
    let read = |action: &str| {
        result(
            flow()
                .arg(action)
                .arg(&db)
                .args(subject)
                .arg("--json")
                .output()
                .unwrap(),
            true,
        )["data"]
            .clone()
    };
    let hold_view = read("hold")["record"].clone();
    let hold_fields = json!({"attempt":summary.attempt,"hold_generation":summary.generation,
        "epoch":summary.epoch,"hold_reason":"cancelled_after_admission"});
    let mut keep = json!({"version":1,"socket":socket,"native_db":db,"peer_uid":uid,
        "actor":"keep-operator","reason":"wait-for-evidence","namespace":authority.namespace,
        "incarnation":authority.incarnation,"run":id.run,"revision":id.revision,"task":id.task,
        "writes":[{"kind":"resource","name":"ledger"},{"kind":"resource","name":"warehouse"}],
        "held_resolution":hold_fields});
    keep["held_resolution"]["action"] = json!("keep_held");
    OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&config)
        .unwrap();
    let write_config =
        |value: &Value| fs::write(&config, serde_json::to_vec(value).unwrap()).unwrap();
    let exchange = |service: &str, action: &str, selector: &[&str], ok: bool| {
        let mut server = start_action(&config, &socket, 0o600, service);
        let response = result(client(action, &socket, selector).output().unwrap(), ok);
        assert!(server.0.wait().unwrap().success());
        assert!(!socket.exists());
        response
    };

    let mut seal = keep.clone();
    seal.as_object_mut().unwrap().remove("held_resolution");
    seal["seal"] = hold_fields.clone();
    assert_invalid_config(&config, &socket, "serve-seal-once", &keep);
    assert_invalid_config(&config, &socket, SERVICE, &seal);
    let mut mixed = keep.clone();
    mixed["seal"] = hold_fields;
    assert_invalid_config(&config, &socket, SERVICE, &mixed);
    let mut invalid_action = keep.clone();
    invalid_action["held_resolution"]["action"] = json!("release");
    assert_invalid_config(&config, &socket, SERVICE, &invalid_action);

    write_config(&seal);
    assert_eq!(
        exchange("serve-seal-once", RECORD, &exact, false)["error"]["code"],
        "INVALID_ARGUMENTS"
    );

    write_config(&keep);
    assert_eq!(
        exchange(SERVICE, "seal-non-start", &exact, false)["error"]["code"],
        "INVALID_ARGUMENTS"
    );

    let mut wrong = exact;
    let stale_generation = (summary.generation + 1).to_string();
    wrong[7] = &stale_generation;
    assert_eq!(
        exchange(SERVICE, RECORD, &wrong, false)["error"]["code"],
        "HELD_RESOLUTION_DENIED"
    );

    // The selector matches this grant, but the live hold has two scopes.
    let mut partial = keep.clone();
    partial["writes"].as_array_mut().unwrap().pop().unwrap();
    write_config(&partial);
    assert_eq!(
        exchange(SERVICE, RECORD, &exact, false)["error"]["code"],
        UNKNOWN
    );
    assert_eq!(
        read("held-resolutions"),
        json!({"invocation":id,"records":[]})
    );
    assert_eq!(read("seal")["found"], false);

    let contender = invocation("replacement");
    store.submit_scoped(&contender, &writes).unwrap();
    write_config(&keep);
    let confirmed = json!({"held_resolution_recorded":true});
    let sdk_kept = if let Some(python) = python {
        let mut server = start_action(&config, &socket, 0o600, SERVICE);
        let records = result(
            sdk_client(python, &socket, "acknowledged")
                .output()
                .unwrap(),
            true,
        );
        assert!(server.0.wait().unwrap().success());
        assert!(!socket.exists());
        Some(records)
    } else {
        assert_eq!(exchange(SERVICE, RECORD, &exact, true)["data"], confirmed);
        None
    };
    let kept = read("held-resolutions");
    assert_eq!(kept["records"].as_array().unwrap().len(), 1);
    let kept_at = kept["records"][0]["audit_generation"].as_str().unwrap();
    assert!(kept_at.parse::<i64>().unwrap() > summary.generation);
    let expected_keep = json!({"authority":authority,"hold":hold_view,"action":"keep_held",
        "actor":"keep-operator","reason":"wait-for-evidence","audit_generation":kept_at});
    assert_eq!(kept, json!({"invocation":id,"records":[expected_keep]}));
    assert!(
        store
            .claim(&contender.id, &worker, LEASE)
            .unwrap()
            .is_none()
    );

    if let Some(records) = sdk_kept {
        assert_eq!(records, kept["records"]);
    } else {
        assert_eq!(exchange(SERVICE, RECORD, &exact, true)["data"], confirmed);
        assert_eq!(read("held-resolutions"), kept);
    }

    let mut abandon = keep;
    abandon["actor"] = json!("abandon-operator");
    abandon["reason"] = json!("cancel-future-work");
    abandon["held_resolution"]["action"] = json!("abandon");
    write_config(&abandon);
    let mut server = start_action(&config, &socket, 0o600, SERVICE);
    // Forward the actual CLI request (invoked by the SDK when selected) to the
    // real SQLite writer, but discard the reply on both sides.
    let proxy = scratch.0.join("lost.sock");
    let listener = UnixListener::bind(&proxy).unwrap();
    fs::set_permissions(&proxy, fs::Permissions::from_mode(0o600)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let mut command = match python {
        Some(python) => sdk_client(python, &proxy, "unknown"),
        None => client(RECORD, &proxy, &exact),
    };
    let mut caller = Server(command.stdout(Stdio::piped()).spawn().unwrap());
    let deadline = Instant::now() + Duration::from_secs(5);
    let downstream = loop {
        match listener.accept() {
            Ok((stream, _)) => break stream,
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                assert!(
                    caller.0.try_wait().unwrap().is_none(),
                    "client did not connect"
                );
                assert!(Instant::now() < deadline, "client did not connect");
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(err) => panic!("accept lost-reply client: {err}"),
        }
    };
    downstream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut frame = Vec::new();
    (&downstream).take(2049).read_to_end(&mut frame).unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&frame).unwrap(),
        json!({"version":6,"namespace":authority.namespace,"incarnation":authority.incarnation,
            "run":id.run,"revision":id.revision,"task":id.task,"attempt":summary.attempt,
            "hold_generation":summary.generation})
    );
    let mut upstream = UnixStream::connect(&socket).unwrap();
    upstream.write_all(&frame).unwrap();
    upstream.shutdown(Shutdown::Both).unwrap();
    assert!(!server.0.wait().unwrap().success());
    let response: Value = serde_json::from_reader(server.0.stdout.take().unwrap()).unwrap();
    assert_eq!(response["error"]["code"], UNKNOWN);
    assert!(!socket.exists());
    drop(downstream);
    assert_eq!(caller.0.wait().unwrap().success(), python.is_some());
    let response: Value = serde_json::from_reader(caller.0.stdout.take().unwrap()).unwrap();
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );

    let history = read("held-resolutions");
    let abandoned_at = history["records"][1]["audit_generation"].as_str().unwrap();
    assert!(abandoned_at.parse::<i64>().unwrap() > kept_at.parse::<i64>().unwrap());
    assert_eq!(
        history,
        json!({"invocation":id,"records":[expected_keep,
        {"authority":authority,"hold":hold_view,"action":"abandon","actor":"abandon-operator",
          "reason":"cancel-future-work","audit_generation":abandoned_at}]})
    );
    if python.is_some() {
        assert_eq!(response, history["records"]);
    } else {
        assert_eq!(response["error"]["code"], UNKNOWN);
    }
    assert_eq!(store.inspect_hold(id).unwrap(), Some(held));
    assert_eq!(read("release")["found"], false);
    assert!(
        store
            .claim(&contender.id, &worker, LEASE)
            .unwrap()
            .is_none()
    );
}

#[derive(Debug, Clone, Copy)]
enum StopCase {
    RepeatKeepHeld,
    RepeatAbandon,
    Released,
    LostReply,
    DeliveryWon,
    Seal,
    SealLostReply,
    SealAuthorized,
    Eligibility,
    EligibilityLostReply,
    Repeat,
    RepeatLostReply,
}

#[test]
#[ignore = "requires RUSTFLOW_TEST_PYTHON pointing to Python 3.13"]
fn sdk_abandon_vetoes_trusted_repeat_dispatch_but_keep_held_does_not() {
    let python = std::env::var_os("RUSTFLOW_TEST_PYTHON").expect("set RUSTFLOW_TEST_PYTHON");
    for case in [StopCase::RepeatKeepHeld, StopCase::RepeatAbandon] {
        journey(false, Some(&python), Some(case));
    }
}

#[test]
fn cli_records_and_replays_deliberate_repeat_without_authorizing_a_claim() {
    journey(false, None, Some(StopCase::Repeat));
}

#[test]
fn lost_deliberate_repeat_reply_is_recoverable_from_passive_history_without_retry() {
    journey(false, None, Some(StopCase::RepeatLostReply));
}

#[test]
#[ignore = "requires RUSTFLOW_TEST_PYTHON pointing to Python 3.13"]
fn python_sdk_records_deliberate_repeat_without_releasing_exclusion() {
    let python = std::env::var_os("RUSTFLOW_TEST_PYTHON").expect("set RUSTFLOW_TEST_PYTHON");
    journey(false, Some(&python), Some(StopCase::Repeat));
}

#[test]
#[ignore = "requires RUSTFLOW_TEST_PYTHON pointing to Python 3.13"]
fn python_sdk_checks_passive_history_after_unknown_deliberate_repeat_without_retry() {
    let python = std::env::var_os("RUSTFLOW_TEST_PYTHON").expect("set RUSTFLOW_TEST_PYTHON");
    journey(false, Some(&python), Some(StopCase::RepeatLostReply));
}

#[test]
fn cli_seals_exact_hold_without_releasing_it() {
    journey(false, None, Some(StopCase::Seal));
}

#[test]
fn lost_seal_reply_is_recoverable_from_passive_history() {
    journey(false, None, Some(StopCase::SealLostReply));
}

/// An authorized gate cannot prove non-start: the CLI reports the definite
/// native refusal, not an unconfirmed outcome, and nothing is written.
#[test]
fn cli_reports_definite_seal_refusal_for_an_authorized_gate() {
    journey(false, None, Some(StopCase::SealAuthorized));
}

#[test]
fn cli_records_and_replays_exact_eligibility_without_releasing_the_hold() {
    journey(false, None, Some(StopCase::Eligibility));
}

#[test]
fn lost_eligibility_reply_is_recoverable_from_passive_history_without_retry() {
    journey(false, None, Some(StopCase::EligibilityLostReply));
}

#[test]
#[ignore = "requires RUSTFLOW_TEST_PYTHON pointing to Python 3.13"]
fn python_sdk_seals_and_inspects_exact_hold() {
    let python = std::env::var_os("RUSTFLOW_TEST_PYTHON").expect("set RUSTFLOW_TEST_PYTHON");
    journey(false, Some(&python), Some(StopCase::Seal));
}

#[test]
#[ignore = "requires RUSTFLOW_TEST_PYTHON pointing to Python 3.13"]
fn python_sdk_records_exact_eligibility_without_releasing_exclusion() {
    let python = std::env::var_os("RUSTFLOW_TEST_PYTHON").expect("set RUSTFLOW_TEST_PYTHON");
    journey(false, Some(&python), Some(StopCase::Eligibility));
}

fn journey(drop_reply: bool, python: Option<&std::ffi::OsStr>, stop: Option<StopCase>) {
    const NS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
    const LEASE: u32 = 60_000;
    let parent = Path::new("/tmp/opencode");
    let parent = if parent.is_dir() {
        parent.to_owned()
    } else {
        std::env::temp_dir()
    }
    .canonicalize()
    .unwrap();
    let scratch = parent.join(format!(
        "rf-inbox-cli-{}-{drop_reply}-{}-{stop:?}",
        std::process::id(),
        python.is_some()
    ));
    fs::DirBuilder::new().mode(0o700).create(&scratch).unwrap();
    let scratch = Scratch(scratch);
    let db = scratch.0.join("native.sqlite");
    let inbox_path = scratch.0.join("inbox.sqlite");
    let config = scratch.0.join("config.json");
    let socket = scratch.0.join("operator.sock");
    let artifacts = LocalArtifacts::initialize(&scratch.0, NS).unwrap();
    let b = b"accepted";
    let deadline = || Instant::now() + Duration::from_secs(5);
    let artifact = artifacts
        .install(&b[..], b.len() as u64, deadline())
        .unwrap();
    let mut store = SqliteTaskStore::initialize(&db, NS).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let invocation = |task: &str, inputs, output_contract| Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "rev".into(),
            task: task.into(),
        },
        definition: blob_digest(b"definition"),
        inputs,
        output_contract,
        loss_policy: LossPolicy::Hold,
    };
    let slot = EmptyOutputSlot {
        coordinate: format!("asset_coordinate:sha256:{}", "a".repeat(64)),
        binding: format!("asset_binding:sha256:{}", "b".repeat(64)),
        asset: "orders".into(),
    };
    let contract = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
    let bundle = ResultBundle::new(
        NS,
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
    let capture = EmptyCapture {
        source: "orders".into(),
        expected_revision: 0,
        next_cursor: blob_digest(b"cursor"),
        window: blob_digest(b"window"),
        schema: blob_digest(b"schema"),
    };
    let extract = invocation("extract", blob_digest(b"poll"), contract.digest());
    store
        .submit_capture_batch(&extract, &contract, "orders", 0)
        .unwrap();
    let claim = store.claim(&extract.id, &worker, LEASE).unwrap().unwrap();
    store
        .complete_local_capture_batch(
            &Completion {
                commit: "capture".into(),
                fence: claim.fence,
                status: OutcomeStatus::Succeeded,
                outcome: capture
                    .batch_outcome_digest(&bundle.outcome_digest())
                    .unwrap(),
            },
            &bundle,
            &capture,
            &artifacts,
            b.len() as u64,
            deadline(),
        )
        .unwrap();
    let exact = [store.materializations("capture").unwrap()[0].id.clone()];
    let request = CaptureSelectionRequest {
        consumer: "loader",
        target: "warehouse",
        target_incarnation: "warehouse-v1",
        generation: NonZeroU64::MIN,
        policy: &blob_digest(b"policy"),
        source: "orders",
        cut: 1,
        after: 0,
        limit: 1,
        readers: &[(capture.schema, blob_digest(b"reader"))].into(),
        exact_inputs: Some(&exact),
    };
    let plan = store.plan_capture_inputs(&request).unwrap();
    let operation = "load-operation";
    let load = invocation(
        "load",
        plan.digest().into(),
        contract_digest(&plan, operation).unwrap(),
    );
    let key = |s| StableKey::new(s).unwrap();
    let writes = WriteSet::new(key(NS), &[WriteScope::Resource(key("warehouse"))]).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&plan, operation).unwrap();
    if matches!(
        stop,
        Some(StopCase::RepeatKeepHeld | StopCase::RepeatAbandon)
    ) {
        use flow_model::native_repeat::{DeliberateRepeatRequest, RepeatRisk};
        use flow_runtime::{
            destination_inbox::InboxWriter,
            protected_consumption::{Dispatch, DispatchResult, dispatch_deliberate_repeat},
        };

        let replacement = invocation("repeat", plan.digest().into(), intent.contract_digest());
        let pins = store
            .submit_gated_consumption(&load, &request, operation, &writes)
            .unwrap();
        store
            .submit_gated_consumption(&replacement, &request, operation, &writes)
            .unwrap();
        let fence = store
            .reserve_gated_consumption(&load.id, &worker, LEASE, &pins, &intent)
            .unwrap()
            .unwrap();
        assert!(store.authorize_gated_dispatch(&fence).unwrap());
        store.cancel(&load.id).unwrap();
        let hold = store.inspect_hold(&load.id).unwrap().unwrap();
        let authority = store.deployment().clone();
        let decision = DeliberateRepeatRequest {
            authority: authority.clone(),
            original: hold.clone(),
            replacement: replacement.id.clone(),
            actor: key("repeat-operator"),
            reason: key("accept-risk"),
            risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
        };
        assert!(store.record_deliberate_repeat(&decision).unwrap());
        let abandon = matches!(stop, Some(StopCase::RepeatAbandon));
        let action = if abandon { "abandon" } else { "keep_held" };
        let uid = rustix::process::geteuid().as_raw();
        let document = json!({"version":1,"socket":socket,"native_db":db,"peer_uid":uid,
            "actor":"hold-operator","reason":"reviewed","namespace":authority.namespace,"incarnation":authority.incarnation,
            "run":load.id.run,"revision":load.id.revision,"task":load.id.task,
            "writes":[{"kind":"resource","name":"warehouse"}],"held_resolution":{
                "attempt":hold.summary.attempt,"hold_generation":hold.summary.generation,
                "epoch":hold.summary.epoch,"hold_reason":"cancelled_after_admission","action":action}});
        OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&config)
            .unwrap()
            .write_all(&serde_json::to_vec(&document).unwrap())
            .unwrap();
        let mut server = start_action(&config, &socket, 0o600, "serve-held-resolution-once");
        let output = Command::new(python.expect("SDK journey requires Python"))
            .args(["-I", "-B", "-c", r#"
import sys
sdk, flow, db, socket, uid, ns, incarnation, run, revision, task, attempt, generation, action = sys.argv[1:]
assert sys.version_info[:2] == (3, 13)
sys.path.insert(0, sdk)
from rflow import InboxHoldSelector, held_resolution_history, record_held_resolution
selector = InboxHoldSelector(ns, incarnation, run, revision, task, attempt, int(generation))
record_held_resolution(socket, int(uid), selector, native_executable=flow)
audits = held_resolution_history(db, run, revision, task, native_executable=flow)
assert len(audits) == 1 and audits[0]['action'] == action, audits
assert audits[0]['hold']['summary']['generation'] == generation
"#])
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python"))
            .arg(env!("CARGO_BIN_EXE_rflow")).arg(&db).arg(&socket)
            .args([&uid.to_string(), &authority.namespace, &authority.incarnation, &load.id.run,
                &load.id.revision, &load.id.task, &hold.summary.attempt, &hold.summary.generation.to_string(), action])
            .output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(server.0.wait().unwrap().success());
        assert_eq!(store.inspect_hold(&load.id).unwrap(), Some(hold.clone()));

        let args = Dispatch {
            id: &replacement.id,
            worker: &worker,
            lease_ms: LEASE,
            request: &request,
            operation,
            writes: &writes,
        };
        if abandon {
            let outcome = dispatch_deliberate_repeat(
                &mut store,
                &mut NoDestinationCalls,
                &decision,
                args,
                |_| true,
            )
            .unwrap();
            assert_eq!(outcome, DispatchResult::NotAdmitted);
            assert_eq!(store.inspect_hold(&load.id).unwrap(), Some(hold));
            assert_eq!(store.inspect_hold(&replacement.id).unwrap(), None);
            assert_eq!(store.consumed_input(plan.scope(), &exact[0]).unwrap(), None);
        } else {
            let scope = intent.scope_digest();
            let inbox = Inbox::initialize(&inbox_path, &scope, &writes).unwrap();
            let mut writer = InboxWriter::open(&inbox_path, &scope, writes.clone()).unwrap();
            let DispatchResult::Accepted(receipt) =
                dispatch_deliberate_repeat(&mut store, &mut writer, &decision, args, |selected| {
                    selected == &plan
                })
                .unwrap()
            else {
                panic!("keep-held must not veto the exact trusted repeat")
            };
            assert_eq!(receipt.completion.fence.invocation, replacement.id);
            assert_eq!(inbox.effect_count().unwrap(), 1);
            assert_eq!(store.inspect_hold(&load.id).unwrap(), None);
            assert_eq!(
                store.consumed_input(plan.scope(), &exact[0]).unwrap(),
                Some(receipt.completion.commit)
            );
        }
        assert_eq!(
            store.lookup_deliberate_repeat(&load.id).unwrap(),
            Some(decision)
        );
        assert_eq!(store.lookup_held_resolutions(&load.id).unwrap().len(), 1);
        return;
    }
    if matches!(stop, Some(StopCase::Repeat | StopCase::RepeatLostReply)) {
        let mut replacement = invocation("repeat", plan.digest().into(), intent.contract_digest());
        replacement.id.run = "replacement-run".into();
        replacement.id.revision = "replacement-rev".into();
        let declaration = store
            .submit_gated_consumption(&load, &request, operation, &writes)
            .unwrap();
        let candidate = store
            .submit_gated_consumption(&replacement, &request, operation, &writes)
            .unwrap();
        let fence = store
            .reserve_gated_consumption(&load.id, &worker, LEASE, &declaration, &intent)
            .unwrap()
            .unwrap();
        assert!(store.authorize_gated_dispatch(&fence).unwrap());
        store.cancel(&load.id).unwrap();
        let hold = store.inspect_hold(&load.id).unwrap().unwrap();
        let deployment = store.deployment().clone();
        let audit = repeat_journey(
            (&config, &socket, &db),
            &deployment,
            &hold,
            &replacement.id,
            matches!(stop, Some(StopCase::RepeatLostReply)),
            python,
        );
        assert_eq!(
            audit,
            json!({"invocation":load.id,"found":true,"record":{
            "authority":deployment,"original":{"summary":{"invocation":load.id,"attempt":hold.summary.attempt,
            "epoch":hold.summary.epoch,"generation":hold.summary.generation.to_string(),"reason":{"kind":"cancelled_after_admission"}},
            "namespace":NS,"scopes":[{"kind":"resource","name":"warehouse"}]},"actor":"repeat-operator",
            "reason":"repair","replacement":replacement.id,"risk":"possible_overlap_and_duplicate_effects"}})
        );
        assert_eq!(repeat_history(&db, &replacement.id)["found"], false);
        assert_eq!(store.inspect_hold(&load.id).unwrap(), Some(hold));
        assert!(
            store
                .reserve_gated_consumption(&replacement.id, &worker, LEASE, &candidate, &intent)
                .unwrap()
                .is_none()
        );
        store.deactivate().unwrap();
        let restored = scratch.0.join("restored.sqlite");
        SqliteTaskStore::restore_inactive(&db, &restored).unwrap();
        assert_eq!(repeat_history(&restored, &load.id), audit);
        return;
    }
    let eligibility = matches!(
        stop,
        Some(StopCase::Eligibility | StopCase::EligibilityLostReply)
    );
    let sealing = eligibility
        || matches!(
            stop,
            Some(StopCase::Seal | StopCase::SealLostReply | StopCase::SealAuthorized)
        );
    if sealing {
        let declaration = store
            .submit_gated_consumption(&load, &request, operation, &writes)
            .unwrap();
        let fence = store
            .reserve_gated_consumption(&load.id, &worker, LEASE, &declaration, &intent)
            .unwrap()
            .unwrap();
        if matches!(stop, Some(StopCase::SealAuthorized)) {
            assert!(store.authorize_gated_dispatch(&fence).unwrap());
        }
    } else {
        store
            .submit_protected_consumption(&load, &request, operation, &writes)
            .unwrap();
        store
            .claim_protected(
                &load.id,
                &worker,
                LEASE,
                &protected_admission(&plan, operation, writes.clone()).unwrap(),
            )
            .unwrap()
            .unwrap();
    }
    let scope = intent.scope_digest();
    let mut inbox = Inbox::initialize(&inbox_path, &scope, &writes).unwrap();
    let confirmation = (stop.is_none() || matches!(stop, Some(StopCase::DeliveryWon)))
        .then(|| inbox.apply(&intent, &writes).unwrap()); // No native acknowledgement recorded.
    store.cancel(&load.id).unwrap();
    let hold = store.inspect_hold(&load.id).unwrap().unwrap();
    let deployment = store.deployment().clone();
    drop(store);
    let uid = rustix::process::geteuid().as_raw();
    let document = json!({"version":1,"socket":socket,"native_db":db,"inbox_db":inbox_path,"peer_uid":uid,
        "actor":"operator","reason":"inbox-committed","namespace":NS,"incarnation":deployment.incarnation,
        "run":"run","revision":"rev","task":"load","destination_scope":scope,"writes":[{"kind":"resource","name":"warehouse"}]});
    OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&config)
        .unwrap()
        .write_all(&serde_json::to_vec(&document).unwrap())
        .unwrap();
    let call = |action: &str, generation: i64| {
        flow()
            .arg(action)
            .arg(&socket)
            .args([
                &uid.to_string(),
                NS,
                &deployment.incarnation,
                "run",
                "rev",
                "load",
                &hold.summary.attempt,
                &generation.to_string(),
                "--json",
            ])
            .output()
            .unwrap()
    };
    let client = |generation| call("reconcile-inbox", generation);
    if sealing {
        let mut document = document;
        let config_fields = document.as_object_mut().unwrap();
        config_fields.remove("inbox_db");
        config_fields.remove("destination_scope");
        let generation = hold.summary.generation;
        document["seal"] = json!({"attempt":hold.summary.attempt,"hold_generation":generation,
            "epoch":hold.summary.epoch,"hold_reason":"cancelled_after_admission"});
        let history = || {
            result(
                flow()
                    .arg("seal")
                    .arg(&db)
                    .args(["run", "rev", "load", "--json"])
                    .output()
                    .unwrap(),
                true,
            )
        };
        let mut stale = document.clone();
        stale["seal"]["epoch"] = json!(hold.summary.epoch + 1);
        fs::write(&config, serde_json::to_vec(&stale).unwrap()).unwrap();
        let mut server = start_action(&config, &socket, 0o600, "serve-seal-once");
        assert_eq!(
            result(call("seal-non-start", generation), false)["error"]["code"],
            "STALE_RECOVERY_SELECTION"
        );
        assert!(server.0.wait().unwrap().success());
        fs::write(&config, serde_json::to_vec(&document).unwrap()).unwrap();
        let mut server = start_action(&config, &socket, 0o600, "serve-seal-once");
        assert_eq!(
            result(client(generation), false)["error"]["code"],
            "INVALID_ARGUMENTS"
        );
        assert!(server.0.wait().unwrap().success());
        assert_eq!(history()["data"]["found"], false);
        if matches!(stop, Some(StopCase::SealAuthorized)) {
            for _ in 0..2 {
                let mut server = start_action(&config, &socket, 0o600, "serve-seal-once");
                assert_eq!(
                    result(call("seal-non-start", generation), false)["error"]["code"],
                    "DISPATCH_SEAL_REFUSED_GATE_AUTHORIZED"
                );
                assert!(server.0.wait().unwrap().success());
            }
            assert_eq!(history()["data"]["found"], false);
            let reader = SqliteTaskStore::open_read_only(&db).unwrap();
            assert_eq!(reader.inspect_hold(&load.id).unwrap(), Some(hold));
            return;
        }
        let mut server = start_action(&config, &socket, 0o600, "serve-seal-once");
        if matches!(stop, Some(StopCase::SealLostReply)) {
            let mut stream = UnixStream::connect(&socket).unwrap();
            let frame = json!({"version":3,"namespace":NS,"incarnation":deployment.incarnation,
                "run":"run","revision":"rev","task":"load","attempt":hold.summary.attempt,"hold_generation":generation});
            stream
                .write_all(&serde_json::to_vec(&frame).unwrap())
                .unwrap();
            stream.shutdown(Shutdown::Both).unwrap();
            assert!(!server.0.wait().unwrap().success());
            let response: Value = serde_json::from_reader(server.0.stdout.take().unwrap()).unwrap();
            assert_eq!(
                response["error"]["code"],
                "DISPATCH_SEAL_UNKNOWN_CHECK_HISTORY"
            );
        } else if let Some(python) = python.filter(|_| !eligibility) {
            let output = Command::new(python)
                .args([
                    "-I",
                    "-B",
                    "-c",
                    r#"
import sys
sdk, flow, db, sock, uid, namespace, incarnation, attempt, generation = sys.argv[1:]
sys.path.insert(0, sdk)
from rflow import InboxHoldSelector, dispatch_seal_history, seal_non_start
selector = InboxHoldSelector(namespace, incarnation, 'run', 'rev', 'load', attempt, int(generation))
def history():
    return dispatch_seal_history(db, 'run', 'rev', 'load', native_executable=flow)
assert history() is None
seal_non_start(sock, int(uid), selector, native_executable=flow)
record = history()
assert record['decision'] == 'sealed_without_authorization'
assert record['authority']['incarnation'] == incarnation
assert record['original']['summary']['attempt'] == attempt
assert record['original']['summary']['generation'] == generation
"#,
                ])
                .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python"))
                .arg(env!("CARGO_BIN_EXE_rflow"))
                .arg(&db)
                .arg(&socket)
                .arg(uid.to_string())
                .arg(NS)
                .arg(&deployment.incarnation)
                .arg(&hold.summary.attempt)
                .arg(generation.to_string())
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(server.0.wait().unwrap().success());
        } else {
            assert_eq!(
                result(call("seal-non-start", generation), true)["data"]["sealed_without_authorization"],
                true
            );
            assert!(server.0.wait().unwrap().success());
        }
        assert!(!socket.exists());
        let audit = history();
        assert_eq!(audit["data"]["record"]["actor"], "operator");
        assert_eq!(
            audit["data"]["record"]["original"]["summary"]["attempt"],
            hold.summary.attempt
        );
        let reader = SqliteTaskStore::open_read_only(&db).unwrap();
        let mut writer = SqliteTaskStore::open(&db).unwrap();
        let mut replacement = invocation(
            "replacement",
            plan.digest().into(),
            intent.contract_digest(),
        );
        if eligibility {
            replacement.id.run = "replacement-run".into();
            replacement.id.revision = "replacement-rev".into();
        }
        writer
            .submit_gated_consumption(&replacement, &request, operation, &writes)
            .unwrap();
        if eligibility {
            drop(writer);
            eligibility_journey(
                (&config, &socket, &db),
                document,
                &deployment,
                &hold,
                &replacement.id,
                matches!(stop, Some(StopCase::EligibilityLostReply)),
                python,
            );
            assert_eq!(history()["data"], audit["data"]);
            assert_eq!(reader.inspect_hold(&load.id).unwrap(), Some(hold));
            assert!(reader.inspect_hold(&replacement.id).unwrap().is_none());
            assert!(reader.lookup_hold_release(&load.id).unwrap().is_none());
            assert_eq!(inbox.effect_count().unwrap(), 0);
            // A different invocation that only shares the write scope must still be blocked.
            let contender = invocation("contender", blob_digest(b"other-input"), contract.digest());
            let mut writer = SqliteTaskStore::open(&db).unwrap();
            writer.submit_scoped(&contender, &writes).unwrap();
            assert!(
                writer
                    .claim(&contender.id, &worker, LEASE)
                    .unwrap()
                    .is_none()
            );
            return;
        }
        let decision = flow_model::native_non_start::NonStartEligibilityRequest {
            authority: deployment.clone(),
            original: load.id.clone(),
            replacement: replacement.id.clone(),
            attempt: key(&hold.summary.attempt),
            hold_generation: generation,
            actor: key("eligibility-operator"),
            reason: key("replace-exact"),
        };
        assert!(writer.record_non_start_eligibility(&decision).unwrap());
        let audit = result(
            flow()
                .arg("eligibility")
                .arg(&db)
                .args(["run", "rev", "load", "--json"])
                .output()
                .unwrap(),
            true,
        );
        assert_eq!(
            audit["data"]["record"]["replacement"],
            json!(replacement.id)
        );
        assert_eq!(
            audit["data"]["record"]["hold_generation"],
            generation.to_string()
        );
        assert_eq!(audit["data"]["record"]["actor"], "eligibility-operator");
        if let Some(python) = python {
            let output = Command::new(python)
                .args([
                    "-I",
                    "-B",
                    "-c",
                    r#"
import sys
sdk, flow, db, attempt = sys.argv[1:]
sys.path.insert(0, sdk)
from rflow import non_start_eligibility_history
record = non_start_eligibility_history(db, 'run', 'rev', 'load', native_executable=flow)
assert record['attempt'] == attempt
assert record['replacement']['task'] == 'replacement'
assert record['actor'] == 'eligibility-operator'
"#,
                ])
                .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python"))
                .arg(env!("CARGO_BIN_EXE_rflow"))
                .arg(&db)
                .arg(&hold.summary.attempt)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        assert_eq!(reader.inspect_hold(&load.id).unwrap(), Some(hold));
        assert!(reader.lookup_hold_release(&load.id).unwrap().is_none());
        assert_eq!(inbox.effect_count().unwrap(), 0);
        return;
    }
    if let Some(stop) = stop {
        let stop_service = "serve-inbox-stop-once";
        let stop_client = "stop-and-release-inbox";
        let bad_config = |action: &str| {
            let output = flow()
                .arg(action)
                .arg(&config)
                .arg("--json")
                .output()
                .unwrap();
            assert_eq!(
                result(output, false)["error"]["code"],
                "INVALID_RECOVERY_CONFIG"
            );
            assert!(!socket.exists());
        };
        bad_config(stop_service);
        let generation = hold.summary.generation;
        let mut rejected = start(&config, &socket, 0o600);
        assert_eq!(
            result(call(stop_client, generation), false)["error"]["code"],
            "INVALID_ARGUMENTS"
        );
        assert!(rejected.0.wait().unwrap().success());
        let mut document = document;
        document["stop"] = json!({"attempt":hold.summary.attempt,"hold_generation":generation});
        fs::write(&config, serde_json::to_vec(&document).unwrap()).unwrap();
        bad_config("serve-inbox-once");
        let mut rejected = start_action(&config, &socket, 0o600, stop_service);
        assert_eq!(
            result(client(generation), false)["error"]["code"],
            "INVALID_ARGUMENTS"
        );
        assert!(rejected.0.wait().unwrap().success());
        let mut rejected = start_action(&config, &socket, 0o600, stop_service);
        assert_eq!(
            result(call(stop_client, generation + 1), false)["error"]["code"],
            "INBOX_STOP_DENIED"
        );
        assert!(rejected.0.wait().unwrap().success());
        assert_eq!(inbox.lookup(&intent).unwrap(), confirmation);
        let mut server = start_action(&config, &socket, 0o600, stop_service);
        if let Some(python) = python {
            let output = Command::new(python)
                .args([
                    "-I",
                    "-B",
                    "-c",
                    r#"
import sys
sdk, flow, db, socket, uid, namespace, incarnation, attempt, generation, outcome = sys.argv[1:]
sys.path.insert(0, sdk)
from rflow import InboxDeliveryWon, InboxHoldSelector, inbox_release_history, stop_and_release_inbox
selector = InboxHoldSelector(namespace, incarnation, 'run', 'rev', 'load', attempt, int(generation))
read = lambda: inbox_release_history(db, 'run', 'rev', 'load', native_executable=flow)
assert read() is None
try:
    stop_and_release_inbox(socket, int(uid), selector, native_executable=flow)
except InboxDeliveryWon:
    assert outcome == 'DeliveryWon'
    assert read() is None
else:
    assert outcome == 'Released'
    record = read()
    assert record['actor'] == 'operator'
    assert record['authority']['incarnation'] == incarnation
    assert record['original']['summary']['attempt'] == attempt
    assert record['original']['summary']['generation'] == generation
"#,
                ])
                .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python"))
                .arg(env!("CARGO_BIN_EXE_rflow"))
                .arg(&db)
                .arg(&socket)
                .arg(uid.to_string())
                .arg(NS)
                .arg(&deployment.incarnation)
                .arg(&hold.summary.attempt)
                .arg(generation.to_string())
                .arg(format!("{stop:?}"))
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(server.0.wait().unwrap().success());
        } else {
            match stop {
                StopCase::Seal
                | StopCase::SealLostReply
                | StopCase::SealAuthorized
                | StopCase::Eligibility
                | StopCase::EligibilityLostReply
                | StopCase::Repeat
                | StopCase::RepeatLostReply
                | StopCase::RepeatKeepHeld
                | StopCase::RepeatAbandon => unreachable!(),
                StopCase::Released => {
                    assert_eq!(
                        result(call(stop_client, generation), true)["data"]["exclusion_released"],
                        true
                    );
                    assert!(server.0.wait().unwrap().success());
                }
                StopCase::DeliveryWon => {
                    assert_eq!(
                        result(call(stop_client, generation), false)["error"]["code"],
                        "INBOX_DELIVERY_WON_RECONCILE_SEPARATELY"
                    );
                    assert!(server.0.wait().unwrap().success());
                }
                StopCase::LostReply => {
                    let mut stream = UnixStream::connect(&socket).unwrap();
                    let frame = json!({"version":2,"namespace":NS,"incarnation":deployment.incarnation,
                    "run":"run","revision":"rev","task":"load","attempt":hold.summary.attempt,"hold_generation":generation});
                    stream
                        .write_all(&serde_json::to_vec(&frame).unwrap())
                        .unwrap();
                    stream.shutdown(Shutdown::Both).unwrap();
                    assert!(!server.0.wait().unwrap().success());
                    let response: Value =
                        serde_json::from_reader(server.0.stdout.take().unwrap()).unwrap();
                    assert_eq!(
                        response["error"]["code"],
                        "INBOX_RELEASE_UNKNOWN_CHECK_HISTORY"
                    );
                }
            }
        }
        let release = result(
            flow()
                .arg("release")
                .arg(&db)
                .args(["run", "rev", "load", "--json"])
                .output()
                .unwrap(),
            true,
        );
        let store = SqliteTaskStore::open_read_only(&db).unwrap();
        if matches!(stop, StopCase::DeliveryWon) {
            assert_eq!(release["data"]["found"], false);
            assert_eq!(store.inspect_hold(&load.id).unwrap(), Some(hold));
            assert_eq!(inbox.effect_count().unwrap(), 1);
        } else {
            assert_eq!(release["data"]["record"]["actor"], "operator");
            assert_eq!(
                release["data"]["record"]["original"]["summary"]["generation"],
                generation.to_string()
            );
            assert_eq!(store.inspect_hold(&load.id).unwrap(), None);
            assert_eq!(
                inbox.apply(&intent, &writes),
                Err(flow_store::destination_inbox::InboxError::OperationStopped)
            );
            assert_eq!(inbox.effect_count().unwrap(), 0);
        }
        assert!(!socket.exists());
        return;
    }
    let history = || {
        result(
            flow()
                .arg("reconciliation")
                .arg(&db)
                .args(["run", "rev", "load", "--json"])
                .output()
                .unwrap(),
            true,
        )
    };
    if !drop_reply {
        let service = || {
            flow()
                .arg("serve-inbox-once")
                .arg(&config)
                .arg("--json")
                .output()
                .unwrap()
        };
        fs::set_permissions(&config, fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(
            result(service(), false)["error"]["code"],
            "INVALID_RECOVERY_CONFIG"
        );
        fs::set_permissions(&config, fs::Permissions::from_mode(0o600)).unwrap();
        let mut old_deployment = document.clone();
        old_deployment["incarnation"] = json!("old-incarnation");
        fs::write(&config, serde_json::to_vec(&old_deployment).unwrap()).unwrap();
        assert_eq!(
            result(service(), false)["error"]["code"],
            "INVALID_RECOVERY_CONFIG"
        );
        assert!(!socket.exists());
        fs::write(&config, serde_json::to_vec(&document).unwrap()).unwrap();
        fs::write(&socket, b"do not delete").unwrap();
        assert_eq!(
            result(service(), false)["error"]["code"],
            "RECOVERY_ENDPOINT_UNAVAILABLE"
        );
        assert_eq!(fs::read(&socket).unwrap(), b"do not delete");
        fs::remove_file(&socket).unwrap();
        let mut server = start(&config, &socket, 0o600);
        assert_eq!(
            result(client(hold.summary.generation + 1), false)["error"]["code"],
            "STALE_RECOVERY_SELECTION"
        );
        assert!(server.0.wait().unwrap().success());
        assert!(!socket.exists());
        assert_eq!(history()["data"]["found"], false);
        fs::set_permissions(&scratch.0, fs::Permissions::from_mode(0o2710)).unwrap();
        let mut other_peer = document.clone();
        other_peer["peer_uid"] = json!(uid ^ 1);
        fs::write(&config, serde_json::to_vec(&other_peer).unwrap()).unwrap();
        let mut server = start(&config, &socket, 0o660);
        assert_eq!(
            result(client(hold.summary.generation), false)["error"]["code"],
            "RECONCILIATION_DENIED"
        );
        assert!(server.0.wait().unwrap().success());
        assert!(!socket.exists());
        assert_eq!(history()["data"]["found"], false);
        fs::write(&config, serde_json::to_vec(&document).unwrap()).unwrap();
        fs::set_permissions(&scratch.0, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let mut server = start(&config, &socket, 0o600);
    if drop_reply {
        let mut stream = UnixStream::connect(&socket).unwrap();
        let bytes = serde_json::to_vec(&json!({"version":1,"namespace":NS,"incarnation":deployment.incarnation,
            "run":"run","revision":"rev","task":"load","attempt":hold.summary.attempt,"hold_generation":hold.summary.generation})).unwrap();
        stream.write_all(&bytes).unwrap();
        stream.shutdown(Shutdown::Both).unwrap();
        drop(stream);
        assert!(!server.0.wait().unwrap().success());
        let mut response = Vec::new();
        server
            .0
            .stdout
            .take()
            .unwrap()
            .read_to_end(&mut response)
            .unwrap();
        let response: Value = serde_json::from_slice(&response).unwrap();
        assert_eq!(
            response["error"]["code"],
            "RECONCILIATION_UNKNOWN_CHECK_HISTORY"
        );
    } else if let Some(python) = python {
        let output = Command::new(python)
            .args([
                "-I",
                "-B",
                "-c",
                r#"
import sys
sdk, flow, db, socket, uid, namespace, incarnation, attempt, generation = sys.argv[1:]
sys.path.insert(0, sdk)
from rflow import InboxHoldSelector, inbox_reconciliation_history, reconcile_inbox
selector = InboxHoldSelector(namespace, incarnation, 'run', 'rev', 'load', attempt, int(generation))
read = lambda: inbox_reconciliation_history(db, 'run', 'rev', 'load', native_executable=flow)
assert read() is None
assert reconcile_inbox(socket, int(uid), selector, native_executable=flow) is None
record = read()
assert record['actor'] == 'operator'
assert record['original']['summary']['attempt'] == attempt
assert record['original']['summary']['generation'] == generation
"#,
            ])
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python"))
            .arg(env!("CARGO_BIN_EXE_rflow"))
            .arg(&db)
            .arg(&socket)
            .arg(uid.to_string())
            .arg(NS)
            .arg(&deployment.incarnation)
            .arg(&hold.summary.attempt)
            .arg(hold.summary.generation.to_string())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(server.0.wait().unwrap().success());
    } else {
        assert_eq!(
            result(client(hold.summary.generation), true)["data"]["reconciled"],
            true
        );
        assert!(server.0.wait().unwrap().success());
    }
    assert!(!socket.exists());
    let record = history();
    assert_eq!(record["data"]["record"]["actor"], "operator");
    assert_eq!(
        record["data"]["record"]["destination_receipt_digest"],
        confirmation.unwrap().receipt_digest()
    );
    let mut replay = start(&config, &socket, 0o600);
    assert_eq!(
        result(client(hold.summary.generation), false)["error"]["code"],
        "STALE_RECOVERY_SELECTION"
    );
    assert!(replay.0.wait().unwrap().success());
    assert_eq!(history()["data"], record["data"]);
    assert_eq!(inbox.effect_count().unwrap(), 1);
}

fn repeat_history(db: &Path, id: &InvocationId) -> Value {
    result(
        flow()
            .arg("deliberate-repeat")
            .arg(db)
            .args([id.run.as_str(), &id.revision, &id.task, "--json"])
            .output()
            .unwrap(),
        true,
    )["data"]
        .clone()
}

fn repeat_journey(
    (config, socket, db): (&Path, &Path, &Path),
    deployment: &Deployment,
    hold: &HoldDetails,
    replacement: &InvocationId,
    lost_reply: bool,
    python: Option<&std::ffi::OsStr>,
) -> Value {
    const SERVICE: &str = "serve-repeat-once";
    const UNKNOWN: &str = "DELIBERATE_REPEAT_UNKNOWN_CHECK_HISTORY";
    const DENIED: &str = "DELIBERATE_REPEAT_DENIED";
    let uid = rustix::process::geteuid().as_raw();
    let uid_arg = uid.to_string();
    let summary = &hold.summary;
    let id = &summary.invocation;
    let generation = summary.generation.to_string();
    let exact = [
        uid_arg.as_str(),
        &deployment.namespace,
        &deployment.incarnation,
        &id.run,
        &id.revision,
        &id.task,
        &summary.attempt,
        &generation,
        &replacement.run,
        &replacement.revision,
        &replacement.task,
    ];
    let request = |action: &str, endpoint: &Path, args: &[&str]| {
        let mut command = flow();
        command.arg(action).arg(endpoint).args(args).arg("--json");
        command
    };
    let record = |args: &[&str]| {
        request("record-deliberate-repeat", socket, args)
            .output()
            .unwrap()
    };
    let sdk_client = |python: &std::ffi::OsStr, endpoint: &Path| {
        let mut command = Command::new(python);
        command
            .args([
                "-I",
                "-B",
                "-c",
                r#"
import json, sys
(sdk, flow, db, socket, expected, uid, namespace, incarnation, run, revision,
 task, attempt, generation, *replacement) = sys.argv[1:]
assert sys.version_info[:2] == (3, 13), sys.version
sys.path.insert(0, sdk)
from rflow import (
    DeliberateRepeatSelector, DeliberateRepeatUnknown, InboxHoldSelector,
    deliberate_repeat_history, record_deliberate_repeat,
)

hold = InboxHoldSelector(namespace, incarnation, run, revision, task, attempt, int(generation))
selector = DeliberateRepeatSelector(hold, *replacement)

def history(*invocation):
    return deliberate_repeat_history(db, *invocation, native_executable=flow)

assert history(run, revision, task) is None
try:
    assert record_deliberate_repeat(socket, int(uid), selector, native_executable=flow) is None
except DeliberateRepeatUnknown:
    assert expected == 'unknown'
else:
    assert expected == 'acknowledged'

# This is a separate read: do not retry the mutation on ambiguity.
assert history(*replacement) is None
print(json.dumps(history(run, revision, task)))
"#,
            ])
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python"))
            .arg(env!("CARGO_BIN_EXE_rflow"))
            .arg(db)
            .arg(endpoint)
            .arg(if lost_reply {
                "unknown"
            } else {
                "acknowledged"
            })
            .args(exact);
        command
    };
    let seal = json!({"attempt":summary.attempt,"hold_generation":summary.generation,
        "epoch":summary.epoch,"hold_reason":"cancelled_after_admission"});
    let mut document = json!({"version":1,"socket":socket,"native_db":db,"peer_uid":uid,
        "actor":"repeat-operator","reason":"repair","namespace":deployment.namespace,
        "incarnation":deployment.incarnation,"run":id.run,"revision":id.revision,"task":id.task,
        "writes":[{"kind":"resource","name":"warehouse"}],"repeat":seal});
    document["repeat"]["replacement_run"] = json!(replacement.run);
    document["repeat"]["replacement_revision"] = json!(replacement.revision);
    document["repeat"]["replacement_task"] = json!(replacement.task);
    document["repeat"]["risk"] = json!("possible_overlap_and_duplicate_effects");
    OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(config)
        .unwrap()
        .write_all(&serde_json::to_vec(&document).unwrap())
        .unwrap();
    let write_config =
        |value: &Value| fs::write(config, serde_json::to_vec(value).unwrap()).unwrap();

    let native_replay = !lost_reply && python.is_none();
    if native_replay {
        let mut eligibility_config = document.clone();
        let mut eligibility = eligibility_config
            .as_object_mut()
            .unwrap()
            .remove("repeat")
            .unwrap();
        eligibility.as_object_mut().unwrap().remove("risk").unwrap();
        eligibility["seal_actor"] = json!("seal-operator");
        eligibility["seal_reason"] = json!("verified");
        eligibility_config["eligibility"] = eligibility;
        let mut seal_config = document.clone();
        seal_config.as_object_mut().unwrap().remove("repeat");
        seal_config["seal"] = seal.clone();

        assert_invalid_config(config, socket, SERVICE, &eligibility_config);
        assert_invalid_config(config, socket, SERVICE, &seal_config);
        for mode in [
            "serve-eligibility-once",
            "serve-seal-once",
            "serve-inbox-once",
            "serve-inbox-stop-once",
        ] {
            assert_invalid_config(config, socket, mode, &document);
        }
        for (field, value) in [
            ("seal", seal),
            ("eligibility", eligibility_config["eligibility"].clone()),
            (
                "stop",
                json!({"attempt":summary.attempt,"hold_generation":summary.generation}),
            ),
            ("inbox_db", json!(db.with_file_name("inbox.sqlite"))),
            ("destination_scope", json!(blob_digest(b"scope"))),
        ] {
            let mut mixed = document.clone();
            mixed[field] = value;
            assert_invalid_config(config, socket, SERVICE, &mixed);
        }
        for field in ["seal_actor", "seal_reason"] {
            let mut mixed = document.clone();
            mixed["repeat"][field] = json!("not-repeat-policy");
            assert_invalid_config(config, socket, SERVICE, &mixed);
        }
        let mut unacknowledged = document.clone();
        unacknowledged["repeat"]
            .as_object_mut()
            .unwrap()
            .remove("risk");
        assert_invalid_config(config, socket, SERVICE, &unacknowledged);
        unacknowledged["repeat"]["risk"] = json!("assume_no_duplicate_effects");
        assert_invalid_config(config, socket, SERVICE, &unacknowledged);

        write_config(&eligibility_config);
        let mut server = start_action(config, socket, 0o600, "serve-eligibility-once");
        assert_eq!(
            result(record(&exact), false)["error"]["code"],
            "INVALID_ARGUMENTS"
        );
        assert!(server.0.wait().unwrap().success());

        write_config(&document);
        let mut server = start_action(config, socket, 0o600, SERVICE);
        assert_eq!(
            result(
                request("record-eligibility", socket, &exact)
                    .output()
                    .unwrap(),
                false
            )["error"]["code"],
            "INVALID_ARGUMENTS"
        );
        assert!(server.0.wait().unwrap().success());

        let wrong_generation = (summary.generation + 1).to_string();
        for (index, different) in [
            (6, "other-attempt"),
            (7, wrong_generation.as_str()),
            (8, "other-run"),
            (9, "other-revision"),
            (10, "other-task"),
        ] {
            let mut wrong = exact;
            wrong[index] = different;
            let mut server = start_action(config, socket, 0o600, SERVICE);
            assert_eq!(result(record(&wrong), false)["error"]["code"], DENIED);
            assert!(server.0.wait().unwrap().success());
        }
    }

    assert_eq!(repeat_history(db, id)["found"], false);
    let mut server = start_action(config, socket, 0o600, SERVICE);
    let sdk_audit: Option<Value> = if lost_reply {
        // Relay the actual CLI request to the real service, but shut down the
        // reply path before delivering EOF. The service commits to SQLite and
        // its subsequent reply fails; the CLI sees EOF with no answer.
        let proxy = socket.with_file_name("lost.sock");
        let listener = UnixListener::bind(&proxy).unwrap();
        fs::set_permissions(&proxy, fs::Permissions::from_mode(0o600)).unwrap();
        listener.set_nonblocking(true).unwrap();
        let mut client = Server(
            python
                .map_or_else(
                    || request("record-deliberate-repeat", &proxy, &exact),
                    |python| sdk_client(python, &proxy),
                )
                .stdout(Stdio::piped())
                .spawn()
                .unwrap(),
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        let downstream = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(
                        client.0.try_wait().unwrap().is_none(),
                        "client did not connect"
                    );
                    assert!(Instant::now() < deadline, "client did not connect");
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(err) => panic!("accept lost-reply client: {err}"),
            }
        };
        downstream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut frame = Vec::new();
        (&downstream).take(2049).read_to_end(&mut frame).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&frame).unwrap(),
            json!({
                "version":5,"namespace":deployment.namespace,"incarnation":deployment.incarnation,
                "run":id.run,"revision":id.revision,"task":id.task,"attempt":summary.attempt,
                "hold_generation":summary.generation,"replacement_run":replacement.run,
                "replacement_revision":replacement.revision,"replacement_task":replacement.task,
            })
        );
        let mut upstream = UnixStream::connect(socket).unwrap();
        upstream.write_all(&frame).unwrap();
        upstream.shutdown(Shutdown::Both).unwrap();
        assert!(!server.0.wait().unwrap().success());
        let response: Value = serde_json::from_reader(server.0.stdout.take().unwrap()).unwrap();
        assert_eq!(response["error"]["code"], UNKNOWN);
        drop(downstream);
        assert_eq!(client.0.wait().unwrap().success(), python.is_some());
        let response: Value = serde_json::from_reader(client.0.stdout.take().unwrap()).unwrap();
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        if python.is_some() {
            Some(response)
        } else {
            assert_eq!(response["error"]["code"], UNKNOWN);
            None
        }
    } else if let Some(python) = python {
        let output = sdk_client(python, socket).output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(server.0.wait().unwrap().success());
        Some(serde_json::from_slice(&output.stdout).unwrap())
    } else {
        assert_eq!(
            result(record(&exact), true)["data"],
            json!({"deliberate_repeat_recorded":true})
        );
        assert!(server.0.wait().unwrap().success());
        None
    };
    assert!(!socket.exists());
    let audit = repeat_history(db, id);
    if let Some(sdk_audit) = sdk_audit {
        assert_eq!(sdk_audit, audit["record"]);
    }
    if native_replay {
        let mut replay = start_action(config, socket, 0o600, SERVICE);
        assert_eq!(
            result(record(&exact), true)["data"],
            json!({"deliberate_repeat_recorded":true})
        );
        assert!(replay.0.wait().unwrap().success());
        assert!(!socket.exists());
        assert_eq!(repeat_history(db, id), audit);
    }
    audit
}

fn eligibility_journey(
    (config, socket, db): (&Path, &Path, &Path),
    seal_config: Value,
    deployment: &Deployment,
    hold: &HoldDetails,
    replacement: &InvocationId,
    lost_reply: bool,
    python: Option<&std::ffi::OsStr>,
) {
    const SERVICE: &str = "serve-eligibility-once";
    let uid = rustix::process::geteuid().as_raw().to_string();
    let summary = &hold.summary;
    let id = &summary.invocation;
    let generation = summary.generation.to_string();
    let selector = [
        uid.as_str(),
        &deployment.namespace,
        &deployment.incarnation,
        &id.run,
        &id.revision,
        &id.task,
        &summary.attempt,
        &generation,
    ];
    let exact = [&replacement.run, &replacement.revision, &replacement.task].map(String::as_str);
    let record = |selector: [&str; 8], replacement_selector: [&str; 3]| {
        flow()
            .arg("record-eligibility")
            .arg(socket)
            .args(selector)
            .args(replacement_selector)
            .arg("--json")
            .output()
            .unwrap()
    };
    let history = || {
        result(
            flow()
                .arg("eligibility")
                .arg(db)
                .args([id.run.as_str(), &id.revision, &id.task, "--json"])
                .output()
                .unwrap(),
            true,
        )
    };
    let write_config =
        |value: &Value| fs::write(config, serde_json::to_vec(value).unwrap()).unwrap();
    let invalid_config = |service: &str, value: &Value| {
        assert_invalid_config(config, socket, service, value);
    };

    let mut document = seal_config.clone();
    let seal = document.as_object_mut().unwrap().remove("seal").unwrap();
    document["actor"] = json!("eligibility-operator");
    document["reason"] = json!("replace-exact");
    document["eligibility"] = seal;
    let provisioned = &mut document["eligibility"];
    provisioned["seal_actor"] = seal_config["actor"].clone();
    provisioned["seal_reason"] = seal_config["reason"].clone();
    provisioned["replacement_run"] = json!(replacement.run);
    provisioned["replacement_revision"] = json!(replacement.revision);
    provisioned["replacement_task"] = json!(replacement.task);

    let native_replay = !lost_reply && python.is_none();
    if native_replay {
        invalid_config(SERVICE, &seal_config);
        invalid_config("serve-seal-once", &document);
        for (key, value) in [
            ("seal", seal_config["seal"].clone()),
            ("inbox_db", json!(db.with_file_name("inbox.sqlite"))),
            ("destination_scope", json!(blob_digest(b"scope"))),
        ] {
            let mut mixed = document.clone();
            mixed[key] = value;
            invalid_config(SERVICE, &mixed);
        }

        write_config(&seal_config);
        let mut server = start_action(config, socket, 0o600, "serve-seal-once");
        assert_eq!(
            result(record(selector, exact), false)["error"]["code"],
            "INVALID_ARGUMENTS"
        );
        assert!(server.0.wait().unwrap().success());

        write_config(&document);
        let mut server = start_action(config, socket, 0o600, SERVICE);
        let wrong_action = flow()
            .arg("seal-non-start")
            .arg(socket)
            .args(selector)
            .arg("--json")
            .output()
            .unwrap();
        assert_eq!(
            result(wrong_action, false)["error"]["code"],
            "INVALID_ARGUMENTS"
        );
        assert!(server.0.wait().unwrap().success());

        for i in 0..exact.len() {
            let mut wrong = exact;
            wrong[i] = "other";
            let mut server = start_action(config, socket, 0o600, SERVICE);
            assert_eq!(
                result(record(selector, wrong), false)["error"]["code"],
                "ELIGIBILITY_DENIED"
            );
            assert!(server.0.wait().unwrap().success());
        }
        let wrong_generation = (summary.generation + 1).to_string();
        let mut wrong = selector;
        wrong[7] = &wrong_generation;
        let mut server = start_action(config, socket, 0o600, SERVICE);
        assert_eq!(
            result(record(wrong, exact), false)["error"]["code"],
            "ELIGIBILITY_DENIED"
        );
        assert!(server.0.wait().unwrap().success());

        let mut stale = document.clone();
        stale["eligibility"]["seal_reason"] = json!("other-seal-reason");
        write_config(&stale);
        let mut server = start_action(config, socket, 0o600, SERVICE);
        assert_eq!(
            result(record(selector, exact), false)["error"]["code"],
            "STALE_RECOVERY_SELECTION"
        );
        assert!(server.0.wait().unwrap().success());
    }
    assert_eq!(history()["data"]["found"], false);
    write_config(&document);
    let mut server = start_action(config, socket, 0o600, SERVICE);
    if lost_reply {
        let frame = json!({"version":4,"namespace":deployment.namespace,"incarnation":deployment.incarnation,
            "run":id.run,"revision":id.revision,"task":id.task,"attempt":summary.attempt,
            "hold_generation":summary.generation,"replacement_run":replacement.run,
            "replacement_revision":replacement.revision,"replacement_task":replacement.task});
        let mut stream = UnixStream::connect(socket).unwrap();
        stream
            .write_all(&serde_json::to_vec(&frame).unwrap())
            .unwrap();
        stream.shutdown(Shutdown::Both).unwrap();
        assert!(!server.0.wait().unwrap().success());
        let response: Value = serde_json::from_reader(server.0.stdout.take().unwrap()).unwrap();
        assert_eq!(
            response["error"]["code"],
            "ELIGIBILITY_UNKNOWN_CHECK_HISTORY"
        );
    } else if let Some(python) = python {
        let output = Command::new(python)
            .args([
                "-I",
                "-B",
                "-c",
                r#"
import sys
(sdk, flow, db, socket, uid, namespace, incarnation, run, revision, task,
 attempt, generation, *replacement) = sys.argv[1:]
assert sys.version_info[:2] == (3, 13), sys.version
sys.path.insert(0, sdk)
from rflow import (
    InboxHoldSelector, NonStartEligibilitySelector,
    non_start_eligibility_history, record_non_start_eligibility,
)
hold = InboxHoldSelector(namespace, incarnation, run, revision, task, attempt, int(generation))
selector = NonStartEligibilitySelector(hold, *replacement)
def history():
    return non_start_eligibility_history(db, run, revision, task, native_executable=flow)
assert history() is None
assert record_non_start_eligibility(socket, int(uid), selector, native_executable=flow) is None
assert history() == {
    'authority': {'namespace': namespace, 'incarnation': incarnation},
    'original': {'run': run, 'revision': revision, 'task': task},
    'attempt': attempt,
    'hold_generation': generation,
    'replacement': dict(zip(('run', 'revision', 'task'), replacement, strict=True)),
    'actor': 'eligibility-operator',
    'reason': 'replace-exact',
}
"#,
            ])
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python"))
            .arg(env!("CARGO_BIN_EXE_rflow"))
            .arg(db)
            .arg(socket)
            .args(selector)
            .args(exact)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(server.0.wait().unwrap().success());
    } else {
        assert_eq!(
            result(record(selector, exact), true)["data"],
            json!({"eligibility_recorded":true})
        );
        assert!(server.0.wait().unwrap().success());
    }
    assert!(!socket.exists());
    let audit = history();
    assert_eq!(audit["data"]["found"], true);
    assert_eq!(
        audit["data"]["record"],
        json!({"authority":deployment,"original":id,"attempt":summary.attempt,
            "hold_generation":generation,"replacement":replacement,
            "actor":"eligibility-operator","reason":"replace-exact"})
    );
    if native_replay {
        let mut replay = start_action(config, socket, 0o600, SERVICE);
        assert_eq!(
            result(record(selector, exact), true)["data"],
            json!({"eligibility_recorded":true})
        );
        assert!(replay.0.wait().unwrap().success());
        assert!(!socket.exists());
        assert_eq!(history()["data"], audit["data"]);
    }
}

#[test]
fn cli_reconciles_the_selected_inbox_hold() {
    journey(false, None, None);
}

#[test]
fn lost_operator_reply_is_recoverable_from_passive_history() {
    journey(true, None, None);
}

#[test]
#[ignore = "requires RUSTFLOW_TEST_PYTHON pointing to Python 3.13"]
fn python_sdk_reconciles_through_native_socket_and_reads_history() {
    let python = std::env::var_os("RUSTFLOW_TEST_PYTHON").expect("set RUSTFLOW_TEST_PYTHON");
    journey(false, Some(&python), None);
}

#[test]
fn cli_stops_inbox_and_records_audited_release() {
    journey(false, None, Some(StopCase::Released));
}

#[test]
fn cli_stop_refuses_after_delivery() {
    journey(false, None, Some(StopCase::DeliveryWon));
}

#[test]
fn lost_inbox_stop_reply_is_recoverable_from_release_history() {
    journey(false, None, Some(StopCase::LostReply));
}

#[test]
#[ignore = "requires RUSTFLOW_TEST_PYTHON pointing to Python 3.13"]
fn python_sdk_stops_inbox_and_distinguishes_prior_delivery() {
    let python = std::env::var_os("RUSTFLOW_TEST_PYTHON").expect("set RUSTFLOW_TEST_PYTHON");
    for case in [StopCase::Released, StopCase::DeliveryWon] {
        journey(false, Some(&python), Some(case));
    }
}
