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
        net::UnixStream,
    },
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    time::{Duration, Instant},
};

fn flow() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_flow"));
    command.arg("recovery");
    command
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

#[derive(Debug, Clone, Copy)]
enum StopCase {
    Released,
    LostReply,
    DeliveryWon,
    Seal,
    SealLostReply,
    Eligibility,
    EligibilityLostReply,
    RepeatHistory,
}

#[test]
fn cli_reads_deliberate_repeat_without_authorizing_a_claim() {
    journey(false, None, Some(StopCase::RepeatHistory));
}

#[test]
#[ignore = "requires RUSTFLOW_TEST_PYTHON pointing to Python 3.13"]
fn python_sdk_reads_deliberate_repeat_history() {
    let python = std::env::var_os("RUSTFLOW_TEST_PYTHON").expect("set RUSTFLOW_TEST_PYTHON");
    journey(false, Some(&python), Some(StopCase::RepeatHistory));
}

#[test]
fn cli_seals_exact_hold_without_releasing_it() {
    journey(false, None, Some(StopCase::Seal));
}

#[test]
fn lost_seal_reply_is_recoverable_from_passive_history() {
    journey(false, None, Some(StopCase::SealLostReply));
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
    if matches!(stop, Some(StopCase::RepeatHistory)) {
        use flow_model::native_repeat::{DeliberateRepeatRequest, RepeatRisk};

        let replacement = invocation("repeat", plan.digest().into(), intent.contract_digest());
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
        let history = |path: &Path, task: &str| {
            result(
                flow()
                    .arg("deliberate-repeat")
                    .arg(path)
                    .args(["run", "rev", task, "--json"])
                    .output()
                    .unwrap(),
                true,
            )["data"]
                .clone()
        };
        assert_eq!(history(&db, "load")["found"], false);
        let decision = DeliberateRepeatRequest {
            authority: store.deployment().clone(),
            original: hold.clone(),
            replacement: replacement.id.clone(),
            actor: key("repeat-operator"),
            reason: key("repair"),
            risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
        };
        assert!(store.record_deliberate_repeat(&decision).unwrap());
        let audit = history(&db, "load");
        assert_eq!(
            audit,
            json!({"invocation":load.id,"found":true,"record":{
            "authority":decision.authority,"original":{"summary":{"invocation":load.id,"attempt":hold.summary.attempt,
            "epoch":hold.summary.epoch,"generation":hold.summary.generation.to_string(),"reason":{"kind":"cancelled_after_admission"}},
            "namespace":NS,"scopes":[{"kind":"resource","name":"warehouse"}]},"actor":"repeat-operator",
            "reason":"repair","replacement":replacement.id,"risk":"possible_overlap_and_duplicate_effects"}})
        );
        assert_eq!(history(&db, "repeat")["found"], false);
        if let Some(python) = python {
            let output = Command::new(python)
                .args([
                    "-I",
                    "-B",
                    "-c",
                    r#"
import json, sys
sdk, flow, db = sys.argv[1:]
sys.path.insert(0, sdk)
from flow_sdk import deliberate_repeat_history
assert deliberate_repeat_history(db, 'run', 'rev', 'repeat', native_executable=flow) is None
print(json.dumps(deliberate_repeat_history(db, 'run', 'rev', 'load', native_executable=flow)))
"#,
                ])
                .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python"))
                .arg(env!("CARGO_BIN_EXE_flow"))
                .arg(&db)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert_eq!(
                serde_json::from_slice::<Value>(&output.stdout).unwrap(),
                audit["record"]
            );
        }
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
        assert_eq!(history(&restored, "load"), audit);
        return;
    }
    let eligibility = matches!(
        stop,
        Some(StopCase::Eligibility | StopCase::EligibilityLostReply)
    );
    let sealing = eligibility || matches!(stop, Some(StopCase::Seal | StopCase::SealLostReply));
    if sealing {
        let declaration = store
            .submit_gated_consumption(&load, &request, operation, &writes)
            .unwrap();
        store
            .reserve_gated_consumption(&load.id, &worker, LEASE, &declaration, &intent)
            .unwrap()
            .unwrap();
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
from flow_sdk import InboxHoldSelector, dispatch_seal_history, seal_non_start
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
                .arg(env!("CARGO_BIN_EXE_flow"))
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
from flow_sdk import non_start_eligibility_history
record = non_start_eligibility_history(db, 'run', 'rev', 'load', native_executable=flow)
assert record['attempt'] == attempt
assert record['replacement']['task'] == 'replacement'
assert record['actor'] == 'eligibility-operator'
"#,
                ])
                .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python"))
                .arg(env!("CARGO_BIN_EXE_flow"))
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
                .args(["-I", "-B", "-c", r#"
import sys
sdk, flow, db, socket, uid, namespace, incarnation, attempt, generation, outcome = sys.argv[1:]
sys.path.insert(0, sdk)
from flow_sdk import InboxDeliveryWon, InboxHoldSelector, inbox_release_history, stop_and_release_inbox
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
"#])
                .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python"))
                .arg(env!("CARGO_BIN_EXE_flow"))
                .arg(&db).arg(&socket).arg(uid.to_string()).arg(NS).arg(&deployment.incarnation)
                .arg(&hold.summary.attempt).arg(generation.to_string()).arg(format!("{stop:?}"))
                .output().unwrap();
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
                | StopCase::Eligibility
                | StopCase::EligibilityLostReply
                | StopCase::RepeatHistory => unreachable!(),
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
from flow_sdk import InboxHoldSelector, inbox_reconciliation_history, reconcile_inbox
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
            .arg(env!("CARGO_BIN_EXE_flow"))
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
        write_config(value);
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
        let status = loop {
            if let Some(status) = process.0.try_wait().unwrap() {
                break status;
            }
            assert!(
                !socket.exists(),
                "invalid config unexpectedly bound a socket"
            );
            assert!(Instant::now() < deadline, "invalid config was not rejected");
            std::thread::sleep(Duration::from_millis(10));
        };
        assert!(!status.success());
        let response: Value = serde_json::from_reader(process.0.stdout.take().unwrap()).unwrap();
        assert_eq!(response["error"]["code"], "INVALID_RECOVERY_CONFIG");
        assert!(!socket.exists());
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
from flow_sdk import (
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
            .arg(env!("CARGO_BIN_EXE_flow"))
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
