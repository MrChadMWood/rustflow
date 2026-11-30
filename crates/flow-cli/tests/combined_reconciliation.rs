#![cfg(target_os = "linux")]

use flow_model::{
    combined_reconciliation::ReconcileCombinedConsumption,
    identity::blob_digest,
    native_selection::CaptureSelectionRequest,
    native_task::{
        Cancellation, Completion, EmptyCapture, Invocation, InvocationId, LossPolicy,
        OutcomeStatus, TaskCommands,
    },
    protected_admission::StableKey,
    result_bundle::{
        Coverage, EmptyOutputSlot, MaterializedOutputContract, OutputEvidence, ProposedOutcome,
        ResultBundle,
    },
};
use flow_runtime::{
    destination_inbox::InboxRecovery,
    operator_recovery::{
        inbox_combined::{InboxCombinedVerifier, SqliteOutputProvenance, inbox_finality_digest},
        unix_combined::{CombinedReconciliationVerifier, PeerCombinedReconciliationGrant, wire},
    },
};
use flow_store::{
    destination_inbox::Inbox, native_artifacts::LocalArtifacts, native_task::SqliteTaskStore,
};
use serde_json::{Value, json};
use std::{
    ffi::OsStr,
    fs,
    io::ErrorKind,
    net::Shutdown,
    num::NonZeroU64,
    os::unix::{
        fs::{DirBuilderExt, PermissionsExt},
        net::{UnixListener, UnixStream},
    },
    path::{Path, PathBuf},
    process::{Command, Output},
    thread,
    time::{Duration, Instant},
};

const NAMESPACE: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
const LEASE_MS: u32 = 60_000;
const BYTE_LIMIT: u64 = 128;
const HISTORY: &str = "combined-reconciliation";

struct Scratch(PathBuf);

impl Scratch {
    fn new(case: &str) -> Self {
        let parent = Path::new("/tmp/opencode");
        let parent = if parent.is_dir() {
            parent.to_owned()
        } else {
            std::env::temp_dir()
        };
        let dir = parent.join(format!(
            "rustflow-cli-combined-{}-{case}",
            std::process::id()
        ));
        fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

fn id(task: &str) -> InvocationId {
    InvocationId {
        run: "original-run".into(),
        revision: "original-revision".into(),
        task: task.into(),
    }
}

fn key(value: &str) -> StableKey {
    StableKey::new(value).unwrap()
}

fn slot(asset: &str, coordinate: &str, binding: &str) -> EmptyOutputSlot {
    EmptyOutputSlot {
        asset: asset.into(),
        coordinate: format!("asset_coordinate:sha256:{}", coordinate.repeat(64)),
        binding: format!("asset_binding:sha256:{}", binding.repeat(64)),
    }
}

fn bundle(artifacts: &LocalArtifacts, outputs: &[(&EmptyOutputSlot, &[u8])]) -> ResultBundle {
    ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: None,
            checks: vec![],
            outputs: outputs
                .iter()
                .map(|(slot, payload)| OutputEvidence {
                    coordinate: slot.coordinate.clone(),
                    binding: slot.binding.clone(),
                    coverage: Coverage::Materialized(
                        artifacts.install(*payload, BYTE_LIMIT, deadline()).unwrap(),
                    ),
                })
                .collect(),
        },
    )
    .unwrap()
}

fn read(action: &str, db: &Path, id: &InvocationId, success: bool) -> Value {
    let output = Command::new(env!("CARGO_BIN_EXE_flow"))
        .args(["recovery", action])
        .arg(db)
        .args([&id.run, &id.revision, &id.task, "--json"])
        .output()
        .unwrap();
    assert_eq!(
        output.status.success(),
        success,
        "stdout: {}; stderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    assert!(output.stderr.is_empty(), "{:?}", output.stderr);
    let reply: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(reply["schema_version"], 1);
    assert_eq!(reply["operation_status"] == "OK", success);
    reply
}

fn assert_miss(action: &str, db: &Path, id: &InvocationId) {
    assert_eq!(
        read(action, db, id, true)["data"],
        json!({"invocation":id,"found":false,"record":null}),
    );
}

fn assert_sdk_history(python: &OsStr, db: &Path, corrupt_db: &Path, expected: &Value) {
    let output = Command::new(python)
        .args([
            "-I",
            "-B",
            "-c",
            r#"
import json
from pathlib import Path
import sys

sdk, flow, db, corrupt_db, invocation = sys.argv[1:]
assert sys.version_info[:2] == (3, 13), sys.version
sys.path.insert(0, sdk)
from flow_sdk import NativeCommandError, combined_reconciliation_history

flow, db, corrupt_db = map(Path, (flow, db, corrupt_db))
original = json.loads(invocation)
record = combined_reconciliation_history(db, **original, native_executable=flow)
assert type(record) is dict, record
print(json.dumps(record))

for field in ("run", "revision", "task"):
    wrong = {**original, field: "missing-" + field}
    assert combined_reconciliation_history(db, **wrong, native_executable=flow) is None, wrong

absent = db.with_name("absent.sqlite")
for path, code in ((corrupt_db, "CORRUPT_STORE"), (absent, "READ_FAILED")):
    try:
        combined_reconciliation_history(path, **original, native_executable=flow)
    except NativeCommandError as error:
        assert str(error) == code, error
    else:
        raise AssertionError(f"{code} must not be returned as a miss")
assert not absent.exists()
"#,
        ])
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python"))
        .arg(env!("CARGO_BIN_EXE_flow"))
        .arg(db)
        .arg(corrupt_db)
        .arg(expected["invocation"].to_string())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "SDK history: stdout: {}; stderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    let record: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(record, expected["record"]);
}

#[derive(Clone, Copy)]
enum Reply {
    Confirmed,
    Denied,
    Lost,
}

impl Reply {
    fn error(self) -> Option<&'static str> {
        match self {
            Self::Confirmed => None,
            Self::Denied => Some("OPERATOR_DENIED"),
            Self::Lost => Some("DECISION_UNCONFIRMED"),
        }
    }
}

fn client_command(
    python: Option<&OsStr>,
    socket: &Path,
    uid: u32,
    request: &ReconcileCombinedConsumption,
    reply: Reply,
) -> Command {
    let hold = &request.hold.summary;
    let invocation = &hold.invocation;
    let generation = hold.generation + i64::from(matches!(reply, Reply::Denied));
    let flow = env!("CARGO_BIN_EXE_flow");
    if let Some(python) = python {
        let mut cmd = Command::new(python);
        cmd.args([
            "-I",
            "-B",
            "-c",
            r#"
import json
from pathlib import Path
import sys

sdk, flow, socket, selector, expected = sys.argv[1:]
assert sys.version_info[:2] == (3, 13), sys.version
sys.path.insert(0, sdk)
from flow_sdk import (
    CombinedReconciliationUnknown, NativeCommandError, reconcile_combined_consumption,
)

try:
    reconcile_combined_consumption(
        Path(socket), **json.loads(selector), native_executable=Path(flow)
    )
except NativeCommandError as error:
    assert str(error) == expected, error
    assert isinstance(error, CombinedReconciliationUnknown) == (expected == "DECISION_UNCONFIRMED")
else:
    assert not expected, f"expected {expected}"
"#,
        ])
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python"))
        .arg(flow)
        .arg(socket)
        .arg(
            json!({
                "server_uid": uid,
                "namespace": request.authority.namespace,
                "incarnation": request.authority.incarnation,
                "run": invocation.run,
                "revision": invocation.revision,
                "task": invocation.task,
                "attempt": hold.attempt,
                "hold_generation": generation,
            })
            .to_string(),
        )
        .arg(reply.error().unwrap_or(""));
        cmd
    } else {
        let mut cmd = Command::new(flow);
        cmd.args(["recovery", "reconcile-combined"])
            .arg(socket)
            .arg(uid.to_string())
            .args([
                &request.authority.namespace,
                &request.authority.incarnation,
                &invocation.run,
                &invocation.revision,
                &invocation.task,
                &hold.attempt,
            ])
            .arg(generation.to_string())
            .arg("--json");
        cmd
    }
}

fn exchange(
    listener: &UnixListener,
    mut command: Command,
    serve: impl FnOnce(&mut UnixStream),
) -> Output {
    thread::scope(|scope| {
        let client = scope.spawn(move || command.output().unwrap());
        let until = deadline();
        let mut stream = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    if client.is_finished() {
                        panic!(
                            "client did not reach the private socket: {:?}",
                            client.join().unwrap()
                        );
                    }
                    assert!(Instant::now() < until, "client did not connect");
                    thread::sleep(Duration::from_millis(5));
                }
                Err(error) => panic!("accept: {error}"),
            }
        };
        serve(&mut stream);
        drop(stream);
        let output = client.join().unwrap();
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            ErrorKind::WouldBlock,
            "client retried"
        );
        output
    })
}

fn assert_client_reply(output: Output, python: Option<&OsStr>, expected: Reply) {
    let error = expected.error();
    assert_eq!(
        output.status.success(),
        python.is_some() || error.is_none(),
        "stdout: {}; stderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    assert!(output.stderr.is_empty(), "{:?}", output.stderr);
    if python.is_none() {
        let reply: Value = serde_json::from_slice(&output.stdout).unwrap();
        if let Some(error) = error {
            assert_eq!(reply["error"]["code"], error, "{reply}");
            assert!(reply["data"].is_null(), "{reply}");
        } else {
            assert_eq!(
                reply["data"],
                json!({"schema":1,"confirmed":true}),
                "{reply}"
            );
        }
    }
}

struct ObserveReply<V> {
    verifier: V,
    lose_reply: Option<UnixStream>,
    called: bool,
}

impl<V: CombinedReconciliationVerifier> CombinedReconciliationVerifier for ObserveReply<V> {
    fn verify_original(
        &mut self,
        request: &ReconcileCombinedConsumption,
    ) -> Result<(), flow_model::Error> {
        assert!(!self.called);
        self.called = true;
        self.verifier.verify_original(request)?;
        if let Some(stream) = &self.lose_reply {
            // The selector was received and evidence verified. Only the reply
            // is lost; the store must still be allowed to finish the decision.
            stream.shutdown(Shutdown::Write).unwrap();
        }
        Ok(())
    }
}

#[test]
fn combined_reconciliation_projects_exact_retained_history_without_live_evidence() {
    reconciliation_journey("history", None, None);
}

#[test]
#[ignore = "requires RUSTFLOW_TEST_PYTHON pointing to Python 3.13"]
fn sdk_reads_combined_reconciliation_history_through_native_cli() {
    let python = std::env::var_os("RUSTFLOW_TEST_PYTHON").expect("set RUSTFLOW_TEST_PYTHON");
    reconciliation_journey("sdk-history", Some(&python), None);
}

#[test]
fn cli_reconciles_combined_consumption_over_private_socket() {
    reconciliation_journey("cli-confirmed", None, Some(Reply::Confirmed));
    reconciliation_journey("cli-lost", None, Some(Reply::Lost));
}

#[test]
#[ignore = "requires RUSTFLOW_TEST_PYTHON pointing to Python 3.13"]
fn sdk_reconciles_combined_consumption_over_private_socket() {
    let python = std::env::var_os("RUSTFLOW_TEST_PYTHON").expect("set RUSTFLOW_TEST_PYTHON");
    reconciliation_journey("sdk-confirmed", Some(&python), Some(Reply::Confirmed));
    reconciliation_journey("sdk-lost", Some(&python), Some(Reply::Lost));
}

fn reconciliation_journey(case: &str, python: Option<&OsStr>, socket_reply: Option<Reply>) {
    let scratch = Scratch::new(case);
    let db = scratch.0.join("native store.sqlite");
    let inbox_path = scratch.0.join("destination.sqlite");
    let artifacts = LocalArtifacts::initialize(&scratch.0, NAMESPACE).unwrap();
    let mut store = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
    let worker = store.register_worker("worker").unwrap();

    let capture_slot = slot("captured-orders", "a", "b");
    let capture_contract = MaterializedOutputContract::new(vec![capture_slot.clone()]).unwrap();
    let capture_bundle = bundle(&artifacts, &[(&capture_slot, b"raw captured orders")]);
    let capture = EmptyCapture {
        source: "orders".into(),
        expected_revision: 0,
        next_cursor: blob_digest(b"cursor"),
        window: blob_digest(b"window"),
        schema: blob_digest(b"schema"),
    };
    let extract = Invocation {
        id: id("extract"),
        definition: blob_digest(b"extract definition"),
        inputs: blob_digest(b"poll"),
        output_contract: capture_contract.digest(),
        loss_policy: LossPolicy::Hold,
    };
    store
        .submit_capture_batch(&extract, &capture_contract, "orders", 0)
        .unwrap();
    let claim = store
        .claim(&extract.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    store
        .complete_local_capture_batch(
            &Completion {
                commit: "capture".into(),
                fence: claim.fence,
                status: OutcomeStatus::Succeeded,
                outcome: capture
                    .batch_outcome_digest(&capture_bundle.outcome_digest())
                    .unwrap(),
            },
            &capture_bundle,
            &capture,
            &artifacts,
            BYTE_LIMIT,
            deadline(),
        )
        .unwrap();
    let exact = [store.materializations("capture").unwrap()[0].id.clone()];
    let selection = CaptureSelectionRequest {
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

    let original = id("combined-load");
    let orders = slot("loaded-orders", "c", "d");
    let counts = slot("order-counts", "e", "f");
    let outputs = MaterializedOutputContract::new(vec![orders.clone(), counts.clone()]).unwrap();
    let writes = outputs.writes(NAMESPACE).unwrap();
    let operation = "load-orders";
    let contract = store
        .plan_combined_consumption(&selection, operation, &outputs, &writes)
        .unwrap();
    store
        .submit_planned_combined_consumption(
            original.clone(),
            blob_digest(b"load definition"),
            std::slice::from_ref(&extract.id.task),
            &selection,
            operation,
            &outputs,
            &writes,
        )
        .unwrap();
    let fence = store
        .reserve_combined_consumption(&original, &worker, LEASE_MS, &selection, &contract)
        .unwrap()
        .unwrap();
    assert!(store.authorize_gated_dispatch(&fence).unwrap());
    let intent = contract.intent();
    let mut inbox = Inbox::initialize(&inbox_path, &intent.scope_digest(), &writes).unwrap();
    let confirmation = inbox.apply(intent, &writes).unwrap();
    let original_outputs = bundle(
        &artifacts,
        &[
            (&orders, b"staged loaded orders"),
            (&counts, b"staged order count"),
        ],
    );
    assert!(
        store
            .record_combined_output_provenance(&fence, &original_outputs)
            .unwrap()
    );
    // Keep both evidence halves but lose their original native completion.
    assert_eq!(
        store.cancel(&original).unwrap(),
        Cancellation::HeldForRecovery
    );
    let hold = store.inspect_hold(&original).unwrap().unwrap();
    assert_miss(HISTORY, &db, &original);
    assert_eq!(store.inspect_hold(&original).unwrap(), Some(hold.clone()));
    let finality_digest = inbox_finality_digest(intent, &confirmation);
    let grant = PeerCombinedReconciliationGrant {
        uid: rustix::process::geteuid().as_raw(),
        decision: ReconcileCombinedConsumption {
            authority: store.deployment().clone(),
            hold,
            contract_digest: contract.digest(),
            actor: key("operator"),
            reason: key("verified-original-output"),
            commit: key("accept-original"),
            finality_digest,
            confirmation,
            bundle: original_outputs,
        },
    };
    let request = &grant.decision;
    let verifier = || {
        InboxCombinedVerifier::new(
            InboxRecovery::open(&inbox_path, &intent.scope_digest(), writes.clone()).unwrap(),
            intent.clone(),
            SqliteOutputProvenance::new(SqliteTaskStore::open_read_only(&db).unwrap()),
        )
    };
    let accepted = if let Some(reply) = socket_reply {
        let socket = scratch.0.join("reconcile.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        fs::set_permissions(&socket, fs::Permissions::from_mode(0o600)).unwrap();
        listener.set_nonblocking(true).unwrap();
        for expected in [Reply::Denied, reply] {
            let output = exchange(
                &listener,
                client_command(python, &socket, grant.uid, request, expected),
                |stream| {
                    let mut verifier = ObserveReply {
                        verifier: verifier(),
                        lose_reply: matches!(expected, Reply::Lost)
                            .then(|| stream.try_clone().unwrap()),
                        called: false,
                    };
                    let result = wire::serve_one(
                        stream,
                        &grant,
                        &mut store,
                        &mut verifier,
                        &artifacts,
                        BYTE_LIMIT,
                        deadline(),
                    );
                    assert_eq!(verifier.called, !matches!(expected, Reply::Denied));
                    if matches!(expected, Reply::Lost) {
                        assert_eq!(result.unwrap_err().kind(), ErrorKind::BrokenPipe);
                    } else {
                        result.unwrap();
                    }
                },
            );
            assert_client_reply(output, python, expected);
            if matches!(expected, Reply::Denied) {
                assert_miss(HISTORY, &db, &original);
                assert_eq!(
                    store.inspect_hold(&original).unwrap().as_ref(),
                    Some(&request.hold)
                );
            }
        }
        // After a missing reply, inspect passive history instead of submitting again.
        store
            .lookup_combined_reconciliation(&original)
            .unwrap()
            .unwrap()
            .result
    } else {
        let mut verifier = verifier();
        store
            .reconcile_combined_consumption(
                request,
                |candidate| verifier.verify_original(candidate).is_ok(),
                &artifacts,
                BYTE_LIMIT,
                deadline(),
            )
            .unwrap()
    };
    assert!(accepted.resolution_generation > request.hold.summary.generation);
    assert_eq!(store.inspect_hold(&original).unwrap(), None);
    assert!(store.lookup_hold_release(&original).unwrap().is_none());
    assert_eq!(inbox.effect_count().unwrap(), 1);

    // History must work with neither the inbox nor any payload bytes available.
    drop(inbox);
    fs::remove_file(&inbox_path).unwrap();
    drop(artifacts);
    fs::remove_dir_all(scratch.0.join(NAMESPACE)).unwrap();

    let confirmation: Value = serde_json::from_str(&request.confirmation.canonical_json()).unwrap();
    let bundle: Value = serde_json::from_slice(request.bundle.canonical_bytes()).unwrap();
    assert!(confirmation.is_object() && bundle.is_object());
    let expected = json!({"invocation":original,"found":true,"record":{
        "authority":request.authority,
        "original":{
            "summary":{
                "invocation":original,"attempt":fence.attempt,"epoch":fence.epoch,
                "generation":request.hold.summary.generation.to_string(),
                "reason":{"kind":"cancelled_after_admission"},
            },
            "namespace":NAMESPACE,
            "scopes":[{"kind":"asset","asset":"loaded-orders","partition":null},
                      {"kind":"asset","asset":"order-counts","partition":null}],
        },
        "actor":"operator","reason":"verified-original-output","commit":"accept-original",
        "resolution_generation":accepted.resolution_generation.to_string(),
        "contract_digest":request.contract_digest,"finality_digest":request.finality_digest,
        "confirmation":confirmation,"bundle":bundle,
        "outcome_digest":contract.outcome_digest(&request.confirmation, &request.bundle).unwrap(),
    }});
    let assert_hit = |db: &Path| assert_eq!(read(HISTORY, db, &original, true)["data"], expected);
    assert_hit(&db);
    for other in [
        InvocationId {
            run: "other-run".into(),
            ..original.clone()
        },
        InvocationId {
            revision: "other-revision".into(),
            ..original.clone()
        },
        id("other-task"),
        extract.id,
    ] {
        assert_miss(HISTORY, &db, &other);
    }
    assert_miss("reconciliation", &db, &original);

    store.deactivate().unwrap();
    let restored_path = scratch.0.join("inactive.sqlite");
    let mut restored = SqliteTaskStore::restore_inactive(&db, &restored_path).unwrap();
    assert_hit(&restored_path);
    assert_ne!(restored.activate_restored().unwrap(), request.authority);
    assert_hit(&restored_path);
    drop(restored);

    // Same-length, well-formed digest substitution damages only the retained
    // audit binding. Close the last connection before modifying the file.
    let original_digest = request.finality_digest.as_bytes();
    let mut bytes = fs::read(&restored_path).unwrap();
    let offsets: Vec<_> = bytes
        .windows(original_digest.len())
        .enumerate()
        .filter_map(|(offset, bytes)| (bytes == original_digest).then_some(offset))
        .collect();
    let [offset] = offsets.as_slice() else {
        panic!("expected exactly one persisted finality digest, got {offsets:?}");
    };
    bytes[*offset..*offset + original_digest.len()]
        .copy_from_slice(blob_digest(b"corrupted finality pin").as_bytes());
    fs::write(&restored_path, bytes).unwrap();
    let corrupt = read(HISTORY, &restored_path, &original, false);
    assert_eq!(corrupt["error"]["code"], "CORRUPT_STORE");
    assert!(corrupt["data"].is_null(), "{corrupt}");
    assert_miss(HISTORY, &restored_path, &id("other-task"));
    if let Some(python) = python {
        assert_sdk_history(python, &db, &restored_path, &expected);
    }
}

#[test]
fn combined_reconciliation_reports_read_failure_without_creating_a_database() {
    let scratch = Scratch::new("missing");
    let db = scratch.0.join("absent.sqlite");
    let reply = read(HISTORY, &db, &id("combined-load"), false);
    assert_eq!(reply["error"]["code"], "READ_FAILED");
    assert!(reply["data"].is_null(), "{reply}");
    assert!(!reply.to_string().contains("absent.sqlite"));
    assert!(!db.exists());
}
