#![cfg(target_os = "linux")]

use flow_model::{
    identity::blob_digest,
    native_dispatch_gate::SealDispatchGate,
    native_repeat::RepeatRisk,
    native_task::{Cancellation, Invocation, InvocationId, LossPolicy, TaskCommands},
    once_recovery::{OnceRecoveryAction, OnceRecoveryRequest},
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_store::native_task::SqliteTaskStore;
use serde_json::{Value, json};
use std::{
    ffi::OsStr,
    fs::{self, OpenOptions},
    io::{ErrorKind, Read, Write},
    net::Shutdown,
    os::unix::{
        fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
        net::{SocketAddr, UnixListener, UnixStream},
    },
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    sync::atomic::{AtomicUsize, Ordering},
    thread,
    time::{Duration, Instant},
};

const SPACE: &str = "once-cli-fixture";
const LEASE_MS: u32 = 60_000;
const TIMEOUT: Duration = Duration::from_secs(5);
const SERVICE: &str = "serve-once-recovery-once";
const RECORD: &str = "record-once-recovery";
const SERVICE_SOCKET: &str = "once.sock";
const PROXY_SOCKET: &str = "proxy.sock";

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let parent = std::env::temp_dir()
            .canonicalize()
            .expect("resolve fixture temp directory (TMPDIR on Linux)");
        loop {
            let nonce = NEXT.fetch_add(1, Ordering::Relaxed);
            let dir = parent.join(format!("rf-once-{:x}-{nonce:x}", std::process::id()));
            // Bound the actual absolute paths before creating any fixture
            // state. Do not silently switch to another temp root if too long.
            for name in [SERVICE_SOCKET, PROXY_SOCKET] {
                SocketAddr::from_pathname(dir.join(name))
                    .expect("once-recovery socket path does not fit; set a shorter TMPDIR");
            }
            match fs::DirBuilder::new().mode(0o700).create(&dir) {
                Ok(()) => {
                    let scratch = Self(dir);
                    assert_eq!(
                        scratch.0.metadata().unwrap().permissions().mode() & 0o7777,
                        0o700
                    );
                    return scratch;
                }
                Err(error) if error.kind() == ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("create once-recovery fixture directory: {error}"),
            }
        }
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn scratch_is_private_isolated_and_scoped_to_platform_temp() {
    let expected = std::env::temp_dir().canonicalize().unwrap();
    let first = Scratch::new();
    let second = Scratch::new();
    assert_ne!(first.0, second.0);
    for scratch in [&first, &second] {
        assert_eq!(scratch.0.parent(), Some(expected.as_path()));
    }
    let first_path = first.0.clone();
    let second_path = second.0.clone();
    drop(first);
    assert!(!first_path.exists());
    assert!(second_path.is_dir());
    drop(second);
    assert!(!second_path.exists());
}

fn key(s: &str) -> StableKey {
    StableKey::new(s).unwrap()
}

fn invocation_id(run: &str, revision: &str, task: &str) -> InvocationId {
    InvocationId {
        run: run.into(),
        revision: revision.into(),
        task: task.into(),
    }
}

fn invocation(id: &InvocationId) -> Invocation {
    Invocation {
        id: id.clone(),
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"inputs"),
        output_contract: blob_digest(b"output"),
        loss_policy: LossPolicy::Hold,
    }
}

fn flow(action: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_flow"));
    command.args(["recovery", action]);
    command
}

fn result(output: Output, success: bool) -> Value {
    assert_eq!(
        output.status.success(),
        success,
        "stdout: {}; stderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    assert!(output.stderr.is_empty(), "{:?}", output.stderr);
    serde_json::from_slice(&output.stdout).unwrap()
}

fn read(db: &Path, id: &InvocationId, success: bool) -> Value {
    result(
        flow("once-recovery")
            .arg(db)
            .args([&id.run, &id.revision, &id.task])
            .arg("--json")
            .output()
            .unwrap(),
        success,
    )
}

fn assert_miss(db: &Path, id: &InvocationId) {
    assert_eq!(
        read(db, id, true)["data"],
        json!({"invocation":id,"found":false,"record":null}),
    );
}

#[test]
fn sqlite_once_recovery_reads_exact_non_start_and_seal_evidence() {
    recovery_journey("non_start", true, Journey::Store);
}

#[test]
fn sqlite_once_recovery_reads_exact_repeat_and_duplicate_effects_risk() {
    recovery_journey("deliberate_repeat", false, Journey::Store);
}

#[test]
fn cli_records_and_replays_non_start_without_authorizing_dispatch() {
    recovery_journey(
        "non_start",
        true,
        Journey::Socket(RecordClient::Cli, Reply::Deliver),
    );
}

#[test]
fn cli_records_and_replays_deliberate_repeat_without_authorizing_dispatch() {
    recovery_journey(
        "deliberate_repeat",
        false,
        Journey::Socket(RecordClient::Cli, Reply::Deliver),
    );
}

#[test]
fn cli_reports_lost_committed_reply_and_finds_audit_in_history() {
    recovery_journey(
        "non_start",
        true,
        Journey::Socket(RecordClient::Cli, Reply::Drop),
    );
    recovery_journey(
        "deliberate_repeat",
        false,
        Journey::Socket(RecordClient::Cli, Reply::Drop),
    );
}

#[test]
#[ignore = "requires RUSTFLOW_TEST_PYTHON pointing to Python 3.13"]
fn sdk_reads_once_recovery_history_through_native_cli() {
    let python = std::env::var_os("RUSTFLOW_TEST_PYTHON").expect("set RUSTFLOW_TEST_PYTHON");
    recovery_journey("non_start", true, Journey::SdkHistory(&python));
    recovery_journey("deliberate_repeat", false, Journey::SdkHistory(&python));
}

#[test]
#[ignore = "requires RUSTFLOW_TEST_PYTHON pointing to Python 3.13"]
fn sdk_records_and_replays_both_once_recovery_actions_through_native_cli() {
    let python = std::env::var_os("RUSTFLOW_TEST_PYTHON").expect("set RUSTFLOW_TEST_PYTHON");
    let client = RecordClient::Sdk(&python);
    recovery_journey("non_start", true, Journey::Socket(client, Reply::Deliver));
    recovery_journey(
        "deliberate_repeat",
        false,
        Journey::Socket(client, Reply::Deliver),
    );
}

#[test]
#[ignore = "requires RUSTFLOW_TEST_PYTHON pointing to Python 3.13"]
fn sdk_reports_lost_committed_once_recovery_reply_and_reads_history_without_retry() {
    let python = std::env::var_os("RUSTFLOW_TEST_PYTHON").expect("set RUSTFLOW_TEST_PYTHON");
    let client = RecordClient::Sdk(&python);
    recovery_journey("non_start", true, Journey::Socket(client, Reply::Drop));
    recovery_journey(
        "deliberate_repeat",
        false,
        Journey::Socket(client, Reply::Drop),
    );
}

fn assert_sdk_history(python: &OsStr, db: &Path, expected_record: &Value) {
    let output = Command::new(python)
        .args([
            "-I",
            "-B",
            "-c",
            r#"
import json
from pathlib import Path
import sys

sdk, flow, db, expected = sys.argv[1:]
assert sys.version_info[:2] == (3, 13), sys.version
sys.path.insert(0, sdk)
from flow_sdk import NativeCommandError, once_recovery_history

db = Path(db)
flow = Path(flow)
expected = json.loads(expected)
original = expected["original"]["summary"]["invocation"]
record = once_recovery_history(db, **original, native_executable=flow)
assert record == expected, (record, expected)

for field in ("run", "revision", "task"):
    wrong = {**original, field: "missing-" + field}
    assert once_recovery_history(db, **wrong, native_executable=flow) is None, wrong
assert once_recovery_history(db, **expected["replacement"], native_executable=flow) is None

absent = db.with_name("absent.sqlite")
try:
    once_recovery_history(absent, **original, native_executable=flow)
except NativeCommandError as error:
    assert str(error) == "READ_FAILED", error
else:
    raise AssertionError("a database read failure must not be returned as a miss")
assert not absent.exists()
"#,
        ])
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python"))
        .arg(env!("CARGO_BIN_EXE_flow"))
        .arg(db)
        .arg(expected_record.to_string())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "SDK audit {}: stdout: {}; stderr: {}",
        expected_record["action"],
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}

enum Journey<'a> {
    Store,
    SdkHistory(&'a OsStr),
    Socket(RecordClient<'a>, Reply),
}

#[derive(Clone, Copy)]
enum RecordClient<'a> {
    Cli,
    Sdk(&'a OsStr),
}

#[derive(Clone, Copy)]
enum Reply {
    Deliver,
    Drop,
}

fn recovery_journey(action_label: &str, non_start: bool, journey: Journey<'_>) {
    let scratch = Scratch::new();
    let db = scratch.0.join("native store.sqlite");
    let mut store = SqliteTaskStore::initialize(&db, SPACE).unwrap();
    let authority = store.deployment().clone();
    let worker = store.register_worker("worker").unwrap();
    let original = invocation_id("original-run", "original-rev", "original-task");
    let replacement = invocation_id("replacement-run", "replacement-rev", "replacement-task");
    let scopes = WriteSet::new(
        key(SPACE),
        &[
            WriteScope::Asset {
                asset: key("orders"),
                partition: Some(key("today")),
            },
            WriteScope::Resource(key("export")),
        ],
    )
    .unwrap();
    store
        .submit_gated_once(&invocation(&original), &scopes)
        .unwrap();
    store
        .submit_gated_once(&invocation(&replacement), &scopes)
        .unwrap();
    let fence = store
        .reserve_gated_once(&original, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    if !non_start {
        assert!(store.authorize_gated_dispatch(&fence).unwrap());
    }
    assert_eq!(
        store.cancel(&original).unwrap(),
        Cancellation::HeldForRecovery
    );
    let hold = store.inspect_hold(&original).unwrap().unwrap();
    let original_view = json!({
        "summary":{
            "invocation":original,"attempt":fence.attempt,"epoch":fence.epoch,
            "generation":hold.summary.generation.to_string(),
            "reason":{"kind":"cancelled_after_admission"}
        },
        "namespace":SPACE,
        "scopes":[{"kind":"asset","asset":"orders","partition":"today"},
                  {"kind":"resource","name":"export"}]
    });
    let (action, evidence) = if non_start {
        let seal = SealDispatchGate {
            authority: authority.clone(),
            hold: hold.clone(),
            actor: key("seal-operator"),
            reason: key("never-authorized"),
        };
        assert!(store.seal_dispatch_without_authorization(&seal).unwrap());
        let retained = store.lookup_dispatch_gate_seal(&original).unwrap().unwrap();
        (
            OnceRecoveryAction::NonStart {
                seal: Box::new(retained),
            },
            json!({"authority":authority,"original":original_view,
                   "actor":"seal-operator","reason":"never-authorized"}),
        )
    } else {
        (
            OnceRecoveryAction::DeliberateRepeat {
                risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
            },
            json!({"risk":"possible_overlap_and_duplicate_effects"}),
        )
    };

    // A live hold (and any non-start seal) is not itself a recovery decision.
    assert_miss(&db, &original);
    let decision = OnceRecoveryRequest {
        authority: authority.clone(),
        original: hold.clone(),
        replacement: replacement.clone(),
        actor: key("recovery-operator"),
        reason: key("operator-reviewed"),
        action,
    };
    let seal_before = store.lookup_dispatch_gate_seal(&original).unwrap();
    match journey {
        Journey::Store | Journey::SdkHistory(_) => {
            assert!(store.record_once_recovery(&decision).unwrap());
        }
        Journey::Socket(client, reply) => record_through_socket(&db, &decision, client, reply),
    }
    let expected = json!({"invocation":original,"found":true,"record":{
        "authority":authority,"original":original_view,"replacement":replacement,
        "actor":"recovery-operator","reason":"operator-reviewed",
        "action":action_label,"evidence":evidence
    }});
    if let Journey::SdkHistory(python) | Journey::Socket(RecordClient::Sdk(python), _) = journey {
        // The SDK mutation receives no database path. Read the exact retained
        // audit separately, after checking for retry on the lost-reply path.
        assert_sdk_history(python, &db, &expected["record"]);
    }
    assert_eq!(read(&db, &original, true)["data"], expected);
    for wrong in [
        invocation_id("other-run", &original.revision, &original.task),
        invocation_id(&original.run, "other-rev", &original.task),
        invocation_id(&original.run, &original.revision, "other-task"),
        replacement.clone(),
    ] {
        assert_miss(&db, &wrong);
    }
    // Recording and reading the audit neither release the hold nor give an
    // ordinary reservation permission to start.
    assert_eq!(store.inspect_hold(&original).unwrap(), Some(hold));
    assert_eq!(store.lookup_hold_release(&original).unwrap(), None);
    assert_eq!(
        store.lookup_dispatch_gate_seal(&original).unwrap(),
        seal_before
    );
    // The resource carries no once guard; an ordinary claim on it exercises
    // the live write exclusion independently of the asset's durable guard.
    let overlap = invocation_id("resource-overlap", "rev", "task");
    let resource = WriteSet::new(key(SPACE), &[WriteScope::Resource(key("export"))]).unwrap();
    store
        .submit_scoped(&invocation(&overlap), &resource)
        .unwrap();
    assert!(store.claim(&overlap, &worker, LEASE_MS).unwrap().is_none());
    assert!(
        store
            .reserve_gated_once(&replacement, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    // Only the distinct trusted spend may reserve the replacement. It also
    // revalidates that all asset guards are still owned by the original.
    let replacement_fence = store
        .reserve_once_recovery(&decision, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(replacement_fence.invocation, replacement);
    assert_eq!(store.inspect_hold(&original).unwrap(), None);
    assert_eq!(read(&db, &original, true)["data"], expected);
}

struct Process(Child);

impl Process {
    fn spawn(command: &mut Command) -> Self {
        Self(
            command
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        )
    }

    fn finish(&mut self) -> Output {
        let deadline = Instant::now() + TIMEOUT;
        let status = loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                break status;
            }
            assert!(Instant::now() < deadline, "CLI process did not exit");
            thread::sleep(Duration::from_millis(10));
        };
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        self.0
            .stdout
            .take()
            .unwrap()
            .read_to_end(&mut stdout)
            .unwrap();
        self.0
            .stderr
            .take()
            .unwrap()
            .read_to_end(&mut stderr)
            .unwrap();
        Output {
            status,
            stdout,
            stderr,
        }
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn start_service(config: &Path, socket: &Path) -> Process {
    let mut server = Process::spawn(flow(SERVICE).arg(config).arg("--json"));
    let deadline = Instant::now() + TIMEOUT;
    while !fs::symlink_metadata(socket).is_ok_and(|m| m.permissions().mode() & 0o7777 == 0o600) {
        if server.0.try_wait().unwrap().is_some() {
            let output = server.finish();
            panic!("service exited before listening: {output:?}");
        }
        assert!(Instant::now() < deadline, "service did not become ready");
        thread::sleep(Duration::from_millis(10));
    }
    server
}

fn request(action: &str, socket: &Path, args: &[&str]) -> Command {
    let mut command = flow(action);
    command.arg(socket).args(args).arg("--json");
    command
}

impl RecordClient<'_> {
    fn command(self, socket: &Path, exact: &[&str]) -> Command {
        let Self::Sdk(python) = self else {
            return request(RECORD, socket, exact);
        };
        let mut command = Command::new(python);
        command
            .args([
                "-I",
                "-B",
                "-c",
                r#"
import json
from pathlib import Path
import sys

sdk, flow, socket, uid, *exact = sys.argv[1:]
assert sys.version_info[:2] == (3, 13), sys.version
sys.path.insert(0, sdk)
from flow_sdk import (
    InboxHoldSelector, OnceRecoverySelector, OnceRecoveryUnknown, record_once_recovery,
)

namespace, incarnation, run, revision, task, attempt, generation, *replacement = exact
hold = InboxHoldSelector(namespace, incarnation, run, revision, task, attempt, int(generation))
selector = OnceRecoverySelector(hold, *replacement)
try:
    retained = record_once_recovery(Path(socket), int(uid), selector, native_executable=Path(flow))
except OnceRecoveryUnknown:
    print(json.dumps({"unknown": True}))
else:
    assert type(retained) is bool, retained
    print(json.dumps({"retained": retained}))
"#,
            ])
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python"))
            .arg(env!("CARGO_BIN_EXE_flow"))
            .arg(socket)
            .args(exact);
        command
    }

    fn assert_ack(self, output: Output, retained: bool) {
        match self {
            Self::Cli => assert_eq!(
                result(output, true)["data"],
                json!({"once_recovery_recorded":true,"retained":retained})
            ),
            Self::Sdk(_) => assert_eq!(result(output, true), json!({"retained":retained})),
        }
    }

    fn assert_unknown(self, output: Output) {
        match self {
            Self::Cli => assert_eq!(
                result(output, false)["error"]["code"],
                "ONCE_RECOVERY_UNKNOWN_CHECK_HISTORY"
            ),
            Self::Sdk(_) => assert_eq!(result(output, true), json!({"unknown":true})),
        }
    }
}

fn record_through_socket(
    db: &Path,
    decision: &OnceRecoveryRequest,
    client: RecordClient<'_>,
    reply: Reply,
) {
    let socket = db.with_file_name(SERVICE_SOCKET);
    let config = db.with_file_name("operator.json");
    let authority = &decision.authority;
    let hold = &decision.original.summary;
    let id = &hold.invocation;
    let replacement = &decision.replacement;
    let uid = rustix::process::geteuid().as_raw();
    let action = match &decision.action {
        OnceRecoveryAction::NonStart { seal } => json!({
            "kind":"non_start", "seal_incarnation":seal.authority.incarnation,
            "seal_hold_reason":"cancelled_after_admission",
            "seal_actor":seal.actor.as_str(), "seal_reason":seal.reason.as_str(),
        }),
        OnceRecoveryAction::DeliberateRepeat { .. } => json!({
            "kind":"deliberate_repeat", "risk":"possible_overlap_and_duplicate_effects",
        }),
    };
    let document = json!({
        "version":1, "socket":socket, "native_db":db, "peer_uid":uid,
        "actor":decision.actor.as_str(), "reason":decision.reason.as_str(),
        "namespace":authority.namespace, "incarnation":authority.incarnation,
        "run":id.run, "revision":id.revision, "task":id.task,
        "writes":[{"kind":"asset","name":"orders","partition":"today"},
                  {"kind":"resource","name":"export"}],
        "once_recovery":{
            "attempt":hold.attempt, "hold_generation":hold.generation, "epoch":hold.epoch,
            "hold_reason":"cancelled_after_admission", "replacement_run":replacement.run,
            "replacement_revision":replacement.revision, "replacement_task":replacement.task,
            "action":action,
        },
    });
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&config)
        .unwrap();
    file.write_all(&serde_json::to_vec(&document).unwrap())
        .unwrap();
    drop(file);

    if matches!((client, reply), (RecordClient::Cli, Reply::Deliver)) {
        let refuses_config = |action| {
            let mut service = Process::spawn(flow(action).arg(&config).arg("--json"));
            let reply = result(service.finish(), false);
            assert_eq!(reply["error"]["code"], "INVALID_RECOVERY_CONFIG");
            assert!(!socket.exists());
            assert_miss(db, id);
        };
        refuses_config("serve-repeat-once");
        fs::set_permissions(&config, fs::Permissions::from_mode(0o644)).unwrap();
        refuses_config(SERVICE);
        fs::set_permissions(&config, fs::Permissions::from_mode(0o600)).unwrap();
    }

    let uid = uid.to_string();
    let generation = hold.generation.to_string();
    let exact: [&str; 11] = [
        &uid,
        authority.namespace.as_str(),
        &authority.incarnation,
        &id.run,
        &id.revision,
        &id.task,
        &hold.attempt,
        &generation,
        &replacement.run,
        &replacement.revision,
        &replacement.task,
    ];
    if matches!(reply, Reply::Drop) {
        let mut server = start_service(&config, &socket);
        let selector = json!({
            "namespace":authority.namespace, "incarnation":authority.incarnation,
            "run":id.run, "revision":id.revision, "task":id.task,
            "attempt":hold.attempt, "hold_generation":hold.generation,
            "replacement_run":replacement.run, "replacement_revision":replacement.revision,
            "replacement_task":replacement.task,
        });
        drop_committed_reply(&socket, &exact, selector, client);
        result(server.finish(), true);
        assert!(!socket.exists());
        return; // Discover the outcome via a separate passive read, never a resubmission.
    }

    if matches!(client, RecordClient::Cli) {
        let mut server = start_service(&config, &socket);
        let mut wrong_mode =
            Process::spawn(&mut request("record-deliberate-repeat", &socket, &exact));
        result(wrong_mode.finish(), false);
        result(server.finish(), true);
        assert!(!socket.exists());
        assert_miss(db, id);

        let wrong_generation = (hold.generation + 1).to_string();
        for (field, value) in [
            (2, "other-incarnation"),
            (3, "other-run"),
            (6, "other-attempt"),
            (7, wrong_generation.as_str()),
            (10, "other-task"),
        ] {
            let mut wrong = exact;
            wrong[field] = value;
            let mut server = start_service(&config, &socket);
            let reply = result(
                Process::spawn(&mut request(RECORD, &socket, &wrong)).finish(),
                false,
            );
            assert_eq!(reply["error"]["code"], "ONCE_RECOVERY_DENIED");
            result(server.finish(), true);
            assert!(!socket.exists());
            assert_miss(db, id);
        }
    }

    let record = |retained| {
        let mut server = start_service(&config, &socket);
        client.assert_ack(
            Process::spawn(&mut client.command(&socket, &exact)).finish(),
            retained,
        );
        result(server.finish(), true);
        assert!(!socket.exists());
        read(db, id, true)["data"].clone()
    };
    let first = record(false);
    assert_eq!(first["found"], true);
    assert_eq!(record(true), first);
}

fn drop_committed_reply(socket: &Path, exact: &[&str], selector: Value, record: RecordClient<'_>) {
    let proxy = socket.with_file_name(PROXY_SOCKET);
    let listener = UnixListener::bind(&proxy).unwrap();
    fs::set_permissions(&proxy, fs::Permissions::from_mode(0o600)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let mut client = Process::spawn(&mut record.command(&proxy, exact));
    let deadline = Instant::now() + TIMEOUT;
    let downstream = loop {
        match listener.accept() {
            Ok((stream, _)) => break stream,
            Err(err) if err.kind() == ErrorKind::WouldBlock => {
                if client.0.try_wait().unwrap().is_some() {
                    panic!("client exited before connecting: {:?}", client.finish());
                }
                assert!(Instant::now() < deadline, "client did not connect");
                thread::sleep(Duration::from_millis(10));
            }
            Err(err) => panic!("accept proxy connection: {err}"),
        }
    };
    downstream.set_read_timeout(Some(TIMEOUT)).unwrap();
    let mut frame = Vec::new();
    (&downstream).take(2049).read_to_end(&mut frame).unwrap();
    let mut wire: Value = serde_json::from_slice(&frame).unwrap();
    assert!(wire.as_object_mut().unwrap().remove("version").is_some());
    assert_eq!(wire, selector, "client must send only the exact selector");

    let mut upstream = UnixStream::connect(socket).unwrap();
    upstream.set_write_timeout(Some(TIMEOUT)).unwrap();
    upstream.set_read_timeout(Some(TIMEOUT)).unwrap();
    upstream.write_all(&frame).unwrap();
    upstream.shutdown(Shutdown::Write).unwrap();
    // Consume the service's RECORDED status (12), then give the client EOF
    // without a byte.
    let mut swallowed = Vec::new();
    upstream.take(64).read_to_end(&mut swallowed).unwrap();
    assert_eq!(swallowed, [12], "service did not acknowledge a fresh audit");
    drop(downstream);
    record.assert_unknown(client.finish());
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        ErrorKind::WouldBlock,
        "client retried"
    );
}

#[test]
fn sqlite_once_recovery_reports_read_failure_without_creating_database() {
    let scratch = Scratch::new();
    let db = scratch.0.join("absent.sqlite");
    let result = read(&db, &invocation_id("run", "rev", "task"), false);
    assert_eq!(result["error"]["code"], "READ_FAILED");
    assert!(result["data"].is_null(), "{result}");
    assert!(!result.to_string().contains("absent.sqlite"));
    assert!(!db.exists());
}
