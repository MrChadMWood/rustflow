//! Public exclusion-only release (`flow recovery release-without-repeat`) on
//! owner-private SQLite and on a dedicated local PostgreSQL socket, through the
//! native CLI, the installed console script and the installed SDK. Release
//! never starts a queued repeat; a deliberate repeat stays separate history.
#![cfg(target_os = "linux")]

use flow_model::{
    identity::blob_digest,
    native_dispatch_gate::{DispatchGateSealRecord, SealDispatchGate},
    native_hold::{ExclusionReleaseRecord, HoldDetails, HoldReleaseRecord},
    native_repeat::RepeatRisk,
    native_task::{
        Admission, Cancellation, Completion, Deployment, Fence, Invocation, InvocationId,
        LossPolicy, OutcomeStatus, ReadyPage, Receipt, TaskCommands,
    },
    once_recovery::{OnceRecoveryAction, OnceRecoveryRequest},
    protected_admission::{OperationBinding, ProtectedAdmission, StableKey, WriteScope, WriteSet},
};
use flow_store::native_task::SqliteTaskStore;
use flow_store_postgres::PostgresTasks;
use serde_json::{Value, json};
use std::{
    ffi::{OsStr, OsString},
    fmt::Debug,
    fs,
    io::ErrorKind,
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::atomic::{AtomicUsize, Ordering},
    thread,
    time::Duration,
};

const SPACE: &str = "exclusion-cli-fixture";
const LEASE_MS: u32 = 60_000;
const PG_PORT: u16 = 5432;
const PG_ROLE: &str = "postgres";

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let parent = std::env::temp_dir()
            .canonicalize()
            .expect("resolve fixture temp directory (TMPDIR on Linux)");
        loop {
            let nonce = NEXT.fetch_add(1, Ordering::Relaxed);
            let dir = parent.join(format!("rf-exclusion-{:x}-{nonce:x}", std::process::id()));
            match fs::DirBuilder::new().mode(0o700).create(&dir) {
                Ok(()) => return Self(dir),
                Err(error) if error.kind() == ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("create exclusion-release fixture directory: {error}"),
            }
        }
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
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

/// The native store operations this journey needs, identical on both stores.
trait JourneyStore {
    type E: Debug;
    fn deployment(&self) -> &Deployment;
    fn register_worker(&mut self, worker: &str) -> Result<String, Self::E>;
    fn submit(&mut self, invocation: &Invocation) -> Result<(), Self::E>;
    fn ready(&self, after: Option<&InvocationId>, limit: u32) -> Result<ReadyPage, Self::E>;
    fn claim(&mut self, id: &InvocationId, w: &str, ms: u32) -> Result<Option<Admission>, Self::E>;
    fn complete(&mut self, completion: &Completion) -> Result<Receipt, Self::E>;
    fn cancel(&mut self, id: &InvocationId) -> Result<Cancellation, Self::E>;
    fn lookup(&self, commit: &str) -> Result<Option<Receipt>, Self::E>;
    fn submit_gated_once(&mut self, invocation: &Invocation, w: &WriteSet) -> Result<(), Self::E>;
    fn reserve_gated_once(
        &mut self,
        id: &InvocationId,
        w: &str,
        ms: u32,
    ) -> Result<Option<Fence>, Self::E>;
    fn authorize_gated_dispatch(&mut self, fence: &Fence) -> Result<bool, Self::E>;
    fn submit_protected(
        &mut self,
        invocation: &Invocation,
        pin: &ProtectedAdmission,
    ) -> Result<(), Self::E>;
    fn claim_protected(
        &mut self,
        id: &InvocationId,
        w: &str,
        ms: u32,
        pin: &ProtectedAdmission,
    ) -> Result<Option<Admission>, Self::E>;
    fn inspect_hold(&self, id: &InvocationId) -> Result<Option<HoldDetails>, Self::E>;
    fn seal_dispatch_without_authorization(
        &mut self,
        request: &SealDispatchGate,
    ) -> Result<bool, Self::E>;
    fn record_once_recovery(&mut self, request: &OnceRecoveryRequest) -> Result<bool, Self::E>;
    fn reserve_once_recovery(
        &mut self,
        request: &OnceRecoveryRequest,
        w: &str,
        ms: u32,
    ) -> Result<Option<Fence>, Self::E>;
    fn lookup_once_recovery(
        &self,
        id: &InvocationId,
    ) -> Result<Option<OnceRecoveryRequest>, Self::E>;
    fn lookup_exclusion_release(
        &self,
        id: &InvocationId,
    ) -> Result<Option<ExclusionReleaseRecord>, Self::E>;
    fn lookup_hold_release(&self, id: &InvocationId) -> Result<Option<HoldReleaseRecord>, Self::E>;
    fn lookup_dispatch_gate_seal(
        &self,
        id: &InvocationId,
    ) -> Result<Option<DispatchGateSealRecord>, Self::E>;
}

macro_rules! journey_store {
    ($store:ty, $error:ty) => {
        impl JourneyStore for $store {
            type E = $error;
            fn deployment(&self) -> &Deployment {
                <$store as TaskCommands>::deployment(self)
            }
            fn register_worker(&mut self, worker: &str) -> Result<String, $error> {
                <$store as TaskCommands>::register_worker(self, worker)
            }
            fn submit(&mut self, invocation: &Invocation) -> Result<(), $error> {
                <$store as TaskCommands>::submit(self, invocation)
            }
            fn ready(&self, after: Option<&InvocationId>, limit: u32) -> Result<ReadyPage, $error> {
                <$store as TaskCommands>::ready(self, after, limit)
            }
            fn claim(
                &mut self,
                id: &InvocationId,
                w: &str,
                ms: u32,
            ) -> Result<Option<Admission>, $error> {
                <$store as TaskCommands>::claim(self, id, w, ms)
            }
            fn complete(&mut self, completion: &Completion) -> Result<Receipt, $error> {
                <$store as TaskCommands>::complete(self, completion)
            }
            fn cancel(&mut self, id: &InvocationId) -> Result<Cancellation, $error> {
                <$store as TaskCommands>::cancel(self, id)
            }
            fn lookup(&self, commit: &str) -> Result<Option<Receipt>, $error> {
                <$store as TaskCommands>::lookup(self, commit)
            }
            fn submit_gated_once(&mut self, i: &Invocation, w: &WriteSet) -> Result<(), $error> {
                <$store>::submit_gated_once(self, i, w)
            }
            fn reserve_gated_once(
                &mut self,
                id: &InvocationId,
                w: &str,
                ms: u32,
            ) -> Result<Option<Fence>, $error> {
                <$store>::reserve_gated_once(self, id, w, ms)
            }
            fn authorize_gated_dispatch(&mut self, fence: &Fence) -> Result<bool, $error> {
                <$store>::authorize_gated_dispatch(self, fence)
            }
            fn submit_protected(
                &mut self,
                i: &Invocation,
                pin: &ProtectedAdmission,
            ) -> Result<(), $error> {
                <$store>::submit_protected(self, i, pin)
            }
            fn claim_protected(
                &mut self,
                id: &InvocationId,
                w: &str,
                ms: u32,
                pin: &ProtectedAdmission,
            ) -> Result<Option<Admission>, $error> {
                <$store>::claim_protected(self, id, w, ms, pin)
            }
            fn inspect_hold(&self, id: &InvocationId) -> Result<Option<HoldDetails>, $error> {
                <$store>::inspect_hold(self, id)
            }
            fn seal_dispatch_without_authorization(
                &mut self,
                request: &SealDispatchGate,
            ) -> Result<bool, $error> {
                <$store>::seal_dispatch_without_authorization(self, request)
            }
            fn record_once_recovery(&mut self, r: &OnceRecoveryRequest) -> Result<bool, $error> {
                <$store>::record_once_recovery(self, r)
            }
            fn reserve_once_recovery(
                &mut self,
                r: &OnceRecoveryRequest,
                w: &str,
                ms: u32,
            ) -> Result<Option<Fence>, $error> {
                <$store>::reserve_once_recovery(self, r, w, ms)
            }
            fn lookup_once_recovery(
                &self,
                id: &InvocationId,
            ) -> Result<Option<OnceRecoveryRequest>, $error> {
                <$store>::lookup_once_recovery(self, id)
            }
            fn lookup_exclusion_release(
                &self,
                id: &InvocationId,
            ) -> Result<Option<ExclusionReleaseRecord>, $error> {
                <$store>::lookup_exclusion_release(self, id)
            }
            fn lookup_hold_release(
                &self,
                id: &InvocationId,
            ) -> Result<Option<HoldReleaseRecord>, $error> {
                <$store>::lookup_hold_release(self, id)
            }
            fn lookup_dispatch_gate_seal(
                &self,
                id: &InvocationId,
            ) -> Result<Option<DispatchGateSealRecord>, $error> {
                <$store>::lookup_dispatch_gate_seal(self, id)
            }
        }
    };
}

journey_store!(SqliteTaskStore, flow_store::native_task::CommandError);
journey_store!(PostgresTasks, flow_store_postgres::Error);

/// Where the public commands find the native store.
enum Target {
    /// Owner-private SQLite database file.
    Sqlite(PathBuf),
    /// Owner-private socket directory and a fresh database on it.
    Postgres { socket: PathBuf, database: String },
}

impl Target {
    /// Operands that replace `NATIVE_DB` for the release mutation.
    fn store_args(&self) -> Vec<OsString> {
        match self {
            Self::Sqlite(db) => vec![db.into()],
            Self::Postgres { socket, database } => vec![
                "--postgres-socket".into(),
                socket.into(),
                PG_PORT.to_string().into(),
                database.into(),
                PG_ROLE.into(),
            ],
        }
    }

    /// Operands that precede `RUN REVISION TASK` for history reads.
    fn read_args(&self, authority: &Deployment) -> Vec<OsString> {
        let mut args = self.store_args();
        if matches!(self, Self::Postgres { .. }) {
            args.extend([
                (&authority.namespace).into(),
                (&authority.incarnation).into(),
            ]);
        }
        args
    }

    fn sdk(&self) -> Value {
        match self {
            Self::Sqlite(db) => json!({"sqlite": db}),
            Self::Postgres { socket, database } => json!({"postgres": {
                "socket_dir": socket, "port": PG_PORT, "database": database, "role": PG_ROLE,
            }}),
        }
    }
}

#[test]
fn public_exclusion_release_preserves_once_and_operation_admission() {
    let flow = Path::new(env!("CARGO_BIN_EXE_flow-local"));
    sqlite_journey(flow, None, true);
    sqlite_journey(flow, None, false);
    // The native `flow` binary shares the same route.
    sqlite_journey(Path::new(env!("CARGO_BIN_EXE_flow")), None, true);
}

#[test]
#[ignore = "requires exact installed wheel, RUSTFLOW_RELEASE_PYTHON and RUSTFLOW_RELEASE_FLOW"]
fn installed_exclusion_release_preserves_once_and_operation_admission() {
    let python = std::env::var_os("RUSTFLOW_RELEASE_PYTHON").expect("set exact installed Python");
    let flow = std::env::var_os("RUSTFLOW_RELEASE_FLOW").expect("set exact installed flow");
    sqlite_journey(Path::new(&flow), Some(&python), true);
    sqlite_journey(Path::new(&flow), Some(&python), false);
}

#[test]
#[ignore = "requires RECOVERY_PG_SOCKET: an owner-private socket directory of a disposable PostgreSQL 16 server with peer-mapped role postgres"]
fn postgres_exclusion_release_preserves_once_and_operation_admission() {
    let flow = Path::new(env!("CARGO_BIN_EXE_flow-local"));
    postgres_journey(flow, None, true, "native_once");
    postgres_journey(flow, None, false, "native_operation");
    postgres_journey(
        Path::new(env!("CARGO_BIN_EXE_flow")),
        None,
        true,
        "native_flow_once",
    );
}

#[test]
#[ignore = "requires exact installed wheel, RUSTFLOW_RELEASE_PYTHON, RUSTFLOW_RELEASE_FLOW and RECOVERY_PG_SOCKET"]
fn installed_postgres_exclusion_release_preserves_once_and_operation_admission() {
    let python = std::env::var_os("RUSTFLOW_RELEASE_PYTHON").expect("set exact installed Python");
    let flow = std::env::var_os("RUSTFLOW_RELEASE_FLOW").expect("set exact installed flow");
    postgres_journey(Path::new(&flow), Some(&python), true, "installed_once");
    postgres_journey(
        Path::new(&flow),
        Some(&python),
        false,
        "installed_operation",
    );
}

fn sqlite_journey(flow: &Path, python: Option<&OsStr>, once: bool) {
    let scratch = Scratch::new();
    let db = scratch.0.join("protected origin.sqlite");
    let store = SqliteTaskStore::initialize(&db, SPACE).unwrap();
    fs::set_permissions(&db, fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(
        result(
            Command::new(flow)
                .args(["recovery", "authority"])
                .arg(&db)
                .arg("--json")
                .output()
                .unwrap(),
            true,
        )["data"],
        json!(TaskCommands::deployment(&store)),
    );
    let target = Target::Sqlite(db.clone());
    exclusion_journey(flow, python, once, &scratch, &target, store, || {
        SqliteTaskStore::open(&db).unwrap()
    });
}

fn postgres_client(socket: &Path, database: &str) -> postgres::Client {
    postgres::Config::new()
        .host_path(socket)
        .port(PG_PORT)
        .user(PG_ROLE)
        .dbname(database)
        .connect_timeout(Duration::from_secs(5))
        .connect(postgres::NoTls)
        .unwrap()
}

fn postgres_journey(flow: &Path, python: Option<&OsStr>, once: bool, database: &str) {
    let socket = PathBuf::from(
        std::env::var_os("RECOVERY_PG_SOCKET").expect("disposable PostgreSQL socket only"),
    );
    assert!(socket.is_absolute());
    postgres_client(&socket, "postgres")
        .batch_execute(&format!("CREATE DATABASE {database}"))
        .unwrap();
    let authority = Deployment {
        namespace: SPACE.into(),
        incarnation: format!("{database}-source"),
    };
    let attach =
        || PostgresTasks::attach(postgres_client(&socket, database), authority.clone()).unwrap();
    PostgresTasks::initialize(&mut postgres_client(&socket, database), &authority).unwrap();
    let scratch = Scratch::new();
    let target = Target::Postgres {
        socket: socket.clone(),
        database: database.into(),
    };
    exclusion_journey(flow, python, once, &scratch, &target, attach(), attach);
}

#[allow(clippy::too_many_lines)]
fn exclusion_journey<S: JourneyStore>(
    flow: &Path,
    python: Option<&OsStr>,
    once: bool,
    scratch: &Scratch,
    target: &Target,
    mut store: S,
    reopen: impl Fn() -> S,
) {
    let authority = store.deployment().clone();
    let worker = store.register_worker("worker").unwrap();
    let original = invocation_id("original", "rev", "write");
    let repeat = invocation_id("fresh-run", "changed-rev", "renamed-write");
    let other = invocation_id("independent", "rev", "next");
    let export = WriteScope::Resource(key("export"));
    let scopes = WriteSet::new(
        key(SPACE),
        &[
            WriteScope::Asset {
                asset: key("orders"),
                partition: Some(key("today")),
            },
            export.clone(),
        ],
    )
    .unwrap();
    let next_scopes = WriteSet::new(key(SPACE), &[export]).unwrap();
    let protected = |operation: &str, writes: &WriteSet| {
        ProtectedAdmission::new(
            OperationBinding {
                namespace: key(SPACE),
                operation: key(operation),
            },
            &[],
            writes.clone(),
        )
        .unwrap()
    };
    let original_pin = protected("original-operation", &scopes);
    let distinct_pin = protected("independent-operation", &next_scopes);
    let fence = if once {
        store
            .submit_gated_once(&invocation(&original), &scopes)
            .unwrap();
        store
            .submit_gated_once(&invocation(&repeat), &scopes)
            .unwrap();
        let fence = store
            .reserve_gated_once(&original, &worker, LEASE_MS)
            .unwrap()
            .unwrap();
        assert!(store.authorize_gated_dispatch(&fence).unwrap());
        fence
    } else {
        store
            .submit_protected(&invocation(&original), &original_pin)
            .unwrap();
        store
            .submit_protected(&invocation(&repeat), &original_pin)
            .unwrap();
        store
            .claim_protected(&original, &worker, LEASE_MS, &original_pin)
            .unwrap()
            .unwrap()
            .fence
    };
    store
        .submit_protected(&invocation(&other), &distinct_pin)
        .unwrap();
    let original_receipt = if once {
        assert_eq!(
            store.cancel(&original).unwrap(),
            Cancellation::HeldForRecovery
        );
        None
    } else {
        Some(
            store
                .complete(&Completion {
                    fence: fence.clone(),
                    commit: "original-failure".into(),
                    outcome: blob_digest(b"original failure"),
                    status: OutcomeStatus::Failed,
                })
                .unwrap(),
        )
    };
    let hold = store.inspect_hold(&original).unwrap().unwrap();
    let generation = hold.summary.generation.to_string();
    let read = |verb: &str| {
        result(
            Command::new(flow)
                .args(["recovery", verb])
                .args(target.read_args(&authority))
                .args([&original.run, &original.revision, &original.task])
                .arg("--json")
                .output()
                .unwrap(),
            true,
        )["data"]
            .clone()
    };
    let release = |id: &InvocationId,
                   incarnation: &str,
                   attempt: &str,
                   generation: &str,
                   actor: &str,
                   reason: &str,
                   ok: bool| {
        result(
            Command::new(flow)
                .args(["recovery", "release-without-repeat"])
                .args(target.store_args())
                .args([
                    SPACE,
                    incarnation,
                    &id.run,
                    &id.revision,
                    &id.task,
                    attempt,
                    generation,
                    actor,
                    reason,
                    "--json",
                ])
                .output()
                .unwrap(),
            ok,
        )
    };
    let request = |incarnation: &str,
                   attempt: &str,
                   generation: &str,
                   actor: &str,
                   reason: &str,
                   ok: bool| {
        release(
            &original,
            incarnation,
            attempt,
            generation,
            actor,
            reason,
            ok,
        )
    };
    let mutate = |ok| {
        request(
            &authority.incarnation,
            &fence.attempt,
            &generation,
            "operator",
            "retire-write",
            ok,
        )
    };
    let denied = |reply: Value| assert_eq!(reply["error"]["code"], "EXCLUSION_RELEASE_DENIED");
    let original_view = read("hold")["record"].clone();
    assert_eq!(original_view["summary"]["attempt"], fence.attempt);
    assert_eq!(original_view["summary"]["generation"], generation);
    assert_eq!(original_view["scopes"].as_array().unwrap().len(), 2);
    assert!(
        store
            .claim_protected(&other, &worker, LEASE_MS, &distinct_pin)
            .unwrap()
            .is_none()
    );
    assert!(!read("exclusion-release")["found"].as_bool().unwrap());
    let disjoint = invocation(&invocation_id("disjoint", "rev", "read"));
    store.submit(&disjoint).unwrap();
    let disjoint_fence = store
        .claim(&disjoint.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap()
        .fence;
    store
        .complete(&Completion {
            fence: disjoint_fence,
            commit: "disjoint-commit".into(),
            outcome: blob_digest(b"disjoint result"),
            status: OutcomeStatus::Succeeded,
        })
        .unwrap();
    denied(request(
        &authority.incarnation,
        "wrong-attempt",
        &generation,
        "operator",
        "retire-write",
        false,
    ));
    denied(request(
        "wrong-incarnation",
        &fence.attempt,
        &generation,
        "operator",
        "retire-write",
        false,
    ));
    denied(request(
        &authority.incarnation,
        &fence.attempt,
        "999",
        "operator",
        "retire-write",
        false,
    ));
    if let Target::Postgres { socket, .. } = target {
        // Only an owner-private socket directory may carry the mutation; the
        // untrusted endpoint is refused before any connection.
        fs::set_permissions(socket, fs::Permissions::from_mode(0o750)).unwrap();
        denied(mutate(false));
        fs::set_permissions(socket, fs::Permissions::from_mode(0o700)).unwrap();
    }
    assert_eq!(read("hold")["record"], original_view);
    assert!(!read("exclusion-release")["found"].as_bool().unwrap());

    let audit = once.then(|| OnceRecoveryRequest {
        authority: authority.clone(),
        original: hold.clone(),
        replacement: repeat.clone(),
        actor: key("override-reviewer"),
        reason: key("explicit-risk-decision"),
        action: OnceRecoveryAction::DeliberateRepeat {
            risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
        },
    });
    if let Some(audit) = &audit {
        let never = invocation_id("never-started", "rev", "separate-write");
        let never_scopes = WriteSet::new(
            key(SPACE),
            &[WriteScope::Asset {
                asset: key("orders"),
                partition: Some(key("different-day")),
            }],
        )
        .unwrap();
        store
            .submit_gated_once(&invocation(&never), &never_scopes)
            .unwrap();
        let reserved = store
            .reserve_gated_once(&never, &worker, LEASE_MS)
            .unwrap()
            .unwrap();
        assert_eq!(store.cancel(&never).unwrap(), Cancellation::HeldForRecovery);
        let never_hold = store.inspect_hold(&never).unwrap().unwrap();
        let never_generation = never_hold.summary.generation.to_string();
        let release_never = || {
            denied(release(
                &never,
                &authority.incarnation,
                &reserved.attempt,
                &never_generation,
                "operator",
                "retire-write",
                false,
            ));
        };
        release_never();
        assert!(
            store
                .seal_dispatch_without_authorization(&SealDispatchGate {
                    authority: authority.clone(),
                    hold: never_hold.clone(),
                    actor: key("sealer"),
                    reason: key("never-granted"),
                })
                .unwrap()
        );
        release_never();
        assert_eq!(store.inspect_hold(&never).unwrap(), Some(never_hold));
        assert!(store.lookup_exclusion_release(&never).unwrap().is_none());
        // The deliberate repeat is separate, recorded history; it neither
        // releases exclusion nor dispatches the named replacement.
        assert!(store.record_once_recovery(audit).unwrap());
        assert!(!read("exclusion-release")["found"].as_bool().unwrap());
        assert_eq!(read("hold")["record"], original_view);
    }
    // Leave no live source store or native CLI process at the mutation boundary.
    drop(store);
    let record = if let Some(python) = python {
        let selector = json!({
            "namespace": SPACE, "incarnation": authority.incarnation,
            "run": original.run, "revision": original.revision, "task": original.task,
            "attempt": fence.attempt, "hold_generation": hold.summary.generation,
            "actor": "operator", "reason": "retire-write",
        });
        result(
            Command::new(python)
                .args([
                    "-I",
                    "-B",
                    "-c",
                    r#"
import json
import sys
from flow_sdk import (PostgresRecoverySocket, exclusion_release_history, inspect_recovery_hold,
                      release_without_repeat)

flow, target, selector = sys.argv[1:]
target, selector = json.loads(target), json.loads(selector)
identity = {k: selector[k] for k in ("run", "revision", "task")}
if "postgres" in target:
    db = PostgresRecoverySocket(**target["postgres"])
    deployment = {k: selector[k] for k in ("namespace", "incarnation")}
else:
    db, deployment = target["sqlite"], {}
hold = inspect_recovery_hold(db, **identity, **deployment, native_executable=flow)
assert hold["summary"]["attempt"] == selector["attempt"]
assert exclusion_release_history(db, **identity, **deployment, native_executable=flow) is None
record = release_without_repeat(db, **selector, native_executable=flow)
assert record["original"] == hold
assert exclusion_release_history(db, **identity, **deployment, native_executable=flow) == record
assert inspect_recovery_hold(db, **identity, **deployment, native_executable=flow) is None
assert release_without_repeat(db, **selector, native_executable=flow) == record
print(json.dumps(record))
"#,
                ])
                .arg(flow)
                .arg(target.sdk().to_string())
                .arg(selector.to_string())
                .current_dir(&scratch.0)
                .output()
                .unwrap(),
            true,
        )
    } else {
        thread::scope(|scope| {
            let first = scope.spawn(|| mutate(true));
            let second = mutate(true);
            assert_eq!(first.join().unwrap()["data"], second["data"]);
            second["data"].clone()
        })
    };
    assert_eq!(record["original"], original_view);
    assert_eq!(record["action"], "release_without_repeat");
    assert_eq!(record["actor"], "operator");
    assert_eq!(record["reason"], "retire-write");
    assert_eq!(record["authority"], json!(authority));
    assert!(
        record["resolution_generation"]
            .as_str()
            .unwrap()
            .parse::<i64>()
            .unwrap()
            > hold.summary.generation
    );
    assert_eq!(read("exclusion-release")["record"], record);
    assert!(!read("hold")["found"].as_bool().unwrap());

    let mut store = reopen();
    assert_eq!(store.lookup("original-failure").unwrap(), original_receipt);
    // The queued repeat is not offered or admitted after the release.
    let ready = store.ready(None, 100).unwrap().ready;
    assert!(!ready.contains(&repeat) && !ready.contains(&original));
    // Claim and complete a distinct operation on the same temporary resource.
    let next = store
        .claim_protected(&other, &worker, LEASE_MS, &distinct_pin)
        .unwrap()
        .unwrap();
    let receipt = store
        .complete(&Completion {
            fence: next.fence,
            commit: "independent-commit".into(),
            outcome: blob_digest(b"distinct result"),
            status: OutcomeStatus::Succeeded,
        })
        .unwrap();
    assert_eq!(store.lookup("independent-commit").unwrap(), Some(receipt));
    assert_eq!(store.lookup_hold_release(&original).unwrap(), None);
    if let Some(audit) = &audit {
        assert_eq!(
            store.lookup_once_recovery(&original).unwrap().as_ref(),
            Some(audit)
        );
        assert!(
            store
                .reserve_once_recovery(audit, &worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .reserve_gated_once(&repeat, &worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .lookup_dispatch_gate_seal(&original)
                .unwrap()
                .is_none()
        );
    } else {
        assert_eq!(store.lookup_once_recovery(&original).unwrap(), None);
        assert!(
            store
                .claim_protected(&repeat, &worker, LEASE_MS, &original_pin)
                .unwrap()
                .is_none()
        );
    }
    assert_eq!(
        store
            .lookup_exclusion_release(&original)
            .unwrap()
            .map(|r| r.actor),
        Some(key("operator"))
    );
    drop(store);
    assert_eq!(mutate(true)["data"], record);
    denied(request(
        &authority.incarnation,
        &fence.attempt,
        &generation,
        "other-operator",
        "retire-write",
        false,
    ));
    denied(request(
        &authority.incarnation,
        &fence.attempt,
        &generation,
        "operator",
        "changed-reason",
        false,
    ));
    assert_eq!(read("exclusion-release")["record"], record);
    println!(
        "{}",
        json!({
            "backend": match target { Target::Sqlite(_) => "sqlite", Target::Postgres { .. } => "postgresql" },
            "protected_route": if once { "gated_once" } else { "operation_key" },
            "client": if python.is_some() { "installed_sdk" } else { "cli" },
            "original_release": record,
            "original_failure_receipt_preserved": !once,
            "queued_repeat_started": false,
            "deliberate_repeat_recorded_separately": once,
            "independent_commit": "independent-commit",
            "same_operation_refused": true,
            "exact_replay": true,
        })
    );
}
