#![cfg(target_os = "linux")]

use flow_model::{
    identity::blob_digest,
    native_task::{Invocation, InvocationId, LossPolicy, TaskCommands},
};
use flow_store::native_task::{
    SqliteTaskStore,
    local_preview::{NAMESPACE, RUN, TaskState, output_contract},
};
use serde_json::{Value, json};
use std::{
    fs::{self, DirBuilder},
    io::{self, Write},
    net::TcpListener,
    os::unix::{
        fs::{DirBuilderExt, PermissionsExt},
        net::UnixListener,
    },
    path::PathBuf,
    process::{Command, Output, Stdio},
    sync::atomic::{AtomicUsize, Ordering},
    thread,
    time::{Duration, Instant},
};

static TEMP_ID: AtomicUsize = AtomicUsize::new(0);

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "flow-local-native-{}-{}",
            std::process::id(),
            TEMP_ID.fetch_add(1, Ordering::Relaxed),
        ));
        DirBuilder::new().mode(0o700).create(&path).unwrap();
        let fixture = Self(path);
        fixture.python(
            r#"import json, os, sys, time
assert sys.argv[1:] == ["-I", "-m", "flow_sdk._local_worker"]
assert "PYTHONPATH" not in os.environ and "LOCAL_TEST_SECRET" not in os.environ
assert "RUSTFLOW_POSTGRES_DSN" not in os.environ
request = json.load(sys.stdin)
assert set(request) == {"version", "source", "task", "inputs"}
assert request["version"] == 1 and request["source"] == "source in private frame"
task = request["task"]
with open(task + ".executed", "x"):
    pass
print("discard this secret diagnostic", file=sys.stderr)
if task in {"root_false", "root_none"}:
    other = "root_none" if task == "root_false" else "root_false"
    until = time.monotonic() + 3
    while not os.path.exists(other + ".executed"):
        assert time.monotonic() < until, "workers did not overlap"
        time.sleep(0.01)
    value = False if task == "root_false" else None
elif task == "join":
    assert request["inputs"].keys() == {"a", "b", "same"}
    assert request["inputs"]["a"] is False and request["inputs"]["same"] is False
    assert request["inputs"]["b"] is None
    value = -9223372036854775808
elif task == "good":
    assert request["inputs"] == {"upstream": -9223372036854775808}
    value = True
elif task == "fail":
    print('{"version":1,"status":"failed"}')
    sys.exit(0)
elif task == "lost":
    print("private body output must not be reflected" * 1024)
    sys.exit(0)
else:
    raise RuntimeError("unexpected execution")
print(json.dumps({"version": 1, "status": "succeeded", "value": value}))
"#,
        );
        fixture
    }

    fn python(&self, body: &str) {
        let file = self.0.join("fixture-python");
        fs::write(&file, format!("#!/usr/bin/python3 -I\n{body}")).unwrap();
        fs::set_permissions(&file, fs::Permissions::from_mode(0o700)).unwrap();
    }

    fn db(&self) -> PathBuf {
        self.0.join("run.db")
    }

    fn run(&self, workers: &str, plan: &[u8]) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_flow-local"));
        let mut child = command
            .current_dir(&self.0)
            .arg("run")
            .arg("--db")
            .arg(self.db())
            .arg("--python")
            .arg(self.0.join("fixture-python"))
            .arg("--workers")
            .arg(workers)
            .env("PYTHONPATH", "do not inherit")
            .env("LOCAL_TEST_SECRET", "do not inherit")
            .env(
                "RUSTFLOW_POSTGRES_DSN",
                "ignored by SQLite, not inherited by Python",
            )
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let _ = child.stdin.take().unwrap().write_all(plan); // early contract refusal may close the pipe
        child.wait_with_output().unwrap()
    }

    fn inspect(&self) -> Output {
        Command::new(env!("CARGO_BIN_EXE_flow-local"))
            .current_dir(&self.0)
            .arg("inspect")
            .arg("--db")
            .arg(self.db())
            .output()
            .unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn run(fixture: &Fixture, workers: &str, tasks: Value) -> Output {
    let request = json!({"version": 1, "source": "source in private frame", "tasks": tasks});
    fixture.run(workers, &serde_json::to_vec(&request).unwrap())
}

fn report(output: &Output, exit: i32) -> Value {
    assert_eq!(output.status.code(), Some(exit), "{:?}", output);
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn workers_overlap_and_feed_exact_accepted_values_then_reopen() {
    let fixture = Fixture::new();
    let output = run(
        &fixture,
        "2",
        json!([
            {"name": "good", "inputs": {"upstream": "join"}},
            {"name": "join", "inputs": {"a": "root_false", "b": "root_none", "same": "root_false"}},
            {"name": "root_false", "inputs": {}},
            {"name": "root_none", "inputs": {}}
        ]),
    );
    let first = report(&output, 0);
    assert!(output.stderr.is_empty());
    let tasks = &first["tasks"];
    assert_eq!(first["version"], 1);
    assert_eq!(tasks["root_false"]["value"], false);
    assert_eq!(tasks["root_none"]["value"], Value::Null);
    assert_eq!(tasks["join"]["value"], i64::MIN);
    assert_eq!(tasks["good"]["value"], true);
    assert_ne!(tasks["root_false"]["worker"], tasks["root_none"]["worker"]);
    let store = SqliteTaskStore::open_read_only(&fixture.db()).unwrap();
    for task in store.local_preview_snapshot().unwrap() {
        let TaskState::Succeeded { worker, bundle } = task.state else {
            panic!()
        };
        assert_eq!(tasks[&task.name]["worker"], worker);
        assert!(bundle.is_inline_ordinary());
    }
    drop(store);
    let existing = run(&fixture, "2", json!([{"name": "fail", "inputs": {}}]));
    assert_eq!(existing.status.code(), Some(2));
    assert!(existing.stdout.is_empty());
    assert!(!fixture.0.join("fail.executed").exists());
    fs::remove_file(fixture.0.join("fixture-python")).unwrap();
    assert_eq!(report(&fixture.inspect(), 0), first);
}

#[test]
fn known_failure_blocks_descendants_without_claiming_them() {
    let fixture = Fixture::new();
    let output = run(
        &fixture,
        "1",
        json!([
            {"name": "fail", "inputs": {}},
            {"name": "blocked", "inputs": {"upstream": "fail"}},
            {"name": "also_blocked", "inputs": {"upstream": "blocked"}}
        ]),
    );
    let first = report(&output, 1);
    assert!(output.stderr.is_empty());
    assert_eq!(first["tasks"]["fail"]["status"], "failed");
    assert!(first["tasks"]["fail"]["worker"].is_string());
    assert!(first["tasks"]["fail"].get("value").is_none());
    for name in ["also_blocked", "blocked"] {
        assert_eq!(first["tasks"][name], json!({"status": "blocked"}));
        assert!(!fixture.0.join(format!("{name}.executed")).exists());
    }
    assert_eq!(report(&fixture.inspect(), 0), first);
}

#[test]
fn unusable_reply_holds_once_and_does_not_leak() {
    let fixture = Fixture::new();
    let output = run(
        &fixture,
        "2",
        json!([
            {"name": "lost", "inputs": {}},
            {"name": "blocked", "inputs": {"upstream": "lost"}},
            {"name": "fail", "inputs": {}}
        ]),
    );
    let first = report(&output, 2);
    assert_eq!(
        output.stderr,
        b"flow-local: local worker exchange did not complete safely\n"
    );
    assert_eq!(first["tasks"]["lost"], json!({"status": "held"}));
    assert_eq!(first["tasks"]["blocked"], json!({"status": "blocked"}));
    assert_eq!(first["tasks"]["fail"]["status"], "failed");
    assert_eq!(report(&fixture.inspect(), 0), first);
    assert!(fixture.0.join("lost.executed").exists());
    assert!(!fixture.0.join("blocked.executed").exists());
}

#[test]
fn rejects_invalid_graph_before_creating_database_or_executing() {
    let fixture = Fixture::new();
    for raw in [
        r#"[1,"x",[{"name":"fail","inputs":{}}]]"#,
        r#"{"version":1,"source":"x","tasks":[["fail",{}]]}"#,
        r#"{"version":1,"version":1,"source":"x","tasks":[{"name":"fail","inputs":{}}]}"#,
        r#"{"version":1,"source":"x","tasks":[{"name":"fail","inputs":{},"protected":true}]}"#,
        r#"{"version":1,"source":"x","tasks":[{"name":"fail","inputs":{}},{"name":"fail","inputs":{}}]}"#,
        r#"{"version":1,"source":"x","tasks":[{"name":"fail","inputs":{}},{"name":"b","inputs":{"value":"fail","value":"fail"}}]}"#,
        r#"{"version":1,"source":"x","tasks":[{"name":"fail","inputs":{}},{"name":"b","inputs":{"value":"missing"}}]}"#,
        r#"{"version":1,"source":"x","tasks":[{"name":"fail","inputs":{}},{"name":"a","inputs":{"value":"b"}},{"name":"b","inputs":{"value":"a"}}]}"#,
        r#"{"version":1,"source":"x","tasks":[{"name":"not-valid","inputs":{}}]}"#,
    ] {
        let output = fixture.run("2", raw.as_bytes());
        assert_eq!(output.status.code(), Some(2), "{raw}");
        assert!(output.stdout.is_empty());
        assert!(!fixture.db().exists(), "{raw}");
    }
    assert_eq!(
        fixture.run("1", &vec![b' '; 512 * 1024 + 1]).status.code(),
        Some(2)
    );
    assert!(!fixture.db().exists());
    assert!(!fixture.0.join("fail.executed").exists());
}

#[test]
fn inspect_reports_expired_hold_without_recovering_or_dispatching() {
    let fixture = Fixture::new();
    let mut store = SqliteTaskStore::initialize(&fixture.db(), NAMESPACE).unwrap();
    let definition = blob_digest(b"test graph");
    let invocation = Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: definition.clone(),
            task: "lost".into(),
        },
        definition,
        inputs: blob_digest(b"test bindings"),
        output_contract: output_contract(),
        loss_policy: LossPolicy::Hold,
    };
    store.submit(&invocation).unwrap();
    let worker = store.register_worker("test-worker").unwrap();
    assert!(store.claim(&invocation.id, &worker, 10).unwrap().is_some());
    let stop = Instant::now() + Duration::from_secs(2);
    while store.expired(1).unwrap().is_empty() {
        assert!(Instant::now() < stop);
        thread::sleep(Duration::from_millis(5));
    }
    fs::remove_file(fixture.0.join("fixture-python")).unwrap();
    let output = fixture.inspect();
    assert_eq!(
        report(&output, 0)["tasks"]["lost"],
        json!({"status": "held"})
    );
    assert_eq!(store.expired(1).unwrap(), vec![invocation.id]);
    assert!(!fixture.0.join("lost.executed").exists());
}

const POSTGRES_ERROR: &[u8] =
    b"flow-local: local PostgreSQL configuration, connection or native store failed\n";

fn postgres_inspect() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_flow-local"));
    command.args(["inspect", "--postgres"]);
    command
}

fn assert_postgres_refused(output: Output) {
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    assert!(output.stderr == POSTGRES_ERROR);
}

#[test]
fn postgres_rejects_nonlocal_configs_and_does_not_use_environment_defaults() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let port = listener.local_addr().unwrap().port();
    let fixture = Fixture::new();
    let host = fixture.0.to_str().unwrap();
    let secret = "PASSWORD_CANARY";
    for dsn in [
        format!("host=127.0.0.1 user=u dbname=d password={secret} port={port}"),
        format!("host={host} hostaddr=127.0.0.1 user=u dbname=d password={secret} port={port}"),
        format!("host={host},127.0.0.1 user=u dbname=d password={secret} port={port}"),
        format!("host={host} host=127.0.0.1 user=u dbname=d password={secret} port={port}"),
        format!("postgres://u:{secret}@127.0.0.1:{port}/d?host={host}"),
        format!("host={host},{host} user=u dbname=d password={secret}"),
        format!("host={host} user=u dbname=d password={secret} port=5432,{port}"),
        format!("host=relative user=u dbname=d password={secret}"),
        format!("user=u dbname=d password={secret}"),
        format!("host={host} user=u password={secret}"),
        format!("host={host} dbname=d password={secret}"),
        format!("host={host} dbname='' user=u password={secret}"),
        format!("host={host} dbname=d user=u password={secret} options='-c search_path=public'"),
        format!("host={host} dbname=d user=u password={secret} sslmode=require"),
        format!("host={host} dbname=d user=u password={secret} {secret}={secret}"),
        // Valid config, missing socket: driver errors must be redacted too.
        format!("host={host} dbname=d user=u password={secret}"),
    ] {
        assert_postgres_refused(
            postgres_inspect()
                .env("RUSTFLOW_POSTGRES_DSN", dsn)
                .output()
                .unwrap(),
        );
    }
    assert_postgres_refused(
        postgres_inspect()
            .env_remove("RUSTFLOW_POSTGRES_DSN")
            .env("PGHOST", "127.0.0.1")
            .env("PGPORT", port.to_string())
            .env("PGDATABASE", "d")
            .env("PGUSER", "u")
            .env("PGPASSWORD", secret)
            .output()
            .unwrap(),
    );
    assert!(matches!(listener.accept(), Err(e) if e.kind() == io::ErrorKind::WouldBlock));
    assert!(!fixture.db().exists());
}

#[test]
fn postgres_backend_is_exclusive_and_dsn_is_never_an_argument() {
    for args in [
        vec!["--postgres", "--db", "unused"],
        vec!["--db", "unused", "--postgres"],
        vec!["--db", "--postgres"],
        vec!["--postgres", "--postgres"],
        vec!["--postgres", "host=/SECRET_ARGUMENT"],
        vec!["--postgres=SECRET_ARGUMENT"],
        vec![],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_flow-local"))
            .arg("inspect")
            .args(args)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2));
        assert!(output.stdout.is_empty());
        assert!(output.stderr.starts_with(b"flow-local: usage:"));
        assert!(!String::from_utf8_lossy(&output.stderr).contains("SECRET_ARGUMENT"));
    }
}

#[test]
fn postgres_validates_manifest_before_connecting_and_bounds_startup() {
    let fixture = Fixture::new();
    let listener = UnixListener::bind(fixture.0.join(".s.PGSQL.5432")).unwrap();
    listener.set_nonblocking(true).unwrap();
    let dsn = format!(
        "host={} dbname=d user=u password=CANARY",
        fixture.0.display()
    );
    let output = Command::new(env!("CARGO_BIN_EXE_flow-local"))
        .args(["run", "--postgres", "--workers", "1", "--python"])
        .arg(fixture.0.join("fixture-python"))
        .env("RUSTFLOW_POSTGRES_DSN", &dsn)
        .stdin(Stdio::null()) // Empty manifest
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    assert_eq!(
        output.stderr,
        b"flow-local: invalid version-1 ordinary DAG request\n"
    );
    assert!(matches!(listener.accept(), Err(e) if e.kind() == io::ErrorKind::WouldBlock));

    let mut child = postgres_inspect()
        .env("RUSTFLOW_POSTGRES_DSN", &dsn)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stop = Instant::now() + Duration::from_secs(9);
    // The kernel accepts the Unix connection, but our endpoint never sends
    // any PostgreSQL startup response. This exercises more than socket open.
    while child.try_wait().unwrap().is_none() {
        if Instant::now() > stop {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("PostgreSQL startup was not bounded");
        }
        thread::sleep(Duration::from_millis(10));
    }
    assert!(listener.accept().is_ok());
    assert_postgres_refused(child.wait_with_output().unwrap());
}
