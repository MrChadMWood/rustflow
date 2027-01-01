#![cfg(target_os = "linux")]

#[path = "fixtures/executable.rs"]
mod executable;

use flow_model::{
    identity::blob_digest,
    native_task::{Invocation, InvocationId, LossPolicy, TaskCommands},
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::native_artifacts::unbounded_deadline;
use flow_store::native_task::{
    SqliteTaskStore,
    local_preview::{NAMESPACE, RUN, TaskState, output_contract},
};
use serde_json::{Value, json};
use std::{
    fs::{self, DirBuilder},
    io::{self, Write},
    net::TcpListener,
    os::unix::{fs::DirBuilderExt, net::UnixListener},
    path::PathBuf,
    process::{Child, Command, Output, Stdio},
    sync::atomic::{AtomicUsize, Ordering},
    thread,
    time::Duration,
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
assert launched == ["rflow._local_worker"]
# The task inherits the worker's environment unchanged, PYTHONPATH included.
assert os.environ["LOCAL_TEST_SECRET"] == "inherited" and os.environ["PYTHONPATH"] == "inherited"
assert os.environ["RUSTFLOW_POSTGRES_DSN"] == "ignored by SQLite, inherited by the task"
request = json.load(sys.stdin)
assert set(request) == {"version", "source", "task", "inputs"}
assert request["version"] == 1 and request["source"] == "source in private frame"
task = request["task"]
with open(task + ".executed", "x"):
    pass
print("discard this secret diagnostic", file=sys.stderr)
if task in {"root_false", "root_none"}:
    other = "root_none" if task == "root_false" else "root_false"
    # Wait for the other root to start, not for a wall-clock bound a loaded
    # host can spend; a body orphaned by a failed test exits with its parent.
    parent = os.getppid()
    while not os.path.exists(other + ".executed"):
        assert os.getppid() == parent, "workers did not overlap"
        time.sleep(0.01)
    value = False if task == "root_false" else None
elif task == "join":
    assert os.path.exists("side.executed")
    assert request["inputs"].keys() == {"a", "b", "same"}
    assert request["inputs"]["a"] is False and request["inputs"]["same"] is False
    assert request["inputs"]["b"] is None
    value = -9223372036854775808
elif task == "side":
    assert request["inputs"] == {}
    assert os.path.exists("root_none.executed")
    value = 42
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
        // These tests use synthetic sources and protocol-only workers. Real
        // declaration verification is exercised by the installed journeys.
        let preflight = r#"import json, sys
# An ordinary interpreter, not isolated mode: `-P -c BOOTSTRAP MODULE`, so
# the child honours PYTHONPATH and the other PYTHON* variables.
assert sys.argv[1:3] == ["-P", "-c"] and "-I" not in sys.argv[1:], sys.argv
launched = sys.argv[4:]
if launched == ["rflow._local_repair"]:
    frame = json.load(sys.stdin)
    assert set(frame) == {"version", "original", "tasks"} and frame["version"] == 1
    sys.stdout.write("OK")
    sys.exit(0)
if launched == ["rflow._engine_worker"]:
    # The engine names the plan's code instead of sending its source (a
    # one-file bundle the worker wrote into its private cache) and passes
    # values as files in the attempt directory. Present the bundled source
    # and the decoded inputs to the protocol fixtures below as the scalar
    # request, and move a succeeded reply's value into the output file.
    import atexit, io, os.path
    engine = json.load(sys.stdin)
    assert set(engine) == {"version", "code", "task", "inputs", "outputs", "dir",
                           "trusted", "retry", "identity"}, engine
    assert type(engine["retry"]) is bool and engine["trusted"] is False
    code = engine["code"]
    assert set(code) == {"kind", "path", "module"} and code["kind"] == "bundle"
    assert code["module"] == "flow_plan" and os.path.isabs(code["path"])
    with open(os.path.join(code["path"], "flow_plan.py"), encoding="utf-8") as file:
        source = file.read()
    directory, outputs = engine["dir"], engine["outputs"]
    # Scalar fixtures: the default codec writes these values as plain JSON.
    assert set(outputs) == {"return"} and outputs["return"]["codec"]["id"] == "default"
    inputs = {}
    for parameter, entry in engine["inputs"].items():
        assert entry["codec"]["id"] == "default", entry
        with open(os.path.join(directory, entry["file"]), "rb") as file:
            inputs[parameter] = json.loads(file.read())
    request = {"version": engine["version"], "source": source,
               "task": engine["task"], "inputs": inputs}
    sys.stdin = io.StringIO(json.dumps(request))
    launched = ["rflow._local_worker"]
    reply_stream, sys.stdout = sys.stdout, io.StringIO()

    def engine_reply():
        text, out = sys.stdout.getvalue(), reply_stream
        sys.stdout = out
        try:
            (line,) = text.splitlines()
            reply = json.loads(line)
        except ValueError:
            reply = None
        if type(reply) is dict and reply.get("status") == "succeeded" and "value" in reply:
            path = os.path.join(directory, outputs["return"]["file"])
            with open(path, "x", encoding="utf-8") as file:
                file.write(json.dumps(reply.pop("value"), separators=(",", ":")))
            text = json.dumps(reply)
        out.write(text)
        out.flush()

    atexit.register(engine_reply)
"#;
        // Replace, not rewrite, a fixture an earlier step may still execute.
        match fs::remove_file(&file) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            removed => removed.unwrap(),
        }
        executable::write_executable(
            &file,
            format!("#!/usr/bin/python3 -I\n{preflight}{body}").as_bytes(),
        );
    }

    fn db(&self) -> PathBuf {
        self.0.join("run.db")
    }

    fn run(&self, workers: &str, plan: &[u8]) -> Output {
        self.execute("run", workers, plan)
    }

    fn resume(&self, workers: &str, plan: &Value) -> Output {
        self.execute("resume", workers, &serde_json::to_vec(plan).unwrap())
    }

    fn execute(&self, mode: &str, workers: &str, plan: &[u8]) -> Output {
        self.execute_with(mode, workers, plan, &[])
    }

    fn execute_with(&self, mode: &str, workers: &str, plan: &[u8], extra: &[&str]) -> Output {
        self.start_with(mode, workers, plan, extra)
            .wait_with_output()
            .unwrap()
    }

    fn start(&self, mode: &str, workers: &str, plan: &[u8]) -> Child {
        self.start_with(mode, workers, plan, &[])
    }

    fn start_with(&self, mode: &str, workers: &str, plan: &[u8], extra: &[&str]) -> Child {
        let mut child = Command::new(env!("CARGO_BIN_EXE_flow-local"))
            .current_dir(&self.0)
            .arg(mode)
            .arg("--db")
            .arg(self.db())
            .arg("--python")
            .arg(self.0.join("fixture-python"))
            .arg("--workers")
            .arg(workers)
            .args(extra)
            .env("PYTHONPATH", "inherited")
            .env("LOCAL_TEST_SECRET", "inherited")
            .env(
                "RUSTFLOW_POSTGRES_DSN",
                "ignored by SQLite, inherited by the task",
            )
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let _ = child.stdin.take().unwrap().write_all(plan); // early contract refusal may close the pipe
        child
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

    fn cancel(&self, task: &str) -> Output {
        Command::new(env!("CARGO_BIN_EXE_flow-local"))
            .current_dir(&self.0)
            .args(["cancel", task, "--db"])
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
fn ordinary_inspect_refuses_private_named_success() {
    assert_ordinary_inspect_refuses_private_named_graph(false);
}

#[test]
fn ordinary_inspect_refuses_private_named_handoff() {
    assert_ordinary_inspect_refuses_private_named_graph(true);
}

fn assert_ordinary_inspect_refuses_private_named_graph(with_consumer: bool) {
    use flow_model::{
        Limits,
        ordinary_object::{CodecId, ObjectCodec},
        result_bundle::NamedReturnContract,
        workflow::partitions::ports::TaskOwner,
    };
    use flow_store::{native_artifacts::LocalArtifacts, native_task::LocalNamedInput};
    use std::collections::BTreeMap;

    let fixture = Fixture::new();
    let mut store = SqliteTaskStore::initialize(&fixture.db(), NAMESPACE).unwrap();
    let revision = blob_digest(b"private named preview");
    let owner = TaskOwner::new(
        &format!("definition:{revision}"),
        "producer",
        Limits {
            bytes: 128,
            depth: 4,
            nodes: 32,
            integer_digits: 20,
        },
    )
    .unwrap();
    let codec = ObjectCodec {
        id: CodecId::Json,
        version: 1,
        max_bytes: 16,
        module: None,
    };
    let contract = NamedReturnContract::new(
        owner,
        vec![("left".into(), codec.clone()), ("right".into(), codec)],
    )
    .unwrap();
    let invocation = Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.clone(),
            task: "producer".into(),
        },
        definition: revision,
        inputs: blob_digest(b"no inputs"),
        output_contract: contract.digest(),
        loss_policy: LossPolicy::Hold,
    };
    let dependent = with_consumer.then(|| {
        let input = LocalNamedInput::new("payload", &invocation.id, &contract, "right").unwrap();
        let consumer = Invocation {
            id: InvocationId {
                task: "consumer".into(),
                ..invocation.id.clone()
            },
            inputs: input.digest(),
            output_contract: output_contract(),
            ..invocation.clone()
        };
        (consumer, input)
    });
    if let Some((consumer, input)) = &dependent {
        store
            .submit_local_named_dependency(&invocation, &contract, consumer, input)
            .unwrap();
    } else {
        store
            .submit_local_named_plan(&invocation, &contract)
            .unwrap();
    }
    let worker = store.register_worker("fixture-worker").unwrap();
    assert!(
        store
            .claim_stock_named_producer(&invocation, &contract, &worker, 60_000)
            .is_err()
    );
    let mut attempt = store
        .claim_local_named_plan(&invocation, &contract, &worker, 60_000)
        .unwrap()
        .unwrap();
    for (fd, bytes) in attempt
        .writers()
        .unwrap()
        .into_iter()
        .zip([b"false".as_slice(), b"null"])
    {
        fs::File::from(fd).write_all(bytes).unwrap();
    }
    let cas = LocalArtifacts::initialize(&fixture.0, NAMESPACE).unwrap();
    let deadline = unbounded_deadline();
    attempt
        .install(
            &BTreeMap::from([("left".into(), 5), ("right".into(), 4)]),
            &cas,
            deadline,
        )
        .unwrap();
    let receipt = store
        .complete_local_named_staged(&attempt, &cas, deadline)
        .unwrap();
    let consumer_receipt = dependent.map(|(consumer, input)| {
        assert!(
            store
                .claim_stock_named_consumer(&consumer, &input, &worker, 60_000)
                .is_err()
        );
        let claim = store
            .claim_local_named_consumer(&consumer, &input, &worker, 60_000)
            .unwrap()
            .unwrap();
        assert_eq!(
            claim.admission().predecessors[0].commit,
            receipt.completion.commit
        );
        let bundle = ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: Some(ReturnValue::Integer(42)),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap();
        let accepted = store
            .complete_local_named_consumer(&claim, Some(&bundle), None)
            .unwrap();
        assert_eq!(
            store
                .verify_local_named_dependency(&invocation, &contract, &consumer, &input)
                .unwrap()
                .len(),
            2
        );
        accepted
    });
    assert!(
        store
            .local_preview_snapshot()
            .unwrap()
            .into_iter()
            .any(|row| row.name == "producer"
                && matches!(row.state, TaskState::NamedSucceeded { .. }))
    );

    let output = fixture.inspect();
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    assert_eq!(output.stderr, b"rflow: invalid version-1 DAG request\n");
    let incarnation = store.deployment().incarnation.clone();
    assert!(store.local_preview_recovery_status().is_err());
    assert!(store.deactivate_local_preview(&incarnation).is_err());
    let backup = fixture.0.join("exact-backup");
    fs::write(&backup, b"false").unwrap();
    let restore = Command::new(env!("CARGO_BIN_EXE_flow-local"))
        .args(["artifact-restore", "producer"])
        .arg(backup)
        .arg("--db")
        .arg(fixture.db())
        .args(["--slot", "left", "--artifact-root"])
        .arg(&fixture.0)
        .output()
        .unwrap();
    assert_eq!(restore.status.code(), Some(2), "{restore:?}");
    assert!(restore.stdout.is_empty(), "{restore:?}");
    assert_eq!(
        store.lookup(&receipt.completion.commit).unwrap(),
        Some(receipt)
    );
    if let Some(receipt) = consumer_receipt {
        let read = SqliteTaskStore::open_read_only(&fixture.db()).unwrap();
        assert!(
            read.read_ordinary_ancestry("consumer", &receipt.completion.fence.attempt)
                .is_err()
        );
        assert_eq!(
            store.lookup(&receipt.completion.commit).unwrap(),
            Some(receipt)
        );
    }
}

fn assert_cancelled(output: Output, task: &str, outcome: &str) {
    let reply = report(&output, 0);
    assert_eq!(reply["route"], "engine");
    assert_eq!(reply["task"], task);
    assert_eq!(reply["found"], true);
    assert_eq!(reply["outcome"], outcome);
    assert!(output.stderr.is_empty());
}

fn state<'a>(report: &'a Value, task: &str) -> &'a str {
    report["tasks"][task]["state"].as_str().unwrap()
}

fn assert_cancel_refused(output: Output) {
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
}

#[test]
fn cancel_fences_a_live_reply_and_blocks_both_edge_kinds_without_stopping_independent_work() {
    let fixture = Fixture::new();
    fixture.python(
        r#"import json, os, sys, time
task = json.load(sys.stdin)["task"]
with open(task + ".executed", "x"):
    pass
if task == "active":
    # Wait for the test's release, not for a wall-clock bound a loaded host
    # can spend; a body orphaned by a failed test exits with its parent.
    parent = os.getppid()
    while not os.path.exists("active.release"):
        assert os.getppid() == parent
        time.sleep(0.01)
    with open("active.returned", "x"):
        pass
else:
    assert task == "independent"
print('{"version":1,"status":"succeeded","value":false}')
"#,
    );
    let plan = json!({"version": 1, "source": "unused", "tasks": [
        {"name": "active", "inputs": {}},
        {"name": "queued", "inputs": {}, "after": ["active"]},
        {"name": "control_child", "inputs": {}, "after": ["queued"]},
        {"name": "data_child", "inputs": {"x": "queued"}},
        {"name": "held_child", "inputs": {}, "after": ["active"]},
        {"name": "independent", "inputs": {}},
    ]});
    let mut runner = fixture.start("run", "1", &serde_json::to_vec(&plan).unwrap());
    // The wait ends on the body's marker or the runner's exit, not on time.
    while !fixture.0.join("active.executed").exists() {
        assert!(runner.try_wait().unwrap().is_none());
        thread::sleep(Duration::from_millis(10));
    }
    // The single slot is still inside the first body. The cancelled queued
    // task has an unsatisfied predecessor and cannot have been dispatched;
    // the old command form addresses the deployment's one run.
    assert_cancelled(
        fixture.cancel("queued"),
        "queued",
        "cancelled_before_dispatch",
    );
    assert_cancelled(fixture.cancel("active"), "active", "held_for_recovery");
    let during = report(&fixture.inspect(), 0);
    assert_eq!(state(&during, "queued"), "cancelled");
    assert_eq!(state(&during, "active"), "held");
    assert_eq!(during["tasks"]["active"]["cancel_requested"], true);
    // The runner propagates the cancelled predecessor on its own schedule,
    // so its children may already be blocked; neither has started.
    for name in ["control_child", "data_child"] {
        assert!(
            ["waiting", "upstream_failed"].contains(&state(&during, name)),
            "{name}: {}",
            state(&during, name)
        );
    }
    assert_eq!(state(&during, "held_child"), "waiting");
    fs::write(fixture.0.join("active.release"), b"").unwrap();
    // The late reply of the cancelled body is fenced: the task stays held.
    let after = report(&runner.wait_with_output().unwrap(), 1);
    assert!(fixture.0.join("active.returned").exists());
    assert_eq!(after["state"], "blocked");
    assert_eq!(after["tasks"]["independent"]["value"], false);
    assert_eq!(after["tasks"]["active"], during["tasks"]["active"]);
    assert_eq!(after["tasks"]["queued"], during["tasks"]["queued"]);
    assert!(after["tasks"]["active"].get("value").is_none());
    for name in ["control_child", "data_child"] {
        assert_eq!(state(&after, name), "upstream_failed");
    }
    assert_eq!(state(&after, "held_child"), "waiting");
    for name in ["queued", "control_child", "data_child", "held_child"] {
        assert!(!fixture.0.join(format!("{name}.executed")).exists());
    }
    assert_eq!(report(&fixture.resume("2", &plan), 1), after);
    fs::remove_file(fixture.0.join("fixture-python")).unwrap();
    assert_cancelled(
        fixture.cancel("queued"),
        "queued",
        "cancelled_before_dispatch",
    );
    assert_cancelled(fixture.cancel("active"), "active", "held_for_recovery");
    assert_cancelled(
        fixture.cancel("independent"),
        "independent",
        "already_accepted",
    );
    // Never fold case: an unknown task is not found (exit 1).
    let unknown = fixture.cancel("Independent");
    assert_eq!(report(&unknown, 1)["found"], false);
    assert_eq!(report(&fixture.inspect(), 0), after);
}

#[test]
fn cancel_refuses_missing_non_preview_and_ambiguous_stores() {
    let fixture = Fixture::new();
    assert_cancel_refused(fixture.cancel("task"));
    assert!(!fixture.db().exists());

    let mut invocation = Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: blob_digest(b"first revision"),
            task: "task".into(),
        },
        definition: blob_digest(b"first revision"),
        inputs: blob_digest(b"test inputs"),
        output_contract: output_contract(),
        loss_policy: LossPolicy::Hold,
    };

    let non_preview = Fixture::new();
    let mut store = SqliteTaskStore::initialize(&non_preview.db(), "not-local-preview").unwrap();
    store.submit(&invocation).unwrap();
    assert_cancel_refused(non_preview.cancel("task"));
    assert_eq!(store.ready(None, 5).unwrap().ready, [invocation.id.clone()]);

    let mut store = SqliteTaskStore::initialize(&fixture.db(), NAMESPACE).unwrap();
    store.submit(&invocation).unwrap();
    invocation.id.revision = blob_digest(b"another revision");
    invocation.definition = invocation.id.revision.clone();
    store.submit(&invocation).unwrap();
    assert_cancel_refused(fixture.cancel("task"));
    assert_eq!(store.ready(None, 5).unwrap().ready.len(), 2);
}

#[test]
fn cancel_holds_a_scheduled_retry_without_running_it_on_resume() {
    let fixture = Fixture::new();
    fixture.python(
        r#"import json, sys
json.load(sys.stdin)
with open("attempt", "x"):
    pass
print('{"version":1,"status":"retryable"}')
"#,
    );
    let plan = json!({"version": 1, "source": "unused", "tasks": [
        {"name": "retry", "inputs": {}, "retry": {"delay_ms": 3000}},
        {"name": "child", "inputs": {}, "after": ["retry"]},
    ]});
    // A run follows its retries to settlement; stopping after one attempt
    // leaves the retry scheduled and the run resumable.
    let first = report(
        &fixture.execute_with(
            "run",
            "1",
            &serde_json::to_vec(&plan).unwrap(),
            &["--max-attempts", "1"],
        ),
        1,
    );
    assert_eq!(first["state"], "active");
    assert_eq!(state(&first, "retry"), "retry_wait");
    assert!(fixture.0.join("attempt").exists());
    assert_cancelled(fixture.cancel("retry"), "retry", "held_for_recovery");
    let held = report(&fixture.inspect(), 0);
    assert_eq!(state(&held, "retry"), "held");
    assert_eq!(state(&held, "child"), "waiting");
    assert_eq!(held["state"], "blocked");
    thread::sleep(Duration::from_millis(3100));
    fs::remove_file(fixture.0.join("fixture-python")).unwrap();
    // Resume requires a valid interpreter path, but no body should start.
    fixture.python("raise AssertionError('no second dispatch')");
    assert_eq!(report(&fixture.resume("1", &plan), 1), held);
}

#[test]
fn cancel_refuses_bad_arguments_before_opening_a_postgres_session() {
    let fixture = Fixture::new();
    let listener = UnixListener::bind(fixture.0.join(".s.PGSQL.5432")).unwrap();
    listener.set_nonblocking(true).unwrap();
    let dsn = format!("host={} dbname=d user=u", fixture.0.display());
    let too_long = "a".repeat(65);
    for args in [
        vec!["--postgres"],
        vec!["", "--postgres"],
        vec!["1bad", "--postgres"],
        vec!["with-dash", "--postgres"],
        vec!["ü", "--postgres"],
        vec![&too_long, "--postgres"],
        vec!["valid"],
        vec!["valid", "--postgres", "--postgres"],
        vec!["valid", "--postgres", "--db", "unused"],
        vec!["valid", "--postgres", "--python", "unused"],
        vec!["valid", "--postgres", "--workers", "1"],
        vec!["valid", "--postgres", "unused"],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_flow-local"))
            .arg("cancel")
            .args(args)
            .env("RUSTFLOW_POSTGRES_DSN", &dsn)
            .output()
            .unwrap();
        assert!(output.stderr.starts_with(b"rflow: usage:"), "{output:?}");
        assert_cancel_refused(output);
    }
    assert!(matches!(listener.accept(), Err(e) if e.kind() == io::ErrorKind::WouldBlock));
}

#[test]
fn workers_overlap_and_feed_exact_accepted_values_then_reopen() {
    let fixture = Fixture::new();
    let output = run(
        &fixture,
        "2",
        json!([
            {"name": "good", "inputs": {"upstream": "join"}},
            {"name": "join", "inputs": {"a": "root_false", "b": "root_none", "same": "root_false"}, "after": ["side", "root_false"]},
            {"name": "side", "inputs": {}, "after": ["root_none"]},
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
    assert_eq!(tasks["side"]["value"], 42);
    assert_eq!(tasks["join"]["value"], i64::MIN);
    assert_eq!(tasks["good"]["value"], true);
    // Every value is inline in the store; the engine's attempt history shows
    // the two roots' attempts overlapping (each body also waits for the
    // other's to start).
    let history = Command::new(env!("CARGO_BIN_EXE_flow-local"))
        .args(["inspect-attempts", "--db"])
        .arg(fixture.db())
        .output()
        .unwrap();
    let history = report(&history, 0);
    let mut attempts = std::collections::BTreeMap::new();
    for invocation in history["invocations"].as_array().unwrap() {
        let task = invocation["task"].as_str().unwrap();
        assert_eq!(invocation["state"], "succeeded");
        assert_eq!(tasks[task]["outputs"]["return"]["representation"], "inline");
        if task == "join" {
            // Both edge kinds; the data edge also satisfies `after: [root_false]`.
            let edges: std::collections::BTreeSet<_> = invocation["after"]
                .as_array()
                .unwrap()
                .iter()
                .map(|edge| {
                    (
                        edge["task"].as_str().unwrap(),
                        edge["kind"].as_str().unwrap(),
                    )
                })
                .collect();
            assert_eq!(
                edges.into_iter().collect::<Vec<_>>(),
                [
                    ("root_false", "data"),
                    ("root_none", "data"),
                    ("side", "control")
                ]
            );
        }
        let [attempt] = invocation["attempts"].as_array().unwrap().as_slice() else {
            panic!("{invocation}")
        };
        let span = |key: &str| attempt[key].as_i64().unwrap();
        attempts.insert(
            task.to_owned(),
            (span("started_at_ms"), span("ended_at_ms")),
        );
    }
    assert_eq!(attempts.len(), 5);
    let (false_start, false_end) = attempts["root_false"];
    let (none_start, none_end) = attempts["root_none"];
    assert!(
        false_start < none_end && none_start < false_end,
        "{attempts:?}"
    );
    // The database holds runs: another plan is a second run beside the first.
    let second = report(
        &run(&fixture, "2", json!([{"name": "fail", "inputs": {}}])),
        1,
    );
    assert_ne!(second["run"], first["run"]);
    assert!(fixture.0.join("fail.executed").exists());
    fs::remove_file(fixture.0.join("fixture-python")).unwrap();
    let reopened = Command::new(env!("CARGO_BIN_EXE_flow-local"))
        .args(["inspect", "--run", first["run"].as_str().unwrap(), "--db"])
        .arg(fixture.db())
        .output()
        .unwrap();
    assert_eq!(report(&reopened, 0), first);
}

#[test]
fn known_failure_blocks_descendants_without_claiming_them() {
    let fixture = Fixture::new();
    let output = run(
        &fixture,
        "1",
        json!([
            {"name": "fail", "inputs": {}},
            {"name": "blocked", "inputs": {}, "after": ["fail"]},
            {"name": "also_blocked", "inputs": {"upstream": "blocked"}}
        ]),
    );
    let first = report(&output, 1);
    assert!(output.stderr.is_empty());
    assert_eq!(first["state"], "failed");
    assert_eq!(state(&first, "fail"), "failed");
    assert_eq!(first["tasks"]["fail"]["failure_class"], "task");
    assert!(first["tasks"]["fail"].get("value").is_none());
    for name in ["also_blocked", "blocked"] {
        assert_eq!(state(&first, name), "upstream_failed");
        assert_eq!(first["tasks"][name]["attempts"], 0);
        assert!(!fixture.0.join(format!("{name}.executed")).exists());
    }
    assert_eq!(report(&fixture.inspect(), 0), first);
}

/// An unusable child reply is a final, non-retryable `child_protocol`
/// failure (a retry policy retries only the retryable class), and the body's
/// output is never reflected.
#[test]
fn unusable_reply_fails_once_and_does_not_leak() {
    let fixture = Fixture::new();
    let plan = json!({"version": 1, "source": "source in private frame", "tasks": [
        {"name": "lost", "inputs": {}, "retry": {"delay_ms": 1}},
        {"name": "blocked", "inputs": {}, "after": ["lost"]},
        {"name": "fail", "inputs": {}, "retry": {"delay_ms": 1}},
    ]});
    let output = fixture.run("2", &serde_json::to_vec(&plan).unwrap());
    let first = report(&output, 1);
    assert!(output.stderr.is_empty(), "{output:?}");
    assert!(!String::from_utf8_lossy(&output.stdout).contains("private body output"));
    assert_eq!(state(&first, "lost"), "failed");
    assert_eq!(first["tasks"]["lost"]["failure_class"], "child_protocol");
    assert_eq!(first["tasks"]["lost"]["attempts"], 1);
    assert_eq!(state(&first, "blocked"), "upstream_failed");
    assert_eq!(state(&first, "fail"), "failed");
    assert_eq!(first["tasks"]["fail"]["attempts"], 1);
    assert_eq!(report(&fixture.inspect(), 0), first);
    assert_eq!(report(&fixture.resume("1", &plan), 1), first);
    assert!(fixture.0.join("lost.executed").exists());
    assert!(!fixture.0.join("blocked.executed").exists());
}

#[test]
fn resume_is_exact_and_continues_only_the_scheduled_attempts() {
    let fixture = Fixture::new();
    fixture.python(
        r#"import json, os, sys
request = json.load(sys.stdin)
assert set(request) == {"version", "source", "task", "inputs"}
assert request["source"] == "source in private frame"
task = request["task"]
prior = os.path.exists(task + ".first")
with open(task + (".second" if prior else ".first"), "x"):
    pass
if task == "root":
    assert not prior
    value = False
elif task in {"retry", "exhaust"}:
    assert request["inputs"].keys() == {"x"} and request["inputs"]["x"] is False
    if not prior or task == "exhaust":
        print('{"version":1,"status":"retryable"}')
        sys.exit(0)
    value = None
elif task == "finish":
    assert not prior and request["inputs"] == {}
    value = -7
else:
    raise AssertionError()
print(json.dumps({"version": 1, "status": "succeeded", "value": value}))
"#,
    );
    let plan = json!({"version": 1, "source": "source in private frame", "tasks": [
        {"name": "root", "inputs": {}},
        {"name": "retry", "inputs": {"x": "root"}, "after": ["root"], "retry": {"delay_ms": 3000}},
        {"name": "exhaust", "inputs": {"x": "root"}, "retry": {"delay_ms": 3000}},
        {"name": "finish", "inputs": {}, "after": ["retry"]},
    ]});
    assert_eq!(fixture.resume("1", &plan).status.code(), Some(2));
    assert!(!fixture.db().exists());
    // Stop after the first three attempts: both retries are scheduled.
    let output = fixture.execute_with(
        "run",
        "2",
        &serde_json::to_vec(&plan).unwrap(),
        &["--max-attempts", "3"],
    );
    let first = report(&output, 1);
    assert_eq!(first["state"], "active");
    assert_eq!(first["tasks"]["root"]["value"], false);
    assert_eq!(state(&first, "finish"), "waiting");
    assert!(!fixture.0.join("finish.first").exists());
    for name in ["retry", "exhaust"] {
        assert_eq!(state(&first, name), "retry_wait");
        assert_eq!(first["tasks"][name]["failure_class"], "retryable");
        assert!(!fixture.0.join(format!("{name}.second")).exists());
    }
    assert_eq!(report(&fixture.inspect(), 0), first);

    // Validate while dispatch would otherwise be possible. A changed plan
    // matches no run of the deployment; failed validation is passive.
    let mut changed_source = plan.clone();
    changed_source["source"] = json!("private source canary");
    let mut changed_binding = plan.clone();
    changed_binding["tasks"][1]["inputs"] = json!({"other": "root"});
    let mut changed_predecessor = plan.clone();
    changed_predecessor["tasks"][3]["after"] = json!(["root"]);
    let mut changed_policy = plan.clone();
    changed_policy["tasks"][1]["retry"]["delay_ms"] = json!(3001);
    let mut missing_task = plan.clone();
    missing_task["tasks"].as_array_mut().unwrap().pop();
    for changed in [
        changed_source,
        changed_binding,
        changed_predecessor,
        changed_policy,
        missing_task,
    ] {
        let rejected = fixture.resume("2", &changed);
        assert_eq!(rejected.status.code(), Some(2));
        assert!(rejected.stdout.is_empty());
        let message = String::from_utf8_lossy(&rejected.stderr);
        assert!(
            message.starts_with("rflow: ENGINE_RESUME_MISMATCH"),
            "{message}"
        );
        assert!(!message.contains("private source canary"));
    }
    assert!(!fixture.0.join("retry.second").exists());
    assert!(!fixture.0.join("exhaust.second").exists());
    assert_eq!(report(&fixture.inspect(), 0), first);

    // Task order is not part of the plan revision; resume follows the
    // scheduled retries to settlement and never reruns a success.
    let mut reordered = plan.clone();
    reordered["tasks"].as_array_mut().unwrap().reverse();
    let finished = report(&fixture.resume("1", &reordered), 1);
    assert_eq!(finished["run"], first["run"]);
    assert_eq!(finished["tasks"]["root"], first["tasks"]["root"]);
    assert_eq!(state(&finished, "retry"), "succeeded");
    assert_eq!(finished["tasks"]["retry"]["value"], Value::Null);
    assert_eq!(finished["tasks"]["finish"]["value"], -7);
    assert_eq!(state(&finished, "exhaust"), "failed");
    assert!(fixture.0.join("retry.second").exists());
    assert!(fixture.0.join("exhaust.second").exists());
    assert!(!fixture.0.join("root.second").exists());
    assert_eq!(report(&fixture.resume("2", &plan), 1), finished);
}

#[test]
fn due_retry_can_run_while_another_worker_still_has_a_live_claim() {
    let fixture = Fixture::new();
    fixture.python(
        r#"import json, os, sys, time
request = json.load(sys.stdin)
assert request["inputs"] == {}
task = request["task"]
def mark(event):
    with open(event, "x"):
        pass
def wait(event):
    # The event, not a wall-clock bound a loaded host can spend, ends the
    # wait; a body orphaned by a failed test exits with its parent.
    parent = os.getppid()
    while not os.path.exists(event):
        assert os.getppid() == parent, event
        time.sleep(0.01)
if task == "keeper":
    mark("keeper.started")
    wait("retry.second")
elif task == "retry":
    wait("keeper.started")
    if not os.path.exists("retry.first"):
        mark("retry.first")
        print('{"version":1,"status":"retryable"}')
        sys.exit(0)
    mark("retry.second")
else:
    raise AssertionError()
print('{"version":1,"status":"succeeded","value":true}')
"#,
    );
    let output = run(
        &fixture,
        "2",
        json!([
            {"name": "keeper", "inputs": {}},
            {"name": "retry", "inputs": {}, "retry": {"delay_ms": 100}},
        ]),
    );
    let finished = report(&output, 0);
    assert_eq!(finished["tasks"]["retry"]["value"], true);
    assert_eq!(finished["tasks"]["keeper"]["value"], true);
}

#[test]
fn a_retryable_reply_without_an_opt_in_is_a_final_failure() {
    let fixture = Fixture::new();
    fixture.python(
        r#"import json, sys
json.load(sys.stdin)
with open("once", "x"):
    pass
print('{"version":1,"status":"retryable"}')
"#,
    );
    let plan = json!({"version": 1, "source": "source in private frame", "tasks": [
        {"name": "fail", "inputs": {}},
    ]});
    let first = report(&fixture.run("1", &serde_json::to_vec(&plan).unwrap()), 1);
    assert_eq!(state(&first, "fail"), "failed");
    assert_eq!(first["tasks"]["fail"]["failure_class"], "retryable");
    assert_eq!(first["tasks"]["fail"]["attempts"], 1);
    assert_eq!(report(&fixture.resume("1", &plan), 1), first);
    assert_eq!(report(&fixture.inspect(), 0), first);
}

// These fixture plans are already in the runner's normalized JSON encoding.
// Seed exact pins directly so tests can stop before any particular dispatch.
fn retained_invocation(plan: &[u8], task: &str, bindings: &[u8]) -> Invocation {
    let revision = blob_digest(&[b"rustflow/local-preview/plan/v1\0".as_slice(), plan].concat());
    Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.clone(),
            task: task.into(),
        },
        definition: revision,
        inputs: blob_digest(
            &[b"rustflow/local-preview/bindings/v1\0".as_slice(), bindings].concat(),
        ),
        output_contract: output_contract(),
        loss_policy: LossPolicy::Hold,
    }
}

#[test]
fn exact_resume_without_retry_continues_pending_work_after_an_expired_claim() {
    use flow_engine::{BodyStarted, Engine, Envelope, Output, Selector, Status};
    let plan = json!({"version": 1, "source": "source in private frame", "tasks": [
        {"name": "blocked", "inputs": {}, "after": ["lost"]},
        {"name": "independent", "inputs": {}},
        {"name": "join", "inputs": {"x": "root"}},
        {"name": "lost", "inputs": {}},
        {"name": "root", "inputs": {}},
    ]});
    let fixture = Fixture::new();
    fixture.python(
        r#"import json, sys
request = json.load(sys.stdin)
assert request["source"] == "source in private frame"
task = request["task"]
with open(task + ".resumed", "x"):
    pass
if task == "join":
    assert request["inputs"].keys() == {"x"} and request["inputs"]["x"] is False
    value = None
else:
    assert task == "independent" and request["inputs"] == {}
    value = 42
print(json.dumps({"version": 1, "status": "succeeded", "value": value}))
"#,
    );
    // Submit without executing, then play a prior runner against the
    // deployment: `root` succeeds, `lost` is claimed and its lease expires.
    let submitted = report(
        &fixture.execute("run", "0", &serde_json::to_vec(&plan).unwrap()),
        0,
    );
    let run = submitted["run"].as_str().unwrap().to_owned();
    let mut engine =
        Engine::open(flow_store::v2::SqliteStore::open(&fixture.db()).unwrap()).unwrap();
    let worker = engine.register_worker("prior-runner", "test").unwrap();
    engine.propagate(8).unwrap();
    let mut root = None;
    let mut lost = None;
    for _ in 0..3 {
        let only = |task: &str| {
            Selector::only(&flow_model::native_task::InvocationId {
                run: run.clone(),
                revision: submitted["revision"].as_str().unwrap().to_owned(),
                task: task.to_owned(),
            })
        };
        if root.is_none() {
            root = engine.claim(&worker, &only("root"), 30_000).unwrap();
        }
        if lost.is_none() {
            lost = engine.claim(&worker, &only("lost"), 10).unwrap();
        }
    }
    let (root, lost) = (root.expect("root claim"), lost.expect("lost claim"));
    let success = Envelope {
        fence: root.fence.clone(),
        commit: format!("c-{}", root.fence.attempt),
        status: Status::Succeeded,
        outputs: vec![Output::inline(
            "return",
            &flow_runtime::exec::python::default_codec_contract(),
            b"false".to_vec(),
        )],
        report: Vec::new(),
        checks: Vec::new(),
        evaluation: None,
        empty: Vec::new(),
        paced: Vec::new(),
        capture: None,
        consumption: None,
        expanded: None,
    };
    let accepted = engine.complete(&success).unwrap();
    let late = Envelope {
        fence: lost.fence.clone(),
        commit: format!("c-{}", lost.fence.attempt),
        status: Status::Failed {
            class: "task".into(),
            body_started: BodyStarted::Yes,
            retry_after_ms: None,
        },
        outputs: Vec::new(),
        report: Vec::new(),
        checks: Vec::new(),
        evaluation: None,
        empty: Vec::new(),
        paced: Vec::new(),
        capture: None,
        consumption: None,
        expanded: None,
    };
    // The 10 ms lease expires on real time; wait for it, without a budget.
    while engine.expired(1).unwrap().is_empty() {
        thread::sleep(Duration::from_millis(5));
    }

    let before = report(&fixture.inspect(), 0);
    assert_eq!(before["tasks"]["root"]["value"], false);
    assert_eq!(state(&before, "join"), "ready");
    assert_eq!(state(&before, "independent"), "ready");
    assert_eq!(state(&before, "lost"), "running");
    assert_eq!(state(&before, "blocked"), "waiting");

    let mut changed = plan.clone();
    changed["source"] = json!("source in private frame\n");
    assert_resume_refused(fixture.resume("2", &changed));
    assert_eq!(report(&fixture.inspect(), 0), before);
    assert_eq!(engine.expired(1).unwrap().len(), 1); // refusal was read-only

    // Resume recovers the expired claim under its Hold loss policy and runs
    // the rest; nothing that succeeded runs again.
    let after = report(&fixture.resume("2", &plan), 1);
    assert_eq!(after["run"], run.as_str());
    assert_eq!(after["state"], "blocked");
    assert_eq!(after["tasks"]["root"], before["tasks"]["root"]);
    assert_eq!(state(&after, "lost"), "held");
    assert_eq!(state(&after, "blocked"), "waiting");
    for name in ["root", "lost", "blocked"] {
        assert!(!fixture.0.join(format!("{name}.resumed")).exists());
    }
    for (name, value) in [("join", Value::Null), ("independent", json!(42))] {
        assert_eq!(state(&after, name), "succeeded");
        assert_eq!(after["tasks"][name]["value"], value);
        assert!(fixture.0.join(format!("{name}.resumed")).exists());
    }
    assert!(engine.expired(1).unwrap().is_empty()); // resume persisted the hold
    assert!(engine.complete(&late).is_err());
    assert!(engine.lookup(&late.commit).unwrap().is_none());
    assert_eq!(engine.lookup(&success.commit).unwrap().unwrap(), accepted);
    assert_eq!(report(&fixture.resume("1", &plan), 1), after);
}

fn assert_resume_refused(output: Output) {
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
}

#[test]
fn resume_refuses_empty_partial_and_mismatched_retained_plans() {
    // Canonical runner JSON, including field order, so both retained IDs
    // match the incoming revision and only the second task's pin differs.
    let plan = br#"{"version":1,"source":"source in private frame","tasks":[{"name":"fail","inputs":{}},{"name":"lost","inputs":{}}]}"#;
    let fixture = Fixture::new();
    let mut store = SqliteTaskStore::initialize(&fixture.db(), NAMESPACE).unwrap();
    assert_resume_refused(fixture.execute("resume", "2", plan));
    assert!(store.ready(None, 2).unwrap().ready.is_empty());

    // Simulate a partial store using the non-preview, single-task submit route.
    let first = retained_invocation(plan, "fail", b"{}");
    store.submit(&first).unwrap();
    assert_resume_refused(fixture.execute("resume", "2", plan));
    assert_eq!(store.ready(None, 2).unwrap().ready, [first.id]);

    store
        .submit(&retained_invocation(
            plan,
            "lost",
            b"different retained bindings",
        ))
        .unwrap();
    assert_resume_refused(fixture.execute("resume", "2", plan));
    assert_eq!(
        report(&fixture.inspect(), 0)["tasks"],
        json!({
            "fail": {"status": "pending"}, "lost": {"status": "pending"}
        })
    );
    assert!(!fixture.0.join("fail.executed").exists());
    assert!(!fixture.0.join("lost.executed").exists());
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
        r#"{"version":1,"source":"x","tasks":[{"name":"fail","inputs":{}},{"name":"b","inputs":{},"after":["missing"]}]}"#,
        r#"{"version":1,"source":"x","tasks":[{"name":"fail","inputs":{},"after":["fail"]}]}"#,
        r#"{"version":1,"source":"x","tasks":[{"name":"fail","inputs":{}},{"name":"a","inputs":{"value":"b"}},{"name":"b","inputs":{},"after":["a"]}]}"#,
        r#"{"version":1,"source":"x","tasks":[{"name":"not-valid","inputs":{}}]}"#,
        r#"{"version":1,"source":"x","tasks":[{"name":"fail","inputs":{},"retry":null}]}"#,
        r#"{"version":1,"source":"x","tasks":[{"name":"fail","inputs":{},"retry":[1]}]}"#,
        r#"{"version":1,"source":"x","tasks":[{"name":"fail","inputs":{},"retry":{}}]}"#,
        r#"{"version":1,"source":"x","tasks":[{"name":"fail","inputs":{},"retry":{"delay_ms":1.0}}]}"#,
        r#"{"version":1,"source":"x","tasks":[{"name":"fail","inputs":{},"retry":{"delay_ms":true}}]}"#,
        r#"{"version":1,"source":"x","tasks":[{"name":"fail","inputs":{},"retry":{"delay_ms":-1}}]}"#,
        r#"{"version":1,"source":"x","tasks":[{"name":"fail","inputs":{},"retry":{"delay_ms":0}}]}"#,
        r#"{"version":1,"source":"x","tasks":[{"name":"fail","inputs":{},"retry":{"delay_ms":2592000001}}]}"#,
        r#"{"version":1,"source":"x","tasks":[{"name":"fail","inputs":{},"retry":{"delay_ms":1,"max_retries":10001}}]}"#,
        r#"{"version":1,"source":"x","tasks":[{"name":"fail","inputs":{},"retry":{"delay_ms":1,"max_delay_ms":0}}]}"#,
        r#"{"version":1,"source":"x","tasks":[{"name":"fail","inputs":{},"retry":{"delay_ms":1,"jitter":1.5}}]}"#,
        r#"{"version":1,"source":"x","tasks":[{"name":"fail","inputs":{},"retry":{"delay_ms":1,"jitter":0.0005}}]}"#,
        r#"{"version":1,"source":"x","tasks":[{"name":"fail","inputs":{},"retry":{"delay_ms":1,"delay_ms":2}}]}"#,
        r#"{"version":1,"source":"x","tasks":[{"name":"fail","inputs":{},"retry":{"delay_ms":1,"limit":2}}]}"#,
        r#"{"version":1,"source":"x","tasks":[{"name":"fail","inputs":{},"retry":{"delay_ms":1},"retry":{"delay_ms":2}}]}"#,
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
    // The 10 ms lease expires on real time; wait for it, without a budget.
    while store.expired(1).unwrap().is_empty() {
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
    b"rflow: local PostgreSQL configuration, connection or native store failed\n";

fn postgres_inspect() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_flow-local"));
    command.args(["inspect", "--postgres"]);
    command
}

/// A refused configuration states only the fixed reason; a failed
/// connection adds its non-secret class after it. Neither echoes the DSN.
fn assert_postgres_refused(output: Output) {
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8(output.stderr).unwrap();
    let reason = std::str::from_utf8(&POSTGRES_ERROR[..POSTGRES_ERROR.len() - 1]).unwrap();
    assert!(
        stderr.as_bytes() == POSTGRES_ERROR
            || stderr
                .strip_prefix(reason)
                .is_some_and(|rest| rest.starts_with(": ") && rest.ends_with('\n')),
        "{stderr}"
    );
    assert!(
        !stderr.contains("CANARY")
            && !stderr.contains("127.0.0.1")
            && !stderr.contains("flow-local-native-"),
        "{stderr}"
    );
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
    // A URL is parsed by the shared transport, which names its own refusal
    // and still never echoes the URL or its password.
    let output = postgres_inspect()
        .env(
            "RUSTFLOW_POSTGRES_DSN",
            format!("postgres://u:{secret}@127.0.0.1:{port}/d?host={host}"),
        )
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.starts_with("rflow: POSTGRES_URL: "), "{stderr}");
    assert!(
        !stderr.contains(secret) && !stderr.contains("127.0.0.1"),
        "{stderr}"
    );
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
        assert!(output.stderr.starts_with(b"rflow: usage:"));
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
        String::from_utf8(output.stderr).unwrap(),
        "rflow: PLAN_MALFORMED: the request is not one bounded version-1 plan object: \
         EOF while parsing a value at line 1 column 0\n"
    );
    assert!(matches!(listener.accept(), Err(e) if e.kind() == io::ErrorKind::WouldBlock));

    let mut child = postgres_inspect()
        .env("RUSTFLOW_POSTGRES_DSN", &dsn)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // The kernel accepts the Unix connection, but our endpoint never sends
    // any PostgreSQL startup response. This exercises more than socket open.
    // The command's own startup bound ends it; the test sets no second one.
    eprintln!("waiting with no time limit; a hang here means: PostgreSQL startup was not bounded");
    while child.try_wait().unwrap().is_none() {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(listener.accept().is_ok());
    assert_postgres_refused(child.wait_with_output().unwrap());
}
