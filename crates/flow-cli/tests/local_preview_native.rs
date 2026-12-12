#![cfg(target_os = "linux")]

use flow_model::{
    identity::blob_digest,
    native_task::{Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus, TaskCommands},
    preview_submission::PreviewSubmission,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::native_task::{
    SqliteTaskStore,
    local_preview::{NAMESPACE, RUN, TaskState, failed_outcome, output_contract},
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
    process::{Child, Command, Output, Stdio},
    sync::atomic::{AtomicUsize, Ordering},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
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
if sys.argv[1:] == ["-I", "-m", "flow_sdk._local_repair"]:
    frame = json.load(sys.stdin)
    assert set(frame) == {"version", "original", "tasks"} and frame["version"] == 1
    sys.stdout.write("OK")
    sys.exit(0)
"#;
        fs::write(&file, format!("#!/usr/bin/python3 -I\n{preflight}{body}")).unwrap();
        fs::set_permissions(&file, fs::Permissions::from_mode(0o700)).unwrap();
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
        self.start(mode, workers, plan).wait_with_output().unwrap()
    }

    fn start(&self, mode: &str, workers: &str, plan: &[u8]) -> Child {
        let mut child = Command::new(env!("CARGO_BIN_EXE_flow-local"))
            .current_dir(&self.0)
            .arg(mode)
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
    let deadline = Instant::now() + Duration::from_secs(10);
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
    assert_eq!(
        output.stderr,
        b"flow-local: invalid version-1 ordinary DAG request\n"
    );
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

fn assert_cancelled(output: Output, task: &str, disposition: &str) {
    assert_eq!(
        report(&output, 0),
        json!({"version": 1, "task": task, "disposition": disposition})
    );
    assert!(output.stderr.is_empty());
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
    until = time.monotonic() + 15
    while not os.path.exists("active.release"):
        assert time.monotonic() < until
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
    let stop = Instant::now() + Duration::from_secs(5);
    while !fixture.0.join("active.executed").exists() {
        assert!(runner.try_wait().unwrap().is_none());
        assert!(Instant::now() < stop);
        thread::sleep(Duration::from_millis(10));
    }
    // The single worker is still inside the first body. The cancelled queued
    // task has an unsatisfied predecessor and cannot have been dispatched.
    assert_cancelled(
        fixture.cancel("queued"),
        "queued",
        "cancelled_before_dispatch",
    );
    assert_cancelled(fixture.cancel("active"), "active", "held");
    let during = report(&fixture.inspect(), 0);
    assert_eq!(during["tasks"]["queued"], json!({"status": "cancelled"}));
    assert_eq!(during["tasks"]["active"], json!({"status": "held"}));
    assert_eq!(during["tasks"]["independent"], json!({"status": "pending"}));
    for name in ["control_child", "data_child", "held_child"] {
        assert_eq!(during["tasks"][name], json!({"status": "blocked"}));
    }
    fs::write(fixture.0.join("active.release"), b"").unwrap();
    let after = report(&runner.wait_with_output().unwrap(), 2);
    assert!(fixture.0.join("active.returned").exists());
    assert_eq!(after["tasks"]["independent"]["value"], false);
    for name in [
        "queued",
        "control_child",
        "data_child",
        "held_child",
        "active",
    ] {
        assert_eq!(after["tasks"][name], during["tasks"][name]);
        if name != "active" {
            assert!(!fixture.0.join(format!("{name}.executed")).exists());
        }
    }
    assert_eq!(report(&fixture.resume("2", &plan), 1), after);
    fs::remove_file(fixture.0.join("fixture-python")).unwrap();
    assert_cancelled(
        fixture.cancel("queued"),
        "queued",
        "cancelled_before_dispatch",
    );
    assert_cancelled(fixture.cancel("active"), "active", "held");
    assert_cancelled(
        fixture.cancel("independent"),
        "independent",
        "already_accepted",
    );
    assert_cancel_refused(fixture.cancel("Independent")); // never fold case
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
    let first = report(&fixture.run("1", &serde_json::to_vec(&plan).unwrap()), 1);
    assert_eq!(first["tasks"]["retry"]["status"], "retry_waiting");
    assert!(fixture.0.join("attempt").exists());
    assert_cancelled(fixture.cancel("retry"), "retry", "held");
    let held = report(&fixture.inspect(), 0);
    assert_eq!(held["tasks"]["retry"], json!({"status": "held"}));
    assert_eq!(held["tasks"]["child"], json!({"status": "blocked"}));
    wait_until_eligible(&first["tasks"], &["retry"]);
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
        assert!(
            output.stderr.starts_with(b"flow-local: usage:"),
            "{output:?}"
        );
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
    assert_ne!(tasks["root_false"]["worker"], tasks["root_none"]["worker"]);
    let store = SqliteTaskStore::open_read_only(&fixture.db()).unwrap();
    for task in store.local_preview_snapshot().unwrap() {
        if task.name == "join" {
            assert_eq!(task.predecessors, ["root_false", "root_none", "side"]);
        }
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
            {"name": "blocked", "inputs": {}, "after": ["fail"]},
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
    let plan = json!({"version": 1, "source": "source in private frame", "tasks": [
        {"name": "lost", "inputs": {}, "retry": {"delay_ms": 1}},
        {"name": "blocked", "inputs": {}, "after": ["lost"]},
        {"name": "fail", "inputs": {}, "retry": {"delay_ms": 1}},
    ]});
    let output = fixture.run("2", &serde_json::to_vec(&plan).unwrap());
    let first = report(&output, 2);
    assert_eq!(
        output.stderr,
        b"flow-local: local worker exchange did not complete safely\n"
    );
    assert_eq!(first["tasks"]["lost"], json!({"status": "held"}));
    assert_eq!(first["tasks"]["blocked"], json!({"status": "blocked"}));
    assert_eq!(first["tasks"]["fail"]["status"], "failed");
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
    let output = fixture.run("2", &serde_json::to_vec(&plan).unwrap());
    let first = report(&output, 1);
    let tasks = &first["tasks"];
    assert_eq!(tasks["root"]["value"], false);
    assert_eq!(tasks["finish"], json!({"status": "pending"}));
    assert!(!fixture.0.join("finish.first").exists());
    for name in ["retry", "exhaust"] {
        assert_eq!(tasks[name]["status"], "retry_waiting");
        assert!(tasks[name]["eligible_at_ms"].is_i64());
        assert!(tasks[name].get("worker").is_none());
        assert!(!fixture.0.join(format!("{name}.second")).exists());
    }
    assert_eq!(report(&fixture.inspect(), 0), first);
    assert_eq!(report(&fixture.resume("1", &plan), 1), first);
    wait_until_eligible(tasks, &["retry", "exhaust"]);

    // Validate while dispatch would otherwise be possible, including cases
    // where the task count still matches. Failed validation must be passive.
    let mut changed_source = plan.clone();
    changed_source["source"] = json!("private source canary");
    let mut changed_binding = plan.clone();
    changed_binding["tasks"][1]["inputs"] = json!({"other": "root"});
    let mut changed_predecessor = plan.clone();
    changed_predecessor["tasks"][3]["after"] = json!(["root"]);
    // Even when the native predecessor union is unchanged, removing the
    // author's redundant control edge changes the exact plan revision.
    let mut removed_redundant_edge = plan.clone();
    removed_redundant_edge["tasks"][1]
        .as_object_mut()
        .unwrap()
        .remove("after");
    let mut changed_policy = plan.clone();
    changed_policy["tasks"][1]["retry"]["delay_ms"] = json!(3001);
    let mut missing_task = plan.clone();
    missing_task["tasks"].as_array_mut().unwrap().pop();
    for changed in [
        changed_source,
        changed_binding,
        changed_predecessor,
        removed_redundant_edge,
        changed_policy,
        missing_task,
    ] {
        let rejected = fixture.resume("2", &changed);
        assert_eq!(rejected.status.code(), Some(2));
        assert!(rejected.stdout.is_empty());
        assert!(!String::from_utf8_lossy(&rejected.stderr).contains("private source canary"));
    }
    assert!(!fixture.0.join("retry.second").exists());
    assert!(!fixture.0.join("exhaust.second").exists());
    assert_eq!(report(&fixture.inspect(), 0), first);

    let mut reordered = plan.clone();
    reordered["tasks"].as_array_mut().unwrap().reverse();
    let finished = report(&fixture.resume("1", &reordered), 1);
    let tasks = &finished["tasks"];
    assert_eq!(tasks["root"], first["tasks"]["root"]);
    assert_eq!(tasks["retry"]["status"], "succeeded");
    assert_eq!(tasks["retry"]["value"], Value::Null);
    assert_eq!(tasks["finish"]["value"], -7);
    assert_eq!(tasks["exhaust"]["status"], "failed");
    assert!(fixture.0.join("retry.second").exists());
    assert!(fixture.0.join("exhaust.second").exists());
    assert!(!fixture.0.join("root.second").exists());
    assert_eq!(report(&fixture.resume("2", &plan), 1), finished);
}

fn wait_until_eligible(tasks: &Value, names: &[&str]) {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let eligible = names
        .iter()
        .map(|name| tasks[*name]["eligible_at_ms"].as_i64().unwrap())
        .max()
        .unwrap();
    let wait = (eligible - now).max(0) as u64;
    assert!(wait <= 3000);
    thread::sleep(Duration::from_millis(wait + 10));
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
    until = time.monotonic() + 5
    while not os.path.exists(event):
        assert time.monotonic() < until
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
    assert_eq!(first["tasks"]["fail"]["status"], "failed");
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
    let plan = br#"{"version":1,"source":"source in private frame","tasks":[{"name":"blocked","inputs":{},"after":["lost"]},{"name":"independent","inputs":{}},{"name":"join","inputs":{"x":"root"}},{"name":"lost","inputs":{}},{"name":"root","inputs":{}}]}"#;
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
    let mut store = SqliteTaskStore::initialize(&fixture.db(), NAMESPACE).unwrap();
    let root = retained_invocation(plan, "root", b"{}");
    let lost = retained_invocation(plan, "lost", b"{}");
    let submissions = [
        PreviewSubmission {
            invocation: &root,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &lost,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &retained_invocation(plan, "blocked", b"{}"),
            predecessors: std::slice::from_ref(&lost.id.task),
            retry: None,
        },
        PreviewSubmission {
            invocation: &retained_invocation(plan, "independent", b"{}"),
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &retained_invocation(plan, "join", br#"{"x":"root"}"#),
            predecessors: std::slice::from_ref(&root.id.task),
            retry: None,
        },
    ];
    let inputs = [
        ("root".into(), Default::default()),
        ("lost".into(), Default::default()),
        ("blocked".into(), Default::default()),
        ("independent".into(), Default::default()),
        ("join".into(), [("x".into(), "root".into())].into()),
    ]
    .into();
    store
        .submit_local_preview_plan_with_inputs(
            &submissions,
            None,
            &[],
            &Default::default(),
            Some(&inputs),
        )
        .unwrap();
    let worker = store.register_worker("prior-runner").unwrap();
    let claim = store.claim(&root.id, &worker, 10_000).unwrap().unwrap();
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Bool(false)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let success = Completion {
        commit: format!("local:{}", claim.fence.attempt),
        fence: claim.fence,
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    let accepted = store.complete_bundle(&success, &bundle).unwrap();
    let claim = store.claim(&lost.id, &worker, 10).unwrap().unwrap();
    let late = Completion {
        commit: format!("local:{}", claim.fence.attempt),
        fence: claim.fence,
        status: OutcomeStatus::Failed,
        outcome: failed_outcome(),
    };
    let stop = Instant::now() + Duration::from_secs(2);
    while store.expired(1).unwrap().is_empty() {
        assert!(Instant::now() < stop);
        thread::sleep(Duration::from_millis(5));
    }
    drop(store);

    let before = report(&fixture.inspect(), 0);
    assert_eq!(before["tasks"]["root"]["value"], false);
    assert_eq!(before["tasks"]["join"], json!({"status": "pending"}));
    assert_eq!(before["tasks"]["independent"], json!({"status": "pending"}));
    assert_eq!(before["tasks"]["lost"], json!({"status": "held"}));
    assert_eq!(before["tasks"]["blocked"], json!({"status": "blocked"}));

    let plan: Value = serde_json::from_slice(plan).unwrap();
    let mut changed = plan.clone();
    changed["source"] = json!("source in private frame\n");
    assert_resume_refused(fixture.resume("2", &changed));
    assert_eq!(report(&fixture.inspect(), 0), before);
    let mut store = SqliteTaskStore::open(&fixture.db()).unwrap();
    assert_eq!(store.expired(1).unwrap(), [lost.id]); // refusal was read-only

    let after = report(&fixture.resume("2", &plan), 1);
    for name in ["root", "lost", "blocked"] {
        assert_eq!(after["tasks"][name], before["tasks"][name]);
        assert!(!fixture.0.join(format!("{name}.resumed")).exists());
    }
    for (name, value) in [("join", Value::Null), ("independent", json!(42))] {
        assert_eq!(after["tasks"][name]["status"], "succeeded");
        assert_eq!(after["tasks"][name]["value"], value);
        assert!(fixture.0.join(format!("{name}.resumed")).exists());
    }
    assert!(store.expired(1).unwrap().is_empty()); // resume persisted the hold
    assert!(store.complete(&late).is_err());
    assert!(store.lookup(&late.commit).unwrap().is_none());
    assert_eq!(store.lookup(&success.commit).unwrap().unwrap(), accepted);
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
        r#"{"version":1,"source":"x","tasks":[{"name":"fail","inputs":{},"retry":{"delay_ms":60001}}]}"#,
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
