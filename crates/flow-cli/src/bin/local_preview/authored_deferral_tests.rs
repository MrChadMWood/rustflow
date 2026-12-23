use super::{super::super::Graph, *};
use flow_model::native_task::InvocationId;
use flow_store::native_task::local_preview::NAMESPACE;
use std::{
    env, fs,
    os::unix::fs::DirBuilderExt,
    path::PathBuf,
    process::Command,
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

const SOURCE: &str = include_str!("authored_deferral.py");
const PYTHON: &str = "RF_DEFERRAL_FIXTURE_PYTHON";

fn python() -> PathBuf {
    let python = PathBuf::from(env::var_os(PYTHON).expect("private source interpreter"));
    assert!(python.is_absolute() && python.is_file());
    python
}

fn sdk_plan(path: &Path) -> Vec<u8> {
    let output = Command::new(python())
        .args([
            "-I",
            "-c",
            "import sys; from flow_sdk.local import _encode, _execution_plan; \
             sys.stdout.buffer.write(_encode(_execution_plan(sys.argv[1], allow_deferral=True)))",
        ])
        .arg(path)
        .output()
        .unwrap();
    assert!(output.status.success(), "{:?}", output);
    output.stdout
}

fn entry<'a>(graph: &'a Graph<'_>, task: &str) -> &'a Entry<'a> {
    &graph.entries[graph.by_name[task]]
}

fn now_ms() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

fn wait_for(at: i64) {
    let end = Instant::now() + Duration::from_secs(6);
    while now_ms() < at + 5 {
        assert!(Instant::now() < end);
        thread::sleep(Duration::from_millis(10));
    }
}

fn controller(root: &Path, phase: &str, source: &Path) {
    let test = module_path!().split_once("::").unwrap().1;
    let output = Command::new(env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            &format!("{test}::controller_process"),
        ])
        .env("RF_AUTHORED_PHASE", phase)
        .env("RF_AUTHORED_ROOT", root)
        .env("RF_AUTHORED_SOURCE", source)
        .output()
        .unwrap();
    assert!(
        output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
        "{phase}: {}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}

#[test]
#[ignore = "fresh subprocess entry point"]
fn controller_process() {
    let path = PathBuf::from(env::var_os("RF_AUTHORED_ROOT").unwrap()).join("native.sqlite");
    let phase = env::var("RF_AUTHORED_PHASE").unwrap();
    let source = PathBuf::from(env::var_os("RF_AUTHORED_SOURCE").unwrap());
    let bytes = sdk_plan(&source);
    assert!(Plan::read(bytes.as_slice()).is_err());
    let plan = Plan::read_ordinary_sqlite(bytes.as_slice()).unwrap();
    let python = python();
    verify(&python, &plan).unwrap();
    let graph = Graph::new(&plan).unwrap();
    let poll = entry(&graph, "poll");
    let mut store = if phase == "first" {
        let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
        store
            .submit_local_preview_plan_with_deadlines(
                &graph.submissions(),
                None,
                &[],
                &BTreeMap::from([("poll".into(), poll.task.deadline_at_ms.unwrap())]),
            )
            .unwrap();
        store
    } else {
        SqliteTaskStore::open(&path).unwrap()
    };
    let worker = store.register_worker("sole-slot").unwrap();
    let mut step =
        |name, route| step(&mut store, &python, &worker, entry(&graph, name), route).unwrap();
    match phase.as_str() {
        "first" => {
            assert_eq!(step("poll", Route::Continuation), Transition::NoClaim);
            assert_eq!(step("poll", Route::OrdinaryReady), Transition::Deferred);
            assert_eq!(step("dependent", Route::OrdinaryReady), Transition::NoClaim);
            assert_eq!(
                step("independent", Route::OrdinaryReady),
                Transition::Accepted
            );
        }
        "altered-plan" => {
            assert_eq!(step("poll", Route::Continuation), Transition::NoClaim);
        }
        "retry" => {
            assert_eq!(step("poll", Route::OrdinaryReady), Transition::NoClaim);
            assert_eq!(step("poll", Route::Continuation), Transition::RetryWaiting);
            assert_eq!(step("dependent", Route::OrdinaryReady), Transition::NoClaim);
        }
        "resume" => {
            assert_eq!(step("poll", Route::OrdinaryReady), Transition::NoClaim);
            assert_eq!(step("poll", Route::Continuation), Transition::Accepted);
            assert_eq!(
                step("dependent", Route::OrdinaryReady),
                Transition::Accepted
            );
            assert_eq!(step("poll", Route::Continuation), Transition::NoClaim);
        }
        _ => panic!("unexpected test phase"),
    }
}

#[test]
#[ignore = "requires isolated source SDK on RF_DEFERRAL_FIXTURE_PYTHON"]
fn authored_checkpoint_boundary_across_processes() {
    let root = env::temp_dir().join(format!("flow-authored-deferral-{}", std::process::id()));
    fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
    let cutoff = now_ms() + 25_000;
    let gate = root.join("permit-success");
    let text = SOURCE
        .replace("PINNED_CUTOFF", &cutoff.to_string())
        .replace(
            "RETRY_GATE",
            &serde_json::to_string(gate.to_str().unwrap()).unwrap(),
        );
    let source = root.join("dag.py");
    fs::write(&source, &text).unwrap();
    let bytes = sdk_plan(&source);
    let plan = Plan::read_ordinary_sqlite(bytes.as_slice()).unwrap();
    let graph = Graph::new(&plan).unwrap();
    let id = |name| &entry(&graph, name).invocation.id;
    let poll = id("poll");
    let open = || SqliteTaskStore::open(&root.join("native.sqlite")).unwrap();
    controller(&root, "first", &source);
    let store = open();
    let ack = store.lookup_ordinary_deferral(poll).unwrap().unwrap();
    assert_eq!(ack.writer.epoch, 1);
    assert!(ack.eligible_at_ms < cutoff);
    assert_eq!(
        store.next_deferred_ordinary_preview_wake(poll).unwrap(),
        Some(ack.eligible_at_ms)
    );
    assert!(
        store
            .lookup(&format!("local:{}", ack.writer.attempt))
            .unwrap()
            .is_none()
    );
    assert!(store.ready(None, 16).unwrap().ready.is_empty());
    let tasks = store.local_preview_snapshot().unwrap();
    assert!(tasks.iter().any(|task| task.name == "poll"
        && matches!(task.state, flow_store::native_task::local_preview::TaskState::Deferred {
            eligible_at_ms
        } if eligible_at_ms == ack.eligible_at_ms)));
    // Work and exact plan verification must pin the authored root.
    assert!(store.local_preview_has_work().is_err());
    assert!(
        store
            .verify_local_preview_plan_with_deadlines(
                &graph.submissions(),
                &[],
                &BTreeMap::from([("poll".into(), cutoff)])
            )
            .is_err()
    );
    assert_eq!(
        serde_json::to_value(WaitStatus::Deferred {
            eligible_at_ms: ack.eligible_at_ms
        })
        .unwrap(),
        json!({"status": "deferred", "eligible_at_ms": ack.eligible_at_ms}),
    );
    let outcomes = |store: &SqliteTaskStore| {
        store
            .pending_outcomes(16)
            .unwrap()
            .into_iter()
            .map(|commit| store.lookup(&commit).unwrap().unwrap().completion)
            .collect::<Vec<_>>()
    };
    let accepted = outcomes(&store);
    assert_eq!(accepted.len(), 1);
    assert_eq!(&accepted[0].fence.invocation, id("independent"));
    drop(store);

    let changed = root.join("changed.py");
    fs::write(
        &changed,
        format!("{text}\n# different executable revision\n"),
    )
    .unwrap();
    wait_for(ack.eligible_at_ms);
    controller(&root, "altered-plan", &changed);
    controller(&root, "retry", &source);
    let store = open();
    let retry_at = store
        .next_deferred_ordinary_preview_wake(poll)
        .unwrap()
        .unwrap();
    assert!(retry_at > ack.eligible_at_ms && retry_at < cutoff);
    assert_eq!(outcomes(&store).len(), 1);
    drop(store);

    fs::write(&gate, b"").unwrap();
    wait_for(retry_at);
    controller(&root, "resume", &source);
    let store = open();
    assert_eq!(store.lookup_ordinary_deferral(poll).unwrap(), Some(ack));
    assert_eq!(
        store.next_deferred_ordinary_preview_wake(poll).unwrap(),
        None
    );
    let outcome = |id: &InvocationId, epoch, value| {
        let events = outcomes(&store);
        let c = events.iter().find(|e| &e.fence.invocation == id).unwrap();
        assert_eq!(c.fence.epoch, epoch);
        let bundle = store.lookup_bundle(&c.commit).unwrap().unwrap();
        assert_eq!(Scalar::from_bundle(&bundle).unwrap(), value);
    };
    outcome(poll, 3, Scalar::Integer(42));
    outcome(id("dependent"), 1, Scalar::Integer(43));
    outcome(id("independent"), 1, Scalar::Bool(false));
    drop(store);
    fs::remove_dir_all(root).unwrap();
}

/// A stand-in interpreter: `send` launches it directly with `-I -m MODULE`.
fn fake_python(name: &str, body: &str) -> PathBuf {
    use std::{io::Write, os::unix::fs::OpenOptionsExt};
    let path = env::temp_dir().join(format!(
        "flow-authored-deferral-{name}-{}",
        std::process::id()
    ));
    let mut script = fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o700)
        .open(&path)
        .unwrap();
    script
        .write_all(format!("#!/bin/sh\n{body}").as_bytes())
        .unwrap();
    path
}

/// The claimed-attempt bound `execute` uses without a renewal watch.
fn claimed() -> impl Fn() -> bool {
    let deadline = Deadline {
        local: Instant::now() + Duration::from_millis(u64::from(LEASE_MS)),
        unix_ms: now_ms() + i64::from(LEASE_MS),
    };
    move || deadline.live()
}

const REPLY: &str = r#"{"version":1,"status":"succeeded","value":42}"#;

#[test]
fn checkpoint_child_slower_than_pipe_budget_succeeds_within_lease() {
    // Import, compile and body together outlast one five-second pipe budget;
    // both pipes still finish promptly, so the lease alone bounds the wait.
    let python = fake_python(
        "slow",
        &format!("/bin/cat >/dev/null\n/bin/sleep 7\nprintf '%s' '{REPLY}'\n"),
    );
    let started = Instant::now();
    let reply = send(&python, b"{}", claimed());
    fs::remove_file(&python).unwrap();
    assert_eq!(reply.unwrap(), REPLY.as_bytes());
    assert!(started.elapsed() > PIPE_LIMIT);
}

/// A stalled child never finishes its pipe and never exits, so only two bounds
/// can end the exchange: the pipe budget and the claimed lease. The pipe budget
/// starts inside `send`, so the failure is never earlier than `PIPE_LIMIT`.
/// Failing before the lease shows that the pipe budget, not the lease, ended
/// the wait. The lease is 30 s past the budget, so this holds on a slow host
/// without bounding how promptly the budget fires.
fn assert_pipe_budget_ended(reply: Result<Vec<u8>>, elapsed: Duration) {
    assert!(matches!(reply, Err(Error::Child)));
    assert!(elapsed >= PIPE_LIMIT, "{elapsed:?}");
    assert!(
        elapsed < Duration::from_millis(u64::from(LEASE_MS)),
        "{elapsed:?}"
    );
}

#[test]
fn stalled_reply_fails_within_its_pipe_budget() {
    // The first reply byte starts the reply budget; the lease is far away.
    let python = fake_python(
        "stalled-reply",
        "/bin/cat >/dev/null\nprintf '{'\nexec /bin/sleep infinity\n",
    );
    let started = Instant::now();
    let reply = send(&python, b"{}", claimed());
    let elapsed = started.elapsed();
    fs::remove_file(&python).unwrap();
    assert_pipe_budget_ended(reply, elapsed);
}

#[test]
fn stalled_request_write_fails_within_its_pipe_budget() {
    // A child that never reads cannot accept a frame larger than the pipe.
    let python = fake_python("stalled-request", "exec /bin/sleep infinity\n");
    let frame = vec![b' '; 1 << 20];
    let started = Instant::now();
    let reply = send(&python, &frame, claimed());
    let elapsed = started.elapsed();
    fs::remove_file(&python).unwrap();
    assert_pipe_budget_ended(reply, elapsed);
}
