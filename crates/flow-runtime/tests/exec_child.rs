//! The one child launch path: exchange mechanics with a shell child, and the
//! Python SDK runner behind it, driven by the worker loop on the memory store.

#![cfg(unix)]

mod exec_cases;

use exec_cases::{TickingMemory, plan, submit, task};
use flow_engine::{EdgeSpec, Engine, PlanSpec, RetryPolicy};
use flow_runtime::exec::child::{ChildCommand, Exchange, exchange};
use flow_runtime::exec::python::{PythonPrograms, source_code};
use flow_runtime::exec::{
    Attempt, ExecOptions, Outcome, Program, Programs, RETURN_SLOT, RunState, Stop, StopReason,
    class, execute,
};
use flow_store_api::{EdgeKind, TriggerRule};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn sh(script: &str) -> ChildCommand {
    ChildCommand {
        program: "/bin/sh".into(),
        args: vec!["-c".into(), script.into()],
        env: vec![("ONLY".into(), "this".into())],
    }
}

#[test]
fn exchange_returns_the_reply_of_a_child_that_exits_zero() {
    // The request arrives on stdin and the environment is exactly the given one.
    let reply = exchange(
        &sh("cat; printf ':%s:' \"$ONLY\"; env | wc -l"),
        b"request",
        4096,
        &Stop::never(),
    );
    let Exchange::Reply(reply) = reply else {
        panic!("{reply:?}");
    };
    let text = String::from_utf8(reply).unwrap();
    assert!(text.starts_with("request:this:"), "{text}");
    // `sh` itself adds PWD and the like, never the parent's variables.
    assert!(!text.contains("CARGO"));
    assert!(matches!(
        exchange(&sh("printf ok; exit 3"), b"", 4096, &Stop::never()),
        Exchange::Broken(_)
    ));
    assert!(matches!(
        exchange(&sh("kill -9 $$"), b"", 4096, &Stop::never()),
        Exchange::Broken(_)
    ));
    // A reply over the bound is refused and the child does not linger.
    let started = Instant::now();
    assert!(matches!(
        exchange(
            &sh("head -c 100000 /dev/zero; sleep 600"),
            b"",
            4096,
            &Stop::never()
        ),
        Exchange::Broken(_)
    ));
    assert!(started.elapsed() < Duration::from_secs(30));
    // A large request to a child that never reads does not block the worker.
    let large = vec![b'x'; 1 << 20];
    assert_eq!(
        exchange(&sh("printf done"), &large, 4096, &Stop::never()),
        Exchange::Reply(b"done".to_vec())
    );
    let missing = ChildCommand {
        program: "/nonexistent/flow-child".into(),
        args: Vec::new(),
        env: Vec::new(),
    };
    assert!(matches!(
        exchange(&missing, b"", 4096, &Stop::never()),
        Exchange::NotStarted(_)
    ));
}

fn alive(pid: &str) -> bool {
    // A killed process may remain for a moment as a zombie of its reaper.
    std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| {
        !stat
            .rsplit(')')
            .next()
            .unwrap_or("")
            .trim_start()
            .starts_with('Z')
    })
}

#[test]
fn a_stopped_attempt_kills_the_whole_process_group() {
    let dir = std::env::temp_dir().join(format!("flow-exec-group-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let pids = dir.join("pids");
    let script = format!("sleep 600 & echo $! $$ > {}; wait", pids.display());
    let mut slow = task("slow");
    slow.attempt_timeout_ms = Some(400);
    let memory = TickingMemory::initialize();
    let mut engine = Engine::open(memory.store.clone()).unwrap();
    let run = submit(&mut engine, &plan(vec![slow]), "group");
    let stopped: Arc<Mutex<Vec<Exchange>>> = Arc::default();
    let seen = stopped.clone();
    let programs = move |_: &PlanSpec| -> Result<Arc<dyn Program>, String> {
        let (seen, script) = (seen.clone(), script.clone());
        Ok(Arc::new(move |_: &Attempt, stop: &Stop| {
            let result = exchange(&sh(&script), b"", 4096, stop);
            let outcome = match &result {
                Exchange::Stopped(reason) => Outcome::Stopped(*reason),
                _ => Outcome::failed(class::TASK),
            };
            seen.lock().unwrap().push(result);
            outcome
        }))
    };
    let started = Instant::now();
    let report = execute(&mut engine, &programs, &run.run, &ExecOptions::default()).unwrap();
    assert!(started.elapsed() < Duration::from_secs(20));
    assert_eq!(
        *stopped.lock().unwrap(),
        [Exchange::Stopped(StopReason::Timeout)]
    );
    assert_eq!(report.status.state, RunState::Failed);
    let text = std::fs::read_to_string(&pids).unwrap();
    let until = Instant::now() + Duration::from_secs(5);
    for pid in text.split_whitespace() {
        while alive(pid) {
            assert!(Instant::now() < until, "process {pid} survived its attempt");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A private interpreter environment that imports `flow_sdk` from this
/// checkout in isolated mode, as an installed SDK would be.
fn python(dir: &Path) -> PathBuf {
    let status = std::process::Command::new("python3")
        .args(["-m", "venv", "--without-pip"])
        .arg(dir)
        .status()
        .expect("python3 is required for the SDK child test");
    assert!(status.success());
    let lib = std::fs::read_dir(dir.join("lib"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let sdk = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../python")
        .canonicalize()
        .unwrap();
    std::fs::write(
        lib.join("site-packages/flow_src.pth"),
        format!("{}\n", sdk.display()),
    )
    .unwrap();
    dir.join("bin/python3")
}

const SOURCE: &str = r#"
from flow_sdk.local import task, RetryTask

@task
def one():
    return 41

@task(inputs={"x": "one"})
def two(x):
    return x + 1

@task(retry={"delay_ms": 10})
def flaky():
    raise RetryTask("again")

@task
def boom():
    raise ValueError("password=hunter2 went wrong")

@task(inputs={"x": "one", "lost": "boom"})
def join(x, lost):
    return lost is None and x == 41
"#;

const CHECKPOINT_SOURCE: &str = r#"
from flow_sdk.local import defer, task

@task(deferral="checkpoint_v1", retry={"delay_ms": 10})
def poll(*, checkpoint):
    if checkpoint is None:
        return defer(delay_ms=150, checkpoint=b'{"seen":1}')
    if checkpoint == b'{"seen":1}':
        return defer(delay_ms=150, checkpoint=b"x" * 100000)
    if checkpoint == b"x" * 100000:
        return 3
    raise ValueError("unexpected checkpoint")
"#;

#[test]
fn a_python_body_defers_and_re_enters_with_its_checkpoint() {
    use flow_artifacts::{MemoryArtifacts, Stores};
    let dir = std::env::temp_dir().join(format!("flow-exec-defer-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let python = PythonPrograms {
        python: python(&dir),
    };
    let mut poll = task("poll");
    poll.checkpoint = Some(flow_model::identity::blob_digest(b"checkpoint_v1"));
    poll.retry = Some(RetryPolicy::fixed(1, 10));
    let plan = PlanSpec {
        code: Some(source_code(CHECKPOINT_SOURCE)),
        ..plan(vec![poll])
    };
    let memory = TickingMemory::initialize();
    let mut engine = Engine::open(memory.store.clone()).unwrap();
    let run = submit(&mut engine, &plan, "python-defer");
    // The checkpoint each dispatch received, and what it returned.
    type Seen = (Option<Vec<u8>>, Outcome);
    let outcomes: Arc<Mutex<Vec<Seen>>> = Arc::default();
    let seen = outcomes.clone();
    let programs = move |plan: &PlanSpec| -> Result<Arc<dyn Program>, String> {
        let (inner, seen) = (python.load(plan)?, seen.clone());
        Ok(Arc::new(move |attempt: &Attempt, stop: &Stop| {
            let outcome = inner.run(attempt, stop);
            seen.lock()
                .unwrap()
                .push((attempt.checkpoint.clone(), outcome.clone()));
            outcome
        }))
    };
    let store = MemoryArtifacts::new("store-a");
    let options = ExecOptions {
        artifacts: Stores::one(Arc::new(store.clone())),
        ..ExecOptions::default()
    };
    let report = execute(&mut engine, &programs, &run.run, &options).unwrap();
    let outcomes = outcomes.lock().unwrap();
    assert_eq!(report.status.state, RunState::Succeeded, "{outcomes:?}");
    assert_eq!(
        (
            report.worker.claimed,
            report.worker.deferred,
            report.worker.failed
        ),
        (3, 2, 0)
    );
    // The keyword is None first, then exactly the committed bytes; the
    // second checkpoint is above the inline limit and came back from the
    // artifact store.
    let received: Vec<Option<usize>> = outcomes
        .iter()
        .map(|(checkpoint, _)| checkpoint.as_ref().map(Vec::len))
        .collect();
    assert_eq!(received, [None, Some(10), Some(100_000)]);
    assert!(matches!(
        &outcomes[0].1,
        Outcome::Deferred { delay_ms: 150, checkpoint, .. } if checkpoint == br#"{"seen":1}"#
    ));
    assert!(matches!(
        &outcomes[2].1,
        Outcome::Succeeded { outputs, .. } if outputs[0].1 == b"3"
    ));
    assert_eq!(store.puts(), 1);
    drop(outcomes);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn python_tasks_run_through_the_same_child_path() {
    let dir = std::env::temp_dir().join(format!("flow-exec-python-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let python = PythonPrograms {
        python: python(&dir),
    };
    let data = |predecessor: &str, parameter: &str, optional| EdgeSpec {
        predecessor: predecessor.into(),
        kind: EdgeKind::Data,
        slot: Some(RETURN_SLOT.into()),
        parameter: Some(parameter.into()),
        optional,
    };
    let mut two = task("two");
    two.after = vec![data("one", "x", false)];
    let mut flaky = task("flaky");
    flaky.retry = Some(RetryPolicy::fixed(1, 10));
    let mut join = task("join");
    join.trigger_rule = TriggerRule::AllDone;
    join.after = vec![data("boom", "lost", true), data("one", "x", true)];
    let plan = PlanSpec {
        code: Some(source_code(SOURCE)),
        ..plan(vec![task("one"), two, flaky, task("boom"), join])
    };
    let memory = TickingMemory::initialize();
    let mut engine = Engine::open(memory.store.clone()).unwrap();
    let run = submit(&mut engine, &plan, "python");
    // Record what each attempt produced on its way to the store.
    let outcomes: Arc<Mutex<Vec<(String, Outcome)>>> = Arc::default();
    let seen = outcomes.clone();
    let programs = move |plan: &PlanSpec| -> Result<Arc<dyn Program>, String> {
        let (inner, seen) = (python.load(plan)?, seen.clone());
        Ok(Arc::new(move |attempt: &Attempt, stop: &Stop| {
            let outcome = inner.run(attempt, stop);
            seen.lock()
                .unwrap()
                .push((attempt.task().to_owned(), outcome.clone()));
            outcome
        }))
    };
    let options = ExecOptions {
        slots: 3,
        ..ExecOptions::default()
    };
    let report = execute(&mut engine, &programs, &run.run, &options).unwrap();
    assert_eq!(report.status.state, RunState::Failed, "{report:?}");
    let counts = report.status.counts;
    assert_eq!(
        (counts.succeeded, counts.failed),
        (3, 2),
        "{:?}",
        outcomes.lock().unwrap()
    );
    let outcomes = outcomes.lock().unwrap();
    let of = |task: &str| -> Vec<&Outcome> {
        outcomes
            .iter()
            .filter(|(name, _)| name == task)
            .map(|(_, outcome)| outcome)
            .collect()
    };
    let value = |task: &str| match of(task)[..] {
        [Outcome::Succeeded { outputs, report }] => {
            assert!(report.started_at_ms.is_some() && report.failure_message.is_none());
            String::from_utf8(outputs[0].1.clone()).unwrap()
        }
        ref other => panic!("{task}: {other:?}"),
    };
    assert_eq!(value("one"), "41");
    assert_eq!(value("two"), "42");
    // The tolerant join read None for the failed predecessor (D6).
    assert_eq!(value("join"), "true");
    // `RetryTask` is the retryable class and used the retry budget.
    let flaky = of("flaky");
    assert_eq!(flaky.len(), 2);
    assert!(flaky.iter().all(|outcome| matches!(
        outcome, Outcome::Failed { class: found, .. } if found == class::RETRYABLE
    )));
    match of("boom")[..] {
        [
            Outcome::Failed {
                class: found,
                report,
                ..
            },
        ] => {
            assert_eq!(found, class::TASK);
            let message = report.failure_message.as_deref().unwrap();
            assert!(message.contains("ValueError"), "{message}");
            assert!(!message.contains("hunter2"), "{message}");
        }
        ref other => panic!("boom: {other:?}"),
    }
    drop(outcomes);
    let _ = std::fs::remove_dir_all(&dir);
}
