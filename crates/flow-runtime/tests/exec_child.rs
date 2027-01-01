//! The one child launch path: exchange mechanics with a shell child, and the
//! Python SDK runner behind it, driven by the worker loop on the memory store.

#![cfg(unix)]

mod exec_cases;

use exec_cases::{TickingMemory, plan, submit, task};
use flow_engine::{EdgeSpec, Engine, PlanSpec, RetryPolicy};
use flow_runtime::exec::child::{ChildCommand, Exchange, exchange};
use flow_runtime::exec::python::{CodeRef, KeptCode, PlanCode, PythonPrograms, bundle_code};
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
    for pid in text.split_whitespace() {
        eprintln!(
            "waiting with no time limit; a hang here means: process {pid} survived its attempt"
        );
        while alive(pid) {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A private interpreter environment that imports `rflow` from this
/// checkout through a `.pth` file, as an editable install would.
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

/// A task interpreter that cannot import `rflow` says so in its reply
/// instead of exiting with only a traceback on its discarded stderr: the
/// worker reports a launch failure that names the interpreter.
#[test]
fn an_interpreter_without_rflow_replies_that_it_is_missing() {
    let dir = std::env::temp_dir().join(format!("flow-exec-bare-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let status = std::process::Command::new("python3")
        .args(["-m", "venv", "--without-pip"])
        .arg(&dir)
        .status()
        .expect("python3 is required for the SDK child test");
    assert!(status.success());
    let bare = ChildCommand {
        program: dir.join("bin/python3"),
        args: flow_runtime::exec::python::worker_args("rflow._engine_worker"),
        env: Vec::new(),
    };
    let reply = exchange(&bare, b"{}", 4096, &Stop::never());
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(
        reply,
        Exchange::Reply(br#"{"version":1,"status":"rflow_missing"}"#.to_vec())
    );
}

/// A private interpreter environment with `rflow` itself in its
/// site-packages, as an installed wheel puts it.
fn installed_python(dir: &Path) -> PathBuf {
    let python = python(dir);
    let lib = std::fs::read_dir(dir.join("lib"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path()
        .join("site-packages");
    std::fs::remove_file(lib.join("flow_src.pth")).unwrap();
    let sdk = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../python/rflow")
        .canonicalize()
        .unwrap();
    std::os::unix::fs::symlink(sdk, lib.join("rflow")).unwrap();
    python
}

const ENVIRONMENT_SOURCE: &str = r#"
import os, sys
import rflow
from rflow.local import task

@task
def probe():
    import helper_on_path
    return {
        "helper": helper_on_path.VALUE,
        "variable": os.environ.get("FLOW_EXEC_ENV_VALUE"),
        "digits": sys.flags.int_max_str_digits,
        "isolated": sys.flags.isolated,
        "ignore_environment": sys.flags.ignore_environment,
        "no_user_site": sys.flags.no_user_site,
        "path": os.environ["PYTHONPATH"] in sys.path,
        "rflow": rflow.__file__,
    }
"#;

/// The task's interpreter sees the worker's environment unchanged: a
/// `PYTHONPATH` entry is importable, a `PYTHON*` variable configures
/// Python, the user site is enabled. The worker module still comes from
/// the installed `rflow`, not from an `rflow` in the current directory or
/// on `PYTHONPATH`. The environment is the worker process's own, so the
/// test re-runs itself with it set.
#[test]
fn a_python_task_inherits_the_worker_environment() {
    const CHILD: &str = "FLOW_EXEC_ENV_CHILD";
    let Some(scratch) = std::env::var_os(CHILD).map(PathBuf::from) else {
        let scratch = std::env::temp_dir().join(format!("flow-exec-env-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&scratch);
        let (path, cwd) = (scratch.join("path"), scratch.join("cwd"));
        for dir in [&path, &cwd] {
            // An `rflow` that must not be the worker's.
            std::fs::create_dir_all(dir.join("rflow")).unwrap();
            std::fs::write(
                dir.join("rflow/__init__.py"),
                "raise ImportError('shadowed')\n",
            )
            .unwrap();
        }
        std::fs::write(
            path.join("helper_on_path.py"),
            "VALUE = 'from PYTHONPATH'\n",
        )
        .unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "a_python_task_inherits_the_worker_environment",
                "--exact",
                "--nocapture",
            ])
            .current_dir(&cwd)
            .env(CHILD, &scratch)
            .env("PYTHONPATH", &path)
            .env("PYTHONINTMAXSTRDIGITS", "640")
            .env("FLOW_EXEC_ENV_VALUE", "kept")
            .status()
            .unwrap();
        let _ = std::fs::remove_dir_all(&scratch);
        assert!(status.success());
        return;
    };
    let python = PythonPrograms::new(installed_python(&scratch.join("venv")));
    let plan = PlanSpec {
        code: Some(bundle_code("env_plan", ENVIRONMENT_SOURCE)),
        ..plan(vec![task("probe")])
    };
    let memory = TickingMemory::initialize();
    let mut engine = Engine::open(memory.store.clone()).unwrap();
    let run = submit(&mut engine, &plan, "python-env");
    let outcomes: Arc<Mutex<Vec<Outcome>>> = Arc::default();
    let seen = outcomes.clone();
    let programs = move |plan: &PlanSpec| -> Result<Arc<dyn Program>, String> {
        let (inner, seen) = (python.load(plan)?, seen.clone());
        Ok(Arc::new(move |attempt: &Attempt, stop: &Stop| {
            let outcome = inner.run(attempt, stop);
            seen.lock().unwrap().push(outcome.clone());
            outcome
        }))
    };
    let report = execute(&mut engine, &programs, &run.run, &ExecOptions::default()).unwrap();
    let outcomes = outcomes.lock().unwrap();
    assert_eq!(report.status.state, RunState::Succeeded, "{outcomes:?}");
    let [Outcome::Succeeded { outputs, .. }] = &outcomes[..] else {
        panic!("{outcomes:?}");
    };
    let seen: serde_json::Value = serde_json::from_slice(&outputs[0].1).unwrap();
    assert_eq!(seen["helper"], "from PYTHONPATH", "{seen}");
    assert_eq!(seen["variable"], "kept");
    assert_eq!(seen["digits"], 640);
    assert_eq!(
        (
            &seen["isolated"],
            &seen["ignore_environment"],
            &seen["no_user_site"]
        ),
        (&0.into(), &0.into(), &0.into())
    );
    assert_eq!(seen["path"], true);
    let loaded = seen["rflow"].as_str().unwrap();
    assert!(
        loaded.starts_with(scratch.join("venv").to_str().unwrap()),
        "{loaded}"
    );
}

const SOURCE: &str = r#"
from rflow.local import task, RetryTask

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
from rflow.local import defer, task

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
    let python = PythonPrograms::new(python(&dir));
    let mut poll = task("poll");
    poll.checkpoint = Some(flow_model::identity::blob_digest(b"checkpoint_v1"));
    poll.retry = Some(RetryPolicy::fixed(1, 10));
    let plan = PlanSpec {
        code: Some(bundle_code("poll_plan", CHECKPOINT_SOURCE)),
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
    let python = PythonPrograms::new(python(&dir));
    let data = |predecessor: &str, parameter: &str, optional| EdgeSpec {
        predecessor: predecessor.into(),
        kind: EdgeKind::Data,
        slot: Some(RETURN_SLOT.into()),
        parameter: Some(parameter.into()),
        optional,
        binding: 0,
    };
    let mut two = task("two");
    two.after = vec![data("one", "x", false)];
    let mut flaky = task("flaky");
    flaky.retry = Some(RetryPolicy::fixed(1, 10));
    let mut join = task("join");
    join.trigger_rule = TriggerRule::AllDone;
    join.after = vec![data("boom", "lost", true), data("one", "x", true)];
    let plan = PlanSpec {
        code: Some(bundle_code("plan", SOURCE)),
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
        [
            Outcome::Succeeded {
                outputs, report, ..
            },
        ] => {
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

const RETRY_ON_SOURCE: &str = r#"
from pathlib import Path

from rflow.local import task

MARKS = Path(MARKS_DIR)


def first(name):
    mark = MARKS / name
    if mark.exists():
        return False
    mark.touch()
    return True


def connect():
    raise ConnectionResetError("reset by peer")


@task(retry={"delay_ms": 10, "max_retries": 2, "on": ["ConnectionError"]})
def named():
    if first("named"):
        connect()
    return 7


@task(retry={"delay_ms": 10, "max_retries": 2, "on": ["ConnectionError"]})
def unlisted():
    raise ValueError("token=hunter2 rejected")
"#;

/// A policy's `errors` reach the child as `"retry_on"`: a raised subclass of
/// a listed type, from a nested call, is the retryable class and spends a
/// retry; an unlisted exception is a final task failure on its first
/// attempt, whose message names its class but not its text.
#[test]
fn a_python_body_retries_the_exception_types_its_policy_names() {
    let dir = std::env::temp_dir().join(format!("flow-exec-retry-on-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let marks = dir.join("marks");
    std::fs::create_dir_all(&marks).unwrap();
    let python = PythonPrograms::new(python(&dir));
    let policy = RetryPolicy {
        retry_on: flow_engine::retry::RetryOn::Only(vec![class::RETRYABLE.into()]),
        errors: vec!["ConnectionError".into()],
        ..RetryPolicy::fixed(2, 10)
    };
    let mut named = task("named");
    named.retry = Some(policy.clone());
    let mut unlisted = task("unlisted");
    unlisted.retry = Some(policy);
    let source = RETRY_ON_SOURCE.replace("MARKS_DIR", &format!("{:?}", marks.to_str().unwrap()));
    let plan = PlanSpec {
        code: Some(bundle_code("retry_on_plan", &source)),
        ..plan(vec![named, unlisted])
    };
    let memory = TickingMemory::initialize();
    let mut engine = Engine::open(memory.store.clone()).unwrap();
    let (report, outcomes) = run_recorded(&mut engine, &python, &plan, "retry-on", 2);
    assert_eq!(report.status.state, RunState::Failed, "{outcomes:?}");
    let of = |task: &str| -> Vec<&Outcome> {
        outcomes
            .iter()
            .filter(|(name, _)| name == task)
            .map(|(_, outcome)| outcome)
            .collect()
    };
    match of("named")[..] {
        [
            Outcome::Failed {
                class: retried,
                report,
                ..
            },
            Outcome::Succeeded { outputs, .. },
        ] => {
            assert_eq!(retried, class::RETRYABLE);
            let message = report.failure_message.as_deref().unwrap();
            assert!(message.contains("ConnectionResetError"), "{message}");
            assert_eq!(outputs[0].1, b"7");
        }
        ref other => panic!("named: {other:?}"),
    }
    match of("unlisted")[..] {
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
        ref other => panic!("unlisted: {other:?}"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Runs `plan` as run `run` with `programs`, recording each attempt's outcome.
fn run_recorded(
    engine: &mut Engine<flow_store_api::memory::MemoryStore>,
    programs: &PythonPrograms,
    plan: &PlanSpec,
    run: &str,
    slots: usize,
) -> (flow_runtime::exec::RunReport, Vec<(String, Outcome)>) {
    let run = submit(engine, plan, run);
    let outcomes: Arc<Mutex<Vec<(String, Outcome)>>> = Arc::default();
    let seen = outcomes.clone();
    let python = programs.clone();
    let recording = move |plan: &PlanSpec| -> Result<Arc<dyn Program>, String> {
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
        slots,
        ..ExecOptions::default()
    };
    let report = execute(engine, &recording, &run.run, &options).unwrap();
    let outcomes = outcomes.lock().unwrap().clone();
    (report, outcomes)
}

fn value_of(outcomes: &[(String, Outcome)], task: &str) -> String {
    match outcomes
        .iter()
        .filter(|(name, _)| name == task)
        .map(|(_, outcome)| outcome)
        .collect::<Vec<_>>()[..]
    {
        [Outcome::Succeeded { outputs, .. }] => String::from_utf8(outputs[0].1.clone()).unwrap(),
        ref other => panic!("{task}: {other:?}"),
    }
}

const MODULE_SCOPE: &str = r#"
import math as _math
from dataclasses import dataclass

from rflow.local import task

SCALE = 7
OFFSETS = {"a": 1}
_STARTS = []


@dataclass
class Box:
    value: int


def helper(x):
    return Box(x * SCALE + OFFSETS["a"]).value


@task
def one():
    return helper(6)


@task(inputs={"x": "one"})
def two(x):
    return x + int(_math.sqrt(16))


@task
def fresh_a():
    _STARTS.append("a")
    return len(_STARTS)


@task(after=["fresh_a"])
def fresh_b():
    _STARTS.append("b")
    return len(_STARTS)
"#;

#[test]
fn a_bundle_is_imported_with_its_module_scope_once_per_worker_and_each_attempt_is_fresh() {
    let dir = std::env::temp_dir().join(format!("flow-exec-scope-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let python = PythonPrograms::new(python(&dir));
    let data = |predecessor: &str, parameter: &str| EdgeSpec {
        predecessor: predecessor.into(),
        kind: EdgeKind::Data,
        slot: Some(RETURN_SLOT.into()),
        parameter: Some(parameter.into()),
        optional: false,
        binding: 0,
    };
    let mut two = task("two");
    two.after = vec![data("one", "x")];
    let mut fresh_b = task("fresh_b");
    fresh_b.after = vec![EdgeSpec::control("fresh_a")];
    let code = CodeRef::single_file("scope_plan", MODULE_SCOPE);
    let plan = PlanSpec {
        code: Some(code.to_code()),
        ..plan(vec![task("one"), two, task("fresh_a"), fresh_b])
    };
    let memory = TickingMemory::initialize();
    let mut engine = Engine::open(memory.store.clone()).unwrap();
    let (report, outcomes) = run_recorded(&mut engine, &python, &plan, "scope", 1);
    assert_eq!(report.status.state, RunState::Succeeded, "{outcomes:?}");
    // Module-level constants, a dataclass, a helper and an aliased import.
    assert_eq!(value_of(&outcomes, "one"), "43");
    assert_eq!(value_of(&outcomes, "two"), "47");
    // One slot ran both in turn, yet neither saw the other's module state:
    // every attempt is a fresh interpreter.
    assert_eq!(value_of(&outcomes, "fresh_a"), "1");
    assert_eq!(value_of(&outcomes, "fresh_b"), "1");
    // The bundle was written once, under its digest, and Python cached its
    // bytecode beside it for the later attempts.
    let CodeRef::Bundle { digest, .. } = &code else {
        unreachable!()
    };
    let cache = python.cache_dir().expect("a bundle was written");
    let entries: Vec<String> = std::fs::read_dir(&cache)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(entries, [digest.replace(':', "-")]);
    let bundle = cache.join(&entries[0]);
    assert_eq!(
        std::fs::read_to_string(bundle.join("scope_plan.py")).unwrap(),
        MODULE_SCOPE
    );
    let compiled = std::fs::read_dir(bundle.join("__pycache__"))
        .unwrap()
        .count();
    assert_eq!(compiled, 1);
    // A second run of the same revision reuses the bundle.
    let (again, _) = run_recorded(&mut engine, &python, &plan, "scope-again", 2);
    assert_eq!(again.status.state, RunState::Succeeded);
    assert_eq!(std::fs::read_dir(&cache).unwrap().count(), 1);
    // The directory is private to this worker and goes with it.
    drop(python);
    assert!(!cache.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_bundle_whose_files_do_not_match_its_digest_does_not_load() {
    let CodeRef::Bundle { module, digest, .. } = CodeRef::single_file("plan", SOURCE) else {
        unreachable!()
    };
    let tampered = CodeRef::Bundle {
        module,
        digest,
        files: [("plan.py".to_owned(), "import os\n".to_owned())].into(),
    };
    let plan = PlanSpec {
        code: Some(tampered.to_code()),
        ..plan(vec![task("one")])
    };
    let programs = PythonPrograms::new("/nonexistent/python");
    let refused = programs.load(&plan).err().unwrap();
    assert!(refused.contains("digest"), "{refused}");
    // Paths stay inside the bundle, and the bundle holds its module.
    for files in [
        [("../plan.py".to_owned(), String::new())],
        [("/plan.py".to_owned(), String::new())],
        [("other.py".to_owned(), String::new())],
    ] {
        let files: std::collections::BTreeMap<_, _> = files.into();
        let code = CodeRef::Bundle {
            module: "plan".into(),
            digest: flow_runtime::exec::python::bundle_digest(&files),
            files,
        };
        assert!(CodeRef::parse(&code.to_code()).is_err(), "{code:?}");
    }
    assert!(programs.cache_dir().is_none());
}

const KEPT_BEFORE: &str = r#"
from rflow.local import task

VERSION = 1


@task
def same():
    return VERSION


@task
def edited():
    return VERSION * 10
"#;

/// A linked run's task that keeps its parent's definition runs its
/// parent's code; every other task runs the plan's own code.
#[test]
fn a_task_that_keeps_earlier_code_runs_that_code() {
    let dir = std::env::temp_dir().join(format!("flow-exec-kept-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let python = PythonPrograms::new(python(&dir));
    let after = KEPT_BEFORE.replace("VERSION = 1", "VERSION = 2");
    let code = PlanCode {
        code: CodeRef::single_file("kept_plan", &after),
        kept: vec![KeptCode {
            code: CodeRef::single_file("kept_plan", KEPT_BEFORE),
            tasks: vec!["same".into()],
        }],
        functions: Default::default(),
    };
    let text = code.to_code();
    assert_eq!(PlanCode::parse(&text).unwrap(), code);
    assert_eq!(code.for_task("same"), &code.kept[0].code);
    assert_eq!(code.for_task("edited"), &code.code);
    let plan = PlanSpec {
        code: Some(text),
        ..plan(vec![task("edited"), task("same")])
    };
    let memory = TickingMemory::initialize();
    let mut engine = Engine::open(memory.store.clone()).unwrap();
    let (report, outcomes) = run_recorded(&mut engine, &python, &plan, "kept", 2);
    assert_eq!(report.status.state, RunState::Succeeded, "{outcomes:?}");
    assert_eq!(value_of(&outcomes, "same"), "1");
    assert_eq!(value_of(&outcomes, "edited"), "20");
    // Both bundles were written, once each.
    let cache = python.cache_dir().expect("bundles were written");
    assert_eq!(std::fs::read_dir(&cache).unwrap().count(), 2);
    // Without kept code the stored text is the plain reference.
    assert_eq!(
        PlanCode::single(code.code.clone()).to_code(),
        code.code.to_code()
    );
    // Malformed kept code does not load: a task in two groups, the plan's
    // own reference kept, unsorted tasks, or an empty group.
    let other = CodeRef::single_file("kept_plan", "x = 1\n");
    for kept in [
        vec![
            KeptCode {
                code: code.kept[0].code.clone(),
                tasks: vec!["same".into()],
            },
            KeptCode {
                code: other.clone(),
                tasks: vec!["same".into()],
            },
        ],
        vec![KeptCode {
            code: code.code.clone(),
            tasks: vec!["same".into()],
        }],
        vec![KeptCode {
            code: other.clone(),
            tasks: vec!["z".into(), "a".into()],
        }],
        vec![KeptCode {
            code: other.clone(),
            tasks: Vec::new(),
        }],
    ] {
        let text = serde_json::json!({
            "kind": "python-plan/1", "code": code.code, "kept": kept,
        })
        .to_string();
        assert!(PlanCode::parse(&text).is_err(), "{text}");
    }
    let empty = serde_json::json!({"kind": "python-plan/1", "code": code.code, "kept": []});
    assert!(PlanCode::parse(&empty.to_string()).is_err());
    drop(python);
    let _ = std::fs::remove_dir_all(&dir);
}

const INSTALLED: &str = r#"
from rflow.local import task

BASE = 40


@task
def answer():
    return BASE + 2
"#;

#[test]
fn an_installed_module_runs_only_while_it_is_the_submitted_code() {
    use flow_model::identity::{hex, sha256_bytes};
    let dir = std::env::temp_dir().join(format!("flow-exec-installed-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let interpreter = python(&dir);
    let lib = std::fs::read_dir(dir.join("lib"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let module = lib.join("site-packages/installed_flows.py");
    std::fs::write(&module, INSTALLED).unwrap();
    let python = PythonPrograms::new(interpreter);
    let plan = PlanSpec {
        code: Some(
            CodeRef::Installed {
                module: "installed_flows".into(),
                sha256: hex(&sha256_bytes(INSTALLED.as_bytes())),
                distribution: None,
            }
            .to_code(),
        ),
        ..plan(vec![task("answer")])
    };
    let memory = TickingMemory::initialize();
    let mut engine = Engine::open(memory.store.clone()).unwrap();
    let (report, outcomes) = run_recorded(&mut engine, &python, &plan, "installed", 1);
    assert_eq!(report.status.state, RunState::Succeeded, "{outcomes:?}");
    assert_eq!(value_of(&outcomes, "answer"), "42");
    // Nothing was written: the worker imports the installed module.
    assert!(python.cache_dir().is_none());
    // Another module under the same name is not the submitted definition:
    // the body does not start.
    std::fs::write(&module, INSTALLED.replace("40", "41")).unwrap();
    let (report, outcomes) = run_recorded(&mut engine, &python, &plan, "changed", 1);
    assert_eq!(report.status.state, RunState::Failed);
    assert!(
        matches!(
            &outcomes[..],
            [(_, Outcome::Failed { class: found, body_started: flow_engine::BodyStarted::No, .. })]
                if found == class::PROGRAM_UNAVAILABLE
        ),
        "{outcomes:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

const SLOW: &str = r#"
import time

from rflow.local import task

PAUSE = 0.3


def _pause(value):
    time.sleep(PAUSE)
    return value


@task
def t0():
    return _pause(0)


@task
def t1():
    return _pause(1)


@task
def t2():
    return _pause(2)


@task
def t3():
    return _pause(3)


@task
def t4():
    return _pause(4)


@task
def t5():
    return _pause(5)
"#;

#[test]
fn two_workers_with_separate_code_caches_share_one_run() {
    // The plan document is all the workers share: each writes the bundle
    // into its own private directory from the stored plan.
    let dir = std::env::temp_dir().join(format!("flow-exec-two-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let interpreter = python(&dir);
    let workers = [
        PythonPrograms::new(&interpreter),
        PythonPrograms::new(&interpreter),
    ];
    let names: Vec<String> = (0..6).map(|n| format!("t{n}")).collect();
    let plan = PlanSpec {
        code: Some(bundle_code("slow_plan", SLOW)),
        ..plan(names.iter().map(|name| task(name)).collect())
    };
    let memory = TickingMemory::initialize();
    let run = submit(
        &mut Engine::open(memory.store.clone()).unwrap(),
        &plan,
        "two",
    );
    let barrier = std::sync::Barrier::new(2);
    let reports = std::thread::scope(|scope| {
        let handles = workers.each_ref().map(|programs| {
            let (store, barrier, run) = (memory.store.clone(), &barrier, &run.run);
            scope.spawn(move || {
                let mut engine = Engine::open(store).unwrap();
                barrier.wait();
                let options = ExecOptions {
                    slots: 2,
                    ..ExecOptions::default()
                };
                execute(&mut engine, programs, run, &options).unwrap()
            })
        });
        handles.map(|handle| handle.join().unwrap())
    });
    for report in &reports {
        assert_eq!(report.status.state, RunState::Succeeded, "{reports:?}");
        assert!(
            report.worker.succeeded > 0,
            "both workers ran tasks: {reports:?}"
        );
    }
    assert_eq!(reports[0].worker.succeeded + reports[1].worker.succeeded, 6);
    let [a, b] = workers
        .each_ref()
        .map(|programs| programs.cache_dir().unwrap());
    assert_ne!(a, b);
    assert!(!a.starts_with(&b) && !b.starts_with(&a));
    drop(workers);
    let _ = std::fs::remove_dir_all(&dir);
}

const SHARED: &str = r#"
from rflow.local import task


@task
def double(value=3):
    return value * 2
"#;

/// SC07: a task that runs another name's function imports that function
/// from the plan's code; malformed functions do not load.
#[test]
fn a_task_backed_by_another_function_runs_that_function() {
    let dir = std::env::temp_dir().join(format!("flow-exec-shared-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let python = PythonPrograms::new(python(&dir));
    let code = PlanCode {
        code: CodeRef::single_file("shared_plan", SHARED),
        kept: Vec::new(),
        functions: [("other".to_owned(), "double".to_owned())].into(),
    };
    let text = code.to_code();
    assert_eq!(PlanCode::parse(&text).unwrap(), code);
    assert_eq!(code.function("other"), "double");
    assert_eq!(code.function("double"), "double");
    let plan = PlanSpec {
        code: Some(text),
        ..plan(vec![task("double"), task("other")])
    };
    let memory = TickingMemory::initialize();
    let mut engine = Engine::open(memory.store.clone()).unwrap();
    let (report, outcomes) = run_recorded(&mut engine, &python, &plan, "shared", 2);
    assert_eq!(report.status.state, RunState::Succeeded, "{outcomes:?}");
    assert_eq!(value_of(&outcomes, "double"), "6");
    assert_eq!(value_of(&outcomes, "other"), "6");
    for functions in [
        serde_json::json!({"double": "double"}),
        serde_json::json!({"other": "pkg.double"}),
        serde_json::json!({"other": ""}),
    ] {
        let text = serde_json::json!({
            "kind": "python-plan/1", "code": code.code, "functions": functions,
        })
        .to_string();
        assert!(PlanCode::parse(&text).is_err(), "{text}");
    }
    drop(python);
    let _ = std::fs::remove_dir_all(&dir);
}

const VALUES_SOURCE: &str = r#"
import dataclasses
import datetime

from rflow.local import task

LIMIT = 3  # Module scope is ordinary Python.


@dataclasses.dataclass(frozen=True)
class Row:
    key: tuple
    when: datetime.date


def helper(n):
    return bytes(range(256)) * n


@task
def big():
    return {"rows": [Row((1, "a"), datetime.date(2026, 1, LIMIT))], "blob": helper(512)}


@task(outputs={"left": "json", "right": "pickle"})
def split():
    return {"left": [1, 2], "right": {3, 4}}


@task(inputs={"value": "big", "left": "split"})
def use(value, left):
    row = value["rows"][0]
    assert type(row) is Row and row.key == (1, "a") and row.when.day == LIMIT, row
    assert value["blob"] == helper(512), "external bytes"
    return (len(value["blob"]), left)
"#;

#[test]
fn python_values_travel_through_codecs_and_the_artifact_store() {
    use flow_artifacts::{MemoryArtifacts, Stores};
    use flow_engine::SlotContract;
    use flow_runtime::exec::python::codec_contract;
    let dir = std::env::temp_dir().join(format!("flow-exec-values-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let interpreter = python(&dir);
    let json_codec = r#"{"id":"json","max_bytes":16777216,"version":1}"#;
    let pickle_codec = r#"{"id":"pickle","max_bytes":16777216,"version":1}"#;
    let mut split = task("split");
    split.outputs = vec![
        SlotContract {
            slot: "left".into(),
            codec_contract: codec_contract(json_codec),
            required: true,
            keyed: false,
        },
        SlotContract {
            slot: "right".into(),
            codec_contract: codec_contract(pickle_codec),
            required: true,
            keyed: false,
        },
    ];
    let mut using = task("use");
    using.after = vec![
        EdgeSpec {
            predecessor: "big".into(),
            kind: EdgeKind::Data,
            slot: Some(RETURN_SLOT.into()),
            parameter: Some("value".into()),
            optional: false,
            binding: 0,
        },
        EdgeSpec {
            predecessor: "split".into(),
            kind: EdgeKind::Data,
            slot: Some("left".into()),
            parameter: Some("left".into()),
            optional: false,
            binding: 0,
        },
    ];
    let mut plan = PlanSpec {
        code: Some(bundle_code("values_plan", VALUES_SOURCE)),
        ..plan(vec![task("big"), split, using])
    };
    for text in [json_codec, pickle_codec] {
        plan.codecs.insert(codec_contract(text), text.to_owned());
    }
    for trusted in [false, true] {
        let memory = TickingMemory::initialize();
        let mut engine = Engine::open(memory.store.clone()).unwrap();
        let run = submit(&mut engine, &plan, "python-values");
        let python = PythonPrograms::new(&interpreter).trusting(trusted);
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
        let store = MemoryArtifacts::new("store-a");
        let options = ExecOptions {
            artifacts: Stores::one(Arc::new(store.clone())),
            slots: 2,
            ..ExecOptions::default()
        };
        let report = execute(&mut engine, &programs, &run.run, &options).unwrap();
        let outcomes = outcomes.lock().unwrap();
        let of = |name: &str| {
            outcomes
                .iter()
                .find(|(task, _)| task == name)
                .map(|(_, outcome)| outcome.clone())
                .unwrap_or_else(|| panic!("{name}: {outcomes:?}"))
        };
        if !trusted {
            // Without the trust policy the pickle slot's task never starts.
            assert_eq!(report.status.state, RunState::Failed, "{outcomes:?}");
            assert!(matches!(
                of("split"),
                Outcome::Failed { class: found, body_started: flow_engine::BodyStarted::No, .. }
                    if found == class::CODEC_UNTRUSTED
            ));
            continue;
        }
        assert_eq!(report.status.state, RunState::Succeeded, "{outcomes:?}");
        // 128 KiB of bytes is above the inline limit: stored once, read back.
        assert_eq!(store.puts(), 1);
        match of("split") {
            Outcome::Succeeded { outputs, .. } => {
                assert_eq!(outputs[0], ("left".to_owned(), b"[1,2]".to_vec()));
                assert_eq!(outputs[1].0, "right");
            }
            other => panic!("{other:?}"),
        }
        match of("use") {
            Outcome::Succeeded { outputs, .. } => assert_eq!(
                String::from_utf8(outputs[0].1.clone()).unwrap(),
                r#"{"$":"tuple","v":[131072,[1,2]]}"#
            ),
            other => panic!("{other:?}"),
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}
