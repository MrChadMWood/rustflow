//! The opt-in phase trace (`RUSTFLOW_ATTEMPT_TRACE`): a worker started with
//! the variable writes each attempt's claim, preparation, slot, completion
//! and finish as JSON lines on the monotonic clock, in order, and the run is
//! the same as without it. The trace is read once per process, so the
//! traced worker runs in a child of this test binary.

#![cfg(unix)]

mod exec_cases;

use flow_engine::Engine;
use flow_runtime::exec::{ExecOptions, Fixed, Outcome, Program, RunState, execute};
use serde_json::Value;
use std::collections::BTreeMap;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

const TRACE_ENV: &str = "RUSTFLOW_ATTEMPT_TRACE";
const CHILD_ENV: &str = "RUSTFLOW_TEST_ATTEMPT_TRACE_CHILD";
const TEST: &str = "a_traced_worker_writes_each_attempt_s_phases_in_order";

/// Run a three-task chain on memory and report its counts on stdout.
fn chain() {
    use exec_cases::{Deployment, TickingMemory, after, plan, submit, task};
    let deployment = TickingMemory::initialize();
    let mut engine = Engine::open(deployment.connect()).expect("open");
    let run = submit(
        &mut engine,
        &plan(vec![task("a"), after("b", &["a"]), after("c", &["b"])]),
        "traced",
    );
    let programs = Fixed(Arc::new(
        |_: &flow_runtime::exec::Attempt, _: &flow_runtime::exec::Stop| {
            Outcome::value(b"1".to_vec())
        },
    ) as Arc<dyn Program>);
    let options = ExecOptions {
        slots: 1,
        poll: Duration::from_millis(20),
        ..ExecOptions::default()
    };
    let report = execute(&mut engine, &programs, &run.run, &options).expect("execute");
    assert_eq!(report.status.state, RunState::Succeeded);
    println!("succeeded={}", report.worker.succeeded);
}

#[test]
fn a_traced_worker_writes_each_attempt_s_phases_in_order() {
    if std::env::var_os(CHILD_ENV).is_some() {
        chain();
        return;
    }
    let directory = std::env::temp_dir().join(format!("rustflow-trace-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let path = directory.join("trace.jsonl");
    let run = |traced: bool| {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", TEST, "--nocapture", "--test-threads", "1"])
            .env(CHILD_ENV, "1")
            .env_remove(TRACE_ENV);
        if traced {
            command.env(TRACE_ENV, &path);
        }
        let output = command.output().expect("run the child");
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout).unwrap()
    };
    // Untraced first: the same run, and no file.
    assert!(run(false).contains("succeeded=3"));
    assert!(!path.exists());
    assert!(run(true).contains("succeeded=3"));
    let text = std::fs::read_to_string(&path).unwrap();
    std::fs::remove_dir_all(&directory).unwrap();
    let lines: Vec<Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let mut attempts: BTreeMap<String, BTreeMap<String, (u64, u64)>> = BTreeMap::new();
    for line in &lines {
        let (Some(phase), Some(t), Some(d)) =
            (line["p"].as_str(), line["t"].as_u64(), line["d"].as_u64())
        else {
            panic!("malformed trace line {line}");
        };
        assert!(line["c"].as_u64().is_some() && line["th"].as_str().is_some());
        if let Some(attempt) = line["a"].as_str() {
            attempts
                .entry(attempt.to_owned())
                .or_default()
                .insert(phase.to_owned(), (t, t + d));
        }
    }
    assert_eq!(attempts.len(), 3, "{text}");
    let mut completed = Vec::new();
    for phases in attempts.values() {
        let order = ["claim", "prepare", "dispatch", "slot", "finish"];
        for pair in order.windows(2) {
            let (before, after) = (phases[pair[0]], phases[pair[1]]);
            assert!(
                before.1 <= after.0,
                "{} ends after {} starts: {text}",
                pair[0],
                pair[1]
            );
        }
        // The completion transaction is inside finishing.
        let (finish, complete) = (phases["finish"], phases["complete"]);
        assert!(finish.0 <= complete.0 && complete.1 <= finish.1);
        completed.push((phases["claim"].0, complete.1));
    }
    // A chain: each attempt is claimed after its predecessor completed.
    completed.sort_unstable();
    for pair in completed.windows(2) {
        assert!(pair[0].1 <= pair[1].0, "{text}");
    }
}
