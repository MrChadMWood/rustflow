//! The worker loop on the SQLite store: the shared cases, a worker process
//! killed mid-task, and the 100,000-task measurement.

#![cfg(unix)]

mod exec_cases;

use exec_cases::{Deployment, after, plan, submit, task};
use flow_engine::Engine;
use flow_runtime::exec::{ExecOptions, Exit, Fixed, Outcome, RunState, execute};
use flow_store::v2::SqliteStore;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

struct Sqlite(PathBuf);

impl Deployment for Sqlite {
    type Store = SqliteStore;

    fn connect(&self) -> SqliteStore {
        SqliteStore::open(&self.0).unwrap()
    }
}

struct Scratch(PathBuf);

impl Scratch {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("flow-exec-{label}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn deployment(&self, name: &str) -> Sqlite {
        let path = self.0.join(format!("{name}.db"));
        drop(SqliteStore::initialize(&path, "deployment").unwrap());
        Sqlite(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn worker_loop_passes_every_case_on_sqlite() {
    let scratch = Scratch::new("cases");
    exec_cases::run_all(|name| scratch.deployment(name));
}

#[test]
fn killed_worker_child() {
    exec_cases::killed_child(|path| SqliteStore::open(Path::new(path)).unwrap());
}

#[test]
fn a_killed_worker_process_is_resumed_without_rerunning_successes() {
    let scratch = Scratch::new("killed");
    let deployment = scratch.deployment("killed");
    exec_cases::killed_parent(
        &deployment,
        deployment.0.to_str().unwrap(),
        "killed_worker_child",
        &scratch.0.join("marks"),
    );
}

fn peak_rss_kib() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|status| {
            let line = status.lines().find(|line| line.starts_with("VmHWM:"))?;
            line.split_whitespace().nth(1)?.parse().ok()
        })
        .unwrap_or(0)
}

/// The largest plan the default limits admit, with trivial bodies: 1,000
/// roots and 99 further layers, each task after one task of the layer
/// before. Run it in release mode:
/// `cargo test --release -p flow-runtime --test exec_sqlite -- --ignored --nocapture hundred`.
/// `FLOW_EXEC_MEASURE_SLOTS` sets the slots (default 4).
#[test]
#[ignore = "measurement: prints time and memory"]
fn hundred_thousand_tasks_at_default_limits() {
    const TASKS: usize = 100_000;
    const WIDTH: usize = 1_000;
    let slots = std::env::var("FLOW_EXEC_MEASURE_SLOTS")
        .ok()
        .and_then(|slots| slots.parse().ok())
        .unwrap_or(4);
    let scratch = Scratch::new("measure");
    let deployment = scratch.deployment("measure");
    let name = |n: usize| format!("t{n:06}");
    let tasks = (0..TASKS)
        .map(|n| match n.checked_sub(WIDTH) {
            Some(before) => after(&name(n), &[&name(before)]),
            None => task(&name(n)),
        })
        .collect();
    let plan = plan(tasks);
    let mut engine = Engine::open(deployment.connect()).unwrap();
    assert_eq!(engine.limits().max_plan_tasks, TASKS);
    let started = Instant::now();
    let run = submit(&mut engine, &plan, "measure");
    let submitted = started.elapsed();
    let after_submit = peak_rss_kib();
    drop(plan);
    let programs = Fixed(Arc::new(|_: &_, _: &_| Outcome::value(b"1".to_vec())));
    let options = ExecOptions {
        slots,
        ..ExecOptions::default()
    };
    let started = Instant::now();
    let report = execute(&mut engine, &programs, &run.run, &options).unwrap();
    let executed = started.elapsed();
    assert_eq!(report.exit, Exit::Settled);
    assert_eq!(report.status.state, RunState::Succeeded);
    assert_eq!(report.status.counts.succeeded, TASKS as u64);
    assert_eq!(report.worker.succeeded, TASKS as u64);
    let size = std::fs::metadata(&deployment.0).unwrap().len();
    println!(
        "measure tasks={TASKS} slots={slots} submit_s={:.2} execute_s={:.2} tasks_per_s={:.0} \
         peak_rss_after_submit_mib={:.1} peak_rss_mib={:.1} database_mib={:.1} scratch={}",
        submitted.as_secs_f64(),
        executed.as_secs_f64(),
        TASKS as f64 / executed.as_secs_f64(),
        after_submit as f64 / 1024.0,
        peak_rss_kib() as f64 / 1024.0,
        size as f64 / 1048576.0,
        scratch.0.display(),
    );
}
