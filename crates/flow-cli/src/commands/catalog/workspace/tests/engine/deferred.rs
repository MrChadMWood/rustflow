//! Deferred checkpoint attempts in lineage export: the attempts of one
//! checkpointed task, each ending as a checkpoint until the last, are one
//! OpenLineage run with one terminal event.
use super::*;
use crate::commands::catalog::engine_lineage::{Options, emission, events};
use flow_engine::{Admission, Deferral, Value as Payload};

const CODEC: &[u8] = b"checkpoint-codec";

fn resumable(name: &str) -> TaskSpec {
    TaskSpec {
        checkpoint: Some(identity::blob_digest(CODEC)),
        ..spec(name, TriggerRule::AllSuccess, Vec::new())
    }
}

fn admit(engine: &mut Engine<SqliteStore>, worker: &str, id: &InvocationId) -> Admission {
    engine
        .claim(worker, &Selector::only(id), 60_000)
        .unwrap()
        .unwrap_or_else(|| panic!("{} admitted", id.task))
}

/// End `id`'s next dispatch as a checkpoint due in one millisecond, and
/// wait past the wake.
fn defer(engine: &mut Engine<SqliteStore>, worker: &str, id: &InvocationId, n: u32) {
    let admission = admit(engine, worker, id);
    engine
        .defer(&Deferral {
            fence: admission.fence.clone(),
            commit: format!("{}-{}-defer-{n}", id.run, id.task),
            delay_ms: 1,
            codec_contract: identity::blob_digest(CODEC),
            checkpoint: Payload::Inline(format!("{{\"cursor\":{n}}}").into_bytes()),
            report: Vec::new(),
            paced: Vec::new(),
        })
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(5));
}

/// Accept `id`'s next dispatch with one value.
fn succeed(engine: &mut Engine<SqliteStore>, worker: &str, id: &InvocationId) {
    let admission = admit(engine, worker, id);
    engine
        .complete(&Envelope {
            fence: admission.fence.clone(),
            commit: format!("{}-{}", id.run, id.task),
            status: Status::Succeeded,
            outputs: vec![Output::inline(
                "return",
                &identity::blob_digest(b"codec"),
                id.run.as_bytes().to_vec(),
            )],
            report: b"{}".to_vec(),
            checks: Vec::new(),
            evaluation: None,
            empty: Vec::new(),
            paced: Vec::new(),
            capture: None,
            consumption: None,
            expanded: None,
        })
        .unwrap();
    while engine.propagate(16).unwrap() {}
}

fn submit(engine: &mut Engine<SqliteStore>, run: &str, tasks: Vec<TaskSpec>) -> String {
    let mut tasks = tasks;
    tasks.sort_by(|a, b| a.task.cmp(&b.task));
    let request = RunRequest {
        run: Some(run.into()),
        parameters: identity::blob_digest(b"p"),
        deadline_at_ms: None,
        max_running: None,
        context: None,
    };
    let submitted = engine.submit(&PlanSpec::new(tasks), &request).unwrap();
    submitted.revision
}

fn at(run: &str, revision: &str, task: &str) -> InvocationId {
    InvocationId {
        run: run.into(),
        revision: revision.into(),
        task: task.into(),
    }
}

fn snapshot(db: &Path) -> read::Snapshot {
    let mut store = SqliteStore::open(db).unwrap();
    read::session(&mut store, Intent::Read, |s| {
        read::snapshot(s, Scope::Deployment, engine_source::MAX_ROWS)
    })
    .unwrap()
    .unwrap()
}

/// `(eventType, runId, attempt)` of each run event of `job`, in order.
fn of_job(events: &[Value], job: &str) -> Vec<(String, String, String)> {
    events
        .iter()
        .filter(|e| e["job"]["name"] == job)
        .map(|e| {
            (
                e["eventType"].as_str().unwrap().to_owned(),
                e["run"]["runId"].as_str().unwrap().to_owned(),
                e["run"]["facets"]["rflow_attempt"]["attempt"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
            )
        })
        .collect()
}

/// `poll` defers once in run `once` and twice in run `twice`, then
/// succeeds, and its dependant `then` reads its value; the ordinary run
/// `plain` runs beside them.
fn deferred_runs(db: &Path) {
    let mut engine =
        Engine::open(SqliteStore::initialize(db, "workspace:deferred").unwrap()).unwrap();
    let worker = engine.register_worker("w", "host").unwrap();
    for (run, deferrals) in [("once", 1), ("twice", 2)] {
        let revision = submit(
            &mut engine,
            run,
            vec![
                resumable("poll"),
                spec("then", TriggerRule::AllSuccess, vec![data("poll")]),
            ],
        );
        for n in 1..=deferrals {
            defer(&mut engine, &worker, &at(run, &revision, "poll"), n);
        }
        succeed(&mut engine, &worker, &at(run, &revision, "poll"));
        succeed(&mut engine, &worker, &at(run, &revision, "then"));
    }
    let revision = submit(
        &mut engine,
        "plain",
        vec![spec("only", TriggerRule::AllSuccess, Vec::new())],
    );
    succeed(&mut engine, &worker, &at("plain", &revision, "only"));
}

#[test]
fn deferred_checkpoint_attempts_are_one_run_with_one_terminal_event() {
    let dir = scratch("engine-lineage-deferred");
    let db = dir.0.join("engine.db");
    deferred_runs(&db);
    let snapshot = snapshot(&db);
    let export = events(&snapshot, None, Options::default()).unwrap();
    assert!(export.skipped.is_empty(), "{:?}", export.skipped);
    // Unrelated runs keep every event.
    let plain = of_job(&export.events, "plain.only");
    assert_eq!(
        plain.iter().map(|e| e.0.as_str()).collect::<Vec<_>>(),
        ["START", "COMPLETE"]
    );
    for (run, deferrals) in [("once", 1), ("twice", 2)] {
        let attempts: Vec<_> = snapshot
            .attempts_of(run, "poll")
            .iter()
            .map(|a| a.id.clone())
            .collect();
        assert_eq!(attempts.len(), deferrals + 1);
        let poll = of_job(&export.events, &format!("{run}.poll"));
        // One START when the first segment started, one COMPLETE when the
        // last ended, under one run ID.
        assert_eq!(
            poll.iter().map(|e| e.0.as_str()).collect::<Vec<_>>(),
            ["START", "COMPLETE"],
            "{run}: {poll:?}"
        );
        assert_eq!(poll[0].1, poll[1].1);
        assert_eq!(poll[0].2, attempts[0]);
        assert_eq!(poll[1].2, *attempts.last().unwrap());
        let complete = export
            .events
            .iter()
            .find(|e| e["job"]["name"] == format!("{run}.poll") && e["eventType"] == "COMPLETE")
            .unwrap();
        let facet = &complete["run"]["facets"]["rflow_attempt"];
        assert_eq!(facet["state"], "succeeded");
        assert_eq!(facet["epoch"], deferrals + 1);
        assert_eq!(
            facet["resumed"],
            json!({"attempt": attempts[0], "epoch": 1, "checkpoints": deferrals})
        );
        assert_eq!(facet["outputs"]["level"], "accepted");
        assert_eq!(complete["outputs"][0]["name"], format!("{run}/poll/return"));
        // The dependant reads the accepted value of the last segment.
        let then = export
            .events
            .iter()
            .find(|e| e["job"]["name"] == format!("{run}.then") && e["eventType"] == "COMPLETE")
            .unwrap();
        assert_eq!(then["inputs"][0]["name"], format!("{run}/poll/return"));
        assert_eq!(
            then["inputs"][0]["facets"]["version"],
            complete["outputs"][0]["facets"]["version"]
        );
        // The DAG run completes.
        let dag = of_job(&export.events, run);
        assert_eq!(
            dag.iter().map(|e| e.0.as_str()).collect::<Vec<_>>(),
            ["START", "COMPLETE"]
        );
    }
    // Replaying the snapshot gives the same bytes, and durable emission
    // reserves each event once.
    assert_eq!(
        events(&snapshot, None, Options::default()).unwrap().events,
        export.events
    );
    let (_, entries) = emission(&snapshot, false, false, false).unwrap();
    let ids: BTreeSet<_> = entries.iter().map(|e| e.0.clone()).collect();
    assert_eq!(ids.len(), entries.len());
}

/// The identities of `run`'s events that durable emission reserves.
fn reserved(snapshot: &read::Snapshot, run: &str) -> BTreeSet<String> {
    let (_, entries) = emission(snapshot, false, false, false).unwrap();
    entries
        .into_iter()
        .filter(|e| e.2.as_deref() == Some(run))
        .map(|e| e.0)
        .collect()
}

/// While a checkpointed task waits its run has started and not ended; each
/// later export keeps every event already exported, under the same
/// identity, and adds the terminal event once the continuation ends. A
/// task whose invocation is cancelled while it waits aborts at its
/// checkpoint.
#[test]
fn a_waiting_checkpoint_keeps_its_run_open_and_a_cancelled_one_aborts() {
    let dir = scratch("engine-lineage-waiting");
    let db = dir.0.join("engine.db");
    let mut engine =
        Engine::open(SqliteStore::initialize(&db, "workspace:waiting").unwrap()).unwrap();
    let worker = engine.register_worker("w", "host").unwrap();
    let revision = submit(
        &mut engine,
        "waits",
        vec![resumable("poll"), resumable("stopped")],
    );
    let (poll, stopped) = (
        at("waits", &revision, "poll"),
        at("waits", &revision, "stopped"),
    );
    defer(&mut engine, &worker, &poll, 1);
    defer(&mut engine, &worker, &stopped, 1);
    let waiting = snapshot(&db);
    let before = events(&waiting, None, Options::default()).unwrap();
    assert_eq!(
        of_job(&before.events, "waits.poll")
            .iter()
            .map(|e| e.0.as_str())
            .collect::<Vec<_>>(),
        ["START"]
    );
    let started = &before
        .events
        .iter()
        .find(|e| e["job"]["name"] == "waits.poll")
        .unwrap()["run"]["facets"]["rflow_attempt"];
    assert_eq!(started["state"], "deferred");
    let first = reserved(&waiting, "waits");

    // A second checkpoint, a cancellation and the last segment.
    defer(&mut engine, &worker, &poll, 2);
    engine.cancel(&stopped).unwrap();
    while engine.propagate(16).unwrap() {}
    let middle = reserved(&snapshot(&db), "waits");
    assert!(first.is_subset(&middle));
    succeed(&mut engine, &worker, &poll);
    let done = snapshot(&db);
    let after = events(&done, None, Options::default()).unwrap();
    let poll_events = of_job(&after.events, "waits.poll");
    assert_eq!(
        poll_events.iter().map(|e| e.0.as_str()).collect::<Vec<_>>(),
        ["START", "COMPLETE"]
    );
    assert_eq!(poll_events[0].1, of_job(&before.events, "waits.poll")[0].1);
    let aborted = of_job(&after.events, "waits.stopped");
    assert_eq!(
        aborted.iter().map(|e| e.0.as_str()).collect::<Vec<_>>(),
        ["START", "ABORT"]
    );
    assert_eq!(aborted[0].1, aborted[1].1);
    let last = reserved(&done, "waits");
    assert!(middle.is_subset(&last));
    // The DAG run is cancelled: its terminal event is ABORT.
    assert_eq!(
        of_job(&after.events, "waits")
            .iter()
            .map(|e| e.0.as_str())
            .collect::<Vec<_>>(),
        ["START", "ABORT"]
    );
}

/// An ended attempt in a state that has no event fails the export naming
/// its run, task, attempt and state.
#[test]
fn an_unexportable_attempt_is_named() {
    use crate::commands::catalog::engine_lineage::Failure;
    let dir = scratch("engine-lineage-unexportable");
    let db = dir.0.join("engine.db");
    deferred_runs(&db);
    let mut snapshot = snapshot(&db);
    let attempt = snapshot
        .attempts
        .iter_mut()
        .find(|a| a.invocation.run == "plain")
        .unwrap();
    attempt.state = flow_store_api::AttemptState::Running;
    let id = attempt.id.clone();
    let failure = events(&snapshot, None, Options::default()).unwrap_err();
    assert_eq!(
        failure,
        Failure::Unexportable {
            run: "plain".into(),
            task: "only".into(),
            attempt: id.clone(),
            state: "running",
        }
    );
    assert_eq!(
        failure.to_string(),
        format!(
            "LINEAGE_ATTEMPT_UNEXPORTABLE: run plain, task only: attempt {id} ended in state \
             running, which has no OpenLineage event"
        )
    );
}
