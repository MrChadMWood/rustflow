//! Sources on every backend (CAP-01): one poll of a source at a time, the
//! revision compare at completion, empty polls, reported schemas, gaps,
//! replays and operator resets.

use super::*;
use crate::sources::{
    Capture, FAILURE_SOURCE_SUPERSEDED, Grant, INVALID_SOURCE, ResetRequest, SOURCE_NAME_REQUIRED,
    SOURCE_SUPERSEDED, SOURCE_UNKNOWN, SourceSpec,
};
use flow_store_api::sources::PollCoverage;
use serde_json::{Value as Json, json};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "an_empty_poll_advances_the_source_lands_nothing_and_is_covered",
            empty_poll,
        ),
        (
            "a_second_poll_of_a_source_waits_on_its_scope_then_reads_the_advanced_cursor",
            serial_polls,
        ),
        (
            "a_reset_supersedes_a_running_poll_whose_completion_writes_nothing",
            superseded,
        ),
        (
            "a_reported_schema_is_stored_once_and_a_new_one_is_the_changed_fact",
            schemas,
        ),
        (
            "a_capture_is_required_of_a_capturing_success_and_a_replay_finds_its_poll",
            replay,
        ),
        (
            "source_declarations_are_refused_without_a_name_or_a_task",
            refused,
        ),
    ]
}

const ORDERS: &str = "orders";

/// `extract` captures from `orders`; `gated` waits for `extract` to show
/// `fact`.
pub(super) fn plan(gate: Option<&str>) -> PlanSpec {
    let mut tasks = vec![task("extract")];
    let mut requires = BTreeMap::new();
    if let Some(fact) = gate {
        tasks.push(after("gated", TriggerRule::AllSuccess, &["extract"]));
        requires.insert(
            "gated".to_owned(),
            json!({"task": "extract", "is": fact, "otherwise": "skip"}),
        );
    }
    let mut plan = plan_of(tasks);
    plan.requires = requires;
    plan.sources.insert(
        "extract".into(),
        SourceSpec {
            parameter: "src".into(),
            name: Some(ORDERS.into()),
        },
    );
    plan
}

fn capture(coverage: PollCoverage, cursor: &str) -> Capture {
    Capture {
        coverage,
        cursor: Some(cursor.into()),
        range: Some(json!({"after": cursor}).to_string()),
        gap: None,
        schema: None,
    }
}

/// A batch success: the value and its capture.
pub(super) fn batch(admission: &Admission, commit: &str, cursor: &str) -> Envelope {
    Envelope {
        capture: Some(capture(PollCoverage::Batch, cursor)),
        ..succeed(admission, commit)
    }
}

/// An empty poll: no value at all.
pub(super) fn empty(admission: &Admission, commit: &str, cursor: &str) -> Envelope {
    Envelope {
        outputs: Vec::new(),
        capture: Some(capture(PollCoverage::Empty, cursor)),
        ..succeed(admission, commit)
    }
}

fn source<S: Store>(e: &mut Engine<S>) -> (i64, Option<String>, usize) {
    let view = e
        .show_source(ORDERS, 100)
        .unwrap()
        .expect("the source exists");
    (view.row.revision, view.row.cursor, view.polls.len())
}

fn grant(admission: &Admission) -> &Grant {
    admission
        .source
        .as_ref()
        .expect("a capturing claim grants its source")
}

fn empty_poll<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    assert!(e.show_source(ORDERS, 10).unwrap().is_none());
    let run = e.submit(&plan(Some("covered")), &request("quiet")).unwrap();
    let admitted = admit(&mut e, &worker, &id(&run, "extract"));
    assert_eq!(
        grant(&admitted),
        &Grant {
            name: ORDERS.into(),
            revision: 0,
            cursor: None,
        }
    );
    e.complete(&empty(&admitted, "c-empty", "c1")).unwrap();
    assert_eq!(
        state(&mut e, &id(&run, "extract")),
        InvocationState::Succeeded
    );
    assert_eq!(source(&mut e), (1, Some("c1".into()), 1));
    let view = e.show_source(ORDERS, 10).unwrap().unwrap();
    let poll = &view.polls[0];
    assert_eq!(
        (
            poll.coverage,
            poll.landed,
            poll.commit.as_deref(),
            poll.epoch
        ),
        (PollCoverage::Empty, 0, Some("c-empty"), Some(1))
    );
    assert_eq!(poll.range.as_deref(), Some(r#"{"after":"c1"}"#));
    assert_eq!(view.row.task.as_deref(), Some("extract"));
    // Nothing landed: no output, no materialization.
    assert!(e.outputs("c-empty").unwrap().is_empty());
    let mut store = h.connect();
    let mut tx = store.begin(Intent::Read).unwrap();
    assert!(tx.load_asset_records("c-empty").unwrap().0.is_empty());
    assert_eq!(
        tx.load_source_poll("c-empty").unwrap().map(|p| p.revision),
        Some(1)
    );
    drop(tx);
    // `covered` admits the gated task.
    drain(&mut e);
    admit(&mut e, &worker, &id(&run, "gated"));
    // A batch poll is not covered: the same gate skips.
    let next = e.submit(&plan(Some("covered")), &request("busy")).unwrap();
    let admitted = admit(&mut e, &worker, &id(&next, "extract"));
    assert_eq!(grant(&admitted).revision, 1);
    assert_eq!(grant(&admitted).cursor.as_deref(), Some("c1"));
    e.complete(&batch(&admitted, "c-batch", "c2")).unwrap();
    drain(&mut e);
    assert!(claim(&mut e, &worker, &id(&next, "gated")).is_none());
    drain(&mut e);
    assert_eq!(state(&mut e, &id(&next, "gated")), InvocationState::Skipped);
    assert_eq!(source(&mut e), (2, Some("c2".into()), 2));
}

fn serial_polls<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let first = e.submit(&plan(None), &request("first")).unwrap();
    let second = e.submit(&plan(None), &request("second")).unwrap();
    let admitted = admit(&mut e, &worker, &id(&first, "extract"));
    // Guard 10: the source's scope is held by the first poll.
    assert!(claim(&mut e, &worker, &id(&second, "extract")).is_none());
    assert!(matches!(
        verdict(&mut e, &id(&second, "extract"), &worker),
        Verdict::Wait(_)
    ));
    e.complete(&batch(&admitted, "first-poll", "c1")).unwrap();
    let admitted = admit(&mut e, &worker, &id(&second, "extract"));
    assert_eq!(grant(&admitted).revision, 1);
    assert_eq!(grant(&admitted).cursor.as_deref(), Some("c1"));
    e.complete(&batch(&admitted, "second-poll", "c2")).unwrap();
    let polls = e.source_polls(ORDERS, None, 10).unwrap().unwrap();
    assert_eq!(
        polls
            .iter()
            .map(|p| (
                p.revision,
                p.commit.clone().unwrap(),
                p.cursor.clone().unwrap()
            ))
            .collect::<Vec<_>>(),
        [
            (2, "second-poll".to_owned(), "c2".to_owned()),
            (1, "first-poll".to_owned(), "c1".to_owned()),
        ]
    );
    // Paged below a revision.
    let older = e.source_polls(ORDERS, Some(2), 10).unwrap().unwrap();
    assert_eq!(older.len(), 1);
    assert!(e.source_polls("absent", None, 10).unwrap().is_none());
    assert_eq!(
        e.list_sources(None, 10)
            .unwrap()
            .iter()
            .map(|row| row.name.as_str())
            .collect::<Vec<_>>(),
        [ORDERS]
    );
}

fn reset_request(expect_revision: i64, cursor: Option<&str>) -> ResetRequest {
    ResetRequest {
        name: ORDERS.into(),
        cursor: cursor.map(str::to_owned),
        expect_revision,
        actor: "operator".into(),
        reason: Some("replay from the start".into()),
    }
}

fn invalid_code<T: std::fmt::Debug>(result: Result<T>) -> &'static str {
    match result {
        Err(Error::Invalid(found)) => found[0].code,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

fn superseded<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    assert_eq!(
        invalid_code(e.reset_source(&reset_request(0, None))),
        SOURCE_UNKNOWN
    );
    let first = e.submit(&plan(None), &request("first")).unwrap();
    let admitted = admit(&mut e, &worker, &id(&first, "extract"));
    e.complete(&batch(&admitted, "first-poll", "c1")).unwrap();
    let mut retried = plan(None);
    retried.tasks[0].retry = Some(crate::retry::RetryPolicy {
        max_retries: 1,
        delay_ms: DELAY as u64,
        backoff: Default::default(),
        max_delay_ms: None,
        jitter_permille: 0,
        retry_on: Default::default(),
        errors: Vec::new(),
    });
    let second = e.submit(&retried, &request("second")).unwrap();
    let admitted = admit(&mut e, &worker, &id(&second, "extract"));
    assert_eq!(grant(&admitted).revision, 1);
    // A reset that expects another revision is refused.
    assert_eq!(
        invalid_code(e.reset_source(&reset_request(0, Some("c0")))),
        SOURCE_SUPERSEDED
    );
    let reset = e.reset_source(&reset_request(1, Some("c0"))).unwrap();
    assert_eq!(
        (reset.revision, reset.coverage, reset.actor.as_deref()),
        (2, PollCoverage::Reset, Some("operator"))
    );
    // The running poll read revision 1: its completion writes nothing.
    let envelope = batch(&admitted, "second-poll", "c9");
    match e.complete(&envelope) {
        Err(Error::SourceSuperseded(message)) => assert!(message.contains(SOURCE_SUPERSEDED)),
        other => panic!("expected a superseded poll, got {other:?}"),
    }
    assert_eq!(e.lookup("second-poll").unwrap(), None);
    assert!(e.outputs("second-poll").unwrap().is_empty());
    assert_eq!(source(&mut e), (2, Some("c0".into()), 2));
    assert_eq!(
        state(&mut e, &id(&second, "extract")),
        InvocationState::Running
    );
    // The worker fails the attempt; the retry reads the reset cursor.
    let failed = fail(&admitted, "second-poll", FAILURE_SOURCE_SUPERSEDED);
    e.complete(&failed).unwrap();
    assert_eq!(
        state(&mut e, &id(&second, "extract")),
        InvocationState::RetryWait
    );
    let polls = e.source_polls(ORDERS, None, 10).unwrap().unwrap();
    assert_eq!(polls.len(), 2);
}

fn schemas<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let fields = |ty: &str| {
        vec![
            ("id".to_owned(), "int64".to_owned()),
            ("amount".to_owned(), ty.to_owned()),
        ]
    };
    let mut changed = Vec::new();
    for (round, (ty, coverage)) in [
        ("int64", PollCoverage::Batch),
        ("int64", PollCoverage::Empty),
        ("double", PollCoverage::Empty),
    ]
    .into_iter()
    .enumerate()
    {
        let run = e
            .submit(&plan(Some("changed")), &request(&format!("round-{round}")))
            .unwrap();
        let admitted = admit(&mut e, &worker, &id(&run, "extract"));
        let commit = format!("poll-{round}");
        let mut envelope = match coverage {
            PollCoverage::Batch => batch(&admitted, &commit, "c"),
            _ => empty(&admitted, &commit, "c"),
        };
        let mut reported = envelope.capture.take().unwrap();
        reported.schema = Some(fields(ty));
        if round == 2 {
            reported.gap = Some(json!({"lost": ["c", "d"]}).to_string());
        }
        envelope.capture = Some(reported);
        e.complete(&envelope).unwrap();
        drain(&mut e);
        // The gated task runs only after a changed schema.
        changed.push(claim(&mut e, &worker, &id(&run, "gated")).is_some());
    }
    assert_eq!(changed, [true, false, true]);
    let view = e.show_source(ORDERS, 10).unwrap().unwrap();
    let flags: Vec<bool> = view.polls.iter().rev().map(|p| p.schema_changed).collect();
    assert_eq!(flags, [true, false, true]);
    // The first two share one stored schema; the newest is the source's.
    assert_eq!(view.polls[1].schema_digest, view.polls[2].schema_digest);
    assert_ne!(view.polls[0].schema_digest, view.polls[1].schema_digest);
    assert_eq!(view.row.schema_digest, view.polls[0].schema_digest);
    let body: Json = serde_json::from_str(view.schema.as_deref().unwrap()).unwrap();
    assert_eq!(body["format"], "reported/1");
    assert_eq!(
        body["fields"][1],
        json!({"name": "amount", "type": "double"})
    );
    // The gap is kept on its poll and raised once.
    assert!(view.polls[0].gap.is_some());
    let gaps: Vec<EventRow> = e
        .events(100)
        .unwrap()
        .into_iter()
        .filter(|event| event.kind == EventKind::SourceGap)
        .collect();
    assert_eq!(gaps.len(), 1);
    assert_eq!(gaps[0].commit.as_deref(), Some("poll-2"));
}

fn replay<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let run = e.submit(&plan(None), &request("one")).unwrap();
    let admitted = admit(&mut e, &worker, &id(&run, "extract"));
    // A capturing success must say what it polled.
    rejected(e.complete(&succeed(&admitted, "bare")), Rejection::Invalid);
    let envelope = batch(&admitted, "poll", "c1");
    h.controls.fail_next_commit(CommitFault::CommitLost);
    assert!(matches!(e.complete(&envelope), Err(Error::CommitUnknown)));
    assert!(e.show_source(ORDERS, 10).unwrap().is_none());
    let receipt = e.complete(&envelope).unwrap();
    assert_eq!(e.complete(&envelope).unwrap(), receipt);
    assert_eq!(source(&mut e), (1, Some("c1".into()), 1));
    // Another capture under the same commit is another outcome.
    let mut moved = envelope.clone();
    moved.capture.as_mut().unwrap().cursor = Some("c2".into());
    rejected(e.complete(&moved), Rejection::Conflict);
    // A capture from a task that captures nothing is invalid.
    let other = e
        .submit(&plan_of(vec![task("plain")]), &request("plain"))
        .unwrap();
    let admitted = admit(&mut e, &worker, &id(&other, "plain"));
    assert!(admitted.source.is_none());
    rejected(
        e.complete(&batch(&admitted, "plain-poll", "x")),
        Rejection::Invalid,
    );
    assert_eq!(source(&mut e), (1, Some("c1".into()), 1));
}

fn refused<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let mut derived = plan(None);
    derived.sources.get_mut("extract").unwrap().name = None;
    assert_eq!(
        invalid_code(e.submit(&derived, &request("derived"))),
        SOURCE_NAME_REQUIRED
    );
    let mut ghost = plan(None);
    ghost.sources.insert("ghost".into(), SourceSpec::default());
    assert_eq!(
        invalid_code(e.submit(&ghost, &request("ghost"))),
        INVALID_SOURCE
    );
    let mut declared = plan(None);
    declared.tasks[0].writes = vec![WriteScope {
        kind: ScopeKind::Source,
        name: ORDERS.into(),
        slice: String::new(),
    }];
    assert_eq!(
        invalid_code(e.submit(&declared, &request("declared"))),
        INVALID_SOURCE
    );
    assert!(e.list_sources(None, 10).unwrap().is_empty());
}
