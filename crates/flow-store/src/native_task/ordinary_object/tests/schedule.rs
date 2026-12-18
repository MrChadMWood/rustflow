//! Control-only `all_done` joins and absolute task cutoffs in a fresh
//! unconfigured managed-object graph.

use super::*;
use flow_model::preview_submission::{TerminalRule, TerminalRules};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn two_codecs() -> ObjectPlan {
    let codec = |module: &str| ObjectCodec {
        id: CodecId::Custom,
        version: 1,
        max_bytes: 64,
        module: Some(module.into()),
    };
    ObjectPlan {
        outputs: BTreeMap::from([
            ("failing".into(), codec("worker.failing")),
            ("producer".into(), codec("worker.codec")),
        ]),
    }
}

fn control_only(name: &str, plan: &ObjectPlan) -> Invocation {
    let mut join = task(name, plan);
    join.inputs = local_preview::input_bindings_digest(&BTreeMap::new()).unwrap();
    join
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

fn accept_object(
    store: &mut SqliteTaskStore,
    cas: &LocalArtifacts,
    fence: &Fence,
    bytes: &[u8],
) -> Result<Receipt> {
    let deadline = Instant::now() + Duration::from_secs(5);
    let reference = cas.install(bytes, 64, deadline).unwrap();
    let (completion, bundle) = success(fence, ReturnValue::Artifact(reference));
    store.complete_local_bundle(&completion, &bundle, cas, 64, deadline)
}

#[test]
fn object_join_settles_on_object_success_and_object_stage_failure() {
    let scratch = Scratch::new("object-all-done");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, local_preview::NAMESPACE).unwrap();
    let cas = LocalArtifacts::initialize(scratch.path(), local_preview::NAMESPACE).unwrap();
    let objects = two_codecs();
    let producer = task("producer", &objects);
    let failing = task("failing", &objects);
    let join = control_only("join", &objects);
    let parents = [failing.id.task.clone(), producer.id.task.clone()];
    let graph = [
        submission(&failing, &[]),
        submission(&producer, &[]),
        submission(&join, &parents),
    ];
    let rules = TerminalRules::from([("join".into(), TerminalRule::AllDone)]);
    let none = BTreeMap::new();

    // Rules are validated before any state: a hook rule, a join with a
    // retry or bound inputs, and joins combined with cutoffs are refused.
    for (rules, deadlines) in [
        (
            TerminalRules::from([("join".into(), TerminalRule::OnFailure)]),
            BTreeMap::new(),
        ),
        (rules.clone(), BTreeMap::from([("producer".into(), 1)])),
        (
            TerminalRules::from([("producer".into(), TerminalRule::AllDone)]),
            BTreeMap::new(),
        ),
    ] {
        assert!(matches!(
            store.submit_local_object_schedule(&graph, &objects, None, None, &rules, &deadlines),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
    }
    let mut retried = graph;
    retried[2].retry = Some(RetryPolicy::fixed(10));
    let bound = task("join", &objects);
    let mut with_inputs = graph;
    with_inputs[2].invocation = &bound;
    for refused in [&retried, &with_inputs] {
        assert!(matches!(
            store.submit_local_object_schedule(refused, &objects, None, None, &rules, &none),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
    }
    assert!(!predecessors::object_graph(&store.conn).unwrap());

    store
        .submit_local_object_schedule(&graph, &objects, None, None, &rules, &none)
        .unwrap();
    let worker = store.register_worker("worker").unwrap();
    assert!(
        store
            .claim(&join.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    let root = store
        .claim(&producer.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    let produced = accept_object(&mut store, &cas, &root.fence, b"object").unwrap();
    // One accepted object success is not enough: every parent must settle.
    assert!(
        store
            .claim(&join.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    let stage = store
        .claim(&failing.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    let failure = Completion {
        fence: stage.fence,
        commit: "object-encode-failure".into(),
        status: OutcomeStatus::Failed,
        outcome: ObjectFailure::Encode.digest(),
    };
    store.complete(&failure).unwrap();
    let joined = store
        .claim(&join.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(
        joined
            .predecessors
            .iter()
            .map(|parent| (parent.task.as_str(), parent.commit.as_str()))
            .collect::<Vec<_>>(),
        [
            ("failing", failure.commit.as_str()),
            ("producer", produced.completion.commit.as_str()),
        ]
    );
    // The join itself returns an inline scalar; its codec map has no entry.
    let (done, bundle) = success(&joined.fence, ReturnValue::Null);
    store.complete_bundle(&done, &bundle).unwrap();

    let read = SqliteTaskStore::open_read_only(&path).unwrap();
    read.verify_local_object_schedule(&graph, &objects, None, &rules, &none)
        .unwrap();
    for (rules, deadlines) in [
        (TerminalRules::new(), BTreeMap::new()),
        (
            TerminalRules::from([("join".into(), TerminalRule::AllDone)]),
            BTreeMap::from([("join".into(), 1)]),
        ),
    ] {
        assert!(
            read.verify_local_object_schedule(&graph, &objects, None, &rules, &deadlines)
                .is_err()
        );
    }
    let snapshot = read.local_preview_snapshot().unwrap();
    let states: BTreeMap<_, _> = snapshot
        .iter()
        .map(|task| (task.name.as_str(), (&task.state, task.terminal_rule)))
        .collect();
    assert!(matches!(
        states["failing"],
        (
            local_preview::TaskState::ObjectFailed {
                stage: ObjectFailure::Encode,
                ..
            },
            None
        )
    ));
    assert!(matches!(
        states["producer"],
        (local_preview::TaskState::ObjectSucceeded { .. }, None)
    ));
    assert!(matches!(
        states["join"],
        (
            local_preview::TaskState::Succeeded { .. },
            Some(TerminalRule::AllDone)
        )
    ));
    // The graph stays closed and its rules immutable.
    assert!(
        store
            .conn
            .execute("DELETE FROM preview_all_done", [])
            .is_err()
    );
}

#[test]
fn object_cutoff_bounds_admission_lease_and_managed_acceptance() {
    let scratch = Scratch::new("object-cutoff");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, local_preview::NAMESPACE).unwrap();
    let cas = LocalArtifacts::initialize(scratch.path(), local_preview::NAMESPACE).unwrap();
    let objects = two_codecs();
    let producer = task("producer", &objects);
    let failing = task("failing", &objects);
    let expired = task("expired", &objects);
    let consumer = task("consumer", &objects);
    let parents = [producer.id.task.clone()];
    let graph = [
        submission(&expired, &[]),
        submission(&failing, &[]),
        submission(&producer, &[]),
        submission(&consumer, &parents),
    ];
    let start = now_ms();
    let cutoff = start + 1_500;
    let deadlines = BTreeMap::from([
        ("expired".into(), 1),
        ("failing".into(), cutoff),
        ("producer".into(), start + 600_000),
    ]);
    let rules = TerminalRules::new();
    for refused in [
        BTreeMap::from([("producer".into(), 0)]),
        BTreeMap::from([("absent".into(), cutoff)]),
    ] {
        assert!(matches!(
            store.submit_local_object_schedule(&graph, &objects, None, None, &rules, &refused),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
    }
    store
        .submit_local_object_schedule(&graph, &objects, None, None, &rules, &deadlines)
        .unwrap();
    let worker = store.register_worker("worker").unwrap();
    // A past cutoff is a valid pin but never admits the task.
    assert!(
        store
            .claim(&expired.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    // The lease is capped at the task cutoff, not extended past it.
    let short = store
        .claim(&failing.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert!(short.lease_until_ms <= cutoff);
    let root = store
        .claim(&producer.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    let produced = accept_object(&mut store, &cas, &root.fence, b"object").unwrap();
    let cutoff_at: Option<i64> = store
        .conn
        .query_row(
            "SELECT cutoff_accepted_at_ms FROM accepted WHERE task = 'producer'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(cutoff_at.is_some_and(|at| at >= start && at < start + 600_000));
    // A consumer without its own cutoff reads the accepted object normally.
    let dependent = store
        .claim(&consumer.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(dependent.predecessors[0].commit, produced.completion.commit);

    // Staged bytes reaching acceptance after the cutoff are refused as
    // stale: no receipt, no retry, and the dispatched attempt stays held.
    while now_ms() <= cutoff {
        thread::sleep(Duration::from_millis(50));
    }
    assert!(matches!(
        accept_object(&mut store, &cas, &short.fence, b"late"),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(!store.record_preview_retry(&short.fence).unwrap_or(false));
    let read = SqliteTaskStore::open_read_only(&path).unwrap();
    read.verify_local_object_schedule(&graph, &objects, None, &rules, &deadlines)
        .unwrap();
    let mut changed = deadlines.clone();
    changed.insert("producer".into(), start + 600_001);
    assert!(matches!(
        read.verify_local_object_schedule(&graph, &objects, None, &rules, &changed),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        read.verify_local_object_plan(&graph, &objects),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let states: BTreeMap<_, _> = read
        .local_preview_snapshot()
        .unwrap()
        .into_iter()
        .map(|task| (task.name, task.state))
        .collect();
    assert!(matches!(
        states["expired"],
        local_preview::TaskState::DeadlineExpired { deadline_at_ms: 1 }
    ));
    assert!(matches!(states["failing"], local_preview::TaskState::Held));
    assert!(matches!(
        states["producer"],
        local_preview::TaskState::ObjectSucceeded { .. }
    ));
    assert!(matches!(
        states["consumer"],
        local_preview::TaskState::InFlight
    ));
    let accepted: i64 = store
        .conn
        .query_row("SELECT count(*) FROM accepted", [], |row| row.get(0))
        .unwrap();
    assert_eq!(accepted, 1);
}
