//! Concurrent runs of one flow and the opt-in active-run limit
//! (`max-active-runs`, `on-limit`), on every backend.

use super::*;
use crate::eligibility::PolicySpec;
use crate::project::{Desired, DesiredFlow, Value};
use serde_json::{Value as Json, json};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "a_flow_without_a_limit_admits_concurrent_runs_with_distinct_keys",
            unlimited,
        ),
        (
            "a_skip_limit_refuses_a_new_run_and_writes_nothing",
            skip_limit,
        ),
        (
            "a_wait_limit_admits_runs_first_come_by_creation",
            wait_limit,
        ),
        (
            "a_wide_waiting_run_never_hides_an_admitted_runs_work",
            wide_waiting_run,
        ),
        (
            "more_waiting_runs_than_the_claim_scan_leave_the_started_run_claimable",
            many_waiting_runs,
        ),
        (
            "a_claim_scan_that_runs_out_of_budget_continues_and_never_reads_as_idle",
            paged_claim_scan,
        ),
        (
            "a_claim_that_passes_a_contended_run_admission_says_so",
            contended_admission,
        ),
        (
            "a_started_run_keeps_running_and_a_held_run_counts_as_active",
            started_and_held,
        ),
        (
            "runs_list_newest_first_by_creation_pages_stably_and_filters_by_flow_and_state",
            listing,
        ),
    ]
}

/// The run keys of one [`Engine::list_runs`] page.
fn keys_of<S: Store>(e: &mut Engine<S>, listing: RunListing<'_>) -> Vec<String> {
    e.list_runs(&listing)
        .unwrap()
        .into_iter()
        .map(|listed| listed.run.run)
        .collect()
}

/// `rflow runs list`: key order by default, `--newest` by creation time
/// then key, `--flow` and `--state` on the same query, and paging that
/// neither repeats nor skips a run while others are created.
fn listing<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let plan = plan_of(vec![task("a")]);
    apply(&mut e, &plan, None);
    // Creation order differs from key order. r-e and r-f are created with
    // no clock advance between them: on a controlled clock they share an
    // instant and order by key, on a real one r-f is later. Either way r-f
    // lists first.
    let mut runs = BTreeMap::new();
    for key in ["r-c", "r-a", "r-b"] {
        runs.insert(key, e.submit_as(&plan, &request(key), FLOW).unwrap());
        h.controls.advance(1);
    }
    runs.insert("r-d", e.submit(&plan, &request("r-d")).unwrap());
    h.controls.advance(1);
    for key in ["r-e", "r-f"] {
        runs.insert(key, e.submit_as(&plan, &request(key), FLOW).unwrap());
    }
    let worker = e.register_worker("worker", "host").unwrap();
    let task_of = |key: &str| id(&runs[key], "a");
    // r-c succeeds, r-a fails, r-b is cancelled, r-e is held; r-d and r-f
    // stay ready.
    let c = admit(&mut e, &worker, &task_of("r-c"));
    e.complete(&succeed(&c, "c")).unwrap();
    let a = admit(&mut e, &worker, &task_of("r-a"));
    e.complete(&fail(&a, "a", "Boom")).unwrap();
    drain(&mut e);
    e.cancel_run("r-b").unwrap();
    admit(&mut e, &worker, &task_of("r-e"));
    h.controls.advance(i64::from(LEASE) + 1);
    assert_eq!(e.recover_expired(&task_of("r-e")).unwrap(), Recovery::Held);

    fn all(newest: bool, after: Option<&str>, limit: u32) -> RunListing<'_> {
        RunListing {
            newest,
            after,
            limit,
            ..RunListing::default()
        }
    }
    let states: Vec<(String, RunState)> = e
        .list_runs(&all(false, None, 256))
        .unwrap()
        .into_iter()
        .map(|listed| (listed.run.run, listed.state))
        .collect();
    assert_eq!(
        states,
        [
            ("r-a".to_owned(), RunState::Failed),
            ("r-b".to_owned(), RunState::Cancelled),
            ("r-c".to_owned(), RunState::Succeeded),
            ("r-d".to_owned(), RunState::Active),
            ("r-e".to_owned(), RunState::Blocked),
            ("r-f".to_owned(), RunState::Active),
        ],
        "key order by default, each run with its state"
    );
    assert_eq!(
        keys_of(&mut e, all(true, None, 256)),
        ["r-f", "r-e", "r-d", "r-b", "r-a", "r-c"],
        "newest first, then by key, descending"
    );
    // Page by page, newest first, while a newer run is created between
    // pages: it is on no later page, and no run repeats or is skipped.
    let mut pages = vec![keys_of(&mut e, all(true, None, 2))];
    e.submit_as(&plan, &request("r-0"), FLOW).unwrap();
    loop {
        let last = pages.last().unwrap().last().cloned();
        let page = keys_of(&mut e, all(true, last.as_deref(), 2));
        if page.is_empty() {
            break;
        }
        pages.push(page);
    }
    assert_eq!(
        pages,
        [["r-f", "r-e"], ["r-d", "r-b"], ["r-a", "r-c"]],
        "stable pages"
    );
    assert_eq!(keys_of(&mut e, all(true, None, 1)), ["r-0"]);
    // A newest-first page continues only after a run of the deployment.
    rejected(
        e.list_runs(&all(true, Some("r-unknown"), 2)),
        Rejection::Invalid,
    );
    // In key order an unknown key is a position like any other.
    assert_eq!(keys_of(&mut e, all(false, Some("r-cc"), 1)), ["r-d"]);

    fn filtered<'a>(
        flow: Option<&'a str>,
        state: RunState,
        newest: bool,
        after: Option<&'a str>,
        limit: u32,
    ) -> RunListing<'a> {
        RunListing {
            flow,
            state: Some(state),
            newest,
            after,
            limit,
        }
    }
    assert_eq!(
        keys_of(&mut e, filtered(None, RunState::Active, false, None, 256)),
        ["r-0", "r-d", "r-f"]
    );
    assert_eq!(
        keys_of(&mut e, filtered(None, RunState::Active, true, None, 256)),
        ["r-0", "r-f", "r-d"]
    );
    // Composed with the flow, newest first, one page at a time: the plain
    // run r-d is not the flow's.
    assert_eq!(
        keys_of(
            &mut e,
            filtered(Some(FLOW), RunState::Active, true, None, 1)
        ),
        ["r-0"]
    );
    assert_eq!(
        keys_of(
            &mut e,
            filtered(Some(FLOW), RunState::Active, true, Some("r-0"), 1)
        ),
        ["r-f"]
    );
    assert!(
        keys_of(
            &mut e,
            filtered(Some(FLOW), RunState::Active, true, Some("r-f"), 1)
        )
        .is_empty()
    );
    for (state, key) in [
        (RunState::Failed, "r-a"),
        (RunState::Cancelled, "r-b"),
        (RunState::Succeeded, "r-c"),
        (RunState::Blocked, "r-e"),
    ] {
        assert_eq!(
            keys_of(&mut e, filtered(Some(FLOW), state, false, None, 256)),
            [key],
            "{state:?}"
        );
    }
    assert!(
        keys_of(
            &mut e,
            filtered(None, RunState::Cancelling, false, None, 256)
        )
        .is_empty()
    );
    // A cancelled ready run is listed as cancelled, newest first.
    e.cancel_run("r-f").unwrap();
    assert_eq!(
        keys_of(&mut e, filtered(None, RunState::Cancelled, true, None, 256)),
        ["r-f", "r-b"]
    );
}

pub(super) const FLOW: &str = "etl.orders";

fn value(path: &str, value: Json) -> Value {
    Value {
        path: path.into(),
        value,
        origin: "explicit".into(),
        source: "rflow_project.yml:9".into(),
    }
}

/// Apply a project whose one flow has these limit values.
pub(super) fn apply<S: Store>(e: &mut Engine<S>, plan: &PlanSpec, limit: Option<(i64, &str)>) {
    let mut values = vec![value("file", json!("flows/etl/orders.py"))];
    if let Some((max, on_limit)) = limit {
        values.push(value("max-active-runs", json!(max)));
        values.push(value("on-limit", json!(on_limit)));
    }
    let desired = Desired {
        project: "sales".into(),
        target: "prod".into(),
        namespace: "deployment".into(),
        flows: vec![DesiredFlow {
            name: FLOW.into(),
            plan: plan.clone(),
            values,
        }],
        policy: PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: Vec::new(),
        warnings: Vec::new(),
        on_missing: Default::default(),
        take_ownership: false,
        automations: Vec::new(),
        automation_on_missing: crate::project::OnMissing::Retire,
        partitions: Default::default(),
    };
    let planned = e.plan_project(&desired).unwrap();
    e.apply_project(&planned.document, None, None).unwrap();
}

fn generated() -> RunRequest {
    RunRequest {
        run: None,
        ..request("unused")
    }
}

fn code<T: std::fmt::Debug>(result: Result<T>) -> &'static str {
    match result {
        Err(Error::Invalid(found)) => found[0].code,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

fn run_count<S: Store>(e: &mut Engine<S>) -> usize {
    e.runs(None, 256).unwrap().len()
}

fn any<S: Store>(e: &mut Engine<S>, worker: &str) -> Option<Admission> {
    e.claim(worker, &Selector::default(), LEASE).unwrap()
}

fn finish<S: Store>(e: &mut Engine<S>, admission: &Admission) {
    let commit = format!(
        "{}-{}",
        admission.invocation.id.run, admission.invocation.id.task
    );
    e.complete(&succeed(admission, &commit)).unwrap();
    drain(e);
}

fn unlimited<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let plan = plan_of(vec![task("a")]);
    apply(&mut e, &plan, None);
    assert_eq!(e.run_limit(FLOW).unwrap(), None);
    let one = e.submit_as(&plan, &generated(), FLOW).unwrap();
    let mut other = h.engine();
    let two = other.submit_as(&plan, &generated(), FLOW).unwrap();
    assert_ne!(one.run, two.run, "each submission is a new run");
    assert!(!one.replayed && !two.replayed);
    // An explicit run key stays idempotent.
    let named = e.submit_as(&plan, &request("named"), FLOW).unwrap();
    let again = other.submit_as(&plan, &request("named"), FLOW).unwrap();
    assert_eq!((again.run.as_str(), again.replayed), ("named", true));
    assert!(!named.replayed);
    // A run of the flow is recorded as one; a plain run of the same key is not.
    rejected(e.submit(&plan, &request("named")), Rejection::Conflict);
    // The flow's runs list in key order, page by page, without a plain run.
    let plain = e.submit(&plan, &request("plain")).unwrap();
    let mut keys = vec![one.run.clone(), two.run.clone(), "named".to_owned()];
    keys.sort();
    let of_flow = |flow, after, limit| RunListing {
        flow: Some(flow),
        after,
        limit,
        ..RunListing::default()
    };
    assert_eq!(keys_of(&mut e, of_flow(FLOW, None, 256)), keys);
    assert_eq!(
        keys_of(&mut e, of_flow(FLOW, Some(&keys[0]), 1)),
        [keys[1].clone()]
    );
    assert!(keys_of(&mut e, of_flow("etl.other", None, 256)).is_empty());
    assert!(
        e.runs(None, 256)
            .unwrap()
            .iter()
            .any(|row| row.run == plain.run)
    );
    assert_eq!(e.run_limit_view(&one.run).unwrap(), None);
    // Both runs' tasks are admitted at once, to two workers.
    let first = e.register_worker("first", "host").unwrap();
    let second = other.register_worker("second", "host").unwrap();
    let a = admit(&mut e, &first, &id(&one, "a"));
    let b = admit(&mut other, &second, &id(&two, "a"));
    finish(&mut e, &a);
    finish(&mut other, &b);
    assert_eq!(state(&mut e, &id(&one, "a")), InvocationState::Succeeded);
    assert_eq!(state(&mut e, &id(&two, "a")), InvocationState::Succeeded);
}

fn skip_limit<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let plan = plan_of(vec![task("a")]);
    apply(&mut e, &plan, Some((1, "skip")));
    assert_eq!(
        e.run_limit(FLOW).unwrap(),
        Some(RunLimit {
            max_active: 1,
            on_limit: OnLimit::Skip
        })
    );
    let first = e.submit_as(&plan, &request("first"), FLOW).unwrap();
    let before = run_count(&mut e);
    let mut other = h.engine();
    assert_eq!(
        code(other.submit_as(&plan, &generated(), FLOW)),
        RUN_LIMIT_REACHED
    );
    assert_eq!(
        code(other.submit_flow(FLOW, &request("registered"))),
        RUN_LIMIT_REACHED
    );
    assert_eq!(run_count(&mut e), before, "a refused run writes nothing");
    // The admitted run replays at the limit.
    assert!(
        other
            .submit_as(&plan, &request("first"), FLOW)
            .unwrap()
            .replayed
    );
    // A plain submission is not a run of the flow and is not limited.
    e.submit(&plan, &request("plain")).unwrap();
    let worker = e.register_worker("worker", "host").unwrap();
    let a = admit(&mut e, &worker, &id(&first, "a"));
    assert_eq!(
        code(other.submit_as(&plan, &generated(), FLOW)),
        RUN_LIMIT_REACHED
    );
    finish(&mut e, &a);
    let next = other.submit_as(&plan, &generated(), FLOW).unwrap();
    assert!(!next.replayed);
    assert_eq!(
        code(e.submit_as(&plan, &generated(), FLOW)),
        RUN_LIMIT_REACHED
    );
    // A cancelled run no longer counts.
    e.cancel_run(&next.run).unwrap();
    e.submit_as(&plan, &request("after-cancel"), FLOW).unwrap();
}

fn wait_limit<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let plan = plan_of(vec![task("a"), after("b", TriggerRule::AllSuccess, &["a"])]);
    apply(&mut e, &plan, Some((1, "wait")));
    let first = e.submit_as(&plan, &request("first"), FLOW).unwrap();
    h.controls.advance(1);
    let second = e.submit_as(&plan, &request("second"), FLOW).unwrap();
    h.controls.advance(1);
    let third = e.submit_as(&plan, &request("third"), FLOW).unwrap();
    let view = e.run_limit_view(&second.run).unwrap().unwrap();
    assert!(view.waiting());
    assert_eq!(
        (view.ahead, view.limit.on_limit),
        (1, OnLimit::Wait),
        "the earlier run is ahead"
    );
    assert!(!e.run_limit_view(&first.run).unwrap().unwrap().waiting());
    let worker = e.register_worker("worker", "host").unwrap();
    let mut other = h.engine();
    let helper = other.register_worker("helper", "host").unwrap();
    assert_eq!(
        verdict(&mut e, &id(&second, "a"), &worker),
        Verdict::Wait(Wait::RunLimit {
            flow: FLOW.into(),
            active: 1,
            limit: 1
        })
    );
    assert!(claim(&mut e, &worker, &id(&second, "a")).is_none());
    // Discovery takes the first run's work and nothing of the others.
    let a = any(&mut e, &worker).unwrap();
    assert_eq!(a.invocation.id, id(&first, "a"));
    assert!(any(&mut other, &helper).is_none());
    finish(&mut e, &a);
    let b = any(&mut other, &helper).unwrap();
    assert_eq!(b.invocation.id, id(&first, "b"));
    assert!(any(&mut e, &worker).is_none());
    finish(&mut other, &b);
    // The first run finished: the second, never the third, is next.
    assert_eq!(e.run_limit_view(&third.run).unwrap().unwrap().ahead, 1);
    let next = any(&mut e, &worker).unwrap();
    assert_eq!(next.invocation.id, id(&second, "a"));
    assert!(any(&mut other, &helper).is_none());
    finish(&mut e, &next);
    let next = any(&mut e, &worker).unwrap();
    assert_eq!(next.invocation.id, id(&second, "b"));
    finish(&mut e, &next);
    let next = any(&mut other, &helper).unwrap();
    assert_eq!(next.invocation.id, id(&third, "a"));
}

fn wide_waiting_run<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let roots: Vec<String> = (0..40).map(|n| format!("r{n:02}")).collect();
    let mut tasks: Vec<TaskSpec> = roots.iter().map(|name| task(name)).collect();
    let names: Vec<&str> = roots.iter().map(String::as_str).collect();
    tasks.push(after("z", TriggerRule::AllSuccess, &names[..1]));
    let plan = plan_of(tasks);
    apply(&mut e, &plan, Some((1, "wait")));
    let first = e.submit_as(&plan, &request("first"), FLOW).unwrap();
    let worker = e.register_worker("worker", "host").unwrap();
    let mut held = Vec::new();
    for name in &roots {
        held.push(admit(&mut e, &worker, &id(&first, name)));
    }
    // The second run's forty roots are ready before the first run's `z`.
    let second = e.submit_as(&plan, &request("second"), FLOW).unwrap();
    h.controls.advance(1);
    for admission in &held {
        finish(&mut e, admission);
    }
    let z = any(&mut e, &worker).expect("the admitted run's work is found");
    assert_eq!(z.invocation.id, id(&first, "z"));
    assert!(any(&mut e, &worker).is_none());
    finish(&mut e, &z);
    let next = any(&mut e, &worker).unwrap();
    assert_eq!(next.invocation.id.run, second.run);
}

/// The shape that stalled a deployment: a four-task flow with
/// `max-active-runs: 1` and `on-limit: wait`, and 100 runs waiting behind
/// the one that started. Every waiting run's root is ready before the
/// started run's next task, and none of them fills the claim scan: each
/// claim admits the started run's work, then the next run by creation.
fn many_waiting_runs<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let plan = plan_of(vec![
        task("a"),
        after("b", TriggerRule::AllSuccess, &["a"]),
        after("c", TriggerRule::AllSuccess, &["b"]),
        after("d", TriggerRule::AllSuccess, &["c"]),
    ]);
    apply(&mut e, &plan, Some((1, "wait")));
    let worker = e.register_worker("worker", "host").unwrap();
    let mut runs = Vec::new();
    for n in 0..101 {
        runs.push(
            e.submit_as(&plan, &request(&format!("q{n:03}")), FLOW)
                .unwrap(),
        );
        h.controls.advance(1);
    }
    for run in &runs[..3] {
        for name in ["a", "b", "c", "d"] {
            let admitted = any(&mut e, &worker).expect("the admitted run's work is claimable");
            assert_eq!(admitted.invocation.id, id(run, name));
            h.controls.advance(1);
            finish(&mut e, &admitted);
        }
    }
    let next = any(&mut e, &worker).expect("the next run by creation is admitted");
    assert_eq!(next.invocation.id, id(&runs[3], "a"));
    assert!(
        any(&mut e, &worker).is_none(),
        "the other 97 runs wait for the limit"
    );
}

/// With a scan budget smaller than the waits ahead, one page ends with a
/// cursor ([`ClaimPage::More`]) and [`Engine::claim`] goes on from it: the
/// eligible task behind more waiting runs and refused tasks than one page
/// passes is claimed, and `None` only follows a scan that reached the end.
fn paged_claim_scan<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(Limits {
        claim_scan: 2,
        eligibility_scan: 3,
        ..Limits::default()
    });
    let plan = plan_of(vec![task("a"), after("b", TriggerRule::AllSuccess, &["a"])]);
    apply(&mut e, &plan, Some((1, "wait")));
    let worker = e.register_worker("worker", "host").unwrap();
    let first = e.submit_as(&plan, &request("first"), FLOW).unwrap();
    for n in 0..10 {
        e.submit_as(&plan, &request(&format!("w{n}")), FLOW)
            .unwrap();
    }
    h.controls.advance(1);
    let a = any(&mut e, &worker).unwrap();
    assert_eq!(a.invocation.id, id(&first, "a"));
    h.controls.advance(1);
    finish(&mut e, &a);
    let page = e
        .claim_page(&worker, &Selector::default(), LEASE, None)
        .unwrap();
    let ClaimPage::More(cursor) = page else {
        panic!("ten waiting runs exceed one page: {page:?}");
    };
    let mut from = Some(cursor);
    let b = loop {
        match e
            .claim_page(&worker, &Selector::default(), LEASE, from.take())
            .unwrap()
        {
            ClaimPage::Claimed(admission) => break admission,
            ClaimPage::More(cursor) => from = Some(cursor),
            ClaimPage::Empty => panic!("the started run's `b` is claimable"),
        }
    };
    assert_eq!(b.invocation.id, id(&first, "b"));
    // Nothing else is claimable: the whole scan ends, page by page, in
    // `Empty`, and `claim` reads that as `None`.
    let mut from = None;
    let mut pages = 0;
    loop {
        pages += 1;
        match e
            .claim_page(&worker, &Selector::default(), LEASE, from.take())
            .unwrap()
        {
            ClaimPage::Empty => break,
            ClaimPage::More(cursor) => from = Some(cursor),
            ClaimPage::Claimed(admission) => panic!("claimed {:?}", admission.invocation.id),
        }
    }
    assert!(pages > 1);
    assert!(any(&mut e, &worker).is_none());
}

fn started_and_held<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let plan = plan_of(vec![task("a"), after("b", TriggerRule::AllSuccess, &["a"])]);
    apply(&mut e, &plan, Some((2, "wait")));
    let first = e.submit_as(&plan, &request("first"), FLOW).unwrap();
    let second = e.submit_as(&plan, &request("second"), FLOW).unwrap();
    let worker = e.register_worker("worker", "host").unwrap();
    let one = admit(&mut e, &worker, &id(&first, "a"));
    let two = admit(&mut e, &worker, &id(&second, "a"));
    // Lowering the limit stops no run that has started.
    apply(&mut e, &plan, Some((1, "wait")));
    let third = e.submit_as(&plan, &request("third"), FLOW).unwrap();
    finish(&mut e, &one);
    finish(&mut e, &two);
    let b = admit(&mut e, &worker, &id(&second, "b"));
    assert!(claim(&mut e, &worker, &id(&third, "a")).is_none());
    finish(&mut e, &b);
    // The first run's `b` is lost by its worker and held: still active.
    e.claim(&worker, &Selector::only(&id(&first, "b")), 30_000)
        .unwrap()
        .unwrap();
    h.controls.advance(i64::from(LEASE) + 1);
    assert_eq!(e.recover_expired(&id(&first, "b")).unwrap(), Recovery::Held);
    assert_eq!(state(&mut e, &id(&first, "b")), InvocationState::Held);
    let view = e.run_limit_view(&third.run).unwrap().unwrap();
    assert!(view.waiting(), "a held run counts as active");
    let replacement = e.register_worker("replacement", "host").unwrap();
    assert!(claim(&mut e, &replacement, &id(&third, "a")).is_none());
    // Without a limit the third run is admitted at once.
    apply(&mut e, &plan, None);
    assert!(claim(&mut e, &replacement, &id(&third, "a")).is_some());
}

/// A claim scan that passes a run because another transaction holds its
/// flow's admission anchor finds nothing, and says so: its "nothing" is
/// not a proof that nothing is claimable, so a worker looks again before
/// an idle exit.
fn contended_admission<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let plan = plan_of(vec![task("a")]);
    apply(&mut e, &plan, Some((1, "wait")));
    let run = e.submit_as(&plan, &request("first"), FLOW).unwrap();
    let worker = e.register_worker("worker", "host").unwrap();
    assert!(!e.take_contended());
    h.controls.admission_busy_once();
    assert!(any(&mut e, &worker).is_none());
    assert!(e.take_contended(), "the contended scan is reported");
    assert!(!e.take_contended(), "and read once");
    // Looked at again, the run is claimable, and nothing was contended.
    let a = any(&mut e, &worker).expect("the run's task is claimable");
    assert_eq!(a.invocation.id, id(&run, "a"));
    assert!(!e.take_contended());
}
