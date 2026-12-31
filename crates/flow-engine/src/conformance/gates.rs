//! Guard 9 on every backend (R32-M4-04): a task's gate over its
//! predecessors' facts and assets' current evidence, decided in the claim
//! transaction.
//!
//! - W02 and W22 in-run: one empty success satisfies `succeeded` and not
//!   `materialized`, and each response (`wait`, `skip`, `fail`) gives its
//!   own retained decision without running user code.
//! - S08: a check of v1 never answers for v2, whether v2's check is absent
//!   or failed.
//! - Placement: a gate that waits or settles reserves no write scope and
//!   consumes no once admission; a pending asset waits while a writer
//!   holds its scope.
//! - Park: gate waits do not fill the claim scan, and the recheck admits a
//!   waiter whose evidence arrived without any wake.
//!
//! Replaces, for the in-run clauses: the old `flow-store` daily condition
//! and capture-order predicate tests, and the old `flow-store` and
//! `flow-store-postgres` exact-version pass tests.

use super::protected::{asset, scoped};
use super::*;
use crate::assets::{CheckSpec, ReportedCheck, TaskAssets};
use crate::evidence::GATE_INVALID;
use crate::order::{FAILURE_GATE_FAILED, FAILURE_GATE_UNSATISFIED, GATE_UNKNOWN_TASK};
use flow_store_api::orders::{OrderDecisionKind, OrderDecisionRow};
use flow_store_api::{CheckSeverity, CheckVerdict};
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "an_empty_success_satisfies_succeeded_but_not_materialized_under_each_response",
            empty_success,
        ),
        (
            "a_check_of_v1_never_answers_for_a_v2_whose_check_is_absent_or_failed",
            versioned_checks,
        ),
        (
            "a_gate_that_waits_or_settles_reserves_no_scope_and_consumes_no_once_admission",
            placement,
        ),
        (
            "parked_gate_waits_leave_the_claim_scan_to_other_work_and_are_rechecked",
            parked,
        ),
        ("plans_refuse_malformed_and_unknown_gates", refused_gates),
    ]
}

const INBOX: &str = "sales:inbox";
const ORDERS: &str = "sales:orders";
/// Far beyond any real elapsed time of a case (see `SLACK`).
const RECHECK: u32 = 600_000;

fn limits() -> Limits {
    Limits {
        gate_recheck_ms: RECHECK,
        ..Limits::default()
    }
}

fn gated(name: &str, predecessors: &[&str], gate: Json) -> (TaskSpec, Option<Json>) {
    (
        after(name, TriggerRule::AllSuccess, predecessors),
        Some(gate),
    )
}

fn plan_with(tasks: Vec<(TaskSpec, Option<Json>)>) -> PlanSpec {
    let mut requires = BTreeMap::new();
    let mut specs = Vec::new();
    for (spec, gate) in tasks {
        if let Some(gate) = gate {
            requires.insert(spec.task.clone(), gate);
        }
        specs.push(spec);
    }
    let mut plan = plan_of(specs);
    plan.requires = requires;
    plan
}

fn decisions<B: Backend>(h: &mut Harness<B>, run: &str, task: &str) -> Vec<OrderDecisionRow> {
    let mut store = h.connect();
    let mut tx = store.begin(Intent::Read).unwrap();
    tx.load_order_decisions(run, Some(task)).unwrap()
}

fn tree(row: &OrderDecisionRow) -> Json {
    serde_json::from_str(&row.gates).unwrap()
}

/// `poll` may record `sales:inbox` (an optional slot): an empty poll
/// succeeds without a materialization.
fn poll() -> TaskSpec {
    let mut poll = task("poll");
    poll.outputs = vec![SlotContract {
        slot: "asset.0".into(),
        codec_contract: codec(),
        required: false,
        keyed: false,
    }];
    poll
}

fn inbox_plan() -> PlanSpec {
    let on = |is: &str, otherwise: &str| json!({"task": "poll", "is": is, "otherwise": otherwise});
    let tasks = vec![
        (poll(), None),
        gated(
            "counts",
            &["poll"],
            json!({"task": "poll", "is": "succeeded"}),
        ),
        gated("loads", &["poll"], on("materialized", "skip")),
        gated("strict", &["poll"], on("materialized", "fail")),
        gated(
            "waits",
            &["poll"],
            json!({"task": "poll", "is": "materialized"}),
        ),
    ];
    let mut plan = plan_with(tasks);
    plan.assets.insert(
        "poll".into(),
        TaskAssets {
            outputs: BTreeMap::from([(INBOX.into(), "asset.0".into())]),
            checks: BTreeMap::new(),
            partitions: None,
            expands: None,
        },
    );
    plan
}

fn empty_success<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = inbox_plan();
    let run = e.submit(&plan, &request("empty-poll")).unwrap();
    let stored = row(&mut e, &id(&run, "loads")).gate;
    assert_eq!(
        stored,
        r#"{"requires":{"is":"materialized","otherwise":"skip","task":"poll"}}"#
    );
    assert_eq!(row(&mut e, &id(&run, "poll")).gate, "{}");
    // An empty poll: a success that recorded no materialization.
    let polled = admit(&mut e, &worker, &id(&run, "poll"));
    let mut empty = succeed(&polled, "empty-poll");
    empty.outputs.clear();
    e.complete(&empty).unwrap();
    drain(&mut e);

    // `succeeded` admits, and the decision cites the poll's commit.
    let counts = admit(&mut e, &worker, &id(&run, "counts"));
    let kept = decisions(h, &run.run, "counts");
    assert_eq!(kept.len(), 1);
    assert_eq!(
        (kept[0].kind, kept[0].epoch),
        (OrderDecisionKind::Admitted, counts.fence.epoch)
    );
    let admitted = tree(&kept[0]);
    assert_eq!(admitted["value"], "true");
    assert_eq!(admitted["reason"], "satisfied");
    assert_eq!(admitted["commit"], "empty-poll");
    assert_eq!(admitted["facts"], json!(["succeeded"]));

    // `materialized` under skip and fail settles without running anything.
    for (task, state, failure, kind) in [
        (
            "loads",
            InvocationState::Skipped,
            FAILURE_GATE_UNSATISFIED,
            OrderDecisionKind::Skipped,
        ),
        (
            "strict",
            InvocationState::UpstreamFailed,
            FAILURE_GATE_FAILED,
            OrderDecisionKind::Failed,
        ),
    ] {
        let at = id(&run, task);
        assert_eq!(
            verdict(&mut e, &at, &worker),
            Verdict::Settle(if kind == OrderDecisionKind::Skipped {
                Settlement::GateSkipped
            } else {
                Settlement::GateFailed
            })
        );
        assert!(claim(&mut e, &worker, &at).is_none());
        let settled = row(&mut e, &at);
        assert_eq!(
            (settled.state, settled.failure.as_deref(), settled.epoch),
            (state, Some(failure), 0),
            "{task}: settled before any dispatch"
        );
        let kept = decisions(h, &run.run, task);
        assert_eq!(kept.len(), 1, "{task}");
        assert_eq!((kept[0].kind, kept[0].epoch), (kind, 0));
        let settled = tree(&kept[0]);
        assert_eq!(settled["value"], "false");
        assert_eq!(settled["reason"], "unsatisfied");
        assert_eq!(settled["lacking"], "materialized");
        assert_eq!(settled["commit"], "empty-poll");
    }

    // `materialized` under the default `wait` waits for a repair: it is
    // parked, writes no decision, and explain shows the tree.
    let waits = id(&run, "waits");
    let unsatisfied = Verdict::Wait(Wait::Gate {
        subject: "task:poll".into(),
        reason: "unsatisfied",
        held: false,
    });
    assert_eq!(verdict(&mut e, &waits, &worker), unsatisfied);
    let before = row(&mut e, &waits).not_before_ms;
    assert!(claim(&mut e, &worker, &waits).is_none());
    let parked = row(&mut e, &waits);
    assert_eq!(parked.state, InvocationState::Ready);
    assert!(parked.not_before_ms >= before + i64::from(RECHECK));
    assert!(decisions(h, &run.run, "waits").is_empty());
    let explained = e.explain(&waits, &worker).unwrap().unwrap();
    let gate = explained.gate.unwrap();
    assert_eq!(gate.json["reason"], "unsatisfied");
    assert_eq!(gate.json["otherwise"], "wait");
    assert!(
        explained
            .guards
            .iter()
            .any(|(name, verdict)| name.starts_with("9 ") && *verdict == unsatisfied)
    );
    // A task without a gate has no tree.
    assert!(
        e.explain(&id(&run, "poll"), &worker)
            .unwrap()
            .unwrap()
            .gate
            .is_none()
    );
    e.complete(&succeed(&counts, "counts")).unwrap();

    // The same plan over a poll that materialized: every gate admits.
    let full = e.submit(&plan, &request("full-poll")).unwrap();
    let polled = admit(&mut e, &worker, &id(&full, "poll"));
    let mut rows = succeed(&polled, "full-poll");
    rows.outputs = vec![Output::inline("asset.0", &codec(), *b"[1]")];
    e.complete(&rows).unwrap();
    drain(&mut e);
    for task in ["counts", "loads", "strict", "waits"] {
        admit(&mut e, &worker, &id(&full, task));
        let kept = decisions(h, &full.run, task);
        assert_eq!(kept.len(), 1, "{task}");
        assert_eq!(kept[0].kind, OrderDecisionKind::Admitted);
        let facts = tree(&kept[0])["facts"].clone();
        assert_eq!(facts, json!(["checked", "materialized", "succeeded"]));
    }
}

/// `loads` materializes `sales:orders` with one `error` check, `positive`,
/// and holds its write scope while it runs.
fn loads_plan() -> PlanSpec {
    let mut loads = scoped("loads", vec![asset(ORDERS, None)], false);
    loads.outputs = vec![SlotContract {
        slot: "asset.0".into(),
        codec_contract: codec(),
        required: true,
        keyed: false,
    }];
    let mut plan = plan_of(vec![loads]);
    plan.assets.insert(
        "loads".into(),
        TaskAssets {
            outputs: BTreeMap::from([(ORDERS.into(), "asset.0".into())]),
            partitions: None,
            checks: BTreeMap::from([(
                "positive".into(),
                CheckSpec {
                    asset: ORDERS.into(),
                    severity: CheckSeverity::Error,
                },
            )]),
            expands: None,
        },
    );
    plan
}

fn produce<S: Store>(
    e: &mut Engine<S>,
    worker: &str,
    version: &str,
    check: Option<CheckVerdict>,
) -> Submitted {
    let run = e.submit(&loads_plan(), &request(version)).unwrap();
    let admission = admit(e, worker, &id(&run, "loads"));
    let mut envelope = succeed(&admission, version);
    envelope.outputs = vec![Output::inline("asset.0", &codec(), *b"[1,2]")];
    envelope.checks = check
        .map(|verdict| ReportedCheck {
            name: "positive".into(),
            verdict,
            partition: None,
        })
        .into_iter()
        .collect();
    e.complete(&envelope).unwrap();
    run
}

/// `report` reads `sales:orders` across runs: checked under `otherwise`,
/// and `rows` only materialized.
fn report_plan(otherwise: &str) -> PlanSpec {
    plan_with(vec![
        (
            task("report"),
            Some(json!({"asset": ORDERS, "is": "checked", "otherwise": otherwise})),
        ),
        (
            task("rows"),
            Some(json!({"asset": ORDERS, "is": "materialized", "otherwise": "fail"})),
        ),
    ])
}

fn versioned_checks<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("worker", "host").unwrap();
    // Nothing materialized yet: definitively unsatisfied.
    let none = e.submit(&report_plan("skip"), &request("none")).unwrap();
    assert!(claim(&mut e, &worker, &id(&none, "report")).is_none());
    assert_eq!(
        state(&mut e, &id(&none, "report")),
        InvocationState::Skipped
    );
    let unsatisfied = tree(&decisions(h, &none.run, "report")[0]);
    assert_eq!(
        (&unsatisfied["lacking"], &unsatisfied["facts"]),
        (&json!("checked"), &json!([]))
    );

    // v1 passes its check: a checked gate admits, citing v1.
    produce(&mut e, &worker, "v1", Some(CheckVerdict::Pass));
    let first = e.submit(&report_plan("skip"), &request("first")).unwrap();
    admit(&mut e, &worker, &id(&first, "report"));
    let cited = tree(&decisions(h, &first.run, "report")[0]);
    assert_eq!(cited["version"][1], "v1");
    assert_eq!(cited["facts"], json!(["checked", "materialized"]));

    // v2 records the same bytes with its check absent (not run): v1's
    // pass does not answer for it.
    produce(&mut e, &worker, "v2", None);
    let second = e.submit(&report_plan("skip"), &request("second")).unwrap();
    assert!(claim(&mut e, &worker, &id(&second, "report")).is_none());
    let report = row(&mut e, &id(&second, "report"));
    assert_eq!(
        (report.state, report.failure.as_deref()),
        (InvocationState::Skipped, Some(FAILURE_GATE_UNSATISFIED))
    );
    let skipped = tree(&decisions(h, &second.run, "report")[0]);
    assert_eq!(skipped["version"][1], "v2");
    assert_eq!(
        (&skipped["check"], &skipped["verdict"], &skipped["lacking"]),
        (&json!("positive"), &json!("not_run"), &json!("checked"))
    );
    // `materialized` is a separate fact: v2 satisfies it.
    admit(&mut e, &worker, &id(&second, "rows"));

    // v3's check failed: `otherwise: fail` settles upstream_failed.
    produce(&mut e, &worker, "v3", Some(CheckVerdict::Fail));
    let third = e.submit(&report_plan("fail"), &request("third")).unwrap();
    assert!(claim(&mut e, &worker, &id(&third, "report")).is_none());
    assert_eq!(
        state(&mut e, &id(&third, "report")),
        InvocationState::UpstreamFailed
    );
    let failed = tree(&decisions(h, &third.run, "report")[0]);
    assert_eq!(
        (&failed["version"][1], &failed["verdict"]),
        (&json!("v3"), &json!("fail"))
    );

    // While a writer holds the asset's scope its evidence is pending: the
    // gate waits, whatever the newest record says.
    let writing = e.submit(&loads_plan(), &request("v4")).unwrap();
    let writer = admit(&mut e, &worker, &id(&writing, "loads"));
    let fourth = e.submit(&report_plan("skip"), &request("fourth")).unwrap();
    let pending = Verdict::Wait(Wait::Gate {
        subject: format!("asset:{ORDERS}"),
        reason: "pending",
        held: false,
    });
    assert_eq!(verdict(&mut e, &id(&fourth, "report"), &worker), pending);
    assert!(claim(&mut e, &worker, &id(&fourth, "report")).is_none());
    assert_eq!(
        state(&mut e, &id(&fourth, "report")),
        InvocationState::Ready
    );
    // v4 passes; after the recheck the waiter is admitted on v4's own pass.
    let mut envelope = succeed(&writer, "v4");
    envelope.outputs = vec![Output::inline("asset.0", &codec(), *b"[1,2]")];
    envelope.checks = vec![ReportedCheck {
        name: "positive".into(),
        verdict: CheckVerdict::Pass,
        partition: None,
    }];
    e.complete(&envelope).unwrap();
    h.controls.advance(i64::from(RECHECK) + SLACK);
    admit(&mut e, &worker, &id(&fourth, "report"));
    assert_eq!(
        tree(&decisions(h, &fourth.run, "report")[0])["version"][1],
        "v4"
    );
}

fn placement<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("worker", "host").unwrap();
    // A once-only writer of `sales:orders` whose gate reads an asset no
    // one has materialized: it skips, then it waits.
    let guarded = |otherwise: &str| {
        plan_with(vec![(
            scoped("publish", vec![asset(ORDERS, None)], true),
            Some(json!({"asset": INBOX, "is": "materialized", "otherwise": otherwise})),
        )])
    };
    let skipped = e.submit(&guarded("skip"), &request("skips")).unwrap();
    assert!(claim(&mut e, &worker, &id(&skipped, "publish")).is_none());
    assert_eq!(
        state(&mut e, &id(&skipped, "publish")),
        InvocationState::Skipped
    );
    let waiting = e.submit(&guarded("wait"), &request("waits")).unwrap();
    assert!(claim(&mut e, &worker, &id(&waiting, "publish")).is_none());
    assert_eq!(
        state(&mut e, &id(&waiting, "publish")),
        InvocationState::Ready
    );
    // Neither reserved the scope nor consumed the once admission: another
    // once-only writer of the same target is admitted and runs.
    let other = plan_of(vec![scoped("publish", vec![asset(ORDERS, None)], true)]);
    let free = e.submit(&other, &request("free")).unwrap();
    let admitted = admit(&mut e, &worker, &id(&free, "publish"));
    e.complete(&succeed(&admitted, "free")).unwrap();
}

fn parked<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("worker", "host").unwrap();
    // 100 ready waiters come first in claim order, then one plain task.
    let mut tasks: Vec<(TaskSpec, Option<Json>)> = (0..100)
        .map(|at| {
            (
                task(&format!("g{at:03}")),
                Some(json!({"asset": INBOX, "is": "materialized"})),
            )
        })
        .collect();
    tasks.push((task("plain"), None));
    let run = e.submit(&plan_with(tasks), &request("crowd")).unwrap();
    let first = e
        .claim(&worker, &Selector::default(), LEASE)
        .unwrap()
        .expect("the plain task is admitted past the parked waiters");
    assert_eq!(first.invocation.id.task, "plain");
    assert!(
        e.claim(&worker, &Selector::default(), LEASE)
            .unwrap()
            .is_none()
    );
    assert_eq!(state(&mut e, &id(&run, "g000")), InvocationState::Ready);
    // The inbox materializes; nothing wakes the waiters. The recheck does.
    let mut source = plan_of(vec![poll()]);
    source.assets.insert(
        "poll".into(),
        TaskAssets {
            outputs: BTreeMap::from([(INBOX.into(), "asset.0".into())]),
            checks: BTreeMap::new(),
            partitions: None,
            expands: None,
        },
    );
    let polls = e.submit(&source, &request("inbox")).unwrap();
    let polled = admit(&mut e, &worker, &id(&polls, "poll"));
    let mut rows = succeed(&polled, "inbox");
    rows.outputs = vec![Output::inline("asset.0", &codec(), *b"[1]")];
    e.complete(&rows).unwrap();
    assert!(
        e.claim(&worker, &Selector::default(), LEASE)
            .unwrap()
            .is_none()
    );
    h.controls.advance(i64::from(RECHECK) + SLACK);
    let woken = e
        .claim(&worker, &Selector::default(), LEASE)
        .unwrap()
        .expect("a rechecked waiter is admitted");
    assert_eq!(woken.invocation.id.task, "g000");
}

fn refused_gates<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let cases = [
        (
            json!({"task": "poll", "is": "landed"}),
            &["poll"][..],
            GATE_INVALID,
        ),
        (
            json!({"asset": INBOX, "is": "succeeded"}),
            &[][..],
            GATE_INVALID,
        ),
        (
            json!({"task": "poll", "is": "succeeded", "otherwise": "retry"}),
            &["poll"][..],
            GATE_INVALID,
        ),
        (
            json!({"run": "flow", "is": "succeeded"}),
            &[][..],
            GATE_INVALID,
        ),
        (
            json!({"task": "elsewhere", "is": "succeeded"}),
            &[][..],
            GATE_UNKNOWN_TASK,
        ),
        // A subject that is a task of the plan but not a predecessor.
        (
            json!({"task": "poll", "is": "succeeded"}),
            &[][..],
            GATE_UNKNOWN_TASK,
        ),
    ];
    for (gate, predecessors, code) in cases {
        let plan = plan_with(vec![
            (task("poll"), None),
            (
                after("loads", TriggerRule::AllSuccess, predecessors),
                Some(gate.clone()),
            ),
        ]);
        match e.submit(&plan, &request("refused")) {
            Err(Error::Invalid(found)) => {
                assert_eq!(
                    (found[0].code, found[0].task.as_deref()),
                    (code, Some("loads")),
                    "{gate}"
                );
            }
            other => panic!("{gate}: expected {code}, got {other:?}"),
        }
    }
    let mut stray = plan_of(vec![task("poll")]);
    stray
        .requires
        .insert("absent".into(), json!({"asset": INBOX, "is": "checked"}));
    match e.submit(&stray, &request("refused")) {
        Err(Error::Invalid(found)) => assert_eq!(found[0].code, GATE_UNKNOWN_TASK),
        other => panic!("expected {GATE_UNKNOWN_TASK}, got {other:?}"),
    }
    // A plan without gates keeps its revision.
    let plain = plan_of(vec![task("poll")]);
    assert!(
        !String::from_utf8(plain.document())
            .unwrap()
            .contains("requires")
    );
}
