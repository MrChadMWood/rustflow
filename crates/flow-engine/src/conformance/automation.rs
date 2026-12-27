//! Automation's rows (format 216) on every backend: raw rows round trip
//! through the row interface, keys are unique, due automations and pending
//! requests come in their order, the schema refuses every forbidden delete,
//! the run condition's anti-join, retention keeps the tables consistent and
//! restore checks their references. No engine command writes these rows
//! yet; the cases drive the store directly.

use super::retention::{apply_policy, finish, kept, retain_all, rule};
use super::*;
use crate::retention::Reason;
use serde_json::json;

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "automation_rows_and_run_context_round_trip_through_the_row_interface",
            round_trip,
        ),
        (
            "automation_keys_are_unique_and_the_schema_checks_its_rows",
            uniqueness,
        ),
        (
            "due_automations_pending_and_open_requests_come_in_their_order",
            ordering,
        ),
        (
            "the_schema_refuses_every_forbidden_delete_of_automation_records",
            forbidden_deletes,
        ),
        (
            "finished_runs_of_a_flow_exclude_requested_unfinished_and_removed_runs",
            anti_join,
        ),
        (
            "run_retention_keeps_an_evaluator_run_and_leaves_a_removed_runs_request",
            retention_consistency,
        ),
        (
            "restore_checks_the_runs_automation_records_name",
            restore_checks,
        ),
    ]
}

pub(super) fn automation(name: &str, kind: AutomationKind) -> AutomationRow {
    AutomationRow {
        name: name.into(),
        kind,
        flow: (kind != AutomationKind::Sensor).then(|| "etl.orders".into()),
        state: AutomationState::Active,
        digest: blob_digest(name.as_bytes()),
        document: "{}".into(),
        managed_by: "project:sales".into(),
        changed_generation: 1,
        pinned_revision: (kind == AutomationKind::Backfill).then(|| blob_digest(b"pinned")),
        cursor: None,
        revision: 0,
        evaluation: 0,
        evaluation_run: None,
        due_at_ms: None,
        paused_at_ms: None,
        last_evaluated_at_ms: None,
        last_result: None,
        changed_at_ms: 1,
    }
}

pub(super) fn pending(automation: &str, key: &str) -> AutomationRequestRow {
    let context = json!({"automation": automation, "key": key}).to_string();
    AutomationRequestRow {
        automation: automation.into(),
        key: key.into(),
        flow: "etl.orders".into(),
        payload_digest: blob_digest(context.as_bytes()),
        context,
        evaluation: 1,
        member: None,
        created_at_ms: 10,
        state: RequestState::Pending,
        reason: None,
        not_before_ms: 10,
        run: None,
        revision: None,
        dispatched_at_ms: None,
        outcome: None,
        finished_at_ms: None,
    }
}

pub(super) fn dispatched(automation: &str, key: &str, run: &str) -> AutomationRequestRow {
    AutomationRequestRow {
        state: RequestState::Dispatched,
        run: Some(run.into()),
        revision: Some(blob_digest(b"revision")),
        dispatched_at_ms: Some(20),
        ..pending(automation, key)
    }
}

pub(super) fn evaluation(automation: &str, number: i64) -> AutomationEvaluationRow {
    AutomationEvaluationRow {
        automation: automation.into(),
        evaluation: number,
        at_ms: 10 * number,
        result: EvaluationResult::Requested,
        revision_before: number - 1,
        revision_after: number,
        requests: 1,
        cut: Some(json!({"at_ms": 10 * number}).to_string()),
        explanation: "[]".into(),
        run: None,
    }
}

pub(super) fn member(automation: &str, ordinal: i64, key: &str) -> AutomationMemberRow {
    AutomationMemberRow {
        automation: automation.into(),
        ordinal,
        key: key.into(),
    }
}

/// Apply `mutations` in one write transaction, committed only when they
/// all apply.
pub(super) fn write<S: Store>(store: &mut S, mutations: Vec<Mutation>) -> StoreResult<()> {
    let mut tx = store.begin(Intent::Write).unwrap();
    tx.apply(mutations)?;
    assert_eq!(tx.commit().unwrap(), CommitOutcome::Committed);
    Ok(())
}

pub(super) fn refused<S: Store>(store: &mut S, mutation: Mutation, why: &str) {
    let result = write(store, vec![mutation]);
    assert!(
        matches!(result, Err(StoreError::Conflict(_))),
        "{why} must be refused, got {result:?}"
    );
}

pub(super) fn read<S: Store, T>(
    store: &mut S,
    body: impl FnOnce(&mut S::Tx<'_>) -> StoreResult<T>,
) -> T {
    let mut tx = store.begin(Intent::Read).unwrap();
    body(&mut tx).unwrap()
}

fn round_trip<B: Backend>(h: &mut Harness<B>) {
    let _ = h.engine();
    let mut store = h.connect();
    let mut sensor = automation("orders-sensor", AutomationKind::Sensor);
    sensor.cursor = Some("{\"after\":\"x\"}".into());
    sensor.revision = 3;
    sensor.evaluation = 2;
    sensor.evaluation_run = Some("orders-sensor:eval-2".into());
    sensor.due_at_ms = Some(5_000);
    sensor.last_evaluated_at_ms = Some(4_000);
    sensor.last_result = Some(EvaluationResult::Advanced);
    let backfill = automation("orders-backfill", AutomationKind::Backfill);
    // The recovery vocabulary (AU-11) round-trips before anything writes it.
    let mut recovery = automation("orders-recovery", AutomationKind::Recovery);
    recovery.evaluation = 3;
    recovery.last_result = Some(EvaluationResult::ResolutionRefused);
    let mut closed = pending("orders-recovery", "hold-1");
    closed.state = RequestState::Skipped;
    closed.reason = Some(RequestReason::HoldClosed);
    let recovered = [
        EvaluationResult::Resolved,
        EvaluationResult::NoAction,
        EvaluationResult::ResolutionRefused,
    ]
    .into_iter()
    .zip(1..)
    .map(|(result, number)| AutomationEvaluationRow {
        result,
        ..evaluation("orders-recovery", number)
    })
    .collect::<Vec<_>>();
    let mut request = dispatched("orders-sensor", "k1", "orders-sensor:k1");
    request.member = Some(0);
    request.outcome = Some(RunOutcome::Succeeded);
    request.finished_at_ms = Some(30);
    let mut skipped = pending("orders-sensor", "k2");
    skipped.state = RequestState::Skipped;
    skipped.reason = Some(RequestReason::RunLimit);
    let run = RunRow {
        run: "orders-sensor:k1".into(),
        revision: blob_digest(b"revision"),
        parameters: request.payload_digest.clone(),
        created_at_ms: 20,
        deadline_at_ms: None,
        max_running: None,
        tasks: 0,
        sealed: true,
        cancel_requested_at_ms: None,
        flow: Some("etl.orders".into()),
        context: Some(request.context.clone()),
    };
    write(
        &mut store,
        vec![
            Mutation::InsertAutomation(sensor.clone()),
            Mutation::InsertAutomation(backfill.clone()),
            Mutation::InsertAutomation(recovery.clone()),
            Mutation::InsertRequest(request.clone()),
            Mutation::InsertRequest(skipped.clone()),
            Mutation::InsertRequest(closed.clone()),
            Mutation::InsertEvaluation(evaluation("orders-sensor", 1)),
            Mutation::InsertEvaluation(evaluation("orders-sensor", 2)),
            Mutation::InsertMember(member("orders-backfill", 0, "20261201")),
            Mutation::InsertMember(member("orders-backfill", 1, "20261202")),
            Mutation::InsertRun(run.clone()),
        ]
        .into_iter()
        .chain(recovered.iter().cloned().map(Mutation::InsertEvaluation))
        .collect(),
    )
    .unwrap();
    read(&mut store, |tx| {
        assert_eq!(tx.load_automation("orders-sensor")?, Some(sensor.clone()));
        assert_eq!(tx.load_automation("absent")?, None);
        assert_eq!(
            tx.load_automations(None, 10)?,
            vec![backfill.clone(), recovery.clone(), sensor.clone()]
        );
        assert_eq!(
            tx.load_automations(Some("orders-backfill"), 10)?,
            vec![recovery.clone(), sensor.clone()]
        );
        assert_eq!(
            tx.load_requests("orders-recovery", None, 10)?,
            vec![closed.clone()]
        );
        assert_eq!(tx.load_evaluations("orders-recovery", None, 10)?, recovered);
        assert_eq!(
            tx.load_request("orders-sensor", "k1")?,
            Some(request.clone())
        );
        assert_eq!(
            tx.load_requests("orders-sensor", None, 10)?,
            vec![request.clone(), skipped.clone()]
        );
        assert_eq!(
            tx.load_requests("orders-sensor", Some("k1"), 10)?,
            vec![skipped.clone()]
        );
        assert_eq!(
            tx.load_evaluations("orders-sensor", None, 10)?,
            vec![
                evaluation("orders-sensor", 1),
                evaluation("orders-sensor", 2)
            ]
        );
        assert_eq!(
            tx.load_evaluations("orders-sensor", Some(1), 10)?,
            vec![evaluation("orders-sensor", 2)]
        );
        assert_eq!(
            tx.load_members("orders-backfill", Some(0), 10)?,
            vec![member("orders-backfill", 1, "20261202")]
        );
        assert_eq!(tx.load_members("orders-backfill", None, 1)?.len(), 1);
        assert_eq!(tx.load_runs(None, 10)?, vec![run.clone()]);
        Ok(())
    });
    // Updates expect what they replace.
    let mut next = sensor.clone();
    next.revision = 4;
    next.evaluation = 3;
    next.cursor = Some("{\"after\":\"y\"}".into());
    next.state = AutomationState::Paused;
    next.paused_at_ms = Some(6_000);
    next.due_at_ms = None;
    next.last_result = Some(EvaluationResult::CursorSuperseded);
    refused(
        &mut store,
        Mutation::UpdateAutomation {
            expect_revision: 2,
            expect_evaluation: 2,
            row: next.clone(),
        },
        "an update at a stale revision",
    );
    write(
        &mut store,
        vec![Mutation::UpdateAutomation {
            expect_revision: 3,
            expect_evaluation: 2,
            row: next.clone(),
        }],
    )
    .unwrap();
    let mut marked = pending("orders-sensor", "k3");
    write(&mut store, vec![Mutation::InsertRequest(marked.clone())]).unwrap();
    let set = dispatched("orders-sensor", "k3", "orders-sensor:k3").update();
    refused(
        &mut store,
        Mutation::UpdateRequest {
            automation: "orders-sensor".into(),
            key: "k3".into(),
            expect_state: RequestState::Dispatched,
            set: set.clone(),
        },
        "a request update expecting another state",
    );
    write(
        &mut store,
        vec![Mutation::UpdateRequest {
            automation: "orders-sensor".into(),
            key: "k3".into(),
            expect_state: RequestState::Pending,
            set: set.clone(),
        }],
    )
    .unwrap();
    marked.apply(set);
    read(&mut store, |tx| {
        assert_eq!(tx.load_automation("orders-sensor")?, Some(next.clone()));
        assert_eq!(
            tx.load_request("orders-sensor", "k3")?,
            Some(marked.clone())
        );
        Ok(())
    });
}

fn uniqueness<B: Backend>(h: &mut Harness<B>) {
    let _ = h.engine();
    let mut store = h.connect();
    let schedule = automation("nightly", AutomationKind::Schedule);
    write(
        &mut store,
        vec![
            Mutation::InsertAutomation(schedule.clone()),
            Mutation::InsertAutomation(automation("hourly", AutomationKind::Schedule)),
            Mutation::InsertAutomation(automation("campaign", AutomationKind::Backfill)),
            Mutation::InsertRequest(dispatched("nightly", "20261225T020000Z", "nightly:a")),
            Mutation::InsertEvaluation(evaluation("nightly", 1)),
            Mutation::InsertMember(member("campaign", 0, "a")),
        ],
    )
    .unwrap();
    refused(
        &mut store,
        Mutation::InsertAutomation(schedule.clone()),
        "a second automation of one name",
    );
    refused(
        &mut store,
        Mutation::InsertRequest(pending("nightly", "20261225T020000Z")),
        "a second request of one (automation, key)",
    );
    refused(
        &mut store,
        Mutation::InsertRequest(dispatched("hourly", "20261225T020000Z", "nightly:a")),
        "a second request of one run",
    );
    refused(
        &mut store,
        Mutation::InsertEvaluation(evaluation("nightly", 1)),
        "a second evaluation of one number",
    );
    refused(
        &mut store,
        Mutation::InsertMember(member("campaign", 0, "b")),
        "a second member of one ordinal",
    );
    refused(
        &mut store,
        Mutation::InsertMember(member("campaign", 1, "a")),
        "a second member of one key",
    );
    // The same key of another automation is another request.
    write(
        &mut store,
        vec![
            Mutation::InsertRequest(pending("hourly", "20261225T020000Z")),
            Mutation::InsertMember(member("other", 0, "a")),
        ],
    )
    .unwrap();
    // The schema's checks.
    let mut unpinned = automation("unpinned", AutomationKind::Backfill);
    unpinned.pinned_revision = None;
    let mut pinned = automation("pinned", AutomationKind::Schedule);
    pinned.pinned_revision = Some(blob_digest(b"pinned"));
    let mut aimless = automation("aimless", AutomationKind::Condition);
    aimless.flow = None;
    let long = automation(&"n".repeat(64), AutomationKind::Schedule);
    for (row, why) in [
        (unpinned, "a backfill without a pinned revision"),
        (pinned, "a schedule with a pinned revision"),
        (aimless, "a condition without a flow"),
        (long, "a name longer than 63 bytes"),
    ] {
        refused(&mut store, Mutation::InsertAutomation(row), why);
    }
    let mut runless = pending("nightly", "runless");
    runless.state = RequestState::Dispatched;
    let mut reasonless = pending("nightly", "reasonless");
    reasonless.state = RequestState::Skipped;
    let mut early = pending("nightly", "early");
    early.outcome = Some(RunOutcome::Succeeded);
    early.finished_at_ms = Some(1);
    for (row, why) in [
        (runless, "a dispatched request without a run"),
        (reasonless, "a skipped request without a reason"),
        (early, "an outcome without a run"),
        (
            pending("nightly", &"k".repeat(65)),
            "a key longer than 64 bytes",
        ),
    ] {
        refused(&mut store, Mutation::InsertRequest(row), why);
    }
    read(&mut store, |tx| {
        assert_eq!(tx.load_automations(None, 10)?.len(), 3);
        assert_eq!(tx.load_requests("nightly", None, 10)?.len(), 1);
        assert_eq!(tx.load_requests("hourly", None, 10)?.len(), 1);
        assert_eq!(tx.load_members("campaign", None, 10)?.len(), 1);
        Ok(())
    });
}

fn ordering<B: Backend>(h: &mut Harness<B>) {
    let _ = h.engine();
    let mut store = h.connect();
    let due = |name: &str, at: Option<i64>| {
        let mut row = automation(name, AutomationKind::Schedule);
        row.due_at_ms = at;
        row
    };
    // Due times far in the future still come back: the engine, not the
    // query, compares them with the clock.
    write(
        &mut store,
        vec![
            Mutation::InsertAutomation(due("b", Some(i64::MAX / 2))),
            Mutation::InsertAutomation(due("c", Some(100))),
            Mutation::InsertAutomation(due("a", Some(100))),
            Mutation::InsertAutomation(due("never", None)),
            Mutation::InsertAutomation(due("d", Some(-5))),
        ],
    )
    .unwrap();
    let names = |rows: Vec<AutomationRow>| rows.into_iter().map(|r| r.name).collect::<Vec<_>>();
    let mut tx = store.begin(Intent::Write).unwrap();
    assert_eq!(
        names(tx.load_due_automations(AutomationKind::ALL, 10).unwrap()),
        ["d", "a", "c", "b"]
    );
    drop(tx);
    let mut tx = store.begin(Intent::Write).unwrap();
    assert_eq!(
        names(tx.load_due_automations(AutomationKind::ALL, 2).unwrap()),
        ["d", "a"]
    );
    drop(tx);
    let at = |key: &str, not_before: i64, created: i64| {
        let mut row = pending("a", key);
        row.not_before_ms = not_before;
        row.created_at_ms = created;
        row
    };
    let mut other = at("k0", 5, 1);
    other.automation = "b".into();
    let mut skipped = at("k9", 0, 0);
    skipped.state = RequestState::Skipped;
    skipped.reason = Some(RequestReason::MissedDeadline);
    let mut finished = dispatched("a", "k8", "a:k8");
    finished.not_before_ms = 0;
    finished.outcome = Some(RunOutcome::Failed);
    finished.finished_at_ms = Some(40);
    write(
        &mut store,
        vec![
            Mutation::InsertRequest(at("k3", 5, 2)),
            Mutation::InsertRequest(at("k2", 5, 1)),
            Mutation::InsertRequest(at("k1", 9, 0)),
            Mutation::InsertRequest(other),
            Mutation::InsertRequest(skipped),
            Mutation::InsertRequest(finished),
            Mutation::InsertRequest(dispatched("a", "k7", "a:k7")),
        ],
    )
    .unwrap();
    let keys = |rows: Vec<AutomationRequestRow>| {
        rows.into_iter()
            .map(|r| format!("{}/{}", r.automation, r.key))
            .collect::<Vec<_>>()
    };
    read(&mut store, |tx| {
        assert_eq!(
            keys(tx.load_pending_requests(10)?),
            ["a/k2", "b/k0", "a/k3", "a/k1"]
        );
        assert_eq!(keys(tx.load_pending_requests(1)?), ["a/k2"]);
        Ok(())
    });
    let mut tx = store.begin(Intent::Write).unwrap();
    assert_eq!(
        keys(tx.load_open_requests("a", 10).unwrap()),
        ["a/k1", "a/k2", "a/k3", "a/k7"]
    );
    assert_eq!(
        keys(tx.load_open_requests("a", 2).unwrap()),
        ["a/k1", "a/k2"]
    );
    assert_eq!(
        tx.load_request("a", "k7").unwrap().unwrap().run.as_deref(),
        Some("a:k7")
    );
}

fn forbidden_deletes<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let run = e
        .submit(&plan_of(vec![task("a")]), &request("live"))
        .unwrap();
    let mut store = h.connect();
    let pinned = blob_digest(b"pinned");
    let mut campaign = automation("campaign", AutomationKind::Backfill);
    campaign.evaluation = 2;
    write(
        &mut store,
        vec![
            Mutation::InsertPlan {
                revision: pinned.clone(),
                document: b"{}".to_vec(),
            },
            // What a removed run of that revision left.
            Mutation::InsertTombstone(RunTombstoneRow {
                run: "removed".into(),
                flow: None,
                revision: pinned.clone(),
                outcome: RunOutcome::Succeeded,
                tasks: 0,
                created_at_ms: 0,
                finished_at_ms: 0,
                rule: "test".into(),
                policy_generation: 0,
                decided_at_ms: 0,
                state: TombstoneState::Removed,
                removed_at_ms: Some(0),
                archive_batch: None,
            }),
            Mutation::InsertAutomation(campaign.clone()),
            Mutation::InsertRequest(pending("campaign", "waiting")),
            Mutation::InsertRequest(dispatched("campaign", "running", &run.run)),
            Mutation::InsertRequest(dispatched("campaign", "gone", "removed")),
            Mutation::InsertEvaluation(evaluation("campaign", 1)),
            Mutation::InsertEvaluation(evaluation("campaign", 2)),
            Mutation::InsertMember(member("campaign", 0, "waiting")),
        ],
    )
    .unwrap();
    let delete_automation = || Mutation::DeleteAutomation {
        name: "campaign".into(),
    };
    let delete_request = |key: &str| Mutation::DeleteRequest {
        automation: "campaign".into(),
        key: key.into(),
    };
    let delete_evaluation = |number: i64| Mutation::DeleteEvaluation {
        automation: "campaign".into(),
        evaluation: number,
    };
    let delete_members = || Mutation::DeleteMembers {
        automation: "campaign".into(),
        limit: 10,
    };
    // A backfill's pinned revision keeps its plan.
    refused(
        &mut store,
        Mutation::DeletePlan {
            revision: pinned.clone(),
        },
        "a plan a backfill pins",
    );
    read(&mut store, |tx| {
        assert!(
            tx.load_plan_candidates(None, 100)?
                .iter()
                .all(|c| c.revision != pinned)
        );
        Ok(())
    });
    // A live automation keeps itself, its latest evaluation and members.
    for state in [AutomationState::Active, AutomationState::Paused] {
        let mut row = campaign.clone();
        row.state = state;
        write(
            &mut store,
            vec![Mutation::UpdateAutomation {
                expect_revision: 0,
                expect_evaluation: 2,
                row,
            }],
        )
        .unwrap();
        refused(&mut store, delete_automation(), "a live automation");
        refused(&mut store, delete_evaluation(2), "a live latest evaluation");
        refused(&mut store, delete_members(), "a live backfill's members");
    }
    // A pending request and one whose run exists are kept.
    refused(&mut store, delete_request("waiting"), "a pending request");
    refused(
        &mut store,
        delete_request("running"),
        "a request whose run exists",
    );
    // An older evaluation and a request whose run is gone may go.
    write(
        &mut store,
        vec![delete_evaluation(1), delete_request("gone")],
    )
    .unwrap();
    // An ended automation still keeps itself while any record is left.
    let mut ended = campaign.clone();
    ended.state = AutomationState::Cancelled;
    let mut skipped = pending("campaign", "waiting").update();
    skipped.state = RequestState::Skipped;
    skipped.reason = Some(RequestReason::Cancelled);
    write(
        &mut store,
        vec![
            Mutation::UpdateAutomation {
                expect_revision: 0,
                expect_evaluation: 2,
                row: ended,
            },
            Mutation::UpdateRequest {
                automation: "campaign".into(),
                key: "waiting".into(),
                expect_state: RequestState::Pending,
                set: skipped,
            },
        ],
    )
    .unwrap();
    refused(
        &mut store,
        delete_automation(),
        "an automation with requests",
    );
    write(&mut store, vec![delete_request("waiting")]).unwrap();
    refused(
        &mut store,
        delete_request("running"),
        "a request whose run exists",
    );
    // Records go first, one kind at a time, then the automation.
    let mut tx = store.begin(Intent::Write).unwrap();
    tx.apply(vec![Mutation::UpdateRequest {
        automation: "campaign".into(),
        key: "running".into(),
        expect_state: RequestState::Dispatched,
        // As if its run were gone.
        set: dispatched("campaign", "running", "not-a-run").update(),
    }])
    .unwrap();
    tx.apply(vec![delete_request("running")]).unwrap();
    assert_eq!(tx.commit().unwrap(), CommitOutcome::Committed);
    refused(
        &mut store,
        delete_automation(),
        "an automation with evaluations",
    );
    write(&mut store, vec![delete_evaluation(2)]).unwrap();
    refused(
        &mut store,
        delete_automation(),
        "an automation with members",
    );
    write(&mut store, vec![delete_members(), delete_automation()]).unwrap();
    read(&mut store, |tx| {
        assert_eq!(tx.load_automation("campaign")?, None);
        assert!(
            tx.load_plan_candidates(None, 100)?
                .iter()
                .any(|c| c.revision == pinned)
        );
        Ok(())
    });
    write(&mut store, vec![Mutation::DeletePlan { revision: pinned }]).unwrap();
    // Absent records are no effect.
    write(
        &mut store,
        vec![
            delete_automation(),
            delete_request("waiting"),
            delete_evaluation(9),
            delete_members(),
        ],
    )
    .unwrap();
}

fn anti_join<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let plan = plan_of(vec![task("a")]);
    super::runs::apply(&mut e, &plan, None);
    let worker = e.register_worker("worker", "host").unwrap();
    let flow = super::runs::FLOW;
    for name in ["r1", "r2", "r3", "r4"] {
        let run = e.submit_flow(flow, &request(name)).unwrap();
        let fails: &[&str] = if name == "r2" { &["a"] } else { &[] };
        finish(&mut e, &worker, &run, fails);
        h.controls.advance(SLACK);
    }
    // Unfinished, and a plain run of the same plan: neither counts.
    e.submit_flow(flow, &request("r5")).unwrap();
    e.submit(&plan, &request("plain")).unwrap();
    let r4_created = e.run_summary("r4").unwrap().unwrap().run.created_at_ms;
    let mut store = h.connect();
    write(
        &mut store,
        vec![
            Mutation::InsertAutomation(automation("after-orders", AutomationKind::Condition)),
            // The run condition already requested work for r3.
            Mutation::InsertRequest(pending("after-orders", "r3")),
            // A request of another automation does not hide a run.
            Mutation::InsertRequest(pending("other", "r1")),
            Mutation::InsertTombstone(RunTombstoneRow {
                run: "r4".into(),
                flow: Some(flow.into()),
                revision: blob_digest(b"unused"),
                outcome: RunOutcome::Succeeded,
                tasks: 1,
                created_at_ms: 0,
                finished_at_ms: 0,
                rule: "test".into(),
                policy_generation: 0,
                decided_at_ms: 0,
                state: TombstoneState::Expiring,
                removed_at_ms: None,
                archive_batch: None,
            }),
        ],
    )
    .unwrap();
    read(&mut store, |tx| {
        assert_eq!(
            found(tx, i64::MIN, None, 10)?,
            [
                ("r1".to_owned(), RunOutcome::Succeeded),
                ("r2".to_owned(), RunOutcome::Failed)
            ]
        );
        assert_eq!(
            found(tx, i64::MIN, Some("r1"), 10)?,
            [("r2".to_owned(), RunOutcome::Failed)]
        );
        assert_eq!(found(tx, i64::MIN, None, 1)?.len(), 1);
        // Only runs created from the given time.
        assert_eq!(found(tx, r4_created, None, 10)?, []);
        let one = tx.load_finished_runs(flow, "after-orders", i64::MIN, ALL, None, 1)?;
        assert!(one[0].finished_at_ms >= one[0].run.created_at_ms);
        assert_eq!(one[0].run.flow.as_deref(), Some(flow));
        // Another automation has requested nothing.
        assert_eq!(
            tx.load_finished_runs(flow, "nobody", i64::MIN, ALL, None, 10)?
                .len(),
            3
        );
        // Only runs of the given outcomes; none asks for nothing.
        let failed = tx.load_finished_runs(
            flow,
            "after-orders",
            i64::MIN,
            &[RunOutcome::Failed],
            None,
            10,
        )?;
        assert_eq!(failed.len(), 1);
        assert_eq!(failed[0].run.run, "r2");
        assert!(
            tx.load_finished_runs(flow, "after-orders", i64::MIN, &[], None, 10)?
                .is_empty()
        );
        Ok(())
    });
    // The longest run id (128 bytes) is keyed by its digest, which fits a
    // request key; a request under that digest hides the run.
    let long = "z".repeat(128);
    e.submit_flow(flow, &request(&long)).unwrap();
    // Finish it (and r5). A commit id is a key too: name the commits
    // shorter than the run.
    let mut n = 0;
    while let Some(next) = e.claim(&worker, &Selector::default(), LEASE).unwrap() {
        n += 1;
        e.complete(&succeed(&next, &format!("long-{n}"))).unwrap();
        drain(&mut e);
    }
    let key = flow_store_api::automation::run_key(&long);
    assert_eq!(key.len(), 64);
    assert_ne!(key, long[..64]);
    let short = "s".repeat(64);
    assert_eq!(flow_store_api::automation::run_key(&short), short);
    let mut store = h.connect();
    let long_found = |store: &mut B::Store| {
        let mut tx = store.begin(Intent::Read).unwrap();
        tx.load_finished_runs(flow, "after-orders", i64::MIN, ALL, Some("y"), 10)
            .unwrap()
            .into_iter()
            .map(|f| f.run.run)
            .collect::<Vec<_>>()
    };
    assert_eq!(long_found(&mut store), std::slice::from_ref(&long));
    write(
        &mut store,
        vec![Mutation::InsertRequest(pending("after-orders", &key))],
    )
    .unwrap();
    assert!(long_found(&mut store).is_empty());
}

const ALL: &[RunOutcome] = &[
    RunOutcome::Succeeded,
    RunOutcome::Failed,
    RunOutcome::Cancelled,
];

fn found<T: Tx + ?Sized>(
    tx: &mut T,
    from: i64,
    after: Option<&str>,
    limit: u32,
) -> StoreResult<Vec<(String, RunOutcome)>> {
    Ok(tx
        .load_finished_runs(super::runs::FLOW, "after-orders", from, ALL, after, limit)?
        .into_iter()
        .map(|f| (f.run.run, f.outcome))
        .collect())
}

fn retention_consistency<B: Backend>(h: &mut Harness<B>) {
    let mut e = super::retention::engine(h, 256);
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = plan_of(vec![task("a")]);
    for name in ["old", "eval", "new"] {
        let run = e.submit(&plan, &request(name)).unwrap();
        finish(&mut e, &worker, &run, &[]);
        h.controls.advance(SLACK);
    }
    let mut store = h.connect();
    let mut sensor = automation("watch", AutomationKind::Sensor);
    sensor.evaluation = 1;
    sensor.evaluation_run = Some("eval".into());
    let mut done = dispatched("watch", "old", "old");
    done.outcome = Some(RunOutcome::Succeeded);
    done.finished_at_ms = Some(1);
    write(
        &mut store,
        vec![
            Mutation::InsertAutomation(sensor),
            Mutation::InsertRequest(done.clone()),
        ],
    )
    .unwrap();
    apply_policy(&mut e, vec![rule("keep-last", json!(1))]);
    assert_eq!(kept(&mut e, "eval"), vec![Reason::AutomationEvaluator]);
    let removed = retain_all(&mut e, &h.controls, &worker);
    assert_eq!(removed, ["old"]);
    // The request outlives its run; its tombstone answers for it.
    read(&mut store, |tx| {
        assert_eq!(tx.load_request("watch", "old")?, Some(done.clone()));
        assert!(tx.load_tombstone("old")?.is_some());
        Ok(())
    });
    e.deactivate().unwrap();
    let report = e.validate_restore().unwrap();
    assert!(report.problems.is_empty(), "{:?}", report.problems);
}

fn restore_checks<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let run = e
        .submit(&plan_of(vec![task("a")]), &request("real"))
        .unwrap();
    finish(&mut e, &worker, &run, &[]);
    let mut store = h.connect();
    let mut sensor = automation("watch", AutomationKind::Sensor);
    sensor.evaluation = 1;
    sensor.evaluation_run = Some("real".into());
    write(
        &mut store,
        vec![
            Mutation::InsertAutomation(sensor.clone()),
            Mutation::InsertRequest(dispatched("watch", "real", "real")),
            Mutation::InsertRequest(pending("watch", "later")),
        ],
    )
    .unwrap();
    e.deactivate().unwrap();
    let report = e.validate_restore().unwrap();
    assert!(report.problems.is_empty(), "{:?}", report.problems);
    // A dispatched request whose run is gone without a tombstone, and an
    // evaluator run that does not exist.
    let mut broken = sensor.clone();
    broken.evaluation_run = Some("watch:eval-1".into());
    write(
        &mut store,
        vec![
            Mutation::InsertRequest(dispatched("watch", "lost", "lost-run")),
            Mutation::UpdateAutomation {
                expect_revision: 0,
                expect_evaluation: 1,
                row: broken,
            },
        ],
    )
    .unwrap();
    let report = e.validate_restore().unwrap();
    assert_eq!(
        report.problems,
        [
            "automation watch: evaluator run watch:eval-1 missing",
            "automation watch request lost: run lost-run missing",
        ]
    );
    assert!(matches!(e.activate_restored(), Err(Error::Invalid(_))));
}
