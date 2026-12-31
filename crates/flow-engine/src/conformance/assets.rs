//! Asset materializations and check verdicts on every backend (G-04): an
//! accepted success records one materialization per declared asset slot
//! and one verdict per declared check in its own transaction, a verdict
//! that contradicts the declaration is refused with nothing written, and
//! value retention keeps an asset's current value while a superseded one
//! follows the value rules.

use super::protected::asset;
use super::*;
use crate::assets::{CheckSpec, ReportedCheck, TaskAssets};
use crate::maintenance::MaintenanceSettings;
use crate::project::{Desired, DesiredResource, Value as Setting};
use flow_store_api::{CheckSeverity, CheckVerdict};
use serde_json::json;
use std::collections::BTreeMap;

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "an_accepted_success_records_its_materializations_and_verdicts",
            records,
        ),
        (
            "a_verdict_contradicting_the_declaration_is_refused_and_writes_nothing",
            contradictions,
        ),
        (
            "an_assets_current_value_is_kept_and_a_superseded_one_follows_value_rules",
            retention,
        ),
        (
            "a_retried_recording_commits_only_the_succeeding_attempts_records",
            retried,
        ),
        (
            "a_recording_lost_before_its_completion_commits_nothing",
            lost_before_completion,
        ),
        (
            "a_recording_lost_under_retry_safe_is_redispatched_and_records_once",
            lost_retry_safe,
        ),
    ]
}

const DAY: i64 = 86_400_000;
const ORDERS: &str = "sales:orders";
const TOTALS: &str = "sales:totals";

fn slot(name: &str) -> SlotContract {
    SlotContract {
        slot: name.into(),
        codec_contract: codec(),
        required: true,
        keyed: false,
    }
}

fn check(asset: &str, severity: CheckSeverity) -> CheckSpec {
    CheckSpec {
        asset: asset.into(),
        severity,
    }
}

/// A plan whose task `loads` materializes `sales:orders` (slot `asset.0`)
/// and `sales:totals` (slot `asset.1`), with three checks, and a plain
/// task `report` after it.
fn plan() -> PlanSpec {
    let mut loads = task("loads");
    loads.outputs = vec![slot("asset.0"), slot("asset.1")];
    loads.writes = vec![asset(ORDERS, None), asset(TOTALS, None)];
    let mut plan = plan_of(vec![
        loads,
        after("report", TriggerRule::AllSuccess, &["loads"]),
    ]);
    plan.assets.insert(
        "loads".into(),
        TaskAssets {
            outputs: BTreeMap::from([
                (ORDERS.into(), "asset.0".into()),
                (TOTALS.into(), "asset.1".into()),
            ]),
            checks: BTreeMap::from([
                ("positive".into(), check(ORDERS, CheckSeverity::Error)),
                ("labelled".into(), check(ORDERS, CheckSeverity::Warn)),
                ("balanced".into(), check(TOTALS, CheckSeverity::Error)),
            ]),
            partitions: None,
            expands: None,
        },
    );
    plan
}

fn reported(name: &str, verdict: CheckVerdict) -> ReportedCheck {
    ReportedCheck {
        name: name.into(),
        verdict,
        partition: None,
    }
}

fn loads_envelope(admission: &Admission, commit: &str, checks: Vec<ReportedCheck>) -> Envelope {
    let mut envelope = succeed(admission, commit);
    envelope.outputs = vec![
        Output::inline("asset.0", &codec(), *b"[1,2,3]"),
        Output::inline("asset.1", &codec(), *b"6"),
    ];
    envelope.checks = checks;
    envelope
}

fn claim_loads<S: Store>(e: &mut Engine<S>, worker: &str, run: &Submitted) -> Admission {
    admit(e, worker, &id(run, "loads"))
}

fn records<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let run = e.submit(&plan(), &request("assets")).unwrap();
    let admission = claim_loads(&mut e, &worker, &run);
    let envelope = loads_envelope(
        &admission,
        "assets-loads",
        vec![
            reported("positive", CheckVerdict::Pass),
            reported("labelled", CheckVerdict::Fail),
        ],
    );
    let receipt = e.complete(&envelope).unwrap();
    // A replay returns the same receipt and records nothing twice.
    assert_eq!(e.complete(&envelope).unwrap(), receipt);
    let (materializations, checks) = e.asset_records("assets-loads").unwrap();
    let found: Vec<_> = materializations
        .iter()
        .map(|m| {
            (
                m.asset.as_str(),
                m.partition.as_deref(),
                m.slot.as_str(),
                m.size,
                m.digest.clone(),
                m.task.as_str(),
                m.epoch,
                m.attempt == admission.fence.attempt,
            )
        })
        .collect();
    assert_eq!(
        found,
        [
            (
                ORDERS,
                None,
                "asset.0",
                7,
                blob_digest(b"[1,2,3]"),
                "loads",
                1,
                true
            ),
            (
                TOTALS,
                None,
                "asset.1",
                1,
                blob_digest(b"6"),
                "loads",
                1,
                true
            ),
        ]
    );
    let verdicts: Vec<_> = checks
        .iter()
        .map(|c| (c.check.as_str(), c.asset.as_str(), c.severity, c.verdict))
        .collect();
    // An unreported check over a materialized asset is `not_run`.
    assert_eq!(
        verdicts,
        [
            (
                "balanced",
                TOTALS,
                CheckSeverity::Error,
                CheckVerdict::NotRun
            ),
            ("labelled", ORDERS, CheckSeverity::Warn, CheckVerdict::Fail),
            ("positive", ORDERS, CheckSeverity::Error, CheckVerdict::Pass),
        ]
    );
    // A failed check never decides the outcome: dependants run.
    drain(&mut e);
    let report = admit(&mut e, &worker, &id(&run, "report"));
    e.complete(&succeed(&report, "assets-report")).unwrap();
    assert_eq!(
        e.asset_records("assets-report").unwrap(),
        (Vec::new(), Vec::new())
    );
}

fn contradictions<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    // A declaration naming an undeclared slot or check target is refused
    // at submission.
    let mut wrong = plan();
    wrong
        .assets
        .get_mut("loads")
        .unwrap()
        .outputs
        .insert("sales:x".into(), "nope".into());
    match e.submit(&wrong, &request("wrong")) {
        Err(Error::Invalid(found)) => assert_eq!(found[0].code, "INVALID_TASK_ASSETS"),
        other => panic!("expected INVALID_TASK_ASSETS, got {other:?}"),
    }
    let run = e.submit(&plan(), &request("assets")).unwrap();
    let admission = claim_loads(&mut e, &worker, &run);
    for checks in [
        vec![reported("undeclared", CheckVerdict::Pass)],
        vec![
            reported("positive", CheckVerdict::Pass),
            reported("positive", CheckVerdict::Fail),
        ],
        vec![reported("positive", CheckVerdict::NotRun)],
    ] {
        let envelope = loads_envelope(&admission, "assets-loads", checks);
        assert!(e.complete(&envelope).is_err());
    }
    // A failure reports no verdicts.
    let mut failure = fail(&admission, "assets-loads", "boom");
    failure.checks = vec![reported("positive", CheckVerdict::Fail)];
    rejected(e.complete(&failure), Rejection::Conflict);
    assert_eq!(
        e.asset_records("assets-loads").unwrap(),
        (Vec::new(), Vec::new())
    );
    // The attempt is still running: the true completion is accepted.
    let envelope = loads_envelope(
        &admission,
        "assets-loads",
        vec![reported("balanced", CheckVerdict::Error)],
    );
    e.complete(&envelope).unwrap();
    let (materializations, checks) = e.asset_records("assets-loads").unwrap();
    assert_eq!(materializations.len(), 2);
    assert_eq!(
        checks
            .iter()
            .map(|c| (c.check.as_str(), c.verdict))
            .collect::<Vec<_>>(),
        [
            ("balanced", CheckVerdict::Error),
            ("labelled", CheckVerdict::NotRun),
            ("positive", CheckVerdict::NotRun),
        ]
    );
}

/// [`plan`] with a retry policy on `loads`: two retries after `DELAY`.
fn retrying_plan() -> PlanSpec {
    let mut plan = plan();
    plan.tasks
        .iter_mut()
        .find(|task| task.task == "loads")
        .unwrap()
        .retry = Some(RetryPolicy::fixed(2, DELAY as u64));
    plan
}

/// A materialization's commit, attempt and digest, and its verdicts.
type Visible = (String, String, String, Vec<(String, CheckVerdict)>);

/// What every reader sees of `asset`: its newest materialization's commit,
/// attempt and digest, and the verdicts recorded over it.
fn visible<S: Store>(e: &mut Engine<S>, asset: &str) -> Option<Visible> {
    let (row, checks) = e.latest_materialization(asset).unwrap()?;
    let mut checks: Vec<_> = checks.into_iter().map(|c| (c.check, c.verdict)).collect();
    checks.sort();
    Some((row.commit, row.attempt, row.digest, checks))
}

/// A recording task that retries (`RetryTask` on the worker is the
/// failure class `retryable`): the first attempt computes its records and
/// fails, and its records are never visible, whether the failure carries
/// them (refused: a failure publishes nothing) or not; the retry records
/// different data and succeeds, and only its records are visible, in the
/// transaction of its completion.
fn retried<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let run = e.submit(&retrying_plan(), &request("retried")).unwrap();
    let loads = id(&run, "loads");
    let first = claim_loads(&mut e, &worker, &run);

    // The first attempt's records cannot ride on its failure.
    let mut carrying = fail(&first, "retried-1", "retryable");
    let computed = loads_envelope(
        &first,
        "retried-1",
        vec![reported("positive", CheckVerdict::Pass)],
    );
    carrying.outputs = computed.outputs.clone();
    carrying.checks = computed.checks.clone();
    rejected(e.complete(&carrying), Rejection::Conflict);
    assert_eq!(state(&mut e, &loads), InvocationState::Running);
    assert_eq!(visible(&mut e, ORDERS), None);

    // RetryTask: the attempt fails retryably and publishes nothing.
    e.complete(&fail(&first, "retried-1", "retryable")).unwrap();
    let waiting = row(&mut e, &loads);
    assert_eq!(
        (waiting.state, waiting.retries_used),
        (InvocationState::RetryWait, 1)
    );
    assert_eq!(
        e.asset_records("retried-1").unwrap(),
        (Vec::new(), Vec::new())
    );
    assert_eq!(visible(&mut e, ORDERS), None);
    assert_eq!(visible(&mut e, TOTALS), None);
    // A late success of the failed attempt is stale: its records never land.
    // The same commit is the accepted failure's; another is stale.
    rejected(e.complete(&computed), Rejection::Conflict);
    let late = loads_envelope(&first, "retried-late", Vec::new());
    rejected(e.complete(&late), Rejection::Stale);
    assert_eq!(e.lookup("retried-late").unwrap(), None);
    assert_eq!(visible(&mut e, ORDERS), None);

    h.controls.advance(DELAY + SLACK);
    let second = claim_loads(&mut e, &worker, &run);
    assert_ne!(second.fence.attempt, first.fence.attempt);
    assert!(second.fence.epoch > first.fence.epoch);
    let mut envelope = succeed(&second, "retried-2");
    envelope.outputs = vec![
        Output::inline("asset.0", &codec(), *b"[4,5]"),
        Output::inline("asset.1", &codec(), *b"9"),
    ];
    envelope.checks = vec![reported("balanced", CheckVerdict::Fail)];
    e.complete(&envelope).unwrap();
    assert_eq!(state(&mut e, &loads), InvocationState::Succeeded);

    let (materializations, checks) = e.asset_records("retried-2").unwrap();
    let found: Vec<_> = materializations
        .iter()
        .map(|m| {
            (
                m.asset.as_str(),
                m.digest.clone(),
                m.attempt.as_str(),
                m.epoch,
            )
        })
        .collect();
    let attempt = second.fence.attempt.as_str();
    let epoch = second.fence.epoch;
    assert_eq!(
        found,
        [
            (ORDERS, blob_digest(b"[4,5]"), attempt, epoch),
            (TOTALS, blob_digest(b"9"), attempt, epoch),
        ]
    );
    assert_eq!(checks.len(), 3);
    assert!(checks.iter().all(|c| c.commit == "retried-2"));
    assert_eq!(
        visible(&mut e, ORDERS),
        Some((
            "retried-2".into(),
            attempt.into(),
            blob_digest(b"[4,5]"),
            vec![
                ("labelled".into(), CheckVerdict::NotRun),
                ("positive".into(), CheckVerdict::NotRun),
            ]
        ))
    );
    assert_eq!(
        visible(&mut e, TOTALS),
        Some((
            "retried-2".into(),
            attempt.into(),
            blob_digest(b"9"),
            vec![("balanced".into(), CheckVerdict::Fail)]
        ))
    );
    let coverage = e.slice_coverage(&loads).unwrap().unwrap();
    assert!(coverage.actual.iter().all(|m| m.commit == "retried-2"));
    assert_eq!(coverage.actual.len(), 2);
}

/// A crash between computing the records and completing: a completion
/// whose transaction is lost records nothing and its exact replay commits
/// the records once; an attempt lost after a retry (its worker gone, the
/// lease ended) is held under the default loss policy with nothing
/// recorded, and spends no retry.
fn lost_before_completion<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let run = e.submit(&retrying_plan(), &request("lost")).unwrap();
    let admission = claim_loads(&mut e, &worker, &run);
    let envelope = loads_envelope(&admission, "lost-loads", Vec::new());
    h.controls.fail_next_commit(CommitFault::CommitLost);
    assert!(matches!(e.complete(&envelope), Err(Error::CommitUnknown)));
    assert_eq!(e.lookup("lost-loads").unwrap(), None);
    assert_eq!(
        e.asset_records("lost-loads").unwrap(),
        (Vec::new(), Vec::new())
    );
    assert_eq!(visible(&mut e, ORDERS), None);
    let receipt = e.complete(&envelope).unwrap();
    assert_eq!(e.complete(&envelope).unwrap(), receipt);
    let (materializations, _) = e.asset_records("lost-loads").unwrap();
    assert_eq!(materializations.len(), 2);
    assert_eq!(
        visible(&mut e, ORDERS).map(|(commit, attempt, ..)| (commit, attempt)),
        Some(("lost-loads".into(), admission.fence.attempt.clone()))
    );

    // A second run: the first attempt fails retryably, the retry's worker
    // is lost before it completes.
    let run = e.submit(&retrying_plan(), &request("lost-retry")).unwrap();
    let loads = id(&run, "loads");
    let first = claim_loads(&mut e, &worker, &run);
    e.complete(&fail(&first, "lost-retry-1", "retryable"))
        .unwrap();
    h.controls.advance(DELAY + SLACK);
    let second = claim_loads(&mut e, &worker, &run);
    let computed = loads_envelope(&second, "lost-retry-2", Vec::new());
    h.controls.advance(i64::from(LEASE) + 1);
    assert_eq!(e.recover_expired(&loads).unwrap(), Recovery::Held);
    let held = row(&mut e, &loads);
    assert_eq!((held.state, held.retries_used), (InvocationState::Held, 1));
    rejected(e.complete(&computed), Rejection::Stale);
    for commit in ["lost-retry-1", "lost-retry-2"] {
        assert_eq!(e.asset_records(commit).unwrap(), (Vec::new(), Vec::new()));
    }
    // What readers see is still the first run's records.
    assert_eq!(
        visible(&mut e, ORDERS).map(|(commit, ..)| commit),
        Some("lost-loads".into())
    );
}

/// The active (`reserved` or `held`) reservations of `scope`, as
/// `(task, epoch, state)`.
fn reservations<B: Backend>(
    h: &mut Harness<B>,
    scope: &WriteScope,
) -> Vec<(String, i64, ReservationState)> {
    let mut store = h.connect();
    super::automation::read(&mut store, |tx| tx.load_scopes(&[scope.key()], true))
        .reservations
        .into_iter()
        .map(|r| (r.task, r.epoch, r.state))
        .collect()
}

/// A recording task with `retry` and `loss_policy = retry_safe` whose
/// attempt is lost by lease expiry after it computed its records: the
/// recovery makes it ready again without spending a retry and releases its
/// write scopes; nothing of the lost attempt is recorded, and its late
/// completion is stale, before and after the re-dispatch succeeds. The
/// re-dispatch (a new epoch and attempt) records each asset and verdict
/// exactly once, and its exact replay records nothing more.
fn lost_retry_safe<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let mut plan = retrying_plan();
    let loads_task = plan.tasks.iter_mut().find(|t| t.task == "loads").unwrap();
    loads_task.loss_policy = LossPolicy::RetrySafe;
    let run = e.submit(&plan, &request("safe")).unwrap();
    let loads = id(&run, "loads");
    let first = claim_loads(&mut e, &worker, &run);
    let orders = asset(ORDERS, None);
    assert_eq!(
        reservations(h, &orders),
        [(
            "loads".to_owned(),
            first.fence.epoch,
            ReservationState::Reserved
        )]
    );
    let computed = loads_envelope(
        &first,
        "safe-lost",
        vec![reported("positive", CheckVerdict::Pass)],
    );

    // The worker is gone: its lease ends and recovery makes it ready.
    h.controls.advance(i64::from(LEASE) + 1);
    assert_eq!(e.recover_expired(&loads).unwrap(), Recovery::Ready);
    let ready = row(&mut e, &loads);
    assert_eq!(
        (ready.state, ready.retries_used),
        (InvocationState::Ready, 0)
    );
    assert!(reservations(h, &orders).is_empty());
    assert!(reservations(h, &asset(TOTALS, None)).is_empty());
    assert!(e.holds(None, 10).unwrap().is_empty());
    rejected(e.complete(&computed), Rejection::Stale);
    assert_eq!(e.lookup("safe-lost").unwrap(), None);
    assert_eq!(
        e.asset_records("safe-lost").unwrap(),
        (Vec::new(), Vec::new())
    );
    assert_eq!(visible(&mut e, ORDERS), None);
    assert_eq!(visible(&mut e, TOTALS), None);

    // The re-dispatch: a new epoch and attempt, the scopes reserved again.
    let second = claim_loads(&mut e, &worker, &run);
    assert_eq!(second.fence.epoch, first.fence.epoch + 1);
    assert_ne!(second.fence.attempt, first.fence.attempt);
    assert_eq!(second.retries_used, 0);
    assert_eq!(
        reservations(h, &orders),
        [(
            "loads".to_owned(),
            second.fence.epoch,
            ReservationState::Reserved
        )]
    );
    rejected(e.complete(&computed), Rejection::Stale);
    let mut envelope = succeed(&second, "safe-2");
    envelope.outputs = vec![
        Output::inline("asset.0", &codec(), *b"[4,5]"),
        Output::inline("asset.1", &codec(), *b"9"),
    ];
    envelope.checks = vec![reported("positive", CheckVerdict::Pass)];
    let receipt = e.complete(&envelope).unwrap();
    assert_eq!(state(&mut e, &loads), InvocationState::Succeeded);
    assert!(reservations(h, &orders).is_empty());
    // An exact replay is the same receipt and records nothing more; the
    // lost attempt stays stale.
    assert_eq!(e.complete(&envelope).unwrap(), receipt);
    rejected(e.complete(&computed), Rejection::Stale);
    assert_eq!(e.lookup("safe-lost").unwrap(), None);

    let (materializations, checks) = e.asset_records("safe-2").unwrap();
    let found: Vec<_> = materializations
        .iter()
        .map(|m| {
            (
                m.asset.as_str(),
                m.digest.clone(),
                m.attempt.as_str(),
                m.epoch,
            )
        })
        .collect();
    let attempt = second.fence.attempt.as_str();
    let epoch = second.fence.epoch;
    assert_eq!(
        found,
        [
            (ORDERS, blob_digest(b"[4,5]"), attempt, epoch),
            (TOTALS, blob_digest(b"9"), attempt, epoch),
        ]
    );
    assert_eq!(checks.len(), 3);
    assert!(checks.iter().all(|c| c.commit == "safe-2"));
    let coverage = e.slice_coverage(&loads).unwrap().unwrap();
    assert_eq!(coverage.actual.len(), 2);
    assert!(coverage.actual.iter().all(|m| m.commit == "safe-2"));
    assert_eq!(
        visible(&mut e, ORDERS),
        Some((
            "safe-2".into(),
            attempt.into(),
            blob_digest(b"[4,5]"),
            vec![
                ("labelled".into(), CheckVerdict::NotRun),
                ("positive".into(), CheckVerdict::Pass),
            ]
        ))
    );
}

fn rule(path: &str, value: serde_json::Value) -> Setting {
    Setting {
        path: path.into(),
        value,
        origin: "explicit".into(),
        source: "rflow.yaml:9".into(),
    }
}

fn retention<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    e.set_maintenance(MaintenanceSettings {
        batch: 256,
        ..MaintenanceSettings::default()
    })
    .unwrap();
    let worker = e.register_worker("worker", "host").unwrap();
    for name in ["r1", "r2"] {
        let run = e.submit(&plan(), &request(name)).unwrap();
        let admission = claim_loads(&mut e, &worker, &run);
        let commit = format!("{name}-loads");
        e.complete(&loads_envelope(&admission, &commit, Vec::new()))
            .unwrap();
        drain(&mut e);
        let report = admit(&mut e, &worker, &id(&run, "report"));
        e.complete(&succeed(&report, &format!("{name}-report")))
            .unwrap();
        drain(&mut e);
        h.controls.advance(SLACK);
    }
    let desired = Desired {
        project: "assets".into(),
        target: "prod".into(),
        namespace: "deployment".into(),
        flows: Vec::new(),
        policy: crate::eligibility::PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: vec![DesiredResource {
            kind: ResourceKind::RetentionPolicy,
            name: "values".into(),
            values: vec![rule("keep-for", json!("1d"))],
        }],
        warnings: Vec::new(),
        on_missing: Default::default(),
        take_ownership: false,
        automations: Vec::new(),
        automation_on_missing: crate::project::OnMissing::Retire,
        partitions: Default::default(),
    };
    let applied = e.plan_project(&desired).unwrap();
    e.apply_project(&applied.document, Some("ci"), None)
        .unwrap();
    h.controls.advance(2 * DAY);
    let kind = MaintenanceKind::RetentionValues;
    h.controls
        .advance(e.maintenance_settings().interval_ms(kind));
    let mut items = Vec::new();
    while let Some(claim) = e.claim_maintenance(&worker, &[kind], LEASE).unwrap() {
        let step = e.complete_maintenance(&claim.fence).unwrap();
        items.extend(step.items);
        if !step.more {
            break;
        }
    }
    items.sort();
    // r1's materializations were superseded by r2's: value rules let them
    // go. r2's are the assets' current values and stay; plain values go.
    assert_eq!(
        items,
        [
            "r1-loads:asset.0",
            "r1-loads:asset.1",
            "r1-report:return",
            "r2-report:return"
        ]
    );
    assert!(
        e.outputs("r2-loads")
            .unwrap()
            .iter()
            .all(|o| o.expired_at_ms.is_none())
    );
    // The materialization history outlives the expired value.
    assert_eq!(e.asset_records("r1-loads").unwrap().0.len(), 2);
}
