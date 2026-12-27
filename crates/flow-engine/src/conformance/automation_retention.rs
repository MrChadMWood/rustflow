//! `retention.automation` (AU-08) on every backend: nothing is removed
//! without a rule; `evaluations.keep-last` keeps a live automation's latest
//! evaluation; a schedule's request goes once its run is gone and its id
//! stays spent from the cursor (`RUN_EXPIRED` without a tombstone); a
//! sensor's, condition's or recovery evaluator's request stays until
//! `requests.keep-for` and while the upstream or held run it names exists; a live backfill keeps its requests and
//! those of the backfills it reads as reprocess sources, and an ended
//! automation goes with its members; and with every guarded record
//! present the step never attempts a delete the schema forbids (every
//! forbidden delete: a pending request, a request whose run exists, a live
//! automation's latest evaluation, its members and its row). While a
//! history destination is applied, an evaluation goes only once the
//! history export moved its automation's `exported_evaluation` watermark to
//! or past it (PT-10b); without one the watermark is not read.

use super::automation::{automation, dispatched, evaluation, member, pending, write};
use super::retention::{engine, finish, rule};
use super::*;
use crate::automation::backfill::{BackfillSpec, Membership};
use crate::automation::retention::Keep;
use crate::project::{Desired, DesiredFlow, DesiredResource, Value as Setting};
use serde_json::{Value as Json, json};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "R32-AU08-1_automation_retention_removes_nothing_without_a_rule",
            no_rule,
        ),
        (
            "R32-AU08-2_keep_last_keeps_a_live_automations_latest_evaluation_and_history_keeps_all",
            keep_last,
        ),
        (
            "R32-AU08-3_a_schedule_request_goes_once_its_run_is_gone_and_its_fill_policy_passed_it_and_its_id_stays_spent",
            schedule_requests,
        ),
        (
            "R32-AU08-4_sensor_and_condition_requests_stay_until_keep_for_and_while_their_upstream_exists",
            dedup_requests,
        ),
        (
            "R32-AU08-5_a_live_backfill_keeps_its_requests_and_its_sources_and_an_ended_automation_goes_with_its_members",
            ended_automations,
        ),
        (
            "R32-AU08-6_with_every_guarded_record_present_the_step_attempts_no_forbidden_delete",
            guarded_records,
        ),
        (
            "R32-PT10b-1_with_a_history_destination_only_exported_evaluations_go_and_the_latest_stays",
            exported_evaluations,
        ),
    ]
}

const AUTOMATION: &[MaintenanceKind] = &[MaintenanceKind::RetentionAutomation];
const RUNS: &[MaintenanceKind] = &[MaintenanceKind::RetentionRuns];
const DAY: i64 = 86_400_000;
const HOUR: i64 = 3_600_000;
/// A tick after every cursor of the cases.
const PENDING: &str = "29990101T000000Z";

/// Apply the retention policies `policies` (`(name, values)`).
fn apply<S: Store>(e: &mut Engine<S>, policies: Vec<(&str, Vec<Setting>)>) {
    apply_with(e, Vec::new(), policies);
}

/// Apply `flows` and the retention policies `policies`.
fn apply_with<S: Store>(
    e: &mut Engine<S>,
    flows: Vec<DesiredFlow>,
    policies: Vec<(&str, Vec<Setting>)>,
) {
    apply_resources(
        e,
        flows,
        policies
            .into_iter()
            .map(|(name, values)| (ResourceKind::RetentionPolicy, name, values))
            .collect(),
    );
}

fn apply_resources<S: Store>(
    e: &mut Engine<S>,
    flows: Vec<DesiredFlow>,
    resources: Vec<(ResourceKind, &str, Vec<Setting>)>,
) {
    let desired = Desired {
        project: "retained".into(),
        target: "prod".into(),
        namespace: "deployment".into(),
        flows,
        policy: crate::eligibility::PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: resources
            .into_iter()
            .map(|(kind, name, values)| DesiredResource {
                kind,
                name: name.into(),
                values,
            })
            .collect(),
        warnings: Vec::new(),
        on_missing: Default::default(),
        take_ownership: false,
        automations: Vec::new(),
        automation_on_missing: crate::project::OnMissing::Retire,
        partitions: Default::default(),
    };
    let plan = e.plan_project(&desired).unwrap();
    e.apply_project(&plan.document, Some("ci"), None).unwrap();
}

/// Claim and complete `kinds` until nothing is due now; returns the items.
fn run_all<S: Store>(
    e: &mut Engine<S>,
    controls: &Controls,
    worker: &str,
    kinds: &[MaintenanceKind],
) -> Vec<String> {
    controls.advance(e.maintenance_settings().interval_ms(kinds[0]));
    let mut items = Vec::new();
    while let Some(claim) = e.claim_maintenance(worker, kinds, LEASE).unwrap() {
        let step = e.complete_maintenance(&claim.fence).unwrap();
        items.extend(step.items);
        if !step.more {
            break;
        }
    }
    items
}

fn requests<S: Store>(store: &mut S, name: &str) -> Vec<String> {
    let mut tx = store.begin(Intent::Read).unwrap();
    tx.load_requests(name, None, 256)
        .unwrap()
        .into_iter()
        .map(|r| r.key)
        .collect()
}

fn evaluations<S: Store>(store: &mut S, name: &str) -> Vec<i64> {
    let mut tx = store.begin(Intent::Read).unwrap();
    tx.load_evaluations(name, None, 256)
        .unwrap()
        .into_iter()
        .map(|r| r.evaluation)
        .collect()
}

fn exists<S: Store>(store: &mut S, name: &str) -> bool {
    let mut tx = store.begin(Intent::Read).unwrap();
    tx.load_automation(name).unwrap().is_some()
}

fn skipped(automation: &str, key: &str, at_ms: i64) -> AutomationRequestRow {
    AutomationRequestRow {
        state: RequestState::Skipped,
        reason: Some(RequestReason::Operator),
        created_at_ms: at_ms,
        not_before_ms: at_ms,
        ..pending(automation, key)
    }
}

fn reasons<S: Store>(e: &mut Engine<S>, name: &str) -> Vec<(String, Option<Keep>)> {
    e.explain_automation_retention(name, None, 256)
        .unwrap()
        .unwrap()
        .requests
}

fn expired<T: std::fmt::Debug>(result: Result<T>) {
    match result {
        Err(Error::Invalid(found)) => assert_eq!(found[0].code, "RUN_EXPIRED"),
        other => panic!("expected RUN_EXPIRED, got {other:?}"),
    }
}

fn no_rule<B: Backend>(h: &mut Harness<B>) {
    let mut e = engine(h, 256);
    let worker = e.register_worker("worker", "host").unwrap();
    let mut store = h.connect();
    let mut ended = automation("gone", AutomationKind::Schedule);
    ended.state = AutomationState::Retired;
    ended.evaluation = 2;
    write(
        &mut store,
        vec![
            Mutation::InsertAutomation(ended),
            Mutation::InsertEvaluation(evaluation("gone", 1)),
            Mutation::InsertEvaluation(evaluation("gone", 2)),
            Mutation::InsertRequest(skipped("gone", "k1", 10)),
        ],
    )
    .unwrap();
    // No policy: the job has no work, is never claimed and removes nothing.
    let status = e.maintenance().unwrap();
    assert!(!status.automation_due);
    assert!(run_all(&mut e, &h.controls, &worker, AUTOMATION).is_empty());
    // A policy that sets only defaults is no rule either.
    apply(
        &mut e,
        vec![(
            "automation",
            vec![Setting {
                origin: "default".into(),
                source: "builtin".into(),
                ..rule("requests.keep-for", json!("forever"))
            }],
        )],
    );
    assert!(!e.automation_policy().unwrap().active());
    assert!(run_all(&mut e, &h.controls, &worker, AUTOMATION).is_empty());
    assert_eq!(reasons(&mut e, "gone"), [("k1".into(), Some(Keep::NoRule))]);
    assert_eq!(evaluations(&mut store, "gone"), [1, 2]);
    assert!(exists(&mut store, "gone"));
}

fn keep_last<B: Backend>(h: &mut Harness<B>) {
    let mut e = engine(h, 2);
    let worker = e.register_worker("worker", "host").unwrap();
    let mut store = h.connect();
    let mut live = automation("live", AutomationKind::Schedule);
    live.evaluation = 5;
    let mut retired = automation("retired", AutomationKind::Schedule);
    retired.state = AutomationState::Retired;
    retired.evaluation = 2;
    let mut rows = vec![
        Mutation::InsertAutomation(live),
        Mutation::InsertAutomation(retired),
    ];
    rows.extend((1..=5).map(|n| Mutation::InsertEvaluation(evaluation("live", n))));
    rows.extend((1..=2).map(|n| Mutation::InsertEvaluation(evaluation("retired", n))));
    write(&mut store, rows).unwrap();
    // keep-last 0: a live automation still keeps its latest evaluation (a
    // batch of two pages through the five); an ended one keeps none, and
    // with nothing else left it goes.
    apply(
        &mut e,
        vec![("automation", vec![rule("evaluations.keep-last", json!(0))])],
    );
    let items = run_all(&mut e, &h.controls, &worker, AUTOMATION);
    assert_eq!(evaluations(&mut store, "live"), [5]);
    assert!(evaluations(&mut store, "retired").is_empty());
    assert!(!exists(&mut store, "retired"));
    assert!(items.contains(&"evaluation:live:4".to_owned()));
    assert!(items.contains(&"automation:retired".to_owned()));
    // With a history destination applied, no unexported evaluation is
    // removed: nothing of `more` is exported yet (PT-10b covers the
    // watermark moving).
    let mut more = automation("more", AutomationKind::Schedule);
    more.evaluation = 3;
    let mut rows = vec![Mutation::InsertAutomation(more)];
    rows.extend((1..=3).map(|n| Mutation::InsertEvaluation(evaluation("more", n))));
    write(&mut store, rows).unwrap();
    apply_resources(
        &mut e,
        Vec::new(),
        vec![
            (
                ResourceKind::Generation,
                "default",
                super::history::with_destination(),
            ),
            (
                ResourceKind::RetentionPolicy,
                "automation",
                vec![rule("evaluations.keep-last", json!(1))],
            ),
        ],
    );
    assert!(e.automation_policy().unwrap().history_export);
    run_all(&mut e, &h.controls, &worker, AUTOMATION);
    assert_eq!(evaluations(&mut store, "more"), [1, 2, 3]);
    let report = e
        .explain_automation_retention("more", None, 8)
        .unwrap()
        .unwrap();
    assert_eq!(report.evaluations_through, None);
    apply_resources(
        &mut e,
        Vec::new(),
        vec![(
            ResourceKind::Generation,
            "default",
            super::history::without_destination(),
        )],
    );
    // keep-last 2 without history: evaluations up to 1 go.
    apply(
        &mut e,
        vec![("automation", vec![rule("evaluations.keep-last", json!(2))])],
    );
    run_all(&mut e, &h.controls, &worker, AUTOMATION);
    assert_eq!(evaluations(&mut store, "more"), [2, 3]);
    assert_eq!(evaluations(&mut store, "live"), [5]);
}

/// Move `automation`'s export watermark from `expect` to `exported`, as an
/// acknowledged history export batch does.
fn export_through<S: Store>(store: &mut S, automation: &str, expect: i64, exported: i64) {
    write(
        store,
        vec![Mutation::Partitions(
            flow_store_api::partitions::PartitionMutation::SetExportedEvaluation {
                automation: automation.into(),
                expect,
                exported,
            },
        )],
    )
    .unwrap();
}

fn exported_evaluations<B: Backend>(h: &mut Harness<B>) {
    let mut e = engine(h, 2);
    let worker = e.register_worker("worker", "host").unwrap();
    let mut store = h.connect();
    let mut live = automation("live", AutomationKind::Sensor);
    live.evaluation = 6;
    let mut retired = automation("retired", AutomationKind::Schedule);
    retired.state = AutomationState::Retired;
    retired.evaluation = 3;
    let mut rows = vec![
        Mutation::InsertAutomation(live),
        Mutation::InsertAutomation(retired),
    ];
    rows.extend((1..=6).map(|n| Mutation::InsertEvaluation(evaluation("live", n))));
    rows.extend((1..=3).map(|n| Mutation::InsertEvaluation(evaluation("retired", n))));
    write(&mut store, rows).unwrap();
    let with_history = |e: &mut E<B>, keep_last: i64| {
        apply_resources(
            e,
            Vec::new(),
            vec![
                (
                    ResourceKind::Generation,
                    "default",
                    super::history::with_destination(),
                ),
                (
                    ResourceKind::RetentionPolicy,
                    "automation",
                    vec![rule("evaluations.keep-last", json!(keep_last))],
                ),
            ],
        );
    };
    let explained = |e: &mut E<B>, name: &str| {
        let report = e
            .explain_automation_retention(name, None, 8)
            .unwrap()
            .unwrap();
        (report.exported_evaluation, report.evaluations_through)
    };
    // keep-last 0 with a destination and nothing exported: nothing goes.
    with_history(&mut e, 0);
    assert_eq!(explained(&mut e, "live"), (Some(0), None));
    assert!(run_all(&mut e, &h.controls, &worker, AUTOMATION).is_empty());
    assert_eq!(evaluations(&mut store, "live"), [1, 2, 3, 4, 5, 6]);
    // Exported through 3: exactly those go, in steps of the batch (2).
    export_through(&mut store, "live", 0, 3);
    assert_eq!(explained(&mut e, "live"), (Some(3), Some(3)));
    let items = run_all(&mut e, &h.controls, &worker, AUTOMATION);
    assert!(items.contains(&"evaluation:live:3".to_owned()));
    assert!(!items.contains(&"evaluation:live:4".to_owned()));
    assert_eq!(evaluations(&mut store, "live"), [4, 5, 6]);
    // Exported through the latest: a live automation still keeps it.
    export_through(&mut store, "live", 3, 6);
    assert_eq!(explained(&mut e, "live"), (Some(6), Some(5)));
    run_all(&mut e, &h.controls, &worker, AUTOMATION);
    assert_eq!(evaluations(&mut store, "live"), [6]);
    // keep-last bounds the watermark, not the reverse.
    let mut wide = automation("wide", AutomationKind::Sensor);
    wide.evaluation = 4;
    let mut rows = vec![Mutation::InsertAutomation(wide)];
    rows.extend((1..=4).map(|n| Mutation::InsertEvaluation(evaluation("wide", n))));
    write(&mut store, rows).unwrap();
    export_through(&mut store, "wide", 0, 4);
    with_history(&mut e, 2);
    assert_eq!(explained(&mut e, "wide"), (Some(4), Some(2)));
    run_all(&mut e, &h.controls, &worker, AUTOMATION);
    assert_eq!(evaluations(&mut store, "wide"), [3, 4]);
    // An ended automation keeps its unexported evaluations, and therefore
    // its row, until the export takes the rest.
    with_history(&mut e, 0);
    export_through(&mut store, "retired", 0, 2);
    run_all(&mut e, &h.controls, &worker, AUTOMATION);
    assert_eq!(evaluations(&mut store, "retired"), [3]);
    assert!(exists(&mut store, "retired"));
    export_through(&mut store, "retired", 2, 3);
    run_all(&mut e, &h.controls, &worker, AUTOMATION);
    assert!(evaluations(&mut store, "retired").is_empty());
    run_all(&mut e, &h.controls, &worker, AUTOMATION);
    assert!(!exists(&mut store, "retired"));
    // Without a destination the watermark is not read: keep-last alone.
    let mut fresh = automation("fresh", AutomationKind::Sensor);
    fresh.evaluation = 3;
    let mut rows = vec![Mutation::InsertAutomation(fresh)];
    rows.extend((1..=3).map(|n| Mutation::InsertEvaluation(evaluation("fresh", n))));
    write(&mut store, rows).unwrap();
    apply_resources(
        &mut e,
        Vec::new(),
        vec![(
            ResourceKind::Generation,
            "default",
            super::history::without_destination(),
        )],
    );
    apply(
        &mut e,
        vec![("automation", vec![rule("evaluations.keep-last", json!(1))])],
    );
    assert_eq!(explained(&mut e, "fresh"), (None, Some(2)));
    run_all(&mut e, &h.controls, &worker, AUTOMATION);
    assert_eq!(evaluations(&mut store, "fresh"), [3]);
}

fn schedule_requests<B: Backend>(h: &mut Harness<B>) {
    let mut e = engine(h, 256);
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = plan_of(vec![task("a")]);
    let mut store = h.connect();
    // An hour boundary a day ahead of the frozen clock; two past ticks.
    let now = (e.now_ms().unwrap() / DAY + 1) * DAY;
    h.controls.freeze_clock(now);
    let ticks = [now - 2 * HOUR, now - HOUR];
    let keys: Vec<String> = ticks
        .iter()
        .map(|at| flow_core::tick::key(at / 1000))
        .collect();
    let runs: Vec<String> = keys.iter().map(|k| format!("hourly:{k}")).collect();
    // Each key's run, then the schedule evaluated through now with each
    // key's request dispatched to it, as dispatch leaves them; a pending
    // request has no run yet and is never removed.
    let mut hourly = automation("hourly", AutomationKind::Schedule);
    hourly.cursor = Some(now.to_string());
    let mut rows = vec![Mutation::InsertAutomation(hourly)];
    for (key, run) in keys.iter().zip(&runs) {
        let submitted = e.submit(&plan, &request(run)).unwrap();
        finish(&mut e, &worker, &submitted, &[]);
        rows.push(Mutation::InsertRequest(dispatched("hourly", key, run)));
    }
    rows.push(Mutation::InsertRequest(pending("hourly", PENDING)));
    write(&mut store, rows).unwrap();
    apply(
        &mut e,
        vec![
            ("automation", vec![rule("evaluations.keep-last", json!(1))]),
            ("runs", vec![rule("keep-last", json!(1))]),
        ],
    );
    // Both runs exist: both requests stay.
    assert!(run_all(&mut e, &h.controls, &worker, AUTOMATION).is_empty());
    assert_eq!(
        reasons(&mut e, "hourly"),
        [
            (keys[0].clone(), Some(Keep::RunExists)),
            (keys[1].clone(), Some(Keep::RunExists)),
            (PENDING.into(), Some(Keep::Pending)),
        ]
    );
    // The schedule's automatic backfill policy (AU-10) has considered
    // ticks only up to before the older one: a tick without a request is a
    // gap to it, so the request stays until it has considered the tick.
    let fill_cursor =
        |through: i64| json!({"open": null, "started": 0, "through": through}).to_string();
    let mut fill = automation("hourly.fill", AutomationKind::Condition);
    fill.document = json!([{"path": "policy", "value": "backfill", "origin": "explicit",
        "source": "rflow_project.yml:1"}])
    .to_string();
    fill.cursor = Some(fill_cursor(ticks[0] / 1000 - 3600));
    write(&mut store, vec![Mutation::InsertAutomation(fill)]).unwrap();
    // Run retention removes the older run; its request stays for the
    // policy, then goes once the policy has considered its tick.
    let removed = run_all(&mut e, &h.controls, &worker, RUNS);
    assert_eq!(removed, [runs[0].clone()]);
    assert!(run_all(&mut e, &h.controls, &worker, AUTOMATION).is_empty());
    assert_eq!(
        reasons(&mut e, "hourly")[0],
        (keys[0].clone(), Some(Keep::FillPending))
    );
    let mut tx = store.begin(Intent::Write).unwrap();
    let row = tx.load_automation("hourly.fill").unwrap().unwrap();
    let mut considered = row.clone();
    considered.cursor = Some(fill_cursor(ticks[0] / 1000));
    tx.apply(vec![Mutation::UpdateAutomation {
        expect_revision: row.revision,
        expect_evaluation: row.evaluation,
        row: considered,
    }])
    .unwrap();
    assert_eq!(tx.commit().unwrap(), CommitOutcome::Committed);
    let items = run_all(&mut e, &h.controls, &worker, AUTOMATION);
    assert_eq!(items, [format!("request:hourly:{}", keys[0])]);
    assert_eq!(
        requests(&mut store, "hourly"),
        [keys[1].clone(), PENDING.to_owned()]
    );
    // Its id stays spent: refused by its tombstone, and from the cursor
    // alone for a tick at or before it that has no request (a coalesced
    // tick). Another id is the automation's only through a request.
    expired(e.submit(&plan, &request(&runs[0])));
    let coalesced = format!("hourly:{}", flow_core::tick::key(ticks[0] / 1000 - 3600));
    expired(e.submit(&plan, &request(&coalesced)));
    let later = format!("hourly:{}", flow_core::tick::key(now / 1000 + 7200));
    assert!(e.submit(&plan, &request(&later)).is_ok());
    assert!(e.submit(&plan, &request("adhoc:20200101T000000Z")).is_ok());
}

fn dedup_requests<B: Backend>(h: &mut Harness<B>) {
    let mut e = engine(h, 256);
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = plan_of(vec![task("a")]);
    let upstream = e.submit(&plan, &request("extract-1")).unwrap();
    finish(&mut e, &worker, &upstream, &[]);
    let mut store = h.connect();
    let now = e.now_ms().unwrap();
    let condition_context = json!({"automation": "load", "key": "extract-1", "kind": "condition",
        "upstream": {"flow": "extract", "run": "extract-1", "outcome": "succeeded"}})
    .to_string();
    let mut upstream_request = skipped("load", "extract-1", now);
    upstream_request.payload_digest = blob_digest(condition_context.as_bytes());
    upstream_request.context = condition_context;
    // A recovery evaluator's request is its record that it judged the hold
    // of the run it names.
    let hold = crate::automation::recovery::hold_key("extract-1", "a", 1);
    let recovery_context = json!({"automation": "heal", "key": hold, "kind": "recovery",
        "hold": {"run": "extract-1", "task": "a", "epoch": 1}})
    .to_string();
    let mut hold_request = skipped("heal", &hold, now);
    hold_request.payload_digest = blob_digest(recovery_context.as_bytes());
    hold_request.context = recovery_context;
    write(
        &mut store,
        vec![
            Mutation::InsertAutomation(automation("files", AutomationKind::Sensor)),
            Mutation::InsertAutomation(automation("load", AutomationKind::Condition)),
            Mutation::InsertAutomation(automation("heal", AutomationKind::Recovery)),
            Mutation::InsertRequest(hold_request),
            Mutation::InsertRequest(skipped("files", "a.csv", now)),
            Mutation::InsertRequest(upstream_request),
            Mutation::InsertRequest(skipped("load", "old", now)),
        ],
    )
    .unwrap();
    // A rule without requests.keep-for: a sensor's or condition's key may
    // recur, so its request stays forever.
    apply(
        &mut e,
        vec![("automation", vec![rule("evaluations.keep-last", json!(1))])],
    );
    assert!(run_all(&mut e, &h.controls, &worker, AUTOMATION).is_empty());
    assert_eq!(
        reasons(&mut e, "files"),
        [("a.csv".into(), Some(Keep::KeepFor))]
    );
    // keep-for one day: kept while younger, then removed; the condition's
    // request whose upstream run exists stays.
    apply(
        &mut e,
        vec![("automation", vec![rule("requests.keep-for", json!("1d"))])],
    );
    assert!(run_all(&mut e, &h.controls, &worker, AUTOMATION).is_empty());
    h.controls.advance(2 * DAY);
    let items = run_all(&mut e, &h.controls, &worker, AUTOMATION);
    assert_eq!(items, ["request:files:a.csv", "request:load:old"]);
    assert_eq!(
        reasons(&mut e, "load"),
        [("extract-1".into(), Some(Keep::UpstreamExists))]
    );
    assert_eq!(
        reasons(&mut e, "heal"),
        [(hold, Some(Keep::UpstreamExists))]
    );
    assert!(exists(&mut store, "files"), "a live sensor stays");
}

fn ended_automations<B: Backend>(h: &mut Harness<B>) {
    let mut e = engine(h, 2);
    let worker = e.register_worker("worker", "host").unwrap();
    let mut store = h.connect();
    let mut rows = vec![Mutation::InsertAutomation(automation(
        "fill",
        AutomationKind::Backfill,
    ))];
    for n in 0..3 {
        let key = format!("m{n}");
        rows.push(Mutation::InsertMember(member("fill", n, &key)));
        rows.push(Mutation::InsertRequest(skipped("fill", &key, 10)));
    }
    write(&mut store, rows).unwrap();
    apply(
        &mut e,
        vec![("automation", vec![rule("evaluations.keep-last", json!(1))])],
    );
    // A live backfill keeps its admitted membership and coverage.
    assert!(run_all(&mut e, &h.controls, &worker, AUTOMATION).is_empty());
    assert!(
        reasons(&mut e, "fill")
            .iter()
            .all(|(_, keep)| *keep == Some(Keep::LiveBackfill))
    );
    // Cancelled: its requests go (paged by two), then its members, then
    // the row.
    let mut tx = store.begin(Intent::Write).unwrap();
    let row = tx.load_automation("fill").unwrap().unwrap();
    let mut cancelled = row.clone();
    cancelled.state = AutomationState::Cancelled;
    tx.apply(vec![Mutation::UpdateAutomation {
        expect_revision: row.revision,
        expect_evaluation: row.evaluation,
        row: cancelled,
    }])
    .unwrap();
    assert_eq!(tx.commit().unwrap(), CommitOutcome::Committed);
    let items = run_all(&mut e, &h.controls, &worker, AUTOMATION);
    assert_eq!(
        items,
        [
            "request:fill:m0",
            "request:fill:m1",
            "request:fill:m2",
            "automation:fill"
        ]
    );
    assert!(!exists(&mut store, "fill"));
    let mut tx = store.begin(Intent::Read).unwrap();
    assert!(tx.load_members("fill", None, 8).unwrap().is_empty());
    drop(tx);

    // A live backfill reads the requests of the earlier backfills of its
    // flow (its `prior`) under the reprocess rule: an ended source keeps
    // them until the reader ends too, so no already run key looks missing.
    let flow = DesiredFlow {
        name: "etl.orders".into(),
        plan: plan_of(vec![task("a")]),
        values: vec![Setting {
            path: "file".into(),
            value: json!("flows/etl/orders.py"),
            origin: "explicit".into(),
            source: "rflow_project.yml:9".into(),
        }],
    };
    apply_with(
        &mut e,
        vec![flow],
        vec![("automation", vec![rule("evaluations.keep-last", json!(1))])],
    );
    let from = (e.now_ms().unwrap() / DAY + 2) * DAY;
    let campaign = |name: &str| BackfillSpec {
        name: Some(name.into()),
        ..BackfillSpec::operator(
            "etl.orders",
            Membership::Every {
                every_ms: HOUR,
                from_ms: from,
                to_ms: from + HOUR,
            },
        )
    };
    e.create_backfill(&campaign("first")).unwrap();
    e.cancel_backfill("first", false, "superseded").unwrap();
    write(
        &mut store,
        vec![Mutation::InsertRequest(skipped("first", "k0", 10))],
    )
    .unwrap();
    e.create_backfill(&campaign("second")).unwrap();
    assert_eq!(
        reasons(&mut e, "first"),
        [("k0".to_owned(), Some(Keep::BackfillSource))]
    );
    assert!(run_all(&mut e, &h.controls, &worker, AUTOMATION).is_empty());
    e.cancel_backfill("second", false, "done").unwrap();
    let items = run_all(&mut e, &h.controls, &worker, AUTOMATION);
    assert_eq!(
        items,
        ["request:first:k0", "automation:first", "automation:second"]
    );
}

fn guarded_records<B: Backend>(h: &mut Harness<B>) {
    let mut e = engine(h, 256);
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = plan_of(vec![task("a")]);
    let live_run = e.submit(&plan, &request("live")).unwrap();
    finish(&mut e, &worker, &live_run, &[]);
    e.submit(&plan, &request("eval")).unwrap();
    let mut store = h.connect();
    let now = e.now_ms().unwrap();
    let mut sensor = automation("watch", AutomationKind::Sensor);
    sensor.evaluation = 1;
    sensor.evaluation_run = Some("eval".into());
    let mut fill = automation("fill", AutomationKind::Backfill);
    fill.evaluation = 1;
    let mut ended = automation("ended", AutomationKind::Schedule);
    ended.state = AutomationState::Completed;
    write(
        &mut store,
        vec![
            Mutation::InsertAutomation(sensor),
            Mutation::InsertAutomation(fill),
            Mutation::InsertAutomation(ended),
            Mutation::InsertEvaluation(evaluation("watch", 1)),
            Mutation::InsertEvaluation(evaluation("fill", 1)),
            Mutation::InsertRequest(pending("watch", "pending")),
            Mutation::InsertRequest(dispatched("watch", "live", "live")),
            Mutation::InsertRequest(dispatched("watch", "eval", "eval")),
            Mutation::InsertMember(member("fill", 0, "m0")),
            Mutation::InsertRequest(pending("ended", "late")),
        ],
    )
    .unwrap();
    // The widest policy: every rule at its most permissive.
    apply(
        &mut e,
        vec![(
            "automation",
            vec![
                rule("evaluations.keep-last", json!(0)),
                rule("requests.keep-for", json!("1s")),
            ],
        )],
    );
    h.controls.advance(DAY);
    let _ = now;
    // Every step commits: none attempts a delete the schema refuses.
    let items = run_all(&mut e, &h.controls, &worker, AUTOMATION);
    assert!(items.is_empty(), "{items:?}");
    assert_eq!(requests(&mut store, "watch"), ["eval", "live", "pending"]);
    assert_eq!(evaluations(&mut store, "watch"), [1]);
    assert_eq!(evaluations(&mut store, "fill"), [1]);
    assert!(exists(&mut store, "ended"), "a pending request keeps it");
    let mut tx = store.begin(Intent::Read).unwrap();
    assert_eq!(tx.load_members("fill", None, 8).unwrap().len(), 1);
    drop(tx);
    // The rehearsal agrees and writes nothing.
    let (rehearsed, stopped) = e
        .rehearse_maintenance(MaintenanceKind::RetentionAutomation)
        .unwrap()
        .unwrap();
    assert!(rehearsed.is_empty() && !stopped);
    let report: Json = e
        .explain_automation_retention("watch", None, 8)
        .unwrap()
        .unwrap()
        .json();
    assert_eq!(report["requests"][0]["reason"], "run_exists");
    assert_eq!(report["requests"][2]["reason"], "pending");
}
