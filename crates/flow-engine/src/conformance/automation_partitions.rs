//! Automation hooks of partitions (R32-M4-01 sections 6.1 and 6.4, PT-08
//! parts a and c) on every backend.
//!
//! Schedules: each due tick maps through the schedule's `partitions:` rule
//! to the selection its run carries (`context.partitions`) and pins at
//! submission; under `catchup: all` due ticks that map to one selection
//! are one group whose latest tick runs (`skipped: same_partition` for the
//! rest, the S09 tick-to-partition clause); a schedule of a partitioned
//! flow without a usable rule is refused at plan.
//!
//! Sensors: an evaluation's discoveries and retirements of dynamic keys
//! are accepted in the completion transaction with its requests and cursor
//! (lock 9 after the automation and request rows), or not at all; a lost
//! commit applies nothing and a lost acknowledgement applies once (the
//! S13 catalog clause); a request selecting a discovered key exists only
//! once its membership is committed and its run pins a revision that has
//! it, while a run pinned earlier keeps its revision (P12: a dependent
//! request waits for, or uses, a correctly scoped accepted view).

use super::project_schedules::{HORIZON, NOW, value};
use super::*;
use crate::assets::TaskAssets;
use crate::eligibility::PolicySpec;
use crate::partition::{AssetPartitionSpec, DomainSpec, ExtentSpec};
use crate::partition_domains::DomainKeys;
use crate::project::{
    CalendarSource, Desired, DesiredAutomation, DesiredDomain, DesiredFlow, OnMissing, canonical,
};
use flow_core::slices::{Grain, TimeSpec, key::format_date, key::format_hour};
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "a_tick_selects_the_partitions_its_rule_names_and_its_run_pins_them",
            tick_rules,
        ),
        (
            "catchup_all_groups_due_ticks_by_partition_and_runs_the_latest_of_each",
            grouped_ticks,
        ),
        (
            "a_schedule_of_a_partitioned_flow_needs_a_rule_that_fits_its_domains",
            plan_refusals,
        ),
        (
            "a_request_whose_selection_submission_refuses_is_skipped_with_the_code",
            refused_selections,
        ),
        (
            "a_sensor_discovers_and_retires_members_with_its_requests_and_cursor",
            sensor_membership,
        ),
        (
            "a_refused_membership_change_applies_nothing_of_the_evaluation",
            sensor_refusals,
        ),
        (
            "a_lost_commit_applies_no_membership_and_a_lost_acknowledgement_applies_it_once",
            sensor_lost_commit,
        ),
    ]
}

const FLOW: &str = "orders";
const ASSET: &str = "sales:orders";
const SENSOR: &str = "customers.watch";
const CUSTOMERS: &str = "customers";
const HOUR: i64 = 3_600_000;
const DAY: i64 = 24 * HOUR;
const MINUTE: i64 = 60_000;

/// `loads` materializes `sales:orders`, bound to `domain`.
fn partitioned(domain: &str, spec: DomainSpec) -> PlanSpec {
    let mut loads = task("loads");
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
            outputs: BTreeMap::from([(ASSET.into(), "asset.0".into())]),
            ..TaskAssets::default()
        },
    );
    plan.partitions.domains.insert(domain.into(), spec);
    plan.partitions.assets.insert(
        ASSET.into(),
        AssetPartitionSpec {
            domain: domain.into(),
            extent: ExtentSpec::default(),
        },
    );
    plan
}

/// [`partitioned`] with open windows included: `current` may select one.
fn open_windows(mut plan: PlanSpec) -> PlanSpec {
    for binding in plan.partitions.assets.values_mut() {
        binding.extent.include_open = true;
    }
    plan
}

fn utc(grain: Grain) -> DomainSpec {
    DomainSpec::Time(TimeSpec::new(grain, "UTC"))
}

/// A UTC time domain as a project declares it from code.
fn time_domain(name: &str, grain: &str) -> DesiredDomain {
    DesiredDomain {
        name: name.into(),
        values: vec![
            value("kind", json!("time")),
            value("grain", json!(grain)),
            value("timezone", json!("UTC")),
        ],
        calendar: Some(CalendarSource {
            zone: "UTC".into(),
            tzif: None,
            start_utc: HORIZON.0,
            end_utc: HORIZON.1,
        }),
    }
}

fn no_calendar() -> CalendarSource {
    CalendarSource {
        zone: "UTC".into(),
        tzif: None,
        start_utc: 0,
        end_utc: 1,
    }
}

/// An `every: 1h` schedule of `orders` with `extra` values.
fn hourly(name: &str, extra: &[(&str, Json)]) -> DesiredAutomation {
    let mut values = vec![value("flow", json!(FLOW)), value("every", json!("1h"))];
    values.extend(extra.iter().map(|(path, v)| value(path, v.clone())));
    DesiredAutomation {
        kind: AutomationKind::Schedule,
        name: name.into(),
        flow: FLOW.into(),
        values,
        calendar: no_calendar(),
    }
}

fn desired(
    flows: Vec<DesiredFlow>,
    automations: Vec<DesiredAutomation>,
    domains: Vec<DesiredDomain>,
) -> Desired {
    let mut want = Desired {
        project: "sales".into(),
        target: "prod".into(),
        namespace: "deployment".into(),
        flows,
        policy: PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: Vec::new(),
        warnings: Vec::new(),
        on_missing: OnMissing::Warn,
        take_ownership: false,
        automations,
        automation_on_missing: OnMissing::Retire,
        partitions: Default::default(),
    };
    want.partitions.domains = domains;
    want
}

fn flow(name: &str, plan: PlanSpec) -> DesiredFlow {
    DesiredFlow {
        name: name.into(),
        plan,
        values: vec![value("file", json!(format!("flows/{name}.py")))],
    }
}

fn apply<S: Store>(e: &mut Engine<S>, want: &Desired) {
    let planned = e.plan_project(want).unwrap();
    e.apply_project(&planned.document, None, None).unwrap();
}

fn refused<T: std::fmt::Debug>(result: Result<T>) -> &'static str {
    match result {
        Err(Error::Invalid(found)) => found[0].code,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

fn requests<S: Store>(e: &mut Engine<S>, name: &str) -> Vec<AutomationRequestRow> {
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    tx.load_requests(name, None, 256).unwrap()
}

fn evaluations<S: Store>(e: &mut Engine<S>, name: &str) -> Vec<AutomationEvaluationRow> {
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    tx.load_evaluations(name, None, 256).unwrap()
}

fn context(row: &AutomationRequestRow) -> Json {
    serde_json::from_str(&row.context).unwrap()
}

/// The `(domain, revision, selection)` pins of `run`.
fn pins<S: Store>(e: &mut Engine<S>, run: &str) -> Vec<(String, i64, Json)> {
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    tx.load_run_partitions(run)
        .unwrap()
        .into_iter()
        .map(|row| {
            (
                row.domain,
                row.revision,
                serde_json::from_str(&row.selection).unwrap(),
            )
        })
        .collect()
}

fn hour(at_ms: i64) -> String {
    format_hour(at_ms / 1000).unwrap()
}

fn day(at_ms: i64) -> String {
    format_date(at_ms.div_euclid(DAY)).unwrap()
}

/// A frozen clock at an hour boundary at least a day ahead, inside the
/// time domains' pinned horizon.
fn clock<B: Backend>(h: &mut Harness<B>, e: &mut E<B>) -> i64 {
    let now = e.now_ms().unwrap().max(NOW);
    let t0 = (now / DAY + 2) * DAY + 8 * HOUR;
    h.controls.freeze_clock(t0);
    t0
}

/// `previous`, `{last: 3}`, `{offset: -2}` by domain and `current` (the
/// asset includes open windows): the tick at T selects the hour before T,
/// the three before it, the one two before it and the one it starts; the
/// request key stays the tick, the run pins the selection, and the
/// evaluation lists it.
fn tick_rules<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let t0 = clock(h, &mut e);
    let want = desired(
        vec![flow(
            FLOW,
            open_windows(partitioned("hourly", utc(Grain::Hour))),
        )],
        vec![
            hourly("prev", &[("partitions", json!("previous"))]),
            hourly("last3", &[("partitions", json!({"last": 3}))]),
            hourly(
                "back2",
                &[("partitions", json!({"hourly": {"offset": -2}}))],
            ),
            hourly("cur", &[("partitions", json!("current"))]),
        ],
        vec![time_domain("hourly", "hour")],
    );
    apply(&mut e, &want);
    // The tick at t0 + 1h is due.
    h.controls.advance(HOUR + HOUR / 2);
    let tick = t0 + HOUR;
    let done = e.evaluate_automations(16).unwrap();
    assert_eq!(done.requested, 4, "{done:?}");
    let expect = [
        ("prev", json!({"hourly": {"keys": [hour(tick - HOUR)]}})),
        (
            "last3",
            json!({"hourly": {"range": [hour(tick - 3 * HOUR), hour(tick - HOUR)]}}),
        ),
        (
            "back2",
            json!({"hourly": {"keys": [hour(tick - 2 * HOUR)]}}),
        ),
        ("cur", json!({"hourly": {"keys": [hour(tick)]}})),
    ];
    for (name, selection) in &expect {
        let rows = requests(&mut e, name);
        assert_eq!(rows.len(), 1, "{name}");
        assert_eq!(rows[0].key, flow_core::tick::key(tick / 1000), "{name}");
        assert_eq!(context(&rows[0])["partitions"], *selection, "{name}");
        let explained: Json =
            serde_json::from_str(&evaluations(&mut e, name)[0].explanation).unwrap();
        assert_eq!(explained["partitions"][&rows[0].key], *selection, "{name}");
    }
    // Dispatch: each selection, the open one too, becomes a run that pins
    // it.
    assert_eq!(e.dispatch_requests(16).unwrap().dispatched, 4);
    for (name, selection) in &expect {
        let row = &requests(&mut e, name)[0];
        assert_eq!(row.state, RequestState::Dispatched, "{name}");
        let run = row.run.clone().unwrap();
        let pinned = pins(&mut e, &run);
        assert_eq!(pinned.len(), 1, "{name}");
        assert_eq!(pinned[0].0, "hourly");
        assert_eq!(pinned[0].2, selection["hourly"], "{name}");
    }
}

/// An hourly schedule over a daily domain, `catchup: all`, `previous`:
/// after downtime the due ticks of one day select the day before, so each
/// day's group runs once at its latest due tick and the rest are recorded
/// `skipped: same_partition`. Grouping covers the ticks due at one
/// evaluation: a tick due later that maps to a dispatched group's
/// selection runs again.
fn grouped_ticks<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let t0 = clock(h, &mut e);
    let want = desired(
        vec![flow(FLOW, partitioned("daily", utc(Grain::Day)))],
        vec![hourly(
            "hours",
            &[
                ("partitions", json!("previous")),
                ("catchup.mode", json!("all")),
            ],
        )],
        vec![time_domain("daily", "day")],
    );
    apply(&mut e, &want);
    // t0 is 08:00 on day D: ticks 09:00 to 23:00 of D select D-1, ticks
    // 00:00 to 06:00 of D+1 select D.
    let d1 = t0 - 8 * HOUR + DAY;
    h.controls.advance(d1 - t0 + 6 * HOUR + HOUR / 2);
    let done = e.evaluate_automations(16).unwrap();
    assert_eq!(done.requested, 2, "{done:?}");
    let rows = requests(&mut e, "hours");
    assert_eq!(rows.len(), 22, "every due tick is recorded");
    let pending: Vec<(String, Json)> = rows
        .iter()
        .filter(|row| row.state == RequestState::Pending)
        .map(|row| (row.key.clone(), context(row)["partitions"].clone()))
        .collect();
    assert_eq!(
        pending,
        vec![
            (
                flow_core::tick::key((d1 - HOUR) / 1000),
                json!({"daily": {"keys": [day(d1 - 2 * DAY)]}})
            ),
            (
                flow_core::tick::key((d1 + 6 * HOUR) / 1000),
                json!({"daily": {"keys": [day(d1 - DAY)]}})
            ),
        ]
    );
    for row in rows.iter().filter(|row| row.state == RequestState::Skipped) {
        assert_eq!(
            row.reason,
            Some(RequestReason::SamePartition),
            "{}",
            row.key
        );
        assert!(row.run.is_none());
    }
    assert_eq!(e.dispatch_requests(16).unwrap().dispatched, 2);
    // The next tick (07:00 of D+1) also selects D; its evaluation sees no
    // other due tick, so it runs.
    h.controls.advance(HOUR);
    assert_eq!(e.evaluate_automations(16).unwrap().requested, 1);
    let last = requests(&mut e, "hours").pop().unwrap();
    assert_eq!(last.state, RequestState::Pending);
    assert_eq!(
        context(&last)["partitions"],
        json!({"daily": {"keys": [day(d1 - DAY)]}})
    );
}

/// A partitioned flow's schedule without `partitions:` is
/// SCHEDULE_PARTITION_REQUIRED; a rule of the wrong kind or for a domain
/// the flow does not use, and `current` (or `{offset: 0}`) over an asset
/// without `include-open`, is SCHEDULE_PARTITION_INVALID; an unpartitioned
/// flow's schedule needs none and may not name one.
fn plan_refusals<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    clock(h, &mut e);
    let plan_with = |rule: Option<Json>| {
        let extra: Vec<(&str, Json)> = rule.into_iter().map(|rule| ("partitions", rule)).collect();
        desired(
            vec![flow(FLOW, partitioned("hourly", utc(Grain::Hour)))],
            vec![hourly("hours", &extra)],
            vec![time_domain("hourly", "hour")],
        )
    };
    let code = |e: &mut E<B>, rule: Option<Json>| refused(e.plan_project(&plan_with(rule)));
    assert_eq!(code(&mut e, None), "SCHEDULE_PARTITION_REQUIRED");
    assert_eq!(
        code(&mut e, Some(json!("all"))),
        "SCHEDULE_PARTITION_INVALID"
    );
    assert_eq!(
        code(&mut e, Some(json!({"daily": "previous"}))),
        "SCHEDULE_PARTITION_INVALID"
    );
    assert_eq!(code(&mut e, Some(json!({"last": 0}))), "PROJECT_INVALID");
    assert!(e.plan_project(&plan_with(Some(json!("previous")))).is_ok());
    // `current` selects the open window: the asset must include it.
    for rule in [
        json!("current"),
        json!({"offset": 0}),
        json!({"hourly": "current"}),
    ] {
        match e.plan_project(&plan_with(Some(rule.clone()))) {
            Err(Error::Invalid(found)) => {
                assert_eq!(found[0].code, "SCHEDULE_PARTITION_INVALID", "{rule}");
                assert!(found[0].message.contains("include-open"), "{found:?}");
                assert!(found[0].message.contains(ASSET), "{found:?}");
            }
            other => panic!("{rule}: expected a refusal, got {other:?}"),
        }
    }
    let open = desired(
        vec![flow(
            FLOW,
            open_windows(partitioned("hourly", utc(Grain::Hour))),
        )],
        vec![hourly("hours", &[("partitions", json!("current"))])],
        vec![time_domain("hourly", "hour")],
    );
    assert!(e.plan_project(&open).is_ok());
    let plain = desired(
        vec![flow(FLOW, plan_of(vec![task("a")]))],
        vec![hourly("hours", &[("partitions", json!("previous"))])],
        Vec::new(),
    );
    assert_eq!(
        refused(e.plan_project(&plain)),
        "SCHEDULE_PARTITION_INVALID"
    );
    let plain = desired(
        vec![flow(FLOW, plan_of(vec![task("a")]))],
        vec![hourly("hours", &[])],
        Vec::new(),
    );
    assert!(e.plan_project(&plain).is_ok());
}

// Sensors.

/// A sensor's requests whose selection submission refuses: one selecting
/// a domain its flow does not use (PARTITION_SELECTION_INVALID) and one
/// selecting nothing of a partitioned flow (PARTITION_SELECTION_REQUIRED)
/// are recorded `skipped` with the code at their first dispatch, never
/// tried again; the evaluation that requested them lists them under
/// `refused` as `rflow sensors show` reads it. A request whose selection is
/// admitted runs. A refusal a later state can clear is not final.
fn refused_selections<B: Backend>(h: &mut Harness<B>) {
    let (mut e, worker) = sensor_start(h);
    let run = begin(&mut e);
    let mut other_domain = ask("eu-1", &[]);
    other_domain.partitions = Some(canonical(&json!({"regions": {"keys": ["eu"]}})));
    let mut none = ask("none-1", &[]);
    none.partitions = None;
    // A key the domain has never held: no run could read it.
    let ghost = ask("ghost-1", &["ghost"]);
    answer(
        &mut e,
        &worker,
        &run,
        found(
            vec![ask("acme-1", &["acme"]), other_domain, none, ghost],
            json!(1),
            &[(CUSTOMERS, &["acme"])],
            &[],
        ),
    );
    let done = e.dispatch_requests(16).unwrap();
    assert_eq!(
        (done.dispatched, done.skipped, done.deferred),
        (1, 3, 0),
        "{done:?}"
    );
    let decided = |e: &mut E<B>| -> Vec<(String, RequestState, Option<RequestReason>)> {
        requests(e, SENSOR)
            .into_iter()
            .filter(|r| !r.key.starts_with("eval-"))
            .map(|r| (r.key, r.state, r.reason))
            .collect()
    };
    let want = vec![
        ("acme-1".to_owned(), RequestState::Dispatched, None),
        (
            "eu-1".to_owned(),
            RequestState::Skipped,
            Some(RequestReason::PartitionSelectionInvalid),
        ),
        (
            "ghost-1".to_owned(),
            RequestState::Skipped,
            Some(RequestReason::PartitionKeyInvalid),
        ),
        (
            "none-1".to_owned(),
            RequestState::Skipped,
            Some(RequestReason::PartitionSelectionRequired),
        ),
    ];
    assert_eq!(decided(&mut e), want);
    assert_eq!(
        RequestReason::PartitionSelectionInvalid.refusal_code(),
        Some("PARTITION_SELECTION_INVALID")
    );
    // Final: a later pass submits nothing of them.
    h.controls.advance(crate::automation::DISPATCH_RETRY_MS * 2);
    let again = e.dispatch_requests(16).unwrap();
    assert_eq!((again.dispatched, again.skipped), (0, 0), "{again:?}");
    assert_eq!(decided(&mut e), want);
    // The requesting evaluation, as shown, names each refused key's code.
    let refused = json!([
        {"key": "eu-1", "code": "PARTITION_SELECTION_INVALID"},
        {"key": "ghost-1", "code": "PARTITION_KEY_INVALID"},
        {"key": "none-1", "code": "PARTITION_SELECTION_REQUIRED"},
    ]);
    let requesting = |explanation: &str| {
        let explained: Json = serde_json::from_str(explanation).unwrap();
        explained["requested"]
            .as_array()
            .is_some_and(|keys| keys.contains(&json!("eu-1")))
    };
    let stored = evaluations(&mut e, SENSOR)
        .into_iter()
        .find(|evaluation| requesting(&evaluation.explanation))
        .unwrap();
    let explained: Json = serde_json::from_str(&stored.explanation).unwrap();
    assert!(
        explained.get("refused").is_none(),
        "the stored row is unchanged"
    );
    let view = e.show_automation(SENSOR, None, 20).unwrap().unwrap();
    let shown = view
        .evaluations
        .iter()
        .find(|evaluation| evaluation.evaluation == stored.evaluation)
        .unwrap();
    let explained: Json = serde_json::from_str(&shown.explanation).unwrap();
    assert_eq!(explained["refused"], refused, "{explained}");
    let one = e
        .sensor_evaluation(SENSOR, stored.evaluation)
        .unwrap()
        .unwrap();
    let explained: Json = serde_json::from_str(&one.explanation).unwrap();
    assert_eq!(explained["refused"], refused);
    // Only the selection's own refusals are final.
    for code in [
        "RUN_LIMIT_REACHED",
        "PARTITION_DOMAIN_UNKNOWN",
        "PARTITION_DOMAIN_CONFLICT",
        "ASSET_PARTITION_CONFLICT",
        "PARTITION_HORIZON",
    ] {
        assert_eq!(RequestReason::of_refusal(code), None, "{code}");
    }
}

/// The evaluator flow's plan, as the planner lowers an `@sensor` function.
fn evaluator_plan() -> PlanSpec {
    let mut watch = task("watch");
    watch.outputs.clear();
    watch.loss_policy = LossPolicy::RetrySafe;
    let mut plan = plan_of(vec![watch]);
    plan.evaluator = Some(Evaluator::Sensor);
    plan
}

/// A project with `orders` partitioned by the dynamic domain `customers`,
/// the static domain `regions`, and sensor `customers.watch`; a worker.
fn sensor_start<B: Backend>(h: &mut Harness<B>) -> (E<B>, String) {
    let mut e = h.engine();
    let sensor = DesiredAutomation {
        kind: AutomationKind::Sensor,
        name: SENSOR.into(),
        flow: SENSOR.into(),
        values: vec![
            value("every", json!("1m")),
            value("flow", json!(SENSOR)),
            value("paused", Json::Null),
        ],
        calendar: no_calendar(),
    };
    let want = desired(
        vec![
            flow(FLOW, partitioned(CUSTOMERS, DomainSpec::Dynamic {})),
            flow(SENSOR, evaluator_plan()),
        ],
        vec![sensor],
        vec![
            DesiredDomain {
                name: CUSTOMERS.into(),
                values: vec![value("kind", json!("dynamic"))],
                calendar: None,
            },
            DesiredDomain {
                name: "regions".into(),
                values: vec![value("kind", json!("static")), value("keys", json!(["eu"]))],
                calendar: None,
            },
        ],
    );
    apply(&mut e, &want);
    let now = e.now_ms().unwrap();
    h.controls.freeze_clock(now + MINUTE);
    let worker = e.register_worker("worker", "host").unwrap();
    (e, worker)
}

fn sensor_row<S: Store>(e: &mut Engine<S>) -> AutomationRow {
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    tx.load_automation(SENSOR).unwrap().unwrap()
}

/// Evaluate and dispatch: the evaluator run of the next evaluation.
fn begin<S: Store>(e: &mut Engine<S>) -> String {
    let started = e.evaluate_automations(16).unwrap();
    assert_eq!(started.requested, 1, "one evaluator request: {started:?}");
    e.dispatch_requests(16).unwrap();
    sensor_row(e).evaluation_run.unwrap()
}

fn admitted_evaluator<S: Store>(e: &mut Engine<S>, worker: &str, run: &str) -> Admission {
    let id = InvocationId {
        run: run.into(),
        revision: e.run_summary(run).unwrap().unwrap().run.revision,
        task: "watch".into(),
    };
    admit(e, worker, &id)
}

fn returned(admission: &Admission, commit: &str, evaluation: Evaluation) -> Envelope {
    Envelope {
        fence: admission.fence.clone(),
        commit: commit.into(),
        status: Status::Succeeded,
        outputs: Vec::new(),
        report: Vec::new(),
        checks: Vec::new(),
        evaluation: Some(evaluation),
        empty: Vec::new(),
        paced: Vec::new(),
        capture: None,
        consumption: None,
        expanded: None,
    }
}

fn answer<S: Store>(e: &mut Engine<S>, worker: &str, run: &str, evaluation: Evaluation) {
    let admission = admitted_evaluator(e, worker, run);
    e.complete(&returned(&admission, &format!("{run}-c"), evaluation))
        .unwrap();
    drain(e);
}

fn keys(list: &[&str]) -> Vec<String> {
    list.iter().map(|key| (*key).to_owned()).collect()
}

fn membership(found: &[(&str, &[&str])]) -> BTreeMap<String, Vec<String>> {
    found
        .iter()
        .map(|(domain, list)| ((*domain).to_owned(), keys(list)))
        .collect()
}

/// A request of `orders` keyed `key` selecting `customers` keys.
fn ask(key: &str, selected: &[&str]) -> EvaluationRequest {
    EvaluationRequest {
        flow: FLOW.into(),
        key: key.into(),
        params: canonical(&json!({})),
        partitions: Some(canonical(&json!({CUSTOMERS: {"keys": selected}}))),
    }
}

fn found(
    requests: Vec<EvaluationRequest>,
    cursor: Json,
    discoveries: &[(&str, &[&str])],
    retirements: &[(&str, &[&str])],
) -> Evaluation {
    Evaluation {
        requests,
        cursor: Some(canonical(&cursor)),
        more: false,
        recovery: None,
        discoveries: membership(discoveries),
        retirements: membership(retirements),
    }
}

/// `(key, source, retired at)` of each member of `customers` at `revision`
/// (current: `None`), by ordinal.
fn members<S: Store>(e: &mut Engine<S>, revision: Option<i64>) -> (i64, Vec<(String, String)>) {
    let view = e
        .show_partition_domain(Some(CUSTOMERS), None, revision, None, 100)
        .unwrap()
        .unwrap();
    let revision = view.row.revision;
    match view.keys {
        DomainKeys::Members(rows) => (
            revision,
            rows.into_iter().map(|m| (m.key, m.source)).collect(),
        ),
        other => panic!("not members: {other:?}"),
    }
}

fn domain_revision<S: Store>(e: &mut Engine<S>) -> i64 {
    members(e, None).0
}

/// Evaluation 1 discovers `acme` and `bolt` and requests a run of `acme`:
/// the members, the request and the cursor are one commit; the request's
/// run pins the revision that has them. Evaluation 2 retires `bolt` (only
/// the key it names; `acme`, which it no longer lists, stays) and
/// discovers `cole`: the earlier run keeps its revision, a new run selects
/// `cole`. Repeating a discovery writes nothing.
fn sensor_membership<B: Backend>(h: &mut Harness<B>) {
    let (mut e, worker) = sensor_start(h);
    assert_eq!(domain_revision(&mut e), 1);
    let run = begin(&mut e);
    // Before acceptance no request selects a key, and none is a member.
    assert!(
        requests(&mut e, SENSOR)
            .iter()
            .all(|r| r.key.starts_with("eval-"))
    );
    answer(
        &mut e,
        &worker,
        &run,
        found(
            vec![ask("acme-1", &["acme"])],
            json!(1),
            &[(CUSTOMERS, &["acme", "bolt"])],
            &[],
        ),
    );
    let source = format!("sensor:{SENSOR}");
    let (revision, listed) = members(&mut e, None);
    assert_eq!(revision, 2, "one revision for the change");
    assert_eq!(
        listed,
        vec![
            ("acme".to_owned(), source.clone()),
            ("bolt".to_owned(), source.clone())
        ]
    );
    let row = sensor_row(&mut e);
    assert_eq!(row.cursor.as_deref(), Some("1"));
    let evaluation = evaluations(&mut e, SENSOR).pop().unwrap();
    assert_eq!(evaluation.result, EvaluationResult::Requested);
    let explained: Json = serde_json::from_str(&evaluation.explanation).unwrap();
    assert_eq!(explained["membership"][CUSTOMERS]["revision"], 2);
    assert_eq!(explained["membership"][CUSTOMERS]["added"]["count"], 2);
    let request = requests(&mut e, SENSOR)
        .into_iter()
        .find(|r| r.key == "acme-1")
        .unwrap();
    assert_eq!(
        context(&request)["partitions"],
        json!({CUSTOMERS: {"keys": ["acme"]}})
    );
    // The requested run pins the revision its discovery made.
    e.dispatch_requests(16).unwrap();
    let first = format!("{SENSOR}:acme-1");
    assert_eq!(
        pins(&mut e, &first),
        vec![(CUSTOMERS.to_owned(), 2, json!({"keys": ["acme"]}))]
    );

    // Evaluation 2: retire bolt, discover cole, request cole.
    h.controls.advance(MINUTE);
    let run = begin(&mut e);
    answer(
        &mut e,
        &worker,
        &run,
        found(
            vec![ask("cole-1", &["cole"])],
            json!(2),
            &[(CUSTOMERS, &["cole"])],
            &[(CUSTOMERS, &["bolt"])],
        ),
    );
    let (revision, listed) = members(&mut e, None);
    assert_eq!(revision, 3);
    assert_eq!(
        listed.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>(),
        vec!["acme", "cole"]
    );
    // Revision 2, which the first run pinned, still has bolt and no cole.
    let (_, at_two) = members(&mut e, Some(2));
    assert_eq!(
        at_two.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>(),
        vec!["acme", "bolt"]
    );
    assert_eq!(pins(&mut e, &first)[0].1, 2);
    e.dispatch_requests(16).unwrap();
    assert_eq!(
        pins(&mut e, &format!("{SENSOR}:cole-1")),
        vec![(CUSTOMERS.to_owned(), 3, json!({"keys": ["cole"]}))]
    );
    let explained: Json =
        serde_json::from_str(&evaluations(&mut e, SENSOR).pop().unwrap().explanation).unwrap();
    assert_eq!(
        explained["membership"][CUSTOMERS]["retired"]["keys"],
        json!(["bolt"])
    );

    // Evaluation 3 repeats a discovery and a retirement: nothing changes,
    // and the evaluation, which moves nothing, records nothing.
    h.controls.advance(MINUTE);
    let run = begin(&mut e);
    let recorded = evaluations(&mut e, SENSOR).len();
    answer(
        &mut e,
        &worker,
        &run,
        found(
            Vec::new(),
            json!(2),
            &[(CUSTOMERS, &["acme"])],
            &[(CUSTOMERS, &["bolt"])],
        ),
    );
    assert_eq!(domain_revision(&mut e), 3);
    assert_eq!(evaluations(&mut e, SENSOR).len(), recorded);
}

/// Each refusal fails the whole evaluation: its requests, cursor and other
/// domains' changes are not applied. Retiring a key that was never a
/// member, discovering keys of a static domain or of an unregistered one,
/// discovering and retiring one key, an empty list, and a request whose
/// selection is not canonical.
fn sensor_refusals<B: Backend>(h: &mut Harness<B>) {
    let (mut e, worker) = sensor_start(h);
    let attempts: Vec<(Evaluation, &str)> = vec![
        (
            found(
                vec![ask("a-1", &["acme"])],
                json!(1),
                &[(CUSTOMERS, &["acme"])],
                &[(CUSTOMERS, &["never"])],
            ),
            "PARTITION_KEY_UNKNOWN",
        ),
        (
            found(
                Vec::new(),
                json!(1),
                &[(CUSTOMERS, &["acme"]), ("regions", &["us"])],
                &[],
            ),
            "PARTITION_MEMBERSHIP_FIXED",
        ),
        (
            found(Vec::new(), json!(1), &[("nowhere", &["x"])], &[]),
            "not registered",
        ),
        (
            found(
                Vec::new(),
                json!(1),
                &[(CUSTOMERS, &["acme"])],
                &[(CUSTOMERS, &["acme"])],
            ),
            "PARTITION_KEY_INVALID",
        ),
        (
            found(Vec::new(), json!(1), &[(CUSTOMERS, &[])], &[]),
            "lists no keys",
        ),
        (
            found(
                vec![EvaluationRequest {
                    partitions: Some(canonical(&json!({CUSTOMERS: {"keys": ["b", "a"]}}))),
                    ..ask("a-1", &["acme"])
                }],
                json!(1),
                &[(CUSTOMERS, &["acme"])],
                &[],
            ),
            "not canonical",
        ),
    ];
    for (n, (evaluation, why)) in attempts.into_iter().enumerate() {
        if n > 0 {
            h.controls.advance(MINUTE);
        }
        let run = begin(&mut e);
        answer(&mut e, &worker, &run, evaluation);
        let last = evaluations(&mut e, SENSOR).pop().unwrap();
        assert_eq!(last.result, EvaluationResult::Failed, "{why}");
        assert!(
            last.explanation.contains(why),
            "{why}: {}",
            last.explanation
        );
        assert_eq!(domain_revision(&mut e), 1, "{why}: nothing applied");
        assert_eq!(sensor_row(&mut e).cursor, None, "{why}: the cursor stays");
        assert!(
            requests(&mut e, SENSOR)
                .iter()
                .all(|r| r.key.starts_with("eval-")),
            "{why}: no request"
        );
    }
}

/// The completion carrying discoveries is lost before commit: no member,
/// request or cursor exists, and the replayed completion applies them.
/// Its acknowledgement is lost: the change is committed once, and the
/// replay finds the receipt and changes nothing.
fn sensor_lost_commit<B: Backend>(h: &mut Harness<B>) {
    let (mut e, worker) = sensor_start(h);
    let run = begin(&mut e);
    let admission = admitted_evaluator(&mut e, &worker, &run);
    let envelope = returned(
        &admission,
        "lost-1",
        found(
            vec![ask("acme-1", &["acme"])],
            json!(1),
            &[(CUSTOMERS, &["acme"])],
            &[],
        ),
    );
    h.controls.fail_next_commit(CommitFault::CommitLost);
    assert!(matches!(e.complete(&envelope), Err(Error::CommitUnknown)));
    assert_eq!(domain_revision(&mut e), 1);
    assert_eq!(sensor_row(&mut e).cursor, None);
    assert!(
        requests(&mut e, SENSOR)
            .iter()
            .all(|r| r.key.starts_with("eval-"))
    );
    e.complete(&envelope).unwrap();
    assert_eq!(domain_revision(&mut e), 2);
    assert_eq!(sensor_row(&mut e).cursor.as_deref(), Some("1"));

    // Evaluation 2: the acknowledgement is lost.
    h.controls.advance(MINUTE);
    drain(&mut e);
    let run = begin(&mut e);
    let admission = admitted_evaluator(&mut e, &worker, &run);
    let envelope = returned(
        &admission,
        "lost-2",
        found(
            vec![ask("bolt-1", &["bolt"])],
            json!(2),
            &[(CUSTOMERS, &["bolt"])],
            &[],
        ),
    );
    h.controls
        .fail_next_commit(CommitFault::AcknowledgementLost);
    assert!(matches!(e.complete(&envelope), Err(Error::CommitUnknown)));
    assert_eq!(domain_revision(&mut e), 3);
    e.complete(&envelope).unwrap();
    assert_eq!(domain_revision(&mut e), 3, "applied once");
    let (_, listed) = members(&mut e, None);
    assert_eq!(listed.len(), 2);
    assert_eq!(
        requests(&mut e, SENSOR)
            .iter()
            .filter(|r| !r.key.starts_with("eval-"))
            .count(),
        2
    );
}
