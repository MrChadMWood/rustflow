//! Trigger conditions over partition slices (AU-06 part b, R32-M4-01
//! section 6.2; R32-S15 over mapped slices) on every backend.
//!
//! A trigger applied from the project whose subjects are bound to the
//! static domain `regions` is evaluated per candidate slice with PT-07's
//! statuses: it becomes true for the slices whose mapped upstream slices
//! are materialized and whose own slice is missing or stale, and requests
//! exactly those partitions, one run each, whose run pins the selection.
//! An empty slice is not missing and is no materialization. A slice with
//! an open request of the trigger is `suppressed: in_flight`; the same
//! evidence never requests twice, so a slice whose run failed is not
//! requested again until its evidence changes. `updated` and
//! `in-progress` read slices too. The explanation counts the candidates
//! per value and reason (false and unknown ones too), and the plan refuses
//! what cannot be evaluated.

use super::*;
use crate::assets::TaskAssets;
use crate::automation::condition::CONDITION_INVALID;
use crate::eligibility::PolicySpec;
use crate::partition::{AssetPartitionSpec, DomainSpec, ExtentSpec, InputPort, Missing, TaskPorts};
use crate::project::{
    CalendarSource, Desired, DesiredAutomation, DesiredDomain, DesiredFlow, OnMissing, Value,
};
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "a_slice_condition_requests_exactly_the_partitions_whose_upstream_is_materialized",
            missing_and_stale,
        ),
        (
            "updated_and_in_progress_read_slices_and_an_open_request_suppresses_its_slice",
            updated_and_in_progress,
        ),
        (
            "a_time_domain_trigger_reads_the_latest_closed_slice_by_default",
            latest_by_default,
        ),
        (
            "slice_conditions_the_engine_cannot_evaluate_are_refused_at_plan",
            plan_refusals,
        ),
    ]
}

const LOADS: &str = "etl.loads";
const REPORT_FLOW: &str = "etl.report";
const ORDERS: &str = "sales:orders";
const REPORT: &str = "sales:report";
const REGIONS: &str = "regions";
const KEYS: [&str; 3] = ["eu", "fr", "us"];

fn value(path: &str, value: Json) -> Value {
    Value {
        path: path.into(),
        value,
        origin: "explicit".into(),
        source: "rflow_project.yml:9".into(),
    }
}

fn output(task_name: &str, asset: &str, plan: &mut PlanSpec) {
    bind(
        task_name,
        asset,
        REGIONS,
        DomainSpec::Static {
            keys: KEYS.iter().map(|key| (*key).to_owned()).collect(),
        },
        plan,
    );
}

fn bind(task_name: &str, asset: &str, domain: &str, spec: DomainSpec, plan: &mut PlanSpec) {
    plan.assets.insert(
        task_name.into(),
        TaskAssets {
            outputs: BTreeMap::from([(asset.into(), "asset.0".into())]),
            ..TaskAssets::default()
        },
    );
    plan.partitions.assets.insert(
        asset.into(),
        AssetPartitionSpec {
            domain: domain.into(),
            extent: ExtentSpec::default(),
        },
    );
    plan.partitions.domains.insert(domain.into(), spec);
}

fn writer(name: &str) -> TaskSpec {
    let mut spec = task(name);
    spec.outputs = vec![SlotContract {
        slot: "asset.0".into(),
        codec_contract: codec(),
        required: true,
        keyed: false,
    }];
    spec
}

/// `etl.loads`: `loads` writes `sales:orders` per region.
fn loads_plan() -> PlanSpec {
    let mut plan = plan_of(vec![writer("loads")]);
    output("loads", ORDERS, &mut plan);
    plan
}

/// `etl.report`: `report` reads `sales:orders` (input `orders`, the same
/// region) and writes `sales:report` per region.
fn report_plan() -> PlanSpec {
    let mut plan = plan_of(vec![writer("report")]);
    output("report", REPORT, &mut plan);
    plan.partitions.assets.insert(
        ORDERS.into(),
        AssetPartitionSpec {
            domain: REGIONS.into(),
            extent: ExtentSpec::default(),
        },
    );
    plan.partitions.ports.insert(
        "report".into(),
        TaskPorts {
            inputs: vec![InputPort {
                parameter: "orders".into(),
                asset: ORDERS.into(),
                mapping: None,
                missing: Missing::Fail,
                from: None,
            }],
            outputs: BTreeMap::new(),
            consumes: Vec::new(),
        },
    );
    plan
}

fn trigger(name: &str, flow: &str, when: Json) -> DesiredAutomation {
    DesiredAutomation {
        kind: AutomationKind::Condition,
        name: name.into(),
        flow: flow.into(),
        values: vec![
            value("flow", json!(flow)),
            value("when", when),
            value("every", json!("1s")),
        ],
        calendar: CalendarSource {
            zone: "UTC".into(),
            tzif: None,
            start_utc: 0,
            end_utc: 1,
        },
    }
}

fn desired(triggers: Vec<DesiredAutomation>, flows: Vec<(&str, PlanSpec)>) -> Desired {
    let mut want = Desired {
        project: "sales".into(),
        target: "prod".into(),
        namespace: "deployment".into(),
        flows: flows
            .into_iter()
            .map(|(name, plan)| DesiredFlow {
                name: name.into(),
                plan,
                values: vec![value("file", json!(format!("flows/{name}.py")))],
            })
            .collect(),
        policy: PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: Vec::new(),
        warnings: Vec::new(),
        on_missing: OnMissing::Warn,
        take_ownership: false,
        automations: triggers,
        automation_on_missing: OnMissing::Retire,
        partitions: Default::default(),
    };
    want.partitions.domains = vec![DesiredDomain {
        name: REGIONS.into(),
        values: vec![value("kind", json!("static")), value("keys", json!(KEYS))],
        calendar: None,
    }];
    want
}

fn flows() -> Vec<(&'static str, PlanSpec)> {
    vec![(LOADS, loads_plan()), (REPORT_FLOW, report_plan())]
}

/// The flows and `triggers` applied, on a frozen clock.
fn start<B: Backend>(h: &mut Harness<B>, triggers: Vec<DesiredAutomation>) -> E<B> {
    let mut e = h.engine();
    let now = e.now_ms().unwrap();
    h.controls.freeze_clock(now + SLACK);
    let planned = e.plan_project(&desired(triggers, flows())).unwrap();
    e.apply_project(&planned.document, None, None).unwrap();
    e
}

fn requests<S: Store>(e: &mut Engine<S>, name: &str) -> Vec<AutomationRequestRow> {
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    tx.load_requests(name, None, 256).unwrap()
}

fn explanation<S: Store>(e: &mut Engine<S>, name: &str) -> Json {
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    let rows = tx.load_evaluations(name, None, 256).unwrap();
    serde_json::from_str(&rows.last().unwrap().explanation).unwrap()
}

/// The regions each request of `name` selects, in key order of the
/// requests.
fn selected<S: Store>(e: &mut Engine<S>, name: &str) -> Vec<Json> {
    requests(e, name)
        .iter()
        .map(|row| {
            let context: Json = serde_json::from_str(&row.context).unwrap();
            context["partitions"][REGIONS]["keys"].clone()
        })
        .collect()
}

fn sorted_keys(selections: Vec<Json>) -> Vec<String> {
    let mut keys: Vec<String> = selections
        .iter()
        .flat_map(|keys| keys.as_array().unwrap().clone())
        .map(|key| key.as_str().unwrap().to_owned())
        .collect();
    keys.sort();
    keys
}

fn evaluate<S: Store>(e: &mut Engine<S>) -> Evaluated {
    e.evaluate_automations(16).unwrap()
}

/// A run of `etl.loads` selecting `keys`.
fn load<S: Store>(e: &mut Engine<S>, run: &str, keys: &[&str]) {
    let context =
        plan::context_document(&json!({"partitions": {REGIONS: {"keys": keys}}})).unwrap();
    e.submit_flow(LOADS, &RunRequest::with_context(Some(run.into()), context))
        .unwrap();
}

/// Run every claimable task: each writes a value of every slice its run
/// selects, but a slice in `empty` is accepted empty and a run selecting
/// a slice in `fails` fails.
fn work<S: Store>(e: &mut Engine<S>, worker: &str, empty: &[&str], fails: &[&str]) {
    let mut n = 0;
    loop {
        drain(e);
        let Some(next) = e.claim(worker, &Selector::default(), LEASE).unwrap() else {
            break;
        };
        n += 1;
        let run = next.invocation.id.run.clone();
        let summary = e.run_summary(&run).unwrap().unwrap();
        let context: Json = serde_json::from_str(summary.run.context.as_deref().unwrap()).unwrap();
        let keys: Vec<String> = context["partitions"][REGIONS]["keys"]
            .as_array()
            .unwrap()
            .iter()
            .map(|key| key.as_str().unwrap().to_owned())
            .collect();
        let commit = format!("c{n}{}", &blob_digest(run.as_bytes())[7..19]);
        if keys.iter().any(|key| fails.contains(&key.as_str())) {
            e.complete(&fail(&next, &commit, "boom")).unwrap();
            continue;
        }
        let mut envelope = succeed(&next, &commit);
        envelope.outputs = keys
            .iter()
            .filter(|key| !empty.contains(&key.as_str()))
            .map(|key| Output::inline(&format!("asset.0@{key}"), &codec(), *b"[1]"))
            .collect();
        envelope.empty = keys
            .iter()
            .filter(|key| empty.contains(&key.as_str()))
            .map(|key| format!("asset.0@{key}"))
            .collect();
        e.complete(&envelope).unwrap();
    }
    drain(e);
}

/// `refresh` targets `etl.report`: true for the regions whose upstream
/// slices are all materialized and whose report is missing or stale.
fn refresh() -> DesiredAutomation {
    trigger(
        "refresh",
        REPORT_FLOW,
        json!({"all": [
            {"deps": REPORT, "all": "materialized", "partitions": "all"},
            {"any": [
                {"asset": REPORT, "is": "missing"},
                {"asset": REPORT, "is": "stale"},
            ]},
        ]}),
    )
}

fn missing_and_stale<B: Backend>(h: &mut Harness<B>) {
    let mut e = start(h, vec![refresh()]);
    let worker = e.register_worker("worker", "host").unwrap();
    // Nothing materialized: every region is false, with its reason.
    assert_eq!(evaluate(&mut e).requested, 0);
    let explained = explanation(&mut e, "refresh");
    let slices = &explained["slices"];
    assert_eq!(slices["domain"], REGIONS);
    assert_eq!(slices["candidates"], 3);
    assert_eq!(slices["counts"], json!({"false": 3}));
    assert_eq!(slices["reasons"]["false"]["no_materialization"], 3);
    let tree = &slices["false"][0]["tree"];
    assert_eq!(slices["false"][0]["partition"], "eu");
    assert_eq!(tree["all"][0]["read"][0]["input"], format!("{ORDERS}@eu"));

    // The upstream slices of eu and fr are materialized: exactly those two
    // regions are requested, one run each.
    load(&mut e, "l1", &["eu", "fr"]);
    work(&mut e, &worker, &[], &[]);
    h.controls.advance(1_000);
    assert_eq!(evaluate(&mut e).requested, 2);
    assert_eq!(sorted_keys(selected(&mut e, "refresh")), ["eu", "fr"]);
    assert!(
        requests(&mut e, "refresh")
            .iter()
            .all(|row| row.key.len() == 64)
    );
    let slices = explanation(&mut e, "refresh")["slices"].clone();
    assert_eq!(slices["counts"], json!({"false": 1, "true": 2}));
    // A second evaluator of the same cut, and a later evaluation while the
    // requests are open, add nothing: each region is suppressed.
    let mut other = h.engine();
    h.controls.advance(1_000);
    assert_eq!(evaluate(&mut other).requested, 0);
    h.controls.advance(1_000);
    let again = evaluate(&mut e);
    assert_eq!(again.requested, 0);
    let explained = explanation(&mut e, "refresh");
    assert_eq!(explained["suppressed"], "in_flight");
    assert_eq!(explained["slices"]["suppressed"], json!(["eu", "fr"]));

    // Dispatched: each run pins its region; fr's report is accepted empty.
    assert_eq!(e.dispatch_requests(16).unwrap().dispatched, 2);
    for row in requests(&mut e, "refresh") {
        let run = row.run.clone().unwrap();
        let mut tx = e.store_mut().begin(Intent::Read).unwrap();
        let pins = tx.load_run_partitions(&run).unwrap();
        assert_eq!(pins.len(), 1);
        assert_eq!(pins[0].domain, REGIONS);
    }
    work(&mut e, &worker, &["fr"], &[]);
    h.controls.advance(1_000);
    // eu is current and fr empty, which is not missing: nothing more.
    assert_eq!(evaluate(&mut e).requested, 0);
    let slices = explanation(&mut e, "refresh")["slices"].clone();
    assert_eq!(slices["counts"], json!({"false": 3}));
    let reasons = &slices["reasons"]["false"];
    assert_eq!(reasons["empty"], 1, "{slices}");
    assert_eq!(reasons["no_materialization"], 1, "{slices}");
    assert_eq!(reasons["materialized"], 1, "{slices}");

    // The upstream slice eu is rerun: the report of eu is stale and is
    // requested again, alone.
    h.controls.advance(1_000);
    load(&mut e, "l2", &["eu"]);
    work(&mut e, &worker, &[], &[]);
    h.controls.advance(1_000);
    assert_eq!(evaluate(&mut e).requested, 1);
    let mut selections = selected(&mut e, "refresh");
    selections.sort_by_key(|keys| keys.to_string());
    assert_eq!(sorted_keys(selections), ["eu", "eu", "fr"]);
    let slices = explanation(&mut e, "refresh")["slices"].clone();
    let stale = &slices["true"][0]["tree"]["all"][1]["any"][1];
    assert_eq!(
        (stale["reason"].clone(), stale["changed"].clone()),
        (json!("stale"), json!([format!("{ORDERS}@eu")]))
    );
    e.dispatch_requests(16).unwrap();
    work(&mut e, &worker, &[], &[]);

    // us: its report's run fails; the same evidence never requests again.
    h.controls.advance(1_000);
    load(&mut e, "l3", &["us"]);
    work(&mut e, &worker, &[], &[]);
    h.controls.advance(1_000);
    assert_eq!(evaluate(&mut e).requested, 1);
    e.dispatch_requests(16).unwrap();
    work(&mut e, &worker, &[], &["us"]);
    for _ in 0..2 {
        h.controls.advance(1_000);
        assert_eq!(evaluate(&mut e).requested, 0);
    }
    let slices = explanation(&mut e, "refresh")["slices"].clone();
    assert_eq!(slices["recorded"], json!(["us"]));
    assert_eq!(requests(&mut e, "refresh").len(), 4);
}

fn updated_and_in_progress<B: Backend>(h: &mut Harness<B>) {
    let changed = trigger(
        "changed",
        REPORT_FLOW,
        json!({"asset": ORDERS, "is": "updated", "partitions": "all"}),
    );
    let busy = trigger(
        "busy",
        REPORT_FLOW,
        json!({"asset": ORDERS, "is": "in-progress", "partitions": {"keys": ["eu", "us"]}}),
    );
    // fx:rates is no partitioned asset: whether it is stale is unknown.
    let mixed = trigger(
        "mixed",
        REPORT_FLOW,
        json!({"all": [
            {"asset": ORDERS, "is": "materialized", "partitions": "all"},
            {"asset": "fx:rates", "is": "stale"},
        ]}),
    );
    let mut e = start(h, vec![changed, busy, mixed]);
    let worker = e.register_worker("worker", "host").unwrap();
    // A run of loads at eu is unfinished: eu is in progress, not updated.
    load(&mut e, "l1", &["eu"]);
    h.controls.advance(1_000);
    assert_eq!(evaluate(&mut e).requested, 1);
    assert_eq!(selected(&mut e, "busy"), [json!(["eu"])]);
    let slices = explanation(&mut e, "busy")["slices"].clone();
    assert_eq!(slices["candidates"], 2);
    assert_eq!(slices["reasons"]["true"]["in_progress"], 1);
    assert_eq!(slices["reasons"]["false"]["missing"], 1);
    assert!(requests(&mut e, "changed").is_empty());
    assert_eq!(
        explanation(&mut e, "changed")["slices"]["reasons"]["false"]["no_materialization"],
        3
    );

    // Its record accepted after the trigger's start is an update: once.
    work(&mut e, &worker, &[], &[]);
    h.controls.advance(1_000);
    assert_eq!(evaluate(&mut e).requested, 1);
    // An unknown leaf leaves its slice unknown, with the reason.
    let slices = explanation(&mut e, "mixed")["slices"].clone();
    assert_eq!(
        slices["counts"],
        json!({"false": 2, "unknown": 1}),
        "{slices}"
    );
    assert_eq!(slices["unknown"][0]["partition"], "eu");
    assert_eq!(
        slices["reasons"]["unknown"]["not_partitioned"], 1,
        "{slices}"
    );
    assert!(requests(&mut e, "mixed").is_empty());
    assert_eq!(selected(&mut e, "changed"), [json!(["eu"])]);
    h.controls.advance(1_000);
    assert_eq!(evaluate(&mut e).requested, 0);
    assert_eq!(
        explanation(&mut e, "changed")["slices"]["suppressed"],
        json!(["eu"])
    );
    e.dispatch_requests(16).unwrap();
    work(&mut e, &worker, &[], &[]);
    h.controls.advance(1_000);
    assert_eq!(evaluate(&mut e).requested, 0);
    assert_eq!(
        explanation(&mut e, "changed")["slices"]["recorded"],
        json!(["eu"])
    );
    // A newer record of eu is a new update.
    load(&mut e, "l2", &["eu", "fr"]);
    work(&mut e, &worker, &[], &[]);
    h.controls.advance(1_000);
    assert_eq!(evaluate(&mut e).requested, 2);
    assert_eq!(sorted_keys(selected(&mut e, "changed")), ["eu", "eu", "fr"]);
}

/// A UTC daily domain: without `partitions:` the one candidate is the
/// latest closed day, which is requested once.
fn latest_by_default<B: Backend>(h: &mut Harness<B>) {
    const DAY: i64 = 86_400_000;
    let mut e = h.engine();
    let now = e.now_ms().unwrap().max(super::project_schedules::NOW);
    let t0 = (now / DAY + 2) * DAY + 8 * 3_600_000;
    h.controls.freeze_clock(t0);
    let mut plan = plan_of(vec![writer("loads")]);
    let days = DomainSpec::Time(flow_core::slices::TimeSpec::new(
        flow_core::slices::Grain::Day,
        "UTC",
    ));
    bind("loads", ORDERS, "days", days, &mut plan);
    let mut want = desired(
        vec![trigger(
            "daily",
            LOADS,
            json!({"asset": ORDERS, "is": "missing"}),
        )],
        vec![(LOADS, plan)],
    );
    let horizon = super::project_schedules::HORIZON;
    want.partitions.domains = vec![DesiredDomain {
        name: "days".into(),
        values: vec![
            value("kind", json!("time")),
            value("grain", json!("day")),
            value("timezone", json!("UTC")),
        ],
        calendar: Some(CalendarSource {
            zone: "UTC".into(),
            tzif: None,
            start_utc: horizon.0,
            end_utc: horizon.1,
        }),
    }];
    let planned = e.plan_project(&want).unwrap();
    e.apply_project(&planned.document, None, None).unwrap();
    h.controls.advance(1_000);
    assert_eq!(evaluate(&mut e).requested, 1);
    let yesterday = flow_core::slices::key::format_date(t0.div_euclid(DAY) - 1).unwrap();
    let row = &requests(&mut e, "daily")[0];
    let context: Json = serde_json::from_str(&row.context).unwrap();
    assert_eq!(
        context["partitions"],
        json!({"days": {"keys": [yesterday]}})
    );
    let slices = explanation(&mut e, "daily")["slices"].clone();
    assert_eq!(
        (slices["scope"].clone(), slices["candidates"].clone()),
        (json!("latest"), json!(1))
    );
    e.dispatch_requests(16).unwrap();
    let run = requests(&mut e, "daily")[0].run.clone().unwrap();
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    let pins = tx.load_run_partitions(&run).unwrap();
    assert_eq!(pins[0].domain, "days");
}

fn plan_refusals<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let code = |e: &mut E<B>, flow: &str, when: Json| match e
        .plan_project(&desired(vec![trigger("t", flow, when.clone())], flows()))
    {
        Err(Error::Invalid(found)) => (found[0].code, found[0].message.clone()),
        Err(other) => panic!("{when}: expected a refusal, got {other:?}"),
        Ok(_) => panic!("{when}: expected a refusal, it planned"),
    };
    let cases = [
        // A static domain names its candidates.
        (
            REPORT_FLOW,
            json!({"asset": REPORT, "is": "missing"}),
            "name the slices to evaluate",
        ),
        // The trigger's flow does not write the domain's slices.
        (
            LOADS,
            json!({"all": [
                {"asset": REPORT, "is": "missing", "partitions": "all"},
                {"deps": REPORT, "any": "missing"},
            ]}),
            "no task of flow etl.loads materializes",
        ),
        // A run-scoped trigger reads whole assets.
        (
            REPORT_FLOW,
            json!({"all": [{"run": LOADS, "is": "succeeded"}, {"asset": ORDERS, "is": "missing"}]}),
            "run-scoped",
        ),
    ];
    for (flow, when, why) in cases {
        let (found, message) = code(&mut e, flow, when.clone());
        assert_eq!(found, CONDITION_INVALID, "{when}");
        assert!(message.contains(why), "{when}: {message}");
    }
    assert!(
        e.plan_project(&desired(vec![refresh()], flows())).is_ok(),
        "the refresh trigger plans"
    );
}
