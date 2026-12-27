//! Schedules as project resources (PC-11, AU-04), on every backend: the
//! plan pins the timezone, apply writes the automation row with its initial
//! cursor and due time, removal retires, declaring again reactivates,
//! `paused` and `protect` are managed, ownership and target conflicts are
//! refused, and a plan is stale once a schedule changed.

use super::*;
use crate::eligibility::PolicySpec;
use crate::project::{CalendarSource, Desired, DesiredAutomation, DesiredFlow, OnMissing, Value};
use serde_json::{Value as Json, json};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "a_schedule_is_planned_with_a_pinned_calendar_and_applied_due_now",
            create,
        ),
        (
            "a_schedule_update_keeps_its_cursor_and_paused_is_managed_only_when_set",
            update_and_pause,
        ),
        (
            "a_removed_schedule_is_retired_and_declaring_it_again_moves_its_cursor_forward",
            retire_and_reactivate,
        ),
        (
            "schedule_targets_names_and_owners_are_checked_at_plan",
            refusals,
        ),
    ]
}

pub(super) const NOW: i64 = 1_800_000_000_000;
/// 2025-01-01 and 2040-01-01, the horizon a 2027 plan pins.
pub(super) const HORIZON: (i64, i64) = (1_735_689_600, 2_208_988_800);
const NEW_YORK: &[u8] =
    include_bytes!("../../../../tests/fixtures/calendar/monthly/America_New_York.tzif");

pub(super) fn value(path: &str, value: Json) -> Value {
    Value {
        path: path.into(),
        value,
        origin: "explicit".into(),
        source: "rflow_project.yml:9".into(),
    }
}

pub(super) fn schedule(name: &str, flow: &str, zone: &str, extra: Vec<Value>) -> DesiredAutomation {
    let mut values = vec![
        value("flow", json!(flow)),
        value("cron", json!("0 2 * * *")),
        value("timezone", json!(zone)),
        value("catchup.mode", json!("latest")),
        value("max-backlog", json!(16)),
        value("protect", json!(false)),
        value("paused", Json::Null),
        value("start", Json::Null),
    ];
    for item in extra {
        values.retain(|existing| existing.path != item.path);
        values.push(item);
    }
    DesiredAutomation {
        kind: AutomationKind::Schedule,
        name: name.into(),
        flow: flow.into(),
        values,
        calendar: CalendarSource {
            zone: zone.into(),
            tzif: (zone != "UTC").then(|| NEW_YORK.to_vec()),
            start_utc: HORIZON.0,
            end_utc: HORIZON.1,
        },
    }
}

pub(super) fn desired(
    project: &str,
    flows: &[&str],
    automations: Vec<DesiredAutomation>,
) -> Desired {
    Desired {
        project: project.into(),
        target: "prod".into(),
        namespace: "deployment".into(),
        flows: flows
            .iter()
            .map(|name| DesiredFlow {
                name: (*name).into(),
                plan: plan_of(vec![task("a")]),
                values: vec![value("file", json!(format!("flows/{name}.py")))],
            })
            .collect(),
        policy: PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: Vec::new(),
        warnings: Vec::new(),
        on_missing: OnMissing::Warn,
        take_ownership: false,
        automations,
        automation_on_missing: OnMissing::Retire,
        partitions: Default::default(),
    }
}

pub(super) fn document(bytes: &[u8]) -> Json {
    serde_json::from_slice(bytes).unwrap()
}

fn code<T: std::fmt::Debug>(result: Result<T>) -> &'static str {
    match result {
        Err(Error::Invalid(found)) => found[0].code,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

fn action<'a>(plan: &'a Json, kind: &str, name: &str) -> &'a Json {
    plan["actions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["kind"] == kind && a["name"] == name)
        .unwrap_or_else(|| panic!("no action for {kind} {name}"))
}

fn apply<S: Store>(e: &mut Engine<S>, want: &Desired) -> Json {
    let plan = e.plan_project(want).unwrap();
    e.apply_project(&plan.document, None, None).unwrap();
    document(&plan.document)
}

fn row<S: Store>(e: &mut Engine<S>, name: &str) -> AutomationRow {
    e.show_automation(name, None, 10).unwrap().unwrap().row
}

fn calendar(plan: &Json, name: &str) -> Json {
    action(plan, "schedule", name)["values"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["path"] == "calendar")
        .cloned()
        .unwrap()
}

fn create<B: Backend>(h: &mut Harness<B>) {
    h.controls.freeze_clock(NOW);
    let mut e = h.engine();
    let want = desired(
        "sales",
        &["orders"],
        vec![
            schedule("nightly", "orders", "America/New_York", vec![]),
            schedule(
                "hourly",
                "orders",
                "UTC",
                vec![value("start", json!("2027-01-01T00:00:00Z"))],
            ),
        ],
    );
    let planned = e.plan_project(&want).unwrap();
    let plan = document(&planned.document);
    assert_eq!(
        planned.changes, 4,
        "the flow, the routing policy and two schedules"
    );
    assert_eq!(action(&plan, "schedule", "nightly")["action"], "create");
    // The table is compiled from the TZif bytes: EST and EDT over the
    // horizon, contiguous, with the bytes' digest as provenance.
    let pinned = calendar(&plan, "nightly");
    assert_eq!(pinned["origin"], "derived");
    assert!(
        pinned["source"]
            .as_str()
            .unwrap()
            .starts_with("tzif:sha256:")
    );
    let intervals = pinned["value"]["intervals"].as_array().unwrap();
    assert_eq!(intervals.len(), 31, "{intervals:?}");
    assert_eq!(intervals[0][0], json!(HORIZON.0));
    assert_eq!(intervals.last().unwrap()[1], json!(HORIZON.1));
    assert!(intervals.windows(2).all(|pair| pair[0][1] == pair[1][0]));
    assert!(
        intervals
            .iter()
            .all(|i| i[2] == json!(-18_000) || i[2] == json!(-14_400))
    );
    let utc = calendar(&plan, "hourly");
    assert_eq!(utc["source"], "builtin");
    assert_eq!(
        utc["value"]["intervals"],
        json!([[HORIZON.0, HORIZON.1, 0]])
    );

    e.apply_project(&planned.document, None, None).unwrap();
    let nightly = row(&mut e, "nightly");
    assert_eq!(
        (
            nightly.kind,
            nightly.flow.as_deref(),
            nightly.state,
            nightly.managed_by.as_str()
        ),
        (
            AutomationKind::Schedule,
            Some("orders"),
            AutomationState::Active,
            "project:sales"
        )
    );
    assert_eq!(nightly.cursor, Some(NOW.to_string()));
    assert_eq!(
        (nightly.revision, nightly.evaluation, nightly.due_at_ms),
        (0, 0, Some(NOW))
    );
    let stored = crate::project::stored_values(&nightly.document).unwrap();
    assert!(stored.iter().any(|v| v.path == "calendar"));
    // An explicit start moves the first tick back to it.
    let hourly = row(&mut e, "hourly");
    assert_eq!(hourly.cursor, Some((1_798_761_600_000i64 - 1).to_string()));
    let listed = e
        .list_automations(AutomationKind::Schedule, None, 10)
        .unwrap();
    assert_eq!(
        listed.iter().map(|r| r.name.as_str()).collect::<Vec<_>>(),
        ["hourly", "nightly"]
    );

    // Nothing changed: no action. A host without the zone's data keeps the
    // stored pin of the same zone and horizon.
    assert_eq!(e.plan_project(&want).unwrap().changes, 0);
    let mut bare = want.clone();
    bare.automations[0].calendar.tzif = None;
    assert_eq!(e.plan_project(&bare).unwrap().changes, 0);
    bare.automations[0].calendar.end_utc += 1;
    assert_eq!(code(e.plan_project(&bare)), "AUTOMATION_TIMEZONE");
    let mut broken = want.clone();
    broken.automations[0].calendar.tzif = Some(b"TZif-not".to_vec());
    assert_eq!(code(e.plan_project(&broken)), "AUTOMATION_TIMEZONE");

    // A plan computed before another apply changed a schedule is stale.
    let mut later = want.clone();
    later.automations[1] = schedule(
        "hourly",
        "orders",
        "UTC",
        vec![
            value("max-backlog", json!(4)),
            value("start", json!("2027-01-01T00:00:00Z")),
        ],
    );
    let stale = e.plan_project(&later).unwrap();
    let mut other = want.clone();
    other.automations[0] = schedule(
        "nightly",
        "orders",
        "America/New_York",
        vec![value("cron", json!("0 3 * * *"))],
    );
    apply(&mut e, &other);
    assert_eq!(
        code(e.apply_project(&stale.document, None, None)),
        "PROJECT_PLAN_STALE"
    );
}

fn update_and_pause<B: Backend>(h: &mut Harness<B>) {
    h.controls.freeze_clock(NOW);
    let mut e = h.engine();
    let base = |extra: Vec<Value>| {
        desired(
            "sales",
            &["orders"],
            vec![schedule("nightly", "orders", "America/New_York", extra)],
        )
    };
    apply(&mut e, &base(vec![]));
    // An evaluation moves the cursor (as AU-02's evaluator does); a plan
    // never compares it.
    let mut evaluated = row(&mut e, "nightly");
    evaluated.cursor = Some((NOW + 5).to_string());
    evaluated.revision = 1;
    evaluated.due_at_ms = Some(NOW + 3_600_000);
    let mut store = h.connect();
    let mut tx = store.begin(Intent::Write).unwrap();
    tx.apply(vec![Mutation::UpdateAutomation {
        expect_revision: 0,
        expect_evaluation: 0,
        row: evaluated,
    }])
    .unwrap();
    assert!(matches!(tx.commit().unwrap(), CommitOutcome::Committed));
    assert_eq!(e.plan_project(&base(vec![])).unwrap().changes, 0);

    h.controls.advance(1_000);
    let changed = apply(&mut e, &base(vec![value("cron", json!("30 4 * * 1-5"))]));
    let entry = action(&changed, "schedule", "nightly");
    assert_eq!(entry["action"], "update");
    assert_eq!(entry["state"], "active");
    let cron = entry["values"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["path"] == "cron")
        .unwrap();
    assert_eq!(
        (&cron["before"], &cron["after"]),
        (&json!("0 2 * * *"), &json!("30 4 * * 1-5"))
    );
    let updated = row(&mut e, "nightly");
    assert_eq!(updated.cursor, Some((NOW + 5).to_string()));
    assert_eq!(updated.revision, 1);
    assert_eq!(
        updated.due_at_ms,
        Some(NOW + 1_000),
        "re-evaluated under the new definition"
    );

    // `paused: true` pauses; leaving it unset afterwards keeps the state.
    let paused = base(vec![
        value("cron", json!("30 4 * * 1-5")),
        value("paused", json!(true)),
    ]);
    apply(&mut e, &paused);
    let row_paused = row(&mut e, "nightly");
    assert_eq!(
        (
            row_paused.state,
            row_paused.due_at_ms,
            row_paused.paused_at_ms
        ),
        (AutomationState::Paused, None, Some(NOW + 1_000))
    );
    let unset = base(vec![value("cron", json!("30 4 * * 1-5"))]);
    let plan = apply(&mut e, &unset);
    assert_eq!(action(&plan, "schedule", "nightly")["state"], "paused");
    assert_eq!(row(&mut e, "nightly").state, AutomationState::Paused);
    // An unmanaged paused schedule is no pending change.
    assert_eq!(e.plan_project(&unset).unwrap().changes, 0);
    // `paused: false` resumes; a managed state an operator changed is drift
    // (AU-04 operations).
    let resumed = base(vec![
        value("cron", json!("30 4 * * 1-5")),
        value("paused", json!(false)),
    ]);
    apply(&mut e, &resumed);
    let active = row(&mut e, "nightly");
    assert_eq!(
        (active.state, active.due_at_ms),
        (AutomationState::Active, Some(NOW + 1_000))
    );
    let mut store = h.connect();
    let mut tx = store.begin(Intent::Write).unwrap();
    let mut operator = active.clone();
    operator.state = AutomationState::Paused;
    operator.due_at_ms = None;
    tx.apply(vec![Mutation::UpdateAutomation {
        expect_revision: active.revision,
        expect_evaluation: active.evaluation,
        row: operator,
    }])
    .unwrap();
    assert!(matches!(tx.commit().unwrap(), CommitOutcome::Committed));
    let planned = document(&e.plan_project(&resumed).unwrap().document);
    assert_eq!(action(&planned, "schedule", "nightly")["action"], "drifted");
}

fn retire_and_reactivate<B: Backend>(h: &mut Harness<B>) {
    h.controls.freeze_clock(NOW);
    let mut e = h.engine();
    let both = desired(
        "sales",
        &["orders"],
        vec![
            schedule("nightly", "orders", "America/New_York", vec![]),
            schedule(
                "guarded",
                "orders",
                "UTC",
                vec![value("protect", json!(true))],
            ),
        ],
    );
    apply(&mut e, &both);
    let only_guarded = desired("sales", &["orders"], vec![both.automations[1].clone()]);
    // Removed: retired by default, with its open requests.
    let planned = e.plan_project(&only_guarded).unwrap();
    let plan = document(&planned.document);
    let entry = action(&plan, "schedule", "nightly");
    assert_eq!(
        (&entry["action"], &entry["open_requests"], &entry["state"]),
        (&json!("retire"), &json!(0), &json!("active"))
    );
    assert_eq!(entry["before"], entry["after"]);
    // `on-missing: warn` keeps it.
    let mut warn = only_guarded.clone();
    warn.automation_on_missing = OnMissing::Warn;
    let warned = document(&e.plan_project(&warn).unwrap().document);
    assert_eq!(
        warned["warnings"],
        json!([{"code": "AUTOMATION_MISSING", "kind": "schedule", "name": "nightly",
                "open_requests": 0}])
    );
    e.apply_project(&planned.document, None, None).unwrap();
    let retired = row(&mut e, "nightly");
    assert_eq!(
        (retired.state, retired.due_at_ms),
        (AutomationState::Retired, None)
    );
    assert_eq!(retired.cursor, Some(NOW.to_string()));
    assert_eq!(e.plan_project(&only_guarded).unwrap().changes, 0);

    // A protected schedule fails the plan that would retire it.
    let none = desired("sales", &["orders"], vec![]);
    assert_eq!(code(e.plan_project(&none)), "AUTOMATION_PROTECTED");

    // Declared again: reactivated from now, never catching up.
    h.controls.advance(86_400_000);
    let back = apply(&mut e, &both);
    assert_eq!(action(&back, "schedule", "nightly")["action"], "reactivate");
    let active = row(&mut e, "nightly");
    assert_eq!(active.state, AutomationState::Active);
    assert_eq!(active.cursor, Some((NOW + 86_400_000).to_string()));
    assert_eq!(
        (active.revision, active.due_at_ms),
        (1, Some(NOW + 86_400_000))
    );

    // A flow retired by a plan lists the automations that target it. Its
    // schedules are no longer declarable without it, so they retire too.
    let mut unprotected = both.clone();
    unprotected.automations[1] = schedule("guarded", "orders", "UTC", vec![]);
    apply(&mut e, &unprotected);
    let mut gone = desired("sales", &[], vec![]);
    gone.on_missing = OnMissing::Retire;
    let plan = document(&e.plan_project(&gone).unwrap().document);
    let flow = action(&plan, "flow", "orders");
    assert_eq!(flow["action"], "retire");
    let named: Vec<&str> = flow["automations"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| a["name"].as_str().unwrap())
        .collect();
    assert_eq!(named, ["guarded", "nightly"]);
    assert_eq!(action(&plan, "schedule", "guarded")["action"], "retire");
}

fn refusals<B: Backend>(h: &mut Harness<B>) {
    h.controls.freeze_clock(NOW);
    let mut e = h.engine();
    let missing = desired(
        "sales",
        &["orders"],
        vec![schedule("nightly", "load", "UTC", vec![])],
    );
    assert_eq!(code(e.plan_project(&missing)), "AUTOMATION_TARGET_MISSING");
    let want = desired(
        "sales",
        &["orders", "load"],
        vec![schedule("nightly", "orders", "UTC", vec![])],
    );
    apply(&mut e, &want);
    // The target never changes.
    let moved = desired(
        "sales",
        &["orders", "load"],
        vec![schedule("nightly", "load", "UTC", vec![])],
    );
    assert_eq!(code(e.plan_project(&moved)), "AUTOMATION_CONFLICT");
    // Another project's schedule is refused, then adopted on request; the
    // cursor stays.
    let mut billing = desired(
        "billing",
        &["orders", "load"],
        vec![schedule(
            "nightly",
            "orders",
            "UTC",
            vec![value("max-backlog", json!(2))],
        )],
    );
    assert_eq!(code(e.plan_project(&billing)), "RESOURCE_OWNED_ELSEWHERE");
    billing.take_ownership = true;
    let adopted = apply(&mut e, &billing);
    let entry = action(&adopted, "schedule", "nightly");
    assert_eq!(
        (&entry["action"], &entry["managed_by"]),
        (&json!("adopt"), &json!("project:sales"))
    );
    let nightly = row(&mut e, "nightly");
    assert_eq!(nightly.managed_by, "project:billing");
    assert_eq!(nightly.cursor, Some(NOW.to_string()));
    // A backfill's name is not a schedule's.
    let pinned = e.project_status().unwrap().state.flows[1].revision.clone();
    let mut store = h.connect();
    let mut tx = store.begin(Intent::Write).unwrap();
    tx.apply(vec![Mutation::InsertAutomation(AutomationRow {
        name: "campaign".into(),
        kind: AutomationKind::Backfill,
        flow: Some("orders".into()),
        state: AutomationState::Active,
        digest: flow_model::identity::blob_digest(b"[]"),
        document: "[]".into(),
        managed_by: MANAGED_DIRECT.into(),
        changed_generation: 0,
        pinned_revision: Some(pinned),
        cursor: None,
        revision: 0,
        evaluation: 0,
        evaluation_run: None,
        due_at_ms: None,
        paused_at_ms: None,
        last_evaluated_at_ms: None,
        last_result: None,
        changed_at_ms: NOW,
    })])
    .unwrap();
    assert!(matches!(tx.commit().unwrap(), CommitOutcome::Committed));
    let mut clash = billing.clone();
    clash
        .automations
        .push(schedule("campaign", "orders", "UTC", vec![]));
    assert_eq!(code(e.plan_project(&clash)), "AUTOMATION_CONFLICT");
}
