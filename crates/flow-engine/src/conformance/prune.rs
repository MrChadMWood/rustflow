//! Prune, adoption and drift of project desired state (PC-12), on every
//! backend: retired flows finish their runs and refuse new ones, protected
//! flows fail the plan, hand-published policies are adopted or drifted, and
//! a retired flow keeps its active-run limit.

use super::protected::{asset, scoped};
use super::*;
use crate::eligibility::{GroupSpec, PolicySpec};
use crate::project::{Desired, DesiredFlow, DesiredResource, OnMissing, Value};
use serde_json::{Value as Json, json};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "a_pruned_flow_is_retired_its_runs_finish_and_new_runs_are_refused",
            retire,
        ),
        (
            "a_protected_flow_fails_a_plan_that_would_retire_it",
            protect,
        ),
        (
            "a_hand_published_policy_is_adopted_refused_or_drifted",
            adopt_and_drift,
        ),
        (
            "a_retired_flow_keeps_its_active_run_limit_for_its_runs",
            retired_limit,
        ),
    ]
}

fn value(path: &str, value: Json) -> Value {
    Value {
        path: path.into(),
        value,
        origin: "explicit".into(),
        source: "rflow_project.yml:7".into(),
    }
}

fn flow(name: &str, plan: PlanSpec, extra: Vec<Value>) -> DesiredFlow {
    let mut values = vec![value("file", json!(format!("flows/{name}.py")))];
    values.extend(extra);
    DesiredFlow {
        name: name.into(),
        plan,
        values,
    }
}

fn desired(project: &str, flows: Vec<DesiredFlow>, policy: PolicySpec) -> Desired {
    Desired {
        project: project.into(),
        target: "prod".into(),
        namespace: "deployment".into(),
        flows,
        policy,
        policy_values: Vec::new(),
        resources: vec![DesiredResource {
            kind: ResourceKind::RetentionPolicy,
            name: "runs".into(),
            values: vec![value("keep-for", json!("90d"))],
        }],
        warnings: Vec::new(),
        on_missing: OnMissing::Warn,
        take_ownership: false,
        automations: Vec::new(),
        automation_on_missing: crate::project::OnMissing::Retire,
        partitions: Default::default(),
    }
}

fn empty_policy() -> PolicySpec {
    PolicySpec::parse(b"{}").unwrap()
}

fn policy(group: &str, task: &str) -> PolicySpec {
    let mut spec = empty_policy();
    spec.groups.insert(
        group.into(),
        GroupSpec {
            tasks: [task.to_owned()].into(),
            children: Default::default(),
        },
    );
    spec
}

fn document(bytes: &[u8]) -> Json {
    serde_json::from_slice(bytes).unwrap()
}

fn code<T: std::fmt::Debug>(result: Result<T>) -> &'static str {
    match result {
        Err(Error::Invalid(found)) => found[0].code,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

/// `(kind, name, action)` of every action that is not `none`.
fn changed(plan: &Json) -> Vec<(String, String, String)> {
    plan["actions"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|a| a["action"] != "none")
        .map(|a| {
            (
                a["kind"].as_str().unwrap().to_owned(),
                a["name"].as_str().unwrap().to_owned(),
                a["action"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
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

fn flow_state<S: Store>(e: &mut Engine<S>, name: &str) -> (FlowState, String) {
    let status = e.project_status().unwrap();
    let row = status
        .state
        .flows
        .iter()
        .find(|row| row.name == name)
        .unwrap();
    (row.state, row.revision.clone())
}

fn finish<S: Store>(e: &mut Engine<S>, worker: &str, id: &InvocationId) {
    drain(e);
    let admission = admit(e, worker, id);
    let commit = format!("{}-{}", id.run, id.task);
    e.complete(&succeed(&admission, &commit)).unwrap();
    drain(e);
}

fn run_count<S: Store>(e: &mut Engine<S>) -> usize {
    e.runs(None, 256).unwrap().len()
}

fn export_plan() -> PlanSpec {
    plan_of(vec![scoped(
        "export",
        vec![asset("wh:orders", Some("d1"))],
        true,
    )])
}

fn retire<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let orders = flow("etl.orders", plan_of(vec![task("a"), task("b")]), vec![]);
    let export = flow("wh.export", export_plan(), vec![]);
    let want = desired("sales", vec![orders, export], empty_policy());
    apply(&mut e, &want);
    let open = e.submit_flow("etl.orders", &request("open")).unwrap();
    let held = e.submit_flow("wh.export", &request("held")).unwrap();
    // The export loses its lease: an open hold and an unresolved once
    // admission of the flow's run.
    let worker = e.register_worker("worker", "host").unwrap();
    let lost = id(&held, "export");
    admit(&mut e, &worker, &lost);
    h.controls.advance(i64::from(LEASE) + SLACK);
    assert_eq!(e.recover_expired(&lost).unwrap(), Recovery::Held);
    finish(&mut e, &worker, &id(&open, "a"));

    // Without pruning a missing flow is ignored or warned about.
    let mut gone = desired("sales", Vec::new(), empty_policy());
    gone.on_missing = OnMissing::Ignore;
    let ignored = document(&e.plan_project(&gone).unwrap().document);
    assert_eq!(ignored["warnings"], json!([]));
    assert_eq!(changed(&ignored), []);
    gone.on_missing = OnMissing::Warn;
    let warned = document(&e.plan_project(&gone).unwrap().document);
    assert_eq!(
        warned["warnings"],
        json!([
            {"code": "FLOW_MISSING", "flow": "etl.orders", "unfinished_runs": 1},
            {"code": "FLOW_MISSING", "flow": "wh.export", "unfinished_runs": 1},
        ])
    );
    assert_eq!(changed(&warned), []);

    // Pruning retires both and counts what each still has.
    gone.on_missing = OnMissing::Retire;
    let planned = e.plan_project(&gone).unwrap();
    let pruned = document(&planned.document);
    assert_eq!(pruned["warnings"], json!([]));
    assert_eq!(planned.changes, 2);
    let counts = |name: &str| {
        let entry = action(&pruned, "flow", name);
        assert_eq!(entry["action"], "retire");
        assert_eq!(entry["before"], entry["after"], "retiring keeps the values");
        (
            entry["unfinished_runs"].as_i64().unwrap(),
            entry["open_holds"].as_i64().unwrap(),
            entry["once_admissions"].as_i64().unwrap(),
        )
    };
    assert_eq!(counts("etl.orders"), (1, 0, 0));
    assert_eq!(counts("wh.export"), (1, 1, 1));
    let (_, revision) = flow_state(&mut e, "etl.orders");
    let applied = e.apply_project(&planned.document, None, None).unwrap();
    assert_eq!((applied.changes, applied.replayed), (2, false));
    assert_eq!(
        flow_state(&mut e, "etl.orders"),
        (FlowState::Retired, revision.clone())
    );

    // New runs are refused, by name and as a run of the flow; nothing is
    // written. The admitted run replays and finishes on its revision.
    let runs = run_count(&mut e);
    assert_eq!(
        code(e.submit_flow("etl.orders", &request("new"))),
        "FLOW_RETIRED"
    );
    assert_eq!(
        code(e.submit_as(&plan_of(vec![task("a")]), &request("new"), "etl.orders")),
        "FLOW_RETIRED"
    );
    assert_eq!(run_count(&mut e), runs);
    let replay = e.submit_flow("etl.orders", &request("open")).unwrap();
    assert_eq!((replay.replayed, &replay.revision), (true, &revision));
    finish(&mut e, &worker, &id(&open, "b"));
    assert_eq!(state(&mut e, &id(&open, "b")), InvocationState::Succeeded);
    // Retiring resolved no hold.
    assert_eq!(e.holds(None, 10).unwrap().len(), 1);

    // A retired flow is not missing again; declaring it reactivates it.
    let again = e.plan_project(&gone).unwrap();
    assert_eq!(again.changes, 0);
    assert_eq!(document(&again.document)["warnings"], json!([]));
    let back = apply(&mut e, &want);
    assert_eq!(
        changed(&back),
        [
            ("flow".into(), "etl.orders".into(), "reactivate".into()),
            ("flow".into(), "wh.export".into(), "reactivate".into()),
        ]
    );
    assert_eq!(flow_state(&mut e, "etl.orders").0, FlowState::Active);
    assert!(e.submit_flow("etl.orders", &request("after")).is_ok());
}

fn protect<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let guarded = |protect: bool| {
        desired(
            "sales",
            vec![flow(
                "etl.orders",
                plan_of(vec![task("a")]),
                vec![value("protect", json!(protect))],
            )],
            empty_policy(),
        )
    };
    apply(&mut e, &guarded(true));
    let mut gone = desired("sales", Vec::new(), empty_policy());
    gone.on_missing = OnMissing::Retire;
    assert_eq!(code(e.plan_project(&gone)), "FLOW_PROTECTED");
    // Warning about it is allowed.
    gone.on_missing = OnMissing::Warn;
    let warned = document(&e.plan_project(&gone).unwrap().document);
    assert_eq!(warned["warnings"][0]["code"], "FLOW_MISSING");
    // Unprotected first, then pruned.
    let unprotected = apply(&mut e, &guarded(false));
    assert_eq!(
        changed(&unprotected),
        [("flow".into(), "etl.orders".into(), "update".into())]
    );
    gone.on_missing = OnMissing::Retire;
    let pruned = apply(&mut e, &gone);
    assert_eq!(
        changed(&pruned),
        [("flow".into(), "etl.orders".into(), "retire".into())]
    );
    assert_eq!(flow_state(&mut e, "etl.orders").0, FlowState::Retired);
}

fn adopt_and_drift<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let hand = policy("hand", "x");
    e.publish_policy(&hand, None).unwrap();
    let want = desired(
        "sales",
        vec![flow("etl.orders", plan_of(vec![task("a")]), vec![])],
        policy("load", "a"),
    );
    // A policy published before any project managed it is adopted.
    let adopted = apply(&mut e, &want);
    let entry = action(&adopted, "route_policy", "default");
    assert_eq!(
        (&entry["action"], &entry["managed_by"]),
        (&json!("adopt"), &json!("direct"))
    );
    let revision = entry["values"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["path"] == "revision")
        .unwrap();
    assert_eq!(revision["before"], json!(hand.revision()));
    assert_eq!(revision["after"], json!(want.policy.revision()));
    assert_eq!(e.policy().unwrap().unwrap().0.generation, 2);

    // Now the project manages it: a hand publication is refused, nothing
    // written; publishing the current policy again still replays.
    let other = policy("other", "y");
    assert_eq!(
        code(e.publish_policy(&other, None)),
        "RESOURCE_MANAGED_BY_PROJECT"
    );
    assert_eq!(e.policy().unwrap().unwrap().0.generation, 2);
    assert!(e.publish_policy(&want.policy, None).unwrap().replayed);
    assert_eq!(e.plan_project(&want).unwrap().changes, 0);

    // An override publishes; the next plan shows the policy drifted and
    // restores the project's.
    let published = e.publish_policy_overriding_project(&other, None).unwrap();
    assert_eq!(published.generation, 3);
    let planned = e.plan_project(&want).unwrap();
    assert_eq!(planned.changes, 1);
    let drifted = document(&planned.document);
    let entry = action(&drifted, "route_policy", "default");
    assert_eq!(entry["action"], "drifted");
    let revision = entry["values"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["path"] == "revision")
        .unwrap();
    assert_eq!(
        (&revision["before"], &revision["after"]),
        (&json!(other.revision()), &json!(want.policy.revision()))
    );
    let applied = e.apply_project(&planned.document, None, None).unwrap();
    assert_eq!(applied.policy_generation, 4);
    assert_eq!(
        e.policy().unwrap().unwrap().0.revision,
        want.policy.revision()
    );
    assert_eq!(e.plan_project(&want).unwrap().changes, 0);

    // Another project is refused, unless it takes ownership.
    let mut billing = want.clone();
    billing.project = "billing".into();
    assert_eq!(code(e.plan_project(&billing)), "RESOURCE_OWNED_ELSEWHERE");
    billing.take_ownership = true;
    let taken = apply(&mut e, &billing);
    let entry = action(&taken, "flow", "etl.orders");
    assert_eq!(
        (&entry["action"], &entry["managed_by"]),
        (&json!("adopt"), &json!("project:sales"))
    );
    let status = e.project_status().unwrap();
    assert!(
        status
            .state
            .flows
            .iter()
            .all(|row| row.managed_by == "project:billing")
    );
    assert!(
        status
            .state
            .resources
            .iter()
            .all(|row| row.managed_by == "project:billing")
    );
}

fn retired_limit<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let limited = |max: i64| {
        desired(
            "sales",
            vec![flow(
                "etl.orders",
                plan_of(vec![task("a")]),
                vec![
                    value("max-active-runs", json!(max)),
                    value("on-limit", json!("wait")),
                ],
            )],
            empty_policy(),
        )
    };
    apply(&mut e, &limited(1));
    let first = e.submit_flow("etl.orders", &request("first")).unwrap();
    let second = e.submit_flow("etl.orders", &request("second")).unwrap();
    let worker = e.register_worker("worker", "host").unwrap();
    drain(&mut e);
    let running = admit(&mut e, &worker, &id(&first, "a"));
    assert!(claim(&mut e, &worker, &id(&second, "a")).is_none());

    let mut gone = desired("sales", Vec::new(), empty_policy());
    gone.on_missing = OnMissing::Retire;
    let pruned = apply(&mut e, &gone);
    assert_eq!(action(&pruned, "flow", "etl.orders")["unfinished_runs"], 2);
    // The retired flow keeps its limit: the second run still waits, and a
    // new run is refused as retired, not admitted to wait.
    assert_eq!(
        e.run_limit("etl.orders").unwrap().map(|l| l.max_active),
        Some(1)
    );
    assert!(e.run_limit_view("second").unwrap().unwrap().waiting());
    assert!(claim(&mut e, &worker, &id(&second, "a")).is_none());
    assert_eq!(
        code(e.submit_flow("etl.orders", &request("third"))),
        "FLOW_RETIRED"
    );
    e.complete(&succeed(&running, "first-a")).unwrap();
    finish(&mut e, &worker, &id(&second, "a"));
    assert_eq!(state(&mut e, &id(&second, "a")), InvocationState::Succeeded);

    // Declared again with another limit: reactivated, and the plan shows
    // the limit's before and after.
    let back = document(&e.plan_project(&limited(2)).unwrap().document);
    let entry = action(&back, "flow", "etl.orders");
    assert_eq!(entry["action"], "reactivate");
    let limit = entry["values"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["path"] == "max-active-runs")
        .unwrap();
    assert_eq!((&limit["before"], &limit["after"]), (&json!(1), &json!(2)));
}
