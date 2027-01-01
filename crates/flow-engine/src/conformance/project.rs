//! Project desired state: plan, apply, stale and edited plans, replay,
//! ownership and registered-flow submission, on every backend.

use super::*;
use crate::eligibility::{GroupSpec, PolicySpec};
use crate::project::{Desired, DesiredFlow, DesiredResource, Value};
use serde_json::{Value as Json, json};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "a_project_plan_is_deterministic_and_applies_once_then_replays",
            apply_and_replay,
        ),
        (
            "a_project_plan_computed_before_another_write_is_stale",
            stale_plans,
        ),
        (
            "a_plan_for_a_new_target_applies_to_the_deployment_created_for_it",
            new_target_plans,
        ),
        (
            "an_edited_project_plan_is_refused_by_its_digest",
            edited_plan,
        ),
        (
            "a_resource_another_project_applied_is_refused",
            owned_elsewhere,
        ),
        (
            "a_registered_flow_run_keeps_its_revision_and_new_runs_use_the_newest",
            registered_flows,
        ),
    ]
}

fn value(path: &str, value: Json) -> Value {
    Value {
        path: path.into(),
        value,
        origin: "explicit".into(),
        source: "rflow.yaml:3".into(),
    }
}

fn flow(name: &str, tasks: &[&str]) -> DesiredFlow {
    DesiredFlow {
        name: name.into(),
        plan: plan_of(tasks.iter().map(|name| task(name)).collect()),
        values: vec![value("file", json!(format!("flows/{name}.py")))],
    }
}

fn desired(project: &str, keep_for: &str) -> Desired {
    Desired {
        project: project.into(),
        target: "prod".into(),
        namespace: "deployment".into(),
        flows: vec![flow("etl.orders", &["a", "b"])],
        policy: PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: vec![DesiredResource {
            kind: ResourceKind::RetentionPolicy,
            name: "runs".into(),
            values: vec![value("keep-for", json!(keep_for))],
        }],
        warnings: Vec::new(),
        on_missing: Default::default(),
        take_ownership: false,
        automations: Vec::new(),
        automation_on_missing: crate::project::OnMissing::Retire,
        partitions: Default::default(),
    }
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

fn counts<S: Store>(e: &mut Engine<S>) -> (usize, usize, i64) {
    let status = e.project_status().unwrap();
    (
        status.state.flows.len(),
        status.state.resources.len(),
        status.state.head.map_or(0, |head| head.generation),
    )
}

fn apply_and_replay<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let want = desired("sales", "90d");
    let plan = e.plan_project(&want).unwrap();
    assert_eq!(
        e.plan_project(&want).unwrap(),
        plan,
        "planning is deterministic"
    );
    let parsed = document(&plan.document);
    let actions: Vec<(&str, &str, &str)> = parsed["actions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| {
            (
                a["kind"].as_str().unwrap(),
                a["name"].as_str().unwrap(),
                a["action"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        actions,
        [
            ("flow", "etl.orders", "create"),
            ("retention_policy", "runs", "create"),
            ("route_policy", "default", "create"),
        ]
    );
    assert_eq!(plan.changes, 3);
    assert_eq!(parsed["base"]["project_generation"], json!(0));

    let applied = e.apply_project(&plan.document, Some("ci"), None).unwrap();
    assert_eq!(
        (applied.generation, applied.replayed, applied.changes),
        (1, false, 3)
    );
    assert_eq!(applied.policy_generation, 1);
    let after = counts(&mut e);
    assert_eq!(after, (1, 2, 1));
    let again = e.apply_project(&plan.document, Some("ci"), None).unwrap();
    assert_eq!(
        (again.generation, again.replayed, again.changes),
        (1, true, 0)
    );
    assert_eq!(counts(&mut e), after, "a replay writes nothing");

    // Nothing changed: every action is `none`.
    let unchanged = e.plan_project(&want).unwrap();
    assert_eq!(unchanged.changes, 0);
    let edited = e.plan_project(&desired("sales", "30d")).unwrap();
    assert_eq!(edited.changes, 1);
    let parsed = document(&edited.document);
    let changed: Vec<&Json> = parsed["actions"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|a| a["values"].as_array().unwrap())
        .filter(|v| v.get("before").is_some())
        .collect();
    assert_eq!(changed.len(), 1);
    assert_eq!(
        (
            &changed[0]["path"],
            &changed[0]["before"],
            &changed[0]["after"]
        ),
        (&json!("keep-for"), &json!("90d"), &json!("30d"))
    );
    let second = e.apply_project(&edited.document, None, None).unwrap();
    assert_eq!((second.generation, second.policy_generation), (2, 1));
}

fn stale_plans<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let a = e.plan_project(&desired("sales", "90d")).unwrap();
    let b = e.plan_project(&desired("sales", "30d")).unwrap();
    e.apply_project(&b.document, None, None).unwrap();
    let before = counts(&mut e);
    assert_eq!(
        code(e.apply_project(&a.document, None, None)),
        "PROJECT_PLAN_STALE"
    );
    assert_eq!(counts(&mut e), before, "a stale plan writes nothing");

    // A direct policy publication between plan and apply.
    let c = e.plan_project(&desired("sales", "7d")).unwrap();
    let mut spec = PolicySpec::parse(b"{}").unwrap();
    spec.groups.insert(
        "load".into(),
        GroupSpec {
            tasks: ["a".to_owned()].into(),
            children: Default::default(),
        },
    );
    assert_eq!(
        code(e.publish_policy(&spec, None)),
        "RESOURCE_MANAGED_BY_PROJECT"
    );
    e.publish_policy_overriding_project(&spec, None).unwrap();
    assert_eq!(
        code(e.apply_project(&c.document, None, None)),
        "PROJECT_PLAN_STALE"
    );
    // The next plan shows the published policy drifted, as its before.
    let d = e.plan_project(&desired("sales", "7d")).unwrap();
    let parsed = document(&d.document);
    let policy = parsed["actions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["kind"] == "route_policy")
        .unwrap();
    assert_eq!(policy["action"], "drifted");
    let applied = e.apply_project(&d.document, None, None).unwrap();
    assert_eq!(applied.policy_generation, 3);
}

fn new_target_plans<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let want = desired("sales", "90d");
    let ordinary = e.plan_project(&want).unwrap();
    let plan = e.plan_project_for_new_deployment(&want).unwrap();
    assert_eq!(
        e.plan_project_for_new_deployment(&want).unwrap(),
        plan,
        "planning is deterministic"
    );
    let (parsed, expected) = (document(&plan.document), document(&ordinary.document));
    assert_eq!(parsed["target"]["incarnation"], Json::Null);
    assert!(expected["target"]["incarnation"].is_string());
    assert_eq!(
        (&parsed["actions"], &parsed["base"], plan.changes),
        (&expected["actions"], &expected["base"], 3),
        "everything is created, as on an empty deployment"
    );

    // Another plan for the same new target, computed before the apply below.
    let other = desired("sales", "30d");
    let earlier = e.plan_project_for_new_deployment(&other).unwrap();

    // It applies to this deployment, of another incarnation, while nothing
    // was applied here, and then replays.
    let applied = e.apply_project(&plan.document, None, None).unwrap();
    assert_eq!((applied.generation, applied.changes), (1, 3));
    assert!(
        e.apply_project(&plan.document, None, None)
            .unwrap()
            .replayed
    );
    assert_eq!(e.plan_project(&want).unwrap().changes, 0);

    // Once a project was applied the deployment is no longer new: a plan for
    // a new target computed before is stale, and none is computed on it.
    let before = counts(&mut e);
    assert_eq!(
        code(e.apply_project(&earlier.document, None, None)),
        "PROJECT_PLAN_STALE"
    );
    assert_eq!(counts(&mut e), before, "a stale plan writes nothing");
    assert_eq!(
        code(e.plan_project_for_new_deployment(&other)),
        "PROJECT_PLAN_STALE"
    );
}

fn edited_plan<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let plan = e.plan_project(&desired("sales", "90d")).unwrap();
    let text = String::from_utf8(plan.document.clone()).unwrap();
    let edited = text.replacen("\"90d\"", "\"91d\"", 1);
    assert_ne!(edited, text);
    assert_eq!(
        code(e.apply_project(edited.as_bytes(), None, None)),
        "PROJECT_PLAN_DIGEST"
    );
    assert_eq!(
        code(e.apply_project(b"{}", None, None)),
        "PROJECT_PLAN_DIGEST"
    );
    assert_eq!(counts(&mut e), (0, 0, 0));
}

fn owned_elsewhere<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let plan = e.plan_project(&desired("sales", "90d")).unwrap();
    e.apply_project(&plan.document, None, None).unwrap();
    assert_eq!(
        code(e.plan_project(&desired("billing", "90d"))),
        "RESOURCE_OWNED_ELSEWHERE"
    );
}

fn registered_flows<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    assert_eq!(
        code(e.submit_flow("etl.orders", &request("early"))),
        "FLOW_NOT_REGISTERED"
    );
    let first = e.plan_project(&desired("sales", "90d")).unwrap();
    e.apply_project(&first.document, None, None).unwrap();
    let old = e.submit_flow("etl.orders", &request("old-run")).unwrap();
    assert!(!old.replayed);

    let mut edited = desired("sales", "90d");
    edited.flows = vec![flow("etl.orders", &["a", "b", "c"])];
    let second = e.plan_project(&edited).unwrap();
    e.apply_project(&second.document, None, None).unwrap();
    let new = e.submit_flow("etl.orders", &request("new-run")).unwrap();
    assert_ne!(new.revision, old.revision);
    assert_eq!(new.revision, edited.flows[0].plan.revision());
    // The existing run replays on its own revision.
    let replay = e.submit_flow("etl.orders", &request("old-run")).unwrap();
    assert_eq!(
        (replay.revision, replay.replayed),
        (old.revision.clone(), true)
    );
    // A run of a plain submission is not a run of the flow.
    e.submit(&plan_of(vec![task("x")]), &request("plain"))
        .unwrap();
    rejected(
        e.submit_flow("etl.orders", &request("plain")),
        Rejection::Conflict,
    );

    // Removing the flow from the project warns with its unfinished runs.
    let mut removed = desired("sales", "90d");
    removed.flows.clear();
    let plan = e.plan_project(&removed).unwrap();
    let parsed = document(&plan.document);
    assert_eq!(
        parsed["warnings"],
        json!([{"code": "FLOW_MISSING", "flow": "etl.orders", "unfinished_runs": 2}])
    );
    assert!(
        parsed["actions"]
            .as_array()
            .unwrap()
            .iter()
            .all(|a| a["kind"] != "flow")
    );
    e.apply_project(&plan.document, None, None).unwrap();
    assert!(e.submit_flow("etl.orders", &request("after")).is_ok());

    // Finishing a run takes it out of the count.
    let worker = e.register_worker("worker", "host").unwrap();
    for name in ["a", "b"] {
        let id = id(&old, name);
        drain(&mut e);
        let admission = admit(&mut e, &worker, &id);
        e.complete(&succeed(&admission, &format!("commit-{name}")))
            .unwrap();
    }
    drain(&mut e);
    let parsed = document(&e.plan_project(&removed).unwrap().document);
    assert_eq!(parsed["warnings"][0]["unfinished_runs"], json!(2));
}
