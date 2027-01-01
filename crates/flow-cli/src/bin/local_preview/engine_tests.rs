use super::*;
use flow_engine::{BodyStarted, Envelope, Output, Selector, Status};
use flow_store_api::memory::MemoryStore;

const SOURCE: &str = "def a():\n    return 1\n";

fn frame(tasks: &[&str]) -> String {
    format!(
        r#"{{"version":1,"source":{},"tasks":[{}]}}"#,
        serde_json::to_string(SOURCE).unwrap(),
        tasks.join(",")
    )
}

/// Keyed children: one producer and the plain leaf its rows expand.
const KEYED: &str = r#"{"version":1,"source":"def discover():\n    return []\n\ndef leaf(id):\n    return id\n","keyed_child":{"task":"leaf","inputs":["id"]},"tasks":[{"name":"discover","inputs":{},"output_codec":{"id":"json","version":1,"max_bytes":1048576}}]}"#;

fn parse(raw: &str) -> Plan {
    Plan::parse(raw.as_bytes()).unwrap_or_else(|_| panic!("parses: {raw}"))
}

fn names(facets: &[Facet]) -> Vec<&'static str> {
    facets.iter().map(|facet| facet.name).collect()
}

const CHAIN: [&str; 3] = [
    r#"{"name":"a","inputs":{}}"#,
    r#"{"name":"b","inputs":{"x":"a"}}"#,
    r#"{"name":"c","inputs":{"y":"b"},"after":["a"]}"#,
];

/// Which plans the dispatcher sends where. Every engine row is a
/// scalar DAG feature; every older row names its facet.
#[test]
fn dispatch_table_sends_scalar_dags_to_the_engine_and_keeps_every_facet_on_its_route() {
    let engine: &[&[&str]] = &[
        &CHAIN,
        &[
            r#"{"name":"a","inputs":{}}"#,
            r#"{"name":"b","inputs":{},"after":["a"]}"#,
        ],
        &[
            r#"{"name":"a","inputs":{},"retry":{"delay_ms":5,"max_retries":3,"backoff":"exponential"}}"#,
            r#"{"name":"b","inputs":{},"deadline_at_ms":4102444800000,"after":["a"],"trigger_rule":"all_done","retry":{"delay_ms":1}}"#,
        ],
        &[
            r#"{"name":"a","inputs":{}}"#,
            r#"{"name":"j","inputs":{"x":"a"},"optional_inputs":["x"],"trigger_rule":"one_success"}"#,
        ],
        &[
            r#"{"name":"a","inputs":{}}"#,
            r#"{"name":"j","inputs":{},"after":["a"],"trigger_rule":"none_failed_min_one_success"}"#,
        ],
    ];
    for tasks in engine {
        let plan = parse(&frame(tasks));
        for postgres in [false, true] {
            assert_eq!(
                names(&legacy_facets(&plan, postgres)),
                Vec::<&str>::new(),
                "{tasks:?}"
            );
        }
    }
    // Storage, objects, codecs and named outputs moved to the engine.
    let codec = r#""output_codec":{"id":"json","version":1,"max_bytes":64}"#;
    let named = r#""named_outputs":{"l":{"id":"json","version":1,"max_bytes":64},"r":{"id":"pickle","version":1,"max_bytes":64}}"#;
    for raw in [
        frame(&[
            r#"{"name":"a","inputs":{}}"#,
            r#"{"name":"b","inputs":{"x":"a","y":"a"}}"#,
        ]),
        frame(&[&format!(r#"{{"name":"a","inputs":{{}},{codec}}}"#)]),
        frame(&[
            &format!(r#"{{"name":"a","inputs":{{}},{named}}}"#),
            r#"{"name":"b","inputs":{"x":"a"},"input_slots":{"x":"r"}}"#,
        ]),
        r#"{"version":1,"source":"...","artifacts":true,"tasks":[{"name":"root","inputs":{}}]}"#
            .to_owned(),
        // Each task's loss policy lowers onto its own `TaskSpec`.
        frame(&[r#"{"name":"a","inputs":{},"loss_policy":"retry_safe"}"#]),
        frame(&[
            r#"{"name":"a","inputs":{},"loss_policy":"retry_safe","retry":{"delay_ms":10}}"#,
            r#"{"name":"b","inputs":{"x":"a"},"trigger_rule":"all_done"}"#,
        ]),
        // Every asset declaration records on the engine: plain,
        // with an artifact root, subsettable and yielding.
        frame(&[r#"{"name":"a","inputs":{},"assets":["s:a"]}"#]),
        r#"{"version":1,"source":"...","artifacts":true,"tasks":[{"name":"a","inputs":{},"assets":["s:a"],"record_assets":true}]}"#
            .to_owned(),
        frame(&[r#"{"name":"a","inputs":{},"assets":["s:a","s:b"],"subsettable":true}"#]),
        frame(&[r#"{"name":"a","inputs":{},"assets":["s:a"],"semantic_yield":"bytes_v1"}"#]),
        // Hooks are the engine's `on_success`/`on_failure` rules.
        frame(&[
            r#"{"name":"a","inputs":{}}"#,
            r#"{"name":"h","inputs":{},"after":["a"],"trigger_rule":"on_failure"}"#,
        ]),
        // Resources open in the engine worker around the body.
        frame(&[r#"{"name":"a","inputs":{},"resources":{"db":"main"}}"#]),
    ] {
        assert_eq!(
            names(&legacy_facets(&parse(&raw), false)),
            Vec::<&str>::new(),
            "{raw}"
        );
    }
    // Keyed children are the engine's expansion: the leaf is the template
    // of the plan's one task, and no task of the plan.
    let keyed = parse(KEYED);
    assert_eq!(names(&legacy_facets(&keyed, false)), Vec::<&str>::new());
    let lowered = lower(&keyed, Some("run")).unwrap().plan;
    assert_eq!(lowered.tasks.len(), 1);
    let template = &lowered.expand["leaf"];
    assert_eq!(
        (template.over.as_str(), template.task.task.as_str()),
        ("discover", "leaf")
    );
    assert_eq!(template.inputs, ["id"]);
    assert_eq!(template.task.after.len(), 1);
    assert_eq!(template.task.after[0].predecessor, "discover");
    assert_eq!(template.task.after[0].kind, EdgeKind::Data);
    // A repair source is no facet: the engine refuses it at lowering and
    // names the edited-source rerun that replaces it.
    let artifacts = r#"{"version":1,"source":"...","artifacts":true,"repair_source":"new","tasks":[{"name":"root","inputs":{}}]}"#;
    let repaired = parse(artifacts);
    assert!(legacy_facets(&repaired, false).is_empty());
    match lower(&repaired, Some("run")) {
        Err(Error::Engine(message)) => {
            assert!(message.starts_with("ENGINE_REPAIR_SOURCE:"), "{message}");
            assert!(message.contains("--parent RUN"), "{message}");
        }
        _ => panic!("a repair source was lowered"),
    }
}

/// `budgets` lowers onto the engine: `task_ms` is every task's attempt
/// timeout (part of the plan revision), `exchange_ms` the claim lease of the
/// command's worker (seven exchanges, not part of any task's spec), whatever
/// else the plan declares (artifacts, named outputs, a deferral, a trigger
/// rule), which the PreviewStore route refused beside budgets.
#[test]
fn budgets_lower_onto_attempt_timeouts_and_the_worker_lease() {
    let budgets = |task_ms: u32, exchange_ms: u32| {
        format!(r#""budgets":{{"task_ms":{task_ms},"exchange_ms":{exchange_ms},"staging_ms":10}}"#)
    };
    let named = r#""named_outputs":{"l":{"id":"json","version":1,"max_bytes":64}}"#;
    let raw = |budgets: &str| {
        format!(
            r#"{{"version":1,"source":"...","artifacts":true,{budgets},"tasks":[{{"name":"a","inputs":{{}},{named}}},{{"name":"b","inputs":{{"x":"a"}},"input_slots":{{"x":"l"}},"trigger_rule":"all_done","retry":{{"delay_ms":1}}}}]}}"#
        )
    };
    let plan = parse(&raw(&budgets(2_000, 1_000)));
    assert!(legacy_facets(&plan, false).is_empty());
    assert!(legacy_facets(&plan, true).is_empty());
    let lowered = lower(&plan, Some("run")).unwrap();
    assert!(
        lowered
            .plan
            .tasks
            .iter()
            .all(|task| task.attempt_timeout_ms == Some(2_000))
    );
    assert_eq!(lease_ms(&plan), Some(7_000));
    // Over the same source text another task budget is another plan; another
    // exchange budget is not (an edited source differs by its text anyway).
    let revision = |raw: &str| lower(&parse(raw), Some("run")).unwrap().plan.revision();
    assert_ne!(
        revision(&raw(&budgets(3_000, 1_000))),
        lowered.plan.revision()
    );
    assert_eq!(
        revision(&raw(&budgets(2_000, 2_000))),
        lowered.plan.revision()
    );
    // Without budgets nothing is bounded and the worker keeps its lease.
    let plain = parse(&frame(&CHAIN));
    assert_eq!(lease_ms(&plain), None);
    let unbounded = lower(&plain, Some("run")).unwrap();
    assert!(
        unbounded
            .plan
            .tasks
            .iter()
            .all(|task| task.attempt_timeout_ms.is_none())
    );
}

/// `once=` lowers onto the kernel's once-only write scopes on every route
/// that lowers: each declared scope is an asset write scope, in the wire's
/// canonical order, and the task is once-only. With the engine's plan rows
/// a once plan admits the facets the old once route refused (named
/// outputs, a deadline, a trigger rule, a codec) and more than 64 tasks.
#[test]
fn once_scopes_lower_onto_once_only_write_scopes() {
    use flow_engine::WriteScope;
    let once = r#""once":[{"asset":"wh:audit"},{"asset":"wh:orders","partition":"2026-12-01"}]"#;
    let raw = frame(&[
        &format!(r#"{{"name":"a","inputs":{{}},{once}}}"#),
        r#"{"name":"b","inputs":{"x":"a"},"deadline_at_ms":4102444800000,"output_codec":{"id":"json","version":1,"max_bytes":64}}"#,
        r#"{"name":"c","inputs":{},"after":["b"],"trigger_rule":"all_done","once":[{"asset":"wh:orders","partition":"2026-12-02"}]}"#,
    ]);
    let plan = parse(&raw);
    for postgres in [false, true] {
        assert!(legacy_facets(&plan, postgres).is_empty());
    }
    let plan = routed(&raw, true).unwrap();
    let lowered = lower(&plan, Some("run")).unwrap();
    let task = |name: &str| {
        lowered
            .plan
            .tasks
            .iter()
            .find(|task| task.task == name)
            .unwrap()
    };
    assert!(task("a").once && task("c").once && !task("b").once);
    assert_eq!(
        task("a").writes,
        [
            WriteScope::asset("wh:audit", None),
            WriteScope::asset("wh:orders", Some("2026-12-01")),
        ]
    );
    assert_eq!(
        task("c").writes,
        [WriteScope::asset("wh:orders", Some("2026-12-02"))]
    );
    assert!(task("b").writes.is_empty());
    let mut engine = Engine::open(MemoryStore::initialize(NAMESPACE)).unwrap();
    engine.submit(&lowered.plan, &lowered.request).unwrap();
    // The old once route's refusals do not apply on the engine, and they
    // still guard the PreviewStore route.
    assert!(routed(&raw, false).is_err());
    let wide: Vec<String> = (0..70)
        .map(|n| format!(r#"{{"name":"t{n:02}","inputs":{{}},"once":[{{"asset":"wh:t{n:02}"}}]}}"#))
        .collect();
    let wide = frame(&wide.iter().map(String::as_str).collect::<Vec<_>>());
    let lowered = lower(&routed(&wide, true).unwrap(), Some("wide")).unwrap();
    assert_eq!(lowered.plan.tasks.len(), 70);
    // Two tasks claiming one once-only target are refused on every route.
    let overlap = frame(&[
        r#"{"name":"a","inputs":{},"once":[{"asset":"wh:orders"}]}"#,
        r#"{"name":"b","inputs":{},"once":[{"asset":"wh:orders","partition":"d1"}]}"#,
    ]);
    assert!(
        routed(&overlap, true)
            .err()
            .unwrap_or_default()
            .contains(&"ONCE_SCOPES_OVERLAP")
    );
}

fn routed(raw: &str, engine: bool) -> std::result::Result<Plan, Vec<&'static str>> {
    match Plan::read_ordinary_routed(raw.as_bytes(), false, |_| engine) {
        Ok((plan, chosen)) => {
            assert_eq!(chosen, engine);
            Ok(plan)
        }
        Err(Error::Plan(diagnostics)) => Err(diagnostics.iter().map(|d| d.code).collect()),
        Err(other) => panic!("unexpected {}", other.message()),
    }
}

#[test]
fn stage_two_rows_are_lifted_only_on_the_engine_and_d6_replaces_the_no_inputs_rule() {
    // A join with retry and a deadline: refused on the PreviewStore route, admitted here.
    let join = frame(&[
        r#"{"name":"a","inputs":{}}"#,
        r#"{"name":"j","inputs":{},"after":["a"],"trigger_rule":"all_done","retry":{"delay_ms":1},"deadline_at_ms":4102444800000}"#,
    ]);
    assert!(routed(&join, true).is_ok());
    assert!(
        routed(&join, false)
            .err()
            .unwrap()
            .contains(&"TRIGGER_RULE_WITH_RETRY")
    );

    // A tolerant join's data input must be optional ...
    let required = frame(&[
        r#"{"name":"a","inputs":{}}"#,
        r#"{"name":"j","inputs":{"x":"a"},"trigger_rule":"all_done"}"#,
    ]);
    assert_eq!(
        routed(&required, true).err().unwrap(),
        ["REQUIRED_INPUT_FROM_TOLERATED_FAILURE"]
    );
    assert!(
        routed(&required, false)
            .err()
            .unwrap()
            .contains(&"TRIGGER_RULE_WITH_INPUTS")
    );
    // ... and is admitted once declared `x: T | None = None`.
    let optional = frame(&[
        r#"{"name":"a","inputs":{}}"#,
        r#"{"name":"j","inputs":{"x":"a"},"optional_inputs":["x"],"trigger_rule":"all_done"}"#,
    ]);
    assert!(routed(&optional, true).is_ok());
    // all_success never runs after a failure: required inputs stay legal.
    let strict = frame(&[
        r#"{"name":"a","inputs":{}}"#,
        r#"{"name":"j","inputs":{"x":"a"},"trigger_rule":"all_success"}"#,
    ]);
    assert!(routed(&strict, true).is_ok());
    assert!(
        routed(&strict, false)
            .err()
            .unwrap()
            .contains(&"ENGINE_TRIGGER_RULE_ON_OLD_ROUTE")
    );
    // optional_inputs names bound parameters only, on either route.
    let unbound = frame(&[r#"{"name":"a","inputs":{},"optional_inputs":["x"]}"#]);
    assert_eq!(
        routed(&unbound, true).err().unwrap(),
        ["OPTIONAL_INPUT_UNBOUND"]
    );
}

#[test]
fn ledger_omits_completed_stage_rows_and_keeps_the_d6_row() {
    let ledger = wire::rules::ledger_with(false);
    for lifted in [
        "TRIGGER_RULE_WITH_RETRY",
        "TRIGGER_RULE_WITH_INPUTS",
        "POSTGRES_DEADLINE_WITH_RETRY",
        "MAX_ATTEMPTS_SCOPE",
    ] {
        assert!(!ledger.contains(&format!("\n{lifted}\t")), "{lifted}");
    }
    assert!(ledger.contains("\nREQUIRED_INPUT_FROM_TOLERATED_FAILURE\t"));
    assert!(ledger.contains("\nENGINE_TRIGGER_RULE_ON_OLD_ROUTE\t"));
}

#[test]
fn lowering_maps_edges_rules_retry_and_deadline_and_the_engine_admits_it() {
    let raw = frame(&[
        r#"{"name":"a","inputs":{},"retry":{"delay_ms":7,"max_retries":2,"backoff":"exponential"}}"#,
        r#"{"name":"b","inputs":{}}"#,
        r#"{"name":"j","inputs":{"x":"a"},"optional_inputs":["x"],"after":["a","b"],"trigger_rule":"none_failed","deadline_at_ms":4102444800000}"#,
    ]);
    let plan = routed(&raw, true).unwrap();
    let lowered = lower(&plan, Some("nightly")).unwrap();
    let [a, b, j] = &lowered.plan.tasks[..] else {
        panic!("three tasks")
    };
    assert_eq!(
        (a.task.as_str(), b.task.as_str(), j.task.as_str()),
        ("a", "b", "j")
    );
    let retry = a.retry.as_ref().unwrap();
    assert_eq!((retry.max_retries, retry.delay_ms), (2, 7));
    assert_eq!(retry.backoff, Backoff::Exponential);
    assert_eq!(
        retry.retry_on,
        RetryOn::Only(vec![RETRY_CLASS.into(), THROTTLED_CLASS.into()])
    );
    assert_eq!(j.trigger_rule, flow_store_api::TriggerRule::NoneFailed);
    assert_eq!(b.trigger_rule, flow_store_api::TriggerRule::AllSuccess);
    assert_eq!(j.deadline_at_ms, Some(4_102_444_800_000));
    // The data edge replaces the control edge to `a`; `b` stays control-only.
    assert_eq!(j.after.len(), 2);
    assert_eq!(j.after[0].kind, EdgeKind::Data);
    assert_eq!(j.after[0].parameter.as_deref(), Some("x"));
    assert_eq!(j.after[0].slot.as_deref(), Some(RETURN_SLOT));
    assert!(j.after[0].optional);
    assert_eq!(j.after[1], EdgeSpec::control("b"));
    assert_ne!(a.definition, b.definition);
    assert_eq!(lowered.request.run.as_deref(), Some("nightly"));
    // A hand-written frame names no module: the source is a one-file bundle
    // of the default module.
    let code: Value = serde_json::from_str(&lowered.code).unwrap();
    assert_eq!(code["kind"], "python-bundle/1");
    assert_eq!(code["module"], DEFAULT_MODULE);
    assert_eq!(code["files"]["flow_plan.py"], SOURCE);

    let mut engine = Engine::open(MemoryStore::initialize(NAMESPACE)).unwrap();
    let submitted = engine.submit(&lowered.plan, &lowered.request).unwrap();
    assert_eq!(submitted.run, "nightly");
    assert_eq!(submitted.revision, lowered.plan.revision());
    // The same submission replays; another source is another revision.
    assert!(
        engine
            .submit(&lowered.plan, &lowered.request)
            .unwrap()
            .replayed
    );
    let mut other = parse(&raw);
    other.source = "def b():\n    pass\n".into();
    assert_ne!(
        lower(&other, None).unwrap().plan.revision(),
        submitted.revision
    );
}

/// Authored retry reaches the engine's `RetryPolicy` range: 10,000 retries,
/// 30-day delays, a cap and jitter lower exactly; a plan that the PreviewStore route takes
/// keeps that route's bounds; each key out of range has its own code on
/// either route; the canonical form leaves old policies' revisions alone.
#[test]
fn retry_authoring_reaches_the_engine_policy() {
    let task = |policy: &str| format!(r#"{{"name":"a","inputs":{{}},"retry":{policy}}}"#);
    let wide = r#"{"delay_ms":7200000,"max_retries":10000,"backoff":"exponential","max_delay_ms":2592000000,"jitter":0.25}"#;
    let raw = frame(&[&task(wide)]);
    let lowered = lower(&routed(&raw, true).unwrap(), None).unwrap();
    assert_eq!(
        lowered.plan.tasks[0].retry,
        Some(RetryPolicy {
            max_retries: 10_000,
            delay_ms: 7_200_000,
            backoff: Backoff::Exponential,
            max_delay_ms: Some(2_592_000_000),
            jitter_permille: 250,
            retry_on: RetryOn::Only(vec![RETRY_CLASS.into(), THROTTLED_CLASS.into()]),
            errors: Vec::new(),
        })
    );
    // Only a task that captures from a source can fail `source_superseded`,
    // so only its policy retries that class too.
    let capturing = r#"{"name":"a","inputs":{},"source":{"parameter":"src","name":"feed"},"retry":{"delay_ms":7,"max_retries":2}}"#;
    let captured = lower(&routed(&frame(&[capturing]), true).unwrap(), None).unwrap();
    assert_eq!(
        captured.plan.tasks[0].retry.as_ref().unwrap().retry_on,
        RetryOn::Only(vec![
            RETRY_CLASS.into(),
            THROTTLED_CLASS.into(),
            flow_engine::sources::FAILURE_SOURCE_SUPERSEDED.into(),
        ])
    );
    // The same policy written in another key order and number spelling is
    // the same plan revision.
    let respelled = r#"{"jitter":2.5e-1,"max_delay_ms":2592000000,"backoff":"exponential","max_retries":10000,"delay_ms":7200000}"#;
    assert_eq!(
        lower(&routed(&frame(&[&task(respelled)]), true).unwrap(), None)
            .unwrap()
            .plan
            .revision(),
        lowered.plan.revision()
    );
    // Each key alone, at its bound.
    for (policy, check) in [
        (r#"{"delay_ms":2592000000}"#, (1, 2_592_000_000, None, 0)),
        (
            r#"{"delay_ms":1,"max_retries":10000}"#,
            (10_000, 1, None, 0),
        ),
        (r#"{"delay_ms":1,"max_delay_ms":1}"#, (1, 1, Some(1), 0)),
        (r#"{"delay_ms":1,"jitter":1.0}"#, (1, 1, None, 1000)),
        (r#"{"delay_ms":1,"jitter":0.001}"#, (1, 1, None, 1)),
    ] {
        let raw = frame(&[&task(policy)]);
        let retry = lower(&routed(&raw, true).unwrap(), None)
            .unwrap()
            .plan
            .tasks[0]
            .retry
            .clone()
            .unwrap();
        assert_eq!(
            (
                retry.max_retries,
                retry.delay_ms,
                retry.max_delay_ms,
                retry.jitter_permille
            ),
            check,
            "{policy}"
        );
        assert_eq!(
            routed(&raw, false).err().unwrap(),
            ["RETRY_ROUTE_RANGE"],
            "{policy}"
        );
    }
    assert_eq!(routed(&raw, false).err().unwrap(), ["RETRY_ROUTE_RANGE"]);
    // Out of range, refused with the key's code on both routes.
    for (policy, code) in [
        (r#"{"delay_ms":0}"#, "RETRY_DELAY_RANGE"),
        (r#"{"delay_ms":2592000001}"#, "RETRY_DELAY_RANGE"),
        (
            r#"{"delay_ms":1,"max_retries":0}"#,
            "RETRY_MAX_RETRIES_RANGE",
        ),
        (
            r#"{"delay_ms":1,"max_retries":10001}"#,
            "RETRY_MAX_RETRIES_RANGE",
        ),
        (
            r#"{"delay_ms":1,"max_retries":18446744073709551615}"#,
            "RETRY_MAX_RETRIES_RANGE",
        ),
        (
            r#"{"delay_ms":1,"max_delay_ms":0}"#,
            "RETRY_MAX_DELAY_RANGE",
        ),
        (
            r#"{"delay_ms":1,"max_delay_ms":2592000001}"#,
            "RETRY_MAX_DELAY_RANGE",
        ),
        (r#"{"delay_ms":1,"jitter":-0.1}"#, "RETRY_JITTER_RANGE"),
        (r#"{"delay_ms":1,"jitter":1.001}"#, "RETRY_JITTER_RANGE"),
        (r#"{"delay_ms":1,"jitter":0.0005}"#, "RETRY_JITTER_RANGE"),
    ] {
        for engine in [true, false] {
            assert_eq!(
                routed(&frame(&[&task(policy)]), engine).err().unwrap(),
                [code],
                "{policy} engine {engine}"
            );
        }
    }
    // Old-route policies: unchanged bounds and an unchanged engine lowering.
    for policy in [
        r#"{"delay_ms":60000}"#,
        r#"{"delay_ms":250,"max_retries":3,"backoff":"exponential"}"#,
    ] {
        let raw = frame(&[&task(policy)]);
        routed(&raw, false).unwrap();
        let retry = lower(&routed(&raw, true).unwrap(), None)
            .unwrap()
            .plan
            .tasks[0]
            .retry
            .clone()
            .unwrap();
        assert_eq!((retry.max_delay_ms, retry.jitter_permille), (None, 0));
    }
    let digest = |policy: &str| parse(&frame(&[&task(policy)])).digest().unwrap();
    assert_eq!(
        digest(r#"{"delay_ms":250}"#),
        digest(r#"{"delay_ms":250,"max_retries":1,"backoff":"fixed","jitter":0}"#)
    );
}

/// `retry={"on": [...]}` lowers to the policy's `errors`, unchanged and
/// in the stored revision: a different list is another revision and the
/// retried classes stay `RetryTask`'s. A malformed list is
/// `RETRY_ON_NAME` on either route; a valid one runs only on the engine.
#[test]
fn retry_on_names_reach_the_engine_policy_and_its_revision() {
    let task = |policy: &str| format!(r#"{{"name":"a","inputs":{{}},"retry":{policy}}}"#);
    let lowered = |policy: &str| {
        lower(&routed(&frame(&[&task(policy)]), true).unwrap(), None)
            .unwrap()
            .plan
    };
    let named = lowered(r#"{"delay_ms":1,"on":["ConnectionError","requests.exceptions.Timeout"]}"#);
    let retry = named.tasks[0].retry.clone().unwrap();
    assert_eq!(
        retry.errors,
        ["ConnectionError", "requests.exceptions.Timeout"]
    );
    assert_eq!(
        retry.retry_on,
        RetryOn::Only(vec![RETRY_CLASS.into(), THROTTLED_CLASS.into()])
    );
    let plain = lowered(r#"{"delay_ms":1}"#);
    assert!(plain.tasks[0].retry.as_ref().unwrap().errors.is_empty());
    assert_ne!(named.revision(), plain.revision());
    assert_ne!(
        named.revision(),
        lowered(r#"{"delay_ms":1,"on":["ConnectionError"]}"#).revision()
    );
    assert_eq!(
        routed(
            &frame(&[&task(r#"{"delay_ms":1,"on":["TimeoutError"]}"#)]),
            false
        )
        .err()
        .unwrap(),
        ["RETRY_ROUTE_RANGE"]
    );
    let many = format!(
        r#"{{"delay_ms":1,"on":[{}]}}"#,
        (0..33)
            .map(|n| format!(r#""E{n:02}""#))
            .collect::<Vec<_>>()
            .join(",")
    );
    for policy in [
        r#"{"delay_ms":1,"on":["b.E","a.E"]}"#,
        r#"{"delay_ms":1,"on":["E","E"]}"#,
        r#"{"delay_ms":1,"on":["not a name"]}"#,
        r#"{"delay_ms":1,"on":["a..E"]}"#,
        r#"{"delay_ms":1,"on":["1a.E"]}"#,
        r#"{"delay_ms":1,"on":["builtins.TimeoutError"]}"#,
        many.as_str(),
    ] {
        for engine in [true, false] {
            assert_eq!(
                routed(&frame(&[&task(policy)]), engine).err().unwrap(),
                ["RETRY_ON_NAME"],
                "{policy} engine {engine}"
            );
        }
    }
}

/// A recording task's retry is admitted and lowered on the engine, where a
/// failure publishes no record; the PreviewStore routes (artifact root, subset)
/// still refuse it.
#[test]
fn a_recording_task_retries_on_the_engine_and_is_refused_on_old_routes() {
    let task = r#"{"name":"a","inputs":{},"assets":["history:raw"],"record_assets":true,"retry":{"delay_ms":1000,"max_retries":2}}"#;
    let raw = frame(&[task]);
    assert_eq!(
        names(&legacy_facets(&parse(&raw), false)),
        Vec::<&str>::new()
    );
    let plan = routed(&raw, true).unwrap();
    let lowered = lower(&plan, Some("history")).unwrap();
    let [a] = &lowered.plan.tasks[..] else {
        panic!("one task")
    };
    let retry = a.retry.as_ref().unwrap();
    assert_eq!((retry.max_retries, retry.delay_ms), (2, 1000));
    assert_eq!(
        retry.retry_on,
        RetryOn::Only(vec![RETRY_CLASS.into(), THROTTLED_CLASS.into()])
    );
    assert_eq!(
        lowered.plan.assets["a"].outputs,
        BTreeMap::from([("history:raw".to_owned(), "asset_00".to_owned())])
    );
    let mut engine = Engine::open(MemoryStore::initialize(NAMESPACE)).unwrap();
    engine.submit(&lowered.plan, &lowered.request).unwrap();

    // An artifact root and a subsettable recording run on the engine too,
    // where a subsettable task's asset slots are optional; the old rows
    // (off the engine) still refuse the retry.
    let artifacts = raw.replacen(r#""tasks""#, r#""artifacts":true,"tasks""#, 1);
    assert!(legacy_facets(&parse(&artifacts), false).is_empty());
    let subset = frame(&[&task.replace(
        r#"["history:raw"]"#,
        r#"["history:clean","history:raw"],"subsettable":true"#,
    )]);
    assert!(legacy_facets(&parse(&subset), false).is_empty());
    let lowered = lower(&routed(&subset, true).unwrap(), Some("subset")).unwrap();
    assert!(
        lowered.plan.tasks[0]
            .outputs
            .iter()
            .all(|slot| !slot.required),
        "a subsettable task's asset slots are optional"
    );
    for old in [artifacts, subset] {
        let Err(refused) = routed(&old, false) else {
            panic!("{old}: admitted")
        };
        assert!(
            refused.contains(&"RECORDED_ASSETS_TASK"),
            "{old}: {refused:?}"
        );
    }
    // Without retry the PreviewStore routes' recording rows admit the same tasks.
    let plain = raw.replace(r#","retry":{"delay_ms":1000,"max_retries":2}"#, "");
    let artifacts = plain.replacen(r#""tasks""#, r#""artifacts":true,"tasks""#, 1);
    assert!(
        !routed(&artifacts, false)
            .err()
            .unwrap_or_default()
            .contains(&"RECORDED_ASSETS_TASK")
    );
}

/// A recording task's loss policy, with its retry, is admitted on the
/// engine (`engine::lower` sets it on the task's spec): a lost attempt's
/// fence is stale once recovery settles it, so only the succeeding
/// attempt's records commit. Every PreviewStore route (a plan that an artifact
/// root or a subsettable recording keeps there) still refuses it.
#[test]
fn a_recording_task_declares_a_loss_policy_on_the_engine_and_is_refused_on_old_routes() {
    let task = r#"{"name":"a","inputs":{},"assets":["history:raw"],"record_assets":true,"retry":{"delay_ms":1000,"max_retries":2},"loss_policy":"retry_safe"}"#;
    let raw = frame(&[task]);
    assert!(legacy_facets(&parse(&raw), false).is_empty());
    let plan = routed(&raw, true).unwrap();
    let lowered = lower(&plan, Some("history")).unwrap();
    assert_eq!(
        lowered.plan.tasks[0].loss_policy,
        flow_model::native_task::LossPolicy::RetrySafe
    );
    let mut engine = Engine::open(MemoryStore::initialize(NAMESPACE)).unwrap();
    engine.submit(&lowered.plan, &lowered.request).unwrap();

    let artifacts = raw.replacen(r#""tasks""#, r#""artifacts":true,"tasks""#, 1);
    let subset = frame(&[&task.replace(
        r#"["history:raw"]"#,
        r#"["history:raw","history:clean"],"subsettable":true"#,
    )]);
    // Without retry only the loss policy refuses.
    let lone = |raw: &str| raw.replace(r#","retry":{"delay_ms":1000,"max_retries":2}"#, "");
    for old in [
        raw.clone(),
        artifacts.clone(),
        subset,
        lone(&raw),
        lone(&artifacts),
    ] {
        let Err(refused) = routed(&old, false) else {
            panic!("{old}: admitted")
        };
        assert!(
            refused.contains(&"RECORDED_ASSETS_TASK"),
            "{old}: {refused:?}"
        );
    }
}

/// A task's canonical gate (`rflow._order.gate`) lowers to the engine
/// plan's `requires`, and its resolved order to the plan's `order`, which
/// guard 9 reads.
#[test]
fn a_wire_gate_lowers_to_the_gate_guard_9_reads() {
    let gate = json!({"all": [
        {"task": "a", "is": "materialized", "otherwise": "skip"},
        {"not": {"asset": "sales:fx", "is": "checked", "otherwise": "wait"}},
    ]});
    let raw = frame(&[
        r#"{"name":"a","inputs":{}}"#,
        &format!(r#"{{"name":"b","inputs":{{}},"after":["a"],"gate":{gate}}}"#),
    ]);
    let lowered = lower(&parse(&raw), None).unwrap();
    assert_eq!(
        lowered.plan.requires,
        BTreeMap::from([("b".to_owned(), gate.clone())])
    );
    assert_eq!(
        lowered.plan.gate_text("b"),
        serde_json::to_string(&json!({"requires": gate})).unwrap()
    );
    assert_eq!(lowered.plan.gate_text("a"), "{}");
    let mut engine = Engine::open(MemoryStore::initialize(NAMESPACE)).unwrap();
    engine.submit(&lowered.plan, &lowered.request).unwrap();
    // An ungated plan keeps its revision: `requires` is absent when empty.
    let plain = lower(&parse(&frame(&[r#"{"name":"a","inputs":{}}"#])), None).unwrap();
    assert!(plain.plan.requires.is_empty() && plain.plan.order.is_empty());
    let document = String::from_utf8(plain.plan.document()).unwrap();
    assert!(!document.contains("requires") && !document.contains("order"));
    let order = json!({"by": "interval", "after": "previous", "requires": "succeeded",
        "otherwise": "skip", "unit": "strict", "stream": "daily"});
    let raw = frame(&[&format!(r#"{{"name":"a","inputs":{{}},"order":{order}}}"#)]);
    let lowered = lower(&parse(&raw), None).unwrap();
    assert_eq!(
        lowered.plan.order,
        BTreeMap::from([("a".to_owned(), order)])
    );
    let limits = flow_engine::Limits::default();
    assert!(flow_engine::plan::validate(&lowered.plan, &lowered.request, &limits).is_empty());
}

/// A worker loop stand-in: claims serially and runs a fixed program. A task
/// named `fail*` fails, `flaky*` asks for one retry; every other task returns
/// 1 + the sum of its integer inputs + 100 for each input it received as None.
struct Scripted;

impl Executor for Scripted {
    fn run(&self, job: &Job<'_>) -> std::result::Result<(), String> {
        with_engine!(job.target, false, |engine| drive(engine, job)?)
            .map_err(|error| error.message().into_owned())
    }
}

fn drive<S: Store>(engine: &mut Engine<S>, job: &Job<'_>) -> Result<()> {
    assert!(job.python.is_absolute() && job.slots >= 1);
    // A resume never submits: the run must already exist.
    if job.mode == JobMode::Resume {
        engine
            .run_page(job.run, None, 1)
            .map_err(engine_error)?
            .run
            .expect("resumed run");
    }
    let worker = engine
        .register_worker("scripted", "test")
        .map_err(engine_error)?;
    let mut attempts = 0;
    for _ in 0..10_000 {
        if job
            .stop_after_attempts
            .is_some_and(|limit| attempts >= limit)
        {
            return Ok(());
        }
        engine.propagate(8).map_err(engine_error)?;
        let Some(admission) = engine
            .claim(&worker, &Selector::default(), 30_000)
            .map_err(engine_error)?
        else {
            let report = report_with(engine, job.run)?;
            if report.json["state"] != "active" {
                return Ok(());
            }
            std::thread::sleep(std::time::Duration::from_millis(2));
            continue;
        };
        attempts += 1;
        let task = admission.invocation.id.task.clone();
        let mut value = 1_i64;
        for input in &admission.inputs {
            if input.edge.kind != EdgeKind::Data {
                continue;
            }
            match &input.evidence {
                Some(evidence) => {
                    let outputs = engine.outputs(&evidence.commit).map_err(engine_error)?;
                    let bytes = &outputs[0].bytes;
                    value += serde_json::from_slice::<i64>(bytes).unwrap_or(0);
                }
                None => value += 100,
            }
        }
        let status = if task.starts_with("fail")
            || (task.starts_with("flaky") && admission.retries_used == 0)
        {
            Status::Failed {
                class: if task.starts_with("fail") {
                    "task"
                } else {
                    RETRY_CLASS
                }
                .into(),
                body_started: BodyStarted::Yes,
                retry_after_ms: None,
            }
        } else {
            Status::Succeeded
        };
        let outputs = match status {
            Status::Succeeded => vec![Output::inline(
                RETURN_SLOT,
                &default_codec_contract(),
                value.to_string().into_bytes(),
            )],
            Status::Failed { .. } => Vec::new(),
        };
        engine
            .complete(&Envelope {
                fence: admission.fence.clone(),
                commit: format!("c-{}", admission.fence.attempt),
                status,
                outputs,
                report: Vec::new(),
                checks: Vec::new(),
                evaluation: None,
                empty: Vec::new(),
                paced: Vec::new(),
                capture: None,
                consumption: None,
                expanded: None,
            })
            .map_err(engine_error)?;
    }
    Err(Error::Engine("scripted worker did not settle".into()))
}

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "rf-engine-{name}-{}-{:?}",
            std::process::id(),
            std::time::SystemTime::now()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn db(&self) -> PathBuf {
        self.0.join("engine.sqlite3")
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn args(words: &[&str], db: &Path) -> Vec<OsString> {
    let mut args: Vec<OsString> = words.iter().map(OsString::from).collect();
    args.extend(["--db".into(), db.as_os_str().to_owned()]);
    args
}

fn reply(outcome: Result<Outcome>) -> (Value, u8) {
    match outcome {
        Ok(Outcome::Reply(json, code)) => (json, code),
        Ok(Outcome::Exit(_) | Outcome::Legacy(_)) => panic!("expected a reply"),
        Err(error) => panic!("{}", error.message()),
    }
}

fn failure(outcome: Result<Outcome>) -> String {
    match outcome {
        Err(error) => error.message().into_owned(),
        Ok(_) => panic!("expected a refusal"),
    }
}

const RUN: &[&str] = &["run", "--python", "/usr/bin/python3"];

#[test]
fn submit_list_inspect_explain_and_cancel_many_runs_in_one_sqlite_deployment() {
    let scratch = Scratch::new("surface");
    let db = scratch.db();
    let raw = frame(&CHAIN);
    let submit = |run: &[&str]| {
        let mut words = RUN.to_vec();
        words.extend(["--slots", "0"]);
        words.extend(run);
        dispatch(args(&words, &db), raw.as_bytes(), None)
    };
    let (first, code) = reply(submit(&["--run", "nightly"]));
    assert_eq!(code, 0);
    assert_eq!(first["run"], "nightly");
    assert_eq!(first["state"], "active");
    assert_eq!(first["tasks"]["a"]["state"], "ready");
    assert_eq!(first["tasks"]["b"]["state"], "waiting");
    // Idempotent by run name; a generated name each time with --new-run.
    assert_eq!(
        reply(submit(&["--run", "nightly"])).0["revision"],
        first["revision"]
    );
    let generated = reply(submit(&["--new-run"])).0["run"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(generated, "nightly");

    let (list, _) = reply(dispatch(args(&["runs", "list"], &db), &b""[..], None));
    let runs: Vec<&str> = list["runs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|run| run["run"].as_str().unwrap())
        .collect();
    let mut expected = vec!["nightly", generated.as_str()];
    expected.sort_unstable();
    assert_eq!(runs, expected);
    let (page, _) = reply(dispatch(
        args(&["runs", "list", "--limit", "1"], &db),
        &b""[..],
        None,
    ));
    assert_eq!(page["runs"].as_array().unwrap().len(), 1);
    assert_eq!(page["next"], expected[0]);

    let (inspect, _) = reply(dispatch(
        args(&["inspect", "--run", "nightly"], &db),
        &b""[..],
        None,
    ));
    assert_eq!(inspect["counts"], json!({"ready": 1, "waiting": 2}));

    let (explained, _) = reply(dispatch(
        args(&["explain", "--run", "nightly", "--task", "c"], &db),
        &b""[..],
        None,
    ));
    assert_eq!(explained["state"], "waiting");
    assert_eq!(explained["guards"][0]["verdict"], "not_evaluated");
    assert_eq!(explained["decisive"]["verdict"], "wait");
    assert_eq!(
        explained["predecessors"],
        json!([{"task": "a", "state": "ready"}, {"task": "b", "state": "waiting"}])
    );
    // A ready task any worker may run: without a worker, the guards of a
    // worker (1, 5, 6) are not evaluated and none decides.
    let (admissible, _) = reply(dispatch(
        args(&["explain", "--run", "nightly", "--task", "a"], &db),
        &b""[..],
        None,
    ));
    assert_eq!(admissible["decisive"], Value::Null, "{admissible}");
    for guard in admissible["guards"].as_array().unwrap() {
        let name = guard["guard"].as_str().unwrap();
        let expected = if ["1 ", "5 ", "6 "].iter().any(|n| name.starts_with(n)) {
            "not_evaluated"
        } else {
            "admit"
        };
        assert_eq!(guard["verdict"], expected, "{guard}");
    }

    let (cancelled, code) = reply(dispatch(
        args(&["cancel", "--run", "nightly", "a"], &db),
        &b""[..],
        None,
    ));
    assert_eq!(
        (cancelled["outcome"].as_str(), code),
        (Some("cancelled_before_dispatch"), 0)
    );
    let (whole, _) = reply(dispatch(
        args(&["cancel", "--run", &generated], &db),
        &b""[..],
        None,
    ));
    assert_eq!(whole["outcome"], "cancelled");
    let (missing, code) = reply(dispatch(
        args(&["cancel", "--run", "absent"], &db),
        &b""[..],
        None,
    ));
    assert_eq!((missing["found"].as_bool(), code), (Some(false), 1));
    // The other run is untouched by either cancellation.
    let (after, _) = reply(dispatch(
        args(&["inspect", "--run", &generated], &db),
        &b""[..],
        None,
    ));
    assert_eq!(after["state"], "cancelled");

    // Without a linked worker loop only submission is available.
    let mut words = RUN.to_vec();
    words.extend(["--slots", "2"]);
    assert!(
        failure(dispatch(args(&words, &db), raw.as_bytes(), None)).starts_with("ENGINE_NOT_LINKED")
    );
    // A keyed-children plan is submitted to the engine like any other:
    // its one task, and no child before the producer's success seals them.
    let mut words = RUN.to_vec();
    words.extend(["--slots", "0", "--run", "keyed"]);
    let (keyed, _) = reply(dispatch(args(&words, &db), KEYED.as_bytes(), None));
    assert_eq!(keyed["route"], "engine");
    assert_eq!(keyed["task_count"], 1);
    assert_eq!(keyed["tasks"]["discover"]["state"], "ready");
    assert!(keyed.get("keyed_children").is_none());
    let mut words = RUN.to_vec();
    words.extend(["--slots", "0"]);
    // A first run pinned to a provisioned deployment is admitted only by the
    // PreviewStore route, so even a plain plan goes back with it; with engine-only
    // bounds the pin is a usage error.
    let mut pinned = RUN.to_vec();
    pinned.extend(["--expect-incarnation", "provisioned"]);
    match dispatch(args(&pinned, &db), raw.as_bytes(), None) {
        Ok(Outcome::Legacy(bytes)) => assert_eq!(bytes, raw.as_bytes()),
        _ => panic!("a pinned first run stayed on the engine"),
    }
    pinned.extend(["--slots", "0"]);
    assert!(matches!(
        dispatch(args(&pinned, &db), raw.as_bytes(), None),
        Err(Error::Usage)
    ));
    // A pickle codec runs only under the trust policy: refused before
    // anything is written, and admitted with --trust-codecs.
    let pickled = frame(&[
        r#"{"name":"a","inputs":{},"output_codec":{"id":"pickle","version":1,"max_bytes":64}}"#,
    ]);
    let fresh = scratch.0.join("trust.sqlite");
    let message = failure(dispatch(args(&words, &fresh), pickled.as_bytes(), None));
    assert!(
        message.starts_with("TRUST_POLICY_FORBIDS_CODEC:"),
        "{message}"
    );
    assert!(!fresh.exists());
    words.push("--trust-codecs");
    let (submitted, _) = reply(dispatch(args(&words, &fresh), pickled.as_bytes(), None));
    assert_eq!(submitted["tasks"]["a"]["state"], "ready");
}

#[test]
fn older_recovery_and_linked_resume_forms_name_their_engine_command() {
    let scratch = Scratch::new("forms");
    let db = scratch.db();
    let mut words = RUN.to_vec();
    words.extend(["--slots", "0"]);
    reply(dispatch(args(&words, &db), frame(&CHAIN).as_bytes(), None));
    let before = std::fs::read(&db).unwrap();
    let path = db.display().to_string();
    let target = scratch.0.join("copy.sqlite");
    let target = target.to_str().unwrap();
    let refused = |words: &[&str]| -> String {
        let all: Vec<OsString> = words.iter().map(OsString::from).collect();
        match refuse_engine_store(&all) {
            Err(Error::Engine(message)) => message,
            other => panic!("{words:?}: {other:?}"),
        }
    };
    for (old, restore) in [
        (
            vec!["recovery-status", "--db", &path],
            format!("rflow restore status --db {path};"),
        ),
        (
            vec![
                "recovery-deactivate",
                "--db",
                &path,
                "--expect-incarnation",
                "i",
            ],
            format!("rflow restore deactivate --db {path} --expect-incarnation i;"),
        ),
        (
            vec![
                "recovery-copy",
                "--db",
                &path,
                "--target-db",
                target,
                "--expect-incarnation",
                "i",
                "--artifact-root",
                "/cas",
            ],
            format!("rflow restore copy --db {path} --target-db {target} --expect-incarnation i;"),
        ),
        (
            vec![
                "recovery-activate",
                "--db",
                &path,
                "--expect-incarnation",
                "i",
                "--artifact-root",
                "/cas",
            ],
            format!(
                "rflow restore activate --db {path} --expect-incarnation i --artifact-root /cas;"
            ),
        ),
    ] {
        let message = refused(&old);
        assert!(message.starts_with("ENGINE_RECOVERY_FORM: "), "{message}");
        assert!(message.contains(&format!("Run: {restore}")), "{message}");
    }
    let message = refused(&["resume-linked", "--db", &path, "--artifact-root", "/cas"]);
    assert!(message.starts_with("ENGINE_RESUME_FORM: "), "{message}");
    assert!(
        message.contains(&format!(
            "Run: rflow resume SOURCE --db {path} --artifact-root /cas --run-id "
        )),
        "{message}"
    );
    // A form without an engine command keeps the generic refusal.
    assert!(refused(&["catalog-like", "--db", &path]).starts_with("ENGINE_ROUTE_UNAVAILABLE"));
    assert_eq!(std::fs::read(&db).unwrap(), before);
    assert!(!scratch.0.join("copy.sqlite").exists());
}

#[test]
fn a_plain_run_goes_to_the_old_route_only_for_a_store_the_old_route_opens() {
    let scratch = Scratch::new("PreviewStore");
    let db = scratch.db();
    let raw = frame(&CHAIN);
    // A store the PreviewStore route wrote is that route's to continue or refuse.
    drop(flow_store::native_task::SqliteTaskStore::initialize(&db, "old").unwrap());
    match dispatch(args(RUN, &db), raw.as_bytes(), None) {
        Ok(Outcome::Legacy(bytes)) => assert_eq!(bytes, raw.as_bytes()),
        _ => panic!("a PreviewStore database did not go back to its route"),
    }
    // An engine deployment restamped with the PreviewStore route's or an unknown
    // format belongs to neither route: it stays with the engine, which
    // refuses it by name (tools/tests/installed_engine_store.py checks the
    // installed commands; this build has no worker loop), and it is unchanged.
    let engine = scratch.0.join("restamped.sqlite");
    let store = flow_store::v2::SqliteStore::initialize(&engine, "other").unwrap();
    for version in [70, 106, flow_store_api::schema::FORMAT + 1] {
        store
            .connection()
            .execute_batch(&format!("PRAGMA user_version = {version};"))
            .unwrap();
        let before = std::fs::read(&engine).unwrap();
        for verb in ["run", "resume"] {
            let mut words = RUN.to_vec();
            words[0] = verb;
            assert!(
                !matches!(
                    dispatch(args(&words, &engine), raw.as_bytes(), None),
                    Ok(Outcome::Legacy(_))
                ),
                "format {version}: {verb} went to the PreviewStore route"
            );
            words.extend(["--slots", "0"]);
            let message = failure(dispatch(args(&words, &engine), raw.as_bytes(), None));
            assert!(
                message.starts_with("ENGINE_STORE_FORMAT:"),
                "{version}: {message}"
            );
        }
        assert_eq!(std::fs::read(&engine).unwrap(), before);
    }
}

#[test]
fn an_old_format_store_is_refused_by_name_and_left_unchanged() {
    let scratch = Scratch::new("format");
    let db = scratch.db();
    {
        let store = flow_store::v2::SqliteStore::initialize(&db, "other").unwrap();
        store
            .connection()
            .execute_batch("PRAGMA user_version = 7;")
            .unwrap();
    }
    let before = std::fs::read(&db).unwrap();
    let mut words = RUN.to_vec();
    words.extend(["--slots", "0"]);
    let message = failure(dispatch(args(&words, &db), frame(&CHAIN).as_bytes(), None));
    assert!(message.starts_with("ENGINE_STORE_FORMAT:"), "{message}");
    assert!(
        message.contains("stores are never converted")
            && !message
                .split('(')
                .skip(1)
                .any(|rest| rest.starts_with('D')
                    && rest[1..].starts_with(|c: char| c.is_ascii_digit())),
        "{message}"
    );
    assert_eq!(std::fs::read(&db).unwrap(), before);
    assert!(
        failure(dispatch(
            args(&["runs", "list"], &scratch.0.join("none")),
            &b""[..],
            None
        ))
        .starts_with("ENGINE_STORE_MISSING")
    );
}

#[test]
fn a_linked_executor_runs_branching_tolerant_joins_retries_and_resume() {
    let scratch = Scratch::new("execute");
    let db = scratch.db();
    let raw = frame(&[
        r#"{"name":"a","inputs":{}}"#,
        r#"{"name":"fail_b","inputs":{"x":"a"}}"#,
        r#"{"name":"flaky_c","inputs":{"x":"a"},"retry":{"delay_ms":1}}"#,
        r#"{"name":"j","inputs":{"b":"fail_b","c":"flaky_c"},"optional_inputs":["b","c"],"trigger_rule":"all_done"}"#,
        r#"{"name":"skipped","inputs":{"x":"fail_b"}}"#,
        r#"{"name":"tail","inputs":{},"after":["flaky_c"]}"#,
    ]);
    let mut words = RUN.to_vec();
    words.extend(["--slots", "3", "--run", "one"]);
    let (report, code) = reply(dispatch(args(&words, &db), raw.as_bytes(), Some(&Scripted)));
    let tasks = &report["tasks"];
    assert_eq!(tasks["a"]["value"], 1);
    assert_eq!(tasks["fail_b"]["state"], "failed");
    assert_eq!(tasks["flaky_c"]["value"], 2);
    assert_eq!(tasks["flaky_c"]["retries_used"], 1);
    // The failed branch's optional input arrives as None.
    assert_eq!(tasks["j"]["value"], 1 + 100 + 2);
    assert_eq!(tasks["skipped"]["state"], "upstream_failed");
    assert_eq!(tasks["tail"]["value"], 1);
    assert_eq!((report["state"].as_str(), code), (Some("failed"), 1));

    // Stop after one attempt, then resume the same run: nothing reruns.
    let chain = frame(&CHAIN);
    let mut words = RUN.to_vec();
    words.extend(["--run", "two", "--max-attempts", "1", "--workers", "4"]);
    let (stopped, _) = reply(dispatch(
        args(&words, &db),
        chain.as_bytes(),
        Some(&Scripted),
    ));
    assert_eq!(
        stopped["counts"],
        json!({"ready": 1, "succeeded": 1, "waiting": 1})
    );
    let resume = |run: &str, plan: &str| {
        let mut words = vec!["resume", "--python", "/usr/bin/python3", "--run", run];
        words.extend(["--slots", "1"]);
        dispatch(args(&words, &db), plan.as_bytes(), Some(&Scripted))
    };
    let (resumed, code) = reply(resume("two", &chain));
    assert_eq!((resumed["state"].as_str(), code), (Some("succeeded"), 0));
    assert_eq!(resumed["tasks"]["a"]["attempts"], 1);
    assert_eq!(resumed["tasks"]["c"]["value"], 3);
    assert!(
        failure(resume("two", &frame(&[r#"{"name":"a","inputs":{}}"#])))
            .starts_with("ENGINE_RESUME_MISMATCH")
    );
    assert!(failure(resume("absent", &chain)).starts_with("ENGINE_RUN_NOT_FOUND"));
}

/// A plain `run` (no `--run`, no `--new-run`) is the one command a scheduled
/// job repeats: it continues the one unfinished run of its plan revision,
/// starts the next run when there is none, and refuses when there are
/// several. `resume` chooses the same run and never starts one.
#[test]
fn a_plain_run_continues_the_one_unfinished_run_and_otherwise_starts_the_next() {
    let scratch = Scratch::new("plain");
    let db = scratch.db();
    let chain = frame(&CHAIN);
    let call = |extra: &[&str], plan: &str| {
        let mut words = RUN.to_vec();
        words.extend(extra);
        dispatch(args(&words, &db), plan.as_bytes(), Some(&Scripted))
    };
    let resume = |extra: &[&str], plan: &str| {
        let mut words = vec!["resume", "--python", "/usr/bin/python3"];
        words.extend(extra);
        dispatch(args(&words, &db), plan.as_bytes(), Some(&Scripted))
    };
    let revision = lower(&parse(&chain), None).unwrap().plan.revision();
    let key = |n: u32| format!("run-{}-{n}", &revision["sha256:".len()..][..16]);

    // Stopped after one attempt, then continued: `a` does not run again.
    let (stopped, code) = reply(call(&["--max-attempts", "1"], &chain));
    assert_eq!((stopped["run"].as_str(), code), (Some(key(1).as_str()), 1));
    assert_eq!(stopped["action"], "started");
    let (continued, code) = reply(call(&[], &chain));
    assert_eq!(
        (continued["run"].as_str(), code),
        (Some(key(1).as_str()), 0)
    );
    assert_eq!(continued["action"], "continued");
    assert_eq!(continued["state"], "succeeded");
    assert_eq!(continued["tasks"]["a"]["attempts"], 1);
    // Nothing is unfinished: the next plain run starts the next run, and a
    // plain resume reports the newest run with nothing to do.
    let (next, code) = reply(call(&[], &chain));
    assert_eq!((next["run"].as_str(), code), (Some(key(2).as_str()), 0));
    assert_eq!(next["action"], "started");
    let (nothing, code) = reply(resume(&["--slots", "1"], &chain));
    assert_eq!((nothing["run"].as_str(), code), (Some(key(2).as_str()), 0));
    assert_eq!(nothing["action"], "none");
    // A repeated request key whose run finished has nothing to do.
    let (keyed, _) = reply(call(&["--run", "daily-1"], &chain));
    assert_eq!(keyed["action"], "started");
    let (again, code) = reply(call(&["--run", "daily-1"], &chain));
    assert_eq!((again["action"].as_str(), code), (Some("none"), 0));
    assert!(matches!(
        call(&["--run", "daily-1", "--new-run"], &chain),
        Err(Error::Usage)
    ));

    // A terminal failure is finished: the next plain run starts a new run.
    let failing = frame(&[r#"{"name":"fail_a","inputs":{}}"#]);
    let (failed, code) = reply(call(&[], &failing));
    assert_eq!((failed["state"].as_str(), code), (Some("failed"), 1));
    let (after_failure, _) = reply(call(&["--slots", "0"], &failing));
    assert_eq!(after_failure["action"], "started");
    assert_ne!(after_failure["run"], failed["run"]);
    // A cancelled run is finished too, even with work left.
    let submitted = after_failure["run"].as_str().unwrap().to_owned();
    reply(dispatch(
        args(&["cancel", "--run", &submitted], &db),
        &b""[..],
        None,
    ));
    let (after_cancel, _) = reply(call(&["--slots", "0"], &failing));
    assert_eq!(after_cancel["action"], "started");
    assert_ne!(after_cancel["run"].as_str(), Some(submitted.as_str()));
    // A changed plan revision does not continue the other revision's
    // unfinished run (it cannot): it starts its own.
    let (other, _) = reply(call(&["--slots", "0"], &chain));
    assert_eq!(other["action"], "started");
    assert_eq!(other["run"].as_str(), Some(key(3).as_str()));

    // Two unfinished runs of the revision: plain run and resume refuse,
    // name both and write nothing.
    let (extra, _) = reply(call(&["--new-run", "--slots", "0"], &chain));
    let extra = extra["run"].as_str().unwrap().to_owned();
    let before = std::fs::read(&db).unwrap();
    for refused in [call(&[], &chain), resume(&["--slots", "1"], &chain)] {
        let message = failure(refused);
        assert!(message.starts_with("ENGINE_RUNS_UNFINISHED: "), "{message}");
        assert!(
            message.contains(&extra) && message.contains(&key(3)),
            "{message}"
        );
        assert!(message.contains("--new-run"), "{message}");
    }
    assert_eq!(std::fs::read(&db).unwrap(), before);
    // Cancelling one leaves the other as the one to continue.
    reply(dispatch(
        args(&["cancel", "--run", &extra], &db),
        &b""[..],
        None,
    ));
    let (only, _) = reply(call(&[], &chain));
    assert_eq!(
        (only["run"].as_str(), only["action"].as_str()),
        (Some(key(3).as_str()), Some("continued"))
    );

    // `inspect` without `--run` does not pick one of several runs: it
    // refuses, naming the runs newest first, and writes nothing.
    let (list, _) = reply(dispatch(args(&["runs", "list"], &db), &b""[..], None));
    let mut runs: Vec<(i64, String)> = list["runs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|run| {
            (
                run["created_at_ms"].as_i64().unwrap(),
                run["run"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    runs.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    let newest: Vec<&str> = runs.iter().take(5).map(|(_, run)| run.as_str()).collect();
    let before = std::fs::read(&db).unwrap();
    let message = failure(dispatch(args(&["inspect"], &db), &b""[..], None));
    assert!(message.starts_with("ENGINE_RUN_REQUIRED: "), "{message}");
    assert!(
        message.contains(&format!(
            "{} runs in this deployment; newest first: {}{};",
            runs.len(),
            newest.join(", "),
            if runs.len() > newest.len() {
                ", ..."
            } else {
                ""
            }
        )),
        "{message}"
    );
    assert!(message.contains("--run-id RUN"), "{message}");
    assert_eq!(std::fs::read(&db).unwrap(), before);
}

/// A held task keeps the run unfinished: a plain run moves the other work,
/// reports the hold and starts no new run; the held task is never repeated.
#[test]
fn a_plain_run_continues_around_a_hold_and_never_repeats_it() {
    use flow_model::native_task::Recovery;

    let scratch = Scratch::new("plain-held");
    let db = scratch.db();
    let plan = frame(&[r#"{"name":"a","inputs":{}}"#, r#"{"name":"z","inputs":{}}"#]);
    let call = |extra: &[&str]| {
        let mut words = RUN.to_vec();
        words.extend(extra);
        dispatch(args(&words, &db), plan.as_bytes(), Some(&Scripted))
    };
    let (submitted, _) = reply(call(&["--slots", "0"]));
    let run = submitted["run"].as_str().unwrap().to_owned();
    {
        let mut engine = Engine::open(open_sqlite(&db, false).unwrap()).unwrap();
        let worker = engine.register_worker("lost", "host").unwrap();
        let id = InvocationId {
            run: run.clone(),
            revision: submitted["revision"].as_str().unwrap().into(),
            task: "a".into(),
        };
        engine
            .claim(&worker, &Selector::only(&id), 1)
            .unwrap()
            .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(20));
        assert_eq!(engine.recover_expired(&id).unwrap(), Recovery::Held);
    }
    let (continued, code) = reply(call(&[]));
    assert_eq!(continued["run"].as_str(), Some(run.as_str()));
    assert_eq!(
        (
            continued["action"].as_str(),
            continued["state"].as_str(),
            code
        ),
        (Some("continued"), Some("blocked"), 1)
    );
    assert_eq!(continued["tasks"]["z"]["state"], "succeeded");
    assert_eq!(continued["tasks"]["a"]["state"], "held");
    let (still, code) = reply(call(&[]));
    assert_eq!(still["run"].as_str(), Some(run.as_str()));
    assert_eq!(
        (still["action"].as_str(), still["state"].as_str(), code),
        (Some("none"), Some("blocked"), 1)
    );
    assert_eq!(still["tasks"]["a"]["attempts"], 1);
    let (list, _) = reply(dispatch(args(&["runs", "list"], &db), &b""[..], None));
    assert_eq!(list["runs"].as_array().unwrap().len(), 1);
}

/// Concurrent plain starts that read the same runs choose the same request
/// key, so one admission wins and the other replays it.
#[test]
fn concurrent_plain_starts_choose_one_key() {
    let scratch = Scratch::new("plain-race");
    let db = scratch.db();
    let lowered = lower(&parse(&frame(&CHAIN)), None).unwrap();
    let revision = lowered.plan.revision();
    let mut first = Engine::open(open_sqlite(&db, true).unwrap()).unwrap();
    let mut second = Engine::open(open_sqlite(&db, true).unwrap()).unwrap();
    let (Choice::Start(one), Choice::Start(two)) = (
        choose_run(&mut first, &revision).unwrap(),
        choose_run(&mut second, &revision).unwrap(),
    ) else {
        panic!("an empty deployment starts a run");
    };
    assert_eq!(one, two);
    let request = flow_engine::RunRequest {
        run: Some(one.clone()),
        ..lowered.request.clone()
    };
    assert!(!first.submit(&lowered.plan, &request).unwrap().replayed);
    assert!(second.submit(&lowered.plan, &request).unwrap().replayed);
    // Whoever reads afterwards continues that run.
    match choose_run(&mut second, &revision).unwrap() {
        Choice::Continue(row) => assert_eq!(row.run, one),
        other => panic!("expected a continuation, got {other:?}"),
    }
    // A key is never reused, whatever revision holds it.
    let taken = |run: &str| RunRow {
        run: run.into(),
        revision: "sha256:other".into(),
        parameters: String::new(),
        created_at_ms: 0,
        deadline_at_ms: None,
        max_running: None,
        tasks: 0,
        sealed: true,
        cancel_requested_at_ms: None,
        flow: None,
        context: None,
    };
    assert_eq!(
        plain_run_key(
            &[taken("run-0123456789abcdef-1")],
            "sha256:0123456789abcdef00"
        ),
        "run-0123456789abcdef-2"
    );
}

/// The same surface over the PostgreSQL v2 store. The gate provides a fresh
/// database through `RUSTFLOW_TEST_ENGINE_POSTGRES` (a socket DSN).
#[test]
#[ignore = "needs the socket PostgreSQL fixture"]
fn postgres_engine_surface_submits_lists_inspects_explains_cancels_and_executes() {
    let dsn = std::env::var("RUSTFLOW_TEST_ENGINE_POSTGRES").expect("socket DSN");
    let target = Target::Postgres(Box::new(SocketEndpoint::parse(&dsn).unwrap()));
    let plan = routed(&frame(&CHAIN), true).unwrap();
    let submit = |run: &str| {
        let lowered = lower(&plan, Some(run)).unwrap();
        with_engine!(&target, true, |engine| engine
            .submit(&lowered.plan, &lowered.request)
            .map_err(engine_error)?)
        .unwrap()
    };
    let first = submit("pg-a");
    assert_eq!(
        submit("pg-a"),
        Submitted {
            replayed: true,
            ..first.clone()
        }
    );
    submit("pg-b");
    let runs: Vec<String> = with_engine!(&target, false, |engine| engine.runs(None, 10).unwrap())
        .unwrap()
        .into_iter()
        .map(|row| row.run)
        .collect();
    assert_eq!(runs, ["pg-a", "pg-b"]);
    let submitted = report(&target, "pg-a").unwrap();
    assert_eq!(submitted.json["counts"], json!({"ready": 1, "waiting": 2}));
    let explained =
        with_engine!(&target, false, |engine| explain(engine, "pg-a", "b", None)?).unwrap();
    assert_eq!(explained["decisive"]["verdict"], "wait");
    let cancelled = with_engine!(&target, false, |engine| cancel(engine, "pg-b", None)?).unwrap();
    assert_eq!(cancelled["outcome"], "cancelled");
    let job = Job {
        target: &target,
        run: "pg-a",
        python: Path::new("/usr/bin/python3"),
        slots: 1,
        stop_after_attempts: None,
        mode: JobMode::Execute,
        artifacts: Default::default(),
        trusted: false,
        lease_ms: None,
        stop: None,
    };
    Scripted.run(&job).unwrap();
    let done = report(&target, "pg-a").unwrap();
    assert!(done.all_succeeded);
    assert_eq!(done.json["tasks"]["c"]["value"], 3);
    assert_eq!(report(&target, "pg-b").unwrap().json["state"], "cancelled");
}

/// A run command naming its deployment by a profile (`rflow ... --target T`
/// resolves to `--profile FILE`) is the engine's, without opening a store.
#[test]
fn profile_named_run_commands_are_the_engines() {
    for line in [
        &["inspect", "--profile", "/nowhere/p.json"][..],
        &["inspect-attempts", "--profile", "/nowhere/p.json"],
        &["cancel-run", "--backend", "team"],
        &["cancel", "extract", "--profile", "/nowhere/p.json"],
        &[
            "inspect-materialization",
            "sales:orders",
            "--backend",
            "team",
        ],
    ] {
        let line: Vec<OsString> = line.iter().map(OsString::from).collect();
        assert!(owns(&line).unwrap(), "{line:?}");
    }
}

use flow_engine::Submitted;

/// `recovery list | inspect | resolve` over a real SQLite deployment: a lost
/// once-only dispatch is listed, inspected, released, authorised once and,
/// in a second run, reconciled from a retained result file.
#[test]
fn recovery_lists_inspects_and_resolves_engine_holds() {
    use flow_engine::WriteScope;
    use flow_model::native_task::Recovery;

    assert!(owns(&args(&["recovery", "list"], Path::new("x"))).unwrap());
    assert!(owns(&args(&["recovery", "resolve"], Path::new("x"))).unwrap());
    // The positional verbs of the route-based stores are not the engine's.
    let old = ["recovery", "list", "tasks.db"].map(OsString::from);
    assert!(!owns(&old).unwrap());
    assert!(!owns(&args(&["recovery", "hold"], Path::new("x"))).unwrap());

    let scratch = Scratch::new("recovery");
    let db = scratch.db();
    let mut lowered = lower(
        &parse(&frame(&[
            r#"{"name":"a","inputs":{},"once":[{"asset":"wh:orders","partition":"d1"}]}"#,
            CHAIN[1],
        ])),
        None,
    )
    .unwrap();
    assert!(lowered.plan.tasks[0].once);
    let slot = lowered.plan.tasks[0].outputs[0].clone();
    let mut engine = Engine::open(open_sqlite(&db, true).unwrap()).unwrap();
    let request = |run: &str| flow_engine::RunRequest {
        run: Some(run.into()),
        ..lowered.request.clone()
    };
    let first = engine.submit(&lowered.plan, &request("first")).unwrap();
    let worker = engine.register_worker("worker", "host").unwrap();
    let a = InvocationId {
        run: first.run.clone(),
        revision: first.revision.clone(),
        task: "a".into(),
    };
    let lose = |engine: &mut Engine<flow_store::v2::SqliteStore>, id: &InvocationId| {
        let admission = engine
            .claim(&worker, &Selector::only(id), 1)
            .unwrap()
            .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(20));
        assert_eq!(engine.recover_expired(id).unwrap(), Recovery::Held);
        admission
    };
    lose(&mut engine, &a);
    let call = |words: &[&str]| dispatch(args(words, &db), &b""[..], None);

    let (list, code) = reply(call(&["recovery", "list"]));
    assert_eq!((code, list["route"].as_str()), (0, Some("engine")));
    assert_eq!(list["holds"].as_array().unwrap().len(), 1);
    assert_eq!(list["holds"][0]["run"], "first");
    assert_eq!(list["holds"][0]["reason"], "prior_dispatch_unresolved");
    assert_eq!(list["next"], Value::Null);
    let (page, _) = reply(call(&["recovery", "list", "--limit", "1"]));
    assert_eq!(page["next"], "first/a/1");
    let (rest, _) = reply(call(&["recovery", "list", "--after", "first/a/1"]));
    assert!(rest["holds"].as_array().unwrap().is_empty());

    let on = ["recovery", "inspect", "--run", "first", "--task", "a"];
    let (view, code) = reply(call(&on));
    assert_eq!(code, 0);
    assert_eq!(view["decides_invocation"], true);
    assert_eq!(view["invocation"]["state"], "held");
    assert_eq!(view["reservations"][0]["state"], "held");
    assert_eq!(view["reservations"][0]["name"], "wh:orders");
    assert_eq!(view["once_admissions"][0]["state"], "admitted");
    let (missing, code) = reply(call(&[
        "recovery", "inspect", "--run", "first", "--task", "b",
    ]));
    assert_eq!((code, &missing["found"]), (1, &Value::Bool(false)));

    let resolve = |action: &str, more: &[&str]| {
        let mut words = vec![
            "recovery",
            "resolve",
            "--run",
            "first",
            "--task",
            "a",
            "--epoch",
            "1",
            "--actor",
            "operator",
            "--explanation",
            "assessed",
            "--action",
            action,
        ];
        words.extend(more);
        call(&words)
    };
    let evidence = blob_digest(b"assessment");
    // Each refusal names what is wrong and how to fix it, and records
    // nothing: an unknown action, a flag of another action, a missing or
    // wrong risk, a missing result, missing evidence, a malformed digest.
    let refused = |words: Result<Outcome>, part: &str| {
        let message = failure(words);
        assert!(
            message.starts_with("ENGINE_RESOLUTION_INVALID: ")
                && message.contains(part)
                && message.ends_with("nothing was recorded"),
            "{message}"
        );
    };
    refused(
        resolve("keep", &[]),
        "unknown --action \"keep\"; use one of",
    );
    refused(
        resolve("abandon", &["--risk", "x"]),
        "--risk applies only to authorise-repeat",
    );
    refused(
        resolve("authorise-repeat", &[]),
        "give --risk possible_overlap_and_duplicate_effects",
    );
    refused(
        resolve("authorise-repeat", &["--risk", "none"]),
        "give --risk possible_overlap_and_duplicate_effects",
    );
    refused(
        resolve("reconcile-completion", &["--evidence", &evidence]),
        "needs one of --value JSON",
    );
    refused(
        resolve("release-exclusion", &[]),
        "give --evidence with the sha256:",
    );
    refused(
        resolve("release-exclusion", &["--evidence", "assessment"]),
        "--evidence must be a digest",
    );
    // A malformed command line names the option at fault.
    for (words, part) in [
        (
            &["recovery", "list", "--bogus", "x"][..],
            "--bogus is not an option",
        ),
        (
            &["recovery", "list", "--limit", "0"][..],
            "--limit must be a whole number",
        ),
        (
            &["recovery", "list", "--after", "first"][..],
            "--after must be RUN/TASK/EPOCH",
        ),
        (
            &["recovery", "inspect", "--run", "first"][..],
            "give --run and --task",
        ),
        (
            &["recovery", "inspect", "--run", "first", "--run", "x"][..],
            "--run is given twice",
        ),
        (
            &["recovery", "resolve", "--epoch", "-1"][..],
            "--epoch must be a positive",
        ),
        (
            &["recovery", "resolve", "--explanation", ""][..],
            "--explanation needs a non-empty value",
        ),
    ] {
        let message = failure(call(words));
        assert!(
            message.starts_with("ENGINE_RECOVERY_USAGE: ") && message.contains(part),
            "{message}"
        );
    }
    // The actor is a name; the explanation is a sentence.
    let audit = |actor: &str, explanation: &str| {
        call(&[
            "recovery",
            "resolve",
            "--run",
            "first",
            "--task",
            "a",
            "--epoch",
            "1",
            "--actor",
            actor,
            "--explanation",
            explanation,
            "--action",
            "release-exclusion",
            "--evidence",
            &evidence,
        ])
    };
    refused(
        audit("Jane Doe", "assessed"),
        "--actor must be a name without spaces",
    );
    refused(audit(&"a".repeat(129), "assessed"), "at most 128 bytes");
    refused(
        audit("jane", "two\nlines"),
        "--explanation must be a non-blank sentence",
    );
    refused(
        audit("jane", "   "),
        "--explanation must be a non-blank sentence",
    );
    refused(audit("jane", &"é".repeat(1025)), "at most 2048 bytes");
    let (released, _) = reply(audit(
        "ops@example.com",
        "Checked the warehouse: the d1 load never started, so its rows are safe to release.",
    ));
    assert_eq!(released["replayed"], false);
    assert_eq!(released["resolution"]["actor"], "ops@example.com");
    assert_eq!(
        released["resolution"]["explanation"],
        "Checked the warehouse: the d1 load never started, so its rows are safe to release."
    );
    assert_eq!(released["resolution"]["action"], "release_exclusion");
    assert_eq!(released["after"]["invocation"]["state"], "held");
    assert_eq!(released["after"]["reservations"][0]["state"], "released");
    let risk = ["--risk", flow_engine::REPEAT_RISK];
    let (authorised, _) = reply(resolve("authorise-repeat", &risk));
    assert_eq!(authorised["replayed"], false);
    assert_eq!(authorised["after"]["invocation"]["state"], "ready");
    assert_eq!(authorised["after"]["invocation"]["epoch"], 2);
    assert_eq!(authorised["after"]["hold"]["state"], "closed");
    assert_eq!(
        reply(resolve("authorise-repeat", &risk)).0["replayed"],
        true
    );
    let stale = failure(resolve("abandon", &[]));
    assert!(
        stale.starts_with("ENGINE_RESOLUTION_REFUSED: stale"),
        "{stale}"
    );
    assert!(
        reply(call(&["recovery", "list"])).0["holds"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    // Reconciliation from a retained result file, on another target.
    lowered.plan.tasks[0].writes = vec![WriteScope::asset("wh:orders", Some("d2"))];
    let second = engine.submit(&lowered.plan, &request("second")).unwrap();
    let a = InvocationId {
        run: second.run.clone(),
        revision: second.revision.clone(),
        task: "a".into(),
    };
    let lost = lose(&mut engine, &a);
    let result = scratch.0.join("result.json");
    let document = |commit: &str| {
        json!({
            "fence": lost.fence,
            "commit": commit,
            "outputs": [{"slot": slot.slot, "codec_contract": slot.codec_contract, "bytes": "1"}],
        })
        .to_string()
    };
    let reconcile = || {
        call(&[
            "recovery",
            "resolve",
            "--run",
            "second",
            "--task",
            "a",
            "--epoch",
            "1",
            "--actor",
            "operator",
            "--explanation",
            "assessed",
            "--action",
            "reconcile-completion",
            "--evidence",
            &evidence,
            "--result",
            result.to_str().unwrap(),
        ])
    };
    assert!(failure(reconcile()).starts_with("ENGINE_RESULT_UNREADABLE"));
    std::fs::write(&result, "{}").unwrap();
    assert!(failure(reconcile()).starts_with("ENGINE_RESULT_INVALID"));
    std::fs::write(&result, document("second-a")).unwrap();
    let (reconciled, _) = reply(reconcile());
    assert_eq!(reconciled["resolution"]["commit"], "second-a");
    assert_eq!(reconciled["after"]["invocation"]["state"], "succeeded");
    assert_eq!(
        reconciled["after"]["once_admissions"][0]["state"],
        "completed"
    );
    assert_eq!(reply(reconcile()).0["replayed"], true);
    std::fs::write(&result, document("another")).unwrap();
    let conflict = failure(reconcile());
    assert!(
        conflict.starts_with("ENGINE_RESOLUTION_REFUSED: conflict"),
        "{conflict}"
    );
    let (inspected, _) = reply(call(&["inspect", "--run", "second"]));
    assert_eq!(inspected["tasks"]["a"]["state"], "succeeded");

    // Reconciliation from an operator-confirmed value, on a third target:
    // the held fence and the value make the result, and only the
    // identical confirmation replays.
    lowered.plan.tasks[0].writes = vec![WriteScope::asset("wh:orders", Some("d3"))];
    let third = engine.submit(&lowered.plan, &request("third")).unwrap();
    let a = InvocationId {
        run: third.run.clone(),
        revision: third.revision.clone(),
        task: "a".into(),
    };
    lose(&mut engine, &a);
    let confirm = |extra: &[&str]| {
        let mut words = vec![
            "recovery",
            "resolve",
            "--run",
            "third",
            "--task",
            "a",
            "--epoch",
            "1",
            "--actor",
            "operator",
            "--explanation",
            "The warehouse shows the load committed 7 rows.",
            "--action",
            "reconcile-completion",
            "--evidence",
            &evidence,
        ];
        words.extend_from_slice(extra);
        call(&words)
    };
    for (extra, part) in [
        (&[][..], "needs one of --value JSON"),
        (
            &["--value", "7", "--result", "x"][..],
            "needs one of --value JSON",
        ),
        (
            &["--value", "7", "--consumed", "txn-7"][..],
            "needs one of --value JSON",
        ),
        (
            &["--value", "7", "--changed-rows", "3"][..],
            "--changed-rows goes with --consumed RECEIPT",
        ),
        // A consumption result reconciles only a consumer task.
        (&["--consumed", "txn-7"][..], "--consumed: "),
        (&["--value", "seven"][..], "--value must be one JSON value"),
        (
            &["--value", r#"{"$":"set"}"#][..],
            "--value must be plain JSON",
        ),
        (
            &["--value", "18446744073709551615"][..],
            "--value must be plain JSON",
        ),
    ] {
        refused(confirm(extra), part);
    }
    refused(
        resolve("abandon", &["--value", "7"]),
        "--result, --value, --consumed and --changed-rows apply only to reconcile-completion",
    );
    let (reconciled, _) = reply(confirm(&["--value", "7"]));
    assert_eq!(reconciled["replayed"], false);
    assert!(
        reconciled["resolution"]["commit"]
            .as_str()
            .unwrap()
            .starts_with("sha256:")
    );
    assert_eq!(reconciled["after"]["invocation"]["state"], "succeeded");
    assert_eq!(
        reconciled["after"]["once_admissions"][0]["state"],
        "completed"
    );
    assert_eq!(reply(confirm(&["--value", "7"])).0["replayed"], true);
    let other = failure(confirm(&["--value", "8"]));
    assert!(
        other.starts_with("ENGINE_RESOLUTION_REFUSED: conflict"),
        "{other}"
    );
    let (inspected, _) = reply(call(&["inspect", "--run", "third"]));
    assert_eq!(inspected["tasks"]["a"]["state"], "succeeded");
    assert_eq!(inspected["tasks"]["a"]["value"], 7);
    // The resolution moved the dependant on: `b` is ready without a worker.
    assert_eq!(inspected["tasks"]["b"]["state"], "ready");
}

/// A run cancellation that reached only settled tasks leaves the run's
/// outcome alone; one that cancelled a task makes the settled run cancelled.
#[test]
fn run_state_is_cancelled_only_when_a_task_was_cancelled() {
    let counts = |states: &[&'static str]| -> BTreeMap<&'static str, u64> {
        states.iter().map(|state| (*state, 1)).collect()
    };
    assert_eq!(run_state(&counts(&["succeeded"]), 0, true), "succeeded");
    assert_eq!(
        run_state(&counts(&["succeeded", "failed"]), 0, true),
        "failed"
    );
    assert_eq!(
        run_state(&counts(&["succeeded", "cancelled"]), 0, true),
        "cancelled"
    );
    assert_eq!(
        run_state(&counts(&["held", "cancelled"]), 0, true),
        "blocked"
    );
    assert_eq!(
        run_state(&counts(&["running", "succeeded"]), 0, true),
        "cancelling"
    );
    assert_eq!(run_state(&counts(&["succeeded"]), 0, false), "succeeded");
}

fn structured(assets: &str, tasks: &[&str]) -> Plan {
    let raw = frame(tasks);
    let raw = format!("{},\"assets\":{assets}}}", &raw[..raw.len() - 1]);
    routed(&raw, true).unwrap_or_else(|codes| panic!("refused {codes:?}: {raw}"))
}

const CUSTOMER: &str = r#"{"dw:customer":{"roles":{"key":["customer_id"],"valid_from":["valid_from"]}},
    "dw:orders":{"roles":{"key":["order_id"]}}}"#;

/// SC03: a plan without structure lowers exactly as before structural
/// columns: no `structure` member in the stored document and the inputs
/// digest of the earlier formula, so its revision is the one it had before
/// structural columns (pinned with the `python-task/v2` definitions).
#[test]
fn a_plan_without_structure_keeps_its_document_and_revision() {
    let plan = parse(&frame(&CHAIN));
    let lowered = lower(&plan, None).unwrap();
    let document = serde_json::to_value(&lowered.plan).unwrap();
    assert!(document.get("structure").is_none(), "{document}");
    for (task, spec) in plan.tasks.iter().zip(&lowered.plan.tasks) {
        assert_eq!(
            spec.inputs,
            digest(
                "rustflow/python-inputs/v1",
                &json!({"inputs": task.inputs, "optional": task.optional_inputs}),
            )
        );
    }
    assert_eq!(
        lowered.plan.revision(),
        // Re-pinned when every slot moved to the default value registry's
        // codec contract; stores are never converted.
        "sha256:3901a42a55a845248fa9a9c1076ba99e31a46ceef0797f628d9ef420860f6795",
        "the revision of a plan without structure changed"
    );
}

/// SC01/SC05: roles and bindings reach the revision; changing any role of a
/// bound asset changes that task's inputs digest only, and changing another
/// asset's roles changes nothing a task declares.
#[test]
fn bound_roles_reach_the_revision_and_only_the_bound_task_changes() {
    let tasks = [
        r#"{"name":"a","inputs":{}}"#,
        r#"{"name":"b","inputs":{"x":"a"},"bind":{"target":{"asset":"dw:customer","uses":{"match":["key"]},"uses_origin":"python"}}}"#,
        r#"{"name":"c","inputs":{"y":"b"}}"#,
    ];
    let first = lower(&structured(CUSTOMER, &tasks), None).unwrap();
    let document = serde_json::to_value(&first.plan).unwrap();
    assert_eq!(
        document["structure"],
        json!({"assets": {"dw:customer": {"roles": {"key": ["customer_id"], "valid_from": ["valid_from"]}}},
               "bindings": {"b": [{"parameter": "target", "asset": "dw:customer",
                                   "uses": {"match": ["key"]}, "uses_origin": "python"}]}})
    );
    let mut engine = Engine::open(MemoryStore::initialize(NAMESPACE)).unwrap();
    engine.submit(&first.plan, &first.request).unwrap();
    let inputs = |lowered: &Lowered| -> Vec<String> {
        lowered
            .plan
            .tasks
            .iter()
            .map(|t| t.inputs.clone())
            .collect()
    };
    // An unused role of the bound asset: only `b` declares something else.
    let renamed = CUSTOMER.replace("\"valid_from\"]", "\"loaded_at\"]");
    let second = lower(&structured(&renamed, &tasks), None).unwrap();
    let (before, after) = (inputs(&first), inputs(&second));
    assert_eq!(
        (
            before[0] == after[0],
            before[1] == after[1],
            before[2] == after[2]
        ),
        (true, false, true)
    );
    assert_ne!(first.plan.revision(), second.plan.revision());
    // Another asset's roles: declared but bound by no task here.
    let other = CUSTOMER.replace("order_id", "order_key");
    let third = lower(&structured(&other, &tasks), None).unwrap();
    assert_eq!(inputs(&first), inputs(&third));
    assert_eq!(first.plan.revision(), third.plan.revision());
    // The definition of every task is the source and task name: unchanged.
    for (one, two) in first.plan.tasks.iter().zip(&second.plan.tasks) {
        assert_eq!(one.definition, two.definition);
    }
}

/// SC02: a stated use of an undeclared role, a binding to an undeclared
/// asset and a bound parameter that is also an input are refused by the
/// native check with their codes; nothing is lowered from such a plan.
#[test]
fn structure_refusals_name_the_task_role_and_asset() {
    let codes = |tasks: &[&str]| -> Vec<&'static str> {
        structure_refusals(&structured(CUSTOMER, tasks))
            .into_iter()
            .map(|refusal| refusal.code)
            .collect()
    };
    assert_eq!(
        codes(&[
            r#"{"name":"b","inputs":{},"bind":{"t":{"asset":"dw:customer","uses":{"order":["version"]},"uses_origin":"yaml"}}}"#
        ]),
        ["MISSING_STRUCTURAL_ROLE"]
    );
    assert_eq!(
        codes(&[
            r#"{"name":"b","inputs":{},"bind":{"t":{"asset":"dw:nothing","uses_origin":"none"}}}"#
        ]),
        ["UNKNOWN_BOUND_ASSET"]
    );
    assert_eq!(
        codes(&[
            r#"{"name":"a","inputs":{}}"#,
            r#"{"name":"b","inputs":{"t":"a"},"bind":{"t":{"asset":"dw:customer","uses_origin":"none"}}}"#
        ]),
        ["INVALID_ASSET_BINDING"]
    );
    let refusal = structure_refusals(&structured(
        CUSTOMER,
        &[r#"{"name":"b","inputs":{},"bind":{"t":{"asset":"dw:customer","uses":{"order":["version"]},"uses_origin":"yaml"}}}"#],
    ))
    .remove(0);
    for part in ["t", "version", "order", "dw:customer", "key, valid_from"] {
        assert!(refusal.message.contains(part), "{}", refusal.message);
    }
    assert!(structure_refusals(&structured(CUSTOMER, &[r#"{"name":"a","inputs":{}}"#])).is_empty());
}

/// The code reference a plan lowers to, and what the task definitions commit to.
#[test]
fn lowering_names_the_module_and_definitions_commit_to_the_code() {
    let named = |code: &str| {
        let raw = frame(&[r#"{"name":"a","inputs":{}}"#]);
        parse(&format!("{},\"code\":{code}}}", &raw[..raw.len() - 1]))
    };
    let bundle = lower(&named(r#"{"module":"orders"}"#), None).unwrap();
    let code = CodeRef::parse(&bundle.code).unwrap();
    assert_eq!(code, CodeRef::single_file("orders", SOURCE));
    // Module-level code is a property of the source, not of the reference.
    let open = lower(&named(r#"{"module":"orders","open_scope":true}"#), None).unwrap();
    assert_eq!(open.plan.revision(), bundle.plan.revision());
    // Another module name or another source is another definition.
    let other = lower(&named(r#"{"module":"billing"}"#), None).unwrap();
    assert_ne!(
        other.plan.tasks[0].definition,
        bundle.plan.tasks[0].definition
    );
    let mut edited = named(r#"{"module":"orders"}"#);
    edited.source.push_str("LIMIT = 1\n");
    assert_ne!(
        lower(&edited, None).unwrap().plan.tasks[0].definition,
        bundle.plan.tasks[0].definition
    );
    // An installed module commits to its source digest and distribution.
    let digest = "ab".repeat(32);
    let installed = |distribution: &str| {
        lower(
            &named(&format!(
                r#"{{"module":"pkg.flows","installed":{{"sha256":"{digest}"{distribution}}}}}"#
            )),
            None,
        )
        .unwrap()
    };
    let bare = installed("");
    assert_eq!(
        CodeRef::parse(&bare.code).unwrap(),
        CodeRef::Installed {
            module: "pkg.flows".into(),
            sha256: digest.clone(),
            distribution: None,
        }
    );
    // The installed plan carries no source.
    assert!(!bare.code.contains("def a"));
    let versioned = installed(r#","distribution":{"name":"pkg","version":"1.2"}"#);
    assert_ne!(
        versioned.plan.tasks[0].definition,
        bare.plan.tasks[0].definition
    );
    let mut engine = Engine::open(MemoryStore::initialize(NAMESPACE)).unwrap();
    engine.submit(&bundle.plan, &bundle.request).unwrap();
    engine.submit(&bare.plan, &bare.request).unwrap();
}

/// Only the engine imports a module: the PreviewStore routes refuse module-level code
/// and installed modules, which they cannot run.
#[test]
fn module_level_code_and_installed_modules_are_refused_on_old_routes() {
    let with = |code: &str| {
        let raw = frame(&[r#"{"name":"a","inputs":{}}"#]);
        format!("{},\"code\":{code}}}", &raw[..raw.len() - 1])
    };
    let plain = with(r#"{"module":"orders"}"#);
    assert!(routed(&plain, true).is_ok());
    assert!(routed(&plain, false).is_ok());
    for refused in [
        with(r#"{"module":"orders","open_scope":true}"#),
        with(&format!(
            r#"{{"module":"orders","installed":{{"sha256":"{}"}}}}"#,
            "0".repeat(64)
        )),
    ] {
        assert!(routed(&refused, true).is_ok());
        assert_eq!(
            routed(&refused, false).err().unwrap(),
            ["MODULE_CODE_UNSUPPORTED_HERE"]
        );
    }
    // An unknown field of the naming is malformed on every route.
    assert!(Plan::parse(with(r#"{"module":"orders","path":"x"}"#).as_bytes()).is_err());
}

/// A linked run's task that keeps its parent's definition keeps the
/// parent's code with it, and the same source resumes the linked run with
/// exactly its stored revision. Without the static comparison (no Python)
/// an edited source keeps nothing.
#[test]
fn kept_definitions_keep_their_code_and_resume_reproduces_the_revision() {
    let lowered = |source: &str| {
        let mut plan = parse(&frame(&CHAIN));
        plan.source = source.to_owned();
        lower(&plan, None).unwrap()
    };
    let grandparent = lowered(SOURCE);
    let edited = format!("{SOURCE}# edited\n");
    let parent = lowered(&edited);
    // Same code: every same-named task keeps its stored definition, and the
    // plan's code stays the plain reference.
    let mut same = lowered(&edited);
    keep_definitions(&mut same, &parent.plan, None);
    assert_eq!(same.plan.revision(), parent.plan.revision());
    assert_eq!(same.code, parent.code);
    // Edited code and no comparison: nothing is kept.
    let mut fresh = lowered(&edited);
    keep_definitions(&mut fresh, &grandparent.plan, None);
    assert_eq!(fresh.plan.revision(), parent.plan.revision());
    // A stored linked plan whose `a` and `c` kept the grandparent's code
    // (as the comparison would decide for an unchanged function).
    let kept = |tasks: &[&str]| -> PlanSpec {
        let mut plan = parent.plan.clone();
        for task in &mut plan.tasks {
            if tasks.contains(&task.task.as_str()) {
                task.definition = grandparent
                    .plan
                    .tasks
                    .iter()
                    .find(|t| t.task == task.task)
                    .unwrap()
                    .definition
                    .clone();
            }
        }
        plan.code = Some(
            PlanCode {
                code: CodeRef::parse(&parent.code).unwrap(),
                kept: vec![KeptCode {
                    code: CodeRef::parse(&grandparent.code).unwrap(),
                    tasks: tasks.iter().map(|task| (*task).to_owned()).collect(),
                }],
                functions: Default::default(),
            }
            .to_code(),
        );
        plan
    };
    let stored = kept(&["a", "c"]);
    let mut resumed = lowered(&edited);
    keep_definitions(&mut resumed, &stored, None);
    assert_eq!(resumed.plan.revision(), stored.revision());
    assert_eq!(resumed.plan.code, stored.code);
    assert_eq!(resumed.code, stored.code.clone().unwrap());
    let code = PlanCode::parse(&resumed.code).unwrap();
    assert_eq!(
        code.for_task("a"),
        &CodeRef::parse(&grandparent.code).unwrap()
    );
    assert_eq!(code.for_task("b"), &CodeRef::parse(&parent.code).unwrap());
    // A rerun of the grandparent's own source from that linked run: the
    // kept tasks are on the plan's own code again, and without a comparison
    // the other one takes the new definition.
    let mut back = lowered(SOURCE);
    keep_definitions(&mut back, &stored, None);
    let code = PlanCode::parse(&back.code).unwrap();
    assert_eq!(code.code, CodeRef::parse(&grandparent.code).unwrap());
    assert!(code.kept.is_empty(), "{code:?}");
    assert_eq!(back.plan.revision(), grandparent.plan.revision());
    // The engine admits a plan with kept code.
    let mut engine = Engine::open(MemoryStore::initialize(NAMESPACE)).unwrap();
    engine.submit(&resumed.plan, &resumed.request).unwrap();
}

/// SC07/SC08: tasks that run one function share the plan's code identity
/// and each has its own definition; the plan's code names the function of
/// every such task, a plan without one keeps the plain reference, and a
/// task that now runs another function keeps nothing of its parent.
#[test]
fn tasks_backed_by_one_function_share_code_and_keep_their_own_definitions() {
    let shared = [
        r#"{"name":"a","inputs":{}}"#,
        r#"{"name":"b","inputs":{},"function":"a"}"#,
        r#"{"name":"c","inputs":{"x":"b"},"function":"a"}"#,
    ];
    let plan = parse(&frame(&shared));
    let lowered = lower(&plan, None).unwrap();
    let definitions: Vec<&str> = lowered
        .plan
        .tasks
        .iter()
        .map(|t| t.definition.as_str())
        .collect();
    assert_ne!(definitions[0], definitions[1]);
    assert_ne!(definitions[1], definitions[2]);
    let code = PlanCode::parse(&lowered.code).unwrap();
    assert_eq!(code.code, CodeRef::single_file("flow_plan", SOURCE));
    assert!(code.kept.is_empty());
    assert_eq!(
        (code.function("a"), code.function("b"), code.function("c")),
        ("a", "a", "a")
    );
    for task in ["a", "b", "c"] {
        assert_eq!(code.for_task(task), &code.code);
    }
    // The definition commits to the function a task runs.
    assert_eq!(
        definitions[1],
        digest(
            "rustflow/python-task/v2",
            &json!({"code": code.code.identity(),
                    "module": "flow_plan", "task": "b", "function": "a"}),
        )
    );
    // A plan without a backed task keeps the plain code reference.
    let plain = lower(&parse(&frame(&CHAIN)), None).unwrap();
    assert!(CodeRef::parse(&plain.code).is_ok(), "{}", plain.code);
    // `b` now runs its own function: only `b`'s definition changes, and a
    // rerun of the same source keeps every other stored definition.
    let rebound = [shared[0], r#"{"name":"b","inputs":{}}"#, shared[2]];
    let mut rerun = lower(&parse(&frame(&rebound)), None).unwrap();
    assert_ne!(rerun.plan.tasks[1].definition, definitions[1]);
    assert_eq!(rerun.plan.tasks[2].definition, definitions[2]);
    keep_definitions(&mut rerun, &lowered.plan, None);
    let kept: Vec<&str> = rerun
        .plan
        .tasks
        .iter()
        .map(|t| t.definition.as_str())
        .collect();
    assert_eq!((kept[0], kept[2]), (definitions[0], definitions[2]));
    assert_ne!(kept[1], definitions[1]);
    assert_eq!(PlanCode::parse(&rerun.code).unwrap().function("b"), "b");
    let mut engine = Engine::open(MemoryStore::initialize(NAMESPACE)).unwrap();
    engine.submit(&lowered.plan, &lowered.request).unwrap();
}

/// `rflow catalog upstream` over an engine deployment: the accepted outcome
/// of every task whose value reached the root, each DATA edge with the slot
/// it read, and the CONTROL predecessors that supplied nothing.
#[test]
fn engine_ancestry_reads_accepted_data_edges_and_control_only_predecessors() {
    let scratch = Scratch::new("ancestry");
    let db = scratch.db();
    let raw = frame(&CHAIN);
    let mut words = RUN.to_vec();
    words.extend(["--slots", "1", "--run", "one"]);
    let (report, code) = reply(dispatch(args(&words, &db), raw.as_bytes(), Some(&Scripted)));
    assert_eq!((report["state"].as_str(), code), (Some("succeeded"), 0));
    let mut store = flow_store::v2::SqliteStore::open_read_only(&db).unwrap();
    let snapshot = flow_store_api::read::session(&mut store, flow_store_api::Intent::Read, |s| {
        flow_store_api::read::snapshot(s, flow_store_api::read::Scope::Deployment, 1 << 10)
    })
    .unwrap()
    .unwrap();
    let attempt = |task: &str| snapshot.acceptance("one", task).unwrap().attempt.clone();
    let trace = artifact::upstream(db.as_os_str(), "c", &attempt("c"))
        .unwrap()
        .unwrap();
    assert_eq!(trace["route"], "engine");
    let ancestry = &trace["ancestry"];
    assert_eq!(ancestry["root"]["run"], "one");
    let nodes: Vec<_> = ancestry["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|node| {
            (
                node["task"].as_str().unwrap(),
                node["attempt"].as_str().unwrap(),
            )
        })
        .collect();
    let (a, b, c) = (attempt("a"), attempt("b"), attempt("c"));
    assert_eq!(
        nodes,
        [("a", a.as_str()), ("b", b.as_str()), ("c", c.as_str())]
    );
    // c's CONTROL predecessor a supplied no value to c itself.
    assert_eq!(ancestry["nodes"][2]["control_only"], json!(["a"]));
    assert_eq!(
        ancestry["edges"],
        json!([
            {"consumer": "b", "input": "x", "upstream": "a", "upstream_slot": "return"},
            {"consumer": "c", "input": "y", "upstream": "b", "upstream_slot": "return"},
        ])
    );
    // Another task's attempt, or an unknown one, is not an ancestry root.
    for (task, id) in [("a", c.as_str()), ("c", "0123456789abcdef0123456789abcdef")] {
        assert_eq!(
            artifact::upstream(db.as_os_str(), task, id),
            Err("ORDINARY_ANCESTRY_UNAVAILABLE")
        );
    }
    // A copy whose stored edges no longer are the run's plan reports no
    // ancestry: a dropped edge, or a DATA edge rebound to another parameter.
    for (name, change) in [
        ("dropped", "DELETE FROM edge WHERE task = 'b'"),
        (
            "rebound",
            "UPDATE edge SET parameter = 'z' WHERE task = 'c' AND kind = 'data'",
        ),
    ] {
        let copy = scratch.0.join(format!("{name}.sqlite3"));
        std::fs::copy(&db, &copy).unwrap();
        let wal = db.with_extension("sqlite3-wal");
        if wal.exists() {
            std::fs::copy(&wal, copy.with_extension("sqlite3-wal")).unwrap();
        }
        let store = flow_store::v2::SqliteStore::open(&copy).unwrap();
        let tampered = store.connection();
        // Bypass the immutability triggers only on this disposable copy.
        let triggers: Vec<(String, String)> = tampered
            .prepare(
                "SELECT name, sql FROM sqlite_schema WHERE type = 'trigger' AND tbl_name = 'edge'",
            )
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<std::result::Result<_, _>>()
            .unwrap();
        for (trigger, _) in &triggers {
            tampered
                .execute_batch(&format!("DROP TRIGGER \"{trigger}\""))
                .unwrap();
        }
        tampered.execute_batch(change).unwrap();
        for (_, sql) in &triggers {
            tampered.execute_batch(sql).unwrap();
        }
        drop(store);
        assert_eq!(
            artifact::upstream(copy.as_os_str(), "c", &c),
            Err("ORDINARY_ANCESTRY_UNAVAILABLE"),
            "{name}"
        );
    }
}

/// `artifact-restore` refuses what it cannot put back without writing: an
/// unknown task and an inline value (held in the deployment, not a store).
#[test]
fn engine_artifact_restore_refuses_without_writing() {
    let scratch = Scratch::new("restore");
    let db = scratch.db();
    let raw = frame(&CHAIN);
    let mut words = RUN.to_vec();
    words.extend(["--slots", "1", "--run", "one"]);
    reply(dispatch(args(&words, &db), raw.as_bytes(), Some(&Scripted)));
    let copy = scratch.0.join("copy.bin");
    std::fs::write(&copy, b"1").unwrap();
    let cas = scratch.0.join("cas");
    std::fs::create_dir(&cas).unwrap();
    let before = std::fs::read(&db).unwrap();
    let restore = |task: &str| {
        let words = [
            "artifact-restore",
            task,
            copy.to_str().unwrap(),
            "--artifact-root",
            cas.to_str().unwrap(),
        ];
        failure(dispatch(args(&words, &db), &b""[..], None))
    };
    for (task, code) in [
        ("zz", "ENGINE_ARTIFACT_RESTORE_TASK"),
        ("a", "ENGINE_ARTIFACT_RESTORE_INLINE"),
    ] {
        let message = restore(task);
        assert!(message.starts_with(code), "{task}: {message}");
        assert!(message.ends_with("nothing was written"), "{message}");
    }
    assert_eq!(
        std::fs::read_dir(&cas).unwrap().count(),
        0,
        "a store was created"
    );
    assert_eq!(
        std::fs::read(&db).unwrap(),
        before,
        "restore wrote the deployment"
    );
}

#[test]
fn explain_lists_a_ports_first_slices_and_counts_every_state() {
    use flow_core::slices::{Slice, SliceState};
    let port = flow_engine::partition::PortSlices {
        asset: "sales:orders".into(),
        domain: Some("days".into()),
        mapping: Some(flow_core::slices::Mapping::window(-1, 2)),
        reported: false,
        slices: (0..20)
            .map(|n| Slice {
                key: format!("k{n:02}"),
                state: if n == 0 {
                    SliceState::OutOfRange
                } else {
                    SliceState::Required
                },
            })
            .collect(),
    };
    let shown = port_slices(&port);
    assert_eq!(shown["asset"], "sales:orders");
    assert_eq!(shown["domain"], "days");
    assert_eq!(shown["count"], 20);
    assert_eq!(shown["states"], json!({"required": 19, "out_of_range": 1}));
    assert_eq!(shown["slices"].as_array().unwrap().len(), EXPLAIN_SLICES);
    assert_eq!(
        shown["slices"][0],
        json!({"key": "k00", "state": "out_of_range"})
    );
    assert_eq!(shown["more"], true);
    assert_eq!(shown["mapping"]["kind"], "window");
}

/// The SDK's partition facet reaches `PlanSpec.partitions`, a run
/// names its partitions (`--partition`, `--partitions`) as part of its
/// identity, and `--dry-run` shows the slices without writing.
#[test]
fn a_partitioned_plan_lowers_selects_and_dry_runs() {
    let partitions = r#""partitions":{"domains":{"region":{"kind":"static","keys":["us","eu","apac"]}},"assets":{"sales:regional":{"domain":"region"}}}"#;
    let raw = format!(
        r#"{{"version":1,"source":{},"tasks":[{{"name":"a","inputs":{{}},"assets":["sales:regional"],"record_assets":true}}],{partitions}}}"#,
        serde_json::to_string(SOURCE).unwrap(),
    );
    let plan = parse(&raw);
    assert!(legacy_facets(&plan, false).is_empty());
    let lowered = lower(&plan, None).unwrap();
    assert_eq!(
        lowered.plan.partitions.assets["sales:regional"].domain,
        "region"
    );
    let unpartitioned = lower(&parse(&frame(&CHAIN)), None).unwrap();
    assert!(unpartitioned.plan.partitions.is_empty());

    let scratch = Scratch::new("partitions");
    let db = scratch.db();
    let call = |extra: &[&str]| {
        let mut words = RUN.to_vec();
        words.extend(extra);
        dispatch(args(&words, &db), raw.as_bytes(), None)
    };
    // A dry run of a deployment that does not exist writes nothing.
    let (shown, code) = reply(call(&["--partition", "us", "--dry-run"]));
    assert_eq!(code, 0);
    assert_eq!(
        shown["tasks"]["a"]["outputs"][0]["slices"],
        json!([{"key": "us", "state": "required"}])
    );
    assert!(!db.exists());
    let (us, _) = reply(call(&["--partition", "us", "--slots", "0"]));
    assert_eq!(
        us["context"],
        json!({"partitions": {"region": {"keys": ["us"]}}})
    );
    // The same selection continues its run; another starts its own.
    let (again, _) = reply(call(&["--partition", "us", "--slots", "0"]));
    assert_eq!(again["run"], us["run"]);
    let (all, _) = reply(call(&["--partitions", "region=all", "--slots", "0"]));
    assert_ne!(all["run"], us["run"]);
    assert_eq!(all["context"], json!({"partitions": {"region": "all"}}));
    // A static domain's keys have no order.
    let refused = failure(call(&["--partitions", "us..eu", "--slots", "0"]));
    assert!(refused.contains("PARTITION_RANGE_UNORDERED"), "{refused}");
    let refused = failure(call(&["--partition", "xx", "--slots", "0"]));
    assert!(refused.contains("PARTITION_KEY_INVALID"), "{refused}");
    let refused = failure(call(&["--partition", "other=us", "--slots", "0"]));
    assert!(refused.contains("PARTITION_SELECTION_INVALID"), "{refused}");
    // A plan without partitioned assets has no partitions to name.
    let chain = frame(&CHAIN);
    let mut words = RUN.to_vec();
    words.extend(["--partition", "us", "--slots", "0"]);
    let refused = failure(dispatch(args(&words, &db), chain.as_bytes(), None));
    assert!(refused.contains("has none"), "{refused}");
}

/// A dry run of an `--asset` selection shows a subsettable producer with
/// only the selected keys it declares, as the run narrows its invocation;
/// an unselected producer is `not_selected`.
#[test]
fn a_dry_run_narrows_a_subsettable_producer_to_the_selected_keys() {
    let raw = format!(
        r#"{{"version":1,"source":{},"tasks":[{},{}],"partitions":{{"ports":{{"regions":{{"inputs":[{{"parameter":"totals","asset":"shop:totals"}}]}}}}}}}}"#,
        serde_json::to_string(SOURCE).unwrap(),
        r#"{"name":"load","inputs":{},"assets":["shop:totals"],"record_assets":true}"#,
        r#"{"name":"regions","inputs":{},"assets":["shop:eu","shop:us"],"subsettable":true,"record_assets":true}"#,
    );
    let scratch = Scratch::new("narrowed-dry-run");
    let db = scratch.db();
    let mut words = RUN.to_vec();
    words.extend(["--asset", "shop:eu", "--dry-run"]);
    let (shown, code) = reply(dispatch(args(&words, &db), raw.as_bytes(), None));
    assert_eq!(code, 0);
    assert_eq!(shown["assets"], json!({"regions": ["shop:eu"]}));
    assert_eq!(shown["not_selected"], json!(["load"]));
    let outputs: Vec<&str> = shown["tasks"]["regions"]["outputs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|port| port["asset"].as_str().unwrap())
        .collect();
    assert_eq!(outputs, ["shop:eu"]);
    assert_eq!(
        shown["tasks"]["regions"]["inputs"][0]["asset"],
        "shop:totals"
    );
    assert!(!db.exists());
}

/// Every asset declaration records on the engine, without `record_assets`:
/// a plain declaration, a subsettable task (optional slots) and a yielding
/// body are admitted and lowered. A run's `--asset` selection (the run
/// context's `select`, as `rflow run --asset` and `rflow materialize
/// --asset` send it) runs the producers of the selected keys and their
/// upstream, skips the rest, and narrows a subsettable producer to exactly
/// the selected keys (its invocation's slots and checks).
#[test]
fn asset_declarations_record_on_the_engine_and_a_selection_narrows_the_run() {
    let tasks = [
        r#"{"name":"load","inputs":{}}"#,
        r#"{"name":"regions","inputs":{"rows":"load"},"assets":["s:east","s:north","s:west"],"subsettable":true,"checks":{"east_ok":{"asset":"s:east"},"west_ok":{"asset":"s:west"}}}"#,
        r#"{"name":"totals","inputs":{},"assets":["s:audit","s:totals"]}"#,
        r#"{"name":"yielded","inputs":{},"assets":["s:yield"],"semantic_yield":"bytes_v1"}"#,
        r#"{"name":"notify","inputs":{},"after":["regions","totals"]}"#,
    ];
    let raw = frame(&tasks);
    let plan = routed(&raw, true).unwrap();
    // Off the engine the same plan keeps the old refusals.
    assert!(routed(&raw, false).is_err());
    let whole = lower(&plan, Some("whole")).unwrap();
    assert_eq!(whole.plan.tasks.len(), 5);
    let regions = whole
        .plan
        .tasks
        .iter()
        .find(|t| t.task == "regions")
        .unwrap();
    assert_eq!(regions.outputs.len(), 3);
    assert!(regions.outputs.iter().all(|slot| !slot.required));
    let totals = whole
        .plan
        .tasks
        .iter()
        .find(|t| t.task == "totals")
        .unwrap();
    assert!(totals.outputs.iter().all(|slot| slot.required));
    assert_eq!(whole.plan.assets["yielded"].outputs.len(), 1);
    let mut engine = Engine::open(MemoryStore::initialize(NAMESPACE)).unwrap();
    engine.submit(&whole.plan, &whole.request).unwrap();

    let select = |run: &str, keys: &[&str]| {
        let mut args: Vec<OsString> = Vec::new();
        for key in keys {
            args.extend([OsString::from("--asset"), OsString::from(*key)]);
        }
        let (selection, _) = partitions::Selection::take(args).unwrap();
        let lowered = lower(&plan, Some(run)).unwrap();
        // The plan is the same: the selection is the run's.
        assert_eq!(lowered.plan.revision(), whole.plan.revision());
        let request = partitions::with_selection(lowered.request, None, &selection).unwrap();
        (lowered.plan, request)
    };
    let (spec, request) = select("selected", &["s:west", "s:audit"]);
    engine.submit(&spec, &request).unwrap();
    let page = engine.run_page("selected", None, 10).unwrap();
    let row = |task: &str| {
        page.tasks
            .iter()
            .map(|(row, _)| row)
            .find(|row| row.id.task == task)
            .unwrap()
            .clone()
    };
    for (task, skipped) in [
        ("load", false),
        ("regions", false),
        ("totals", false),
        ("yielded", true),
        ("notify", true),
    ] {
        assert_eq!(
            row(task).failure.as_deref() == Some(flow_engine::link::NOT_SELECTED),
            skipped,
            "{task}"
        );
    }
    let slots: Vec<flow_engine::SlotContract> =
        serde_json::from_str(&row("regions").output_slots).unwrap();
    assert_eq!(slots.len(), 1);
    assert!(slots[0].required);
    let narrowed = flow_engine::TaskAssets::parse(&row("regions").assets).unwrap();
    assert_eq!(
        narrowed.outputs,
        BTreeMap::from([("s:west".to_owned(), "asset_02".to_owned())])
    );
    assert_eq!(narrowed.checks.keys().collect::<Vec<_>>(), ["west_ok"]);
    // A non-subsettable producer is indivisible: both of its assets.
    let totals = flow_engine::TaskAssets::parse(&row("totals").assets).unwrap();
    assert_eq!(totals.outputs.len(), 2);

    // An undeclared key is refused before anything is written.
    let (spec, request) = select("unknown", &["s:none"]);
    match engine.submit(&spec, &request) {
        Err(flow_engine::Error::Invalid(found)) => {
            assert_eq!(found[0].code, flow_engine::link::SELECT_UNKNOWN_ASSET)
        }
        other => panic!("an undeclared selection was submitted: {other:?}"),
    }
    assert!(engine.run_page("unknown", None, 1).unwrap().run.is_none());
}

/// On the engine a task that records one asset passes the asset's value to
/// a task that takes it as an input (the edge reads the asset's slot); a
/// task that records several assets passes none.
#[test]
fn a_one_asset_task_passes_its_asset_value_on_the_engine() {
    let raw = frame(&[
        r#"{"name":"a","inputs":{},"assets":["s:a"]}"#,
        r#"{"name":"b","inputs":{"n":"a"}}"#,
    ]);
    let lowered = lower(&routed(&raw, true).unwrap(), Some("value")).unwrap();
    let b = lowered.plan.tasks.iter().find(|t| t.task == "b").unwrap();
    assert_eq!(b.after[0].slot.as_deref(), Some("asset_00"));
    let mut engine = Engine::open(MemoryStore::initialize(NAMESPACE)).unwrap();
    engine.submit(&lowered.plan, &lowered.request).unwrap();
    // Off the engine the recording task still passes no value.
    let recorded = raw.replace(
        r#""assets":["s:a"]"#,
        r#""assets":["s:a"],"record_assets":true"#,
    );
    assert!(
        routed(&recorded, false)
            .err()
            .unwrap()
            .contains(&"RECORDED_ASSETS_TASK")
    );
    let several = raw.replace(r#"["s:a"]"#, r#"["s:a","s:b"]"#);
    assert!(
        routed(&several, true)
            .err()
            .unwrap()
            .contains(&"RECORDED_ASSETS_TASK")
    );
}

#[test]
fn a_controlled_run_reads_its_plan_frame_from_the_first_line() {
    // The rest of standard input is the caller's to hold open.
    assert_eq!(
        read_frame(&b"{\"a\":1}\nlater"[..], true).unwrap(),
        b"{\"a\":1}"
    );
    assert!(matches!(
        read_frame(&b"{\"a\":1}"[..], true),
        Err(Error::Contract)
    ));
    assert_eq!(
        read_frame(&b"{\"a\":\n1}"[..], false).unwrap(),
        b"{\"a\":\n1}"
    );
}
