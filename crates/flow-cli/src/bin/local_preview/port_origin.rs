//! Private import-free scalar selection through the existing executable builder
//! and worker. Relation is not a claim, acceptance, or resume token.
use super::{
    Entry, Graph, Plan, child,
    wire::{AttemptReply, WireValue, parse_reply},
};
use flow_model::Error;
use flow_store::{
    RegisteredPortOrigin,
    native_task::{ExecutableOriginPin, LocalExecutableAttempt, SqliteTaskStore},
};
use std::{
    collections::BTreeMap,
    path::Path,
    time::{Duration, Instant},
};

fn admitted_graph<'a>(plan: &'a Plan, origin: &RegisteredPortOrigin) -> Result<Graph<'a>, Error> {
    let ordinary = plan
        .digest()
        .map_err(|_| Error("PORT_EXECUTABLE_PLAN_INVALID"))?;
    let revision = flow_model::identity::blob_digest(
        format!(
            "rustflow/admitted-local-scalar/v1\0{ordinary}\0{}\0{}",
            origin.workspace(),
            origin.admission_digest()
        )
        .as_bytes(),
    );
    Graph::build(plan, revision).map_err(|_| Error("PORT_EXECUTABLE_PLAN_INVALID"))
}

/// Validate the same worker selection without initializing the module. This
/// does not prove compatibility of another worker or authorize an attempt.
fn prepare(
    plan: &Plan,
    origin: &RegisteredPortOrigin,
    python: &Path,
) -> Result<(ExecutableOriginPin, Vec<u8>), Error> {
    let graph = admitted_graph(plan, origin)?;
    let entry = entry_for(&graph, origin.port().owner().task_path())?;
    if graph.entries.len() != 1
        || plan.artifacts
        || plan.placement.is_some()
        || plan.repair_source.is_some()
        || entry.task.retry.is_some()
        || entry.task.deadline_at_ms.is_some()
        || entry.task.trigger_rule.is_some()
        || !entry.task.assets.is_empty()
        || !entry.task.after.is_empty()
        || !entry.task.inputs.is_empty()
    {
        return Err(Error("PORT_EXECUTABLE_PLAN_UNSUPPORTED"));
    }
    origin.verify_source_and_callable(
        entry.source.as_bytes(),
        "rustflow_captured",
        &entry.task.name,
    )?;
    let python_level = origin
        .portable_python()
        .ok_or(Error("PORT_EXECUTABLE_ENVIRONMENT_UNSUPPORTED"))?;
    let mut request = serde_json::json!({"version":1, "source":entry.source,
        "task":entry.task.name,"inputs":{},"admitted":{"module":"rustflow_captured",
        "qualname":entry.task.name,"python":python_level,"check_only":true}});
    let encode = |request: &serde_json::Value| {
        serde_json::to_vec(request).map_err(|_| Error("PORT_EXECUTABLE_PLAN_INVALID"))
    };
    let raw = child::admitted_fixture(python, &encode(&request)?)
        .map_err(|_| Error("PORT_EXECUTABLE_WORKER_REFUSED"))?;
    let reply = parse_reply(&raw).map_err(|_| Error("PORT_EXECUTABLE_WORKER_REFUSED"))?;
    if !matches!(
        reply,
        AttemptReply::Succeeded(WireValue::Scalar(super::Scalar::Bool(true)))
    ) {
        return Err(Error("PORT_EXECUTABLE_WORKER_REFUSED"));
    }
    request["admitted"]["check_only"] = false.into();
    let pin = ExecutableOriginPin::validate_local_scalar(origin, entry.source, &entry.invocation)?;
    Ok((pin, encode(&request)?))
}

fn entry_for<'g, 'p>(graph: &'g Graph<'p>, path: &str) -> Result<&'g Entry<'p>, Error> {
    let entry = graph
        .by_name
        .get(path)
        .and_then(|&i| graph.entries.get(i))
        .ok_or(Error("PORT_EXECUTABLE_ENTRY_NOT_FOUND"))?;
    if entry.invocation.id.task != path || entry.task.name != path || !entry.invocation.is_valid() {
        return Err(Error("PORT_EXECUTABLE_ENTRY_MISMATCH"));
    }
    Ok(entry)
}

/// Build an execution frame only from a live native admission and the actual
/// builder entry. The worker must compare its own bytes and interpreter to
/// this projection; there is no check-only success or caller-supplied pin.
fn attempt_frame(
    store: &SqliteTaskStore,
    entry: &Entry<'_>,
    attempt: &LocalExecutableAttempt<'_>,
) -> Result<Vec<u8>, Error> {
    if entry.invocation != attempt.admission().invocation
        || entry.task.name != entry.invocation.id.task
    {
        return Err(Error("PORT_EXECUTABLE_ENTRY_MISMATCH"));
    }
    let admitted = store
        .verify_local_executable_attempt(attempt)
        .map_err(|_| Error("PORT_EXECUTABLE_ATTEMPT_REFUSED"))?;
    serde_json::to_vec(&serde_json::json!({
        "version": 1,
        "source": entry.source,
        "task": entry.task.name,
        "inputs": {},
        "admitted": admitted,
    }))
    .map_err(|_| Error("PORT_EXECUTABLE_PLAN_INVALID"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use flow_model::native_task::{Rejection, TaskCommands};
    use flow_store::native_task::CommandError;
    use std::path::PathBuf;

    fn fixture() -> (PathBuf, PathBuf, String, RegisteredPortOrigin) {
        let root = PathBuf::from(std::env::var_os("RF_PORT_ORIGIN_FIXTURE").unwrap());
        let python = PathBuf::from(std::env::var_os("RF_PORT_ORIGIN_PYTHON").unwrap());
        let profile = flow_model::profile::parse(
            include_bytes!("../../../../../profiles/candidates/builder-linux-dx008.json"),
            true,
        )
        .unwrap();
        let fixture: serde_json::Value =
            serde_json::from_slice(&std::fs::read(root.join("port-origin-test.json")).unwrap())
                .unwrap();
        let origin = flow_store::Snapshot::open(&root, &profile)
            .unwrap()
            .read_admitted_port_origin(
                fixture["command"].as_str().unwrap(),
                fixture["binding"].as_str().unwrap(),
            )
            .unwrap();
        (
            root,
            python,
            fixture["source"].as_str().unwrap().to_owned(),
            origin,
        )
    }

    fn plan(source: &str) -> Plan {
        Plan::read(
            serde_json::json!({"version":1,"source":source,"tasks":[{"name":"up","inputs":{}}]})
                .to_string()
                .as_bytes(),
        )
        .unwrap()
    }

    #[test]
    #[ignore = "requires isolated real workspace fixture and CPython 3.13 with the checkout SDK"]
    fn native_attempt_projects_the_exact_origin_for_the_real_worker() {
        let (root, python, source, origin) = fixture();
        let plan = plan(&source);
        let graph = admitted_graph(&plan, &origin).unwrap();
        let entry = entry_for(&graph, "up").unwrap();
        let pin =
            ExecutableOriginPin::validate_local_scalar(&origin, entry.source, &entry.invocation)
                .unwrap();
        let db = root.parent().unwrap().join("worker-pin.sqlite");
        let mut store = SqliteTaskStore::initialize(&db, super::super::NAMESPACE).unwrap();
        let deployment = store.deployment().clone();
        let worker = store.register_worker("worker-pin-fixture").unwrap();
        store
            .submit_local_executable_origin(&deployment, &pin)
            .unwrap();
        let attempt = store
            .claim_local_executable_origin(&deployment, &pin, &worker, 30_000)
            .unwrap()
            .unwrap();
        let frame = attempt_frame(&store, entry, &attempt).unwrap();
        let wire: serde_json::Value = serde_json::from_slice(&frame).unwrap();
        let canonical: serde_json::Value = serde_json::from_slice(pin.canonical_bytes()).unwrap();
        assert_eq!(
            wire["source"].as_str().unwrap().as_bytes(),
            source.as_bytes()
        );
        assert_eq!(wire["task"], canonical[1]["invocation"]["id"]["task"]);
        assert_eq!(wire["inputs"], serde_json::json!({}));
        assert_eq!(
            wire["admitted"],
            serde_json::json!({
                "source_digest": canonical[1]["source"],
                "module": canonical[1]["callable"][0],
                "qualname": canonical[1]["callable"][1],
                "python": canonical[1]["portable_python"],
            })
        );
        let ordinary = Graph::new(&plan).unwrap();
        assert!(matches!(
            attempt_frame(&store, entry_for(&ordinary, "up").unwrap(), &attempt),
            Err(Error("PORT_EXECUTABLE_ENTRY_MISMATCH"))
        ));
        assert!(
            child::exchange(
                child::Launch::Direct(&python),
                "flow_sdk._local_worker",
                &frame,
                Vec::new(),
                || true,
                Some(Duration::from_secs(5)),
            )
            .is_err()
        );
        store.cancel(&entry.invocation.id).unwrap();
        assert!(matches!(
            attempt_frame(&store, entry, &attempt),
            Err(Error("PORT_EXECUTABLE_ATTEMPT_REFUSED"))
        ));
    }

    #[test]
    #[ignore = "requires isolated real workspace fixture and CPython 3.13 with the checkout SDK"]
    fn graph_origin_pin_reopens_before_body_and_never_claims() {
        let (root, python, source, origin) = fixture();
        let plan = plan(&source);
        let (pin, _) = prepare(&plan, &origin, &python).unwrap(); // Never send an execute frame.
        let ordinary = Graph::new(&plan).unwrap();
        assert_eq!(
            ExecutableOriginPin::validate_local_scalar(
                &origin,
                &source,
                &entry_for(&ordinary, "up").unwrap().invocation
            )
            .unwrap_err(),
            Error("PORT_EXECUTABLE_ENTRY_MISMATCH")
        );
        let db = root.parent().unwrap().join("builder-pin.sqlite");
        let mut store = SqliteTaskStore::initialize(&db, super::super::NAMESPACE).unwrap();
        let deployment = store.deployment().clone();
        assert!(
            !store
                .verify_local_executable_origin(&deployment, &pin)
                .unwrap()
        );
        store
            .submit_local_executable_origin(&deployment, &pin)
            .unwrap();
        store
            .submit_local_executable_origin(&deployment, &pin)
            .unwrap();
        drop(store);

        let reader = SqliteTaskStore::open_read_only(&db).unwrap();
        let (rebuilt, _) = prepare(&plan, &origin, &python).unwrap();
        assert_eq!(rebuilt, pin);
        assert!(
            reader
                .verify_local_executable_origin(&deployment, &rebuilt)
                .unwrap()
        );
        let wrong = flow_model::native_task::Deployment {
            incarnation: "wrong-incarnation".into(),
            ..deployment.clone()
        };
        assert!(matches!(
            reader.verify_local_executable_origin(&wrong, &rebuilt),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert!(reader.ready(None, 10).unwrap().ready.is_empty());
        drop(reader);
        let mut store = SqliteTaskStore::open(&db).unwrap();
        let worker = store.register_worker("builder-fixture").unwrap();
        assert!(
            store
                .claim(&rebuilt.invocation().id, &worker, 1000)
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .verify_local_executable_origin(&deployment, &rebuilt)
                .unwrap()
        );
    }

    #[test]
    #[ignore = "requires isolated real workspace fixture and CPython 3.13 with the checkout SDK"]
    fn admitted_producer_runs_and_feeds_existing_native_worker() {
        let (_, python, source, origin) = fixture();
        assert!(matches!(
            prepare(&plan("def up(): return 21\n"), &origin, &python),
            Err(Error("PORT_EXECUTABLE_SOURCE_MISMATCH"))
        ));
        let (pin, frame) = prepare(&plan(&source), &origin, &python).unwrap();
        assert_eq!(
            pin.invocation().id,
            entry_for(&admitted_graph(&plan(&source), &origin).unwrap(), "up")
                .unwrap()
                .invocation
                .id
        );
        assert_ne!(pin.invocation().definition, plan(&source).digest().unwrap());
        let until = Instant::now() + Duration::from_secs(5);
        assert!(
            child::exchange(
                child::Launch::Direct(&python),
                "flow_sdk._local_worker",
                &frame,
                Vec::new(),
                || Instant::now() < until,
                None
            )
            .is_err()
        );
        let result = child::admitted_fixture(&python, &frame).unwrap();
        let AttemptReply::Succeeded(value) = parse_reply(&result).unwrap() else {
            panic!("missing producer value")
        };
        assert_eq!(serde_json::to_value(&value).unwrap(), 20);
        for (module, python_level) in [
            ("_flow_local_source", [3, 13]),
            ("rustflow_captured", [3, 14]),
        ] {
            let mismatch = serde_json::to_vec(&serde_json::json!({"version":1,"source":source,"task":"up","inputs":{},"admitted":{"module":module,"qualname":"up","python":python_level,"check_only":false}})).unwrap();
            assert!(child::admitted_fixture(&python, &mismatch).is_err());
        }
        // Named owner seam: the fixture labels its sole value with the exact
        // declared port and builder invocation. This is not accepted storage.
        let invocation = &pin.invocation().id;
        let slots = BTreeMap::from([((invocation, origin.port().name()), value)]);
        assert!(!slots.contains_key(&(invocation, "result")));
        let payload = slots.get(&(invocation, "other")).unwrap();
        let source = "from flow_sdk.local import task\n@task\ndef up(): return 0\n@task(inputs={'payload':'up'})\ndef down(payload): return payload + 22\n";
        let frame = serde_json::to_vec(
            &serde_json::json!({"version":1,"source":source,"task":"down","inputs":{"payload":payload}}),
        )
        .unwrap();
        let until = Instant::now() + Duration::from_secs(5);
        let out = child::exchange(
            child::Launch::Direct(&python),
            "flow_sdk._local_worker",
            &frame,
            Vec::new(),
            || Instant::now() < until,
            None,
        )
        .unwrap();
        let AttemptReply::Succeeded(value) = parse_reply(&out).unwrap() else {
            panic!("missing consumer value")
        };
        assert_eq!(serde_json::to_value(value).unwrap(), 42);
    }

    #[test]
    fn port_origin_selects_actual_native_builder_entry_not_a_caller_invocation() {
        let source = "def other(): return 1\ndef upstream(): return 2\n";
        let raw = serde_json::json!({"version":1,"source":source,"tasks":[
            {"name":"other","inputs":{}},{"name":"upstream","inputs":{}}
        ]});
        let plan = Plan::read(raw.to_string().as_bytes()).unwrap();
        let mut graph = Graph::new(&plan).unwrap();
        let entry = entry_for(&graph, "upstream").unwrap();
        assert_eq!(entry.source, source);
        assert_eq!(entry.invocation.id.task, "upstream");
        assert_eq!(entry.invocation.id.revision, plan.digest().unwrap());
        assert_eq!(entry.invocation.definition, entry.invocation.id.revision);
        assert!(matches!(
            entry_for(&graph, "scope/upstream"),
            Err(Error("PORT_EXECUTABLE_ENTRY_NOT_FOUND"))
        ));
        graph.by_name.insert("upstream", graph.by_name["other"]);
        assert!(matches!(
            entry_for(&graph, "upstream"),
            Err(Error("PORT_EXECUTABLE_ENTRY_MISMATCH"))
        ));
    }
}
