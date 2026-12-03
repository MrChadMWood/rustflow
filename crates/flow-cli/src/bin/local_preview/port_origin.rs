//! Private import-free scalar selection through the existing executable builder
//! and worker. Relation is not a claim, acceptance, or resume token.
use super::{
    Entry, Graph, Plan, child,
    wire::{AttemptReply, WireValue, parse_reply},
};
use flow_model::{Error, native_task::InvocationId};
use flow_store::RegisteredPortOrigin;
use std::{
    collections::BTreeMap,
    path::Path,
    time::{Duration, Instant},
};

#[derive(Debug, PartialEq, Eq, serde::Serialize)]
pub(super) struct ExecutableRelation {
    pub workspace: String,
    pub admission_digest: String,
    pub definition_id: String,
    pub task_path: String,
    pub native_namespace: &'static str,
    pub invocation: InvocationId,
    pub executable_revision: String,
}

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

/// Only takes the fresh plan that will be lowered by Graph::new. There is no
/// invocation parameter from which to import a caller's claimed association.
#[allow(dead_code)] // Private fixture seam; not reachable from commands.
pub(super) fn execute(
    plan: &Plan,
    origin: &RegisteredPortOrigin,
    python: &Path,
    inputs: BTreeMap<&str, WireValue>,
) -> Result<(ExecutableRelation, AttemptReply), Error> {
    let graph = admitted_graph(plan, origin)?;
    let entry = entry_for(&graph, origin.port().owner().task_path())?;
    if plan.artifacts
        || plan.placement.is_some()
        || plan.repair_source.is_some()
        || entry.task.retry.is_some()
        || entry.task.deadline_at_ms.is_some()
        || entry.task.trigger_rule.is_some()
        || !entry.task.assets.is_empty()
        || !entry.task.after.is_empty()
        || !entry
            .task
            .inputs
            .keys()
            .map(String::as_str)
            .eq(inputs.keys().copied())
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
    let frame = serde_json::to_vec(&serde_json::json!({"version":1, "source":entry.source,
        "task":entry.task.name,"inputs":inputs,"admitted":{"module":"rustflow_captured",
        "qualname":entry.task.name,"python":python_level}}))
    .map_err(|_| Error("PORT_EXECUTABLE_PLAN_INVALID"))?;
    let until = Instant::now() + Duration::from_secs(5);
    let raw = child::exchange(
        child::Launch::Direct(python),
        "flow_sdk._local_worker",
        &frame,
        Vec::new(),
        || Instant::now() < until,
        Some(Duration::from_secs(5)),
    )
    .map_err(|_| Error("PORT_EXECUTABLE_WORKER_REFUSED"))?;
    let reply = parse_reply(&raw).map_err(|_| Error("PORT_EXECUTABLE_WORKER_REFUSED"))?;
    if !matches!(reply, AttemptReply::Succeeded(_)) {
        return Err(Error("PORT_EXECUTABLE_WORKER_REFUSED"));
    }
    Ok((
        ExecutableRelation {
            workspace: origin.workspace().into(),
            admission_digest: origin.admission_digest().into(),
            definition_id: origin.port().owner().definition_id().into(),
            task_path: entry.task.name.clone(),
            native_namespace: super::NAMESPACE,
            invocation: entry.invocation.id.clone(),
            executable_revision: entry.invocation.definition.clone(),
        },
        reply,
    ))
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[ignore = "requires isolated real workspace fixture and CPython 3.13 with the checkout SDK"]
    fn admitted_producer_runs_and_feeds_existing_native_worker() {
        let root = std::path::PathBuf::from(std::env::var_os("RF_PORT_ORIGIN_FIXTURE").unwrap());
        let python = std::path::PathBuf::from(std::env::var_os("RF_PORT_ORIGIN_PYTHON").unwrap());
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
        let source = fixture["source"].as_str().unwrap();
        let plan = |source: &str| {
            Plan::read(serde_json::json!({"version":1,"source":source,"tasks":[{"name":"up","inputs":{}}]}).to_string().as_bytes()).unwrap()
        };
        assert!(matches!(
            execute(
                &plan("def up(): return 21\n"),
                &origin,
                &python,
                BTreeMap::new()
            ),
            Err(Error("PORT_EXECUTABLE_SOURCE_MISMATCH"))
        ));
        let (relation, reply) = execute(&plan(source), &origin, &python, BTreeMap::new()).unwrap();
        assert_eq!(
            relation.invocation,
            entry_for(&admitted_graph(&plan(source), &origin).unwrap(), "up")
                .unwrap()
                .invocation
                .id
        );
        assert_eq!(relation.workspace, origin.workspace());
        assert_eq!(relation.admission_digest, origin.admission_digest());
        assert_ne!(relation.executable_revision, plan(source).digest().unwrap());
        let AttemptReply::Succeeded(value) = reply else {
            panic!("missing producer value")
        };
        assert_eq!(serde_json::to_value(&value).unwrap(), 20);
        for (module, python_level) in [
            ("_flow_local_source", [3, 13]),
            ("rustflow_captured", [3, 14]),
        ] {
            let mismatch = serde_json::to_vec(&serde_json::json!({"version":1,"source":source,"task":"up","inputs":{},"admitted":{"module":module,"qualname":"up","python":python_level}})).unwrap();
            assert!(
                child::exchange(
                    child::Launch::Direct(&python),
                    "flow_sdk._local_worker",
                    &mismatch,
                    Vec::new(),
                    || true,
                    Some(Duration::from_secs(2))
                )
                .is_err()
            );
        }
        // Ordinary consumer shape, using the normal worker selection and
        // argument handoff (not asserting a workspace admission for it).
        let source = "from flow_sdk.local import task\n@task\ndef up(): return 0\n@task(inputs={'x':'up'})\ndef down(x): return x + 22\n";
        let frame = serde_json::to_vec(
            &serde_json::json!({"version":1,"source":source,"task":"down","inputs":{"x":value}}),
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
