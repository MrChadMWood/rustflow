//! Private, fenced, import-free scalar fixture through the existing builder and worker.
use super::{
    Entry, Graph, Plan, child,
    wire::{AttemptReply, WireValue, parse_reply},
};
use flow_model::Error;
use flow_store::{
    RegisteredPortOrigin,
    native_task::{ExecutableOriginPin, LocalExecutableAttempt, SqliteTaskStore},
};
use std::{path::Path, time::Duration};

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

fn build_pin(plan: &Plan, origin: &RegisteredPortOrigin) -> Result<ExecutableOriginPin, Error> {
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
    ExecutableOriginPin::validate_local_scalar(origin, entry.source, &entry.invocation)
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

/// Transport the exact frame from the trusted parent. A missing or
/// malformed reply leaves the native attempt unresolved (no failure receipt).
fn execute_attempt(
    store: &mut SqliteTaskStore,
    attempt: &LocalExecutableAttempt<'_>,
    python: &Path,
    entry: &Entry<'_>,
) -> Result<flow_model::native_task::Receipt, Error> {
    use flow_model::result_bundle::{ProposedOutcome, ResultBundle};
    let frame = attempt_frame(store, entry, attempt)?;
    let raw = child::admitted_fixture(python, &frame, || {
        store.verify_local_executable_attempt(attempt).is_ok()
    })
    .map_err(|_| Error("PORT_EXECUTABLE_WORKER_REFUSED"))?;
    let bundle = match parse_reply(&raw).map_err(|_| Error("PORT_EXECUTABLE_WORKER_REFUSED"))? {
        AttemptReply::Succeeded(WireValue::Scalar(value)) => Some(ResultBundle::new(
            super::NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: Some(value.into_return()),
                outputs: vec![],
                checks: vec![],
            },
        )?),
        AttemptReply::Failed => None,
        _ => return Err(Error("PORT_EXECUTABLE_WORKER_REFUSED")),
    };
    store
        .complete_local_executable_attempt(attempt, bundle.as_ref())
        .map_err(|_| Error("PORT_EXECUTABLE_ACCEPTANCE_UNCONFIRMED"))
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
    fn native_attempt_rechecks_the_real_worker_and_accepts_only_the_exact_scalar() {
        let (root, python, source, origin) = fixture();
        let plan = plan(&source);
        let graph = admitted_graph(&plan, &origin).unwrap();
        let entry = entry_for(&graph, "up").unwrap();
        let pin = build_pin(&plan, &origin).unwrap();
        let db = root.parent().unwrap().join("worker-pin.sqlite");
        let claim = |db: &Path| {
            let mut store = SqliteTaskStore::initialize(db, super::super::NAMESPACE).unwrap();
            let deployment = store.deployment().clone();
            let worker = store.register_worker("worker-pin-fixture").unwrap();
            store
                .submit_local_executable_origin(&deployment, &pin)
                .unwrap();
            let attempt = store
                .claim_local_executable_origin(&deployment, &pin, &worker, 30_000)
                .unwrap()
                .unwrap();
            (store, attempt)
        };
        let (mut store, attempt) = claim(&db);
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
        // A refused exchange never establishes non-start. Each negative
        // process control has its own attempt and is never dispatched again.
        let reject = |label: &str,
                      python: &Path,
                      admitted: bool,
                      change: &dyn Fn(&mut serde_json::Value)| {
            let separate = root
                .parent()
                .unwrap()
                .join(format!("refused-{label}.sqlite"));
            let (store, attempt) = claim(&separate);
            let frame = attempt_frame(&store, entry, &attempt).unwrap();
            let mut wire = serde_json::from_slice(&frame).unwrap();
            change(&mut wire);
            let bytes = serde_json::to_vec(&wire).unwrap();
            let live = || store.verify_local_executable_attempt(&attempt).is_ok();
            let result = if admitted {
                child::admitted_fixture(python, &bytes, live)
            } else {
                child::exchange(
                    child::Launch::Direct(python),
                    "flow_sdk._local_worker",
                    &bytes,
                    Vec::new(),
                    live,
                    Some(Duration::from_secs(5)),
                )
            };
            assert!(result.is_err(), "accepted refused control {label}");
            let commit = format!("local:{}", attempt.admission().fence.attempt);
            assert!(store.lookup(&commit).unwrap().is_none());
        };
        reject("ordinary", &python, false, &|_| {});
        // Tamper after the trusted parent created the frame: the actual child
        // must refuse even when the changed source still returns the same value.
        reject("source", &python, true, &|wire| {
            wire["source"] = format!("{source}\n").into()
        });
        for (key, value) in [
            ("module", serde_json::json!("_flow_local_source")),
            ("qualname", serde_json::json!("down")),
            ("python", serde_json::json!([3, 14])),
        ] {
            reject(key, &python, true, &|wire| {
                wire["admitted"][key] = value.clone()
            });
        }
        reject("unpinned", &python, true, &|wire| {
            let metadata = wire["admitted"].as_object_mut().unwrap();
            metadata.remove("source_digest");
            metadata.insert("check_only".into(), false.into());
        });
        let wrong_python = PathBuf::from(std::env::var_os("RF_PORT_ORIGIN_WRONG_PYTHON").unwrap());
        reject("interpreter", &wrong_python, true, &|_| {});
        let commit = format!("local:{}", attempt.admission().fence.attempt);
        assert!(store.lookup(&commit).unwrap().is_none());
        let receipt = execute_attempt(&mut store, &attempt, &python, entry).unwrap();
        assert!(matches!(
            attempt_frame(&store, entry, &attempt),
            Err(Error("PORT_EXECUTABLE_ATTEMPT_REFUSED"))
        ));
        drop(store);
        let reader = SqliteTaskStore::open_read_only(&db).unwrap();
        assert_eq!(reader.lookup(&commit).unwrap(), Some(receipt));
        let bundle = reader.lookup_bundle(&commit).unwrap().unwrap();
        assert_eq!(
            super::super::Scalar::from_bundle(&bundle).unwrap(),
            super::super::Scalar::Integer(20)
        );
    }

    #[test]
    #[ignore = "requires isolated real workspace fixture and CPython 3.13 with the checkout SDK"]
    fn graph_origin_pin_reopens_before_body_and_never_claims() {
        let (root, _, source, origin) = fixture();
        assert!(matches!(
            build_pin(&plan("def up(): return 21\n"), &origin),
            Err(Error("PORT_EXECUTABLE_SOURCE_MISMATCH"))
        ));
        let plan = plan(&source);
        let pin = build_pin(&plan, &origin).unwrap();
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
        let rebuilt = build_pin(&plan, &origin).unwrap();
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
