//! Private preflight against the existing executable builder. No dispatch or
//! successful association until an executable environment is authenticated.
use super::{Entry, Graph, Plan};
use flow_model::Error;
use flow_store::RegisteredPortOrigin;

// The actual selector used by flow_sdk._local_worker for Entry's request.
const EXECUTOR_MODULE: &str = "_flow_local_source";

/// Only takes the fresh plan that will be lowered by Graph::new. There is no
/// invocation parameter from which to import a caller's claimed association.
#[allow(dead_code)] // Private integration seam; not reachable from commands.
pub(super) fn preflight(plan: &Plan, origin: &RegisteredPortOrigin) -> Result<(), Error> {
    let graph = Graph::new(plan).map_err(|_| Error("PORT_EXECUTABLE_PLAN_INVALID"))?;
    let entry = entry_for(&graph, origin.port().owner().task_path())?;
    origin.verify_source_and_callable(
        entry.source.as_bytes(),
        EXECUTOR_MODULE,
        &entry.task.name,
    )?;

    // The verified workspace environment is not the environment actually
    // selected by this builder. PreviewEnvironment is diagnostics only, and
    // neither an interpreter path nor worker placement proves that closure.
    Err(Error("PORT_EXECUTABLE_ENVIRONMENT_UNVERIFIED"))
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
