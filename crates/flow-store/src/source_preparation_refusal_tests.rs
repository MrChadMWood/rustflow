//! Reached native preparation refusal; synthetic controller testimony, not CLI qualification.
use super::*;

#[test]
fn reached_plan_meter_refusal_terminalizes_only_unstarted_source_and_preserves_use() {
    let (_scratch, p, path, manifest) = fixture();
    let mut store = Store::open(&path, &p).unwrap();
    let (source, children, constructed) = prepare_live_source_construction(
        &mut store,
        &p,
        &manifest,
        "run",
        None,
        Some(&object!({"reuse_eligible":true})),
    );
    let c = &store.connection;
    let before = image(c);
    let count = |table: &str| -> i64 {
        c.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
            row.get(0)
        })
        .unwrap()
    };
    let counts = (
        count("workflows"),
        count("runtime_admissions"),
        count("task_completions"),
    );
    let workflow = children["workflow"].as_str().unwrap();
    let source_id = source["command_id"].as_str().unwrap();
    let mut command = independent_workflow_request(
        &p,
        &source,
        children["construction"].as_str().unwrap(),
        constructed["request_digest"].as_str().unwrap(),
    );
    command["command_id"] = workflow.into();
    command["arguments"]["reuse_eligible"] = true.into();
    let run = event_id("run").unwrap();
    let commands = object!({"unit":event_id("command").unwrap()});
    let probe = workflows::preparation_refusal_probe::arm(c, workflow);
    let result = store.begin_workflow(&command, &run, &commands);
    assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
    let (remaining_before, refused_charge) = probe
        .report()
        .expect("real planner work limit was not reached");
    assert!(remaining_before > 0 && refused_charge > 0);
    drop(probe);
    let c = &store.connection;
    let terminal: Vec<u8> = c.query_row("SELECT canonical_body FROM facts WHERE entity_id=?1 AND kind='SOURCE_COMMAND_REJECTED'", [source_id], |row| row.get(0)).unwrap();
    let terminal: Value = serde_json::from_slice(&terminal).unwrap();
    assert_eq!(terminal["refusal_stage"], "NATIVE_WORKFLOW_PREPARATION");
    assert_eq!(terminal["rejection_code"], "RESOURCE_LIMIT");
    assert_eq!(terminal["execution"], "NOT_STARTED");
    assert_eq!(terminal["shutdown"], "QUIESCENT");
    assert_eq!(terminal["workflow"], Value::Null);
    assert_eq!(
        c.query_row(
            "SELECT count(*) FROM facts WHERE entity_id=?1 AND kind='SOURCE_COMMAND_REJECTED'",
            [source_id],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        1
    );
    assert_eq!(
        c.query_row(
            "SELECT count(*) FROM workflows WHERE command_id=?1",
            [workflow],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
    let after = image(c);
    let old_facts = &before.iter().find(|(name, _)| *name == "facts").unwrap().1;
    let new_facts = &after.iter().find(|(name, _)| *name == "facts").unwrap().1;
    assert_eq!(new_facts.len(), old_facts.len() + 1);
    assert_eq!(
        &new_facts[..old_facts.len()],
        old_facts,
        "immutable fact prefix"
    );
    for (name, rows) in &before {
        if !matches!(
            *name,
            "facts" | "source_commands" | "read_projection_versions" | "workspace_header"
        ) {
            assert_eq!(
                after.iter().find(|(other, _)| other == name).unwrap().1,
                *rows,
                "unrelated table {name}"
            );
        }
    }
    let now = |table: &str| -> i64 {
        c.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
            row.get(0)
        })
        .unwrap()
    };
    assert_eq!(
        (
            now("workflows"),
            now("runtime_admissions"),
            now("task_completions")
        ),
        counts
    );
    let writes = c.total_changes();
    assert_eq!(
        store.source_outcome(&source).unwrap(),
        Some(terminal.clone())
    );
    assert_eq!(
        store.begin_workflow(&command, &run, &commands),
        Err(Error("SOURCE_SELECTION_REJECTED"))
    );
    let mut collision = source.clone();
    collision["arguments"]
        .as_object_mut()
        .unwrap()
        .remove("reuse_eligible");
    validate(&collision, &p).unwrap();
    assert_eq!(
        store.source_outcome(&collision),
        Err(Error("INTENT_COLLISION"))
    );
    assert_eq!(store.connection.total_changes(), writes);
    assert_eq!(image(&store.connection), after);
    // A different fresh SOURCE completes on the same live owner; no recovery
    // or implicit resumption of the rejected command is used.
    let (next, _) = prepare_live_source(&mut store, &p, &manifest, "run");
    store
        .finish_source_command(next["command_id"].as_str().unwrap())
        .unwrap();
    drop(store);
    let reader = Snapshot::open(&path, &p).unwrap();
    let before = image(&reader.connection);
    assert_eq!(
        reader.replay_source_command(&source).unwrap(),
        Some(terminal)
    );
    assert_eq!(reader.connection.total_changes(), 0);
    assert_eq!(image(&reader.connection), before);
    eprintln!(
        "reached_native_plan_refusal remaining_before={remaining_before} refused_charge={refused_charge} unstarted_source=true replay_collision_subsequent_use=true synthetic_process_testimony=true"
    );
}
