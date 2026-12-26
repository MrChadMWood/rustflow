//! Reached scoped SOURCE transactions. Process testimony here is synthetic;
//! actual Python/controller-loss journeys are separate public controls.
use super::*;
use crate::workspace::task_proposals::controls::image as catalog;

#[path = "source_request_budget_controls.rs"]
mod request_budget_controls;

#[path = "source_request_controls.rs"]
mod request_controls;

#[path = "source_birth_controls.rs"]
mod birth_controls;

fn record(store: &Store<'_>, id: &str, domain: &str) -> Value {
    let raw: Vec<u8> = store
        .connection
        .query_row(
            "SELECT canonical_body FROM records WHERE record_id=?1 AND domain=?2",
            params![id, domain],
            |r| r.get(0),
        )
        .unwrap();
    object!({"schema_version":1,"record_type":domain,"record_id":id,"payload":serde_json::from_slice::<Value>(&raw).unwrap()})
}

fn fresh(p: &OperationalProfile) -> (Scratch, Store<'_>, Value, Value, Value) {
    fresh_with_arguments(p, None, true)
}

fn fresh_with_arguments<'p>(
    p: &'p OperationalProfile,
    extra: Option<&Value>,
    budgeted: bool,
) -> (Scratch, Store<'p>, Value, Value, Value) {
    fresh_with_stage(p, extra, budgeted, true)
}

fn fresh_with_stage<'p>(
    p: &'p OperationalProfile,
    extra: Option<&Value>,
    budgeted: bool,
    intend: bool,
) -> (Scratch, Store<'p>, Value, Value, Value) {
    let (scratch, retained_profile, historical, manifest) = fixture();
    assert_eq!(retained_profile.profile_id, p.profile_id);
    let old = Store::open(&historical, p).unwrap();
    let operation = read_operation::Operation::begin(&old.connection, p, Instant::now()).unwrap();
    let start = initial(
        &old.connection,
        p,
        manifest["scenarios"]["run"]["source_command_id"]
            .as_str()
            .unwrap(),
    )
    .unwrap()
    .unwrap();
    let mut command = start["command"].clone();
    let environment = record(
        &old,
        start["environment_id"].as_str().unwrap(),
        "environment",
    );
    let source_record = record(
        &old,
        start["source_id"].as_str().unwrap(),
        "source_snapshot",
    );
    let captured = source_capture::read_bytes(
        &old.root,
        source_record,
        p,
        source_capture_budget(p).unwrap(),
    )
    .unwrap();
    let constructed = constructions::read(
        &old.connection,
        p,
        start["children"]["construction"].as_str().unwrap(),
    )
    .unwrap()
    .unwrap()
    .into_owned(&old.connection)
    .unwrap();
    operation.finish(&old.connection, Ok(())).unwrap();
    drop(old);
    // Import immutable content into a new candidate, never reinterpret the old
    // fixture's launch/approval grammar or mutate its preserved histories.
    let path = historical.join("scoped-successor");
    initialize(&path, &event_id("command").unwrap(), p).unwrap();
    let mut store = Store::open(&path, p).unwrap();
    let header_path = path.join("format.json");
    let mut header: Value = serde_json::from_slice(&fs::read(&header_path).unwrap()[5..]).unwrap();
    for name in [
        crate::storage_format::SOURCE_INVOCATION_EXECUTION,
        crate::storage_format::SOURCE_INVOCATION_RECOVERY,
        crate::storage_format::SOURCE_INTENTION_RECOVERY,
        crate::storage_format::SOURCE_FINALIZATION_RECOVERY,
        crate::storage_format::INVOCATION_BUDGET,
        crate::storage_format::INVOCATION_CLOCK_DOMAIN,
        crate::storage_format::INVOCATION_EXECUTION,
        crate::storage_format::INVOCATION_RECOVERY,
    ] {
        header["record_contracts"]["required_contracts"][name] = object!(1);
    }
    header["record_contracts_digest"] = crate::storage_format::digest(&header["record_contracts"])
        .unwrap()
        .into();
    let mut genesis = file_outputs::read_fact(
        &store.connection,
        p,
        1,
        "WORKSPACE_INITIALIZED",
        header["workspace_id"].as_str().unwrap(),
    )
    .unwrap();
    genesis["record_contracts"] = header["record_contracts"].clone();
    genesis["record_contracts_digest"] = header["record_contracts_digest"].clone();
    let raw = canonical(&genesis, p).unwrap();
    store
        .connection
        .execute(
            "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=1",
            params![raw, identity::blob_digest(&raw)],
        )
        .unwrap();
    let mut raw = b"lf/2\n".to_vec();
    raw.extend(canonical(&header, p).unwrap());
    fs::write(header_path, raw).unwrap();
    let owner = store.stamp();
    let capture_policy = flow_model::capture_policy::record(p).unwrap();
    assert_eq!(
        captured.record()["payload"]["capture_policy_id"],
        capture_policy["record_id"]
    );
    store
        .register_source_capture_policy(&owner, &event_id("command").unwrap(), &capture_policy)
        .unwrap();
    let policy = flow_model::execution_policy::record(p).unwrap();
    assert_eq!(constructed["bindings"]["policy_id"], policy["record_id"]);
    store
        .register_task_execution_policy(&owner, &event_id("command").unwrap(), &policy)
        .unwrap();
    let source = captured.record()["record_id"].as_str().unwrap().to_owned();
    let capture_id = event_id("command").unwrap();
    let mut capture = store
        .prepare_source_capture(&owner, &capture_id, captured)
        .unwrap();
    capture.install().unwrap();
    capture.commit().unwrap();
    store
        .register_environment(&owner, &event_id("command").unwrap(), &environment)
        .unwrap();
    command["command_id"] = event_id("command").unwrap().into();
    command["workspace"] = header["workspace_id"].clone();
    command["expected_incarnation"] = owner.incarnation.clone().into();
    command["arguments"]["invocation_policy"] = object!({"version":2,"clock_kind":"LINUX_BOOTTIME_TIME_NAMESPACE_CS:2","recovery":"QUIESCENT_NEVER_ADMITTED:1",
        "maximum_segments":"3","overall_deadline_ms":"30000","segment_deadline_ms":"9000"});
    if !budgeted {
        command["arguments"]
            .as_object_mut()
            .unwrap()
            .remove("invocation_policy");
    }
    if let Some(extra) = extra {
        for (field, value) in extra.as_object().unwrap() {
            command["arguments"][field] = value.clone();
        }
    }
    let children = Value::Object(
        ROLES
            .iter()
            .map(|role| (role.to_string(), event_id("command").unwrap().into()))
            .collect(),
    );
    store
        .begin_source_command(
            &command,
            &children,
            &source,
            environment["record_id"].as_str().unwrap(),
        )
        .unwrap();
    let scope = object!({"source_snapshot_ids":[source],"environment_id":environment["record_id"]});
    let approval = store
        .approve_trusted_compile(&owner, children["approval"].as_str().unwrap(), &scope)
        .unwrap();
    let request = object!({"argv":["/synthetic/source-scoped-builder"]});
    let mut bindings = constructed["bindings"].clone();
    bindings["approval_id"] = approval["record"]["record_id"].clone();
    bindings["launch_id"] = children["launch"].clone();
    bindings["launch_request_digest"] =
        identity::blob_digest(&canonical(&request, p).unwrap()).into();
    let compiler = object!({"operation":"trusted_builder","arguments":command["arguments"],"profile_id":p.profile_id,"trust_project":true});
    store
        .begin_construction(
            &owner,
            children["construction"].as_str().unwrap(),
            &compiler,
            &bindings,
        )
        .unwrap();
    let launch = store
        .begin_launch(children["launch"].as_str().unwrap(), &request)
        .unwrap();
    let process = object!({"pid":"123","start_ticks":"456","boot_id":"synthetic-store-test","containment":"synthetic-store-test","channel_id":"synthetic-store-test"});
    store.register_launch(&launch, &process).unwrap();
    drop(store.permit_launch(&launch).unwrap());
    let exit = store
        .record_launch_exit(&launch, &process, Some(0), None)
        .unwrap();
    let proposal = object!({"definition":constructed["definition"],"source_map":constructed["source_map"],"implementation_identity":constructed["implementation_identity"],
        "implementation_descriptor":constructed["implementation_descriptor"],"process_receipt":exit});
    let built = store
        .commit_construction(
            &owner,
            children["construction"].as_str().unwrap(),
            &proposal,
        )
        .unwrap();
    let workflow = store.source_workflow_request(&command).unwrap();
    if intend {
        store
            .begin_workflow(
                &workflow,
                &event_id("run").unwrap(),
                &object!({"unit":event_id("command").unwrap()}),
            )
            .unwrap();
    }
    (scratch, store, command, children, built)
}

fn acquire(
    store: &mut Store<'_>,
    p: &OperationalProfile,
    source: &Value,
    exhaust: bool,
) -> Result<OwnerStamp, Error> {
    let operation = read_operation::Operation::begin(&store.connection, p, Instant::now())?;
    let result = (|| {
        if exhaust {
            read_operation::step(
                &store.connection,
                read_operation::remaining_work(&store.connection),
            )?;
        }
        let (scope, child) = SourceWorkflowScope::from_request(&store.connection, p, source)?;
        invocation_segments::acquire_scoped(
            &store.root,
            &store._owner,
            &store._guard,
            &mut store.connection,
            p,
            (&child, Some(&scope)),
        )
    })();
    operation.finish(&store.connection, result)
}

#[test]
fn scoped_source_acquisition_reaches_rollback_and_exact_transaction_bounds() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let _clock = crate::workspace::invocation_budgets::frozen_clock::freeze();
    let (_scratch, mut store, source, _, _) = fresh(&p);
    let before = catalog(&store.connection);
    assert_eq!(
        acquire(&mut store, &p, &source, true),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(catalog(&store.connection), before);
    for (condition, count) in [
        ("BEFORE INSERT ON facts WHEN NEW.kind='OWNER_ACQUIRED'", 0),
        (
            "BEFORE INSERT ON facts WHEN NEW.kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED'",
            1,
        ),
        (
            "BEFORE INSERT ON read_projection_versions WHEN NEW.entity_key='workspace' AND EXISTS(SELECT 1 FROM facts f JOIN workspace_header h ON h.last_sequence=f.sequence AND h.generation=f.owner_generation WHERE f.kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED' AND json_type(CAST(f.canonical_body AS TEXT),'$.source_scope')='object')",
            2,
        ),
    ] {
        let reached = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = reached.clone();
        store
            .connection
            .update_hook(Some(
                move |action: rusqlite::hooks::Action, _db: &str, table: &str, _row: i64| {
                    if action == rusqlite::hooks::Action::SQLITE_INSERT && table == "facts" {
                        observed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                },
            ))
            .unwrap();
        store.connection.execute_batch(&format!("CREATE TEMP TRIGGER source_scope_abort {condition} BEGIN SELECT RAISE(ABORT,'scoped SOURCE reached'); END;")).unwrap();
        assert_eq!(
            acquire(&mut store, &p, &source, false),
            Err(Error("STORAGE_IO"))
        );
        store
            .connection
            .update_hook(None::<fn(rusqlite::hooks::Action, &str, &str, i64)>)
            .unwrap();
        store
            .connection
            .execute_batch("DROP TRIGGER source_scope_abort")
            .unwrap();
        assert_eq!(reached.load(std::sync::atomic::Ordering::Relaxed), count);
        assert_eq!(catalog(&store.connection), before);
    }
    store.connection.execute_batch("CREATE TEMP TRIGGER source_scope_abort BEFORE INSERT ON facts WHEN NEW.kind='OWNER_ACQUIRED' BEGIN SELECT RAISE(ABORT,'SOURCE bytes admitted'); END;").unwrap();
    let (mut low, mut high) = (1, p.limit("transaction_batch_bytes").unwrap());
    while low < high {
        let middle = low + (high - low) / 2;
        let mut bounded = p.clone();
        bounded.payload["limits"]["transaction_batch_bytes"] = middle.to_string().into();
        match acquire(&mut store, &bounded, &source, false) {
            Err(Error("RESOURCE_LIMIT")) => low = middle + 1,
            Err(Error("STORAGE_IO")) => high = middle,
            other => panic!("unexpected scoped byte probe: {other:?}"),
        }
        assert_eq!(catalog(&store.connection), before);
    }
    let mut exact = p.clone();
    exact.payload["limits"]["transaction_batch_bytes"] = low.to_string().into();
    assert_eq!(
        acquire(&mut store, &exact, &source, false),
        Err(Error("STORAGE_IO"))
    );
    store
        .connection
        .execute_batch("DROP TRIGGER source_scope_abort")
        .unwrap();
    let mut short = exact.clone();
    short.payload["limits"]["transaction_batch_bytes"] = (low - 1).to_string().into();
    assert_eq!(
        acquire(&mut store, &short, &source, false),
        Err(Error("RESOURCE_LIMIT"))
    );
    short = exact.clone();
    short.payload["limits"]["transaction_batch_events"] = object!("1");
    assert_eq!(
        acquire(&mut store, &short, &source, false),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(catalog(&store.connection), before);
    exact.payload["limits"]["transaction_batch_events"] = object!("2");
    let previous = store.stamp();
    let current = acquire(&mut store, &exact, &source, false).unwrap();
    assert_eq!(current.generation, previous.generation + 1);
    assert_eq!(
        store.recovered_source_workflow_request(&source),
        Err(Error("STALE_OWNER"))
    );
    store.stamp = current;
    let child = store.recovered_source_workflow_request(&source).unwrap();
    assert!(store.workflow_execution_resumed(&child).unwrap());
    store.review_workflow(&child).unwrap();
    eprintln!("source_scoped_acquisition_exact_bytes={low} exact_events=2 rollback_catalog=true");
}

#[test]
fn scoped_source_parent_publication_rolls_back_after_terminal_header_and_projections() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let _clock = crate::workspace::invocation_budgets::frozen_clock::freeze();
    let (_scratch, mut store, source, children, built) = fresh(&p);
    store.stamp = acquire(&mut store, &p, &source, false).unwrap();
    let workflow = complete_live_workflow(&mut store, &p, &source, &children, &built);
    assert_eq!(workflow["execution"], "SUCCEEDED");
    let id = source["command_id"].as_str().unwrap();
    assert_eq!(store.finish_source_command(id), Err(Error("STALE_OWNER")));
    let before = catalog(&store.connection);
    for (condition, count) in [
        (
            "BEFORE INSERT ON facts WHEN NEW.kind='SOURCE_COMMAND_COMPLETED'",
            0,
        ),
        (
            "BEFORE UPDATE ON source_commands WHEN NEW.terminal_sequence IS NOT NULL AND EXISTS(SELECT 1 FROM facts f JOIN workspace_header h ON h.last_sequence=f.sequence AND h.generation=f.owner_generation JOIN read_projection_versions s ON s.valid_from=f.sequence AND s.entity_key=NEW.command_id JOIN read_projection_versions w ON w.valid_from=f.sequence AND w.entity_key='workspace' WHERE f.entity_id=NEW.command_id AND f.kind='SOURCE_COMMAND_COMPLETED' AND json_extract(CAST(f.canonical_body AS TEXT),'$.recovery.kind')='SOURCE_WORKFLOW_SUCCESSOR:1')",
            1,
        ),
    ] {
        let reached = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = reached.clone();
        store
            .connection
            .update_hook(Some(
                move |action: rusqlite::hooks::Action, _db: &str, table: &str, _row: i64| {
                    if action == rusqlite::hooks::Action::SQLITE_INSERT && table == "facts" {
                        observed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                },
            ))
            .unwrap();
        store.connection.execute_batch(&format!("CREATE TEMP TRIGGER scoped_parent_abort {condition} BEGIN SELECT RAISE(ABORT,'scoped parent reached'); END;")).unwrap();
        assert_eq!(
            store.finish_recovered_source_command(&source),
            Err(Error("STORAGE_IO"))
        );
        store
            .connection
            .update_hook(None::<fn(rusqlite::hooks::Action, &str, &str, i64)>)
            .unwrap();
        store
            .connection
            .execute_batch("DROP TRIGGER scoped_parent_abort")
            .unwrap();
        assert_eq!(reached.load(std::sync::atomic::Ordering::Relaxed), count);
        assert_eq!(catalog(&store.connection), before);
    }
    let operation =
        read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
    let start = initial(&store.connection, &p, id).unwrap().unwrap();
    let cut = publication::cut(&store.connection).unwrap();
    let proof = execution::ExecutionProof::for_source(&store.connection, &p, &start, cut)
        .unwrap()
        .unwrap();
    let authority = recovery::Authority::from_execution(&start, proof);
    let joined =
        joined_prepared_authorized(&store.connection, &p, &start, authority.execution()).unwrap();
    let mut body = terminal_body(&store.connection, &p, &start, &joined, cut + 1).unwrap();
    authority.decorate(&mut body);
    let (borrowed, bounds) =
        prepare_terminal_append(&store.connection, &p, &start, &joined, cut + 1, &authority)
            .unwrap();
    assert_eq!(borrowed.body.as_bytes(), canonical(&body, &p).unwrap());
    assert_eq!(
        bounds.definition,
        read_operation::admit_logical_bounds(&store.connection, &joined.value["definition_ref"])
            .unwrap()
    );
    let recovery = authority
        .terminal_fields()
        .into_iter()
        .find(|(name, _)| *name == "recovery")
        .unwrap()
        .1;
    assert_eq!(
        bounds.recovery,
        Some(read_operation::admit_logical_bounds(&store.connection, recovery).unwrap())
    );
    let result = assemble_outcome_with_bounds(
        &store.connection,
        &p,
        start,
        joined,
        cut + 1,
        Some(&authority),
        Some(bounds),
    )
    .unwrap()
    .into_owned(&store.connection)
    .unwrap();
    let bytes = canonical(&result, &p).unwrap().len();
    let prepared = prepare_append(&store.connection, &p, &body, cut + 1).unwrap();
    let batch =
        canonical(&body, &p).unwrap().len() * 3 + canonical(&prepared.workspace, &p).unwrap().len();
    operation.finish(&store.connection, Ok(())).unwrap();
    for (limit, value) in [
        ("transaction_batch_bytes", batch - 1),
        ("transaction_batch_events", 0),
    ] {
        let mut short = p.clone();
        short.payload["limits"][limit] = value.to_string().into();
        assert_eq!(
            prepare_append(&store.connection, &short, &body, cut + 1).err(),
            Some(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(catalog(&store.connection), before);
    }
    let mut exact = p.clone();
    exact.payload["limits"]["transaction_batch_bytes"] = batch.to_string().into();
    exact.payload["limits"]["transaction_batch_events"] = object!("1");
    drop(prepare_append(&store.connection, &exact, &body, cut + 1).unwrap());
    // Outer logical-return injection preserves the original metadata/document
    // profile. It is a diagnostic bound, not a newly accepted support profile.
    let mut short = p.clone();
    short.limits.bytes = bytes - 1;
    let operation =
        read_operation::Operation::begin(&store.connection, &short, Instant::now()).unwrap();
    let refused = store.finish_recovered_source_command(&source);
    assert_eq!(
        operation.finish(&store.connection, refused),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(catalog(&store.connection), before);
    let mut exact_return = p.clone();
    exact_return.limits.bytes = bytes;
    let operation =
        read_operation::Operation::begin(&store.connection, &exact_return, Instant::now()).unwrap();
    let finished = store.finish_recovered_source_command(&source);
    assert_eq!(
        operation.finish(&store.connection, finished).unwrap(),
        result
    );
    let after = catalog(&store.connection);
    assert_eq!(
        store.finish_recovered_source_command(&source).unwrap(),
        result
    );
    assert_eq!(catalog(&store.connection), after);
    eprintln!(
        "source_scoped_parent_exact_logical_bytes={bytes} prepared_batch_bytes={batch} event_edge=1 rollback_catalog=true"
    );
}

fn metadata_recover(
    store: &mut Store<'_>,
    p: &OperationalProfile,
    source: &Value,
) -> Result<Value, Error> {
    let operation = read_operation::Operation::begin(&store.connection, p, Instant::now())?;
    let result = recovery::recover(
        &store.root,
        &store._owner,
        &store._guard,
        &mut store.connection,
        p,
        source,
    );
    operation.finish(&store.connection, result)
}

#[test]
fn scoped_source_refusals_preserve_pending_work_and_execution_ownership() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let _clock = crate::workspace::invocation_budgets::frozen_clock::freeze();
    let (_scratch, mut store, source, _, _) = fresh(&p);
    let before = catalog(&store.connection);
    let derived = store.source_workflow_request(&source).unwrap();
    let operation =
        read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
    let initial = workflows::initial(
        &store.connection,
        &p,
        derived["command_id"].as_str().unwrap(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(derived, initial["command"]);
    operation.finish(&store.connection, Ok(())).unwrap();
    let mut collision = source.clone();
    collision["arguments"]["interpreter"] = object!("/nonexistent");
    assert_eq!(
        store.source_workflow_request(&collision),
        Err(Error("INTENT_COLLISION"))
    );
    assert_eq!(catalog(&store.connection), before);
    assert_eq!(
        acquire(&mut store, &p, &collision, false),
        Err(Error("INTENT_COLLISION"))
    );
    assert_eq!(
        store.finish_recovered_source_command(&source),
        Err(Error("SOURCE_RECOVERY_REQUIRED"))
    );
    assert_eq!(
        metadata_recover(&mut store, &p, &source),
        Err(Error("WORKFLOW_RECOVERY_REQUIRED"))
    );
    assert_eq!(catalog(&store.connection), before);
    store.stamp = acquire(&mut store, &p, &source, false).unwrap();
    let before = catalog(&store.connection);
    assert_eq!(
        store.finish_recovered_source_command(&collision),
        Err(Error("INTENT_COLLISION"))
    );
    assert_eq!(
        store.finish_recovered_source_command(&source),
        Err(Error("WORKFLOW_RECOVERY_REQUIRED"))
    );
    assert_eq!(
        metadata_recover(&mut store, &p, &source),
        Err(Error("WORKFLOW_RECOVERY_REQUIRED"))
    );
    assert_eq!(catalog(&store.connection), before);
    let child = store.recovered_source_workflow_request(&source).unwrap();
    assert!(store.workflow_execution_resumed(&child).unwrap());
    store.review_workflow(&child).unwrap();
}

#[test]
fn source_child_request_derivation_preserves_declared_selection_and_reuse() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let extra =
        object!({"targets":[{"task_path":"unit","output_name":null}],"reuse_eligible":true});
    let _clock = crate::workspace::invocation_budgets::frozen_clock::freeze();
    let (_scratch, store, source, children, built) = fresh_with_arguments(&p, Some(&extra), false);
    let before = catalog(&store.connection);
    let child = store.source_workflow_request(&source).unwrap();
    assert_eq!(
        child,
        object!({"schema_version":1,"command_id":children["workflow"],"workspace":source["workspace"],"operation":"run_workflow",
        "arguments":{"construction_id":children["construction"],"construction_request_digest":built["request_digest"],
            "targets":[{"task_path":"unit","output_name":null}],"reuse_eligible":true},
        "profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":source["expected_incarnation"]})
    );
    assert!(child["arguments"].get("partition").is_none());
    assert!(child["arguments"].get("task_partitions").is_none());
    assert!(child["arguments"].get("invocation_policy").is_none());
    assert_eq!(store.source_workflow_request(&source).unwrap(), child);
    assert_eq!(catalog(&store.connection), before);
}

#[test]
fn scoped_source_metadata_publication_rolls_back_and_preserves_execution_predecessor() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let _clock = crate::workspace::invocation_budgets::frozen_clock::freeze();
    let (_scratch, mut store, source, children, built) = fresh(&p);
    let producer = store.stamp();
    store.stamp = acquire(&mut store, &p, &source, false).unwrap();
    let execution_owner = store.stamp();
    let workflow = complete_live_workflow(&mut store, &p, &source, &children, &built);
    let before = catalog(&store.connection);
    for (condition, count) in [
        ("BEFORE INSERT ON facts WHEN NEW.kind='OWNER_ACQUIRED'", 0),
        (
            "BEFORE INSERT ON facts WHEN NEW.kind='SOURCE_FINALIZATION_ACQUIRED'",
            1,
        ),
        (
            "BEFORE INSERT ON facts WHEN NEW.kind='SOURCE_COMMAND_COMPLETED'",
            2,
        ),
        (
            "BEFORE UPDATE ON source_commands WHEN NEW.terminal_sequence IS NOT NULL AND EXISTS(SELECT 1 FROM facts f JOIN workspace_header h ON h.last_sequence=f.sequence AND h.generation=f.owner_generation JOIN read_projection_versions s ON s.valid_from=f.sequence AND s.entity_key=NEW.command_id JOIN read_projection_versions w ON w.valid_from=f.sequence AND w.entity_key='workspace' WHERE f.entity_id=NEW.command_id AND f.kind='SOURCE_COMMAND_COMPLETED' AND json_extract(CAST(f.canonical_body AS TEXT),'$.recovery.kind')='SOURCE_FINALIZATION_ONLY:1')",
            3,
        ),
    ] {
        let reached = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = reached.clone();
        store
            .connection
            .update_hook(Some(
                move |action: rusqlite::hooks::Action, _db: &str, table: &str, _row: i64| {
                    if action == rusqlite::hooks::Action::SQLITE_INSERT && table == "facts" {
                        observed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                },
            ))
            .unwrap();
        store.connection.execute_batch(&format!("CREATE TEMP TRIGGER scoped_metadata_abort {condition} BEGIN SELECT RAISE(ABORT,'scoped metadata reached'); END;")).unwrap();
        assert_eq!(
            metadata_recover(&mut store, &p, &source),
            Err(Error("STORAGE_IO"))
        );
        store
            .connection
            .update_hook(None::<fn(rusqlite::hooks::Action, &str, &str, i64)>)
            .unwrap();
        store
            .connection
            .execute_batch("DROP TRIGGER scoped_metadata_abort")
            .unwrap();
        assert_eq!(reached.load(std::sync::atomic::Ordering::Relaxed), count);
        assert_eq!(catalog(&store.connection), before);
    }
    let mut short = p.clone();
    short.payload["limits"]["transaction_batch_events"] = object!("2");
    assert_eq!(
        metadata_recover(&mut store, &short, &source),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(catalog(&store.connection), before);
    let result = metadata_recover(&mut store, &p, &source).unwrap();
    assert_eq!(
        result["producer_owner_generation"],
        producer.generation.to_string()
    );
    assert_eq!(
        result["owner_generation"],
        (execution_owner.generation + 1).to_string()
    );
    assert_eq!(result["workflow"], workflow);
    let after = catalog(&store.connection);
    assert_eq!(metadata_recover(&mut store, &p, &source).unwrap(), result);
    assert_eq!(catalog(&store.connection), after);
    assert_eq!(
        store.finish_recovered_source_command(&source),
        Err(Error("STALE_OWNER"))
    );
}
