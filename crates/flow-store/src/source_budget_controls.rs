//! Direct native permission/compile authority cannot bypass SOURCE expiry.
use super::*;
use crate::workspace::task_proposals::controls::image as catalog;

#[test]
fn source_execution_capability_is_unshipped_and_requires_the_existing_recovery_chain() {
    use crate::storage_format::*;
    let mut candidate = manifest().unwrap();
    assert!(
        candidate["required_contracts"]
            .get(SOURCE_INVOCATION_EXECUTION)
            .is_none()
    );
    candidate["required_contracts"][SOURCE_INVOCATION_EXECUTION] = object!(1);
    assert_eq!(
        validate_manifest(&candidate),
        Err(Error("UNSUPPORTED_STORE_CONTRACT"))
    );
    for capability in [
        INVOCATION_BUDGET,
        INVOCATION_CLOCK_DOMAIN,
        INVOCATION_EXECUTION,
        INVOCATION_RECOVERY,
    ] {
        candidate["required_contracts"][capability] = object!(1);
    }
    validate_manifest(&candidate).unwrap();
    candidate["required_contracts"]
        .as_object_mut()
        .unwrap()
        .remove(INVOCATION_RECOVERY);
    assert_eq!(
        validate_manifest(&candidate),
        Err(Error("UNSUPPORTED_STORE_CONTRACT"))
    );
    candidate["required_contracts"][INVOCATION_RECOVERY] = object!(1);
    candidate["required_contracts"][SOURCE_INVOCATION_EXECUTION] = object!(2);
    assert_eq!(
        validate_manifest(&candidate),
        Err(Error("UNSUPPORTED_STORE_CONTRACT"))
    );
}

#[test]
fn source_successor_capability_requires_execution_and_restart_safe_parent_finalization() {
    use crate::storage_format::*;
    let mut candidate = manifest().unwrap();
    assert!(
        candidate["required_contracts"]
            .get(SOURCE_INVOCATION_RECOVERY)
            .is_none()
    );
    for capability in [
        SOURCE_INVOCATION_RECOVERY,
        SOURCE_INVOCATION_EXECUTION,
        SOURCE_FINALIZATION_RECOVERY,
        INVOCATION_BUDGET,
        INVOCATION_CLOCK_DOMAIN,
        INVOCATION_EXECUTION,
        INVOCATION_RECOVERY,
    ] {
        candidate["required_contracts"][capability] = object!(1);
    }
    validate_manifest(&candidate).unwrap();
    for dependency in [SOURCE_INVOCATION_EXECUTION, SOURCE_FINALIZATION_RECOVERY] {
        candidate["required_contracts"]
            .as_object_mut()
            .unwrap()
            .remove(dependency);
        assert_eq!(
            validate_manifest(&candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
        candidate["required_contracts"][dependency] = object!(1);
        validate_manifest(&candidate).unwrap();
    }
    candidate["required_contracts"][SOURCE_INVOCATION_RECOVERY] = object!(2);
    assert_eq!(
        validate_manifest(&candidate),
        Err(Error("UNSUPPORTED_STORE_CONTRACT"))
    );
}

#[test]
fn source_budget_expiry_blocks_native_builder_permission_and_compile_authorization() {
    // The 1000 ms segment must neither pass during setup nor depend on a sleep:
    // hold the invocation clock and advance it past the segment explicitly.
    let _clock = crate::workspace::invocation_budgets::frozen_clock::freeze();
    let (_scratch, p, historical, manifest) = fixture();
    let old_store = Store::open(&historical, &p).unwrap();
    let operation =
        read_operation::Operation::begin(&old_store.connection, &p, Instant::now()).unwrap();
    let old = initial(
        &old_store.connection,
        &p,
        manifest["scenarios"]["run"]["source_command_id"]
            .as_str()
            .unwrap(),
    )
    .unwrap()
    .unwrap();
    let mut command = old["command"].clone();
    let environment_id = old["environment_id"].as_str().unwrap().to_owned();
    let raw: Vec<u8> = old_store
        .connection
        .query_row(
            "SELECT canonical_body FROM records WHERE record_id=?1 AND domain='environment'",
            [&environment_id],
            |r| r.get(0),
        )
        .unwrap();
    let environment_record = object!({"schema_version":1,"record_type":"environment","record_id":environment_id,"payload":serde_json::from_slice::<Value>(&raw).unwrap()});
    operation.finish(&old_store.connection, Ok(())).unwrap();
    drop(old_store);
    // Start the candidate at genesis; do not reinterpret legacy launch/approval
    // histories as if they had been written under the new mandatory grammar.
    let path = historical.join("budget-workspace");
    initialize(&path, &event_id("command").unwrap(), &p).unwrap();
    let mut store = Store::open(&path, &p).unwrap();
    let header_path = path.join("format.json");
    let mut header: Value = serde_json::from_slice(&fs::read(&header_path).unwrap()[5..]).unwrap();
    for name in [
        crate::storage_format::SOURCE_INVOCATION_EXECUTION,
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
        &p,
        1,
        "WORKSPACE_INITIALIZED",
        header["workspace_id"].as_str().unwrap(),
    )
    .unwrap();
    genesis["record_contracts"] = header["record_contracts"].clone();
    genesis["record_contracts_digest"] = header["record_contracts_digest"].clone();
    let raw = canonical(&genesis, &p).unwrap();
    store
        .connection
        .execute(
            "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=1",
            params![raw, identity::blob_digest(&raw)],
        )
        .unwrap();
    let mut bytes = b"lf/2\n".to_vec();
    bytes.extend(canonical(&header, &p).unwrap());
    fs::write(&header_path, bytes).unwrap();
    let owner = store.stamp();
    let policy = flow_model::capture_policy::record(&p).unwrap();
    store
        .register_source_capture_policy(&owner, &event_id("command").unwrap(), &policy)
        .unwrap();
    let captured = flow_model::source::CapturedSource::capture(
        b"pass\n",
        "python",
        policy["record_id"].as_str().unwrap(),
        p.limits,
        source_capture_budget(&p).unwrap(),
    )
    .unwrap();
    let source = captured.record()["record_id"].as_str().unwrap().to_owned();
    let mut capture = store
        .prepare_source_capture(&owner, &event_id("command").unwrap(), captured)
        .unwrap();
    capture.install().unwrap();
    capture.commit().unwrap();
    store
        .register_environment(&owner, &event_id("command").unwrap(), &environment_record)
        .unwrap();
    command["workspace"] = header["workspace_id"].clone();
    command["expected_incarnation"] = owner.incarnation.clone().into();
    command["command_id"] = event_id("command").unwrap().into();
    command["arguments"]["invocation_policy"] = object!({"version":2,"clock_kind":"LINUX_BOOTTIME_TIME_NAMESPACE_CS:2","recovery":"QUIESCENT_NEVER_ADMITTED:1",
        "maximum_segments":"3","overall_deadline_ms":"30000","segment_deadline_ms":"1000"});
    let environment = environment_id;
    let children = Value::Object(
        ROLES
            .iter()
            .map(|role| (role.to_string(), event_id("command").unwrap().into()))
            .collect(),
    );
    let before_begin = catalog(&store.connection);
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
    store.connection.execute_batch("CREATE TEMP TRIGGER source_member_abort BEFORE INSERT ON facts WHEN NEW.kind='SOURCE_INVOCATION_MEMBER' AND json_extract(CAST(NEW.canonical_body AS TEXT),'$.role')='approval' BEGIN SELECT RAISE(ABORT,'second SOURCE member reached'); END;").unwrap();
    assert_eq!(
        store.begin_source_command(&command, &children, &source, &environment),
        Err(Error("STORAGE_IO"))
    );
    store
        .connection
        .update_hook(None::<fn(rusqlite::hooks::Action, &str, &str, i64)>)
        .unwrap();
    store
        .connection
        .execute_batch("DROP TRIGGER source_member_abort")
        .unwrap();
    assert_eq!(reached.load(std::sync::atomic::Ordering::Relaxed), 2);
    assert_eq!(catalog(&store.connection), before_begin);
    store
        .begin_source_command(&command, &children, &source, &environment)
        .unwrap();
    let operation =
        read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
    let intended = initial(
        &store.connection,
        &p,
        command["command_id"].as_str().unwrap(),
    )
    .unwrap()
    .unwrap();
    let sequence = i64::try_from(
        flow_model::worker::unsigned(intended["committed_sequence"].as_str().unwrap()).unwrap(),
    )
    .unwrap();
    let member_values = source_invocations::members(&intended, &p).unwrap();
    let mut short = p.clone();
    short.payload["limits"]["transaction_batch_events"] = object!("2");
    assert_eq!(
        prepare_append(&store.connection, &short, &intended, sequence)
            .unwrap()
            .with_members(member_values.clone())
            .err()
            .map(|e| e.0),
        Some("RESOURCE_LIMIT")
    );
    let mut exact = p.clone();
    exact.payload["limits"]["transaction_batch_events"] = object!("3");
    drop(
        prepare_append(&store.connection, &exact, &intended, sequence)
            .unwrap()
            .with_members(member_values)
            .unwrap(),
    );
    operation.finish(&store.connection, Ok(())).unwrap();
    let owner = store.stamp();
    let scope = object!({"source_snapshot_ids":[source],"environment_id":environment});
    let approval = store
        .approve_trusted_compile(&owner, children["approval"].as_str().unwrap(), &scope)
        .unwrap();
    let approval_id = approval["record"]["record_id"].as_str().unwrap();
    let unrelated_approval = store
        .approve_trusted_compile(&owner, &event_id("command").unwrap(), &scope)
        .unwrap();
    assert_eq!(
        unrelated_approval["receipt"].get("source_invocation_origin"),
        Some(&Value::Null)
    );
    let launch = store
        .begin_launch(
            children["launch"].as_str().unwrap(),
            &object!({"argv":["/synthetic/native-permission-boundary"]}),
        )
        .unwrap();
    let process = object!({"pid":"123","start_ticks":"456","boot_id":"synthetic-store-test","containment":"synthetic-store-test","channel_id":"synthetic-store-test"});
    store.register_launch(&launch, &process).unwrap();
    let authorization = store.compile_authorization(approval_id, &scope).unwrap();
    assert!(authorization.invocation_deadline().unwrap().is_some());
    authorization.deadline().unwrap();
    crate::workspace::invocation_budgets::frozen_clock::advance(1100, &p);
    let before = catalog(&store.connection);
    // A mutable terminal projection cannot erase original SOURCE membership.
    // This is deliberately committed test-owned corruption, not a nested SQL
    // savepoint that would mask the native permit transaction boundary.
    store
        .connection
        .execute(
            "UPDATE source_commands SET terminal_sequence=intended_sequence WHERE command_id=?1",
            [command["command_id"].as_str().unwrap()],
        )
        .unwrap();
    let corrupted = catalog(&store.connection);
    eprintln!(
        "source_budget_projection_control_workspace={}",
        path.display()
    );
    let held = authorization.deadline();
    assert!(
        matches!(
            held,
            Err(Error("INVOCATION_SEGMENT_EXPIRED" | "CORRUPT_STORE"))
        ),
        "forged closure bypassed held SOURCE deadline: {held:?}"
    );
    assert!(matches!(
        store.compile_authorization(approval_id, &scope).err(),
        Some(Error("INVOCATION_SEGMENT_EXPIRED" | "CORRUPT_STORE"))
    ));
    assert!(matches!(
        authorization.authorize(&scope),
        Err(Error("INVOCATION_SEGMENT_EXPIRED" | "CORRUPT_STORE"))
    ));
    assert!(matches!(
        store.permit_launch(&launch).err(),
        Some(Error("INVOCATION_SEGMENT_EXPIRED" | "CORRUPT_STORE"))
    ));
    assert_eq!(catalog(&store.connection), corrupted);
    store
        .connection
        .execute(
            "UPDATE source_commands SET terminal_sequence=NULL WHERE command_id=?1",
            [command["command_id"].as_str().unwrap()],
        )
        .unwrap();
    assert_eq!(catalog(&store.connection), before);
    assert_eq!(
        store.permit_launch(&launch).err(),
        Some(Error("INVOCATION_SEGMENT_EXPIRED"))
    );
    assert_eq!(catalog(&store.connection), before);
    assert_eq!(
        store.compile_authorization(approval_id, &scope).err(),
        Some(Error("INVOCATION_SEGMENT_EXPIRED"))
    );
    assert_eq!(catalog(&store.connection), before);
    // The deferred matcher cannot preempt an independent native SOURCE failure,
    // even for absent or obviously malformed candidate DATA.
    let expected_origin =
        source_invocations::child_origin(&store.connection, &p, launch.id(), "launch").unwrap();
    assert!(expected_origin.is_object());
    let compared = std::cell::Cell::new(false);
    assert_eq!(
        source_invocations::verify_child_origin_by(
            &store.connection,
            &p,
            launch.id(),
            "launch",
            true,
            |expected| {
                compared.set(true);
                expected == &expected_origin
            }
        ),
        Ok(Some(expected_origin))
    );
    assert!(compared.get());
    store
        .connection
        .execute_batch("SAVEPOINT source_match_precedence")
        .unwrap();
    store.connection.execute("UPDATE facts SET body_digest=?2 WHERE entity_id=?1 AND kind='SOURCE_INVOCATION_MEMBER'",
        params![launch.id(), format!("sha256:{}", "0".repeat(64))]).unwrap();
    let changed = catalog(&store.connection);
    for present in [false, true] {
        compared.set(false);
        assert_eq!(
            source_invocations::verify_child_origin_by(
                &store.connection,
                &p,
                launch.id(),
                "launch",
                present,
                |_| {
                    compared.set(true);
                    false
                }
            ),
            Err(Error("CORRUPT_STORE"))
        );
        assert!(!compared.get());
        assert_eq!(catalog(&store.connection), changed);
    }
    store
        .connection
        .execute_batch("ROLLBACK TO source_match_precedence; RELEASE source_match_precedence")
        .unwrap();
    assert_eq!(catalog(&store.connection), before);
    for phase in 1..=4 {
        compared.set(false);
        let operation =
            read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
        read_operation::expire_after_native_phase(&store.connection, phase);
        let result = source_invocations::verify_child_origin_by(
            &store.connection,
            &p,
            launch.id(),
            "launch",
            false,
            |_| {
                compared.set(true);
                false
            },
        );
        assert_eq!(result, Err(Error("ARTIFACT_DEADLINE")));
        assert!(!compared.get());
        assert_eq!(
            operation.finish(&store.connection, result),
            Err(Error("ARTIFACT_DEADLINE"))
        );
        assert_eq!(catalog(&store.connection), before);
    }
    let unrelated = unrelated_approval["receipt"]["intent_id"].as_str().unwrap();
    assert_eq!(
        source_invocations::verify_child_origin_by(
            &store.connection,
            &p,
            unrelated,
            "approval",
            true,
            Value::is_null
        ),
        Ok(Some(Value::Null))
    );
    assert_eq!(
        source_invocations::verify_child_origin_by(
            &store.connection,
            &p,
            unrelated,
            "approval",
            false,
            |_| false
        ),
        Err(Error("CORRUPT_STORE"))
    );
    // Unrelated approvals under the candidate grammar retain explicit null and
    // the original owner bound, rather than inheriting an arbitrary SOURCE.
    store
        .compile_authorization(
            unrelated_approval["record"]["record_id"].as_str().unwrap(),
            &scope,
        )
        .unwrap()
        .deadline()
        .unwrap();
    for role in ["launch", "approval"] {
        store
            .connection
            .execute_batch("SAVEPOINT missing_source_member")
            .unwrap();
        store.connection.execute("UPDATE facts SET kind='TEST_HIDDEN_SOURCE_MEMBER' WHERE kind='SOURCE_INVOCATION_MEMBER' AND entity_id=?1",[children[role].as_str().unwrap()]).unwrap();
        let changed = catalog(&store.connection);
        assert_eq!(
            source_invocations::launch_monitor(&store.connection, &p, launch.id(), &owner).err(),
            Some(Error("CORRUPT_STORE"))
        );
        assert_eq!(
            store.compile_authorization(approval_id, &scope).err(),
            Some(Error("CORRUPT_STORE"))
        );
        let operation =
            read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
        let root = initial(
            &store.connection,
            &p,
            command["command_id"].as_str().unwrap(),
        )
        .map(|_| ());
        assert_eq!(
            operation.finish(&store.connection, root),
            Err(Error("CORRUPT_STORE"))
        );
        assert_eq!(catalog(&store.connection), changed);
        store
            .connection
            .execute_batch("ROLLBACK TO missing_source_member; RELEASE missing_source_member")
            .unwrap();
        assert_eq!(catalog(&store.connection), before);
    }
    for role in ["launch", "approval"] {
        for origin_case in [
            "missing",
            "null",
            "container",
            "wrong",
            "missing_field",
            "extra_field",
        ] {
            store
                .connection
                .execute_batch("SAVEPOINT child_origin_downgrade")
                .unwrap();
            let (sequence, raw): (i64, Vec<u8>) = if role == "launch" {
                store
                    .connection
                    .query_row(
                        "SELECT last_sequence,body FROM launches WHERE launch_id=?1",
                        [launch.id()],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .unwrap()
            } else {
                store
                    .connection
                    .query_row(
                        "SELECT committed_sequence,receipt_body FROM intents WHERE intent_id=?1",
                        [children["approval"].as_str().unwrap()],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .unwrap()
            };
            let mut body: Value = serde_json::from_slice(&raw).unwrap();
            match origin_case {
                "missing" => {
                    body.as_object_mut()
                        .unwrap()
                        .remove("source_invocation_origin");
                }
                "null" => body["source_invocation_origin"] = Value::Null,
                "container" => body["source_invocation_origin"] = object!({"unselected":[{},{}]}),
                "wrong" => body["source_invocation_origin"]["digest"] = "wrong".into(),
                "missing_field" => {
                    body["source_invocation_origin"]
                        .as_object_mut()
                        .unwrap()
                        .remove("role");
                }
                "extra_field" => body["source_invocation_origin"]["extra"] = true.into(),
                _ => unreachable!(),
            }
            let raw = canonical(&body, &p).unwrap();
            let digest = identity::blob_digest(&raw);
            store
                .connection
                .execute(
                    "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
                    params![raw, digest, sequence],
                )
                .unwrap();
            if role == "launch" {
                store
                    .connection
                    .execute(
                        "UPDATE launches SET body=?1,body_digest=?2 WHERE launch_id=?3",
                        params![raw, digest, launch.id()],
                    )
                    .unwrap();
            } else {
                store
                    .connection
                    .execute(
                        "UPDATE intents SET receipt_body=?1,receipt_digest=?2 WHERE intent_id=?3",
                        params![raw, digest, children["approval"].as_str()],
                    )
                    .unwrap();
            }
            store.connection.execute("UPDATE read_projection_versions SET body=?1,body_digest=?2 WHERE valid_from=?3 AND entity_key=?4 AND projection_name='metadata'",params![raw,digest,sequence,children[role].as_str()]).unwrap();
            let changed = catalog(&store.connection);
            if role == "launch" {
                assert_eq!(
                    source_invocations::launch_monitor(&store.connection, &p, launch.id(), &owner)
                        .err(),
                    Some(Error("CORRUPT_STORE"))
                );
            } else {
                assert_eq!(
                    store.compile_authorization(approval_id, &scope).err(),
                    Some(Error("CORRUPT_STORE"))
                );
            }
            assert_eq!(catalog(&store.connection), changed);
            store
                .connection
                .execute_batch("ROLLBACK TO child_origin_downgrade; RELEASE child_origin_downgrade")
                .unwrap();
            assert_eq!(catalog(&store.connection), before);
        }
    }
    // Exchange the member with unrelated same-owner evidence while preserving
    // every body/digest. Pure history checks, not an expired monitor, must refuse.
    store
        .connection
        .execute_batch("SAVEPOINT relocated_source_member")
        .unwrap();
    let member_sequence: i64 = store
        .connection
        .query_row(
            "SELECT sequence FROM facts WHERE kind='SOURCE_INVOCATION_MEMBER' AND entity_id=?1",
            [launch.id()],
            |r| r.get(0),
        )
        .unwrap();
    let extra = publication::cut(&store.connection).unwrap() + 1;
    fact(
        &store.connection,
        extra,
        &owner,
        &event_id("command").unwrap(),
        "SOURCE_BUDGET_RELOCATION_CONTROL",
        &object!({"control":"unrelated same-owner evidence"}),
        &p,
    )
    .unwrap();
    store
        .connection
        .execute(
            "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1",
            [extra],
        )
        .unwrap();
    let workspace = state(&store.connection).unwrap();
    projection(&store.connection, "workspace", extra, &workspace, &p).unwrap();
    // Defer only while exchanging primary keys; restore ordinary enforcement
    // before invoking native readers. Every referenced sequence still exists.
    store
        .connection
        .execute_batch("PRAGMA defer_foreign_keys=ON")
        .unwrap();
    store
        .connection
        .execute(
            "UPDATE facts SET sequence=?2 WHERE sequence=?1",
            params![member_sequence, extra + 1],
        )
        .unwrap();
    store
        .connection
        .execute(
            "UPDATE facts SET sequence=?2 WHERE sequence=?1",
            params![extra, member_sequence],
        )
        .unwrap();
    store
        .connection
        .execute(
            "UPDATE facts SET sequence=?2 WHERE sequence=?1",
            params![extra + 1, extra],
        )
        .unwrap();
    store
        .connection
        .execute_batch("PRAGMA defer_foreign_keys=OFF")
        .unwrap();
    assert_eq!(
        store
            .connection
            .query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |r| r
                .get::<_, i64>(
                0
            ))
            .unwrap(),
        0
    );
    let changed = catalog(&store.connection);
    let operation =
        read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
    let root = initial(
        &store.connection,
        &p,
        command["command_id"].as_str().unwrap(),
    )
    .map(|_| ());
    assert_eq!(
        operation.finish(&store.connection, root),
        Err(Error("CORRUPT_STORE"))
    );
    let raw: Vec<u8> = store
        .connection
        .query_row(
            "SELECT body FROM launches WHERE launch_id=?1",
            [launch.id()],
            |r| r.get(0),
        )
        .unwrap();
    let body: Value = serde_json::from_slice(&raw).unwrap();
    let operation =
        read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
    let child = source_invocations::verify_child_origin(
        &store.connection,
        &p,
        launch.id(),
        "launch",
        body.get("source_invocation_origin"),
    );
    assert_eq!(
        operation.finish(&store.connection, child),
        Err(Error("CORRUPT_STORE"))
    );
    assert_eq!(catalog(&store.connection), changed);
    store
        .connection
        .execute_batch("ROLLBACK TO relocated_source_member; RELEASE relocated_source_member")
        .unwrap();
    assert_eq!(catalog(&store.connection), before);
    let operation =
        read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
    let start = initial(
        &store.connection,
        &p,
        command["command_id"].as_str().unwrap(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(start["invocation_budget"]["segments_used"], "1");
    operation.finish(&store.connection, Ok(())).unwrap();
}
