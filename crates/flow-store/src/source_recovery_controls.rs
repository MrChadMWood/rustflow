//! Reached rollback of the metadata-only SOURCE owner/authority/terminal lane.
use super::*;
use crate::workspace::task_proposals::controls::image as catalog;

fn run(store: &mut Store<'_>, p: &OperationalProfile, command: &Value) -> Result<Value, Error> {
    let operation = read_operation::Operation::begin(&store.connection, p, Instant::now())?;
    let result = recovery::recover(
        &store.root,
        &store._owner,
        &store._guard,
        &mut store.connection,
        p,
        command,
    );
    operation.finish(&store.connection, result)
}

#[test]
fn closed_source_recovery_rolls_back_reached_owner_authority_terminal_and_projection_writes() {
    let (_scratch, p, path, manifest) = fixture();
    let mut store = Store::open(&path, &p).unwrap();
    let (command, _) = prepare_live_source(&mut store, &p, &manifest, "run");
    // Matched test-only successor; never modify shipped manifests or fixtures.
    let header_path = path.join("format.json");
    let mut header: Value = serde_json::from_slice(&fs::read(&header_path).unwrap()[5..]).unwrap();
    header["record_contracts"]["required_contracts"]
        [crate::storage_format::SOURCE_FINALIZATION_RECOVERY] = object!(1);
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
    let before = catalog(&store.connection);
    let operation =
        read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
    read_operation::step(
        &store.connection,
        read_operation::remaining_work(&store.connection),
    )
    .unwrap();
    let exhausted = run(&mut store, &p, &command);
    assert_eq!(
        operation.finish(&store.connection, exhausted),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(catalog(&store.connection), before);
    store
        .connection
        .execute_batch("SAVEPOINT orphan_source_authority")
        .unwrap();
    let next = publication::cut(&store.connection).unwrap() + 1;
    fact(
        &store.connection,
        next,
        &store.stamp,
        command["command_id"].as_str().unwrap(),
        "SOURCE_FINALIZATION_ACQUIRED",
        &object!({"orphan":true}),
        &p,
    )
    .unwrap();
    let orphan = catalog(&store.connection);
    assert_eq!(run(&mut store, &p, &command), Err(Error("CORRUPT_STORE")));
    assert_eq!(catalog(&store.connection), orphan);
    store
        .connection
        .execute_batch("ROLLBACK TO orphan_source_authority; RELEASE orphan_source_authority")
        .unwrap();
    assert_eq!(catalog(&store.connection), before);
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
            "BEFORE UPDATE ON source_commands WHEN NEW.terminal_sequence IS NOT NULL AND EXISTS(SELECT 1 FROM facts f JOIN workspace_header h ON h.last_sequence=f.sequence AND h.generation=f.owner_generation JOIN read_projection_versions v ON v.valid_from=f.sequence AND v.entity_key='workspace' WHERE f.entity_id=NEW.command_id AND f.kind='SOURCE_COMMAND_COMPLETED')",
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
        store.connection.execute_batch(&format!("CREATE TEMP TRIGGER source_recovery_abort {condition} BEGIN SELECT RAISE(ABORT,'SOURCE metadata boundary reached'); END;")).unwrap();
        assert_eq!(run(&mut store, &p, &command), Err(Error("STORAGE_IO")));
        store
            .connection
            .update_hook(None::<fn(rusqlite::hooks::Action, &str, &str, i64)>)
            .unwrap();
        store
            .connection
            .execute_batch("DROP TRIGGER source_recovery_abort")
            .unwrap();
        assert_eq!(reached.load(std::sync::atomic::Ordering::Relaxed), count);
        assert_eq!(catalog(&store.connection), before);
    }
    // Find effective whole-path byte edges without allowing a write to escape.
    // A reached OWNER trigger distinguishes resource admission from commit.
    store.connection.execute_batch("CREATE TEMP TRIGGER source_recovery_abort BEFORE INSERT ON facts WHEN NEW.kind='OWNER_ACQUIRED' BEGIN SELECT RAISE(ABORT,'SOURCE budget admitted'); END;").unwrap();
    let mut exact = p.clone();
    for response in [false, true] {
        let mut low = 1usize;
        let mut high = if response {
            p.query_bytes
        } else {
            p.limit("transaction_batch_bytes").unwrap()
        };
        while low < high {
            let middle = low + (high - low) / 2;
            let mut bounded = p.clone();
            if response {
                bounded.query_bytes = middle;
            } else {
                bounded.payload["limits"]["transaction_batch_bytes"] = middle.to_string().into();
            }
            match run(&mut store, &bounded, &command) {
                Err(Error("RESOURCE_LIMIT")) => low = middle + 1,
                Err(Error("STORAGE_IO")) => high = middle,
                other => panic!("unexpected whole-path byte probe: {other:?}"),
            }
            assert_eq!(catalog(&store.connection), before);
        }
        let mut short = p.clone();
        if response {
            short.query_bytes = low - 1;
            exact.query_bytes = low;
        } else {
            short.payload["limits"]["transaction_batch_bytes"] = (low - 1).to_string().into();
            exact.payload["limits"]["transaction_batch_bytes"] = low.to_string().into();
        }
        assert_eq!(
            run(&mut store, &short, &command),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(catalog(&store.connection), before);
        eprintln!("source_recovery_effective_byte_edge={low} response_bound={response}");
    }
    assert_eq!(run(&mut store, &exact, &command), Err(Error("STORAGE_IO")));
    store
        .connection
        .execute_batch("DROP TRIGGER source_recovery_abort")
        .unwrap();
    for (events, pass) in [(2, false), (3, true)] {
        let mut bounded = exact.clone();
        bounded.payload["limits"]["transaction_batch_events"] = events.to_string().into();
        let result = run(&mut store, &bounded, &command);
        if !pass {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
            assert_eq!(catalog(&store.connection), before);
        } else {
            let result = result.unwrap();
            assert_eq!(result["workflow"]["execution"], "SUCCEEDED");
            let after = catalog(&store.connection);
            // Coherently stripping recovery fields cannot reinterpret a recovered
            // terminal as an older one while its immutable authority still exists.
            store
                .connection
                .execute_batch("SAVEPOINT recovery_downgrade")
                .unwrap();
            let id = command["command_id"].as_str().unwrap();
            let mut terminal = read_terminal(&store.connection, &p, id).unwrap().unwrap();
            let body = terminal.body.as_object_mut().unwrap();
            body.remove("recovery");
            body.remove("producer_owner_generation");
            body.insert(
                "owner_generation".into(),
                store.stamp.generation.to_string().into(),
            );
            let raw = canonical(&terminal.body, &p).unwrap();
            let digest = identity::blob_digest(&raw);
            store.connection.execute("UPDATE facts SET canonical_body=?1,body_digest=?2,owner_generation=?3 WHERE sequence=?4",params![raw,digest,store.stamp.generation,terminal.sequence]).unwrap();
            store.connection.execute("UPDATE read_projection_versions SET body=?1,body_digest=?2 WHERE projection_name='metadata' AND entity_key=?3 AND valid_from=?4",params![raw,digest,id,terminal.sequence]).unwrap();
            let downgraded = catalog(&store.connection);
            let operation =
                read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
            let authorized = execution_view(&operation, &store.connection, &p, id).map(|_| ());
            assert_eq!(
                operation.finish(&store.connection, authorized),
                Err(Error("CORRUPT_STORE"))
            );
            assert_eq!(run(&mut store, &p, &command), Err(Error("CORRUPT_STORE")));
            assert_eq!(catalog(&store.connection), downgraded);
            store
                .connection
                .execute_batch("ROLLBACK TO recovery_downgrade; RELEASE recovery_downgrade")
                .unwrap();
            assert_eq!(catalog(&store.connection), after);
            assert_eq!(
                store.finish_source_command(command["command_id"].as_str().unwrap()),
                Err(Error("STALE_OWNER"))
            );
            assert_eq!(run(&mut store, &p, &command).unwrap(), result);
            assert_eq!(
                Snapshot::open(&path, &p)
                    .unwrap()
                    .source_outcome(command["command_id"].as_str().unwrap())
                    .unwrap(),
                Some(result)
            );
            assert_eq!(catalog(&store.connection), after);
        }
    }
}
