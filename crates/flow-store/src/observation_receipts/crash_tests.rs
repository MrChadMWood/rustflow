//! Test-binary-only native writer controls. No environment seam is compiled into
//! the CLI or library used by production consumers.
use super::*;
use std::cell::RefCell;
use std::collections::BTreeMap;

type Tables = BTreeMap<String, Vec<Vec<rusqlite::types::Value>>>;

fn review_intent(n: u64) -> String {
    format!("command:r128:{n:032x}")
}

fn review_apply(store: &mut Store<'_>, input: &Value, n: u64) -> Value {
    let intent = review_intent(n);
    let child = derived_intent("indexed-discovery", &intent, store.profile.limits).unwrap();
    let attempt = |store: &mut Store<'_>| {
        store.observation_invocation(|store, b| {
            let context = store.indexed_context(&intent, input["catalog"].as_str().unwrap(), b)?;
            let discovery = if context["pending_discovery"].is_null() {
                store.indexed_discovery(
                    &child,
                    &context,
                    input["head"].clone(),
                    input["head_witness"].clone(),
                    input["chain"].clone(),
                    b,
                )?
            } else {
                context["pending_discovery"].clone()
            };
            let selected = store.indexed_selection(&context, &discovery)?;
            let index = model::count(&selected["index"])? as usize;
            let locator = selected["manifest"]["segments"][index]["locator"]
                .as_str()
                .unwrap();
            let file = &input["files"][locator];
            let path = Path::new(file["path"].as_str().unwrap());
            let raw = std::fs::read(path).unwrap();
            store.indexed_turn(
                &intent,
                &context,
                IndexedTurnInput {
                    discovery: Some(&discovery),
                    selection: Some(&selected),
                    raw: &raw,
                    file: file["witness"].clone(),
                    status: "APPLIED",
                    retry: Value::Null,
                },
                b,
                || {
                    if std::fs::read(path).map_err(|_| Error("OBSERVATION_SOURCE_UNAVAILABLE"))?
                        != raw
                    {
                        return Err(Error("OBSERVATION_SOURCE_CORRUPT"));
                    }
                    Ok(())
                },
            )
        })
    };
    let first = attempt(store);
    let result = if matches!(first, Err(Error("RESOURCE_LIMIT"))) {
        // Only a newly durable discovery permits this single later invocation.
        let discovery = store
            .observation_invocation(|store, b| store.observation_read(&child, b))
            .unwrap();
        assert!(
            discovery.is_some(),
            "review fixture made no durable progress"
        );
        attempt(store).unwrap()
    } else {
        first.unwrap()
    };
    assert_eq!(result["record"]["payload"]["data"]["status"], "APPLIED");
    result
}

#[test]
#[ignore = "owned R1/R2 controller supplies genuine native producer/catalog fixtures"]
fn indexed_review_child() {
    let input: Value = serde_json::from_slice(
        &std::fs::read(std::env::var("INDEXED_REVIEW_INPUT").unwrap()).unwrap(),
    )
    .unwrap();
    let p = flow_model::profile::parse(
        &std::fs::read(input["profile"].as_str().unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let path = Path::new(input["workspace"].as_str().unwrap());
    let catalog = input["catalog"].as_str().unwrap();
    let mode = input["mode"].as_str().unwrap();
    if mode == "inactive" {
        let old = Snapshot::open(path, &p).unwrap();
        let tables_before = tables(&old.connection);
        let before = old.indexed_inspect(catalog).unwrap();
        match Store::open(path, &p) {
            Err(Error("INACTIVE_WORKSPACE")) => (),
            _ => panic!("inactive writer admitted"),
        }
        assert_eq!(old.indexed_inspect(catalog).unwrap(), before);
        assert_eq!(
            Snapshot::open(path, &p)
                .unwrap()
                .indexed_inspect(catalog)
                .unwrap(),
            before
        );
        assert_eq!(before["as_of_cut"], old.cut.to_string());
        assert_eq!(tables(&old.connection), tables_before);
        return;
    }
    let mut store = Store::open(path, &p).unwrap();
    if mode.starts_with("snapshot-") {
        if mode == "snapshot-replace" {
            review_apply(&mut store, &input, 20);
        }
        let old = Snapshot::open(path, &p).unwrap();
        let cut = old.cut;
        let at_cut = old.indexed_inspect(catalog).unwrap();
        let future = review_intent(90);
        if mode == "snapshot-future-catalog" {
            store
                .observation_invocation(|store, b| {
                    store.indexed_catalog(&future, &[input["source_intent"].clone()], b)
                })
                .unwrap();
        } else {
            review_apply(
                &mut store,
                &input,
                if mode == "snapshot-replace" { 21 } else { 20 },
            );
        }
        std::fs::rename(
            input["source"].as_str().unwrap(),
            input["offline"].as_str().unwrap(),
        )
        .unwrap();
        if mode == "snapshot-corrupt" {
            // Deliberately corrupt only a negative fixture after a genuine
            // later append. Historical presentation must not bypass global
            // native membership authentication of that later physical row.
            store.connection.execute("UPDATE read_projection_versions SET body=x'7b7d' WHERE projection_name='observation-key-v2' AND valid_from=(SELECT max(sequence) FROM facts WHERE kind='OBSERVATION_KEY_V2')", []).unwrap();
            let negative = tables(&store.connection);
            assert_eq!(
                old.indexed_inspect(catalog).unwrap_err(),
                Error("CORRUPT_STORE")
            );
            assert_eq!(tables(&store.connection), negative);
            return;
        }
        let before = tables(&store.connection);
        let fresh = Snapshot::open(path, &p).unwrap();
        assert!(fresh.cut > cut);
        if mode == "snapshot-future-catalog" {
            let historical = old.indexed_inspect(&future);
            assert!(
                matches!(&historical, Err(Error("INVALID_OBSERVATION_CURSOR"))),
                "R1 future catalog leaked: {historical:?}"
            );
            assert!(
                fresh.indexed_inspect(&future).unwrap()["projection"]
                    .as_array()
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(
                old.observation_intent(&future).unwrap_err(),
                Error("OBSERVATION_INTENT_MISSING")
            );
        } else {
            let current = fresh.indexed_inspect(catalog).unwrap();
            assert_ne!(current["projection"], at_cut["projection"]);
            let retained = old.indexed_inspect(catalog).unwrap();
            assert_eq!(
                retained, at_cut,
                "R1 retained Snapshot returned newer evidence"
            );
            assert_eq!(retained["as_of_cut"], cut.to_string());
            let later = review_intent(if mode == "snapshot-replace" { 21 } else { 20 });
            assert_eq!(
                old.observation_intent(&later).unwrap_err(),
                Error("OBSERVATION_INTENT_MISSING")
            );
            assert_eq!(
                fresh.observation_intent(&later).unwrap()["record"]["payload"]["kind"],
                "ITURN"
            );
        }
        assert_eq!(
            tables(&store.connection),
            before,
            "passive reads changed native tables"
        );
        return;
    }
    let retry = object!({"object":{"source":input["source_intent"],"head_version":"UNAVAILABLE_OR_UNSAFE"},"outcome":"OBSERVATION_SOURCE_UNAVAILABLE"});
    if [
        "poison-retry",
        "poison-source",
        "poison-positive",
        "rollback",
        "stale-cursor",
    ]
    .contains(&mode)
    {
        std::fs::rename(
            Path::new(input["source"].as_str().unwrap()).join("head.json"),
            Path::new(input["source"].as_str().unwrap()).join("withheld-head.json"),
        )
        .unwrap();
        store
            .observation_invocation(|store, b| {
                let context = store.indexed_context(&review_intent(30), catalog, b)?;
                store.indexed_turn(
                    &review_intent(30),
                    &context,
                    IndexedTurnInput {
                        discovery: None,
                        selection: None,
                        raw: &[],
                        file: Value::Null,
                        status: "POISON",
                        retry: retry.clone(),
                    },
                    b,
                    || Ok(()),
                )
            })
            .unwrap();
    }
    if mode == "closed-positive" {
        review_apply(&mut store, &input, 20);
    }
    let selected_catalog =
        if ["poison-source", "poison-positive", "closed-positive"].contains(&mode) {
            let other = review_intent(91);
            let selected = if mode == "poison-source" {
                &input["other_source_intent"]
            } else {
                &input["source_intent"]
            };
            store
                .observation_invocation(|store, b| {
                    store.indexed_catalog(&other, std::slice::from_ref(selected), b)
                })
                .unwrap();
            other
        } else {
            catalog.to_owned()
        };
    let intent = review_intent(40);
    let stale = if mode.starts_with("stale-") && mode != "stale-cut" {
        Some(
            store
                .observation_invocation(|store, b| {
                    store.indexed_context(&intent, &selected_catalog, b)
                })
                .unwrap(),
        )
    } else {
        None
    };
    if mode == "stale-cursor" {
        store
            .observation_invocation(|store, b| {
                let context = store.indexed_context(&review_intent(31), catalog, b)?;
                store.indexed_turn(
                    &review_intent(31),
                    &context,
                    IndexedTurnInput {
                        discovery: None,
                        selection: None,
                        raw: &[],
                        file: Value::Null,
                        status: "POISON_UNCHANGED",
                        retry: retry.clone(),
                    },
                    b,
                    || Ok(()),
                )
            })
            .unwrap();
    }
    if mode == "stale-owner" {
        drop(store);
        store = Store::open(path, &p).unwrap();
    }
    let mut before = tables(&store.connection);
    let mut rechecked = false;
    if mode.starts_with("stale-") {
        file_outputs::take_fact_parse_count();
    }
    let result = store.observation_invocation(|store, b| {
        let fresh;
        let context = if let Some(context) = stale.as_ref() {
            context
        } else {
            fresh = store.indexed_context(&intent, &selected_catalog, b)?;
            &fresh
        };
        if mode == "stale-cut" {
            // Same invocation/owner, but a genuine unrelated native append
            // changes cut/mutation count without changing this catalog cursor.
            let cut = publication::cut(&store.connection)?;
            store.indexed_catalog(&review_intent(92), &[input["source_intent"].clone()], b)?;
            assert!(publication::cut(&store.connection)? > cut);
            before = tables(&store.connection);
            file_outputs::take_fact_parse_count();
        }
        if mode == "budget-zero" || mode == "budget-one" {
            let keep = usize::from(mode == "budget-one");
            let remaining = read_operation::remaining_work(&store.connection);
            read_operation::step(&store.connection, remaining - keep)?;
        }
        if mode == "memory-zero" || mode == "memory-one-short" {
            let needed = identity::canonical_size(context, b.limits)?
                .checked_mul(128)
                .unwrap();
            let keep = if mode == "memory-zero" { 0 } else { needed - 1 };
            let remaining = read_operation::observation_memory_remaining(&store.connection);
            b.memory(remaining - keep)?;
        }
        let mut supplied = retry.clone();
        if mode == "poison-retry" {
            supplied["outcome"] = object!("OBSERVATION_GAP");
        }
        if mode == "poison-null" {
            supplied = Value::Null;
        }
        if mode == "poison-missing-field" {
            supplied = object!({"outcome":"OBSERVATION_GAP"});
        }
        if mode == "rollback" {
            CONTROL.with_borrow_mut(|control| {
                *control = Some(Control {
                    phase: "rollback".into(),
                    marker: Path::new(input["marker"].as_str().unwrap()).into(),
                    before: None,
                })
            });
        }
        let closed = mode.starts_with("closed-")
            || mode.starts_with("stale-")
            || mode.starts_with("budget-")
            || mode.starts_with("memory-");
        store.indexed_turn(
            &intent,
            context,
            IndexedTurnInput {
                discovery: None,
                selection: None,
                raw: &[],
                file: Value::Null,
                status: if closed { "CLOSED" } else { "POISON_UNCHANGED" },
                retry: if closed { Value::Null } else { supplied },
            },
            b,
            || {
                rechecked = true;
                if mode == "recheck-order" {
                    return Err(Error("REVIEW_RECHECK_MUST_NOT_RUN"));
                }
                Ok(())
            },
        )
    });
    CONTROL.with_borrow_mut(|control| *control = None);
    if mode.starts_with("stale-") {
        assert!(
            file_outputs::take_fact_parse_count() > 0,
            "stale context bypassed fresh native authentication"
        );
    }
    if mode.ends_with("-positive") {
        assert!(
            result.is_ok(),
            "legitimate source-global disposition refused: {result:?}"
        );
        assert!(rechecked);
    } else {
        let error = result.expect_err("R2 public Store admitted invalid disposition");
        let expected = if mode.starts_with("budget-") || mode.starts_with("memory-") {
            "RESOURCE_LIMIT"
        } else if mode == "rollback" {
            "OBSERVATION_TEST_ROLLBACK"
        } else if mode == "stale-cursor" {
            "INTENT_COLLISION"
        } else {
            "INVALID_OBSERVATION"
        };
        assert_eq!(error.0, expected, "wrong refusal/error priority");
        if mode != "rollback" {
            assert!(
                !rechecked,
                "invalid admission reached recheck/write boundary"
            );
        }
        assert_eq!(
            tables(&store.connection),
            before,
            "refusal changed intent/key/record/cursor/native tables"
        );
    }
    let cold = Snapshot::open(path, &p).unwrap();
    cold.indexed_inspect(&selected_catalog).unwrap();
}

#[test]
#[ignore = "owned correction controller supplies a fresh private negative copy"]
fn observation_h1_child() {
    let path = std::env::var("OBSERVATION_CORRECTION_INPUT").unwrap();
    let input: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let profile = flow_model::profile::parse(
        &std::fs::read(input["profile"].as_str().unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let mut store = Store::open(Path::new(input["workspace"].as_str().unwrap()), &profile).unwrap();
    let before = tables(&store.connection);
    if let Some(images) = input["images"].as_str() {
        std::fs::write(format!("{images}-before.txt"), format!("{before:#?}")).unwrap();
    }
    for action in ["hit", "miss", "register"] {
        let result = store.observation_invocation(|store, budget| {
            if action == "register" {
                let registration = Registration::parse(&input["registration"], profile.limits)?;
                store
                    .observation_register(
                        "command:r128:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
                        &registration,
                        input["root"].clone(),
                        budget,
                    )
                    .map(Some)
            } else {
                store.observation_read(
                    if action == "hit" {
                        input["hit"].as_str().unwrap()
                    } else {
                        "command:r128:ffffffffffffffffffffffffffffffff"
                    },
                    budget,
                )
            }
        });
        if input["valid"] == true {
            assert!(result.is_ok(), "{action}: {result:?}");
        } else {
            assert_eq!(result.unwrap_err().0, "CORRUPT_STORE", "{action}");
        }
        assert_eq!(tables(&store.connection), before, "{action} changed tables");
    }
    if let Some(images) = input["images"].as_str() {
        std::fs::write(
            format!("{images}-after.txt"),
            format!("{:#?}", tables(&store.connection)),
        )
        .unwrap();
    }
}

#[test]
fn source_and_sql_use_the_same_nonrenewing_operation() {
    let profile = flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/builder-linux-dx008.json"),
        true,
    )
    .unwrap();
    let connection = Connection::open_in_memory().unwrap();
    let operation =
        read_operation::Operation::begin(&connection, &profile, std::time::Instant::now()).unwrap();
    let mut source = Budget::with_shared_work(
        &profile,
        read_operation::scratch_meter(&connection).unwrap(),
    )
    .unwrap();
    let before = read_operation::remaining_work(&connection);
    source.bytes(65, 1).unwrap();
    assert_eq!(before - read_operation::remaining_work(&connection), 128);
    connection.query_row("SELECT 1", [], |_| Ok(())).unwrap();
    assert!(read_operation::remaining_work(&connection) < before - 128);
    let remaining = read_operation::remaining_work(&connection);
    read_operation::step(&connection, remaining - 63).unwrap();
    let nested =
        read_operation::Operation::begin(&connection, &profile, std::time::Instant::now()).unwrap();
    assert_eq!(source.work(1).unwrap_err().0, "RESOURCE_LIMIT");
    assert_eq!(
        nested.finish(&connection, Ok(())).unwrap_err().0,
        "RESOURCE_LIMIT"
    );
    assert_eq!(
        operation.finish(&connection, Ok(())).unwrap_err().0,
        "RESOURCE_LIMIT"
    );
}

struct Control {
    phase: String,
    marker: std::path::PathBuf,
    before: Option<Tables>,
}

#[test]
#[ignore = "owned controller supplies genuine capture history and private negative database clones"]
fn observation_root_absence_child() {
    use std::io::Write;
    let input: Value = serde_json::from_slice(
        &std::fs::read(std::env::var("OBSERVATION_CORRECTION_INPUT").unwrap()).unwrap(),
    )
    .unwrap();
    let profile = flow_model::profile::parse(
        &std::fs::read(input["profile"].as_str().unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let path = Path::new(input["workspace"].as_str().unwrap());
    let raw = std::fs::read(input["raw"].as_str().unwrap()).unwrap();
    let digest = identity::blob_digest(&raw);
    let preview_path = Path::new(input["preview"].as_str().unwrap());
    if input["action"] == "mixed-init" {
        let mut init = Initializer::prepare_observation_development(
            path,
            &event_id("command").unwrap(),
            &profile,
        )
        .unwrap();
        use crate::storage_format::*;
        for name in [
            SAVED_WORKFLOW_PLANS,
            EXPANSION_CHILDREN,
            EXPANSION_FAMILIES,
            DECLARED_EXPANSIONS,
            DECLARED_EXPANSION_GENERATIONS,
            EXPANSION_CONTROL_JOIN,
            EXPANSION_COLLECTION_DATA,
            INVOCATION_BUDGET,
            INVOCATION_CLOCK_DOMAIN,
            INVOCATION_EXECUTION,
            INVOCATION_RECOVERY,
            INVOCATION_MAPPED_RECOVERY,
            SOURCE_INVOCATION_EXECUTION,
        ] {
            init.request["record_contracts"]["required_contracts"][name] = object!(1);
        }
        let contracts = crate::storage_format::digest(&init.request["record_contracts"]).unwrap();
        init.request["record_contracts_digest"] = contracts.clone().into();
        let semantic = object!({"operation":"init","profile_id":profile.profile_id,
            "selected_store":"SQLITE_WAL","schema_digest":sqlite::physical_schema_digest().unwrap(),
            "record_contracts_digest":contracts});
        init.request["request_digest"] =
            identity::blob_digest(&canonical(&semantic, &profile).unwrap()).into();
        let mut file = init
            .root
            .open_file("init-request.json", true, false)
            .unwrap()
            .unwrap();
        file.set_len(0).unwrap();
        file.write_all(&canonical(&init.request, &profile).unwrap())
            .unwrap();
        file.sync_all().unwrap();
        drop(file);
        init.finish().unwrap();
        return;
    }
    if input["action"] == "plan-memory" {
        let mut store = Store::open(path, &profile).unwrap();
        plan_requests::observation_memory_control(&mut store);
        return;
    }
    if input["action"] == "prepare" {
        let mut store = Store::open(path, &profile).unwrap();
        let spawn = object!({"argv":["/bin/true"],"file_size_limit_bytes":raw.len().to_string()});
        let launch = store
            .begin_launch(&event_id("command").unwrap(), &spawn)
            .unwrap();
        let stage = store.begin_artifact_stage(&launch).unwrap();
        let mut file = store
            .root
            .open_file("artifact.stage.pending", true, false)
            .unwrap()
            .unwrap();
        file.write_all(&raw).unwrap();
        drop(file);
        let stage = store.register_artifact_stage(stage, &launch).unwrap();
        let process = object!({"pid":"345","start_ticks":"678","boot_id":"fixture-boot","containment":"fixture-namespace","channel_id":"observation-root-producer"});
        store.register_launch(&launch, &process).unwrap();
        drop(store.permit_launch(&launch).unwrap());
        store
            .record_launch_exit(&launch, &process, Some(0), None)
            .unwrap();
        let installed = store.install_blob(stage, &launch, &digest).unwrap();
        assert_eq!(installed.report()["blob_digest"], digest);
        drop(installed);
        drop(store);
        let preview = Snapshot::open(path, &profile)
            .unwrap()
            .deletion_preview(&digest)
            .unwrap();
        assert!(preview.protected_by.is_empty());
        std::fs::write(preview_path, serde_json::to_vec(&preview).unwrap()).unwrap();
        return;
    }
    if input["action"] == "mixed-check" {
        let snapshot = Snapshot::open(path, &profile).unwrap();
        let saved: i64 = snapshot
            .connection
            .query_row(
                "SELECT count(*) FROM facts WHERE kind='WORKFLOW_PLAN_SAVED'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            saved, 1,
            "mixed retention must traverse a genuine saved-plan root"
        );
        let requests: i64 = snapshot
            .connection
            .query_row("SELECT count(*) FROM plan_requests", [], |r| r.get(0))
            .unwrap();
        assert!(
            requests > 0,
            "mixed retention must authenticate native plan requests"
        );
        let before = tables(&snapshot.connection);
        let operation = snapshot.read_operation().unwrap();
        let workflow: String = snapshot
            .connection
            .query_row("SELECT command_id FROM workflows", [], |r| r.get(0))
            .unwrap();
        let initial = workflows::initial(&snapshot.connection, &profile, &workflow)
            .unwrap()
            .unwrap();
        assert_eq!(
            initial["construction"]["definition"]["payload"]["keyed_expansions"]["format_version"],
            2
        );
        drop(initial);
        operation.finish(&snapshot.connection, Ok(())).unwrap();
        read_operation::take_observation_cohort_join();
        let outer = snapshot.read_operation().unwrap();
        let result = snapshot.deletion_preview(&digest);
        eprintln!(
            "MIXED_RETENTION_USAGE {:?}",
            read_operation::observation_composition_usage(&snapshot.connection)
        );
        let preview = result.unwrap();
        outer.finish(&snapshot.connection, Ok(())).unwrap();
        assert!(
            read_operation::take_observation_cohort_join(),
            "mixed public traversal must reach observation admission after cohort history"
        );
        assert!(preview.protected_by.is_empty());
        assert_eq!(tables(&snapshot.connection), before);
        let capture = snapshot
            .deletion_preview(input["capture_digest"].as_str().unwrap())
            .unwrap();
        assert!(
            capture
                .protected_by
                .iter()
                .any(|reason| reason == "RETAINED_OBSERVATION")
        );
        assert_eq!(tables(&snapshot.connection), before);
        let operation = snapshot.read_operation().unwrap();
        read_operation::native_owned_memory(
            &snapshot.connection,
            profile.limit("parser_memory_bytes").unwrap() - 1024,
        )
        .unwrap();
        assert_eq!(
            snapshot.deletion_preview(&digest).unwrap_err().0,
            "RESOURCE_LIMIT"
        );
        assert_eq!(
            operation
                .finish(&snapshot.connection, Ok(()))
                .unwrap_err()
                .0,
            "RESOURCE_LIMIT"
        );
        assert_eq!(tables(&snapshot.connection), before);
        drop(snapshot);
        let deletion =
            BlobDeletion::confirm(path, &profile, &preview, &preview.confirmation).unwrap();
        drop(deletion);
        assert_eq!(
            std::fs::read(path.join(artifacts::object_name(&digest).unwrap())).unwrap(),
            raw
        );
        return;
    }
    let preview: DeletionPreview =
        serde_json::from_slice(&std::fs::read(preview_path).unwrap()).unwrap();
    assert!(preview.protected_by.is_empty());
    let snapshot = Snapshot::open(path, &profile).unwrap();
    let before = tables(&snapshot.connection);
    if input["action"] == "protected" {
        let current = snapshot.deletion_preview(&digest).unwrap();
        assert!(
            current
                .protected_by
                .iter()
                .any(|reason| reason == "RETAINED_OBSERVATION")
        );
    } else {
        assert_eq!(
            snapshot.deletion_preview(&digest).unwrap_err().0,
            "CORRUPT_STORE"
        );
    }
    assert_eq!(tables(&snapshot.connection), before);
    drop(snapshot);
    // The earlier genuine unprotected preview passes the preliminary flag gate;
    // confirm must prove current roots before considering its old cut/file stamp.
    let refused = BlobDeletion::confirm(path, &profile, &preview, &preview.confirmation)
        .err()
        .unwrap();
    assert_eq!(
        refused.0,
        if input["action"] == "protected" {
            "CONTENT_PROTECTED"
        } else {
            "CORRUPT_STORE"
        }
    );
    let snapshot = Snapshot::open(path, &profile).unwrap();
    assert_eq!(tables(&snapshot.connection), before);
    let retained = std::fs::read(path.join(artifacts::object_name(&digest).unwrap())).unwrap();
    assert_eq!(retained, raw);
}

#[test]
#[ignore = "owned correction controller supplies a genuine two-member producer list"]
fn observation_prefix_child() {
    let input: Value = serde_json::from_slice(
        &std::fs::read(std::env::var("OBSERVATION_CORRECTION_INPUT").unwrap()).unwrap(),
    )
    .unwrap();
    let profile = flow_model::profile::parse(
        &std::fs::read(input["profile"].as_str().unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let mut store = Store::open(Path::new(input["workspace"].as_str().unwrap()), &profile).unwrap();
    let parent = "command:r128:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let child = derived_intent("0", parent, profile.limits).unwrap();
    let first = input["data"][0].clone();
    let raw = std::fs::read(input["raw"][0].as_str().unwrap()).unwrap();
    let ingest = |store: &mut Store<'_>, intent: &str, data: Value, raw: &[u8]| {
        store.observation_invocation(|store, budget| {
            let registration = Registration::parse(&input["registration"], profile.limits)?;
            let list = model::CompletedList::parse(
                &canonical(&data["list"], &profile)?,
                &registration,
                budget,
            )?;
            store.observation_ingest(intent, data, raw, &list, budget, || Ok(()))
        })
    };
    let committed = ingest(&mut store, &child, first.clone(), &raw).unwrap();
    assert_eq!(observation_data(&committed)["list_complete"], false);
    let before = tables(&store.connection);
    let mut changed = first.clone();
    changed["scan_intent"] = input["other_scan"].clone();
    assert_eq!(
        ingest(&mut store, &child, changed, &raw).unwrap_err().0,
        "INTENT_COLLISION"
    );
    assert_eq!(tables(&store.connection), before);
    let mut changed = input["data"][1].clone();
    changed["previous_receipts"] = object!([child]);
    let second_raw = std::fs::read(input["raw"][1].as_str().unwrap()).unwrap();
    assert_eq!(
        ingest(&mut store, &child, changed, &second_raw)
            .unwrap_err()
            .0,
        "INTENT_COLLISION"
    );
    assert_eq!(tables(&store.connection), before);
    assert_eq!(ingest(&mut store, &child, first, &raw).unwrap(), committed);
    assert_eq!(tables(&store.connection), before);
    let mut final_member = input["data"][1].clone();
    final_member["previous_receipts"] = object!([child]);
    let completed = ingest(&mut store, parent, final_member, &second_raw).unwrap();
    assert_eq!(observation_data(&completed)["list_complete"], true);
    assert_eq!(
        observation_data(&completed)["previous_receipts"],
        object!([child])
    );
}

#[test]
#[ignore = "owned correction controller supplies a genuine public-writer history"]
fn observation_writers_child() {
    let path = std::env::var("OBSERVATION_CORRECTION_INPUT").unwrap();
    let input: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let profile = flow_model::profile::parse(
        &std::fs::read(input["profile"].as_str().unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let mut store = Store::open(Path::new(input["workspace"].as_str().unwrap()), &profile).unwrap();
    let raw = std::fs::read(input["raw"].as_str().unwrap()).unwrap();
    let before = tables(&store.connection);
    for case in [
        "exact",
        "source",
        "entry",
        "scan",
        "raw",
        "malformed",
        "alias-check",
    ] {
        let mut reached = false;
        let result = store.observation_invocation(|store, budget| {
            let registration = Registration::parse(&input["registration"], profile.limits)?;
            let list = model::CompletedList::parse(
                &canonical(&input["data"]["list"], &profile)?,
                &registration,
                budget,
            )?;
            let mut data = input["data"].clone();
            match case {
                "source" => {
                    data["source_intent"] = object!("command:r128:dddddddddddddddddddddddddddddddd")
                }
                "entry" => data["entry_index"] = object!("1"),
                "scan" => data["scan_intent"] = input["other_scan"].clone(),
                _ => (),
            }
            let mut changed = raw.clone();
            if case == "raw" {
                changed.push(b' ');
            }
            if case == "malformed" {
                changed = b"{".to_vec();
            }
            store.observation_ingest(
                if case == "alias-check" {
                    "command:r128:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                } else {
                    input["intent"].as_str().unwrap()
                },
                data,
                &changed,
                &list,
                budget,
                || {
                    reached = true;
                    Err(Error("OBSERVATION_SOURCE_CHANGED"))
                },
            )
        });
        match case {
            "exact" => {
                assert!(result.is_ok(), "{result:?}");
                assert!(!reached);
            }
            "alias-check" => {
                assert!(reached, "final ALIAS recheck was bypassed: {result:?}");
                assert_eq!(result.unwrap_err().0, "OBSERVATION_SOURCE_CHANGED");
            }
            "scan" => {
                assert_eq!(result.unwrap_err().0, "INTENT_COLLISION");
                assert!(!reached);
            }
            _ => {
                assert!(result.is_err(), "{case} accepted changed request");
                assert!(!reached);
            }
        }
        assert_eq!(tables(&store.connection), before, "{case} changed tables");
    }
    for case in ["root", "previous-kind", "previous-self"] {
        let result = store.observation_invocation(|store, budget| {
            let scan = store
                .observation_read(input["data"]["scan_intent"].as_str().unwrap(), budget)?
                .unwrap();
            let mut page = scan["record"]["payload"]["data"].clone();
            if case == "root" {
                page["directory_version"]["root"]["inode"] = object!("1");
            }
            let next = "command:r128:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
            let previous = match case {
                "previous-kind" => Some(input["data"]["source_intent"].as_str().unwrap()),
                "previous-self" => Some(next),
                _ => None,
            };
            store.observation_scan(
                next,
                input["data"]["source_intent"].as_str().unwrap(),
                page,
                previous,
                128,
                budget,
            )
        });
        assert_eq!(
            result.unwrap_err().0,
            "INVALID_OBSERVATION_CURSOR",
            "{case}"
        );
        assert_eq!(tables(&store.connection), before, "{case} changed tables");
    }
    let mut reached = false;
    let result = store
        .observation_invocation(|store, budget| {
            let registration = Registration::parse(&input["registration"], profile.limits)?;
            let list = model::CompletedList::parse(
                &canonical(&input["data"]["list"], &profile)?,
                &registration,
                budget,
            )?;
            store.observation_ingest(
                "command:r128:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                input["data"].clone(),
                &raw,
                &list,
                budget,
                || {
                    reached = true;
                    Ok(())
                },
            )
        })
        .unwrap();
    assert!(reached);
    assert_eq!(result["record"]["payload"]["kind"], "ALIAS");
    let before_nested = tables(&store.connection);
    let mut entered = false;
    let failure = store.observation_invocation(|store, budget| {
        let live = store
            .observation_read(input["intent"].as_str().unwrap(), budget)?
            .unwrap();
        budget.memory(read_operation::observation_memory_remaining(
            &store.connection,
        ))?;
        let nested = store.observation_invocation(|_, nested_budget| {
            nested_budget.memory(1)?;
            entered = true;
            Ok(())
        });
        assert_eq!(live["receipt"]["intent_id"], input["intent"]);
        nested
    });
    assert_eq!(failure.unwrap_err().0, "RESOURCE_LIMIT");
    assert!(
        !entered,
        "nested caller grew after the outer live-output reservation"
    );
    assert_eq!(tables(&store.connection), before_nested);
}

thread_local! {
    static CONTROL: RefCell<Option<Control>> = const { RefCell::new(None) };
}

fn tables(connection: &Connection) -> Tables {
    let mut names = connection
        .prepare("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")
        .unwrap();
    let names: Vec<String> = names
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    names
        .into_iter()
        .map(|name| {
            let quoted = name.replace('"', "\"\"");
            let mut query = connection
                .prepare(&format!("SELECT * FROM \"{quoted}\" ORDER BY rowid"))
                .unwrap();
            let columns = query.column_count();
            let rows = query
                .query_map([], |row| (0..columns).map(|index| row.get(index)).collect())
                .unwrap()
                .map(Result::unwrap)
                .collect();
            (name, rows)
        })
        .collect()
}

pub(super) fn before_receipt(connection: &Connection) {
    CONTROL.with_borrow_mut(|control| {
        if let Some(control) = control.as_mut()
            && control.phase == "rollback"
        {
            control.before = Some(tables(connection));
        }
    });
}

pub(super) fn boundary(phase: &str) -> Result<(), Error> {
    CONTROL.with_borrow(|control| {
        let Some(control) = control else {
            return Ok(());
        };
        if control.phase == "rollback" && phase == "precommit" {
            return Err(Error("OBSERVATION_TEST_ROLLBACK"));
        }
        if control.phase == phase {
            let file = std::fs::File::create(&control.marker).unwrap();
            file.sync_all().unwrap();
            // The acceptance controller waits for this exact boundary and sends
            // SIGKILL. This process cannot acknowledge or advance past the seam.
            loop {
                std::thread::sleep(std::time::Duration::from_secs(60));
            }
        }
        Ok(())
    })
}

#[test]
#[ignore = "invoked only by the owned native observation crash acceptance controller"]
fn observation_crash_child() {
    let input = std::env::var("OBSERVATION_CHILD_INPUT").unwrap();
    let input: Value = serde_json::from_slice(&std::fs::read(input).unwrap()).unwrap();
    let profile = flow_model::profile::parse(
        &std::fs::read(input["profile"].as_str().unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let mut store = Store::open(Path::new(input["workspace"].as_str().unwrap()), &profile).unwrap();
    CONTROL.with_borrow_mut(|control| {
        *control = Some(Control {
            phase: input["phase"].as_str().unwrap().to_owned(),
            marker: input["marker"].as_str().unwrap().into(),
            before: None,
        })
    });
    let result = store.observation_invocation(|store, budget| {
        if input["indexed"] == true {
            let intent = input["intent"].as_str().unwrap();
            if input["phase"] == "raw_ack" {
                println!(
                    "RAW_ACK_INTENT {}",
                    derived_intent("indexed-raw", intent, profile.limits).unwrap()
                );
            }
            let context =
                store.indexed_context(intent, input["catalog"].as_str().unwrap(), budget)?;
            let discovery_intent = derived_intent("indexed-discovery", intent, profile.limits)?;
            let discovery = store.indexed_discovery(
                &discovery_intent,
                &context,
                input["head"].clone(),
                input["head_witness"].clone(),
                input["chain"].clone(),
                budget,
            )?;
            let selection = store.indexed_selection(&context, &discovery)?;
            let raw = std::fs::read(input["raw"].as_str().unwrap()).unwrap();
            return store.indexed_turn(
                intent,
                &context,
                IndexedTurnInput {
                    discovery: Some(&discovery),
                    selection: Some(&selection),
                    raw: &raw,
                    file: input["file_witness"].clone(),
                    status: "APPLIED",
                    retry: Value::Null,
                },
                budget,
                || Ok(()),
            );
        }
        let registration = Registration::parse(&input["registration"], profile.limits)?;
        let list_bytes = canonical(&input["data"]["list"], &profile)?;
        let list = model::CompletedList::parse(&list_bytes, &registration, budget)?;
        let raw = std::fs::read(input["raw"].as_str().unwrap()).unwrap();
        store.observation_ingest(
            input["intent"].as_str().unwrap(),
            input["data"].clone(),
            &raw,
            &list,
            budget,
            || Ok(()),
        )
    });
    if input["phase"] == "rollback" {
        assert_eq!(result.unwrap_err().0, "OBSERVATION_TEST_ROLLBACK");
        let expected =
            CONTROL.with_borrow_mut(|control| control.as_mut().unwrap().before.take().unwrap());
        assert_eq!(
            tables(&store.connection),
            expected,
            "every table must roll back, including projections and sequence counters"
        );
    } else {
        result.unwrap();
    }
    if input["phase"] == "retention" {
        let path = Path::new(input["workspace"].as_str().unwrap());
        let digest = input["data"]["blob_digest"].as_str().unwrap();
        let snapshot = Snapshot::open(path, &profile).unwrap();
        let preview = snapshot.deletion_preview(digest).unwrap();
        assert!(
            preview
                .protected_by
                .iter()
                .any(|reason| reason == "RETAINED_OBSERVATION")
        );
        drop(snapshot);
        // Inject an authenticated pending-deletion recovery state through the
        // existing fenced native fact writer, not SQL tampering. Ordinary deletion
        // of the protected root is not authorized by this test-only setup.
        let mut blob = retention_state::blob(
            &store.connection,
            &profile,
            digest,
            publication::cut(&store.connection).unwrap(),
        )
        .unwrap()
        .unwrap();
        blob.availability = retention_state::BlobAvailability::Deleting;
        blob.deletion = Some(identity::blob_digest(b"observation-test-pending-deletion"));
        retention_state::append(
            &store.connection,
            &store.root,
            &profile,
            &store.stamp,
            retention_state::BLOB,
            digest,
            &serde_json::to_value(blob).unwrap(),
        )
        .unwrap();
        drop(store);
        let snapshot = Snapshot::open(path, &profile).unwrap();
        let inspected = snapshot.observation_inspect(None).unwrap();
        assert_eq!(inspected["receipts"][0]["replay_capability"], "UNAVAILABLE");
        assert!(inspected["receipts"][0]["raw_event_utf8"].is_null());
        assert!(path.join(artifacts::object_name(digest).unwrap()).exists());
    }
}
