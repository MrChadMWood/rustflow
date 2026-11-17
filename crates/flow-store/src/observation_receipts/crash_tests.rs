//! Test-binary-only native writer controls. No environment seam is compiled into
//! the CLI or library used by production consumers.
use super::*;
use std::cell::RefCell;
use std::collections::BTreeMap;

type Tables = BTreeMap<String, Vec<Vec<rusqlite::types::Value>>>;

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
        if let Some(control) = control.as_mut() {
            if control.phase == "rollback" {
                control.before = Some(tables(connection));
            }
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
