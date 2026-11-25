//! Independent controls. Every process consumes its own copy of public-writer history.
//! No positive SQL history, meter reset, permission hook or larger profile.
use super::*;

fn setup() -> (
    std::path::PathBuf,
    OperationalProfile,
    String,
    String,
    Value,
) {
    let path = std::path::PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
    let p = flow_model::profile::parse(
        &std::fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let c = Connection::open(path.join("metadata.sqlite")).unwrap();
    let workflow = c
        .query_row("SELECT command_id FROM workflows", [], |r| r.get(0))
        .unwrap();
    let bytes: Vec<u8> = c
        .query_row(
            "SELECT canonical_body FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let fact: Value = serde_json::from_slice(&bytes).unwrap();
    let command = fact["child"]["command_id"].as_str().unwrap().to_owned();
    assert_eq!(fact["child"]["workflow_id"], workflow);
    assert_eq!(fact["committed_sequence"], "33");
    (path, p, workflow, command, fact)
}

fn initial(
    c: &Connection,
    p: &OperationalProfile,
    workflow: &str,
) -> workflows::WorkflowInitialView {
    let value = workflows::initial(c, p, workflow).unwrap().unwrap();
    assert_eq!(
        value["construction"]["definition"]["payload"]["keyed_expansions"]["format_version"],
        2
    );
    assert!(value.generation_readiness(c, p).unwrap().is_some());
    value
}

fn logical(c: &Connection) -> Vec<(String, String)> {
    let mut tables = c
        .prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
        .unwrap();
    let names: Vec<String> = tables
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    names
        .into_iter()
        .map(|name| {
            let mut statement = c
                .prepare(&format!(
                    "SELECT * FROM \"{}\" ORDER BY rowid",
                    name.replace('"', "\"\"")
                ))
                .unwrap();
            let columns = statement.column_count();
            let rows: Vec<String> = statement
                .query_map([], |r| {
                    Ok((0..columns)
                        .map(|i| format!("{:?}", r.get_ref(i).unwrap()))
                        .collect::<Vec<_>>()
                        .join("|"))
                })
                .unwrap()
                .map(Result::unwrap)
                .collect();
            (name, rows.join("\n"))
        })
        .collect()
}

#[test]
#[ignore = "requires explicit native history; use tools/project.py test-native"]
fn dependency_current_exact_native_selection() {
    let (path, p, workflow, _, _) = setup();
    let root = Root::open(&path, false).unwrap();
    let c = Connection::open(root.sqlite_path().unwrap()).unwrap();
    let op =
        read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now()).unwrap();
    let value = initial(&c, &p, &workflow);
    let commands = value["task_commands"].as_object().unwrap();
    assert_eq!(
        commands.keys().map(String::as_str).collect::<Vec<_>>(),
        ["bridge", "gather", "next_work", "rows", "work"],
        "the native initial retains ordinary commands AND reserved templates"
    );
    for (path, command) in commands {
        let actual: (String, String) = c
            .query_row(
                "SELECT workflow_id,task_path FROM workflow_tasks WHERE command_id=?1",
                [command.as_str().unwrap()],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(actual, (workflow.clone(), path.clone()));
    }
    let readiness = value.generation_readiness(&c, &p).unwrap().unwrap();
    assert!(read_operation::same_profile(readiness.profile(), &p));
    let frontier = readiness
        .frontier_with_meter(std::iter::empty(), &[], &mut |n| {
            read_operation::step(&c, n)
        })
        .unwrap();
    assert_eq!(frontier.ready(), ["rows"]);
    op.finish(&c, Ok(())).unwrap();
}

#[test]
#[ignore = "requires explicit native history; use tools/project.py test-native"]
fn dependency_all_effective_profile_fields() {
    let (path, p, workflow, _, _) = setup();
    let root = Root::open(&path, false).unwrap();
    let c = Connection::open(root.sqlite_path().unwrap()).unwrap();
    for field in [
        "query_rows",
        "query_bytes",
        "bytes",
        "nodes",
        "depth",
        "integer_digits",
        "profile_id",
        "store",
        "target",
        "parser_work",
        "parser_memory",
    ] {
        let op = read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now())
            .unwrap();
        let value = initial(&c, &p, &workflow);
        let mut wrong = p.clone();
        match field {
            "query_rows" => wrong.query_rows += 1,
            "query_bytes" => wrong.query_bytes += 1,
            "bytes" => wrong.limits.bytes += 1,
            "nodes" => wrong.limits.nodes += 1,
            "depth" => wrong.limits.depth += 1,
            "integer_digits" => wrong.limits.integer_digits += 1,
            "profile_id" => wrong.profile_id.push('x'),
            "store" => wrong.selected_store.push('x'),
            "target" => wrong.target_identity.push('x'),
            "parser_work" => wrong.payload["limits"]["parser_work"] = Value::String("1".into()),
            "parser_memory" => {
                wrong.payload["limits"]["parser_memory_bytes"] = Value::String("1".into())
            }
            _ => unreachable!(),
        }
        assert_ne!(wrong.payload, Value::Null);
        assert!(
            !read_operation::same_profile(&p, &wrong),
            "effective mutation {field}"
        );
        let error = value.generation_readiness(&c, &wrong).unwrap_err();
        println!("PROFILE_FIELD {field} {}", error.0);
        assert_eq!(error.0, "PROFILE_CONFLICT", "{field}");
        op.finish(&c, Ok(())).unwrap();
    }
}

#[test]
#[ignore = "requires explicit native history; use tools/project.py test-native"]
fn dependency_actual_other_root_database() {
    let (path, p, workflow, _, _) = setup();
    let root = Root::open(&path, false).unwrap();
    let other = Root::open(
        Path::new(&std::env::var("INDEPENDENT_NATIVE2_OTHER_ROOT").unwrap()),
        false,
    )
    .unwrap();
    let c = Connection::open(root.sqlite_path().unwrap()).unwrap();
    let op =
        read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now()).unwrap();
    let _value = initial(&c, &p, &workflow);
    let (_, origin) = read_operation::generation_source(&c, &p).unwrap();
    assert_eq!(
        origin.check_root(&c, &p, &other).unwrap_err().0,
        "CORRUPT_STORE"
    );
    assert_eq!(
        read_operation::CohortOrigin::capture(&c, &p, &other)
            .err()
            .unwrap()
            .0,
        "CORRUPT_STORE"
    );
    origin.check_root(&c, &p, &root).unwrap();
    op.finish(&c, Ok(())).unwrap();
}

#[test]
#[ignore = "requires explicit native history; use tools/project.py test-native"]
fn dependency_connection_and_later_operation() {
    let (path, p, workflow, _, _) = setup();
    let root = Root::open(&path, false).unwrap();
    let c = Connection::open(root.sqlite_path().unwrap()).unwrap();
    let other = Connection::open(root.sqlite_path().unwrap()).unwrap();
    let op =
        read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now()).unwrap();
    let value = initial(&c, &p, &workflow);
    assert_eq!(
        value.generation_readiness(&other, &p).unwrap_err().0,
        "INVALID_READ_OPERATION"
    );
    op.finish(&c, Ok(())).unwrap();
    let next =
        read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now()).unwrap();
    assert_eq!(
        value.generation_readiness(&c, &p).unwrap_err().0,
        "INVALID_READ_OPERATION"
    );
    next.finish(&c, Ok(())).unwrap();
}

#[test]
#[ignore = "requires explicit native history; use tools/project.py test-native"]
fn dependency_rollback_same_cut_changes() {
    let (path, p, workflow, _, _) = setup();
    let root = Root::open(&path, false).unwrap();
    let c = Connection::open(root.sqlite_path().unwrap()).unwrap();
    let op =
        read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now()).unwrap();
    let value = initial(&c, &p, &workflow);
    let before = logical(&c);
    let cut = publication::cut(&c).unwrap();
    let changes = c.total_changes();
    c.execute_batch("SAVEPOINT independent_negative; UPDATE facts SET entity_id=entity_id WHERE sequence=1; ROLLBACK TO independent_negative; RELEASE independent_negative;").unwrap();
    assert_eq!(logical(&c), before);
    assert_eq!(publication::cut(&c).unwrap(), cut);
    assert!(c.total_changes() > changes);
    assert_eq!(
        value.generation_readiness(&c, &p).unwrap_err().0,
        "CORRUPT_STORE"
    );
    op.finish(&c, Ok(())).unwrap();
}

#[test]
#[ignore = "requires explicit native history; use tools/project.py test-native"]
fn dependency_external_data_version_same_cut() {
    let (path, p, workflow, _, _) = setup();
    let root = Root::open(&path, false).unwrap();
    let c = Connection::open(root.sqlite_path().unwrap()).unwrap();
    let op =
        read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now()).unwrap();
    let value = initial(&c, &p, &workflow);
    let before = logical(&c);
    let version: i64 = c
        .query_row("PRAGMA data_version", [], |r| r.get(0))
        .unwrap();
    let other = Connection::open(root.sqlite_path().unwrap()).unwrap();
    other
        .busy_timeout(std::time::Duration::from_secs(1))
        .unwrap();
    other
        .execute("UPDATE facts SET entity_id=entity_id WHERE sequence=1", [])
        .unwrap();
    let after: i64 = c
        .query_row("PRAGMA data_version", [], |r| r.get(0))
        .unwrap();
    assert_ne!(version, after);
    assert_eq!(logical(&c), before);
    assert_eq!(
        value.generation_readiness(&c, &p).unwrap_err().0,
        "CORRUPT_STORE"
    );
    op.finish(&c, Ok(())).unwrap();
}

#[test]
#[ignore = "requires explicit native history; use tools/project.py test-native"]
fn public_exact_receipt() {
    let (path, p, workflow, command, fact) = setup();
    let snapshot = Snapshot::open(&path, &p).unwrap();
    let before = logical(&snapshot.connection);
    let result = snapshot.workflow_expansion_child(&workflow, &command);
    assert_eq!(logical(&snapshot.connection), before);
    assert_eq!(
        result.unwrap().unwrap(),
        fact,
        "genuine cold full-prefix positive"
    );
}

#[test]
#[ignore = "requires explicit native history; use tools/project.py test-native"]
fn public_absent_after_full_proof() {
    let (path, p, workflow, _, _) = setup();
    let snapshot = Snapshot::open(&path, &p).unwrap();
    let before = logical(&snapshot.connection);
    let result = snapshot
        .workflow_expansion_child(&workflow, "command:r128:11111111111111111111111111111111");
    assert_eq!(logical(&snapshot.connection), before);
    assert!(
        result.unwrap().is_none(),
        "absence is not permission to skip prefix proof"
    );
}

#[test]
#[ignore = "requires explicit native history; use tools/project.py test-native"]
fn held_selected_membership_late_slot_promotion_barrier() {
    let (path, p, workflow, command, fact) = setup();
    let root = Root::open(&path, false).unwrap();
    let c = Connection::open(root.sqlite_path().unwrap()).unwrap();
    let op =
        read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now()).unwrap();
    let value = initial(&c, &p, &workflow);
    // A membership receipt is explicitly NOT a full candidate/public prefix proof.
    let held = expansion_children::read_child_with_initial(&c, &p, &command, &value)
        .unwrap()
        .unwrap();
    assert_eq!(*held, fact);
    assert!(read_operation::independent_native2_cache_inspection::candidate_keys(&c).is_empty());
    op.finish(&c, Ok(())).unwrap();
    corrupt_fact(&c, &p, 34, "slot_workflow");
    let before = logical(&c);
    let op =
        read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now()).unwrap();
    let seal_intent: String = c
        .query_row(
            "SELECT entity_id FROM facts WHERE kind='WORKFLOW_KEYED_EXPANSION_SEALED'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let result = expansion_publication::verified_child(&c, &p, &root, &seal_intent, "work", 0);
    let error = result
        .err()
        .expect("later real allocation-slot corruption must block candidate promotion");
    println!("PROMOTION_BARRIER {}", error.0);
    assert_eq!(*held, fact, "immutable membership receipt");
    assert_eq!(logical(&c), before);
    assert_eq!(
        error.0, "CORRUPT_STORE",
        "budget refusal leaves promotion gate UNREACHED"
    );
    assert!(read_operation::independent_native2_cache_inspection::candidate_keys(&c).is_empty());
    op.finish(&c, Ok(())).unwrap();
}

// Closed fact shape and canonical bytes/digest are preserved. These are SQL
// NEGATIVES only, after copying genuine public writer allocation33/slot34.
fn corrupt_fact(c: &Connection, p: &OperationalProfile, sequence: i64, field: &str) {
    let bytes: Vec<u8> = c
        .query_row(
            "SELECT canonical_body FROM facts WHERE sequence=?1",
            [sequence],
            |r| r.get(0),
        )
        .unwrap();
    let mut body: Value = serde_json::from_slice(&bytes).unwrap();
    match field {
        "slot_workflow" => {
            body["child"]["workflow_id"] =
                Value::String("command:r128:11111111111111111111111111111111".into())
        }
        "cohort" => body["cohort_index"] = Value::String("1".into()),
        _ => unreachable!(),
    }
    let bytes = canonical(&body, p).unwrap();
    c.execute(
        "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
        params![bytes, identity::blob_digest(&bytes), sequence],
    )
    .unwrap();
    assert_eq!(
        c.execute(
            // The committed cut now also has a workspace projection. Corrupt
            // only the original slot/binding witness, not unrelated metadata;
            // retain the exact-one-row assertion and the same named gate.
            "UPDATE read_projection_versions SET body=?1,body_digest=?2 WHERE valid_from=?3 AND NOT (projection_name='metadata' AND entity_key='workspace')",
            params![bytes, identity::blob_digest(&bytes), sequence]
        )
        .unwrap(),
        1
    );
}

fn corrupted_public(sequence: i64, field: &str) {
    let (path, p, workflow, command, _) = setup();
    let writer = Connection::open(path.join("metadata.sqlite")).unwrap();
    corrupt_fact(&writer, &p, sequence, field);
    drop(writer);
    let snapshot = Snapshot::open(&path, &p).unwrap();
    let before = logical(&snapshot.connection);
    let result = snapshot.workflow_expansion_child(&workflow, &command);
    assert_eq!(
        logical(&snapshot.connection),
        before,
        "read refusal changes no SQL state"
    );
    let error = result.unwrap_err();
    println!("NAMED_PREFIX_REFUSAL {}", error.0);
    assert_eq!(
        error.0, "CORRUPT_STORE",
        "RESOURCE_LIMIT is NAMED_GATE_UNREACHED, not corruption proof"
    );
    // Absence must not hide the same later namespace corruption either.
    let error = snapshot
        .workflow_expansion_child(&workflow, "command:r128:11111111111111111111111111111111")
        .unwrap_err();
    assert_eq!(error.0, "CORRUPT_STORE");
}

#[test]
#[ignore = "requires explicit native history; use tools/project.py test-native"]
fn public_later_allocation_slot_wrong_workflow() {
    corrupted_public(34, "slot_workflow");
}

#[test]
#[ignore = "requires explicit native history; use tools/project.py test-native"]
fn public_binding_wrong_cohort() {
    corrupted_public(32, "cohort");
}

fn held_physical(case: &str) {
    use std::io::Write;
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};

    fn safe_metadata(path: &Path) -> Value {
        let info = std::fs::symlink_metadata(path).unwrap();
        assert!(info.is_file());
        assert_eq!(info.nlink(), 1);
        assert_eq!(info.uid(), rustix::process::geteuid().as_raw());
        assert_eq!(info.mode() & 0o7777, 0o600);
        serde_json::json!({
            "dev": info.dev(), "ino": info.ino(), "len": info.len(),
            "uid": info.uid(), "nlink": info.nlink(), "mode": info.mode(),
            "mtime": info.mtime(), "mtime_nsec": info.mtime_nsec(),
            "ctime": info.ctime(), "ctime_nsec": info.ctime_nsec()
        })
    }

    fn valid_same_size_change(bytes: &[u8]) -> Vec<u8> {
        let rows: Vec<Value> = bytes
            .split(|b| *b == b'\n')
            .filter(|row| !row.is_empty())
            .map(|row| serde_json::from_slice(row).unwrap())
            .collect();
        assert_eq!(
            rows,
            [serde_json::json!({"key":"a", "inputs":{"chunk":{"tag":"text", "value":"one"}}})]
        );
        let positions: Vec<usize> = bytes
            .windows(5)
            .enumerate()
            .filter_map(|(i, part)| (part == b"\"one\"").then_some(i))
            .collect();
        assert_eq!(positions.len(), 1);
        let mut changed = bytes.to_vec();
        changed[positions[0]..positions[0] + 5].copy_from_slice(b"\"two\"");
        assert_ne!(changed, bytes);
        assert_eq!(changed.len(), bytes.len());
        let changed_rows: Vec<Value> = changed
            .split(|b| *b == b'\n')
            .filter(|row| !row.is_empty())
            .map(|row| serde_json::from_slice(row).unwrap())
            .collect();
        assert_eq!(
            changed_rows,
            [serde_json::json!({"key":"a", "inputs":{"chunk":{"tag":"text", "value":"two"}}})]
        );
        changed
    }

    let (path, p, workflow, command, expected_receipt) = setup();
    let snapshot = Snapshot::open(&path, &p).unwrap();
    let c = &snapshot.connection;
    let result: Vec<u8> = c
        .query_row(
            "SELECT canonical_body FROM records WHERE domain='result'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let result: Value = serde_json::from_slice(&result).unwrap();
    let digest = result["payload"]["blob_digest"]
        .as_str()
        .unwrap()
        .strip_prefix("sha256:")
        .unwrap();
    let blob = path.join(format!("blob-{digest}"));
    let bytes = std::fs::read(&blob).unwrap();
    let pristine_metadata = safe_metadata(&blob);
    let changed_content = valid_same_size_change(&bytes);
    let intended = match case {
        "mutation" | "replacement" => changed_content,
        "fresh_samebytes" => bytes.clone(),
        "truncation" => bytes[..bytes.len() - 1].to_vec(),
        _ => unreachable!(),
    };
    std::fs::write(path.join("independent-pristine-blob"), &bytes).unwrap();
    std::fs::write(path.join("independent-intended-blob"), &intended).unwrap();
    let mut witness = serde_json::json!({
        "case": case, "stage": "PRISTINE_SETUP_ONLY_NO_MUTATION",
        "pristine": pristine_metadata, "pristine_digest": identity::blob_digest(&bytes),
        "intended_digest": identity::blob_digest(&intended),
        "intended_bytes_equal": intended == bytes, "intended_size": intended.len(),
        "timestamp_contract": "fresh validation captures new metadata; no perpetual inode or timestamp identity"
    });
    let witness_path = path.join("independent-physical-witness.json");
    std::fs::write(&witness_path, serde_json::to_vec_pretty(&witness).unwrap()).unwrap();
    let before = logical(c);
    let op = snapshot.read_operation().unwrap();
    let (value, guard) =
        expansion_publication::load_workflow_context(c, &p, &snapshot._root, &workflow)
            .expect("PRISTINE_CONTEXT_SETUP_NAMED_GATE_UNREACHED");
    assert!(guard.is_some());
    // The real current-prefix route reopens FILE and captures a NEW observation.
    // This baseline and every following call share the original cumulative meter.
    let baseline = expansion_publication::enter_cohort_workflow(c, &p, &snapshot._root, &value);
    assert!(
        baseline.is_ok(),
        "PRISTINE_HELD_BASELINE_NAMED_GATE_UNREACHED: {:?}",
        baseline.as_ref().err()
    );
    drop(baseline);
    match case {
        "mutation" | "truncation" => std::fs::write(&blob, &intended).unwrap(),
        "replacement" | "fresh_samebytes" => {
            let other = path.join("independent-replacement");
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&other)
                .unwrap();
            file.set_permissions(std::fs::Permissions::from_mode(0o600))
                .unwrap();
            file.write_all(&intended).unwrap();
            file.sync_all().unwrap();
            drop(file);
            safe_metadata(&other);
            std::fs::rename(other, &blob).unwrap();
        }
        _ => unreachable!(),
    }
    assert_eq!(std::fs::read(&blob).unwrap(), intended);
    let changed_metadata = safe_metadata(&blob);
    assert_eq!(changed_metadata["dev"], pristine_metadata["dev"]);
    if matches!(case, "replacement" | "fresh_samebytes") {
        assert_ne!(changed_metadata["ino"], pristine_metadata["ino"]);
    } else {
        assert_eq!(changed_metadata["ino"], pristine_metadata["ino"]);
    }
    std::fs::write(path.join("independent-changed-blob"), &intended).unwrap();
    witness["changed"] = changed_metadata;
    witness["stage"] = Value::String("SAFE_CHANGE_APPLIED_BEFORE_NATIVE_CALL".into());
    std::fs::write(&witness_path, serde_json::to_vec_pretty(&witness).unwrap()).unwrap();
    let checked = expansion_publication::enter_cohort_workflow(c, &p, &snapshot._root, &value);
    let outcome = match checked {
        Ok(scope) => {
            if case == "fresh_samebytes" {
                // Complete fresh prefix has succeeded with replacement installed;
                // select the exact receipt in that same still-entered native scope.
                let selected = expansion_children::read_child_with_initial(c, &p, &command, &value)
                    .unwrap()
                    .expect("safe replacement retains selected allocation33");
                assert_eq!(*selected, expected_receipt);
                assert_eq!(std::fs::read(&blob).unwrap(), bytes);
                witness["replacement_receipt"] = (*selected).clone();
            }
            drop(scope);
            "OK".to_owned()
        }
        Err(error) => error.0.to_owned(),
    };
    witness["native_outcome"] = Value::String(outcome.clone());
    witness["stage"] = Value::String("NATIVE_CALL_COMPLETED_RESTORING".into());
    std::fs::write(&witness_path, serde_json::to_vec_pretty(&witness).unwrap()).unwrap();
    // Always preserve restored bytes before asserting the called route's oracle.
    std::fs::write(&blob, &bytes).unwrap();
    assert_eq!(std::fs::read(&blob).unwrap(), bytes);
    witness["restored"] = safe_metadata(&blob);
    std::fs::write(path.join("independent-restored-blob"), &bytes).unwrap();
    witness["restored_digest"] = Value::String(identity::blob_digest(&bytes));
    witness["stage"] = Value::String("RESTORED_BYTES_OLD_OPERATION_ENDING".into());
    std::fs::write(&witness_path, serde_json::to_vec_pretty(&witness).unwrap()).unwrap();
    assert_eq!(logical(c), before);
    drop(guard);
    op.finish(c, Ok(())).unwrap();
    println!("FRESH_PREFIX_{case} {outcome}");
    if case == "fresh_samebytes" {
        assert_eq!(intended, bytes);
        assert_eq!(
            outcome, "OK",
            "safe same-byte pre-call replacement is valid fresh content"
        );
    } else {
        assert_eq!(
            outcome, "CORRUPT_ARTIFACT",
            "valid-shape digest/count gate, never RESOURCE_LIMIT or safety/parser refusal"
        );
    }
    // Fresh public Snapshot/Operation, never an old observation or refunded meter.
    let fresh = Snapshot::open(&path, &p).unwrap();
    if case == "fresh_samebytes" {
        // The first native fresh walk proved the replacement while installed.
        // It is byte-identical to the still-installed/restored contents here.
        assert_ne!(witness["changed"]["ino"], witness["pristine"]["ino"]);
    }
    let restored = fresh
        .workflow_expansion_child(&workflow, &command)
        .unwrap()
        .expect("restored selected allocation33 must exist, not Ok(None)");
    assert_eq!(restored, expected_receipt);
    assert_eq!(std::fs::read(&blob).unwrap(), bytes);
    assert_eq!(logical(&fresh.connection), before);
    witness["restored_receipt"] = restored;
    witness["stage"] = Value::String("RESTORED_FRESH_PUBLIC_EXACT_RECEIPT_PASS".into());
    std::fs::write(&witness_path, serde_json::to_vec_pretty(&witness).unwrap()).unwrap();
}

#[test]
#[ignore = "requires explicit native history; use tools/project.py test-native"]
fn held_same_size_mutation() {
    held_physical("mutation");
}
#[test]
#[ignore = "requires explicit native history; use tools/project.py test-native"]
fn held_content_replacement() {
    held_physical("replacement");
}
#[test]
#[ignore = "requires explicit native history; use tools/project.py test-native"]
fn held_truncation() {
    held_physical("truncation");
}
#[test]
#[ignore = "requires explicit native history; use tools/project.py test-native"]
fn fresh_samebytes_replacement() {
    held_physical("fresh_samebytes");
}

#[test]
#[ignore = "requires explicit native history; use tools/project.py test-native"]
fn dependency_native_selected_command_substitution() {
    let (path, p, workflow, _, _) = setup();
    let root = Root::open(&path, false).unwrap();
    let c = Connection::open(root.sqlite_path().unwrap()).unwrap();
    {
        let op = read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now())
            .unwrap();
        let _value = initial(&c, &p, &workflow);
        op.finish(&c, Ok(())).unwrap();
    }
    c.execute("UPDATE workflow_tasks SET task_path='rows_substituted' WHERE workflow_id=?1 AND task_path='rows'", [&workflow]).unwrap();
    let before = logical(&c);
    let op =
        read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now()).unwrap();
    assert_eq!(
        workflows::initial(&c, &p, &workflow).unwrap_err().0,
        "CORRUPT_STORE"
    );
    assert_eq!(logical(&c), before);
    op.finish(&c, Ok(())).unwrap();
}
