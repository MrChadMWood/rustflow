//! Independent historical ADMITTED reload controls, not execution eligibility.
//! Each selector consumes a private copy of genuine writer facts 35/36.
use super::*;
use std::time::Instant;

fn setup() -> (Root, Connection, OperationalProfile, String, Value) {
    let path = std::path::PathBuf::from(std::env::var("LAUNCH_CONTROL_FIXTURE").unwrap());
    let p = flow_model::profile::parse(
        &std::fs::read(std::env::var("LAUNCH_CONTROL_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let root = Root::open(&path, false).unwrap();
    let c = Connection::open(root.sqlite_path().unwrap()).unwrap();
    let (id, bytes): (String, Vec<u8>) = c
        .query_row(
            "SELECT command_id,body FROM runtime_admissions WHERE state='ADMITTED'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["committed_sequence"], "35");
    assert_eq!(body["gate_released"], false);
    assert_eq!(body["execution_authorized"], false);
    let kind: String = c
        .query_row("SELECT kind FROM facts WHERE sequence=36", [], |r| r.get(0))
        .unwrap();
    assert_eq!(kind, "LAUNCH_TRANSITION");
    (root, c, p, id, body)
}

fn logical(c: &Connection) -> Vec<(String, Vec<String>)> {
    let names: Vec<String> = c
        .prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    names
        .into_iter()
        .map(|name| {
            let mut s = c
                .prepare(&format!(
                    "SELECT * FROM \"{}\" ORDER BY rowid",
                    name.replace('"', "\"\"")
                ))
                .unwrap();
            let n = s.column_count();
            let rows = s
                .query_map([], |r| {
                    Ok((0..n)
                        .map(|i| format!("{:?}", r.get_ref(i).unwrap()))
                        .collect::<Vec<_>>()
                        .join("|"))
                })
                .unwrap()
                .map(Result::unwrap)
                .collect();
            (name, rows)
        })
        .collect()
}

fn reload(
    root: &Root,
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
) -> Result<read_operation::ReadValue, Error> {
    let before = logical(c);
    let op = read_operation::Operation::begin_at_root(c, p, root, Instant::now()).unwrap();
    let result = load(c, p, id).and_then(|v| v.ok_or(Error("INVALID_ADMISSION")));
    let result = op.finish(c, result);
    assert_eq!(
        logical(c),
        before,
        "reload must not write any logical table, head or launch state"
    );
    if let Err(e) = &result {
        println!("ACTUAL_RELOAD_REFUSAL {}", e.0);
    }
    result
}

#[test]
#[ignore = "requires explicit native history; use tools/project.py test-native"]
fn historical_pristine_reload_exact_body() {
    let (root, c, p, id, body) = setup();
    let loaded = reload(&root, &c, &p, &id).expect("PRISTINE_HISTORICAL_RELOAD_UNREACHED");
    assert_eq!(*loaded, body);
    println!("HISTORICAL_BODY_EXACT_PASS NOT_CURRENT_LAUNCH_ELIGIBILITY");
    // Obtain a nonserializable token only through the real native reservation
    // reader. No token/body literal or permission factory is introduced.
    let before = logical(&c);
    let op = read_operation::Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
    let workflow: String = c
        .query_row("SELECT command_id FROM workflows", [], |r| r.get(0))
        .unwrap();
    let result = workflows::initial(&c, &p, &workflow).and_then(|initial| {
        workflow_reservations(&c, &p, &initial.ok_or(Error("WORKFLOW_NOT_FOUND"))?)
    });
    let result = op.finish(&c, result);
    assert_eq!(logical(&c), before);
    let (_, tokens) = result.expect("NATIVE_TOKEN_REHYDRATION_UNREACHED");
    let token = tokens
        .iter()
        .find(|t| t.receipt()["command_id"] == id)
        .expect("GENUINE_ADMITTED_TOKEN_MISSING");
    assert!(matches_hydrated(&loaded, token.receipt()));
    assert_eq!(stored_admission(token.receipt()).unwrap(), body);
}

// Negative-only SQL: preserve closed canonical body and all native byte copies.
// No positive admission, launch state or permission is constructed here.
fn corrupt(c: &Connection, p: &OperationalProfile, id: &str, body: &mut Value) {
    let bytes = canonical(body, p).unwrap();
    let compact = compact_bytes(c, p, body).unwrap();
    let digest = identity::blob_digest(&compact);
    assert_eq!(
        c.execute(
            "UPDATE runtime_admissions SET body=?1,body_digest=?2 WHERE command_id=?3",
            params![bytes, identity::blob_digest(&bytes), id]
        )
        .unwrap(),
        1
    );
    assert_eq!(
        c.execute(
            "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=35",
            params![compact, digest]
        )
        .unwrap(),
        1
    );
    assert_eq!(
        c.execute(
            "UPDATE intents SET receipt_body=?1,receipt_digest=?2 WHERE intent_id=?3",
            params![compact, digest, id]
        )
        .unwrap(),
        1
    );
    assert_eq!(c.execute("UPDATE read_projection_versions SET body=?1,body_digest=?2 WHERE entity_key=?3 AND valid_from=35", params![compact, digest, id]).unwrap(), 1);
}

#[test]
#[ignore = "requires explicit native history; use tools/project.py test-native"]
fn persisted_admission_copy_and_metadata_matrix() {
    let (root, c, p, id, original) = setup();
    let mut outcomes = Vec::new();
    for field in [
        "channel_id",
        "attempt_id",
        "segment_id",
        "run_id",
        "task_path",
    ] {
        c.execute_batch("SAVEPOINT negative_binding").unwrap();
        let mut body = original.clone();
        let old = body["binding"][field].as_str().unwrap();
        // Keep the existing ID grammar, changing only one permitted character.
        let mut wrong = old.to_owned();
        let last = wrong.pop().unwrap();
        wrong.push(if last == 'a' { 'b' } else { 'a' });
        body["binding"][field] = wrong.into();
        // Keep the channel column original: this case targets the existing
        // column/body COPY check, not channel-to-launch-bootstrap authentication.
        if field == "task_path" {
            body["context"]["task_path"] = body["binding"][field].clone();
            body["command"]["arguments"]["task_path"] = body["binding"][field].clone();
            body["request_digest"] =
                identity::blob_digest(&canonical(&body["command"], &p).unwrap()).into();
            c.execute(
                "UPDATE runtime_admissions SET request_digest=?1 WHERE command_id=?2",
                params![body["request_digest"].as_str(), id],
            )
            .unwrap();
            c.execute(
                "UPDATE intents SET request_digest=?1 WHERE intent_id=?2",
                params![body["request_digest"].as_str(), id],
            )
            .unwrap();
        }
        let b = &body["binding"];
        Binding {
            channel_id: b["channel_id"].as_str().unwrap().into(),
            incarnation: b["incarnation"].as_str().unwrap().into(),
            owner_generation: b["owner_generation"].as_str().unwrap().parse().unwrap(),
            run_id: b["run_id"].as_str().unwrap().into(),
            attempt_id: b["attempt_id"].as_str().unwrap().into(),
            segment_id: b["segment_id"].as_str().unwrap().into(),
            task_path: b["task_path"].as_str().unwrap().into(),
        }
        .validate(p.limits)
        .expect("NEGATIVE_BINDING_MUST_REMAIN_VALID_GRAMMAR");
        corrupt(&c, &p, &id, &mut body);
        let result = reload(&root, &c, &p, &id);
        c.execute_batch("ROLLBACK TO negative_binding; RELEASE negative_binding")
            .unwrap();
        let e = result.unwrap_err();
        let (gate, expected) = match field {
            "channel_id" => ("admission_channel_copy", "CORRUPT_STORE"),
            "task_path" => ("native_child_membership", "WORKFLOW_SCOPE_MISMATCH"),
            _ => ("invocation_metadata_or_record_bundle", "CORRUPT_STORE"),
        };
        println!(
            "PERSISTED_CASE {field} GATE {gate} EXPECTED {expected} ACTUAL {}",
            e.0
        );
        outcomes.push((field, gate, expected, e.0));
    }
    assert!(
        outcomes
            .iter()
            .all(|(_, _, expected, actual)| expected == actual),
        "copy/membership/metadata gates UNREACHED if earlier budget/deadline refuses: {outcomes:?}"
    );
}

#[test]
#[ignore = "requires explicit native history; use tools/project.py test-native"]
fn persisted_launch_request_digest_join() {
    let (root, c, p, id, mut body) = setup();
    body["launch_request_digest"] = format!("sha256:{}", "0".repeat(64)).into();
    corrupt(&c, &p, &id, &mut body);
    assert_eq!(
        reload(&root, &c, &p, &id).unwrap_err().0,
        "CORRUPT_STORE",
        "launch association gate UNREACHED on RESOURCE_LIMIT"
    );
}

#[test]
#[ignore = "requires explicit native history; use tools/project.py test-native"]
fn persisted_resource_copy_mismatch() {
    let (root, c, p, id, mut body) = setup();
    let old = body["resources"]["memory_bytes"]
        .as_str()
        .unwrap()
        .parse::<u64>()
        .unwrap();
    assert!(old > 1);
    // Leave the outer resources original; lower only the context copy within
    // unchanged capacities. This targets copy consistency, not declared-task
    // resource rederivation, reservation authority or a current launch gate.
    body["context"]["resources"]["memory_bytes"] = (old - 1).to_string().into();
    task_context::check_resources(&body["resources"], &p).unwrap();
    task_context::check_resources(&body["context"]["resources"], &p).unwrap();
    corrupt(&c, &p, &id, &mut body);
    assert_eq!(
        reload(&root, &c, &p, &id).unwrap_err().0,
        "CORRUPT_STORE",
        "admission body/context resource COPY gate UNREACHED on RESOURCE_LIMIT"
    );
}

fn context(
    root: &Root,
    c: &Connection,
    p: &OperationalProfile,
) -> (
    workflows::WorkflowInitialView,
    Option<read_operation::CohortContextGuard>,
) {
    let workflow: String = c
        .query_row("SELECT command_id FROM workflows", [], |r| r.get(0))
        .unwrap();
    expansion_publication::load_workflow_context(c, p, root, &workflow).unwrap()
}

#[test]
#[ignore = "requires explicit native history; use tools/project.py test-native"]
fn admitted_history_origin_same_id_offered_profile() {
    let (root, c, p, _, _) = setup();
    let before = logical(&c);
    let op = read_operation::Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
    let (_, guard) = context(&root, &c, &p);
    assert!(guard.is_some());
    let native = read_operation::cohort_context(&c).unwrap().unwrap();
    let owner = native.profile_owner(&c).unwrap();
    let origin = read_operation::CohortOrigin::capture(&c, &p, &root).unwrap();
    origin.check_profile(&c, &owner).unwrap();
    let mut wrong = (*owner).clone();
    wrong.query_bytes -= 1;
    assert_eq!(owner.profile_id, wrong.profile_id);
    assert_eq!(
        origin.check_profile(&c, &wrong).unwrap_err().0,
        "PROFILE_CONFLICT"
    );
    drop(guard);
    op.finish(&c, Ok(())).unwrap();
    assert_eq!(logical(&c), before);
}

#[test]
#[ignore = "requires explicit native history; use tools/project.py test-native"]
fn admitted_history_origin_root_connection_finished_operation() {
    let (root, c, p, _, _) = setup();
    let other_root = Root::open(
        Path::new(&std::env::var("LAUNCH_CONTROL_OTHER_ROOT").unwrap()),
        false,
    )
    .unwrap();
    let other_c = Connection::open(root.sqlite_path().unwrap()).unwrap();
    let before = logical(&c);
    let op = read_operation::Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
    let (_, guard) = context(&root, &c, &p);
    assert!(guard.is_some());
    let native = read_operation::cohort_context(&c).unwrap().unwrap();
    let origin = read_operation::CohortOrigin::capture(&c, &p, &root).unwrap();
    origin.check_root(&c, &p, &root).unwrap();
    assert_eq!(
        origin.check_root(&c, &p, &other_root).unwrap_err().0,
        "CORRUPT_STORE"
    );
    assert_eq!(
        native.profile_owner(&other_c).unwrap_err().0,
        "INVALID_READ_OPERATION"
    );
    drop(guard);
    op.finish(&c, Ok(())).unwrap();
    let later = read_operation::Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
    assert_eq!(
        native.profile_owner(&c).unwrap_err().0,
        "INVALID_READ_OPERATION"
    );
    assert_eq!(
        origin.check_profile(&c, &p).unwrap_err().0,
        "INVALID_READ_OPERATION"
    );
    later.finish(&c, Ok(())).unwrap();
    assert_eq!(logical(&c), before);
}

#[test]
#[ignore = "requires explicit native history; use tools/project.py test-native"]
fn admitted_history_origin_sql_rollback() {
    let (root, c, p, _, _) = setup();
    let before = logical(&c);
    let op = read_operation::Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
    let (_, guard) = context(&root, &c, &p);
    assert!(guard.is_some());
    let native = read_operation::cohort_context(&c).unwrap().unwrap();
    native.profile_owner(&c).unwrap();
    c.execute_batch("SAVEPOINT origin_negative; UPDATE workspace_header SET last_sequence=last_sequence; ROLLBACK TO origin_negative; RELEASE origin_negative").unwrap();
    assert_eq!(logical(&c), before);
    assert!(native.profile_owner(&c).is_err());
    drop(guard);
    op.finish(&c, Ok(())).unwrap();
}

fn physical(case: &str) {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let (root, c, p, id, _) = setup();
    let bytes: Vec<u8> = c
        .query_row(
            "SELECT canonical_body FROM records WHERE domain='result'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let result: Value = serde_json::from_slice(&bytes).unwrap();
    let digest = result["payload"]["blob_digest"]
        .as_str()
        .unwrap()
        .strip_prefix("sha256:")
        .unwrap();
    let path =
        Path::new(&std::env::var("LAUNCH_CONTROL_FIXTURE").unwrap()).join(format!("blob-{digest}"));
    let original = std::fs::read(&path).unwrap();
    let old_inode = std::fs::metadata(&path).unwrap().ino();
    let mut changed = original.clone();
    let at = changed.windows(5).position(|w| w == b"\"one\"").unwrap();
    changed[at..at + 5].copy_from_slice(b"\"two\"");
    assert_eq!(original.len(), changed.len());
    for row in changed.split(|b| *b == b'\n').filter(|r| !r.is_empty()) {
        serde_json::from_slice::<Value>(row).unwrap();
    }
    match case {
        "mutation" => std::fs::write(&path, &changed).unwrap(),
        "replacement" | "samebytes" => {
            let new = path.with_extension("independent-new");
            std::fs::write(
                &new,
                if case == "samebytes" {
                    &original
                } else {
                    &changed
                },
            )
            .unwrap();
            std::fs::set_permissions(&new, std::fs::Permissions::from_mode(0o600)).unwrap();
            std::fs::rename(&new, &path).unwrap();
            assert_ne!(std::fs::metadata(&path).unwrap().ino(), old_inode);
        }
        "truncation" => std::fs::write(&path, &original[..original.len() - 1]).unwrap(),
        _ => unreachable!(),
    }
    let m = std::fs::symlink_metadata(&path).unwrap();
    assert!(m.is_file());
    assert_eq!(m.nlink(), 1);
    assert_eq!(m.mode() & 0o7777, 0o600);
    let result = reload(&root, &c, &p, &id);
    if case == "samebytes" {
        result.expect("FRESH_SAME_BYTES_HISTORICAL_RELOAD_UNREACHED");
    } else {
        assert_eq!(
            result.unwrap_err().0,
            "CORRUPT_ARTIFACT",
            "physical named gate UNREACHED on RESOURCE_LIMIT, not corruption accepted"
        );
    }
}

#[test]
#[ignore = "requires explicit native history; use tools/project.py test-native"]
fn historical_reload_physical_same_size_mutation() {
    physical("mutation");
}
#[test]
#[ignore = "requires explicit native history; use tools/project.py test-native"]
fn historical_reload_physical_secure_replacement() {
    physical("replacement");
}
#[test]
#[ignore = "requires explicit native history; use tools/project.py test-native"]
fn historical_reload_physical_truncation() {
    physical("truncation");
}
#[test]
#[ignore = "requires explicit native history; use tools/project.py test-native"]
fn historical_reload_physical_fresh_same_bytes() {
    physical("samebytes");
}
