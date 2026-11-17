//! Independently native-created private corruption fixtures, preserving physical identity.
use super::*;
use std::path::PathBuf;

#[test]
fn saved_plan_genuine_absence_on_default_and_capable_stores() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    for capable in [false, true] {
        let parent = std::env::var_os("FLOW_PLAN_FIXTURES")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("/tmp/opencode"));
        let path = parent.join(format!("bp-r1-empty-{}", event_id("command").unwrap()));
        assert!(!path.exists(), "native absence fixture collision");
        Initializer::prepare_with_saved_plans(&path, &event_id("command").unwrap(), &p, capable)
            .unwrap()
            .finish()
            .unwrap();
        let snapshot = Snapshot::open(&path, &p).unwrap();
        let id = "command:r128:ffffffffffffffffffffffffffffffff";
        assert_eq!(snapshot.saved_workflow_plan(id).unwrap(), None);
        let operation = snapshot.read_operation().unwrap();
        assert!(!command_reserved(&snapshot.connection, &p, id).unwrap());
        let mut visits = 0;
        visit_roots(&snapshot.connection, &p, snapshot.cut, &mut |_| {
            visits += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(visits, 0);
        operation.finish(&snapshot.connection, Ok(())).unwrap();
    }
}

pub(super) fn image(path: &Path) -> Vec<(String, Vec<Vec<rusqlite::types::Value>>)> {
    let c = Connection::open(path.join("metadata.sqlite")).unwrap();
    let names: Vec<String> = c
        .prepare("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    names
        .into_iter()
        .map(|name| {
            let mut q = c
                .prepare(&format!(
                    "SELECT * FROM \"{}\" ORDER BY rowid",
                    name.replace('"', "\"\"")
                ))
                .unwrap();
            let count = q.column_count();
            let rows = q
                .query_map([], |row| {
                    (0..count)
                        .map(|i| row.get(i))
                        .collect::<Result<Vec<_>, _>>()
                })
                .unwrap()
                .map(Result::unwrap)
                .collect();
            (name, rows)
        })
        .collect()
}

#[test]
#[ignore = "requires the genuine root_fixture.py accepted A -> B sole saved root"]
fn saved_plan_independent_witnesses_and_sole_historical_root() {
    let descriptor =
        std::fs::read(std::env::var("FLOW_SAVED_PLAN_FIXTURE").expect("native fixture path"))
            .unwrap();
    let case: Value = serde_json::from_slice(&descriptor).unwrap();
    assert_eq!(
        case["corruption_allowed"], true,
        "use a fresh explicitly disposable native fixture"
    );
    let selected =
        std::env::var("FLOW_SAVED_PLAN_CASE").expect("one mutation per native physical fixture");
    let p = flow_model::profile::parse(
        &std::fs::read(case["profile"].as_str().unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let original = Path::new(case["workspace"].as_str().unwrap());
    let workflow = case["saved"]["command"]["command_id"].as_str().unwrap();
    let save = case["saved"]["intent_id"].as_str().unwrap();
    let sequence: i64 = case["saved"]["committed_sequence"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let digest = case["digest"].as_str().unwrap();
    let preview: DeletionPreview = serde_json::from_value(case["preview"].clone()).unwrap();
    // Authentic earlier native preview, before publication/save added roots.
    // The deletion writer re-proves current roots before its stale-cut check.
    // A protected preview would refuse at its earlier CONTENT_PROTECTED gate.
    let unprotected: DeletionPreview =
        serde_json::from_value(case["unprotected_preview"].clone()).unwrap();
    assert!(unprotected.protected_by.is_empty());
    let original_image = image(original);
    let snapshot = Snapshot::open(original, &p).unwrap();
    assert_eq!(
        snapshot.saved_workflow_plan(workflow).unwrap(),
        Some(case["saved"].clone())
    );
    assert_eq!(
        snapshot.deletion_preview(digest).unwrap().protected_by,
        vec!["SAVED_PLAN"]
    );
    let operation = snapshot.read_operation().unwrap();
    assert!(command_reserved(&snapshot.connection, &p, workflow).unwrap());
    assert!(
        !command_reserved(
            &snapshot.connection,
            &p,
            "command:r128:ffffffffffffffffffffffffffffffff"
        )
        .unwrap()
    );
    operation.finish(&snapshot.connection, Ok(())).unwrap();
    drop(snapshot);
    assert!(matches!(
        BlobDeletion::confirm(original, &p, &preview, &preview.confirmation),
        Err(Error("CONTENT_PROTECTED"))
    ));
    assert_eq!(image(original), original_image);

    let cases = [
        ("missing_fact", "DELETE FROM facts WHERE sequence=?2"),
        ("missing_receipt", "DELETE FROM intents WHERE intent_id=?1"),
        (
            "receipt_sequence",
            "UPDATE intents SET committed_sequence=committed_sequence+1 WHERE intent_id=?1",
        ),
        (
            "receipt_request",
            "UPDATE intents SET request_digest='sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff' WHERE intent_id=?1",
        ),
        (
            "extra_receipt",
            "INSERT INTO intents SELECT 'command:r128:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee',incarnation,operation,request_digest,receipt_body,receipt_digest,committed_sequence FROM intents WHERE intent_id=?1",
        ),
        (
            "fact_workflow",
            "UPDATE facts SET entity_id='command:r128:ffffffffffffffffffffffffffffffff' WHERE sequence=?2",
        ),
        (
            "missing_projection",
            "DELETE FROM read_projection_versions WHERE entity_key=?1",
        ),
        (
            "receipt_owner",
            "UPDATE intents SET incarnation='incarnation:r128:ffffffffffffffffffffffffffffffff' WHERE intent_id=?1",
        ),
        (
            "fact_owner",
            "UPDATE facts SET owner_generation=owner_generation+1 WHERE sequence=?2",
        ),
        (
            "receipt_operation",
            "UPDATE intents SET operation='other' WHERE intent_id=?1",
        ),
        (
            "receipt_workflow",
            "UPDATE intents SET receipt_body=CAST(json_set(CAST(receipt_body AS TEXT),'$.command.command_id','command:r128:ffffffffffffffffffffffffffffffff') AS BLOB) WHERE intent_id=?1",
        ),
        (
            "projection_body",
            "UPDATE read_projection_versions SET body=CAST('{}' AS BLOB) WHERE entity_key=?1",
        ),
        (
            "projection_owner",
            "UPDATE read_projection_versions SET body=CAST(json_set(CAST(body AS TEXT),'$.owner_generation','999') AS BLOB) WHERE entity_key=?1",
        ),
        (
            "projection_version",
            "UPDATE read_projection_versions SET projection_version='2' WHERE entity_key=?1",
        ),
        (
            "projection_name",
            "UPDATE read_projection_versions SET projection_name='other' WHERE entity_key=?1",
        ),
        (
            "projection_key",
            "UPDATE read_projection_versions SET entity_key='command:r128:ffffffffffffffffffffffffffffffff' WHERE entity_key=?1",
        ),
        (
            "projection_tombstone",
            "UPDATE read_projection_versions SET tombstone=1 WHERE entity_key=?1",
        ),
        (
            "projection_interval",
            "UPDATE read_projection_versions SET valid_to=valid_from+1 WHERE entity_key=?1",
        ),
        (
            "projection_birth",
            "UPDATE read_projection_versions SET valid_from=valid_from+1 WHERE entity_key=?1",
        ),
        (
            "projection_only",
            "DELETE FROM facts WHERE sequence=?2; DELETE FROM intents WHERE intent_id=?1",
        ),
        (
            "projection_only_invalid",
            "DELETE FROM facts WHERE sequence=?2; DELETE FROM intents WHERE intent_id=?1; UPDATE read_projection_versions SET body=CAST('invalid-json' AS BLOB) WHERE entity_key=?1",
        ),
        (
            "projection_only_oversized",
            "DELETE FROM facts WHERE sequence=?2; DELETE FROM intents WHERE intent_id=?1; UPDATE read_projection_versions SET body=zeroblob(?3) WHERE entity_key=?1",
        ),
        (
            "receipt_only_invalid",
            "DELETE FROM facts WHERE sequence=?2; DELETE FROM read_projection_versions WHERE entity_key=?1; UPDATE intents SET receipt_body=CAST('invalid-json' AS BLOB) WHERE intent_id=?1",
        ),
        (
            "receipt_only_oversized",
            "DELETE FROM facts WHERE sequence=?2; DELETE FROM read_projection_versions WHERE entity_key=?1; UPDATE intents SET receipt_body=zeroblob(?3) WHERE intent_id=?1",
        ),
        (
            "receipt_only",
            "DELETE FROM facts WHERE sequence=?2; DELETE FROM read_projection_versions WHERE entity_key=?1",
        ),
        (
            "projection_history",
            "UPDATE read_projection_versions SET valid_to=valid_from+1 WHERE entity_key=?1; INSERT INTO read_projection_versions SELECT projection_name,projection_version,entity_key,valid_from+1,NULL,tombstone,body,body_digest FROM read_projection_versions WHERE entity_key=?1",
        ),
    ];
    assert!(cases.iter().any(|(name, _)| *name == selected));
    for (name, sql) in cases.into_iter().filter(|(name, _)| *name == selected) {
        // A copied blob has a different installation identity. Use the dedicated
        // native-created physical fixture rather than forge a positive rebind.
        let path = original;
        let c = Connection::open(path.join("metadata.sqlite")).unwrap();
        c.execute_batch("PRAGMA foreign_keys=OFF").unwrap();
        for statement in sql.split(';') {
            let mut q = c.prepare(statement).unwrap();
            if statement.contains("?1") {
                q.raw_bind_parameter(1, save).unwrap();
            }
            if statement.contains("?2") {
                q.raw_bind_parameter(2, sequence).unwrap();
            }
            if statement.contains("?3") {
                q.raw_bind_parameter(
                    3,
                    i64::try_from(p.limits.bytes.checked_add(1).unwrap()).unwrap(),
                )
                .unwrap();
            }
            q.raw_execute().unwrap();
        }
        drop(c);
        let before = image(&path);
        let snapshot = Snapshot::open(&path, &p).unwrap();
        assert_eq!(
            snapshot.saved_workflow_plan(workflow),
            Err(Error("CORRUPT_STORE")),
            "{name}: passive"
        );
        let operation = snapshot.read_operation().unwrap();
        let reserved = command_reserved(&snapshot.connection, &p, workflow);
        assert_eq!(
            operation.finish(&snapshot.connection, reserved),
            Err(Error("CORRUPT_STORE")),
            "{name}: reservation"
        );
        assert_eq!(
            snapshot.deletion_preview(digest).map(|_| ()),
            Err(Error("CORRUPT_STORE")),
            "{name}: root inventory"
        );
        drop(snapshot);
        assert_eq!(
            BlobDeletion::confirm(&path, &p, &unprotected, &unprotected.confirmation).err(),
            Some(Error("CORRUPT_STORE")),
            "{name}: no deletion permit"
        );
        assert_eq!(image(&path), before, "{name}: table equality");
        assert_eq!(
            std::fs::read(path.join(format!("blob-{}", &digest[7..]))).unwrap(),
            b"accepted-root-payload"
        );
        println!("R1 PASS {name} {}", path.display());
    }
    assert_eq!(
        std::fs::read_to_string(case["marker"].as_str().unwrap()).unwrap(),
        "produce\nconsume\n"
    );
}
