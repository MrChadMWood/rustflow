//! Negative native binding/resource order controls. Reuse the explicit synthetic
//! prefix fixture; no successful admission or producer/domain authority is claimed.
use super::*;

fn event(domain: &str) -> String {
    format!("{domain}:r128:{}", "6".repeat(32))
}

fn sync_body(fixture: &mut Fixture, body: Value) {
    fixture.set_body(&body);
    let bytes = canonical(&body, &fixture.p).unwrap();
    let compact = original(&bytes, &fixture.p, &fixture.id, 7, |_| Ok(())).unwrap();
    let digest = identity::blob_digest(&compact);
    fixture
        .c
        .execute(
            "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=7",
            params![compact, digest],
        )
        .unwrap();
    fixture
        .c
        .execute(
            "UPDATE intents SET receipt_body=?1,receipt_digest=?2 WHERE intent_id=?3",
            params![compact, digest, fixture.id],
        )
        .unwrap();
    fixture
        .c
        .execute(
            "UPDATE read_projection_versions SET body=?1,body_digest=?2 WHERE valid_from=7",
            params![compact, digest],
        )
        .unwrap();
    fixture.body = body;
}

fn binding_fixture(channel_column: bool) -> Fixture {
    let mut fixture = Fixture::new();
    let mut body = fixture.body.clone();
    body["binding"] = object!({"channel_id":event("channel"),"incarnation":event("incarnation"),
        "owner_generation":"1","run_id":event("run"),"attempt_id":event("attempt"),
        "segment_id":event("segment"),"task_path":"rows"});
    body["incarnation"] = event("incarnation").into();
    body["owner_generation"] = "1".into();
    body["context"]["owner_generation"] = "1".into();
    body["context"]["task_path"] = "rows".into();
    body["resources"] = object!({"workers":"1","cpu_units":"1","memory_bytes":"1",
        "staging_bytes":"1","log_bytes":"1","external":{}});
    body["context"]["resources"] = body["resources"].clone();
    sync_body(&mut fixture, body);
    if channel_column {
        fixture
            .c
            .execute_batch("ALTER TABLE runtime_admissions ADD COLUMN channel_id TEXT")
            .unwrap();
        fixture
            .c
            .execute(
                "UPDATE runtime_admissions SET channel_id=?1",
                [event("channel")],
            )
            .unwrap();
    }
    fixture
}

#[test]
fn raw_binding_decode_errors_precede_channel_sql_but_domain_checks_follow_it() {
    let mut fixture = binding_fixture(false);
    // Valid fields reach the deliberately absent channel column before any
    // construction read. No table needed after that SQL gate exists here.
    observe(&fixture, None, "STORAGE_IO", 1, false);
    let base = fixture.body.clone();
    for pointer in [
        "/binding/channel_id",
        "/binding/owner_generation",
        "/binding",
    ] {
        let mut body = base.clone();
        *body.pointer_mut(pointer).unwrap() = Value::Null;
        sync_body(&mut fixture, body);
        observe(&fixture, None, "CORRUPT_STORE", 1, false);
    }
    let mut body = base.clone();
    body["binding"]["owner_generation"] = "01".into();
    sync_body(&mut fixture, body);
    observe(&fixture, None, "CORRUPT_STORE", 1, false);
    for (field, value) in [("channel_id", "not-an-event"), ("owner_generation", "0")] {
        let mut body = base.clone();
        body["binding"][field] = value.into();
        // Also make later resource/owner checks invalid; none may overtake SQL.
        body["resources"] = Value::Null;
        body["context"]["task_path"] = "wrong".into();
        sync_body(&mut fixture, body);
        observe(&fixture, None, "STORAGE_IO", 1, false);
    }
}

#[test]
fn raw_binding_relations_and_resources_precede_construction_io() {
    let mut fixture = binding_fixture(true);
    observe(&fixture, None, "STORAGE_IO", 1, false);
    assert_eq!(
        count(
            &fixture.c,
            "SELECT count(*) FROM sqlite_schema WHERE name='constructions'"
        ),
        0
    );
    let base = fixture.body.clone();
    for pointer in [
        "/incarnation",
        "/owner_generation",
        "/context/owner_generation",
        "/context/task_path",
        "/context/resources",
    ] {
        let mut body = base.clone();
        *body.pointer_mut(pointer).unwrap() = Value::Null;
        sync_body(&mut fixture, body);
        observe(&fixture, None, "CORRUPT_STORE", 1, false);
    }
    for resources in [
        Value::Null,
        object!([]),
        object!({}),
        object!({"workers":"2","cpu_units":"1","memory_bytes":"1","staging_bytes":"1","log_bytes":"1","external":{}}),
        object!({"workers":"1","cpu_units":"1","memory_bytes":"1","staging_bytes":"1","log_bytes":"1","external":{"undeclared":"1"}}),
    ] {
        let mut body = base.clone();
        body["resources"] = resources.clone();
        body["context"]["resources"] = resources;
        sync_body(&mut fixture, body);
        observe(&fixture, None, "CORRUPT_STORE", 1, false);
    }
}

#[test]
fn raw_channel_sql_retains_its_work_refusal_and_latching() {
    let mut fixture = binding_fixture(false);
    let cost = observe(&fixture, None, "STORAGE_IO", 1, false).0;
    assert_eq!(observe(&fixture, None, "STORAGE_IO", 1, false).0, cost);
    assert_eq!(
        observe(&fixture, Some(cost), "STORAGE_IO", 1, false),
        (cost, 0)
    );
    // This last charged unit is the pre-channel step(1), before SQL preparation.
    assert_eq!(
        observe(&fixture, Some(cost - 1), "RESOURCE_LIMIT", 0, true),
        (cost - 1, 0)
    );
    let mut body = fixture.body.clone();
    body["binding"] = Value::Null;
    sync_body(&mut fixture, body);
    assert_eq!(
        observe(&fixture, Some(cost), "CORRUPT_STORE", 1, false),
        (cost, 0)
    );
}
