//! Proposal only: run inside the three genuine collector asset fixtures.
//! No new fixtures, production authority, resource allowances or worker claims.
use super::*;
use std::{fs, time::Instant};

type Image = Vec<(String, Vec<Vec<String>>)>;

// This module cannot import the private sibling collection-controls image.
// Include every application table, not merely asset records or accepted heads.
fn image(c: &Connection) -> Image {
    let tables = c
        .prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")
        .unwrap()
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    tables
        .into_iter()
        .map(|table| {
            let mut statement = c
                .prepare(&format!("SELECT * FROM \"{table}\" ORDER BY rowid"))
                .unwrap();
            let columns = statement.column_count();
            let rows = statement
                .query_map([], |row| {
                    Ok((0..columns)
                        .map(|i| format!("{:?}", row.get_ref(i).unwrap()))
                        .collect())
                })
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            (table, rows)
        })
        .collect()
}

fn cut(c: &Connection) -> i64 {
    state(c).unwrap()["last_sequence"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap()
}

fn intent(n: usize) -> String {
    format!("command:r128:{n:032x}")
}

// Every altered envelope is independently schema/identity valid BEFORE minting
// a preparation. This keeps the named negative at full typed root comparison.
fn changed_record(record: &Value, field: &str, p: &OperationalProfile) -> Value {
    let mut wrong = record.clone();
    let body = &mut wrong["payload"];
    match field {
        "scope" => body[field]["resource_scope"] = "other".into(),
        "partition" => {
            body[field] = object!({
                "space_revision_id":format!("partition_space:sha256:{}", "e".repeat(64)),
                "values":{"day":{"tag":"text","value":"other"}}
            })
        }
        "consumed_result_ids" => body[field]["extra"] = body["result_id"].clone(),
        "consumed_collections" => {
            body[field].as_object_mut().unwrap().remove("b").unwrap();
        }
        "metadata" => {
            body[field] = object!({"tag":"map","entries":{"other":{"tag":"int","decimal":"1"}}})
        }
        "producer_command_id" => body[field] = intent(999).into(),
        "producer_attempt_id" => body[field] = format!("attempt:r128:{:032x}", 999).into(),
        _ => {
            let domain = body[field].as_str().unwrap().split(':').next().unwrap();
            body[field] = format!("{domain}:sha256:{}", "e".repeat(64)).into();
        }
    }
    wrong["record_id"] = identity::content_id("materialization", &wrong["payload"], p.limits)
        .unwrap()
        .into();
    let parsed =
        asset::parse_record(&wrong, p.limits).expect("alternate root must pass Model admission");
    assert_ne!(parsed, asset::parse_record(record, p.limits).unwrap());
    wrong
}

pub(super) fn check(store: &mut Store<'_>, binding: &str, command: &str, record: &Value) {
    // Public writer calls must precede unrelated reader campaigns and the
    // intentional real-deadline expiry below. Never renew writer lifetime.
    api_controls(store, binding, command, record);
    let c = &store.connection;
    let p = store.profile;
    let owner = store.stamp();
    let current = cut(c);
    let before = image(c);
    let header = fs::read(store.root.path("format.json")).unwrap();
    let metadata = &record["payload"]["metadata"];
    let parsed = asset::parse_record(record, p.limits).unwrap();
    let caller = record.clone();

    // One native prepare, full parsed-root comparison AND referenced closure.
    {
        let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
        take_materialization_derivation_probe(command);
        let prepared = PreparedMaterialization::new(
            c, p, &owner, current, binding, command, metadata, &operation,
        )
        .unwrap();
        assert_eq!(take_materialization_derivation_probe(command), 1);
        assert_eq!(prepared.record(), record);
        prepared
            .validate_closure(c, p, &owner, current, &parsed)
            .unwrap();
        assert_eq!(
            take_materialization_derivation_probe(command),
            0,
            "handoff must not reconstruct the candidate root"
        );
        drop(prepared);
        operation.finish(c, Ok(())).unwrap();
    }

    // All fourteen fields, including complete maps and supplied tagged metadata.
    for field in [
        "asset_key_id",
        "asset_definition_id",
        "asset_binding_id",
        "producer_binding_id",
        "scope",
        "partition",
        "result_id",
        "producer_command_id",
        "producer_attempt_id",
        "definition_id",
        "environment_id",
        "consumed_result_ids",
        "consumed_collections",
        "metadata",
    ] {
        let wrong = changed_record(record, field, p);
        let wrong = asset::parse_record(&wrong, p.limits).unwrap();
        let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
        let prepared = PreparedMaterialization::new(
            c, p, &owner, current, binding, command, metadata, &operation,
        )
        .unwrap();
        take_materialization_derivation_probe(command);
        assert_eq!(
            prepared.validate_closure(c, p, &owner, current, &wrong),
            Err(Error("MATERIALIZATION_PROVENANCE_MISMATCH")),
            "{field}"
        );
        assert_eq!(take_materialization_derivation_probe(command), 0, "{field}");
        assert_eq!(
            prepared.record(),
            record,
            "private native root unchanged: {field}"
        );
        drop(prepared);
        operation.finish(c, Ok(())).unwrap();
        assert_eq!(image(c), before, "full catalogue after {field}");
    }

    // Same root with a modified complete late-b collection reference. The map
    // deletion above is not a substitute for checking every reference member.
    for field in [
        "workflow_id",
        "run_id",
        "producer_task_path",
        "seal_id",
        "output_name",
        "family_digest",
        "family_sequence",
        "producer_command_id",
    ] {
        let mut wrong = record.clone();
        let b = &mut wrong["payload"]["consumed_collections"]["b"];
        match field {
            "workflow_id" => b[field] = intent(999).into(),
            "run_id" => b[field] = format!("run:r128:{:032x}", 999).into(),
            "producer_task_path" => b[field] = "other".into(),
            "seal_id" => {
                b["reference"][field] = format!("expansion:sha256:{}", "e".repeat(64)).into()
            }
            "output_name" => b["reference"][field] = "other".into(),
            "family_digest" => b["reference"][field] = format!("sha256:{}", "e".repeat(64)).into(),
            "producer_command_id" => b["reference"][field] = intent(999).into(),
            _ => {
                let sequence = b["reference"][field]
                    .as_str()
                    .unwrap()
                    .parse::<u64>()
                    .unwrap();
                b["reference"][field] = (sequence + 1).to_string().into();
            }
        }
        wrong["record_id"] = identity::content_id("materialization", &wrong["payload"], p.limits)
            .unwrap()
            .into();
        let wrong =
            asset::parse_record(&wrong, p.limits).expect("valid alternate collection reference");
        let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
        let prepared = PreparedMaterialization::new(
            c, p, &owner, current, binding, command, metadata, &operation,
        )
        .unwrap();
        assert_eq!(
            prepared.validate_closure(c, p, &owner, current, &wrong),
            Err(Error("MATERIALIZATION_PROVENANCE_MISMATCH")),
            "late b {field}"
        );
        drop(prepared);
        operation.finish(c, Ok(())).unwrap();
        assert_eq!(image(c), before);
    }

    // Bind actual pointer, not profile_id or equality of copied profile fields.
    for case in ["owner", "cut", "profile-identical", "profile-limits"] {
        let mut alternate_owner = owner.clone();
        alternate_owner.generation += 1;
        let mut alternate_profile = p.clone();
        if case == "profile-limits" {
            alternate_profile.query_bytes -= 1;
        }
        assert_eq!(alternate_profile.profile_id, p.profile_id);
        assert!(!std::ptr::eq(p, &alternate_profile));
        let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
        let prepared = PreparedMaterialization::new(
            c, p, &owner, current, binding, command, metadata, &operation,
        )
        .unwrap();
        let result = prepared.validate_closure(
            c,
            if case.starts_with("profile") {
                &alternate_profile
            } else {
                p
            },
            if case == "owner" {
                &alternate_owner
            } else {
                &owner
            },
            if case == "cut" { current + 1 } else { current },
            &parsed,
        );
        let expected = match case {
            "owner" => "STALE_OWNER",
            "cut" => "CONTEXT_NOT_AT_CUT",
            _ => "PROFILE_CONFLICT",
        };
        assert_eq!(result, Err(Error(expected)), "handoff binding {case}");
        drop(prepared);
        operation.finish(c, Ok(())).unwrap();
        assert_eq!(image(c), before, "{case}");
    }

    // A valid non-materialization payload cannot spend a native root handoff.
    {
        let wrong = AssetPayload::Key(
            asset::AssetKey::new("fixture", &["other".into()], p.limits).unwrap(),
        );
        let wrong = asset::parse_record(&wrong.record(p.limits).unwrap(), p.limits).unwrap();
        let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
        let prepared = PreparedMaterialization::new(
            c, p, &owner, current, binding, command, metadata, &operation,
        )
        .unwrap();
        assert_eq!(
            prepared.validate_closure(c, p, &owner, current, &wrong),
            Err(Error("ASSET_RECORD_KIND_MISMATCH"))
        );
        drop(prepared);
        operation.finish(c, Ok(())).unwrap();
    }

    // A connection-local Operation cannot mint or spend authority on another c.
    {
        let foreign = Connection::open_in_memory().unwrap();
        let operation = read_operation::Operation::begin(&foreign, p, Instant::now()).unwrap();
        assert_eq!(
            PreparedMaterialization::new(
                c, p, &owner, current, binding, command, metadata, &operation
            )
            .err(),
            Some(Error("CORRUPT_STORE"))
        );
        operation.finish(&foreign, Ok(())).unwrap();
    }
    {
        let foreign = Connection::open_in_memory().unwrap();
        let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
        let prepared = PreparedMaterialization::new(
            c, p, &owner, current, binding, command, metadata, &operation,
        )
        .unwrap();
        assert_eq!(
            prepared.validate_closure(&foreign, p, &owner, current, &parsed),
            Err(Error("CORRUPT_STORE"))
        );
        drop(prepared);
        operation.finish(c, Ok(())).unwrap();
    }

    // The token borrows the nested handle, not this outer handle. Finishing the
    // actual outer operation invalidates its State even while nested is alive.
    {
        let outer = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
        let nested = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
        let prepared = PreparedMaterialization::new(
            c, p, &owner, current, binding, command, metadata, &nested,
        )
        .unwrap();
        outer.finish(c, Ok(())).unwrap();
        assert_eq!(
            prepared.validate_closure(c, p, &owner, current, &parsed),
            Err(Error("RESOURCE_LIMIT"))
        );
        drop(prepared);
        drop(nested);
        assert_eq!(image(c), before);
    }

    // Stop/expire AFTER mint, before spending the handoff. Preserve the latched
    // deadline error rather than normalizing all failures to RESOURCE_LIMIT.
    for deadline in [false, true] {
        let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
        let prepared = PreparedMaterialization::new(
            c, p, &owner, current, binding, command, metadata, &operation,
        )
        .unwrap();
        let expected = if deadline {
            "ARTIFACT_DEADLINE"
        } else {
            "RESOURCE_LIMIT"
        };
        if deadline {
            read_operation::expire_after_native_phase(c, 1);
            assert_eq!(
                read_operation::native_phase(c, || Ok(())),
                Err(Error(expected))
            );
        } else {
            assert_eq!(
                read_operation::step(c, read_operation::remaining_work(c) + 1),
                Err(Error(expected))
            );
        }
        assert_eq!(
            prepared.validate_closure(c, p, &owner, current, &parsed),
            Err(Error(expected))
        );
        drop(prepared);
        assert_eq!(operation.finish(c, Ok(())), Err(Error(expected)));
        assert_eq!(image(c), before);
    }

    // Native root preparation reads binding/producer, not asset_key. Its key
    // body is first authenticated by walk_closure. Do NOT validate closure before
    // injecting this fault: a completed same-cut contextual memo would mask it.
    {
        let key = record["payload"]["asset_key_id"].as_str().unwrap();
        // Capture the exact fault image outside the bounded operation, then
        // rollback. No full-catalogue diagnostic SELECTs spend the native budget.
        c.execute_batch("SAVEPOINT handoff_fault_image").unwrap();
        assert_eq!(
            c.execute(
                "UPDATE records SET canonical_body=?1 WHERE record_id=?2",
                params![b"{}".as_slice(), key]
            )
            .unwrap(),
            1
        );
        let fault_image = image(c);
        c.execute_batch("ROLLBACK TO handoff_fault_image; RELEASE handoff_fault_image")
            .unwrap();
        assert_eq!(image(c), before);
        let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
        let prepared = PreparedMaterialization::new(
            c, p, &owner, current, binding, command, metadata, &operation,
        )
        .unwrap();
        take_materialization_derivation_probe(command);
        c.execute_batch("SAVEPOINT handoff_late_child").unwrap();
        assert_eq!(
            c.execute(
                "UPDATE records SET canonical_body=?1 WHERE record_id=?2",
                params![b"{}".as_slice(), key]
            )
            .unwrap(),
            1
        );
        let result = prepared.validate_closure(c, p, &owner, current, &parsed);
        assert_eq!(take_materialization_derivation_probe(command), 0);
        drop(prepared);
        let result = operation.finish(c, result);
        let refused_image = image(c);
        c.execute_batch("ROLLBACK TO handoff_late_child; RELEASE handoff_late_child")
            .unwrap();
        assert_eq!(image(c), before, "byte-exact raw row restored");
        assert_eq!(
            result,
            Err(Error("CORRUPT_STORE")),
            "late child body digest gate"
        );
        assert_eq!(
            refused_image, fault_image,
            "refusal itself made no catalogue mutation"
        );
    }
    assert_eq!(*record, caller);
    assert_eq!(image(c), before);
    assert_eq!(fs::read(store.root.path("format.json")).unwrap(), header);
}

fn api_controls(store: &mut Store<'_>, binding: &str, command: &str, record: &Value) {
    let c = &store.connection;
    let owner = store.stamp();
    let current = cut(c);
    let before = image(c);
    let header = fs::read(store.root.path("format.json")).unwrap();
    let metadata = &record["payload"]["metadata"];

    // API-level owner refusal after acquisition has no CLI acquisition carveout.
    let mut stale = owner.clone();
    stale.generation += 1;
    take_materialization_derivation_probe(command);
    assert_eq!(
        store.record_asset_materialization(&stale, &intent(571), binding, command, metadata),
        Err(Error("STALE_OWNER"))
    );
    assert_eq!(take_materialization_derivation_probe(command), 0);
    assert_eq!(image(&store.connection), before);

    // Existing immutable root uses the ordinary public registration path. New
    // intent writes one receipt/fact/sequence but must not add another record.
    let original_count = state(&store.connection).unwrap()["record_count"].clone();
    take_materialization_derivation_probe(command);
    let receipt = store
        .register_asset_record(&owner, &intent(570), record)
        .unwrap();
    assert_eq!(
        take_materialization_derivation_probe(command),
        1,
        "arbitrary registration retains native root derive"
    );
    assert_eq!(
        state(&store.connection).unwrap()["record_count"],
        original_count
    );
    let committed = image(&store.connection);
    assert_eq!(
        store
            .register_asset_record(&owner, &intent(570), record)
            .unwrap(),
        receipt
    );
    assert_eq!(image(&store.connection), committed, "same intent replay");
    assert_eq!(cut(&store.connection), current + 1);
    assert_eq!(fs::read(store.root.path("format.json")).unwrap(), header);

    // Native same-intent replay still checks the existing root's own immutable
    // body/birth context AFTER handoff closure, before replay/write admission.
    let c = &store.connection;
    let before = image(c);
    c.execute_batch("SAVEPOINT handoff_existing_root").unwrap();
    assert_eq!(
        c.execute(
            "UPDATE records SET canonical_body=?1 WHERE record_id=?2",
            params![b"{}".as_slice(), record["record_id"].as_str().unwrap()]
        )
        .unwrap(),
        1
    );
    let fault_image = image(c);
    take_materialization_derivation_probe(command);
    let result =
        store.record_asset_materialization(&owner, &intent(514), binding, command, metadata);
    let count = take_materialization_derivation_probe(command);
    let refused_image = image(&store.connection);
    store
        .connection
        .execute_batch("ROLLBACK TO handoff_existing_root; RELEASE handoff_existing_root")
        .unwrap();
    assert_eq!(image(&store.connection), before);
    assert_eq!(
        result,
        Err(Error("CORRUPT_STORE")),
        "existing root body proof"
    );
    assert_eq!(count, 1, "existing-root native replay still prepares once");
    assert_eq!(
        refused_image, fault_image,
        "API refusal after ownership has NO ownership exception"
    );
    assert_eq!(fs::read(store.root.path("format.json")).unwrap(), header);
}
