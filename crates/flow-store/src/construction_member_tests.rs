//! Store-bound synthetic process fixture checks; public worker evidence is separate.
use super::*;

#[test]
#[ignore = "explicit fresh composed identity fixture; real retained history, no synthetic worker"]
fn semantic_identity_real_retained_history_boundary() {
    let case: Value = serde_json::from_slice(
        &std::fs::read(std::env::var("RF_IDENTITY_HISTORY_CASE").unwrap()).unwrap(),
    )
    .unwrap();
    let p = flow_model::profile::parse(
        &std::fs::read(case["profile"].as_str().unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let snapshot = Snapshot::open(Path::new(case["workspace"].as_str().unwrap()), &p).unwrap();
    // Header/ordinary reader admission succeeds independently before the exact
    // construction reader is asked to authenticate the successor descriptor.
    snapshot.summary().unwrap();
    let before = task_proposals::controls::image(&snapshot.connection);
    let operation = snapshot.read_operation().unwrap();
    let result = operation.finish(
        &snapshot.connection,
        read(
            &snapshot.connection,
            &p,
            case["construction"].as_str().unwrap(),
        )
        .map(|value| value.map(|_| ())),
    );
    if case["expected"] == "PASS" {
        assert_eq!(result, Ok(Some(())));
    } else {
        assert_eq!(result, Err(Error("UNSUPPORTED_STORE_CONTRACT")));
    }
    assert_eq!(
        task_proposals::controls::image(&snapshot.connection),
        before
    );
    println!(
        "IDENTITY_HISTORY exact native construction boundary {} tables unchanged",
        case["expected"]
    );
}

#[test]
#[ignore = "fresh genuine native history fixture; same-call identity and memo fallback"]
fn construction_definition_identity_cold_and_memo_fallback() {
    use flow_model::keyed_expansions::GenerationPlan;
    use std::{fs, path::PathBuf, time::Instant};
    let path = PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
    let p = flow_model::profile::parse(
        &fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let root = Root::open(&path, false).unwrap();
    let _owner = Owner::acquire(&root, false).unwrap();
    let _content = ContentGuard::shared(&root, false).unwrap();
    let descriptor = header(&root, &p).unwrap().unwrap();
    let c = sqlite::connect(&root.sqlite_path().unwrap(), &p, true, false).unwrap();
    sqlite::validate_schema(&c).unwrap();
    check_header(&c, &descriptor, &p).unwrap();
    let id: String = c.query_row("SELECT intent_id FROM constructions WHERE state='COMMITTED' ORDER BY last_sequence LIMIT 1", [], |row| row.get(0)).unwrap();
    let op = read_operation::Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
    let mut positive = None;
    let cold = read_for_workflow_initial_with_identity(
        &c,
        &p,
        &id,
        |_| panic!("committed fixture"),
        &mut positive,
    )
    .unwrap()
    .unwrap();
    assert!(positive.is_some());
    let shape = cold.optional_logical_shape().unwrap();
    let walked_shape = workflows::logical_bounds(
        &cold,
        None,
        cold.encoded_bytes().unwrap(),
        p.limits,
        &mut |_| Ok(()),
    )
    .unwrap();
    assert_eq!(shape, walked_shape);
    let raw = object!({"construction":null,"header":true});
    let logical_bytes =
        identity::canonical(&raw, p.limits).unwrap().len() - 4 + cold.encoded_bytes().unwrap();
    let mut old_shape_work = 0;
    let original = workflows::logical_bounds(
        &raw,
        Some(("construction", &cold)),
        logical_bytes,
        p.limits,
        &mut |n| {
            old_shape_work += n;
            Ok(())
        },
    )
    .unwrap();
    let mut new_shape_work = 0;
    assert_eq!(
        workflows::logical_bounds_construction(
            json::FieldRead::Value(&raw),
            &cold,
            logical_bytes,
            p.limits,
            &mut |n| {
                new_shape_work += n;
                Ok(())
            },
        )
        .unwrap(),
        original
    );
    assert_eq!(old_shape_work - new_shape_work, shape.nodes - 32);
    eprintln!(
        "CONSTRUCTION_SHAPE nodes={} depth={} old_work={old_shape_work} new_work={new_shape_work}",
        shape.nodes, shape.depth
    );
    let definition = &cold["definition"];
    let selected: Vec<_> = definition["payload"]["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|task| task["path"].as_str().unwrap())
        .collect();
    let mut old_work = 0;
    let old = GenerationPlan::new_with_meter(definition, &p, &selected, &mut |n| {
        old_work += n;
        Ok(())
    })
    .unwrap();
    let mut new_work = 0;
    let new = GenerationPlan::new_with_construction_identity(
        definition,
        &p,
        &selected,
        positive.as_ref(),
        &mut |n| {
            new_work += n;
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(old.cohorts().len(), new.cohorts().len());
    let encoded = identity::canonical(&definition["payload"], p.limits)
        .unwrap()
        .len();
    assert_eq!(encoded, 7607);
    assert_eq!(old_work - new_work, encoded - 320);
    eprintln!(
        "CONSTRUCTION_IDENTITY_HANDOFF encoded={encoded} old_model_work={old_work} typed_model_work={new_work}"
    );
    // Same owner from the memo is not a computation performed by this call.
    // Even a supplied old positive must be cleared on this ordinary hit.
    let memo =
        read_for_workflow_initial_with_identity(&c, &p, &id, |_| panic!("memo hit"), &mut positive)
            .unwrap()
            .unwrap();
    assert!(positive.is_none());
    assert_eq!(memo.optional_logical_shape(), Some(shape));
    assert!(std::sync::Arc::ptr_eq(
        &cold.shared_value(),
        &memo.shared_value()
    ));
    let mut fallback_work = 0;
    GenerationPlan::new_with_construction_identity(
        &memo["definition"],
        &p,
        &selected,
        positive.as_ref(),
        &mut |n| {
            fallback_work += n;
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(fallback_work, old_work);
    op.finish(&c, Ok(())).unwrap();

    // A qualified contextual owner is also not an identity executed by this
    // construction read. Exercise the real native context, not a fabricated memo.
    let workflow: String = c
        .query_row(
            "SELECT command_id FROM workflows ORDER BY intended_sequence DESC LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let op = read_operation::Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
    let initial = workflows::initial(&c, op.created_profile().unwrap(), &workflow)
        .unwrap()
        .unwrap();
    let guard = expansion_publication::enter_cohort_workflow(&c, &p, &root, &initial)
        .unwrap()
        .unwrap();
    let contextual_id = initial["construction"]["intent_id"].as_str().unwrap();
    let mut contextual_identity = None;
    let contextual = read_for_workflow_initial_with_identity(
        &c,
        &p,
        contextual_id,
        |_| panic!("contextual hit"),
        &mut contextual_identity,
    )
    .unwrap()
    .unwrap();
    assert!(contextual_identity.is_none());
    let borrowed = initial.construction_proof().unwrap();
    assert_eq!(contextual, *borrowed);
    assert!(contextual.optional_logical_shape().is_some());
    assert_eq!(
        contextual.optional_logical_shape(),
        borrowed.optional_logical_shape()
    );
    assert!(std::sync::Arc::ptr_eq(
        &contextual.shared_value(),
        &borrowed.shared_value()
    ));
    drop(guard);
    op.finish(&c, Ok(())).unwrap();
}

#[test]
fn construction_transaction_counts_one_full_and_three_compact_copies() {
    assert_eq!(commit_bytes(100, 10, 30, 5).unwrap(), 229);
    assert_eq!(
        commit_bytes(usize::MAX, 1, 0, 0),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(
        commit_bytes(0, usize::MAX, 0, 0),
        Err(Error("RESOURCE_LIMIT"))
    );
}

pub(crate) fn verify_fixture(store: &Store<'_>, outcome: &Value) {
    let c = &store.connection;
    let p = store.profile;
    let id = outcome["intent_id"].as_str().unwrap();
    let sequence = outcome["committed_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    let compact = compact_outcome(outcome).unwrap();
    let compact_bytes = canonical(&compact, p).unwrap();
    let full = canonical(outcome, p).unwrap();
    assert!(compact_bytes.len() < full.len());
    for sql in [
        "SELECT canonical_body FROM facts WHERE sequence=?1",
        "SELECT body FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND valid_from=?1 AND entity_key=(SELECT entity_id FROM facts WHERE sequence=?1)",
        "SELECT receipt_body FROM intents WHERE committed_sequence=?1 AND operation='commit_construction'",
    ] {
        let stored: Vec<u8> = c.query_row(sql, [sequence], |r| r.get(0)).unwrap();
        assert_eq!(stored, compact_bytes);
    }
    assert_eq!(read(c, p, id).unwrap().unwrap(), *outcome);
    assert_eq!(
        read_for_workflow_initial(c, p, id, |_| panic!(
            "committed read used pending continuation"
        ))
        .unwrap()
        .unwrap(),
        *outcome,
    );
    assert_eq!(read_for_persistence(c, p, id).unwrap().unwrap(), *outcome);
    let digest = outcome["request_digest"].as_str().unwrap();
    assert_eq!(lookup(c, id, digest, p).unwrap().unwrap(), *outcome);
    for (member, kind) in [
        ("definition", context_records::Kind::Definition),
        ("source_map", context_records::Kind::SourceMap),
    ] {
        let member_id = outcome[member]["record_id"].as_str().unwrap();
        assert_eq!(
            context_records::read(c, p, &store.stamp(), sequence, member_id, kind).unwrap(),
            outcome[member]
        );
        assert_eq!(
            context_records::read(c, p, &store.stamp(), sequence - 1, member_id, kind).unwrap_err(),
            Error("CONTEXT_NOT_AT_CUT")
        );
    }
    let before = state(c).unwrap();
    for sql in [
        "UPDATE read_projection_versions SET tombstone=1 WHERE entity_key=?1 AND valid_to IS NULL",
        "UPDATE read_projection_versions SET body=x'7b7d' WHERE entity_key=?1 AND valid_to IS NULL",
        "UPDATE read_projection_versions SET valid_to=valid_from+1 WHERE entity_key=?1 AND valid_to IS NULL",
        "UPDATE read_projection_versions SET valid_to=valid_to+1 WHERE entity_key=?1 AND valid_to IS NOT NULL",
        "UPDATE read_projection_versions SET projection_version='bad' WHERE entity_key=?1 AND valid_to IS NULL",
        "UPDATE facts SET canonical_body=x'7b7d' WHERE entity_id=?1 AND kind='CONSTRUCTION_COMMITTED'",
        "UPDATE intents SET receipt_body=x'7b7d' WHERE intent_id=?1",
        "UPDATE intents SET incarnation='incarnation:r128:00000000000000000000000000000000' WHERE intent_id=?1",
        "UPDATE constructions SET body=x'7b7d' WHERE intent_id=?1",
        "INSERT INTO read_projection_versions SELECT projection_name,projection_version,entity_key,1,valid_from,0,body,body_digest FROM read_projection_versions WHERE entity_key=?1 AND valid_to IS NULL",
    ] {
        c.execute_batch("SAVEPOINT construction_fault; PRAGMA defer_foreign_keys=ON;")
            .unwrap();
        assert_eq!(c.execute(sql, [id]).unwrap(), 1);
        assert_eq!(read(c, p, id).unwrap_err(), Error("CORRUPT_STORE"), "{sql}");
        assert_eq!(
            lookup(c, id, digest, p).unwrap_err(),
            Error("CORRUPT_STORE"),
            "{sql}"
        );
        c.execute_batch("ROLLBACK TO construction_fault; RELEASE construction_fault;")
            .unwrap();
        assert_eq!(read(c, p, id).unwrap().unwrap(), *outcome);
        assert_eq!(state(c).unwrap(), before);
    }
    for mutation in ["version", "null", "missing", "extra", "mixed", "domain"] {
        let mut invalid = compact.clone();
        match mutation {
            "version" => invalid["members"]["format"] = 2.into(),
            "null" => invalid["members"] = Value::Null,
            "missing" => {
                invalid["members"]
                    .as_object_mut()
                    .unwrap()
                    .remove("definition");
            }
            "extra" => invalid["members"]["extra"] = true.into(),
            "mixed" => invalid["definition"] = outcome["definition"].clone(),
            "domain" => {
                invalid["members"]["definition"] = outcome["source_map"]["record_id"].clone()
            }
            _ => unreachable!(),
        }
        let bytes = canonical(&invalid, p).unwrap();
        let hash = identity::blob_digest(&bytes);
        c.execute_batch("SAVEPOINT construction_grammar;").unwrap();
        c.execute(
            "UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE sequence=?1",
            params![sequence, bytes, hash],
        )
        .unwrap();
        c.execute("UPDATE read_projection_versions SET body=?2,body_digest=?3 WHERE entity_key=?1 AND valid_to IS NULL",params![id,bytes,hash]).unwrap();
        c.execute(
            "UPDATE intents SET receipt_body=?2,receipt_digest=?3 WHERE intent_id=?1",
            params![id, bytes, hash],
        )
        .unwrap();
        assert_eq!(
            read(c, p, id).unwrap_err(),
            Error("CORRUPT_STORE"),
            "{mutation}"
        );
        assert!(lookup(c, id, digest, p).is_err());
        c.execute_batch("ROLLBACK TO construction_grammar; RELEASE construction_grammar;")
            .unwrap();
    }
    for fault in ["member-payload", "future-birth", "configuration-null"] {
        c.execute_batch("SAVEPOINT construction_member; PRAGMA defer_foreign_keys=ON;")
            .unwrap();
        if fault == "member-payload" || fault == "configuration-null" {
            let mut changed = outcome.clone();
            if fault == "member-payload" {
                changed["definition"]["payload"]["dag_id"] = "changed".into();
            } else {
                changed["configuration_resolutions"] = Value::Null;
            }
            let bytes = canonical(&changed, p).unwrap();
            c.execute(
                "UPDATE constructions SET body=?2,body_digest=?3 WHERE intent_id=?1",
                params![id, bytes, identity::blob_digest(&bytes)],
            )
            .unwrap();
            if fault == "configuration-null" {
                let compact = compact_outcome(&changed).unwrap();
                let bytes = canonical(&compact, p).unwrap();
                let hash = identity::blob_digest(&bytes);
                c.execute(
                    "UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE sequence=?1",
                    params![sequence, bytes, hash],
                )
                .unwrap();
                c.execute("UPDATE read_projection_versions SET body=?2,body_digest=?3 WHERE entity_key=?1 AND valid_to IS NULL",params![id,bytes,hash]).unwrap();
                c.execute(
                    "UPDATE intents SET receipt_body=?2,receipt_digest=?3 WHERE intent_id=?1",
                    params![id, bytes, hash],
                )
                .unwrap();
            }
        } else {
            c.execute(
                "UPDATE records SET created_sequence=?2 WHERE record_id=?1",
                params![outcome["definition"]["record_id"].as_str(), sequence + 1],
            )
            .unwrap();
        }
        let parses = OWNED_BODY_PARSES.with(|count| count.get());
        assert!(read(c, p, id).is_err(), "{fault}");
        assert_eq!(
            OWNED_BODY_PARSES.with(|count| count.get()) - parses,
            usize::from(fault != "configuration-null"),
            "{fault}: CFG refusal must precede the owned continuation",
        );
        assert!(lookup(c, id, digest, p).is_err(), "{fault}");
        c.execute_batch("ROLLBACK TO construction_member; RELEASE construction_member;")
            .unwrap();
    }
    // Exact earlier generic-shape size, not a smaller native success fixture.
    // Only bytes are built; no generic Value tree is constructed.
    let chain = format!("{}0{}", r#"{"":"#.repeat(60), "}".repeat(60));
    let oversized_shape = format!(r#"{{"payload":[{}]}}"#, vec![chain; 1_800].join(","));
    assert_eq!(oversized_shape.len(), 543_613);
    c.execute_batch("SAVEPOINT construction_raw_state;")
        .unwrap();
    c.execute(
        "UPDATE constructions SET body=?2,body_digest=?3 WHERE intent_id=?1",
        params![
            id,
            oversized_shape.as_bytes(),
            identity::blob_digest(oversized_shape.as_bytes())
        ],
    )
    .unwrap();
    let parses = OWNED_BODY_PARSES.with(|count| count.get());
    assert_eq!(read(c, p, id).unwrap_err(), Error("CORRUPT_STORE"));
    assert_eq!(
        read_for_persistence(c, p, id).unwrap_err(),
        Error("CORRUPT_STORE")
    );
    assert_eq!(OWNED_BODY_PARSES.with(|count| count.get()), parses);
    c.execute_batch("ROLLBACK TO construction_raw_state; RELEASE construction_raw_state;")
        .unwrap();
    assert_eq!(read(c, p, id).unwrap().unwrap(), *outcome);
    assert_eq!(state(c).unwrap(), before);
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now()).unwrap();
    let shared = read(c, p, id).unwrap().unwrap();
    let remaining = read_operation::remaining_work(c);
    assert_eq!(shared.into_owned(c).unwrap(), *outcome);
    assert_eq!(
        remaining - read_operation::remaining_work(c),
        full.len() + 1
    );
    operation.finish(c, Ok(())).unwrap();
    assert_eq!(state(c).unwrap(), before);
}
