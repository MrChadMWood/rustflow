//! Independent owned-semantics oracles for the borrowed file proof consumers.
use super::*;

fn limits() -> flow_model::Limits {
    flow_model::Limits {
        bytes: 1_048_576,
        nodes: 200_000,
        depth: 64,
        integer_digits: 64,
    }
}

fn profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/storage-linux.json"),
        true,
    )
    .unwrap()
}

// Deliberately retain the old Value operations and error order rather than
// calling the new kernels to derive expected outcomes.
fn original_result(
    connection: &Connection,
    profile: &OperationalProfile,
    result: &Value,
    cut: i64,
) -> Result<(), Error> {
    let count = flow_model::worker::unsigned(
        result["payload"]["byte_count"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )?;
    if task_output::file_result(
        result["payload"]["blob_digest"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
        count,
        profile.limits,
    )? != *result
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let id = result["record_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
    let (length, birth): (i64, i64) = connection
        .query_row(
            "SELECT length(canonical_body),created_sequence FROM records WHERE record_id=?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(db_error)?;
    if length < 0 || length as u64 > profile.limits.bytes as u64 || birth > cut {
        return Err(Error("CORRUPT_STORE"));
    }
    let first: i64 = connection
        .query_row(
            "SELECT min(sequence) FROM facts WHERE entity_id=?1 AND kind='BLOB_AVAILABLE_VERIFIED'",
            [id],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    let bytes = canonical(result, profile)?;
    let valid:bool=connection.query_row("SELECT domain='result' AND format_major=1 AND canonical_body=?2 AND body_digest=?3 FROM records WHERE record_id=?1",
        params![id,bytes,identity::blob_digest(&bytes)],|r|r.get(0)).map_err(db_error)?;
    if !valid
        || first != birth
        || file_outputs::read_fact(connection, profile, birth, "BLOB_AVAILABLE_VERIFIED", id)?
            != original_availability(result)
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

fn original_availability(result: &Value) -> Value {
    object!({"result_id":result["record_id"],"blob_digest":result["payload"]["blob_digest"],"byte_count":result["payload"]["byte_count"],"status":"AVAILABLE_VERIFIED"})
}

fn original_available(
    c: &Connection,
    p: &OperationalProfile,
    sequence: i64,
    result: &Value,
) -> Result<(), Error> {
    if file_outputs::read_fact(
        c,
        p,
        sequence,
        "BLOB_AVAILABLE_VERIFIED",
        result["record_id"].as_str().ok_or(Error("CORRUPT_STORE"))?,
    )? != original_availability(result)
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

fn original_stage(
    c: &Connection,
    p: &OperationalProfile,
    admission: &Value,
    result: &Value,
    completion: i64,
) -> Result<(), Error> {
    let count = flow_model::worker::unsigned(
        result["payload"]["byte_count"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )
    .map_err(|_| Error("CORRUPT_STORE"))?;
    if count
        > task_output::file_limit(
            &admission["context"]["declared_outputs"],
            &admission["resources"],
        )?
        .ok_or(Error("CORRUPT_STORE"))?
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let launch = launch::read_body(
        c,
        p,
        admission["launch_intent_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )?;
    let registration = stage_registration::load_slot_from_admission_view(
        c,
        p,
        &launch,
        "file",
        completion,
        JsonRead::Value(admission),
    )?
    .ok_or(Error("CORRUPT_STORE"))?;
    if flow_model::worker::unsigned(
        registration["committed_sequence"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )? >= flow_model::worker::unsigned(
        launch["committed_sequence"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )? {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

fn compare_result(c: &Connection, p: &OperationalProfile, result: &Value, cut: i64) {
    let expected = original_result(c, p, result, cut);
    let raw = identity::canonical(result, limits()).unwrap();
    assert_eq!(verify_result(c, p, result, cut), expected);
    for candidate in [
        FieldRead::Value(result),
        FieldRead::canonical(&raw, limits()).unwrap(),
    ] {
        let actual = verify_result_candidate(c, p, candidate, cut);
        assert_eq!(actual.as_ref().map(|_| ()).map_err(|e| *e), expected);
        if let Ok(native) = actual {
            assert_eq!(native, *result);
        }
    }
}

fn compare_available(c: &Connection, p: &OperationalProfile, sequence: i64, result: &Value) {
    let expected = original_available(c, p, sequence, result);
    let raw = identity::canonical(result, limits()).unwrap();
    for candidate in [
        FieldRead::Value(result),
        FieldRead::canonical(&raw, limits()).unwrap(),
    ] {
        assert_eq!(
            verify_availability_candidate(c, p, sequence, candidate),
            expected
        );
    }
}

// A real initialized workspace, native factory, record writer and fact writer.
// This is file-record proof coverage, not a fabricated task/stage authority.
fn with_file_proof(consume: impl FnOnce(&Store<'_>, &Value, i64)) {
    let p = profile();
    // A private root: the package directory is shared source, read by other checks.
    let scratch = crate::test_scratch::Scratch::new("native-slot-files");
    let path = scratch.path().join("workspace");
    initialize(&path, "command:r128:00000000000000000000000000000041", &p).unwrap();
    {
        let store = Store::open(&path, &p).unwrap();
        let sequence: i64 = store
            .connection
            .query_row(
                "SELECT last_sequence+1 FROM workspace_header WHERE singleton=1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let result =
            task_output::file_result(&identity::blob_digest(b"native file"), 11, p.limits).unwrap();
        let id = result["record_id"].as_str().unwrap();
        fact(
            &store.connection,
            sequence,
            &store.stamp,
            id,
            "BLOB_AVAILABLE_VERIFIED",
            &original_availability(&result),
            &p,
        )
        .unwrap();
        assert!(insert_record(&store.connection, id, "result", &result, sequence, &p).unwrap());
        store
            .connection
            .execute(
                "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1",
                [sequence],
            )
            .unwrap();
        consume(&store, &result, sequence);
    }
}

fn replace_fact(c: &Connection, p: &OperationalProfile, sequence: i64, body: &Value) {
    let bytes = canonical(body, p).unwrap();
    c.execute(
        "UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE sequence=?1",
        params![sequence, bytes, identity::blob_digest(&bytes)],
    )
    .unwrap();
}

#[test]
fn native_file_record_and_birth_availability_full_closure() {
    with_file_proof(|store, result, sequence| {
        let c = &store.connection;
        let p = store.profile;
        assert_eq!(original_result(c, p, result, sequence), Ok(()));
        compare_result(c, p, result, sequence);
        compare_available(c, p, sequence, result);
        compare_result(c, p, result, sequence - 1);
        let expected = original_availability(result);
        let mut variants = Vec::new();
        for name in ["result_id", "blob_digest", "byte_count", "status"] {
            let mut missing = expected.clone();
            missing.as_object_mut().unwrap().remove(name);
            variants.push(missing);
            let mut null = expected.clone();
            null[name] = Value::Null;
            variants.push(null);
        }
        let mut extra = expected.clone();
        extra["wide"] = object!(vec![Value::Null; 4096]);
        variants.push(extra);
        let mut metadata = expected.clone();
        metadata["owner_generation"] = store.stamp.generation.to_string().into();
        metadata["incarnation"] = store.stamp.incarnation.clone().into();
        variants.push(metadata);
        for body in variants {
            replace_fact(c, p, sequence, &body);
            // Both independent lookups must reject extra keys, even when native
            // metadata itself is perfectly valid and every expected field fits.
            assert_eq!(
                original_available(c, p, sequence, result),
                Err(Error("CORRUPT_STORE"))
            );
            compare_available(c, p, sequence, result);
            compare_result(c, p, result, sequence);
        }
        replace_fact(c, p, sequence, &expected);
        let mut tiny = profile();
        tiny.limits.bytes = 32;
        tiny.limits.nodes = 4;
        compare_available(c, &tiny, sequence, result);
        // Original record-domain and birth/cut checks still precede birth fact.
        c.execute(
            "UPDATE records SET domain='definition' WHERE record_id=?1",
            [result["record_id"].as_str().unwrap()],
        )
        .unwrap();
        file_outputs::take_fact_parse_count();
        compare_result(c, p, result, sequence);
        assert_eq!(file_outputs::take_fact_parse_count(), 0);
    });
}

#[test]
fn first_availability_short_circuits_the_independent_birth_fact_read() {
    with_file_proof(|store, result, sequence| {
        let c = &store.connection;
        let p = store.profile;
        let id = result["record_id"].as_str().unwrap();
        let birth = sequence + 1;
        let mut wide = original_availability(result);
        wide["wide"] = object!(vec![Value::Null; 4096]);
        fact(
            c,
            birth,
            &store.stamp,
            id,
            "BLOB_AVAILABLE_VERIFIED",
            &wide,
            p,
        )
        .unwrap();
        c.execute(
            "UPDATE records SET created_sequence=?2 WHERE record_id=?1",
            params![id, birth],
        )
        .unwrap();
        file_outputs::take_fact_parse_count();
        compare_result(c, p, result, birth);
        assert_eq!(file_outputs::take_fact_parse_count(), 0);
    });
}

#[test]
fn indexed_availability_nulls_and_wide_candidate_fields_stay_untyped() {
    with_file_proof(|store, native, sequence| {
        let c = &store.connection;
        let p = store.profile;
        let id = native["record_id"].clone();
        for payload in [
            object!({}),
            Value::Null,
            object!([]),
            object!({"blob_digest":null,"byte_count":null}),
            object!({"blob_digest":{"wide":vec![Value::Null;4096]},"byte_count":[]}),
        ] {
            let result = object!({"record_id":id,"payload":payload});
            replace_fact(c, p, sequence, &original_availability(&result));
            assert_eq!(original_available(c, p, sequence, &result), Ok(()));
            compare_available(c, p, sequence, &result);
            // Matching malformed native facts are not factory/record authority.
            compare_result(c, p, &result, sequence);
        }
        for result in [
            Value::Null,
            object!([]),
            object!({}),
            object!({"record_id":null}),
        ] {
            compare_available(c, p, sequence, &result);
        }
        // Missing fact SQL wins over a malformed payload comparison; required
        // record_id string remains earlier than the fact lookup itself.
        let missing = sequence + 100;
        let wide = object!({"record_id":id,"payload":{"blob_digest":vec![Value::Null;4096]}});
        // QueryReturnedNoRows deliberately maps to Corrupt in this store. The
        // category alone therefore cannot prove query-before-comparison order.
        assert_eq!(
            original_available(c, p, missing, &wide),
            Err(Error("CORRUPT_STORE"))
        );
        compare_available(c, p, missing, &wide);
        use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        let queries = Arc::new(AtomicUsize::new(0));
        let observed = queries.clone();
        c.authorizer(Some(move |context: AuthContext<'_>| {
            if matches!(
                context.action,
                AuthAction::Read {
                    table_name: "facts",
                    column_name: "canonical_body",
                    ..
                }
            ) {
                observed.fetch_add(1, Ordering::Relaxed);
                Authorization::Deny
            } else {
                Authorization::Allow
            }
        }))
        .unwrap();
        // An actual denied fact lookup has its distinct original STORAGE_IO;
        // malformed payload comparison must not overtake that named native gate.
        assert_eq!(
            original_available(c, p, missing, &wide),
            Err(Error("STORAGE_IO"))
        );
        compare_available(c, p, missing, &wide);
        assert!(queries.load(Ordering::Relaxed) > 0);
        let before = queries.load(Ordering::Relaxed);
        compare_available(c, p, missing, &Value::Null);
        assert_eq!(queries.load(Ordering::Relaxed), before);
        c.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
            .unwrap();
    });
}

#[test]
fn file_factory_errors_precede_record_faults_and_use_current_limits() {
    with_file_proof(|store, native, sequence| {
        let c = &store.connection;
        let p = store.profile;
        c.execute(
            "DELETE FROM records WHERE record_id=?1",
            [native["record_id"].as_str().unwrap()],
        )
        .unwrap();
        for count in [
            Value::Null,
            object!([]),
            object!("01"),
            object!("-1"),
            object!("18446744073709551616"),
        ] {
            let mut result = native.clone();
            result["payload"]["byte_count"] = count;
            result["wide"] = object!(vec![Value::Null; 4096]);
            compare_result(c, p, &result, sequence);
        }
        for digest in [Value::Null, object!([]), object!("bad-digest")] {
            let mut result = native.clone();
            result["payload"]["blob_digest"] = digest;
            result["wide"] = object!(vec![Value::Null; 4096]);
            compare_result(c, p, &result, sequence);
        }
        let mut extra = native.clone();
        extra["wide"] = object!(vec![Value::Null; 4096]);
        assert_eq!(
            original_result(c, p, &extra, sequence),
            Err(Error("CORRUPT_STORE"))
        );
        compare_result(c, p, &extra, sequence);
        let mut tiny = profile();
        tiny.limits.bytes = 32;
        tiny.limits.nodes = 4;
        compare_result(c, &tiny, native, sequence);
        compare_result(c, &tiny, &extra, sequence);
    });
}

#[test]
fn stage_count_contract_launch_registration_order_is_owned_semantics() {
    let p = profile();
    // A private root: the package directory is shared source, read by other checks.
    let scratch = crate::test_scratch::Scratch::new("native-slot-stage");
    let path = scratch.path().join("workspace");
    initialize(&path, "command:r128:00000000000000000000000000000051", &p).unwrap();
    {
        let mut store = Store::open(&path, &p).unwrap();
        let launch = store
            .begin_launch(
                "command:r128:00000000000000000000000000000052",
                &object!({"argv":["/bin/true"]}),
            )
            .unwrap();
        let contract = object!([{"name":"file","optional":false,"codec":"file","codec_version":"1","schema_id":null,"managed":true}]);
        let admission = object!({"launch_intent_id":launch.id(),"context":{"declared_outputs":contract},"resources":{"staging_bytes":"64"}});
        let mut missing_launch = admission.clone();
        missing_launch["launch_intent_id"] = "command:r128:00000000000000000000000000000053".into();
        let mut wrong_contract = missing_launch.clone();
        wrong_contract["context"]["declared_outputs"] = Value::Null;
        for result in [
            Value::Null,
            object!([]),
            object!({"payload":{"byte_count":null}}),
            object!({"payload":{"byte_count":"01"}}),
            object!({"payload":{"byte_count":"65"}}),
            object!({"payload":{"byte_count":"1","blob_digest":[]},"wide":vec![Value::Null;4096]}),
        ] {
            let raw = identity::canonical(&result, limits()).unwrap();
            for admission in [&admission, &missing_launch, &wrong_contract] {
                let expected = original_stage(&store.connection, &p, admission, &result, i64::MAX);
                let admission_raw = identity::canonical(admission, limits()).unwrap();
                for admission_view in [
                    JsonRead::Value(admission),
                    JsonRead::Canonical {
                        raw: &admission_raw,
                        limits: limits(),
                    },
                ] {
                    for result_view in [
                        FieldRead::Value(&result),
                        FieldRead::canonical(&raw, limits()).unwrap(),
                    ] {
                        assert_eq!(
                            verify_stage_candidate_view(
                                &store.connection,
                                &p,
                                admission_view,
                                "file",
                                result_view,
                                i64::MAX
                            ),
                            expected
                        );
                    }
                }
                assert_eq!(
                    verify_stage_candidate_view(
                        &store.connection,
                        &p,
                        JsonRead::Value(admission),
                        "file",
                        FieldRead::Value(&result),
                        i64::MAX
                    ),
                    expected
                );
            }
        }
        // A malformed digest/wide extra must not trigger factory validation
        // before the real launch / missing-registration gates.
        let result =
            object!({"payload":{"byte_count":"1","blob_digest":[]},"wide":vec![Value::Null;4096]});
        assert_eq!(
            original_stage(&store.connection, &p, &admission, &result, i64::MAX),
            Err(Error("CORRUPT_STORE"))
        );
        let launch_error = launch::read_body(
            &store.connection,
            &p,
            missing_launch["launch_intent_id"].as_str().unwrap(),
        )
        .unwrap_err();
        assert_eq!(
            original_stage(&store.connection, &p, &missing_launch, &result, i64::MAX),
            Err(launch_error)
        );
    }
}
