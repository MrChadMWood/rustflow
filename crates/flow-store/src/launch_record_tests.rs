//! A real terminal receipt: bounded join, one owned body, and unchanged proofs.
use super::*;
use crate::test_scratch::Scratch;
use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf, time::Instant};

// Complete-body positives use the genuine parent SOURCE wrappers, not a test
// assembler that supplies invented origin approval to the private parts.
fn load(c: &Connection, id: &str, p: &OperationalProfile) -> Result<StoredLaunch, Error> {
    super::super::load(c, id, p)
}

fn at_cut(
    c: &Connection,
    id: &str,
    p: &OperationalProfile,
    cut: i64,
) -> Result<StoredLaunch, Error> {
    super::super::load_at_cut(c, id, p, cut)
}

#[test]
fn fixed_parts_match_original_value_validation_before_source_comparison() {
    let (_scratch, p, path, id) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let stored = load(&reader.connection, &id, &p).unwrap();
    let mut cases = vec![stored.body.clone(), Value::Null, object!([])];
    for origin in [
        Value::Null,
        object!([]),
        object!({"unselected":{"deep":[{},{}]}}),
    ] {
        let mut candidate = stored.body.clone();
        candidate["source_invocation_origin"] = origin;
        cases.push(candidate);
    }
    for (field, value) in [
        ("admission_command_id", Value::Null),
        ("process", object!({"pid":[],"extra":{}})),
        (
            "observed_exit",
            object!({"process":null,"exit_code":0,"signal":null}),
        ),
        ("owner_generation", object!(1)),
    ] {
        let mut candidate = stored.body.clone();
        candidate[field] = value;
        cases.push(candidate);
    }
    for number in ["18446744073709551615", "18446744073709551616", "01"] {
        let mut candidate = stored.body.clone();
        candidate["process"]["pid"] = number.into();
        candidate["observed_exit"]["process"]["pid"] = number.into();
        cases.push(candidate);
    }
    let mut large = stored.body.clone();
    large["process"]["boot_id"] = "x".repeat(8192).into();
    large["observed_exit"]["process"] = large["process"].clone();
    cases.push(large);
    for field in ["exit_code", "signal"] {
        for value in [
            Value::Null,
            object!(-2147483648_i64),
            object!(2147483647_i64),
            object!(-2147483649_i64),
            object!(2147483648_i64),
        ] {
            let mut candidate = stored.body.clone();
            candidate["observed_exit"][field] = value;
            cases.push(candidate);
        }
        let mut candidate = stored.body.clone();
        candidate["observed_exit"]
            .as_object_mut()
            .unwrap()
            .remove(field);
        cases.push(candidate);
    }
    let mut raw_cases = Vec::new();
    for candidate in cases {
        let canonical = identity::canonical(&candidate, p.limits).unwrap();
        raw_cases.extend([
            canonical.clone(),
            [b" ".as_slice(), canonical.as_slice()].concat(),
        ]);
    }
    let canonical = identity::canonical(&stored.body, p.limits).unwrap();
    raw_cases.push([canonical.as_slice(), b" null"].concat());
    for origin in [
        "{\"duplicate\":0,\"duplicate\":1}".to_owned(),
        format!("{}0{}", "[".repeat(65), "]".repeat(65)),
        format!("[{}0]", "0,".repeat(100_001)),
    ] {
        let mut raw = canonical[..canonical.len() - 1].to_vec();
        raw.extend_from_slice(b",\"source_invocation_origin\":");
        raw.extend_from_slice(origin.as_bytes());
        raw.push(b'}');
        assert!(raw.len() <= p.limits.bytes);
        assert!(json::parse(&raw, p.limits).is_err());
        raw_cases.push(raw);
    }
    for raw in raw_cases {
        // Independent original parser/Value validator. This is DATA parity,
        // not a fabricated SOURCE approval or a native process positive.
        let expected = json::parse(&raw, p.limits)
            .map_err(|_| Error("CORRUPT_STORE"))
            .and_then(|body| {
                if body["launch_id"] != id {
                    return Err(Error("CORRUPT_STORE"));
                }
                validate_body(
                    &StoredLaunch {
                        owner: stored.owner.clone(),
                        request_digest: stored.request_digest.clone(),
                        state: stored.state.clone(),
                        sequence: stored.sequence,
                        body,
                    },
                    &raw,
                    &p,
                )
            });
        let actual = read_body::Observed::inspect(&raw, p.limits).and_then(|body| {
            if !body.matches_id(&id) {
                return Err(Error("CORRUPT_STORE"));
            }
            body.validate(
                &stored.owner,
                &stored.request_digest,
                &stored.state,
                stored.sequence,
                &raw,
                &p,
            )
            .map(|_| ())
        });
        assert_eq!(actual, expected);
    }
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn origin_observations_compare_data_without_materializing_unknown_containers() {
    let (_scratch, p, path, id) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let stored = load(&reader.connection, &id, &p).unwrap();
    let expected = object!({"kind":"SOURCE_INVOCATION_MEMBER:1","source_command_id":"command", "role":"launch",
        "committed_sequence":"1","digest":"digest"});
    for origin in [
        Value::Null,
        expected.clone(),
        object!([]),
        object!({"a":[{},{}]}),
        object!("text"),
    ] {
        let mut body = stored.body.clone();
        body["source_invocation_origin"] = origin.clone();
        let bytes = canonical(&body, &p).unwrap();
        let parts = read_body::Observed::inspect(&bytes, p.limits)
            .unwrap()
            .validate(
                &stored.owner,
                &stored.request_digest,
                &stored.state,
                stored.sequence,
                &bytes,
                &p,
            )
            .unwrap();
        assert!(parts.origin_present());
        assert_eq!(parts.origin_matches(&expected), origin == expected);
        assert_eq!(parts.origin_matches(&Value::Null), origin.is_null());
        // Never assemble this purely synthetic reference into a StoredLaunch.
    }
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

fn fixture() -> (Scratch, OperationalProfile, PathBuf, String) {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let input = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/store/workflow-members-one-reuse-meter-v3");
    let manifest: Value =
        serde_json::from_slice(&fs::read(input.join("manifest.json")).unwrap()).unwrap();
    let scratch = Scratch::new("launch-join");
    let parent = scratch.path();
    let path = parent.join(format!("launch-join-{}", event_id("command").unwrap()));
    fs::create_dir(&path).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
    for (name, metadata) in manifest["files"].as_object().unwrap() {
        assert!(!name.contains('/') && !name.contains(".."));
        let bytes = fs::read(input.join(name)).unwrap();
        assert_eq!(
            identity::blob_digest(&bytes),
            format!("sha256:{}", metadata["sha256"].as_str().unwrap())
        );
        assert_eq!(bytes.len() as u64, metadata["size_bytes"].as_u64().unwrap());
        fs::write(path.join(name), bytes).unwrap();
        fs::set_permissions(path.join(name), fs::Permissions::from_mode(0o600)).unwrap();
    }
    let reader = Snapshot::open(&path, &p).unwrap();
    let id = reader.connection.query_row("SELECT launch_id FROM launches WHERE state='QUIESCENT' ORDER BY last_sequence DESC LIMIT 1", [], |r| r.get(0)).unwrap();
    drop(reader);
    (scratch, p, path, id)
}

fn exported() -> usize {
    EXPORTED_BODY_BYTES.with(std::cell::Cell::take)
}

#[test]
fn joined_metadata_must_not_preempt_body_length_mismatch() {
    let (_scratch, p, path, id) = fixture();
    let mut reader = Snapshot::open(&path, &p).unwrap();
    reader.connection = Connection::open(path.join("metadata.sqlite")).unwrap();
    reader
        .connection
        .execute_batch("SAVEPOINT length_priority")
        .unwrap();
    reader
        .connection
        .execute("UPDATE launches SET body=x'00' WHERE launch_id=?1", [&id])
        .unwrap();
    // Measure the original first query, not an enlarged allowance or a native
    // authority substitute. Its mismatch must remain observable at this bound.
    let original = || -> Result<(), Error> {
        let (body, fact, scalar): (i64, i64, i64) = reader.connection.query_row(
            "SELECT length(l.body),length(f.canonical_body),max(length(CAST(l.intent_id AS BLOB)),length(CAST(l.request_digest AS BLOB)),length(CAST(l.incarnation AS BLOB)),length(CAST(l.state AS BLOB)),length(CAST(l.body_digest AS BLOB)),length(CAST(f.body_digest AS BLOB)),length(CAST(f.entity_id AS BLOB)),length(CAST(f.kind AS BLOB)),length(CAST(f.incarnation AS BLOB))) FROM launches l JOIN facts f ON f.sequence=l.last_sequence WHERE l.launch_id=?1",
            [&id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        ).map_err(db_error)?;
        assert!(body >= 0 && fact >= 0 && scalar <= 256);
        assert!(body as usize <= p.limits.bytes && fact as usize <= p.limits.bytes);
        assert_ne!(body, fact);
        Err(Error("CORRUPT_STORE"))
    };
    let operation =
        read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
    let start = read_operation::remaining_work(&reader.connection);
    let result = original();
    let work = start - read_operation::remaining_work(&reader.connection);
    assert_eq!(
        operation.finish(&reader.connection, result),
        Err(Error("CORRUPT_STORE"))
    );
    let operation =
        read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
    let start = read_operation::remaining_work(&reader.connection);
    read_operation::step(&reader.connection, start - work).unwrap();
    let result = load(&reader.connection, &id, &p).map(|_| ());
    let result = operation.finish(&reader.connection, result);
    eprintln!("JOINED_METADATA original_first_query_work={work} result={result:?}");
    reader
        .connection
        .execute_batch("ROLLBACK TO length_priority; RELEASE length_priority")
        .unwrap();
    drop(reader);
    fs::remove_dir_all(path).unwrap();
    assert_eq!(result, Err(Error("CORRUPT_STORE")));
}

fn json_string_storage(value: &Value) -> (usize, usize, usize) {
    // Observable String capacities only, excluding container/node allocations,
    // allocator overhead and traffic. This is not a heap-size estimator.
    let mut nodes = 1;
    let mut strings = 0;
    let mut keys = 0;
    match value {
        Value::String(text) => strings = text.capacity(),
        Value::Array(values) => {
            for child in values {
                let (child_nodes, child_strings, child_keys) = json_string_storage(child);
                nodes += child_nodes;
                strings += child_strings;
                keys += child_keys;
            }
        }
        Value::Object(fields) => {
            for (key, child) in fields {
                let (child_nodes, child_strings, child_keys) = json_string_storage(child);
                nodes += child_nodes;
                strings += child_strings;
                keys += key.capacity() + child_keys;
            }
        }
        _ => (),
    }
    (nodes, strings, keys)
}

#[test]
#[ignore = "exploratory synthetic body-size scaling, not execution or charge/profile calibration"]
fn diagnose_launch_authentication_body_size_scaling() {
    let (_scratch, p, path, id) = fixture();
    let mut reader = Snapshot::open(&path, &p).unwrap();
    reader.connection = Connection::open(path.join("metadata.sqlite")).unwrap();
    let original: Vec<u8> = reader
        .connection
        .query_row(
            "SELECT body FROM launches WHERE launch_id=?1",
            [&id],
            |row| row.get(0),
        )
        .unwrap();
    let original_body: Value = serde_json::from_slice(&original).unwrap();
    let sequence: i64 = reader
        .connection
        .query_row(
            "SELECT last_sequence FROM launches WHERE launch_id=?1",
            [&id],
            |row| row.get(0),
        )
        .unwrap();
    let before = state(&reader.connection).unwrap();
    let out = path.parent().unwrap().join(format!(
        "launch-authentication-scaling-{}",
        event_id("command").unwrap()
    ));
    fs::create_dir(&out).unwrap();
    fs::set_permissions(&out, fs::Permissions::from_mode(0o700)).unwrap();
    eprintln!("launch_authentication_scaling_directory={}", out.display());
    reader
        .connection
        .backup(rusqlite::MAIN_DB, out.join("input-metadata.sqlite"), None)
        .unwrap();
    let mut cases = Vec::new();
    for padding in [0, 512, 4096, 16384] {
        let mut body = original_body.clone();
        if padding != 0 {
            // Matching synthetic process identities exercise the loader shape;
            // no claim that a kernel supplied these oversized identities.
            body["process"]["boot_id"] = "b".repeat(padding).into();
            body["observed_exit"]["process"] = body["process"].clone();
        }
        let wire = canonical(&body, &p).unwrap();
        let digest = identity::blob_digest(&wire);
        reader
            .connection
            .execute_batch("SAVEPOINT authentication_scale")
            .unwrap();
        reader
            .connection
            .execute(
                "UPDATE launches SET body=?2,body_digest=?3 WHERE launch_id=?1",
                params![id, wire, digest],
            )
            .unwrap();
        reader
            .connection
            .execute(
                "UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE sequence=?1",
                params![sequence, wire, digest],
            )
            .unwrap();
        let writes = reader.connection.total_changes();
        let io_before = fs::read_to_string("/proc/self/io").unwrap();
        let status_before = fs::read_to_string("/proc/self/status").unwrap();
        let mut samples = Vec::new();
        let mut native_string_storage = None;
        for _ in 0..8 {
            let operation =
                read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
            let budget = read_operation::remaining_work(&reader.connection);
            exported();
            let started = Instant::now();
            let loaded = load(&reader.connection, &id, &p);
            let load_ns = started.elapsed().as_nanos();
            let work = budget - read_operation::remaining_work(&reader.connection);
            let loaded = operation.finish(&reader.connection, loaded).unwrap();
            let storage = json_string_storage(&loaded.body);
            if let Some(previous) = native_string_storage {
                assert_eq!(storage, previous);
            }
            native_string_storage = Some(storage);
            assert_eq!(loaded.body, body);
            assert_eq!(exported(), wire.len());
            let started = Instant::now();
            let hashed = identity::blob_digest(&wire);
            let hash_ns = started.elapsed().as_nanos();
            assert_eq!(hashed, digest);
            let started = Instant::now();
            let parsed = json::parse(&wire, p.limits).unwrap();
            let parse_ns = started.elapsed().as_nanos();
            let candidate = StoredLaunch {
                owner: loaded.owner.clone(),
                request_digest: loaded.request_digest.clone(),
                state: loaded.state.clone(),
                sequence: loaded.sequence,
                body: parsed,
            };
            let started = Instant::now();
            let encoded = canonical(&candidate.body, &p).unwrap();
            let canonical_ns = started.elapsed().as_nanos();
            let canonical_capacity = encoded.capacity();
            assert_eq!(encoded, wire);
            drop(encoded);
            let started = Instant::now();
            validate_body(&candidate, &wire, &p).unwrap();
            let validate_ns = started.elapsed().as_nanos();
            samples.push(
                object!({"current_meter_units":work,"load_call_ns":load_ns.to_string(),
                "isolated_hash_ns":hash_ns.to_string(),"isolated_parse_ns":parse_ns.to_string(),
                 "isolated_canonical_ns":canonical_ns.to_string(),"isolated_canonical_vec_capacity":canonical_capacity,
                 "isolated_canonical_and_semantic_validation_ns":validate_ns.to_string()}),
            );
        }
        assert_eq!(reader.connection.total_changes(), writes);
        let (nodes, strings, keys) = native_string_storage.unwrap();
        let row = object!({"synthetic_boot_id_bytes":padding,"canonical_body_bytes":wire.len(),
            "parsed_value_nodes":nodes,"parsed_string_value_capacity_bytes":strings,"parsed_object_key_capacity_bytes":keys,
            "sqlite_comparison_operand_bytes":wire.len()*2,"explicit_exported_body_bytes":wire.len(),
            "hash_and_parse_input_bytes_each":wire.len(),"canonical_expected_output_bytes":wire.len(),
            "body_sha256":identity::blob_digest(&wire),"samples":samples,
            "process_io_before":io_before,"process_io_after":fs::read_to_string("/proc/self/io").unwrap(),
            "process_status_before":status_before,"process_status_after":fs::read_to_string("/proc/self/status").unwrap()});
        eprintln!(
            "launch_authentication_scaling_measurement {}",
            object!({"body_bytes":wire.len(),"samples":row["samples"]})
        );
        cases.push(row);
        fs::write(out.join(format!("synthetic-body-{padding}.json")), &wire).unwrap();
        reader
            .connection
            .execute_batch("ROLLBACK TO authentication_scale; RELEASE authentication_scale")
            .unwrap();
        assert_eq!(state(&reader.connection).unwrap(), before);
        let restored: Vec<u8> = reader
            .connection
            .query_row(
                "SELECT body FROM launches WHERE launch_id=?1",
                [&id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(restored, original);
        let restored_fact: (Vec<u8>, String) = reader
            .connection
            .query_row(
                "SELECT canonical_body,body_digest FROM facts WHERE sequence=?1",
                [sequence],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(
            restored_fact,
            (original.clone(), identity::blob_digest(&original))
        );
    }
    fs::write(out.join("measurements.json"), serde_json::to_vec_pretty(&object!({
        "scope":"SYNTHETIC_LOADER_SIZE_SCALING_NOT_EXECUTION_OR_WEIGHT_CALIBRATION",
        "input_workspace":path,
        "input_metadata_backup_sha256":identity::blob_digest(&fs::read(out.join("input-metadata.sqlite")).unwrap()),
        "original_body_sha256":identity::blob_digest(&original),"cases":cases,
        "limitations":["fixed increasing size order on one connection, uncontrolled OS/SQLite warmth",
            "load timing excludes value destruction and operation finish; isolated phases are separate repeated work",
             "comparison operand bytes are logical lengths, not instrumented SQLite byte visits",
             "String and standalone canonical Vec capacities are observations, not total heap size/traffic or native peak memory",
            "process I/O/status include diagnostic overhead, not per-call physical I/O or allocation traffic",
            "oversized process identities are synthetic metadata shapes; no prospective-write or supported-workload claim",
            "upstream reservation unchanged; no new charge weights or qualification approval"]})).unwrap()).unwrap();
}

#[test]
fn terminal_join_exports_one_body_and_preserves_exact_work_and_history() {
    let (_scratch, p, path, id) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let before = state(&reader.connection).unwrap();
    let original: Vec<u8> = reader
        .connection
        .query_row("SELECT body FROM launches WHERE launch_id=?1", [&id], |r| {
            r.get(0)
        })
        .unwrap();
    let operation =
        read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
    let start = read_operation::remaining_work(&reader.connection);
    exported();
    CANONICAL_BODY_CHECKS.with(std::cell::Cell::take);
    let terminal = load(&reader.connection, &id, &p).unwrap();
    assert_eq!(CANONICAL_BODY_CHECKS.with(std::cell::Cell::take), 1);
    let work = start - read_operation::remaining_work(&reader.connection);
    assert_eq!(exported(), original.len());
    assert_eq!(canonical(&terminal.body, &p).unwrap(), original);
    verify_terminal(&reader.connection, &p, &terminal.body).unwrap();
    operation.finish(&reader.connection, Ok(())).unwrap();
    for allowed in [work, work - 1, 0] {
        let operation =
            read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
        read_operation::step(&reader.connection, start - allowed).unwrap();
        let result = load(&reader.connection, &id, &p).map(|stored| stored.body);
        let result = operation.finish(&reader.connection, result);
        assert_eq!(
            result,
            if allowed == work {
                Ok(terminal.body.clone())
            } else {
                Err(Error("RESOURCE_LIMIT"))
            }
        );
        assert_eq!(reader.connection.total_changes(), 0);
        assert_eq!(state(&reader.connection).unwrap(), before);
    }
    let first: i64 = reader
        .connection
        .query_row(
            "SELECT min(sequence) FROM facts WHERE entity_id=?1 AND kind='LAUNCH_TRANSITION'",
            [&id],
            |r| r.get(0),
        )
        .unwrap();
    let historical = at_cut(&reader.connection, &id, &p, first).unwrap();
    assert_eq!(historical.sequence, first);
    assert_eq!(historical.body["state"], "INTENT");
    assert_eq!(
        historical.body,
        file_outputs::read_fact(&reader.connection, &p, first, "LAUNCH_TRANSITION", &id).unwrap()
    );
    assert_eq!(reader.connection.total_changes(), 0);
    eprintln!(
        "launch_join_work={work} explicit_owned_body_bytes={} old_explicit_body_copy_bytes={} full_allocator_traffic=UNMEASURED",
        original.len(),
        original.len() * 2
    );
}

#[test]
fn historical_join_keeps_semantic_prevalidation_and_canonical_authentication() {
    let (_scratch, p, path, id) = fixture();
    let mut reader = Snapshot::open(&path, &p).unwrap();
    reader.connection = Connection::open(path.join("metadata.sqlite")).unwrap();
    let (sequence, original): (i64, Vec<u8>) = reader.connection.query_row(
        "SELECT sequence,canonical_body FROM facts WHERE entity_id=?1 AND kind='LAUNCH_TRANSITION' AND json_extract(CAST(canonical_body AS TEXT),'$.state')='REGISTERED' ORDER BY sequence LIMIT 1",
        [&id], |row| Ok((row.get(0)?,row.get(1)?))).unwrap();
    let body: Value = serde_json::from_slice(&original).unwrap();
    let before = state(&reader.connection).unwrap();
    CANONICAL_BODY_CHECKS.with(std::cell::Cell::take);
    assert_eq!(
        at_cut(&reader.connection, &id, &p, sequence).unwrap().body,
        body
    );
    assert_eq!(CANONICAL_BODY_CHECKS.with(std::cell::Cell::take), 2);
    for case in ["process", "noncanonical"] {
        reader
            .connection
            .execute_batch("SAVEPOINT historical_damage")
            .unwrap();
        let mut changed = body.clone();
        if case == "process" {
            changed["process"]["unexpected"] = "extra".into();
        }
        let bytes = if case == "noncanonical" {
            serde_json::to_vec_pretty(&changed).unwrap()
        } else {
            canonical(&changed, &p).unwrap()
        };
        let digest = identity::blob_digest(&bytes);
        reader
            .connection
            .execute(
                "UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE sequence=?1",
                params![sequence, bytes, digest],
            )
            .unwrap();
        let writes = reader.connection.total_changes();
        let operation =
            read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
        if case == "process" {
            assert_eq!(
                file_outputs::read_fact(&reader.connection, &p, sequence, "LAUNCH_TRANSITION", &id)
                    .unwrap(),
                changed
            );
        }
        CANONICAL_BODY_CHECKS.with(std::cell::Cell::take);
        let result = at_cut(&reader.connection, &id, &p, sequence).map(|_| ());
        assert_eq!(
            operation.finish(&reader.connection, result),
            Err(Error("CORRUPT_STORE"))
        );
        // Latest terminal always authenticates first; the selected historical
        // process fault refuses before encoding, while pretty JSON reaches it.
        assert_eq!(
            CANONICAL_BODY_CHECKS.with(std::cell::Cell::take),
            if case == "process" { 1 } else { 2 }
        );
        assert_eq!(reader.connection.total_changes(), writes);
        reader
            .connection
            .execute_batch("ROLLBACK TO historical_damage; RELEASE historical_damage")
            .unwrap();
        assert_eq!(state(&reader.connection).unwrap(), before);
        let restored: Vec<u8> = reader
            .connection
            .query_row(
                "SELECT canonical_body FROM facts WHERE sequence=?1",
                [sequence],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(restored, original);
        assert_eq!(
            at_cut(&reader.connection, &id, &p, sequence).unwrap().body,
            body
        );
    }
}

#[test]
fn terminal_join_refuses_projection_fact_metadata_and_semantic_corruption() {
    let (_scratch, p, path, id) = fixture();
    let mut reader = Snapshot::open(&path, &p).unwrap();
    // Only the test fault injector has a writable connection; production
    // snapshot/SQLite security and schema constraints are unchanged.
    reader.connection = Connection::open(path.join("metadata.sqlite")).unwrap();
    let (sequence, original): (i64, Vec<u8>) = reader
        .connection
        .query_row(
            "SELECT last_sequence,body FROM launches WHERE launch_id=?1",
            [&id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let before = state(&reader.connection).unwrap();
    let mut different = original.clone();
    different[0] ^= 1;
    for case in [
        "fact_body",
        "projection_body",
        "both_bodies",
        "kind",
        "entity",
        "owner",
        "request",
        "projection_digest",
        "fact_digest",
        "digests",
        "length",
        "scalar_bound",
        "noncanonical",
        "shape",
        "process",
        "exit",
    ] {
        reader
            .connection
            .execute_batch("SAVEPOINT launch_damage")
            .unwrap();
        match case {
            "fact_body" => {
                reader
                    .connection
                    .execute(
                        "UPDATE facts SET canonical_body=?2 WHERE sequence=?1",
                        params![sequence, different],
                    )
                    .unwrap();
            }
            "projection_body" => {
                reader
                    .connection
                    .execute(
                        "UPDATE launches SET body=?2 WHERE launch_id=?1",
                        params![id, different],
                    )
                    .unwrap();
            }
            "both_bodies" => {
                reader
                    .connection
                    .execute(
                        "UPDATE launches SET body=?2 WHERE launch_id=?1",
                        params![id, different],
                    )
                    .unwrap();
                reader
                    .connection
                    .execute(
                        "UPDATE facts SET canonical_body=?2 WHERE sequence=?1",
                        params![sequence, different],
                    )
                    .unwrap();
            }
            "kind" => {
                reader
                    .connection
                    .execute(
                        "UPDATE facts SET kind='NOT_A_LAUNCH' WHERE sequence=?1",
                        [sequence],
                    )
                    .unwrap();
            }
            "entity" => {
                reader
                    .connection
                    .execute(
                        "UPDATE facts SET entity_id=?2 WHERE sequence=?1",
                        params![sequence, event_id("command").unwrap()],
                    )
                    .unwrap();
            }
            "owner" => {
                reader
                    .connection
                    .execute(
                        "UPDATE facts SET owner_generation=owner_generation+1 WHERE sequence=?1",
                        [sequence],
                    )
                    .unwrap();
            }
            "request" => {
                reader
                    .connection
                    .execute(
                        "UPDATE launches SET request_digest=?2 WHERE launch_id=?1",
                        params![id, format!("sha256:{}", "0".repeat(64))],
                    )
                    .unwrap();
            }
            "digests" => {
                let digest = format!("sha256:{}", "0".repeat(64));
                reader
                    .connection
                    .execute(
                        "UPDATE launches SET body_digest=?2 WHERE launch_id=?1",
                        params![id, digest],
                    )
                    .unwrap();
                reader
                    .connection
                    .execute(
                        "UPDATE facts SET body_digest=?2 WHERE sequence=?1",
                        params![sequence, digest],
                    )
                    .unwrap();
            }
            "projection_digest" => {
                reader
                    .connection
                    .execute(
                        "UPDATE launches SET body_digest=?2 WHERE launch_id=?1",
                        params![id, format!("sha256:{}", "0".repeat(64))],
                    )
                    .unwrap();
            }
            "fact_digest" => {
                reader
                    .connection
                    .execute(
                        "UPDATE facts SET body_digest=?2 WHERE sequence=?1",
                        params![sequence, format!("sha256:{}", "0".repeat(64))],
                    )
                    .unwrap();
            }
            "length" => {
                let mut longer = original.clone();
                longer.push(0);
                reader
                    .connection
                    .execute(
                        "UPDATE launches SET body=?2 WHERE launch_id=?1",
                        params![id, longer],
                    )
                    .unwrap();
            }
            "scalar_bound" => {
                reader
                    .connection
                    .execute(
                        "UPDATE launches SET intent_id=?2 WHERE launch_id=?1",
                        params![id, "x".repeat(257)],
                    )
                    .unwrap();
            }
            _ => {
                let mut body: Value = serde_json::from_slice(&original).unwrap();
                match case {
                    "shape" => body["unexpected"] = true.into(),
                    "process" => {
                        body["process"]["unexpected"] = "unexpected".into();
                        body["observed_exit"]["process"] = body["process"].clone();
                    }
                    "exit" => body["observed_exit"]["exit_code"] = 256.into(),
                    _ => (),
                }
                let changed = if case == "noncanonical" {
                    serde_json::to_vec_pretty(&body).unwrap()
                } else {
                    canonical(&body, &p).unwrap()
                };
                let digest = identity::blob_digest(&changed);
                reader
                    .connection
                    .execute(
                        "UPDATE launches SET body=?2,body_digest=?3 WHERE launch_id=?1",
                        params![id, changed, digest],
                    )
                    .unwrap();
                reader
                    .connection
                    .execute(
                        "UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE sequence=?1",
                        params![sequence, changed, digest],
                    )
                    .unwrap();
                // Both raw BLOBs and digest strings now agree, and hashing
                // succeeds: these reach canonical/body/process/exit validation.
                let (body_matches, digest_matches): (bool, bool) = reader.connection.query_row(
                    "SELECT l.body=f.canonical_body,l.body_digest=f.body_digest FROM launches l JOIN facts f ON f.sequence=l.last_sequence WHERE l.launch_id=?1", [&id], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
                assert!(body_matches && digest_matches);
            }
        }
        let fault_bytes: i64 = reader
            .connection
            .query_row(
                "SELECT length(body) FROM launches WHERE launch_id=?1",
                [&id],
                |r| r.get(0),
            )
            .unwrap();
        let writes = reader.connection.total_changes();
        exported();
        CANONICAL_BODY_CHECKS.with(std::cell::Cell::take);
        let operation =
            read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
        let result = load(&reader.connection, &id, &p).map(|_| ());
        assert_eq!(
            operation.finish(&reader.connection, result),
            Err(Error(if case == "scalar_bound" {
                "RESOURCE_LIMIT"
            } else {
                "CORRUPT_STORE"
            })),
            "{case}"
        );
        assert_eq!(
            CANONICAL_BODY_CHECKS.with(std::cell::Cell::take),
            usize::from(case == "noncanonical"),
            "only structurally valid noncanonical input reaches re-encoding: {case}"
        );
        assert_eq!(
            exported(),
            if matches!(
                case,
                "both_bodies"
                    | "request"
                    | "digests"
                    | "noncanonical"
                    | "shape"
                    | "process"
                    | "exit"
            ) {
                usize::try_from(fault_bytes).unwrap()
            } else {
                0
            },
            "{case}"
        );
        assert_eq!(reader.connection.total_changes(), writes);
        reader
            .connection
            .execute_batch("ROLLBACK TO launch_damage; RELEASE launch_damage")
            .unwrap();
        assert_eq!(state(&reader.connection).unwrap(), before);
        assert_eq!(
            canonical(&load(&reader.connection, &id, &p).unwrap().body, &p).unwrap(),
            original
        );
    }
}

#[test]
fn terminal_join_keeps_document_admission_before_export_and_expired_outer_failure() {
    let (_scratch, p, path, id) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let bytes: i64 = reader
        .connection
        .query_row(
            "SELECT length(body) FROM launches WHERE launch_id=?1",
            [&id],
            |r| r.get(0),
        )
        .unwrap();
    let bytes = usize::try_from(bytes).unwrap();
    let genesis_bytes: i64 = reader
        .connection
        .query_row(
            "SELECT length(canonical_body) FROM facts WHERE sequence=1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(genesis_bytes as usize > bytes);
    for cap in [bytes, bytes - 1, 0] {
        let mut bounded = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        bounded.limits.bytes = cap;
        exported();
        let operation =
            read_operation::Operation::begin(&reader.connection, &bounded, Instant::now()).unwrap();
        // This original control admits only the launch document, not the larger
        // independent SOURCE genesis lookup. Test the real parts kernel, without
        // fabricating a complete StoredLaunch or raising its exact byte cap.
        let result = super::load(&reader.connection, &id, &bounded).map(|_| ());
        assert_eq!(
            operation.finish(&reader.connection, result),
            if cap == bytes {
                Ok(())
            } else {
                Err(Error("RESOURCE_LIMIT"))
            }
        );
        assert_eq!(exported(), if cap == bytes { bytes } else { 0 });
        assert_eq!(reader.connection.total_changes(), 0);
    }
    let operation =
        read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
    load(&reader.connection, &id, &p).unwrap();
    crate::deadline_clock::elapse(std::time::Duration::from_millis(
        p.limit("reader_lifetime_ms").unwrap() as u64 + 1,
    ));
    let result = load(&reader.connection, &id, &p).map(|_| ());
    assert_eq!(
        operation.finish(&reader.connection, result),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(reader.connection.total_changes(), 0);
}

#[test]
fn historical_source_check_uses_selected_body_not_discarded_latest() {
    let (_scratch, p, path, id) = fixture();
    let mut reader = Snapshot::open(&path, &p).unwrap();
    reader.connection = Connection::open(path.join("metadata.sqlite")).unwrap();
    assert!(!source_invocations::enabled(&reader.connection, &p).unwrap());
    let (old_sequence, old_bytes): (i64, Vec<u8>) = reader.connection.query_row(
        "SELECT sequence,canonical_body FROM facts WHERE entity_id=?1 AND kind='LAUNCH_TRANSITION' AND json_extract(CAST(canonical_body AS TEXT),'$.state')='REGISTERED' ORDER BY sequence LIMIT 1",
        [&id], |row| Ok((row.get(0)?, row.get(1)?))).unwrap();
    let (latest_sequence, latest_bytes): (i64, Vec<u8>) = reader
        .connection
        .query_row(
            "SELECT last_sequence,body FROM launches WHERE launch_id=?1",
            [&id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    let latest: Value = serde_json::from_slice(&latest_bytes).unwrap();
    let old: Value = serde_json::from_slice(&old_bytes).unwrap();
    let before = state(&reader.connection).unwrap();
    for process_fault in [false, true] {
        reader
            .connection
            .execute_batch("SAVEPOINT latest_origin_damage")
            .unwrap();
        let mut damaged = latest.clone();
        damaged["source_invocation_origin"] = object!({"unselected":[{},{}]});
        if process_fault {
            damaged["process"]["extra"] = true.into();
        }
        let bytes = canonical(&damaged, &p).unwrap();
        let digest = identity::blob_digest(&bytes);
        reader
            .connection
            .execute(
                "UPDATE launches SET body=?2,body_digest=?3 WHERE launch_id=?1",
                params![id, bytes, digest],
            )
            .unwrap();
        reader
            .connection
            .execute(
                "UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE sequence=?1",
                params![latest_sequence, bytes, digest],
            )
            .unwrap();
        let writes = reader.connection.total_changes();
        assert!(matches!(
            load(&reader.connection, &id, &p),
            Err(Error("CORRUPT_STORE"))
        ));
        assert!(matches!(
            at_cut(&reader.connection, &id, &p, latest_sequence),
            Err(Error("CORRUPT_STORE"))
        ));
        CANONICAL_BODY_CHECKS.with(std::cell::Cell::take);
        let historical = at_cut(&reader.connection, &id, &p, old_sequence);
        if process_fault {
            assert!(matches!(historical, Err(Error("CORRUPT_STORE"))));
            assert_eq!(CANONICAL_BODY_CHECKS.with(std::cell::Cell::take), 0);
        } else {
            let historical = historical.unwrap();
            assert_eq!(historical.sequence, old_sequence);
            assert_eq!(historical.body, old);
            assert_eq!(canonical(&historical.body, &p).unwrap(), old_bytes);
            assert_eq!(CANONICAL_BODY_CHECKS.with(std::cell::Cell::take), 2);
        }
        assert_eq!(reader.connection.total_changes(), writes);
        reader
            .connection
            .execute_batch("ROLLBACK TO latest_origin_damage; RELEASE latest_origin_damage")
            .unwrap();
        assert_eq!(state(&reader.connection).unwrap(), before);
    }
}

#[test]
fn historical_and_source_lookup_phase_expiry_prevents_full_body_return() {
    let (_scratch, p, path, id) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let sequence: i64 = reader.connection.query_row(
        "SELECT sequence FROM facts WHERE entity_id=?1 AND kind='LAUNCH_TRANSITION' AND json_extract(CAST(canonical_body AS TEXT),'$.state')='REGISTERED' ORDER BY sequence LIMIT 1",
        [&id], |row| row.get(0)).unwrap();
    for phase in 4..=9 {
        // Latest digest/inspection/body are1–3; history is4–6; the uncached
        // genuine SOURCE-capability genesis lookup is7–9, even in legacy mode.
        let operation =
            read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
        read_operation::expire_after_native_phase(&reader.connection, phase);
        let result = at_cut(&reader.connection, &id, &p, sequence).map(|_| ());
        assert_eq!(result, Err(Error("ARTIFACT_DEADLINE")), "phase={phase}");
        assert_eq!(
            operation.finish(&reader.connection, result),
            Err(Error("ARTIFACT_DEADLINE"))
        );
        assert_eq!(reader.connection.total_changes(), 0);
    }
    let called = std::cell::Cell::new(false);
    assert_eq!(
        source_invocations::verify_child_origin_by(
            &reader.connection,
            &p,
            &id,
            "launch",
            false,
            |_| {
                called.set(true);
                false
            }
        ),
        Ok(None)
    );
    assert!(!called.get());
    assert_eq!(
        source_invocations::verify_child_origin_by(
            &reader.connection,
            &p,
            &id,
            "launch",
            true,
            |_| {
                called.set(true);
                true
            }
        ),
        Err(Error("CORRUPT_STORE"))
    );
    assert!(!called.get());
}

#[test]
fn native_fact_authentication_rejects_stale_digest_before_parse_and_keeps_canonical_guard() {
    let (_scratch, p, path, id) = fixture();
    let mut reader = Snapshot::open(&path, &p).unwrap();
    reader.connection = Connection::open(path.join("metadata.sqlite")).unwrap();
    let (sequence, original, digest): (i64, Vec<u8>, String) = reader
        .connection
        .query_row(
            "SELECT last_sequence,body,body_digest FROM launches WHERE launch_id=?1",
            [&id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    let body: Value = serde_json::from_slice(&original).unwrap();
    let before = state(&reader.connection).unwrap();
    for case in [
        "valid",
        "stale_digest",
        "malformed_rehashed",
        "noncanonical_rehashed",
    ] {
        reader
            .connection
            .execute_batch("SAVEPOINT fact_authentication")
            .unwrap();
        let bytes = match case {
            "stale_digest" | "malformed_rehashed" => b"{".to_vec(),
            "noncanonical_rehashed" => serde_json::to_vec_pretty(&body).unwrap(),
            _ => original.clone(),
        };
        let changed_digest = if case == "stale_digest" {
            digest.clone()
        } else {
            identity::blob_digest(&bytes)
        };
        reader
            .connection
            .execute(
                "UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE sequence=?1",
                params![sequence, bytes, changed_digest],
            )
            .unwrap();
        let writes = reader.connection.total_changes();
        file_outputs::take_fact_parse_count();
        let operation =
            read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
        let result =
            file_outputs::read_fact(&reader.connection, &p, sequence, "LAUNCH_TRANSITION", &id);
        assert_eq!(
            operation.finish(&reader.connection, result),
            if case == "valid" {
                Ok(body.clone())
            } else {
                Err(Error("CORRUPT_STORE"))
            },
            "{case}"
        );
        assert_eq!(
            file_outputs::take_fact_parse_count(),
            usize::from(case != "stale_digest"),
            "{case}"
        );
        assert_eq!(reader.connection.total_changes(), writes);
        reader
            .connection
            .execute_batch("ROLLBACK TO fact_authentication; RELEASE fact_authentication")
            .unwrap();
        assert_eq!(state(&reader.connection).unwrap(), before);
        let restored: (Vec<u8>, String) = reader
            .connection
            .query_row(
                "SELECT canonical_body,body_digest FROM facts WHERE sequence=?1",
                [sequence],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(restored, (original.clone(), digest.clone()));
    }
}

#[test]
fn native_authentication_phase_expiry_blocks_later_work_and_successful_return() {
    let (_scratch, mut p, path, id) = fixture();
    p.payload["limits"]["reader_lifetime_ms"] = "200".into();
    let reader = Snapshot::open(&path, &p).unwrap();
    let sequence: i64 = reader
        .connection
        .query_row(
            "SELECT last_sequence FROM launches WHERE launch_id=?1",
            [&id],
            |row| row.get(0),
        )
        .unwrap();
    for fact in [false, true] {
        for phase in 1..=3 {
            let writes = reader.connection.total_changes();
            CANONICAL_BODY_CHECKS.with(std::cell::Cell::take);
            file_outputs::take_fact_parse_count();
            let operation =
                read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
            read_operation::expire_after_native_phase(&reader.connection, phase);
            let result = if fact {
                file_outputs::read_fact(&reader.connection, &p, sequence, "LAUNCH_TRANSITION", &id)
                    .map(|_| ())
            } else {
                load(&reader.connection, &id, &p).map(|_| ())
            };
            // The reader itself must refuse, not merely its outer finish.
            assert_eq!(
                result,
                Err(Error("ARTIFACT_DEADLINE")),
                "fact={fact} phase={phase}"
            );
            assert_eq!(
                operation.finish(&reader.connection, result),
                Err(Error("ARTIFACT_DEADLINE"))
            );
            if fact {
                assert_eq!(
                    file_outputs::take_fact_parse_count(),
                    usize::from(phase >= 2)
                );
            } else {
                assert_eq!(
                    CANONICAL_BODY_CHECKS.with(std::cell::Cell::take),
                    usize::from(phase == 3)
                );
            }
            assert_eq!(reader.connection.total_changes(), writes);
            let operation =
                read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
            let result = if fact {
                file_outputs::read_fact(&reader.connection, &p, sequence, "LAUNCH_TRANSITION", &id)
                    .map(|_| ())
            } else {
                load(&reader.connection, &id, &p).map(|_| ())
            };
            operation.finish(&reader.connection, result).unwrap();
            assert_eq!(reader.connection.total_changes(), writes);
        }
    }
}

#[test]
fn context_content_authentication_refuses_each_expired_native_phase_and_reloads() {
    let (_scratch, mut p, path, _) = fixture();
    p.payload["limits"]["reader_lifetime_ms"] = "200".into();
    let reader = Snapshot::open(&path, &p).unwrap();
    let id: String = reader
        .connection
        .query_row(
            "SELECT record_id FROM records WHERE domain='definition' ORDER BY record_id LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let owner = stamp(&reader.connection).unwrap();
    let cut: i64 = reader
        .connection
        .query_row(
            "SELECT last_sequence FROM workspace_header WHERE singleton=1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    for phase in 1..=4 {
        let writes = reader.connection.total_changes();
        let operation =
            read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
        read_operation::expire_after_native_phase(&reader.connection, phase);
        let result = context_records::read(
            &reader.connection,
            &p,
            &owner,
            cut,
            &id,
            context_records::Kind::Definition,
        )
        .map(|_| ());
        assert_eq!(result, Err(Error("ARTIFACT_DEADLINE")), "phase={phase}");
        assert_eq!(
            operation.finish(&reader.connection, result),
            Err(Error("ARTIFACT_DEADLINE"))
        );
        assert_eq!(reader.connection.total_changes(), writes);
        let operation =
            read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
        let result = context_records::read(
            &reader.connection,
            &p,
            &owner,
            cut,
            &id,
            context_records::Kind::Definition,
        )
        .map(|_| ());
        operation.finish(&reader.connection, result).unwrap();
        assert_eq!(reader.connection.total_changes(), writes);
    }
}

#[test]
fn context_single_encoding_preserves_digest_canonical_and_identity_refusals() {
    let (_scratch, p, path, _) = fixture();
    let mut reader = Snapshot::open(&path, &p).unwrap();
    reader.connection = Connection::open(path.join("metadata.sqlite")).unwrap();
    let (id, original, digest): (String, Vec<u8>, String) = reader.connection.query_row(
        "SELECT record_id,canonical_body,body_digest FROM records WHERE domain='definition' ORDER BY record_id LIMIT 1", [], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?))).unwrap();
    let payload: Value = serde_json::from_slice(&original).unwrap();
    let owner = stamp(&reader.connection).unwrap();
    let cut: i64 = reader
        .connection
        .query_row(
            "SELECT last_sequence FROM workspace_header WHERE singleton=1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let before = state(&reader.connection).unwrap();
    let read = || {
        context_records::read(
            &reader.connection,
            &p,
            &owner,
            cut,
            &id,
            context_records::Kind::Definition,
        )
    };
    let operation =
        read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
    let budget = read_operation::remaining_work(&reader.connection);
    let expected = read().unwrap();
    let required = budget - read_operation::remaining_work(&reader.connection);
    assert_eq!(read().unwrap(), expected);
    operation.finish(&reader.connection, Ok(())).unwrap();
    for available in [required, required - 1, 0] {
        let operation =
            read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
        let budget = read_operation::remaining_work(&reader.connection);
        read_operation::step(&reader.connection, budget - available).unwrap();
        let result = read();
        assert_eq!(
            operation.finish(&reader.connection, result),
            if available == required {
                Ok(expected.clone())
            } else {
                Err(Error("RESOURCE_LIMIT"))
            }
        );
    }
    for case in ["digest", "canonical", "identity"] {
        let mut changed = payload.clone();
        if case == "identity" {
            changed["dag_id"] = "changed-identity".into();
        }
        let bytes = if case == "canonical" {
            serde_json::to_vec_pretty(&changed).unwrap()
        } else if case == "digest" {
            b"{".to_vec()
        } else {
            canonical(&changed, &p).unwrap()
        };
        let changed_digest = if case == "digest" {
            digest.clone()
        } else {
            identity::blob_digest(&bytes)
        };
        if case != "digest" {
            assert_eq!(identity::blob_digest(&bytes), changed_digest);
            let parsed = json::parse(&bytes, p.limits).unwrap();
            let encoded = identity::CanonicalValue::new(&parsed, p.limits).unwrap();
            assert_eq!(encoded.as_bytes() == bytes, case == "identity");
            assert_eq!(
                encoded.content_id("definition").unwrap() == id,
                case == "canonical"
            );
        }
        reader
            .connection
            .execute_batch("SAVEPOINT context_authentication")
            .unwrap();
        reader
            .connection
            .execute(
                "UPDATE records SET canonical_body=?2,body_digest=?3 WHERE record_id=?1",
                params![id, bytes, changed_digest],
            )
            .unwrap();
        let writes = reader.connection.total_changes();
        let operation =
            read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
        let result = read();
        assert_eq!(
            operation.finish(&reader.connection, result),
            Err(Error("CORRUPT_STORE")),
            "{case}"
        );
        assert_eq!(reader.connection.total_changes(), writes);
        reader
            .connection
            .execute_batch("ROLLBACK TO context_authentication; RELEASE context_authentication")
            .unwrap();
        assert_eq!(state(&reader.connection).unwrap(), before);
        let restored: (Vec<u8>, String) = reader
            .connection
            .query_row(
                "SELECT canonical_body,body_digest FROM records WHERE record_id=?1",
                [&id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(restored, (original.clone(), digest.clone()));
        let operation =
            read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
        assert_eq!(
            operation.finish(&reader.connection, read()).unwrap(),
            expected
        );
    }
}
