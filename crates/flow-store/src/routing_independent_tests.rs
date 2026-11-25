//! Independent logical controls, not native2 authority or qualification.
use super::routing_controls_fixture::{pending, profile, recovered};
use super::*;

fn replace(c: &Connection, p: &OperationalProfile, sequence: i64, body: &Value) {
    let bytes = canonical(body, p).unwrap();
    assert_eq!(
        c.execute(
            "UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE sequence=?1",
            params![sequence, &bytes, identity::blob_digest(&bytes)]
        )
        .unwrap(),
        1
    );
}

fn r1(case: &str) {
    let p = profile();
    let (_scratch, path, command) = recovered(&p);
    let store = Store::open(&path, &p).unwrap();
    let c = &store.connection;
    let id = command["command_id"].as_str().unwrap();
    let op = read_operation::Operation::begin_at_root(c, &p, &store.root, Instant::now()).unwrap();
    let original = workflows::outcome_shared(c, &p, id).unwrap().unwrap();
    assert_eq!(
        *workflows::outcome_shared(c, &p, id).unwrap().unwrap(),
        *original
    );
    let initial = workflows::initial(c, &p, id).unwrap().unwrap();
    let (seq,bytes):(i64,Vec<u8>) = c.query_row("SELECT sequence,canonical_body FROM facts WHERE entity_id=?1 AND kind='WORKFLOW_FINALIZATION_RECOVERED'",[id],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
    let mut authority: Value = serde_json::from_slice(&bytes).unwrap();
    let terminal_seq: i64 = authority["terminal_sequence"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let mut terminal =
        file_outputs::read_fact(c, &p, terminal_seq, "WORKFLOW_COMPLETED", id).unwrap();
    assert!(
        workflow_recovery::PublicationAuthority::read(c, &p, &initial, &terminal, id, terminal_seq)
            .unwrap()
            .is_some()
    );
    let before = cancellation_controls::image(c);
    let cut = publication::cut(c).unwrap();
    c.execute_batch("SAVEPOINT independent_r1").unwrap();
    match case {
        "reference_sequence" => authority["committed_sequence"] = (seq + 1).to_string().into(),
        "predecessor_owner" => authority["previous_owner_generation"] = "0".into(),
        "predecessor_reference" => {
            authority["previous_execution_segment"] = object!({"committed_sequence":"1","digest":identity::blob_digest(b"independent-negative")})
        }
        "acquired_owner" => {
            let acquired = object!({"generation":"999"});
            replace(c, &p, seq - 1, &acquired);
            assert_eq!(
                file_outputs::read_fact(
                    c,
                    &p,
                    seq - 1,
                    "OWNER_ACQUIRED",
                    initial["incarnation"].as_str().unwrap()
                )
                .unwrap(),
                acquired
            );
        }
        _ => panic!("unknown control"),
    }
    replace(c, &p, seq, &authority);
    terminal["recovery"] = object!({"committed_sequence":authority["committed_sequence"],"digest":identity::blob_digest(&canonical(&authority,&p).unwrap())});
    replace(c, &p, terminal_seq, &terminal);
    std::fs::write(path.join("negative-input.json"),serde_json::to_vec_pretty(&object!({"case":case,"sql_cut":cut,"authority_sequence":seq,"authority":authority,"terminal_sequence":terminal_seq,"terminal":terminal})).unwrap()).unwrap();
    // Named gate witnesses: canonical authentication and shallow lane both pass.
    assert_eq!(
        file_outputs::read_fact(c, &p, seq, "WORKFLOW_FINALIZATION_RECOVERED", id).unwrap(),
        authority
    );
    workflow_recovery::check_authority_lane(c, &p, &initial).unwrap();
    assert_eq!(publication::cut(c).unwrap(), cut);
    let damaged = cancellation_controls::image(c);
    let writes = c.total_changes();
    // Full reader is forced directly, independently of the warm outcome memo.
    assert_eq!(
        workflow_recovery::PublicationAuthority::read(c, &p, &initial, &terminal, id, terminal_seq)
            .err(),
        Some(Error("CORRUPT_STORE"))
    );
    let cold = workflows::outcome(c, &p, id);
    assert_eq!(
        cold.err(),
        Some(Error("CORRUPT_STORE")),
        "cold full outcome"
    );
    let warm = workflows::outcome_shared(c, &p, id);
    eprintln!("R1_GATE {case} shallow=PASS full=CORRUPT_STORE cold=CORRUPT_STORE warm={warm:?}");
    assert_eq!(c.total_changes(), writes);
    assert_eq!(cancellation_controls::image(c), damaged);
    c.execute_batch("ROLLBACK TO independent_r1; RELEASE independent_r1")
        .unwrap();
    assert_eq!(cancellation_controls::image(c), before);
    assert_eq!(
        *workflows::outcome_shared(c, &p, id).unwrap().unwrap(),
        *original
    );
    assert_eq!(workflows::outcome(c, &p, id).unwrap().unwrap(), *original);
    op.finish(c, Ok(())).unwrap();
    assert_eq!(
        warm.err(),
        Some(Error("CORRUPT_STORE")),
        "warm outcome must fully reject same-kind pair-consistent corruption: {case}"
    );
}

#[test]
fn r1_reference_sequence() {
    r1("reference_sequence");
}
#[test]
fn r1_predecessor_owner() {
    r1("predecessor_owner");
}
#[test]
fn r1_predecessor_reference() {
    r1("predecessor_reference");
}
#[test]
fn r1_acquired_owner_join() {
    r1("acquired_owner");
}

#[test]
fn recovered_publication_value_and_raw_views_keep_grammar_and_native_lane_priority() {
    let p = profile();
    let (_scratch, path, command) = recovered(&p);
    let store = Store::open(&path, &p).unwrap();
    let c = &store.connection;
    let id = command["command_id"].as_str().unwrap();
    let initial = workflows::initial(c, &p, id).unwrap().unwrap();
    let sequence: i64 = c
        .query_row(
            "SELECT terminal_sequence FROM workflows WHERE command_id=?1",
            [id],
            |row| row.get(0),
        )
        .unwrap();
    let terminal = file_outputs::read_fact(c, &p, sequence, "WORKFLOW_COMPLETED", id).unwrap();
    let before = cancellation_controls::image(c);
    let writes = c.total_changes();
    let mut cases = vec![("valid".to_owned(), terminal.clone(), true)];
    for value in [
        object!(1),
        object!(""),
        object!("01"),
        object!("+1"),
        object!("-1"),
        object!("18446744073709551616"),
        object!("9223372036854775807"),
        object!("9223372036854775808"),
    ] {
        let mut candidate = terminal.clone();
        candidate["recovery"]["committed_sequence"] = value.clone();
        cases.push((format!("sequence={value}"), candidate, false));
    }
    for field in ["committed_sequence", "digest"] {
        let mut candidate = terminal.clone();
        candidate["recovery"].as_object_mut().unwrap().remove(field);
        cases.push((format!("missing-{field}"), candidate, false));
    }
    let mut candidate = terminal.clone();
    candidate["recovery"]["extra"] = Value::Null;
    cases.push(("extra-reference".into(), candidate, false));
    let mut candidate = terminal.clone();
    candidate["recovery"]["digest"] = "wrong".into();
    cases.push(("wrong-reference".into(), candidate, false));
    for value in [Value::Null, object!([]), object!("wrong")] {
        let mut candidate = terminal.clone();
        candidate["recovery"] = value.clone();
        cases.push((format!("recovery={value}"), candidate, false));
    }
    for field in ["recovery", "owner_generation"] {
        let mut candidate = terminal.clone();
        candidate.as_object_mut().unwrap().remove(field);
        cases.push((format!("absent-{field}"), candidate, false));
    }
    let mut candidate = terminal.clone();
    candidate["owner_generation"] = Value::Null;
    cases.push(("null-owner".into(), candidate, false));
    for (name, candidate, valid) in cases {
        let bytes = canonical(&candidate, &p).unwrap();
        let raw = json::FieldRead::canonical(&bytes, p.limits).unwrap();
        // Independent test cases, not renewal within a production operation:
        // both representation calls share this one unchanged operation budget.
        let operation =
            read_operation::Operation::begin_at_root(c, &p, &store.root, Instant::now()).unwrap();
        let owned = workflow_recovery::PublicationAuthority::read(
            c, &p, &initial, &candidate, id, sequence,
        )
        .map(|authority| authority.map(|authority| authority.evidence_cut()));
        let observed =
            workflow_recovery::PublicationAuthority::read_view(c, &p, &initial, raw, id, sequence)
                .map(|authority| authority.map(|authority| authority.evidence_cut()));
        assert_eq!(observed, owned, "{name}");
        if valid {
            assert!(observed.unwrap().is_some(), "{name}");
        } else {
            assert_eq!(observed, Err(Error("CORRUPT_STORE")), "{name}");
        }
        operation.finish(c, Ok(())).unwrap();
        assert_eq!(c.total_changes(), writes);
        assert_eq!(cancellation_controls::image(c), before);
    }
    // A malformed/absent reference must not beat the independent lane's first
    // native digest phase. The different deadline error witnesses actual order.
    for present in [false, true] {
        let mut candidate = terminal.clone();
        if present {
            candidate["recovery"] = Value::Null;
        } else {
            candidate.as_object_mut().unwrap().remove("recovery");
        }
        let bytes = canonical(&candidate, &p).unwrap();
        let raw = json::FieldRead::canonical(&bytes, p.limits).unwrap();
        let operation =
            read_operation::Operation::begin_at_root(c, &p, &store.root, Instant::now()).unwrap();
        read_operation::expire_after_native_phase(c, 1);
        let result =
            workflow_recovery::PublicationAuthority::read_view(c, &p, &initial, raw, id, sequence)
                .map(|_| ());
        assert_eq!(result, Err(Error("ARTIFACT_DEADLINE")));
        assert_eq!(operation.finish(c, result), Err(Error("ARTIFACT_DEADLINE")));
        assert_eq!(c.total_changes(), writes);
        assert_eq!(cancellation_controls::image(c), before);
    }
}

fn r2(kind: &str) {
    let p = profile();
    let (_scratch, path, command) = recovered(&p);
    let store = Store::open(&path, &p).unwrap();
    let c = &store.connection;
    let id = command["command_id"].as_str().unwrap();
    let op = read_operation::Operation::begin_at_root(c, &p, &store.root, Instant::now()).unwrap();
    let initial = workflows::initial(c, &p, id).unwrap().unwrap();
    assert!(
        workflows::verified_terminal_sequence(c, &p, id)
            .unwrap()
            .is_some()
    );
    let before = cancellation_controls::image(c);
    c.execute_batch("SAVEPOINT independent_r2; PRAGMA defer_foreign_keys=ON")
        .unwrap();
    assert_eq!(
        c.execute(
            "DELETE FROM facts WHERE entity_id=?1 AND kind='WORKFLOW_COMPLETED'",
            [id]
        )
        .unwrap(),
        1
    );
    c.execute("DELETE FROM read_projection_versions WHERE entity_key=?1 AND projection_name='metadata' AND valid_from=(SELECT terminal_sequence FROM workflows WHERE command_id=?1)",[id]).unwrap();
    assert_eq!(
        c.execute(
            "UPDATE workflows SET terminal_sequence=NULL WHERE command_id=?1",
            [id]
        )
        .unwrap(),
        1
    );
    assert_eq!(c.execute("UPDATE facts SET kind=?2 WHERE entity_id=?1 AND kind='WORKFLOW_FINALIZATION_RECOVERED'",params![id,kind]).unwrap(),1);
    std::fs::write(path.join("negative-input.json"),serde_json::to_vec_pretty(&object!({"case":"orphan_existing_initial","kind":kind,"workflow_id":id,"terminal_fact_removed":true,"terminal_index_removed":true})).unwrap()).unwrap();
    assert_eq!(
        workflow_recovery::check_authority_lane(c, &p, &initial),
        Err(Error("CORRUPT_STORE"))
    );
    let damaged = cancellation_controls::image(c);
    let writes = c.total_changes();
    let actual = workflows::verified_terminal_sequence(c, &p, id);
    eprintln!(
        "R2_GATE {kind} existing_initial=true terminal_absent=true authority_count=1 actual={actual:?}"
    );
    assert_eq!(c.total_changes(), writes);
    assert_eq!(cancellation_controls::image(c), damaged);
    c.execute_batch("ROLLBACK TO independent_r2; RELEASE independent_r2")
        .unwrap();
    assert_eq!(cancellation_controls::image(c), before);
    assert!(
        workflows::verified_terminal_sequence(c, &p, id)
            .unwrap()
            .is_some()
    );
    op.finish(c, Ok(())).unwrap();
    assert_eq!(actual, Err(Error("CORRUPT_STORE")));
}

#[test]
fn r2_old_lane_orphan_existing_initial() {
    r2("WORKFLOW_FINALIZATION_RECOVERED");
}
#[test]
fn r2_new_lane_orphan_existing_initial() {
    r2("WORKFLOW_GENERATIONS_FINALIZATION_RECOVERED");
}
#[test]
fn pending_initial_without_either_authority_is_none() {
    let p = profile();
    let (_scratch, path, command) = pending(&p, |_, _| {});
    let store = Snapshot::open(&path, &p).unwrap();
    let c = &store.connection;
    let before = cancellation_controls::image(c);
    let writes = c.total_changes();
    assert_eq!(
        workflows::verified_terminal_sequence(c, &p, command["command_id"].as_str().unwrap()),
        Ok(None)
    );
    assert_eq!(c.total_changes(), writes);
    assert_eq!(cancellation_controls::image(c), before);
}
