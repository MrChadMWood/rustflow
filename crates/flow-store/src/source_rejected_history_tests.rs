//! Rejection rederivation is native authentication, not discarded presentation.
use super::*;

#[test]
fn rejected_native_history_skips_expected_body_and_public_admission_but_replays_exactly() {
    let (_scratch, p, path, manifest) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let case = &manifest["scenarios"]["rejected"];
    let source = case["source_command_id"].as_str().unwrap();
    let c = &reader.connection;
    let before = image(c);
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    take_selection_rejection_copies();
    take_rejection_presentations();
    for _ in 0..2 {
        assert!(matches!(
            verified_terminal_history(c, &p, source),
            Ok(VerifiedSourceHistory::Rejected)
        ));
    }
    assert_eq!(take_selection_rejection_copies(), 0);
    assert_eq!(take_rejection_presentations(), 0);
    operation.finish(c, Ok(())).unwrap();
    assert_eq!(
        reader.source_outcome(source).unwrap(),
        Some(case["terminal_body"].clone())
    );
    assert_eq!(take_selection_rejection_copies(), 0);
    assert_eq!(take_rejection_presentations(), 1);
    assert_eq!(c.total_changes(), 0);
    assert_eq!(image(c), before);
}

#[test]
fn selection_rejection_borrowed_validation_preserves_all_fields_and_rederivation() {
    let (_scratch, p, path, manifest) = fixture();
    let mut store = Store::open(&path, &p).unwrap();
    let args = object!({"targets":[{"task_path":"missing","output_name":null}]});
    let (source, _, _) =
        prepare_live_source_construction(&mut store, &p, &manifest, "run", None, Some(&args));
    take_selection_rejection_copies();
    let body = store
        .reject_source_selection(source["command_id"].as_str().unwrap())
        .unwrap();
    assert_eq!(
        take_selection_rejection_copies(),
        1,
        "writer constructs its actual terminal"
    );
    let c = &store.connection;
    let before = image(c);
    let writes = c.total_changes();
    take_rejection_presentations();
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    let start = initial(c, &p, source["command_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let sequence = body["committed_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    for _ in 0..2 {
        assert!(matches!(
            verified_terminal_history(c, &p, source["command_id"].as_str().unwrap()),
            Ok(VerifiedSourceHistory::Rejected)
        ));
    }
    assert_eq!(take_selection_rejection_copies(), 0);
    assert_eq!(take_rejection_presentations(), 0);
    // Each malformed body is local test data; no persisted record is changed.
    for field in body.as_object().unwrap().keys() {
        let mut missing = body.clone();
        missing.as_object_mut().unwrap().remove(field);
        assert_eq!(
            validate_rejected_terminal(c, &p, &start, sequence, &missing),
            Err(Error("CORRUPT_STORE")),
            "missing {field}"
        );
        let mut changed = body.clone();
        changed[field] = object!({"wrong":"value"});
        assert_eq!(
            validate_rejected_terminal(c, &p, &start, sequence, &changed),
            Err(Error("CORRUPT_STORE")),
            "changed {field}"
        );
    }
    let mut extra = body.clone();
    extra["unknown"] = Value::Null;
    assert_eq!(
        validate_rejected_terminal(c, &p, &start, sequence, &extra),
        Err(Error("CORRUPT_STORE"))
    );
    let mut unexpected_stage = body.clone();
    unexpected_stage["refusal_stage"] = Value::Null;
    assert_eq!(
        validate_rejected_terminal(c, &p, &start, sequence, &unexpected_stage),
        Err(Error("CORRUPT_STORE"))
    );
    // These changes deliberately break the authenticated builder/SOURCE match;
    // rejection here must not be mistaken for reaching the selector itself.
    for targets in [None, Some(Value::Null)] {
        let mut invalid = (*start).clone();
        if let Some(targets) = targets {
            invalid["command"]["arguments"]["targets"] = targets;
        } else {
            invalid["command"]["arguments"]
                .as_object_mut()
                .unwrap()
                .remove("targets");
        }
        assert!(matches!(
            selection_rejection_proof(c, &p, &invalid, sequence, SelectionRejection::MissingTarget),
            Err(Error("SOURCE_REJECTION_NOT_DETERMINISTIC"))
        ));
    }
    assert_eq!(take_selection_rejection_copies(), 0);
    operation.finish(c, Ok(())).unwrap();
    assert_eq!(c.total_changes(), writes);
    assert_eq!(image(c), before);
    take_rejection_presentations();
    assert_eq!(store.source_outcome(&source).unwrap(), Some(body));
    assert_eq!(take_rejection_presentations(), 1);
}

#[test]
fn borrowed_source_selector_distinguishes_absent_targets_from_explicit_null() {
    let (_scratch, p, path, manifest) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let c = &reader.connection;
    let before = image(c);
    let case = &manifest["scenarios"]["run"];
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    let construction = constructions::read(c, &p, case["construction_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let mut command = case["public_envelope"]["data"]["command"].clone();
    command["arguments"]
        .as_object_mut()
        .unwrap()
        .remove("targets");
    let selected = flow_model::workflow::selected_paths_with_meter(
        &command,
        &construction["definition"],
        &p,
        &mut |n| read_operation::step(c, n),
    )
    .unwrap();
    assert_eq!(selected.into_iter().collect::<Vec<_>>(), ["unit"]);
    command["arguments"]["targets"] = Value::Null;
    assert_eq!(
        flow_model::workflow::selected_paths_with_meter(
            &command,
            &construction["definition"],
            &p,
            &mut |n| read_operation::step(c, n)
        ),
        Err(Error("INVALID_WORKFLOW_TARGETS"))
    );
    command["arguments"]["targets"] = object!([{"task_path":"missing","output_name":null}]);
    assert_eq!(
        flow_model::workflow::selected_paths_with_meter(
            &command,
            &construction["definition"],
            &p,
            &mut |n| read_operation::step(c, n)
        ),
        Err(Error("WORKFLOW_TARGET_NOT_FOUND"))
    );
    operation.finish(c, Ok(())).unwrap();
    assert_eq!(c.total_changes(), 0);
    assert_eq!(image(c), before);
}

#[test]
fn trusted_builder_borrowed_match_keeps_exact_shape_and_phase_checks() {
    let (_scratch, p, path, _) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let c = &reader.connection;
    let start = object!({"command":{"arguments":{"source":"é.py","targets":[{"task_path":"unit","output_name":null}]}}});
    let expected = object!({"operation":"trusted_builder","arguments":start["command"]["arguments"],"profile_id":p.profile_id,"trust_project":true});
    for field in ["operation", "arguments", "profile_id", "trust_project"] {
        let mut missing = expected.clone();
        missing.as_object_mut().unwrap().remove(field);
        assert!(!trusted_builder_matches(c, &p, &start, &missing).unwrap());
        let mut changed = expected.clone();
        changed[field] = Value::Null;
        assert!(!trusted_builder_matches(c, &p, &start, &changed).unwrap());
    }
    let mut extra = expected.clone();
    extra["unknown"] = Value::Null;
    assert!(!trusted_builder_matches(c, &p, &start, &extra).unwrap());
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    let work = read_operation::remaining_work(c);
    assert!(trusted_builder_matches(c, &p, &start, &expected).unwrap());
    assert_eq!(read_operation::remaining_work(c), work);
    read_operation::expire_after_native_phase(c, 1);
    let result = trusted_builder_matches(c, &p, &start, &expected);
    assert_eq!(result, Err(Error("ARTIFACT_DEADLINE")));
    assert_eq!(operation.finish(c, result), Err(Error("ARTIFACT_DEADLINE")));
    assert_eq!(c.total_changes(), 0);
}

#[test]
fn native_selection_rejection_rejects_rehashed_field_damage_cold_warm_and_after_repair() {
    let (_scratch, p, path, manifest) = fixture();
    let mut store = Store::open(&path, &p).unwrap();
    let args = object!({"targets":[{"task_path":"missing","output_name":null}]});
    let (source, _, _) =
        prepare_live_source_construction(&mut store, &p, &manifest, "run", None, Some(&args));
    let source_id = source["command_id"].as_str().unwrap();
    let original = store.reject_source_selection(source_id).unwrap();
    let sequence = original["committed_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    let c = &store.connection;
    let before = image(c);
    for field in [
        "source_status",
        "rejection_code",
        "construction_id",
        "construction_sequence",
        "workflow",
        "execution",
        "shutdown",
    ] {
        for warm in [false, true] {
            c.execute_batch("SAVEPOINT rejection_damage").unwrap();
            let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
            take_selection_rejection_copies();
            take_rejection_presentations();
            if warm {
                assert!(matches!(
                    verified_terminal_history(c, &p, source_id),
                    Ok(VerifiedSourceHistory::Rejected)
                ));
            }
            // Raw fixture corruption only; native callers never rewrite facts.
            let mut damaged = original.clone();
            damaged[field] = "wrong-native-value".into();
            let bytes = canonical(&damaged, &p).unwrap();
            c.execute(
                "UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE sequence=?1",
                params![sequence, bytes, identity::blob_digest(&bytes)],
            )
            .unwrap();
            let writes = c.total_changes();
            assert_eq!(
                file_outputs::read_fact(c, &p, sequence, "SOURCE_COMMAND_REJECTED", source_id)
                    .unwrap(),
                damaged
            );
            let result = verified_terminal_history(c, &p, source_id).map(drop);
            assert_eq!(
                operation.finish(c, result),
                Err(Error("CORRUPT_STORE")),
                "field {field} warm={warm}"
            );
            assert_eq!(c.total_changes(), writes);
            assert_eq!(take_selection_rejection_copies(), 0);
            assert_eq!(take_rejection_presentations(), 0);
            c.execute_batch("ROLLBACK TO rejection_damage; RELEASE rejection_damage")
                .unwrap();
            assert_eq!(image(c), before);
            let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
            assert!(matches!(
                verified_terminal_history(c, &p, source_id),
                Ok(VerifiedSourceHistory::Rejected)
            ));
            operation.finish(c, Ok(())).unwrap();
            assert_eq!(take_selection_rejection_copies(), 0);
            assert_eq!(take_rejection_presentations(), 0);
        }
    }
}
