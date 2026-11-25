//! Native reference authentication borrows; presentation still owns a charged copy.
use super::*;

#[test]
fn native_source_history_borrows_reference_while_public_outcome_keeps_one_copy() {
    let (_scratch, p, path, manifest) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let c = &reader.connection;
    let before = image(c);
    for scenario in ["compile", "run"] {
        let case = &manifest["scenarios"][scenario];
        let source = case["source_command_id"].as_str().unwrap();
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        take_definition_reference_copies();
        for _ in 0..2 {
            let VerifiedSourceHistory::Completed(history) =
                verified_terminal_history(c, &p, source).unwrap()
            else {
                panic!("expected complete native history");
            };
            assert_eq!(history.start["command"]["command_id"], source);
            assert_eq!(
                history.sequence.to_string(),
                case["public_envelope"]["data"]["committed_sequence"]
                    .as_str()
                    .unwrap()
            );
            assert_eq!(history.join.workflow.is_some(), scenario == "run");
        }
        assert_eq!(
            take_definition_reference_copies(),
            0,
            "cold/warm native proof must not construct the reference"
        );
        operation.finish(c, Ok(())).unwrap();
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        take_definition_reference_copies();
        let data = outcome_prepared(c, &p, source).unwrap().unwrap();
        assert_eq!(
            data["definition_ref"],
            case["public_envelope"]["data"]["definition_ref"]
        );
        assert_eq!(
            take_definition_reference_copies(),
            1,
            "public presentation still builds its charged reference"
        );
        drop(data);
        operation.finish(c, Ok(())).unwrap();
        assert_eq!(c.total_changes(), 0);
        assert_eq!(image(c), before);
    }
}

#[test]
fn borrowed_definition_reference_requires_exact_native_fields_and_string_types() {
    let (_scratch, p, path, manifest) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let c = &reader.connection;
    let before = image(c);
    for scenario in ["compile", "run"] {
        let case = &manifest["scenarios"][scenario];
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        let start = initial(c, &p, case["source_command_id"].as_str().unwrap())
            .unwrap()
            .unwrap();
        let construction = constructions::read(c, &p, case["construction_id"].as_str().unwrap())
            .unwrap()
            .unwrap();
        let fields = definition_ref_fields(&start, &construction, &p).unwrap();
        let expected = &case["terminal_body"]["definition_ref"];
        assert_eq!(verify_definition_ref_fields(expected, &fields), Ok(()));
        for (field, _) in fields {
            let mut missing = expected.clone();
            missing.as_object_mut().unwrap().remove(field);
            assert_eq!(
                verify_definition_ref_fields(&missing, &fields),
                Err(Error("CORRUPT_STORE")),
                "missing {field}"
            );
            for value in [
                Value::Null,
                object!(1),
                object!([]),
                object!({}),
                object!("wrong-native-value"),
            ] {
                let mut changed = expected.clone();
                changed[field] = value;
                assert_eq!(
                    verify_definition_ref_fields(&changed, &fields),
                    Err(Error("CORRUPT_STORE")),
                    "changed {field}"
                );
            }
        }
        let mut extra = expected.clone();
        extra["unknown"] = Value::Null;
        for invalid in [
            extra,
            Value::Null,
            object!(1),
            object!([]),
            object!("not a reference"),
        ] {
            assert_eq!(
                verify_definition_ref_fields(&invalid, &fields),
                Err(Error("CORRUPT_STORE"))
            );
        }
        for field in ["source_id", "environment_id", "incarnation"] {
            let mut invalid = (*start).clone();
            invalid[field] = Value::Null;
            assert!(matches!(
                definition_ref_fields(&invalid, &construction, &p),
                Err(Error("CORRUPT_STORE"))
            ));
        }
        for (object, field) in [("children", "construction"), ("command", "workspace")] {
            let mut invalid = (*start).clone();
            invalid[object][field] = Value::Null;
            assert!(matches!(
                definition_ref_fields(&invalid, &construction, &p),
                Err(Error("CORRUPT_STORE"))
            ));
        }
        for field in ["request_digest", "definition"] {
            let mut invalid = (*construction).clone();
            if field == "definition" {
                invalid[field]["record_id"] = Value::Null;
            } else {
                invalid[field] = Value::Null;
            }
            assert!(matches!(
                definition_ref_fields(&start, &invalid, &p),
                Err(Error("CORRUPT_STORE"))
            ));
        }
        operation.finish(c, Ok(())).unwrap();
        assert_eq!(c.total_changes(), 0);
        assert_eq!(image(c), before);
    }
}

#[test]
fn borrowed_native_reference_preserves_zero_weight_failure_and_phase_expiry_fences() {
    let (_scratch, p, path, manifest) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let c = &reader.connection;
    let before = image(c);
    for scenario in ["compile", "run"] {
        let case = &manifest["scenarios"][scenario];
        let source = case["source_command_id"].as_str().unwrap();
        for expire in [false, true] {
            let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
            let start = initial(c, &p, source).unwrap().unwrap();
            let join = verify_join(c, &p, &start).unwrap();
            let terminal = read_terminal(c, &p, source).unwrap().unwrap();
            let workflow_sequence = join
                .workflow
                .as_ref()
                .map(|workflow| &workflow["committed_sequence"]);
            take_definition_reference_copies();
            let budget = read_operation::remaining_work(c);
            verify_native_terminal_reference(
                c,
                &p,
                &start,
                &join.construction,
                &terminal.body,
                terminal.sequence,
                workflow_sequence,
            )
            .unwrap();
            assert_eq!(
                read_operation::remaining_work(c),
                budget,
                "borrowed comparison adds no numerical weight"
            );
            if expire {
                // The next phase is precisely the comparison under test, not
                // an earlier hash/parse/validation phase in fixture setup.
                read_operation::expire_after_native_phase(c, 1);
            } else {
                assert_eq!(
                    read_operation::step(c, budget + 1),
                    Err(Error("RESOURCE_LIMIT"))
                );
            }
            let expected = if expire {
                Error("ARTIFACT_DEADLINE")
            } else {
                Error("RESOURCE_LIMIT")
            };
            let result = verify_native_terminal_reference(
                c,
                &p,
                &start,
                &join.construction,
                &terminal.body,
                terminal.sequence,
                workflow_sequence,
            );
            assert_eq!(
                result,
                Err(expected),
                "the raw phase result must refuse before outer finish"
            );
            assert_eq!(operation.finish(c, result), Err(expected));
            assert_eq!(take_definition_reference_copies(), 0);
            assert_eq!(c.total_changes(), 0);
            assert_eq!(image(c), before);
            let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
            assert!(matches!(
                verified_terminal_history(c, &p, source),
                Ok(VerifiedSourceHistory::Completed(_))
            ));
            assert_eq!(take_definition_reference_copies(), 0);
            operation.finish(c, Ok(())).unwrap();
        }
    }
}

#[test]
fn native_history_rejects_rehashed_reference_field_damage_cold_warm_and_after_repair() {
    let (_scratch, p, path, manifest) = fixture();
    let mut reader = Snapshot::open(&path, &p).unwrap();
    // Deliberately writable connection for fixture fault injection only. The
    // production passive Snapshot connection remains read-only.
    reader.connection = Connection::open(path.join("metadata.sqlite")).unwrap();
    let c = &reader.connection;
    let before = image(c);
    for scenario in ["compile", "run"] {
        let case = &manifest["scenarios"][scenario];
        let source = case["source_command_id"].as_str().unwrap();
        let sequence = case["terminal_sequence"].as_i64().unwrap();
        for field in case["terminal_body"]["definition_ref"]
            .as_object()
            .unwrap()
            .keys()
        {
            for warm in [false, true] {
                c.execute_batch("SAVEPOINT reference_damage").unwrap();
                let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
                take_definition_reference_copies();
                if warm {
                    assert!(matches!(
                        verified_terminal_history(c, &p, source),
                        Ok(VerifiedSourceHistory::Completed(_))
                    ));
                }
                let mut damaged = case["terminal_body"].clone();
                damaged["definition_ref"][field] = "wrong-native-value".into();
                let bytes = canonical(&damaged, &p).unwrap();
                c.execute(
                    "UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE sequence=?1",
                    params![sequence, bytes, identity::blob_digest(&bytes)],
                )
                .unwrap();
                let writes = c.total_changes();
                assert_eq!(
                    file_outputs::read_fact(c, &p, sequence, "SOURCE_COMMAND_COMPLETED", source)
                        .unwrap(),
                    damaged,
                    "rehashed fact must reach semantic verification"
                );
                let result = verified_terminal_history(c, &p, source).map(drop);
                assert_eq!(
                    operation.finish(c, result),
                    Err(Error("CORRUPT_STORE")),
                    "field {field} warm={warm}"
                );
                assert_eq!(take_definition_reference_copies(), 0);
                assert_eq!(c.total_changes(), writes);
                c.execute_batch("ROLLBACK TO reference_damage; RELEASE reference_damage")
                    .unwrap();
                assert_eq!(image(c), before);
                let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
                assert!(matches!(
                    verified_terminal_history(c, &p, source),
                    Ok(VerifiedSourceHistory::Completed(_))
                ));
                assert_eq!(take_definition_reference_copies(), 0);
                operation.finish(c, Ok(())).unwrap();
            }
        }
    }
}
