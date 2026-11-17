//! Permission-delegate negative control over genuine native construction/admission.
use super::*;

/// The controller is paused with a real registered worker and armed effect.
/// This test connection changes no durable owner/launch state and rolls back
/// every writer invocation before the controller is allowed to release the gate.
#[test]
#[ignore = "requires the live private paired permission fixture"]
fn paired_blueprint_effect_permission_transaction_controls() {
    let path = std::path::PathBuf::from(std::env::var("RUSTFLOW_EFFECT_FIXTURE").unwrap());
    let p = flow_model::profile::parse(
        &std::fs::read(std::env::var("RUSTFLOW_EFFECT_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let id = std::env::var("RUSTFLOW_EFFECT_COMMAND").unwrap();
    let root = Root::open(&path, false).unwrap();
    let mut c = sqlite::connect(&root.sqlite_path().unwrap(), &p, true, false).unwrap();
    sqlite::validate_schema(&c).unwrap();
    check_header(&c, &header(&root, &p).unwrap().unwrap(), &p).unwrap();
    let owner = stamp(&c).unwrap();
    let snapshot = |c: &Connection| {
        let mut query = c.prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name").unwrap();
        let names = query
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        names
            .into_iter()
            .map(|name| {
                let mut query = c
                    .prepare(&format!(
                        "SELECT * FROM \"{}\" ORDER BY rowid",
                        name.replace('"', "\"\"")
                    ))
                    .unwrap();
                let columns = query.column_count();
                let rows = query
                    .query_map([], |row| {
                        (0..columns)
                            .map(|i| row.get::<_, rusqlite::types::Value>(i))
                            .collect::<Result<Vec<_>, _>>()
                    })
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();
                (name, rows)
            })
            .collect::<Vec<_>>()
    };
    let before = snapshot(&c);
    for case in ["valid", "stale-blueprint", "channel-before-blueprint"] {
        let tx = c.transaction().unwrap();
        let operation =
            read_operation::Operation::begin_at_root(&tx, &p, &root, std::time::Instant::now())
                .unwrap();
        let admission = runtime_admissions::load(&tx, &p, &id).unwrap().unwrap();
        assert!(
            admission["context"]["blueprint_validation"]["required_validator_ids"]
                .as_array()
                .is_some_and(|ids| !ids.is_empty())
        );
        effects::check_permission(&tx, &p, &admission).unwrap();
        on_permission(&tx, &p, &owner, &admission).unwrap();
        let mut launch =
            launch::read_body(&tx, &p, admission["launch_intent_id"].as_str().unwrap()).unwrap();
        let mut candidate_owner = owner.clone();
        if case != "valid" {
            candidate_owner.generation += 1;
        }
        if case == "channel-before-blueprint" {
            launch["process"]["channel_id"] = object!("wrong-channel");
        }
        let result = runtime_workers::on_permission(&tx, &p, &candidate_owner, &launch);
        let result = operation.finish(&tx, result);
        match case {
            "valid" => assert_eq!(result, Ok(())),
            "stale-blueprint" => assert_eq!(
                result,
                Err(Error("STALE_BLUEPRINT_VALIDATION_AUTHORIZATION"))
            ),
            _ => assert_eq!(result, Err(Error("CHANNEL_BINDING_MISMATCH"))),
        }
        tx.rollback().unwrap();
        assert_eq!(snapshot(&c), before, "complete writer rollback: {case}");
    }
}

#[test]
#[ignore = "requires a fresh completed native blueprint fixture and its exact profile"]
fn permission_rechecks_generation_of_exact_retained_validator_subject() {
    use std::{fs, path::PathBuf, time::Instant};
    let path = PathBuf::from(std::env::var("RUSTFLOW_BLUEPRINT_PERMISSION_FIXTURE").unwrap());
    let p = flow_model::profile::parse(
        &fs::read(std::env::var("RUSTFLOW_BLUEPRINT_PERMISSION_PROFILE").unwrap()).unwrap(),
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
    let operation =
        read_operation::Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
    let id: String = c
        .query_row(
            "SELECT command_id FROM runtime_admissions ORDER BY committed_sequence LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let admission = runtime_admissions::load(&c, &p, &id).unwrap().unwrap();
    assert!(admission["context"].get("blueprint_validation").is_some());
    let mut owner = stamp(&c).unwrap();
    on_permission(&c, &p, &owner, &admission).unwrap();
    let construction_id = admission["command"]["arguments"]["construction_id"]
        .as_str()
        .unwrap();
    let construction = constructions::read(&c, &p, construction_id)
        .unwrap()
        .unwrap();
    let sequence: i64 = construction["committed_sequence"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    verify_receipt(&c, &p, &construction, sequence, Some(&root)).unwrap();
    let mut missing_proof = (*construction).clone();
    let definition = &mut missing_proof["definition"];
    definition["payload"]
        .as_object_mut()
        .unwrap()
        .remove("blueprint_provenance");
    definition["record_id"] = object!(
        flow_model::identity::content_id("definition", &definition["payload"], p.limits).unwrap()
    );
    // Static shape/reporting retains NOT_RUN semantics; it grants no execution.
    flow_model::definition::validate_graph(definition, &p).unwrap();
    assert_eq!(
        flow_model::workflow::validate_definition(definition, &p),
        Err(Error("UNSUPPORTED_WORKFLOW_CONTRACT"))
    );
    assert_eq!(
        require_current(&missing_proof, &owner, &p),
        Err(Error("UNSUPPORTED_BUILDER_MODEL"))
    );
    assert_eq!(
        verify_receipt(&c, &p, &missing_proof, sequence, Some(&root)),
        Err(Error("UNSUPPORTED_BUILDER_MODEL"))
    );
    for field in ["component_lock_ids", "construction_observation_ids"] {
        let mut missing_reference = (*construction).clone();
        missing_reference["definition"]["payload"][field] = object!([]);
        assert!(verify_receipt(&c, &p, &missing_reference, sequence, Some(&root)).is_err());
    }
    for status in ["MISSING", "NOT_RUN", "FAIL", "STALE"] {
        let mut candidate = (*construction).clone();
        let instance =
            &mut candidate["definition"]["payload"]["blueprint_provenance"]["instances"][0];
        match status {
            "MISSING" => instance["validation_results"] = object!([]),
            "STALE" => {
                instance["validation_results"][0]["validator"]["source_digest"] =
                    object!(format!("sha256:{}", "2".repeat(64)))
            }
            _ => instance["validation_results"][0]["status"] = object!(status),
        }
        if matches!(status, "NOT_RUN" | "FAIL") {
            let payload = &mut candidate["definition"]["payload"];
            let proof = flow_model::blueprint::Provenance::parse(
                &payload["blueprint_provenance"],
                p.limits,
            )
            .unwrap();
            let (locks, observations, validators) = proof.references(p.limits).unwrap();
            payload["component_lock_ids"] = locks;
            payload["construction_observation_ids"] = observations;
            for task in payload["tasks"].as_array_mut().unwrap() {
                task["required_validator_ids"] =
                    object!(validators[task["path"].as_str().unwrap()]);
            }
        }
        // Same native captured-receipt verifier used by construction/history;
        // same current-authorization predicate used by admission/permission.
        assert!(
            verify_receipt(&c, &p, &candidate, sequence, Some(&root)).is_err(),
            "{status}"
        );
        assert!(require_current(&candidate, &owner, &p).is_err(), "{status}");
    }
    for field in ["config", "inputs", "construction_inputs"] {
        let mut candidate = (*construction).clone();
        candidate["definition"]["payload"]["blueprint_provenance"]["instances"][0][field] =
            object!({"changed":1});
        assert!(
            verify_receipt(&c, &p, &candidate, sequence, Some(&root)).is_err(),
            "{field}"
        );
        assert!(require_current(&candidate, &owner, &p).is_err(), "{field}");
    }
    for invalid in [object!([]), object!(["check:sha256:invalid"])] {
        let mut candidate = (*admission).clone();
        candidate["context"]["blueprint_validation"]["required_validator_ids"] = invalid;
        assert_eq!(
            on_permission(&c, &p, &owner, &candidate),
            Err(Error("BLUEPRINT_SUBJECT_MISMATCH"))
        );
    }
    // Inject the new authoritative owner stamp at the actual delegate boundary.
    // This is not a claim that an active writer's OS owner lock was stolen.
    owner.generation += 1;
    assert_eq!(
        on_permission(&c, &p, &owner, &admission),
        Err(Error("STALE_BLUEPRINT_VALIDATION_AUTHORIZATION"))
    );
    operation.finish(&c, Ok(())).unwrap();
    let original = (*construction).clone();
    drop(construction);
    drop(admission);
    drop(c);
    drop(_content);
    drop(_owner);
    let mut store = Store::open(&path, &p).unwrap();
    let owner = store.stamp();
    let mut bindings = original["bindings"].clone();
    let approval = store.approve_trusted_compile(&owner,
        "command:r128:00000000000000000000000000bc0001",
        &object!({"source_snapshot_ids":[bindings["source_id"]],"environment_id":bindings["environment_id"]})).unwrap();
    bindings["approval_id"] = approval["record"]["record_id"].clone();
    let id = "command:r128:00000000000000000000000000bc0002";
    let launch_id = "command:r128:00000000000000000000000000bc0003";
    let request = object!({"argv":["/bin/true"]});
    bindings["launch_id"] = object!(launch_id);
    bindings["launch_request_digest"] =
        object!(identity::blob_digest(&canonical(&request, &p).unwrap()));
    store
        .begin_construction(&owner, id, &original["command"], &bindings)
        .unwrap();
    let launch = store.begin_launch(launch_id, &request).unwrap();
    let process = object!({"pid":"123","start_ticks":"456","boot_id":"fixture-boot","containment":"fixture-namespace","channel_id":"fixture-channel"});
    store.register_launch(&launch, &process).unwrap();
    drop(store.permit_launch(&launch).unwrap());
    let exited = store
        .record_launch_exit(&launch, &process, Some(0), None)
        .unwrap();
    let mut definition = original["definition"].clone();
    let payload = &mut definition["payload"];
    payload["blueprint_provenance"]["approval_id"] = bindings["approval_id"].clone();
    let proof =
        flow_model::blueprint::Provenance::parse(&payload["blueprint_provenance"], p.limits)
            .unwrap();
    let (locks, observations, validators) = proof.references(p.limits).unwrap();
    payload["component_lock_ids"] = locks;
    payload["construction_observation_ids"] = observations;
    for task in payload["tasks"].as_array_mut().unwrap() {
        task["required_validator_ids"] = object!(validators[task["path"].as_str().unwrap()]);
    }
    definition["record_id"] =
        object!(identity::content_id("definition", &definition["payload"], p.limits).unwrap());
    let good = object!({"definition":definition,"source_map":original["source_map"],
        "implementation_identity":original["implementation_identity"],
        "implementation_descriptor":original["implementation_descriptor"],"process_receipt":exited});
    let before = state(&store.connection).unwrap();
    let mut invalid_map = good.clone();
    invalid_map["source_map"] = Value::Null;
    let preceding_error = store.commit_construction(&owner, id, &invalid_map);
    assert!(preceding_error.is_err());
    for missing in [
        "blueprint_provenance",
        "component_lock_ids",
        "construction_observation_ids",
        "required_validator_ids",
    ] {
        let mut proposal = good.clone();
        let payload = &mut proposal["definition"]["payload"];
        if missing == "blueprint_provenance" {
            payload.as_object_mut().unwrap().remove(missing);
        } else if missing == "required_validator_ids" {
            payload["tasks"][0][missing] = object!([]);
        } else {
            payload[missing] = object!([]);
        }
        proposal["definition"]["record_id"] = object!(
            identity::content_id("definition", &proposal["definition"]["payload"], p.limits)
                .unwrap()
        );
        // The existing pending-input/map boundary retains priority.
        let mut bad_map = proposal.clone();
        bad_map["source_map"] = Value::Null;
        assert_eq!(
            store.commit_construction(&owner, id, &bad_map),
            preceding_error
        );
        let result = store.commit_construction(&owner, id, &proposal);
        if missing == "blueprint_provenance" {
            assert_eq!(result, Err(Error("UNSUPPORTED_BUILDER_MODEL")));
        } else {
            assert!(result.is_err(), "{missing}");
        }
        assert_eq!(state(&store.connection).unwrap(), before);
    }
    store.commit_construction(&owner, id, &good).unwrap();
    // Full native validated history, not merely the authorization predicate.
    let operation = read_operation::Operation::begin_at_root(
        &store.connection,
        &p,
        &store.root,
        Instant::now(),
    )
    .unwrap();
    assert!(
        store
            .construction_outcome(id, &original["command"])
            .unwrap()
            .is_some()
    );
    operation.finish(&store.connection, Ok(())).unwrap();
}
