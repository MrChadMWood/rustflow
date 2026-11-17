//! Permission-delegate negative control over genuine native construction/admission.
use super::*;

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
    check_header(&c, &descriptor).unwrap();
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
}
