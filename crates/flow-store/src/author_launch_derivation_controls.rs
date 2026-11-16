//! AUTHOR supplement: genuine construction owner, no permission/token factory.
use super::*;
use std::time::Instant;

#[test]
#[ignore = "requires a private LAUNCH_CONTROL_FIXTURE and profile"]
fn native_construction_derivation_compares_callable_and_outputs() {
    let path = std::path::PathBuf::from(std::env::var("LAUNCH_CONTROL_FIXTURE").unwrap());
    let profile = flow_model::profile::parse(
        &std::fs::read(std::env::var("LAUNCH_CONTROL_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let root = Root::open(&path, false).unwrap();
    let c = Connection::open(root.sqlite_path().unwrap()).unwrap();
    let bytes: Vec<u8> = c
        .query_row(
            "SELECT body FROM runtime_admissions WHERE state='ADMITTED'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    let command = &body["command"];
    let before: (i64, i64, i64) = c.query_row(
        "SELECT (SELECT max(sequence) FROM facts),(SELECT count(*) FROM runtime_workers),(SELECT count(*) FROM runtime_admissions)",
        [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap();
    for changed_field in [None, Some("callable"), Some("declared_outputs")] {
        let operation =
            read_operation::Operation::begin_at_root(&c, &profile, &root, Instant::now()).unwrap();
        let (_, guard) = expansion_publication::load_workflow_context(
            &c,
            &profile,
            &root,
            command["arguments"]["workflow_id"].as_str().unwrap(),
        )
        .unwrap();
        assert!(guard.is_some());
        let context = read_operation::cohort_context(&c).unwrap().unwrap();
        let owner = context.profile_owner(&c).unwrap();
        let construction = constructions::read(
            &c,
            &owner,
            command["arguments"]["construction_id"].as_str().unwrap(),
        )
        .unwrap()
        .unwrap();
        let mut offered = body["context"].clone();
        match changed_field {
            Some("callable") => offered["callable"]["qualname"] = "different_valid_callable".into(),
            Some("declared_outputs") => offered["declared_outputs"] = object!({}),
            None => (),
            _ => unreachable!(),
        }
        task_context::validate_context_fields(&offered).unwrap();
        let result = credential_reports::derive_with_construction(
            &c,
            &owner,
            runtime_admissions::CommandView::Raw(command),
            &offered,
            &construction,
        );
        if changed_field.is_some() {
            assert_ne!(offered, body["context"]);
            assert_eq!(result.unwrap_err().0, "CREDENTIAL_DRIVER_BINDING_MISMATCH");
        } else {
            assert_eq!(result.unwrap(), body["context"]["driver_authorization"]);
        }
        drop(guard);
        operation.finish(&c, Ok(())).unwrap();
    }
    let after: (i64, i64, i64) = c.query_row(
        "SELECT (SELECT max(sequence) FROM facts),(SELECT count(*) FROM runtime_workers),(SELECT count(*) FROM runtime_admissions)",
        [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap();
    assert_eq!(before, after);
}
