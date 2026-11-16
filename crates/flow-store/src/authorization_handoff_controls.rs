//! Read-only native public-writer history, except one explicitly rolled-back
//! mutation. These are handoff controls, not a mapped live permission fault matrix.
use super::*;

fn fixture() -> (Root, Connection, OperationalProfile, String, String) {
    let path = std::env::var("LAUNCH_CONTROL_FIXTURE").unwrap();
    let p = flow_model::profile::parse(
        &std::fs::read(std::env::var("LAUNCH_CONTROL_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let verified = Snapshot::open(Path::new(&path), &p).unwrap();
    drop(verified);
    let root = Root::open(Path::new(&path), false).unwrap();
    let c = Connection::open(root.sqlite_path().unwrap()).unwrap();
    let workflow = c
        .query_row("SELECT command_id FROM workflows", [], |row| row.get(0))
        .unwrap();
    let command = c
        .query_row(
            "SELECT command_id FROM runtime_admissions ORDER BY committed_sequence DESC LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    (root, c, p, workflow, command)
}

#[test]
#[ignore = "requires an owned complete native writer fixture; no execution"]
fn native_admission_handoff_binds_every_token_field_and_full_profile() {
    let (root, c, p, workflow, command) = fixture();
    let op =
        read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now()).unwrap();
    let (_, scope) =
        expansion_publication::load_workflow_context(&c, &p, &root, &workflow).unwrap();
    let profile = read_operation::cohort_context(&c)
        .unwrap()
        .unwrap()
        .profile_owner(&c)
        .unwrap();
    let body = load(&c, &profile, &command).unwrap().unwrap();
    let launch =
        launch::CurrentLaunch::read(&c, &profile, body["launch_intent_id"].as_str().unwrap())
            .unwrap();
    let current = CurrentAdmission::read(&c, &profile, &command, &launch).unwrap();
    assert_eq!(*current.admission, *body);
    current
        .require_identity(
            &c,
            &profile,
            &identity::blob_digest(&canonical(&body, &profile).unwrap()),
        )
        .unwrap();
    for (field, replacement) in [
        ("resources", object!({"substituted":true})),
        ("binding", object!({"substituted":true})),
        ("context", object!({"substituted":true})),
        ("command", object!({"substituted":true})),
    ] {
        let mut changed = (*body).clone();
        changed[field] = replacement;
        let digest = identity::blob_digest(&canonical(&changed, &profile).unwrap());
        assert_eq!(
            current
                .require_identity(&c, &profile, &digest)
                .unwrap_err()
                .0,
            "ADMISSION_BINDING_MISMATCH"
        );
    }
    let mut different = p.clone();
    different.query_rows += 1;
    assert_eq!(
        current.check(&c, &different).unwrap_err().0,
        "PROFILE_CONFLICT"
    );
    drop(scope);
    op.finish(&c, Ok(())).unwrap();
}

#[test]
#[ignore = "requires a private complete native writer fixture; no execution"]
fn native_admission_handoff_rejects_same_cut_rollback_and_finished_operation() {
    let (root, c, p, workflow, command) = fixture();
    let op =
        read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now()).unwrap();
    let (_, scope) =
        expansion_publication::load_workflow_context(&c, &p, &root, &workflow).unwrap();
    let profile = read_operation::cohort_context(&c)
        .unwrap()
        .unwrap()
        .profile_owner(&c)
        .unwrap();
    let body = load(&c, &profile, &command).unwrap().unwrap();
    let launch =
        launch::CurrentLaunch::read(&c, &profile, body["launch_intent_id"].as_str().unwrap())
            .unwrap();
    let current = CurrentAdmission::read(&c, &profile, &command, &launch).unwrap();
    let cut = publication::cut(&c).unwrap();
    c.execute_batch("BEGIN IMMEDIATE; UPDATE runtime_admissions SET body=body; ROLLBACK;")
        .unwrap();
    assert_eq!(publication::cut(&c).unwrap(), cut);
    assert_eq!(current.check(&c, &profile).unwrap_err().0, "CORRUPT_STORE");
    drop(scope);
    op.finish(&c, Ok(())).unwrap();
    let later =
        read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now()).unwrap();
    assert_eq!(
        current.check(&c, &p).unwrap_err().0,
        "INVALID_READ_OPERATION"
    );
    later.finish(&c, Ok(())).unwrap();
}

#[test]
#[ignore = "requires a fresh owned native writer fixture; raw/owned parity, no execution"]
fn native_raw_admission_handoff_preserves_data_debits_and_origin_refusals() {
    let (root, c, p, workflow, command) = fixture();
    // Fixture observation only. Neither this SQL row nor decoding it creates a
    // native admission/launch capability. Both paths below do complete reads.
    let bytes: Vec<u8> = c
        .query_row(
            "SELECT body FROM runtime_admissions WHERE command_id=?1",
            [&command],
            |row| row.get(0),
        )
        .unwrap();
    let expected = json::parse(&bytes, p.limits).unwrap();
    let digest = identity::blob_digest(&bytes);
    let mut debits = Vec::new();
    for raw in [false, true] {
        // Independent API invocations, not renewed budgets within one read.
        let op = read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now())
            .unwrap();
        let (_, scope) =
            expansion_publication::load_workflow_context(&c, &p, &root, &workflow).unwrap();
        let profile = read_operation::cohort_context(&c)
            .unwrap()
            .unwrap()
            .profile_owner(&c)
            .unwrap();
        let launch = launch::CurrentLaunch::read(
            &c,
            &profile,
            expected["launch_intent_id"].as_str().unwrap(),
        )
        .unwrap();
        let before = read_operation::remaining_work(&c);
        if raw {
            let current =
                CurrentAdmission::<RawAdmissionData>::read_raw(&c, &profile, &command, &launch)
                    .unwrap();
            current.require_identity(&c, &profile, &digest).unwrap();
            debits.push(before - read_operation::remaining_work(&c));
            assert_eq!(current.admission.as_bytes(), bytes);
            assert!(current.admission.view().equals_value(&expected).unwrap());
            let binding = current.admission.binding();
            assert_eq!(
                object!({"channel_id":binding.channel_id,
                "incarnation":binding.incarnation,"owner_generation":binding.owner_generation.to_string(),
                "run_id":binding.run_id,"attempt_id":binding.attempt_id,
                "segment_id":binding.segment_id,"task_path":binding.task_path}),
                expected["binding"]
            );
            for field in ["resources", "binding", "context", "command"] {
                let mut changed = expected.clone();
                changed[field] = object!({"substituted":true});
                let changed_digest = identity::blob_digest(&canonical(&changed, &profile).unwrap());
                assert_eq!(
                    current.require_identity(&c, &profile, &changed_digest),
                    Err(Error("ADMISSION_BINDING_MISMATCH"))
                );
            }
            let mut different = p.clone();
            different.query_rows += 1;
            assert_eq!(
                current.check(&c, &different),
                Err(Error("PROFILE_CONFLICT"))
            );
            let cut = publication::cut(&c).unwrap();
            c.execute_batch("BEGIN IMMEDIATE; UPDATE runtime_admissions SET body=body; ROLLBACK;")
                .unwrap();
            assert_eq!(publication::cut(&c).unwrap(), cut);
            assert_eq!(current.check(&c, &profile), Err(Error("CORRUPT_STORE")));
            drop(scope);
            op.finish(&c, Ok(())).unwrap();
            let later =
                read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now())
                    .unwrap();
            assert_eq!(current.check(&c, &p), Err(Error("INVALID_READ_OPERATION")));
            later.finish(&c, Ok(())).unwrap();
        } else {
            let current = CurrentAdmission::read(&c, &profile, &command, &launch).unwrap();
            current.require_identity(&c, &profile, &digest).unwrap();
            debits.push(before - read_operation::remaining_work(&c));
            assert_eq!(*current.admission, expected);
            drop(scope);
            op.finish(&c, Ok(())).unwrap();
        }
    }
    assert_eq!(
        debits[0], debits[1],
        "original explicit native debits, not CPU cost"
    );
}

#[test]
#[ignore = "read-only file-launch lookup work premise, not live authorization qualification"]
fn native_file_launch_lookup_reports_same_operation_work_cost() {
    let (root, c, p, workflow, _) = fixture();
    // Fixture selection only. The actual launch owner is independently read below.
    let launch_id: String = c
        .prepare("SELECT body FROM runtime_admissions ORDER BY committed_sequence")
        .unwrap()
        .query_map([], |row| row.get::<_, Vec<u8>>(0))
        .unwrap()
        .map(|row| json::parse(&row.unwrap(), p.limits).unwrap())
        .find(|body| {
            !flow_model::task_output::file_names(&body["context"]["declared_outputs"])
                .unwrap()
                .is_empty()
        })
        .unwrap()["launch_intent_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let writes = c.total_changes();
    let operation =
        read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now()).unwrap();
    let (_, scope) =
        expansion_publication::load_workflow_context(&c, &p, &root, &workflow).unwrap();
    let profile = read_operation::cohort_context(&c)
        .unwrap()
        .unwrap()
        .profile_owner(&c)
        .unwrap();
    let current = launch::CurrentLaunch::read(&c, &profile, &launch_id).unwrap();
    let before = read_operation::remaining_work(&c);
    let owned = launch::read_body(&c, &profile, &launch_id).unwrap();
    let old_cost = before - read_operation::remaining_work(&c);
    let before = read_operation::remaining_work(&c);
    let borrowed = current.body(&c, &profile, &launch_id).unwrap();
    let borrow_cost = before - read_operation::remaining_work(&c);
    assert_eq!(&owned, borrowed);
    assert!(
        borrow_cost <= old_cost,
        "this native fixture must not add work"
    );
    assert_eq!(c.total_changes(), writes);
    eprintln!(
        "FILE_LAUNCH_LOOKUP_WORK {}",
        object!({
            "launch_id":launch_id,"old_cost":old_cost,"borrow_cost":borrow_cost,
            "remaining_work":read_operation::remaining_work(&c),"writes":c.total_changes()-writes,
            "scope":"same-operation lookup premise on terminal native file launch; not whole authorization, live permission, earlier-error equivalence or memory bound"
        })
    );
    drop(scope);
    operation.finish(&c, Ok(())).unwrap();
}
