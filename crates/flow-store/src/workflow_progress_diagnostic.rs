//! One cold, read-only inner progress call on a preserved original-owner cut.
//! This does not acquire a writer generation or resume an expired invocation.
use super::*;
use std::time::Instant;

#[test]
#[ignore = "preserved stopping-state inner read diagnostic, not public entry or pair qualification"]
fn preserved_stopping_state_cold_progress() {
    let root = std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap();
    let profile_path = std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap();
    let workflow = std::env::var("INDEPENDENT_NATIVE2_WORKFLOW").unwrap();
    let profile_bytes = std::fs::read(profile_path).unwrap();
    let profile = flow_model::profile::parse(&profile_bytes, true).unwrap();
    let snapshot = Snapshot::open(std::path::Path::new(&root), &profile).unwrap();
    let connection = &snapshot.connection;
    let (incarnation, generation): (String, i64) = connection
        .query_row(
            "SELECT incarnation,generation FROM workspace_header WHERE singleton=1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    let owner = OwnerStamp {
        incarnation,
        generation,
    };
    let writes = connection.total_changes();
    let started = Instant::now();
    // Match the Store progress operation's first independent read allowance.
    // There is no prior operation to renew and no permission to run a worker.
    let operation =
        read_operation::Operation::begin_at_root(connection, &profile, &snapshot._root, started)
            .unwrap();
    let initial_work = read_operation::remaining_work(connection);
    let loaded = expansion_publication::load_workflow_context(
        connection,
        &profile,
        &snapshot._root,
        &workflow,
    );
    let context_elapsed_ns = started.elapsed().as_nanos().to_string();
    let context_work_remaining = read_operation::remaining_work(connection);
    let context_outcome = match &loaded {
        Ok(_) => "CONTEXT_PRESENT",
        Err(error) => error.0,
    };
    let result = loaded.and_then(|(initial, _cohort)| {
        let profile_owner = read_operation::cohort_context(connection)?
            .map(|context| context.profile_owner(connection))
            .transpose()?;
        progress_from_initial(
            connection,
            profile_owner.as_deref().unwrap_or(&profile),
            &owner,
            initial,
            true,
        )
        .map(|progress| {
            (
                progress.tasks().len(),
                progress.has_unresolved_tasks(),
                progress.classifications().count(),
            )
        })
    });
    let inner_work_remaining = read_operation::remaining_work(connection);
    let result = operation.finish(connection, result);
    let elapsed_ns = started.elapsed().as_nanos().to_string();
    assert_eq!(connection.total_changes(), writes);
    let (outcome, progress) = match result {
        Ok((tasks, unresolved, classifications)) => (
            "PROGRESS_PRESENT",
            object!({"tasks":tasks,"unresolved":unresolved,"classifications":classifications}),
        ),
        Err(error) => (error.0, Value::Null),
    };
    eprintln!(
        "COLD_PROGRESS_DIAGNOSTIC {}",
        object!({
            "scope":"preserved original-owner inner progress read, not Store acquisition/permission/whole-pair attribution",
            "outcome":outcome,"context_outcome":context_outcome,"progress":progress,
            "initial_work":initial_work,"context_work_remaining":context_work_remaining,
            "inner_work_remaining":inner_work_remaining,"context_elapsed_ns":context_elapsed_ns,
            "elapsed_ns":elapsed_ns,"read_cut":snapshot.cut.to_string(),
            "writes":connection.total_changes()-writes,
            "reader_lifetime_ms":profile.limit("reader_lifetime_ms").unwrap(),
            "owner_invocation_ms":profile.limit("invocation_deadline_ms").unwrap()
        })
    );
}

/// Follow the read portion of commit_task_completion_bounded, not the ordinary
/// progress loader. This deliberately does not mint a Store owner or fabricate
/// the lost in-memory proposal/process capabilities from a failed invocation.
#[test]
#[ignore = "preserved completion-admission read diagnostic, not publication or live failure attribution"]
fn preserved_stopping_state_completion_admission() {
    let root = std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap();
    let profile_path = std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap();
    let workflow = std::env::var("INDEPENDENT_NATIVE2_WORKFLOW").unwrap();
    let admission_id = std::env::var("INDEPENDENT_NATIVE2_ADMISSION").unwrap();
    let profile_bytes = std::fs::read(profile_path).unwrap();
    let profile = flow_model::profile::parse(&profile_bytes, true).unwrap();
    let snapshot = Snapshot::open(std::path::Path::new(&root), &profile).unwrap();
    let connection = &snapshot.connection;
    let writes = connection.total_changes();
    let started = Instant::now();
    let operation =
        read_operation::Operation::begin_at_root(connection, &profile, &snapshot._root, started)
            .unwrap();
    let initial_work = read_operation::remaining_work(connection);
    let mut phase = "initial";
    let mut checkpoints = Vec::new();
    let result = (|| {
        let initial = workflows::initial(connection, &profile, &workflow)?
            .map(WorkflowInitialView::without_static_seal)
            .ok_or(Error("CORRUPT_STORE"))?;
        checkpoints
            .push(object!({"phase":phase,"remaining":read_operation::remaining_work(connection)}));
        phase = "dependency";
        let _cohort =
            expansion_publication::enter_initial_dependency(connection, &profile, &initial)?;
        checkpoints
            .push(object!({"phase":phase,"remaining":read_operation::remaining_work(connection)}));
        phase = "admission";
        let profile_owner = read_operation::cohort_context(connection)?
            .map(|context| context.profile_owner(connection))
            .transpose()?;
        let profile = profile_owner.as_deref().unwrap_or(&profile);
        // The live caller checks its Store owner/stamp before this read and
        // compares the returned value with its genuine token afterwards. Neither
        // capability is reconstructed here; the native admission reader is real.
        let admission = runtime_admissions::load(connection, profile, &admission_id)?;
        Ok(admission.is_some())
    })();
    let remaining = read_operation::remaining_work(connection);
    let result = operation.finish(connection, result);
    assert_eq!(connection.total_changes(), writes);
    let (outcome, present) = match result {
        Ok(present) => ("ADMISSION_READ_FINISHED", Some(present)),
        Err(error) => (error.0, None),
    };
    eprintln!(
        "COMPLETION_ADMISSION_DIAGNOSTIC {}",
        object!({
            "scope":"passive completion read-prefix only; no Store owner/token/proposal/publication or live failure attribution",
            "outcome":outcome,"admission_present":present,"phase":phase,
            "initial_work":initial_work,"remaining":remaining,"checkpoints":checkpoints,
            "elapsed_ns":started.elapsed().as_nanos().to_string(),
            "read_cut":snapshot.cut.to_string(),"writes":connection.total_changes()-writes
        })
    );
}
