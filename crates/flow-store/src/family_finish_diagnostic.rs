//! Read-only preparation kernels at a preserved pre-family-commit cut.
//! Does not acquire a Store owner, renew an invocation or publish a family.
use super::*;
use std::time::Instant;

#[test]
#[ignore = "preserved-cut family preparation diagnostic, not writer/pair qualification"]
fn preserved_stopping_state_family_preparation() {
    let root = std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap();
    let profile_path = std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap();
    let workflow = std::env::var("INDEPENDENT_NATIVE2_WORKFLOW").unwrap();
    let path = std::env::var("INDEPENDENT_NATIVE2_TASK_PATH").unwrap();
    let profile = flow_model::profile::parse(&std::fs::read(profile_path).unwrap(), true).unwrap();
    let snapshot = Snapshot::open(std::path::Path::new(&root), &profile).unwrap();
    let c = &snapshot.connection;
    let (incarnation, generation): (String, i64) = c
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
    let writes = c.total_changes();
    let started = Instant::now();
    let operation =
        read_operation::Operation::begin_at_root(c, &profile, &snapshot._root, started).unwrap();
    let initial_work = read_operation::remaining_work(c);
    let mut stages = Vec::new();
    let result = {
        let mut mark = |phase: &str| {
            stages.push(object!({
                "phase":phase,"elapsed_ns":started.elapsed().as_nanos().to_string(),
                "remaining_work":read_operation::remaining_work(c)
            }));
        };
        (|| -> Result<(usize, usize), Error> {
            // Same preparation order as the public finalizer, omitting only
            // its Store acquisition/owner entry and all mutation after preflight.
            mark("require.enter");
            require(c, &profile)?;
            mark("require.done");
            let initial =
                workflows::initial(c, &profile, &workflow)?.ok_or(Error("WORKFLOW_NOT_FOUND"))?;
            mark("initial.done");
            let _cohort = expansion_publication::enter_cohort_workflow(
                c,
                &profile,
                &snapshot._root,
                &initial,
            )?;
            let profile_owner = read_operation::cohort_context(c)?
                .map(|context| context.profile_owner(c))
                .transpose()?;
            let p = profile_owner.as_deref().unwrap_or(&profile);
            mark("cohort.done");
            if read(c, p, &initial, &path)?.is_some() {
                return Err(Error("DIAGNOSTIC_FAMILY_ALREADY_PRESENT"));
            }
            mark("prior_absent.done");
            mapped_invocation_authority::current(c, p, &initial, &owner)?;
            mark("authority.done");
            if workflows::outcome(c, p, &workflow)?.is_some() {
                return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
            }
            mark("outcome_absent.done");
            let binding = expansion_publication::template_binding(c, p, &workflow, &path)?;
            mark("binding.done");
            let last: i64 = c
                .query_row(
                    "SELECT last_sequence FROM workspace_header WHERE singleton=1",
                    [],
                    |row| row.get(0),
                )
                .map_err(db_error)?;
            let next = last.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
            mark("derive.enter");
            let body = derive(c, p, &initial, &binding, next)?;
            mark("derive.done");
            read_operation::response(&profile, &body)?;
            mark("response.done");
            let bytes = write_canonical(&body, &profile)?;
            mark("body_encoded.done");
            let mut workspace = state(c)?;
            workspace["last_sequence"] = next.to_string().into();
            read_operation::copy_value(c, &profile, &workspace, 0)?;
            let workspace = identity::CanonicalValue::new(&workspace, write_limits(&profile)?)?;
            read_operation::step(c, workspace.as_bytes().len())?;
            mark("workspace_prepared.done");
            if bytes
                .len()
                .checked_mul(2)
                .and_then(|n| n.checked_add(workspace.as_bytes().len()))
                .ok_or(Error("RESOURCE_LIMIT"))?
                > profile.limit("transaction_batch_bytes")?
                || profile.limit("transaction_batch_events")? < 1
            {
                return Err(Error("RESOURCE_LIMIT"));
            }
            mark("batch_bound.done");
            Ok((
                bytes.len(),
                body["children"]
                    .as_array()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .len(),
            ))
        })()
    };
    let inner_work_remaining = read_operation::remaining_work(c);
    let result = operation.finish(c, result);
    assert_eq!(c.total_changes(), writes);
    let (outcome, prepared) = match result {
        Ok((bytes, children)) => (
            "FAMILY_BODY_PREPARED",
            object!({"bytes":bytes,"children":children}),
        ),
        Err(error) => (error.0, Value::Null),
    };
    eprintln!(
        "FAMILY_FINISH_DIAGNOSTIC {}",
        object!({
            "scope":"read-only original-owner preparation kernels, not Store owner entry/commit/permission or original failure attribution",
            "outcome":outcome,"prepared":prepared,"stages":stages,
            "initial_work":initial_work,"inner_work_remaining":inner_work_remaining,
            "elapsed_ns":started.elapsed().as_nanos().to_string(),"read_cut":snapshot.cut.to_string(),
            "writes":c.total_changes()-writes,"reader_lifetime_ms":profile.limit("reader_lifetime_ms").unwrap(),
            "owner_invocation_ms":profile.limit("invocation_deadline_ms").unwrap()
        })
    );
}
