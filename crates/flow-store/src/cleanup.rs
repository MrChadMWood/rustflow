//! Durable lifecycle intent. Ordinary task execution remains the only executor.
use super::*;
use super::{json_read::JsonRead, task_command::TaskCommand};
use crate::storage_format;
use flow_model::cleanup::{
    ResourceObservation, ResourceObservationState, ResourceScopeDeclaration,
};

const KIND: &str = "RESOURCE_SCOPE_INTENDED";
#[cfg(test)]
#[path = "cleanup_controls.rs"]
pub(super) mod controls;
#[cfg(test)]
#[path = "cleanup/raw_context_tests.rs"]
mod raw_context_tests;

struct IntentOrigin<'a> {
    sequence: i64,
    owner: &'a OwnerStamp,
}

fn role_key(construction: &Value, task: &str, p: &OperationalProfile) -> Result<String, Error> {
    identity::content_id(
        "contract",
        &object!({"role":"CLEANUP:1","construction_id":construction,"task_path":task}),
        p.limits,
    )
}

fn slot_key(command: &str) -> String {
    format!("cleanup-slot:{command}")
}

fn require(c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
    let workspace: String = c
        .query_row(
            "SELECT workspace_id FROM workspace_header WHERE singleton=1",
            [],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    let genesis = file_outputs::read_fact(c, p, 1, "WORKSPACE_INITIALIZED", &workspace)?;
    if genesis["record_contracts"]["required_contracts"].get(storage_format::RESOURCE_SCOPE)
        != Some(&object!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

fn derive(
    command: &Value,
    definition: &Value,
    commands: &Value,
    run: &Value,
    origin: IntentOrigin<'_>,
    p: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Option<Value>, Error> {
    let IntentOrigin { sequence, owner } = origin;
    let Some(raw) = command["arguments"].get("resource_scope") else {
        return Ok(None);
    };
    let scope = ResourceScopeDeclaration::parse(raw, p.limits)?;
    scope.validate_invocation(command, definition, p, charge)?;
    let setup = commands
        .get(scope.setup_task())
        .and_then(Value::as_str)
        .ok_or(Error("INVALID_WORKFLOW_SCOPE"))?;
    if commands
        .as_object()
        .ok_or(Error("INVALID_WORKFLOW_SCOPE"))?
        .values()
        .any(|id| id == scope.cleanup_command_id())
        || command["command_id"] == scope.cleanup_command_id()
    {
        return Err(Error("INTENT_COLLISION"));
    }
    let key = role_key(
        &command["arguments"]["construction_id"],
        scope.cleanup_task(),
        p,
    )?;
    Ok(Some(
        object!({"version":1,"scope_id":key,"workflow_id":command["command_id"],
        "workflow_sequence":sequence.to_string(),"production_run_id":run,"construction_id":command["arguments"]["construction_id"],
        "construction_request_digest":command["arguments"]["construction_request_digest"],
        "definition_id":definition["record_id"],"setup_command_id":setup,"declaration":raw,
        "state":"PENDING","incarnation":owner.incarnation,"owner_generation":owner.generation.to_string(),
        "committed_sequence":sequence.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?.to_string()}),
    ))
}

pub(super) fn prepare(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    definition: &Value,
    commands: &Value,
    run: &Value,
    sequence: i64,
) -> Result<Option<Value>, Error> {
    if command["arguments"].get("resource_scope").is_none() {
        return Ok(None);
    }
    require(c, p)?;
    let body = derive(
        command,
        definition,
        commands,
        run,
        IntentOrigin {
            sequence,
            owner: &stamp(c)?,
        },
        p,
        &mut |n| read_operation::step(c, n),
    )?
    .ok_or(Error("INVALID_RESOURCE_SCOPE"))?;
    let scope = ResourceScopeDeclaration::parse(&body["declaration"], p.limits)?;
    let key = body["scope_id"]
        .as_str()
        .ok_or(Error("INVALID_RESOURCE_SCOPE"))?;
    let slot = scope.cleanup_command_id();
    let occupied: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND kind=?2) OR EXISTS(SELECT 1 FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key IN (?1,?3)) OR EXISTS(SELECT 1 FROM intents WHERE intent_id=?4) OR EXISTS(SELECT 1 FROM workflow_tasks WHERE command_id=?4)",
        params![key,KIND,slot_key(slot),slot],|r|r.get(0),
    ).map_err(db_error)?;
    if occupied || expansion_children::command_reserved(c, slot)? {
        return Err(Error("INTENT_COLLISION"));
    }
    Ok(Some(body))
}

pub(super) fn write(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    body: &Value,
) -> Result<(), Error> {
    let key = body["scope_id"]
        .as_str()
        .ok_or(Error("INVALID_RESOURCE_SCOPE"))?;
    let sequence = body["committed_sequence"]
        .as_str()
        .and_then(|s| s.parse().ok())
        .ok_or(Error("INVALID_RESOURCE_SCOPE"))?;
    let scope = ResourceScopeDeclaration::parse(&body["declaration"], p.limits)?;
    fact(c, sequence, owner, key, KIND, body, p)?;
    #[cfg(test)]
    controls::scope_fact_reached(c);
    projection(c, key, sequence, body, p)?;
    projection(c, &slot_key(scope.cleanup_command_id()), sequence, body, p)
}

// The fact is authority; both indexed projections must agree with it. Initial
// workflow validation calls this without recursively loading the workflow.
pub(super) fn verify_initial(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
) -> Result<(), Error> {
    verify_initial_parts(
        c,
        p,
        &initial["command"],
        &initial["construction"]["definition"],
        &initial["task_commands"],
        &initial["records"]["run"]["record_id"],
        InitialOrigin {
            sequence: json::FieldRead::Value(&initial["committed_sequence"]),
            incarnation: json::FieldRead::Value(&initial["incarnation"]),
            generation: json::FieldRead::Value(&initial["owner_generation"]),
        },
    )
}

pub(super) struct InitialOrigin<'a> {
    pub(super) sequence: json::FieldRead<'a>,
    pub(super) incarnation: json::FieldRead<'a>,
    pub(super) generation: json::FieldRead<'a>,
}

/// Candidate metadata stays borrowed until the original native requirement has
/// succeeded. Command, Definition and selected commands are already validated by
/// the caller; this verifier still rederives and reads independent scope authority.
pub(super) fn verify_initial_parts(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    definition: &Value,
    commands: &Value,
    run: &Value,
    origin: InitialOrigin<'_>,
) -> Result<(), Error> {
    if command["arguments"].get("resource_scope").is_none() {
        return Ok(());
    }
    require(c, p)?;
    let sequence = origin
        .sequence
        .text(Error("CORRUPT_STORE"))?
        .parse()
        .map_err(|_| Error("CORRUPT_STORE"))?;
    let expected = derive(
        command,
        definition,
        commands,
        run,
        IntentOrigin {
            sequence,
            owner: &OwnerStamp {
                incarnation: origin
                    .incarnation
                    .text(Error("CORRUPT_STORE"))?
                    .into_owned(),
                generation: origin
                    .generation
                    .text(Error("CORRUPT_STORE"))?
                    .parse()
                    .map_err(|_| Error("CORRUPT_STORE"))?,
            },
        },
        p,
        &mut |n| read_operation::step(c, n),
    )?
    .ok_or(Error("CORRUPT_STORE"))?;
    let actual = read(
        c,
        p,
        expected["scope_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )?
    .ok_or(Error("CORRUPT_STORE"))?;
    if actual != expected {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

fn read(c: &Connection, p: &OperationalProfile, key: &str) -> Result<Option<Value>, Error> {
    let mut statement = c
        .prepare(
            "SELECT sequence FROM facts WHERE entity_id=?1 AND kind=?2 ORDER BY sequence LIMIT 2",
        )
        .map_err(db_error)?;
    let sequences = statement
        .query_map(params![key, KIND], |r| r.get::<_, i64>(0))
        .map_err(db_error)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(db_error)?;
    let projected: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?1)",[key],|r|r.get(0)).map_err(db_error)?;
    if sequences.is_empty() {
        return if projected {
            Err(Error("CORRUPT_STORE"))
        } else {
            Ok(None)
        };
    }
    if sequences.len() != 1 || !projected {
        return Err(Error("CORRUPT_STORE"));
    }
    let sequence = sequences[0];
    let body = file_outputs::read_fact(c, p, sequence, KIND, key)?;
    let scope = ResourceScopeDeclaration::parse(&body["declaration"], p.limits)
        .map_err(|_| Error("CORRUPT_STORE"))?;
    let bytes = canonical(&body, p)?;
    if body["scope_id"] != key
        || body["committed_sequence"].as_str() != Some(sequence.to_string().as_str())
        || role_key(&body["construction_id"], scope.cleanup_task(), p)? != key
    {
        return Err(Error("CORRUPT_STORE"));
    }
    for projection_key in [key.to_owned(), slot_key(scope.cleanup_command_id())] {
        let valid: Option<bool> = c.query_row(
            "SELECT valid_from=?2 AND valid_to IS NULL AND tombstone=0 AND body=?3 AND body_digest=?4 FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?1 AND valid_to IS NULL",
            params![projection_key,sequence,bytes,identity::blob_digest(&bytes)],|r|r.get(0),
        ).optional().map_err(db_error)?;
        if valid != Some(true) {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    Ok(Some(body))
}

pub(super) fn command_reserved(c: &Connection, id: &str) -> Result<bool, Error> {
    c.query_row("SELECT EXISTS(SELECT 1 FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?1)",[slot_key(id)],|r|r.get(0)).map_err(db_error)
}

/// Derive cleanup role from native reservation, not a caller's claimed role.
/// The proof authenticates producer testimony; it is not an independent external
/// observer and grants no permission without the ordinary admission lifecycle.
pub(super) fn review_task(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
) -> Result<Option<Value>, Error> {
    check_task_reservation(c, p, command, None)
}

/// A later declaration does not rewrite the authority of an earlier completed
/// attempt. Fresh review/permission still applies the current reservation.
#[cfg(test)]
pub(super) fn verify_historical_admission(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    context: &Value,
    admission_sequence: i64,
) -> Result<(), Error> {
    verify_historical_admission_with_selectors(
        c,
        p,
        TaskCommand::Legacy(runtime_admissions::CommandView::Raw(command)),
        JsonRead::Value(context),
        admission_sequence,
    )
}

pub(super) fn verify_historical_admission_with_selectors(
    c: &Connection,
    p: &OperationalProfile,
    command: TaskCommand<'_>,
    context: JsonRead<'_>,
    admission_sequence: i64,
) -> Result<(), Error> {
    let proof = check_task_reservation_with_selectors(c, p, command, Some(admission_sequence))?;
    verify_historical_proof(proof.as_ref(), context)
}

fn verify_historical_proof(proof: Option<&Value>, context: JsonRead<'_>) -> Result<(), Error> {
    if !json_read::optional_equals(proof.map(JsonRead::Value), context.member("cleanup_scope")?)? {
        return Err(Error("CORRUPT_STORE"));
    }
    if let Some(proof) = proof {
        let cut = context
            .member("read_cut")?
            .ok_or(Error("CORRUPT_STORE"))?
            .text(Error("CORRUPT_STORE"))?
            .parse::<i64>()
            .ok()
            .ok_or(Error("CORRUPT_STORE"))?;
        for field in [
            "scope_sequence",
            "workflow_terminal_sequence",
            "setup_completion_sequence",
        ] {
            if proof[field]
                .as_str()
                .and_then(|s| s.parse::<i64>().ok())
                .is_none_or(|sequence| sequence > cut)
            {
                return Err(Error("CORRUPT_STORE"));
            }
        }
    }
    Ok(())
}

fn check_task_reservation(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    historical_sequence: Option<i64>,
) -> Result<Option<Value>, Error> {
    check_task_reservation_with_selectors(
        c,
        p,
        TaskCommand::Legacy(runtime_admissions::CommandView::Raw(command)),
        historical_sequence,
    )
}

fn check_task_reservation_with_selectors(
    c: &Connection,
    p: &OperationalProfile,
    command: TaskCommand<'_>,
    historical_sequence: Option<i64>,
) -> Result<Option<Value>, Error> {
    let path = command.path()?;
    let key = match command {
        // Keep arbitrary legacy Values and role_key's original encoder errors.
        TaskCommand::Legacy(command) => {
            role_key(&command.value()["arguments"]["construction_id"], &path, p)?
        }
        TaskCommand::Canonical(_) => {
            // Complete run-intent validation precedes this selector. Decode only
            // this scalar at the old role-key gate; selectors confer no authority.
            let construction = command
                .argument("construction_id")?
                .ok_or(Error("INVALID_COMMAND_INTENT"))?
                .text(Error("INVALID_COMMAND_INTENT"))?;
            role_key(&Value::String(construction.into_owned()), &path, p)?
        }
    };
    if let Some(body) = read(c, p, &key)? {
        let reserved_at = body["committed_sequence"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        if historical_sequence.is_some_and(|sequence| sequence < reserved_at) {
            // The later fact/projections are authenticated, but pulling their
            // workflow into this older proof can cycle through SOURCE history.
            if command.argument("cleanup_scope_id")?.is_some() {
                return Err(Error("CORRUPT_STORE"));
            }
            return Ok(None);
        }
        let id = body["workflow_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        let initial = workflows::initial(c, p, id)?.ok_or(Error("CORRUPT_STORE"))?;
        if command.argument("cleanup_scope_id")?.is_none() {
            return Err(Error("CLEANUP_ELIGIBILITY_REQUIRED"));
        }
        let scope = ResourceScopeDeclaration::parse(&body["declaration"], p.limits)?;
        if !command.argument_matches("cleanup_scope_id", &body["scope_id"])?
            || !json_read::indexed_matches(
                command.member("command_id")?,
                &object!(scope.cleanup_command_id()),
            )?
            || !command.argument_matches(
                "construction_request_digest",
                &body["construction_request_digest"],
            )?
            || command.argument("workflow_id")?.is_some()
        {
            return Err(Error("CLEANUP_SCOPE_MISMATCH"));
        }
        let terminal_sequence = workflows::verified_terminal_sequence(c, p, id)?
            .ok_or(Error("CLEANUP_PRODUCTION_NOT_TERMINAL"))?;
        let setup_id = body["setup_command_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let setup =
            task_completions::read(c, p, setup_id)?.ok_or(Error("CLEANUP_ACQUISITION_UNKNOWN"))?;
        if setup["execution"] != "SUCCEEDED"
            || setup["required_outputs"] != "COMPLETE"
            || setup["command"]["arguments"]["workflow_id"] != body["workflow_id"]
            || setup["run_id"] != initial["records"]["run"]["record_id"]
        {
            return Err(Error("CLEANUP_ACQUISITION_UNKNOWN"));
        }
        let output = &setup["outputs"][scope.handle_output()];
        let observation = &output["result"]["payload"]["value"];
        let acquired = ResourceObservation::parse(observation, p.limits)
            .map_err(|_| Error("CLEANUP_OWNERSHIP_UNPROVEN"))?;
        if acquired.state() != ResourceObservationState::Acquired
            || !acquired.matches_creator(
                setup["run_id"].as_str().ok_or(Error("CORRUPT_STORE"))?,
                setup["attempt_id"].as_str().ok_or(Error("CORRUPT_STORE"))?,
                setup["incarnation"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
            )
        {
            return Err(Error("CLEANUP_OWNERSHIP_UNPROVEN"));
        }
        let mut inputs = object!({});
        inputs[scope.handle_input()] = object!({"producer_command_id":setup_id,"output_name":scope.handle_output(),"result_id":output["result"]["record_id"]});
        if !command.argument_matches("input_results", &inputs)? {
            return Err(Error("CLEANUP_INPUT_MISMATCH"));
        }
        return Ok(Some(
            object!({"scope_id":body["scope_id"],"scope_sequence":body["committed_sequence"],
            "workflow_id":body["workflow_id"],"workflow_terminal_sequence":terminal_sequence.to_string(),
            "setup_command_id":setup_id,"setup_completion_sequence":setup["committed_sequence"],
            "setup_result_id":output["result"]["record_id"],"ownership_observation":observation}),
        ));
    }
    if command.argument("cleanup_scope_id")?.is_some() {
        return Err(Error("CLEANUP_SCOPE_MISMATCH"));
    }
    Ok(None)
}

const RESOLVED: &str = "RESOURCE_SCOPE_RESOLVED";

impl Store<'_> {
    /// Resolve trusted owned-release testimony from an already committed ordinary
    /// cleanup receipt. This never launches work or changes production outcomes.
    pub fn resolve_cleanup(&mut self, command: &Value) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.resolve_cleanup_inner(command);
        operation.finish(&self.connection, result)
    }

    fn resolve_cleanup_inner(&mut self, command: &Value) -> Result<Value, Error> {
        self.artifact_owner()?;
        flow_model::task_context::validate_run_intent(command, self.profile.limits)?;
        let proof = review_task(&self.connection, self.profile, command)?
            .ok_or(Error("CLEANUP_SCOPE_MISMATCH"))?;
        let scope_id = proof["scope_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        let scope_body =
            read(&self.connection, self.profile, scope_id)?.ok_or(Error("CORRUPT_STORE"))?;
        let scope =
            ResourceScopeDeclaration::parse(&scope_body["declaration"], self.profile.limits)?;
        // Resolution consumes an immutable native proof, not a public expanded
        // replay response. Keep full historical authentication and exact command
        // binding without cloning the complete receipt just to read its release.
        let Some(completion) =
            task_completions::read(&self.connection, self.profile, scope.cleanup_command_id())?
        else {
            let admitted: bool = self
                .connection
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM runtime_admissions WHERE command_id=?1)",
                    [scope.cleanup_command_id()],
                    |r| r.get(0),
                )
                .map_err(db_error)?;
            return Err(Error(if admitted {
                "CLEANUP_EXECUTION_UNCERTAIN"
            } else {
                "CLEANUP_NOT_COMPLETED"
            }));
        };
        if completion["request_digest"] != identity::blob_digest(&canonical(command, self.profile)?)
        {
            return Err(Error("INTENT_COLLISION"));
        }
        if completion["execution"] != "SUCCEEDED" || completion["required_outputs"] != "COMPLETE" {
            return Err(Error("CLEANUP_RELEASE_UNPROVEN"));
        }
        let release_result = &completion["outputs"][scope.release_output()]["result"];
        let acquired =
            ResourceObservation::parse(&proof["ownership_observation"], self.profile.limits)?;
        let released =
            ResourceObservation::parse(&release_result["payload"]["value"], self.profile.limits)
                .map_err(|_| Error("CLEANUP_RELEASE_UNPROVEN"))?;
        if released.state() != ResourceObservationState::Released
            || !released.same_resource(&acquired)
        {
            return Err(Error("CLEANUP_RELEASE_UNPROVEN"));
        }
        let identity = object!({"scope_id":scope_id,"scope_sequence":proof["scope_sequence"],
            "workflow_id":proof["workflow_id"],"workflow_terminal_sequence":proof["workflow_terminal_sequence"],
            "setup_result_id":proof["setup_result_id"],"cleanup_command_id":scope.cleanup_command_id(),
            "cleanup_completion_sequence":completion["committed_sequence"],"release_result_id":release_result["record_id"]});
        let prior: Option<i64> = self.connection.query_row("SELECT sequence FROM facts WHERE entity_id=?1 AND kind=?2 ORDER BY sequence LIMIT 1",
            params![scope_id,RESOLVED],|r|r.get(0)).optional().map_err(db_error)?;
        let key = format!("cleanup-resolution:{scope_id}");
        if let Some(sequence) = prior {
            let body = file_outputs::read_fact(
                &self.connection,
                self.profile,
                sequence,
                RESOLVED,
                scope_id,
            )?;
            exact_fields(
                body.as_object().ok_or(Error("CORRUPT_STORE"))?,
                &[
                    "state",
                    "identity",
                    "incarnation",
                    "owner_generation",
                    "profile_id",
                    "committed_sequence",
                ],
            )?;
            let bytes = canonical(&body, self.profile)?;
            let valid: bool = self.connection.query_row("SELECT (SELECT count(*) FROM facts WHERE entity_id=?1 AND kind=?2)=1 AND EXISTS(SELECT 1 FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?3 AND valid_from=?4 AND valid_to IS NULL AND tombstone=0 AND body=?5 AND body_digest=?6)",
                params![scope_id,RESOLVED,key,sequence,bytes,identity::blob_digest(&bytes)],|r|r.get(0)).map_err(db_error)?;
            if !valid
                || body["identity"] != identity
                || body["state"] != "RESOLVED"
                || body["profile_id"] != self.profile.profile_id
                || body["committed_sequence"].as_str() != Some(sequence.to_string().as_str())
                || completion["committed_sequence"]
                    .as_str()
                    .and_then(|s| s.parse::<i64>().ok())
                    .is_none_or(|cut| cut >= sequence)
            {
                return Err(Error("CORRUPT_STORE"));
            }
            return Ok(body);
        }
        let orphan: bool = self.connection.query_row("SELECT EXISTS(SELECT 1 FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?1)",[&key],|r|r.get(0)).map_err(db_error)?;
        if orphan {
            return Err(Error("CORRUPT_STORE"));
        }
        let before = state(&self.connection)?;
        let next = before["last_sequence"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .and_then(|n| n.checked_add(1))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let body = object!({"state":"RESOLVED","identity":identity,"incarnation":self.stamp.incarnation,
            "owner_generation":self.stamp.generation.to_string(),"profile_id":self.profile.profile_id,"committed_sequence":next.to_string()});
        let mut workspace = before.clone();
        workspace["last_sequence"] = next.to_string().into();
        let bytes = canonical(&body, self.profile)?
            .len()
            .checked_mul(3)
            .and_then(|n| n.checked_add(canonical(&workspace, self.profile).ok()?.len()))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        #[cfg(test)]
        controls::budget_reached(bytes);
        if bytes > self.profile.limit("transaction_batch_bytes")?
            || self.profile.limit("transaction_batch_events")? < 1
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        admit_write(&self.root, &self.connection, self.profile)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if stamp(&tx)? != self.stamp || state(&tx)? != before {
            return Err(Error("STALE_OWNER"));
        }
        read_operation::commit_handoff(&tx)?;
        fact(
            &tx,
            next,
            &self.stamp,
            scope_id,
            RESOLVED,
            &body,
            self.profile,
        )?;
        #[cfg(test)]
        controls::resolution_fact_reached(&tx);
        projection(&tx, &key, next, &body, self.profile)?;
        tx.execute(
            "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1",
            [next],
        )
        .map_err(db_error)?;
        projection(&tx, "workspace", next, &workspace, self.profile)?;
        tx.commit().map_err(db_error)?;
        Ok(body)
    }
}
