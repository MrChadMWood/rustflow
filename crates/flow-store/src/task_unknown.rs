//! Lost task proposals remain UNKNOWN even after committed local process exit.
//! This metadata-only operation retains the original admission and reservations.
use super::*;

const KIND: &str = "WORKFLOW_TASK_UNKNOWN_RECONCILED";

#[cfg(test)]
#[path = "task_unknown_controls.rs"]
pub(super) mod controls;

fn number(value: &Value) -> Result<i64, Error> {
    let value = flow_model::worker::unsigned(value.as_str().ok_or(Error("CORRUPT_STORE"))?)
        .map_err(|_| Error("CORRUPT_STORE"))?;
    i64::try_from(value).map_err(|_| Error("CORRUPT_STORE"))
}

fn require(c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
    let contracts = invocation_budgets::contracts(c, p)?;
    if contracts["record_contracts"]["required_contracts"]
        .get(crate::storage_format::TASK_UNKNOWN_RECONCILIATION)
        != Some(&object!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

fn key(command: &str) -> String {
    format!("task-unknown:{command}")
}

fn initial(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    path: &str,
) -> Result<(WorkflowInitialView, String), Error> {
    flow_model::workflow::validate_request(command, p)?;
    let workflow = command["command_id"]
        .as_str()
        .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?;
    let initial = workflows::initial(c, p, workflow)?.ok_or(Error("WORKFLOW_NOT_FOUND"))?;
    if initial["request_digest"] != identity::blob_digest(&canonical(command, p)?) {
        return Err(Error("INTENT_COLLISION"));
    }
    // This first reconciliation lane addresses selected authored tasks only.
    // Generated membership and SOURCE ownership need their own complete joins.
    let id = initial["task_commands"]
        .get(path)
        .and_then(Value::as_str)
        .ok_or(Error("WORKFLOW_TASK_NOT_SELECTED"))?
        .to_owned();
    let policy = command["arguments"]
        .get("invocation_policy")
        .ok_or(Error("INVOCATION_RECOVERY_FORBIDDEN"))?;
    if !flow_model::invocation_budget::InvocationPolicy::parse(policy, p)?.permits_recovery() {
        return Err(Error("INVOCATION_RECOVERY_FORBIDDEN"));
    }
    Ok((initial, id))
}

fn fact_reference(
    c: &Connection,
    p: &OperationalProfile,
    sequence: i64,
    kind: &str,
    id: &str,
) -> Result<Value, Error> {
    let body = file_outputs::read_fact(c, p, sequence, kind, id)?;
    Ok(object!({"committed_sequence":sequence.to_string(),
        "digest":identity::blob_digest(&canonical(&body,p)?)}))
}

/// Reconstruct from authenticated native evidence, not from the caller's claimed
/// outcome or the process exit code. The evidence cut never consults a live clock.
fn derive(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    path: &str,
    id: &str,
    cut: i64,
) -> Result<Value, Error> {
    let segment = invocation_segments::at_cut(c, p, initial, cut)?;
    let admission = runtime_admissions::load(c, p, id)?.ok_or(Error("TASK_NOT_ADMITTED"))?;
    if task_proposals::load(c, p, id)?.is_some() {
        return Err(Error("TASK_PROPOSAL_AVAILABLE"));
    }
    if task_completions::read(c, p, id)?.is_some() {
        return Err(Error("TASK_ALREADY_COMPLETED"));
    }
    let active: bool = c.query_row(
        "SELECT state='ADMITTED' AND terminal_sequence IS NULL FROM runtime_admissions WHERE command_id=?1",
        [id], |row| row.get(0),
    ).map_err(db_error)?;
    let workflow = initial["command"]["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    if !active
        || admission["incarnation"] != initial["incarnation"]
        || number(&admission["owner_generation"])? != segment.generation
        || admission["context"]["workflow_scope"]["workflow_id"] != workflow
        || admission["binding"]["run_id"] != initial["records"]["run"]["record_id"]
        || admission["binding"]["task_path"] != path
        || number(&admission["committed_sequence"])? > cut
    {
        return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
    }
    let worker = runtime_workers::load(c, p, &admission)?;
    let launch_id = admission["launch_intent_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let launch = launch::read_body(c, p, launch_id)?;
    if launch["state"] != "QUIESCENT" {
        return Err(Error("UNFINISHED_LAUNCH"));
    }
    if worker["state"] != "PERMITTED"
        || launch["admission_command_id"] != id
        || launch["owner_generation"] != admission["owner_generation"]
        || launch["incarnation"] != admission["incarnation"]
        || number(&worker["committed_sequence"])? >= number(&launch["committed_sequence"])?
        || number(&launch["committed_sequence"])? > cut
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let generation = segment
        .generation
        .checked_add(1)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let sequence = cut.checked_add(2).ok_or(Error("RESOURCE_LIMIT"))?;
    Ok(
        object!({"kind":KIND,"mode":"METADATA_ONLY:1","state":"UNKNOWN",
        "reason":"COMPLETION_PROPOSAL_UNAVAILABLE:1","local_process":"QUIESCENT",
        "reservation":"HELD","external_effects":"UNRESOLVED","execution_authorized":false,
        "workflow_id":workflow,"workflow_request_digest":initial["request_digest"],
        "command_id":id,"task_path":path,"run_id":admission["binding"]["run_id"],
        "attempt_id":admission["binding"]["attempt_id"],"segment_id":admission["binding"]["segment_id"],
        "admission":fact_reference(c,p,number(&admission["committed_sequence"])? ,"TASK_ADMITTED",id)?,
        "worker_permission":fact_reference(c,p,number(&worker["committed_sequence"])? ,"TASK_EXECUTION_PERMITTED",admission["binding"]["segment_id"].as_str().ok_or(Error("CORRUPT_STORE"))?)?,
        "process_exit":fact_reference(c,p,number(&launch["committed_sequence"])? ,"LAUNCH_TRANSITION",launch_id)?,
        "previous_execution_segment":segment.reference,"previous_owner_generation":segment.generation.to_string(),
        "incarnation":initial["incarnation"],"owner_generation":generation.to_string(),
        "profile_id":p.profile_id,"evidence_cut":cut.to_string(),"committed_sequence":sequence.to_string()}),
    )
}

pub(super) fn read(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    path: &str,
    id: &str,
    cut: i64,
) -> Result<Option<Value>, Error> {
    let sequence: Option<i64> = c.query_row(
        "SELECT sequence FROM facts WHERE entity_id=?1 AND kind=?2 AND sequence<=?3 ORDER BY sequence DESC LIMIT 1",
        params![id,KIND,cut], |row| row.get(0),
    ).optional().map_err(db_error)?;
    let projection_key = key(id);
    let Some(sequence) = sequence else {
        let orphan: bool = c.query_row(
            "SELECT EXISTS(SELECT 1 FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?1 AND valid_from<=?2)",
            params![projection_key,cut], |row| row.get(0),
        ).map_err(db_error)?;
        return if orphan {
            Err(Error("CORRUPT_STORE"))
        } else {
            Ok(None)
        };
    };
    require(c, p)?;
    let body = file_outputs::read_fact(c, p, sequence, KIND, id)?;
    let evidence_cut = number(&body["evidence_cut"])?;
    if evidence_cut.checked_add(2) != Some(sequence)
        || body != derive(c, p, initial, path, id, evidence_cut)?
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let bytes = canonical(&body, p)?;
    let matching: bool = c.query_row(
        "SELECT (SELECT count(*) FROM (SELECT 1 FROM facts WHERE entity_id=?1 AND kind=?2 LIMIT 2))=1 AND (SELECT count(*) FROM (SELECT 1 FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?3 LIMIT 2))=1 AND EXISTS(SELECT 1 FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?3 AND valid_from=?4 AND valid_to IS NULL AND tombstone=0 AND body=?5 AND body_digest=?6)",
        params![id,KIND,projection_key,sequence,bytes,identity::blob_digest(&bytes)], |row|row.get(0),
    ).map_err(db_error)?;
    let acquired = file_outputs::read_fact(
        c,
        p,
        sequence - 1,
        "OWNER_ACQUIRED",
        initial["incarnation"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )?;
    let owner_matches: bool = c
        .query_row(
            "SELECT CAST(owner_generation AS TEXT)=?2 FROM facts WHERE sequence=?1",
            params![sequence - 1, body["owner_generation"].as_str()],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    if !matching || !owner_matches || acquired != object!({"generation":body["owner_generation"]}) {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(Some(body))
}

impl Snapshot<'_> {
    /// Passive UNKNOWN evidence only. No task completion or remote observation.
    pub fn workflow_task_unknown(
        &self,
        command: &Value,
        path: &str,
    ) -> Result<Option<Value>, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            read_operation::bind_root(&self.connection, self.profile, &self._root)?;
            let (initial, id) = initial(&self.connection, self.profile, command, path)?;
            let _cohort = expansion_publication::enter_initial_dependency(
                &self.connection,
                self.profile,
                &initial,
            )?;
            if number(&initial["committed_sequence"])? > self.cut {
                return Ok(None);
            }
            let result = read(
                &self.connection,
                self.profile,
                &initial,
                path,
                &id,
                self.cut,
            )?;
            if let Some(body) = &result {
                read_operation::response(self.profile, body)?;
            }
            Ok(result)
        })();
        operation.finish(&self.connection, result)
    }
}

impl Store<'_> {
    /// Record a lost proposal after authenticated local quiescence. Returns
    /// metadata, never an execution-capable Store; all reservations remain held.
    pub fn reconcile_quiescent_task_unknown(
        path: &Path,
        profile: &OperationalProfile,
        command: &Value,
        task_path: &str,
    ) -> Result<Value, Error> {
        admit(profile)?;
        let root = Root::open(path, false)?;
        root.filesystem(0)?;
        let owner = Owner::acquire(&root, false)?;
        owner.verify(&root)?;
        let header = header(&root, profile)?.ok_or(Error("INCOMPLETE_WORKSPACE"))?;
        if header["profile_id"] != profile.profile_id {
            return Err(Error("PROFILE_CONFLICT"));
        }
        let guard = ContentGuard::shared(&root, false)?;
        root.validate_database_files()?;
        let mut c = sqlite::connect(&root.sqlite_path()?, profile, true, false)?;
        sqlite::validate_schema(&c)?;
        check_header(&c, &header, profile)?;
        let operation = read_operation::Operation::begin(&c, profile, std::time::Instant::now())?;
        let result = reconcile(&root, &owner, &guard, &mut c, profile, command, task_path);
        operation.finish(&c, result)
    }
}

fn reconcile(
    root: &Root,
    owner: &Owner,
    guard: &ContentGuard,
    c: &mut Connection,
    p: &OperationalProfile,
    command: &Value,
    path: &str,
) -> Result<Value, Error> {
    read_operation::bind_root(c, p, root)?;
    require(c, p)?;
    let (initial, id) = initial(c, p, command, path)?;
    let cut = publication::cut(c)?;
    if let Some(prior) = read(c, p, &initial, path, &id, cut)? {
        read_operation::response(p, &prior)?;
        return Ok(prior);
    }
    launch::reject_unfinished(c, p)?;
    retention_state::reject_pending(c, p)?;
    file_outputs::ensure_free(c, p)?;
    source_commands::ensure_free(c, p)?;
    let workflow = command["command_id"]
        .as_str()
        .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?;
    let unrelated: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM runtime_admissions WHERE state='ADMITTED' AND command_id!=?1) OR EXISTS(SELECT 1 FROM workflows WHERE terminal_sequence IS NULL AND command_id!=?2)",
        params![id,workflow], |row| row.get(0),
    ).map_err(db_error)?;
    if unrelated {
        return Err(Error("RESOURCE_BUSY"));
    }
    if workflows::outcome(c, p, workflow)?.is_some() {
        return Err(Error("TASK_ALREADY_COMPLETED"));
    }
    let body = derive(c, p, &initial, path, &id, cut)?;
    let prior = stamp(c)?;
    if body["incarnation"] != prior.incarnation
        || number(&body["previous_owner_generation"])? != prior.generation
    {
        return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
    }
    let current = OwnerStamp {
        incarnation: prior.incarnation.clone(),
        generation: number(&body["owner_generation"])?,
    };
    let before = state(c)?;
    let sequence = number(&body["committed_sequence"])?;
    let acquired = object!({"generation":current.generation.to_string()});
    let mut workspace = before.clone();
    workspace["generation"] = current.generation.to_string().into();
    workspace["last_sequence"] = sequence.to_string().into();
    let bytes = write_canonical(&body, p)?;
    read_operation::response(p, &body)?;
    let batch = bytes
        .len()
        .checked_mul(2)
        .and_then(|n| n.checked_add(canonical(&acquired, p).ok()?.len()))
        .and_then(|n| n.checked_add(canonical(&workspace, p).ok()?.len()))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if batch > p.limit("transaction_batch_bytes")? || p.limit("transaction_batch_events")? < 2 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    owner.verify(root)?;
    guard.verify(root)?;
    admit_write(root, c, p)?;
    let tx = c
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(db_error)?;
    if stamp(&tx)? != prior || state(&tx)? != before {
        return Err(Error("STALE_OWNER"));
    }
    read_operation::commit_handoff(&tx)?;
    fact(
        &tx,
        sequence - 1,
        &current,
        &current.incarnation,
        "OWNER_ACQUIRED",
        &acquired,
        p,
    )?;
    fact(&tx, sequence, &current, &id, KIND, &body, p)?;
    tx.execute(
        "UPDATE workspace_header SET generation=?1,last_sequence=?2 WHERE singleton=1",
        params![current.generation, sequence],
    )
    .map_err(db_error)?;
    projection(&tx, &key(&id), sequence, &body, p)?;
    projection(&tx, "workspace", sequence, &workspace, p)?;
    tx.commit().map_err(db_error)?;
    Ok(body)
}
