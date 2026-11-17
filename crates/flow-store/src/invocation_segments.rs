//! Explicit successor segments beneath the existing fenced Store. Initial intent
//! and every successor remain immutable; no task attempt is reset or retried here.
use super::*;
use flow_model::invocation_budget::{ClockObservation, InvocationPolicy};

const KIND: &str = "WORKFLOW_INVOCATION_SEGMENT_ACQUIRED";

#[cfg(test)]
#[path = "invocation_segment_controls.rs"]
pub(super) mod controls;

fn number(value: &Value) -> Result<i64, Error> {
    let value = flow_model::worker::unsigned(value.as_str().ok_or(Error("CORRUPT_STORE"))?)
        .map_err(|_| Error("CORRUPT_STORE"))?;
    i64::try_from(value).map_err(|_| Error("CORRUPT_STORE"))
}

fn unsigned(value: &Value) -> Result<u64, Error> {
    flow_model::worker::unsigned(value.as_str().ok_or(Error("CORRUPT_STORE"))?)
        .map_err(|_| Error("CORRUPT_STORE"))
}

pub(super) fn require(c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
    let genesis = invocation_budgets::contracts(c, p)?;
    if genesis["record_contracts"]["required_contracts"]
        .get(crate::storage_format::INVOCATION_RECOVERY)
        != Some(&object!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

#[derive(Clone)]
pub(super) struct Segment {
    pub reference: Value,
    pub generation: i64,
    pub index: u64,
    pub start: ClockObservation,
    pub deadline: u64,
}

fn reference(body: &Value, p: &OperationalProfile) -> Result<Value, Error> {
    Ok(
        object!({"kind":"SUCCESSOR_INVOCATION_SEGMENT:1", "workflow_id":body["workflow_id"],
        "committed_sequence":body["committed_sequence"], "owner_generation":body["owner_generation"],
        "segment_index":body["segment_index"], "digest":identity::blob_digest(&canonical(body,p)?)}),
    )
}

/// Authenticate the bounded chain at this historical cut, without consulting a
/// live clock or treating a later successor as authority for an earlier context.
pub(super) fn at_cut(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    cut: i64,
) -> Result<Segment, Error> {
    let workflow = initial["command"]["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let initial_sequence = number(&initial["committed_sequence"])?;
    if cut < initial_sequence {
        return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
    }
    let latest: Option<i64> = c
        .query_row(
            "SELECT max(sequence) FROM facts WHERE entity_id=?1 AND kind=?2 AND sequence<=?3",
            params![workflow, KIND, cut],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    let chain_cut = latest.unwrap_or(initial_sequence);
    // Share only a completely authenticated immutable chain in this existing
    // bounded operation. A newly acquired successor has a different fact key;
    // historical cuts cannot borrow a proof for a later successor.
    let proof = read_operation::memo_prepared(c,&format!("invocation-segment-chain:{workflow}:{chain_cut}"),|| {
        let segment = at_cut_uncached(c,p,initial,chain_cut)?;
        let body = object!({"reference":segment.reference,"generation":segment.generation.to_string(),"index":segment.index.to_string(),"start":segment.start.observation(),"deadline":segment.deadline.to_string()});
        let bytes = canonical(&body,p)?.len();
        Ok(Some(read_operation::ReadValue::with_size_bound(body,bytes)))
    })?.ok_or(Error("CORRUPT_STORE"))?;
    Ok(Segment {
        reference: proof["reference"].clone(),
        generation: number(&proof["generation"])?,
        index: unsigned(&proof["index"])?,
        start: ClockObservation::parse(&proof["start"], p)?,
        deadline: unsigned(&proof["deadline"])?,
    })
}

fn at_cut_uncached(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    cut: i64,
) -> Result<Segment, Error> {
    let workflow = initial["command"]["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let policy = InvocationPolicy::parse(&initial["command"]["arguments"]["invocation_policy"], p)?;
    let initial_sequence = number(&initial["committed_sequence"])?;
    if cut < initial_sequence {
        return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
    }
    let anchor = ClockObservation::parse(&initial["invocation_budget"]["anchor"], p)?;
    let mut segment = Segment {
        reference: invocation_budgets::initial_reference(initial, p)?,
        generation: number(&initial["owner_generation"])?,
        index: 1,
        start: anchor.clone(),
        deadline: flow_model::worker::unsigned(
            initial["invocation_budget"]["segment_deadline_lower_ms"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
        )
        .map_err(|_| Error("CORRUPT_STORE"))?,
    };
    let sequences = {
        let mut stmt = c.prepare("SELECT sequence FROM facts WHERE entity_id=?1 AND kind=?2 AND sequence<=?3 ORDER BY sequence LIMIT ?4").map_err(db_error)?;
        let mut rows = stmt
            .query(params![
                workflow,
                KIND,
                cut,
                i64::try_from(p.query_rows).map_err(|_| Error("RESOURCE_LIMIT"))?
            ])
            .map_err(db_error)?;
        let mut result = Vec::new();
        while let Some(row) = rows.next().map_err(db_error)? {
            read_operation::step(c, 1)?;
            result.push(row.get::<_, i64>(0).map_err(db_error)?);
        }
        if result.len() == p.query_rows {
            return Err(Error("RESOURCE_LIMIT"));
        }
        result
    };
    let mut previous_sequence = initial_sequence;
    for sequence in sequences {
        require(c, p)?;
        if !policy.permits_recovery() {
            return Err(Error("CORRUPT_STORE"));
        }
        let body = file_outputs::read_fact(c, p, sequence, KIND, workflow)?;
        let source_scope = source_commands::SourceWorkflowScope::for_workflow(c, p, initial)?;
        let mut fields = vec![
            "kind",
            "workflow_id",
            "request_digest",
            "run_id",
            "workflow_sequence",
            "budget_digest",
            "incarnation",
            "previous",
            "previous_owner_generation",
            "owner_generation",
            "segment_index",
            "start",
            "deadline_lower_ms",
            "evidence_cut",
            "committed_sequence",
        ];
        if source_scope.is_some() {
            fields.push("source_scope");
        }
        exact_fields(body.as_object().ok_or(Error("CORRUPT_STORE"))?, &fields)
            .map_err(|_| Error("CORRUPT_STORE"))?;
        if body.get("source_scope") != source_scope.as_ref().map(|scope| scope.reference()) {
            return Err(Error("CORRUPT_STORE"));
        }
        let start = ClockObservation::parse(&body["start"], p)?;
        let proposal = policy.next_segment(&anchor, &segment.start, &start, segment.index)?;
        let generation = number(&body["owner_generation"])?;
        let evidence_cut = number(&body["evidence_cut"])?;
        let acquired = file_outputs::read_fact(
            c,
            p,
            sequence - 1,
            "OWNER_ACQUIRED",
            initial["incarnation"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
        )?;
        let owners: bool = c.query_row("SELECT count(*)=2 FROM facts WHERE sequence IN (?1,?2) AND incarnation=?3 AND owner_generation=?4",params![sequence-1,sequence,initial["incarnation"].as_str(),generation],|r|r.get(0)).map_err(db_error)?;
        if body["kind"] != KIND
            || body["workflow_id"] != workflow
            || body["request_digest"] != initial["request_digest"]
            || body["run_id"] != initial["records"]["run"]["record_id"]
            || body["workflow_sequence"] != initial["committed_sequence"]
            || body["budget_digest"]
                != invocation_budgets::initial_reference(initial, p)?["budget_digest"]
            || body["incarnation"] != initial["incarnation"]
            || body["previous"] != segment.reference
            || number(&body["previous_owner_generation"])? != segment.generation
            || segment.generation.checked_add(1) != Some(generation)
            || unsigned(&body["segment_index"])? != proposal.index
            || unsigned(&body["deadline_lower_ms"])? != proposal.deadline_lower_ms
            || evidence_cut < previous_sequence
            || evidence_cut.checked_add(2) != Some(sequence)
            || number(&body["committed_sequence"])? != sequence
            || acquired != object!({"generation":generation.to_string()})
            || !owners
        {
            return Err(Error("CORRUPT_STORE"));
        }
        segment = Segment {
            reference: reference(&body, p)?,
            generation,
            index: proposal.index,
            start,
            deadline: proposal.deadline_lower_ms,
        };
        previous_sequence = sequence;
    }
    Ok(segment)
}

pub(super) fn current(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    owner: &OwnerStamp,
) -> Result<Segment, Error> {
    let segment = at_cut(c, p, initial, publication::cut(c)?)?;
    if initial.recovered_intention() && segment.index == 1 {
        return Err(Error("SOURCE_EXECUTION_SEGMENT_REQUIRED"));
    }
    if initial["incarnation"] != owner.incarnation || segment.generation != owner.generation {
        return Err(Error("STALE_OWNER"));
    }
    Ok(segment)
}

pub(super) fn require_owner(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    owner: &OwnerStamp,
) -> Result<(), Error> {
    if initial["command"]["arguments"]
        .get("invocation_policy")
        .is_some()
    {
        current(c, p, initial, owner)?;
    } else if initial["incarnation"] != owner.incarnation
        || number(&initial["owner_generation"])? != owner.generation
    {
        return Err(Error("STALE_OWNER"));
    }
    Ok(())
}

impl<'a> Store<'a> {
    /// Bind scheduler preparation to an already acquired successor; never begin
    /// a new workflow or allocate replacement run/task identities on resume.
    pub fn workflow_execution_resumed(&self, command: &Value) -> Result<bool, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = (|| {
            self.artifact_owner()?;
            let id = command["command_id"]
                .as_str()
                .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?;
            let Some(initial) = workflows::initial(&self.connection, self.profile, id)? else {
                return Ok(false);
            };
            if initial["request_digest"]
                != identity::blob_digest(&canonical(command, self.profile)?)
            {
                return Err(Error("INTENT_COLLISION"));
            }
            if command["arguments"].get("invocation_policy").is_none() {
                return Ok(false);
            }
            let segment = current(&self.connection, self.profile, &initial, &self.stamp)?;
            if segment.index == 1 {
                return Ok(false);
            }
            invocation_budgets::initial_deadline(
                &self.connection,
                self.profile,
                &initial,
                &self.stamp,
            )?;
            Ok(true)
        })();
        operation.finish(&self.connection, result)
    }

    /// Explicitly recover only quiescent, completed-or-never-admitted work. The
    /// returned ordinary Store has no authority to retry uncertain prior work.
    pub fn recover_workflow_execution(
        path: &Path,
        profile: &'a OperationalProfile,
        command: &Value,
    ) -> Result<Self, Error> {
        Self::recover_execution(path, profile, command, false)
    }

    /// Explicit parent-request lane; the reserved child request is derived from
    /// native SOURCE history, never accepted as an interchangeable caller claim.
    pub fn recover_source_workflow_execution(
        path: &Path,
        profile: &'a OperationalProfile,
        command: &Value,
    ) -> Result<Self, Error> {
        Self::recover_execution(path, profile, command, true)
    }

    fn recover_execution(
        path: &Path,
        profile: &'a OperationalProfile,
        command: &Value,
        source: bool,
    ) -> Result<Self, Error> {
        let owner_started = std::time::Instant::now();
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
        let mut connection = sqlite::connect(&root.sqlite_path()?, profile, true, false)?;
        sqlite::validate_schema(&connection)?;
        check_header(&connection, &header, profile)?;
        let operation = read_operation::Operation::begin(&connection, profile, owner_started)?;
        read_operation::bind_root(&connection, profile, &root)?;
        let result = if source {
            (|| {
                let (scope, child) = source_commands::SourceWorkflowScope::from_request(
                    &connection,
                    profile,
                    command,
                )?;
                acquire_scoped(
                    &root,
                    &owner,
                    &guard,
                    &mut connection,
                    profile,
                    (&child, Some(&scope)),
                )
            })()
        } else {
            acquire(&root, &owner, &guard, &mut connection, profile, command)
        };
        let stamp = operation.finish(&connection, result)?;
        Ok(Self {
            connection,
            _guard: guard,
            _owner: owner,
            root,
            profile,
            stamp,
            owner_started,
        })
    }
}

fn acquire(
    root: &Root,
    owner: &Owner,
    guard: &ContentGuard,
    c: &mut Connection,
    p: &OperationalProfile,
    command: &Value,
) -> Result<OwnerStamp, Error> {
    acquire_scoped(root, owner, guard, c, p, (command, None))
}

pub(super) fn acquire_scoped(
    root: &Root,
    owner: &Owner,
    guard: &ContentGuard,
    c: &mut Connection,
    p: &OperationalProfile,
    request: (&Value, Option<&source_commands::SourceWorkflowScope>),
) -> Result<OwnerStamp, Error> {
    let (command, source_scope) = request;
    require(c, p)?;
    invocation_budgets::require_execution(c, p)?;
    flow_model::workflow::validate_request(command, p)?;
    let workflow = command["command_id"]
        .as_str()
        .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?;
    let initial = workflows::initial(c, p, workflow)?.ok_or(Error("WORKFLOW_NOT_FOUND"))?;
    let _cohort = expansion_publication::enter_initial_dependency(c, p, &initial)?;
    let profile_owner = read_operation::cohort_context(c)?
        .map(|context| context.profile_owner(c))
        .transpose()?;
    let p = profile_owner.as_deref().unwrap_or(p);
    if initial["request_digest"] != identity::blob_digest(&canonical(command, p)?) {
        return Err(Error("INTENT_COLLISION"));
    }
    let policy = InvocationPolicy::parse(&command["arguments"]["invocation_policy"], p)?;
    if !policy.permits_recovery() {
        return Err(Error("INVOCATION_RECOVERY_FORBIDDEN"));
    }
    if workflows::outcome(c, p, workflow)?.is_some() {
        return Err(Error("WORKFLOW_ALREADY_COMPLETED"));
    }
    launch::reject_unfinished(c, p)?;
    retention_state::reject_pending(c, p)?;
    runtime_admissions::ensure_free(c, p)?;
    file_outputs::ensure_free(c, p)?;
    if let Some(scope) = source_scope {
        scope.pending_only(c, p)?;
    } else {
        source_commands::ensure_free(c, p)?;
    }
    let unrelated:bool = c.query_row("SELECT EXISTS(SELECT 1 FROM workflows WHERE terminal_sequence IS NULL AND command_id!=?1)",[workflow],|r|r.get(0)).map_err(db_error)?;
    if unrelated {
        return Err(Error("WORKFLOW_RECOVERY_REQUIRED"));
    }
    let prior = stamp(c)?;
    let segment = if initial.recovered_intention() && source_scope.is_some() {
        let segment = at_cut(c, p, &initial, publication::cut(c)?)?;
        if initial["incarnation"] != prior.incarnation || segment.generation != prior.generation {
            return Err(Error("STALE_OWNER"));
        }
        if segment.index == 1 {
            let evidence: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM facts f JOIN workflow_tasks t ON t.command_id=f.entity_id WHERE t.workflow_id=?1) OR EXISTS(SELECT 1 FROM runtime_admissions r JOIN workflow_tasks t ON t.command_id=r.command_id WHERE t.workflow_id=?1) OR EXISTS(SELECT 1 FROM task_completions x JOIN workflow_tasks t ON t.command_id=x.command_id WHERE t.workflow_id=?1)",[workflow],|r|r.get(0)).map_err(db_error)?;
            if evidence {
                return Err(Error("SOURCE_METADATA_BIRTH_HAS_TASK_EVIDENCE"));
            }
        }
        segment
    } else {
        current(c, p, &initial, &prior)?
    };
    // Authenticate every retained completion and the full planned admission set;
    // an admitted missing completion remains active, never becomes unstarted.
    let history = workflows::current_history(c, p, &initial)?;
    if history.is_none() {
        workflows::task_views(c, p, &initial)?;
    }
    if !runtime_admissions::workflow_reservations_with_history(c, p, &initial, history.as_ref())?
        .1
        .is_empty()
    {
        return Err(Error("UNFINISHED_ADMISSION"));
    }
    drop(history);
    let anchor = ClockObservation::parse(&initial["invocation_budget"]["anchor"], p)?;
    let start = read_operation::native_phase(c, || invocation_budgets::observe(p))?;
    let proposal = policy.next_segment(&anchor, &segment.start, &start, segment.index)?;
    let state_before = state(c)?;
    let cut = number(&state_before["last_sequence"])?;
    let acquired_sequence = cut.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
    let sequence = cut.checked_add(2).ok_or(Error("RESOURCE_LIMIT"))?;
    let current = OwnerStamp {
        incarnation: prior.incarnation.clone(),
        generation: prior
            .generation
            .checked_add(1)
            .ok_or(Error("RESOURCE_LIMIT"))?,
    };
    let mut body = object!({"kind":KIND,"workflow_id":workflow,"request_digest":initial["request_digest"],"run_id":initial["records"]["run"]["record_id"],
        "workflow_sequence":initial["committed_sequence"],"budget_digest":invocation_budgets::initial_reference(&initial,p)?["budget_digest"],
        "incarnation":current.incarnation,"previous":segment.reference,"previous_owner_generation":prior.generation.to_string(),
        "owner_generation":current.generation.to_string(),"segment_index":proposal.index.to_string(),"start":start.observation(),
        "deadline_lower_ms":proposal.deadline_lower_ms.to_string(),"evidence_cut":cut.to_string(),"committed_sequence":sequence.to_string()});
    if let Some(scope) = source_scope {
        let expected = source_commands::SourceWorkflowScope::for_workflow(c, p, &initial)?
            .ok_or(Error("WORKFLOW_SCOPE_MISMATCH"))?;
        if scope.reference() != expected.reference() {
            return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
        }
        body["source_scope"] = scope.reference().clone();
    }
    let acquired = object!({"generation":current.generation.to_string()});
    let mut workspace = state_before.clone();
    workspace["generation"] = current.generation.to_string().into();
    workspace["last_sequence"] = sequence.to_string().into();
    let batch = canonical(&body, p)?
        .len()
        .checked_add(canonical(&acquired, p)?.len())
        .and_then(|n| n.checked_add(canonical(&workspace, p).ok()?.len()))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    #[cfg(test)]
    controls::budget_reached(batch);
    if batch > p.limit("transaction_batch_bytes")? || p.limit("transaction_batch_events")? < 2 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    owner.verify(root)?;
    guard.verify(root)?;
    admit_write(root, c, p)?;
    let tx = c
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(db_error)?;
    if stamp(&tx)? != prior || state(&tx)? != state_before {
        return Err(Error("STALE_OWNER"));
    }
    fact(
        &tx,
        acquired_sequence,
        &current,
        &current.incarnation,
        "OWNER_ACQUIRED",
        &acquired,
        p,
    )?;
    #[cfg(test)]
    controls::stage(&tx, 1);
    fact(&tx, sequence, &current, workflow, KIND, &body, p)?;
    #[cfg(test)]
    controls::stage(&tx, 2);
    tx.execute(
        "UPDATE workspace_header SET generation=?1,last_sequence=?2 WHERE singleton=1",
        params![current.generation, sequence],
    )
    .map_err(db_error)?;
    projection(&tx, "workspace", sequence, &workspace, p)?;
    #[cfg(test)]
    controls::stage(&tx, 3);
    let now = read_operation::native_phase(&tx, || invocation_budgets::observe(p))?;
    #[cfg(test)]
    let now = controls::before_commit(now, p);
    policy.current_segment_remaining_ms(
        &anchor,
        &start,
        &now,
        proposal.index,
        proposal.deadline_lower_ms,
    )?;
    read_operation::commit_handoff(&tx)?;
    tx.commit().map_err(db_error)?;
    Ok(current)
}
