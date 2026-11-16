//! Explicit SOURCE-bound successors through the ordinary workflow segment writer.
use super::*;

fn number(v: &Value) -> Result<i64, Error> {
    i64::try_from(flow_model::worker::unsigned(
        v.as_str().ok_or(Error("CORRUPT_STORE"))?,
    )?)
    .map_err(|_| Error("CORRUPT_STORE"))
}

fn require(c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
    if invocation_budgets::contracts(c, p)?["record_contracts"]["required_contracts"]
        .get(crate::storage_format::SOURCE_INVOCATION_RECOVERY)
        != Some(&object!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

/// Constructed only from native SOURCE, original construction and child history.
pub(in crate::workspace) struct SourceWorkflowScope {
    reference: Value,
}

impl SourceWorkflowScope {
    pub(in crate::workspace) fn reference(&self) -> &Value {
        &self.reference
    }

    pub(in crate::workspace) fn for_workflow(
        c: &Connection,
        p: &OperationalProfile,
        workflow: &WorkflowInitialView,
    ) -> Result<Option<Self>, Error> {
        let Some(origin) = workflow.get("invocation_origin") else {
            return Ok(None);
        };
        require(c, p)?;
        let parent = origin["source_command_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let start = initial(c, p, parent)?.ok_or(Error("CORRUPT_STORE"))?;
        let construction = checked_construction(c, p, &start)?;
        if start["command"]["operation"] != "run_source"
            || start["children"]["workflow"] != workflow["command"]["command_id"]
            || (workflow["owner_generation"] != start["owner_generation"]
                && !workflow.recovered_intention())
            || workflow["incarnation"] != start["incarnation"]
            || workflow["command"]["arguments"]["construction_id"]
                != start["children"]["construction"]
            || workflow["command"]["arguments"]["construction_request_digest"]
                != construction["request_digest"]
            || workflow["invocation_budget"] != start["invocation_budget"]
            || number(&construction["committed_sequence"])?
                >= number(&workflow["committed_sequence"])?
        {
            return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
        }
        let mut reference = object!({"kind":"SOURCE_WORKFLOW_SCOPE:1","source_command_id":parent,
            "source_sequence":start["committed_sequence"],"source_intended_digest":identity::blob_digest(&canonical(&start,p)?),
            "invocation_origin":origin});
        if workflow.recovered_intention() {
            reference["source_intention_recovery"] = workflow["source_intention_recovery"].clone();
        }
        Ok(Some(Self { reference }))
    }

    pub(in crate::workspace) fn from_request(
        c: &Connection,
        p: &OperationalProfile,
        command: &Value,
    ) -> Result<(Self, Value), Error> {
        require(c, p)?;
        validate(command, p)?;
        let id = command["command_id"]
            .as_str()
            .ok_or(Error("INVALID_COMMAND_INTENT"))?;
        let start = initial(c, p, id)?.ok_or(Error("SOURCE_COMMAND_NOT_FOUND"))?;
        if start["request_digest"] != identity::blob_digest(&canonical(command, p)?) {
            return Err(Error("INTENT_COLLISION"));
        }
        if read_terminal(c, p, id)?.is_some() {
            return Err(Error("SOURCE_ALREADY_COMPLETED"));
        }
        let child = start["children"]["workflow"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let workflow = workflows::initial(c, p, child)?.ok_or(Error("WORKFLOW_NOT_FOUND"))?;
        let scope =
            Self::for_workflow(c, p, &workflow)?.ok_or(Error("SOURCE_RECOVERY_REQUIRED"))?;
        read_operation::copy_value(c, p, &workflow["command"], 0)?;
        Ok((scope, workflow["command"].clone()))
    }

    pub(in crate::workspace) fn pending_only(
        &self,
        c: &Connection,
        p: &OperationalProfile,
    ) -> Result<(), Error> {
        let parent = self.reference["source_command_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        if read_terminal(c, p, parent)?.is_some() {
            return Err(Error("SOURCE_ALREADY_COMPLETED"));
        }
        let (present,other):(bool,bool)=c.query_row("SELECT EXISTS(SELECT 1 FROM source_commands WHERE command_id=?1 AND terminal_sequence IS NULL),EXISTS(SELECT 1 FROM source_commands WHERE command_id!=?1 AND terminal_sequence IS NULL)",[parent],|r|Ok((r.get(0)?,r.get(1)?))).map_err(db_error)?;
        if !present || other {
            return Err(Error("SOURCE_RECOVERY_REQUIRED"));
        }
        let latest: Option<i64> = c
            .query_row(
                "SELECT max(sequence) FROM facts WHERE kind='SOURCE_COMMAND_INTENDED'",
                [],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        if latest != Some(number(&self.reference["source_sequence"])?) {
            return Err(Error("SOURCE_RECOVERY_REQUIRED"));
        }
        Ok(())
    }
}

pub(super) struct ExecutionProof {
    scope: SourceWorkflowScope,
    segment: invocation_segments::Segment,
}

impl ExecutionProof {
    pub(super) fn for_source(
        c: &Connection,
        p: &OperationalProfile,
        start: &Value,
        cut: i64,
    ) -> Result<Option<Self>, Error> {
        if start.get("invocation_budget").is_none() {
            return Ok(None);
        }
        let child = start["children"]["workflow"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let has:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED' AND sequence<=?2)",params![child,cut],|r|r.get(0)).map_err(db_error)?;
        if !has {
            return Ok(None);
        }
        let workflow = workflows::initial(c, p, child)?.ok_or(Error("CORRUPT_STORE"))?;
        let scope =
            SourceWorkflowScope::for_workflow(c, p, &workflow)?.ok_or(Error("CORRUPT_STORE"))?;
        let segment = invocation_segments::at_cut(c, p, &workflow, cut)?;
        if segment.index <= 1 {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(Some(Self { scope, segment }))
    }
    pub(super) fn generation(&self) -> i64 {
        self.segment.generation
    }
    pub(super) fn verify_workflow(&self, value: &Value) -> Result<(), Error> {
        if number(&value["owner_generation"])? != self.segment.generation
            || value["execution_segment"] != self.segment.reference
        {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(())
    }
    pub(super) fn reference(&self) -> Value {
        object!({"kind":"SOURCE_WORKFLOW_SUCCESSOR:1","source_scope":self.scope.reference,"execution_segment":self.segment.reference})
    }
}

pub(in crate::workspace) fn recovered_workflow_review(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    owner: &OwnerStamp,
) -> Result<bool, Error> {
    let id = command["command_id"]
        .as_str()
        .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?;
    let Some(workflow) = workflows::initial(c, p, id)? else {
        return Ok(false);
    };
    if workflow.get("invocation_origin").is_none() {
        return Ok(false);
    }
    let segment = invocation_segments::current(c, p, &workflow, owner)?;
    if segment.index == 1 {
        return Ok(false);
    }
    if workflow["request_digest"] != identity::blob_digest(&canonical(command, p)?) {
        return Err(Error("INTENT_COLLISION"));
    }
    SourceWorkflowScope::for_workflow(c, p, &workflow)?
        .ok_or(Error("CORRUPT_STORE"))?
        .pending_only(c, p)?;
    Ok(true)
}

impl Store<'_> {
    /// Native child-request metadata only; ordinary creation, ownership and
    /// execution permission checks remain mandatory and separate.
    pub fn source_workflow_request(&self, command: &Value) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = (|| {
            self.artifact_owner()?;
            let child = workflow_request(&self.connection, self.profile, command)?;
            Ok(child)
        })();
        operation.finish(&self.connection, result)
    }

    pub fn recovered_source_workflow_request(&self, command: &Value) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = (|| {
            self.artifact_owner()?;
            let (_, child) =
                SourceWorkflowScope::from_request(&self.connection, self.profile, command)?;
            if !recovered_workflow_review(&self.connection, self.profile, &child, &self.stamp)? {
                return Err(Error("SOURCE_RECOVERY_REQUIRED"));
            }
            read_operation::response(self.profile, &child)?;
            Ok(child)
        })();
        operation.finish(&self.connection, result)
    }

    /// Complete this original SOURCE under authenticated child execution lineage,
    /// not the ordinary original-owner or metadata-acquisition lane.
    pub fn finish_recovered_source_command(&mut self, command: &Value) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = (|| {
            self.artifact_owner()?;
            require(&self.connection, self.profile)?;
            validate(command, self.profile)?;
            let id = command["command_id"]
                .as_str()
                .ok_or(Error("INVALID_COMMAND_INTENT"))?;
            let start = initial(&self.connection, self.profile, id)?
                .ok_or(Error("SOURCE_COMMAND_NOT_FOUND"))?;
            if start["request_digest"] != identity::blob_digest(&canonical(command, self.profile)?)
            {
                return Err(Error("INTENT_COLLISION"));
            }
            if let Some(prior) = outcome(&self.connection, self.profile, id)? {
                return Ok(prior);
            }
            let cut = publication::cut(&self.connection)?;
            let proof = ExecutionProof::for_source(&self.connection, self.profile, &start, cut)?
                .ok_or(Error("SOURCE_RECOVERY_REQUIRED"))?;
            if proof.generation() != self.stamp.generation {
                return Err(Error("STALE_OWNER"));
            }
            launch::reject_unfinished(&self.connection, self.profile)?;
            runtime_admissions::ensure_free(&self.connection, self.profile)?;
            file_outputs::ensure_free(&self.connection, self.profile)?;
            workflows::ensure_free_with_outcome(
                &self.connection,
                self.profile,
                start["children"]["workflow"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
            )?;
            let before = state(&self.connection)?;
            let seq = cut.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
            let authority = recovery::Authority::from_execution(&start, proof);
            let joined = joined_prepared_authorized(
                &self.connection,
                self.profile,
                &start,
                authority.execution(),
            )?;
            let (prepared, bounds) = prepare_terminal_append(
                &self.connection,
                self.profile,
                &start,
                &joined,
                seq,
                &authority,
            )?;
            let result = assemble_outcome_with_bounds(
                &self.connection,
                self.profile,
                start,
                joined,
                seq,
                Some(&authority),
                Some(bounds),
            )?
            .into_owned(&self.connection)?;
            read_operation::response(self.profile, &result)?;
            admit_write(&self.root, &self.connection, self.profile)?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(db_error)?;
            if stamp(&tx)? != self.stamp || state(&tx)? != before {
                return Err(Error("STALE_OWNER"));
            }
            read_operation::commit_handoff(&tx)?;
            prepared.write(&tx, &self.stamp, id, "SOURCE_COMMAND_COMPLETED")?;
            let changed=tx.execute("UPDATE source_commands SET terminal_sequence=?2 WHERE command_id=?1 AND terminal_sequence IS NULL",params![id,seq]).map_err(db_error)?;
            if changed != 1 {
                return Err(Error("CORRUPT_STORE"));
            }
            tx.commit().map_err(db_error)?;
            Ok(result)
        })();
        operation.finish(&self.connection, result)
    }
}
