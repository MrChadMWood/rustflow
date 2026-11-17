//! Closed-child SOURCE publication only; never returns execution authority.
use super::*;

const KIND: &str = "SOURCE_FINALIZATION_ACQUIRED";

fn number(value: &Value) -> Result<i64, Error> {
    let text = value.as_str().ok_or(Error("CORRUPT_STORE"))?;
    let n = flow_model::worker::unsigned(text).map_err(|_| Error("CORRUPT_STORE"))?;
    i64::try_from(n).map_err(|_| Error("CORRUPT_STORE"))
}

fn require(c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
    let contracts = invocation_budgets::contracts(c, p)?;
    if contracts["record_contracts"]["required_contracts"]
        .get(crate::storage_format::SOURCE_FINALIZATION_RECOVERY)
        != Some(&object!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

/// Native validated publication ownership, not a replacement producer stamp.
pub(super) struct Authority {
    body: Value,
    reference: Value,
    execution: Option<execution::ExecutionProof>,
}

struct TerminalReference<'a> {
    definition: &'a Value,
    construction_sequence: &'a Value,
    workflow_id: &'a Value,
    workflow_sequence: &'a Value,
}

impl Authority {
    fn derive(
        c: &Connection,
        p: &OperationalProfile,
        start: &Value,
        terminal: &Value,
        cut: i64,
    ) -> Result<Self, Error> {
        let execution = execution::ExecutionProof::for_source(c, p, start, cut)?;
        Self::derive_reference(
            p,
            start,
            TerminalReference {
                definition: &terminal["definition_ref"],
                construction_sequence: &terminal["construction_sequence"],
                workflow_id: &terminal["workflow_id"],
                workflow_sequence: &terminal["workflow_sequence"],
            },
            cut,
            execution,
        )
    }

    fn derive_reference(
        p: &OperationalProfile,
        start: &Value,
        terminal: TerminalReference<'_>,
        cut: i64,
        execution: Option<execution::ExecutionProof>,
    ) -> Result<Self, Error> {
        let producer = number(&start["owner_generation"])?;
        let previous = execution
            .as_ref()
            .map_or(producer, |proof| proof.generation());
        if number(terminal.construction_sequence)? > cut
            || terminal.workflow_sequence.is_null()
            || number(terminal.workflow_sequence)? > cut
            || number(&start["committed_sequence"])? > cut
        {
            return Err(Error("SOURCE_COMMAND_INCOMPLETE"));
        }
        let sequence = cut.checked_add(2).ok_or(Error("RESOURCE_LIMIT"))?;
        let mut body = object!({"kind":KIND,"mode":"FINALIZATION_ONLY:1",
            "command_id":start["command"]["command_id"],"request_digest":start["request_digest"],
            "source_intended_sequence":start["committed_sequence"],"source_intended_digest":identity::blob_digest(&canonical(start,p)?),
            "definition_ref":terminal.definition,"construction_sequence":terminal.construction_sequence,
            "workflow_id":terminal.workflow_id,"workflow_sequence":terminal.workflow_sequence,
            "producer_owner_generation":start["owner_generation"],"previous_owner_generation":previous.to_string(),
            "owner_generation":previous.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?.to_string(),
            "incarnation":start["incarnation"],"profile_id":p.profile_id,"evidence_cut":cut.to_string(),
            "committed_sequence":sequence.to_string(),"terminal_sequence":sequence.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?.to_string()});
        if let Some(proof) = &execution {
            body["previous_source_execution"] = proof.reference();
        }
        let reference = object!({"kind":"SOURCE_FINALIZATION_ONLY:1","committed_sequence":sequence.to_string(),"digest":identity::blob_digest(&canonical(&body,p)?)});
        Ok(Self {
            body,
            reference,
            execution,
        })
    }

    pub(super) fn from_execution(start: &Value, proof: execution::ExecutionProof) -> Self {
        let body = object!({"owner_generation":proof.generation().to_string(),"producer_owner_generation":start["owner_generation"]});
        let reference = proof.reference();
        Self {
            body,
            reference,
            execution: Some(proof),
        }
    }

    pub(super) fn execution(&self) -> Option<&execution::ExecutionProof> {
        self.execution.as_ref()
    }

    pub(super) fn owner_generation(&self) -> &Value {
        &self.body["owner_generation"]
    }

    pub(super) fn decorate(&self, value: &mut Value) {
        value["owner_generation"] = self.body["owner_generation"].clone();
        value["producer_owner_generation"] = self.body["producer_owner_generation"].clone();
        value["recovery"] = self.reference.clone();
    }

    pub(super) fn terminal_fields(&self) -> [(&'static str, &Value); 3] {
        [
            ("owner_generation", &self.body["owner_generation"]),
            (
                "producer_owner_generation",
                &self.body["producer_owner_generation"],
            ),
            ("recovery", &self.reference),
        ]
    }

    pub(super) fn for_terminal(
        c: &Connection,
        p: &OperationalProfile,
        start: &Value,
        terminal: &Value,
        sequence: i64,
    ) -> Result<Option<Self>, Error> {
        let id = start["command"]["command_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let count: i64 = c
            .query_row(
                "SELECT count(*) FROM (SELECT 1 FROM facts WHERE entity_id=?1 AND kind=?2 LIMIT 2)",
                params![id, KIND],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        let Some(reference) = terminal.get("recovery") else {
            return if count == 0
                && execution::ExecutionProof::for_source(c, p, start, sequence - 1)?.is_none()
            {
                Ok(None)
            } else {
                Err(Error("CORRUPT_STORE"))
            };
        };
        if reference["kind"] == "SOURCE_WORKFLOW_SUCCESSOR:1" {
            let proof = execution::ExecutionProof::for_source(c, p, start, sequence - 1)?
                .ok_or(Error("CORRUPT_STORE"))?;
            let authority = Self::from_execution(start, proof);
            if count != 0
                || *reference != authority.reference
                || terminal["owner_generation"] != authority.body["owner_generation"]
                || terminal["producer_owner_generation"] != start["owner_generation"]
            {
                return Err(Error("CORRUPT_STORE"));
            }
            return Ok(Some(authority));
        }
        require(c, p)?;
        let acquired_sequence = number(&reference["committed_sequence"])?;
        let exists: bool = c
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM facts WHERE sequence=?1 AND kind=?2 AND entity_id=?3)",
                params![acquired_sequence, KIND, id],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        if count != 1 || !exists {
            return Err(Error("CORRUPT_STORE"));
        }
        let body = file_outputs::read_fact(c, p, acquired_sequence, KIND, id)?;
        let cut = number(&body["evidence_cut"])?;
        let expected = Self::derive(c, p, start, terminal, cut).map_err(|error| match error {
            Error("RESOURCE_LIMIT" | "ARTIFACT_DEADLINE") => error,
            _ => Error("CORRUPT_STORE"),
        })?;
        if body != expected.body
            || *reference != expected.reference
            || number(&body["committed_sequence"])? != acquired_sequence
            || number(&body["terminal_sequence"])? != sequence
            || acquired_sequence.checked_add(1) != Some(sequence)
            || terminal["owner_generation"] != body["owner_generation"]
            || terminal["producer_owner_generation"] != start["owner_generation"]
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let acquired = file_outputs::read_fact(
            c,
            p,
            acquired_sequence - 1,
            "OWNER_ACQUIRED",
            body["incarnation"].as_str().ok_or(Error("CORRUPT_STORE"))?,
        )?;
        let matches: bool = c
            .query_row(
                "SELECT CAST(owner_generation AS TEXT)=?2 FROM facts WHERE sequence=?1",
                params![acquired_sequence - 1, body["owner_generation"].as_str()],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        if !matches || acquired != object!({"generation":body["owner_generation"]}) {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(Some(expected))
    }
}

impl Store<'_> {
    /// Finalize an already closed SOURCE child workflow. No interpreter, Store
    /// handle, execution segment, retry or invocation-clock renewal is returned.
    pub fn recover_source_finalization(
        path: &Path,
        p: &OperationalProfile,
        command: &Value,
    ) -> Result<Value, Error> {
        admit(p)?;
        let root = Root::open(path, false)?;
        root.filesystem(0)?;
        let owner = Owner::acquire(&root, false)?;
        owner.verify(&root)?;
        let header = header(&root, p)?.ok_or(Error("INCOMPLETE_WORKSPACE"))?;
        if header["profile_id"] != p.profile_id {
            return Err(Error("PROFILE_CONFLICT"));
        }
        let guard = ContentGuard::shared(&root, false)?;
        root.validate_database_files()?;
        let mut c = sqlite::connect(&root.sqlite_path()?, p, true, false)?;
        sqlite::validate_schema(&c)?;
        check_header(&c, &header, p)?;
        let operation =
            read_operation::Operation::begin_at_root(&c, p, &root, std::time::Instant::now())?;
        let result = recover(&root, &owner, &guard, &mut c, p, command);
        operation.finish(&c, result)
    }
}

pub(super) fn recover(
    root: &Root,
    owner: &Owner,
    guard: &ContentGuard,
    c: &mut Connection,
    p: &OperationalProfile,
    command: &Value,
) -> Result<Value, Error> {
    require(c, p)?;
    validate(command, p)?;
    let id = command["command_id"]
        .as_str()
        .ok_or(Error("INVALID_COMMAND_INTENT"))?;
    let start = initial(c, p, id)?.ok_or(Error("SOURCE_COMMAND_NOT_FOUND"))?;
    if start["request_digest"] != identity::blob_digest(&canonical(command, p)?) {
        return Err(Error("INTENT_COLLISION"));
    }
    if let Some(prior) = outcome(c, p, id)? {
        read_operation::response(p, &prior)?;
        return Ok(prior);
    }
    if command["operation"] != "run_source" {
        return Err(Error("SOURCE_COMMAND_INCOMPLETE"));
    }
    let orphan: bool = c
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM facts WHERE kind=?1 AND entity_id=?2)",
            params![KIND, id],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    if orphan {
        return Err(Error("CORRUPT_STORE"));
    }
    launch::reject_unfinished(c, p)?;
    retention_state::reject_pending(c, p)?;
    runtime_admissions::ensure_free(c, p)?;
    file_outputs::ensure_free(c, p)?;
    workflows::ensure_free_with_outcome(
        c,
        p,
        start["children"]["workflow"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )?;
    let prior = stamp(c)?;
    if start["incarnation"] != prior.incarnation {
        return Err(Error("STALE_OWNER"));
    }
    let before = state(c)?;
    let cut = publication::cut(c)?;
    let execution = execution::ExecutionProof::for_source(c, p, &start, cut)?;
    if execution
        .as_ref()
        .map_or(number(&start["owner_generation"])?, |proof| {
            proof.generation()
        })
        != prior.generation
    {
        return Err(Error("STALE_OWNER"));
    }
    let seq = cut.checked_add(3).ok_or(Error("RESOURCE_LIMIT"))?;
    let joined = joined_prepared_authorized(c, p, &start, execution.as_ref())?;
    let authority = Authority::derive_reference(
        p,
        &start,
        TerminalReference {
            definition: &joined.value["definition_ref"],
            construction_sequence: &joined.value["construction_sequence"],
            workflow_id: &start["children"]["workflow"],
            workflow_sequence: &joined
                .workflow
                .as_ref()
                .ok_or(Error("SOURCE_COMMAND_INCOMPLETE"))?["committed_sequence"],
        },
        cut,
        execution,
    )?;
    let current = OwnerStamp {
        incarnation: prior.incarnation.clone(),
        generation: number(authority.owner_generation())?,
    };
    let acquired = object!({"generation":current.generation.to_string()});
    let (mut prepared, bounds) = prepare_terminal_append(c, p, &start, &joined, seq, &authority)?;
    prepared.workspace["generation"] = current.generation.to_string().into();
    let bytes = prepared
        .body
        .as_bytes()
        .len()
        .checked_mul(3)
        .and_then(|n| n.checked_add(canonical(&prepared.workspace, p).ok()?.len()))
        .and_then(|n| n.checked_add(canonical(&acquired, p).ok()?.len()))
        .and_then(|n| n.checked_add(canonical(&authority.body, p).ok()?.len()))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if bytes > p.limit("transaction_batch_bytes")? || p.limit("transaction_batch_events")? < 3 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let result =
        assemble_outcome_with_bounds(c, p, start, joined, seq, Some(&authority), Some(bounds))?
            .into_owned(c)?;
    read_operation::response(p, &result)?;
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
        cut + 1,
        &current,
        &current.incarnation,
        "OWNER_ACQUIRED",
        &acquired,
        p,
    )?;
    fact(&tx, cut + 2, &current, id, KIND, &authority.body, p)?;
    tx.execute(
        "UPDATE workspace_header SET generation=?1 WHERE singleton=1",
        [current.generation],
    )
    .map_err(db_error)?;
    prepared.write(&tx, &current, id, "SOURCE_COMMAND_COMPLETED")?;
    let changed = tx.execute("UPDATE source_commands SET terminal_sequence=?2 WHERE command_id=?1 AND terminal_sequence IS NULL",params![id,seq]).map_err(db_error)?;
    if changed != 1 {
        return Err(Error("CORRUPT_STORE"));
    }
    tx.commit().map_err(db_error)?;
    root.validate_database_files()?;
    Ok(result)
}
