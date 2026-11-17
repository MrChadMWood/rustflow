//! Immutable cancellation of a selected task that has never been admitted.
//! This grants no process-stop or remote-effect reconciliation authority.
use super::*;

const OPERATION: &str = "cancel_unstarted_workflow_task";
pub(super) const KIND: &str = "WORKFLOW_TASK_CANCELED_UNSTARTED";
pub(super) const FIELDS: &[&str] = &[
    "intent_id",
    "workflow_id",
    "task_path",
    "definition_id",
    "run_id",
    "invocation_sequence",
    "state",
    "reason",
    "request_digest",
    "profile_id",
    "incarnation",
    "owner_generation",
    "committed_sequence",
];

fn request(value: &Value) -> Value {
    let mut request = object!({"operation":OPERATION,"command_id":value["intent_id"],
        "workflow_id":value["workflow_id"],"task_path":value["task_path"],
        "definition_id":value["definition_id"],"run_id":value["run_id"],
        "invocation_sequence":value["invocation_sequence"],"profile_id":value["profile_id"],
        "incarnation":value["incarnation"],"owner_generation":value["owner_generation"]});
    if let Some(reference) = value.get("execution_segment") {
        request["execution_segment"] = reference.clone();
    }
    request
}

pub(super) fn require_recovery(c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
    let contracts = invocation_budgets::contracts(c, p)?;
    if contracts["record_contracts"]["required_contracts"]
        .get(crate::storage_format::INVOCATION_CANCEL_RECOVERY)
        != Some(&object!(1))
    {
        return Err(Error("INVOCATION_CANCELLATION_AUTHORITY_REQUIRED"));
    }
    Ok(())
}

fn reference_at(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    cut: i64,
) -> Result<Option<Value>, Error> {
    let Some(policy) = initial["command"]["arguments"].get("invocation_policy") else {
        return Ok(None);
    };
    if !flow_model::invocation_budget::InvocationPolicy::parse(policy, p)?.permits_recovery() {
        return Ok(None);
    }
    let segment = invocation_segments::at_cut(c, p, initial, cut)?;
    if segment.index == 1 {
        return Ok(None);
    }
    require_recovery(c, p)?;
    Ok(Some(segment.reference))
}

fn require_capability(root: &Root, p: &OperationalProfile) -> Result<(), Error> {
    let header = header(root, p)?.ok_or(Error("CORRUPT_STORE"))?;
    if header["record_contracts"]["required_contracts"].get(crate::storage_format::UNSTARTED_CANCEL)
        != Some(&object!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

/// Always inspect both durable copies: the command namespace reservation makes
/// disappearance of the cancellation fact detectable, and prevents admission.
pub(super) fn reject(c: &Connection, id: &str) -> Result<(), Error> {
    let cancellation: Option<bool> = c
        .query_row(
            "SELECT operation=?2 FROM intents WHERE intent_id=?1",
            params![id, OPERATION],
            |r| r.get(0),
        )
        .optional()
        .map_err(db_error)?;
    let found: bool = c
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND kind=?2)",
            params![id, KIND],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    if cancellation == Some(true) {
        return Err(if found {
            Error("WORKFLOW_TASK_CANCELED")
        } else {
            Error("CORRUPT_STORE")
        });
    }
    if found {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

fn never_admitted(c: &Connection, id: &str) -> Result<bool, Error> {
    let (admitted, completed, admitted_fact, completed_fact): (bool, bool, bool, bool) = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM runtime_admissions WHERE command_id=?1),EXISTS(SELECT 1 FROM task_completions WHERE command_id=?1),EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND kind='TASK_ADMITTED'),EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND kind='TASK_COMPLETED')",
        [id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    ).map_err(db_error)?;
    if admitted != admitted_fact || completed != completed_fact || (completed && !admitted) {
        return Err(Error("CORRUPT_STORE"));
    }
    let dispatched: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND kind='EXTERNAL_EFFECT_DISPATCH_POSSIBLE_V1')",
        [id], |r| r.get(0),
    ).map_err(db_error)?;
    if dispatched && !admitted {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(!admitted)
}

fn read(
    c: &Connection,
    p: &OperationalProfile,
    root: &Root,
    workflow: &str,
    path: &str,
) -> Result<Option<Value>, Error> {
    read_operation::bind_root(c, p, root)?;
    let initial = workflows::initial(c, p, workflow)?.ok_or(Error("WORKFLOW_NOT_FOUND"))?;
    read_initial(c, p, &initial, path, || require_capability(root, p))
}

fn read_initial(
    c: &Connection,
    p: &OperationalProfile,
    initial: &workflows::WorkflowInitialView,
    path: &str,
    capability: impl FnOnce() -> Result<(), Error>,
) -> Result<Option<Value>, Error> {
    let workflow = initial["command"]["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let id = initial["task_commands"]
        .get(path)
        .and_then(Value::as_str)
        .ok_or(Error("WORKFLOW_SCOPE_MISMATCH"))?;
    read_operation::step(
        c,
        id.len()
            .checked_add(path.len())
            .and_then(|n| n.checked_add(32))
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    let (count, sequence): (i64, Option<i64>) = c
        .query_row(
        "SELECT count(*),max(sequence) FROM (SELECT sequence FROM facts WHERE entity_id=?1 AND kind=?2 LIMIT 2)",
            params![id, KIND],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(db_error)?;
    if count == 0 {
        return match reject(c, id) {
            Ok(()) => Ok(None),
            Err(_) => Err(Error("CORRUPT_STORE")),
        };
    }
    expansion_publication::reject_cancellation_reserved(c, p, id)?;
    capability()?;
    if count != 1 {
        return Err(Error("CORRUPT_STORE"));
    }
    if !matches!(reject(c, id), Err(Error("WORKFLOW_TASK_CANCELED"))) {
        return Err(Error("CORRUPT_STORE"));
    }
    let sequence = sequence.ok_or(Error("CORRUPT_STORE"))?;
    let value = file_outputs::read_fact(c, p, sequence, KIND, id)?;
    let sequence_text = sequence.to_string();
    let reference = reference_at(
        c,
        p,
        initial,
        sequence.checked_sub(1).ok_or(Error("CORRUPT_STORE"))?,
    )?;
    let mut fields = FIELDS.to_vec();
    if reference.is_some() {
        fields.push("execution_segment");
    }
    exact_fields(value.as_object().ok_or(Error("CORRUPT_STORE"))?, &fields)
        .map_err(|_| Error("CORRUPT_STORE"))?;
    let expected_owner = reference
        .as_ref()
        .map(|reference| &reference["owner_generation"])
        .unwrap_or(&initial["owner_generation"]);
    if value["intent_id"] != id
        || value["workflow_id"] != workflow
        || value["task_path"] != path
        || value["profile_id"] != p.profile_id
        || value["definition_id"] != initial["construction"]["definition"]["record_id"]
        || value["run_id"] != initial["records"]["run"]["record_id"]
        || value["invocation_sequence"] != initial["committed_sequence"]
        || value["incarnation"] != initial["incarnation"]
        || value.get("execution_segment") != reference.as_ref()
        || &value["owner_generation"] != expected_owner
        || value["committed_sequence"].as_str() != Some(sequence_text.as_str())
        || value["state"] != "CANCELED"
        || value["reason"] != "NEVER_ADMITTED"
    {
        return Err(Error("CORRUPT_STORE"));
    }
    if initial
        .get("reuse")
        .is_some_and(|reuse| reuse["action"] != "EXECUTE")
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let valid: bool = c.query_row(
        "SELECT ?1>w.intended_sequence AND ?1<=h.last_sequence AND (w.terminal_sequence IS NULL OR ?1<w.terminal_sequence) FROM workflows w JOIN workspace_header h ON h.singleton=1 WHERE w.command_id=?2",
        params![sequence, workflow], |r| r.get(0),
    ).map_err(db_error)?;
    if !valid || !never_admitted(c, id)? {
        return Err(Error("CORRUPT_STORE"));
    }
    let digest = identity::blob_digest(&canonical(&request(&value), p)?);
    if value["request_digest"] != digest
        || lookup_registration_receipt(c, id, Ok(digest), OPERATION, sequence, p)? != value
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(Some(value))
}

fn require_outcome_capability(
    c: &Connection,
    p: &OperationalProfile,
    initial: &workflows::WorkflowInitialView,
) -> Result<(), Error> {
    let workspace = initial["command"]["workspace"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let genesis = file_outputs::read_fact(c, p, 1, "WORKSPACE_INITIALIZED", workspace)?;
    let manifest = &genesis["record_contracts"];
    if genesis["record_contracts_digest"] != crate::storage_format::digest(manifest)? {
        return Err(Error("CORRUPT_STORE"));
    }
    if manifest["required_contracts"].get(crate::storage_format::CANCEL_OUTCOME)
        != Some(&object!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

/// Sparse lookup through existing workflow/intent/fact indexes. Only explicit
/// native cancellation facts become classifications; absence remains pending.
/// Returned references are not output receipts and cannot satisfy DATA edges.
pub(super) fn references(
    c: &Connection,
    p: &OperationalProfile,
    initial: &workflows::WorkflowInitialView,
    before_sequence: Option<i64>,
) -> Result<std::collections::BTreeMap<String, Value>, Error> {
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
    let result = references_inner(c, p, initial, before_sequence);
    operation.finish(c, result)
}

fn references_inner(
    c: &Connection,
    p: &OperationalProfile,
    initial: &workflows::WorkflowInitialView,
    before_sequence: Option<i64>,
) -> Result<std::collections::BTreeMap<String, Value>, Error> {
    let workflow = initial["command"]["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let count = initial["task_commands"]
        .as_object()
        .ok_or(Error("CORRUPT_STORE"))?
        .len();
    read_operation::step(c, count)?;
    let mut statement = c.prepare(
        "SELECT t.task_path FROM workflow_tasks t WHERE t.workflow_id=?1 AND (EXISTS(SELECT 1 FROM intents i WHERE i.intent_id=t.command_id AND i.operation=?2) OR EXISTS(SELECT 1 FROM facts f WHERE f.entity_id=t.command_id AND f.kind=?3)) ORDER BY t.task_path",
    ).map_err(db_error)?;
    let mut rows = statement
        .query(params![workflow, OPERATION, KIND])
        .map_err(db_error)?;
    let mut result = std::collections::BTreeMap::new();
    let mut capability_checked = false;
    while let Some(row) = rows.next().map_err(db_error)? {
        let slot = row.get_ref(0).map_err(db_error)?;
        let path = slot.as_str().map_err(|_| Error("CORRUPT_STORE"))?;
        if path.len() > p.limits.bytes || result.len() >= count {
            return Err(Error("CORRUPT_STORE"));
        }
        read_operation::step(
            c,
            path.len().checked_add(64).ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        if !capability_checked {
            require_outcome_capability(c, p, initial)?;
            capability_checked = true;
        }
        let receipt =
            read_initial(c, p, initial, path, || Ok(()))?.ok_or(Error("CORRUPT_STORE"))?;
        let sequence = receipt["committed_sequence"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        if before_sequence.is_some_and(|cut| sequence >= cut) {
            return Err(Error("CORRUPT_STORE"));
        }
        let reference = object!({"format":1,"kind":"CANCELED_UNSTARTED",
            "command_id":receipt["intent_id"],"request_digest":receipt["request_digest"],
            "committed_sequence":receipt["committed_sequence"]});
        read_operation::admit_logical(c, &reference)?;
        if result.insert(path.to_owned(), reference).is_some() {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    Ok(result)
}

impl Store<'_> {
    /// Cancel only never-admitted work. The allocated task command ID becomes
    /// an immutable cancellation intent, so future admission cannot reuse it.
    /// This is not cancellation of a running process or external SDK operation.
    pub fn cancel_unstarted_workflow_task(
        &mut self,
        expected: &OwnerStamp,
        workflow: &str,
        path: &str,
    ) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.cancel_unstarted_workflow_task_inner(expected, workflow, path);
        operation.finish(&self.connection, result)
    }

    fn cancel_unstarted_workflow_task_inner(
        &mut self,
        expected: &OwnerStamp,
        workflow: &str,
        path: &str,
    ) -> Result<Value, Error> {
        self.artifact_owner()?;
        if expected != &self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        require_capability(&self.root, self.profile)?;
        if let Some(prior) = read(&self.connection, self.profile, &self.root, workflow, path)? {
            return Ok(prior);
        }
        let initial = workflows::initial(&self.connection, self.profile, workflow)?
            .ok_or(Error("WORKFLOW_NOT_FOUND"))?;
        invocation_segments::require_owner(&self.connection, self.profile, &initial, &self.stamp)?;
        if initial
            .get("reuse")
            .is_some_and(|reuse| reuse["action"] != "EXECUTE")
            || workflows::outcome(&self.connection, self.profile, workflow)?.is_some()
        {
            return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
        }
        let id = initial["task_commands"]
            .get(path)
            .and_then(Value::as_str)
            .ok_or(Error("WORKFLOW_SCOPE_MISMATCH"))?;
        expansion_publication::reject_cancellation_reserved(&self.connection, self.profile, id)?;
        if cleanup::command_reserved(&self.connection, id)? {
            return Err(Error("INTENT_COLLISION"));
        }
        if !never_admitted(&self.connection, id)? {
            return Err(Error("TASK_ALREADY_ADMITTED"));
        }
        let mut body = object!({"intent_id":id,"workflow_id":workflow,"task_path":path,
            "definition_id":initial["construction"]["definition"]["record_id"],
            "run_id":initial["records"]["run"]["record_id"],"invocation_sequence":initial["committed_sequence"],
            "state":"CANCELED","reason":"NEVER_ADMITTED","request_digest":null,
            "profile_id":self.profile.profile_id,"incarnation":self.stamp.incarnation,
            "owner_generation":self.stamp.generation.to_string(),"committed_sequence":null});
        if let Some(reference) = reference_at(
            &self.connection,
            self.profile,
            &initial,
            publication::cut(&self.connection)?,
        )? {
            body["execution_segment"] = reference;
        }
        let digest = identity::blob_digest(&canonical(&request(&body), self.profile)?);
        if lookup(&self.connection, id, &digest, self.profile)?.is_some() {
            return Err(Error("CORRUPT_STORE"));
        }
        admit_write(&self.root, &self.connection, self.profile)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if stamp(&tx)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let next: i64 = tx
            .query_row(
                "SELECT last_sequence+1 FROM workspace_header WHERE singleton=1",
                [],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        body["request_digest"] = digest.clone().into();
        body["committed_sequence"] = next.to_string().into();
        let prepared = prepare_receipt(
            &tx,
            Intent {
                id,
                operation: OPERATION,
                request_digest: &digest,
            },
            &self.stamp.incarnation,
            next,
            &body,
            self.profile,
        )?;
        let mut workspace = state(&tx)?;
        workspace["last_sequence"] = next.to_string().into();
        read_operation::copy_value(&tx, self.profile, &workspace, 0)?;
        let workspace = identity::CanonicalValue::new(&workspace, write_limits(self.profile)?)?;
        read_operation::step(&tx, workspace.as_bytes().len())?;
        let bytes = canonical(&body, self.profile)?
            .len()
            .checked_mul(2)
            .and_then(|n| n.checked_add(workspace.as_bytes().len()))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        #[cfg(test)]
        controls::mark(controls::Phase::BatchBudget);
        if bytes > self.profile.limit("transaction_batch_bytes")?
            || self.profile.limit("transaction_batch_events")? < 1
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        #[cfg(test)]
        if controls::preparation_probe(&tx, bytes) {
            return Err(Error("CANCELLATION_PREPARATION_PROBE"));
        }
        read_operation::commit_handoff(&tx)?;
        fact(&tx, next, &self.stamp, id, KIND, &body, self.profile)?;
        #[cfg(test)]
        controls::mark(controls::Phase::FactWritten);
        prepared.write(&tx)?;
        #[cfg(test)]
        controls::mark(controls::Phase::ReceiptWritten);
        tx.execute(
            "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1",
            [next],
        )
        .map_err(db_error)?;
        projection_prepared(&tx, "workspace", next, &workspace)?;
        tx.commit().map_err(db_error)?;
        Ok(body)
    }

    pub fn workflow_task_cancellation(
        &self,
        workflow: &str,
        path: &str,
    ) -> Result<Option<Value>, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = read(&self.connection, self.profile, &self.root, workflow, path);
        operation.finish(&self.connection, result)
    }
}

impl Snapshot<'_> {
    pub fn workflow_task_cancellation(
        &self,
        workflow: &str,
        path: &str,
    ) -> Result<Option<Value>, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = read(&self.connection, self.profile, &self._root, workflow, path);
        operation.finish(&self.connection, result)
    }
}

#[cfg(test)]
pub(super) mod controls {
    use super::*;
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(crate) enum Phase {
        BatchBudget,
        FactWritten,
        ReceiptWritten,
    }
    #[derive(Clone, Copy)]
    enum Probe {
        Armed,
        Reached {
            remaining: usize,
            batch_bytes: usize,
        },
    }
    thread_local! {
        static PROBE: std::cell::Cell<Option<Probe>> = const { std::cell::Cell::new(None) };
        static PHASE: std::cell::Cell<Option<Phase>> = const { std::cell::Cell::new(None) };
    }
    pub(crate) fn mark(phase: Phase) {
        PHASE.with(|value| value.set(Some(phase)));
    }
    pub(crate) fn reset_phase() {
        PHASE.with(|value| value.set(None));
    }
    pub(crate) fn phase() -> Option<Phase> {
        PHASE.with(std::cell::Cell::get)
    }
    pub(crate) fn arm() {
        PROBE.with(|value| value.set(Some(Probe::Armed)));
    }
    pub(crate) fn preparation_probe(c: &Connection, batch_bytes: usize) -> bool {
        PROBE.with(|value| {
            if matches!(value.get(), Some(Probe::Armed)) {
                value.set(Some(Probe::Reached {
                    remaining: read_operation::remaining_work(c),
                    batch_bytes,
                }));
                true
            } else {
                false
            }
        })
    }
    pub(crate) fn take() -> (usize, usize) {
        PROBE.with(|value| match value.take() {
            Some(Probe::Reached {
                remaining,
                batch_bytes,
            }) => (remaining, batch_bytes),
            _ => panic!("cancellation preparation gate not reached"),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn metadata() -> Connection {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch(
            "CREATE TABLE intents(intent_id TEXT, operation TEXT);
            CREATE TABLE facts(entity_id TEXT, kind TEXT);
            CREATE TABLE runtime_admissions(command_id TEXT);
            CREATE TABLE task_completions(command_id TEXT);",
        )
        .unwrap();
        c
    }

    #[test]
    fn oversized_operation_metadata_cannot_become_cancellation_or_owned_text() {
        let c = metadata();
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        c.execute(
            "INSERT INTO intents VALUES('task',?1)",
            ["x".repeat(p.limits.bytes + 1)],
        )
        .unwrap();
        c.execute("INSERT INTO facts VALUES('task',?1)", [KIND])
            .unwrap();
        assert_eq!(reject(&c, "task"), Err(Error("CORRUPT_STORE")));
        // The direct semantic helper above exports only a bool. Real native
        // connections also impose the profile's SQLite row/document ceiling:
        // that earlier gate must remain RESOURCE_LIMIT, not semantic corruption.
        c.set_limit(
            rusqlite::limits::Limit::SQLITE_LIMIT_LENGTH,
            p.limits.bytes as i32,
        )
        .unwrap();
        assert_eq!(reject(&c, "task"), Err(Error("RESOURCE_LIMIT")));
        c.execute("UPDATE intents SET operation=?1", [OPERATION])
            .unwrap();
        assert_eq!(reject(&c, "task"), Err(Error("WORKFLOW_TASK_CANCELED")));
        c.execute("DELETE FROM facts", []).unwrap();
        assert_eq!(reject(&c, "task"), Err(Error("CORRUPT_STORE")));
    }

    #[test]
    fn surviving_lifecycle_facts_are_not_never_admitted_proof() {
        for kind in ["TASK_ADMITTED", "TASK_COMPLETED"] {
            let c = metadata();
            assert_eq!(never_admitted(&c, "task"), Ok(true));
            c.execute("INSERT INTO facts VALUES('task',?1)", [kind])
                .unwrap();
            assert_eq!(never_admitted(&c, "task"), Err(Error("CORRUPT_STORE")));
        }
    }
}
