//! Atomic selector decisions and never-admitted skips using existing facts/intents.
use super::*;
use flow_model::{workflow, workflow_branches as model};
use std::collections::{BTreeMap, BTreeSet};

const DECIDE: &str = "decide_workflow_branch";
const SKIP: &str = "skip_workflow_branch_task";
const DECIDED: &str = "WORKFLOW_BRANCH_DECIDED";
pub(super) const SKIPPED: &str = "WORKFLOW_BRANCH_TASK_SKIPPED";
pub(super) const DECISION_FIELDS: &[&str] = &[
    "workflow_id",
    "selector",
    "selector_command_id",
    "definition_id",
    "run_id",
    "invocation_sequence",
    "contract_id",
    "completion_sequence",
    "completion_digest",
    "result_id",
    "selected",
    "skipped",
    "profile_id",
    "incarnation",
    "intent_id",
    "owner_generation",
    "committed_sequence",
    "request_digest",
];
pub(super) const SKIP_FIELDS: &[&str] = &[
    "workflow_id",
    "task_path",
    "command_id",
    "decision_id",
    "decision_sequence",
    "decision_digest",
    "state",
    "reason",
    "intent_id",
    "owner_generation",
    "committed_sequence",
    "request_digest",
    "incarnation",
];

fn enabled(c: &Connection, p: &OperationalProfile) -> Result<bool, Error> {
    expansion_families::capability(c, p, crate::storage_format::WORKFLOW_BRANCHES)
}

pub(super) fn require_definition(
    c: &Connection,
    p: &OperationalProfile,
    definition: &Value,
) -> Result<(), Error> {
    for task in definition["payload"]["tasks"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?
    {
        if model::selector(task)? || task["control_rule"] == "none_failed_min_one_success" {
            if !enabled(c, p)? {
                return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
            }
            if definition["payload"].get("keyed_expansions").is_some() {
                return Err(Error("UNSUPPORTED_BRANCH_CONTRACT"));
            }
        }
    }
    Ok(())
}

fn decision_id(
    initial: &WorkflowInitialView,
    path: &str,
    p: &OperationalProfile,
) -> Result<String, Error> {
    let digest = identity::blob_digest(&canonical(
        &object!({"workflow":initial["command"]["command_id"],"selector":path,"contract":model::CONTRACT}),
        p,
    )?);
    Ok(format!("command:r128:{}", &digest[7..39]))
}

fn receipt(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    operation: &str,
    kind: &str,
) -> Result<Option<Value>, Error> {
    read_operation::step(c, id.len() + 128)?;
    let (count, sequence): (i64, Option<i64>) = c.query_row(
        "SELECT count(*),max(sequence) FROM (SELECT sequence FROM facts WHERE entity_id=?1 AND kind=?2 LIMIT 2)",
        params![id, kind], |r| Ok((r.get(0)?, r.get(1)?))).map_err(db_error)?;
    let present: bool = c
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM intents WHERE intent_id=?1 AND operation=?2)",
            params![id, operation],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    if count == 0 && !present {
        return Ok(None);
    }
    if count != 1 || !present {
        return Err(Error("CORRUPT_STORE"));
    }
    let sequence = sequence.ok_or(Error("CORRUPT_STORE"))?;
    let body = file_outputs::read_fact(c, p, sequence, kind, id)?;
    let digest = body["request_digest"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?
        .to_owned();
    if body["committed_sequence"] != sequence.to_string()
        || lookup_registration_receipt(c, id, Ok(digest), operation, sequence, p)? != body
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(Some(body))
}

pub(super) fn reject(c: &Connection, p: &OperationalProfile, id: &str) -> Result<(), Error> {
    if receipt(c, p, id, SKIP, SKIPPED)?.is_some() {
        return Err(Error("WORKFLOW_TASK_SKIPPED"));
    }
    Ok(())
}

/// Absence is not permission: a reserved skip cannot coexist with native
/// admission, even when an admission or completion projection was deleted.
pub(super) fn validate_completion_absence(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
) -> Result<(), Error> {
    read_operation::step(c, 1)?;
    // Inventory-only readers must authenticate enrollment independently of
    // completion presence. Unresolved effects remain absent completions, not
    // evidence that a task was never dispatched.
    effects::read(c, p, id, publication::cut(c)?)?;
    let present: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND kind=?2) OR EXISTS(SELECT 1 FROM intents WHERE intent_id=?1 AND operation=?3)",
        params![id, SKIPPED, SKIP], |row| row.get(0),
    ).map_err(db_error)?;
    if !present {
        return Ok(());
    }
    if receipt(c, p, id, SKIP, SKIPPED)?.is_some() {
        match never_admitted(c, id) {
            Err(Error("TASK_ALREADY_ADMITTED")) => return Err(Error("CORRUPT_STORE")),
            result => result?,
        }
    }
    Ok(())
}

fn never_admitted(c: &Connection, id: &str) -> Result<(), Error> {
    let occupied: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM runtime_admissions WHERE command_id=?1) OR EXISTS(SELECT 1 FROM task_completions WHERE command_id=?1) OR EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND kind IN ('TASK_ADMITTED','TASK_COMPLETED','EXTERNAL_EFFECT_DISPATCH_POSSIBLE_V1'))",
        [id], |r| r.get(0)).map_err(db_error)?;
    if occupied {
        return Err(Error("TASK_ALREADY_ADMITTED"));
    }
    Ok(())
}

fn proposal(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    path: &str,
) -> Result<Option<Value>, Error> {
    let id = initial["task_commands"][path]
        .as_str()
        .ok_or(Error("WORKFLOW_SCOPE_MISMATCH"))?;
    let Some(completion) = task_completions::read(c, p, id)? else {
        return Ok(None);
    };
    if completion["execution"] != "SUCCEEDED" {
        return Ok(None);
    }
    let slot = &completion["outputs"]["result"];
    if slot["presence"] != "PRESENT" {
        return Err(Error("BRANCH_OUTPUT_ABSENT"));
    }
    let selected = model::choices(&slot["result"]["payload"]["value"], &mut |n| {
        read_operation::step(c, n)
    })?;
    let graph = model::BranchGraph::new(&initial["construction"]["definition"], &mut |n| {
        read_operation::step(c, n)
    })?;
    let skipped = graph.skips(path, &selected, &mut |n| read_operation::step(c, n))?;
    let commands = initial["task_commands"]
        .as_object()
        .ok_or(Error("CORRUPT_STORE"))?;
    // Partial target plans cannot reinterpret a selector's direct-path contract.
    if graph
        .descendants(path, &mut |n| read_operation::step(c, n))?
        .iter()
        .any(|path| !commands.contains_key(*path))
    {
        return Err(Error("UNSUPPORTED_BRANCH_SELECTION_SCOPE"));
    }
    let body = object!({"workflow_id":initial["command"]["command_id"], "selector":path,
        "selector_command_id":id,"definition_id":initial["construction"]["definition"]["record_id"],
        "run_id":initial["records"]["run"]["record_id"],"invocation_sequence":initial["committed_sequence"],
        "contract_id":model::CONTRACT,"completion_sequence":completion["committed_sequence"],
        "completion_digest":identity::blob_digest(&canonical(&completion,p)?),"result_id":slot["result"]["record_id"],
        "selected":selected,"skipped":skipped,"profile_id":p.profile_id,"incarnation":initial["incarnation"]});
    read_operation::admit_logical(c, &body)?;
    Ok(Some(body))
}

fn skip_body(initial: &WorkflowInitialView, decision: &Value, path: &str) -> Value {
    object!({"workflow_id":initial["command"]["command_id"],"task_path":path,"command_id":initial["task_commands"][path],
        "decision_id":decision["intent_id"],"decision_sequence":decision["committed_sequence"],
        "decision_digest":decision["request_digest"],"state":"SKIPPED","reason":"EXCLUSIVE_UNSELECTED_PATH","incarnation":initial["incarnation"]})
}

fn seal_body(
    body: &mut Value,
    id: &str,
    sequence: i64,
    generation: &Value,
    p: &OperationalProfile,
) -> Result<(), Error> {
    body["intent_id"] = id.into();
    body["owner_generation"] = generation.clone();
    body["committed_sequence"] = sequence.to_string().into();
    body["request_digest"] = identity::blob_digest(&canonical(body, p)?).into();
    Ok(())
}

/// Verify both immutable copies and independently rederive the entire decision
/// from the native selector completion/output and Definition, on every read.
fn read_decision(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    path: &str,
) -> Result<Option<Value>, Error> {
    let id = decision_id(initial, path, p)?;
    let Some(body) = receipt(c, p, &id, DECIDE, DECIDED)? else {
        return Ok(None);
    };
    let sequence = body["committed_sequence"]
        .as_str()
        .and_then(|s| s.parse::<i64>().ok())
        .ok_or(Error("CORRUPT_STORE"))?;
    let mut expected = proposal(c, p, initial, path)?.ok_or(Error("CORRUPT_STORE"))?;
    let generation = if initial["command"]["arguments"]
        .get("invocation_policy")
        .is_some()
    {
        Value::String(
            invocation_segments::at_cut(c, p, initial, sequence - 1)?
                .generation
                .to_string(),
        )
    } else {
        initial["owner_generation"].clone()
    };
    seal_body(&mut expected, &id, sequence, &generation, p)?;
    if expected != body
        || sequence
            <= body["completion_sequence"]
                .as_str()
                .and_then(|s| s.parse::<i64>().ok())
                .ok_or(Error("CORRUPT_STORE"))?
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let last = sequence
        .checked_add(
            body["skipped"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?
                .len() as i64,
        )
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let valid: bool = c.query_row("SELECT ?1<=h.last_sequence AND (w.terminal_sequence IS NULL OR ?1<w.terminal_sequence) FROM workflows w JOIN workspace_header h ON h.singleton=1 WHERE w.command_id=?2", params![last,initial["command"]["command_id"].as_str()], |r| r.get(0)).map_err(db_error)?;
    if !valid {
        return Err(Error("CORRUPT_STORE"));
    }
    for (index, path) in body["skipped"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?
        .iter()
        .enumerate()
    {
        let path = path.as_str().ok_or(Error("CORRUPT_STORE"))?;
        let command = initial["task_commands"][path]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        never_admitted(c, command).map_err(|_| Error("CORRUPT_STORE"))?;
        let actual = receipt(c, p, command, SKIP, SKIPPED)?.ok_or(Error("CORRUPT_STORE"))?;
        let mut expected = skip_body(initial, &body, path);
        seal_body(
            &mut expected,
            command,
            sequence
                .checked_add(index as i64 + 1)
                .ok_or(Error("RESOURCE_LIMIT"))?,
            &generation,
            p,
        )?;
        if actual != expected {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    Ok(Some(body))
}

pub(super) fn decisions(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
) -> Result<BTreeMap<String, Value>, Error> {
    let mut result = BTreeMap::new();
    let definition = &initial["construction"]["definition"];
    if !definition["payload"]["tasks"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?
        .iter()
        .any(|task| !task["branch_contract_id"].is_null())
    {
        return Ok(result);
    }
    for task in definition["payload"]["tasks"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?
    {
        if model::selector(task)? {
            if !enabled(c, p)? {
                return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
            }
            let path = task["path"].as_str().ok_or(Error("CORRUPT_STORE"))?;
            if initial["task_commands"].get(path).is_some() {
                if let Some(body) = read_decision(c, p, initial, path)? {
                    result.insert(path.to_owned(), body);
                }
            }
        }
    }
    // Orphan skips cannot disappear into an ordinary pending task. Scan selected
    // commands through existing indexes even if a decision copy was deleted.
    for (path, command) in initial["task_commands"]
        .as_object()
        .ok_or(Error("CORRUPT_STORE"))?
    {
        if let Some(skip) = receipt(
            c,
            p,
            command.as_str().ok_or(Error("CORRUPT_STORE"))?,
            SKIP,
            SKIPPED,
        )? {
            if !result.values().any(|d| {
                d["intent_id"] == skip["decision_id"]
                    && d["skipped"]
                        .as_array()
                        .is_some_and(|paths| paths.iter().any(|v| v == path))
            }) {
                return Err(Error("CORRUPT_STORE"));
            }
        }
    }
    Ok(result)
}

pub(super) fn classifications(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    canceled: &BTreeMap<String, Value>,
) -> Result<Vec<(String, workflow::NonExecutionState)>, Error> {
    let definition = &initial["construction"]["definition"];
    if !definition["payload"]["tasks"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?
        .iter()
        .any(|t| !t["branch_contract_id"].is_null())
    {
        return Ok(Vec::new());
    }
    let decisions = decisions(c, p, initial)?;
    let graph = model::BranchGraph::new(definition, &mut |n| read_operation::step(c, n))?;
    let skipped: BTreeSet<_> = decisions
        .values()
        .flat_map(|d| {
            d["skipped"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
        })
        .collect();
    if skipped.iter().any(|path| canceled.contains_key(*path)) {
        return Err(Error("CORRUPT_STORE"));
    }
    let mut states: BTreeMap<String, workflow::NonExecutionState> = skipped
        .iter()
        .map(|path| ((*path).to_owned(), workflow::NonExecutionState::Skipped))
        .collect();
    for task in definition["payload"]["tasks"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?
    {
        let path = task["path"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        if model::selector(task)?
            && !decisions.contains_key(path)
            && !skipped.contains(path)
            && !canceled.contains_key(path)
            && initial["task_commands"].get(path).is_some()
        {
            let command = initial["task_commands"][path]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            // Definitive failure/cancellation retains existing ordinary trigger
            // semantics. A successful selector still waits for its decision.
            if task_completions::read(c, p, command)?.is_some_and(|r| r["execution"] != "SUCCEEDED")
            {
                continue;
            }
            for descendant in graph.descendants(path, &mut |n| read_operation::step(c, n))? {
                if initial["task_commands"].get(descendant).is_some()
                    && !skipped.contains(descendant)
                {
                    states.insert(descendant.to_owned(), workflow::NonExecutionState::Waiting);
                }
            }
        }
    }
    Ok(states.into_iter().collect())
}

/// Finalization cannot bypass an undecided successful selector merely because
/// another parent has already blocked all its descendants.
pub(super) fn completion_decisions(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    before: i64,
    evidence_cut: Option<i64>,
) -> Result<Option<Value>, Error> {
    let tasks = initial["construction"]["definition"]["payload"]["tasks"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?;
    if !tasks
        .iter()
        .any(|task| !task["branch_contract_id"].is_null())
    {
        return Ok(None);
    }
    let decisions = decisions(c, p, initial)?;
    for task in tasks {
        let path = task["path"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        if model::selector(task)?
            && initial["task_commands"].get(path).is_some()
            && !decisions.contains_key(path)
            && proposal(c, p, initial, path)?.is_some()
        {
            return Err(Error("WORKFLOW_BRANCH_DECISION_REQUIRED"));
        }
    }
    for decision in decisions.values() {
        let last = decision["committed_sequence"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .and_then(|n| n.checked_add(decision["skipped"].as_array()?.len() as i64))
            .ok_or(Error("CORRUPT_STORE"))?;
        if last >= before || evidence_cut.is_some_and(|cut| last > cut) {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    serde_json::to_value(decisions)
        .map(Some)
        .map_err(|_| Error("CORRUPT_STORE"))
}

impl Store<'_> {
    /// Passive, source-free explanations for committed selector decisions.
    pub fn workflow_branch_decisions(&self, workflow: &str) -> Result<Value, Error> {
        inspect_decisions(&self.connection, self.profile, &self.root, workflow)
    }
    /// Reconcile completed selectors without executing Python or renewing an
    /// invocation. One complete decision and all skips commit in one transaction.
    pub fn resolve_workflow_branches(&mut self, workflow: &str) -> Result<(), Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.resolve_workflow_branches_inner(workflow);
        operation.finish(&self.connection, result)
    }

    fn resolve_workflow_branches_inner(&mut self, workflow: &str) -> Result<(), Error> {
        self.artifact_owner()?;
        let initial = workflows::initial(&self.connection, self.profile, workflow)?
            .ok_or(Error("WORKFLOW_NOT_FOUND"))?;
        let definition = &initial["construction"]["definition"];
        if !definition["payload"]["tasks"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
            .iter()
            .any(|t| !t["branch_contract_id"].is_null())
        {
            return Ok(());
        }
        require_definition(&self.connection, self.profile, definition)?;
        invocation_segments::require_owner(&self.connection, self.profile, &initial, &self.stamp)?;
        let existing = decisions(&self.connection, self.profile, &initial)?;
        if workflows::outcome(&self.connection, self.profile, workflow)?.is_some() {
            return Ok(());
        }
        let mut pending = Vec::new();
        let mut reserved_skips = BTreeSet::new();
        for task in definition["payload"]["tasks"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
        {
            let path = task["path"].as_str().ok_or(Error("CORRUPT_STORE"))?;
            if !model::selector(task)?
                || existing.contains_key(path)
                || initial["task_commands"].get(path).is_none()
            {
                continue;
            }
            let Some(body) = proposal(&self.connection, self.profile, &initial, path)? else {
                continue;
            };
            let id = decision_id(&initial, path, self.profile)?;
            let skips: Vec<String> = body["skipped"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?
                .iter()
                .map(|v| v.as_str().map(str::to_owned).ok_or(Error("CORRUPT_STORE")))
                .collect::<Result<_, _>>()?;
            for path in &skips {
                let command = initial["task_commands"][path]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?;
                read_operation::step(&self.connection, command.len() + 64)?;
                if !reserved_skips.insert(command.to_owned()) {
                    return Err(Error("INTENT_COLLISION"));
                }
                never_admitted(&self.connection, command)?;
                let occupied: bool = self
                    .connection
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM intents WHERE intent_id=?1)",
                        [command],
                        |r| r.get(0),
                    )
                    .map_err(db_error)?;
                if occupied || cleanup::command_reserved(&self.connection, command)? {
                    return Err(Error("INTENT_COLLISION"));
                }
            }
            pending.push((id, body, skips));
        }
        if pending.is_empty() {
            return Ok(());
        }
        // One inherited operation has exactly one irreversible handoff. Finish
        // validating every available decision before any durable mutation.
        admit_write(&self.root, &self.connection, self.profile)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if stamp(&tx)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let next = publication::cut(&tx)?
            .checked_add(1)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let generation = Value::String(self.stamp.generation.to_string());
        let mut entries = Vec::new();
        for (id, mut body, skips) in pending {
            let decision_index = entries.len();
            let decision_sequence = next
                .checked_add(decision_index as i64)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            seal_body(&mut body, &id, decision_sequence, &generation, self.profile)?;
            entries.push((id, DECIDE, DECIDED, body));
            for (index, path) in skips.iter().enumerate() {
                let command = initial["task_commands"][path]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?;
                let mut skip = skip_body(&initial, &entries[decision_index].3, path);
                seal_body(
                    &mut skip,
                    command,
                    decision_sequence
                        .checked_add(index as i64 + 1)
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                    &generation,
                    self.profile,
                )?;
                entries.push((command.to_owned(), SKIP, SKIPPED, skip));
            }
        }
        let mut prepared = Vec::new();
        let mut bytes = 0usize;
        for (index, (id, operation, _, body)) in entries.iter().enumerate() {
            let digest = body["request_digest"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            bytes = bytes
                .checked_add(
                    canonical(body, self.profile)?
                        .len()
                        .checked_mul(2)
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )
                .ok_or(Error("RESOURCE_LIMIT"))?;
            prepared.push(prepare_receipt(
                &tx,
                Intent {
                    id,
                    operation,
                    request_digest: digest,
                },
                &self.stamp.incarnation,
                next + index as i64,
                body,
                self.profile,
            )?);
        }
        let last = next + entries.len() as i64 - 1;
        let mut workspace = state(&tx)?;
        workspace["last_sequence"] = last.to_string().into();
        let workspace = identity::CanonicalValue::new(&workspace, write_limits(self.profile)?)?;
        bytes = bytes
            .checked_add(workspace.as_bytes().len())
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if bytes > self.profile.limit("transaction_batch_bytes")?
            || entries.len() > self.profile.limit("transaction_batch_events")?
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        read_operation::step(&tx, bytes)?;
        #[cfg(test)]
        if controls::probe(&tx) {
            return Err(Error("BRANCH_PREPARATION_PROBE"));
        }
        read_operation::commit_handoff(&tx)?;
        for (index, ((id, _, kind, body), prepared)) in entries.iter().zip(prepared).enumerate() {
            fact(
                &tx,
                next + index as i64,
                &self.stamp,
                id,
                kind,
                body,
                self.profile,
            )?;
            #[cfg(test)]
            controls::fact_written();
            prepared.write(&tx)?;
        }
        tx.execute(
            "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1",
            [last],
        )
        .map_err(db_error)?;
        projection_prepared(&tx, "workspace", last, &workspace)?;
        tx.commit().map_err(db_error)?;
        Ok(())
    }
}

fn inspect_decisions(
    c: &Connection,
    p: &OperationalProfile,
    root: &Root,
    workflow: &str,
) -> Result<Value, Error> {
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
    let result = (|| {
        read_operation::bind_root(c, p, root)?;
        let initial = workflows::initial(c, p, workflow)?.ok_or(Error("WORKFLOW_NOT_FOUND"))?;
        serde_json::to_value(decisions(c, p, &initial)?).map_err(|_| Error("CORRUPT_STORE"))
    })();
    operation.finish(c, result)
}

impl Snapshot<'_> {
    pub fn workflow_branch_decisions(&self, workflow: &str) -> Result<Value, Error> {
        inspect_decisions(&self.connection, self.profile, &self._root, workflow)
    }
}

#[cfg(test)]
#[path = "workflow_branch_integration_tests.rs"]
mod integration_tests;

#[cfg(test)]
mod controls {
    use super::*;
    pub(super) fn image(c: &Connection) -> Vec<(String, Vec<Vec<rusqlite::types::Value>>)> {
        let names: Vec<String> = c.prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name").unwrap()
            .query_map([], |row| row.get(0)).unwrap().collect::<Result<_, _>>().unwrap();
        names
            .into_iter()
            .map(|name| {
                // Catalogue names are native admitted schema, not public input.
                let mut statement = c
                    .prepare(&format!("SELECT * FROM \"{name}\" ORDER BY rowid"))
                    .unwrap();
                let columns = statement.column_count();
                let rows = statement
                    .query_map([], |row| {
                        (0..columns)
                            .map(|column| row.get(column))
                            .collect::<rusqlite::Result<Vec<_>>>()
                    })
                    .unwrap()
                    .collect::<Result<_, _>>()
                    .unwrap();
                (name, rows)
            })
            .collect()
    }
    thread_local! {
        static PROBE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
        static REMAINING: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
        static FACTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
    pub(super) fn probe(c: &Connection) -> bool {
        if PROBE.with(|flag| flag.replace(false)) {
            REMAINING.with(|value| value.set(Some(read_operation::remaining_work(c))));
            true
        } else {
            false
        }
    }
    pub(super) fn fact_written() {
        FACTS.with(|value| value.set(value.get() + 1));
    }

    #[test]
    #[ignore = "requires a fresh native completed-selector fixture from test_native_branches"]
    fn native_preparation_short_budget_and_late_sql_failure_roll_back_every_table() {
        let path = std::env::var("RUSTFLOW_BRANCH_TEST_FIXTURE").expect("explicit native fixture");
        let input: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let p = flow_model::profile::parse(
            &std::fs::read(input["profile"].as_str().unwrap()).unwrap(),
            true,
        )
        .unwrap();
        let root = Path::new(input["workspace"].as_str().unwrap());
        let mut store = Store::recover_workflow_execution(root, &p, &input["command"]).unwrap();
        let workflow = input["command"]["command_id"].as_str().unwrap();
        let before = image(&store.connection);
        let operation =
            read_operation::Operation::begin(&store.connection, &p, std::time::Instant::now())
                .unwrap();
        let available = read_operation::remaining_work(&store.connection);
        PROBE.with(|flag| flag.set(true));
        let measured = store.resolve_workflow_branches(workflow);
        assert_eq!(measured, Err(Error("BRANCH_PREPARATION_PROBE")));
        let used = available - REMAINING.with(|value| value.take().expect("preparation reached"));
        assert_eq!(
            operation.finish(&store.connection, measured),
            Err(Error("BRANCH_PREPARATION_PROBE"))
        );
        assert_eq!(image(&store.connection), before);
        assert!(used > 0);

        let operation =
            read_operation::Operation::begin(&store.connection, &p, std::time::Instant::now())
                .unwrap();
        let available = read_operation::remaining_work(&store.connection);
        read_operation::step(&store.connection, available - (used - 1)).unwrap();
        FACTS.with(|value| value.set(0));
        let short = store.resolve_workflow_branches(workflow);
        assert_eq!(short, Err(Error("RESOURCE_LIMIT")));
        assert_eq!(
            operation.finish(&store.connection, short),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(FACTS.with(std::cell::Cell::get), 0);
        assert_eq!(image(&store.connection), before);

        store.connection.execute_batch("CREATE TEMP TRIGGER branch_skip_abort BEFORE INSERT ON intents WHEN NEW.operation='skip_workflow_branch_task' BEGIN SELECT RAISE(ABORT,'after skip fact'); END;").unwrap();
        let late = store.resolve_workflow_branches(workflow);
        assert!(
            late.is_err(),
            "injected skip receipt failure must not commit"
        );
        assert_eq!(
            FACTS.with(std::cell::Cell::get),
            2,
            "both decision and skip facts reached before rollback"
        );
        assert_eq!(image(&store.connection), before);
        store
            .connection
            .execute_batch("DROP TRIGGER branch_skip_abort;")
            .unwrap();

        store.resolve_workflow_branches(workflow).unwrap();
        let decisions = store.workflow_branch_decisions(workflow).unwrap();
        assert_eq!(decisions["select"]["skipped"], object!(["right"]));
        assert_eq!(
            store
                .connection
                .query_row("SELECT count(*) FROM runtime_admissions", [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            1
        );
        println!(
            "NATIVE_BRANCH_PREPARATION_WORK={used}; SHORT_RESOURCE_AND_LATE_SQL_ROLLBACK=PASS; ORIGINAL_ERROR={late:?}"
        );
    }
}
