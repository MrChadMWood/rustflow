//! Stable local-preview projection over the ordinary native task schema.

use super::*;
use flow_model::preview_submission::{PreviewSubmission, validate_preview_plan};
use flow_store::native_task::local_preview::{
    MAX_TASKS, NAMESPACE, RUN, TaskSnapshot, TaskState, failed_outcome, output_contract,
};
use std::collections::{BTreeMap, BTreeSet};

impl PostgresTasks {
    /// Initialize a fresh preview in a dedicated, precreated PostgreSQL 16+
    /// database. Schema and identity commit together; no database is created.
    pub fn initialize_local_preview(mut client: Client) -> Result<Self, Error> {
        let mut tx = transaction(&mut client)?;
        require_preview_server(&mut tx)?;
        if tx
            .query_one("SELECT to_regnamespace('flow_native_v1') IS NOT NULL", &[])?
            .try_get::<_, bool>(0)?
        {
            return Err(Error::UnsupportedFormat);
        }
        let deployment = Deployment {
            namespace: NAMESPACE.into(),
            incarnation: tx
                .query_one("SELECT pg_catalog.gen_random_uuid()::text", &[])?
                .try_get(0)?,
        };
        Self::initialize_schema(&mut tx, &deployment)?;
        tx.batch_execute(
            "CREATE TABLE flow_native_v1.local_preview_v1 (
                singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
                incarnation text COLLATE \"C\" NOT NULL REFERENCES flow_native_v1.deployment_incarnation
            )",
        )?;
        tx.execute(
            "INSERT INTO flow_native_v1.local_preview_v1 (incarnation) VALUES ($1)",
            &[&deployment.incarnation],
        )?;
        tx.commit()?;
        Ok(Self {
            client: RefCell::new(client),
            deployment,
        })
    }

    /// Open an existing preview using a separate session. Does not initialize,
    /// activate, or repair the database. The returned handle is incarnation-bound.
    pub fn open_local_preview(mut client: Client) -> Result<Self, Error> {
        let mut tx = read_transaction(&mut client)?;
        require_preview_server(&mut tx)?;
        let deployment = preview_deployment(&mut tx)?;
        tx.commit()?;
        Ok(Self {
            client: RefCell::new(client),
            deployment,
        })
    }

    /// Register an entire ordinary DAG in an empty preview. No task is
    /// visible until every invocation and its exact pins have committed.
    pub fn submit_local_preview_plan(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
    ) -> Result<(), Error> {
        validate_preview_plan(tasks)?;
        // Structural validation guarantees a non-empty plan with common run
        // and output contract pins. Require the reserved preview values.
        validate(ordinary_retry::preview_invocation(tasks[0].invocation))?;

        self.command(|tx| {
            require_preview(tx, &self.deployment)?;
            if placement::lock_head(tx, false)?.is_some() {
                return Err(Rejection::Conflict.into());
            }
            // Avoid taking a stronger lock on an already populated store.
            require_empty_invocations(tx)?;
            // Serialize even disjoint plans (and inserts through generic routes).
            // Plain snapshot reads do not conflict with this lock. No task or
            // claim can see these new rows before the transaction commits.
            tx.batch_execute("LOCK TABLE flow_native_v1.invocation IN SHARE ROW EXCLUSIVE MODE")?;
            // READ COMMITTED: use a fresh statement after waiting for any writer.
            require_empty_invocations(tx)?;
            for task in tasks {
                if !placement::submit_bound_in(
                    tx,
                    task.invocation,
                    None,
                    task.predecessors,
                    None,
                    None,
                    Some(placement::CompletionPin::PreviewRetry(task.retry)),
                )? {
                    return Err(Rejection::Conflict.into());
                }
            }
            Ok(())
        })
    }

    /// Verify the complete retained graph in one read-only snapshot before resume.
    pub fn verify_local_preview_plan(&self, tasks: &[PreviewSubmission<'_>]) -> Result<(), Error> {
        validate_preview_plan(tasks)?;
        validate(ordinary_retry::preview_invocation(tasks[0].invocation))?;
        self.inspect_preview(|tx| {
            if read_tasks(tx, &self.deployment, None)?.len() != tasks.len() {
                return Err(Rejection::Conflict.into());
            }
            for task in tasks {
                ordinary_retry::verify_preview_pins(
                    tx,
                    task.invocation,
                    task.predecessors,
                    task.retry,
                )?;
            }
            Ok(())
        })
    }

    /// Cancel one exact name in an existing ordinary local preview. An admitted
    /// attempt is fenced and held, not physically stopped or released.
    pub fn cancel_local_preview_task(&mut self, task: &str) -> Result<Cancellation, Error> {
        validate(valid_key(task))?;
        self.command(|tx| {
            require_preview(tx, &self.deployment)?;
            // Use the native claim lock order: deployment, placement, invocation.
            if placement::lock_head(tx, false)?.is_some() {
                return Err(Rejection::Conflict.into());
            }
            let rows = tx.query(
                "SELECT run, revision, task FROM flow_native_v1.invocation
                 WHERE run = $1 AND task = $2 LIMIT 2",
                &[&RUN, &task],
            )?;
            let id = match rows.as_slice() {
                [] => {
                    read_tasks(tx, &self.deployment, None)?;
                    return Ok(Cancellation::NotFound);
                }
                [row] => invocation_id(row),
                _ => return Err(Error::Invariant),
            };
            validate(id.is_valid())?;
            let locked = lock_invocation(tx, &id)?.ok_or(Error::Invariant)?;
            // Read and validate the preview pins after acquiring the invocation
            // lock: claim, retry recording and completion may have won first.
            read_tasks(tx, &self.deployment, Some(&id))?;
            cancel_locked(tx, &locked)
        })
    }

    /// Work is either natively ready or assigned to a currently live dispatch.
    /// Both answers must come from the same snapshot as the retained evidence.
    pub fn local_preview_has_work(&self) -> Result<bool, Error> {
        self.inspect_preview(|tx| {
            let tasks = read_tasks(tx, &self.deployment, None)?;
            if tasks
                .iter()
                .any(|task| matches!(task.state, TaskState::InFlight))
            {
                return Ok(true);
            }
            for row in tx.query(
                include_str!("ready.sql"),
                &[&"", &"", &"", &i64::from(MAX_TASKS)],
            )? {
                if row.try_get::<_, bool>(3)? {
                    return Ok(true);
                }
            }
            Ok(false)
        })
    }

    /// Read exact retained results without changing expired claims or otherwise
    /// making work runnable. Expired dispatches are displayed as held.
    pub fn local_preview_snapshot(&self) -> Result<Vec<TaskSnapshot>, Error> {
        self.inspect_preview(|tx| {
            let tasks = read_tasks(tx, &self.deployment, None)?;
            if tasks.is_empty() {
                return Err(Error::Invariant);
            }
            Ok(tasks)
        })
    }

    pub(super) fn inspect_preview<T>(
        &self,
        f: impl FnOnce(&mut Transaction<'_>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        self.inspect(|tx| {
            require_preview(tx, &self.deployment)?;
            f(tx)
        })
    }
}

fn require_empty_invocations(tx: &mut Transaction<'_>) -> Result<(), Error> {
    let populated: bool = tx
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM flow_native_v1.invocation)",
            &[],
        )?
        .try_get(0)?;
    if populated {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

pub(super) fn require_preview(
    tx: &mut Transaction<'_>,
    expected: &Deployment,
) -> Result<(), Error> {
    if preview_deployment(tx)? != *expected {
        return Err(Rejection::Inactive.into());
    }
    Ok(())
}

fn require_preview_server(tx: &mut Transaction<'_>) -> Result<(), Error> {
    let supported: bool = tx
        .query_one(
            "SELECT current_setting('server_version_num')::int >= 160000",
            &[],
        )?
        .try_get(0)?;
    if !supported {
        return Err(Error::UnsupportedFormat);
    }
    Ok(())
}

fn preview_deployment(tx: &mut Transaction<'_>) -> Result<Deployment, Error> {
    if !tx
        .query_one(
            "SELECT to_regclass('flow_native_v1.local_preview_v1') IS NOT NULL
                AND to_regclass('flow_native_v1.deployment') IS NOT NULL",
            &[],
        )?
        .try_get::<_, bool>(0)?
    {
        return Err(Error::UnsupportedFormat);
    }
    check_format(tx)?;
    let row = tx
        .query_opt(
            "SELECT d.incarnation FROM flow_native_v1.deployment d
             JOIN flow_native_v1.local_preview_v1 p USING (singleton, incarnation)
             WHERE d.singleton AND d.namespace = $1 AND d.active",
            &[&NAMESPACE],
        )?
        .ok_or(Error::UnsupportedFormat)?;
    let deployment = Deployment {
        namespace: NAMESPACE.into(),
        incarnation: row.try_get(0)?,
    };
    if !valid_deployment(&deployment) {
        return Err(Error::UnsupportedFormat);
    }
    Ok(deployment)
}

fn read_tasks(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    required: Option<&InvocationId>,
) -> Result<Vec<TaskSnapshot>, Error> {
    // A preview never enables placement policy, even for unplaced invocations.
    if !tx
        .query_one("SELECT EXISTS (SELECT 1 FROM flow_native_v1.placement_head WHERE singleton AND revision IS NULL)", &[])?
        .try_get::<_, bool>(0)?
    {
        return Err(Error::Invariant);
    }
    let now = clock_ms(tx)?;
    let contract = output_contract();
    let failure = failed_outcome();
    let rows = tx.query(
        include_str!("local_preview.sql"),
        &[
            &contract,
            &i64::from(MAX_TASKS + 1),
            &deployment.incarnation,
        ],
    )?;
    if rows.len() > MAX_TASKS as usize {
        return Err(Error::Invariant);
    }
    let mut revision = None;
    let mut tasks = Vec::with_capacity(rows.len());
    let mut matched = required.is_none();
    for row in rows {
        let id = InvocationId {
            run: row.try_get(0)?,
            revision: row.try_get(1)?,
            task: row.try_get(2)?,
        };
        let inputs: &str = row.try_get("inputs")?;
        let predecessors: Vec<String> = row.try_get("predecessors")?;
        if !id.is_valid()
            || id.run != RUN
            || !valid_digest(&id.revision)
            || *revision.get_or_insert_with(|| id.revision.clone()) != id.revision
            || !valid_digest(inputs)
            || !row.try_get::<_, bool>("ordinary")?
            || canonical_predecessors(&id, &predecessors).as_ref() != Some(&predecessors)
        {
            return Err(Error::Invariant);
        }
        let epoch: i64 = row.try_get("epoch")?;
        let invocation: &str = row.try_get("invocation_state")?;
        let attempt: Option<&str> = row.try_get("attempt_state")?;
        let commit: Option<&str> = row.try_get("commit_id")?;
        let policy = ordinary_retry::decode_policy(row.try_get("ordinary_retry_delay_ms")?)?;
        let scheduled = row
            .try_get::<_, Option<bool>>("scheduled")?
            .unwrap_or(false);
        let eligible = if scheduled {
            let recorded = row.try_get("retry_recorded_ms")?;
            let eligible = row.try_get("retry_eligible_ms")?;
            if policy.and_then(|p| p.eligible_after(recorded)) != Some(eligible) {
                return Err(Error::Invariant);
            }
            Some(eligible)
        } else {
            None
        };
        if epoch == 2 {
            let deadline: i64 = row.try_get("deadline_ms")?;
            if eligible.is_none_or(|at| deadline <= at) {
                return Err(Error::Invariant);
            }
        }
        let state = match (epoch, invocation, attempt, commit) {
            (0, "ready", None, None) => TaskState::Queued,
            (0, "cancelled", None, None) => TaskState::Cancelled,
            (1, "retry_waiting", Some("retry_scheduled"), None) => TaskState::RetryWaiting {
                eligible_at_ms: eligible.ok_or(Error::Invariant)?,
            },
            (1, "held" | "cancel_held", Some("retry_scheduled"), None) => TaskState::Held,
            (1 | 2, "active", Some("active"), None)
                if row.try_get::<_, i64>("deadline_ms")? > now =>
            {
                TaskState::InFlight
            }
            (1 | 2, "active", Some("active"), None)
            | (1 | 2, "held" | "cancel_held", Some("held"), None) => TaskState::Held,
            (1 | 2, "complete", Some("complete"), Some(commit)) if valid_key(commit) => {
                let worker: String = row.try_get("worker")?;
                let outcome: &str = row.try_get("outcome")?;
                let bytes: Option<&[u8]> = row.try_get("bundle")?;
                if !row.try_get::<_, bool>("ordinary_acceptance")? {
                    return Err(Error::Invariant);
                }
                match (row.try_get::<_, bool>("succeeded")?, bytes) {
                    (false, None) if outcome == failure => TaskState::Failed { worker },
                    (true, Some(bytes)) => {
                        let bundle = bundle::decode_bytes(bytes, outcome, NAMESPACE)?;
                        if !bundle.is_inline_ordinary() {
                            return Err(Error::Invariant);
                        }
                        TaskState::Succeeded { worker, bundle }
                    }
                    _ => return Err(Error::Invariant),
                }
            }
            _ => return Err(Error::Invariant),
        };
        matched |= required == Some(&id);
        if epoch != 0 {
            let worker: &str = row.try_get("worker")?;
            let attempt: &str = row.try_get("attempt_id")?;
            if !valid_key(worker)
                || !valid_key(attempt)
                || row.try_get::<_, i64>("deadline_ms")? <= 0
            {
                return Err(Error::Invariant);
            }
        }
        tasks.push(TaskSnapshot {
            name: id.task,
            predecessors,
            state,
        });
    }
    if !matched {
        return Err(Error::Invariant);
    }
    validate_graph(&tasks)?;
    Ok(tasks)
}

fn validate_graph(tasks: &[TaskSnapshot]) -> Result<(), Error> {
    let states: BTreeMap<_, _> = tasks.iter().map(|task| (&task.name, &task.state)).collect();
    for task in tasks {
        for predecessor in &task.predecessors {
            let state = states.get(predecessor).ok_or(Error::Invariant)?;
            if !matches!(task.state, TaskState::Queued | TaskState::Cancelled)
                && !matches!(state, TaskState::Succeeded { .. })
            {
                return Err(Error::Invariant);
            }
        }
    }
    let mut visited = BTreeSet::new();
    while visited.len() < tasks.len() {
        let before = visited.len();
        for task in tasks {
            if task.predecessors.iter().all(|name| visited.contains(name)) {
                visited.insert(&task.name);
            }
        }
        if visited.len() == before {
            return Err(Error::Invariant);
        }
    }
    Ok(())
}
