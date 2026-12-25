//! One fenced workflow intent/run/plan; child admissions cannot escape its scope.
use super::*;

#[path = "workflow_control.rs"]
mod control;

#[path = "workflow_history.rs"]
mod history;
pub(super) use history::current as current_history;
pub(super) use history::{HistoryDependencies, with_dependencies};
pub(super) use history::{TaskReceipt, ValidatedHistory};

#[cfg(test)]
#[path = "workflow_preparation_probe.rs"]
pub(super) mod preparation_refusal_probe;

#[cfg(test)]
#[path = "workflow_progress_diagnostic.rs"]
mod progress_diagnostic;

#[cfg(test)]
thread_local! {
    static PROGRESS_WORK_PROBE: std::cell::RefCell<Option<Vec<(&'static str, usize)>>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(super) fn arm_progress_work_probe() {
    PROGRESS_WORK_PROBE.with(|probe| *probe.borrow_mut() = Some(Vec::new()));
}

#[cfg(test)]
pub(super) fn take_progress_work_probe() -> Vec<(&'static str, usize)> {
    PROGRESS_WORK_PROBE.with(|probe| probe.borrow_mut().take().unwrap_or_default())
}

#[cfg(test)]
fn progress_work_stage(c: &Connection, stage: &'static str) {
    PROGRESS_WORK_PROBE.with(|probe| {
        if let Some(stages) = probe.borrow_mut().as_mut() {
            stages.push((stage, read_operation::remaining_work(c)));
        }
    });
}

/// Read-only progress data for native scheduling consumers. Holding this view
/// grants no execution permission or authority over later activity/ownership.
pub struct WorkflowProgressView {
    initial: WorkflowInitialView,
    tasks: BTreeMap<String, read_operation::ReadValue>,
    canceled: BTreeMap<String, Value>,
    classifications: Vec<(String, workflow::NonExecutionState)>,
}
impl WorkflowProgressView {
    pub(super) fn completed_task_proof(&self, path: &str) -> Option<read_operation::ReadValue> {
        self.tasks.get(path).cloned()
    }
    /// Authenticated non-execution facts, never output completion receipts.
    pub fn classifications(
        &self,
    ) -> impl ExactSizeIterator<Item = (&str, workflow::NonExecutionState)> {
        self.classifications
            .iter()
            .map(|(path, state)| (path.as_str(), *state))
    }
    pub fn has_unresolved_tasks(&self) -> bool {
        self.classifications
            .iter()
            .any(|(_, state)| *state == workflow::NonExecutionState::Uncertain)
    }
    pub fn canceled_tasks(&self) -> &BTreeMap<String, Value> {
        &self.canceled
    }
    pub fn initial(&self) -> &WorkflowInitialView {
        &self.initial
    }
    pub fn tasks(&self) -> impl ExactSizeIterator<Item = (&str, &Value)> {
        self.tasks
            .iter()
            .map(|(path, receipt)| (path.as_str(), &**receipt))
    }
    pub fn completed_task(&self, path: &str) -> Option<&Value> {
        self.tasks.get(path).map(|receipt| &**receipt)
    }
    /// Already derived from the authenticated invocation, never a child override.
    pub fn task_partition(&self, path: &str) -> Result<Option<&Value>, Error> {
        // All selected lookups were precharged in this native view's operation.
        workflow::partitions::effective_partition_from_validated(
            &self.initial["command"]["arguments"],
            path,
            &mut |_| Ok(()),
        )
    }
}
use flow_model::workflow;
use std::collections::{BTreeMap, BTreeSet};

/// Immutable logical invocation view. Construction lookup borrows its separately
/// authenticated receipt; this is intentionally not a raw JSON/Deref interface.
#[derive(Clone, Debug)]
pub struct WorkflowInitialView {
    proof: read_operation::ReadValue,
    // At most the last seal already authenticated by a namespace audit. It is
    // computation data under this initial's existing origin, never a prefix.
    static_seal: Option<std::sync::Arc<expansion_publication::NativeSealContent>>,
}
impl PartialEq for WorkflowInitialView {
    fn eq(&self, other: &Self) -> bool {
        self.proof == other.proof
            && self.proof.workflow_construction() == other.proof.workflow_construction()
    }
}
impl WorkflowInitialView {
    /// Keep the caller's already-authenticated initial without extending the
    /// optional seal-content slot. This changes no logical record or authority.
    pub(super) fn without_static_seal(mut self) -> Self {
        self.static_seal = None;
        self
    }
    pub(super) fn with_static_seal(
        mut self,
        content: std::sync::Arc<expansion_publication::NativeSealContent>,
    ) -> Self {
        self.static_seal = Some(content);
        self
    }
    pub(super) fn static_seal_content(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        id: &str,
    ) -> Result<Option<&expansion_publication::NativeSealContent>, Error> {
        let Some(content) = self.static_seal.as_deref() else {
            return Ok(None);
        };
        read_operation::step(c, id.len() + 1)?;
        if !content.matches_id(id) || !self.current_generation_initial(c, p)? {
            return Ok(None);
        }
        Ok(Some(content))
    }
    pub(super) fn same_native_initial(&self, c: &Connection, other: &Self) -> Result<bool, Error> {
        if std::ptr::eq(&*self.proof, &*other.proof)
            && std::ptr::eq(
                self.proof.workflow_construction(),
                other.proof.workflow_construction(),
            )
        {
            read_operation::step(c, 1)?;
            return Ok(true);
        }
        read_operation::step(c, self.proof.encoded_bytes()?)?;
        read_operation::step(c, self.construction_proof()?.encoded_bytes()?)?;
        Ok(self == other)
    }
    pub(super) fn generation_readiness(
        &self,
        c: &Connection,
        p: &OperationalProfile,
    ) -> Result<Option<&std::sync::Arc<flow_model::keyed_expansions::GenerationReadiness>>, Error>
    {
        self.proof.generation_readiness(c, p)
    }
    pub(super) fn current_generation_initial(
        &self,
        c: &Connection,
        p: &OperationalProfile,
    ) -> Result<bool, Error> {
        self.proof.current_generation_initial(c, p)
    }
    pub(super) fn construction_proof(&self) -> Result<read_operation::ReadValue, Error> {
        self.proof.workflow_construction_proof()
    }
    pub(super) fn construction_ref(&self) -> Option<&read_operation::ReadValue> {
        self.proof.workflow_construction_ref()
    }
    pub(super) fn generation_profile_owner(
        &self,
        c: &Connection,
    ) -> Result<Option<std::sync::Arc<OperationalProfile>>, Error> {
        self.proof.generation_profile_owner(c)
    }
    pub(super) fn recovered_intention(&self) -> bool {
        self.proof.get("source_intention_recovery").is_some()
    }
    pub fn get(&self, name: &str) -> Option<&Value> {
        if name == "construction" {
            Some(self.proof.workflow_construction())
        } else {
            self.proof.get(name)
        }
    }
    pub(super) fn into_owned(self, c: &Connection) -> Result<Value, Error> {
        self.proof.owned_workflow(c)
    }
    fn into_terminal_shared(self, c: &Connection) -> Result<[Value; 3], Error> {
        let id = self["command"]["command_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        read_operation::step(c, id.len().checked_add(17).ok_or(Error("RESOURCE_LIMIT"))?)?;
        let key = format!("workflow-initial:{id}");
        self.proof.into_workflow_terminal_shared(c, &key)
    }
}
impl std::ops::Index<&str> for WorkflowInitialView {
    type Output = Value;
    fn index(&self, name: &str) -> &Value {
        self.get(name).unwrap_or(&Value::Null)
    }
}

// Both subtrees already passed independent canonical validation. Count logical
// composition nodes/depth without repeating scalar serialization or allocation.
pub(super) fn logical_bounds(
    raw: &Value,
    member: Option<(&str, &Value)>,
    bytes: usize,
    limits: flow_model::Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<read_operation::LogicalShape, Error> {
    logical_bounds_read(
        json::FieldRead::Value(raw),
        member.map(|(name, value)| (name, json::FieldRead::Value(value))),
        bytes,
        limits,
        charge,
    )
}

fn logical_bounds_read(
    raw: json::FieldRead<'_>,
    member: Option<(&str, json::FieldRead<'_>)>,
    bytes: usize,
    limits: flow_model::Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<read_operation::LogicalShape, Error> {
    logical_bounds_member(
        raw,
        member.map(|(name, value)| LogicalMember::Walk(name, value)),
        bytes,
        limits,
        charge,
    )
}

#[derive(Clone, Copy)]
enum LogicalMember<'a> {
    Walk(&'a str, json::FieldRead<'a>),
    // The dimensions cannot be supplied separately from their immutable owner
    // or paired with an arbitrary replacement subtree.
    Construction(&'a read_operation::ReadValue),
}

pub(super) fn logical_bounds_construction(
    raw: json::FieldRead<'_>,
    construction: &read_operation::ReadValue,
    bytes: usize,
    limits: flow_model::Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<read_operation::LogicalShape, Error> {
    logical_bounds_member(
        raw,
        Some(LogicalMember::Construction(construction)),
        bytes,
        limits,
        charge,
    )
}

// At most 32 fixed scalar operations/cells: Option/tag and owner selection,
// three dimension comparisons, checked depth shift, debit, subtraction, max,
// and control/return padding. No node-dependent operation is executed here.
const CONSTRUCTION_SHAPE_WORK: usize = 32;

fn logical_bounds_member(
    raw: json::FieldRead<'_>,
    member: Option<LogicalMember<'_>>,
    bytes: usize,
    limits: flow_model::Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<read_operation::LogicalShape, Error> {
    fn visit(
        value: json::FieldRead<'_>,
        depth: usize,
        left: &mut usize,
        max_depth: usize,
        deepest: &mut usize,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<(), Error> {
        charge(1)?;
        if depth > max_depth || *left == 0 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        *left -= 1;
        *deepest = (*deepest).max(depth);
        if let Some(count) = value.object_len()? {
            if count > *left {
                return Err(Error("RESOURCE_LIMIT"));
            }
            value.visit_object(&mut |_, value| {
                visit(value, depth + 1, left, max_depth, deepest, charge)
            })?;
        } else {
            // Kind inspection only on a complete SOURCE-canonical witness, not
            // another lexer. Avoid a separate full array-count traversal.
            let array = match value {
                json::FieldRead::Value(value) => value.is_array(),
                json::FieldRead::Canonical(slice) => slice.bytes().first() == Some(&b'['),
            };
            if array {
                value.visit_array(&mut |_, value| {
                    visit(value, depth + 1, left, max_depth, deepest, charge)
                })?;
            }
        }
        Ok(())
    }
    limits.validate()?;
    charge(1)?;
    if bytes > limits.bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let count = raw.object_len()?.ok_or(Error("CORRUPT_STORE"))?;
    let mut left = limits.nodes.checked_sub(1).ok_or(Error("RESOURCE_LIMIT"))?;
    let mut deepest = 0;
    if count > left {
        return Err(Error("RESOURCE_LIMIT"));
    }
    raw.visit_object(&mut |name, value| {
        charge(name.len() + 1)?;
        let value = match member {
            Some(LogicalMember::Construction(owner)) if name == "construction" => {
                if let Some(shape) = owner.optional_logical_shape()
                    && shape.nodes >= CONSTRUCTION_SHAPE_WORK
                    && shape.nodes <= left
                    && let Some(depth) = shape.depth.checked_add(1)
                    && depth <= limits.depth
                {
                    // Exactly the old member-consumption checkpoint. Reuse only
                    // when the complete old walk would fit CURRENT dimensions
                    // and pay at least this fixed handoff. Smaller/limit-failing
                    // cases execute the original walk, including its early
                    // RESOURCE priority and per-node debit sequence.
                    charge(CONSTRUCTION_SHAPE_WORK)?;
                    left -= shape.nodes;
                    deepest = deepest.max(depth);
                    return Ok(());
                }
                json::FieldRead::Value(owner)
            }
            Some(LogicalMember::Walk(member_name, member)) if name == member_name => member,
            _ => value,
        };
        visit(value, 1, &mut left, limits.depth, &mut deepest, charge)
    })?;
    Ok(read_operation::LogicalShape {
        nodes: limits.nodes - left,
        depth: deepest,
    })
}

pub(super) fn task_partition<'a>(
    c: &Connection,
    initial: &'a WorkflowInitialView,
    path: &str,
) -> Result<Option<std::borrow::Cow<'a, Value>>, Error> {
    workflow::partitions::effective_partition_from_validated(
        &initial["command"]["arguments"],
        path,
        &mut |n| read_operation::step(c, n),
    )
    .map(|partition| partition.map(std::borrow::Cow::Borrowed))
}

#[cfg(test)]
#[derive(Clone, Copy)]
enum PreparationProbe {
    Armed,
    Reached(usize),
}
#[cfg(test)]
thread_local! {
    static PREPARATION_PROBE: std::cell::Cell<Option<PreparationProbe>> = const { std::cell::Cell::new(None) };
    static FINALIZATION_PROBE: std::cell::Cell<Option<PreparationProbe>> = const { std::cell::Cell::new(None) };
    static FINALIZATION_QUOTA: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}
#[cfg(test)]
pub(super) fn take_finalization_quota() -> Option<usize> {
    FINALIZATION_QUOTA.with(std::cell::Cell::take)
}
#[cfg(test)]
pub(super) fn arm_finalization_probe() {
    FINALIZATION_PROBE.with(|probe| probe.set(Some(PreparationProbe::Armed)));
}
#[cfg(test)]
pub(super) fn take_finalization_remaining() -> Option<usize> {
    FINALIZATION_PROBE.with(|probe| match probe.take() {
        Some(PreparationProbe::Reached(left)) => Some(left),
        _ => None,
    })
}
#[cfg(test)]
pub(super) fn arm_preparation_probe() {
    PREPARATION_PROBE.with(|probe| probe.set(Some(PreparationProbe::Armed)));
}
#[cfg(test)]
pub(super) fn take_preparation_remaining() -> Option<usize> {
    PREPARATION_PROBE.with(|probe| match probe.take() {
        Some(PreparationProbe::Reached(left)) => Some(left),
        _ => None,
    })
}

pub(super) fn ensure_free(c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
    let result = ensure_free_inner(c, p);
    operation.finish(c, result)
}

fn ensure_free_inner(c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
    ensure_free_with_terminal(c, p, None)
}

/// Adjacent workflow and admission guards share the existing native dependency
/// scope, not a cached terminal flag. Both still check their current projections.
fn ensure_free_and_admissions(c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
    let result = with_free_capacity(c, p, None, |profile, verified| {
        runtime_admissions::ensure_free_with_verified(c, profile, verified)
    });
    operation.finish(c, result)
}

struct VerifiedTerminal<'a> {
    workflow_id: &'a str,
    sequence: &'a str,
}

/// Positive physical receipts from a complete native terminal verification.
/// Only the immediate capacity consumer can use these; no raw constructor or
/// negative membership claim is exported. Existing context origin checks still
/// bind the operation, profile, connection and current SQL cut.
pub(super) struct VerifiedTerminalTasks {
    context: std::sync::Arc<expansion_publication::CohortContext>,
    tasks: BTreeMap<String, read_operation::ReadValue>,
}

impl VerifiedTerminalTasks {
    pub(super) fn contains_completion(
        self,
        c: &Connection,
        p: &OperationalProfile,
        id: &str,
    ) -> Result<bool, Error> {
        let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
        let result = self.contains_completion_inner(c, id);
        operation.finish(c, result)
    }

    fn contains_completion_inner(self, c: &Connection, id: &str) -> Result<bool, Error> {
        // Consume the map: unrelated owners drop before any cold fallback.
        for (_, receipt) in self.tasks {
            read_operation::step(c, 64)?;
            if receipt["resolution"] == "REUSED" || receipt["completion_committed"] != true {
                continue;
            }
            let command = receipt["command_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            read_operation::step(
                c,
                id.len()
                    .checked_add(command.len())
                    .and_then(|n| n.checked_add(64))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            if command != id {
                continue;
            }
            if !self.context.is_current(c)? {
                return Ok(false);
            }
            return Ok(read_operation::cohort_context(c)?
                .is_some_and(|current| std::sync::Arc::ptr_eq(&current, &self.context)));
        }
        Ok(false)
    }
}

// SOURCE also needs this exact authenticated outcome for its native join. Keep
// that proof in the inherited operation instead of verifying and discarding the
// latest terminal before immediately reconstructing the same response.
pub(super) fn ensure_free_with_outcome(
    c: &Connection,
    p: &OperationalProfile,
    workflow_id: &str,
) -> Result<(), Error> {
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
    let result = (|| {
        let outcome = outcome_shared(c, p, workflow_id)?;
        let verified = outcome
            .as_ref()
            .map(|outcome| {
                Ok(VerifiedTerminal {
                    workflow_id: outcome["command"]["command_id"]
                        .as_str()
                        .ok_or(Error("CORRUPT_STORE"))?,
                    sequence: outcome["committed_sequence"]
                        .as_str()
                        .ok_or(Error("CORRUPT_STORE"))?,
                })
            })
            .transpose()?;
        ensure_free_with_terminal(c, p, verified)
    })();
    operation.finish(c, result)
}

// The cleanup reviewer has just authenticated this exact terminal workflow in
// the inherited operation. Reuse that proof, not an assembled response or a
// caller-supplied success flag; active/latest projections still remain fresh.
fn ensure_free_with_terminal(
    c: &Connection,
    p: &OperationalProfile,
    verified: Option<VerifiedTerminal<'_>>,
) -> Result<(), Error> {
    with_free_capacity(c, p, verified, |_, _| Ok(()))
}

fn with_free_capacity(
    c: &Connection,
    p: &OperationalProfile,
    verified: Option<VerifiedTerminal<'_>>,
    consume: impl FnOnce(&OperationalProfile, Option<VerifiedTerminalTasks>) -> Result<(), Error>,
) -> Result<(), Error> {
    let active: bool = c
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM workflows WHERE terminal_sequence IS NULL)",
            [],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    if active {
        return Err(Error("WORKFLOW_RECOVERY_REQUIRED"));
    }
    let head:Option<(i64,i64)>=c.query_row("SELECT sequence,length(CAST(entity_id AS BLOB)) FROM facts WHERE kind='WORKFLOW_INTENDED' ORDER BY sequence DESC LIMIT 1",[],|r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(db_error)?;
    if let Some((sequence, length)) = head {
        if !(1..=256).contains(&length) {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let id: String = c
            .query_row(
                "SELECT entity_id FROM facts WHERE sequence=?1",
                [sequence],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        let already_verified = if let Some(proof) = verified {
            let terminal: Option<i64> = c
                .query_row(
                    "SELECT terminal_sequence FROM workflows WHERE command_id=?1",
                    [&id],
                    |r| r.get(0),
                )
                .optional()
                .map_err(db_error)?
                .flatten();
            proof.workflow_id == id
                && terminal.is_some_and(|sequence| proof.sequence == sequence.to_string())
        } else {
            false
        };
        if !already_verified {
            return with_terminal_history(c, p, &id, consume)?.ok_or(Error("CORRUPT_STORE"));
        }
    }
    consume(p, None)
}
pub(super) fn check_namespace(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    workflow: Option<&str>,
) -> Result<(), Error> {
    check_task_namespace(c, p, id, workflow, false)
}

// Only the task reviewer supplies true, after deriving native cleanup authority.
pub(super) fn check_task_namespace(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    workflow: Option<&str>,
    cleanup_authorized: bool,
) -> Result<(), Error> {
    let found: Option<String> = c
        .query_row(
            "SELECT workflow_id FROM workflow_tasks WHERE command_id=?1",
            [id],
            |r| r.get(0),
        )
        .optional()
        .map_err(db_error)?;
    if found
        .as_deref()
        .is_some_and(|owner| Some(owner) != workflow)
    {
        return Err(Error("INTENT_COLLISION"));
    }
    // Child allocation deliberately leaves the intent free for admission, but
    // unrelated writers must not consume that reserved native command slot.
    // A workflow-qualified task still proves exact membership in its resolver.
    if (!cleanup_authorized && cleanup::command_reserved(c, id)?)
        || declared_expansions::command_reserved(c, id)?
        || (workflow.is_none() && expansion_children::command_reserved(c, id)?)
        || (workflow != Some(id) && saved_plans::command_reserved(c, p, id)?)
    {
        return Err(Error("INTENT_COLLISION"));
    }
    Ok(())
}
#[cfg(test)]
pub(super) fn verify_initial_construction_header(
    construction: json::FieldRead<'_>,
    initial: &Value,
    sequence: i64,
    owner_generation: i64,
) -> Result<(), Error> {
    verify_initial_construction_header_parts(
        construction,
        &initial["command"],
        json::FieldRead::Value(&initial["profile_id"]),
        json::FieldRead::Value(&initial["incarnation"]),
        sequence,
        owner_generation,
    )
}

fn verify_initial_construction_header_parts(
    construction: json::FieldRead<'_>,
    command: &Value,
    profile: json::FieldRead<'_>,
    incarnation: json::FieldRead<'_>,
    sequence: i64,
    owner_generation: i64,
) -> Result<(), Error> {
    let (_, [digest, actual_profile, actual_incarnation, cut, generation]) =
        construction.members([
            "request_digest",
            "profile_id",
            "incarnation",
            "committed_sequence",
            "owner_generation",
        ])?;
    let number = |field: Option<json::FieldRead<'_>>| -> Result<Option<i64>, Error> {
        match field {
            Some(field) if field.is_string() => {
                Ok(field.text(Error("CORRUPT_STORE"))?.parse().ok())
            }
            _ => Ok(None),
        }
    };
    if !json::indexed_matches(digest, &command["arguments"]["construction_request_digest"])?
        || !json::optional_equals(
            Some(actual_profile.unwrap_or(json::FieldRead::Value(&Value::Null))),
            Some(profile),
        )?
        || !json::optional_equals(
            Some(actual_incarnation.unwrap_or(json::FieldRead::Value(&Value::Null))),
            Some(incarnation),
        )?
        || number(cut)?.is_none_or(|cut| cut <= 0 || cut >= sequence)
        || number(generation)?
            .is_none_or(|generation| generation <= 0 || generation > owner_generation)
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

pub(super) fn initial(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
) -> Result<Option<WorkflowInitialView>, Error> {
    initial_with_construction(c, p, id, None)
}

/// Same-call native construction handoff from the admission reader. The caller
/// holds a SQL-stable transaction and checks the enclosing origin before return.
/// This is not a persisted construction candidate or a reusable prefix proof.
pub(super) fn initial_with_construction(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    construction: Option<&read_operation::ReadValue>,
) -> Result<Option<WorkflowInitialView>, Error> {
    initial_with_inputs(c, p, id, construction, None)
}

/// Borrow only the already-authenticated construction, not the source workflow's
/// records or roles. Freshness is checked at its original consumption gate and
/// again before a foreign initial can acquire its own native origin.
pub(super) fn initial_with_native_construction(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    source: Option<&WorkflowInitialView>,
) -> Result<Option<WorkflowInitialView>, Error> {
    initial_with_inputs(c, p, id, None, source)
}

#[cfg(test)]
thread_local! {
    static NATIVE_CONSTRUCTION_PROBES: std::cell::Cell<(usize, usize, usize)> = const { std::cell::Cell::new((0, 0, 0)) };
}

#[cfg(test)]
pub(super) fn take_native_construction_probes() -> (usize, usize, usize) {
    NATIVE_CONSTRUCTION_PROBES.with(std::cell::Cell::take)
}

#[cfg(test)]
pub(super) fn native_construction_borrows() -> usize {
    NATIVE_CONSTRUCTION_PROBES.with(|probes| probes.get().1)
}

fn initial_with_inputs(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    construction: Option<&read_operation::ReadValue>,
    source: Option<&WorkflowInitialView>,
) -> Result<Option<WorkflowInitialView>, Error> {
    valid_intent(id)?;
    if let Some(initial) = expansion_publication::contextual_initial(c, p, id)? {
        return Ok(Some(initial));
    }
    // The intended fact, construction and child membership are immutable. This
    // shares only that verified data; activity/terminal checks remain fresh.
    read_operation::memo_prepared(c, &format!("workflow-initial:{id}"), || {
        initial_uncached(c, p, id, construction, source)
    })
    .map(|value| {
        value.map(|proof| WorkflowInitialView {
            proof,
            static_seal: None,
        })
    })
}

fn initial_uncached(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    construction: Option<&read_operation::ReadValue>,
    source: Option<&WorkflowInitialView>,
) -> Result<Option<read_operation::ReadValue>, Error> {
    valid_intent(id)?;
    let sequence: Option<i64> = c
        .query_row(
            "SELECT intended_sequence FROM workflows WHERE command_id=?1",
            [id],
            |r| r.get(0),
        )
        .optional()
        .map_err(db_error)?;
    let fact: Option<i64> = c
        .query_row(
            "SELECT sequence FROM facts WHERE kind='WORKFLOW_INTENDED' AND entity_id=?1",
            [id],
            |r| r.get(0),
        )
        .optional()
        .map_err(db_error)?;
    let Some(sequence) = sequence else {
        if fact.is_some() {
            return Err(Error("CORRUPT_STORE"));
        }
        workflow_recovery::require_no_authority(c, id)?;
        return Ok(None);
    };
    if fact != Some(sequence) {
        return Err(Error("CORRUPT_STORE"));
    }
    file_outputs::with_fact_read(c, p, sequence, "WORKFLOW_INTENDED", id, |value, raw| {
        read_initial_candidate(
            c,
            p,
            id,
            sequence,
            construction,
            source,
            InitialFact { value, raw },
        )
    })
    .map(Some)
}

fn initial_indexed<'a>(
    value: json::FieldRead<'a>,
    path: &[&str],
) -> Result<json::FieldRead<'a>, Error> {
    Ok(value
        .path(path)?
        .unwrap_or(json::FieldRead::Value(&Value::Null)))
}

struct InitialFact<'a> {
    value: json::FieldRead<'a>,
    raw: &'a [u8],
}

/// All candidate slices are scoped to the admitted fact. Only the command and
/// the checked selected-command map become owned before the independent native
/// consumers have finished. The public return remains the existing owned view.
fn read_initial_candidate(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    sequence: i64,
    supplied_construction: Option<&read_operation::ReadValue>,
    source: Option<&WorkflowInitialView>,
    fact: InitialFact<'_>,
) -> Result<read_operation::ReadValue, Error> {
    let InitialFact { value, raw } = fact;
    // Select the root once rather than rescanning the complete receipt for each
    // collaborator. Presence is distinct from indexed null DATA.
    let (count, fields) = value.members([
        "command",
        "request_digest",
        "construction",
        "records",
        "task_commands",
        "baseline",
        "profile_id",
        "incarnation",
        "owner_generation",
        "committed_sequence",
        "reuse",
        "invocation_budget",
        "invocation_origin",
        "source_intention_recovery",
        "declared_expansions",
        "monthly_windows",
    ])?;
    let command_field = fields[0].unwrap_or(json::FieldRead::Value(&Value::Null));
    let policy_present = command_field
        .path(&["arguments", "invocation_policy"])?
        .is_some();
    if fields[..10].iter().any(Option::is_none)
        || fields[11].is_some() != policy_present
        || count != Some(fields.iter().filter(|field| field.is_some()).count())
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let [
        command_field,
        request_digest,
        construction_ref,
        records_field,
        task_commands_field,
        baseline,
        profile,
        incarnation,
        owner_generation,
        committed_sequence,
        reuse,
        budget,
        invocation_origin,
        _,
        roles,
        monthly_windows,
    ] = fields;
    fn required(field: Option<json::FieldRead<'_>>) -> Result<json::FieldRead<'_>, Error> {
        field.ok_or(Error("CORRUPT_STORE"))
    }
    let command_field = required(command_field)?;
    let request_digest = required(request_digest)?;
    let construction_ref = required(construction_ref)?;
    let records_field = required(records_field)?;
    let task_commands_field = required(task_commands_field)?;
    let baseline = required(baseline)?;
    let profile = required(profile)?;
    let incarnation = required(incarnation)?;
    let owner_generation = required(owner_generation)?;
    let committed_sequence = required(committed_sequence)?;
    let json::FieldRead::Canonical(command_slice) = command_field else {
        return Err(Error("CORRUPT_STORE"));
    };
    // The request reader itself performs the original CURRENT gate. Do not add
    // another full canonical scan just to recover this already-admitted slice.
    let command = workflow::read_request_canonical(command_slice.bytes(), p)
        .map_err(|_| Error("CORRUPT_STORE"))?;
    source_commands::verify_recovered_birth(c, p, value, &command)?;
    source_commands::verify_workflow_parent(c, p, &command, None)?;
    let owner = OwnerStamp {
        incarnation: incarnation.text(Error("CORRUPT_STORE"))?.into_owned(),
        generation: owner_generation
            .text(Error("CORRUPT_STORE"))?
            .parse()
            .map_err(|_| Error("CORRUPT_STORE"))?,
    };
    let partition = partition_domains::resolve(c, p, &owner, sequence, &command)?;
    let command_bytes = canonical(&command, p)?;
    if command["command_id"] != id
        || !request_digest.equals_value(&object!(identity::blob_digest(&command_bytes)))?
        || !profile.equals_value(&object!(p.profile_id))?
        || !committed_sequence.equals_value(&object!(sequence.to_string()))?
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let bytes = raw;
    // Retain lengths from encodings needed below for the independent record-row
    // proofs. Only the small envelope is encoded additionally, never its payload.
    let (_, [run_record, plan_record]) = records_field.members(["run", "plan"])?;
    let run_record = run_record.unwrap_or(json::FieldRead::Value(&Value::Null));
    let plan_record = plan_record.unwrap_or(json::FieldRead::Value(&Value::Null));
    let run_payload_bytes = initial_indexed(run_record, &["payload"])?.canonical_bytes(p.limits)?;
    let plan_payload_bytes =
        initial_indexed(plan_record, &["payload"])?.canonical_bytes(p.limits)?;
    let terminal_shared_bytes = [
        command_bytes.len(),
        record_encoded_bytes_read(c, run_record, run_payload_bytes.len(), p)?,
        record_encoded_bytes_read(c, plan_record, plan_payload_bytes.len(), p)?,
    ];
    let valid:bool=c.query_row("SELECT i.operation='run_workflow' AND i.receipt_body=?2 AND i.receipt_digest=?3 AND i.request_digest=?4 AND i.committed_sequence=?5 FROM intents i WHERE i.intent_id=?1",
        params![id,bytes,identity::blob_digest(bytes),request_digest.text(Error("CORRUPT_STORE"))?.as_ref(),sequence],|r|r.get(0)).map_err(db_error)?;
    if !valid {
        return Err(Error("CORRUPT_STORE"));
    }
    // The command encoding has served its digest and shared-length checks.
    // Do not keep its backing through construction and recursive prefix reads.
    drop(command_bytes);
    let construction_id = command["arguments"]["construction_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let mut definition_identity = None;
    let mut read_construction = || {
        constructions::read_for_workflow_initial_with_identity(
            c,
            p,
            construction_id,
            |pending| {
                verify_initial_construction_header_parts(
                    pending,
                    &command,
                    profile,
                    incarnation,
                    sequence,
                    owner.generation,
                )?;
                constructions::require_workflow_committed(pending, &mut |n| {
                    read_operation::step(c, n)
                })
            },
            &mut definition_identity,
        )?
        .ok_or(Error("CORRUPT_STORE"))
    };
    let mut used_source = None;
    let construction = if let Some(proof) = supplied_construction {
        valid_intent(construction_id)?;
        read_operation::step(c, construction_id.len() + 1)?;
        if proof["intent_id"].as_str() == Some(construction_id) {
            proof.clone()
        } else {
            read_construction()?
        }
    } else if let Some(source) = source {
        valid_intent(construction_id)?;
        read_operation::step(c, construction_id.len() + 1)?;
        if source["construction"]["intent_id"].as_str() == Some(construction_id) && {
            #[cfg(test)]
            NATIVE_CONSTRUCTION_PROBES.with(|probes| {
                let (checks, borrows, posts) = probes.get();
                probes.set((checks + 1, borrows, posts));
            });
            source.current_generation_initial(c, p)?
        } {
            #[cfg(test)]
            NATIVE_CONSTRUCTION_PROBES.with(|probes| {
                let (checks, borrows, posts) = probes.get();
                probes.set((checks, borrows + 1, posts));
            });
            used_source = Some(source);
            source.construction_proof()?
        } else {
            read_construction()?
        }
    } else {
        read_construction()?
    };
    verify_initial_construction_header_parts(
        json::FieldRead::Value(&construction),
        &command,
        profile,
        incarnation,
        sequence,
        owner.generation,
    )?;
    let reference =
        constructions::workflow_reference(&construction, &mut |n| read_operation::step(c, n))?;
    control::require_definition(c, p, &construction["definition"])?;
    expansion_joins::require_definition(c, p, &construction["definition"])?;
    if !construction_ref.equals_value(&reference)? {
        return Err(Error("CORRUPT_STORE"));
    }
    // The raw intended receipt has been verified above. Only now reconstruct
    // its logical view from the independently authenticated immutable receipt.
    let logical_bytes = bytes
        .len()
        .checked_sub(canonical(&reference, p)?.len())
        .and_then(|n| n.checked_add(construction.encoded_bytes().ok()?))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    logical_bounds_construction(value, &construction, logical_bytes, p.limits, &mut |n| {
        read_operation::step(c, n)
    })?;
    drop(reference);
    // Preserve the first attachment overflow gate here, before later dependencies.
    read_operation::ReadValue::workflow_member_bytes(&construction)?;
    let partition_cut = source_commands::original_partition_cut(
        c,
        p,
        &command,
        &construction["definition"],
        sequence,
    )?;
    let assignments = partition_domains::task_assignments_with_partition(
        c,
        p,
        &owner,
        partition_cut,
        &command,
        &construction["definition"],
        partition.as_ref(),
    )?;
    let retained_months = match monthly_windows {
        None => None,
        Some(json::FieldRead::Canonical(slice)) => Some(slice),
        _ => return Err(Error("CORRUPT_STORE")),
    };
    partition_domains::time_window::verify_monthly_pins(
        c,
        p,
        &owner,
        partition_cut,
        &construction["definition"],
        retained_months,
    )?;
    let origin = workflow_reuse::verify_parts(
        c,
        p,
        &command,
        &construction,
        reuse,
        task_commands_field,
        sequence,
    )?;
    let baseline_text = baseline.text(Error("CORRUPT_STORE"))?;
    let run_id = initial_indexed(run_record, &["record_id"])?;
    let run_text = run_id.text(Error("CORRUPT_STORE"))?;
    let owner_text = owner_generation.text(Error("CORRUPT_STORE"))?;
    // verify_parts already checked this exact selected origin. Keep its decoded
    // text alive for the borrowed UnitResolution and select it only once.
    let reuse_origin_id = if origin.is_some() {
        Some(
            initial_indexed(
                reuse.ok_or(Error("CORRUPT_STORE"))?,
                &["origin_workflow_id"],
            )?
            .text(Error("CORRUPT_STORE"))?,
        )
    } else {
        None
    };
    let (records, selected_paths) = workflow::records_and_selection_with_assignments(
        &command,
        &construction,
        &baseline_text,
        &run_text,
        &owner_text,
        p,
        &mut |amount| read_operation::step(c, amount),
        assignments.as_deref(),
        &mut |unit, charge| {
            if let Some(origin) = &origin {
                return flow_core::reuse::resolve_planned_unit(
                    unit,
                    reuse_origin_id.as_deref().ok_or(Error("CORRUPT_STORE"))?,
                    origin,
                    charge,
                );
            }
            Ok(workflow::UnitResolution::execute())
        },
    )?;
    if !records_field.equals_value(&records)? {
        return Err(Error("CORRUPT_STORE"));
    }
    let expiry_payload_bytes = canonical(&records["expiry_policy"]["payload"], p)?;
    for (field, domain) in [
        ("expiry_policy", "policy"),
        ("plan", "plan"),
        ("run", "run"),
    ] {
        let record = &records[field];
        let bytes: &[u8] = match field {
            "run" => run_payload_bytes.as_ref(),
            "plan" => plan_payload_bytes.as_ref(),
            _ => &expiry_payload_bytes,
        };
        let matches:bool=c.query_row("SELECT canonical_body=?2 AND body_digest=?3 AND domain=?4 AND format_major=1 AND created_sequence=?5 FROM records WHERE record_id=?1",
            params![record["record_id"].as_str(),bytes,identity::blob_digest(bytes),domain,sequence],|r|r.get(0)).map_err(db_error)?;
        if !matches {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    // All independent record-row comparisons are complete. Release both the
    if let Some(record) = records.get("readiness_policy") {
        let bytes = canonical(&record["payload"], p)?;
        let matches: bool = c.query_row(
            "SELECT canonical_body=?2 AND body_digest=?3 AND domain='policy' AND format_major=1 AND created_sequence=?4 FROM records WHERE record_id=?1",
            params![record["record_id"].as_str(), bytes, identity::blob_digest(&bytes), sequence], |r| r.get(0),
        ).map_err(db_error)?;
        if !matches {
            return Err(Error("CORRUPT_STORE"));
        }
        saved_plans::match_prepared(c, p, &command, &records["plan"], sequence)?;
    }
    // All independent record-row comparisons are complete. Release both the
    // reconstructed records and their canonical payloads before verify_initial
    // can enter a foreign workflow/prefix, including its ordinary error paths.
    drop(records);
    drop(expiry_payload_bytes);
    drop(plan_payload_bytes);
    drop(run_payload_bytes);
    // These paths were resolved while independently reconstructing `records`
    // from the exact Definition/request, before comparison with stored records.
    // Keep command validation at its original point, without a second selection.
    validate_selected_commands_read(task_commands_field, &selected_paths, id)?;
    drop(selected_paths);
    // The entire selected PATH/id map now has the finite checked string grammar.
    let task_commands = match task_commands_field {
        json::FieldRead::Canonical(slice) => json::parse(slice.bytes(), p.limits)?,
        json::FieldRead::Value(value) => value.clone(),
    };
    let sequence_value = object!(sequence.to_string());
    let generation_readiness = declared_expansions::verify_initial_parts_with_identity(
        c,
        p,
        declared_expansions::InitialRoleInputs {
            command: &command,
            construction: &construction,
            commands: &task_commands,
            sequence: &sequence_value,
            roles,
        },
        used_source,
        definition_identity.as_ref(),
    )?;
    drop(definition_identity);
    let count: i64 = c
        .query_row(
            "SELECT count(*) FROM workflow_tasks WHERE workflow_id=?1",
            [id],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    let expected = task_commands
        .as_object()
        .ok_or(Error("CORRUPT_STORE"))?
        .len()
        .checked_add(expansion_children::member_count(c, p, id)?)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if usize::try_from(count).map_err(|_| Error("CORRUPT_STORE"))? != expected {
        return Err(Error("CORRUPT_STORE"));
    }
    for (path, child) in task_commands.as_object().ok_or(Error("CORRUPT_STORE"))? {
        let same: bool = c
            .query_row(
                "SELECT workflow_id=?2 AND task_path=?3 FROM workflow_tasks WHERE command_id=?1",
                params![child.as_str(), id, path],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        if !same {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    cleanup::verify_initial_parts(
        c,
        p,
        &command,
        &construction["definition"],
        &task_commands,
        &object!(run_text.as_ref()),
        cleanup::InitialOrigin {
            sequence: committed_sequence,
            incarnation,
            generation: owner_generation,
        },
    )?;
    invocation_budgets::verify_initial_parts(
        c,
        p,
        &command,
        &construction["definition"],
        budget,
        invocation_origin,
    )?;
    if let Some(source) = used_source {
        #[cfg(test)]
        NATIVE_CONSTRUCTION_PROBES.with(|probes| {
            let (checks, borrows, posts) = probes.get();
            probes.set((checks, borrows, posts + 1));
        });
        if !source.current_generation_initial(c, p)? {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    // Native consumers have established every candidate field domain. Hydrate
    // only now; raw/command/map/native owners still overlap and belong in M64.
    let owned = json::parse(raw, p.limits)?;
    let proof = read_operation::ReadValue::with_workflow(
        owned,
        raw.len(),
        construction,
        logical_bytes,
        terminal_shared_bytes,
    )?;
    proof.with_generation_readiness(c, p, generation_readiness)
}
fn validate_commands(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    commands: &Value,
    definition: &Value,
    parent: &str,
) -> Result<(), Error> {
    let commands = commands
        .as_object()
        .ok_or(Error("INVALID_WORKFLOW_SCOPE"))?;
    let tasks = workflow::selected_paths_with_meter(command, definition, p, &mut |amount| {
        read_operation::step(c, amount)
    })?;
    validate_selected_commands(commands, &tasks, parent)
}

fn validate_selected_commands(
    commands: &serde_json::Map<String, Value>,
    tasks: &BTreeSet<&str>,
    parent: &str,
) -> Result<(), Error> {
    if commands.len() != tasks.len() {
        return Err(Error("INVALID_WORKFLOW_SCOPE"));
    }
    validate_selected_ids(tasks, parent, |path| {
        commands
            .get(path)
            .and_then(Value::as_str)
            .ok_or(Error("INVALID_WORKFLOW_SCOPE"))
    })
}

fn validate_selected_commands_read(
    commands: json::FieldRead<'_>,
    tasks: &BTreeSet<&str>,
    parent: &str,
) -> Result<(), Error> {
    if commands
        .object_len()?
        .ok_or(Error("INVALID_WORKFLOW_SCOPE"))?
        != tasks.len()
    {
        return Err(Error("INVALID_WORKFLOW_SCOPE"));
    }
    // One container selection, then the original selected-PATH validation order.
    // Unknown paths are not validated ahead of a missing selected path. Only keys
    // and borrowed slices are indexed here, never unchecked candidate Values.
    let mut selected = std::collections::BTreeMap::new();
    commands.visit_object(&mut |path, value| {
        if tasks.contains(path) {
            selected.insert(path.to_owned(), value);
        }
        Ok(())
    })?;
    validate_selected_ids(tasks, parent, |path| {
        selected
            .get(path)
            .ok_or(Error("INVALID_WORKFLOW_SCOPE"))?
            .text(Error("INVALID_WORKFLOW_SCOPE"))
    })
}

// Representation-specific count and indexing gates run first. Both paths
// then reject in selected-path order, regardless of the command map's keys.
fn validate_selected_ids<T: AsRef<str> + Ord>(
    tasks: &BTreeSet<&str>,
    parent: &str,
    mut id_for: impl FnMut(&str) -> Result<T, Error>,
) -> Result<(), Error> {
    let mut ids = BTreeSet::new();
    for path in tasks {
        let id = id_for(path)?;
        valid_intent(id.as_ref())?;
        if id.as_ref() == parent || !ids.insert(id) {
            return Err(Error("INVALID_WORKFLOW_SCOPE"));
        }
    }
    Ok(())
}
fn scope(
    c: &Connection,
    value: &WorkflowInitialView,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    history: Option<&ValidatedHistory>,
) -> Result<Value, Error> {
    let mut result = value["records"].clone();
    result["workflow_id"] = value["command"]["command_id"].clone();
    result["committed_sequence"] = value["committed_sequence"].clone();
    if value["command"]["arguments"]
        .get("invocation_policy")
        .is_some()
    {
        result["execution_segment"] = if let Some(history) = history {
            let segment = history.current_segment(c, p, value, owner)?;
            match segment {
                std::borrow::Cow::Owned(segment) => segment.reference,
                std::borrow::Cow::Borrowed(segment) => {
                    read_operation::copy_value(c, p, &segment.reference, 0)?;
                    segment.reference.clone()
                }
            }
        } else {
            invocation_segments::current(c, p, value, owner)?.reference
        };
    }
    Ok(result)
}

fn scope_matches(
    c: &Connection,
    value: &WorkflowInitialView,
    candidate: Option<json_read::JsonRead<'_>>,
    p: &OperationalProfile,
    cut: i64,
) -> Result<bool, Error> {
    let records = value["records"].as_object().ok_or(Error("CORRUPT_STORE"))?;
    let Some(candidate) = candidate else {
        return Ok(false);
    };
    let Some(field_count) = candidate.object_len()? else {
        return Ok(false);
    };
    let execution = if value["command"]["arguments"]
        .get("invocation_policy")
        .is_some()
    {
        let segment = invocation_segments::at_cut(c, p, value, cut)?;
        if value.recovered_intention() && segment.index == 1 {
            return Ok(false);
        }
        Some(segment.reference)
    } else {
        None
    };
    Ok(
        field_count == records.len() + 2 + usize::from(execution.is_some())
            && json_read::optional_equals(
                candidate.member("execution_segment")?,
                execution.as_ref().map(json_read::JsonRead::Value),
            )?
            && json_read::optional_equals(
                candidate.member("workflow_id")?,
                Some(json_read::JsonRead::Value(&value["command"]["command_id"])),
            )?
            && json_read::optional_equals(
                candidate.member("committed_sequence")?,
                Some(json_read::JsonRead::Value(&value["committed_sequence"])),
            )?
            && scope_records_match(candidate, records)?,
    )
}

fn scope_records_match(
    candidate: json_read::JsonRead<'_>,
    records: &serde_json::Map<String, Value>,
) -> Result<bool, Error> {
    for (name, record) in records {
        if !json_read::optional_equals(
            candidate.member(name)?,
            Some(json_read::JsonRead::Value(record)),
        )? {
            return Ok(false);
        }
    }
    Ok(true)
}
pub(super) fn task_views(
    c: &Connection,
    p: &OperationalProfile,
    value: &WorkflowInitialView,
) -> Result<BTreeMap<String, read_operation::ReadValue>, Error> {
    task_views_inner(c, p, value, None)
}

/// Retention visits only named native result fields after the ordinary initial,
/// completion and branch/effect proofs. No arbitrary JSON reference scanning.
pub(super) fn visit_retained_blobs(
    roots: &mut retention::ResultRoots<'_>,
    c: &Connection,
    p: &OperationalProfile,
    cut: i64,
    id: &str,
    pinned: bool,
    visit: &mut impl FnMut(&str) -> Result<(), Error>,
) -> Result<(), Error> {
    let initial = initial(c, p, id)?.ok_or(Error("CORRUPT_STORE"))?;
    let born = initial["committed_sequence"]
        .as_str()
        .and_then(|s| s.parse::<i64>().ok())
        .ok_or(Error("CORRUPT_STORE"))?;
    if born > cut {
        return Err(Error("CONTEXT_NOT_AT_CUT"));
    }
    let terminal = with_terminal_fact(c, p, id, |sequence, stored| {
        let _dependency = expansion_publication::enter_initial_dependency(c, p, &initial)?;
        let (tasks, _, _) = verify_completed_tasks(c, p, &initial, sequence, stored)?;
        Ok((sequence, tasks))
    })?;
    if terminal.is_none() {
        workflow_recovery::require_no_orphan(c, p, &initial)?;
    }
    let complete = terminal
        .as_ref()
        .is_some_and(|(sequence, _)| *sequence <= cut);
    // Keyed producer bytes can remain prerequisites of cold native history.
    // This policy deliberately retains them even after workflow completion.
    let expansions = initial["construction"]["definition"]["payload"]
        .get("keyed_expansions")
        .is_some();
    if pinned || !complete || expansions {
        let tasks = if complete {
            terminal.unwrap().1
        } else {
            task_views_before(c, p, &initial, cut)?
        };
        let baseline = initial["records"]["plan"]["payload"]["baseline_acceptance_event"]
            .as_str()
            .ok_or(Error("UNSUPPORTED_RETENTION_ROOT"))?;
        publication::visit_retained_results(
            c,
            p,
            cut,
            Some((baseline, true)),
            &mut |result, producer| {
                retention::result_blob(roots, c, p, cut, result, producer, visit)
            },
        )?;
        for receipt in tasks.values() {
            let outputs = retention::retained_outputs(receipt)?;
            for slot in outputs.values() {
                if slot["presence"] == "PRESENT" {
                    retention::result_blob(
                        roots,
                        c,
                        p,
                        cut,
                        slot["result"]["record_id"]
                            .as_str()
                            .ok_or(Error("CORRUPT_STORE"))?,
                        receipt["command_id"]
                            .as_str()
                            .ok_or(Error("CORRUPT_STORE"))?,
                        visit,
                    )?;
                }
            }
        }
    }
    Ok(())
}

/// Historical prerequisite receipts only. Metadata may exclude an unambiguously
/// later outcome, but every included receipt still passes its ordinary reader.
pub(super) fn task_views_before(
    c: &Connection,
    p: &OperationalProfile,
    value: &WorkflowInitialView,
    cut: i64,
) -> Result<BTreeMap<String, read_operation::ReadValue>, Error> {
    if cut < 1 {
        return Err(Error("CORRUPT_STORE"));
    }
    task_views_inner(c, p, value, Some(cut))
}

fn task_views_inner(
    c: &Connection,
    p: &OperationalProfile,
    value: &WorkflowInitialView,
    cut: Option<i64>,
) -> Result<BTreeMap<String, read_operation::ReadValue>, Error> {
    let _cohort = expansion_publication::enter_initial_dependency(c, p, value)?;
    if value["construction"]["definition"]["payload"]["keyed_expansions"]["format_version"] == 2
        && value["reuse"]["action"] != "REUSE"
    {
        return ValidatedHistory::load_at(c, p, value, cut.unwrap_or(publication::cut(c)?))
            .and_then(|history| history.into_tasks(c));
    }
    let mut completed = BTreeMap::new();
    if value.get("reuse").is_some() && value["reuse"]["action"] == "REUSE" {
        // Reused tasks are authenticated projections of the origin, not local
        // task completions. Preserve the existing origin/substitution proof.
        for (path, receipt) in workflow_reuse::tasks(c, p, value)?.ok_or(Error("CORRUPT_STORE"))? {
            // Reuse has a different origin sequence domain. Preserve its full
            // authentication before applying the canonical historical filter.
            if let Some(cut) = cut {
                let sequence = receipt["committed_sequence"]
                    .as_str()
                    .and_then(|value| value.parse::<i64>().ok())
                    .filter(|sequence| *sequence > 0)
                    .ok_or(Error("CORRUPT_STORE"))?;
                if sequence > cut {
                    continue;
                }
            }
            read_operation::step(c, path.len() + 32)?;
            let bytes = read_operation::admit_logical(c, &receipt)?;
            completed.insert(
                path,
                read_operation::ReadValue::with_size_bound(receipt, bytes),
            );
        }
    } else {
        visit_completed(c, p, value, cut, |path, receipt| {
            read_operation::step(c, path.len() + 32)?;
            completed.insert(path.to_owned(), receipt);
            Ok(())
        })?;
    }
    Ok(completed)
}

fn visit_completed(
    c: &Connection,
    p: &OperationalProfile,
    value: &WorkflowInitialView,
    cut: Option<i64>,
    mut visit: impl FnMut(&str, read_operation::ReadValue) -> Result<(), Error>,
) -> Result<usize, Error> {
    let mut count = 0;
    for (path, id) in value["task_commands"]
        .as_object()
        .ok_or(Error("CORRUPT_STORE"))?
    {
        let id = id.as_str().ok_or(Error("CORRUPT_STORE"))?;
        let selected = cut
            .map(|cut| completion_sequences(c, p, id, cut))
            .transpose()?;
        let physical = if selected.is_none_or(|(physical, _)| physical.is_some()) {
            task_completions::read(c, p, id)?
        } else {
            None
        };
        let family = if selected.is_none_or(|(_, family)| family.is_some()) {
            expansion_families::read(c, p, value, path)?
        } else {
            None
        };
        if selected.is_some_and(|(expected_physical, expected_family)| {
            expected_physical.is_some() && physical.is_none()
                || expected_family.is_some() && family.is_none()
        }) {
            return Err(Error("CORRUPT_STORE"));
        }
        let receipt = match (physical, family) {
            (Some(_), Some(_)) => return Err(Error("CORRUPT_STORE")),
            (Some(receipt), None) | (None, Some(receipt)) => Some(receipt),
            (None, None) => None,
        };
        if let Some(receipt) = receipt {
            if let Some((physical, family)) = selected {
                let expected = if receipt["kind"] == expansion_families::KIND {
                    family
                } else {
                    physical
                };
                let actual = receipt["committed_sequence"]
                    .as_str()
                    .and_then(|sequence| sequence.parse::<i64>().ok());
                if actual != expected
                    || actual.is_none_or(|sequence| sequence < 1 || sequence > cut.unwrap_or(0))
                {
                    return Err(Error("CORRUPT_STORE"));
                }
            }
            let wrong_scope = if receipt["kind"] == expansion_families::KIND {
                receipt["workflow_id"] != value["command"]["command_id"]
                    || receipt["task_path"] != path.as_str()
            } else {
                receipt["run_id"] != value["records"]["run"]["record_id"]
                    || receipt["command"]["arguments"]["task_path"] != *path
                    || receipt["command"]["arguments"]["workflow_id"]
                        != value["command"]["command_id"]
            };
            // Physical receipts authenticate their own historical admission and
            // execution segment. Mixed generations are not mixed invocations.
            if wrong_scope || receipt["incarnation"] != value["incarnation"] {
                return Err(Error("CORRUPT_STORE"));
            }
            visit(path, receipt)?;
            count += 1;
        }
    }
    Ok(count)
}

pub(super) fn completion_sequences(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    cut: i64,
) -> Result<(Option<i64>, Option<i64>), Error> {
    read_operation::step(c, 1)?;
    let last = publication::cut(c)?;
    let fact = |kind: &str| -> Result<Option<i64>, Error> {
        let (count, first, last_fact): (i64, Option<i64>, Option<i64>) = c.query_row(
            "SELECT count(*),min(sequence),max(sequence) FROM (SELECT sequence FROM facts WHERE entity_id=?1 AND kind=?2 ORDER BY sequence LIMIT 2)",
            params![id, kind], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
        ).map_err(db_error)?;
        match (count, first, last_fact) {
            (0, None, None) => Ok(None),
            (1, Some(sequence), Some(end))
                if sequence == end && sequence > 0 && sequence <= last =>
            {
                Ok(Some(sequence))
            }
            _ => Err(Error("CORRUPT_STORE")),
        }
    };
    let physical_fact = fact("TASK_COMPLETED")?;
    let family_fact = fact(expansion_families::KIND)?;
    let physical_projection: Option<i64> = c
        .query_row(
            "SELECT committed_sequence FROM task_completions WHERE command_id=?1",
            [id],
            |row| row.get(0),
        )
        .optional()
        .map_err(db_error)?;
    let (count, family_projection, last_projection, invalid): (i64,Option<i64>,Option<i64>,Option<i64>) = c.query_row(
        "SELECT count(*),min(valid_from),max(valid_from),sum(valid_to IS NOT NULL OR tombstone!=0) FROM (SELECT valid_from,valid_to,tombstone FROM read_projection_versions WHERE projection_name=?1 AND projection_version='1' AND entity_key=?2 ORDER BY valid_from LIMIT 2)",
        params![expansion_families::PROJECTION,id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?)),
    ).map_err(db_error)?;
    if physical_fact != physical_projection
        || family_fact != family_projection
        || !matches!(
            (count, family_projection, last_projection, invalid),
            (0, None, None, None) | (1, Some(_), Some(_), Some(0))
        )
        || family_projection != last_projection
        || physical_fact.is_some() && family_fact.is_some()
    {
        return Err(Error("CORRUPT_STORE"));
    }
    if physical_fact.is_none() && family_fact.is_none() {
        workflow_branches::validate_completion_absence(c, p, id)?;
    }
    Ok((
        physical_fact.filter(|sequence| *sequence <= cut),
        family_fact.filter(|sequence| *sequence <= cut),
    ))
}
#[cfg(test)]
pub(super) fn verify_task_scope(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    context: &Value,
) -> Result<(), Error> {
    verify_task_scope_with_command_view(
        c,
        p,
        runtime_admissions::CommandView::Raw(command),
        context,
        None,
    )
}

#[cfg(test)]
pub(super) fn verify_task_scope_with_command_view(
    c: &Connection,
    p: &OperationalProfile,
    command_view: runtime_admissions::CommandView<'_>,
    context: &Value,
    supplied: Option<&WorkflowInitialView>,
) -> Result<(), Error> {
    verify_task_scope_with_selectors(
        c,
        p,
        task_command::TaskCommand::Legacy(command_view),
        json_read::JsonRead::Value(context),
        supplied,
    )
}

pub(super) fn verify_task_scope_with_raw_command(
    c: &Connection,
    p: &OperationalProfile,
    command: &runtime_admissions::RawCommandEncoding<'_>,
    supplied: Option<&WorkflowInitialView>,
) -> Result<(), Error> {
    verify_task_scope_with_selectors(
        c,
        p,
        task_command::TaskCommand::Canonical(command),
        json_read::JsonRead::Canonical {
            raw: command.context_raw()?,
            limits: command.source_limits(),
        },
        supplied,
    )
}

fn verify_task_scope_with_selectors(
    c: &Connection,
    p: &OperationalProfile,
    command: task_command::TaskCommand<'_>,
    context: json_read::JsonRead<'_>,
    supplied: Option<&WorkflowInitialView>,
) -> Result<(), Error> {
    use json_read::{JsonRead, indexed_equals, indexed_matches, optional_equals};
    let Some(id) = command.argument("workflow_id")? else {
        if !indexed_matches(context.member("workflow_scope")?, &Value::Null)? {
            return Err(Error("CORRUPT_STORE"));
        }
        return Ok(());
    };
    let loaded;
    let value = if let Some(value) = supplied {
        if !id.equals_value(&value["command"]["command_id"])?
            || value.generation_readiness(c, p)?.is_none()
        {
            return Err(Error("CORRUPT_STORE"));
        }
        value
    } else {
        let workflow = id.text(Error("CORRUPT_STORE"))?;
        loaded = if let Some(initial) = expansion_publication::contextual_initial(c, p, &workflow)?
        {
            initial
        } else {
            initial(c, p, &workflow)?.ok_or(Error("WORKFLOW_NOT_FOUND"))?
        };
        &loaded
    };
    let path = command
        .argument("task_path")?
        .ok_or(Error("CORRUPT_STORE"))?
        .text(Error("CORRUPT_STORE"))?;
    let authored = indexed_matches(
        command.member("command_id")?,
        &value["task_commands"][path.as_ref()],
    )?;
    // Authored membership is already determined by this authenticated whole
    // initial. Historical producer admission must not authenticate its own
    // descendants' current prefix: that can recurse through this admission and
    // is not a dependency of the immutable authored task/scope comparison.
    // Mapped membership still requires the complete native prefix before any
    // selected allocation/reference can be consumed below.
    let _cohort = if authored {
        None
    } else {
        expansion_publication::enter_initial_dependency(c, p, value)?
    };
    if !authored {
        expansion_children::verify_task_for_task_command(
            c,
            p,
            command,
            &value["construction"]["definition"],
        )?;
    }
    // Select ranges once, after the original mapped native task gate. This is
    // representation only: no field meaning or presence is rejected here, and
    // the raw context was already completely admitted at these source limits.
    let (
        _,
        [
            scope,
            membership,
            cut,
            owner,
            incarnation,
            definition,
            environment,
        ],
    ) = context.members([
        "workflow_scope",
        "expansion_membership",
        "read_cut",
        "owner_generation",
        "incarnation",
        "definition_id",
        "environment_id",
    ])?;
    let child_template;
    let template_path = if authored {
        if membership.is_some() {
            return Err(Error("CORRUPT_STORE"));
        }
        path.as_ref()
    } else {
        let cut = cut
            .ok_or(Error("CORRUPT_STORE"))?
            .text(Error("CORRUPT_STORE"))?
            .parse::<i64>()
            .map_err(|_| Error("CORRUPT_STORE"))?;
        expansion_children::require_allocated_before_task_command(c, p, command, cut)?;
        if expansion_families::enabled(c, p)? {
            expansion_children::verify_allocation_reference_for_task_command(
                c, p, command, membership,
            )?;
        } else if membership.is_some() {
            return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
        }
        child_template = expansion_children::template_for_task_command(c, p, command)?;
        child_template.as_str()
    };
    let partition = task_partition(c, value, template_path)?;
    let read_cut = cut
        .ok_or(Error("CORRUPT_STORE"))?
        .text(Error("CORRUPT_STORE"))?
        .parse::<i64>()
        .map_err(|_| Error("CORRUPT_STORE"))?;
    let initial_sequence = value["committed_sequence"]
        .as_str()
        .and_then(|text| text.parse::<i64>().ok())
        .ok_or(Error("CORRUPT_STORE"))?;
    if initial_sequence > read_cut {
        return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
    }
    if value["command"]["arguments"]
        .get("invocation_policy")
        .is_some()
    {
        invocation_budgets::require_execution(c, p)?;
    }
    let execution = match scope {
        Some(scope) => scope.member("execution_segment")?,
        None => None,
    };
    let expected_owner = match execution {
        Some(reference) => reference.member("owner_generation")?,
        None => Some(JsonRead::Value(&value["owner_generation"])),
    };
    if !scope_matches(c, value, scope, p, read_cut)?
        || !indexed_equals(owner, expected_owner)?
        || !indexed_matches(incarnation, &value["incarnation"])?
        || !indexed_matches(command.member("workspace")?, &value["command"]["workspace"])?
        || !indexed_matches(
            command.member("expected_incarnation")?,
            &value["command"]["expected_incarnation"],
        )?
        || !indexed_matches(command.member("profile_id")?, &value["profile_id"])?
        || !optional_equals(
            command.argument("partition")?,
            partition.as_deref().map(JsonRead::Value),
        )?
        || !command.argument_matches(
            "construction_id",
            &value["command"]["arguments"]["construction_id"],
        )?
        || !command.argument_matches(
            "construction_request_digest",
            &value["command"]["arguments"]["construction_request_digest"],
        )?
        || !indexed_matches(
            definition,
            &value["construction"]["definition"]["record_id"],
        )?
        || !indexed_matches(
            environment,
            &value["construction"]["bindings"]["environment_id"],
        )?
    {
        return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
    }
    if !authored
        && indexed_matches(
            match execution {
                Some(reference) => reference.member("kind")?,
                None => None,
            },
            &Value::String("SUCCESSOR_INVOCATION_SEGMENT:1".into()),
        )?
    {
        // Scope matching above authenticated this historical reference at the
        // context cut. Never consult current owner authority for old receipts.
        mapped_invocation_authority::require(c, p)?;
    }
    Ok(())
}
pub(super) fn scope_for_task(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    command: &Value,
    verified_cleanup: Option<&Value>,
) -> Result<Value, Error> {
    scope_for_task_with_history(c, p, owner, command, verified_cleanup, None)
}

pub(super) fn scope_for_task_with_history(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    command: &Value,
    verified_cleanup: Option<&Value>,
    history: Option<&ValidatedHistory>,
) -> Result<Value, Error> {
    scope_for_task_with_deadline(c, p, owner, command, verified_cleanup, history)
        .map(|(scope, _)| scope)
}

/// Immediate authorization may consume the live monitor already constructed by
/// scope validation. It is immutable budget data, not a task/producer permission.
pub(super) fn scope_for_task_with_deadline(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    command: &Value,
    verified_cleanup: Option<&Value>,
    history: Option<&ValidatedHistory>,
) -> Result<(Value, Option<InvocationDeadline>), Error> {
    let Some(id) = command["arguments"].get("workflow_id") else {
        if let Some(proof) = verified_cleanup {
            ensure_free_with_terminal(
                c,
                p,
                Some(VerifiedTerminal {
                    workflow_id: proof["workflow_id"]
                        .as_str()
                        .ok_or(Error("CORRUPT_STORE"))?,
                    sequence: proof["workflow_terminal_sequence"]
                        .as_str()
                        .ok_or(Error("CORRUPT_STORE"))?,
                }),
            )?;
        } else {
            ensure_free(c, p)?;
        }
        return Ok((Value::Null, None));
    };
    let value = initial(c, p, id.as_str().ok_or(Error("INVALID_WORKFLOW_SCOPE"))?)?
        .ok_or(Error("WORKFLOW_NOT_FOUND"))?;
    let profile_owner = if value["construction"]["definition"]["payload"]["keyed_expansions"]["format_version"]
        == 2
        && read_operation::generation_scope_available(c)?
    {
        let root = read_operation::operation_root(c)?;
        Some(read_operation::CohortOrigin::capture(c, p, &root)?.profile_owner(c)?)
    } else {
        None
    };
    let p = profile_owner.as_deref().unwrap_or(p);
    let _cohort = expansion_publication::enter_initial_dependency(c, p, &value)?;
    let mut execution_reference = None;
    let deadline = if value["command"]["arguments"]
        .get("invocation_policy")
        .is_some()
    {
        Some(if let Some(history) = history {
            let (deadline, reference) =
                invocation_budgets::initial_deadline_with_scope(c, p, &value, owner, history)?;
            execution_reference = Some(reference);
            deadline
        } else {
            invocation_budgets::initial_deadline_with_history(c, p, &value, owner, None)?
        })
    } else {
        None
    };
    if value["reuse"]["action"] == "REUSE" {
        return Err(Error("WORKFLOW_ALREADY_RESOLVED_BY_REUSE"));
    }
    // The policy deadline check above consumes the native current segment and
    // checks this exact owner. Only policy-free workflows need a separate read.
    if value["command"]["arguments"]
        .get("invocation_policy")
        .is_none()
    {
        invocation_segments::require_owner(c, p, &value, owner)?;
    }
    // Current activity must agree with its authoritative terminal fact. Historical
    // verify_task_scope deliberately remains usable for completed records.
    if outcome(c, p, id.as_str().ok_or(Error("INVALID_WORKFLOW_SCOPE"))?)?.is_some() {
        return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
    }
    let path = command["arguments"]["task_path"]
        .as_str()
        .ok_or(Error("INVALID_TASK_PATH"))?;
    let child_template;
    let readiness_path = if value["task_commands"][path] == command["command_id"] {
        path
    } else {
        // A generated path is meaningful only through native sealed membership.
        // This does not turn an arbitrary absent authored task into a child.
        mapped_invocation_authority::current(c, p, &value, owner)?;
        expansion_children::verify_task_for_command(
            c,
            p,
            command,
            &value["construction"]["definition"],
        )
        .map_err(|error| {
            if error == Error("TASK_NOT_FOUND") {
                Error("WORKFLOW_SCOPE_MISMATCH")
            } else {
                error
            }
        })?;
        child_template = expansion_children::template_for_command(c, p, command)?;
        child_template.as_str()
    };
    let partition = task_partition(c, &value, readiness_path)?;
    if command["arguments"].get("partition") != partition.as_deref() {
        return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
    }
    let loaded;
    let completed = if let Some(history) = history {
        history.check_current(c, p, id.as_str().ok_or(Error("CORRUPT_STORE"))?)?;
        history.task_reads()?
    } else {
        loaded = task_views(c, p, &value)?;
        loaded
            .iter()
            .map(|(path, receipt)| (path.as_str(), json::FieldRead::Value(receipt)))
            .collect()
    };
    require_task_ready(
        c,
        p,
        &value,
        readiness_path,
        completed.iter().map(|(path, receipt)| (*path, *receipt)),
    )?;
    let task = value["construction"]["definition"]["payload"]["tasks"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?
        .iter()
        .find(|task| task["path"] == readiness_path)
        .ok_or(Error("CORRUPT_STORE"))?;
    for (name, binding) in task["bindings"].as_object().ok_or(Error("CORRUPT_STORE"))? {
        if matches!(binding["kind"].as_str(), Some("output" | "collection"))
            && command["arguments"][if binding["kind"] == "collection" {
                "input_collections"
            } else {
                "input_results"
            }][name]["producer_command_id"]
                != value["task_commands"][binding["task_path"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?]
        {
            return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
        }
    }
    let scope = if let Some(reference) = execution_reference {
        history.ok_or(Error("CORRUPT_STORE"))?.check_current(
            c,
            p,
            id.as_str().ok_or(Error("CORRUPT_STORE"))?,
        )?;
        // A borrowed historical owner is copied only at the original final
        // scope assembly point, after all earlier readiness/binding errors.
        let reference = match reference {
            std::borrow::Cow::Owned(reference) => reference,
            std::borrow::Cow::Borrowed(reference) => {
                read_operation::copy_value(c, p, reference, 0)?;
                reference.clone()
            }
        };
        let mut result = value["records"].clone();
        result["workflow_id"] = value["command"]["command_id"].clone();
        result["committed_sequence"] = value["committed_sequence"].clone();
        result["execution_segment"] = reference;
        result
    } else {
        scope(c, &value, p, owner, history)?
    };
    Ok((scope, deadline))
}

/// The same readiness refusal for native task scope and expansion preflight.
/// Incomplete ordinary parents are pending, not corrupt reference projections.
pub(super) fn require_task_ready<'a>(
    c: &Connection,
    p: &'a OperationalProfile,
    value: &'a WorkflowInitialView,
    path: &str,
    completed: impl IntoIterator<Item = (&'a str, impl Into<json::FieldRead<'a>>)>,
) -> Result<(), Error> {
    if !control::enabled(c, p)?
        && !expansion_families::capability(c, p, crate::storage_format::EXTERNAL_EFFECTS)?
    {
        if value["construction"]["definition"]["payload"]["keyed_expansions"]["format_version"] == 2
        {
            let frontier = classified_frontier(c, p, value, completed, &[])?;
            return if frontier.ready().iter().any(|name| name == path) {
                Ok(())
            } else {
                Err(Error("WORKFLOW_PARENT_NOT_COMPLETE"))
            };
        }
        let (ready, _) = workflow::frontier_for_fields_with_meter(
            &value["command"],
            &value["construction"]["definition"],
            completed,
            p,
            &mut |n| read_operation::step(c, n),
        )?;
        return if ready.iter().any(|name| name == path) {
            Ok(())
        } else {
            Err(Error("WORKFLOW_PARENT_NOT_COMPLETE"))
        };
    }
    let canceled = workflow_cancellations::references(c, p, value, None)?;
    let classifications = control::classifications(c, p, value, &canceled)?;
    control::require_resolved(&classifications)?;
    let borrowed: Vec<_> = classifications
        .iter()
        .map(|(path, state)| (path.as_str(), *state))
        .collect();
    let completed = completed
        .into_iter()
        .map(|receipt| {
            read_operation::step(c, 1)?;
            Ok((receipt.0, receipt.1.into()))
        })
        .collect::<Result<Vec<_>, Error>>()?;
    let frontier = classified_frontier(
        c,
        p,
        value,
        completed.iter().map(|(path, receipt)| (*path, *receipt)),
        &borrowed,
    )?;
    if !frontier.ready().iter().any(|name| name == path) {
        return Err(Error("WORKFLOW_PARENT_NOT_COMPLETE"));
    }
    Ok(())
}

/// Select readiness semantics from the authenticated initial Definition, never
/// from optional role metadata. In particular a genuine zero-cohort selection
/// still needs the checked format2 plan. This is not publication authority.
pub(super) fn classified_frontier<'a>(
    c: &Connection,
    p: &'a OperationalProfile,
    value: &'a WorkflowInitialView,
    completed: impl IntoIterator<Item = (&'a str, impl Into<json::FieldRead<'a>>)>,
    classified: &[(&'a str, workflow::NonExecutionState)],
) -> Result<workflow::FrontierSummary, Error> {
    let definition = &value["construction"]["definition"];
    if definition["payload"]["keyed_expansions"]["format_version"] == 2 {
        if let Some(plan) = value.proof.generation_readiness(c, p)? {
            return plan.frontier_fields_with_meter(completed, classified, &mut |n| {
                read_operation::step(c, n)
            });
        }
        let commands = value["task_commands"]
            .as_object()
            .ok_or(Error("CORRUPT_STORE"))?;
        read_operation::step(c, commands.len())?;
        let selected: Vec<_> = commands.keys().map(String::as_str).collect();
        let plan = flow_model::keyed_expansions::GenerationPlan::new_with_meter(
            definition,
            p,
            &selected,
            &mut |n| read_operation::step(c, n),
        )?;
        return workflow::frontier_summary_for_generation_fields_with_meter(
            &plan,
            completed,
            classified,
            &mut |n| read_operation::step(c, n),
        );
    }
    workflow::frontier_summary_for_classified_fields_with_meter(
        &value["command"],
        definition,
        completed,
        classified,
        p,
        &mut |n| read_operation::step(c, n),
    )
}
struct TerminalOutcome {
    value: Value,
    bytes: usize,
    shape: read_operation::LogicalShape,
}

// Receipt lengths come only from independently authenticated immutable views.
// Compose JSON punctuation/escaped keys, not another serialization of receipts.
fn terminal_tasks_bytes(
    c: &Connection,
    p: &OperationalProfile,
    views: &BTreeMap<String, read_operation::ReadValue>,
) -> Result<usize, Error> {
    let mut bytes = 2usize;
    for (index, (path, receipt)) in views.iter().enumerate() {
        read_operation::step(
            c,
            path.len()
                .checked_mul(2)
                .and_then(|n| n.checked_add(1))
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let key_bytes = canonical(&Value::String(path.clone()), p)?.len();
        bytes = bytes
            .checked_add(key_bytes)
            .and_then(|n| n.checked_add(1 + usize::from(index != 0)))
            .and_then(|n| n.checked_add(receipt.encoded_bytes().ok()?))
            .filter(|n| *n <= p.limits.bytes)
            .ok_or(Error("RESOURCE_LIMIT"))?;
    }
    Ok(bytes)
}

#[cfg(test)]
fn record_encoded_bytes(
    c: &Connection,
    record: &Value,
    payload_bytes: usize,
    p: &OperationalProfile,
) -> Result<usize, Error> {
    record_encoded_bytes_read(c, json::FieldRead::Value(record), payload_bytes, p)
}

fn record_encoded_bytes_read(
    c: &Connection,
    record: json::FieldRead<'_>,
    payload_bytes: usize,
    p: &OperationalProfile,
) -> Result<usize, Error> {
    record
        .exact_fields(&["schema_version", "record_type", "record_id", "payload"])
        .map_err(|_| Error("CORRUPT_STORE"))?;
    let (_, [version, kind, id]) =
        record.members(["schema_version", "record_type", "record_id"])?;
    let kind = kind
        .ok_or(Error("CORRUPT_STORE"))?
        .text(Error("CORRUPT_STORE"))?;
    let id = id
        .ok_or(Error("CORRUPT_STORE"))?
        .text(Error("CORRUPT_STORE"))?;
    if !version
        .ok_or(Error("CORRUPT_STORE"))?
        .equals_value(&object!(1))?
    {
        return Err(Error("CORRUPT_STORE"));
    }
    read_operation::step(
        c,
        kind.len()
            .checked_add(id.len())
            .and_then(|n| n.checked_mul(2))
            .and_then(|n| n.checked_add(64))
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    let envelope = object!({"schema_version":1,"record_type":kind,"record_id":id,"payload":null});
    canonical(&envelope, p)?
        .len()
        .checked_sub(4)
        .and_then(|n| n.checked_add(payload_bytes))
        .ok_or(Error("RESOURCE_LIMIT"))
}

fn terminal_header_bytes(
    c: &Connection,
    lengths: [usize; 3],
    header: &Value,
) -> Result<usize, Error> {
    // These unchanged authenticated fields are attached only after admitting
    // the new metadata. Their lengths do not authorize an owned copy.
    let mut bytes = read_operation::admit_logical(c, header)?;
    for (name, length) in ["command", "run", "plan"].into_iter().zip(lengths) {
        bytes = bytes
            .checked_add(name.len() + 4)
            .and_then(|n| n.checked_add(length))
            .ok_or(Error("RESOURCE_LIMIT"))?;
    }
    Ok(bytes)
}

fn completion_for_commit(
    c: &Connection,
    p: &OperationalProfile,
    value: WorkflowInitialView,
    sequence: i64,
) -> Result<TerminalOutcome, Error> {
    let history = current_history(c, p, &value)?;
    // Reservation verification also reads every completion. Keep its complete
    // proofs memoized until that join is finished, then transfer the receipts
    // into the actual terminal output instead of cloning their entire trees.
    let (_, active) =
        runtime_admissions::workflow_reservations_with_history(c, p, &value, history.as_ref())?;
    if !active.is_empty() {
        return Err(Error("WORKFLOW_INCOMPLETE"));
    }
    let views = if let Some(history) = history {
        history.into_tasks(c)?
    } else {
        task_views(c, p, &value)?
    };
    let (completed, tasks_bytes) = present_terminal_tasks(c, p, &value, views)?;
    completion_from_quiescent_tasks(c, p, value, sequence, completed, tasks_bytes)
}

// Ordinary completion and verified historical reads present the same receipts.
// Logical reuse has no new physical attempt to hydrate. Recovery has its own
// independently joined receipts and deliberately does not enter this path.
fn present_terminal_tasks(
    c: &Connection,
    p: &OperationalProfile,
    value: &WorkflowInitialView,
    views: BTreeMap<String, read_operation::ReadValue>,
) -> Result<(serde_json::Map<String, Value>, usize), Error> {
    let tasks_bytes = terminal_tasks_bytes(c, p, &views)?;
    let mut completed = serde_json::Map::new();
    for (path, receipt) in views {
        let owned = if receipt["kind"] == expansion_families::KIND {
            expansion_families::into_terminal_output(c, receipt)?
        } else if value["reuse"]["action"] == "REUSE" {
            #[cfg(test)]
            terminal_verification_tests::before_reused_transfer(c, &receipt);
            let owned = receipt.into_owned(c)?;
            #[cfg(test)]
            terminal_verification_tests::after_reused_transfer(c, &owned);
            owned
        } else {
            task_completions::into_terminal_output(c, receipt)?
        };
        completed.insert(path, owned);
    }
    Ok((completed, tasks_bytes))
}

/// The one-shot recovery writer has already authenticated and joined every
/// reservation and expected family. Assemble through ordinary completion
/// semantics without persisting provisional family rows to make them visible.
pub(super) fn prepare_recovery_completion(
    c: &Connection,
    p: &OperationalProfile,
    value: WorkflowInitialView,
    sequence: i64,
    views: BTreeMap<String, read_operation::ReadValue>,
    authority: &workflow_recovery::PublicationAuthority,
) -> Result<Value, Error> {
    let tasks_bytes = terminal_tasks_bytes(c, p, &views)?;
    let mut completed = serde_json::Map::new();
    for (path, receipt) in views {
        completed.insert(path, receipt.into_owned(c)?);
    }
    let header = completion_header(
        c,
        p,
        &value,
        sequence,
        CompletionTasks::Owned(&completed),
        Some(authority),
    )?;
    Ok(assemble_completion(c, p, value, completed, tasks_bytes, header, None)?.value)
}

// Both callers independently join every planned reservation before entering.
// Remaining validation is pure over these exact authoritative receipts; a late
// refusal still occurs before any terminal fact or projection is written.
fn completion_from_quiescent_tasks(
    c: &Connection,
    p: &OperationalProfile,
    value: WorkflowInitialView,
    sequence: i64,
    completed: serde_json::Map<String, Value>,
    tasks_bytes: usize,
) -> Result<TerminalOutcome, Error> {
    let result = completion_header(
        c,
        p,
        &value,
        sequence,
        CompletionTasks::Owned(&completed),
        None,
    )?;
    assemble_completion(c, p, value, completed, tasks_bytes, result, None)
}

fn assemble_completion(
    c: &Connection,
    p: &OperationalProfile,
    value: WorkflowInitialView,
    completed: serde_json::Map<String, Value>,
    tasks_bytes: usize,
    mut result: Value,
    verified_shared: Option<[Value; 3]>,
) -> Result<TerminalOutcome, Error> {
    // All terminal creation/reconstruction paths converge here, including
    // direct Store reads and repeated finish. A compact fact's bounds do not
    // admit the expanded logical outcome returned to those callers.
    let header_bytes =
        terminal_header_bytes(c, value.proof.workflow_terminal_shared_bytes()?, &result)?;
    let logical_bytes = header_bytes
        .checked_add(9)
        .and_then(|n| n.checked_add(tasks_bytes))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if logical_bytes > p.limits.bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let shared = if let Some(shared) = verified_shared {
        // The terminal reader already owns these exact fields and compared each
        // whole value to the native initial. Move them into the response rather
        // than discarding them and cloning the same trees from the initial.
        let move_work =
            std::mem::size_of::<[Value; 3]>() + "command".len() + "run".len() + "plan".len();
        read_operation::step(c, move_work)?;
        shared
    } else {
        value.into_terminal_shared(c)?
    };
    for (name, field) in ["command", "run", "plan"].into_iter().zip(shared) {
        result[name] = field;
    }
    result["tasks"] = Value::Object(completed);
    let shape = logical_bounds(
        &result,
        Some(("tasks", &result["tasks"])),
        logical_bytes,
        p.limits,
        &mut |n| read_operation::step(c, n),
    )?;
    Ok(TerminalOutcome {
        value: result,
        bytes: logical_bytes,
        shape,
    })
}

/// Portable completion meaning over independently authenticated, quiescent
/// receipts. This small header is shared by native verification and presentation;
/// it carries no execution or publication authority by itself.
enum CompletionTasks<'a> {
    Owned(&'a serde_json::Map<String, Value>),
    Verified(&'a BTreeMap<String, read_operation::ReadValue>),
}
impl CompletionTasks<'_> {
    fn len(&self) -> usize {
        match self {
            Self::Owned(tasks) => tasks.len(),
            Self::Verified(tasks) => tasks.len(),
        }
    }
    fn iter(&self) -> impl Iterator<Item = (&str, &Value)> + Clone {
        let (owned, verified) = match self {
            Self::Owned(tasks) => (Some(*tasks), None),
            Self::Verified(tasks) => (None, Some(*tasks)),
        };
        owned
            .into_iter()
            .flat_map(|tasks| tasks.iter().map(|(path, receipt)| (path.as_str(), receipt)))
            .chain(verified.into_iter().flat_map(|tasks| {
                tasks
                    .iter()
                    .map(|(path, receipt)| (path.as_str(), &**receipt))
            }))
    }
    fn requested_outputs_present(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        targets: Option<&Value>,
    ) -> Result<bool, Error> {
        let mut charge = |n| read_operation::step(c, n);
        match self {
            Self::Owned(tasks) => flow_model::workflow_selection::requested_outputs_present(
                targets,
                tasks,
                p.limits,
                p.limit("parser_work")?,
                &mut charge,
            ),
            Self::Verified(tasks) => {
                flow_model::workflow_selection::requested_outputs_present_borrowed(
                    targets,
                    tasks,
                    p.limits,
                    p.limit("parser_work")?,
                    &mut charge,
                )
            }
        }
    }
}

fn completion_header(
    c: &Connection,
    p: &OperationalProfile,
    value: &WorkflowInitialView,
    sequence: i64,
    completed: CompletionTasks<'_>,
    authority: Option<&workflow_recovery::PublicationAuthority>,
) -> Result<Value, Error> {
    if completed.iter().any(|(_, receipt)| {
        receipt["committed_sequence"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .is_none_or(|n| {
                n >= sequence
                    || authority.is_some_and(|authority| {
                        receipt.get("recovery").is_none() && n > authority.evidence_cut()
                    })
            })
    }) {
        return Err(Error("CORRUPT_STORE"));
    }
    let planned = value["task_commands"]
        .as_object()
        .ok_or(Error("CORRUPT_STORE"))?
        .len();
    // Every physical completion authenticates its unique admit_task intent;
    // each native family authenticates its original reserved slot and rejects
    // contradictory cancellation facts without inventing a worker. Full coverage
    // therefore proves no C without another selected-task/index walk. Reused
    // projections are not physical completion receipts and take the full join.
    let canceled = if completed.len() == planned && value["reuse"]["action"] != "REUSE" {
        BTreeMap::new()
    } else {
        super::workflow_cancellations::references(c, p, value, Some(sequence))?
    };
    let branch_states = workflow_branches::classifications(c, p, value, &canceled)?;
    let skipped = branch_states
        .iter()
        .filter(|(_, state)| *state == workflow::NonExecutionState::Skipped)
        .count();
    let classifications: Vec<_> = canceled
        .keys()
        .map(|path| (path.as_str(), workflow::NonExecutionState::Canceled))
        .chain(
            branch_states
                .iter()
                .filter(|(path, _)| !canceled.contains_key(path))
                .map(|(path, state)| (path.as_str(), *state)),
        )
        .collect();
    if let Some(authority) = authority {
        for reference in canceled.values() {
            if reference["committed_sequence"]
                .as_str()
                .and_then(|text| text.parse::<i64>().ok())
                .is_none_or(|sequence| sequence > authority.evidence_cut())
            {
                return Err(Error("CORRUPT_STORE"));
            }
        }
    }
    let frontier = classified_frontier(c, p, value, completed.iter(), &classifications)?;
    let branch_decisions = workflow_branches::completion_decisions(
        c,
        p,
        value,
        sequence,
        authority.map(|a| a.evidence_cut()),
    )?;
    if !frontier.ready().is_empty()
        || completed
            .len()
            .checked_add(frontier.blocked().len())
            .and_then(|n| n.checked_add(canceled.len()))
            .and_then(|n| n.checked_add(skipped))
            .ok_or(Error("RESOURCE_LIMIT"))?
            != value["task_commands"]
                .as_object()
                .ok_or(Error("CORRUPT_STORE"))?
                .len()
    {
        return Err(Error("WORKFLOW_INCOMPLETE"));
    }
    let success = canceled.is_empty()
        && frontier.blocked().is_empty()
        && frontier.all_supplied_completions_succeeded()
        && completed.requested_outputs_present(
            c,
            p,
            value["command"]["arguments"].get("targets"),
        )?;
    let mut result = object!({"workflow_id":value["command"]["command_id"],"request_digest":value["request_digest"],
        "execution":if success{"SUCCEEDED"}else{"FAILED"},"required_outputs":if success{"COMPLETE"}else{"MISSING"},
        "checks":"NOT_RUN","publication":"NOT_PUBLISHED","shutdown":"QUIESCENT","external_effects":"NOT_RECONCILED","intended_sequence":value["committed_sequence"],
        "profile_id":p.profile_id,"incarnation":value["incarnation"],"owner_generation":value["owner_generation"],"committed_sequence":sequence.to_string()});
    if let Some(authority) = authority {
        authority.decorate(&mut result);
    } else if value["command"]["arguments"]
        .get("invocation_policy")
        .is_some()
    {
        let segment = invocation_segments::at_cut(c, p, value, sequence - 1)?;
        if segment.index > 1 {
            result["owner_generation"] = segment.generation.to_string().into();
            result["execution_segment"] = segment.reference;
        }
    }
    let (_, blocked) = frontier.into_parts();
    result["blocked_tasks"] = Value::Array(blocked.into_iter().map(Value::String).collect());
    if let Some(decisions) = branch_decisions {
        result["branch_decisions"] = decisions;
    }
    drop(classifications);
    if !canceled.is_empty() {
        result["canceled_tasks"] = Value::Object(canceled.into_iter().collect());
    }
    if let Some(reuse) = value.get("reuse") {
        // This already-verified control record has no arbitrary data values.
        // Admit its bounded encoding and one actual clone, not a typed-value
        // normalization allowance intended for partition/data candidates.
        read_operation::step(
            c,
            canonical(reuse, p)?
                .len()
                .checked_mul(2)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        result["reuse"] = reuse.clone();
    }
    Ok(result)
}
pub(super) fn outcome(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
) -> Result<Option<Value>, Error> {
    outcome_prepared(c, p, id).map(|value| value.map(|outcome| outcome.value))
}

pub(super) fn outcome_at_root(
    c: &Connection,
    p: &OperationalProfile,
    root: &Root,
    id: &str,
) -> Result<Option<Value>, Error> {
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
    let result =
        outcome_inner_at_root(c, p, id, Some(root)).map(|value| value.map(|outcome| outcome.value));
    operation.finish(c, result)
}

fn outcome_prepared(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
) -> Result<Option<TerminalOutcome>, Error> {
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
    let result = outcome_inner(c, p, id);
    operation.finish(c, result)
}

fn task_reference_fields(receipt: &Value) -> (&'static str, &'static [&'static str]) {
    let reused = receipt["resolution"] == "REUSED";
    let family = receipt["kind"] == expansion_families::KIND;
    task_reference_layout(reused, family)
}

fn task_reference_layout(reused: bool, family: bool) -> (&'static str, &'static [&'static str]) {
    if family {
        (
            "EXPANSION_FAMILY",
            &[
                "command_id",
                "seal_id",
                "request_digest",
                "committed_sequence",
            ],
        )
    } else if reused {
        (
            "REUSED",
            &[
                "resolution_command_id",
                "origin_workflow_id",
                "origin_command_id",
                "origin_completion_sequence",
                "reuse_decision_sequence",
                "committed_sequence",
            ],
        )
    } else {
        (
            "COMPLETED",
            &["command_id", "request_digest", "committed_sequence"],
        )
    }
}

fn task_reference(
    receipt: &Value,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Value, Error> {
    let (kind, fields) = task_reference_fields(receipt);
    let mut result = serde_json::Map::new();
    charge(64)?;
    result.insert("format".into(), 1.into());
    result.insert("kind".into(), kind.into());
    for name in fields {
        let text = receipt[*name].as_str().ok_or(Error("CORRUPT_STORE"))?;
        charge(
            name.len()
                .checked_add(text.len().checked_mul(2).ok_or(Error("RESOURCE_LIMIT"))?)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        result.insert((*name).into(), text.into());
    }
    Ok(Value::Object(result))
}

#[cfg(test)]
fn task_reference_matches(
    c: &Connection,
    receipt: &Value,
    reference: &Value,
) -> Result<bool, Error> {
    task_reference_matches_view(
        c,
        json::FieldRead::Value(receipt),
        json::FieldRead::Value(reference),
    )
}

fn task_reference_matches_view<'a>(
    c: &Connection,
    receipt: impl Into<json::FieldRead<'a>>,
    reference: json::FieldRead<'_>,
) -> Result<bool, Error> {
    let receipt = receipt.into();
    // Native reference layouts have a fixed small field set. Compare the
    // authenticated strings directly, as SOURCE terminal verification does;
    // do not allocate a second reference object merely to discard it after Eq.
    let (kind, fields) = task_reference_layout(
        json::indexed_matches(receipt.member("resolution")?, &object!("REUSED"))?,
        json::indexed_matches(receipt.member("kind")?, &object!(expansion_families::KIND))?,
    );
    read_operation::step(c, fields.len() + 2)?;
    read_operation::native_phase(c, || {
        const NAMES: [&str; 11] = [
            "format",
            "kind",
            "command_id",
            "seal_id",
            "request_digest",
            "committed_sequence",
            "resolution_command_id",
            "origin_workflow_id",
            "origin_command_id",
            "origin_completion_sequence",
            "reuse_decision_sequence",
        ];
        let (count, actual) = reference.members(NAMES)?;
        let field = |name| {
            NAMES
                .iter()
                .position(|candidate| *candidate == name)
                .and_then(|index| actual[index])
        };
        let text_matches =
            |actual: Option<json::FieldRead<'_>>, expected: &str| -> Result<bool, Error> {
                match actual {
                    Some(actual) if actual.is_string() => {
                        Ok(actual.text(Error("CORRUPT_STORE"))? == expected)
                    }
                    _ => Ok(false),
                }
            };
        if count != Some(fields.len() + 2)
            || !match field("format") {
                Some(actual) => actual.equals_value(&object!(1))?,
                None => false,
            }
            || !text_matches(field("kind"), kind)?
        {
            return Ok(false);
        }
        for name in fields {
            let expected = receipt
                .member(name)?
                .ok_or(Error("CORRUPT_STORE"))?
                .text(Error("CORRUPT_STORE"))?;
            if !text_matches(field(name), &expected)? {
                return Ok(false);
            }
        }
        Ok(true)
    })
}

pub(super) fn task_references(
    tasks: &Value,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Value, Error> {
    let mut result = serde_json::Map::new();
    for (path, receipt) in tasks.as_object().ok_or(Error("CORRUPT_STORE"))? {
        charge(path.len() + 1)?;
        result.insert(path.clone(), task_reference(receipt, charge)?);
    }
    Ok(Value::Object(result))
}

/// Retain a completed immutable outcome for read-only consumers in this one
/// operation. Activity and caller cut/owner authorization remain separate.
pub(super) fn outcome_shared(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
) -> Result<Option<read_operation::ReadValue>, Error> {
    let recovered = if let Some(initial) = initial(c, p, id)? {
        workflow_recovery::has_authority_lane(c, p, &initial)?
    } else {
        workflow_recovery::require_no_authority(c, id)?;
        false
    };
    let load = || {
        let Some(outcome) = outcome_prepared(c, p, id)? else {
            return Ok(None);
        };
        Ok(Some(read_operation::ReadValue::with_logical_shape(
            outcome.value,
            outcome.bytes,
            outcome.shape,
        )))
    };
    // A recovered terminal depends on the complete current authority/owner
    // joins, not merely a matching lane and digest pair. Ordinary immutable V1
    // outcomes retain their existing operation-local memo behavior.
    if recovered {
        load()
    } else {
        read_operation::memo_prepared(c, &format!("workflow-outcome:{id}"), load)
    }
}

fn outcome_inner(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
) -> Result<Option<TerminalOutcome>, Error> {
    outcome_inner_at_root(c, p, id, None)
}

fn outcome_inner_at_root(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    root: Option<&Root>,
) -> Result<Option<TerminalOutcome>, Error> {
    if let Some(root) = root {
        read_operation::bind_root(c, p, root)?;
    }
    let Some(value) = initial(c, p, id)? else {
        return Ok(None);
    };
    outcome_from_initial(c, p, id, root, value)
}

fn outcome_from_initial(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    root: Option<&Root>,
    value: WorkflowInitialView,
) -> Result<Option<TerminalOutcome>, Error> {
    // Absence grants no family/candidate authority. Check both finalization
    // lanes before returning it, without reconstructing every cohort merely to
    // learn that no terminal exists. Complete terminals still take the full path.
    let source_limits = p.limits;
    let verified = with_terminal_fact(c, p, id, |seq, stored| {
        let cohort = root
            .map(|root| expansion_publication::enter_cohort_workflow(c, p, root, &value))
            .transpose()?;
        let profile_owner = read_operation::cohort_context(c)?
            .map(|context| context.profile_owner(c))
            .transpose()?;
        let p = profile_owner.as_deref().unwrap_or(p);
        let dependency = expansion_publication::enter_initial_dependency(c, p, &value)?;
        let (views, header, shared) = verify_completed_tasks(c, p, &value, seq, stored)?;
        // These exact shared fields have passed native equality. Use the fact's
        // original SOURCE limits, not the possibly shadowed cohort profile.
        // The private history/fence lane never hydrates them just to drop them.
        let own = |field| match field {
            json::FieldRead::Canonical(slice) => json::parse(slice.bytes(), source_limits),
            json::FieldRead::Value(value) => Ok(value.clone()),
        };
        let hydrated = [own(shared[0])?, own(shared[1])?, own(shared[2])?];
        #[cfg(test)]
        terminal_verification_tests::observe_reused_hydration(
            &value, stored, &views, shared, &hydrated,
        );
        // Raw/index scratch ends at the callback; guards/profile must survive
        // the original byte gate, receipt transfers and completion assembly.
        Ok((cohort, dependency, profile_owner, views, header, hydrated))
    })?;
    let Some((_cohort, _dependency, profile_owner, views, header, shared)) = verified else {
        workflow_recovery::require_no_orphan(c, p, &value)?;
        return Ok(None);
    };
    let p = profile_owner.as_deref().unwrap_or(p);
    let (completed, tasks_bytes) = present_terminal_tasks(c, p, &value, views)?;
    assemble_completion(c, p, value, completed, tasks_bytes, header, Some(shared)).map(Some)
}

fn with_terminal_fact<T>(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    consume: impl FnOnce(i64, json::FieldRead<'_>) -> Result<T, Error>,
) -> Result<Option<T>, Error> {
    let seq: Option<i64> = c
        .query_row(
            "SELECT terminal_sequence FROM workflows WHERE command_id=?1",
            [id],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    let (count, authoritative): (i64, Option<i64>) = c
        .query_row(
            "SELECT count(*),min(sequence) FROM (SELECT sequence FROM facts WHERE kind='WORKFLOW_COMPLETED' AND entity_id=?1 LIMIT 2)",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(db_error)?;
    if count > 1 || seq != authoritative {
        return Err(Error("CORRUPT_STORE"));
    }
    let Some(seq) = seq else {
        return Ok(None);
    };
    file_outputs::with_fact_read(c, p, seq, "WORKFLOW_COMPLETED", id, |stored, _raw| {
        consume(seq, stored)
    })
    .map(Some)
}

/// Current absence check using an already authenticated initial in this native
/// call. A present terminal still receives its complete proof before refusal.
pub(super) fn require_pending(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
) -> Result<(), Error> {
    let id = initial["command"]["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    if with_terminal_fact(c, p, id, |_, _| Ok(()))?.is_none() {
        return workflow_recovery::require_no_orphan(c, p, initial);
    }
    outcome(c, p, id)?;
    Err(Error("WORKFLOW_SCOPE_MISMATCH"))
}

type VerifiedCompletedTasks<'raw> = (
    BTreeMap<String, read_operation::ReadValue>,
    Value,
    [json::FieldRead<'raw>; 3],
);

/// Full native terminal proof for either lane, without constructing an expanded
/// inspection response. Every task, reference, reservation and completion meaning
/// is still checked; command/run/plan are compared to their authenticated views.
fn verify_completed_tasks<'raw>(
    c: &Connection,
    p: &OperationalProfile,
    value: &WorkflowInitialView,
    seq: i64,
    stored: json::FieldRead<'raw>,
) -> Result<VerifiedCompletedTasks<'raw>, Error> {
    let _dependency = expansion_publication::enter_initial_dependency(c, p, value)?;
    let profile_owner = read_operation::cohort_context(c)?
        .map(|context| context.profile_owner(c))
        .transpose()?;
    let p = profile_owner.as_deref().unwrap_or(p);
    // Every task is independently authenticated before its reference can be
    // used. Keep borrowed receipts through reservation verification, then
    // transfer them into the public logical output without discarded clones.
    let candidates = stored.member("tasks")?.ok_or(Error("CORRUPT_STORE"))?;
    let candidate_count = candidates.object_len()?.ok_or(Error("CORRUPT_STORE"))?;
    let history = current_history(c, p, value)?;
    let loaded = if history.is_none() {
        Some(task_views(c, p, value)?)
    } else {
        None
    };
    let views = if let Some(history) = &history {
        history.task_reads()?
    } else {
        loaded
            .as_ref()
            .ok_or(Error("CORRUPT_STORE"))?
            .iter()
            .map(|(path, receipt)| (path.as_str(), json::FieldRead::Value(receipt)))
            .collect()
    };
    if views.len() != candidate_count {
        return Err(Error("CORRUPT_STORE"));
    }
    // Local range DATA only. Index once after native loading/count checks;
    // repeated member(path) scans of the complete task map would be quadratic.
    let mut indexed = BTreeMap::new();
    candidates.visit_object(&mut |path, reference| {
        indexed.insert(path.to_owned(), reference);
        Ok(())
    })?;
    for (path, receipt) in views {
        if !task_reference_matches_view(
            c,
            receipt,
            *indexed.get(path).ok_or(Error("CORRUPT_STORE"))?,
        )? {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    drop(indexed);
    let (_, active) =
        runtime_admissions::workflow_reservations_with_history(c, p, value, history.as_ref())?;
    if !active.is_empty() {
        return Err(Error("CORRUPT_STORE"));
    }
    let views = if let Some(history) = history {
        history.into_tasks(c)?
    } else {
        loaded.ok_or(Error("CORRUPT_STORE"))?
    };
    let authority = workflow_recovery::PublicationAuthority::read_view(
        c,
        p,
        value,
        stored,
        value["command"]["command_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
        seq,
    )?;
    let header = completion_header(
        c,
        p,
        value,
        seq,
        CompletionTasks::Verified(&views),
        authority.as_ref(),
    )?;
    let mut shared = [None; 3];
    for (index, name) in ["command", "run", "plan"].into_iter().enumerate() {
        let expected = if name == "command" {
            &value[name]
        } else {
            &value["records"][name]
        };
        let actual = stored.member(name)?.ok_or(Error("CORRUPT_STORE"))?;
        if !actual.equals_value(expected)? {
            return Err(Error("CORRUPT_STORE"));
        }
        shared[index] = Some(actual);
    }
    let expected = header.as_object().ok_or(Error("CORRUPT_STORE"))?;
    if stored.object_len()? != Some(expected.len() + 4) {
        return Err(Error("CORRUPT_STORE"));
    }
    for (name, expected) in expected {
        let Some(actual) = stored.member(name)? else {
            return Err(Error("CORRUPT_STORE"));
        };
        if !actual.equals_value(expected)? {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    let [command, run, plan] = shared;
    Ok((
        views,
        header,
        [
            command.ok_or(Error("CORRUPT_STORE"))?,
            run.ok_or(Error("CORRUPT_STORE"))?,
            plan.ok_or(Error("CORRUPT_STORE"))?,
        ],
    ))
}

fn verify_terminal_history(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
) -> Result<bool, Error> {
    with_terminal_history(c, p, id, |_, _| Ok(())).map(|result| result.is_some())
}

fn with_terminal_history<T>(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    consume: impl FnOnce(&OperationalProfile, Option<VerifiedTerminalTasks>) -> Result<T, Error>,
) -> Result<Option<T>, Error> {
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
    let result = (|| {
        let Some(value) = initial(c, p, id)? else {
            return Ok(None);
        };
        let verified = with_terminal_fact(c, p, id, |seq, stored| {
            // Keep this outer guard through context capture and consume after
            // the raw owner drops. The verifier's additional guard is inner.
            let dependency = expansion_publication::enter_initial_dependency(c, p, &value)?;
            let (tasks, header, shared) = verify_completed_tasks(c, p, &value, seq, stored)?;
            drop((header, shared));
            Ok((dependency, tasks))
        })?;
        let Some((_dependency, tasks)) = verified else {
            workflow_recovery::require_no_orphan(c, p, &value)?;
            return Ok(None);
        };
        // Both lanes retain complete task proofs: reused views authenticate the
        // original execution and substitution contract through task_views. A
        // native fence needs exact references/header, not an assembled report.
        let context = read_operation::cohort_context(c)?;
        let profile_owner = context
            .as_ref()
            .map(|context| context.profile_owner(c))
            .transpose()?;
        let verified = context.map(|context| VerifiedTerminalTasks { context, tasks });
        consume(profile_owner.as_deref().unwrap_or(p), verified).map(Some)
    })();
    operation.finish(c, result)
}

/// Authenticate terminal meaning without constructing an expanded inspection
/// response. Lifecycle callers need this exact reference, not cloned Results.
pub(super) fn verified_terminal_sequence(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
) -> Result<Option<i64>, Error> {
    if !verify_terminal_history(c, p, id)? {
        return Ok(None);
    }
    c.query_row(
        "SELECT terminal_sequence FROM workflows WHERE command_id=?1",
        [id],
        |r| r.get(0),
    )
    .map_err(db_error)
}
impl<'p> Store<'p> {
    fn workflow_preparation(&self) -> WorkflowPreparation<'_, 'p> {
        WorkflowPreparation {
            root: &self.root,
            connection: &self.connection,
            profile: self.profile,
        }
    }

    /// Preflight before separately authorized fresh blueprint validation. This
    /// does not accept historical validator PASS as current execution authority.
    pub fn review_saved_plan_before_validation(
        &self,
        command: &Value,
        run: &str,
        commands: &Value,
    ) -> Result<(), Error> {
        let operation =
            read_operation::Operation::begin(&self.connection, self.profile, self.owner_started)?;
        let result = (|| {
            self.artifact_owner()?;
            saved_plans::require(&self.connection, self.profile)?;
            if command["arguments"]["saved_plan"] != "EXPLICIT_APPLY_V1" {
                return Err(Error("INVALID_WORKFLOW_REQUEST"));
            }
            let prepared =
                self.workflow_preparation()
                    .prepare_plan(&self.stamp, command, run, commands)?;
            let cut = publication::cut(&self.connection)?;
            saved_plans::match_prepared(
                &self.connection,
                self.profile,
                command,
                &prepared.records["plan"],
                cut,
            )?;
            retention::validate_saved_plan_roots(
                &operation,
                &self.connection,
                self.profile,
                cut,
                &prepared.records["plan"],
            )
        })();
        operation.finish(&self.connection, result)
    }

    /// Save the common planner's exact workflow plan without scheduling tasks.
    /// The completed construction and current owner remain independently checked.
    pub fn save_workflow_plan(
        &mut self,
        save_intent: &str,
        command: &Value,
        run: &str,
        commands: &Value,
    ) -> Result<Value, Error> {
        let operation =
            read_operation::Operation::begin(&self.connection, self.profile, self.owner_started)?;
        let result = (|| {
            self.artifact_owner()?;
            saved_plans::require(&self.connection, self.profile)?;
            workflow::validate_request(command, self.profile)?;
            if command["arguments"].get("saved_plan").is_none() {
                return Err(Error("INVALID_WORKFLOW_REQUEST"));
            }
            let id = command["command_id"]
                .as_str()
                .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?;
            if let Some(saved) = saved_plans::read(
                &self.connection,
                self.profile,
                id,
                publication::cut(&self.connection)?,
            )? {
                if saved["intent_id"] != save_intent || saved["command"] != *command {
                    return Err(Error("INTENT_COLLISION"));
                }
                return Ok(saved);
            }
            let prepared =
                self.workflow_preparation()
                    .prepare_plan(&self.stamp, command, run, commands)?;
            retention::validate_saved_plan_roots(
                &operation,
                &self.connection,
                self.profile,
                publication::cut(&self.connection)?,
                &prepared.records["plan"],
            )?;
            self.commit_saved_workflow_plan(
                save_intent,
                command,
                &prepared.records,
                &prepared.before,
            )
        })();
        operation.finish(&self.connection, result)
    }

    pub fn review_workflow(&self, command: &Value) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.review_workflow_inner(command);
        operation.finish(&self.connection, result)
    }

    fn review_workflow_inner(&self, command: &Value) -> Result<Value, Error> {
        self.artifact_owner()?;
        workflow::validate_request(command, self.profile)?;
        let current = state(&self.connection)?;
        if command["workspace"] != current["workspace_id"]
            || command["expected_incarnation"] != self.stamp.incarnation
            || command["profile_id"] != self.profile.profile_id
        {
            return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
        }
        let construction = constructions::read(
            &self.connection,
            self.profile,
            command["arguments"]["construction_id"]
                .as_str()
                .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?,
        )?
        .ok_or(Error("CONSTRUCTION_NOT_FOUND"))?;
        if construction["state"] != "COMMITTED"
            || construction["request_digest"] != command["arguments"]["construction_request_digest"]
        {
            return Err(Error("CONSTRUCTION_BINDING_MISMATCH"));
        }
        workflow::validate_definition(&construction["definition"], self.profile)?;
        workflow::selected_paths_with_meter(
            command,
            &construction["definition"],
            self.profile,
            &mut |amount| read_operation::step(&self.connection, amount),
        )?;
        let recovered_source = source_commands::recovered_workflow_review(
            &self.connection,
            self.profile,
            command,
            &self.stamp,
        )?;
        source_commands::verify_workflow_parent(
            &self.connection,
            self.profile,
            command,
            if recovered_source {
                None
            } else {
                Some(&self.stamp)
            },
        )?;
        partition_domains::resolve(
            &self.connection,
            self.profile,
            &self.stamp,
            publication::cut(&self.connection)?,
            command,
        )?;
        let partition_cut = source_commands::original_partition_cut(
            &self.connection,
            self.profile,
            command,
            &construction["definition"],
            publication::cut(&self.connection)?,
        )?;
        partition_domains::task_assignments(
            &self.connection,
            self.profile,
            &self.stamp,
            partition_cut,
            command,
            &construction["definition"],
        )?;
        construction.into_owned(&self.connection)
    }
    pub fn workflow_outcome(&self, command: &Value) -> Result<Option<Value>, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.workflow_outcome_inner(command);
        operation.finish(&self.connection, result)
    }

    fn workflow_outcome_inner(&self, command: &Value) -> Result<Option<Value>, Error> {
        self.artifact_owner()?;
        workflow::validate_request(command, self.profile)?;
        let id = command["command_id"]
            .as_str()
            .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?;
        read_operation::bind_root(&self.connection, self.profile, &self.root)?;
        let Some(prior) = initial(&self.connection, self.profile, id)? else {
            return Ok(None);
        };
        if prior["request_digest"] != identity::blob_digest(&canonical(command, self.profile)?) {
            return Err(Error("INTENT_COLLISION"));
        }
        outcome_from_initial(&self.connection, self.profile, id, Some(&self.root), prior)
            .map(|outcome| outcome.map(|outcome| outcome.value))
    }
    pub fn begin_workflow(
        &mut self,
        command: &Value,
        run: &str,
        commands: &Value,
    ) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.begin_workflow_inner(command, run, commands, &operation);
        let result = operation.finish(&self.connection, result);
        if result == Err(Error("RESOURCE_LIMIT")) {
            // This specific native boundary has returned without handing off a
            // workflow. The separate refusal operation rechecks its SOURCE,
            // owner, stopped builder, absence of workflow/admissions and all
            // active/pending guards before recording an honest rejection.
            self.reject_source_preparation(command)?;
        }
        result
    }

    fn begin_workflow_inner(
        &mut self,
        command: &Value,
        run: &str,
        commands: &Value,
        operation: &read_operation::Operation,
    ) -> Result<Value, Error> {
        self.artifact_owner()?;
        let prepared = self.workflow_preparation().prepare_intention(
            IntentionOrigin::Current(&self.stamp),
            command,
            run,
            commands,
        )?;
        if command["arguments"].get("saved_plan").is_some() {
            retention::validate_saved_plan_roots(
                operation,
                &self.connection,
                self.profile,
                publication::cut(&self.connection)?,
                prepared.plan(),
            )?;
        }
        admit_write(&self.root, &self.connection, self.profile)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if stamp(&tx)? != self.stamp || &state(&tx)? != prepared.before() {
            return Err(Error("STALE_OWNER"));
        }
        let id = command["command_id"]
            .as_str()
            .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?;
        let used: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM intents WHERE intent_id=?1)",
                [id],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        if used {
            return Err(Error("INTENT_COLLISION"));
        }
        #[cfg(test)]
        if PREPARATION_PROBE.with(|probe| matches!(probe.get(), Some(PreparationProbe::Armed))) {
            PREPARATION_PROBE.with(|probe| {
                probe.set(Some(PreparationProbe::Reached(
                    read_operation::remaining_work(&tx),
                )))
            });
            return Err(Error("WORKFLOW_PREPARATION_PROBE"));
        }
        read_operation::commit_handoff(&tx)?;
        prepared.write(&tx)?;
        tx.commit().map_err(db_error)?;
        Ok(prepared.into_result())
    }
}

/// Shared metadata preparation; the call site chooses which lifecycle is being
/// prepared. Saving a plan cannot be paired with recovered SOURCE authority.
struct WorkflowPreparation<'c, 'p> {
    root: &'c Root,
    connection: &'c Connection,
    profile: &'p OperationalProfile,
}

enum IntentionOrigin<'a> {
    Current(&'a OwnerStamp),
    SourceBirth(&'a source_commands::SourceBirthAuthority),
}

enum PreparationPurpose<'a> {
    SavePlan(&'a OwnerStamp),
    Intend(IntentionOrigin<'a>),
}

pub(super) struct IntentionIdentity<'a> {
    pub command: &'a Value,
    pub run: &'a str,
    pub commands: &'a Value,
}

pub(super) fn prepare_source_intention<'p>(
    root: &Root,
    connection: &Connection,
    profile: &'p OperationalProfile,
    identity: IntentionIdentity<'_>,
    birth: &source_commands::SourceBirthAuthority,
) -> Result<PreparedIntention<'p>, Error> {
    WorkflowPreparation {
        root,
        connection,
        profile,
    }
    .prepare_intention(
        IntentionOrigin::SourceBirth(birth),
        identity.command,
        identity.run,
        identity.commands,
    )
}

struct PreparedPlan {
    records: Value,
    before: Value,
}

// Plan-only callers never receive the workflow-intention write interface.
pub(super) struct PreparedIntention<'p>(PreparedWorkflow<'p>);

struct PreparedWorkflow<'a> {
    profile: &'a OperationalProfile,
    stamp: OwnerStamp,
    before: Value,
    body: Value,
    logical_construction: Value,
    workspace: Value,
    lifecycle: Option<Value>,
    declared: declared_expansions::PreparedDeclaration,
    next: i64,
    last: i64,
    batch_bytes: usize,
}

impl<'a> WorkflowPreparation<'_, 'a> {
    fn prepare_plan(
        &self,
        stamp: &OwnerStamp,
        command: &Value,
        run: &str,
        commands: &Value,
    ) -> Result<PreparedPlan, Error> {
        // Keep the same full preflight and budget gates as before; then retain
        // only the plan data needed for saved-plan validation and commit.
        let mut prepared =
            self.prepare(PreparationPurpose::SavePlan(stamp), command, run, commands)?;
        Ok(PreparedPlan {
            records: prepared.body["records"].take(),
            before: prepared.before,
        })
    }

    fn prepare_intention(
        &self,
        origin: IntentionOrigin<'_>,
        command: &Value,
        run: &str,
        commands: &Value,
    ) -> Result<PreparedIntention<'a>, Error> {
        self.prepare(PreparationPurpose::Intend(origin), command, run, commands)
            .map(PreparedIntention)
    }

    fn prepare(
        &self,
        purpose: PreparationPurpose<'_>,
        command: &Value,
        run: &str,
        commands: &Value,
    ) -> Result<PreparedWorkflow<'a>, Error> {
        let (stamp, birth) = match purpose {
            PreparationPurpose::SavePlan(stamp)
            | PreparationPurpose::Intend(IntentionOrigin::Current(stamp)) => (stamp, None),
            PreparationPurpose::Intend(IntentionOrigin::SourceBirth(birth)) => {
                (birth.publisher(), Some(birth))
            }
        };
        let saving_plan = matches!(purpose, PreparationPurpose::SavePlan(_));
        workflow::validate_request(command, self.profile)?;
        let id = command["command_id"]
            .as_str()
            .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?;
        if initial(self.connection, self.profile, id)?.is_some() {
            return Err(Error("WORKFLOW_ALREADY_RECORDED"));
        }
        ensure_free_and_admissions(self.connection, self.profile)?;
        file_outputs::ensure_free(self.connection, self.profile)?;
        launch::reject_unfinished(self.connection, self.profile)?;
        let state_before = state(self.connection)?;
        if let Some(birth) = birth {
            let cut = state_before["last_sequence"]
                .as_str()
                .and_then(|n| n.parse::<i64>().ok())
                .ok_or(Error("CORRUPT_STORE"))?;
            if cut.checked_add(3) != Some(birth.sequence()?) {
                return Err(Error("STALE_OWNER"));
            }
        }
        if command["workspace"] != state_before["workspace_id"]
            || command["expected_incarnation"] != stamp.incarnation
            || command["profile_id"] != self.profile.profile_id
        {
            return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
        }
        if let Some(birth) = birth {
            birth.authorize(self.profile, command, stamp)?;
        }
        source_commands::verify_workflow_parent(
            self.connection,
            self.profile,
            command,
            birth.is_none().then_some(stamp),
        )?;
        let cid = command["arguments"]["construction_id"]
            .as_str()
            .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?;
        let construction = constructions::read_for_persistence(self.connection, self.profile, cid)?
            .ok_or(Error("CONSTRUCTION_NOT_FOUND"))?;
        if construction["request_digest"] != command["arguments"]["construction_request_digest"] {
            return Err(Error("CONSTRUCTION_BINDING_MISMATCH"));
        }
        if construction["state"] != "COMMITTED" {
            return Err(Error("CONSTRUCTION_NOT_COMMITTED"));
        }
        let constructed = construction;
        if !saving_plan && command["arguments"].get("saved_plan").is_some() {
            blueprints::require_current_at(self.connection, &constructed, stamp, self.profile)?;
        }
        let partition = partition_domains::resolve(
            self.connection,
            self.profile,
            stamp,
            publication::cut(self.connection)?,
            command,
        )?;
        workflow::validate_definition(&constructed["definition"], self.profile)?;
        control::require_definition(self.connection, self.profile, &constructed["definition"])?;
        expansion_joins::require_definition(
            self.connection,
            self.profile,
            &constructed["definition"],
        )?;
        let partition_cut = source_commands::original_partition_cut(
            self.connection,
            self.profile,
            command,
            &constructed["definition"],
            publication::cut(self.connection)?,
        )?;
        let assignments = partition_domains::task_assignments_with_partition(
            self.connection,
            self.profile,
            stamp,
            partition_cut,
            command,
            &constructed["definition"],
            partition.as_ref(),
        )?;
        let monthly_windows = partition_domains::time_window::monthly_pins(
            self.connection,
            self.profile,
            stamp,
            partition_cut,
            &constructed["definition"],
        )?;
        validate_commands(
            self.connection,
            self.profile,
            command,
            commands,
            &constructed["definition"],
            id,
        )?;
        let reuse = workflow_reuse::decide(
            self.connection,
            self.profile,
            command,
            &constructed,
            state_before["last_sequence"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .ok_or(Error("CORRUPT_STORE"))?,
        )?;
        let origin = reuse
            .as_ref()
            .filter(|decision| decision["action"] == "REUSE")
            .map(|decision| {
                let id = decision["origin_workflow_id"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?;
                workflow_reuse::origin_proof(
                    self.connection,
                    self.profile,
                    id,
                    state_before["last_sequence"]
                        .as_str()
                        .and_then(|s| s.parse().ok())
                        .ok_or(Error("CORRUPT_STORE"))?,
                )
                .map(|origin| (id, origin))
            })
            .transpose()?;
        #[cfg(test)]
        preparation_refusal_probe::exhaust_at_plan(self.connection, command)?;
        let bundle = workflow::records_with_assignments_and_resolution(
            command,
            &constructed,
            state_before["head_acceptance"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
            run,
            &stamp.generation.to_string(),
            self.profile,
            &mut |amount| {
                let result = read_operation::step(self.connection, amount);
                #[cfg(test)]
                preparation_refusal_probe::observe_charge(
                    self.connection,
                    command,
                    amount,
                    &result,
                );
                result
            },
            assignments.as_deref(),
            &mut |unit, charge| {
                if let Some((id, origin)) = &origin {
                    return flow_core::reuse::resolve_planned_unit(unit, id, origin, charge);
                }
                Ok(workflow::UnitResolution::execute())
            },
        )?;
        if !saving_plan {
            saved_plans::match_prepared(
                self.connection,
                self.profile,
                command,
                &bundle["plan"],
                publication::cut(self.connection)?,
            )?;
        }
        if origin.is_some() || saving_plan || command["arguments"].get("saved_plan").is_some() {
            let source = context_records::read(
                self.connection,
                self.profile,
                stamp,
                publication::cut(self.connection)?,
                constructed["bindings"]["source_id"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
                context_records::Kind::SourceSnapshot,
            )?;
            let bytes = source["payload"]["byte_count"]
                .as_str()
                .and_then(|n| n.parse::<usize>().ok())
                .ok_or(Error("CORRUPT_STORE"))?;
            read_operation::step(
                self.connection,
                bytes
                    .checked_mul(4)
                    .and_then(|n| n.checked_add(512))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            source_capture::read_bytes(
                self.root,
                source.into_owned(self.connection)?,
                self.profile,
                source_capture_budget(self.profile)?,
            )?;
        }
        let digest = identity::blob_digest(&canonical(command, self.profile)?);
        constructions::check_namespace(self.connection, id, &digest)?;
        let next = if let Some(birth) = birth {
            birth.sequence()?
        } else {
            state_before["last_sequence"]
                .as_str()
                .and_then(|s| s.parse::<i64>().ok())
                .and_then(|n| n.checked_add(1))
                .ok_or(Error("RESOURCE_LIMIT"))?
        };
        let lifecycle = cleanup::prepare(
            self.connection,
            self.profile,
            command,
            &constructed["definition"],
            commands,
            &bundle["run"]["record_id"],
            next,
        )?;
        let inherited = source_invocations::inherited(self.connection, self.profile, command)?;
        let invocation_budget = if let Some((budget, _)) = &inherited {
            if birth.is_none() {
                invocation_budgets::InvocationDeadline::from_initial_budget(self.profile, budget)?
                    .check()?;
            }
            Some(budget.clone())
        } else {
            invocation_budgets::prepare(self.connection, self.profile, command)?
        };
        if constructed["definition"]["payload"]["keyed_expansions"]["format_version"] == 2 {
            invocation_budgets::require_generation_policy(
                self.profile,
                command,
                invocation_budget.as_ref(),
            )?;
        }
        source_capture::check_intent(self.connection, id, &digest, self.profile)?;
        check_namespace(
            self.connection,
            self.profile,
            id,
            command["arguments"].get("saved_plan").map(|_| id),
        )?;
        for child in commands
            .as_object()
            .ok_or(Error("INVALID_WORKFLOW_SCOPE"))?
            .values()
        {
            let child = child.as_str().ok_or(Error("INVALID_WORKFLOW_SCOPE"))?;
            let used:bool=self.connection.query_row("SELECT EXISTS(SELECT 1 FROM intents WHERE intent_id=?1) OR EXISTS(SELECT 1 FROM workflow_tasks WHERE command_id=?1)",[child],|r|r.get(0)).map_err(db_error)?;
            if used || cleanup::command_reserved(self.connection, child)? {
                return Err(Error("INTENT_COLLISION"));
            }
        }
        let last = if lifecycle.is_some() {
            next.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?
        } else {
            next
        };
        let mut body = object!({"command":command,"request_digest":digest,"records":bundle,"task_commands":commands,"baseline":state_before["head_acceptance"],
            "profile_id":self.profile.profile_id,"incarnation":stamp.incarnation,"owner_generation":stamp.generation.to_string(),"committed_sequence":next.to_string()});
        body["construction"] = constructed.into_owned(self.connection)?;
        if let Some(pins) = monthly_windows {
            body["monthly_windows"] = pins;
        }
        let (roles, declared) = declared_expansions::prepare(
            self.connection,
            self.profile,
            command,
            &body["construction"]["definition"],
            commands,
        )?;
        if let Some(roles) = roles {
            body["declared_expansions"] = roles;
        }
        if let Some(budget) = invocation_budget {
            body["invocation_budget"] = budget;
        }
        if let Some((_, origin)) = inherited {
            body["invocation_origin"] = origin;
        }
        if let Some(reuse) = reuse {
            body["reuse"] = reuse;
        }
        if let Some(birth) = birth {
            body["source_intention_recovery"] = birth.reference().clone();
        }
        // Admit the full logical return before modifying the local persistence
        // candidate. Only compact construction members are written three times.
        canonical(&body, self.profile)?;
        let compact = constructions::workflow_reference(&body["construction"], &mut |n| {
            read_operation::step(self.connection, n)
        })?;
        let logical_construction = body["construction"].take();
        body["construction"] = compact;
        let bytes = write_canonical(&body, self.profile)?;
        let mut workspace = state_before.clone();
        workspace["generation"] = stamp.generation.to_string().into();
        workspace["last_sequence"] = last.to_string().into();
        workspace["record_count"] = workspace["record_count"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .and_then(|n| {
                n.checked_add(if body["records"].get("readiness_policy").is_some() {
                    4
                } else {
                    3
                })
            })
            .ok_or(Error("RESOURCE_LIMIT"))?
            .to_string()
            .into();
        let mut budget = bytes
            .len()
            .checked_mul(3)
            .and_then(|n| n.checked_add(canonical(&workspace, self.profile).ok()?.len()))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        budget = budget
            .checked_add(declared.reservation_bytes(
                self.connection,
                self.profile,
                &body,
                &logical_construction["definition"],
            )?)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        for field in ["expiry_policy", "plan", "run", "readiness_policy"]
            .into_iter()
            .filter(|field| body["records"].get(*field).is_some())
        {
            budget = budget
                .checked_add(canonical(&body["records"][field]["payload"], self.profile)?.len())
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
        budget = budget
            .checked_add(
                canonical(commands, self.profile)?
                    .len()
                    .checked_mul(2)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if let Some(lifecycle) = &lifecycle {
            budget = budget
                .checked_add(
                    canonical(lifecycle, self.profile)?
                        .len()
                        .checked_mul(5)
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
        #[cfg(test)]
        if lifecycle.is_some() {
            cleanup::controls::budget_reached(budget);
        }
        if budget > self.profile.limit("transaction_batch_bytes")?
            || self.profile.limit("transaction_batch_events")?
                < if lifecycle.is_some() { 2 } else { 1 }
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        Ok(PreparedWorkflow {
            profile: self.profile,
            stamp: stamp.clone(),
            before: state_before,
            body,
            logical_construction,
            workspace,
            lifecycle,
            declared,
            next,
            last,
            batch_bytes: budget,
        })
    }
}

impl PreparedIntention<'_> {
    fn plan(&self) -> &Value {
        &self.0.body["records"]["plan"]
    }
    fn before(&self) -> &Value {
        &self.0.before
    }
    pub(super) fn batch_bytes(&self) -> usize {
        self.0.batch_bytes
    }
    pub(super) fn events(&self) -> usize {
        if self.0.lifecycle.is_some() { 2 } else { 1 }
    }
    pub(super) fn write(&self, tx: &Connection) -> Result<(), Error> {
        let prepared = &self.0;
        let body = &prepared.body;
        let id = body["command"]["command_id"]
            .as_str()
            .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?;
        let digest = body["request_digest"]
            .as_str()
            .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?;
        let commands = &body["task_commands"];
        let lifecycle = &prepared.lifecycle;
        let next = prepared.next;
        let last = prepared.last;
        let workspace = &prepared.workspace;
        for (field, domain) in [
            ("expiry_policy", "policy"),
            ("plan", "plan"),
            ("run", "run"),
            ("readiness_policy", "policy"),
        ]
        .into_iter()
        .filter(|(field, _)| body["records"].get(*field).is_some())
        {
            let record = &body["records"][field];
            if !insert_record(
                tx,
                record["record_id"]
                    .as_str()
                    .ok_or(Error("INVALID_RECORD"))?,
                domain,
                &record["payload"],
                next,
                prepared.profile,
            )? {
                return Err(Error("IDENTITY_COLLISION"));
            }
        }
        fact(
            tx,
            next,
            &prepared.stamp,
            id,
            "WORKFLOW_INTENDED",
            body,
            prepared.profile,
        )?;
        receipt(
            tx,
            Intent {
                id,
                operation: "run_workflow",
                request_digest: digest,
            },
            &prepared.stamp.incarnation,
            next,
            body,
            prepared.profile,
        )?;
        tx.execute(
            "INSERT INTO workflows VALUES(?1,?2,NULL)",
            params![id, next],
        )
        .map_err(db_error)?;
        for (path, child) in commands
            .as_object()
            .ok_or(Error("INVALID_WORKFLOW_SCOPE"))?
        {
            tx.execute(
                "INSERT INTO workflow_tasks VALUES(?1,?2,?3)",
                params![child.as_str(), id, path],
            )
            .map_err(db_error)?;
        }
        prepared.declared.write(
            tx,
            prepared.profile,
            body,
            next,
            &prepared.logical_construction["definition"],
        )?;
        if let Some(lifecycle) = &lifecycle {
            cleanup::write(tx, prepared.profile, &prepared.stamp, lifecycle)?;
        }
        tx.execute("UPDATE workspace_header SET last_sequence=?1,record_count=record_count+3 WHERE singleton=1",[last]).map_err(db_error)?;
        projection(tx, id, next, body, prepared.profile)?;
        projection(tx, "workspace", last, workspace, prepared.profile)?;
        Ok(())
    }

    fn into_result(mut self) -> Value {
        // All proportional ownership and validation preceded commit. Replacing
        // this existing map member cannot turn success into a late read error.
        self.0.body["construction"] = self.0.logical_construction;
        self.0.body
    }
}

impl Store<'_> {
    pub fn workflow_progress(&self, id: &str) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.workflow_progress_inner(id);
        operation.finish(&self.connection, result)
    }

    fn workflow_progress_inner(&self, id: &str) -> Result<Value, Error> {
        #[cfg(test)]
        progress_work_stage(&self.connection, "entry");
        let progress = self.workflow_progress_view_inner(id, false);
        #[cfg(test)]
        progress_work_stage(
            &self.connection,
            if progress.is_ok() {
                "verified"
            } else {
                "verification_refusal"
            },
        );
        let progress = progress?;
        let branch_decisions =
            workflow_branches::decisions(&self.connection, self.profile, &progress.initial)?;
        let initial = progress.initial.into_owned(&self.connection);
        #[cfg(test)]
        progress_work_stage(
            &self.connection,
            if initial.is_ok() {
                "initial_owned"
            } else {
                "initial_ownership_refusal"
            },
        );
        let initial = initial?;
        let mut data = object!({});
        data["initial"] = initial;
        if !branch_decisions.is_empty() {
            data["branch_decisions"] =
                serde_json::to_value(branch_decisions).map_err(|_| Error("CORRUPT_STORE"))?;
        }
        let mut tasks = serde_json::Map::new();
        for (path, receipt) in progress.tasks {
            let receipt = receipt.into_owned(&self.connection);
            #[cfg(test)]
            progress_work_stage(
                &self.connection,
                if receipt.is_ok() {
                    "task_owned"
                } else {
                    "task_ownership_refusal"
                },
            );
            tasks.insert(path, receipt?);
        }
        data["tasks"] = Value::Object(tasks);
        if !progress.canceled.is_empty() {
            data["canceled_tasks"] = Value::Object(progress.canceled.into_iter().collect());
        }
        Ok(data)
    }

    pub fn workflow_progress_view(&self, id: &str) -> Result<WorkflowProgressView, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.workflow_progress_view_inner(id, true);
        operation.finish(&self.connection, result)
    }

    fn workflow_progress_view_inner(
        &self,
        id: &str,
        derive_partitions: bool,
    ) -> Result<WorkflowProgressView, Error> {
        self.artifact_owner()?;
        let (value, _cohort) = expansion_publication::load_workflow_context(
            &self.connection,
            self.profile,
            &self.root,
            id,
        )?;
        let profile_owner = read_operation::cohort_context(&self.connection)?
            .map(|context| context.profile_owner(&self.connection))
            .transpose()?;
        let profile = profile_owner.as_deref().unwrap_or(self.profile);
        progress_from_initial(
            &self.connection,
            profile,
            &self.stamp,
            value,
            derive_partitions,
        )
    }
}

/// Assemble fresh task/cancellation/classification views immediately after
/// the caller's complete native initial/prefix verification. This shares no
/// earlier progress result and does not authenticate a held initial itself.
pub(super) fn progress_from_initial(
    connection: &Connection,
    profile: &OperationalProfile,
    owner: &OwnerStamp,
    value: WorkflowInitialView,
    derive_partitions: bool,
) -> Result<WorkflowProgressView, Error> {
    invocation_segments::require_owner(connection, profile, &value, owner)?;
    let tasks = task_views(connection, profile, &value)?;
    let canceled = super::workflow_cancellations::references(connection, profile, &value, None)?;
    let classifications = control::classifications(connection, profile, &value, &canceled)?;
    if value["command"]["arguments"]
        .get("task_partitions")
        .filter(|_| derive_partitions)
        .is_some()
    {
        // The whole map was authenticated by initial(), including unselected
        // entries. Precharge borrowed lookups; do not reconstruct/copy maps
        // or selected coordinates that dispatch only needs to borrow.
        for path in value["task_commands"]
            .as_object()
            .ok_or(Error("CORRUPT_STORE"))?
            .keys()
        {
            workflow::partitions::effective_partition_from_validated(
                &value["command"]["arguments"],
                path,
                &mut |n| read_operation::step(connection, n),
            )?;
        }
    }
    Ok(WorkflowProgressView {
        initial: value,
        tasks,
        canceled,
        classifications,
    })
}
impl Store<'_> {
    pub fn finish_workflow(&mut self, id: &str) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.finish_workflow_inner(id);
        operation.finish(&self.connection, result)
    }

    fn finish_workflow_inner(&mut self, id: &str) -> Result<Value, Error> {
        self.artifact_owner()?;
        // One fresh complete prefix surrounds every immediate terminal consumer,
        // including the latest-completion fence. No earlier Operation is lent.
        let (value, _cohort) = expansion_publication::load_workflow_context(
            &self.connection,
            self.profile,
            &self.root,
            id,
        )?;
        let profile_owner = read_operation::cohort_context(&self.connection)?
            .map(|context| context.profile_owner(&self.connection))
            .transpose()?;
        let profile = profile_owner.as_deref().unwrap_or(self.profile);
        if let Some(prior) = outcome(&self.connection, profile, id)? {
            return Ok(prior);
        }
        runtime_admissions::ensure_free(&self.connection, profile)?;
        launch::reject_unfinished(&self.connection, profile)?;
        invocation_segments::require_owner(&self.connection, profile, &value, &self.stamp)?;
        admit_write(&self.root, &self.connection, profile)?;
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
        let mut body = completion_for_commit(&tx, profile, value, next)?.value;
        canonical(&body, self.profile)?;
        let references = task_references(&body["tasks"], &mut |n| read_operation::step(&tx, n))?;
        let logical_tasks = body["tasks"].take();
        body["tasks"] = references;
        let bytes = write_canonical(&body, self.profile)?;
        let mut workspace = state(&tx)?;
        workspace["last_sequence"] = next.to_string().into();
        // Finalization stores the terminal fact and metadata projection. Unlike
        // begin_workflow, it does not insert a third intent receipt: that
        // immutable receipt already belongs to WORKFLOW_INTENDED.
        let batch_bytes = bytes
            .len()
            .checked_mul(2)
            .and_then(|n| n.checked_add(canonical(&workspace, self.profile).ok()?.len()))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        #[cfg(test)]
        FINALIZATION_QUOTA.with(|probe| probe.set(Some(batch_bytes)));
        if batch_bytes > self.profile.limit("transaction_batch_bytes")?
            || self.profile.limit("transaction_batch_events")? < 1
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        #[cfg(test)]
        if FINALIZATION_PROBE.with(|probe| matches!(probe.get(), Some(PreparationProbe::Armed))) {
            FINALIZATION_PROBE.with(|probe| {
                probe.set(Some(PreparationProbe::Reached(
                    read_operation::remaining_work(&tx),
                )))
            });
            return Err(Error("WORKFLOW_FINALIZATION_PROBE"));
        }
        read_operation::commit_handoff(&tx)?;
        fact(
            &tx,
            next,
            &self.stamp,
            id,
            "WORKFLOW_COMPLETED",
            &body,
            self.profile,
        )?;
        let changed=tx.execute("UPDATE workflows SET terminal_sequence=?2 WHERE command_id=?1 AND terminal_sequence IS NULL",params![id,next]).map_err(db_error)?;
        if changed != 1 {
            return Err(Error("CORRUPT_STORE"));
        }
        tx.execute(
            "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1",
            [next],
        )
        .map_err(db_error)?;
        projection(&tx, id, next, &body, self.profile)?;
        projection(&tx, "workspace", next, &workspace, self.profile)?;
        tx.commit().map_err(db_error)?;
        body["tasks"] = logical_tasks;
        Ok(body)
    }
}

#[cfg(test)]
pub(super) fn completion_batch_size(store: &Store<'_>, id: &str) -> Result<usize, Error> {
    let operation = read_operation::Operation::begin(
        &store.connection,
        store.profile,
        std::time::Instant::now(),
    )?;
    let result = completion_batch_size_inner(store, id);
    operation.finish(&store.connection, result)
}

#[cfg(test)]
fn completion_batch_size_inner(store: &Store<'_>, id: &str) -> Result<usize, Error> {
    let initial =
        initial(&store.connection, store.profile, id)?.ok_or(Error("WORKFLOW_NOT_FOUND"))?;
    let mut workspace = state(&store.connection)?;
    let next = workspace["last_sequence"]
        .as_str()
        .and_then(|n| n.parse::<i64>().ok())
        .and_then(|n| n.checked_add(1))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let mut body = completion_for_commit(&store.connection, store.profile, initial, next)?.value;
    body["tasks"] = task_references(&body["tasks"], &mut |n| {
        read_operation::step(&store.connection, n)
    })?;
    workspace["last_sequence"] = Value::String(next.to_string());
    canonical(&body, store.profile)?
        .len()
        .checked_mul(2)
        .and_then(|n| n.checked_add(canonical(&workspace, store.profile).ok()?.len()))
        .ok_or(Error("RESOURCE_LIMIT"))
}

impl Snapshot<'_> {
    pub fn workflow_outcome(&self, id: &str) -> Result<Option<Value>, Error> {
        let operation = self.read_operation()?;
        let result = self.workflow_outcome_inner(id);
        operation.finish(&self.connection, result)
    }

    fn workflow_outcome_inner(&self, id: &str) -> Result<Option<Value>, Error> {
        let deadline = self
            .opened_at
            .checked_add(std::time::Duration::from_millis(
                u64::try_from(self.profile.limit("reader_lifetime_ms")?)
                    .map_err(|_| Error("RESOURCE_LIMIT"))?,
            ))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if crate::deadline_clock::now() >= deadline {
            return Err(Error("ARTIFACT_DEADLINE"));
        }
        let Some(body) = outcome_at_root(&self.connection, self.profile, &self._root, id)? else {
            return Ok(None);
        };
        if body["committed_sequence"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .is_none_or(|n| n > self.cut)
        {
            return Ok(None);
        }
        if canonical(&body, self.profile)?.len() > self.profile.query_bytes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if crate::deadline_clock::now() >= deadline {
            return Err(Error("ARTIFACT_DEADLINE"));
        }
        Ok(Some(body))
    }
}

#[cfg(test)]
#[path = "workflow_terminal_verification_tests.rs"]
mod terminal_verification_tests;

#[cfg(test)]
mod logical_terminal_tests {
    use super::*;

    #[test]
    fn shared_header_lengths_match_full_encoding_without_rescanning_payloads() {
        let c = Connection::open_in_memory().unwrap();
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let operation =
            read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
        let run = object!({"schema_version":1,"record_type":"run","record_id":"run:test","payload":{"escaped":"\"é\\".repeat(100)}});
        let plan = object!({"schema_version":1,"record_type":"plan","record_id":"plan:test","payload":[0,1]});
        for record in [&run, &plan] {
            let payload_bytes = canonical(&record["payload"], &p).unwrap().len();
            assert_eq!(
                record_encoded_bytes(&c, record, payload_bytes, &p).unwrap(),
                canonical(record, &p).unwrap().len()
            );
        }
        for invalid in [
            Value::Null,
            object!({"schema_version":1,"record_type":{},"record_id":"run:x","payload":null}),
            object!({"schema_version":1,"record_type":"run","record_id":"run:x","payload":null,"extra":{}}),
        ] {
            assert_eq!(
                record_encoded_bytes(&c, &invalid, 4, &p),
                Err(Error("CORRUPT_STORE"))
            );
        }
        let command = object!({"arguments":{"text":"\"λ"}});
        let lengths = [&command, &run, &plan].map(|field| canonical(field, &p).unwrap().len());
        let raw = object!({"command":command,"records":{"run":run,"plan":plan},"construction":{}});
        let raw_bytes = canonical(&raw, &p).unwrap().len();
        let view = WorkflowInitialView {
            static_seal: None,
            proof: read_operation::ReadValue::with_workflow(
                raw,
                raw_bytes,
                read_operation::ReadValue::with_size_bound(object!({}), 2),
                raw_bytes,
                lengths,
            )
            .unwrap(),
        };
        let header = object!({"execution":"SUCCEEDED"});
        let expected = object!({"command":command,"run":run,"plan":plan,"execution":"SUCCEEDED"});
        let before = read_operation::remaining_work(&c);
        let bytes = terminal_header_bytes(&c, lengths, &header).unwrap();
        assert_eq!(bytes, canonical(&expected, &p).unwrap().len());
        assert_eq!(header, object!({"execution":"SUCCEEDED"}));
        assert!(before - read_operation::remaining_work(&c) < lengths.iter().sum::<usize>());
        operation.finish(&c, Ok(())).unwrap();
        let copy_bytes = lengths.iter().sum::<usize>();
        for remaining in [copy_bytes, copy_bytes - 1, 0] {
            let operation =
                read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
            let available = read_operation::remaining_work(&c);
            read_operation::step(&c, available - remaining).unwrap();
            let result = view.proof.reserve_workflow_terminal_shared(&c);
            if remaining == copy_bytes {
                assert_eq!(result, Ok(()));
            } else {
                assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
            }
            assert_eq!(
                operation.finish(&c, result).is_ok(),
                remaining == copy_bytes
            );
        }
    }

    #[test]
    fn construction_shape_reuse_matches_real_walk_limits_work_and_owner() {
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        for count in [0, 1, 5, 6, 7, 29, 30, 31, 32, 128] {
            let body = object!({"items":vec![object!({"nested":[0,true,null]}); count]});
            let encoded = identity::canonical(&body, p.limits).unwrap();
            let (stats, _) = json::inspect_object_paths(&encoded, p.limits, [&[][..]]).unwrap();
            let owner = std::sync::Arc::new(body);
            let shape = read_operation::LogicalShape {
                nodes: stats.nodes(),
                depth: stats.max_depth(),
            };
            let construction = read_operation::ReadValue::with_shared_logical_shape(
                std::sync::Arc::clone(&owner),
                encoded.len(),
                shape,
            );
            let clone = construction.clone();
            assert!(std::sync::Arc::ptr_eq(&owner, &clone.shared_value()));
            drop(construction);
            let raw = object!({"a":[true],"construction":null,"z":{"last":false}});
            let bytes = identity::canonical(&raw, p.limits).unwrap().len() - 4 + encoded.len();
            let mut old_work = 0;
            let expected = logical_bounds(
                &raw,
                Some(("construction", &clone)),
                bytes,
                p.limits,
                &mut |n| {
                    old_work += n;
                    Ok(())
                },
            )
            .unwrap();
            let exact = flow_model::Limits {
                bytes,
                nodes: expected.nodes,
                depth: expected.depth,
                ..p.limits
            };
            // All CURRENT boundary values, not just the original admission limits.
            for limits in [
                exact,
                flow_model::Limits {
                    nodes: exact.nodes + 1,
                    depth: exact.depth + 1,
                    bytes: bytes + 1,
                    ..exact
                },
                flow_model::Limits { nodes: 1, ..exact },
                flow_model::Limits {
                    nodes: exact.nodes - 1,
                    ..exact
                },
                flow_model::Limits { depth: 1, ..exact },
                flow_model::Limits {
                    depth: exact.depth - 1,
                    ..exact
                },
                flow_model::Limits {
                    bytes: bytes - 1,
                    ..exact
                },
                flow_model::Limits {
                    integer_digits: 1,
                    ..exact
                },
            ] {
                for retained in [true, false] {
                    let fallback = read_operation::ReadValue::with_shared_size_bound(
                        std::sync::Arc::clone(&owner),
                        encoded.len(),
                    );
                    let value = if retained { &clone } else { &fallback };
                    let mut original_debits = Vec::new();
                    let original = logical_bounds(
                        &raw,
                        Some(("construction", value)),
                        bytes,
                        limits,
                        &mut |n| {
                            original_debits.push(n);
                            Ok(())
                        },
                    );
                    let mut debits = Vec::new();
                    let actual = logical_bounds_construction(
                        json::FieldRead::Value(&raw),
                        value,
                        bytes,
                        limits,
                        &mut |n| {
                            debits.push(n);
                            Ok(())
                        },
                    );
                    assert_eq!(
                        actual, original,
                        "count={count} retained={retained} {limits:?}"
                    );
                    let total: usize = debits.iter().sum();
                    let old_total: usize = original_debits.iter().sum();
                    assert!(total <= old_total);
                    if !retained || shape.nodes < CONSTRUCTION_SHAPE_WORK || original.is_err() {
                        // Whole-composite failure may be after a fitting member,
                        // but misses and short members execute exactly the old walk.
                        if !retained || shape.nodes < CONSTRUCTION_SHAPE_WORK {
                            assert_eq!(debits, original_debits);
                        }
                    }
                    for budget in [
                        0,
                        total.saturating_sub(1),
                        total,
                        total + 1,
                        old_total.saturating_sub(1),
                        old_total,
                        old_total + 1,
                    ] {
                        let run = |reuse: bool| {
                            let mut left = budget;
                            let mut charge = |n| {
                                left = left.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                                Ok(())
                            };
                            if reuse {
                                logical_bounds_construction(
                                    json::FieldRead::Value(&raw),
                                    value,
                                    bytes,
                                    limits,
                                    &mut charge,
                                )
                            } else {
                                logical_bounds(
                                    &raw,
                                    Some(("construction", value)),
                                    bytes,
                                    limits,
                                    &mut charge,
                                )
                            }
                        };
                        let old = run(false);
                        let new = run(true);
                        if old.is_ok() {
                            assert_eq!(new, old);
                        }
                        if !retained || shape.nodes < CONSTRUCTION_SHAPE_WORK || original.is_err() {
                            assert_eq!(new, old);
                        }
                        if budget < total {
                            assert_eq!(new, Err(Error("RESOURCE_LIMIT")));
                        }
                    }
                }
            }
            let mut reused_work = 0;
            logical_bounds_construction(
                json::FieldRead::Value(&raw),
                &clone,
                bytes,
                exact,
                &mut |n| {
                    reused_work += n;
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(
                old_work - reused_work,
                shape.nodes.saturating_sub(CONSTRUCTION_SHAPE_WORK)
            );
            // A distinct owner with no shape must walk its OWN different tree.
            let other = read_operation::ReadValue::with_size_bound(object!({"different":[]}), 16);
            let mut other_work = 0;
            let result = logical_bounds_construction(
                json::FieldRead::Value(&raw),
                &other,
                bytes,
                p.limits,
                &mut |n| {
                    other_work += n;
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(
                result,
                logical_bounds(
                    &raw,
                    Some(("construction", &other)),
                    bytes,
                    p.limits,
                    &mut |_| Ok(())
                )
                .unwrap()
            );
        }
    }

    #[test]
    fn receipt_composition_matches_full_encoding_and_combined_limits() {
        let c = Connection::open_in_memory().unwrap();
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let operation =
            read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
        let tasks = object!({"a\"é":{"x":[0]},"b\\λ":{"y":null}});
        let views = tasks
            .as_object()
            .unwrap()
            .iter()
            .map(|(path, receipt)| {
                let bytes = identity::canonical(receipt, p.limits).unwrap().len();
                (
                    path.clone(),
                    read_operation::ReadValue::with_size_bound(receipt.clone(), bytes),
                )
            })
            .collect();
        let tasks_bytes = terminal_tasks_bytes(&c, &p, &views).unwrap();
        assert_eq!(
            tasks_bytes,
            identity::canonical(&tasks, p.limits).unwrap().len()
        );
        let header = object!({"header":true});
        let logical = object!({"header":true,"tasks":tasks});
        let bytes = identity::canonical(&header, p.limits).unwrap().len() + 9 + tasks_bytes;
        assert_eq!(
            bytes,
            identity::canonical(&logical, p.limits).unwrap().len()
        );
        let exact = flow_model::Limits {
            bytes,
            nodes: 8,
            depth: 4,
            ..p.limits
        };
        let mut work = 0;
        let shape = logical_bounds(&logical, Some(("tasks", &tasks)), bytes, exact, &mut |n| {
            work += n;
            Ok(())
        })
        .unwrap();
        assert_eq!(shape, read_operation::LogicalShape { nodes: 8, depth: 4 });
        for limits in [
            flow_model::Limits {
                bytes: bytes - 1,
                ..exact
            },
            flow_model::Limits { nodes: 7, ..exact },
            flow_model::Limits { depth: 3, ..exact },
        ] {
            assert_eq!(
                logical_bounds(
                    &logical,
                    Some(("tasks", &tasks)),
                    bytes,
                    limits,
                    &mut |_| Ok(())
                ),
                Err(Error("RESOURCE_LIMIT"))
            );
        }
        let mut left = work - 1;
        assert_eq!(
            logical_bounds(&logical, Some(("tasks", &tasks)), bytes, exact, &mut |n| {
                left = left.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                Ok(())
            }),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(tasks, object!({"a\"é":{"x":[0]},"b\\λ":{"y":null}}));
        operation.finish(&c, Ok(())).unwrap();
    }
}
