//! Atomic single-task admission. Reservations persist; this lane issues no permit.
use super::*;

#[cfg(test)]
pub(super) mod construction_owner_control {
    use super::read_operation::ReadValue;
    use std::cell::Cell;
    thread_local! {
        static STATE: Cell<(bool, usize)> = const { Cell::new((false, 0)) };
    }
    pub(super) fn select(value: Option<&ReadValue>) -> Option<&ReadValue> {
        STATE.with(|state| {
            let (disabled, hits) = state.get();
            if disabled {
                None
            } else {
                state.set((false, hits + usize::from(value.is_some())));
                value
            }
        })
    }
    pub(in crate::workspace) fn run<T>(disabled: bool, f: impl FnOnce() -> T) -> (T, usize) {
        struct Reset((bool, usize));
        impl Drop for Reset {
            fn drop(&mut self) {
                STATE.with(|state| state.set(self.0));
            }
        }
        let reset = Reset(STATE.with(|state| state.replace((disabled, 0))));
        let result = f();
        let hits = STATE.with(|state| state.get().1);
        drop(reset);
        (result, hits)
    }

    #[test]
    fn optional_construction_borrow_neither_clones_nor_requires_an_attachment() {
        use super::Value;
        use std::sync::Arc;
        let absent = ReadValue::with_size_bound(Value::Null, 4);
        assert!(absent.workflow_construction_ref().is_none());
        let construction = ReadValue::with_size_bound(Value::Null, 4);
        let owner = construction.shared_value();
        let initial = ReadValue::with_workflow(Value::Null, 4, construction, 4, [0; 3]).unwrap();
        let count = Arc::strong_count(&owner);
        let borrowed = initial.workflow_construction_ref().unwrap();
        assert!(std::ptr::eq(&**borrowed, &*owner));
        assert_eq!(Arc::strong_count(&owner), count);
        assert_eq!(
            std::mem::size_of::<Option<&ReadValue>>(),
            std::mem::size_of::<usize>()
        );
    }
}
use flow_model::{environment::Selection, runtime_admission, task_context, worker::Binding};

#[path = "runtime_admissions/raw_binding.rs"]
mod raw_binding;
#[path = "runtime_admissions/raw_data.rs"]
mod raw_data;
pub(super) use raw_data::RawAdmissionData;
#[path = "runtime_admissions/raw_prefix.rs"]
mod raw_prefix;
#[cfg(test)]
#[path = "runtime_admissions/raw_prefix_tests.rs"]
mod raw_prefix_tests;

#[cfg(test)]
#[path = "independent_launch_controls.rs"]
mod independent_launch_controls;

#[cfg(test)]
#[path = "command_encoding_controls.rs"]
pub(crate) mod command_encoding_controls;

#[cfg(test)]
thread_local! {
    static COMMAND_ENCODING_MINT_PROBE: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}

#[cfg(test)]
fn take_command_encoding_mint_probe() -> (usize, usize) {
    COMMAND_ENCODING_MINT_PROBE.with(|probe| probe.replace((0, 0)))
}

/// Legacy same-call encoding adapter, not admission or task authority. The live
/// admission reader now carries raw bytes through its command consumers; retain
/// this adapter's current-limit fallback semantics for existing Value callers.
pub(super) struct CommandEncoding<'a> {
    command: &'a Value,
    digest: &'a str,
    limits: flow_model::Limits,
}

/// The same checked encoding pair before legacy semantic consumers need Value.
/// Its candidate borrows completely screened bytes, not a decoded metadata tree.
/// Like CommandEncoding this is representation only, never admission authority.
pub(super) struct RawCommandEncoding<'a> {
    candidate: raw_binding::Candidate<'a>,
    digest: String,
    limits: flow_model::Limits,
}

#[cfg(test)]
#[path = "runtime_admissions/finish_controls.rs"]
pub(super) mod finish_controls;
#[path = "runtime_admissions/raw_record_bytes.rs"]
mod raw_record_bytes;
#[path = "runtime_admissions/raw_workflow_bundle.rs"]
mod raw_workflow_bundle;
#[cfg(test)]
#[path = "runtime_admissions/scan_controls.rs"]
pub(in crate::workspace) mod scan_controls;

impl<'a> RawCommandEncoding<'a> {
    pub(super) fn command_raw(&self) -> Result<&'a [u8], Error> {
        self.candidate.command_raw()
    }

    pub(super) fn source_limits(&self) -> flow_model::Limits {
        self.limits
    }

    pub(super) fn context_raw(&self) -> Result<&'a [u8], Error> {
        self.candidate.context_raw()
    }

    pub(super) fn command_member(&self, name: &str) -> Result<Option<&'a [u8]>, Error> {
        self.member(self.command_raw()?, name)
    }

    pub(super) fn argument_member(&self, name: &str) -> Result<Option<&'a [u8]>, Error> {
        match self.command_member("arguments")? {
            Some(arguments) => self.member(arguments, name),
            None => Ok(None),
        }
    }

    pub(super) fn context_member(&self, name: &str) -> Result<Option<&'a [u8]>, Error> {
        self.member(self.context_raw()?, name)
    }

    fn member(&self, raw: &'a [u8], name: &str) -> Result<Option<&'a [u8]>, Error> {
        // These slices belong to the completely screened candidate. Lookup
        // preserves absent versus present-null and adds no later schema check.
        if raw.first() != Some(&b'{') {
            return Ok(None);
        }
        #[cfg(test)]
        let measurement = scan_controls::begin(0, raw.len());
        let selected = json::canonical_object_members(raw, self.limits, [name]);
        #[cfg(test)]
        scan_controls::end(measurement);
        let (_, [range]) = selected.map_err(|_| Error("CORRUPT_STORE"))?;
        Ok(range.map(|range| &raw[range]))
    }

    pub(super) fn digest_for_limits(&self, limits: flow_model::Limits) -> Option<&str> {
        (self.limits.bytes == limits.bytes
            && self.limits.nodes == limits.nodes
            && self.limits.depth == limits.depth
            && self.limits.integer_digits == limits.integer_digits)
            .then_some(self.digest.as_str())
    }
}

impl<'a> CommandEncoding<'a> {
    pub(super) fn command(&self) -> &'a Value {
        self.command
    }

    pub(super) fn digest_for_limits(&self, limits: flow_model::Limits) -> Option<&'a str> {
        (self.limits.bytes == limits.bytes
            && self.limits.nodes == limits.nodes
            && self.limits.depth == limits.depth
            && self.limits.integer_digits == limits.integer_digits)
            .then_some(self.digest)
    }
}

/// Copying this borrowed view neither creates an encoding nor grants authority.
#[derive(Clone, Copy)]
pub(super) enum CommandView<'a> {
    Raw(&'a Value),
    Encoded(&'a CommandEncoding<'a>),
}

impl<'a> CommandView<'a> {
    pub(super) fn value(self) -> &'a Value {
        match self {
            Self::Raw(command) => command,
            Self::Encoded(encoding) => encoding.command(),
        }
    }
}

pub(super) const FIELDS: &[&str; 23] = &[
    "intent_id",
    "command_id",
    "request_digest",
    "command",
    "context",
    "binding",
    "resources",
    "expiry_policy",
    "plan",
    "run",
    "attempt",
    "segment",
    "launch_intent_id",
    "launch_request_digest",
    "bootstrap_digest",
    "state",
    "resource_reservation_committed",
    "gate_released",
    "execution_authorized",
    "profile_id",
    "incarnation",
    "owner_generation",
    "committed_sequence",
];

pub struct AdmissionSpec<'a> {
    pub command: &'a Value,
    pub selection: Selection<'a>,
    pub binding: &'a Binding,
    pub launch_intent_id: &'a str,
    pub spawn_request: &'a Value,
}
pub struct AdmittedTask {
    body: Value,
}
impl AdmittedTask {
    // Private fixture re-entry only. This reconstructs the original owned DATA
    // boundary, not a public admission, launch permission or recovery facility.
    #[cfg(test)]
    pub(in crate::workspace) fn original_writer_test_receipt(mut body: Value) -> Self {
        if !body["context"]["workflow_scope"].is_null() {
            for field in SHARED_WORKFLOW_RECORDS {
                body[*field] = body["context"]["workflow_scope"][*field].clone();
            }
        }
        Self { body }
    }
    /// Diagnostic receipt only; gate release still needs separately committed registration/permission.
    pub fn receipt(&self) -> &Value {
        &self.body
    }
}
fn binding_value(binding: &Binding) -> Value {
    object!({"channel_id":binding.channel_id,"incarnation":binding.incarnation,"owner_generation":binding.owner_generation.to_string(),
        "run_id":binding.run_id,"attempt_id":binding.attempt_id,"segment_id":binding.segment_id,"task_path":binding.task_path})
}

const SHARED_WORKFLOW_RECORDS: &[&str] = &["expiry_policy", "plan", "run"];

/// The workflow scope already contains these immutable records. Persist IDs in
/// the duplicate bundle positions, and retain the existing hydrated native API.
fn stored_admission(body: &Value) -> Result<Value, Error> {
    let mut stored = body.clone();
    if !body["context"]["workflow_scope"].is_null() {
        for field in SHARED_WORKFLOW_RECORDS {
            if body[*field] != body["context"]["workflow_scope"][*field] {
                return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
            }
            stored[*field] = object!({"record_id":body[*field]["record_id"]});
        }
    }
    Ok(stored)
}

/// The full admission row remains the verified read view. Its three immutable
/// copies bind the already-stored workflow records by exact ID instead of
/// repeating their payloads. Required partition-invocation:3 fences this form.
fn compact_scope(c: &Connection, stored: &mut Value) -> Result<Vec<(&'static str, Value)>, Error> {
    if stored["context"]["workflow_scope"].is_null() {
        return Ok(Vec::new());
    }
    // This is reader-owned local state, never a public candidate or memoized
    // value. Admit every new ID envelope before moving any full payload out.
    let mut work = 0usize;
    for field in SHARED_WORKFLOW_RECORDS {
        let id = stored["context"]["workflow_scope"][*field]["record_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        work = work
            .checked_add(id.len() + 16)
            .ok_or(Error("RESOURCE_LIMIT"))?;
    }
    read_operation::step(c, work)?;
    let mut moved = Vec::new();
    for field in SHARED_WORKFLOW_RECORDS {
        let record = &mut stored["context"]["workflow_scope"][*field];
        let reference = object!({"record_id":record["record_id"]});
        moved.push((*field, std::mem::replace(record, reference)));
    }
    Ok(moved)
}

fn compact_bytes(
    c: &Connection,
    p: &OperationalProfile,
    body: &mut Value,
) -> Result<Vec<u8>, Error> {
    let moved = compact_scope(c, body)?;
    let encoded = canonical(body, p);
    // Restore even when encoding refuses. Nothing shared can observe compaction.
    for (field, record) in moved {
        body["context"]["workflow_scope"][field] = record;
    }
    encoded
}

fn validate_shared_records(body: &Value) -> Result<(), Error> {
    if !body["context"]["workflow_scope"].is_null() {
        for field in SHARED_WORKFLOW_RECORDS {
            exact_fields(
                body[*field].as_object().ok_or(Error("CORRUPT_STORE"))?,
                &["record_id"],
            )
            .map_err(|_| Error("CORRUPT_STORE"))?;
            if body[*field]["record_id"] != body["context"]["workflow_scope"][*field]["record_id"] {
                return Err(Error("CORRUPT_STORE"));
            }
        }
    }
    Ok(())
}

fn admission_record<'a>(body: &'a Value, field: &str) -> &'a Value {
    if !body["context"]["workflow_scope"].is_null() && SHARED_WORKFLOW_RECORDS.contains(&field) {
        &body["context"]["workflow_scope"][field]
    } else {
        &body[field]
    }
}

pub(super) fn matches_hydrated(body: &Value, hydrated: &Value) -> bool {
    let (Some(fields), Some(candidate)) = (body.as_object(), hydrated.as_object()) else {
        return false;
    };
    fields.len() == candidate.len()
        && fields
            .keys()
            .all(|field| candidate.get(field) == Some(admission_record(body, field)))
}

/// Hydrate only at the owned execution/public API boundary. Passive immutable
/// proof readers use the verified compact tree and its workflow record views.
fn owned_admission(
    connection: &Connection,
    profile: &OperationalProfile,
    value: read_operation::ReadValue,
) -> Result<Value, Error> {
    let mut body = value.into_owned(connection)?;
    if !body["context"]["workflow_scope"].is_null() {
        for field in SHARED_WORKFLOW_RECORDS {
            let record = &body["context"]["workflow_scope"][*field];
            let length: i64 = connection
                .query_row(
                    "SELECT length(canonical_body) FROM records WHERE record_id=?1",
                    [record["record_id"].as_str().ok_or(Error("CORRUPT_STORE"))?],
                    |row| row.get(0),
                )
                .map_err(db_error)?;
            let envelope = canonical(
                &object!({"schema_version":1,"record_type":record["record_type"],"record_id":record["record_id"],"payload":null}),
                profile,
            )?;
            read_operation::step(
                connection,
                usize::try_from(length)
                    .map_err(|_| Error("CORRUPT_STORE"))?
                    .checked_add(envelope.len())
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            body[*field] = record.clone();
        }
    }
    Ok(body)
}

/// Free-capacity claims must join the latest admitted scope to a terminal fact,
/// not just trust a mutable projection label. Both lookups are indexed.
pub(super) fn ensure_free(
    connection: &Connection,
    profile: &OperationalProfile,
) -> Result<(), Error> {
    ensure_free_with_verified(connection, profile, None)
}

pub(super) fn ensure_free_with_verified(
    connection: &Connection,
    profile: &OperationalProfile,
    verified: Option<workflows::VerifiedTerminalTasks>,
) -> Result<(), Error> {
    let active: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM runtime_admissions WHERE state='ADMITTED')",
            [],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    if active {
        return Err(Error("RESOURCE_BUSY"));
    }
    let head:Option<(i64,i64)>=connection.query_row("SELECT sequence,length(CAST(entity_id AS BLOB)) FROM facts WHERE kind='TASK_ADMITTED' ORDER BY sequence DESC LIMIT 1",[],|r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(db_error)?;
    if let Some((sequence, length)) = head {
        if !(1..=256).contains(&length) {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let id: String = connection
            .query_row(
                "SELECT entity_id FROM facts WHERE sequence=?1",
                [sequence],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        // The full reader performed this validation before beginning its work
        // scope. Preserve that priority before the optional proof lookup.
        valid_intent(&id)?;
        let proven = verified
            .map(|verified| verified.contains_completion(connection, profile, &id))
            .transpose()?
            .unwrap_or(false);
        if !proven && task_completions::read(connection, profile, &id)?.is_none() {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    Ok(())
}

/// Reconstruct complete child membership from the immutable workflow, never a
/// mutable ADMITTED/TERMINAL filter. A missing completion keeps its reservation.
pub(super) fn workflow_reservations(
    connection: &Connection,
    profile: &OperationalProfile,
    workflow: &workflows::WorkflowInitialView,
) -> Result<(task_context::ResourceUsage, Vec<AdmittedTask>), Error> {
    workflow_reservations_with_history(connection, profile, workflow, None)
}

/// Active native reservations retain their exact file input provenance. An
/// uncertain effect or retained proposal is not a completion/release receipt.
pub(super) fn visit_retained_blobs(
    roots: &mut retention::ResultRoots<'_>,
    c: &Connection,
    p: &OperationalProfile,
    cut: i64,
    visit: &mut impl FnMut(&str) -> Result<(), Error>,
) -> Result<(), Error> {
    // One whole-lane absence proof, covering immutable facts and independent
    // projections, including reconciliation-owner facts. A nonempty lane still
    // takes its owning module's complete native reader below.
    read_operation::step(c, 1)?;
    let no_auxiliary: bool = c.query_row(
        "SELECT NOT EXISTS(SELECT 1 FROM facts WHERE sequence<=?1 AND (kind GLOB 'EXTERNAL_EFFECT_*' OR kind='TASK_COMPLETION_PROPOSAL_RETAINED')) AND NOT EXISTS(SELECT 1 FROM read_projection_versions WHERE valid_from<=?1 AND (entity_key GLOB 'effect*' OR entity_key GLOB 'task-proposal:*'))",
        [cut],|row|row.get(0)).map_err(db_error)?;
    if !no_auxiliary {
        effects::validate_retention_inventory(c, p, cut)?;
        task_proposals::validate_retention_inventory(c, p, cut)?;
    }
    retention::visit_ids(
        c,
        p,
        "SELECT id FROM (SELECT command_id AS id FROM runtime_admissions WHERE committed_sequence<=?2 UNION SELECT entity_id AS id FROM facts WHERE kind='TASK_ADMITTED' AND sequence<=?2) WHERE id>=?1 ORDER BY id LIMIT ?3",
        cut,
        |id| {
            let complete = task_completions::read(c, p, id)?.as_ref().is_some_and(|v| {
                v["committed_sequence"]
                    .as_str()
                    .and_then(|s| s.parse::<i64>().ok())
                    .is_some_and(|n| n <= cut)
            });
            let proposal = if no_auxiliary {
                None
            } else {
                task_proposals::load(c, p, id)?
            };
            let effect = if no_auxiliary {
                None
            } else {
                effects::read(c, p, id, cut)?
            };
            let uncertain = effect.as_ref().is_some_and(|v| {
                v["certainty"] != "CONFIRMED_APPLIED" && v["certainty"] != "CONFIRMED_NOT_APPLIED"
            });
            if !complete || uncertain || proposal.is_some() && !complete {
                let admission = load(c, p, id)?.ok_or(Error("CORRUPT_STORE"))?;
                let inputs = admission["context"]["input_provenance"]
                    .as_object()
                    .ok_or(Error("UNSUPPORTED_RETENTION_ROOT"))?;
                for input in inputs.values() {
                    retention::result_blob(
                        roots,
                        c,
                        p,
                        cut,
                        input["result_id"]
                            .as_str()
                            .ok_or(Error("UNSUPPORTED_RETENTION_ROOT"))?,
                        input["producer_command_id"]
                            .as_str()
                            .ok_or(Error("UNSUPPORTED_RETENTION_ROOT"))?,
                        visit,
                    )?;
                }
                // An installed but not completed output is still owned by this
                // reservation, even when its producer process is QUIESCENT.
                let launch = admission["launch_intent_id"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?;
                retention::visit_ids(
                    c,
                    p,
                    "SELECT entity_id FROM facts WHERE kind='RETENTION_BLOB_STATE' AND sequence<=?2 AND entity_id>=?1 GROUP BY entity_id ORDER BY entity_id LIMIT ?3",
                    cut,
                    |digest| {
                        let state = retention_state::blob(c, p, digest, cut)?
                            .ok_or(Error("CORRUPT_STORE"))?;
                        if state.launch_id == launch {
                            visit(digest)?;
                        }
                        Ok(())
                    },
                )?;
            }
            Ok(())
        },
    )
}

pub(super) fn workflow_reservations_with_history(
    connection: &Connection,
    profile: &OperationalProfile,
    workflow: &workflows::WorkflowInitialView,
    history: Option<&workflows::ValidatedHistory>,
) -> Result<(task_context::ResourceUsage, Vec<AdmittedTask>), Error> {
    if let Some(history) = history {
        history.check_current(
            connection,
            profile,
            workflow["command"]["command_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
        )?;
    }
    // Keep membership and every reservation/completion join under the same
    // native prefix interval. Historical authored producer authentication does
    // not depend on descendant membership, so it can run inside the cold walk.
    let _scope = expansion_publication::enter_initial_dependency(connection, profile, workflow)?;
    let profile_owner = read_operation::cohort_context(connection)?
        .map(|context| context.profile_owner(connection))
        .transpose()?;
    let profile = profile_owner.as_deref().unwrap_or(profile);
    let mut usage = task_context::ResourceUsage::default();
    let mut active = Vec::new();
    let loaded_children;
    let children = if let Some(history) = history {
        history.children(
            connection,
            profile,
            workflow["command"]["command_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
        )?
    } else {
        loaded_children =
            expansion_children::member_commands_with_initial(connection, profile, workflow)?;
        &loaded_children
    };
    // This is a native immutable owner with its original Operation/Root/profile/
    // SQL origin, not a serialized initial or a caller's readiness boolean.
    // Only that live dependency can replace another initial load below.
    let supplied = workflow
        .generation_readiness(connection, profile)?
        .map(|_| workflow);
    for id in workflow["task_commands"]
        .as_object()
        .ok_or(Error("CORRUPT_STORE"))?
        .values()
        .map(|value| value.as_str().ok_or(Error("CORRUPT_STORE")))
        .chain(children.iter().map(|id| Ok(id.as_str())))
    {
        let id = id?;
        // A native completion already authenticates the admission and exact
        // command/run scope. Do not reload that admission solely to prove a
        // reservation which the same completion has durably released.
        let loaded;
        if let Some(completion) = if let Some(history) = history {
            history
                .completion_data(connection, profile, id)?
                .map(|data| data.field_read())
                .transpose()?
        } else {
            loaded = task_completions::read(connection, profile, id)?;
            loaded.as_deref().map(json::FieldRead::Value)
        } {
            if !json::indexed_matches(completion.member("incarnation")?, &workflow["incarnation"])?
                || !json::indexed_matches(
                    completion.member("run_id")?,
                    &workflow["records"]["run"]["record_id"],
                )?
                || !json::indexed_matches(
                    completion.path(&["command", "arguments", "workflow_id"])?,
                    &workflow["command"]["command_id"],
                )?
                || !json::indexed_matches(
                    completion.member("resources_released")?,
                    &Value::Bool(true),
                )?
                || !json::indexed_matches(completion.member("shutdown")?, &object!("QUIESCENT"))?
            {
                return Err(Error("CORRUPT_STORE"));
            }
            continue;
        }
        let admission = if let Some(workflow) = supplied {
            load_uncached(connection, profile, id, Some(workflow), None)?
        } else {
            load(connection, profile, id)?
        };
        let Some(admission) = admission else {
            continue;
        };
        if admission["incarnation"] != workflow["incarnation"]
            || admission["binding"]["run_id"] != workflow["records"]["run"]["record_id"]
            || admission["context"]["workflow_scope"]["workflow_id"]
                != workflow["command"]["command_id"]
        {
            return Err(Error("CORRUPT_STORE"));
        }
        {
            let state: String = connection
                .query_row(
                    "SELECT state FROM runtime_admissions WHERE command_id=?1",
                    [id],
                    |row| row.get(0),
                )
                .map_err(db_error)?;
            if state != "ADMITTED" {
                return Err(Error("CORRUPT_STORE"));
            }
            let reservation =
                task_context::ResourceUsage::from_task(&admission["resources"], profile)
                    .map_err(|_| Error("CORRUPT_STORE"))?;
            usage = usage
                .checked_add(&reservation)
                .map_err(|_| Error("RESOURCE_BUSY"))?;
            active.push(AdmittedTask {
                body: owned_admission(connection, profile, admission)?,
            });
        }
    }
    Ok((usage, active))
}

fn ensure_workflow_capacity(
    connection: &Connection,
    profile: &OperationalProfile,
    owner: &OwnerStamp,
    command: &Value,
    context: &Value,
    history: Option<&workflows::ValidatedHistory>,
) -> Result<(), Error> {
    let Some(id) = command["arguments"].get("workflow_id") else {
        ensure_free(connection, profile)?;
        return launch::reject_unfinished(connection, profile);
    };
    let id = id.as_str().ok_or(Error("INVALID_WORKFLOW_SCOPE"))?;
    let workflow =
        workflows::initial(connection, profile, id)?.ok_or(Error("WORKFLOW_NOT_FOUND"))?;
    // This private path receives the exact context just constructed by native
    // review in this admission, with no intervening write. Its workflow scope
    // has already been derived and authenticated. Historical admission readers
    // still perform verify_task_scope; live capacity/owner checks remain here.
    if let Some(history) = history {
        history.current_segment(connection, profile, &workflow, owner)?;
    } else {
        invocation_segments::require_owner(connection, profile, &workflow, owner)?;
    }
    if workflow["incarnation"] != owner.incarnation
        || workflows::outcome(connection, profile, id)?.is_some()
    {
        return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
    }
    let (used, active) =
        workflow_reservations_with_history(connection, profile, &workflow, history)?;
    let requested = task_context::ResourceUsage::from_task(&context["resources"], profile)?;
    let total = used
        .checked_add(&requested)
        .map_err(|_| Error("RESOURCE_BUSY"))?;
    if !total.within(profile)? {
        return Err(Error("RESOURCE_BUSY"));
    }
    let mut planned = workflow["task_commands"]
        .as_object()
        .ok_or(Error("CORRUPT_STORE"))?
        .values()
        .map(|id| id.as_str().ok_or(Error("CORRUPT_STORE")))
        .collect::<Result<std::collections::BTreeSet<_>, _>>()?;
    let loaded_children;
    let children = if let Some(history) = history {
        history.children(connection, profile, id)?
    } else {
        loaded_children =
            expansion_children::member_commands_with_initial(connection, profile, &workflow)?;
        &loaded_children
    };
    let requested_child = children
        .iter()
        .any(|id| command["command_id"] == id.as_str());
    let active_child = active.iter().any(|admission| {
        children
            .iter()
            .any(|id| admission.receipt()["command_id"] == id.as_str())
    });
    if !active.is_empty() && (requested_child || active_child) {
        let safety = flow_model::expansion_safety::ExpansionSafety::new(
            &workflow["construction"]["definition"],
            profile,
            &mut |n| read_operation::step(connection, n),
        )?;
        let requested_path = if requested_child {
            expansion_children::template_for_command(connection, profile, command)?
        } else {
            context["task_path"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?
                .to_owned()
        };
        let mut paths = Vec::new();
        for admission in &active {
            let body = admission.receipt();
            paths.push(
                if children.iter().any(|id| body["command_id"] == id.as_str()) {
                    expansion_children::template_for_command(connection, profile, &body["command"])?
                } else {
                    body["context"]["task_path"]
                        .as_str()
                        .ok_or(Error("CORRUPT_STORE"))?
                        .to_owned()
                },
            );
        }
        safety.check_dispatch(
            &requested_path,
            paths.iter().map(String::as_str),
            profile,
            &mut |n| read_operation::step(connection, n),
        )?;
    }
    planned.extend(children.iter().map(String::as_str));
    let mut allowed = std::collections::BTreeMap::new();
    for admitted in active {
        let body = admitted.receipt();
        let worker = runtime_workers::load(connection, profile, body)?;
        if worker["state"] != "PERMITTED" {
            return Err(Error("UNFINISHED_LAUNCH"));
        }
        allowed.insert(
            body["launch_intent_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?
                .to_owned(),
            body["command_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?
                .to_owned(),
        );
    }
    // The immutable planned-child set must also cover every projected active
    // admission. A foreign pending task is not capacity owned by this workflow.
    let mut statement = connection
        .prepare("SELECT command_id FROM runtime_admissions WHERE state='ADMITTED'")
        .map_err(db_error)?;
    let ids = statement
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(db_error)?;
    for child in ids {
        let child = child.map_err(db_error)?;
        if !planned.contains(child.as_str()) {
            return Err(Error("RESOURCE_BUSY"));
        }
    }
    launch::reject_unfinished_except(connection, profile, owner, &allowed)
}

pub(super) fn load(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
) -> Result<Option<read_operation::ReadValue>, Error> {
    valid_intent(id)?;
    read_operation::memo_prepared(connection, &format!("admission:{id}"), || {
        load_uncached(connection, profile, id, None, None)
    })
}

pub(super) fn load_with_launch(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
    launch: &launch::CurrentLaunch,
) -> Result<Option<read_operation::ReadValue>, Error> {
    load_uncached(connection, profile, id, None, Some(launch))
}

fn load_uncached(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
    workflow: Option<&workflows::WorkflowInitialView>,
    launch: Option<&launch::CurrentLaunch>,
) -> Result<Option<read_operation::ReadValue>, Error> {
    load_complete(connection, profile, id, workflow, launch, None, None)
        .map(|loaded| loaded.map(|(admission, _, _)| admission))
}

pub(super) fn load_with_identity(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
) -> Result<Option<(read_operation::ReadValue, String)>, Error> {
    valid_intent(id)?;
    load_complete(c, p, id, None, None, None, None)
        .map(|loaded| loaded.map(|(admission, _, digest)| (admission, digest)))
}

/// One fully native read for immediate preparation/authorization consumers.
/// The construction is the actual owner used by credential/scope admission,
/// not a caller's Definition or an identity-only authorization shortcut.
pub(super) struct CurrentAdmission<T = read_operation::ReadValue> {
    origin: read_operation::CohortOrigin,
    pub(super) admission: T,
    pub(super) construction: read_operation::ReadValue,
    digest: String,
}
impl CurrentAdmission {
    pub(super) fn read(
        c: &Connection,
        p: &OperationalProfile,
        id: &str,
        launch: &launch::CurrentLaunch,
    ) -> Result<Self, Error> {
        valid_intent(id)?;
        let root = read_operation::operation_root(c)?;
        let origin = read_operation::CohortOrigin::capture(c, p, &root)?;
        let (admission, construction, digest) =
            load_complete(c, p, id, None, Some(launch), None, None)?
                .ok_or(Error("INVALID_ADMISSION"))?;
        origin.check_profile(c, p)?;
        Ok(Self {
            origin,
            admission,
            construction,
            digest,
        })
    }
}
impl CurrentAdmission<RawAdmissionData> {
    /// Same fresh native read and origin as the legacy handoff; raw DATA does
    /// not replace the origin or confer execution/publication authority.
    pub(super) fn read_raw(
        c: &Connection,
        p: &OperationalProfile,
        id: &str,
        launch: &launch::CurrentLaunch,
    ) -> Result<Self, Error> {
        valid_intent(id)?;
        let root = read_operation::operation_root(c)?;
        let origin = read_operation::CohortOrigin::capture(c, p, &root)?;
        let (admission, construction, digest) = load_complete_with(
            c,
            p,
            id,
            None,
            Some(launch),
            None,
            None,
            &mut None,
            finish_raw,
        )?
        .ok_or(Error("INVALID_ADMISSION"))?;
        origin.check_profile(c, p)?;
        Ok(Self {
            origin,
            admission,
            construction,
            digest,
        })
    }
}
impl<T> CurrentAdmission<T> {
    pub(super) fn check(&self, c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
        self.origin.check_profile(c, p)
    }
    pub(super) fn require_identity(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        expected: &str,
    ) -> Result<(), Error> {
        self.check(c, p)?;
        read_operation::step(c, expected.len() + self.digest.len())?;
        if self.digest != expected {
            return Err(Error("ADMISSION_BINDING_MISMATCH"));
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "authorization_handoff_controls.rs"]
mod handoff_controls;

pub(super) fn load_with_initial_hint(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    launch: Option<&launch::CurrentLaunch>,
    hint: &workflows::WorkflowInitialView,
) -> Result<Option<read_operation::ReadValue>, Error> {
    load_with_initial_inputs(c, p, id, launch, Some(hint), None)
}

pub(super) fn load_with_initial_inputs(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    launch: Option<&launch::CurrentLaunch>,
    hint: Option<&workflows::WorkflowInitialView>,
    alternate: Option<&workflows::WorkflowInitialView>,
) -> Result<Option<read_operation::ReadValue>, Error> {
    valid_intent(id)?;
    load_complete(c, p, id, None, launch, hint, alternate)
        .map(|loaded| loaded.map(|(admission, _, _)| admission))
}

fn load_complete(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
    workflow: Option<&workflows::WorkflowInitialView>,
    launch: Option<&launch::CurrentLaunch>,
    initial_hint: Option<&workflows::WorkflowInitialView>,
    alternate: Option<&workflows::WorkflowInitialView>,
) -> Result<Option<(read_operation::ReadValue, read_operation::ReadValue, String)>, Error> {
    load_complete_with(
        connection,
        profile,
        id,
        workflow,
        launch,
        initial_hint,
        alternate,
        &mut None,
        finish_owned,
    )
}

/// Direct full-kernel read, like load_with_initial_inputs. Not a memo adapter.
pub(super) fn load_raw_with_initial_inputs(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    launch: Option<&launch::CurrentLaunch>,
    hint: Option<&workflows::WorkflowInitialView>,
    alternate: Option<&workflows::WorkflowInitialView>,
) -> Result<Option<RawAdmissionData>, Error> {
    valid_intent(id)?;
    load_raw_with_pure_inputs(c, p, id, launch, hint, alternate, &mut None)
}

pub(super) fn load_raw_with_pure_inputs(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    launch: Option<&launch::CurrentLaunch>,
    hint: Option<&workflows::WorkflowInitialView>,
    alternate: Option<&workflows::WorkflowInitialView>,
    loan: &mut Option<expansion_publication::PureCompletionLoan>,
) -> Result<Option<RawAdmissionData>, Error> {
    valid_intent(id)?;
    load_complete_with(c, p, id, None, launch, hint, alternate, loan, finish_raw)
        .map(|loaded| loaded.map(|(admission, _, _)| admission))
}

/// Direct full-kernel read, like load_with_identity. Digest is unchanged raw
/// admission identity, not authority inferred from the returned representation.
pub(super) fn load_raw_with_identity(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
) -> Result<Option<(RawAdmissionData, String)>, Error> {
    valid_intent(id)?;
    load_complete_with(c, p, id, None, None, None, None, &mut None, finish_raw)
        .map(|loaded| loaded.map(|(admission, _, digest)| (admission, digest)))
}

fn finish_owned(
    bytes: Vec<u8>,
    source_limits: flow_model::Limits,
    _binding: Binding,
    body: Option<Value>,
) -> Result<read_operation::ReadValue, Error> {
    #[cfg(test)]
    finish_controls::note(&_binding, false);
    // Standalone native derivation already parsed this exact complete body.
    // Workflow hydration is an explicit legacy-only allocation. Encoded length
    // is NOT a certified pre-growth bound on its decoded ownership.
    let body = match body {
        Some(body) => body,
        None => json::parse(&bytes, source_limits).map_err(|_| Error("CORRUPT_STORE"))?,
    };
    Ok(read_operation::ReadValue::with_size_bound(
        body,
        bytes.len(),
    ))
}

fn finish_raw(
    bytes: Vec<u8>,
    source_limits: flow_model::Limits,
    binding: Binding,
    body: Option<Value>,
) -> Result<RawAdmissionData, Error> {
    #[cfg(test)]
    finish_controls::note(&binding, true);
    // Standalone still does all original native Value work. Do not retain a
    // shadow candidate tree, or parse/serialize to produce these original bytes.
    drop(body);
    RawAdmissionData::from_verified_read(bytes, source_limits, binding)
}

/// The sole native admission validation kernel. The private static finish
/// functions select representation only, after every original native gate.
fn load_complete_with<T>(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
    workflow: Option<&workflows::WorkflowInitialView>,
    launch: Option<&launch::CurrentLaunch>,
    initial_hint: Option<&workflows::WorkflowInitialView>,
    alternate: Option<&workflows::WorkflowInitialView>,
    loan: &mut Option<expansion_publication::PureCompletionLoan>,
    finish: impl FnOnce(Vec<u8>, flow_model::Limits, Binding, Option<Value>) -> Result<T, Error>,
) -> Result<Option<(T, read_operation::ReadValue, String)>, Error> {
    #[cfg(test)]
    read_operation::completed_owner_witness::admission(connection, id, false);
    #[cfg(test)]
    source_commands::mark_rejection_capacity_phase(connection, "capacity:admission_begin");
    let size: Option<(i64, i64)> = connection
        .query_row(
            "SELECT length(body),committed_sequence FROM runtime_admissions WHERE command_id=?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(db_error)?;
    let fact_sequence: Option<i64>=connection.query_row("SELECT sequence FROM facts WHERE entity_id=?1 AND kind='TASK_ADMITTED' ORDER BY sequence DESC LIMIT 1",[id],|r|r.get(0)).optional().map_err(db_error)?;
    let Some((length, sequence)) = size else {
        if fact_sequence.is_some() {
            return Err(Error("CORRUPT_STORE"));
        }
        return Ok(None);
    };
    if fact_sequence != Some(sequence) {
        return Err(Error("CORRUPT_STORE"));
    }
    let cap = profile.limits.bytes;
    let fact_size: i64 = connection
        .query_row(
            "SELECT length(canonical_body) FROM facts WHERE sequence=?1",
            [sequence],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    if length < 0 || fact_size < 0 || length as u64 > cap as u64 || fact_size as u64 > cap as u64 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let bytes: Vec<u8> = connection
        .query_row(
            "SELECT body FROM runtime_admissions WHERE command_id=?1",
            [id],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    let digest = identity::blob_digest(&bytes);
    let valid: bool=connection.query_row("SELECT ((a.state='ADMITTED' AND a.terminal_sequence IS NULL) OR (a.state='TERMINAL' AND a.terminal_sequence IS NOT NULL)) AND a.body_digest=?2 AND f.incarnation=w.incarnation AND f.owner_generation BETWEEN 1 AND w.generation AND f.sequence<=w.last_sequence AND i.operation='admit_task' AND i.request_digest=a.request_digest AND i.committed_sequence=f.sequence AND i.incarnation=f.incarnation FROM runtime_admissions a JOIN facts f ON f.sequence=a.committed_sequence JOIN intents i ON i.intent_id=a.command_id JOIN workspace_header w ON w.singleton=1 WHERE a.command_id=?1",params![id,digest],|r|r.get(0)).map_err(db_error)?;
    if !valid {
        return Err(Error("CORRUPT_STORE"));
    }
    // Projection visibility ends at an immutable completion, not at a mutually
    // consistent pair of mutable admission/projection end values. Avoid the
    // recursive full completion reader, which itself authenticates admission.
    let terminal_valid: bool = connection.query_row(
        "SELECT CASE WHEN a.state='ADMITTED' THEN a.terminal_sequence IS NULL AND NOT EXISTS(SELECT 1 FROM task_completions t WHERE t.command_id=a.command_id) AND NOT EXISTS(SELECT 1 FROM facts f WHERE f.entity_id=a.command_id AND f.kind='TASK_COMPLETED') ELSE (SELECT count(*) FROM facts f WHERE f.entity_id=a.command_id AND f.kind='TASK_COMPLETED')=1 AND EXISTS(SELECT 1 FROM task_completions t JOIN facts f ON f.sequence=t.committed_sequence JOIN facts start ON start.sequence=a.committed_sequence JOIN workspace_header w ON w.singleton=1 WHERE t.command_id=a.command_id AND t.committed_sequence=a.terminal_sequence AND f.kind='TASK_COMPLETED' AND f.entity_id=a.command_id AND f.incarnation=start.incarnation AND f.owner_generation BETWEEN start.owner_generation AND w.generation AND f.sequence>a.committed_sequence AND f.sequence<=w.last_sequence AND f.body_digest=t.body_digest AND f.canonical_body=t.body) END FROM runtime_admissions a WHERE a.command_id=?1",
        [id], |row| row.get(0),
    ).map_err(db_error)?;
    if !terminal_valid {
        return Err(Error("CORRUPT_STORE"));
    }
    json::inspect(&bytes, profile.limits).map_err(|_| Error("CORRUPT_STORE"))?;
    #[cfg(test)]
    source_commands::mark_rejection_capacity_phase(
        connection,
        "capacity:admission_bytes_digest_and_parse",
    );
    // Successful strict parsing implies that the original encoder cannot fail:
    // the same nodes/depth fit, structural integers are admitted, and canonical
    // escapes/punctuation never exceed their input encoding. All mismatches in
    // this pre-copy window already map to CORRUPT_STORE. Keep structural parsing
    // and its checkpoint above; do not hoist later context/binding schemas here.
    let compact_bytes = raw_prefix::compact_candidate(&bytes, profile, id, sequence, |work| {
        read_operation::step(connection, work)
    })?;
    let compact_digest = identity::blob_digest(&compact_bytes);
    let copies_match: bool = connection.query_row(
        "SELECT f.entity_id=?1 AND f.kind='TASK_ADMITTED' AND f.canonical_body=?3 AND f.body_digest=?4 AND i.receipt_body=?3 AND i.receipt_digest=?4 AND v.body=?3 AND v.body_digest=?4 AND v.tombstone=0 AND v.valid_to IS a.terminal_sequence FROM facts f JOIN intents i ON i.intent_id=f.entity_id JOIN runtime_admissions a ON a.command_id=f.entity_id JOIN read_projection_versions v ON v.entity_key=f.entity_id AND v.valid_from=f.sequence AND v.projection_name='metadata' AND v.projection_version='1' WHERE f.sequence=?2",
        params![id, sequence, compact_bytes, compact_digest], |row| row.get(0),
    ).optional().map_err(db_error)?.unwrap_or(false);
    if !copies_match {
        return Err(Error("CORRUPT_STORE"));
    }
    let covering: i64 = connection.query_row(
        "SELECT count(*) FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?1 AND valid_from<=?2 AND (valid_to IS NULL OR valid_to>?2)",
        params![id, sequence], |row| row.get(0),
    ).map_err(db_error)?;
    if covering != 1 {
        return Err(Error("CORRUPT_STORE"));
    }
    read_operation::step(connection, 1)?;
    drop(compact_bytes);
    let candidate = raw_binding::Candidate::read(&bytes, profile.limits)?;
    let digest_text = candidate.request_digest()?;
    let raw_encoding = RawCommandEncoding {
        candidate,
        digest: digest_text,
        limits: profile.limits,
    };
    #[cfg(test)]
    COMMAND_ENCODING_MINT_PROBE.with(|probe| {
        let (count, work) = probe.get();
        probe.set((count + 1, work + 1));
    });
    #[cfg(test)]
    source_commands::mark_rejection_capacity_phase(
        connection,
        "capacity:admission_decode_and_copies",
    );
    let binding = raw_encoding.candidate.binding()?;
    let channel_matches: bool = connection
        .query_row(
            "SELECT channel_id=?2 FROM runtime_admissions WHERE command_id=?1",
            params![id, binding.channel_id],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    if !channel_matches {
        return Err(Error("CORRUPT_STORE"));
    }
    binding
        .validate(profile.limits)
        .map_err(|_| Error("CORRUPT_STORE"))?;
    let generation = i64::try_from(binding.owner_generation).map_err(|_| Error("CORRUPT_STORE"))?;
    let owner = OwnerStamp {
        incarnation: binding.incarnation.clone(),
        generation,
    };
    let owner_text = generation.to_string();
    raw_encoding
        .candidate
        .verify_relations(&binding, &owner_text)?;
    raw_encoding.candidate.check_resources(profile)?;
    // Keep the native dependency guard local to this reload. Without it each
    // nested task/scope consumer can reload the same whole initial and rebuild
    // its dependency prefix after the previous consumer's guard has dropped.
    // This entry still performs a fresh complete current prefix/physical proof;
    // neither persisted admission nor its context is a proof from an earlier op.
    let construction_transaction = !connection.is_autocommit();
    let construction_changes = connection.total_changes();
    let construction_id = raw_encoding.candidate.construction_id()?;
    let construction = constructions::read(connection, profile, &construction_id)?
        .ok_or(Error("CONSTRUCTION_NOT_FOUND"))?;
    let mut hint_construction = None;
    let _cohort = if construction["definition"]["payload"]["keyed_expansions"]["format_version"]
        == 2
        && expansion_children::command_reserved(connection, id)?
    {
        let workflow_id = raw_encoding.candidate.workflow_id()?;
        workflow_id
            .as_deref()
            .map(|workflow_id| {
                // Only at the original workflow-consumption point, after all
                // preceding admission errors. Never lend an earlier prefix.
                let hint = if let Some(hint) = initial_hint {
                    read_operation::step(connection, workflow_id.len() + 1)?;
                    if hint["command"]["command_id"] == workflow_id
                        && hint.current_generation_initial(connection, profile)?
                    {
                        Some(hint)
                    } else {
                        None
                    }
                } else {
                    None
                };
                let workflow = workflow.or(hint);
                if let Some(initial) = workflow {
                    if initial["command"]["command_id"] != workflow_id
                        || initial.generation_readiness(connection, profile)?.is_none()
                    {
                        return Err(Error("CORRUPT_STORE"));
                    }
                    // Only the selected, freshly checked hint can supply this
                    // owner. Both native readers selected this same intent row;
                    // the explicit transaction holds its main snapshot from the
                    // fresh construction read through the immediate consumer.
                    // IDs alone are not authority: all original freshness,
                    // readiness and full dependency checks still execute.
                    if hint.is_some_and(|hint| std::ptr::eq(hint, initial)) {
                        hint_construction = initial.construction_ref().filter(|proof| {
                            construction_id.len() <= 256
                                && proof["intent_id"].as_str() == Some(construction_id.as_str())
                                && construction["intent_id"].as_str()
                                    == Some(construction_id.as_str())
                        });
                    }
                    let _bootstrap = read_operation::completion_bootstrap(connection, id)?;
                    expansion_publication::enter_initial_dependency_with_pure(
                        connection, profile, initial, alternate, loan,
                    )
                } else if let Some(initial) =
                    expansion_publication::contextual_initial(connection, profile, workflow_id)?
                {
                    let _bootstrap = read_operation::completion_bootstrap(connection, id)?;
                    expansion_publication::enter_initial_dependency_with_pure(
                        connection, profile, &initial, alternate, loan,
                    )
                } else {
                    let root = read_operation::operation_root(connection)?;
                    let _bootstrap = read_operation::completion_bootstrap(connection, id)?;
                    expansion_publication::load_workflow_context_with_construction(
                        connection,
                        profile,
                        &root,
                        workflow_id,
                        &construction,
                        construction_changes,
                        alternate,
                    )
                    .map(|(_, guard)| guard)
                }
            })
            .transpose()?
    } else {
        None
    };
    #[cfg(test)]
    read_operation::completed_owner_witness::admission(connection, id, true);
    let profile_owner = if _cohort.as_ref().is_some_and(|guard| guard.is_some()) {
        Some(
            read_operation::cohort_context(connection)?
                .ok_or(Error("CORRUPT_STORE"))?
                .profile_owner(connection)?,
        )
    } else {
        None
    };
    let profile = profile_owner.as_deref().unwrap_or(profile);
    // Recheck after the complete synchronous prefix. No native SQL writes or
    // transaction-ending/user callbacks occur in that interval. Rollback does
    // not undo total_changes. Misses retain the original independently read
    // owner, full comparison, error order and debit, without another query.
    let aligned_construction = hint_construction.filter(|_| {
        construction_transaction
            && !connection.is_autocommit()
            && connection.total_changes() == construction_changes
    });
    #[cfg(test)]
    let aligned_construction = construction_owner_control::select(aligned_construction);
    credential_reports::derive_with_raw_construction(
        connection,
        profile,
        &raw_encoding,
        aligned_construction.unwrap_or(&construction),
    )?;
    #[cfg(test)]
    source_commands::mark_rejection_capacity_phase(
        connection,
        "capacity:admission_binding_resources_credentials",
    );
    partition_domains::verify_raw_context(
        connection,
        profile,
        &owner,
        sequence,
        &raw_encoding,
        &binding,
    )
    .map_err(|_| Error("CORRUPT_STORE"))?;
    if raw_encoding.context_member("pending_context_bindings")? != Some(b"{}".as_slice()) {
        return Err(Error("CORRUPT_STORE"));
    }
    #[cfg(test)]
    source_commands::mark_rejection_capacity_phase(
        connection,
        "capacity:admission_partition_context",
    );
    workflows::verify_task_scope_with_raw_command(connection, profile, &raw_encoding, workflow)
        .map_err(|_| Error("CORRUPT_STORE"))?;
    cleanup::verify_historical_admission_with_selectors(
        connection,
        profile,
        task_command::TaskCommand::Canonical(&raw_encoding),
        json_read::JsonRead::Canonical {
            raw: raw_encoding.context_raw()?,
            limits: raw_encoding.source_limits(),
        },
        sequence,
    )
    .map_err(|_| Error("CORRUPT_STORE"))?;
    #[cfg(test)]
    source_commands::mark_rejection_capacity_phase(connection, "capacity:admission_workflow_scope");
    // Fixed range selection only, at the old whole-body parse point. All bytes
    // already passed complete canonical screening at these original limits.
    let root = json_read::JsonRead::Canonical {
        raw: &bytes,
        limits: raw_encoding.limits,
    };
    let (
        _,
        [
            launch_id,
            launch_digest,
            expiry,
            plan,
            run,
            attempt,
            segment,
        ],
    ) = root
        .members([
            "launch_intent_id",
            "launch_request_digest",
            "expiry_policy",
            "plan",
            "run",
            "attempt",
            "segment",
        ])
        .map_err(|_| Error("CORRUPT_STORE"))?;
    let matches: bool = connection
        .query_row(
            "SELECT incarnation=?2 AND owner_generation=?3 FROM facts WHERE sequence=?1",
            params![sequence, owner.incarnation, owner.generation],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    if !matches {
        return Err(Error("CORRUPT_STORE"));
    }
    let launch_id = launch_id
        .ok_or(Error("CORRUPT_STORE"))?
        .text(Error("CORRUPT_STORE"))?;
    let launch_digest = launch_digest
        .ok_or(Error("CORRUPT_STORE"))?
        .text(Error("CORRUPT_STORE"))?;
    if let Some(launch) = launch {
        launch.admission(connection, profile, &launch_id, &launch_digest, &owner)?;
    } else {
        launch::verify_admission_binding(connection, profile, &launch_id, &launch_digest, &owner)?;
    }
    #[cfg(test)]
    source_commands::mark_rejection_capacity_phase(connection, "capacity:admission_launch_binding");
    drop((launch_id, launch_digest));
    // Exact scope verification above authenticates the shared policy/Plan/Run,
    // including their stored bytes, domains and original workflow birth. Only
    // the attempt/segment belong to this admission. Standalone admissions still
    // authenticate their complete five-record bundle here.
    let standalone = raw_encoding
        .context_member("workflow_scope")?
        .ok_or(Error("CORRUPT_STORE"))?
        == b"null";
    let owned_records = if standalone {
        &[
            (expiry, "policy"),
            (plan, "plan"),
            (run, "run"),
            (attempt, "attempt"),
            (segment, "segment"),
        ][..]
    } else {
        &[(attempt, "attempt"), (segment, "segment")][..]
    };
    for &(record, domain) in owned_records {
        raw_record_bytes::verify(connection, profile, record, domain, sequence)?;
    }
    #[cfg(test)]
    source_commands::mark_rejection_capacity_phase(connection, "capacity:admission_record_bytes");
    let body = if standalone {
        // Preserve standalone parse, baseline lookup, Model errors and record
        // iteration at their original gates. Pass this one complete tree on.
        let body = json::parse(&bytes, raw_encoding.limits).map_err(|_| Error("CORRUPT_STORE"))?;
        let bundle = runtime_admission::records(
            &body["command"],
            &body["context"],
            &binding,
            admission_record(&body, "plan")["payload"]["baseline_acceptance_event"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
            profile,
        )
        .map_err(|_| Error("CORRUPT_STORE"))?;
        for (key, value) in bundle.as_object().ok_or(Error("CORRUPT_STORE"))? {
            if admission_record(&body, key) != value {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        Some(body)
    } else {
        raw_workflow_bundle::verify(profile, &raw_encoding, &binding, attempt, segment)?;
        None
    };
    #[cfg(test)]
    source_commands::mark_rejection_capacity_phase(
        connection,
        "capacity:admission_bundle_rederive",
    );
    // These are the original candidate's limits, NOT the shadowed current
    // profile-owner limits. All borrowed JsonRead selections have their last
    // use above; NLL ends those borrows. Drop the raw command before moving the
    // original buffer. Keep dependency/profile owners alive through finish.
    let source_limits = raw_encoding.source_limits();
    drop(raw_encoding);
    Ok(Some((
        finish(bytes, source_limits, binding, body)?,
        construction,
        digest,
    )))
}

impl Store<'_> {
    pub fn admit_construction_task(
        &mut self,
        expected: &OwnerStamp,
        spec: AdmissionSpec<'_>,
    ) -> Result<AdmittedTask, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.admit_construction_task_inner(expected, spec);
        operation.finish(&self.connection, result)
    }

    fn admit_construction_task_inner(
        &mut self,
        expected: &OwnerStamp,
        spec: AdmissionSpec<'_>,
    ) -> Result<AdmittedTask, Error> {
        read_operation::bind_root(&self.connection, self.profile, &self.root)?;
        self._owner.verify(&self.root)?;
        if expected != &self.stamp || stamp(&self.connection)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        task_context::validate_run_intent(spec.command, self.profile.limits)?;
        // Share only the actual immutable whole-profile owner of THIS admission
        // operation. Capture compares every offered field and binds Root/SQL
        // scope. This carries no review, readiness or execution permission from
        // the already finished public review. All native walks still execute.
        let _cohort = spec.command["arguments"]["workflow_id"]
            .as_str()
            .map(|workflow| {
                expansion_publication::load_workflow_context(
                    &self.connection,
                    self.profile,
                    &self.root,
                    workflow,
                )
                .map(|(_, scope)| scope)
            })
            .transpose()?;
        let profile_owner = if _cohort.as_ref().is_some_and(|scope| scope.is_some()) {
            Some(
                read_operation::cohort_context(&self.connection)?
                    .ok_or(Error("CORRUPT_STORE"))?
                    .profile_owner(&self.connection)?,
            )
        } else {
            None
        };
        let profile = profile_owner.as_deref().unwrap_or(self.profile);
        let id = spec.command["command_id"]
            .as_str()
            .ok_or(Error("INVALID_COMMAND_INTENT"))?;
        workflow_cancellations::reject(&self.connection, id)?;
        workflow_branches::reject(&self.connection, profile, id)?;
        expansion_publication::reject_reserved(&self.connection, profile, id)?;
        let request_digest = identity::blob_digest(&canonical(spec.command, profile)?);
        if let Some(prior) = load(&self.connection, profile, id)? {
            if prior["request_digest"] != request_digest {
                return Err(Error("INTENT_COLLISION"));
            }
            if task_completions::read(&self.connection, profile, id)?.is_some() {
                return Err(Error("TASK_ALREADY_COMPLETED"));
            }
            let owner_text = self.stamp.generation.to_string();
            if prior["incarnation"] != self.stamp.incarnation
                || prior["owner_generation"].as_str() != Some(owner_text.as_str())
            {
                return Err(Error("STALE_OWNER"));
            }
            return Ok(AdmittedTask {
                body: owned_admission(&self.connection, profile, prior)?,
            });
        }
        let occupied: bool = self
            .connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM runtime_admissions WHERE state='ADMITTED')",
                [],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        if occupied && spec.command["arguments"].get("workflow_id").is_none() {
            return Err(Error("RESOURCE_BUSY"));
        }
        if spec.command["arguments"].get("workflow_id").is_none() {
            ensure_free(&self.connection, self.profile)?;
        }
        file_outputs::ensure_free(&self.connection, profile)?;
        if spec.selection.profile_id != self.profile.profile_id {
            return Err(Error("PROFILE_CONFLICT"));
        }
        spec.binding.validate(self.profile.limits)?;
        let binding = binding_value(spec.binding);
        let (mut context, history) = self.review_construction_task_with_history(
            expected,
            spec.command,
            spec.selection.interpreter_identity,
            spec.selection.interpreter_digest,
            spec.selection.abi,
            Some(&binding),
            profile,
        )?;
        for (index, error) in [
            (0, "EXECUTION_POLICY_NOT_AUTHORIZED"),
            (1, "CAPTURE_POLICY_NOT_AUTHORIZED"),
        ] {
            if context["policy_checks"][index]["status"] != "POLICY_PREREQUISITES_MATCHED" {
                return Err(Error(error));
            }
        }
        let reused_channel: bool = self
            .connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM runtime_admissions WHERE channel_id=?1)",
                [&spec.binding.channel_id],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        if reused_channel {
            return Err(Error("CHANNEL_BINDING_COLLISION"));
        }
        if spec.binding.incarnation != self.stamp.incarnation
            || spec.binding.owner_generation != self.stamp.generation as u64
            || context["task_path"] != spec.binding.task_path
        {
            return Err(Error("CHANNEL_BINDING_MISMATCH"));
        }
        // The private review resolved inputs once at its verified cut with this
        // exact binding. No write occurs between review and this admission.
        let review_cut = context["read_cut"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        if context["runtime_context"].is_null() {
            return Err(Error("CORRUPT_STORE"));
        }
        context["pending_context_bindings"] = object!({});
        valid_intent(spec.launch_intent_id)?;
        workflows::check_namespace(&self.connection, spec.launch_intent_id, None)?;
        if spec.launch_intent_id == id {
            return Err(Error("INTENT_COLLISION"));
        }
        let spawn = spec.spawn_request;
        let file_limit = flow_model::task_output::file_limit(
            &context["declared_outputs"],
            &context["resources"],
        )?;
        let file_task = file_limit.is_some();
        let mut spawn_fields = vec!["argv", "cwd", "environment", "bootstrap"];
        if file_task {
            spawn_fields.push("file_size_limit_bytes");
            if spawn["file_size_limit_bytes"].as_str()
                != file_limit.map(|limit| limit.to_string()).as_deref()
                || flow_model::process_limits::file_size_limit(spawn)?.is_none_or(|n| {
                    n == 0 || n > self.profile.limit("staging_bytes").unwrap_or(0) as u64
                })
                || spawn["bootstrap"]["output_stages"] != self.task_stage_paths(&context)?
            {
                return Err(Error("ADMISSION_SPAWN_MISMATCH"));
            }
        }
        exact_fields(
            spawn.as_object().ok_or(Error("INVALID_SPAWN_REQUEST"))?,
            &spawn_fields,
        )?;
        let mut bootstrap_fields = vec![
            "interpreter_digest",
            "source_digest",
            "binding",
            "profile_id",
        ];
        if file_task {
            bootstrap_fields.push("output_stages");
        }
        if spawn["bootstrap"].get("task_mode").is_some() {
            if spawn["bootstrap"]["task_mode"] != "LITERAL_FRESH_V1" {
                return Err(Error("INVALID_SPAWN_REQUEST"));
            }
            bootstrap_fields.push("task_mode");
        }
        exact_fields(
            spawn["bootstrap"]
                .as_object()
                .ok_or(Error("INVALID_SPAWN_REQUEST"))?,
            &bootstrap_fields,
        )?;
        let binding = binding_value(spec.binding);
        if spawn["bootstrap"]["binding"] != binding
            || spawn["bootstrap"]["profile_id"] != self.profile.profile_id
            || spawn["bootstrap"]["interpreter_digest"] != spec.selection.interpreter_digest
            || spawn["environment"] != object!({})
        {
            return Err(Error("ADMISSION_SPAWN_MISMATCH"));
        }
        let argv = spawn["argv"]
            .as_array()
            .ok_or(Error("INVALID_SPAWN_REQUEST"))?;
        if argv
            .first()
            .and_then(Value::as_str)
            .is_none_or(|s| !Path::new(s).is_absolute() || s.contains('\0'))
            || spawn["cwd"]
                .as_str()
                .is_none_or(|s| !Path::new(s).is_absolute() || s.contains('\0'))
        {
            return Err(Error("INVALID_SPAWN_REQUEST"));
        }
        if spawn["cwd"] != context["execution_cwd"] {
            return Err(Error("ADMISSION_SPAWN_MISMATCH"));
        }
        if argv.len() != 5 || argv[1] != "-I" || argv[2] != "-S" || argv[3] != "-c" {
            return Err(Error("INVALID_SPAWN_REQUEST"));
        }
        let bootstrap = argv[4].as_str().ok_or(Error("INVALID_SPAWN_REQUEST"))?;
        let environment = context_records::read(
            &self.connection,
            self.profile,
            &self.stamp,
            review_cut,
            context["environment_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
            context_records::Kind::Environment,
        )?;
        let expected = environment["payload"]["dependency_files"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
            .iter()
            .find(|file| file["path"] == "builtin:rustflow_worker/bootstrap.py")
            .ok_or(Error("INVALID_SPAWN_REQUEST"))?;
        if bootstrap != "@rustflow:python-worker/1"
            || expected["role"] != "TRUSTED_BOOTSTRAP"
            || spawn["bootstrap"]["source_digest"] != expected["digest"]
        {
            return Err(Error("INVALID_SPAWN_REQUEST"));
        }
        let launch_digest = identity::blob_digest(&canonical(spawn, self.profile)?);
        constructions::check_namespace(&self.connection, spec.launch_intent_id, &launch_digest)?;
        if lookup(
            &self.connection,
            spec.launch_intent_id,
            &launch_digest,
            self.profile,
        )?
        .is_some()
        {
            return Err(Error("INTENT_COLLISION"));
        }
        source_capture::check_intent(
            &self.connection,
            spec.launch_intent_id,
            &launch_digest,
            self.profile,
        )?;
        ensure_workflow_capacity(
            &self.connection,
            profile,
            &self.stamp,
            spec.command,
            &context,
            history.as_ref(),
        )?;
        let state_before = state(&self.connection)?;
        let baseline = state_before["head_acceptance"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let bundle = runtime_admission::records(
            spec.command,
            &context,
            spec.binding,
            baseline,
            self.profile,
        )?;
        let execution_deadline = invocation_budgets::task_deadline_consuming_history(
            self,
            spec.command,
            &context,
            profile,
            history,
        )?;
        admit_write(&self.root, &self.connection, self.profile)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if stamp(&tx)? != self.stamp || state(&tx)? != state_before {
            return Err(Error("STALE_TASK_CONTEXT"));
        }
        let cut = context["read_cut"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        if state_before["last_sequence"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            != Some(cut)
        {
            return Err(Error("STALE_TASK_CONTEXT"));
        }
        let next = cut.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        let launch_sequence = next.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        let mut body = object!({"intent_id":id,"command_id":id,"request_digest":request_digest,"command":spec.command,"context":context,
            "binding":binding,"resources":context["resources"],"launch_intent_id":spec.launch_intent_id,"launch_request_digest":launch_digest,
            "bootstrap_digest":spawn["bootstrap"]["source_digest"],"state":"ADMITTED","resource_reservation_committed":true,
            "gate_released":false,"execution_authorized":false,"profile_id":self.profile.profile_id,"incarnation":self.stamp.incarnation,
            "owner_generation":self.stamp.generation.to_string(),"committed_sequence":next.to_string()});
        for (field, value) in bundle.as_object().ok_or(Error("INVALID_RECORD"))? {
            body[field] = value.clone();
        }
        let mut launch_body = object!({"launch_id":spec.launch_intent_id,"admission_command_id":id,"state":"INTENT","request_digest":launch_digest,
            "profile_id":self.profile.profile_id,"incarnation":self.stamp.incarnation,"owner_generation":self.stamp.generation.to_string()});
        if source_invocations::enabled(&tx, self.profile)? {
            launch_body["source_invocation_origin"] = source_invocations::child_origin(
                &tx,
                self.profile,
                spec.launch_intent_id,
                "launch",
            )?;
        }
        let mut compact = stored_admission(&body)?;
        let body_bytes = write_canonical(&compact, self.profile)?;
        compact_scope(&tx, &mut compact)?;
        let compact_bytes = write_canonical(&compact, self.profile)?;
        let launch_bytes = write_canonical(&launch_body, self.profile)?;
        let mut total = compact_bytes
            .len()
            .checked_mul(3)
            .and_then(|n| n.checked_add(body_bytes.len()))
            .and_then(|n| n.checked_add(launch_bytes.len().checked_mul(3)?))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        for field in ["expiry_policy", "plan", "run", "attempt", "segment"] {
            // Shared workflow policy/plan/run records are verified/reused, not
            // written again. Charge only actual new record payload writes;
            // The full read row and three compact immutable copies are charged.
            let exists: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM records WHERE record_id=?1)",
                    [body[field]["record_id"]
                        .as_str()
                        .ok_or(Error("INVALID_RECORD"))?],
                    |row| row.get(0),
                )
                .map_err(db_error)?;
            if !exists {
                total = total
                    .checked_add(canonical(&body[field]["payload"], self.profile)?.len())
                    .ok_or(Error("RESOURCE_LIMIT"))?;
            }
        }
        let mut workspace = state_before;
        let old_count = workspace["record_count"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        workspace["record_count"] = old_count
            .checked_add(5)
            .ok_or(Error("RESOURCE_LIMIT"))?
            .to_string()
            .into();
        workspace["last_sequence"] = launch_sequence.to_string().into();
        total = total
            .checked_add(canonical(&workspace, self.profile)?.len())
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if total > self.profile.limit("transaction_batch_bytes")? {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut added = 0i64;
        for (field, domain) in [
            ("expiry_policy", "policy"),
            ("plan", "plan"),
            ("run", "run"),
            ("attempt", "attempt"),
            ("segment", "segment"),
        ] {
            let record = &body[field];
            let inserted = insert_record(
                &tx,
                record["record_id"]
                    .as_str()
                    .ok_or(Error("INVALID_RECORD"))?,
                domain,
                &record["payload"],
                next,
                self.profile,
            )?;
            if !inserted
                && (context["workflow_scope"].is_null()
                    || !["expiry_policy", "plan", "run"].contains(&field))
            {
                return Err(Error("IDENTITY_COLLISION"));
            }
            added += i64::from(inserted);
        }
        workspace["record_count"] = old_count
            .checked_add(added)
            .ok_or(Error("RESOURCE_LIMIT"))?
            .to_string()
            .into();
        fact(
            &tx,
            next,
            &self.stamp,
            id,
            "TASK_ADMITTED",
            &compact,
            self.profile,
        )?;
        fact(
            &tx,
            launch_sequence,
            &self.stamp,
            spec.launch_intent_id,
            "LAUNCH_TRANSITION",
            &launch_body,
            self.profile,
        )?;
        receipt(
            &tx,
            Intent {
                id,
                operation: "admit_task",
                request_digest: &request_digest,
            },
            &self.stamp.incarnation,
            next,
            &compact,
            self.profile,
        )?;
        tx.execute(
            "INSERT INTO runtime_admissions VALUES(?1,?2,'ADMITTED',?3,?4,?5,NULL,?6)",
            params![
                id,
                request_digest,
                body_bytes,
                identity::blob_digest(&body_bytes),
                next,
                spec.binding.channel_id
            ],
        )
        .map_err(db_error)?;
        tx.execute(
            "INSERT INTO launches VALUES(?1,?1,?2,?3,?4,'INTENT',?5,?6,?7)",
            params![
                spec.launch_intent_id,
                launch_digest,
                self.stamp.incarnation,
                self.stamp.generation,
                launch_bytes,
                identity::blob_digest(&launch_bytes),
                launch_sequence
            ],
        )
        .map_err(db_error)?;
        tx.execute("UPDATE workspace_header SET record_count=record_count+?2,last_sequence=?1 WHERE singleton=1",params![launch_sequence,added]).map_err(db_error)?;
        projection(&tx, id, next, &compact, self.profile)?;
        projection(
            &tx,
            spec.launch_intent_id,
            launch_sequence,
            &launch_body,
            self.profile,
        )?;
        projection(&tx, "workspace", launch_sequence, &workspace, self.profile)?;
        if let Some(deadline) = execution_deadline {
            read_operation::native_phase(&tx, || deadline.check())?;
        }
        read_operation::commit_handoff(&tx)?;
        tx.commit().map_err(db_error)?;
        self.root.validate_database_files()?;
        Ok(AdmittedTask { body })
    }
}

#[cfg(test)]
#[path = "runtime_admission_compact_tests.rs"]
mod compact_tests;
