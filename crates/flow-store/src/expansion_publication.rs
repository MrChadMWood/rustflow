//! Fenced immutable expansion seals. Reservation of template command slots is
//! not mapped child admission, active resource ownership or launch permission.
use super::*;
use flow_model::expansion_seal::{WorkflowExpansionContract, WorkflowExpansionRecord};
use std::collections::BTreeMap;

/// Operation-local validated data, never allocation or execution authority.
enum SealCandidate<'a> {
    Owned(flow_model::expansion_template::ValidatedTaskCandidate),
    View(flow_model::expansion_template::ValidatedTaskCandidateView<'a>),
}

impl SealCandidate<'_> {
    fn canonical_key(&self) -> &[u8] {
        match self {
            Self::Owned(candidate) => candidate.canonical_key(),
            Self::View(candidate) => candidate.canonical_key(),
        }
    }
    fn canonical_len(&self) -> usize {
        match self {
            Self::Owned(candidate) => candidate.canonical_bytes().len(),
            Self::View(candidate) => candidate.canonical_len(),
        }
    }
    fn visit_canonical_bytes(
        &self,
        visit: impl FnMut(&[u8]) -> Result<(), Error>,
    ) -> Result<(), Error> {
        match self {
            Self::Owned(candidate) => {
                let mut visit = visit;
                visit(candidate.canonical_bytes())
            }
            Self::View(candidate) => candidate.visit_canonical_bytes(visit),
        }
    }
    #[cfg(not(test))]
    fn equals_canonical(&self, bytes: &[u8]) -> bool {
        match self {
            Self::Owned(candidate) => candidate.canonical_bytes() == bytes,
            Self::View(candidate) => candidate.equals_canonical(bytes),
        }
    }
    #[cfg(test)]
    fn equals_canonical(&self, bytes: &[u8]) -> bool {
        let (lane, equal) = match self {
            Self::Owned(candidate) => (0, candidate.canonical_bytes() == bytes),
            Self::View(candidate) => (1, candidate.equals_canonical(bytes)),
        };
        RAW_CANDIDATE_COMPARISONS.with(|counter| {
            let mut counts = counter.get();
            counts[lane][usize::from(!equal)] += 1;
            counter.set(counts);
        });
        equal
    }
    fn owned(&self) -> Result<&flow_model::expansion_template::ValidatedTaskCandidate, Error> {
        match self {
            Self::Owned(candidate) => Ok(candidate),
            Self::View(_) => Err(Error("CORRUPT_STORE")),
        }
    }
    fn task(&self) -> Result<&Value, Error> {
        Ok(self.owned()?.task())
    }
    fn materialize_task(&self, c: &Connection) -> Result<Value, Error> {
        match self {
            Self::Owned(candidate) => Ok(candidate.task().clone()),
            Self::View(candidate) => {
                candidate.materialize_task(&mut |n| read_operation::step(c, n))
            }
        }
    }
}

#[cfg(test)]
thread_local! {
    static OWNED_SEAL_CANDIDATES: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static DIGEST_LOAN_HITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    // Actual equality outcomes: [owned, view] x [equal, unequal].
    static RAW_CANDIDATE_COMPARISONS: std::cell::Cell<[[usize; 2]; 2]> = const { std::cell::Cell::new([[0; 2]; 2]) };
}

#[cfg(test)]
pub(super) fn take_raw_candidate_comparisons() -> [[usize; 2]; 2] {
    RAW_CANDIDATE_COMPARISONS.with(std::cell::Cell::take)
}

#[cfg(test)]
pub(super) fn take_digest_loan_hits() -> usize {
    DIGEST_LOAN_HITS.with(std::cell::Cell::take)
}

#[cfg(test)]
pub(super) fn with_owned_seal_candidates<T>(read: impl FnOnce() -> T) -> T {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            OWNED_SEAL_CANDIDATES.set(self.0);
        }
    }
    let _restore = Restore(OWNED_SEAL_CANDIDATES.replace(true));
    read()
}

#[path = "expansion_cohort_publication.rs"]
mod cohorts;

#[cfg(test)]
pub(super) fn with_owned_template_members<T>(read: impl FnOnce() -> T) -> T {
    cohorts::with_owned_template_members(read)
}
pub(super) use cohorts::CohortContext;
pub(super) use cohorts::CohortInputs;
pub(super) use cohorts::checked_allocation_static;
pub(super) use cohorts::contextual_allocation;
pub(super) use cohorts::contextual_construction;
pub(super) use cohorts::contextual_initial;
pub(super) use cohorts::contextual_membership;
pub(super) use cohorts::enter_initial_dependency;
pub(super) use cohorts::enter_workflow as enter_cohort_workflow;
pub(super) use cohorts::generation_closure;
pub(super) use cohorts::historical_completion_bootstrap;
pub(super) use cohorts::load_workflow_context;
pub(super) use cohorts::load_workflow_context_with_construction;
#[cfg(test)]
pub(super) use cohorts::take_membership_gate_probe;
#[cfg(test)]
pub(super) use cohorts::with_copied_binding_prefixes;
pub(super) use cohorts::with_history_dependencies;
#[cfg(test)]
pub(super) use cohorts::with_inventory_profile_comparison;
pub(super) use cohorts::{
    PureCompletionLoan, enter_initial_dependency_capture, enter_initial_dependency_with_pure,
};

pub(super) fn verify_cohort_role(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    intent: &str,
    payload: &Value,
) -> Result<(), Error> {
    let bytes = canonical(payload, p)?;
    read_operation::step(
        c,
        bytes.len().checked_mul(5).ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    let contract =
        read_operation::native_phase(c, || WorkflowExpansionContract::parse(payload, p.limits))?;
    cohorts::Namespace::for_contract(c, p, initial, &contract, intent).map(|_| ())
}

pub(super) fn validate_foreign_family_child(
    c: &Connection,
    p: &OperationalProfile,
    workflow: &str,
    child: &Value,
) -> Result<(), Error> {
    let context = cohorts::context(c, p, workflow)?.ok_or(Error("UNSUPPORTED_STORE_CONTRACT"))?;
    context.validate_foreign_child(c, child)
}

/// Content admission is not candidate/publication authority: the native writer
/// and complete prefix reader additionally reprove producer evidence, every
/// applicable cohort and all allocations before returning a candidate.
fn require_native_seal(
    c: &Connection,
    p: &OperationalProfile,
    record: &WorkflowExpansionRecord,
    supplied: Option<&WorkflowInitialView>,
    supplied_contract: Option<&WorkflowExpansionContract>,
    alternate: Option<&WorkflowInitialView>,
) -> Result<Option<WorkflowInitialView>, Error> {
    if record.version() == flow_model::expansion_seal::WorkflowExpansionVersion::CompleteBatchV1 {
        return Ok(None);
    }
    if !expansion_families::capability(c, p, crate::storage_format::DECLARED_EXPANSION_GENERATIONS)?
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    let payload = &record.record()["payload"];
    let workflow = payload["workflow"]["workflow_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let loaded;
    let initial = if let Some(initial) =
        supplied.filter(|initial| initial["command"]["command_id"] == workflow)
    {
        initial
    } else if let Some(initial) =
        alternate.filter(|initial| initial["command"]["command_id"] == workflow)
        && initial.current_generation_initial(c, p)?
    {
        initial
    } else {
        loaded =
            workflows::initial_with_native_construction(c, p, workflow, supplied.or(alternate))?
                .ok_or(Error("WORKFLOW_NOT_FOUND"))?;
        &loaded
    };
    invocation_budgets::require_generation_policy(
        p,
        &initial["command"],
        initial.get("invocation_budget"),
    )?;
    let parsed_contract;
    let contract = if let Some(contract) = supplied_contract {
        contract
    } else {
        parsed_contract = WorkflowExpansionContract::parse(payload, p.limits)?;
        &parsed_contract
    };
    let index = contract.generation().ok_or(Error("CORRUPT_STORE"))?.index();
    let intent = initial["declared_expansions"]["cohorts"]
        .as_array()
        .and_then(|cohorts| {
            usize::try_from(index)
                .ok()
                .and_then(|index| cohorts.get(index))
        })
        .and_then(|cohort| cohort["seal_intent"].as_str())
        .ok_or(Error("DECLARED_EXPANSION_BATCH_MISMATCH"))?;
    cohorts::Namespace::for_contract(c, p, initial, contract, intent)?;
    Ok(Some(initial.clone()))
}

const OPERATION: &str = "seal_workflow_keyed_expansions";
const KIND: &str = "WORKFLOW_KEYED_EXPANSION_SEALED";
const SLOT_OPERATION: &str = "reserve_workflow_expansion_template";
const SLOT_KIND: &str = "WORKFLOW_EXPANSION_TEMPLATE_RESERVED";
const BINDING_KIND: &str = "WORKFLOW_EXPANSION_BOUND";
const BINDING_PROJECTION: &str = "workflow-expansion";

/// Private native proof selected during complete seal verification. No prefix
/// candidate escapes if any later row, dependency, slot or binding is invalid.
pub(super) struct VerifiedExpansionChild {
    pub(super) seal: Value,
    pub(super) task: Value,
    pub(super) row: Value,
    pub(super) context: Option<std::sync::Arc<CohortContext>>,
}
impl VerifiedExpansionChild {
    pub(super) fn enter_context(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        root: &Root,
    ) -> Result<Option<read_operation::CohortContextGuard>, Error> {
        self.context
            .as_ref()
            .map(|context| context.enter_verified(c, p, root))
            .transpose()
    }
}

pub(super) fn verified_child(
    c: &Connection,
    p: &OperationalProfile,
    root: &Root,
    intent: &str,
    template: &str,
    ordinal: u64,
) -> Result<VerifiedExpansionChild, Error> {
    verified_child_with_initial(c, p, root, intent, template, ordinal, None)
}

pub(super) fn verified_child_with_initial(
    c: &Connection,
    p: &OperationalProfile,
    root: &Root,
    intent: &str,
    template: &str,
    ordinal: u64,
    initial: Option<&WorkflowInitialView>,
) -> Result<VerifiedExpansionChild, Error> {
    if let Some(initial) = initial
        && initial.generation_readiness(c, p)?.is_none()
    {
        return Err(Error("CORRUPT_STORE"));
    }
    read_operation::bind_root(c, p, root)?;
    let mut selected = None;
    let (receipt, _) =
        receipt(c, p, intent, OPERATION, KIND)?.ok_or(Error("EXPANSION_SEAL_NOT_FOUND"))?;
    if let Some(initial) = initial {
        // The complete native prefix below authenticates this exact seal and
        // receipt as part of its binding inventory. Do not first parse/authenticate
        // the selected seal separately merely to rediscover this supplied owner.
        let workflow = initial["command"]["command_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        if let Some(context) = cohorts::context(c, p, workflow)? {
            let held =
                cohorts::contextual_initial(c, p, workflow)?.ok_or(Error("CORRUPT_STORE"))?;
            if !held.same_native_initial(c, initial)? {
                return Err(Error("CORRUPT_STORE"));
            }
            return context.child(c, p, intent, template, ordinal);
        }
        return cohorts::verified_child_from_prefix(
            c,
            p,
            root,
            initial,
            (
                receipt["record_id"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
                template,
                ordinal,
            ),
            intent,
        );
    }
    let (record, _, admitted_initial) = seal_record_handoff(
        c,
        p,
        receipt["record_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
        initial,
    )?;
    let workflow = record["payload"]["workflow"]["workflow_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    if record["payload"]["format_version"] == 2 {
        if let Some(context) = cohorts::context(c, p, workflow)? {
            return context.child(c, p, intent, template, ordinal);
        }
        let initial = if let Some(initial) = admitted_initial {
            initial
        } else {
            workflows::initial(c, p, workflow)?.ok_or(Error("CORRUPT_STORE"))?
        };
        return cohorts::verified_child_from_prefix(
            c,
            p,
            root,
            &initial,
            (
                record["record_id"].as_str().ok_or(Error("CORRUPT_STORE"))?,
                template,
                ordinal,
            ),
            intent,
        );
    }
    let binding = bound_seal(c, p, workflow)?.ok_or(Error("CORRUPT_STORE"))?;
    let mut retained = retained_children(c, p, &binding)?;
    let mut checked = Vec::new();
    let seal = SealReader {
        connection: c,
        profile: p,
        root,
        cut: None,
    }
    .read_observed(intent, None, &mut |path, index, candidate, row| {
        if let Some(child) = retained.remove(&(path.to_owned(), index)) {
            verify_retained_child(
                c,
                &binding.record,
                &child,
                path,
                index,
                candidate.owned()?,
                row,
            )?;
            checked.push(child);
        }
        if path == template && index == ordinal {
            read_operation::step(
                c,
                candidate
                    .canonical_len()
                    .checked_add(canonical(row, p)?.len())
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            selected = Some((candidate.materialize_task(c)?, row.clone()));
        }
        Ok(())
    })?
    .ok_or(Error("EXPANSION_SEAL_NOT_FOUND"))?;
    if seal["record"] != *binding.record || !retained.is_empty() {
        return Err(Error("CORRUPT_STORE"));
    }
    let (task, row) = selected.ok_or(Error("EXPANSION_CHILD_NOT_FOUND"))?;
    // Publish only after complete producer, row, binding and slot verification.
    for child in checked {
        expansion_children::remember_verified_candidate(c, &child)?;
    }
    Ok(VerifiedExpansionChild {
        seal,
        task,
        row,
        context: None,
    })
}

fn require(root: &Root, p: &OperationalProfile) -> Result<(), Error> {
    let header = header(root, p)?.ok_or(Error("CORRUPT_STORE"))?;
    if header["record_contracts"]["required_contracts"].get(crate::storage_format::EXPANSION_SEAL)
        != Some(&object!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}
fn request(id: &str, p: &OperationalProfile) -> Result<String, Error> {
    context_request_digest(OPERATION, id, p)
}

fn other_seal(
    c: &Connection,
    p: &OperationalProfile,
    workflow: &str,
    id: &str,
) -> Result<bool, Error> {
    Ok(bound_seal(c, p, workflow)?.is_some_and(|binding| binding.record["record_id"] != id))
}

struct BoundSeal {
    record: read_operation::ReadValue,
    birth: i64,
    sequence: i64,
}

fn retained_children(
    c: &Connection,
    p: &OperationalProfile,
    binding: &BoundSeal,
) -> Result<std::collections::BTreeMap<(String, u64), read_operation::ReadValue>, Error> {
    let workflow = binding.record["payload"]["workflow"]["workflow_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let mut retained = std::collections::BTreeMap::new();
    for id in expansion_children::member_commands(c, p, workflow)? {
        let child = expansion_children::read_child(c, p, &id)?.ok_or(Error("CORRUPT_STORE"))?;
        let template = child["child"]["template_path"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let ordinal = flow_model::worker::unsigned(
            child["child"]["ordinal"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
        )?;
        let sequence = child["committed_sequence"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        if sequence <= binding.sequence
            || child["child"]["seal_id"] != binding.record["record_id"]
            || child["incarnation"] != binding.record["payload"]["workflow"]["incarnation"]
            || child["child"]["owner_generation"]
                != binding.record["payload"]["workflow"]["owner_generation"]
        {
            return Err(Error("CORRUPT_STORE"));
        }
        read_operation::step(c, template.len() + 1)?;
        if retained
            .insert((template.to_owned(), ordinal), child)
            .is_some()
        {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    Ok(retained)
}

fn verify_retained_child(
    c: &Connection,
    seal: &Value,
    child: &read_operation::ReadValue,
    path: &str,
    index: u64,
    candidate: &flow_model::expansion_template::ValidatedTaskCandidate,
    row: &Value,
) -> Result<(), Error> {
    read_operation::step(c, child.encoded_bytes()?)?;
    let id = child["child"]["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let identity = &child["child"];
    exact_fields(
        identity.as_object().ok_or(Error("CORRUPT_STORE"))?,
        &[
            "workflow_id",
            "seal_id",
            "template_path",
            "ordinal",
            "row",
            "task",
            "command_id",
            "incarnation",
            "owner_generation",
        ],
    )?;
    // Compare every field without allocating/cloning another complete task and
    // row merely to build the right-hand side of one JSON equality operation.
    if identity["workflow_id"] != seal["payload"]["workflow"]["workflow_id"]
        || identity["seal_id"] != seal["record_id"]
        || identity["template_path"] != path
        || !exact_unsigned_decimal(identity.get("ordinal"), index)
        || identity["row"] != *row
        || identity["task"] != *candidate.task()
        || identity["command_id"] != id
        || identity["incarnation"] != seal["payload"]["workflow"]["incarnation"]
        || identity["owner_generation"] != seal["payload"]["workflow"]["owner_generation"]
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

pub(super) fn child_binding(
    c: &Connection,
    p: &OperationalProfile,
    workflow: &str,
    id: &str,
) -> Result<(read_operation::ReadValue, i64), Error> {
    let _scope = cohorts::enter_dependency(c, p, workflow)?;
    if let Some(context) = cohorts::context(c, p, workflow)? {
        let binding = context
            .binding_for_id(c, id)?
            .ok_or(Error("CORRUPT_STORE"))?;
        return Ok((binding.record, binding.sequence));
    }
    let binding = bound_seal(c, p, workflow)?.ok_or(Error("CORRUPT_STORE"))?;
    if binding.record["record_id"] != id {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok((binding.record, binding.sequence))
}

pub(super) fn recovery_seal(
    c: &Connection,
    p: &OperationalProfile,
    workflow: &str,
) -> Result<read_operation::ReadValue, Error> {
    Ok(bound_seal(c, p, workflow)?
        .ok_or(Error("EXPANSION_SEAL_NOT_FOUND"))?
        .record)
}

pub(super) struct TemplateBinding {
    pub(super) record: read_operation::ReadValue,
    member: TemplateMember,
    pub(super) sequence: i64,
}

enum TemplateMember {
    Owned(Value),
    RecordMember(usize),
}

impl TemplateBinding {
    pub(super) fn owned(record: read_operation::ReadValue, member: Value, sequence: i64) -> Self {
        Self {
            record,
            member: TemplateMember::Owned(member),
            sequence,
        }
    }

    /// Data only. The native cohort caller has already admitted the complete
    /// immutable record under its exact operation profile, including this member.
    pub(super) fn record_member(
        record: read_operation::ReadValue,
        index: usize,
        sequence: i64,
    ) -> Result<Self, Error> {
        let binding = Self {
            record,
            member: TemplateMember::RecordMember(index),
            sequence,
        };
        binding.member()?;
        Ok(binding)
    }

    pub(super) fn member(&self) -> Result<&Value, Error> {
        match &self.member {
            TemplateMember::Owned(member) => Ok(member),
            TemplateMember::RecordMember(index) => self
                .record
                .get("payload")
                .and_then(|payload| payload.get("templates"))
                .and_then(Value::as_array)
                .and_then(|members| members.get(*index))
                .ok_or(Error("CORRUPT_STORE")),
        }
    }
}

pub(super) struct TemplatePublication {
    pub(super) intent: String,
    pub(super) seal_id: String,
    pub(super) count: u64,
}

pub(super) fn template_publication(
    c: &Connection,
    p: &OperationalProfile,
    root: &Root,
    workflow: &str,
    path: &str,
) -> Result<Option<TemplatePublication>, Error> {
    read_operation::bind_root(c, p, root)?;
    let _scope = cohorts::enter_dependency(c, p, workflow)?;
    if let Some(context) = cohorts::context(c, p, workflow)? {
        return context.publication(c, p, path);
    }
    let Some(binding) = bound_seal(c, p, workflow)? else {
        return Ok(None);
    };
    let Some(member) = binding.record["payload"]["templates"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?
        .iter()
        .find(|member| member["task_path"] == path)
    else {
        return Ok(None);
    };
    let fact = file_outputs::read_fact(c, p, binding.sequence, BINDING_KIND, workflow)?;
    let intent = fact["seal_intent"].as_str().ok_or(Error("CORRUPT_STORE"))?;
    let mut retained = retained_children(c, p, &binding)?;
    let mut checked = Vec::new();
    let seal = SealReader {
        connection: c,
        profile: p,
        root,
        cut: None,
    }
    .read_observed(intent, None, &mut |template, ordinal, candidate, row| {
        read_operation::step(c, template.len() + 1)?;
        if let Some(child) = retained.remove(&(template.to_owned(), ordinal)) {
            verify_retained_child(
                c,
                &binding.record,
                &child,
                template,
                ordinal,
                candidate.owned()?,
                row,
            )?;
            checked.push(child);
        }
        Ok(())
    })?
    .ok_or(Error("CORRUPT_STORE"))?;
    if seal["record"] != *binding.record || !retained.is_empty() {
        return Err(Error("CORRUPT_STORE"));
    }
    let count = flow_model::worker::unsigned(
        member["candidate_count"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )?;
    for child in checked {
        expansion_children::remember_verified_candidate(c, &child)?;
    }
    let id = binding.record["record_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    read_operation::step(
        c,
        intent
            .len()
            .checked_add(id.len())
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    Ok(Some(TemplatePublication {
        intent: intent.to_owned(),
        seal_id: id.to_owned(),
        count,
    }))
}

pub(super) fn template_binding(
    c: &Connection,
    p: &OperationalProfile,
    workflow: &str,
    path: &str,
) -> Result<TemplateBinding, Error> {
    let _scope = cohorts::enter_dependency(c, p, workflow)?;
    if let Some(context) = cohorts::context(c, p, workflow)? {
        return context
            .template_binding(c, p, path)?
            .ok_or(Error("EXPANSION_SEAL_NOT_FOUND"));
    }
    let binding = bound_seal(c, p, workflow)?.ok_or(Error("EXPANSION_SEAL_NOT_FOUND"))?;
    let (index, member) = binding.record["payload"]["templates"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?
        .iter()
        .enumerate()
        .find(|(_, member)| member["task_path"] == path)
        .ok_or(Error("EXPANSION_CHILD_NOT_FOUND"))?;
    verify_slot(c, p, &binding.record, member, (binding.birth, index), None)?;
    read_operation::step(c, canonical(member, p)?.len())?;
    let member = member.clone();
    Ok(TemplateBinding::owned(
        binding.record,
        member,
        binding.sequence,
    ))
}

fn verify_slot(
    c: &Connection,
    p: &OperationalProfile,
    record: &Value,
    member: &Value,
    birth_index: (i64, usize),
    cut: Option<i64>,
) -> Result<(), Error> {
    let (birth, index) = birth_index;
    let payload = &record["payload"];
    let command = member["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let (slot, sequence) =
        receipt(c, p, command, SLOT_OPERATION, SLOT_KIND)?.ok_or(Error("CORRUPT_STORE"))?;
    let mut expected = object!({"intent_id":command,"record_id":record["record_id"],"workflow_id":payload["workflow"]["workflow_id"],"task_path":member["task_path"],"incarnation":payload["workflow"]["incarnation"],"owner_generation":payload["workflow"]["owner_generation"],"committed_sequence":sequence.to_string()});
    mapped_invocation_authority::decorate_for_workflow(
        c,
        p,
        &payload["workflow"],
        &mut expected,
        sequence,
    )?;
    let contradictory:bool = c.query_row("SELECT EXISTS(SELECT 1 FROM runtime_admissions WHERE command_id=?1) OR EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND kind IN ('TASK_ADMITTED','TASK_COMPLETED','WORKFLOW_TASK_CANCELED_UNSTARTED'))",[command],|row|row.get(0)).map_err(db_error)?;
    let expected_sequence = birth
        .checked_add(i64::try_from(index).map_err(|_| Error("RESOURCE_LIMIT"))?)
        .and_then(|n| n.checked_add(1))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if slot != expected
        || sequence != expected_sequence
        || cut.is_some_and(|cut| sequence > cut)
        || contradictory
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

/// Authenticate immutable content before using any identifying payload field.
/// The primary-key lookup and operation-local proof are shared by the guard and
/// full reader; neither path discovers authority by scanning JSON history.
fn seal_record(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
) -> Result<(read_operation::ReadValue, i64), Error> {
    seal_record_with_initial(c, p, id, None)
}

fn seal_record_with_initial(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    initial: Option<&WorkflowInitialView>,
) -> Result<(read_operation::ReadValue, i64), Error> {
    seal_record_handoff(c, p, id, initial).map(|(record, birth, _)| (record, birth))
}

fn seal_record_handoff(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    initial: Option<&WorkflowInitialView>,
) -> Result<(read_operation::ReadValue, i64, Option<WorkflowInitialView>), Error> {
    seal_record_parts(c, p, id, initial, None)
        .map(|(record, birth, initial, _, _)| (record, birth, initial))
}

/// One closed native content/contract pair, not binding/candidate/producer proof.
/// Only native seal authentication constructs this computation handoff.
pub(super) struct NativeSealContent {
    record: read_operation::ReadValue,
    birth: i64,
    contract: std::sync::Arc<WorkflowExpansionContract>,
    payload_bytes: usize,
}

impl std::fmt::Debug for NativeSealContent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeSealContent").finish_non_exhaustive()
    }
}

impl NativeSealContent {
    pub(super) fn matches_id(&self, id: &str) -> bool {
        self.record["record_id"] == id
    }
}

type SealRecordParts<Size> = (
    read_operation::ReadValue,
    i64,
    Option<WorkflowInitialView>,
    Option<std::sync::Arc<WorkflowExpansionContract>>,
    Size,
);

fn seal_record_parts(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    initial: Option<&WorkflowInitialView>,
    alternate: Option<&WorkflowInitialView>,
) -> Result<SealRecordParts<usize>, Error> {
    flow_model::asset::content_ref(id, "expansion").map_err(|_| Error("CORRUPT_STORE"))?;
    let (length,birth,digest_length):(i64,i64,i64) = c.query_row("SELECT length(canonical_body),created_sequence,length(CAST(body_digest AS BLOB)) FROM records WHERE record_id=?1 AND domain='expansion' AND format_major=1",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).map_err(db_error)?;
    if length < 0 || length as u64 > p.limits.bytes as u64 || digest_length != 71 || birth <= 0 {
        return Err(Error("CORRUPT_STORE"));
    }
    if let Some(initial) = initial
        && let Some(content) = initial.static_seal_content(c, p, id)?
    {
        if content.birth != birth {
            return Err(Error("CORRUPT_STORE"));
        }
        return Ok((
            content.record.clone(),
            birth,
            None,
            Some(std::sync::Arc::clone(&content.contract)),
            content.payload_bytes,
        ));
    }
    let mut admitted_initial = None;
    let mut contract = None;
    let record = read_operation::memo_prepared(c, &format!("expansion-content:{id}"), || {
        read_operation::step(
            c,
            usize::try_from(length).map_err(|_| Error("RESOURCE_LIMIT"))?,
        )?;
        let (body, digest): (Vec<u8>, String) = c
            .query_row(
                "SELECT canonical_body,body_digest FROM records WHERE record_id=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(db_error)?;
        if read_operation::native_phase(c, || Ok(identity::blob_digest(&body)))? != digest {
            return Err(Error("CORRUPT_STORE"));
        }
        let (parsed, parsed_contract, bytes) = read_operation::native_phase(c, || {
            WorkflowExpansionRecord::from_canonical_payload(&body, id, p.limits).map_err(|error| {
                match error {
                    flow_model::expansion_seal::CanonicalExpansionError::Payload(error) => error,
                    flow_model::expansion_seal::CanonicalExpansionError::Record(_) => {
                        Error("CORRUPT_STORE")
                    }
                }
            })
        })?;
        drop(body);
        drop(digest);
        let (record, admitted) = read_operation::native_phase(c, || {
            let admitted =
                require_native_seal(c, p, &parsed, initial, Some(&parsed_contract), alternate)?;
            contract = Some(std::sync::Arc::new(parsed_contract));
            Ok((parsed.into_record(), admitted))
        })?;
        admitted_initial = admitted;
        Ok(Some(read_operation::ReadValue::with_size_bound(
            record, bytes,
        )))
    })?
    .ok_or(Error("CORRUPT_STORE"))?;
    Ok((
        record,
        birth,
        admitted_initial,
        contract,
        usize::try_from(length).map_err(|_| Error("CORRUPT_STORE"))?,
    ))
}

/// A workflow has one immutable expansion binding, represented by its native
/// fact and the existing indexed read-projection table. Absence requires both
/// indexes to agree; a present binding authenticates its record and birth first.
fn bound_seal(
    c: &Connection,
    p: &OperationalProfile,
    workflow: &str,
) -> Result<Option<BoundSeal>, Error> {
    valid_intent(workflow).map_err(|_| Error("CORRUPT_STORE"))?;
    let sequences = {
        let mut statement = c.prepare("SELECT sequence FROM facts WHERE entity_id=?1 AND kind=?2 ORDER BY sequence LIMIT 2").map_err(db_error)?;
        statement
            .query_map(params![workflow, BINDING_KIND], |row| row.get::<_, i64>(0))
            .map_err(db_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(db_error)?
    };
    let projections = {
        let mut statement = c.prepare("SELECT valid_from,valid_to,tombstone,length(body),length(CAST(body_digest AS BLOB)) FROM read_projection_versions WHERE projection_name=?1 AND projection_version='1' AND entity_key=?2 ORDER BY valid_from LIMIT 2").map_err(db_error)?;
        statement
            .query_map(params![BINDING_PROJECTION, workflow], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, Option<i64>>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)?,
                ))
            })
            .map_err(db_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(db_error)?
    };
    if sequences.is_empty() && projections.is_empty() {
        return Ok(None);
    }
    if sequences.len() != 1 || projections.len() != 1 {
        return Err(Error("CORRUPT_STORE"));
    }
    let sequence = sequences[0];
    let committed: i64 = c
        .query_row(
            "SELECT last_sequence FROM workspace_header WHERE singleton=1",
            [],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    if sequence > committed {
        return Err(Error("CORRUPT_STORE"));
    }
    let (from, to, tombstone, length, digest_length) = projections[0];
    if from != sequence
        || to.is_some()
        || tombstone != 0
        || length < 0
        || length as u64 > p.limits.bytes as u64
        || digest_length != 71
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let binding = file_outputs::read_fact(c, p, sequence, BINDING_KIND, workflow)?;
    let mut fields = vec![
        "workflow_id",
        "record_id",
        "seal_intent",
        "seal_sequence",
        "incarnation",
        "owner_generation",
        "committed_sequence",
    ];
    if binding.get("execution_segment").is_some() {
        fields.push("execution_segment");
    }
    exact_fields(binding.as_object().ok_or(Error("CORRUPT_STORE"))?, &fields)?;
    let (bytes,digest):(Vec<u8>,String) = c.query_row("SELECT body,body_digest FROM read_projection_versions WHERE projection_name=?1 AND projection_version='1' AND entity_key=?2 AND valid_from=?3",params![BINDING_PROJECTION,workflow,sequence],|r|Ok((r.get(0)?,r.get(1)?))).map_err(db_error)?;
    if read_operation::native_phase(c, || Ok(identity::blob_digest(&bytes)))? != digest
        || canonical(&binding, p)? != bytes
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let id = binding["record_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let (record, birth) = seal_record(c, p, id)?;
    let payload = &record["payload"];
    let expected_sequence = birth
        .checked_add(
            i64::try_from(
                payload["templates"]
                    .as_array()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .len(),
            )
            .map_err(|_| Error("RESOURCE_LIMIT"))?,
        )
        .and_then(|n| n.checked_add(1))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let sequence_text = sequence.to_string();
    let birth_text = birth.to_string();
    if binding["workflow_id"] != workflow
        || payload["workflow"]["workflow_id"] != workflow
        || binding["incarnation"] != payload["workflow"]["incarnation"]
        || binding["committed_sequence"].as_str() != Some(sequence_text.as_str())
        || binding["seal_sequence"].as_str() != Some(birth_text.as_str())
        || sequence != expected_sequence
    {
        return Err(Error("CORRUPT_STORE"));
    }
    mapped_invocation_authority::for_workflow(c, p, &payload["workflow"], &binding, sequence)?;
    let intent = binding["seal_intent"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let (primary, primary_sequence) =
        receipt(c, p, intent, OPERATION, KIND)?.ok_or(Error("CORRUPT_STORE"))?;
    if primary_sequence != birth
        || primary["record_id"] != id
        || primary["incarnation"] != binding["incarnation"]
        || primary["owner_generation"] != binding["owner_generation"]
    {
        return Err(Error("CORRUPT_STORE"));
    }
    historical_sequences(payload, birth)?;
    Ok(Some(BoundSeal {
        record,
        birth,
        sequence,
    }))
}
fn count(c: &Connection, intent: &str, kind: &str) -> Result<i64, Error> {
    c.query_row(
        "SELECT count(*) FROM (SELECT 1 FROM facts WHERE entity_id=?1 AND kind=?2 LIMIT 2)",
        params![intent, kind],
        |r| r.get(0),
    )
    .map_err(db_error)
}
fn receipt(
    c: &Connection,
    p: &OperationalProfile,
    intent: &str,
    operation: &str,
    kind: &str,
) -> Result<Option<(Value, i64)>, Error> {
    let meta: Option<(String, i64)> = c
        .query_row(
            "SELECT operation,committed_sequence FROM intents WHERE intent_id=?1",
            [intent],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(db_error)?;
    let facts = count(c, intent, kind)?;
    let Some((op, sequence)) = meta else {
        return if facts == 0 {
            Ok(None)
        } else {
            Err(Error("CORRUPT_STORE"))
        };
    };
    if op != operation {
        return Err(Error("INTENT_COLLISION"));
    }
    if facts != 1 || sequence <= 0 {
        return Err(Error("CORRUPT_STORE"));
    }
    let value = file_outputs::read_fact(c, p, sequence, kind, intent)?;
    let id = value["record_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
    if id.len() > 256 {
        return Err(Error("CORRUPT_STORE"));
    }
    let digest = context_request_digest(operation, id, p)?;
    let sequence_text = sequence.to_string();
    if value["intent_id"] != intent
        || value["committed_sequence"].as_str() != Some(sequence_text.as_str())
        || lookup_registration_receipt(c, intent, Ok(digest), operation, sequence, p)? != value
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let last: i64 = c
        .query_row(
            "SELECT last_sequence FROM workspace_header WHERE singleton=1",
            [],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    if sequence > last {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(Some((value, sequence)))
}

/// Fail closed even if mutable reservation projection or its fact was removed.
/// This protects ordinary admission/cancellation; it is not a child permit.
pub(super) fn reject_reserved(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
) -> Result<(), Error> {
    #[cfg(test)]
    let before = GUARD_PROBE_ARMED
        .get()
        .then(|| read_operation::remaining_work(c));
    let result = reject_reserved_inner(c, p, id);
    #[cfg(test)]
    if let Some(before) = before {
        GUARD_PROBE_ARMED.set(false);
        GUARD_WORK.set(Some(before - read_operation::remaining_work(c)));
    }
    result
}

fn reject_reserved_inner(c: &Connection, p: &OperationalProfile, id: &str) -> Result<(), Error> {
    if declared_expansions::command_reserved(c, id)? {
        return Err(Error("DECLARED_EXPANSION_ROLE_RESERVED"));
    }
    reject_sealed_template(c, p, id)
}

pub(super) fn reject_cancellation_reserved(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
) -> Result<(), Error> {
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
    let result = (|| {
        // Only an authenticated TEMPLATE role permits the existing cancellation
        // writer. Discovery/seal metadata roles remain reserved, and published
        // template slots below remain fenced exactly as in ordinary admission.
        declared_expansions::authorize_receipt(c, p, id, "cancel_unstarted_workflow_task")?;
        reject_sealed_template(c, p, id)
    })();
    operation.finish(c, result)
}

fn reject_sealed_template(c: &Connection, p: &OperationalProfile, id: &str) -> Result<(), Error> {
    let direct:bool = c.query_row("SELECT EXISTS(SELECT 1 FROM intents WHERE intent_id=?1 AND operation IN (?2,'reserve_workflow_expansion_cohort_template')) OR EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND kind IN (?3,'WORKFLOW_EXPANSION_COHORT_TEMPLATE_RESERVED'))",params![id,SLOT_OPERATION,SLOT_KIND],|r|r.get(0)).map_err(db_error)?;
    if direct {
        return Err(Error("WORKFLOW_TEMPLATE_SEALED"));
    }
    let workflow:Option<Option<String>> = c.query_row("SELECT CASE WHEN length(CAST(workflow_id AS BLOB)) BETWEEN 1 AND 256 THEN workflow_id ELSE NULL END FROM workflow_tasks WHERE command_id=?1",[id],|r|r.get(0)).optional().map_err(db_error)?;
    let Some(workflow) = workflow else {
        return Ok(());
    };
    let workflow = workflow.ok_or(Error("CORRUPT_STORE"))?;
    let initial = workflows::initial(c, p, &workflow)?.ok_or(Error("CORRUPT_STORE"))?;
    if initial["declared_expansions"]["format_version"] == 2 {
        // Reconstruct the intended lane; missing slot facts/projections cannot
        // turn a bound original template back into an ordinary task.
        if cohorts::template_is_bound(c, p, &initial, id)? {
            return Err(Error("WORKFLOW_TEMPLATE_SEALED"));
        }
        return Ok(());
    }
    let retained = bound_seal(c, p, &workflow)?;
    if retained.is_some_and(|binding| {
        binding.record["payload"]["templates"]
            .as_array()
            .is_some_and(|templates| {
                templates
                    .iter()
                    .any(|template| template["command_id"] == id)
            })
    }) {
        return Err(Error("WORKFLOW_TEMPLATE_SEALED"));
    }
    Ok(())
}

// Public candidates may outlive their read cut. Only the private requests path
// owns a fresh preparation that never escapes this synchronous writer call.
enum SealInput<'a> {
    Candidate(&'a PreparedWorkflowKeyedExpansions),
    Requests {
        workflow: &'a str,
        requests: &'a [KeyedExpansionRequest<'a>],
    },
}

impl Store<'_> {
    pub fn seal_workflow_keyed_expansions(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        prepared: PreparedWorkflowKeyedExpansions,
    ) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.seal_workflow_keyed_expansions_inner(
            expected,
            intent,
            SealInput::Candidate(&prepared),
        );
        operation.finish(&self.connection, result)
    }

    pub(super) fn seal_workflow_keyed_requests(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        workflow: &str,
        requests: &[KeyedExpansionRequest<'_>],
    ) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.seal_workflow_keyed_expansions_inner(
            expected,
            intent,
            SealInput::Requests { workflow, requests },
        );
        operation.finish(&self.connection, result)
    }
    fn seal_workflow_keyed_expansions_inner(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        input: SealInput<'_>,
    ) -> Result<Value, Error> {
        valid_intent(intent)?;
        self.artifact_owner()?;
        self._guard.verify(&self.root)?;
        if expected != &self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        require(&self.root, self.profile)?;
        let (local_preparation, preparation_cut) = match &input {
            SealInput::Requests { workflow, requests } => {
                let cut = publication::cut(&self.connection)?;
                (
                    Some(self.prepare_workflow_keyed_expansions(workflow, requests)?),
                    Some(cut),
                )
            }
            SealInput::Candidate(_) => (None, None),
        };
        let prepared = match &input {
            SealInput::Candidate(prepared) => *prepared,
            SealInput::Requests { .. } => {
                local_preparation.as_ref().ok_or(Error("CORRUPT_STORE"))?
            }
        };
        let candidate =
            WorkflowExpansionRecord::new(prepared.seal_contract(), self.profile.limits)?;
        require_native_seal(&self.connection, self.profile, &candidate, None, None, None)?;
        let id = candidate.record()["record_id"]
            .as_str()
            .ok_or(Error("INVALID_EXPANSION_CONTRACT"))?;
        let digest = request(id, self.profile)?;
        if let Some(prior) = self.workflow_expansion_seal(intent)? {
            if prior["record"] != *candidate.record() {
                return Err(Error("INTENT_COLLISION"));
            }
            return Ok(prior);
        }
        if candidate.version()
            == flow_model::expansion_seal::WorkflowExpansionVersion::CompleteBatchV1
            && other_seal(&self.connection, self.profile, prepared.workflow_id(), id)?
        {
            return Err(Error("WORKFLOW_EXPANSION_ALREADY_SEALED"));
        }
        let payload = &candidate.record()["payload"];
        let initial = workflows::initial(&self.connection, self.profile, prepared.workflow_id())?
            .ok_or(Error("WORKFLOW_NOT_FOUND"))?;
        declared_expansions::verify_seal(&self.connection, self.profile, intent, payload)?;
        let cohort = if candidate.version()
            == flow_model::expansion_seal::WorkflowExpansionVersion::CohortV2
        {
            let namespace = cohorts::Namespace::for_contract(
                &self.connection,
                self.profile,
                &initial,
                prepared.seal_contract(),
                intent,
            )?;
            let prefix = cohorts::binding_metadata(&self.connection, self.profile, &initial)?;
            namespace.require_next(&self.connection, prepared.seal_contract(), &prefix)?;
            Some(namespace)
        } else {
            None
        };
        let slot_operation = if cohort.is_some() {
            cohorts::SLOT_OPERATION
        } else {
            SLOT_OPERATION
        };
        let slot_kind = if cohort.is_some() {
            cohorts::SLOT_KIND
        } else {
            SLOT_KIND
        };
        let binding_kind = if cohort.is_some() {
            cohorts::BINDING_KIND
        } else {
            BINDING_KIND
        };
        let cohort_key = cohort.as_ref().map(|cohort| cohort.binding_key());
        if let Some(key) = &cohort_key {
            read_operation::step(&self.connection, key.len())?;
        }
        if initial.get("declared_expansions").is_some() {
            declared_expansions::require_activation_owner(
                &self.connection,
                self.profile,
                &initial,
                &self.stamp,
            )?;
        }
        mapped_invocation_authority::current(
            &self.connection,
            self.profile,
            &initial,
            &self.stamp,
        )?;
        if workflows::outcome(&self.connection, self.profile, prepared.workflow_id())?.is_some() {
            return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
        }
        let refreshed = if matches!(&input, SealInput::Candidate(_)) {
            let requests = prepared
                .expansions()
                .iter()
                .map(|member| {
                    Ok(KeyedExpansionRequest {
                        template_path: member.template_command()["arguments"]["task_path"]
                            .as_str()
                            .ok_or(Error("CORRUPT_STORE"))?,
                        discovery_intent: member.expansion().discovery()["receipt"]["intent_id"]
                            .as_str()
                            .ok_or(Error("CORRUPT_STORE"))?,
                    })
                })
                .collect::<Result<Vec<_>, Error>>()?;
            let fresh =
                self.prepare_workflow_keyed_expansions(prepared.workflow_id(), &requests)?;
            if fresh.seal_contract().payload() != prepared.seal_contract().payload() {
                return Err(Error("EXPANSION_BINDING_MISMATCH"));
            }
            Some(fresh)
        } else {
            // Full native preparation occurred above, after discovery publication
            // and without any caller return, mutation, profile/owner change or
            // suspension. All checks and persistence below remain common.
            None
        };
        let fresh = refreshed.as_ref().unwrap_or(prepared);
        let birth: Option<i64> = self
            .connection
            .query_row(
                "SELECT created_sequence FROM records WHERE record_id=?1",
                [id],
                |r| r.get(0),
            )
            .optional()
            .map_err(db_error)?;
        if let Some(birth) = birth {
            let first: String = self
                .connection
                .query_row(
                    "SELECT entity_id FROM facts WHERE sequence=?1 AND kind=?2",
                    params![birth, KIND],
                    |r| r.get(0),
                )
                .map_err(db_error)?;
            let prior = SealReader {
                connection: &self.connection,
                profile: self.profile,
                root: &self.root,
                cut: None,
            }
            .read_authenticated(&first, Some(fresh))?;
            if prior.is_none_or(|prior| prior["record"] != *candidate.record()) {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        let mut missing = Vec::new();
        for member in payload["templates"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
        {
            let command = member["command_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            match receipt(
                &self.connection,
                self.profile,
                command,
                slot_operation,
                slot_kind,
            )? {
                Some((slot, _)) if slot["record_id"] == id && birth.is_some() => (),
                Some((slot, _)) if slot["record_id"] == id => return Err(Error("CORRUPT_STORE")),
                Some(_) => return Err(Error("WORKFLOW_TEMPLATE_SEALED")),
                None if birth.is_none() => missing.push(member),
                None => return Err(Error("CORRUPT_STORE")),
            }
        }
        admit_write(&self.root, &self.connection, self.profile)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if stamp(&tx)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let (last, records): (i64, i64) = tx
            .query_row(
                "SELECT last_sequence,record_count FROM workspace_header WHERE singleton=1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(db_error)?;
        let next = last.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        if preparation_cut.is_some_and(|cut| cut != last) {
            return Err(Error("STALE_OWNER"));
        }
        let mut primary = object!({"intent_id":intent,"record_id":id,"contract_id":prepared.seal_contract().contract_id(),"incarnation":self.stamp.incarnation,"owner_generation":self.stamp.generation.to_string(),"committed_sequence":next.to_string(),"template_count":payload["templates"].as_array().unwrap().len().to_string()});
        mapped_invocation_authority::decorate(&tx, self.profile, &initial, &mut primary, next)?;
        let result = object!({"record":candidate.record(),"receipt":primary});
        read_operation::response(self.profile, &result)?;
        let registration = prepare_receipt(
            &tx,
            Intent {
                id: intent,
                operation: OPERATION,
                request_digest: &digest,
            },
            &self.stamp.incarnation,
            next,
            &primary,
            self.profile,
        )?;
        let mut slots = Vec::new();
        let slot_digest = context_request_digest(slot_operation, id, self.profile)?;
        let mut final_sequence = next;
        let mut bytes = 0usize;
        for value in [candidate.record(), payload, &primary, &primary, &result] {
            bytes = bytes
                .checked_add(canonical(value, self.profile)?.len())
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
        for member in missing {
            final_sequence = final_sequence
                .checked_add(1)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            let command = member["command_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            let mut slot = object!({"intent_id":command,"record_id":id,"workflow_id":payload["workflow"]["workflow_id"],"task_path":member["task_path"],"incarnation":self.stamp.incarnation,"owner_generation":self.stamp.generation.to_string(),"committed_sequence":final_sequence.to_string()});
            if let Some(cohort) = &cohort {
                cohort.decorate_slot(&mut slot)?;
            }
            mapped_invocation_authority::decorate(
                &tx,
                self.profile,
                &initial,
                &mut slot,
                final_sequence,
            )?;
            bytes = bytes
                .checked_add(
                    canonical(&slot, self.profile)?
                        .len()
                        .checked_mul(2)
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )
                .ok_or(Error("RESOURCE_LIMIT"))?;
            let prepared = prepare_receipt(
                &tx,
                Intent {
                    id: command,
                    operation: slot_operation,
                    request_digest: &slot_digest,
                },
                &self.stamp.incarnation,
                final_sequence,
                &slot,
                self.profile,
            )?;
            slots.push((command, final_sequence, slot, prepared));
        }
        let binding = if birth.is_none() {
            final_sequence = final_sequence
                .checked_add(1)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            let mut value = object!({"workflow_id":prepared.workflow_id(),"record_id":id,"seal_intent":intent,"seal_sequence":next.to_string(),"incarnation":self.stamp.incarnation,"owner_generation":self.stamp.generation.to_string(),"committed_sequence":final_sequence.to_string()});
            if let Some(cohort) = &cohort {
                cohort.require_unused(&tx)?;
                cohort.decorate_binding(&mut value)?;
            }
            mapped_invocation_authority::decorate(
                &tx,
                self.profile,
                &initial,
                &mut value,
                final_sequence,
            )?;
            let encoded = write_canonical(&value, self.profile)?;
            bytes = bytes
                .checked_add(
                    encoded
                        .len()
                        .checked_mul(2)
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )
                .ok_or(Error("RESOURCE_LIMIT"))?;
            let digest = identity::blob_digest(&encoded);
            Some((value, encoded, digest))
        } else {
            None
        };
        // Seal, reserved slots and optional binding are one public commit.
        // Publish the workspace only at that transaction's final sequence.
        let mut workspace = state(&tx)?;
        workspace["last_sequence"] = final_sequence.to_string().into();
        workspace["record_count"] = records
            .checked_add(i64::from(birth.is_none()))
            .ok_or(Error("RESOURCE_LIMIT"))?
            .to_string()
            .into();
        read_operation::copy_value(&tx, self.profile, &workspace, 0)?;
        let workspace = identity::CanonicalValue::new(&workspace, write_limits(self.profile)?)?;
        read_operation::step(&tx, workspace.as_bytes().len())?;
        bytes = bytes
            .checked_add(workspace.as_bytes().len())
            .ok_or(Error("RESOURCE_LIMIT"))?;
        #[cfg(test)]
        SEAL_BATCH_BYTES.set(bytes);
        let batch_cap = self.profile.limit("transaction_batch_bytes")?;
        #[cfg(test)]
        let batch_cap = SEAL_BATCH_CAP.with(|slot| slot.take()).unwrap_or(batch_cap);
        if bytes > batch_cap
            || slots
                .len()
                .checked_add(1)
                .and_then(|n| n.checked_add(usize::from(binding.is_some())))
                .ok_or(Error("RESOURCE_LIMIT"))?
                > self.profile.limit("transaction_batch_events")?
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        #[cfg(test)]
        if SEAL_PROBE.replace(false) {
            return Err(Error("EXPANSION_SEAL_PREPARATION_PROBE"));
        }
        records.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        read_operation::commit_handoff(&tx)?;
        let inserted = insert_record(&tx, id, "expansion", payload, next, self.profile)?;
        fact(&tx, next, &self.stamp, intent, KIND, &primary, self.profile)?;
        registration.write(&tx)?;
        for (command, sequence, slot, prepared) in slots {
            fact(
                &tx,
                sequence,
                &self.stamp,
                command,
                slot_kind,
                &slot,
                self.profile,
            )?;
            prepared.write(&tx)?;
        }
        if let Some((value, encoded, digest)) = binding {
            fact(
                &tx,
                final_sequence,
                &self.stamp,
                prepared.workflow_id(),
                binding_kind,
                &value,
                self.profile,
            )?;
            tx.execute(
                "INSERT INTO read_projection_versions VALUES(?1,'1',?2,?3,NULL,0,?4,?5)",
                params![
                    if cohort.is_some() {
                        "metadata"
                    } else {
                        BINDING_PROJECTION
                    },
                    cohort_key.as_deref().unwrap_or(prepared.workflow_id()),
                    final_sequence,
                    encoded,
                    digest
                ],
            )
            .map_err(db_error)?;
        }
        tx.execute("UPDATE workspace_header SET last_sequence=?1,record_count=record_count+?2 WHERE singleton=1",params![final_sequence,i64::from(inserted)]).map_err(db_error)?;
        projection_prepared(&tx, "workspace", final_sequence, &workspace)?;
        tx.commit().map_err(db_error)?;
        Ok(result)
    }
    pub fn workflow_expansion_seal(&self, intent: &str) -> Result<Option<Value>, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = (|| {
            self.artifact_owner()?;
            self._guard.verify(&self.root)?;
            let result = SealReader {
                connection: &self.connection,
                profile: self.profile,
                root: &self.root,
                cut: None,
            }
            .read(intent)?;
            self.artifact_owner()?;
            self._guard.verify(&self.root)?;
            Ok(result)
        })();
        operation.finish(&self.connection, result)
    }
}

#[cfg(test)]
thread_local! {
    static SEAL_BATCH_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static SEAL_BATCH_CAP: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    static SEAL_PROBE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static GUARD_PROBE_ARMED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static GUARD_WORK: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}
#[cfg(test)]
pub(super) fn arm_guard_probe() {
    GUARD_PROBE_ARMED.set(true);
    GUARD_WORK.set(None);
}
#[cfg(test)]
pub(super) fn guard_work() -> Option<usize> {
    GUARD_WORK.take()
}
#[cfg(test)]
pub(super) fn arm_probe() {
    SEAL_PROBE.set(true);
}
#[cfg(test)]
pub(super) fn observed_batch() -> usize {
    SEAL_BATCH_BYTES.get()
}
#[cfg(test)]
pub(super) fn batch_cap(cap: usize) {
    SEAL_BATCH_CAP.set(Some(cap));
}
impl Snapshot<'_> {
    pub fn workflow_expansion_seal(&self, intent: &str) -> Result<Option<Value>, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            self._guard.verify(&self._root)?;
            let result = SealReader {
                connection: &self.connection,
                profile: self.profile,
                root: &self._root,
                cut: Some(self.cut),
            }
            .read(intent)?;
            self._guard.verify(&self._root)?;
            Ok(result)
        })();
        operation.finish(&self.connection, result)
    }
}

struct SealProofTransfer<'a> {
    loan: &'a mut Option<cohorts::PureCompletionLoan>,
    capture: bool,
    captured_digest: &'a mut Option<cohorts::PendingDigest>,
}

struct SealReader<'a> {
    connection: &'a Connection,
    profile: &'a OperationalProfile,
    root: &'a Root,
    cut: Option<i64>,
}

// These consumers retain/move their existing Value; no encoded data, digest or
// payload copy is needed. Keep all canonical limits and the original checkpoint,
// but charge the existing direct nodes/entries/text sizing walk rather than an
// encoder's sorting, punctuation and output-buffer work that is no longer done.
fn charge_metadata_sizing(
    c: &Connection,
    p: &OperationalProfile,
    value: &Value,
) -> Result<(), Error> {
    #[cfg(test)]
    if ENCODE_METADATA_SIZING.with(std::cell::Cell::get) {
        return read_operation::step(c, canonical(value, p)?.len());
    }
    let measured = identity::canonical_measure(value, p.limits)?;
    read_operation::step(c, measured.work_units())
}

pub(super) fn charge_discovery_sizing(
    c: &Connection,
    p: &OperationalProfile,
    discovery: &discovery_publication::VerifiedDiscovery<'_>,
) -> Result<(), Error> {
    let admitted = discovery.size_admitted_for(p);
    #[cfg(test)]
    let admitted = admitted
        && !ENCODE_METADATA_SIZING.with(std::cell::Cell::get)
        && !RECHECK_DISCOVERY_SIZING.with(std::cell::Cell::get);
    if admitted {
        // The native reader just ran response() on this same immutable owner and
        // profile. No second traversal/output buffer or size result is needed.
        read_operation::step(c, 1)
    } else {
        // A distinct offer never inherits that admission, even with the same ID.
        charge_metadata_sizing(c, p, discovery.value())
    }
}

#[cfg(test)]
thread_local! {
    static RECHECK_DISCOVERY_SIZING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
pub(super) fn with_rechecked_discovery_sizing<T>(read: impl FnOnce() -> T) -> T {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            RECHECK_DISCOVERY_SIZING.with(|flag| flag.set(self.0));
        }
    }
    let _restore = Restore(RECHECK_DISCOVERY_SIZING.with(|flag| flag.replace(true)));
    read()
}

#[cfg(test)]
thread_local! {
    static ENCODE_METADATA_SIZING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
pub(super) fn with_encoded_metadata_sizing<T>(read: impl FnOnce() -> T) -> T {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            ENCODE_METADATA_SIZING.with(|flag| flag.set(self.0));
        }
    }
    let _restore = Restore(ENCODE_METADATA_SIZING.with(|flag| flag.replace(true)));
    read()
}

fn historical_sequences(payload: &Value, birth: i64) -> Result<(), Error> {
    if payload["workflow"]["committed_sequence"]
        .as_str()
        .and_then(|s| s.parse::<i64>().ok())
        .is_none_or(|sequence| sequence >= birth)
        || payload["templates"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
            .iter()
            .any(|member| {
                member["discovery_sequence"]
                    .as_str()
                    .and_then(|s| s.parse::<i64>().ok())
                    .is_none_or(|sequence| sequence >= birth)
            })
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}
#[cfg(test)]
pub(super) fn verify_prepared_history(
    store: &Store<'_>,
    fresh: &PreparedWorkflowKeyedExpansions,
    birth: i64,
) -> Result<(), Error> {
    let operation = read_operation::Operation::begin(
        &store.connection,
        store.profile,
        std::time::Instant::now(),
    )?;
    let result = historical_sequences(fresh.seal_contract().payload(), birth).and_then(|()| {
        SealReader {
            connection: &store.connection,
            profile: store.profile,
            root: &store.root,
            cut: None,
        }
        .verify_fresh_history(fresh, birth)
    });
    operation.finish(&store.connection, result)
}
impl SealReader<'_> {
    fn verify_fresh_history(
        &self,
        fresh: &PreparedWorkflowKeyedExpansions,
        birth: i64,
    ) -> Result<(), Error> {
        let initial = workflows::initial(self.connection, self.profile, fresh.workflow_id())?
            .ok_or(Error("CORRUPT_STORE"))?;
        let completed = workflows::task_views(self.connection, self.profile, &initial)?;
        for member in fresh.expansions() {
            let path = member.template_command()["arguments"]["task_path"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            workflows::require_task_ready(
                self.connection,
                self.profile,
                &initial,
                path,
                completed
                    .iter()
                    .filter(|(_, receipt)| {
                        receipt["committed_sequence"]
                            .as_str()
                            .and_then(|s| s.parse::<i64>().ok())
                            .is_some_and(|sequence| sequence < birth)
                    })
                    .map(|(path, receipt)| (path.as_str(), &**receipt)),
            )?;
            for proof in member
                .input_provenance()
                .as_object()
                .ok_or(Error("CORRUPT_STORE"))?
                .values()
            {
                for field in ["producer_completion_sequence", "producer_output_sequence"] {
                    if proof[field]
                        .as_str()
                        .and_then(|s| s.parse::<i64>().ok())
                        .is_none_or(|sequence| sequence <= 0 || sequence >= birth)
                    {
                        return Err(Error("CORRUPT_STORE"));
                    }
                }
            }
        }
        Ok(())
    }
    fn verify_binding(
        &self,
        payload: &Value,
        birth: i64,
        prior_inventory: &[cohorts::CandidateInventory],
        use_view: &mut impl FnMut(&str, u64) -> Result<bool, Error>,
        candidate_observer: &mut impl FnMut(&str, u64, &SealCandidate<'_>, &Value) -> Result<(), Error>,
    ) -> Result<
        (
            Option<cohorts::CandidateInventory>,
            Option<workflows::ValidatedHistory>,
        ),
        Error,
    > {
        self.verify_binding_with_pure(
            payload,
            birth,
            prior_inventory,
            SealProofTransfer {
                loan: &mut None,
                capture: false,
                captured_digest: &mut None,
            },
            use_view,
            candidate_observer,
        )
    }

    fn verify_binding_with_pure(
        &self,
        payload: &Value,
        birth: i64,
        prior_inventory: &[cohorts::CandidateInventory],
        transfer: SealProofTransfer<'_>,
        use_view: &mut impl FnMut(&str, u64) -> Result<bool, Error>,
        candidate_observer: &mut impl FnMut(&str, u64, &SealCandidate<'_>, &Value) -> Result<(), Error>,
    ) -> Result<
        (
            Option<cohorts::CandidateInventory>,
            Option<workflows::ValidatedHistory>,
        ),
        Error,
    > {
        use flow_model::{
            dispatch::{DispatchReferences, InvocationReferences},
            expansion_template::ValidatedExpansionDefinition,
        };
        let SealProofTransfer {
            loan,
            capture,
            captured_digest,
        } = transfer;
        let c = self.connection;
        let p = self.profile;
        let workflow = payload["workflow"]["workflow_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let initial = workflows::initial(c, p, workflow)?.ok_or(Error("CORRUPT_STORE"))?;
        let construction = &initial["construction"];
        let expected_workflow = object!({"workflow_id":initial["command"]["command_id"],"run_id":initial["records"]["run"]["record_id"],"plan_id":initial["records"]["plan"]["record_id"],"committed_sequence":initial["committed_sequence"],"workspace_id":initial["command"]["workspace"],"incarnation":initial["incarnation"],"owner_generation":initial["owner_generation"],"profile_id":p.profile_id});
        let expected_construction = object!({"intent_id":construction["intent_id"],"request_digest":construction["request_digest"],"committed_sequence":construction["committed_sequence"],"definition_id":construction["definition"]["record_id"],"source_map_id":construction["source_map"]["record_id"]});
        if payload["workflow"] != expected_workflow
            || payload["construction"] != expected_construction
            || payload["environment_id"] != initial["records"]["run"]["payload"]["environment_id"]
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let definition = &construction["definition"];
        let static_plan = initial.generation_readiness(c, p)?;
        let admitted = if let Some(plan) = static_plan {
            read_operation::step(c, 2)?;
            ValidatedExpansionDefinition::from_generation(plan)
        } else {
            ValidatedExpansionDefinition::new_with_meter(definition, p, &mut |n| {
                read_operation::step(c, n)
            })?
        };
        let completion_origin = if payload["format_version"] == 2 {
            Some(std::sync::Arc::new(read_operation::CohortOrigin::capture(
                c, p, self.root,
            )?))
        } else {
            None
        };
        let evidence_cut = birth
            .checked_sub(1)
            .filter(|cut| *cut > 0)
            .ok_or(Error("CORRUPT_STORE"))?;
        let history = if payload["format_version"] == 2 {
            Some(workflows::ValidatedHistory::load_at(
                c,
                p,
                &initial,
                evidence_cut,
            )?)
        } else {
            None
        };
        let loaded = if history.is_none() {
            Some(
                workflows::task_views_before(c, p, &initial, evidence_cut)?
                    .into_iter()
                    .map(|(path, value)| (path, workflows::TaskReceipt::Owned(value)))
                    .collect::<BTreeMap<_, _>>(),
            )
        } else {
            None
        };
        let completed = if let Some(history) = &history {
            history.tasks()
        } else {
            loaded.as_ref().ok_or(Error("CORRUPT_STORE"))?
        };
        let reads = completed
            .iter()
            .map(|(path, receipt)| Ok((path.as_str(), receipt.read()?)))
            .collect::<Result<BTreeMap<_, _>, Error>>()?;
        let mut before_birth = Vec::new();
        for (&path, &receipt) in &reads {
            if receipt
                .member("committed_sequence")?
                .filter(|value| value.is_string())
                .map(|value| value.text(Error("CORRUPT_STORE")))
                .transpose()?
                .and_then(|text| text.parse::<i64>().ok())
                .is_some_and(|sequence| sequence < birth)
            {
                before_birth.push((path, receipt));
            }
        }
        let find_producer = |command: &str| -> Result<Option<(&str, json::FieldRead<'_>)>, Error> {
            for (&path, &receipt) in &reads {
                if json::indexed_matches(receipt.member("command_id")?, &object!(command))? {
                    return Ok(Some((path, receipt)));
                }
            }
            Ok(None)
        };
        let mut discoveries = std::collections::BTreeMap::new();
        let mut templates = Vec::new();
        let mut row_bytes = 0u64;
        let hash_value = |value: &Value| -> Result<String, Error> {
            let bytes = canonical(value, p)?;
            read_operation::step(c, bytes.len())?;
            Ok(identity::blob_digest(&bytes))
        };
        for member in payload["templates"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
        {
            let path = member["task_path"].as_str().ok_or(Error("CORRUPT_STORE"))?;
            if initial["task_commands"].get(path) != Some(&member["command_id"]) {
                return Err(Error("CORRUPT_STORE"));
            }
            workflows::require_task_ready(c, p, &initial, path, before_birth.iter().copied())?;
            let intent = member["discovery_intent"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            if !discoveries.contains_key(intent) {
                let value = discovery_publication::DiscoveryReader {
                    connection: c,
                    profile: p,
                    root: self.root,
                }
                .read_prepared_with_receipt(
                    intent,
                    {
                        let role = &initial["declared_expansions"]["templates"][path];
                        let command = role["producer_command_id"].as_str();
                        read_operation::step(
                            c,
                            completed
                                .len()
                                .checked_mul(command.map_or(1, |id| id.len() + 1))
                                .ok_or(Error("RESOURCE_LIMIT"))?,
                        )?;
                        let found = command.map(find_producer).transpose()?.flatten();
                        found.and_then(|(path, _)| {
                            completion_origin
                                .as_ref()
                                .map(|origin| (origin.clone(), completed[path].clone()))
                        })
                    },
                    Some(&initial),
                )?
                .ok_or(Error("CORRUPT_STORE"))?;
                charge_discovery_sizing(c, p, &value)?;
                discoveries.insert(intent.to_owned(), value);
            }
            let verified = &discoveries[intent];
            if payload["format_version"] == 2 {
                row_bytes = row_bytes
                    .checked_add(
                        u64::try_from(verified.prepared().canonical_row_bytes())
                            .map_err(|_| Error("RESOURCE_LIMIT"))?,
                    )
                    .ok_or(Error("RESOURCE_LIMIT"))?;
            }
            let discovery = verified.value();
            if discovery["record"]["record_id"] != member["discovery_id"]
                || discovery["receipt"]["committed_sequence"] != member["discovery_sequence"]
                || member["discovery_sequence"]
                    .as_str()
                    .and_then(|s| s.parse::<i64>().ok())
                    .is_none_or(|sequence| sequence >= birth)
            {
                return Err(Error("CORRUPT_STORE"));
            }
            let producer = &discovery["record"]["payload"]["producer"];
            let producer_command = producer["command_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            read_operation::step(
                c,
                completed
                    .len()
                    .checked_mul(
                        producer_command
                            .len()
                            .checked_add(1)
                            .ok_or(Error("RESOURCE_LIMIT"))?,
                    )
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            let (_, producer_receipt) =
                find_producer(producer_command)?.ok_or(Error("CORRUPT_STORE"))?;
            let producer_path = producer_receipt
                .path(&["command", "arguments", "task_path"])?
                .ok_or(Error("CORRUPT_STORE"))?
                .text(Error("CORRUPT_STORE"))?;
            if !json::indexed_matches(
                producer_receipt.path(&["command", "arguments", "workflow_id"])?,
                &object!(workflow),
            )? || initial["task_commands"].get(producer_path.as_ref())
                != Some(&producer["command_id"])
                || !json::indexed_matches(
                    producer_receipt.member("run_id")?,
                    &payload["workflow"]["run_id"],
                )?
            {
                return Err(Error("CORRUPT_STORE"));
            }
            let names = discovery["record"]["payload"]["input_names"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?
                .iter()
                .map(|name| {
                    name.as_str()
                        .map(str::to_owned)
                        .ok_or(Error("CORRUPT_STORE"))
                })
                .collect::<Result<Vec<_>, _>>()?;
            let admitted_template =
                admitted.template_admitted(path, &names, &mut |n| read_operation::step(c, n))?;
            let template = admitted_template.template();
            let observed =
                flow_model::discovery::KeyedDiscovery::parse(&discovery["record"], p.limits)?;
            if member["template_contract_id"] != template.contract_id()
                || member["binding_contract_id"]
                    != template.bind_discovery(&observed, p.limits)?.contract_id()
                || member["candidate_count"] != discovery["record"]["payload"]["cardinality"]
            {
                return Err(Error("CORRUPT_STORE"));
            }
            let task = admitted_template.task_for(definition, path, p)?;
            let references = DispatchReferences::parse_fields_with_meter(
                task,
                InvocationReferences {
                    commands: &initial["task_commands"],
                    run_id: &initial["records"]["run"]["record_id"],
                },
                path,
                p,
                completed.len(),
                |path| Ok(reads.get(path).copied()),
                &mut |n| read_operation::step(c, n),
            )?;
            let mut command = object!({"schema_version":1,"command_id":references.command_id,"workspace":initial["command"]["workspace"],"operation":"run","arguments":{"construction_id":initial["command"]["arguments"]["construction_id"],"construction_request_digest":initial["command"]["arguments"]["construction_request_digest"],"task_path":path,"workflow_id":workflow,"input_results":references.input_results()},"profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":initial["command"]["expected_incarnation"]});
            if let Some(partition) = workflows::task_partition(c, &initial, path)? {
                command["arguments"]["partition"] = partition.into_owned();
            }
            flow_model::task_context::validate_run_intent(&command, p.limits)?;
            read_operation::step(
                c,
                canonical(&task["bindings"], p)?
                    .len()
                    .checked_add(canonical(&definition["payload"]["parameters"], p)?.len())
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            let data = data_inputs::materialize_with_history(
                c,
                p,
                data_inputs::InputSubject {
                    command: &command,
                    definition,
                    task,
                    cut: birth - 1,
                },
                None,
                history.as_ref(),
            )?;
            let deadline = std::time::Instant::now()
                .checked_add(std::time::Duration::from_millis(
                    u64::try_from(p.limit("reader_lifetime_ms")?)
                        .map_err(|_| Error("RESOURCE_LIMIT"))?,
                ))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            artifacts::inspect_file_inputs(
                self.connection,
                self.root,
                p,
                &data.provenance,
                deadline,
            )?;
            let count = flow_model::worker::unsigned(
                member["candidate_count"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
            )?;
            let limits = flow_model::Limits {
                bytes: p.limits.bytes.min(p.limit("inline_value_bytes")?),
                ..p.limits
            };
            let mut known = expansion_inputs::KnownInputs::new(c, p, &data.bindings, limits)?;
            #[cfg(test)]
            if OWNED_SEAL_CANDIDATES.get() {
                drop(loan.take());
            }
            // Only freshly computed, immutable prepared rows qualify. No record
            // claim, SQL lookup, row lookahead, profile getter or fallible guard.
            let offered_digest = loan
                .as_ref()
                .filter(|loan| loan.matches(c, definition, p, template, verified.prepared(), count))
                .map(|loan| loan.digest());
            let mut hash = identity::BlobHasher::default();
            hash.update(b"rustflow-keyed-task-candidates-v1\0")?;
            hash.update(&count.to_be_bytes())?;
            let mut ordinal = 0u64;
            let mut reused_digest = false;
            verified.prepared().visit_rows(c, self.root, &mut |row| {
                let candidate = if use_view(path, ordinal)? {
                    SealCandidate::View(
                        admitted_template
                            .candidate_view(row, &mut |n| read_operation::step(c, n))?,
                    )
                } else {
                    SealCandidate::Owned(
                        template.candidate(row, p, &mut |n| read_operation::step(c, n))?,
                    )
                };
                known.validate_key(candidate.canonical_key(), row)?;
                let use_digest = reused_digest
                    || (ordinal == 0
                        && offered_digest.is_some()
                        && candidate
                            .canonical_len()
                            .checked_add(8)
                            .is_some_and(|n| n >= cohorts::DIGEST_LOAN_WORK));
                for (index, len) in [candidate.canonical_key().len(), candidate.canonical_len()]
                    .into_iter()
                    .enumerate()
                {
                    let old_work = len.checked_add(8).ok_or(Error("RESOURCE_LIMIT"))?;
                    let work = if index == 1 && use_digest {
                        if reused_digest {
                            cohorts::DIGEST_ROW_WORK
                        } else {
                            cohorts::DIGEST_LOAN_WORK
                        }
                    } else {
                        old_work
                    };
                    read_operation::step(c, work)?;
                    let framed = u64::try_from(len)
                        .map_err(|_| Error("RESOURCE_LIMIT"))?
                        .to_be_bytes();
                    if !use_digest {
                        hash.update(&framed)?;
                        if index == 0 {
                            hash.update(candidate.canonical_key())?;
                        } else {
                            candidate.visit_canonical_bytes(|part| hash.update(part))?;
                        }
                    } else if index == 1 && !reused_digest {
                        reused_digest = true;
                        drop(loan.take());
                        #[cfg(test)]
                        DIGEST_LOAN_HITS.with(|hits| hits.set(hits.get() + 1));
                    }
                }
                candidate_observer(path, ordinal, &candidate, row)?;
                ordinal = ordinal.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
                Ok(())
            })?;
            let computed_digest = if reused_digest {
                None
            } else {
                Some(hash.finish().0)
            };
            let digest_matches = if reused_digest {
                offered_digest.as_ref().is_some_and(|digest| {
                    member["candidates_digest"]
                        .as_str()
                        .is_some_and(|value| value.as_bytes() == digest)
                })
            } else {
                computed_digest
                    .as_ref()
                    .is_some_and(|digest| member["candidates_digest"] == *digest)
            };
            if verified.prepared().producer() != producer
                || !digest_matches
                || member["known_inputs_digest"] != known.finish(count)?
            {
                return Err(Error("CORRUPT_STORE"));
            }
            let mut fixed = data.bindings;
            for name in &names {
                fixed["entries"]
                    .as_object_mut()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .remove(name);
            }
            let mut pending = serde_json::Map::new();
            for (name, binding) in task["bindings"].as_object().ok_or(Error("CORRUPT_STORE"))? {
                if matches!(binding["kind"].as_str(), Some("context" | "secret")) {
                    pending.insert(name.clone(), binding.clone());
                }
            }
            if member["fixed_bindings_digest"] != hash_value(&fixed)?
                || member["input_provenance_digest"] != hash_value(&data.provenance)?
                || member["deferred_bindings_digest"] != hash_value(&Value::Object(pending))?
            {
                return Err(Error("CORRUPT_STORE"));
            }
            if capture
                && payload["templates"]
                    .as_array()
                    .is_some_and(|templates| templates.len() == 1)
                && let Some(digest) = computed_digest.as_deref()
            {
                *captured_digest = cohorts::PendingDigest::computed(
                    definition,
                    p,
                    template,
                    verified.prepared(),
                    count,
                    digest,
                );
            }
            templates.push((admitted_template.into_template(), count));
        }
        read_operation::step(c, templates.len())?;
        if payload["format_version"] == 2 {
            let inventory = cohorts::historical_inventory(
                c,
                p,
                &initial,
                prior_inventory,
                cohorts::HistoricalInventoryInputs {
                    templates,
                    row_bytes,
                    payload,
                    admitted: &admitted,
                    profile_owner: static_plan.map(|plan| plan.profile_owner()),
                },
            )?;
            return Ok((Some(inventory), history));
        }
        let references = templates
            .iter()
            .map(|(template, count)| (template, *count))
            .collect::<Vec<_>>();
        // A single authenticated template already owns the complete original
        // graph envelope. Use its existing checked capacity path; composition
        // is only needed for cross-template incident-edge products.
        let graph = if let [(template, count)] = references.as_slice() {
            template.graph_envelope(*count, p, &mut |n| read_operation::step(c, n))?
        } else {
            admitted.composed(&references, &mut |n| read_operation::step(c, n))?
        };
        if payload["graph_envelope"]
            != object!({"nodes":graph.nodes.to_string(),"edges":graph.edges.to_string()})
        {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok((None, None))
    }
    fn read(&self, intent: &str) -> Result<Option<Value>, Error> {
        self.read_authenticated(intent, None)
    }
    fn read_authenticated(
        &self,
        intent: &str,
        fresh: Option<&PreparedWorkflowKeyedExpansions>,
    ) -> Result<Option<Value>, Error> {
        self.read_observed(intent, fresh, &mut |_, _, _, _| Ok(()))
    }
    fn read_observed(
        &self,
        intent: &str,
        fresh: Option<&PreparedWorkflowKeyedExpansions>,
        candidate_observer: &mut impl FnMut(&str, u64, &SealCandidate<'_>, &Value) -> Result<(), Error>,
    ) -> Result<Option<Value>, Error> {
        read_operation::bind_root(self.connection, self.profile, self.root)?;
        valid_intent(intent)?;
        require(self.root, self.profile)?;
        if let Some(cut) = self.cut {
            let sequence: Option<i64> = self
                .connection
                .query_row(
                    "SELECT committed_sequence FROM intents WHERE intent_id=?1",
                    [intent],
                    |r| r.get(0),
                )
                .optional()
                .map_err(db_error)?;
            if sequence.is_some_and(|sequence| sequence > cut) {
                return Ok(None);
            }
        }
        let Some((primary, sequence)) =
            receipt(self.connection, self.profile, intent, OPERATION, KIND)?
        else {
            return Ok(None);
        };
        let mut fields = vec![
            "intent_id",
            "record_id",
            "contract_id",
            "incarnation",
            "owner_generation",
            "committed_sequence",
            "template_count",
        ];
        if primary.get("execution_segment").is_some() {
            fields.push("execution_segment");
        }
        exact_fields(primary.as_object().ok_or(Error("CORRUPT_STORE"))?, &fields)?;
        let id = primary["record_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let (record, birth) = seal_record(self.connection, self.profile, id)?;
        if birth > sequence {
            return Err(Error("CORRUPT_STORE"));
        }
        let payload = &record["payload"];
        if payload["format_version"] == 2 {
            let workflow = payload["workflow"]["workflow_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            if let Some(context) = cohorts::context(self.connection, self.profile, workflow)?
                && context.is_historical()
            {
                return context.seal(self.connection, self.profile, intent);
            }
            let initial = workflows::initial(self.connection, self.profile, workflow)?
                .ok_or(Error("CORRUPT_STORE"))?;
            return cohorts::read_seal(
                self.connection,
                self.profile,
                self.root,
                &initial,
                intent,
                candidate_observer,
            );
        }
        let contract = WorkflowExpansionContract::parse(payload, self.profile.limits)?;
        declared_expansions::verify_seal(self.connection, self.profile, intent, payload)?;
        let templates = payload["templates"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?;
        let template_count_text = templates.len().to_string();
        if primary["contract_id"] != contract.contract_id()
            || primary["template_count"].as_str() != Some(template_count_text.as_str())
            || primary["incarnation"] != payload["workflow"]["incarnation"]
        {
            return Err(Error("CORRUPT_STORE"));
        }
        mapped_invocation_authority::for_workflow(
            self.connection,
            self.profile,
            &payload["workflow"],
            &primary,
            sequence,
        )?;
        let first: String = self
            .connection
            .query_row(
                "SELECT entity_id FROM facts WHERE sequence=?1 AND kind=?2",
                params![birth, KIND],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        let (birth_receipt, birth_sequence) =
            receipt(self.connection, self.profile, &first, OPERATION, KIND)?
                .ok_or(Error("CORRUPT_STORE"))?;
        let mut expected_birth = primary.clone();
        expected_birth["intent_id"] = first.into();
        expected_birth["committed_sequence"] = birth.to_string().into();
        expected_birth["owner_generation"] = payload["workflow"]["owner_generation"].clone();
        expected_birth
            .as_object_mut()
            .ok_or(Error("CORRUPT_STORE"))?
            .remove("execution_segment");
        mapped_invocation_authority::decorate_for_workflow(
            self.connection,
            self.profile,
            &payload["workflow"],
            &mut expected_birth,
            birth,
        )?;
        if birth_sequence != birth || birth_receipt != expected_birth {
            return Err(Error("CORRUPT_STORE"));
        }
        historical_sequences(payload, birth)?;
        let binding = bound_seal(
            self.connection,
            self.profile,
            payload["workflow"]["workflow_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
        )?
        .ok_or(Error("CORRUPT_STORE"))?;
        if binding.birth != birth
            || binding.record["record_id"] != id
            || self.cut.is_some_and(|cut| binding.sequence > cut)
        {
            return Err(Error("CORRUPT_STORE"));
        }
        if let Some(fresh) = fresh {
            // The writer has just revalidated this exact complete payload under
            // this operation. Still authenticate birth/receipts/slots here; do
            // not rescan all producer bytes a second time for content dedup.
            if WorkflowExpansionRecord::new(fresh.seal_contract(), self.profile.limits)?.record()
                != &*record
            {
                return Err(Error("CORRUPT_STORE"));
            }
            self.verify_fresh_history(fresh, birth)?;
        } else {
            self.verify_binding(
                payload,
                birth,
                &[],
                &mut |_, _| Ok(false),
                candidate_observer,
            )?;
        }
        for (index, member) in templates.iter().enumerate() {
            verify_slot(
                self.connection,
                self.profile,
                &record,
                member,
                (birth, index),
                self.cut,
            )?;
        }
        let result = object!({"record":&*record,"receipt":primary});
        read_operation::response(self.profile, &result)?;
        Ok(Some(result))
    }
}

#[cfg(test)]
mod metadata_sizing_tests {
    use super::*;

    #[test]
    fn size_only_metadata_keeps_limits_and_both_real_work_frontiers() {
        // Portable sizing/accounting only, never native producer authority.
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux-dx008.json"),
            true,
        )
        .unwrap();
        let c = Connection::open_in_memory().unwrap();
        let run = |value: &Value, offered: &OperationalProfile, allowance, encode| {
            let operation =
                read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
            let remaining = read_operation::remaining_work(&c);
            read_operation::step(&c, remaining - allowance).unwrap();
            let read = || charge_metadata_sizing(&c, offered, value);
            let result = if encode {
                with_encoded_metadata_sizing(read)
            } else {
                read()
            };
            let work = allowance - read_operation::remaining_work(&c);
            (result, work, operation.finish(&c, Ok(())))
        };
        for value in [
            Value::Null,
            object!({}),
            object!([[], {}, null]),
            object!({"z":"escaped\n\"\\", "𐀀":["é", true], "\u{e000}":"x".repeat(1024)}),
        ] {
            let bytes = canonical(&value, &p).unwrap().len();
            let measured = identity::canonical_measure(&value, p.limits).unwrap();
            assert_eq!(measured.bytes(), bytes);
            assert!(measured.work_units() <= bytes);
            for (encode, cost) in [(true, bytes), (false, measured.work_units())] {
                for allowance in [0, cost - 1, cost, cost + 1] {
                    let (result, work, latch) = run(&value, &p, allowance, encode);
                    if allowance < cost {
                        assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
                        assert_eq!(latch, Err(Error("RESOURCE_LIMIT")));
                    } else {
                        assert_eq!(result, Ok(()));
                        assert_eq!(latch, Ok(()));
                        assert_eq!(work, cost);
                    }
                }
            }
            for (field, limit) in [
                ("bytes", 0),
                ("bytes", bytes - 1),
                ("depth", 0),
                ("nodes", 0),
                ("nodes", 1),
                ("integer_digits", 0),
            ] {
                let mut restricted = p.clone();
                match field {
                    "bytes" => restricted.limits.bytes = limit,
                    "depth" => restricted.limits.depth = limit,
                    "nodes" => restricted.limits.nodes = limit,
                    "integer_digits" => restricted.limits.integer_digits = limit,
                    _ => unreachable!(),
                }
                let original = run(&value, &restricted, p.limits.nodes, true);
                let direct = run(&value, &restricted, p.limits.nodes, false);
                assert_eq!(original.0, direct.0, "{field}={limit}");
                assert_eq!(original.2, direct.2);
                assert!(direct.1 <= original.1);
            }
        }
    }
}
