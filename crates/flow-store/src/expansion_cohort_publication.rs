//! Native cohort metadata and contextual complete-prefix validation. Metadata
//! alone is not a discovery/candidate/all-allocation or execution proof.
use super::*;

/// Membership data is not candidate authority. Raw owners never dereference to
/// Value; the legacy variant is selected only when raw storage is more costly.
#[derive(Clone)]
pub(in crate::workspace) enum Membership {
    Raw(
        std::sync::Arc<expansion_children::AllocationReceipt>,
        std::sync::Arc<std::sync::OnceLock<read_operation::ReadValue>>,
    ),
    Legacy(Box<read_operation::ReadValue>),
}

impl Membership {
    // Compatibility DATA for an actual tree consumer, shared by this exact raw
    // owner only. Callers have checked the context's profile/origin or are inside
    // its original prefix validation. This cell never stores validation results,
    // absence or authority, and is discarded with the operation's cohort.
    fn owned_data(
        &self,
        c: &Connection,
        p: &OperationalProfile,
    ) -> Result<read_operation::ReadValue, Error> {
        match self {
            Self::Legacy(value) => Ok((**value).clone()),
            Self::Raw(raw, data) => {
                if let Some(value) = data.get() {
                    return Ok(value.clone());
                }
                read_operation::step(c, 0)?;
                let value = raw.to_value(p)?;
                read_operation::step(c, 0)?;
                let _ = data.set(value);
                data.get().cloned().ok_or(Error("CORRUPT_STORE"))
            }
        }
    }

    fn string(&self, index: usize) -> Result<std::borrow::Cow<'_, str>, Error> {
        const FIELDS: [&str; 9] = [
            "workflow_id",
            "seal_id",
            "template_path",
            "ordinal",
            "row",
            "task",
            "command_id",
            "incarnation",
            "owner_generation",
        ];
        match self {
            Self::Raw(raw, _) => raw.member_string(index),
            Self::Legacy(value) => value["child"][FIELDS[index]]
                .as_str()
                .map(std::borrow::Cow::Borrowed)
                .ok_or(Error("CORRUPT_STORE")),
        }
    }
    pub(in crate::workspace) fn command(&self) -> Result<std::borrow::Cow<'_, str>, Error> {
        self.string(6)
    }
    fn sequence(&self) -> Result<i64, Error> {
        match self {
            Self::Raw(raw, _) => Ok(raw.sequence()),
            Self::Legacy(value) => value["committed_sequence"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .ok_or(Error("CORRUPT_STORE")),
        }
    }
    fn encoded_bytes(&self) -> Result<usize, Error> {
        match self {
            Self::Raw(raw, _) => Ok(raw.encoded_bytes()),
            Self::Legacy(v) => v.encoded_bytes(),
        }
    }
    fn allocation_encoding(&self) -> Result<&expansion_children::AllocationEncoding, Error> {
        match self {
            Self::Raw(raw, _) => Ok(raw.allocation_encoding()),
            Self::Legacy(v) => v.allocation_encoding(),
        }
    }
    fn allocation_slot_encoding(&self) -> Option<&expansion_children::AllocationSlotEncoding> {
        match self {
            Self::Raw(raw, _) => Some(raw.allocation_slot_encoding()),
            Self::Legacy(v) => v.allocation_slot_encoding(),
        }
    }
    fn slot_key(&self, p: &OperationalProfile) -> Result<String, Error> {
        match self {
            Self::Raw(raw, _) => raw.slot_key(p),
            Self::Legacy(v) => expansion_children::slot_key(&v["child"], p),
        }
    }
}

#[cfg(test)]
#[path = "routing_context_independent_tests.rs"]
mod routing_context_independent_tests;

#[cfg(test)]
#[path = "cohort_scope_author_tests.rs"]
mod cohort_scope_author_tests;

#[cfg(test)]
#[path = "history_raw_membership_tests.rs"]
mod history_raw_membership_tests;

pub(super) const SLOT_OPERATION: &str = "reserve_workflow_expansion_cohort_template";
pub(super) const SLOT_KIND: &str = "WORKFLOW_EXPANSION_COHORT_TEMPLATE_RESERVED";
pub(super) const BINDING_KIND: &str = "WORKFLOW_EXPANSION_COHORT_BOUND";

/// Complete candidate rows for one historical cohort, not native child authority.
/// Only the historical producer/DATA/candidate verifier constructs this carrier.
/// Keep each cohort's own members, not its cumulative sum, to count occurrences
/// once when another cohort extends the inventory.
pub(super) struct CandidateInventory {
    definition_id: Value,
    workflow_id: Value,
    profile: std::sync::Arc<OperationalProfile>,
    templates: Vec<(flow_model::expansion_template::KeyedTemplate, u64)>,
    row_bytes: u64,
}

/// Fixed metadata from a fresh, actually computed candidate stream. Pending is
/// not consumable: the complete native prefix must still return successfully.
pub(super) struct PendingDigest {
    member: usize,
    profile: usize,
    count: u64,
    contract: [u8; 80],
    rows: [u8; 71],
    digest: [u8; 71],
}

/// Pure candidate-hash v1 computation only. Weak handles do not extend any JSON,
/// template, receipt, profile-payload, history or native-authority lifetime.
pub(in crate::workspace) struct PureCompletionLoan {
    data: PendingDigest,
    owner: std::sync::Weak<Value>,
    profile: std::sync::Weak<OperationalProfile>,
    invocation: read_operation::PureInvocationGuard,
}

// Source-operation proxy, not CPU instructions: fixed-shell moves count as one
// source operation; byte copies/comparisons and bounded format scans count by
// byte. Copies293 (source222 + offered digest71) + prefixes30 + hex192 +
// comparisons151 + guards96 + <=40 HOF/transfer boundaries*4 + error/refcount/
// drop64 + hash-mode/framing64 + pad38. Replaces only an old first body debit
// >=1088, never a constructor/candidate/RAW operation or an earlier native error.
pub(super) const DIGEST_LOAN_WORK: usize = 293 + 30 + 192 + 151 + 96 + 160 + 64 + 64 + 38;
// Each later row keeps key/framing debits and pays its new mode-control shell.
// A validated candidate necessarily contains canonical `bindings` and `path`
// members (>=25 body bytes), so this cannot exceed its old body+8 checkpoint.
pub(super) const DIGEST_ROW_WORK: usize = 16;

/// Fixed requested metadata/backing component, not compiler spills, allocator
/// overhead or RSS. Weak backing cells can outlive strong payloads; those
/// payloads cannot. The multiplier covers pending/positive/offered copies and
/// synchronous forwarding/error/drop frames; no size depends on rows or trees.
#[cfg(test)]
pub(super) fn digest_loan_fixed_bytes() -> usize {
    8 * std::mem::size_of::<Option<PendingDigest>>()
        + 8 * std::mem::size_of::<Option<PureCompletionLoan>>()
        + 8 * std::mem::size_of::<Option<[u8; 71]>>()
        + std::mem::size_of::<Value>()
        + std::mem::size_of::<OperationalProfile>()
        + read_operation::PureInvocationGuard::fixed_backing_bytes()
        + 4 * std::mem::size_of::<usize>()
        + 64 * std::mem::size_of::<usize>()
}

fn fixed_digest<const N: usize>(value: &str, prefix: &[u8]) -> Option<[u8; N]> {
    let bytes = value.as_bytes();
    if bytes.len() != N
        || !bytes.starts_with(prefix)
        || !bytes[prefix.len()..]
            .iter()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        return None;
    }
    bytes.try_into().ok()
}

impl PendingDigest {
    pub(super) fn computed(
        definition: &Value,
        profile: &OperationalProfile,
        template: &flow_model::expansion_template::KeyedTemplate,
        prepared: &PreparedKeyedDiscovery,
        count: u64,
        digest: &str,
    ) -> Option<Self> {
        let count = u64::try_from(prepared.summary().rows)
            .ok()
            .filter(|actual| *actual > 0 && *actual == count)?;
        Some(Self {
            member: std::ptr::from_ref(definition) as usize,
            profile: std::ptr::from_ref(profile) as usize,
            count,
            contract: fixed_digest(template.contract_id(), b"contract:sha256:")?,
            rows: fixed_digest(&prepared.summary().rows_digest, b"sha256:")?,
            digest: fixed_digest(digest, b"sha256:")?,
        })
    }
}

impl PureCompletionLoan {
    pub(super) fn digest(&self) -> [u8; 71] {
        self.data.digest
    }
    pub(super) fn owners_match(
        &self,
        c: &Connection,
        definition: &Value,
        profile: &OperationalProfile,
    ) -> bool {
        self.invocation.matches(c)
            && self.data.member == std::ptr::from_ref(definition) as usize
            && self.data.profile == std::ptr::from_ref(profile) as usize
            && self.owner.upgrade().is_some()
            && self
                .profile
                .upgrade()
                .is_some_and(|owner| std::ptr::eq(&*owner, profile))
    }

    pub(super) fn matches(
        &self,
        c: &Connection,
        definition: &Value,
        profile: &OperationalProfile,
        template: &flow_model::expansion_template::KeyedTemplate,
        prepared: &PreparedKeyedDiscovery,
        count: u64,
    ) -> bool {
        self.owners_match(c, definition, profile)
            && u64::try_from(prepared.summary().rows).ok() == Some(self.data.count)
            && self.computation_matches(
                template.contract_id(),
                &prepared.summary().rows_digest,
                count,
            )
    }

    fn computation_matches(&self, contract: &str, rows: &str, count: u64) -> bool {
        count == self.data.count
            && contract.as_bytes() == self.data.contract
            && rows.as_bytes() == self.data.rows
    }
}

#[cfg(test)]
thread_local! {
    static COMPARE_SHARED_INVENTORY_PROFILE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
pub(in crate::workspace) fn with_inventory_profile_comparison<T>(read: impl FnOnce() -> T) -> T {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            COMPARE_SHARED_INVENTORY_PROFILE.with(|flag| flag.set(self.0));
        }
    }
    let _restore = Restore(COMPARE_SHARED_INVENTORY_PROFILE.with(|flag| flag.replace(true)));
    read()
}

pub(super) struct InventoryTotals {
    pub(super) candidate_count: u64,
    pub(super) row_bytes: u64,
    pub(super) graph: flow_model::expansion_template::GraphEnvelope,
}

/// Native preparation inputs, not a launch/publication permit. A held public
/// candidate is always freshly prepared again by the writer.
pub(in crate::workspace) struct CohortInputs {
    prior: Vec<CandidateInventory>,
    generation: Value,
    context: std::sync::Arc<CohortContext>,
}

impl CohortInputs {
    pub(in crate::workspace) fn prepare(
        c: &Connection,
        p: &OperationalProfile,
        root: &Root,
        initial: &WorkflowInitialView,
        requests: &[KeyedExpansionRequest<'_>],
    ) -> Result<Self, Error> {
        let prefix =
            validate_bound_prefix(c, p, root, initial, None, true, &mut |_, _, _, _, _| Ok(()))?;
        let bindings = &prefix.context.bindings;
        let roles = initial
            .get("declared_expansions")
            .ok_or(Error("CORRUPT_STORE"))?;
        let cohort = roles["cohorts"]
            .as_array()
            .and_then(|cohorts| cohorts.get(bindings.len()))
            .ok_or(Error("WORKFLOW_EXPANSION_ALREADY_SEALED"))?;
        let expected = cohort["templates"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?;
        if requests.len() != expected.len() {
            return Err(Error("DECLARED_EXPANSION_BATCH_MISMATCH"));
        }
        let requested: std::collections::BTreeMap<_, _> = requests
            .iter()
            .map(|request| (request.template_path, request.discovery_intent))
            .collect();
        if requested.len() != requests.len() {
            return Err(Error("DUPLICATE_EXPANSION_TEMPLATE"));
        }
        for path in expected {
            let path = path.as_str().ok_or(Error("CORRUPT_STORE"))?;
            read_operation::step(c, path.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
            if requested.get(path).copied() != roles["templates"][path]["discovery_intent"].as_str()
            {
                return Err(Error("DECLARED_EXPANSION_BATCH_MISMATCH"));
            }
        }
        let mut references = Vec::new();
        for (index, binding) in bindings.iter().enumerate() {
            references.push(
                object!({"index":index.to_string(),"seal_id":binding.record["record_id"],
                "seal_intent":binding.intent,"binding_sequence":binding.sequence.to_string()}),
            );
        }
        let generation = object!({"plan_digest":roles["plan_digest"],"index":bindings.len().to_string(),"prior_seals":references});
        charge_metadata_sizing(c, p, &generation)?;
        Ok(Self {
            prior: prefix.inventory,
            generation,
            context: prefix.context,
        })
    }

    pub(in crate::workspace) fn totals(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        initial: &WorkflowInitialView,
        current: &[PreparedWorkflowKeyedExpansion],
    ) -> Result<(Value, flow_model::expansion_template::GraphEnvelope), Error> {
        let mut row_bytes = 0u64;
        let mut templates = Vec::new();
        for member in current {
            read_operation::step(c, 1)?;
            let expansion = member.expansion();
            row_bytes = row_bytes
                .checked_add(
                    u64::try_from(expansion.canonical_row_bytes())
                        .map_err(|_| Error("RESOURCE_LIMIT"))?,
                )
                .ok_or(Error("RESOURCE_LIMIT"))?;
            templates.push((
                expansion.template(),
                u64::try_from(expansion.candidate_count()).map_err(|_| Error("RESOURCE_LIMIT"))?,
            ));
        }
        let totals = cumulative_inventory(c, p, initial, &self.prior, &templates, row_bytes)?;
        Ok((
            object!({"candidate_count":totals.candidate_count.to_string(),"row_bytes":totals.row_bytes.to_string()}),
            totals.graph,
        ))
    }

    pub(in crate::workspace) fn generation(&self) -> &Value {
        &self.generation
    }
    pub(in crate::workspace) fn with_context<T>(
        &self,
        c: &Connection,
        visit: impl FnOnce() -> Result<T, Error>,
    ) -> Result<T, Error> {
        read_operation::with_cohort_context(c, std::sync::Arc::clone(&self.context), visit)
    }
}

pub(super) fn cumulative_inventory(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    prior: &[CandidateInventory],
    current: &[(&flow_model::expansion_template::KeyedTemplate, u64)],
    current_row_bytes: u64,
) -> Result<InventoryTotals, Error> {
    cumulative_inventory_with_graph(
        c,
        p,
        initial,
        prior,
        current,
        current_row_bytes,
        |members| {
            flow_model::expansion_template::GraphEnvelope::composed(
                &initial["construction"]["definition"],
                members,
                p,
                &mut |n| read_operation::step(c, n),
            )
        },
    )
}

fn cumulative_inventory_with_graph(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    prior: &[CandidateInventory],
    current: &[(&flow_model::expansion_template::KeyedTemplate, u64)],
    current_row_bytes: u64,
    graph: impl FnOnce(
        &[(&flow_model::expansion_template::KeyedTemplate, u64)],
    ) -> Result<flow_model::expansion_template::GraphEnvelope, Error>,
) -> Result<InventoryTotals, Error> {
    let definition = &initial["construction"]["definition"];
    let mut members = Vec::new();
    let mut paths = std::collections::BTreeSet::new();
    let mut candidate_count = 0u64;
    let mut row_bytes = current_row_bytes;
    for inventory in prior {
        // A historical inventory already retains this immutable whole profile.
        // Comparing that exact owner needs neither serialization scratch nor a
        // payload walk. Distinct offers retain the original debit/checkpoint,
        // including canonicalization failure before Definition/workflow errors.
        charge_inventory_profile_comparison(c, &inventory.profile, p)?;
        if inventory.definition_id != definition["record_id"]
            || inventory.workflow_id != initial["command"]["command_id"]
            || !read_operation::same_profile(&inventory.profile, p)
        {
            return Err(Error("CORRUPT_STORE"));
        }
        row_bytes = row_bytes
            .checked_add(inventory.row_bytes)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        members.extend(
            inventory
                .templates
                .iter()
                .map(|(template, count)| (template, *count)),
        );
    }
    members.extend_from_slice(current);
    for (template, count) in &members {
        let path = template.payload()["task_path"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        read_operation::step(c, path.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
        if !paths.insert(path) {
            return Err(Error("CORRUPT_STORE"));
        }
        candidate_count = candidate_count
            .checked_add(*count)
            .ok_or(Error("RESOURCE_LIMIT"))?;
    }
    if candidate_count > u64::try_from(p.limit("map_keys")?).map_err(|_| Error("RESOURCE_LIMIT"))?
        || row_bytes
            > u64::try_from(p.limit("map_total_bytes")?).map_err(|_| Error("RESOURCE_LIMIT"))?
        || row_bytes
            > u64::try_from(p.limit("staging_bytes")?).map_err(|_| Error("RESOURCE_LIMIT"))?
    {
        #[cfg(test)]
        super::author_permission_controls::authority_bounds_controls::inventory_refusal(
            candidate_count,
            row_bytes,
        );
        return Err(Error("RESOURCE_LIMIT"));
    }
    // Never use the one-current-template fast path here: it would omit every
    // earlier occurrence and its incident edges. Allocations are a subset, not
    // additional graph/candidate inventory.
    let graph = graph(&members)?;
    Ok(InventoryTotals {
        candidate_count,
        row_bytes,
        graph,
    })
}

fn charge_inventory_profile_comparison(
    c: &Connection,
    profile: &OperationalProfile,
    offered: &OperationalProfile,
) -> Result<(), Error> {
    let shared = std::ptr::eq(profile, offered);
    #[cfg(test)]
    let shared = shared && !COMPARE_SHARED_INVENTORY_PROFILE.with(std::cell::Cell::get);
    if shared {
        return Ok(());
    }
    read_operation::step(
        c,
        canonical(&profile.payload, offered)?
            .len()
            .checked_add(profile.profile_id.len())
            .and_then(|n| n.checked_add(profile.selected_store.len()))
            .and_then(|n| n.checked_add(profile.target_identity.len()))
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )
}

pub(super) struct HistoricalInventoryInputs<'a, 'definition> {
    pub templates: Vec<(flow_model::expansion_template::KeyedTemplate, u64)>,
    pub row_bytes: u64,
    pub payload: &'a Value,
    pub admitted: &'a flow_model::expansion_template::ValidatedExpansionDefinition<'definition>,
    pub profile_owner: Option<std::sync::Arc<OperationalProfile>>,
}

pub(super) fn historical_inventory(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    prior: &[CandidateInventory],
    inputs: HistoricalInventoryInputs<'_, '_>,
) -> Result<CandidateInventory, Error> {
    let HistoricalInventoryInputs {
        templates,
        row_bytes,
        payload,
        admitted,
        profile_owner,
    } = inputs;
    let references: Vec<_> = templates
        .iter()
        .map(|(template, count)| (template, *count))
        .collect();
    let totals =
        cumulative_inventory_with_graph(c, p, initial, prior, &references, row_bytes, |members| {
            admitted.composed(members, &mut |n| read_operation::step(c, n))
        })?;
    if payload["aggregate"]
        != object!({"candidate_count":totals.candidate_count.to_string(),"row_bytes":totals.row_bytes.to_string()})
        || payload["graph_envelope"]
            != object!({"nodes":totals.graph.nodes.to_string(),"edges":totals.graph.edges.to_string()})
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let profile = if let Some(profile) = profile_owner {
        profile
    } else {
        read_operation::step(
            c,
            canonical(&p.payload, p)?
                .len()
                .checked_mul(2)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        std::sync::Arc::new(p.clone())
    };
    let reserve = std::mem::size_of::<std::sync::Arc<OperationalProfile>>()
        .checked_add(canonical(&initial["command"]["command_id"], p)?.len())
        .and_then(|n| {
            n.checked_add(
                canonical(&initial["construction"]["definition"]["record_id"], p)
                    .ok()?
                    .len(),
            )
        })
        .ok_or(Error("RESOURCE_LIMIT"))?;
    read_operation::step(c, reserve.checked_mul(2).ok_or(Error("RESOURCE_LIMIT"))?)?;
    Ok(CandidateInventory {
        definition_id: initial["construction"]["definition"]["record_id"].clone(),
        workflow_id: initial["command"]["command_id"].clone(),
        profile,
        templates,
        row_bytes,
    })
}

#[cfg(test)]
mod inventory_profile_tests {
    use super::*;

    #[test]
    fn shared_inventory_profile_avoids_only_its_actual_comparison() {
        // Bookkeeping only: this does not create a native inventory or authority.
        let p = std::sync::Arc::new(
            flow_model::profile::parse(
                include_bytes!("../../../profiles/candidates/builder-linux-dx008.json"),
                true,
            )
            .unwrap(),
        );
        let c = Connection::open_in_memory().unwrap();
        let run = |offered: &OperationalProfile, allowance: usize| {
            let operation =
                read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
            let remaining = read_operation::remaining_work(&c);
            read_operation::step(&c, remaining - allowance).unwrap();
            let result = charge_inventory_profile_comparison(&c, &p, offered).and_then(|()| {
                if read_operation::same_profile(&p, offered) {
                    Ok(())
                } else {
                    Err(Error("CORRUPT_STORE"))
                }
            });
            let work = allowance - read_operation::remaining_work(&c);
            // finish must retain a failed debit even if a caller ignores it.
            let latch = operation.finish(&c, Ok(()));
            (result, work, latch)
        };
        let charge = canonical(&p.payload, &p).unwrap().len()
            + p.profile_id.len()
            + p.selected_store.len()
            + p.target_identity.len();
        let copied = (*p).clone();
        let original = with_inventory_profile_comparison(|| run(&p, p.limits.nodes));
        let shared = run(&p, p.limits.nodes);
        assert_eq!(original.0, shared.0);
        assert_eq!(original.1 - shared.1, charge);
        assert_eq!(shared.1, 0);
        for allowance in [0, charge - 1, charge, charge + 1] {
            let original = with_inventory_profile_comparison(|| run(&p, allowance));
            let distinct = run(&copied, allowance);
            assert_eq!(original, distinct, "distinct offers keep original boundary");
            assert!(run(&p, allowance).0.is_ok());
            if allowance < charge {
                assert_eq!(original.0, Err(Error("RESOURCE_LIMIT")));
                assert_eq!(original.2, Err(Error("RESOURCE_LIMIT")));
            } else {
                assert!(original.0.is_ok());
                assert_eq!(original.2, Ok(()));
            }
        }
        let mut different = copied.clone();
        different.query_bytes -= 1;
        assert_eq!(different.profile_id, p.profile_id);
        assert_eq!(run(&different, charge - 1).0, Err(Error("RESOURCE_LIMIT")));
        assert_eq!(run(&different, charge).0, Err(Error("CORRUPT_STORE")));
    }
}

/// Exact initial-role selection for one typed seal. The native initial reader
/// authenticates Definition/profile/commands and rederives all roles first.
/// Fields are private; portable metadata alone cannot construct this namespace.
pub(super) struct Namespace<'a> {
    workflow: &'a str,
    plan_digest: &'a str,
    index: String,
    seal_intent: &'a str,
}

impl<'a> Namespace<'a> {
    pub(super) fn for_contract(
        c: &Connection,
        p: &OperationalProfile,
        initial: &'a WorkflowInitialView,
        contract: &WorkflowExpansionContract,
        intent: &str,
    ) -> Result<Self, Error> {
        let payload = contract.payload();
        let generation = contract.generation().ok_or(Error("CORRUPT_STORE"))?;
        let roles = initial
            .get("declared_expansions")
            .ok_or(Error("CORRUPT_STORE"))?;
        if initial["construction"]["definition"]["payload"]["keyed_expansions"]["format_version"]
            != 2
            || roles["format_version"] != 2
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let workflow = initial["command"]["command_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let plan_digest = roles["plan_digest"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let index = usize::try_from(generation.index()).map_err(|_| Error("CORRUPT_STORE"))?;
        let cohort = roles["cohorts"]
            .as_array()
            .and_then(|cohorts| cohorts.get(index))
            .ok_or(Error("CORRUPT_STORE"))?;
        let seal_intent = cohort["seal_intent"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let members = payload["templates"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?;
        let paths = cohort["templates"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?;
        if payload["workflow"]["workflow_id"] != workflow
            || generation.plan_digest() != plan_digest
            || seal_intent != intent
            || cohort["index"].as_str() != Some(index.to_string().as_str())
            || members.len() != paths.len()
        {
            return Err(Error("DECLARED_EXPANSION_BATCH_MISMATCH"));
        }
        let construction = &initial["construction"];
        let expected_workflow = object!({"workflow_id":workflow,"run_id":initial["records"]["run"]["record_id"],
            "plan_id":initial["records"]["plan"]["record_id"],"committed_sequence":initial["committed_sequence"],
            "workspace_id":initial["command"]["workspace"],"incarnation":initial["incarnation"],
            "owner_generation":initial["owner_generation"],"profile_id":p.profile_id});
        let expected_construction = object!({"intent_id":construction["intent_id"],
            "request_digest":construction["request_digest"],"committed_sequence":construction["committed_sequence"],
            "definition_id":construction["definition"]["record_id"],"source_map_id":construction["source_map"]["record_id"]});
        if payload["workflow"] != expected_workflow
            || payload["construction"] != expected_construction
            || payload["environment_id"] != initial["records"]["run"]["payload"]["environment_id"]
        {
            return Err(Error("CORRUPT_STORE"));
        }
        for (member, path) in members.iter().zip(paths) {
            let path = path.as_str().ok_or(Error("CORRUPT_STORE"))?;
            read_operation::step(c, path.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
            let role = roles["templates"].get(path).ok_or(Error("CORRUPT_STORE"))?;
            if member["task_path"] != path
                || member["command_id"] != role["template_command_id"]
                || member["discovery_intent"] != role["discovery_intent"]
            {
                return Err(Error("DECLARED_EXPANSION_BATCH_MISMATCH"));
            }
        }
        Ok(Self {
            workflow,
            plan_digest,
            index: index.to_string(),
            seal_intent,
        })
    }

    pub(super) fn binding_key(&self) -> String {
        format!(
            "declared-keyed-cohort-binding:{}:{}",
            self.workflow, self.index
        )
    }

    pub(super) fn decorate_slot(&self, slot: &mut Value) -> Result<(), Error> {
        let slot = slot.as_object_mut().ok_or(Error("CORRUPT_STORE"))?;
        slot.insert(
            "kind".into(),
            object!("WORKFLOW_EXPANSION_COHORT_TEMPLATE_SLOT:2"),
        );
        slot.insert("plan_digest".into(), object!(self.plan_digest));
        slot.insert("cohort_index".into(), object!(self.index));
        Ok(())
    }

    pub(super) fn decorate_binding(&self, binding: &mut Value) -> Result<(), Error> {
        let binding = binding.as_object_mut().ok_or(Error("CORRUPT_STORE"))?;
        binding.insert(
            "kind".into(),
            object!("WORKFLOW_EXPANSION_COHORT_BINDING:2"),
        );
        binding.insert("plan_digest".into(), object!(self.plan_digest));
        binding.insert("cohort_index".into(), object!(self.index));
        Ok(())
    }

    pub(super) fn require_unused(&self, c: &Connection) -> Result<(), Error> {
        // A fresh INSERT must never conceal an earlier projection version or a
        // differently named/versioned index occupying the same exact namespace.
        let key = self.binding_key();
        read_operation::step(c, key.len())?;
        let present: bool = c
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM read_projection_versions WHERE entity_key=?1)",
                [&key],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        if present {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(())
    }

    pub(super) fn require_next(
        &self,
        c: &Connection,
        contract: &WorkflowExpansionContract,
        prefix: &[BindingMetadata],
    ) -> Result<(), Error> {
        let generation = contract.generation().ok_or(Error("CORRUPT_STORE"))?;
        if generation.index() != u64::try_from(prefix.len()).map_err(|_| Error("RESOURCE_LIMIT"))?
            || generation.prior_seals().len() != prefix.len()
        {
            return Err(Error("CORRUPT_STORE"));
        }
        for (reference, prior) in generation.prior_seals().iter().zip(prefix) {
            read_operation::step(c, 1)?;
            if reference.seal_id()
                != prior.record["record_id"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?
                || reference.seal_intent() != prior.intent
                || i64::try_from(reference.binding_sequence()).ok() != Some(prior.sequence)
            {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        self.require_unused(c)
    }
}

/// Metadata-only result. It cannot authorize a child or supply aggregate/graph
/// inventory. Candidate/producer/DATA and ALL allocation proofs remain required.
#[derive(Clone)]
pub(super) struct BindingMetadata {
    record: read_operation::ReadValue,
    contract: std::sync::Arc<WorkflowExpansionContract>,
    retained_bytes: usize,
    intent: String,
    birth: i64,
    sequence: i64,
}

/// Metadata DATA only. The ascending native walk controls the visible prefix;
/// retaining the full immutable owner must never expose later bindings.
#[derive(Clone)]
struct BindingPrefix {
    owner: std::sync::Arc<Vec<BindingMetadata>>,
    end: usize,
}

impl BindingPrefix {
    fn new(bindings: Vec<BindingMetadata>) -> Self {
        let end = bindings.len();
        Self {
            owner: std::sync::Arc::new(bindings),
            end,
        }
    }

    fn prefix(&self, end: usize) -> Result<Self, Error> {
        if end > self.end {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(Self {
            owner: std::sync::Arc::clone(&self.owner),
            end,
        })
    }
}

impl std::ops::Deref for BindingPrefix {
    type Target = [BindingMetadata];
    fn deref(&self) -> &Self::Target {
        &self.owner[..self.end]
    }
}

#[cfg(test)]
thread_local! {
    static COPY_BINDING_PREFIXES: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
pub(in crate::workspace) fn with_copied_binding_prefixes<T>(read: impl FnOnce() -> T) -> T {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            COPY_BINDING_PREFIXES.with(|flag| flag.set(self.0));
        }
    }
    let _restore = Restore(COPY_BINDING_PREFIXES.with(|flag| flag.replace(true)));
    read()
}

/// Native operation-local evidence, never a public candidate or execution token.
/// Only the ascending complete-prefix walk constructs a context. Historical
/// contexts contain already verified ancestors, not the cohort being verified.
pub(in crate::workspace) struct CohortContext {
    origin: read_operation::CohortOrigin,
    initial: WorkflowInitialView,
    operation_cut: i64,
    evidence_cut: i64,
    bindings: BindingPrefix,
    children: Vec<read_operation::ReadValue>,
    // Complete current allocation membership, not candidate or physical proof.
    // Distinct from `children`, which contains only candidate-checked ancestors.
    memberships: Option<std::sync::Arc<Vec<Membership>>>,
    candidates: Vec<std::sync::Arc<NativeCandidate>>,
    histories: Vec<std::sync::Arc<workflows::ValidatedHistory>>,
    // At most the last static foreign initial already authenticated by the
    // complete namespace scan. Never foreign prefix/readiness/producer authority.
    foreign_initial: Option<WorkflowInitialView>,
}

#[cfg(test)]
#[path = "author_membership_controls.rs"]
mod author_membership_controls;

/// Only constructed from a native candidate callback, never an allocation or a
/// portable cardinality claim. Shared solely within the existing operation.
struct NativeCandidate {
    seal_id: String,
    path: String,
    ordinal: u64,
    contents: CandidateContents,
}

enum CandidateContents {
    // Only after equality with the newly validated native candidate/physical row.
    // The entire allocation owner is already covered by retained_bytes below.
    Allocated(read_operation::ReadValue),
    Unallocated { task: Value, row: Value },
}

impl NativeCandidate {
    fn task(&self) -> &Value {
        match &self.contents {
            CandidateContents::Allocated(child) => &child["child"]["task"],
            CandidateContents::Unallocated { task, .. } => task,
        }
    }
    fn row(&self) -> &Value {
        match &self.contents {
            CandidateContents::Allocated(child) => &child["child"]["row"],
            CandidateContents::Unallocated { row, .. } => row,
        }
    }
}

#[cfg(test)]
#[derive(Clone, Copy, Default, Debug)]
pub(in crate::workspace) struct MembershipGateProbe {
    pub(in crate::workspace) copy_visits: usize,
    pub(in crate::workspace) copy_guard_checks: usize,
    pub(in crate::workspace) binding_walks: usize,
    pub(in crate::workspace) raw_retained: usize,
    pub(in crate::workspace) legacy_retained: usize,
    // Inclusive totals for completed native prefix calls, not CPU or memory.
    pub(in crate::workspace) prefix_calls: usize,
    pub(in crate::workspace) metadata_work: usize,
    pub(in crate::workspace) allocation_namespace_work: usize,
    pub(in crate::workspace) binding_replay_work: usize,
    pub(in crate::workspace) foreign_projection_matches: usize,
}

#[cfg(test)]
thread_local! {
    static MEMBERSHIP_GATE_PROBE: std::cell::Cell<MembershipGateProbe> = const {
        std::cell::Cell::new(MembershipGateProbe { copy_visits: 0, copy_guard_checks: 0, binding_walks: 0, raw_retained: 0, legacy_retained: 0, prefix_calls: 0, metadata_work: 0, allocation_namespace_work: 0, binding_replay_work: 0, foreign_projection_matches: 0 })
    };
}

#[cfg(test)]
pub(in crate::workspace) fn take_membership_gate_probe() -> MembershipGateProbe {
    MEMBERSHIP_GATE_PROBE.with(std::cell::Cell::take)
}

/// Bound our new retained JSON copies, not just their encoded lengths. For the
/// pinned std BTreeMap representation reserve a full 16-slot node per entry plus
/// a root (its actual node capacity is eleven). Count nested containers and
/// string storage separately; intentional overcount is not an allocator claim.
fn candidate_copy_bytes(
    c: &Connection,
    p: &OperationalProfile,
    value: &Value,
    depth: usize,
) -> Result<usize, Error> {
    #[cfg(test)]
    MEMBERSHIP_GATE_PROBE.with(|counter| {
        let mut probe = counter.get();
        probe.copy_visits += 1;
        counter.set(probe);
    });
    read_operation::step(c, 1)?;
    if depth > p.limits.depth {
        return Err(read_operation::resource_limit(c));
    }
    let mut bytes = std::mem::size_of::<Value>();
    let mut add = |n| -> Result<(), Error> {
        bytes = bytes.checked_add(n).ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(())
    };
    match value {
        Value::String(text) => {
            read_operation::step(c, text.len())?;
            add(text.capacity())?;
        }
        Value::Array(values) => {
            add(values
                .capacity()
                .checked_mul(std::mem::size_of::<Value>())
                .ok_or(Error("RESOURCE_LIMIT"))?)?;
            for value in values {
                add(candidate_copy_bytes(
                    c,
                    p,
                    value,
                    depth.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?,
                )?)?;
            }
        }
        Value::Object(values) => {
            let node = 16usize
                .checked_mul(std::mem::size_of::<(String, Value, usize)>())
                .ok_or(Error("RESOURCE_LIMIT"))?;
            add(values
                .len()
                .checked_add(1)
                .and_then(|n| n.checked_mul(node))
                .ok_or(Error("RESOURCE_LIMIT"))?)?;
            for (key, value) in values {
                read_operation::step(c, key.len())?;
                add(key.capacity())?;
                add(candidate_copy_bytes(
                    c,
                    p,
                    value,
                    depth.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?,
                )?)?;
            }
        }
        _ => (),
    }
    Ok(bytes)
}

fn charge_raw_membership(
    c: &Connection,
    p: &OperationalProfile,
    stats: json::StructuralStats,
) -> Result<(), Error> {
    read_operation::step(c, stats.work_units()?)?;
    if stats
        .max_depth()
        .checked_add(1)
        .is_none_or(|depth| depth > p.limits.depth)
    {
        return Err(read_operation::resource_limit(c));
    }
    Ok(())
}

pub(in crate::workspace) struct GenerationClosure {
    plan_digest: Value,
    references: Value,
    seals: Vec<read_operation::ReadValue>,
}
impl GenerationClosure {
    pub(in crate::workspace) fn plan_digest(&self) -> &Value {
        &self.plan_digest
    }
    pub(in crate::workspace) fn references(&self) -> &Value {
        &self.references
    }
    pub(in crate::workspace) fn seals(&self) -> &[read_operation::ReadValue] {
        &self.seals
    }
}

pub(in crate::workspace) fn generation_closure(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    cut: i64,
) -> Result<GenerationClosure, Error> {
    let workflow = initial["command"]["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let context = context(c, p, workflow)?.ok_or(Error("UNSUPPORTED_STORE_CONTRACT"))?;
    if !context.initial.same_native_initial(c, initial)? {
        return Err(Error("CORRUPT_STORE"));
    }
    let mut references = Vec::new();
    let mut seals = Vec::new();
    for (index, binding) in context.bindings.iter().enumerate() {
        if binding.sequence > cut {
            return Err(Error("CORRUPT_STORE"));
        }
        let reference = object!({"index":index.to_string(),"seal_id":binding.record["record_id"],
            "seal_intent":binding.intent,"binding_sequence":binding.sequence.to_string()});
        charge_metadata_sizing(c, p, &reference)?;
        references.push(reference);
        seals.push(binding.record.clone());
    }
    Ok(GenerationClosure {
        plan_digest: initial["declared_expansions"]["plan_digest"].clone(),
        references: Value::Array(references),
        seals,
    })
}

pub(super) fn context(
    c: &Connection,
    p: &OperationalProfile,
    workflow: &str,
) -> Result<Option<std::sync::Arc<CohortContext>>, Error> {
    let Some(context) = read_operation::cohort_context(c)? else {
        return Ok(None);
    };
    context.origin.check_profile(c, p)?;
    if context.operation_cut != publication::cut(c)? {
        return Err(Error("CORRUPT_STORE"));
    }
    if context.initial["command"]["command_id"] != workflow {
        return Ok(None);
    }
    Ok(Some(context))
}

/// Reuse only the authenticated initial already held by this exact native
/// operation/profile/SQL-stamped prefix scope. This is not an outcome/candidate
/// memo: producer observations and the complete current prefix still revalidate.
/// Immutable completion dependencies consumed by this prefix's seal derivation.
/// Only positive native proofs compose; historical absence/classification never
/// becomes current history, and physical FILE observation is never lent here.
pub(in crate::workspace) fn with_history_dependencies<T>(
    c: &Connection,
    p: &OperationalProfile,
    workflow: &str,
    consume: impl for<'a> FnOnce(workflows::HistoryDependencies<'a>) -> Result<T, Error>,
) -> Result<T, Error> {
    if let Some(context) = context(c, p, workflow)? {
        let result = workflows::with_dependencies(
            c,
            p,
            workflow,
            context.evidence_cut,
            &context.histories,
            consume,
        );
        context.origin.check_profile(c, p)?;
        result
    } else {
        workflows::with_dependencies(c, p, workflow, publication::cut(c)?, &[], consume)
    }
}

pub(in crate::workspace) fn contextual_initial(
    c: &Connection,
    p: &OperationalProfile,
    workflow: &str,
) -> Result<Option<WorkflowInitialView>, Error> {
    context(c, p, workflow).map(|context| context.map(|context| context.initial.clone()))
}

/// Immutable task computation only. A complete prefix already compared these
/// actual allocation bytes to a native Model candidate. Reuse that typed native
/// membership only with the whole exact Definition and current SQL scope, never
/// as evidence of current physical readiness or permission. Fresh-task callers
/// still run their complete physical/prefix walk separately.
/// Borrow only a whole allocation authenticated by this live complete prefix.
/// An absent entry is not a negative proof; the ordinary reader still runs.
pub(in crate::workspace) fn contextual_allocation(
    c: &Connection,
    p: &OperationalProfile,
    command: &str,
) -> Result<Option<read_operation::ReadValue>, Error> {
    CohortContext::with_contextual_allocation(c, p, command, |child| {
        read_operation::step(c, std::mem::size_of::<read_operation::ReadValue>())?;
        Ok(child.clone())
    })
}

impl CohortContext {
    /// Synchronous DATA consumption at the original membership checkpoint. The
    /// callback cannot retain a borrow of the context or extend its native scope.
    /// Searches, origin checks and their charges are identical to the owned API;
    /// only a consumer that does not request an owned handoff avoids that handoff.
    pub(in crate::workspace) fn with_contextual_allocation<T>(
        c: &Connection,
        p: &OperationalProfile,
        command: &str,
        consume: impl FnOnce(&read_operation::ReadValue) -> Result<T, Error>,
    ) -> Result<Option<T>, Error> {
        let Some(context) = read_operation::cohort_context(c)? else {
            return Ok(None);
        };
        context.origin.check_profile(c, p)?;
        for child in &context.children {
            let id = child["child"]["command_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            read_operation::step(
                c,
                id.len()
                    .checked_add(command.len())
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            if id == command {
                return consume(child).map(Some);
            }
        }
        Ok(None)
    }
}

/// Called only for an existing bootstrap waiter by native history, after
/// completion_sequences authenticated the actual fact/projection sequence.
pub(in crate::workspace) fn historical_completion_bootstrap(
    c: &Connection,
    p: &OperationalProfile,
    workflow: &str,
    command: &str,
    evidence_cut: i64,
    sequence: i64,
) -> Result<bool, Error> {
    let Some(context) = context(c, p, workflow)? else {
        return Ok(false);
    };
    if !context.is_historical()
        || context.evidence_cut != evidence_cut
        || sequence < 1
        || sequence > evidence_cut
    {
        return Ok(false);
    }
    // Retained raw membership is not authority. Only children already compared
    // against their complete native Model allocation can qualify this read.
    let eligible = contextual_allocation(c, p, command)?.is_some();
    context.check_origin(c)?;
    Ok(eligible)
}

pub(in crate::workspace) fn contextual_membership(
    c: &Connection,
    p: &OperationalProfile,
    command: &str,
) -> Result<Option<read_operation::ReadValue>, Error> {
    let Some(context) = read_operation::cohort_context(c)? else {
        return Ok(None);
    };
    context.origin.check_profile(c, p)?;
    if let Some(members) = &context.memberships {
        for child in members.iter() {
            read_operation::step(
                c,
                command
                    .len()
                    .checked_add(1)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            if child.command()?.as_ref() == command {
                read_operation::step(c, std::mem::size_of::<read_operation::ReadValue>())?;
                // Only an actual owned-data consumer hydrates this membership.
                // The complete compatibility heap was admitted at retention.
                return child.owned_data(c, p).map(Some);
            }
        }
    }
    Ok(None)
}

#[cfg(test)]
fn with_memberships<T>(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    consume: impl FnOnce(&[read_operation::ReadValue]) -> Result<T, Error>,
) -> Result<Option<T>, Error> {
    let workflow = initial["command"]["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let Some(context) = context(c, p, workflow)? else {
        return Ok(None);
    };
    if &context.initial != initial {
        return Err(Error("CORRUPT_STORE"));
    }
    let Some(members) = &context.memberships else {
        return Ok(None);
    };
    // Preserve the legacy owned-slice API. Native history inventory uses the
    // raw callback below and does not cross this compatibility boundary.
    let members = members
        .iter()
        .map(|member| member.owned_data(c, p))
        .collect::<Result<Vec<_>, _>>()?;
    let result = consume(&members)?;
    context.origin.check_profile(c, p)?;
    Ok(Some(result))
}

pub(in crate::workspace) fn checked_allocation_static(
    c: &Connection,
    p: &OperationalProfile,
    workflow: &str,
    definition: &Value,
    body: &read_operation::ReadValue,
) -> Result<Option<read_operation::ReadValue>, Error> {
    CohortContext::with_checked_allocation_static(c, p, workflow, definition, body, |checked| {
        read_operation::step(c, std::mem::size_of::<read_operation::ReadValue>())?;
        Ok(checked.clone())
    })
}

impl CohortContext {
    pub(in crate::workspace) fn with_membership_commands<T>(
        c: &Connection,
        p: &OperationalProfile,
        initial: &WorkflowInitialView,
        consume: impl FnOnce(&[Membership]) -> Result<T, Error>,
    ) -> Result<Option<T>, Error> {
        let workflow = initial["command"]["command_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let Some(context) = context(c, p, workflow)? else {
            return Ok(None);
        };
        if &context.initial != initial {
            return Err(Error("CORRUPT_STORE"));
        }
        let Some(members) = &context.memberships else {
            return Ok(None);
        };
        let result = consume(members)?;
        context.origin.check_profile(c, p)?;
        Ok(Some(result))
    }

    /// Borrow the same positive whole allocation only after the original complete
    /// Definition, workflow, origin and allocation comparisons. No negative proof
    /// or publication/permission authority escapes this immediate consumer.
    pub(in crate::workspace) fn with_checked_allocation_static<T>(
        c: &Connection,
        p: &OperationalProfile,
        workflow: &str,
        definition: &Value,
        body: &read_operation::ReadValue,
        consume: impl FnOnce(&read_operation::ReadValue) -> Result<T, Error>,
    ) -> Result<Option<T>, Error> {
        let Some(context) = context(c, p, workflow)? else {
            return Ok(None);
        };
        let expected = &context.initial["construction"]["definition"];
        if std::ptr::eq(expected, definition) {
            read_operation::step(c, 1)?;
        } else {
            read_operation::step(c, context.initial.construction_proof()?.encoded_bytes()?)?;
            if expected != definition {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        for checked in &context.children {
            let actual_id = checked["child"]["command_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            let supplied_id = body["child"]["command_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            read_operation::step(
                c,
                actual_id
                    .len()
                    .checked_add(supplied_id.len())
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            if actual_id != supplied_id {
                continue;
            }
            // Both live immutable handles own this entire allocation. Identity is
            // whole-value equality, not an address retained after an owner drops.
            if std::ptr::eq(&**checked, &**body) {
                return consume(checked).map(Some);
            }
            read_operation::step(c, checked.encoded_bytes()?)?;
            if **checked == **body {
                return consume(checked).map(Some);
            }
        }
        Ok(None)
    }
}

pub(in crate::workspace) fn contextual_construction(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
) -> Result<Option<read_operation::ReadValue>, Error> {
    let Some(context) = read_operation::cohort_context(c)? else {
        return Ok(None);
    };
    context.origin.check_profile(c, p)?;
    if context.initial["construction"]["intent_id"] != id {
        return Ok(None);
    }
    read_operation::step(c, id.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
    context.initial.construction_proof().map(Some)
}

pub(in crate::workspace) fn enter_workflow(
    c: &Connection,
    p: &OperationalProfile,
    root: &Root,
    initial: &WorkflowInitialView,
) -> Result<Option<read_operation::CohortContextGuard>, Error> {
    enter_workflow_with_alternate(c, p, root, initial, None)
}

fn enter_workflow_with_alternate(
    c: &Connection,
    p: &OperationalProfile,
    root: &Root,
    initial: &WorkflowInitialView,
    alternate: Option<&WorkflowInitialView>,
) -> Result<Option<read_operation::CohortContextGuard>, Error> {
    enter_workflow_with_pure(c, p, root, initial, alternate, &mut None, false)
        .map(|(guard, _)| guard)
}

fn enter_workflow_with_pure(
    c: &Connection,
    p: &OperationalProfile,
    root: &Root,
    initial: &WorkflowInitialView,
    alternate: Option<&WorkflowInitialView>,
    loan: &mut Option<PureCompletionLoan>,
    capture: bool,
) -> Result<
    (
        Option<read_operation::CohortContextGuard>,
        Option<PureCompletionLoan>,
    ),
    Error,
> {
    read_operation::bind_root(c, p, root)?;
    if initial["construction"]["definition"]["payload"]["keyed_expansions"]["format_version"] != 2 {
        return Ok((None, None));
    }
    let origin = read_operation::CohortOrigin::capture(c, p, root)?;
    let profile_owner = origin.profile_owner(c)?;
    let p = &*profile_owner;
    let workflow = initial["command"]["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    if initial.generation_readiness(c, p)?.is_none() {
        let fresh = workflows::initial(c, p, workflow)?.ok_or(Error("CORRUPT_STORE"))?;
        if &fresh != initial {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    enter_verified_workflow_with_pure(
        c,
        p,
        root,
        initial,
        origin,
        alternate,
        CohortLoan { loan, capture },
    )
}

/// Load and immediately consume one native initial under an origin captured
/// before authentication. Unlike held-initial entry there is no caller gap or
/// need for a second initial load. The current complete prefix is still walked.
pub(in crate::workspace) fn load_workflow_context(
    c: &Connection,
    p: &OperationalProfile,
    root: &Root,
    workflow: &str,
) -> Result<
    (
        WorkflowInitialView,
        Option<read_operation::CohortContextGuard>,
    ),
    Error,
> {
    load_workflow_context_inner(c, p, root, workflow, None, None)
}

/// Admission just authenticated this complete construction on this connection.
/// Reuse only inside the same unchanged transaction: other writers cannot change
/// its read snapshot, and total_changes rejects intervening local SQL mutations.
/// No construction or prefix authority survives a write or autocommit gap.
pub(in crate::workspace) fn load_workflow_context_with_construction(
    c: &Connection,
    p: &OperationalProfile,
    root: &Root,
    workflow: &str,
    construction: &read_operation::ReadValue,
    changes_before_read: u64,
    alternate: Option<&WorkflowInitialView>,
) -> Result<
    (
        WorkflowInitialView,
        Option<read_operation::CohortContextGuard>,
    ),
    Error,
> {
    let construction =
        (!c.is_autocommit() && c.total_changes() == changes_before_read).then_some(construction);
    load_workflow_context_inner(c, p, root, workflow, construction, alternate)
}

fn load_workflow_context_inner(
    c: &Connection,
    p: &OperationalProfile,
    root: &Root,
    workflow: &str,
    construction: Option<&read_operation::ReadValue>,
    alternate: Option<&WorkflowInitialView>,
) -> Result<
    (
        WorkflowInitialView,
        Option<read_operation::CohortContextGuard>,
    ),
    Error,
> {
    read_operation::bind_root(c, p, root)?;
    if !expansion_families::capability(c, p, crate::storage_format::DECLARED_EXPANSION_GENERATIONS)?
    {
        return workflows::initial(c, p, workflow)?
            .map(|initial| (initial, None))
            .ok_or(Error("WORKFLOW_NOT_FOUND"));
    }
    let origin = read_operation::CohortOrigin::capture(c, p, root)?;
    let profile_owner = origin.profile_owner(c)?;
    let p = &*profile_owner;
    let initial = workflows::initial_with_construction(c, p, workflow, construction)?
        .ok_or(Error("WORKFLOW_NOT_FOUND"))?;
    origin.check_root(c, p, root)?;
    let guard = if initial["construction"]["definition"]["payload"]["keyed_expansions"]["format_version"]
        == 2
    {
        enter_verified_workflow(c, p, root, &initial, origin, alternate)?
    } else {
        None
    };
    Ok((initial, guard))
}

fn enter_verified_workflow(
    c: &Connection,
    p: &OperationalProfile,
    root: &Root,
    initial: &WorkflowInitialView,
    origin: read_operation::CohortOrigin,
    alternate: Option<&WorkflowInitialView>,
) -> Result<Option<read_operation::CohortContextGuard>, Error> {
    enter_verified_workflow_with_pure(
        c,
        p,
        root,
        initial,
        origin,
        alternate,
        CohortLoan {
            loan: &mut None,
            capture: false,
        },
    )
    .map(|(guard, _)| guard)
}

struct CohortLoan<'a> {
    loan: &'a mut Option<PureCompletionLoan>,
    capture: bool,
}

fn enter_verified_workflow_with_pure(
    c: &Connection,
    p: &OperationalProfile,
    root: &Root,
    initial: &WorkflowInitialView,
    origin: read_operation::CohortOrigin,
    alternate: Option<&WorkflowInitialView>,
    transfer: CohortLoan<'_>,
) -> Result<
    (
        Option<read_operation::CohortContextGuard>,
        Option<PureCompletionLoan>,
    ),
    Error,
> {
    let CohortLoan { loan, capture } = transfer;
    #[cfg(test)]
    let capture = capture && !OWNED_SEAL_CANDIDATES.get();
    let workflow = initial["command"]["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    if let Some(context) = context(c, p, workflow)? {
        context.origin.check_root(c, p, root)?;
        if &context.initial != initial {
            return Err(Error("CORRUPT_STORE"));
        }
        // Historical dependency recursion consumes only the already verified
        // ancestor prefix. A new current reader rechecks physical observations
        // as well as SQL, even when a prior operation-local carrier is held.
        if context.is_historical() {
            return Ok((None, None));
        }
    }
    if initial.get("declared_expansions").is_none() {
        // No metadata was invented for a genuinely zero-cohort selection. The
        // initial reader already rederived that absence; still reject artifacts.
        let artifacts: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND kind IN ('WORKFLOW_EXPANSION_BOUND','WORKFLOW_EXPANSION_COHORT_BOUND','WORKFLOW_EXPANSION_CHILD_SLOT_ALLOCATED')) OR EXISTS(SELECT 1 FROM read_projection_versions WHERE (projection_name='workflow-expansion' AND entity_key=?1) OR entity_key GLOB ?2)",
            params![workflow,format!("declared-keyed-cohort-binding:{workflow}:*")],|row|row.get(0)).map_err(db_error)?;
        if artifacts {
            return Err(Error("CORRUPT_STORE"));
        }
        audit_allocation_namespace(c, p, initial, &std::collections::BTreeMap::new())?;
        audit_template_namespace(c, p, initial, &[])?;
        audit_seal_namespace(c, p, initial, &[], alternate)?;
        origin.check(c)?;
        return Ok((None, None));
    }
    let mut captured = None;
    let prefix = validate_bound_prefix_with_pure(
        c,
        p,
        root,
        initial,
        alternate,
        &mut |_, _, _, _, _| Ok(()),
        PrefixVerification {
            allow_views: true,
            loan,
            capture: capture.then_some(&mut captured),
        },
    )?;
    origin.check(c)?;
    let guard = read_operation::enter_cohort_context(c, prefix.context)?;
    // Private positive mint AFTER complete prefix, outer origin check and guard
    // installation returned successfully. Partial captures never escape errors.
    let pure = captured.and_then(|data| {
        if !capture
            || data.member != std::ptr::from_ref(&initial["construction"]["definition"]) as usize
            || data.profile != std::ptr::from_ref(p) as usize
        {
            return None;
        }
        let invocation = origin.pure_invocation_guard();
        let profile = invocation.profile_owner()?;
        if !std::ptr::eq(profile.as_ptr(), p) {
            return None;
        }
        // This optional typed-data getter occurs only AFTER full successful native
        // entry, never in consumer eligibility or before an old source error.
        let owner = initial.construction_proof().ok()?.shared_value();
        Some(PureCompletionLoan {
            data,
            owner: std::sync::Arc::downgrade(&owner),
            profile,
            invocation,
        })
    });
    Ok((Some(guard), pure))
}

pub(in crate::workspace) fn enter_initial_dependency_capture(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
) -> Result<
    (
        Option<read_operation::CohortContextGuard>,
        Option<PureCompletionLoan>,
    ),
    Error,
> {
    enter_initial_dependency_inner(c, p, initial, None, &mut None, true)
}

pub(in crate::workspace) fn enter_initial_dependency_with_pure(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    alternate: Option<&WorkflowInitialView>,
    loan: &mut Option<PureCompletionLoan>,
) -> Result<Option<read_operation::CohortContextGuard>, Error> {
    enter_initial_dependency_inner(c, p, initial, alternate, loan, false).map(|(guard, _)| guard)
}

pub(in crate::workspace) fn enter_initial_dependency(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
) -> Result<Option<read_operation::CohortContextGuard>, Error> {
    enter_initial_dependency_with_alternate(c, p, initial, None)
}

pub(in crate::workspace) fn enter_initial_dependency_with_alternate(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    alternate: Option<&WorkflowInitialView>,
) -> Result<Option<read_operation::CohortContextGuard>, Error> {
    enter_initial_dependency_inner(c, p, initial, alternate, &mut None, false)
        .map(|(guard, _)| guard)
}

fn enter_initial_dependency_inner(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    alternate: Option<&WorkflowInitialView>,
    loan: &mut Option<PureCompletionLoan>,
    capture: bool,
) -> Result<
    (
        Option<read_operation::CohortContextGuard>,
        Option<PureCompletionLoan>,
    ),
    Error,
> {
    if initial["construction"]["definition"]["payload"]["keyed_expansions"]["format_version"] != 2 {
        return Ok((None, None));
    }
    let workflow = initial["command"]["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    if let Some(context) = context(c, p, workflow)? {
        if &context.initial != initial {
            return Err(Error("CORRUPT_STORE"));
        }
        // This c-only dependency consumes its enclosing verified prefix. Public
        // Root-bound reads and held candidate selection still enter/reprove a
        // fresh current prefix; mutation invalidates this carrier before reuse.
        return Ok((None, None));
    }
    let root = read_operation::operation_root(c)?;
    enter_workflow_with_pure(c, p, &root, initial, alternate, loan, capture)
}

pub(super) fn enter_dependency(
    c: &Connection,
    p: &OperationalProfile,
    workflow: &str,
) -> Result<Option<read_operation::CohortContextGuard>, Error> {
    if context(c, p, workflow)?.is_some() {
        return Ok(None);
    }
    let initial = workflows::initial(c, p, workflow)?.ok_or(Error("CORRUPT_STORE"))?;
    if initial["construction"]["definition"]["payload"]["keyed_expansions"]["format_version"] != 2 {
        return Ok(None);
    }
    let root = read_operation::operation_root(c)?;
    enter_workflow(c, p, &root, &initial)
}

impl CohortContext {
    #[cfg(test)]
    pub(in crate::workspace) fn observe_last_completion(
        &self,
        id: &str,
        observe: impl FnOnce(&str, i64, bool, Option<&task_completions::CompletionData>),
    ) {
        if let Some(history) = self.histories.last() {
            history.observe_completion(id, |workflow, cut, receipt| {
                observe(workflow, cut, !self.is_historical(), receipt)
            });
        }
    }

    pub(in crate::workspace) fn foreign_initial(&self) -> Option<&WorkflowInitialView> {
        self.foreign_initial.as_ref()
    }
    /// The existing guard already owns this origin. Borrow its exact immutable
    /// operation profile without capturing a new origin or changing cache mode.
    pub(in crate::workspace) fn profile_owner(
        &self,
        c: &Connection,
    ) -> Result<std::sync::Arc<OperationalProfile>, Error> {
        self.origin.profile_owner(c)
    }
    pub(in crate::workspace) fn enter_verified(
        self: &std::sync::Arc<Self>,
        c: &Connection,
        p: &OperationalProfile,
        root: &Root,
    ) -> Result<read_operation::CohortContextGuard, Error> {
        self.origin.check_root(c, p, root)?;
        read_operation::enter_cohort_context(c, std::sync::Arc::clone(self))
    }
    pub(super) fn is_historical(&self) -> bool {
        self.evidence_cut < self.operation_cut
    }
    pub(in crate::workspace) fn is_current(&self, c: &Connection) -> Result<bool, Error> {
        self.origin.is_current(c)
    }
    pub(in crate::workspace) fn check_origin(&self, c: &Connection) -> Result<(), Error> {
        self.origin.check(c)
    }
    pub(super) fn validate_foreign_child(
        &self,
        c: &Connection,
        child: &Value,
    ) -> Result<(), Error> {
        let sequence = child["committed_sequence"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        let id = child["child"]["seal_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        if sequence <= self.evidence_cut && self.binding_for_id(c, id)?.is_none() {
            return Err(Error("CORRUPT_STORE"));
        }
        if sequence <= self.evidence_cut {
            let mut found = false;
            let command = child["child"]["command_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            for checked in &self.children {
                read_operation::step(
                    c,
                    command
                        .len()
                        .checked_add(1)
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
                if checked["child"]["command_id"] != command {
                    continue;
                }
                if std::ptr::eq(&**checked, child) {
                    read_operation::step(c, 1)?;
                    found = true;
                    break;
                }
                read_operation::step(c, checked.encoded_bytes()?)?;
                if &**checked == child {
                    found = true;
                    break;
                }
            }
            if !found {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        // Later allocations have already passed the outer walk's complete
        // metadata association. Their candidates are checked before it returns.
        Ok(())
    }
    pub(super) fn binding_for_id(
        &self,
        c: &Connection,
        id: &str,
    ) -> Result<Option<BoundSeal>, Error> {
        for binding in self.bindings.iter() {
            read_operation::step(c, id.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
            if binding.record["record_id"] == id {
                return Ok(Some(BoundSeal {
                    record: binding.record.clone(),
                    birth: binding.birth,
                    sequence: binding.sequence,
                }));
            }
        }
        Ok(None)
    }

    pub(super) fn template_binding(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        path: &str,
    ) -> Result<Option<TemplateBinding>, Error> {
        // Both native callers obtain this context through context(c, p, ...),
        // whose origin checks all effective profile fields, operation and cut.
        // binding_metadata admits the full record through seal_record_parts;
        // held/static content can only share that exact immutable native owner.
        // Canonical bytes/nodes/depth/number validity are monotone for a subtree.
        for binding in self.bindings.iter() {
            for (index, member) in binding.record["payload"]["templates"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?
                .iter()
                .enumerate()
            {
                read_operation::step(c, path.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
                if member["task_path"] == path {
                    // Account for the complete fixed handoff shell (including
                    // the existing ReadValue clone, enum, index and sequence),
                    // consistently with neighboring fixed reader handoffs. Five
                    // validated digest strings alone contribute 5*71 canonical
                    // bytes. On any layout exceeding that lower bound retain
                    // the original emission/copy/debit, never clamp a charge.
                    let fixed = std::mem::size_of::<TemplateBinding>();
                    if fixed <= 5 * 71 && template_member_views_enabled() {
                        read_operation::step(c, fixed)?;
                        return TemplateBinding::record_member(
                            binding.record.clone(),
                            index,
                            binding.sequence,
                        )
                        .map(Some);
                    }
                    read_operation::step(c, canonical(member, p)?.len())?;
                    return Ok(Some(TemplateBinding::owned(
                        binding.record.clone(),
                        member.clone(),
                        binding.sequence,
                    )));
                }
            }
        }
        Ok(None)
    }

    pub(super) fn seal(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        intent: &str,
    ) -> Result<Option<Value>, Error> {
        for binding in self.bindings.iter() {
            read_operation::step(
                c,
                intent.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            if binding.intent == intent {
                let (primary, birth) =
                    receipt(c, p, intent, OPERATION, KIND)?.ok_or(Error("CORRUPT_STORE"))?;
                if birth != binding.birth {
                    return Err(Error("CORRUPT_STORE"));
                }
                read_operation::step(c, binding.record.encoded_bytes()?)?;
                let result = object!({"record":&*binding.record,"receipt":primary});
                read_operation::response(p, &result)?;
                return Ok(Some(result));
            }
        }
        Ok(None)
    }

    pub(super) fn child(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        intent: &str,
        path: &str,
        ordinal: u64,
    ) -> Result<VerifiedExpansionChild, Error> {
        let seal = self
            .seal(c, p, intent)?
            .ok_or(Error("EXPANSION_SEAL_NOT_FOUND"))?;
        if !self.is_historical() {
            return verified_child_from_prefix(
                c,
                p,
                self.origin.root(),
                &self.initial,
                (
                    seal["record"]["record_id"]
                        .as_str()
                        .ok_or(Error("CORRUPT_STORE"))?,
                    path,
                    ordinal,
                ),
                intent,
            );
        }
        for candidate in &self.candidates {
            read_operation::step(
                c,
                candidate
                    .seal_id
                    .len()
                    .checked_add(candidate.path.len())
                    .and_then(|n| n.checked_add(1))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            if seal["record"]["record_id"] == candidate.seal_id
                && candidate.path == path
                && candidate.ordinal == ordinal
            {
                read_operation::step(
                    c,
                    canonical(candidate.task(), p)?
                        .len()
                        .checked_add(canonical(candidate.row(), p)?.len())
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
                return Ok(VerifiedExpansionChild {
                    seal,
                    task: candidate.task().clone(),
                    row: candidate.row().clone(),
                    context: None,
                });
            }
        }
        Err(Error("EXPANSION_CHILD_NOT_FOUND"))
    }

    pub(super) fn publication(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        path: &str,
    ) -> Result<Option<TemplatePublication>, Error> {
        let Some(binding) = self.template_binding(c, p, path)? else {
            return Ok(None);
        };
        let id = binding.record["record_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let metadata = self
            .bindings
            .iter()
            .find(|binding| binding.record["record_id"] == id)
            .ok_or(Error("CORRUPT_STORE"))?;
        read_operation::step(
            c,
            id.len()
                .checked_add(metadata.intent.len())
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        Ok(Some(TemplatePublication {
            intent: metadata.intent.clone(),
            seal_id: id.to_owned(),
            count: flow_model::worker::unsigned(
                binding.member()?["candidate_count"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
            )?,
        }))
    }
}

#[cfg(test)]
thread_local! {
    static OWNED_TEMPLATE_MEMBERS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn template_member_views_enabled() -> bool {
    #[cfg(test)]
    if OWNED_TEMPLATE_MEMBERS.with(std::cell::Cell::get) {
        return false;
    }
    true
}

#[cfg(test)]
pub(in crate::workspace) fn with_owned_template_members<T>(read: impl FnOnce() -> T) -> T {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            OWNED_TEMPLATE_MEMBERS.with(|flag| flag.set(self.0));
        }
    }
    let _restore = Restore(OWNED_TEMPLATE_MEMBERS.with(|flag| flag.replace(true)));
    read()
}

pub(super) fn read_seal(
    c: &Connection,
    p: &OperationalProfile,
    root: &Root,
    initial: &WorkflowInitialView,
    intent: &str,
    observe: &mut impl FnMut(&str, u64, &SealCandidate<'_>, &Value) -> Result<(), Error>,
) -> Result<Option<Value>, Error> {
    let prefix = validate_bound_prefix(
        c,
        p,
        root,
        initial,
        None,
        false,
        &mut |_, path, ordinal, candidate, row| observe(path, ordinal, candidate, row),
    )?;
    prefix.context.seal(c, p, intent)
}

pub(super) fn verified_child_from_prefix(
    c: &Connection,
    p: &OperationalProfile,
    root: &Root,
    initial: &WorkflowInitialView,
    selection: (&str, &str, u64),
    intent: &str,
) -> Result<VerifiedExpansionChild, Error> {
    let (id, path, ordinal) = selection;
    let mut selected = None;
    let prefix = validate_bound_prefix(
        c,
        p,
        root,
        initial,
        None,
        false,
        &mut |seal, template, index, candidate, row| {
            if seal["record_id"] == id && template == path && index == ordinal {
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
        },
    )?;
    let (task, row) = selected.ok_or(Error("EXPANSION_CHILD_NOT_FOUND"))?;
    let seal = prefix
        .context
        .seal(c, p, intent)?
        .ok_or(Error("CORRUPT_STORE"))?;
    Ok(VerifiedExpansionChild {
        seal,
        task,
        row,
        context: Some(prefix.context),
    })
}

struct NativePrefix {
    context: std::sync::Arc<CohortContext>,
    inventory: Vec<CandidateInventory>,
}

/// Enumerate both reservation lanes rather than interpreting a missing expected
/// slot as absence. Existing receipt readers check body/digest/owner joins; this
/// scan additionally finds extra slots and surviving intents after fact loss.
fn audit_template_namespace(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    bindings: &[BindingMetadata],
) -> Result<(), Error> {
    let workflow = initial["command"]["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let mut expected = std::collections::BTreeMap::new();
    for binding in bindings {
        for (index, member) in binding.record["payload"]["templates"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
            .iter()
            .enumerate()
        {
            let id = member["command_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            read_operation::step(c, id.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
            let sequence = binding
                .birth
                .checked_add(i64::try_from(index).map_err(|_| Error("RESOURCE_LIMIT"))?)
                .and_then(|n| n.checked_add(1))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            if expected.insert(id, sequence).is_some() {
                return Err(Error("CORRUPT_STORE"));
            }
        }
    }
    let mut found = std::collections::BTreeSet::new();
    let mut statement=c.prepare("SELECT sequence,kind,CASE WHEN length(CAST(entity_id AS BLOB))<=256 THEN entity_id ELSE NULL END FROM facts WHERE kind IN ('WORKFLOW_EXPANSION_TEMPLATE_RESERVED','WORKFLOW_EXPANSION_COHORT_TEMPLATE_RESERVED') ORDER BY sequence").map_err(db_error)?;
    let mut rows = statement.query([]).map_err(db_error)?;
    while let Some(row) = rows.next().map_err(db_error)? {
        let sequence: i64 = row.get(0).map_err(db_error)?;
        let kind: String = row.get(1).map_err(db_error)?;
        let id: String = row
            .get::<_, Option<String>>(2)
            .map_err(db_error)?
            .ok_or(Error("CORRUPT_STORE"))?;
        if let Some(expected_sequence) = expected.get(id.as_str()) {
            read_operation::step(c, id.len() + kind.len())?;
            if kind != SLOT_KIND || sequence != *expected_sequence || !found.insert(id) {
                return Err(Error("CORRUPT_STORE"));
            }
            continue;
        }
        let body = file_outputs::read_fact(c, p, sequence, &kind, &id)?;
        let owner = body["workflow_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        valid_intent(owner).map_err(|_| Error("CORRUPT_STORE"))?;
        if owner != workflow {
            continue;
        }
        if kind != SLOT_KIND || expected.get(id.as_str()) != Some(&sequence) || !found.insert(id) {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    if found.len() != expected.len() {
        return Err(Error("CORRUPT_STORE"));
    }
    found.clear();
    let mut statement=c.prepare("SELECT CASE WHEN length(CAST(intent_id AS BLOB))<=256 THEN intent_id ELSE NULL END,operation,committed_sequence,CASE WHEN length(receipt_body)<=?1 THEN receipt_body ELSE NULL END FROM intents WHERE operation IN ('reserve_workflow_expansion_template','reserve_workflow_expansion_cohort_template') ORDER BY committed_sequence").map_err(db_error)?;
    let mut rows = statement
        .query([i64::try_from(p.limits.bytes).map_err(|_| Error("RESOURCE_LIMIT"))?])
        .map_err(db_error)?;
    while let Some(row) = rows.next().map_err(db_error)? {
        let id: String = row
            .get::<_, Option<String>>(0)
            .map_err(db_error)?
            .ok_or(Error("CORRUPT_STORE"))?;
        let operation: String = row.get(1).map_err(db_error)?;
        let sequence: i64 = row.get(2).map_err(db_error)?;
        if let Some(expected_sequence) = expected.get(id.as_str()) {
            read_operation::step(c, id.len() + operation.len())?;
            if operation != SLOT_OPERATION || sequence != *expected_sequence || !found.insert(id) {
                return Err(Error("CORRUPT_STORE"));
            }
            continue;
        }
        let body_bytes = receipt_blob(row, 3).map_err(db_error)?;
        let bytes = body_bytes.bytes().ok_or(Error("CORRUPT_STORE"))?;
        read_operation::step(
            c,
            bytes
                .len()
                .checked_mul(1 + body_bytes.export_copy_passes())
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let body = json::parse(bytes, p.limits).map_err(|_| Error("CORRUPT_STORE"))?;
        let owner = body["workflow_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        valid_intent(owner).map_err(|_| Error("CORRUPT_STORE"))?;
        if owner != workflow {
            continue;
        }
        if operation != SLOT_OPERATION
            || expected.get(id.as_str()) != Some(&sequence)
            || !found.insert(id)
        {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    if found.len() != expected.len() {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

/// A primary seal survives independently of its binding and template slots.
/// Enumerate immutable content plus both primary receipt copies so deleting all
/// binding projections/facts cannot turn a published cohort into an unsealed one.
/// Consume the content already authenticated by binding_metadata in this same
/// SQL-stable proof. Unknown records still take the complete native loader, so
/// foreign or orphan content cannot disappear from the recognized scans.
fn audit_seal_record(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    bindings: &[BindingMetadata],
    id: &str,
    alternate: Option<&WorkflowInitialView>,
) -> Result<SealRecordParts<Option<usize>>, Error> {
    for binding in bindings {
        read_operation::step(c, id.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
        if binding.record["record_id"] == id {
            return Ok((
                binding.record.clone(),
                binding.birth,
                None,
                Some(std::sync::Arc::clone(&binding.contract)),
                None,
            ));
        }
    }
    seal_record_parts(c, p, id, Some(initial), alternate).map(
        |(record, birth, initial, contract, bytes)| (record, birth, initial, contract, Some(bytes)),
    )
}

/// The preceding complete content scan authenticated these identifying fields.
/// This is local to one SQL-stable namespace walk, not a cross-operation memo or
/// a producer-readiness proof. Missing content still takes the original reader.
fn audited_seal_identity(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    bindings: &[BindingMetadata],
    identities: &[(String, bool, i64)],
    id: &str,
    alternate: Option<&WorkflowInitialView>,
) -> Result<(bool, i64), Error> {
    for (known, belongs, birth) in identities {
        read_operation::step(
            c,
            known
                .len()
                .checked_add(id.len())
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        if known == id {
            return Ok((*belongs, *birth));
        }
    }
    let (record, birth, _, _, _) = audit_seal_record(c, p, initial, bindings, id, alternate)?;
    Ok((
        record["payload"]["workflow"]["workflow_id"] == initial["command"]["command_id"],
        birth,
    ))
}

fn audit_seal_namespace(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    bindings: &[BindingMetadata],
    alternate: Option<&WorkflowInitialView>,
) -> Result<Option<WorkflowInitialView>, Error> {
    let workflow = initial["command"]["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let cap = i64::try_from(p.limits.bytes).map_err(|_| Error("RESOURCE_LIMIT"))?;
    let mut found = std::collections::BTreeSet::new();
    let mut identities: Vec<(String, bool, i64)> = Vec::new();
    let mut identity_string_bytes = 0usize;
    // Consecutive cohorts commonly belong to the same foreign workflow. Keep
    // only its immediately authenticated static initial, never a foreign prefix
    // or producer-readiness result. require_native_seal still checks exact owner
    // identity and independently validates every record's namespace association.
    let mut foreign_initial = None;
    let mut statement=c.prepare("SELECT CASE WHEN length(CAST(record_id AS BLOB))<=?1 THEN record_id ELSE NULL END FROM records WHERE domain='expansion' ORDER BY created_sequence").map_err(db_error)?;
    let mut rows = statement.query([cap]).map_err(db_error)?;
    while let Some(row) = rows.next().map_err(db_error)? {
        let id: String = row
            .get::<_, Option<String>>(0)
            .map_err(db_error)?
            .ok_or(Error("CORRUPT_STORE"))?;
        let (record, birth, admitted, parsed_contract, payload_bytes) = audit_seal_record(
            c,
            p,
            foreign_initial.as_ref().unwrap_or(initial),
            bindings,
            &id,
            alternate,
        )?;
        let belongs = record["payload"]["workflow"]["workflow_id"] == workflow;
        if !belongs {
            if let Some(admitted) = admitted {
                foreign_initial = Some(admitted);
            }
            // Keep only the immediately authenticated last foreign content,
            // never a binding/prefix/candidate proof. Optional retention cannot
            // introduce a memory refusal ahead of later native errors. Closed
            // record/contract trees use the same conservative component bound
            // as binding metadata; the composed operation bound remains separate.
            let fits = payload_bytes
                .and_then(|n| n.checked_mul(512))
                .and_then(|n| n.checked_add(std::mem::size_of::<NativeSealContent>()))
                .and_then(|n| n.checked_add(std::mem::size_of::<WorkflowExpansionContract>()))
                .and_then(|n| {
                    n.checked_add(
                        p.limits
                            .depth
                            .checked_mul(std::mem::size_of::<BindingMetadata>())?,
                    )
                })
                .and_then(|n| n.checked_add(4 * std::mem::size_of::<usize>()))
                .is_some_and(|n| p.limit("parser_memory_bytes").is_ok_and(|limit| n <= limit));
            if fits
                && let (Some(owner), Some(contract), Some(payload_bytes)) =
                    (foreign_initial.as_mut(), parsed_contract, payload_bytes)
                && owner["command"]["command_id"] == record["payload"]["workflow"]["workflow_id"]
            {
                *owner = owner
                    .clone()
                    .with_static_seal(std::sync::Arc::new(NativeSealContent {
                        record,
                        birth,
                        contract,
                        payload_bytes,
                    }));
            }
            // Retain only the already allocated ID, not foreign record/initial trees.
            // Admit requested vector growth including simultaneous old/new backing
            // stores. No newly retained string is copied during vector relocation.
            let next_string_bytes = identity_string_bytes
                .checked_add(id.capacity())
                .ok_or(Error("RESOURCE_LIMIT"))?;
            let cells = identities
                .len()
                .checked_add(1)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            let backing = cells
                .checked_add(identities.capacity())
                .and_then(|n| n.checked_mul(std::mem::size_of::<(String, bool, i64)>()))
                .and_then(|n| n.checked_add(next_string_bytes))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            if backing > p.limit("parser_memory_bytes")? {
                // Optional retention must not introduce a new admission error ahead
                // of native errors in subsequent records. A miss reauthenticates.
                continue;
            }
            read_operation::step(c, std::mem::size_of::<(String, bool, i64)>())?;
            if identities.len() == identities.capacity() {
                read_operation::step(
                    c,
                    identities
                        .len()
                        .checked_mul(std::mem::size_of::<(String, bool, i64)>())
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
                if identities.try_reserve_exact(1).is_err() {
                    continue;
                }
            }
            identity_string_bytes = next_string_bytes;
            identities.push((id, belongs, birth));
            continue;
        }
        let mut expected = None;
        for binding in bindings {
            read_operation::step(c, id.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
            if binding.record["record_id"] == id {
                expected = Some(binding);
                break;
            }
        }
        if expected.is_none_or(|binding| binding.birth != birth) || !found.insert(id) {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    if found.len() != bindings.len() {
        return Err(Error("CORRUPT_STORE"));
    }
    let mut statement=c.prepare("SELECT sequence,CASE WHEN length(CAST(entity_id AS BLOB))<=256 THEN entity_id ELSE NULL END FROM facts WHERE kind=?1 ORDER BY sequence").map_err(db_error)?;
    let mut rows = statement.query([KIND]).map_err(db_error)?;
    while let Some(row) = rows.next().map_err(db_error)? {
        let birth: i64 = row.get(0).map_err(db_error)?;
        let intent: String = row
            .get::<_, Option<String>>(1)
            .map_err(db_error)?
            .ok_or(Error("CORRUPT_STORE"))?;
        if let Some(binding) = bindings.iter().find(|binding| binding.intent == intent) {
            read_operation::step(c, intent.len() + std::mem::size_of::<i64>())?;
            if binding.birth != birth {
                return Err(Error("CORRUPT_STORE"));
            }
            continue;
        }
        let body = file_outputs::read_fact(c, p, birth, KIND, &intent)?;
        let id = body["record_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        let (belongs, record_birth) =
            audited_seal_identity(c, p, initial, bindings, &identities, id, alternate)?;
        if !belongs {
            continue;
        }
        let mut matched = false;
        for binding in bindings {
            read_operation::step(
                c,
                intent
                    .len()
                    .checked_add(id.len())
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            if binding.intent == intent
                && binding.record["record_id"] == id
                && binding.birth == birth
                && birth == record_birth
            {
                matched = true;
                break;
            }
        }
        if !matched {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    let mut statement=c.prepare("SELECT CASE WHEN length(CAST(intent_id AS BLOB))<=256 THEN intent_id ELSE NULL END,committed_sequence FROM intents WHERE operation=?1 ORDER BY committed_sequence").map_err(db_error)?;
    let mut rows = statement.query([OPERATION]).map_err(db_error)?;
    while let Some(row) = rows.next().map_err(db_error)? {
        let intent: String = row
            .get::<_, Option<String>>(0)
            .map_err(db_error)?
            .ok_or(Error("CORRUPT_STORE"))?;
        if let Some(binding) = bindings.iter().find(|binding| binding.intent == intent) {
            read_operation::step(c, intent.len() + std::mem::size_of::<i64>())?;
            if binding.birth != row.get::<_, i64>(1).map_err(db_error)? {
                return Err(Error("CORRUPT_STORE"));
            }
            continue;
        }
        let (body, birth) =
            receipt(c, p, &intent, OPERATION, KIND)?.ok_or(Error("CORRUPT_STORE"))?;
        let id = body["record_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        let (belongs, record_birth) =
            audited_seal_identity(c, p, initial, bindings, &identities, id, alternate)?;
        if !belongs {
            continue;
        }
        let mut matched = false;
        for binding in bindings {
            read_operation::step(
                c,
                intent
                    .len()
                    .checked_add(id.len())
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            if binding.intent == intent
                && binding.record["record_id"] == id
                && binding.birth == birth
                && birth == record_birth
            {
                matched = true;
                break;
            }
        }
        if !matched {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    Ok(foreign_initial)
}

#[cfg(test)]
thread_local! {
    static FOREIGN_AUDIT_ROWS: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}

#[cfg(test)]
fn take_foreign_audit_rows() -> (usize, usize) {
    FOREIGN_AUDIT_ROWS.with(std::cell::Cell::take)
}

/// Cross-check the complete recognized allocation namespace, including orphaned
/// allocation facts/index rows that a workflow's surviving slot list cannot find.
/// Global lane scans are intentional while no birth/workflow body index exists;
/// output LIMIT would not bound their examined history. SQL progress and native
/// body work remain charged. This is not an audit of unrelated projection names.
fn audit_allocation_namespace(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    retained: &std::collections::BTreeMap<(String, String, u64), Membership>,
) -> Result<(), Error> {
    let workflow = initial["command"]["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let mut expected_facts = std::collections::BTreeMap::new();
    let mut expected_projections = std::collections::BTreeMap::new();
    let mut expected_tasks: std::collections::BTreeSet<_> = initial["task_commands"]
        .as_object()
        .ok_or(Error("CORRUPT_STORE"))?
        .values()
        .map(|id| {
            id.as_str()
                .map(std::borrow::Cow::Borrowed)
                .ok_or(Error("CORRUPT_STORE"))
        })
        .collect::<Result<_, _>>()?;
    for child in retained.values() {
        let id = child.command()?.into_owned();
        let sequence = child.sequence()?;
        if !expected_tasks.insert(std::borrow::Cow::Owned(id.clone()))
            || expected_facts.insert(id.clone(), child).is_some()
        {
            return Err(Error("CORRUPT_STORE"));
        }
        read_operation::step(
            c,
            // The map borrows the whole native allocation; it copies only its
            // key/digest metadata, not two serialized allocation bodies.
            id.len()
                .checked_add(child.allocation_encoding()?.digest().len())
                .and_then(|n| n.checked_add("workflow-expansion-child".len()))
                .and_then(|n| {
                    n.checked_add(std::mem::size_of::<((String, String), (i64, String))>())
                })
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        expected_projections.insert(
            ("workflow-expansion-child".to_owned(), id.to_owned()),
            (
                sequence,
                child.allocation_encoding()?.digest().to_owned(),
                child.encoded_bytes()?,
            ),
        );
        let key = child.slot_key(p)?;
        read_operation::step(c, key.len())?;
        let slot_sequence = sequence.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        let slot_digest = if let Some(encoding) = child.allocation_slot_encoding() {
            // Reuse the actual canonical slot encoding already authenticated
            // against the full expected allocation slot by the native loader.
            // Every actual projection row/digest/interval is still scanned below.
            read_operation::step(c, encoding.digest().len())?;
            encoding.digest().to_owned()
        } else {
            let Membership::Legacy(value) = child else {
                return Err(Error("CORRUPT_STORE"));
            };
            let encoded = expansion_children::allocation_slot_canonical(value, slot_sequence, p)?;
            read_operation::step(
                c,
                encoded
                    .as_bytes()
                    .len()
                    .checked_mul(2)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            identity::blob_digest(encoded.as_bytes())
        };
        expected_projections.insert(
            ("workflow-expansion-child-slot".to_owned(), key),
            (
                slot_sequence,
                slot_digest,
                child
                    .encoded_bytes()?
                    .checked_sub(sequence.to_string().len())
                    .and_then(|n| n.checked_add(slot_sequence.to_string().len()))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            ),
        );
    }
    let expected_count = expected_facts.len();
    let mut found_facts = std::collections::BTreeSet::new();
    let mut statement = c.prepare("SELECT sequence,CASE WHEN length(CAST(entity_id AS BLOB))<=256 THEN entity_id ELSE NULL END FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED' ORDER BY sequence").map_err(db_error)?;
    let mut rows = statement.query([]).map_err(db_error)?;
    while let Some(row) = rows.next().map_err(db_error)? {
        let sequence: i64 = row.get(0).map_err(db_error)?;
        let id: String = row
            .get::<_, Option<String>>(1)
            .map_err(db_error)?
            .ok_or(Error("CORRUPT_STORE"))?;
        read_operation::step(c, id.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
        if let Some(expected) = expected_facts.get(id.as_str()) {
            // This exact native owner was just authenticated by the complete
            // membership reader, including its fact/body/digest/projection and
            // slot. Audit its namespace occurrence and sequence here, rather
            // than decoding the same fact again. Unknown rows still take the
            // full body/ownership route; the enclosing origin is checked before
            // any prefix can escape, including same-cut SQL mutation/rollback.
            if expected.sequence()? != sequence || !found_facts.insert(id) {
                return Err(Error("CORRUPT_STORE"));
            }
            continue;
        }
        #[cfg(test)]
        FOREIGN_AUDIT_ROWS.with(|rows| {
            let (facts, projections) = rows.get();
            rows.set((facts + 1, projections));
        });
        let owner = expansion_children::allocation_fact_workflow(c, p, sequence, &id)?;
        valid_intent(&owner).map_err(|_| Error("CORRUPT_STORE"))?;
        if owner != workflow {
            continue;
        }
        return Err(Error("CORRUPT_STORE"));
    }
    if found_facts.len() != expected_count {
        return Err(Error("CORRUPT_STORE"));
    }
    let cap = i64::try_from(
        expected_tasks
            .len()
            .checked_add(1)
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )
    .map_err(|_| Error("RESOURCE_LIMIT"))?;
    let mut statement = c.prepare("SELECT CASE WHEN length(CAST(command_id AS BLOB))<=256 THEN command_id ELSE NULL END FROM workflow_tasks WHERE workflow_id=?1 ORDER BY command_id LIMIT ?2").map_err(db_error)?;
    let mut rows = statement.query(params![workflow, cap]).map_err(db_error)?;
    while let Some(row) = rows.next().map_err(db_error)? {
        let id: String = row
            .get::<_, Option<String>>(0)
            .map_err(db_error)?
            .ok_or(Error("CORRUPT_STORE"))?;
        read_operation::step(c, id.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
        if !expected_tasks.remove(id.as_str()) {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    if !expected_tasks.is_empty() {
        return Err(Error("CORRUPT_STORE"));
    }
    let mut statement = c.prepare("SELECT projection_name,CASE WHEN length(CAST(projection_version AS BLOB))<=32 THEN projection_version ELSE NULL END,CASE WHEN length(CAST(entity_key AS BLOB))<=?1 THEN entity_key ELSE NULL END,valid_from,valid_to,tombstone,length(body),CASE WHEN length(CAST(body_digest AS BLOB))=71 THEN body_digest ELSE NULL END FROM read_projection_versions WHERE projection_name IN ('workflow-expansion-child','workflow-expansion-child-slot') ORDER BY projection_name,entity_key,valid_from").map_err(db_error)?;
    let mut rows = statement
        .query([i64::try_from(p.limits.bytes).map_err(|_| Error("RESOURCE_LIMIT"))?])
        .map_err(db_error)?;
    while let Some(row) = rows.next().map_err(db_error)? {
        let name: String = row.get(0).map_err(db_error)?;
        let version: String = row
            .get::<_, Option<String>>(1)
            .map_err(db_error)?
            .ok_or(Error("CORRUPT_STORE"))?;
        let key: String = row
            .get::<_, Option<String>>(2)
            .map_err(db_error)?
            .ok_or(Error("CORRUPT_STORE"))?;
        let from: i64 = row.get(3).map_err(db_error)?;
        let to: Option<i64> = row.get(4).map_err(db_error)?;
        let tombstone: i64 = row.get(5).map_err(db_error)?;
        let body_length: i64 = row.get(6).map_err(db_error)?;
        if body_length < 0 || body_length as u64 > p.limits.bytes as u64 {
            return Err(Error("CORRUPT_STORE"));
        }
        let digest: String = row
            .get::<_, Option<String>>(7)
            .map_err(db_error)?
            .ok_or(Error("CORRUPT_STORE"))?;
        // Each known whole projection was authenticated by the native member
        // reader in this same SQL interval. Audit every occurrence/interval and
        // exact encoded metadata without exporting/hashing its body twice.
        // Unknown/foreign rows retain the complete parser/namespace route below.
        if let Some((sequence, expected_digest, expected_length)) =
            expected_projections.get(&(name.clone(), key.clone()))
        {
            read_operation::step(
                c,
                digest
                    .len()
                    .checked_add(key.len())
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            if version != "1"
                || to.is_some()
                || tombstone != 0
                || from != *sequence
                || body_length as usize != *expected_length
                || digest != *expected_digest
            {
                return Err(Error("CORRUPT_STORE"));
            }
            expected_projections.remove(&(name, key));
            continue;
        }
        // Unknown projections, including foreign owners, always take the full
        // metered digest/decoder route. A speculative equality query can spend
        // work on a mismatch and preempt a later original native error; a local
        // query/fallback margin cannot protect that continuation's frontier.
        let owner = c.query_row(
            "SELECT body FROM read_projection_versions WHERE projection_name=?1 AND projection_version=?2 AND entity_key=?3 AND valid_from=?4",
            params![&name, &version, &key, from], |row| {
                let body_bytes = receipt_blob(row, 0)?;
                // The nested Result keeps native decoder errors separate from
                // SQLite conversion/lookup errors, with their original mapping.
                Ok((|| {
                    let bytes = body_bytes.bytes().ok_or(Error("STORAGE_IO"))?;
                    read_operation::step(c, bytes.len()
                        .checked_mul(2 + body_bytes.export_copy_passes())
                        .and_then(|n| n.checked_add(key.len()))
                        .ok_or(Error("RESOURCE_LIMIT"))?)?;
                    if identity::blob_digest(bytes) != digest {
                        return Err(Error("CORRUPT_STORE"));
                    }
                    #[cfg(test)]
                    FOREIGN_AUDIT_ROWS.with(|rows| {
                        let (facts, projections) = rows.get();
                        rows.set((facts, projections + 1));
                    });
                    expansion_children::allocation_projection_workflow(bytes, p)
                })())
            },
        ).map_err(db_error)??;
        valid_intent(&owner).map_err(|_| Error("CORRUPT_STORE"))?;
        if owner != workflow {
            continue;
        }
        // Known keys were checked and removed above. Any additional row owned
        // by this workflow is corruption, not an incomplete selected prefix.
        return Err(Error("CORRUPT_STORE"));
    }
    if !expected_projections.is_empty() {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

struct ContextEvidence<'a> {
    operation_cut: i64,
    evidence_cut: i64,
    bindings: BindingPrefix,
    children: &'a [read_operation::ReadValue],
    candidates: &'a [std::sync::Arc<NativeCandidate>],
}

#[cfg(test)]
fn make_context(
    c: &Connection,
    p: &OperationalProfile,
    root: &Root,
    initial: &WorkflowInitialView,
    evidence: ContextEvidence<'_>,
) -> Result<std::sync::Arc<CohortContext>, Error> {
    make_context_with_history(c, p, root, initial, evidence, ContextHistory::default())
}

#[derive(Default)]
struct ContextHistory<'a> {
    histories: &'a [std::sync::Arc<workflows::ValidatedHistory>],
    memberships: Option<&'a std::sync::Arc<Vec<Membership>>>,
    foreign_initial: Option<WorkflowInitialView>,
}

fn make_context_with_history(
    c: &Connection,
    p: &OperationalProfile,
    root: &Root,
    initial: &WorkflowInitialView,
    evidence: ContextEvidence<'_>,
    history: ContextHistory<'_>,
) -> Result<std::sync::Arc<CohortContext>, Error> {
    let ContextHistory {
        histories,
        memberships,
        foreign_initial,
    } = history;
    let ContextEvidence {
        operation_cut,
        evidence_cut,
        bindings,
        children,
        candidates,
    } = evidence;
    if evidence_cut < 1 || evidence_cut > operation_cut || publication::cut(c)? != operation_cut {
        return Err(Error("CORRUPT_STORE"));
    }
    let retained_history = histories.iter().try_fold(0usize, |total, history| {
        total
            .checked_add(history.retained_bytes())
            .ok_or(Error("RESOURCE_LIMIT"))
    })?;
    if retained_history > p.limit("parser_memory_bytes")? {
        return Err(Error("RESOURCE_LIMIT"));
    }
    read_operation::step(
        c,
        histories
            .len()
            .checked_mul(std::mem::size_of::<
                std::sync::Arc<workflows::ValidatedHistory>,
            >())
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    let mut work = std::mem::size_of::<CohortContext>()
        .checked_add(2 * std::mem::size_of::<usize>())
        .ok_or(Error("RESOURCE_LIMIT"))?;
    // Only the shared owner/prefix cell is copied in production. Keep the real
    // former cell/string copies, at their original debit, in the test lane.
    #[cfg(test)]
    if COPY_BINDING_PREFIXES.with(std::cell::Cell::get) {
        for binding in bindings.iter() {
            work = work
                .checked_add(binding.intent.len())
                .and_then(|n| n.checked_add(std::mem::size_of::<BindingMetadata>()))
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
    }
    work = work
        .checked_add(
            children
                .len()
                .checked_mul(std::mem::size_of::<read_operation::ReadValue>())
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )
        .ok_or(Error("RESOURCE_LIMIT"))?;
    read_operation::step(c, work)?;
    read_operation::step(
        c,
        candidates
            .len()
            .checked_mul(std::mem::size_of::<std::sync::Arc<NativeCandidate>>())
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    #[cfg(test)]
    let bindings = if COPY_BINDING_PREFIXES.with(std::cell::Cell::get) {
        BindingPrefix::new(bindings.to_vec())
    } else {
        bindings
    };
    Ok(std::sync::Arc::new(CohortContext {
        origin: read_operation::CohortOrigin::capture(c, p, root)?,
        initial: initial.clone(),
        operation_cut,
        evidence_cut,
        bindings,
        children: children.to_vec(),
        memberships: memberships.cloned(),
        candidates: candidates.to_vec(),
        histories: histories.to_vec(),
        foreign_initial,
    }))
}

// Borrow the existing owned tuple key for a representation-only lookup, without
// moving its allocation ahead of the original observer checkpoint.
trait MembershipLookup {
    fn parts(&self) -> (&str, &str, u64);
}
impl MembershipLookup for (String, String, u64) {
    fn parts(&self) -> (&str, &str, u64) {
        (&self.0, &self.1, self.2)
    }
}
impl MembershipLookup for (&str, &str, u64) {
    fn parts(&self) -> (&str, &str, u64) {
        (self.0, self.1, self.2)
    }
}
impl<'a> std::borrow::Borrow<dyn MembershipLookup + 'a> for (String, String, u64) {
    fn borrow(&self) -> &(dyn MembershipLookup + 'a) {
        self
    }
}
impl PartialEq for dyn MembershipLookup + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.parts() == other.parts()
    }
}
impl Eq for dyn MembershipLookup + '_ {}
impl PartialOrd for dyn MembershipLookup + '_ {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for dyn MembershipLookup + '_ {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.parts().cmp(&other.parts())
    }
}

fn validate_bound_prefix(
    c: &Connection,
    p: &OperationalProfile,
    root: &Root,
    initial: &WorkflowInitialView,
    alternate: Option<&WorkflowInitialView>,
    allow_views: bool,
    observe: &mut impl FnMut(&Value, &str, u64, &SealCandidate<'_>, &Value) -> Result<(), Error>,
) -> Result<NativePrefix, Error> {
    validate_bound_prefix_with_pure(
        c,
        p,
        root,
        initial,
        alternate,
        observe,
        PrefixVerification {
            allow_views,
            loan: &mut None,
            capture: None,
        },
    )
}

struct PrefixVerification<'a> {
    allow_views: bool,
    loan: &'a mut Option<PureCompletionLoan>,
    capture: Option<&'a mut Option<PendingDigest>>,
}

fn validate_bound_prefix_with_pure(
    c: &Connection,
    p: &OperationalProfile,
    root: &Root,
    initial: &WorkflowInitialView,
    alternate: Option<&WorkflowInitialView>,
    observe: &mut impl FnMut(&Value, &str, u64, &SealCandidate<'_>, &Value) -> Result<(), Error>,
    verification: PrefixVerification<'_>,
) -> Result<NativePrefix, Error> {
    let PrefixVerification {
        allow_views,
        loan,
        mut capture,
    } = verification;
    #[cfg(test)]
    let allow_views = allow_views && !OWNED_SEAL_CANDIDATES.get();
    read_operation::bind_root(c, p, root)?;
    let origin = read_operation::CohortOrigin::capture(c, p, root)?;
    let profile_owner = origin.profile_owner(c)?;
    let p = &*profile_owner;
    let operation_cut = publication::cut(c)?;
    #[cfg(test)]
    let metadata_before = read_operation::remaining_work(c);
    let (bindings, foreign_initial) = binding_metadata_with_foreign(c, p, initial, alternate)?;
    let bindings = BindingPrefix::new(bindings);
    #[cfg(test)]
    MEMBERSHIP_GATE_PROBE.with(|counter| {
        let mut probe = counter.get();
        probe.metadata_work += metadata_before - read_operation::remaining_work(c);
        counter.set(probe);
    });
    let workflow = initial["command"]["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let mut retained = std::collections::BTreeMap::new();
    let mut retained_bytes = bindings.iter().try_fold(0usize, |sum, binding| {
        sum.checked_add(binding.retained_bytes)
            .ok_or(Error("RESOURCE_LIMIT"))
    })?;
    if retained_bytes > p.limit("parser_memory_bytes")? {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let member_count = expansion_children::member_count(c, p, workflow)?;
    let membership_bytes = member_count
        .checked_mul(std::mem::size_of::<read_operation::ReadValue>())
        .and_then(|n| n.checked_add(std::mem::size_of::<Vec<read_operation::ReadValue>>()))
        .and_then(|n| n.checked_add(2 * std::mem::size_of::<usize>()))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    retained_bytes = retained_bytes
        .checked_add(membership_bytes)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if retained_bytes > p.limit("parser_memory_bytes")? {
        return Err(Error("RESOURCE_LIMIT"));
    }
    read_operation::step(c, membership_bytes)?;
    let mut memberships = Vec::with_capacity(member_count);
    expansion_children::visit_raw_members_with_initial(c, p, initial, &mut |receipt| {
        let seal_id = receipt.member_string(1)?;
        let mut selected_binding = None;
        for binding in bindings.iter() {
            read_operation::step(
                c,
                seal_id
                    .len()
                    .checked_add(1)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            if binding.record["record_id"].as_str() == Some(seal_id.as_ref()) {
                selected_binding = Some(binding);
                break;
            }
        }
        let binding = selected_binding.ok_or(Error("CORRUPT_STORE"))?;
        let path = receipt.member_string(2)?;
        let ordinal = flow_model::worker::unsigned(&receipt.member_string(3)?)?;
        let sequence = receipt.sequence();
        if sequence <= binding.sequence
            || receipt.member_string(0)? != workflow
            || Some(receipt.member_string(7)?.as_ref())
                != binding.record["payload"]["workflow"]["incarnation"].as_str()
            || Some(receipt.member_string(8)?.as_ref())
                != binding.record["payload"]["workflow"]["owner_generation"].as_str()
        {
            return Err(Error("CORRUPT_STORE"));
        }
        read_operation::step(
            c,
            seal_id
                .len()
                .checked_add(path.len())
                .and_then(|n| n.checked_add(1))
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let allocation_memory = receipt
            .allocation_encoding()
            .retained_bytes()?
            .checked_add(
                Some(receipt.allocation_slot_encoding().retained_bytes())
                    .transpose()?
                    .unwrap_or(0),
            )
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let seal_id = seal_id.into_owned();
        let path = path.into_owned();
        // Structural work is the former copy traversal's nodes plus decoded
        // UTF-8 text bytes. Batch charging is an explicit representation change,
        // not a claim to preserve the old UTF-8 BTree DFS failure position.
        let stats = receipt.stats();
        let lower = stats
            .nodes()
            .checked_mul(std::mem::size_of::<Value>())
            .and_then(|n| n.checked_add(stats.text_bytes()))
            .and_then(|n| {
                n.checked_add(
                    stats
                        .objects()
                        .checked_add(stats.object_entries())?
                        .checked_mul(16 * std::mem::size_of::<(String, Value, usize)>())?,
                )
            })
            .and_then(|n| n.checked_mul(4))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        // Also cover one explicit historical/checked compatibility graph. It
        // remains data, not a candidate proof. If even this reservation would
        // exceed the old four-copy lower bound, retain the original Value path.
        let raw_bytes = receipt
            .retained_bytes()?
            .checked_add(receipt.compatibility_bytes()?)
            .and_then(|n| {
                n.checked_add(
                    std::mem::size_of::<std::sync::OnceLock<read_operation::ReadValue>>()
                        + 2 * std::mem::size_of::<usize>(),
                )
            })
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let mut receipt = Some(receipt);
        let (legacy, body_memory) = if raw_bytes
            <= lower
                .checked_add(allocation_memory)
                .ok_or(Error("RESOURCE_LIMIT"))?
        {
            charge_raw_membership(c, p, stats)?;
            (None, raw_bytes)
        } else {
            // Escaping can make raw backing larger than the original Value
            // allowance. Consume it, releasing backing just as the old adapter.
            let value = receipt
                .take()
                .ok_or(Error("CORRUPT_STORE"))?
                .into_value(p)?;
            let memory = candidate_copy_bytes(c, p, &value, 1)?
                .checked_mul(4)
                .and_then(|n| n.checked_add(allocation_memory))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            (Some(value), memory)
        };
        retained_bytes = retained_bytes
            // Reserve the body and the temporary recognized-namespace audit
            // copies as well as the persistent map. Encoded bytes alone do not
            // bound a tree containing many small JSON objects.
            .checked_add(body_memory)
            .and_then(|n| {
                n.checked_add(
                    16 * std::mem::size_of::<(
                        (String, String, u64),
                        read_operation::ReadValue,
                        usize,
                    )>(),
                )
            })
            .and_then(|n| n.checked_add(seal_id.len()))
            .and_then(|n| n.checked_add(path.len()))
            .and_then(|n| n.checked_add(std::mem::size_of::<read_operation::ReadValue>()))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        #[cfg(test)]
        MEMBERSHIP_GATE_PROBE.with(|counter| {
            let mut probe = counter.get();
            probe.copy_guard_checks += 1;
            counter.set(probe);
        });
        if retained_bytes > p.limit("parser_memory_bytes")? {
            return Err(read_operation::resource_limit(c));
        }
        let child = match legacy {
            Some(value) => Membership::Legacy(Box::new(value)),
            None => Membership::Raw(
                std::sync::Arc::new(receipt.ok_or(Error("CORRUPT_STORE"))?),
                std::sync::Arc::new(std::sync::OnceLock::new()),
            ),
        };
        #[cfg(test)]
        MEMBERSHIP_GATE_PROBE.with(|counter| {
            let mut probe = counter.get();
            match &child {
                Membership::Raw(_, _) => probe.raw_retained += 1,
                Membership::Legacy(_) => probe.legacy_retained += 1,
            }
            counter.set(probe);
        });
        memberships.push(child.clone());
        if retained.insert((seal_id, path, ordinal), child).is_some() {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(())
    })?;
    #[cfg(test)]
    let namespace_before = read_operation::remaining_work(c);
    audit_allocation_namespace(c, p, initial, &retained)?;
    #[cfg(test)]
    MEMBERSHIP_GATE_PROBE.with(|counter| {
        let mut probe = counter.get();
        probe.allocation_namespace_work += namespace_before - read_operation::remaining_work(c);
        counter.set(probe);
    });
    // History inventory needs command IDs, not whole allocation trees. Keep the
    // authenticated raw backing through that consumer. The existing reservation
    // still covers one shared compatibility tree for each eventual owned return.
    let memberships = std::sync::Arc::new(memberships);
    // Only the existing membership map is shared between the representation
    // selector and the observer. No candidate/authority index is retained.
    let retained = std::cell::RefCell::new(retained);
    let mut inventory = Vec::new();
    let mut checked = Vec::new();
    let mut candidates = Vec::new();
    let mut histories = Vec::new();
    let mut candidate_memory = 0usize;
    let memory_limit = p.limit("parser_memory_bytes")?;
    let capture_enabled = capture.is_some()
        && bindings.len() == 1
        && bindings.iter().next().is_some_and(|binding| {
            binding.record["payload"]["templates"]
                .as_array()
                .is_some_and(|templates| templates.len() == 1)
        });
    let mut captured_digest = None;
    #[cfg(test)]
    let replay_before = read_operation::remaining_work(c);
    for (index, binding) in bindings.iter().enumerate() {
        #[cfg(test)]
        MEMBERSHIP_GATE_PROBE.with(|counter| {
            let mut probe = counter.get();
            probe.binding_walks += 1;
            counter.set(probe);
        });
        let historical = make_context_with_history(
            c,
            p,
            root,
            initial,
            ContextEvidence {
                operation_cut,
                evidence_cut: binding.birth - 1,
                bindings: bindings.prefix(index)?,
                children: &checked,
                candidates: &candidates,
            },
            ContextHistory {
                histories: &histories,
                memberships: Some(&memberships),
                foreign_initial: None,
            },
        )?;
        let mut current_checked = Vec::new();
        let current = read_operation::with_cohort_context(c, historical, || {
            SealReader {
                connection: c,
                profile: p,
                root,
                cut: None,
            }
            .verify_binding_with_pure(
                &binding.record["payload"],
                binding.birth,
                &inventory,
                SealProofTransfer {
                    loan,
                    capture: capture_enabled,
                    captured_digest: &mut captured_digest,
                },
                &mut |path, ordinal| {
                    if !allow_views {
                        return Ok(false);
                    }
                    let id = binding.record["record_id"]
                        .as_str()
                        .ok_or(Error("CORRUPT_STORE"))?;
                    let key = (id, path, ordinal);
                    Ok(matches!(
                        retained.borrow().get(&key as &dyn MembershipLookup),
                        Some(Membership::Raw(_, _))
                    ))
                },
                &mut |path, ordinal, candidate, row| {
                    let id = binding.record["record_id"]
                        .as_str()
                        .ok_or(Error("CORRUPT_STORE"))?;
                    read_operation::step(
                        c,
                        id.len()
                            .checked_add(path.len())
                            .ok_or(Error("RESOURCE_LIMIT"))?,
                    )?;
                    let mut allocation = None;
                    if let Some(child) =
                        retained
                            .borrow_mut()
                            .remove(&(id.to_owned(), path.to_owned(), ordinal))
                    {
                        let checked_child = match &child {
                            Membership::Legacy(value) => {
                                verify_retained_child(
                                    c,
                                    &binding.record,
                                    value,
                                    path,
                                    ordinal,
                                    candidate.owned()?,
                                    row,
                                )?;
                                (**value).clone()
                            }
                            Membership::Raw(raw, _) => {
                                // Retain the original whole-encoded-body work
                                // gate before any native candidate comparison.
                                read_operation::step(c, raw.encoded_bytes())?;
                                if !candidate.equals_canonical(raw.member_bytes(5))
                                    || raw.member_bytes(4) != canonical(row, p)?
                                    || raw.member_string(0)?.as_ref()
                                        != binding.record["payload"]["workflow"]["workflow_id"]
                                            .as_str()
                                            .ok_or(Error("CORRUPT_STORE"))?
                                    || raw.member_string(1)?.as_ref() != id
                                    || raw.member_string(2)?.as_ref() != path
                                    || raw.member_string(3)?.as_ref() != ordinal.to_string()
                                    || raw.member_string(7)?.as_ref()
                                        != binding.record["payload"]["workflow"]["incarnation"]
                                            .as_str()
                                            .ok_or(Error("CORRUPT_STORE"))?
                                    || raw.member_string(8)?.as_ref()
                                        != binding.record["payload"]["workflow"]["owner_generation"]
                                            .as_str()
                                            .ok_or(Error("CORRUPT_STORE"))?
                                {
                                    return Err(Error("CORRUPT_STORE"));
                                }
                                // Checked allocation consumers require owned DATA.
                                // Reuse a history consumer's exact owner if it was
                                // needed, otherwise hydrate only after comparison.
                                let prepared = child.owned_data(c, p)?;
                                if !std::ptr::eq(
                                    prepared.allocation_encoding()?,
                                    raw.allocation_encoding(),
                                ) || !std::ptr::eq(
                                    prepared
                                        .allocation_slot_encoding()
                                        .ok_or(Error("CORRUPT_STORE"))?,
                                    raw.allocation_slot_encoding(),
                                ) {
                                    return Err(Error("CORRUPT_STORE"));
                                }
                                prepared
                            }
                        };
                        allocation = Some(checked_child.clone());
                        current_checked.push(checked_child);
                    }
                    let copied_memory = if allocation.is_some() {
                        std::mem::size_of::<read_operation::ReadValue>()
                    } else {
                        candidate_copy_bytes(c, p, candidate.task()?, 1)?
                            .checked_add(candidate_copy_bytes(c, p, row, 1)?)
                            .ok_or(Error("RESOURCE_LIMIT"))?
                    };
                    let memory = copied_memory
                        .checked_add(id.len())
                        .and_then(|n| n.checked_add(path.len()))
                        // Shared row storage plus every possible ancestor-scope
                        // Arc slot and its own allocation/header overhead.
                        .and_then(|n| {
                            n.checked_add(
                                p.limits.depth.checked_mul(std::mem::size_of::<
                                    std::sync::Arc<NativeCandidate>,
                                >())?,
                            )
                        })
                        .and_then(|n| n.checked_add(4 * std::mem::size_of::<usize>()))
                        .and_then(|n| n.checked_add(std::mem::size_of::<NativeCandidate>()))
                        .ok_or(Error("RESOURCE_LIMIT"))?;
                    candidate_memory = candidate_memory
                        .checked_add(memory)
                        .ok_or(Error("RESOURCE_LIMIT"))?;
                    if candidate_memory
                        .checked_add(retained_bytes)
                        .is_none_or(|n| n > memory_limit)
                    {
                        return Err(Error("RESOURCE_LIMIT"));
                    }
                    let contents = if let Some(child) = allocation {
                        read_operation::step(
                            c,
                            std::mem::size_of::<read_operation::ReadValue>()
                                .checked_add(id.len())
                                .and_then(|n| n.checked_add(path.len()))
                                .ok_or(Error("RESOURCE_LIMIT"))?,
                        )?;
                        CandidateContents::Allocated(child)
                    } else {
                        let bytes = candidate
                            .canonical_len()
                            .checked_add(canonical(row, p)?.len())
                            .and_then(|n| n.checked_add(id.len()))
                            .and_then(|n| n.checked_add(path.len()))
                            .ok_or(Error("RESOURCE_LIMIT"))?;
                        read_operation::step(
                            c,
                            bytes.checked_mul(2).ok_or(Error("RESOURCE_LIMIT"))?,
                        )?;
                        CandidateContents::Unallocated {
                            task: candidate.task()?.clone(),
                            row: row.clone(),
                        }
                    };
                    candidates.push(std::sync::Arc::new(NativeCandidate {
                        seal_id: id.to_owned(),
                        path: path.to_owned(),
                        ordinal,
                        contents,
                    }));
                    observe(&binding.record, path, ordinal, candidate, row)
                },
            )
        })?;
        let (current, dependency) = current;
        let current = current.ok_or(Error("CORRUPT_STORE"))?;
        if let Some(dependency) = dependency {
            let memory =
                histories
                    .iter()
                    .try_fold(dependency.retained_bytes(), |total, history| {
                        total
                            .checked_add(history.retained_bytes())
                            .ok_or(Error("RESOURCE_LIMIT"))
                    })?;
            if memory
                .checked_add(retained_bytes)
                .and_then(|n| n.checked_add(candidate_memory))
                .is_none_or(|n| n > memory_limit)
            {
                return Err(Error("RESOURCE_LIMIT"));
            }
            read_operation::step(
                c,
                std::mem::size_of::<std::sync::Arc<workflows::ValidatedHistory>>(),
            )?;
            histories.push(std::sync::Arc::new(dependency));
        }
        inventory.push(current);
        checked.extend(current_checked);
    }
    if !retained.borrow().is_empty() || publication::cut(c)? != operation_cut {
        return Err(Error("CORRUPT_STORE"));
    }
    origin.check(c)?;
    let context = make_context_with_history(
        c,
        p,
        root,
        initial,
        ContextEvidence {
            operation_cut,
            evidence_cut: operation_cut,
            bindings: bindings.clone(),
            children: &checked,
            candidates: &candidates,
        },
        ContextHistory {
            histories: &histories,
            memberships: Some(&memberships),
            foreign_initial,
        },
    )?;
    for child in &checked {
        expansion_children::remember_verified_candidate(c, child)?;
    }
    #[cfg(test)]
    MEMBERSHIP_GATE_PROBE.with(|counter| {
        let mut probe = counter.get();
        probe.prefix_calls += 1;
        probe.binding_replay_work += replay_before - read_operation::remaining_work(c);
        counter.set(probe);
    });
    if let Some(capture) = capture.as_mut() {
        **capture = captured_digest;
    }
    Ok(NativePrefix { context, inventory })
}

/// Read every recognized binding history before returning any metadata prefix.
/// This does not recursively ask family readers to authenticate their own prefix.
pub(super) fn binding_metadata(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
) -> Result<Vec<BindingMetadata>, Error> {
    binding_metadata_with_foreign(c, p, initial, None).map(|(bindings, _)| bindings)
}

// Use the existing (name, version, key, cut) primary key for the common native
// metadata namespace. The other four disjoint ranges retain EVERY other name
// and version, including corrupt/unknown ones. No new index or catalogue rule.
const BINDING_PROJECTION_KEYS_QUERY: &str = "
    WITH namespace_keys AS (
        SELECT entity_key,valid_from FROM read_projection_versions
        WHERE projection_name='metadata' AND projection_version='1' AND entity_key GLOB ?1
        UNION ALL
        SELECT entity_key,valid_from FROM read_projection_versions
        WHERE projection_name='metadata' AND projection_version<'1' AND entity_key GLOB ?1
        UNION ALL
        SELECT entity_key,valid_from FROM read_projection_versions
        WHERE projection_name='metadata' AND projection_version>'1' AND entity_key GLOB ?1
        UNION ALL
        SELECT entity_key,valid_from FROM read_projection_versions
        WHERE projection_name<'metadata' AND entity_key GLOB ?1
        UNION ALL
        SELECT entity_key,valid_from FROM read_projection_versions
        WHERE projection_name>'metadata' AND entity_key GLOB ?1
    )
    SELECT CASE WHEN length(CAST(entity_key AS BLOB))<=?3 THEN entity_key ELSE NULL END
    FROM namespace_keys ORDER BY entity_key,valid_from LIMIT ?2";

fn binding_metadata_with_foreign(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    alternate: Option<&WorkflowInitialView>,
) -> Result<(Vec<BindingMetadata>, Option<WorkflowInitialView>), Error> {
    let root = read_operation::operation_root(c)?;
    let origin = read_operation::CohortOrigin::capture(c, p, &root)?;
    let workflow = initial["command"]["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    // Re-entry may share ONLY static content admitted by a previous complete
    // walk in this exact operation/Root/profile/SQL scope. Every binding fact,
    // slot, projection and namespace audit below still executes, and the caller
    // still revalidates producer readiness and reopens physical FILEs.
    let previous = context(c, p, workflow)?;
    if previous
        .as_ref()
        .is_some_and(|previous| &previous.initial != initial)
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let roles = initial
        .get("declared_expansions")
        .ok_or(Error("CORRUPT_STORE"))?;
    if roles["format_version"] != 2 {
        return Err(Error("CORRUPT_STORE"));
    }
    let cohorts = roles["cohorts"].as_array().ok_or(Error("CORRUPT_STORE"))?;
    let cap = i64::try_from(
        cohorts
            .len()
            .checked_add(1)
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )
    .map_err(|_| Error("RESOURCE_LIMIT"))?;
    let old: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND kind='WORKFLOW_EXPANSION_BOUND') OR EXISTS(SELECT 1 FROM read_projection_versions WHERE projection_name='workflow-expansion' AND entity_key=?1)",
        [workflow], |row| row.get(0),
    ).map_err(db_error)?;
    if old {
        return Err(Error("CORRUPT_STORE"));
    }
    let sequences = {
        let mut statement = c.prepare("SELECT sequence FROM facts WHERE entity_id=?1 AND kind=?2 ORDER BY sequence LIMIT ?3").map_err(db_error)?;
        statement
            .query_map(params![workflow, BINDING_KIND, cap], |row| {
                row.get::<_, i64>(0)
            })
            .map_err(db_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(db_error)?
    };
    let prefix = format!("declared-keyed-cohort-binding:{workflow}:");
    read_operation::step(c, prefix.len())?;
    let keys = {
        let mut statement = c.prepare(BINDING_PROJECTION_KEYS_QUERY).map_err(db_error)?;
        statement
            .query_map(
                params![
                    format!("{prefix}*"),
                    cap,
                    i64::try_from(p.limits.bytes).map_err(|_| Error("RESOURCE_LIMIT"))?
                ],
                |row| row.get::<_, Option<String>>(0),
            )
            .map_err(db_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(db_error)?
            .into_iter()
            .map(|key| {
                let key = key.ok_or(Error("CORRUPT_STORE"))?;
                read_operation::step(c, key.len())?;
                Ok(key)
            })
            .collect::<Result<Vec<_>, Error>>()?
    };
    if sequences.len() > cohorts.len() || sequences.len() != keys.len() {
        return Err(Error("CORRUPT_STORE"));
    }
    let mut expected_keys = std::collections::BTreeSet::new();
    let mut result: Vec<BindingMetadata> = Vec::new();
    let mut metadata_retained_bytes = 0usize;
    for (index, sequence) in sequences.into_iter().enumerate() {
        read_operation::step(c, 1)?;
        let body = file_outputs::read_fact(c, p, sequence, BINDING_KIND, workflow)?;
        let mut fields = vec![
            "kind",
            "workflow_id",
            "plan_digest",
            "cohort_index",
            "record_id",
            "seal_intent",
            "seal_sequence",
            "incarnation",
            "owner_generation",
            "committed_sequence",
        ];
        if body.get("execution_segment").is_some() {
            fields.push("execution_segment");
        }
        exact_fields(body.as_object().ok_or(Error("CORRUPT_STORE"))?, &fields)?;
        let intent = body["seal_intent"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        let id = body["record_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        let held = previous.as_ref().and_then(|previous| {
            previous
                .bindings
                .iter()
                .find(|binding| binding.record["record_id"] == id)
        });
        let (record, birth, contract, retained_bytes) = if let Some(binding) = held {
            read_operation::step(
                c,
                id.len()
                    .checked_add(std::mem::size_of::<BindingMetadata>())
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            (
                binding.record.clone(),
                binding.birth,
                std::sync::Arc::clone(&binding.contract),
                binding.retained_bytes,
            )
        } else {
            let (record, birth, _, parsed_contract, native_payload_bytes) =
                seal_record_parts(c, p, id, Some(initial), alternate)?;
            // Immediate native authentication already encoded these exact bytes.
            // Reuse its checked length for retention, not a discarded encoding.
            // An ordinary memo hit without that native contract keeps the full
            // original reconstruction and its actual work charge.
            let payload_bytes = if parsed_contract.is_some() {
                native_payload_bytes
            } else {
                let bytes = canonical(&record["payload"], p)?;
                read_operation::step(
                    c,
                    bytes.len().checked_mul(5).ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
                bytes.len()
            };
            let contract = if let Some(contract) = parsed_contract {
                contract
            } else {
                std::sync::Arc::new(read_operation::native_phase(c, || {
                    WorkflowExpansionContract::parse(&record["payload"], p.limits)
                })?)
            };
            // Closed native parsed trees, not arbitrary Arc<Value> owners. Cover
            // record+contract trees, typed cohort metadata and ancestor Arc slots
            // conservatively, including headers. This never replaces F1's whole
            // construction-owner walk or bounds only the selected Definition.
            let retained = payload_bytes
                .checked_mul(512)
                .and_then(|n| n.checked_add(std::mem::size_of::<WorkflowExpansionContract>()))
                .and_then(|n| {
                    n.checked_add(
                        p.limits
                            .depth
                            .checked_mul(std::mem::size_of::<BindingMetadata>())?,
                    )
                })
                .and_then(|n| n.checked_add(2 * std::mem::size_of::<usize>()))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            if retained > p.limit("parser_memory_bytes")? {
                return Err(Error("RESOURCE_LIMIT"));
            }
            (record, birth, contract, retained)
        };
        metadata_retained_bytes = metadata_retained_bytes
            .checked_add(retained_bytes)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if metadata_retained_bytes > p.limit("parser_memory_bytes")? {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let namespace = Namespace::for_contract(c, p, initial, &contract, intent)?;
        if namespace.index != index.to_string() || namespace.seal_intent != intent {
            return Err(Error("CORRUPT_STORE"));
        }
        let key = namespace.binding_key();
        read_operation::step(c, key.len())?;
        expected_keys.insert(key.clone());
        let mut expected = object!({"workflow_id":workflow,"record_id":id,"seal_intent":intent,
            "seal_sequence":birth.to_string(),"incarnation":record["payload"]["workflow"]["incarnation"],
            "owner_generation":record["payload"]["workflow"]["owner_generation"],"committed_sequence":sequence.to_string()});
        namespace.decorate_binding(&mut expected)?;
        mapped_invocation_authority::decorate(c, p, initial, &mut expected, sequence)?;
        let members = record["payload"]["templates"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?;
        let expected_sequence = birth
            .checked_add(i64::try_from(members.len()).map_err(|_| Error("RESOURCE_LIMIT"))?)
            .and_then(|n| n.checked_add(1))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if body != expected || sequence != expected_sequence || publication::cut(c)? < sequence {
            return Err(Error("CORRUPT_STORE"));
        }
        // read_fact already authenticated this exact fact's canonical bytes and
        // digest under these limits. The enclosing origin checks SQL freshness
        // before returning metadata. Compare the projection with that same row,
        // not a second encoding/hash of its already-checked decoded body.
        let valid = if c.is_autocommit() {
            // Outside a pinned snapshot retain the original current-row count.
            c.query_row(
                "SELECT (SELECT count(*) FROM (SELECT 1 FROM read_projection_versions WHERE entity_key=?1 LIMIT 2))=1 AND EXISTS(SELECT 1 FROM read_projection_versions v JOIN facts f ON f.sequence=?2 AND f.kind=?3 AND f.entity_id=?4 WHERE v.projection_name='metadata' AND v.projection_version='1' AND v.entity_key=?1 AND v.valid_from=?2 AND v.valid_to IS NULL AND v.tombstone=0 AND v.body=f.canonical_body AND v.body_digest=f.body_digest)",
                params![key, sequence, BINDING_KIND, workflow], |row| row.get(0),
            ).map_err(db_error)?
        } else {
            // `keys` includes every name/version for this namespace. The early
            // cardinality check proves its LIMIT did not truncate it. Within
            // this read-only transaction the exact count is already available;
            // do not rescan unrelated projection rows for every binding.
            let unique = projection_key_is_unique(c, &keys, &key, prefix.len())?;
            let present: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM read_projection_versions v JOIN facts f ON f.sequence=?2 AND f.kind=?3 AND f.entity_id=?4 WHERE v.projection_name='metadata' AND v.projection_version='1' AND v.entity_key=?1 AND v.valid_from=?2 AND v.valid_to IS NULL AND v.tombstone=0 AND v.body=f.canonical_body AND v.body_digest=f.body_digest)",
                params![key, sequence, BINDING_KIND, workflow], |row| row.get(0),
            ).map_err(db_error)?;
            unique && present
        };
        if !valid {
            return Err(Error("CORRUPT_STORE"));
        }
        let (primary, primary_sequence) =
            receipt(c, p, intent, OPERATION, KIND)?.ok_or(Error("CORRUPT_STORE"))?;
        let mut expected_primary = object!({"intent_id":intent,"record_id":id,"contract_id":contract.contract_id(),
            "incarnation":record["payload"]["workflow"]["incarnation"],"owner_generation":record["payload"]["workflow"]["owner_generation"],
            "committed_sequence":birth.to_string(),"template_count":members.len().to_string()});
        mapped_invocation_authority::decorate(c, p, initial, &mut expected_primary, birth)?;
        if primary_sequence != birth || primary != expected_primary {
            return Err(Error("CORRUPT_STORE"));
        }
        let generation = contract.generation().ok_or(Error("CORRUPT_STORE"))?;
        if generation.prior_seals().len() != result.len() {
            return Err(Error("CORRUPT_STORE"));
        }
        for (reference, prior) in generation.prior_seals().iter().zip(&result) {
            read_operation::step(c, 1)?;
            if reference.seal_id()
                != prior.record["record_id"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?
                || reference.seal_intent() != prior.intent
                || i64::try_from(reference.binding_sequence()).ok() != Some(prior.sequence)
                || prior.sequence >= birth
                || prior.birth >= birth
            {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        historical_sequences(&record["payload"], birth)?;
        for (ordinal, member) in members.iter().enumerate() {
            let command = member["command_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            let (slot, slot_sequence) =
                receipt(c, p, command, SLOT_OPERATION, SLOT_KIND)?.ok_or(Error("CORRUPT_STORE"))?;
            let mut expected = object!({"intent_id":command,"record_id":id,"workflow_id":workflow,
                "task_path":member["task_path"],"incarnation":record["payload"]["workflow"]["incarnation"],
                "owner_generation":record["payload"]["workflow"]["owner_generation"],"committed_sequence":slot_sequence.to_string()});
            namespace.decorate_slot(&mut expected)?;
            mapped_invocation_authority::decorate(c, p, initial, &mut expected, slot_sequence)?;
            let contradictory: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM runtime_admissions WHERE command_id=?1) OR EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND kind IN ('TASK_ADMITTED','TASK_COMPLETED','WORKFLOW_TASK_CANCELED_UNSTARTED','WORKFLOW_EXPANSION_TEMPLATE_RESERVED'))",
                [command], |row| row.get(0),
            ).map_err(db_error)?;
            if slot != expected
                || contradictory
                || slot_sequence
                    != birth
                        .checked_add(i64::try_from(ordinal).map_err(|_| Error("RESOURCE_LIMIT"))?)
                        .and_then(|n| n.checked_add(1))
                        .ok_or(Error("RESOURCE_LIMIT"))?
            {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        result.push(BindingMetadata {
            record,
            contract,
            retained_bytes,
            intent: intent.to_owned(),
            birth,
            sequence,
        });
    }
    if keys.iter().any(|key| !expected_keys.remove(key)) || !expected_keys.is_empty() {
        return Err(Error("CORRUPT_STORE"));
    }
    audit_template_namespace(c, p, initial, &result)?;
    let foreign_initial = audit_seal_namespace(c, p, initial, &result, alternate)?;
    origin.check(c)?;
    Ok((result, foreign_initial))
}

/// Exact uniqueness in the complete SQL-BINARY-sorted namespace key list. The
/// sole native caller already matched the literal ASCII workflow prefix with
/// GLOB (validated event IDs contain no pattern characters). Compare only the
/// remaining suffix, without rescanning that prefix or constructing another map.
fn projection_key_is_unique(
    c: &Connection,
    keys: &[String],
    expected: &str,
    prefix_bytes: usize,
) -> Result<bool, Error> {
    let expected = expected.get(prefix_bytes..).ok_or(Error("CORRUPT_STORE"))?;
    let comparison = expected
        .len()
        .checked_add(1)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let mut low = 0;
    let mut high = keys.len();
    while low < high {
        let middle = low + (high - low) / 2;
        read_operation::step(c, comparison)?;
        let actual = keys[middle]
            .get(prefix_bytes..)
            .ok_or(Error("CORRUPT_STORE"))?;
        match actual.cmp(expected) {
            std::cmp::Ordering::Less => low = middle + 1,
            std::cmp::Ordering::Greater => high = middle,
            std::cmp::Ordering::Equal => {
                if middle > 0 {
                    read_operation::step(c, comparison)?;
                    if keys[middle - 1].get(prefix_bytes..) == Some(expected) {
                        return Ok(false);
                    }
                }
                if middle + 1 < keys.len() {
                    read_operation::step(c, comparison)?;
                    if keys[middle + 1].get(prefix_bytes..) == Some(expected) {
                        return Ok(false);
                    }
                }
                return Ok(true);
            }
        }
    }
    Ok(false)
}

pub(super) fn template_is_bound(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    id: &str,
) -> Result<bool, Error> {
    let workflow = initial["command"]["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    // A complete current prefix already audited the entire binding namespace in
    // this exact origin. Historical prefixes cannot prove current nonmembership.
    let held = context(c, p, workflow)?.filter(|context| !context.is_historical());
    let loaded;
    let bindings: &[BindingMetadata] = if let Some(context) = &held {
        if &context.initial != initial {
            return Err(Error("CORRUPT_STORE"));
        }
        &context.bindings
    } else {
        loaded = binding_metadata(c, p, initial)?;
        &loaded
    };
    let mut bound = false;
    for binding in bindings {
        for member in binding.record["payload"]["templates"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
        {
            read_operation::step(c, id.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
            if member["command_id"] == id {
                bound = true;
                break;
            }
        }
        if bound {
            break;
        }
    }
    if let Some(context) = held {
        context.origin.check_profile(c, p)?;
    }
    Ok(bound)
}
