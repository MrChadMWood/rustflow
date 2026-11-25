//! Connection-scoped cooperative work/deadline bounds for native read proofs.
//! Query response bytes retain their separate public meaning. No I/O authority.
use super::*;
#[cfg(test)]
#[path = "independent_native2_cache_inspection.rs"]
pub(super) mod independent_native2_cache_inspection;

#[cfg(test)]
#[path = "authority_scope_author_tests.rs"]
mod authority_scope_author_tests;
use std::{
    cell::RefCell,
    collections::BTreeMap,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

thread_local! {
    // Handles are scoped to one synchronous operation and one connection, never
    // shared across workspaces or retained as process-wide validation authority.
    static ACTIVE: RefCell<BTreeMap<usize, Weak<State>>> = const { RefCell::new(BTreeMap::new()) };
}

fn key(connection: &Connection) -> usize {
    std::ptr::from_ref(connection) as usize
}
fn active(connection: &Connection) -> Option<Arc<State>> {
    ACTIVE.with(|map| map.borrow().get(&key(connection)).and_then(Weak::upgrade))
}

struct Cache {
    values: BTreeMap<String, CachedProof>,
    bytes: usize,
    serial: usize,
}

/// Shared immutable read data, never an authorization capability. A caller that
/// actually needs an owned tree must explicitly admit that proportional copy.
#[derive(Clone, Debug)]
pub(super) struct ReadValue {
    value: Arc<Value>,
    bytes: Option<usize>,
    partition_space: Option<Arc<flow_model::partition::PinnedSpace>>,
    time_axis: Option<Arc<flow_model::partition::time::ValidatedTimeAxis>>,
    calendar: Option<Arc<flow_model::calendar::PinnedCalendar>>,
    invocation_pin: Option<Arc<flow_model::partition::time::InvocationTimePin>>,
    asset_payload: Option<Arc<flow_model::asset::AssetPayload>>,
    task_assignments: Option<Arc<flow_model::workflow::partitions::TaskPartitionAssignments>>,
    workflow: Option<Arc<WorkflowMembers>>,
    generation_readiness: Option<Arc<GenerationDependency>>,
    logical_shape: Option<LogicalShape>,
    source_command_bytes: Option<usize>,
    family_encoding: Option<Arc<expansion_families::FamilyEncoding>>,
    allocation_encoding: Option<Arc<expansion_children::AllocationEncoding>>,
    allocation_slot_encoding: Option<Arc<expansion_children::AllocationSlotEncoding>>,
    extra_retained_bytes: usize,
}

/// Plain immutable DATA only, not a candidate or producer authority. Native
/// completion roots have no typed sidecars; retain their Arc and checked bound
/// without retaining the general-purpose read shell.
#[derive(Debug)]
pub(super) struct CompactPlainReadData {
    value: Arc<Value>,
    bytes: usize,
}
impl CompactPlainReadData {
    pub(super) fn from_read_value(read: ReadValue) -> Result<Self, Error> {
        // Exhaustive destructuring makes a future sidecar require an explicit
        // decision here. Never silently flatten annotated or unbounded data.
        match read {
            ReadValue {
                value,
                bytes: Some(bytes),
                partition_space: None,
                time_axis: None,
                calendar: None,
                invocation_pin: None,
                asset_payload: None,
                task_assignments: None,
                workflow: None,
                generation_readiness: None,
                logical_shape: None,
                source_command_bytes: None,
                family_encoding: None,
                allocation_encoding: None,
                allocation_slot_encoding: None,
                extra_retained_bytes: 0,
            } => Ok(Self { value, bytes }),
            _ => Err(Error("CORRUPT_STORE")),
        }
    }

    pub(super) fn value(&self) -> &Value {
        self.value.as_ref()
    }

    /// Rebuild only the owned API shell, sharing the exact original tree and
    /// bound. The caller admits the full ReadValue handoff before calling this.
    pub(super) fn shared_read_value(&self) -> ReadValue {
        ReadValue {
            value: Arc::clone(&self.value),
            bytes: Some(self.bytes),
            partition_space: None,
            time_axis: None,
            calendar: None,
            invocation_pin: None,
            asset_payload: None,
            task_assignments: None,
            workflow: None,
            generation_readiness: None,
            logical_shape: None,
            source_command_bytes: None,
            family_encoding: None,
            allocation_encoding: None,
            allocation_slot_encoding: None,
            extra_retained_bytes: 0,
        }
    }
}
#[derive(Debug)]
struct WorkflowMembers {
    construction: ReadValue,
    logical_bytes: usize,
    terminal_shared_bytes: [usize; 3],
}

struct GenerationDependency {
    plan: Arc<flow_model::keyed_expansions::GenerationReadiness>,
    origin: CohortOrigin,
}
impl std::fmt::Debug for GenerationDependency {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GenerationDependency")
            .finish_non_exhaustive()
    }
}

/// Exact node count and maximum relative depth of an admitted immutable tree.
/// Computation metadata only: it grants no store, owner, cut or DATA authority.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct LogicalShape {
    pub(super) nodes: usize,
    pub(super) depth: usize,
}
impl LogicalShape {
    /// Replace one top-level null placeholder in an already admitted wrapper.
    pub(super) fn with_member(
        self,
        member: Self,
        limits: flow_model::Limits,
    ) -> Result<Self, Error> {
        let nodes = self
            .nodes
            .checked_sub(1)
            .and_then(|n| n.checked_add(member.nodes))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let depth = self
            .depth
            .max(member.depth.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?);
        if member.nodes == 0 || nodes > limits.nodes || depth > limits.depth {
            return Err(Error("RESOURCE_LIMIT"));
        }
        Ok(Self { nodes, depth })
    }
    pub(super) fn with_appended_member(
        self,
        member: Self,
        limits: flow_model::Limits,
    ) -> Result<Self, Error> {
        let nodes = self
            .nodes
            .checked_add(member.nodes)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let depth = self
            .depth
            .max(member.depth.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?);
        if self.nodes == 0 || member.nodes == 0 || nodes > limits.nodes || depth > limits.depth {
            return Err(Error("RESOURCE_LIMIT"));
        }
        Ok(Self { nodes, depth })
    }
}
impl std::ops::Deref for ReadValue {
    type Target = Value;
    fn deref(&self) -> &Value {
        &self.value
    }
}
impl PartialEq for ReadValue {
    fn eq(&self, other: &Self) -> bool {
        self.value == other.value
    }
}
impl PartialEq<Value> for ReadValue {
    fn eq(&self, other: &Value) -> bool {
        self.value.as_ref() == other
    }
}
impl ReadValue {
    /// The loader has established a canonical encoded-size upper bound while
    /// verifying this tree. Reuse it instead of serializing again for retention.
    /// Owned copies are charged this bound, so it must never undercount.
    pub(super) fn with_size_bound(value: Value, bytes: usize) -> Self {
        Self::with_shared_size_bound(Arc::new(value), bytes)
    }

    /// Preserve the loader's already allocated immutable owner and size bound.
    /// No new sidecar, metadata field or retained tree is introduced.
    pub(super) fn with_shared_size_bound(value: Arc<Value>, bytes: usize) -> Self {
        Self {
            value,
            bytes: Some(bytes),
            partition_space: None,
            time_axis: None,
            calendar: None,
            invocation_pin: None,
            asset_payload: None,
            task_assignments: None,
            workflow: None,
            generation_readiness: None,
            logical_shape: None,
            source_command_bytes: None,
            family_encoding: None,
            allocation_encoding: None,
            allocation_slot_encoding: None,
            extra_retained_bytes: 0,
        }
    }

    /// Consume the native family body together with its privately minted encoding.
    pub(super) fn with_family_encoding(
        value: Value,
        bytes: usize,
        encoding: expansion_families::FamilyEncoding,
    ) -> Result<Self, Error> {
        let retained = encoding.retained_bytes()?;
        let mut result = Self::with_size_bound(value, bytes);
        result.extra_retained_bytes = result
            .extra_retained_bytes
            .checked_add(retained)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        result.family_encoding = Some(Arc::new(encoding));
        Ok(result)
    }

    pub(super) fn family_encoding(&self) -> Result<&expansion_families::FamilyEncoding, Error> {
        self.family_encoding
            .as_deref()
            .ok_or(Error("CORRUPT_STORE"))
    }

    /// Consume the native allocation body and its privately minted encoding.
    /// The loader has already admitted the metadata allocation work.
    pub(super) fn with_allocation_encoding(
        value: Value,
        bytes: usize,
        encoding: Arc<expansion_children::AllocationEncoding>,
    ) -> Result<Self, Error> {
        let retained = encoding.retained_bytes()?;
        let mut result = Self::with_size_bound(value, bytes);
        result.extra_retained_bytes = result
            .extra_retained_bytes
            .checked_add(retained)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        result.allocation_encoding = Some(encoding);
        Ok(result)
    }

    pub(super) fn allocation_encoding(
        &self,
    ) -> Result<&expansion_children::AllocationEncoding, Error> {
        self.allocation_encoding
            .as_deref()
            .ok_or(Error("CORRUPT_STORE"))
    }

    /// Pair one fully validated space with its immutable wire tree. Callers must
    /// admit the complete parse before this constructor, not just field copying.
    pub(super) fn with_partition_space(
        value: Value,
        bytes: usize,
        limits: flow_model::Limits,
    ) -> Result<Self, Error> {
        let space = flow_model::partition::PinnedSpace::from_record(&value, limits)?;
        Ok(Self {
            value: Arc::new(value),
            bytes: Some(bytes),
            partition_space: Some(Arc::new(space)),
            time_axis: None,
            calendar: None,
            invocation_pin: None,
            asset_payload: None,
            task_assignments: None,
            workflow: None,
            generation_readiness: None,
            logical_shape: None,
            source_command_bytes: None,
            family_encoding: None,
            allocation_encoding: None,
            allocation_slot_encoding: None,
            // The typed space's serialized fields are a subset of this record.
            // Count both retained representations, even if several contextual
            // proofs share the same immutable allocations.
            extra_retained_bytes: bytes,
        })
    }

    pub(super) fn partition_space(&self) -> Result<Arc<flow_model::partition::PinnedSpace>, Error> {
        self.partition_space
            .as_ref()
            .map(Arc::clone)
            .ok_or(Error("CORRUPT_STORE"))
    }

    pub(super) fn with_time_axis(
        value: Value,
        bytes: usize,
        limits: flow_model::Limits,
    ) -> Result<Self, Error> {
        let axis = flow_model::partition::time::ValidatedTimeAxis::from_record(&value, limits)?;
        Ok(Self {
            value: Arc::new(value),
            bytes: Some(bytes),
            partition_space: None,
            time_axis: Some(Arc::new(axis)),
            calendar: None,
            invocation_pin: None,
            asset_payload: None,
            task_assignments: None,
            workflow: None,
            generation_readiness: None,
            logical_shape: None,
            source_command_bytes: None,
            family_encoding: None,
            allocation_encoding: None,
            allocation_slot_encoding: None,
            extra_retained_bytes: bytes,
        })
    }

    pub(super) fn time_axis(
        &self,
    ) -> Result<Arc<flow_model::partition::time::ValidatedTimeAxis>, Error> {
        self.time_axis
            .as_ref()
            .map(Arc::clone)
            .ok_or(Error("CORRUPT_STORE"))
    }

    /// Retain the compiled immutable calendar beside its derived TIME metadata.
    /// The caller must have authenticated its exact binding and full membership.
    pub(super) fn with_calendar(
        value: Value,
        calendar: flow_model::calendar::PinnedCalendar,
    ) -> Result<Self, Error> {
        Self::with_shared_calendar(value, Arc::new(calendar))
    }

    // Count the full typed representation for every retained proof entry, even
    // when another entry holds the same allocation.
    pub(super) fn with_shared_calendar(
        value: Value,
        calendar: Arc<flow_model::calendar::PinnedCalendar>,
    ) -> Result<Self, Error> {
        let retained = calendar.retained_bytes()?;
        Ok(Self {
            value: Arc::new(value),
            bytes: None,
            partition_space: None,
            time_axis: None,
            calendar: Some(calendar),
            invocation_pin: None,
            asset_payload: None,
            task_assignments: None,
            workflow: None,
            generation_readiness: None,
            logical_shape: None,
            source_command_bytes: None,
            family_encoding: None,
            allocation_encoding: None,
            allocation_slot_encoding: None,
            extra_retained_bytes: retained,
        })
    }

    pub(super) fn calendar(&self) -> Result<Arc<flow_model::calendar::PinnedCalendar>, Error> {
        self.calendar
            .as_ref()
            .map(Arc::clone)
            .ok_or(Error("CORRUPT_STORE"))
    }

    /// Retain the typed payload already required by content validation. The
    /// conservative node/string overhead bound counts this representation in
    /// addition to the wire tree; it grants no contextual or producer authority.
    pub(super) fn with_asset_payload(
        value: Value,
        bytes: usize,
        limits: flow_model::Limits,
    ) -> Result<Self, Error> {
        let retained = bytes
            .checked_mul(64)
            .and_then(|n| n.checked_add(std::mem::size_of::<flow_model::asset::AssetPayload>()))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let parsed = flow_model::asset::parse_record(&value, limits)?;
        let mut result = Self::with_size_bound(value, bytes);
        result.asset_payload = Some(Arc::new(parsed));
        result.extra_retained_bytes = retained;
        Ok(result)
    }

    pub(super) fn asset_payload(&self) -> Result<Arc<flow_model::asset::AssetPayload>, Error> {
        self.asset_payload
            .as_ref()
            .map(Arc::clone)
            .ok_or(Error("CORRUPT_STORE"))
    }

    pub(super) fn with_task_assignments(
        assignments: flow_model::workflow::partitions::TaskPartitionAssignments,
        bytes: usize,
    ) -> Result<Self, Error> {
        let retained = bytes
            .checked_mul(64)
            .and_then(|n| {
                n.checked_add(std::mem::size_of::<
                    flow_model::workflow::partitions::TaskPartitionAssignments,
                >())
            })
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let mut value = Self::with_size_bound(Value::Null, 4);
        value.task_assignments = Some(Arc::new(assignments));
        value.extra_retained_bytes = retained;
        Ok(value)
    }

    pub(super) fn task_assignments(
        &self,
    ) -> Result<Arc<flow_model::workflow::partitions::TaskPartitionAssignments>, Error> {
        self.task_assignments
            .as_ref()
            .map(Arc::clone)
            .ok_or(Error("CORRUPT_STORE"))
    }

    pub(super) fn with_invocation_pin(
        mut self,
        pin: flow_model::partition::time::InvocationTimePin,
    ) -> Result<Self, Error> {
        self.extra_retained_bytes = self
            .extra_retained_bytes
            .checked_add(pin.retained_bytes()?)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        self.invocation_pin = Some(Arc::new(pin));
        Ok(self)
    }

    pub(super) fn shared_invocation_pin(
        &self,
        c: &Connection,
    ) -> Result<Arc<flow_model::partition::time::InvocationTimePin>, Error> {
        step(c, 1)?;
        self.invocation_pin
            .as_ref()
            .map(Arc::clone)
            .ok_or(Error("CORRUPT_STORE"))
    }

    pub(super) fn invocation_pin_fields(
        &self,
        c: &Connection,
    ) -> Result<flow_model::partition::time::InvocationTimePinFields<'_>, Error> {
        step(c, 1)?;
        Ok(self
            .invocation_pin
            .as_ref()
            .ok_or(Error("CORRUPT_STORE"))?
            .fields())
    }
    /// Reserve an owned projection from this authenticated tree before copying
    /// its strings/values. The established envelope bound is conservative for
    /// projections of its payload and needs no temporary serialization.
    pub(super) fn reserve_owned(&self, c: &Connection) -> Result<(), Error> {
        if let Some(state) = active(c) {
            let bytes = match self.bytes {
                Some(bytes) => bytes,
                None => cache_size(&state, &self.value)?,
            };
            state.step(bytes)?;
            native_owned_memory(c, bytes.checked_mul(128).ok_or(Error("RESOURCE_LIMIT"))?)?;
        }
        Ok(())
    }
    pub(super) fn encoded_bytes(&self) -> Result<usize, Error> {
        self.bytes.ok_or(Error("CORRUPT_STORE"))
    }
    /// The memo's retention metric mixes encoded wire sizes and already expanded
    /// sidecar reservations. Expand only the former. In particular a generation
    /// readiness's retained_bytes is already an owned-representation bound, not
    /// another JSON byte count to multiply by 128.
    fn owned_memory_bound(&self, bytes: usize) -> Result<usize, Error> {
        let mut bound = bytes
            .checked_mul(128)
            .and_then(|n| n.checked_add(self.extra_retained_bytes))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        for present in [self.partition_space.is_some(), self.time_axis.is_some()] {
            if present {
                bound = bound
                    .checked_add(bytes.checked_mul(127).ok_or(Error("RESOURCE_LIMIT"))?)
                    .ok_or(Error("RESOURCE_LIMIT"))?;
            }
        }
        if let Some(members) = &self.workflow {
            let construction = &members.construction;
            let wire = construction.encoded_bytes()?;
            let memo_bytes = wire
                .checked_add(construction.extra_retained_bytes)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            bound = bound
                .checked_sub(memo_bytes)
                .and_then(|n| n.checked_add(construction.owned_memory_bound(wire).ok()?))
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
        Ok(bound)
    }
    pub(super) fn with_allocation_slot_encoding(
        mut self,
        encoding: Arc<expansion_children::AllocationSlotEncoding>,
    ) -> Result<Self, Error> {
        self.extra_retained_bytes = self
            .extra_retained_bytes
            .checked_add(encoding.retained_bytes()?)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        self.allocation_slot_encoding = Some(encoding);
        Ok(self)
    }
    pub(super) fn allocation_slot_encoding(
        &self,
    ) -> Option<&expansion_children::AllocationSlotEncoding> {
        self.allocation_slot_encoding.as_deref()
    }
    /// SOURCE initial loader supplies the exact canonical command length from
    /// its request-digest verification, bound to this immutable raw allocation.
    pub(super) fn with_source_command_size(mut self, bytes: usize) -> Result<Self, Error> {
        if self.source_command_bytes.is_some()
            || self["command"].as_object().is_none()
            || bytes > self.encoded_bytes()?
            || bytes < 2
        {
            return Err(Error("CORRUPT_STORE"));
        }
        self.extra_retained_bytes = self
            .extra_retained_bytes
            .checked_add(std::mem::size_of::<usize>())
            .ok_or(Error("RESOURCE_LIMIT"))?;
        self.source_command_bytes = Some(bytes);
        Ok(self)
    }
    pub(super) fn source_command_bytes(&self) -> Result<usize, Error> {
        self.source_command_bytes.ok_or(Error("CORRUPT_STORE"))
    }
    #[cfg(test)]
    pub(super) fn raw_owners_for_test(&self) -> usize {
        Arc::strong_count(&self.value)
    }
    /// Extract only the retained proofs of an already verified construction.
    /// No generic raw-member escape: workflow physical views are ineligible.
    pub(super) fn into_construction_configuration(
        self,
        c: &Connection,
        p: &OperationalProfile,
    ) -> Result<Value, Error> {
        if self.workflow.is_some()
            || self["state"] != "COMMITTED"
            || self
                .get("configuration_resolutions")
                .is_none_or(|proofs| !proofs.is_object())
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let id = self["intent_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        // No proportional tree exists in an empty map. Its fixed copy avoids
        // evicting an authenticated construction that later callers still use.
        if self["configuration_resolutions"]
            .as_object()
            .is_some_and(|proofs| proofs.is_empty())
        {
            copy_value(c, p, &self["configuration_resolutions"], 0)?;
            return Ok(self["configuration_resolutions"].clone());
        }
        step(
            c,
            id.len()
                .checked_add("construction:".len())
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let key = format!("construction:{id}");
        self.release_cached(c, &key)?;
        step(c, 1)?;
        match Arc::try_unwrap(self.value) {
            Ok(mut raw) => raw
                .as_object_mut()
                .and_then(|fields| fields.remove("configuration_resolutions"))
                .ok_or(Error("CORRUPT_STORE")),
            Err(raw) => {
                let proofs = &raw["configuration_resolutions"];
                copy_value(c, p, proofs, 0)?;
                Ok(proofs.clone())
            }
        }
    }
    /// Return only the unchanged SOURCE command, not a generic partial raw tree.
    pub(super) fn into_source_command(self, c: &Connection, name: &str) -> Result<Value, Error> {
        let bytes = self.source_command_bytes()?;
        self.release_cached(c, name)?;
        step(c, 1)?;
        match Arc::try_unwrap(self.value) {
            Ok(mut raw) => raw
                .as_object_mut()
                .and_then(|fields| fields.remove("command"))
                .ok_or(Error("CORRUPT_STORE")),
            Err(value) => {
                step(c, bytes)?;
                native_owned_memory(c, bytes.checked_mul(128).ok_or(Error("RESOURCE_LIMIT"))?)?;
                Ok(value["command"].clone())
            }
        }
    }
    pub(super) fn with_logical_shape(value: Value, bytes: usize, shape: LogicalShape) -> Self {
        let mut result = Self::with_size_bound(value, bytes);
        result.logical_shape = Some(shape);
        result.extra_retained_bytes = std::mem::size_of::<LogicalShape>();
        result
    }
    /// Construction inspection already counted the exact body parsed into this
    /// owner. Populate the existing inline Option, without a new allocation or
    /// retained representation. ReadValue and CachedProof already contain its
    /// full storage even for None; their layouts/retention bounds do not grow.
    pub(super) fn with_shared_logical_shape(
        value: Arc<Value>,
        bytes: usize,
        shape: LogicalShape,
    ) -> Self {
        let mut result = Self::with_shared_size_bound(value, bytes);
        result.logical_shape = Some(shape);
        result
    }
    pub(super) fn optional_logical_shape(&self) -> Option<LogicalShape> {
        self.logical_shape
    }
    pub(super) fn logical_shape(&self) -> Result<LogicalShape, Error> {
        self.logical_shape.ok_or(Error("CORRUPT_STORE"))
    }
    /// Only the workflow loader may attach its separately verified immutable
    /// member. Account its whole retained representation even when shared.
    pub(super) fn with_workflow(
        value: Value,
        bytes: usize,
        construction: ReadValue,
        logical_bytes: usize,
        terminal_shared_bytes: [usize; 3],
    ) -> Result<Self, Error> {
        let retained = Self::workflow_member_bytes(&construction)?;
        let mut result = Self::with_size_bound(value, bytes);
        result.workflow = Some(Arc::new(WorkflowMembers {
            construction,
            logical_bytes,
            terminal_shared_bytes,
        }));
        result.extra_retained_bytes = retained;
        Ok(result)
    }

    /// Pure attachment arithmetic shared with the deferred initial loader. That
    /// loader must retain this gate at the old view-construction point, not move
    /// an overflow/unbounded-data refusal behind later native dependency work.
    pub(super) fn workflow_member_bytes(construction: &ReadValue) -> Result<usize, Error> {
        construction
            .encoded_bytes()?
            .checked_add(construction.extra_retained_bytes)
            .and_then(|n| n.checked_add(std::mem::size_of::<WorkflowMembers>()))
            .ok_or(Error("RESOURCE_LIMIT"))
    }
    pub(super) fn workflow_construction(&self) -> &Value {
        &self
            .workflow
            .as_ref()
            .expect("validated workflow view")
            .construction
    }
    pub(super) fn shared_value(&self) -> Arc<Value> {
        Arc::clone(&self.value)
    }
    pub(super) fn with_generation_readiness(
        mut self,
        c: &Connection,
        p: &OperationalProfile,
        plan: Option<(
            Arc<flow_model::keyed_expansions::GenerationReadiness>,
            CohortOrigin,
        )>,
    ) -> Result<Self, Error> {
        if let Some((plan, origin)) = plan {
            // Count the same admitted owner reservation even when its Arc is
            // shared. Include this fresh dependency cell and both Arc headers;
            // the readiness header is deliberately also covered in Model's
            // reservation. No old origin/prefix is copied into the new cell.
            let retained = plan
                .retained_bytes()
                .checked_add(std::mem::size_of::<GenerationDependency>())
                .and_then(|n| n.checked_add(4 * std::mem::size_of::<usize>()))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            if retained > p.limit("parser_memory_bytes")? {
                return Err(Error("RESOURCE_LIMIT"));
            }
            step(c, std::mem::size_of::<GenerationDependency>())?;
            origin.check(c)?;
            self.extra_retained_bytes = self
                .extra_retained_bytes
                .checked_add(retained)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            self.generation_readiness = Some(Arc::new(GenerationDependency { plan, origin }));
        }
        Ok(self)
    }

    pub(super) fn generation_readiness(
        &self,
        c: &Connection,
        p: &OperationalProfile,
    ) -> Result<Option<&Arc<flow_model::keyed_expansions::GenerationReadiness>>, Error> {
        if let Some(dependency) = &self.generation_readiness {
            dependency.origin.check_profile(c, p)?;
            Ok(Some(&dependency.plan))
        } else {
            Ok(None)
        }
    }

    /// Optional static handoff only. Stale SQL or another operation is a miss,
    /// not renewed authority. Budget/profile failures still propagate.
    pub(super) fn current_generation_initial(
        &self,
        c: &Connection,
        p: &OperationalProfile,
    ) -> Result<bool, Error> {
        let Some(dependency) = &self.generation_readiness else {
            return Ok(false);
        };
        match dependency.origin.is_current(c) {
            Ok(false) | Err(Error("INVALID_READ_OPERATION")) => return Ok(false),
            Err(error) => return Err(error),
            Ok(true) => {}
        }
        dependency.origin.check_profile(c, p)?;
        Ok(true)
    }

    /// Immutable profile data from this native initial's authenticated origin.
    /// Unlike offered-profile agreement this takes no replacement profile: it
    /// cannot establish authority for different caller fields or renew a budget.
    pub(super) fn generation_profile_owner(
        &self,
        c: &Connection,
    ) -> Result<Option<Arc<OperationalProfile>>, Error> {
        self.generation_readiness
            .as_ref()
            .map(|dependency| dependency.origin.profile_owner(c))
            .transpose()
    }
    pub(super) fn workflow_construction_proof(&self) -> Result<ReadValue, Error> {
        Ok(self
            .workflow
            .as_ref()
            .ok_or(Error("CORRUPT_STORE"))?
            .construction
            .clone())
    }
    /// Optional immutable access; absent attachments are a static handoff miss.
    pub(super) fn workflow_construction_ref(&self) -> Option<&ReadValue> {
        self.workflow.as_ref().map(|members| &members.construction)
    }
    pub(super) fn workflow_terminal_shared_bytes(&self) -> Result<[usize; 3], Error> {
        Ok(self
            .workflow
            .as_ref()
            .ok_or(Error("CORRUPT_STORE"))?
            .terminal_shared_bytes)
    }
    pub(super) fn reserve_workflow_terminal_shared(&self, c: &Connection) -> Result<(), Error> {
        let bytes = self
            .workflow_terminal_shared_bytes()?
            .into_iter()
            .try_fold(0usize, |sum, bytes| {
                sum.checked_add(bytes).ok_or(Error("RESOURCE_LIMIT"))
            })?;
        step(c, bytes)?;
        native_owned_memory(c, bytes.checked_mul(128).ok_or(Error("RESOURCE_LIMIT"))?)
    }

    /// Consume only the unchanged terminal fields of a fully verified workflow.
    /// This is not a generic raw-JSON ownership escape: physical construction
    /// references and other initial-only fields are never returned.
    pub(super) fn into_workflow_terminal_shared(
        self,
        c: &Connection,
        name: &str,
    ) -> Result<[Value; 3], Error> {
        self.workflow_terminal_shared_bytes()?;
        self.release_cached(c, name)?;
        step(c, 1)?;
        match Arc::try_unwrap(self.value) {
            Ok(mut raw) => {
                let fields = raw.as_object_mut().ok_or(Error("CORRUPT_STORE"))?;
                let command = fields.remove("command").ok_or(Error("CORRUPT_STORE"))?;
                let records = fields
                    .get_mut("records")
                    .and_then(Value::as_object_mut)
                    .ok_or(Error("CORRUPT_STORE"))?;
                let run = records.remove("run").ok_or(Error("CORRUPT_STORE"))?;
                let plan = records.remove("plan").ok_or(Error("CORRUPT_STORE"))?;
                Ok([command, run, plan])
            }
            Err(value) => {
                let shared = Self { value, ..self };
                shared.reserve_workflow_terminal_shared(c)?;
                Ok([
                    shared["command"].clone(),
                    shared["records"]["run"].clone(),
                    shared["records"]["plan"].clone(),
                ])
            }
        }
    }
    pub(super) fn owned_workflow(&self, c: &Connection) -> Result<Value, Error> {
        let members = self.workflow.as_ref().ok_or(Error("CORRUPT_STORE"))?;
        step(c, members.logical_bytes)?;
        native_owned_memory(
            c,
            members
                .logical_bytes
                .checked_mul(128)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let mut result = serde_json::Map::new();
        for (name, value) in self.value.as_object().ok_or(Error("CORRUPT_STORE"))? {
            result.insert(
                name.clone(),
                if name == "construction" {
                    members.construction.value.as_ref().clone()
                } else {
                    value.clone()
                },
            );
        }
        step(c, 1)?;
        Ok(Value::Object(result))
    }
    pub(super) fn into_owned(self, c: &Connection) -> Result<Value, Error> {
        // A workflow proof's raw tree contains physical references, not its
        // public logical value. Never let a generic ownership path expose it.
        if self.workflow.is_some() {
            return self.owned_workflow(c);
        }
        step(c, 1)?;
        match Arc::try_unwrap(self.value) {
            Ok(value) => Ok(value),
            Err(value) => {
                let shared = Self { value, ..self };
                shared.reserve_owned(c)?;
                Ok(shared.value.as_ref().clone())
            }
        }
    }

    /// Transfer a final result after its store proofs are complete. Release only
    /// this exact retained allocation; other readers force the ordinary charged
    /// clone and keep the bounded cache entry. A unique transfer evicts the
    /// entry, so later proof lookup must load and authenticate again.
    pub(super) fn into_owned_releasing(self, c: &Connection, name: &str) -> Result<Value, Error> {
        self.release_cached(c, name)?;
        self.into_owned(c)
    }

    fn release_cached(&self, c: &Connection, name: &str) -> Result<(), Error> {
        if let Some(state) = active(c) {
            let mut cache = state.cache.lock().map_err(|_| Error("CORRUPT_STORE"))?;
            let work = name
                .len()
                .checked_add(1)
                .and_then(|n| n.checked_mul(2 + cache.values.len().max(1).ilog2() as usize))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            state.step(work)?;
            if let Some(proof) = cache.values.get(name)
                && Arc::ptr_eq(&proof.value, &self.value)
                // Dropping the cache helps only if it leaves this consumer as
                // sole owner. Otherwise we must copy anyway, so retain the
                // immutable proof instead of discarding useful authentication.
                && Arc::strong_count(&self.value) == 2
            {
                let bytes = cache
                    .bytes
                    .checked_sub(proof.retained_bytes)
                    .ok_or(Error("CORRUPT_STORE"))?;
                // Drop the cache's Arc before attempting the ownership move.
                cache.values.remove(name);
                cache.bytes = bytes;
            }
        }
        Ok(())
    }
}
struct CachedProof {
    value: Arc<Value>,
    bytes: usize,
    partition_space: Option<Arc<flow_model::partition::PinnedSpace>>,
    time_axis: Option<Arc<flow_model::partition::time::ValidatedTimeAxis>>,
    calendar: Option<Arc<flow_model::calendar::PinnedCalendar>>,
    invocation_pin: Option<Arc<flow_model::partition::time::InvocationTimePin>>,
    asset_payload: Option<Arc<flow_model::asset::AssetPayload>>,
    task_assignments: Option<Arc<flow_model::workflow::partitions::TaskPartitionAssignments>>,
    workflow: Option<Arc<WorkflowMembers>>,
    logical_shape: Option<LogicalShape>,
    source_command_bytes: Option<usize>,
    family_encoding: Option<Arc<expansion_families::FamilyEncoding>>,
    allocation_encoding: Option<Arc<expansion_children::AllocationEncoding>>,
    extra_retained_bytes: usize,
    retained_bytes: usize,
    used: usize,
}
struct State {
    active: AtomicBool,
    commit_handoff: AtomicBool,
    remaining: AtomicUsize,
    stopped: AtomicU8,
    deadline: Instant,
    depth: usize,
    profile_id: String,
    profile: Arc<OperationalProfile>,
    profile_comparison_bytes: AtomicUsize,
    root: Mutex<Option<Arc<Root>>>,
    memo_changes: AtomicU64,
    cohort_bound: AtomicBool,
    cohort_depth: AtomicUsize,
    frames: Mutex<GuardSet>,
    proofs: Mutex<GuardSet>,
    cache: Mutex<Cache>,
    cohort_context: Mutex<Option<Arc<expansion_publication::CohortContext>>>,
    cache_rows: usize,
    cache_bytes: usize,
    limits: flow_model::Limits,
    observation_resources: Mutex<Option<ObservationResources>>,
    native_owned_bytes: AtomicUsize,
    native_owned_unknown: AtomicBool,
    unbounded_native_loads: AtomicUsize,
    resource_owner: Arc<()>,
}

// One monotone reservation authority for the lifetime of this native operation.
// It is deliberately not keyed by a cut: values can remain live across writes.
// Dropping an observation Budget or evicting a memo never refunds these counters.
struct ObservationResources {
    memory: usize,
    staging: usize,
    descriptors: usize,
    source_work: usize,
}

// Cache retention needs encoded length, not an allocated canonical byte vector.
// Object order cannot change length. Walk the already validated JSON tree with
// the same node/depth/structural-number bounds and charge emitted scalar bytes.
struct CacheSize<'a> {
    state: &'a State,
    limits: flow_model::Limits,
    bytes: usize,
    nodes: usize,
    depth: usize,
}
impl std::io::Write for CacheSize<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.state
            .step(bytes.len())
            .map_err(|_| std::io::Error::other("RESOURCE_LIMIT"))?;
        self.bytes = self
            .bytes
            .checked_add(bytes.len())
            .filter(|n| *n <= self.limits.bytes)
            .ok_or_else(|| std::io::Error::other("RESOURCE_LIMIT"))?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
impl CacheSize<'_> {
    fn punctuation(&mut self, count: usize) -> Result<(), Error> {
        self.state.step(count)?;
        self.bytes = self
            .bytes
            .checked_add(count)
            .filter(|n| *n <= self.limits.bytes)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(())
    }
    fn visit(&mut self, value: &Value, depth: usize) -> Result<(), Error> {
        self.state.step(1)?;
        if depth > self.limits.depth || self.nodes == 0 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        self.nodes -= 1;
        self.depth = self.depth.max(depth);
        match value {
            Value::Array(items) => {
                self.punctuation(2 + items.len().saturating_sub(1))?;
                for item in items {
                    self.visit(item, depth + 1)?;
                }
            }
            Value::Object(fields) => {
                self.object_fields(
                    fields.iter().map(|(key, value)| (key.as_str(), value)),
                    depth,
                    &mut |_, _, _| {},
                )?;
            }
            Value::Number(number) => {
                if !number
                    .as_i64()
                    .is_some_and(|n| n.unsigned_abs() < (1 << 53))
                    && !number.as_u64().is_some_and(|n| n < (1 << 53))
                {
                    return Err(Error("INVALID_STRUCTURAL_NUMBER"));
                }
                serde_json::to_writer(self, number).map_err(|_| Error("RESOURCE_LIMIT"))?;
            }
            _ => serde_json::to_writer(self, value).map_err(|_| Error("RESOURCE_LIMIT"))?,
        }
        Ok(())
    }

    fn object_fields<'a>(
        &mut self,
        fields: impl ExactSizeIterator<Item = (&'a str, &'a Value)>,
        depth: usize,
        observed: &mut (impl FnMut(&str, usize, LogicalShape) + ?Sized),
    ) -> Result<(), Error> {
        if fields.len() > self.nodes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        self.punctuation(2 + fields.len().saturating_sub(1) + fields.len())?;
        for (key, value) in fields {
            serde_json::to_writer(&mut *self, key).map_err(|_| Error("RESOURCE_LIMIT"))?;
            let bytes = self.bytes;
            let nodes = self.nodes;
            let outer_depth = self.depth;
            self.depth = depth + 1;
            self.visit(value, depth + 1)?;
            observed(
                key,
                self.bytes - bytes,
                LogicalShape {
                    nodes: nodes - self.nodes,
                    depth: self.depth - depth - 1,
                },
            );
            self.depth = self.depth.max(outer_depth);
        }
        Ok(())
    }
}
fn cache_size(state: &State, value: &Value) -> Result<usize, Error> {
    cache_bounds(state, value).map(|(bytes, _)| bytes)
}

fn cache_bounds(state: &State, value: &Value) -> Result<(usize, LogicalShape), Error> {
    bounded_size(state, value, state.limits)
}

fn bounded_size(
    state: &State,
    value: &Value,
    limits: flow_model::Limits,
) -> Result<(usize, LogicalShape), Error> {
    let mut size = size_walker(state, limits)?;
    size.visit(value, 0)?;
    Ok((
        size.bytes,
        LogicalShape {
            nodes: size.limits.nodes - size.nodes,
            depth: size.depth,
        },
    ))
}

fn size_walker(state: &State, limits: flow_model::Limits) -> Result<CacheSize<'_>, Error> {
    limits.validate()?;
    let limits = flow_model::Limits {
        bytes: limits.bytes.min(state.limits.bytes),
        nodes: limits.nodes.min(state.limits.nodes),
        depth: limits.depth.min(state.limits.depth),
        integer_digits: limits.integer_digits.min(state.limits.integer_digits),
    };
    Ok(CacheSize {
        state,
        limits,
        bytes: 0,
        nodes: limits.nodes,
        depth: 0,
    })
}

#[cfg(test)]
pub(super) fn admit_logical_object(
    c: &Connection,
    fields: &[(&str, &Value)],
    limits: flow_model::Limits,
) -> Result<usize, Error> {
    let state = active(c).ok_or(Error("CORRUPT_STORE"))?;
    let mut size = size_walker(&state, limits)?;
    size.state.step(1)?;
    size.nodes = size.nodes.checked_sub(1).ok_or(Error("RESOURCE_LIMIT"))?;
    size.object_fields(fields.iter().copied(), 0, &mut |_, _, _| {})?;
    Ok(size.bytes)
}

pub(super) fn admit_logical_object_parts(
    c: &Connection,
    fields: &[(&str, &Value)],
    limits: flow_model::Limits,
    observed: &mut dyn FnMut(&str, usize, LogicalShape),
) -> Result<usize, Error> {
    let state = active(c).ok_or(Error("CORRUPT_STORE"))?;
    let mut size = size_walker(&state, limits)?;
    if fields.len() >= size.nodes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    size.state.step(1)?;
    size.nodes = size.nodes.checked_sub(1).ok_or(Error("RESOURCE_LIMIT"))?;
    size.object_fields(fields.iter().copied(), 0, observed)?;
    Ok(size.bytes)
}

/// Admit a complete logical public value without allocating an encoded copy.
/// This is separate from retention admission of any compact physical record.
pub(super) fn admit_logical(c: &Connection, value: &Value) -> Result<usize, Error> {
    let state = active(c).ok_or(Error("CORRUPT_STORE"))?;
    cache_size(&state, value)
}

/// Apply caller-specific structural limits as well as the inherited operation's
/// limits while using the same bounded, charged scalar-size walk.
pub(super) fn admit_logical_with_limits(
    c: &Connection,
    value: &Value,
    limits: flow_model::Limits,
) -> Result<usize, Error> {
    let state = active(c).ok_or(Error("CORRUPT_STORE"))?;
    bounded_size(&state, value, limits).map(|(bytes, _)| bytes)
}

pub(super) fn admit_logical_bounds(
    c: &Connection,
    value: &Value,
) -> Result<(usize, LogicalShape), Error> {
    let state = active(c).ok_or(Error("CORRUPT_STORE"))?;
    cache_bounds(&state, value)
}

pub(super) fn compose_logical_member(
    c: &Connection,
    wrapper: LogicalShape,
    member: LogicalShape,
    bytes: usize,
    limits: flow_model::Limits,
) -> Result<LogicalShape, Error> {
    let state = active(c).ok_or(Error("CORRUPT_STORE"))?;
    state.step(1)?;
    if bytes > limits.bytes || bytes > state.limits.bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let shape = wrapper.with_member(member, limits)?;
    wrapper.with_member(member, state.limits)?;
    Ok(shape)
}

pub(super) fn append_logical_member(
    c: &Connection,
    wrapper: LogicalShape,
    member: LogicalShape,
    bytes: usize,
    limits: flow_model::Limits,
) -> Result<LogicalShape, Error> {
    let state = active(c).ok_or(Error("CORRUPT_STORE"))?;
    state.step(1)?;
    if bytes > limits.bytes || bytes > state.limits.bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let shape = wrapper.with_appended_member(member, limits)?;
    wrapper.with_appended_member(member, state.limits)?;
    Ok(shape)
}

impl State {
    fn failure(&self) -> Option<Error> {
        match self.stopped.load(Ordering::Relaxed) {
            1 => Some(Error("RESOURCE_LIMIT")),
            2 => Some(Error("ARTIFACT_DEADLINE")),
            _ => None,
        }
    }
    fn check(&self) -> Result<(), Error> {
        if self.commit_handoff.load(Ordering::Relaxed) {
            return Ok(());
        }
        if let Some(error) = self.failure() {
            return Err(error);
        }
        if Instant::now() >= self.deadline {
            self.stopped.store(2, Ordering::Relaxed);
            return Err(Error("ARTIFACT_DEADLINE"));
        }
        Ok(())
    }
    fn step(&self, units: usize) -> Result<(), Error> {
        if self.commit_handoff.load(Ordering::Relaxed) {
            return Ok(());
        }
        self.check()?;
        if self
            .remaining
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                left.checked_sub(units)
            })
            .is_err()
        {
            self.stopped.store(1, Ordering::Relaxed);
            return Err(Error("RESOURCE_LIMIT"));
        }
        Ok(())
    }
}

pub(super) struct Operation {
    state: Arc<State>,
    key: usize,
    outer: bool,
}

/// Identity of an existing invocation only, never a read/native authority or a
/// way to renew its meter. No State field or registry entry is installed.
pub(super) struct PureInvocationGuard {
    state: Weak<State>,
    connection: usize,
}

impl PureInvocationGuard {
    /// Weak immutable data owner only; no native check or allowance renewal.
    pub(super) fn profile_owner(&self) -> Option<Weak<OperationalProfile>> {
        self.state
            .upgrade()
            .map(|state| Arc::downgrade(&state.profile))
    }

    pub(super) const fn fixed_backing_bytes() -> usize {
        std::mem::size_of::<State>() + 2 * std::mem::size_of::<usize>()
    }
    /// A bounded, nonfallible optional-computation guard. Native origin/root/
    /// cut/physical checks remain independent and run at their original points.
    pub(super) fn matches(&self, c: &Connection) -> bool {
        self.connection == key(c)
            && self.state.upgrade().is_some_and(|state| {
                state.active.load(Ordering::Relaxed)
                    && !state.commit_handoff.load(Ordering::Relaxed)
            })
    }
}

pub(super) fn current_invocation_guard(c: &Connection) -> Result<PureInvocationGuard, Error> {
    let state = active(c).ok_or(Error("INVALID_READ_OPERATION"))?;
    state.check()?;
    Ok(PureInvocationGuard {
        state: Arc::downgrade(&state),
        connection: key(c),
    })
}

#[cfg(test)]
mod pure_invocation_tests {
    use super::*;

    #[test]
    fn pure_invocation_identity_cannot_extend_a_finished_operation() {
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux-dx008.json"),
            true,
        )
        .unwrap();
        let c = Connection::open_in_memory().unwrap();
        let other = Connection::open_in_memory().unwrap();
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let saved = operation.state.clone();
        let guard = PureInvocationGuard {
            state: Arc::downgrade(&saved),
            connection: key(&c),
        };
        let remaining = remaining_work(&c);
        assert!(guard.matches(&c));
        assert!(!guard.matches(&other));
        assert_eq!(
            remaining_work(&c),
            remaining,
            "identity does not spend or renew native work"
        );
        let nested = Operation::begin(&c, &saved.profile, Instant::now()).unwrap();
        assert!(guard.matches(&c));
        nested.finish(&c, Ok(())).unwrap();
        operation.finish(&c, Ok(())).unwrap();
        assert!(
            !guard.matches(&c),
            "a retained old State owner cannot keep this invocation active"
        );
        let next = Operation::begin(&c, &saved.profile, Instant::now()).unwrap();
        assert!(
            !guard.matches(&c),
            "same connection and old profile pointer are not same invocation"
        );
        next.finish(&c, Ok(())).unwrap();
    }
}
impl Operation {
    pub(super) fn begin_at_root(
        c: &Connection,
        p: &OperationalProfile,
        root: &Root,
        started: Instant,
    ) -> Result<Self, Error> {
        let operation = Self::begin(c, p, started)?;
        bind_root(c, p, root)?;
        #[cfg(test)]
        super::author_permission_controls::at_root_begin(c, p, root);
        Ok(operation)
    }
    pub(super) fn check(&self, connection: &Connection) -> Result<(), Error> {
        if self.key != key(connection) {
            return Err(Error("CORRUPT_STORE"));
        }
        if !self.state.active.load(Ordering::Relaxed)
            || self.state.commit_handoff.load(Ordering::Relaxed)
            || active(connection).is_none_or(|installed| !Arc::ptr_eq(&installed, &self.state))
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        self.state.step(1)
    }

    pub(super) fn begin(
        connection: &Connection,
        profile: &OperationalProfile,
        started: Instant,
    ) -> Result<Self, Error> {
        if let Some(state) = active(connection) {
            state.check()?;
            if state.profile_id != profile.profile_id
                || (state.cohort_bound.load(Ordering::Relaxed)
                    && !same_profile(&state.profile, profile))
            {
                return Err(Error("PROFILE_CONFLICT"));
            }
            return Ok(Self {
                state,
                key: key(connection),
                outer: false,
            });
        }
        let deadline = started
            .checked_add(Duration::from_millis(
                u64::try_from(profile.limit("reader_lifetime_ms")?)
                    .map_err(|_| Error("RESOURCE_LIMIT"))?,
            ))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let state = Arc::new(State {
            active: AtomicBool::new(true),
            commit_handoff: AtomicBool::new(false),
            remaining: AtomicUsize::new(profile.limit("parser_work")?),
            stopped: AtomicU8::new(0),
            deadline,
            depth: profile.limits.depth,
            profile_id: profile.profile_id.clone(),
            profile: Arc::new(profile.clone()),
            profile_comparison_bytes: AtomicUsize::new(0),
            root: Mutex::new(None),
            memo_changes: AtomicU64::new(connection.total_changes()),
            cohort_bound: AtomicBool::new(false),
            cohort_depth: AtomicUsize::new(0),
            frames: Mutex::new(GuardSet::default()),
            proofs: Mutex::new(GuardSet::default()),
            cache: Mutex::new(Cache {
                values: BTreeMap::new(),
                bytes: 0,
                serial: 0,
            }),
            cohort_context: Mutex::new(None),
            cache_rows: profile.query_rows,
            cache_bytes: profile
                .limits
                .bytes
                .checked_mul(profile.query_rows)
                .ok_or(Error("RESOURCE_LIMIT"))?,
            limits: profile.limits,
            observation_resources: Mutex::new(None),
            native_owned_bytes: AtomicUsize::new(0),
            native_owned_unknown: AtomicBool::new(false),
            unbounded_native_loads: AtomicUsize::new(0),
            resource_owner: Arc::new(()),
        });
        state.check()?;
        let meter = Arc::clone(&state);
        connection
            .progress_handler(
                1,
                Some(move || {
                    if !meter.active.load(Ordering::Relaxed)
                        || meter.commit_handoff.load(Ordering::Relaxed)
                        || meter.failure().is_some()
                    {
                        // Once a statement is interrupted, allow SQLite's rollback and
                        // cleanup statements. The latched reason still prevents success.
                        return false;
                    }
                    meter.step(1).is_err()
                }),
            )
            .map_err(db_error)?;
        ACTIVE.with(|map| {
            map.borrow_mut()
                .insert(key(connection), Arc::downgrade(&state))
        });
        Ok(Self {
            state,
            key: key(connection),
            outer: true,
        })
    }
    /// Only a newly created outer operation cloned this exact offered profile.
    /// Borrowing it avoids equal-field comparisons without a new owner or proof.
    /// Nested callers must keep their offered profile: before cohort binding,
    /// begin() deliberately defers some effective-field conflict checks.
    pub(super) fn created_profile(&self) -> Option<&OperationalProfile> {
        self.outer.then_some(self.state.profile.as_ref())
    }

    pub(super) fn finish<T>(
        self,
        connection: &Connection,
        result: Result<T, Error>,
    ) -> Result<T, Error> {
        let bounded = self.state.check();
        if self.key != key(connection) {
            return Err(Error("CORRUPT_STORE"));
        }
        if self.outer {
            connection
                .progress_handler(0, None::<fn() -> bool>)
                .map_err(db_error)?;
        }
        bounded?;
        result
    }
}
impl Drop for Operation {
    fn drop(&mut self) {
        if self.outer {
            // Also makes an installed callback inert during panic unwinding.
            self.state.active.store(false, Ordering::Relaxed);
            if let Ok(mut cache) = self.state.cache.lock() {
                cache.values.clear();
                cache.bytes = 0;
            }
            ACTIVE.with(|map| map.borrow_mut().remove(&self.key));
            #[cfg(test)]
            EXPIRE_NATIVE_PHASE.with(|remaining| {
                if remaining.get().is_some_and(|(owner, _)| owner == self.key) {
                    remaining.set(None);
                }
            });
        }
    }
}

pub(super) fn step(connection: &Connection, units: usize) -> Result<(), Error> {
    if let Some(state) = active(connection) {
        state.step(units)?;
    }
    Ok(())
}

/// Preserve memo_prepared's post-load check before a workflow rejects a fully
/// authenticated INTENDED construction without exporting an owned tree. This
/// adds no work debit, operation, allowance or deadline. The pending result would
/// not have entered the memo; its caller performs only the original header/state
/// checks before returning the existing refusal.
pub(super) fn check_pending_construction_handoff(connection: &Connection) -> Result<(), Error> {
    #[cfg(test)]
    expire_native_phase_for_test(connection);
    if let Some(state) = active(connection) {
        state.check()?;
    }
    Ok(())
}

/// Refuse a manual resource admission without fabricating a work debit. Retain
/// an earlier failure/deadline and latch the active pre-commit read operation.
/// Commit handoff keeps its existing semantics; outside a read this is local.
pub(super) fn resource_limit(connection: &Connection) -> Error {
    if let Some(state) = active(connection) {
        if let Err(error) = state.check() {
            return error;
        }
        if !state.commit_handoff.load(Ordering::Relaxed) {
            let _ = state
                .stopped
                .compare_exchange(0, 1, Ordering::Relaxed, Ordering::Relaxed);
            return state.failure().unwrap_or(Error("RESOURCE_LIMIT"));
        }
    }
    Error("RESOURCE_LIMIT")
}

/// Choose an optional implementation only when its complete fallback fits. This
/// grants no credit or authority and never refuses: an absent/short operation
/// must take the original path, which retains its ordinary errors and debits.
pub(super) fn work_available(connection: &Connection, units: usize) -> bool {
    active(connection).is_some_and(|state| {
        state.failure().is_none() && state.remaining.load(Ordering::Relaxed) >= units
    })
}

/// Reuse this operation's exact meter/deadline on a private scratch connection.
/// The callback carries no writer authority and creates no independent budget.
pub(super) fn scratch_meter(
    connection: &Connection,
) -> Result<crate::expansion_spool::SharedMeter, Error> {
    let state = active(connection).ok_or(Error("INVALID_READ_OPERATION"))?;
    Ok(std::sync::Arc::new(move |units| state.step(units)))
}

/// Join observation work to the active connection's lifetime, not to a call or
/// proof cut. Previously exported native memo/output envelopes are a monotone
/// debt, including evicted trees and outputs still held by the caller.
pub(super) fn observation_budget(
    c: &Connection,
    p: &OperationalProfile,
) -> Result<flow_model::observation::Budget, Error> {
    let state = active(c).ok_or(Error("INVALID_READ_OPERATION"))?;
    state.check()?;
    if !same_profile(&state.profile, p) {
        return Err(Error("INVALID_READ_OPERATION"));
    }
    if state.unbounded_native_loads.load(Ordering::Relaxed) != 0
        || state.native_owned_unknown.load(Ordering::Relaxed)
        || state.cohort_depth.load(Ordering::Relaxed) != 0
    {
        return Err(resource_limit(c));
    }
    #[cfg(test)]
    OBSERVATION_JOINED_COHORT.set(state.cohort_bound.load(Ordering::Relaxed));
    {
        let mut resources = state
            .observation_resources
            .lock()
            .map_err(|_| Error("CORRUPT_STORE"))?;
        if resources.is_none() {
            let fixed = flow_model::identity::canonical_size(&p.payload, p.limits)?
                .checked_mul(128)
                .and_then(|n| n.checked_add(65536))
                .ok_or_else(|| resource_limit(c))?;
            let memory = p
                .limit("parser_memory_bytes")?
                .checked_sub(state.native_owned_bytes.load(Ordering::Relaxed))
                .and_then(|n| n.checked_sub(fixed))
                .ok_or_else(|| resource_limit(c))?;
            *resources = Some(ObservationResources {
                memory,
                staging: p.limit("observation_staging_bytes")?,
                // Root + operation root + owner/content locks + SQLite main,
                // WAL/SHM + at most four transient native capture/verify handles.
                // The observation reader adds its own monotone reservations.
                descriptors: p
                    .limit("live_descriptors")?
                    .checked_sub(16)
                    .ok_or_else(|| resource_limit(c))?,
                source_work: p.limit("observation_invocation_work")?,
            });
        }
    }
    // Each nested budget owns callback allocations even though it shares every
    // counter. Admit those before allocating them; dropping a budget is no refund.
    native_owned_memory(c, 1024)?;
    let reserve = Arc::clone(&state);
    flow_model::observation::Budget::with_shared_resources(
        p,
        scratch_meter(c)?,
        Arc::new(move |request| {
            if !reserve.active.load(Ordering::Relaxed) {
                return Err(Error("INVALID_READ_OPERATION"));
            }
            reserve.check()?;
            let mut resources = reserve
                .observation_resources
                .lock()
                .map_err(|_| Error("CORRUPT_STORE"))?;
            let resources = resources.as_mut().ok_or(Error("INVALID_READ_OPERATION"))?;
            use flow_model::observation::Reservation;
            let (remaining, amount) = match request {
                Reservation::Memory(n) => (&mut resources.memory, n),
                Reservation::Staging(n) => (&mut resources.staging, n),
                Reservation::Descriptors(n) => (&mut resources.descriptors, n),
                Reservation::SourceWork(n) => (&mut resources.source_work, n),
            };
            let Some(next) = remaining.checked_sub(amount) else {
                reserve.stopped.store(1, Ordering::Relaxed);
                return Err(Error("RESOURCE_LIMIT"));
            };
            *remaining = next;
            Ok(())
        }),
        Arc::clone(&state.resource_owner),
    )
}

pub(super) fn check_observation_budget(
    c: &Connection,
    b: &flow_model::observation::Budget,
) -> Result<(), Error> {
    let state = active(c).ok_or(Error("INVALID_READ_OPERATION"))?;
    state.check()?;
    if !b.has_resource_owner(&state.resource_owner) {
        return Err(Error("INVALID_READ_OPERATION"));
    }
    Ok(())
}

#[cfg(test)]
pub(super) fn observation_memory_remaining(c: &Connection) -> usize {
    active(c)
        .unwrap()
        .observation_resources
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .memory
}

#[cfg(test)]
thread_local! {
    static OBSERVATION_JOINED_COHORT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
pub(super) fn take_observation_cohort_join() -> bool {
    OBSERVATION_JOINED_COHORT.replace(false)
}

#[cfg(test)]
pub(super) fn observation_composition_usage(
    c: &Connection,
) -> (usize, usize, Option<usize>, usize, bool) {
    let state = active(c).unwrap();
    let memory = state
        .observation_resources
        .lock()
        .unwrap()
        .as_ref()
        .map(|r| r.memory);
    (
        state.remaining.load(Ordering::Relaxed),
        state.native_owned_bytes.load(Ordering::Relaxed),
        memory,
        state.cohort_depth.load(Ordering::Relaxed),
        state.cohort_bound.load(Ordering::Relaxed),
    )
}

#[cfg(test)]
mod observation_resource_tests {
    use super::*;

    #[test]
    fn native_projection_copy_helpers_cannot_grow_after_observation_exhaustion() {
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux-dx008.json"),
            true,
        )
        .unwrap();
        for string in [false, true] {
            let c = Connection::open_in_memory().unwrap();
            let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
            let held = serde_json::json!({"payload": ["retained", 42]});
            copy_value(&c, &p, &held, 0).unwrap();
            let mut budget = observation_budget(&c, &p).unwrap();
            budget.memory(observation_memory_remaining(&c)).unwrap();
            let result = if string {
                copy_string(&c, "another string")
            } else {
                copy_value(&c, &p, &held, 0)
            };
            assert_eq!(result.unwrap_err().0, "RESOURCE_LIMIT");
            assert_eq!(held["payload"][1], 42);
            assert_eq!(
                operation.finish(&c, Ok(())).unwrap_err().0,
                "RESOURCE_LIMIT"
            );
        }
    }

    #[test]
    fn observation_reservations_are_connection_scoped_and_native_growth_is_preflighted() {
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux-dx008.json"),
            true,
        )
        .unwrap();
        let c = Connection::open_in_memory().unwrap();
        let other = Connection::open_in_memory().unwrap();
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let other_operation = Operation::begin(&other, &p, Instant::now()).unwrap();
        let budget = observation_budget(&c, &p).unwrap();
        assert_eq!(
            check_observation_budget(&other, &budget).unwrap_err().0,
            "INVALID_READ_OPERATION"
        );
        let mut loaded = false;
        let result = memo_shared(&c, "unreserved-native-loader", || {
            loaded = true;
            Ok(Some(serde_json::json!({"new":"native tree"})))
        });
        assert_eq!(result.unwrap_err().0, "RESOURCE_LIMIT");
        assert!(!loaded);
        assert_eq!(
            operation.finish(&c, Ok(())).unwrap_err().0,
            "RESOURCE_LIMIT"
        );
        other_operation.finish(&other, Ok(())).unwrap();
    }

    #[test]
    fn already_live_native_memo_clone_uses_the_observation_reservation() {
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux-dx008.json"),
            true,
        )
        .unwrap();
        let c = Connection::open_in_memory().unwrap();
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let native = memo_shared(&c, "native-tree", || Ok(Some(serde_json::json!({"n":1}))))
            .unwrap()
            .unwrap();
        let mut budget = observation_budget(&c, &p).unwrap();
        budget.memory(observation_memory_remaining(&c)).unwrap();
        let result = native.clone().into_owned(&c);
        assert_eq!(result.unwrap_err().0, "RESOURCE_LIMIT");
        assert_eq!(native["n"], 1);
        assert_eq!(
            operation.finish(&c, Ok(())).unwrap_err().0,
            "RESOURCE_LIMIT"
        );
    }

    #[test]
    fn native_memo_live_owned_output_and_nested_observation_share_admission() {
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux-dx008.json"),
            true,
        )
        .unwrap();
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch("CREATE TABLE witness (value INTEGER)")
            .unwrap();
        let outer = Operation::begin(&c, &p, Instant::now()).unwrap();
        let proof = memo_shared(&c, "native-before-observation", || {
            Ok(Some(serde_json::json!({"payload":"held native tree"})))
        })
        .unwrap()
        .unwrap();
        let output = proof.clone().into_owned(&c).unwrap();
        let debt = outer.state.native_owned_bytes.load(Ordering::Relaxed);
        assert!(debt >= proof.encoded_bytes().unwrap() * 256);
        let mut first = observation_budget(&c, &p).unwrap();
        let available = observation_memory_remaining(&c);
        assert!(available < p.limit("parser_memory_bytes").unwrap() - debt);
        // Leave exactly the nested callback envelope, not a renewed data pool.
        first.memory(available - 1024).unwrap();
        let nested = Operation::begin(&c, &p, Instant::now()).unwrap();
        let mut next = observation_budget(&c, &p).unwrap();
        let mutation = next.memory(1).and_then(|()| {
            c.execute("INSERT INTO witness VALUES (1)", [])
                .map_err(db_error)?;
            Ok(())
        });
        assert_eq!(mutation.unwrap_err().0, "RESOURCE_LIMIT");
        assert_eq!(output["payload"], "held native tree");
        assert_eq!(proof["payload"], output["payload"]);
        assert_eq!(nested.finish(&c, Ok(())).unwrap_err().0, "RESOURCE_LIMIT");
        assert_eq!(outer.finish(&c, Ok(())).unwrap_err().0, "RESOURCE_LIMIT");
        assert_eq!(
            c.query_row("SELECT count(*) FROM witness", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            0
        );
        assert_eq!(next.memory(0).unwrap_err().0, "INVALID_READ_OPERATION");
    }

    #[test]
    fn nested_staging_descriptors_and_source_sublimit_do_not_renew() {
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux-dx008.json"),
            true,
        )
        .unwrap();
        for resource in ["staging", "descriptors", "source"] {
            let c = Connection::open_in_memory().unwrap();
            let outer = Operation::begin(&c, &p, Instant::now()).unwrap();
            let mut first = observation_budget(&c, &p).unwrap();
            match resource {
                "staging" => first
                    .stage(p.limit("observation_staging_bytes").unwrap())
                    .unwrap(),
                "descriptors" => first
                    .descriptors(p.limit("live_descriptors").unwrap() - 16)
                    .unwrap(),
                _ => first
                    .work(p.limit("observation_invocation_work").unwrap())
                    .unwrap(),
            }
            let nested = Operation::begin(&c, &p, Instant::now()).unwrap();
            let mut second = observation_budget(&c, &p).unwrap();
            let refused = match resource {
                "staging" => second.stage(1),
                "descriptors" => second.descriptors(1),
                _ => second.work(1),
            };
            assert_eq!(refused.unwrap_err().0, "RESOURCE_LIMIT", "{resource}");
            assert_eq!(nested.finish(&c, Ok(())).unwrap_err().0, "RESOURCE_LIMIT");
            assert_eq!(outer.finish(&c, Ok(())).unwrap_err().0, "RESOURCE_LIMIT");
        }
    }
}

/// Account a native owned envelope before copying it. Before the first
/// observation entry this records debt; afterwards it debits the same pool.
pub(super) fn native_owned_memory(c: &Connection, bytes: usize) -> Result<(), Error> {
    let Some(state) = active(c) else {
        return Ok(());
    };
    state.check()?;
    let mut resources = state
        .observation_resources
        .lock()
        .map_err(|_| Error("CORRUPT_STORE"))?;
    if let Some(resources) = resources.as_mut() {
        resources.memory = resources
            .memory
            .checked_sub(bytes)
            .ok_or_else(|| resource_limit(c))?;
    }
    state
        .native_owned_bytes
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
            used.checked_add(bytes)
        })
        .map_err(|_| resource_limit(c))?;
    Ok(())
}

#[cfg(test)]
pub(super) fn scratch_remaining_probe(connection: &Connection) -> Box<dyn Fn() -> usize> {
    let state = active(connection).expect("test owns inherited operation");
    Box::new(move || state.remaining.load(Ordering::Relaxed))
}

/// Check the inherited operation on both sides of a native authentication phase.
/// This does not charge proportional work or interrupt the phase itself. Like
/// `step`, it adds no operation or deadline when called outside an active read.
pub(super) fn native_phase<T>(
    connection: &Connection,
    phase: impl FnOnce() -> Result<T, Error>,
) -> Result<T, Error> {
    step(connection, 0)?;
    let result = phase();
    #[cfg(test)]
    expire_native_phase_for_test(connection);
    step(connection, 0)?;
    result
}

/// Scoped native cohort evidence for historical dependency reads. The carrier's
/// private constructor lives in the complete prefix verifier; it is neither a
/// caller-supplied Value nor an independently cached execution permission.
pub(super) fn cohort_context(
    c: &Connection,
) -> Result<Option<Arc<expansion_publication::CohortContext>>, Error> {
    let Some(state) = active(c) else {
        return Ok(None);
    };
    state.check()?;
    let context = state
        .cohort_context
        .lock()
        .map_err(|_| Error("CORRUPT_STORE"))?
        .clone();
    if let Some(context) = &context
        && !context.is_current(c)?
    {
        // A legitimate native write invalidates the proof just as hostile
        // same-cut mutation does. The cold dependency adapter must reprove
        // the new prefix; never fall back to singular metadata.
        clear_context_cache(&state);
        state
            .cohort_context
            .lock()
            .map_err(|_| Error("CORRUPT_STORE"))?
            .take();
        return Ok(None);
    }
    Ok(context)
}

pub(super) fn with_cohort_context<T>(
    c: &Connection,
    context: Arc<expansion_publication::CohortContext>,
    visit: impl FnOnce() -> Result<T, Error>,
) -> Result<T, Error> {
    let restore = enter_cohort_context(c, context)?;
    let result = visit();
    restore.state.check()?;
    result
}

pub(super) struct CohortContextGuard {
    state: Arc<State>,
    previous: Option<Arc<expansion_publication::CohortContext>>,
}
impl Drop for CohortContextGuard {
    fn drop(&mut self) {
        self.state.cohort_depth.fetch_sub(1, Ordering::Relaxed);
        clear_context_cache(&self.state);
        if let Ok(mut current) = self.state.cohort_context.lock() {
            *current = self.previous.take();
        }
    }
}
pub(super) fn enter_cohort_context(
    c: &Connection,
    context: Arc<expansion_publication::CohortContext>,
) -> Result<CohortContextGuard, Error> {
    let state = active(c).ok_or(Error("CORRUPT_STORE"))?;
    state.check()?;
    if state
        .observation_resources
        .lock()
        .map_err(|_| Error("CORRUPT_STORE"))?
        .is_some()
    {
        return Err(resource_limit(c));
    }
    context.check_origin(c)?;
    let mut installed = state
        .cohort_context
        .lock()
        .map_err(|_| Error("CORRUPT_STORE"))?;
    state
        .cohort_depth
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |depth| {
            (depth < state.depth).then_some(depth + 1)
        })
        .map_err(|_| Error("RESOURCE_LIMIT"))?;
    clear_context_cache(&state);
    let previous = installed.replace(context);
    drop(installed);
    Ok(CohortContextGuard { state, previous })
}

fn clear_context_cache(state: &State) {
    if let Ok(mut cache) = state.cache.lock() {
        cache.values.clear();
        cache.bytes = 0;
    }
}

pub(super) fn same_profile(a: &OperationalProfile, b: &OperationalProfile) -> bool {
    // Identity of one immutable whole profile entails equality of every field.
    // Offered copies still take the complete effective-field comparison below.
    if std::ptr::eq(a, b) {
        return true;
    }
    a.limits.bytes == b.limits.bytes
        && a.limits.depth == b.limits.depth
        && a.limits.nodes == b.limits.nodes
        && a.limits.integer_digits == b.limits.integer_digits
        && a.query_rows == b.query_rows
        && a.query_bytes == b.query_bytes
        && a.profile_id == b.profile_id
        && a.selected_store == b.selected_store
        && a.target_identity == b.target_identity
        && a.payload == b.payload
}

/// Explicit caller-owned Root for c-only dependency adapters. It is IO context,
/// not a prefix proof. A cold cohort still performs the complete native walk.
pub(super) fn bind_root(c: &Connection, p: &OperationalProfile, root: &Root) -> Result<(), Error> {
    let Some(state) = active(c) else {
        return Ok(());
    };
    state.check()?;
    if state.profile_id != p.profile_id {
        return Err(Error("PROFILE_CONFLICT"));
    }
    let mut current = state.root.lock().map_err(|_| Error("CORRUPT_STORE"))?;
    if let Some(current) = &*current {
        use std::os::unix::fs::MetadataExt;
        let a = current.file.metadata().map_err(|_| Error("STORAGE_IO"))?;
        let b = root.file.metadata().map_err(|_| Error("STORAGE_IO"))?;
        if (a.dev(), a.ino()) != (b.dev(), b.ino()) {
            return Err(Error("CORRUPT_STORE"));
        }
    } else {
        *current = Some(Arc::new(root.try_clone()?));
    }
    Ok(())
}

pub(super) fn operation_root(c: &Connection) -> Result<Arc<Root>, Error> {
    let state = active(c).ok_or(Error("INVALID_READ_OPERATION"))?;
    state.check()?;
    state
        .root
        .lock()
        .map_err(|_| Error("CORRUPT_STORE"))?
        .clone()
        .ok_or(Error("INVALID_READ_OPERATION"))
}

pub(super) fn generation_scope_available(c: &Connection) -> Result<bool, Error> {
    let Some(state) = active(c) else {
        return Ok(false);
    };
    state.check()?;
    Ok(state
        .root
        .lock()
        .map_err(|_| Error("CORRUPT_STORE"))?
        .is_some())
}

pub(super) fn generation_source(
    c: &Connection,
    p: &OperationalProfile,
) -> Result<(Arc<OperationalProfile>, CohortOrigin), Error> {
    let root = operation_root(c)?;
    let origin = CohortOrigin::capture(c, p, &root)?;
    let state = active(c).ok_or(Error("INVALID_READ_OPERATION"))?;
    Ok((Arc::clone(&state.profile), origin))
}

/// A dependency scope of the existing operation, not a second proof registry.
/// Weak identity prevents a retained carrier from extending operation authority.
pub(super) struct CohortOrigin {
    state: Weak<State>,
    connection: usize,
    root: Root,
    changes: u64,
    data_version: i64,
    cut: i64,
}

impl CohortOrigin {
    /// Copy only weak invocation identity out of an already checked origin.
    /// The pure guard cannot check/renew this origin or admit native reads.
    pub(super) fn pure_invocation_guard(&self) -> PureInvocationGuard {
        PureInvocationGuard {
            state: self.state.clone(),
            connection: self.connection,
        }
    }
    fn charge_profile_comparison(state: &State, offered: &OperationalProfile) -> Result<(), Error> {
        if std::ptr::eq(&*state.profile, offered) {
            return state.step(1);
        }
        let mut bytes = state.profile_comparison_bytes.load(Ordering::Relaxed);
        if bytes == 0 {
            // Compute the bound once for this immutable effective profile, not
            // by reserializing it at every dependency edge. Every actual full
            // comparison below still spends this conservative byte bound.
            bytes = cache_size(state, &state.profile.payload)?;
            state
                .profile_comparison_bytes
                .store(bytes, Ordering::Relaxed);
        }
        state.step(bytes)
    }
    pub(super) fn capture(
        c: &Connection,
        p: &OperationalProfile,
        root: &Root,
    ) -> Result<Self, Error> {
        let state = active(c).ok_or(Error("INVALID_READ_OPERATION"))?;
        state.check()?;
        Self::charge_profile_comparison(&state, p)?;
        if !same_profile(&state.profile, p) {
            return Err(Error("PROFILE_CONFLICT"));
        }
        state.cohort_bound.store(true, Ordering::Relaxed);
        clear_context_cache(&state);
        use std::os::unix::fs::MetadataExt;
        let expected =
            std::fs::metadata(root.read_sqlite_path()?).map_err(|_| Error("STORAGE_IO"))?;
        let actual = std::fs::metadata(c.path().ok_or(Error("CORRUPT_STORE"))?)
            .map_err(|_| Error("STORAGE_IO"))?;
        if (expected.dev(), expected.ino()) != (actual.dev(), actual.ino()) {
            return Err(Error("CORRUPT_STORE"));
        }
        bind_root(c, p, root)?;
        Ok(Self {
            state: Arc::downgrade(&state),
            connection: key(c),
            root: root.try_clone()?,
            changes: c.total_changes(),
            data_version: c
                .query_row("PRAGMA data_version", [], |row| row.get(0))
                .map_err(db_error)?,
            cut: publication::cut(c)?,
        })
    }

    pub(super) fn check(&self, c: &Connection) -> Result<(), Error> {
        if !self.is_current(c)? {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(())
    }

    pub(super) fn is_current(&self, c: &Connection) -> Result<bool, Error> {
        let state = self
            .state
            .upgrade()
            .ok_or(Error("INVALID_READ_OPERATION"))?;
        if self.connection != key(c)
            || active(c).is_none_or(|current| !Arc::ptr_eq(&state, &current))
        {
            return Err(Error("INVALID_READ_OPERATION"));
        }
        state.check()?;
        let version: i64 = c
            .query_row("PRAGMA data_version", [], |row| row.get(0))
            .map_err(db_error)?;
        Ok(self.changes == c.total_changes()
            && self.data_version == version
            && self.cut == publication::cut(c)?)
    }

    pub(super) fn check_profile(
        &self,
        c: &Connection,
        p: &OperationalProfile,
    ) -> Result<(), Error> {
        self.check(c)?;
        let state = self
            .state
            .upgrade()
            .ok_or(Error("INVALID_READ_OPERATION"))?;
        Self::charge_profile_comparison(&state, p)?;
        if !same_profile(&state.profile, p) {
            return Err(Error("PROFILE_CONFLICT"));
        }
        Ok(())
    }

    pub(super) fn check_root(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        root: &Root,
    ) -> Result<(), Error> {
        self.check_profile(c, p)?;
        use std::os::unix::fs::MetadataExt;
        let expected = self.root.file.metadata().map_err(|_| Error("STORAGE_IO"))?;
        let actual = root.file.metadata().map_err(|_| Error("STORAGE_IO"))?;
        if (expected.dev(), expected.ino()) != (actual.dev(), actual.ino()) {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(())
    }

    pub(super) fn root(&self) -> &Root {
        &self.root
    }

    /// Private handoff after a full offered-profile/Root capture. Returning the
    /// operation's actual immutable owner cannot introduce alternate effective
    /// fields. Every consumer still checks this origin's operation and SQL cut.
    pub(super) fn profile_owner(&self, c: &Connection) -> Result<Arc<OperationalProfile>, Error> {
        self.check(c)?;
        let state = self
            .state
            .upgrade()
            .ok_or(Error("INVALID_READ_OPERATION"))?;
        step(c, std::mem::size_of::<Arc<OperationalProfile>>())?;
        Ok(Arc::clone(&state.profile))
    }
}

#[cfg(test)]
thread_local! {
    static EXPIRE_NATIVE_PHASE: std::cell::Cell<Option<(usize, usize)>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(super) fn expire_after_native_phase(connection: &Connection, phases: usize) {
    assert!(phases > 0);
    assert!(active(connection).is_some());
    EXPIRE_NATIVE_PHASE.with(|remaining| remaining.set(Some((key(connection), phases))));
}

#[cfg(test)]
fn expire_native_phase_for_test(connection: &Connection) {
    let expire = EXPIRE_NATIVE_PHASE.with(|remaining| match remaining.get() {
        Some((owner, _)) if owner != key(connection) => false,
        Some((_, 1)) => {
            remaining.set(None);
            true
        }
        Some((owner, count)) => {
            remaining.set(Some((owner, count - 1)));
            false
        }
        None => false,
    });
    if expire {
        let state = active(connection).expect("phase expiry control owns an operation");
        std::thread::sleep(
            state.deadline.saturating_duration_since(Instant::now()) + Duration::from_millis(1),
        );
    }
}

#[cfg(test)]
pub(super) fn remaining_work(connection: &Connection) -> usize {
    active(connection)
        .expect("test owns a native read operation")
        .remaining
        .load(Ordering::Relaxed)
}

#[cfg(test)]
pub(super) fn latch_artifact_deadline_for_test(connection: &Connection) {
    let state = active(connection).expect("test owns a native read operation");
    assert!(state.failure().is_none());
    state.stopped.store(2, Ordering::Relaxed);
}

#[cfg(test)]
pub(super) fn retained_cache(connection: &Connection) -> (usize, usize) {
    let state = active(connection).expect("test owns a native read operation");
    let cache = state.cache.lock().unwrap();
    (cache.values.len(), cache.bytes)
}

/// Final read/proposal admissibility precedes the irreversible commit attempt.
/// SQLite may call progress handlers after committing. From this handoff onward
/// preserve the writer's durable receipt/IO outcome, never invent a late refusal.
pub(super) fn commit_handoff(connection: &Connection) -> Result<(), Error> {
    if let Some(state) = active(connection) {
        state.check()?;
        state.commit_handoff.store(true, Ordering::Relaxed);
    }
    Ok(())
}

pub(super) fn response(profile: &OperationalProfile, data: &Value) -> Result<(), Error> {
    if identity::canonical(data, profile.limits)?.len() > profile.query_bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(())
}

/// Reserve additional decode/canonical/copy work for an already verified value.
/// Walk borrowed nodes under the inherited operation before proportional copies;
/// no node-proportional worklist or unrelated maximum integer charge is needed.
pub(super) fn copy_value(
    c: &Connection,
    p: &OperationalProfile,
    value: &Value,
    depth: usize,
) -> Result<(), Error> {
    step(c, 16)?;
    if depth > p.limits.depth {
        return Err(Error("RESOURCE_LIMIT"));
    }
    // Cover the Value cell, container capacity and map-node overhead before
    // the caller clones the tree. Text payloads are admitted separately below.
    native_owned_memory(c, 256)?;
    match value {
        Value::Object(fields) => {
            for (name, child) in fields {
                copy_text_bytes(c, name)?;
                copy_value(c, p, child, depth + 1)?;
            }
        }
        Value::Array(values) => {
            for child in values {
                copy_value(c, p, child, depth + 1)?;
            }
        }
        Value::String(text) => copy_text_bytes(c, text)?,
        Value::Number(number) => {
            let (magnitude, sign) = if let Some(value) = number.as_i64() {
                (value.unsigned_abs(), usize::from(value < 0))
            } else {
                (number.as_u64().ok_or(Error("CORRUPT_STORE"))?, 0)
            };
            let digits = if magnitude == 0 {
                1
            } else {
                magnitude.ilog10() as usize + 1
            };
            step(c, (digits + sign) * 4)?;
        }
        _ => {}
    }
    Ok(())
}

/// Same UTF-8-byte reservation used by JSON map keys and string payloads.
pub(super) fn copy_text_bytes(c: &Connection, text: &str) -> Result<(), Error> {
    step(
        c,
        text.len().checked_mul(24).ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    native_owned_memory(c, text.len().checked_mul(4).ok_or(Error("RESOURCE_LIMIT"))?)
}

/// Reserve an owned JSON string without first constructing one to measure it.
pub(super) fn copy_string(c: &Connection, text: &str) -> Result<(), Error> {
    copy_string_length(c, text.len())
}

/// Reserve a generated JSON string whose UTF-8 length is known before formatting.
pub(super) fn copy_string_length(c: &Connection, bytes: usize) -> Result<(), Error> {
    step(c, 16)?;
    step(c, bytes.checked_mul(24).ok_or(Error("RESOURCE_LIMIT"))?)?;
    native_owned_memory(
        c,
        bytes
            .checked_mul(4)
            .and_then(|n| n.checked_add(256))
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum GuardPhase {
    Full,
    BootstrapWaiting,
    BootstrapReading,
}

/// The two existing guard collections retain their identities. A waiting entry
/// can own one nested full frame, and both still count against the same depth.
/// Phase changes allocate nothing, including restoration on error/drop.
#[derive(Default)]
struct GuardSet {
    values: BTreeMap<String, GuardPhase>,
    depth: usize,
}

impl GuardSet {
    fn is_full(&self, name: &str) -> bool {
        self.values.get(name) == Some(&GuardPhase::Full)
    }
    fn is_waiting(&self, name: &str) -> bool {
        self.values.get(name) == Some(&GuardPhase::BootstrapWaiting)
    }
    fn is_reading(&self, name: &str) -> bool {
        self.values.get(name) == Some(&GuardPhase::BootstrapReading)
    }
    fn enter(&mut self, name: &str, allow_waiter: bool, limit: usize) -> Result<(), Error> {
        match self.values.get(name) {
            Some(GuardPhase::BootstrapWaiting) if allow_waiter => {}
            Some(_) => return Err(Error("CORRUPT_STORE")),
            None => {}
        }
        if self.depth >= limit {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if let Some(phase) = self.values.get_mut(name) {
            *phase = GuardPhase::BootstrapReading;
        } else {
            self.values.insert(name.to_owned(), GuardPhase::Full);
        }
        self.depth += 1;
        Ok(())
    }
    fn leave(&mut self, name: &str) {
        match self.values.get_mut(name) {
            Some(phase @ GuardPhase::BootstrapReading) => *phase = GuardPhase::BootstrapWaiting,
            Some(GuardPhase::Full) => {
                self.values.remove(name);
            }
            _ => return,
        }
        self.depth -= 1;
    }
    fn wait(&mut self, name: &str) {
        if let Some(phase @ GuardPhase::Full) = self.values.get_mut(name) {
            *phase = GuardPhase::BootstrapWaiting;
        }
    }
    fn resume(&mut self, name: &str) {
        if let Some(phase @ GuardPhase::BootstrapWaiting) = self.values.get_mut(name) {
            *phase = GuardPhase::Full;
        }
    }
    #[cfg(test)]
    fn len(&self) -> usize {
        self.depth
    }
    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.values.is_empty() && self.depth == 0
    }
}

pub(super) struct CompletionFrame {
    state: Option<Arc<State>>,
    id: String,
    proof: bool,
}
pub(super) fn completion_frame(
    connection: &Connection,
    id: &str,
) -> Result<CompletionFrame, Error> {
    completion_frame_for_history(connection, id, || Ok(false))
}

/// A bootstrap waiter is still a live frame, not a completed proof. Only the
/// private history reader may qualify one additional full execution.
pub(super) fn completion_frame_for_history(
    connection: &Connection,
    id: &str,
    qualify: impl FnOnce() -> Result<bool, Error>,
) -> Result<CompletionFrame, Error> {
    let state = active(connection);
    if let Some(state) = &state {
        state.step(1)?;
        let frames = state.frames.lock().map_err(|_| Error("CORRUPT_STORE"))?;
        if frames.is_full(id) || frames.is_reading(id) {
            return Err(Error("CORRUPT_STORE"));
        }
        let waiting = frames.is_waiting(id);
        // Qualification reads native context, so never hold the frame lock over it.
        drop(frames);
        if waiting && !qualify()? {
            return Err(Error("CORRUPT_STORE"));
        }
        let mut frames = state.frames.lock().map_err(|_| Error("CORRUPT_STORE"))?;
        if let Err(error) = frames.enter(id, waiting, state.depth) {
            if error == Error("RESOURCE_LIMIT") {
                state.stopped.store(1, Ordering::Relaxed);
            }
            return Err(error);
        }
        #[cfg(test)]
        completed_owner_witness::frame(connection, id, waiting);
    }
    Ok(CompletionFrame {
        state,
        id: id.to_owned(),
        proof: false,
    })
}

/// Test observations only: no native owner, guard, candidate or proof is stored.
#[cfg(test)]
pub(super) mod completed_owner_witness {
    use super::*;

    pub(in crate::workspace) const ID: &str = "command:r128:050e576662239c9d1d4e7f4529307ed6";

    #[derive(Clone, Copy, Debug, Default)]
    pub(in crate::workspace) struct Observation {
        pub(in crate::workspace) changes: u64,
        pub(in crate::workspace) transaction: bool,
        pub(in crate::workspace) qualified: usize,
        pub(in crate::workspace) headers: [usize; 2],
        pub(in crate::workspace) ready: [usize; 2],
        pub(in crate::workspace) definitions: [usize; 2],
        pub(in crate::workspace) definition_rejections: [usize; 2],
        pub(in crate::workspace) output_rejections: [usize; 2],
        pub(in crate::workspace) owner_pointer: usize,
        pub(in crate::workspace) owner_sequence: i64,
        pub(in crate::workspace) history_cut: i64,
        pub(in crate::workspace) current_prefix: bool,
        pub(in crate::workspace) unchanged_interval: bool,
        credential_target: bool,
        credential_nested: bool,
    }

    thread_local! {
        static OBSERVATION: std::cell::Cell<Option<Observation>> = const { std::cell::Cell::new(None) };
    }

    pub(in crate::workspace) fn with<T>(
        c: &Connection,
        read: impl FnOnce() -> T,
    ) -> (T, Observation) {
        struct Restore(Option<Observation>);
        impl Drop for Restore {
            fn drop(&mut self) {
                OBSERVATION.set(self.0);
            }
        }
        let _restore = Restore(OBSERVATION.replace(Some(Observation {
            changes: c.total_changes(),
            transaction: !c.is_autocommit(),
            unchanged_interval: true,
            ..Observation::default()
        })));
        let result = read();
        (result, OBSERVATION.get().unwrap())
    }

    pub(in crate::workspace) fn armed(id: &str) -> bool {
        id == ID && OBSERVATION.get().is_some()
    }

    pub(in crate::workspace) fn frame(c: &Connection, id: &str, waiting: bool) {
        if !armed(id) {
            return;
        }
        let mut observation = OBSERVATION.get().unwrap();
        observation.qualified += usize::from(waiting);
        observation.unchanged_interval &=
            !c.is_autocommit() && c.total_changes() == observation.changes;
        OBSERVATION.set(Some(observation));
        eprintln!(
            "COMPLETED_OWNER frame qualified={waiting} remaining={}",
            remaining_work(c)
        );
    }

    fn nested(c: &Connection, id: &str) -> bool {
        active(c).unwrap().frames.lock().unwrap().is_reading(id)
    }

    pub(in crate::workspace) fn admission(c: &Connection, id: &str, ready: bool) {
        if !armed(id) {
            return;
        }
        let inner = nested(c, id);
        let mut observation = OBSERVATION.get().unwrap();
        observation.unchanged_interval &=
            !c.is_autocommit() && c.total_changes() == observation.changes;
        if ready {
            observation.ready[usize::from(inner)] += 1;
            if !inner {
                // Observe the existing active scope WITHOUT another origin/SQL
                // check, debit, Arc clone or lifetime extension. The production
                // handoff immediately below still performs all its own checks.
                let state = active(c).unwrap();
                let context = state.cohort_context.lock().unwrap();
                if let Some(context) = context.as_ref() {
                    context.observe_last_completion(id, |workflow, cut, current, receipt| {
                        assert_eq!(workflow, "command:r128:99999999999999999999999999999999");
                        observation.history_cut = cut;
                        observation.current_prefix = current;
                        if let Some(receipt) = receipt {
                            observation.owner_pointer = receipt.backing_identity();
                            observation.owner_sequence = receipt.sequence();
                            assert_eq!(
                                receipt
                                    .view()
                                    .member("command_id")
                                    .unwrap()
                                    .unwrap()
                                    .text(Error("CORRUPT_STORE"))
                                    .unwrap(),
                                id
                            );
                        }
                    });
                }
            }
        } else {
            // load_complete_with is reached only after the original parent
            // completion SQL/digest/structural/canonical/header gates.
            observation.headers[usize::from(inner)] += 1;
        }
        OBSERVATION.set(Some(observation));
        eprintln!(
            "COMPLETED_OWNER admission ready={ready} nested={inner} remaining={} observation={observation:?}",
            remaining_work(c)
        );
    }

    pub(in crate::workspace) fn definition(c: &Connection, id: Option<&str>, matches: bool) {
        let Some(mut observation) = OBSERVATION.get() else {
            return;
        };
        observation.credential_target = id == Some(ID);
        if observation.credential_target {
            let inner = nested(c, ID);
            observation.credential_nested = inner;
            observation.definitions[usize::from(inner)] += 1;
            observation.definition_rejections[usize::from(inner)] += usize::from(!matches);
            eprintln!(
                "COMPLETED_OWNER definition matches={matches} nested={inner} remaining={}",
                remaining_work(c)
            );
        }
        OBSERVATION.set(Some(observation));
    }

    pub(in crate::workspace) fn outputs(matches: bool) {
        let Some(mut observation) = OBSERVATION.get() else {
            return;
        };
        if observation.credential_target {
            observation.output_rejections[usize::from(observation.credential_nested)] +=
                usize::from(!matches);
            eprintln!(
                "COMPLETED_OWNER outputs matches={matches} nested={}",
                observation.credential_nested
            );
        }
        OBSERVATION.set(Some(observation));
    }
}

/// Temporarily phase both existing guards only at the admission's cold native
/// prefix load. A nested full execution cannot itself become another waiter.
/// Fixed-size phase bookkeeping is covered by the existing one-unit admission
/// of each guard. Unlike the rejected renaming representation, this performs no
/// proportional String copies or set-node removal/insertion and adds no early
/// fallible work reservation. The qualified nested read pays both normal guard
/// admissions and every unchanged native validation debit.
pub(super) struct CompletionBootstrap<'a> {
    state: Arc<State>,
    id: &'a str,
    proof: CompletionProofName,
}

/// Native command identities have a fixed maximum length. Keep the existing
/// memo key lookup inline rather than allocate another copy before prefix errors.
struct CompletionProofName {
    bytes: [u8; b"completion:command:r128:".len() + 32],
    len: usize,
}
impl CompletionProofName {
    fn new(id: &str) -> Result<Self, Error> {
        let mut key = Self {
            bytes: [0; b"completion:command:r128:".len() + 32],
            len: 0,
        };
        let prefix = b"completion:";
        key.len = prefix
            .len()
            .checked_add(id.len())
            .ok_or(Error("CORRUPT_STORE"))?;
        if key.len > key.bytes.len() {
            return Err(Error("CORRUPT_STORE"));
        }
        key.bytes[..prefix.len()].copy_from_slice(prefix);
        key.bytes[prefix.len()..key.len].copy_from_slice(id.as_bytes());
        Ok(key)
    }
    fn as_str(&self) -> Result<&str, Error> {
        std::str::from_utf8(&self.bytes[..self.len]).map_err(|_| Error("CORRUPT_STORE"))
    }
}

#[cfg(test)]
thread_local! {
    static BOOTSTRAP_DIFFERENTIAL: std::cell::Cell<(bool, usize)> = const { std::cell::Cell::new((false, 0)) };
}

/// Native error-priority differential only: the disabled lane keeps the original
/// strict guards and complete reader; neither lane manufactures a proof or work.
#[cfg(test)]
pub(super) fn with_completion_bootstrap_differential<T>(
    disabled: bool,
    load: impl FnOnce() -> T,
) -> (T, usize) {
    struct Restore((bool, usize));
    impl Drop for Restore {
        fn drop(&mut self) {
            BOOTSTRAP_DIFFERENTIAL.with(|probe| probe.set(self.0));
        }
    }
    let _restore = Restore(BOOTSTRAP_DIFFERENTIAL.with(|probe| probe.replace((disabled, 0))));
    let value = load();
    (value, BOOTSTRAP_DIFFERENTIAL.with(|probe| probe.get().1))
}

pub(super) fn completion_bootstrap<'a>(
    c: &Connection,
    id: &'a str,
) -> Result<Option<CompletionBootstrap<'a>>, Error> {
    let Some(state) = active(c) else {
        return Ok(None);
    };
    let mut frames = state.frames.lock().map_err(|_| Error("CORRUPT_STORE"))?;
    if !frames.is_full(id) {
        return Ok(None);
    }
    let proof = CompletionProofName::new(id)?;
    let proof_name = proof.as_str()?;
    let mut proofs = state.proofs.lock().map_err(|_| Error("CORRUPT_STORE"))?;
    if !proofs.is_full(proof_name) {
        return Err(Error("CORRUPT_STORE"));
    }
    #[cfg(test)]
    if BOOTSTRAP_DIFFERENTIAL.with(|probe| {
        let (disabled, count) = probe.get();
        probe.set((disabled, count + 1));
        disabled
    }) {
        return Ok(None);
    }
    frames.wait(id);
    proofs.wait(proof_name);
    drop(proofs);
    drop(frames);
    Ok(Some(CompletionBootstrap {
        state: Arc::clone(&state),
        id,
        proof,
    }))
}

impl Drop for CompletionBootstrap<'_> {
    fn drop(&mut self) {
        // All nested frames have left before this lexical scope ends, including
        // on errors/unwinding. The original guards still own the restored keys.
        if let Ok(mut frames) = self.state.frames.lock() {
            frames.resume(self.id);
        }
        if let (Ok(mut proofs), Ok(name)) = (self.state.proofs.lock(), self.proof.as_str()) {
            proofs.resume(name);
        }
    }
}
impl Drop for CompletionFrame {
    fn drop(&mut self) {
        if let Some(state) = &self.state {
            let selected = if self.proof {
                &state.proofs
            } else {
                &state.frames
            };
            if let Ok(mut frames) = selected.lock() {
                frames.leave(&self.id);
            }
        }
    }
}

/// Memoize completed immutable proofs only. Context callers include cut/owner
/// scope in the key. The admitted operation paths never change completed
/// constructions, admissions or completions; do not extend these keys to mutable
/// transitions or across operations. No misses or pending outcomes are retained.
pub(super) fn memo(
    connection: &Connection,
    name: &str,
    load: impl FnOnce() -> Result<Option<Value>, Error>,
) -> Result<Option<Value>, Error> {
    memo_shared(connection, name, load)?
        .map(|value| value.into_owned(connection))
        .transpose()
}

pub(super) fn memo_shared(
    connection: &Connection,
    name: &str,
    load: impl FnOnce() -> Result<Option<Value>, Error>,
) -> Result<Option<ReadValue>, Error> {
    memo_shared_inner(connection, name, load, false)
}

/// Observation loaders reserve their complete raw/parsed/copy envelope from the
/// operation authority before growth. Generic native loaders have no such
/// observation admission and cannot enter while that pool is in use.
pub(super) fn observation_memo(
    connection: &Connection,
    name: &str,
    load: impl FnOnce() -> Result<Option<Value>, Error>,
) -> Result<Option<ReadValue>, Error> {
    memo_shared_inner(connection, name, load, true)
}

/// Same observation memo and invalidation rules, with an optional encoded-size
/// bound established by the complete loader. None preserves the ordinary walker.
/// This carries no prefix authority across a write and reserves no new pool.
pub(super) fn observation_memo_sized(
    connection: &Connection,
    name: &str,
    load: impl FnOnce() -> Result<Option<(Value, Option<usize>)>, Error>,
) -> Result<Option<ReadValue>, Error> {
    memo_prepared_inner(
        connection,
        name,
        || {
            Ok(load()?.map(|(value, bytes)| {
                let mut proof = ReadValue::with_size_bound(value, bytes.unwrap_or(0));
                proof.bytes = bytes;
                proof
            }))
        },
        true,
    )
}

fn memo_shared_inner(
    connection: &Connection,
    name: &str,
    load: impl FnOnce() -> Result<Option<Value>, Error>,
    observation: bool,
) -> Result<Option<ReadValue>, Error> {
    memo_prepared_inner(
        connection,
        name,
        || {
            Ok(load()?.map(|value| ReadValue {
                value: Arc::new(value),
                bytes: None,
                partition_space: None,
                time_axis: None,
                calendar: None,
                invocation_pin: None,
                asset_payload: None,
                task_assignments: None,
                workflow: None,
                generation_readiness: None,
                logical_shape: None,
                source_command_bytes: None,
                family_encoding: None,
                allocation_encoding: None,
                allocation_slot_encoding: None,
                extra_retained_bytes: 0,
            }))
        },
        observation,
    )
}

fn prepared_frame(state: &Arc<State>, name: &str) -> Result<CompletionFrame, Error> {
    // Share the same proof stack for owned and raw completion readers. Only the
    // native completion-frame exception can enter a waiting completion proof.
    let nested_completion = if let Some(id) = name.strip_prefix("completion:") {
        state
            .frames
            .lock()
            .map_err(|_| Error("CORRUPT_STORE"))?
            .is_reading(id)
    } else {
        false
    };
    let mut proofs = state.proofs.lock().map_err(|_| Error("CORRUPT_STORE"))?;
    if let Err(error) = proofs.enter(name, nested_completion, state.depth) {
        if error == Error("RESOURCE_LIMIT") {
            state.stopped.store(1, Ordering::Relaxed);
        }
        return Err(error);
    }
    drop(proofs);
    Ok(CompletionFrame {
        state: Some(Arc::clone(state)),
        id: name.to_owned(),
        proof: true,
    })
}

/// The existing cohort route never caches immutable rows as current authority.
/// Permit a raw DATA return through that same route without forcing ReadValue
/// hydration merely to pass through the ordinary owned memo interface.
pub(super) fn cohort_prepared<T>(
    connection: &Connection,
    name: &str,
    load: impl FnOnce() -> Result<T, Error>,
) -> Result<T, Error> {
    let state = active(connection).ok_or(Error("INVALID_READ_OPERATION"))?;
    state.step(1)?;
    if !state.cohort_bound.load(Ordering::Relaxed) {
        return Err(Error("INVALID_READ_OPERATION"));
    }
    if state
        .memo_changes
        .swap(connection.total_changes(), Ordering::Relaxed)
        != connection.total_changes()
    {
        clear_context_cache(&state);
    }
    let _context = cohort_context(connection)?;
    let _frame = prepared_frame(&state, name)?;
    let result = load()?;
    state.check()?;
    Ok(result)
}

pub(super) fn memo_prepared(
    connection: &Connection,
    name: &str,
    load: impl FnOnce() -> Result<Option<ReadValue>, Error>,
) -> Result<Option<ReadValue>, Error> {
    memo_prepared_inner(connection, name, load, false)
}

struct NativeLoad<'a>(&'a State);
impl Drop for NativeLoad<'_> {
    fn drop(&mut self) {
        self.0
            .unbounded_native_loads
            .fetch_sub(1, Ordering::Relaxed);
    }
}

fn memo_prepared_inner(
    connection: &Connection,
    name: &str,
    load: impl FnOnce() -> Result<Option<ReadValue>, Error>,
    observation: bool,
) -> Result<Option<ReadValue>, Error> {
    let Some(state) = active(connection) else {
        return load();
    };
    state.step(1)?;
    // A scope transition cannot make an immutable-row memo a current prefix
    // proof. Historical contexts deliberately use fresh dependency proofs.
    if state.cohort_bound.load(Ordering::Relaxed)
        && state
            .memo_changes
            .swap(connection.total_changes(), Ordering::Relaxed)
            != connection.total_changes()
    {
        clear_context_cache(&state);
    }
    let _context = cohort_context(connection)?;
    // Observation proofs bind their complete journal cut and mutation count,
    // not a cohort's context. A completed native cohort phase must not disable
    // that existing operation-local proof reuse for the later root inventory.
    let contextual = !observation && state.cohort_bound.load(Ordering::Relaxed);
    if !contextual {
        let mut cache = state.cache.lock().map_err(|_| Error("CORRUPT_STORE"))?;
        // Every cache access already spends one finite operation-work unit, so
        // this ordinal cannot overflow within an admitted operation.
        cache.serial = cache.serial.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        let serial = cache.serial;
        if let Some(proof) = cache.values.get_mut(name) {
            proof.used = serial;
            return Ok(Some(ReadValue {
                value: Arc::clone(&proof.value),
                bytes: Some(proof.bytes),
                partition_space: proof.partition_space.as_ref().map(Arc::clone),
                time_axis: proof.time_axis.as_ref().map(Arc::clone),
                calendar: proof.calendar.as_ref().map(Arc::clone),
                invocation_pin: proof.invocation_pin.as_ref().map(Arc::clone),
                asset_payload: proof.asset_payload.as_ref().map(Arc::clone),
                task_assignments: proof.task_assignments.as_ref().map(Arc::clone),
                workflow: proof.workflow.as_ref().map(Arc::clone),
                // Generation dependencies bind cohort mode before returning;
                // that mode never admits this ordinary memo reconstruction.
                generation_readiness: None,
                logical_shape: proof.logical_shape,
                source_command_bytes: proof.source_command_bytes,
                family_encoding: proof.family_encoding.as_ref().map(Arc::clone),
                allocation_encoding: proof.allocation_encoding.as_ref().map(Arc::clone),
                allocation_slot_encoding: None,
                extra_retained_bytes: proof.extra_retained_bytes,
            }));
        }
    }
    if !observation
        && state
            .observation_resources
            .lock()
            .map_err(|_| Error("CORRUPT_STORE"))?
            .is_some()
    {
        return Err(resource_limit(connection));
    }
    let native_load = if observation {
        None
    } else {
        state.unbounded_native_loads.fetch_add(1, Ordering::Relaxed);
        Some(NativeLoad(&state))
    };
    native_owned_memory(
        connection,
        name.len()
            .checked_mul(4)
            .and_then(|n| n.checked_add(1024))
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    let _frame = prepared_frame(&state, name)?;
    let mut result = load()?;
    state.check()?;
    drop(native_load);
    let mut measured = None;
    if let Some(value) = &mut result {
        let pending = value["state"] == "INTENDED"
            || value["state"] == "PERMITTED"
            || value["state"] == "REGISTERED";
        if !pending && (observation || !state.cohort_bound.load(Ordering::Relaxed)) {
            // Cache admission is an optional optimization. Its finite retention
            // cap does not reinterpret query_bytes as an internal byte quota.
            let size = value
                .bytes
                .map(Ok)
                .unwrap_or_else(|| cache_size(&state, value));
            measured = Some(size.clone());
            if let Ok(bytes) = size {
                value.bytes = Some(bytes);
                let retained_bytes = bytes
                    .checked_add(value.extra_retained_bytes)
                    .ok_or(Error("RESOURCE_LIMIT"))?;
                let mut cache = state.cache.lock().map_err(|_| Error("CORRUPT_STORE"))?;
                if state.cache_rows != 0
                    && retained_bytes <= state.cache_bytes
                    && bytes <= state.limits.bytes
                {
                    // Replace only completed immutable proofs in this existing
                    // operation cache. Old history must not permanently exclude
                    // fresh provenance proofs once the finite cache fills.
                    while cache.values.len() >= state.cache_rows
                        || cache
                            .bytes
                            .checked_add(retained_bytes)
                            .is_none_or(|n| n > state.cache_bytes)
                    {
                        state.step(cache.values.len())?;
                        let oldest = cache
                            .values
                            .iter()
                            .min_by_key(|(_, proof)| proof.used)
                            .map(|(key, _)| key.clone())
                            .ok_or(Error("CORRUPT_STORE"))?;
                        let removed = cache.values.remove(&oldest).ok_or(Error("CORRUPT_STORE"))?;
                        cache.bytes = cache
                            .bytes
                            .checked_sub(removed.retained_bytes)
                            .ok_or(Error("CORRUPT_STORE"))?;
                    }
                    let serial = cache.serial;
                    cache.bytes += retained_bytes;
                    cache.values.insert(
                        name.to_owned(),
                        CachedProof {
                            value: Arc::clone(&value.value),
                            bytes,
                            partition_space: value.partition_space.as_ref().map(Arc::clone),
                            time_axis: value.time_axis.as_ref().map(Arc::clone),
                            calendar: value.calendar.as_ref().map(Arc::clone),
                            invocation_pin: value.invocation_pin.as_ref().map(Arc::clone),
                            asset_payload: value.asset_payload.as_ref().map(Arc::clone),
                            task_assignments: value.task_assignments.as_ref().map(Arc::clone),
                            workflow: value.workflow.as_ref().map(Arc::clone),
                            logical_shape: value.logical_shape,
                            source_command_bytes: value.source_command_bytes,
                            family_encoding: value.family_encoding.as_ref().map(Arc::clone),
                            allocation_encoding: value.allocation_encoding.as_ref().map(Arc::clone),
                            extra_retained_bytes: value.extra_retained_bytes,
                            retained_bytes,
                            used: serial,
                        },
                    );
                }
            }
        }
    }
    state.check()?;
    if !observation {
        if let Some(value) = &mut result {
            // Pending/contextual results are not memo candidates but can remain
            // live during a later observation phase. Measure their actual bounded
            // borrowed tree with the existing work-metered walker; charging an
            // independent full document ceiling for each result categorically
            // excluded ordinary keyed-history retention even with ample capacity.
            let size = measured.unwrap_or_else(|| {
                value
                    .bytes
                    .map(Ok)
                    .unwrap_or_else(|| cache_size(&state, value))
            });
            match size {
                Ok(bytes) => native_owned_memory(connection, value.owned_memory_bound(bytes)?)?,
                Err(_) => {
                    // Optional cache/response bounds are not native proof bounds.
                    // Preserve the original native result, but an unmeasured live
                    // value cannot authorize a later observation memory pool.
                    state.native_owned_unknown.store(true, Ordering::Relaxed);
                }
            }
            state.check()?;
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sized_observation_memo_retains_exact_tree_and_uses_a_new_mutation_key() {
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/prepared-python-linux-dx008.json"),
            true,
        )
        .unwrap();
        let connection = Connection::open_in_memory().unwrap();
        connection
            .execute_batch("CREATE TABLE mutations(value INTEGER)")
            .unwrap();
        let operation = Operation::begin(&connection, &p, Instant::now()).unwrap();
        let _budget = observation_budget(&connection, &p).unwrap();
        let calls = std::cell::Cell::new(0);
        let load = || {
            calls.set(calls.get() + 1);
            let value = serde_json::json!({"value":"exact retained evidence"});
            let bytes = identity::canonical_size(&value, p.limits)?;
            Ok(Some((value, Some(bytes))))
        };
        let key = format!("observation-test:{}", connection.total_changes());
        let first = observation_memo_sized(&connection, &key, load)
            .unwrap()
            .unwrap();
        let again = observation_memo_sized(&connection, &key, load)
            .unwrap()
            .unwrap();
        assert_eq!(first, again);
        assert_eq!(calls.get(), 1);
        assert_eq!(
            first.encoded_bytes().unwrap(),
            identity::canonical_size(&first, p.limits).unwrap()
        );
        connection
            .execute("INSERT INTO mutations VALUES(1)", [])
            .unwrap();
        let key = format!("observation-test:{}", connection.total_changes());
        assert_eq!(
            observation_memo_sized(&connection, &key, load)
                .unwrap()
                .unwrap(),
            first
        );
        assert_eq!(calls.get(), 2);
        operation.finish(&connection, Ok(())).unwrap();
    }

    #[test]
    fn created_profile_borrow_is_exact_and_never_substitutes_a_nested_offer() {
        // Operation/profile bookkeeping only, no native origin or prefix proof.
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let c = Connection::open_in_memory().unwrap();
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let before = remaining_work(&c);
        let owned = operation.created_profile().unwrap();
        assert!(!std::ptr::eq(owned, &p));
        assert!(same_profile(owned, &p));
        assert!(std::ptr::eq(owned, active(&c).unwrap().profile.as_ref()));
        assert_eq!(remaining_work(&c), before);

        let mut offered = p.clone();
        offered.query_rows += 1;
        assert_eq!(offered.profile_id, p.profile_id);
        assert!(!same_profile(owned, &offered));
        let nested = Operation::begin(&c, &offered, Instant::now()).unwrap();
        assert!(nested.created_profile().is_none());
        nested.finish(&c, Ok(())).unwrap();
        // Keep the preexisting full effective-field conflict once cohort-bound.
        active(&c)
            .unwrap()
            .cohort_bound
            .store(true, Ordering::Relaxed);
        assert_eq!(
            Operation::begin(&c, &offered, Instant::now())
                .err()
                .map(|e| e.0),
            Some("PROFILE_CONFLICT")
        );
        assert_eq!(remaining_work(&c), before);
        step(&c, before).unwrap();
        assert!(operation.created_profile().is_some());
        assert_eq!(remaining_work(&c), 0);
        assert_eq!(step(&c, 1), Err(Error("RESOURCE_LIMIT")));
        assert_eq!(operation.finish(&c, Ok(())), Err(Error("RESOURCE_LIMIT")));
    }

    #[test]
    fn plain_read_data_preserves_arc_bound_and_rejects_annotations() {
        eprintln!(
            "ReadValue={} CompactPlainReadData={} OptionCompactPlainReadData={}",
            std::mem::size_of::<ReadValue>(),
            std::mem::size_of::<CompactPlainReadData>(),
            std::mem::size_of::<Option<CompactPlainReadData>>()
        );
        assert!(std::mem::size_of::<Option<CompactPlainReadData>>() >= 15);
        for value in [Value::Null, object!({"nested":[null,{"value":"data"}]})] {
            let bytes = serde_json::to_vec(&value).unwrap().len();
            let read = ReadValue::with_size_bound(value, bytes);
            let original = Arc::clone(&read.value);
            let compact = CompactPlainReadData::from_read_value(read).unwrap();
            assert_eq!(Arc::strong_count(&original), 2);
            assert!(std::ptr::eq(compact.value(), original.as_ref()));
            let restored = compact.shared_read_value();
            assert!(Arc::ptr_eq(&original, &restored.value));
            assert_eq!(restored.bytes, Some(bytes));
            assert_eq!(restored.extra_retained_bytes, 0);
            // The reconstructed shell itself is still exactly plain.
            let again = CompactPlainReadData::from_read_value(restored).unwrap();
            assert!(std::ptr::eq(again.value(), compact.value()));
        }
        for mode in ["unbounded", "shape", "source-bytes", "extra", "typed"] {
            let mut read = ReadValue::with_size_bound(Value::Bool(true), 4);
            match mode {
                "unbounded" => read.bytes = None,
                "shape" => read.logical_shape = Some(LogicalShape { nodes: 1, depth: 0 }),
                "source-bytes" => read.source_command_bytes = Some(4),
                "extra" => read.extra_retained_bytes = 1,
                "typed" => {
                    let raw = object!({"task":{"space_revision_id":format!("partition_space:sha256:{}", "a".repeat(64)),"member_index":0}});
                    let p = profile(100000);
                    let wire = flow_model::workflow::partitions::TaskPartitionWire::admit(
                        &raw,
                        p.limits,
                        &mut |_| Ok(()),
                    )
                    .unwrap();
                    read.task_assignments = Some(Arc::new(wire.parse(&mut |_| Ok(())).unwrap()));
                }
                _ => unreachable!(),
            }
            assert_eq!(
                CompactPlainReadData::from_read_value(read).unwrap_err().0,
                "CORRUPT_STORE",
                "{mode}"
            );
        }
    }

    #[test]
    fn streamed_assignment_cache_counts_retention_and_preserves_evicted_readers() {
        let c = Connection::open_in_memory().unwrap();
        let raw = object!({"task":{"space_revision_id":format!("partition_space:sha256:{}", "a".repeat(64)),"member_index":0}});
        let bytes = serde_json::to_vec(&raw).unwrap().len();
        for cacheable in [true, false] {
            let mut p = profile(100000);
            p.query_rows = 1;
            if !cacheable {
                p.limits.bytes = bytes + 16;
            }
            let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
            let load = || {
                let wire = flow_model::workflow::partitions::TaskPartitionWire::admit(
                    &raw,
                    p.limits,
                    &mut |n| step(&c, n),
                )?;
                let parsed = wire.parse(&mut |n| step(&c, n))?;
                ReadValue::with_task_assignments(parsed, wire.encoded_bytes()).map(Some)
            };
            let first = memo_prepared(&c, "streamed-syntax", load).unwrap().unwrap();
            let second = memo_prepared(&c, "streamed-syntax", load).unwrap().unwrap();
            assert_eq!(
                Arc::ptr_eq(
                    &first.task_assignments().unwrap(),
                    &second.task_assignments().unwrap()
                ),
                cacheable
            );
            let state = active(&c).unwrap();
            let cache = state.cache.lock().unwrap();
            if cacheable {
                assert_eq!(
                    cache.bytes,
                    4 + bytes * 64
                        + std::mem::size_of::<
                            flow_model::workflow::partitions::TaskPartitionAssignments,
                        >()
                );
            } else {
                assert!(cache.values.is_empty());
            }
            drop(cache);
            memo_prepared(&c, "evict-syntax", || {
                Ok(Some(ReadValue::with_size_bound(Value::Null, 4)))
            })
            .unwrap();
            let fresh = memo_prepared(&c, "streamed-syntax", load).unwrap().unwrap();
            assert!(!Arc::ptr_eq(
                &first.task_assignments().unwrap(),
                &fresh.task_assignments().unwrap()
            ));
            assert_eq!(
                first
                    .task_assignments()
                    .unwrap()
                    .assigned()
                    .next()
                    .unwrap()
                    .1
                    .member_index(),
                0
            );
            operation.finish(&c, Ok(())).unwrap();
        }
    }

    #[test]
    fn typed_asset_retention_is_counted_and_disabled_cache_reparses() {
        let c = Connection::open_in_memory().unwrap();
        let id = |domain| format!("{domain}:sha256:{}", "a".repeat(64));
        let payload = object!({
            "asset_key_id":id("asset_key"),"asset_definition_id":id("asset_definition"),
            "asset_binding_id":id("asset_binding"),"producer_binding_id":id("producer_binding"),
            "scope":{"name":["fixture"],"account_scope":"local","resource_scope":"state"},
            "partition":null,"result_id":id("result"),
            "producer_command_id":format!("command:r128:{}", "b".repeat(32)),
            "producer_attempt_id":format!("attempt:r128:{}", "c".repeat(32)),
            "definition_id":id("definition"),"environment_id":id("environment"),
            "consumed_result_ids":{},"metadata":{"tag":"map","entries":{
                "nested":{"tag":"list","items":[{"tag":"map","entries":{}},{"tag":"list","items":[]}]},
                "text":{"tag":"text","value":"escaped\n\t\"\\ and unicode λ"}}}
        });
        let raw = flow_model::asset::AssetPayload::parse(
            "materialization",
            &payload,
            profile(100000).limits,
        )
        .unwrap()
        .record(profile(100000).limits)
        .unwrap();
        let bytes = serde_json::to_vec(&raw).unwrap().len();
        for cacheable in [true, false] {
            let mut p = profile(100000);
            p.query_rows = 1;
            if !cacheable {
                p.limits.bytes = bytes + 256;
            }
            let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
            let load = || ReadValue::with_asset_payload(raw.clone(), bytes, p.limits).map(Some);
            let first = memo_prepared(&c, "asset-retention-control", load)
                .unwrap()
                .unwrap();
            let second = memo_prepared(&c, "asset-retention-control", load)
                .unwrap()
                .unwrap();
            assert_eq!(
                Arc::ptr_eq(
                    &first.asset_payload().unwrap(),
                    &second.asset_payload().unwrap()
                ),
                cacheable
            );
            let state = active(&c).unwrap();
            let cache = state.cache.lock().unwrap();
            if cacheable {
                assert_eq!(
                    cache.bytes,
                    bytes + bytes * 64 + std::mem::size_of::<flow_model::asset::AssetPayload>()
                );
            } else {
                assert!(cache.values.is_empty());
            }
            drop(cache);
            memo_prepared(&c, "evict-typed-entry", || {
                Ok(Some(ReadValue::with_size_bound(Value::Null, 4)))
            })
            .unwrap();
            let reloaded = memo_prepared(&c, "asset-retention-control", load)
                .unwrap()
                .unwrap();
            assert!(!Arc::ptr_eq(
                &first.asset_payload().unwrap(),
                &reloaded.asset_payload().unwrap()
            ));
            assert_eq!(first, reloaded);
            operation.finish(&c, Ok(())).unwrap();
        }
    }

    fn profile(work: usize) -> OperationalProfile {
        let mut profile = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        profile.payload["limits"]["parser_work"] = work.to_string().into();
        profile
    }

    #[test]
    fn terminal_transfer_moves_only_the_exact_cached_tree_and_preserves_readers() {
        let c = Connection::open_in_memory().unwrap();
        let p = profile(10000);
        let value = object!({"payload":"verified-tree".repeat(20)});
        let bytes = canonical(&value, &p).unwrap().len();
        for shared in [false, true] {
            for allowed_extra in [None, Some(0usize), Some(1usize)] {
                let op = Operation::begin(&c, &p, Instant::now()).unwrap();
                let state = active(&c).unwrap();
                let receipt = memo_prepared(&c, "completion:one", || {
                    Ok(Some(ReadValue::with_size_bound(value.clone(), bytes)))
                })
                .unwrap()
                .unwrap();
                let reader = shared.then(|| receipt.clone());
                let pointer = receipt["payload"].as_str().unwrap().as_ptr();
                memo_prepared(&c, "other", || {
                    Ok(Some(ReadValue::with_size_bound(
                        object!({"other":true}),
                        14,
                    )))
                })
                .unwrap();
                let retained_before = state.cache.lock().unwrap().bytes;
                let own_retained =
                    state.cache.lock().unwrap().values["completion:one"].retained_bytes;
                let cost = ("completion:one".len() + 1) * 3 + 1 + if shared { bytes } else { 0 };
                if let Some(short) = allowed_extra {
                    let remaining = remaining_work(&c);
                    step(&c, remaining - (cost - short)).unwrap();
                }
                let before = remaining_work(&c);
                let result = receipt.into_owned_releasing(&c, "completion:one");
                if allowed_extra == Some(1) {
                    assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
                    if shared {
                        let cache = state.cache.lock().unwrap();
                        assert_eq!(cache.bytes, retained_before);
                        assert!(cache.values.contains_key("completion:one"));
                    }
                    assert_eq!(op.finish(&c, Ok(())), Err(Error("RESOURCE_LIMIT")));
                } else {
                    let mut result = result.unwrap();
                    assert_eq!(result, value);
                    assert_eq!(before - remaining_work(&c), cost);
                    assert_eq!(
                        result["payload"].as_str().unwrap().as_ptr() == pointer,
                        !shared
                    );
                    assert_eq!(
                        state.cache.lock().unwrap().bytes,
                        if shared {
                            retained_before
                        } else {
                            retained_before - own_retained
                        }
                    );
                    assert!(state.cache.lock().unwrap().values.contains_key("other"));
                    if shared {
                        result["payload"] = "changed public result".into();
                        assert_eq!(**reader.as_ref().unwrap(), value);
                    }
                    let mut reloaded = false;
                    let new = memo_prepared(&c, "completion:one", || {
                        reloaded = true;
                        Ok(Some(ReadValue::with_size_bound(value.clone(), bytes)))
                    });
                    // The exact-cost case is exhausted; a reload cannot borrow
                    // authority from the transferred value or reset its budget.
                    if allowed_extra == Some(0) {
                        assert!(!reloaded);
                        assert!(matches!(new, Err(Error("RESOURCE_LIMIT"))));
                        assert_eq!(op.finish(&c, Ok(())), Err(Error("RESOURCE_LIMIT")));
                    } else {
                        assert_eq!(reloaded, !shared);
                        let new = new.unwrap().unwrap();
                        assert_eq!(*new, value);
                        if let Some(reader) = &reader {
                            assert!(Arc::ptr_eq(&new.value, &reader.value));
                        }
                        op.finish(&c, Ok(())).unwrap();
                    }
                }
                if let Some(reader) = reader {
                    assert_eq!(*reader, value);
                }
            }
        }
        let op = Operation::begin(&c, &p, Instant::now()).unwrap();
        let state = active(&c).unwrap();
        let cached = memo_prepared(&c, "same", || {
            Ok(Some(ReadValue::with_size_bound(value.clone(), bytes)))
        })
        .unwrap()
        .unwrap();
        let original_bytes = state.cache.lock().unwrap().bytes;
        let different = ReadValue::with_size_bound(value.clone(), bytes);
        assert_eq!(different.into_owned_releasing(&c, "same").unwrap(), value);
        assert_eq!(state.cache.lock().unwrap().bytes, original_bytes);
        assert_eq!(
            cached.clone().into_owned_releasing(&c, "wrong").unwrap(),
            value
        );
        assert!(state.cache.lock().unwrap().values.contains_key("same"));
        let before_zero = remaining_work(&c);
        step(&c, before_zero).unwrap();
        assert_eq!(
            cached.into_owned_releasing(&c, "same"),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(state.cache.lock().unwrap().bytes, original_bytes);
        assert_eq!(op.finish(&c, Ok(())), Err(Error("RESOURCE_LIMIT")));
    }

    #[test]
    fn many_small_statements_and_nested_scopes_share_one_work_allowance() {
        let c = Connection::open_in_memory().unwrap();
        let p = profile(100);
        let outer = Operation::begin(&c, &p, Instant::now()).unwrap();
        let mut successes = 0;
        for _ in 0..100 {
            let nested = Operation::begin(&c, &p, Instant::now()).unwrap();
            let result = c
                .query_row("SELECT 1", [], |row| row.get::<_, i64>(0))
                .map_err(db_error);
            if nested.finish(&c, result).is_err() {
                break;
            }
            successes += 1;
        }
        assert!((2..100).contains(&successes));
        assert_eq!(outer.finish(&c, Ok(())), Err(Error("RESOURCE_LIMIT")));
        let fresh = Operation::begin(&c, &p, Instant::now()).unwrap();
        let result = c
            .query_row("SELECT 1", [], |row| row.get::<_, i64>(0))
            .map_err(db_error);
        assert_eq!(fresh.finish(&c, result), Ok(1));
    }

    #[test]
    fn expensive_sql_interrupts_rolls_back_and_preserves_the_named_limit() {
        let mut c = Connection::open_in_memory().unwrap();
        c.execute_batch("CREATE TABLE numbers(value INTEGER)")
            .unwrap();
        let p = profile(1000);
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let result = (|| {
            let tx = c.transaction().map_err(db_error)?;
            tx.execute("INSERT INTO numbers VALUES(0)", [])
                .map_err(db_error)?;
            tx.execute("WITH RECURSIVE counter(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM counter WHERE n<10000) INSERT INTO numbers SELECT n FROM counter",[]).map_err(db_error)?;
            step(&tx, 0)?;
            tx.commit().map_err(db_error)
        })();
        assert_eq!(operation.finish(&c, result), Err(Error("RESOURCE_LIMIT")));
        assert_eq!(
            c.query_row("SELECT count(*) FROM numbers", [], |row| row
                .get::<_, i64>(0))
                .unwrap(),
            0
        );
        c.execute("INSERT INTO numbers VALUES(1)", []).unwrap();
    }

    #[test]
    fn native_phase_preserves_work_and_requires_no_new_operation() {
        let c = Connection::open_in_memory().unwrap();
        assert_eq!(native_phase(&c, || Ok(7)), Ok(7));
        assert!(active(&c).is_none());
        let p = profile(0);
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let value = object!({"borrowed":true});
        let returned = native_phase(&c, || Ok(&value)).unwrap();
        assert!(std::ptr::eq(returned, &value));
        assert_eq!(remaining_work(&c), 0);
        expire_after_native_phase(&c, 2);
        let other = Connection::open_in_memory().unwrap();
        assert_eq!(native_phase(&other, || Ok(7)), Ok(7));
        assert_eq!(
            EXPIRE_NATIVE_PHASE.with(std::cell::Cell::get),
            Some((key(&c), 2))
        );
        assert_eq!(
            native_phase::<()>(&c, || Err(Error("CORRUPT_STORE"))),
            Err(Error("CORRUPT_STORE"))
        );
        operation.finish(&c, Ok(())).unwrap();
        assert_eq!(EXPIRE_NATIVE_PHASE.with(std::cell::Cell::get), None);
    }

    #[test]
    fn native_phase_rechecks_failure_before_return_and_blocks_the_next_phase() {
        let c = Connection::open_in_memory().unwrap();
        let p = profile(0);
        for phase_fails in [false, true] {
            let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
            assert_eq!(
                native_phase(&c, || {
                    assert_eq!(step(&c, 1), Err(Error("RESOURCE_LIMIT")));
                    if phase_fails {
                        Err(Error("CORRUPT_STORE"))
                    } else {
                        Ok(7)
                    }
                }),
                Err(Error("RESOURCE_LIMIT"))
            );
            assert_eq!(
                native_phase::<()>(&c, || panic!(
                    "failed operation must not enter another native phase"
                )),
                Err(Error("RESOURCE_LIMIT"))
            );
            assert_eq!(operation.finish(&c, Ok(())), Err(Error("RESOURCE_LIMIT")));
        }
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        assert_eq!(native_phase(&c, || Ok(7)), Ok(7));
        operation.finish(&c, Ok(())).unwrap();
    }

    #[test]
    fn native_phase_rechecks_real_deadline_on_success_and_error() {
        let c = Connection::open_in_memory().unwrap();
        let mut p = profile(0);
        p.payload["limits"]["reader_lifetime_ms"] = "200".into();
        for phase_fails in [false, true] {
            let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
            let entered = std::cell::Cell::new(false);
            let result = native_phase(&c, || {
                entered.set(true);
                std::thread::sleep(Duration::from_millis(250));
                if phase_fails {
                    Err(Error("CORRUPT_STORE"))
                } else {
                    Ok(7)
                }
            });
            assert!(entered.get());
            assert_eq!(result, Err(Error("ARTIFACT_DEADLINE")));
            assert_eq!(
                native_phase::<()>(&c, || panic!(
                    "expired operation must not enter another native phase"
                )),
                Err(Error("ARTIFACT_DEADLINE"))
            );
            assert_eq!(
                operation.finish(&c, Ok(())),
                Err(Error("ARTIFACT_DEADLINE"))
            );
        }
        assert_eq!(
            c.query_row("SELECT 1", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            1
        );
    }

    #[test]
    fn native_phase_preserves_success_and_error_after_commit_handoff_expiry() {
        let c = Connection::open_in_memory().unwrap();
        let mut p = profile(0);
        p.payload["limits"]["reader_lifetime_ms"] = "200".into();
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        commit_handoff(&c).unwrap();
        std::thread::sleep(Duration::from_millis(250));
        assert_eq!(native_phase(&c, || Ok(7)), Ok(7));
        assert_eq!(
            native_phase::<()>(&c, || Err(Error("IO"))),
            Err(Error("IO"))
        );
        operation.finish(&c, Ok(())).unwrap();
    }

    #[test]
    fn expired_proof_cannot_fetch_or_return_a_cached_value_and_cleanup_is_scoped() {
        let c = Connection::open_in_memory().unwrap();
        let mut p = profile(1000);
        p.payload["limits"]["reader_lifetime_ms"] = "200".into();
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        assert_eq!(
            memo(&c, "proof", || Ok(Some(object!({"stored":true})))).unwrap(),
            Some(object!({"stored":true}))
        );
        std::thread::sleep(Duration::from_millis(250));
        assert_eq!(
            memo(&c, "proof", || panic!("expired cache must not reload")),
            Err(Error("ARTIFACT_DEADLINE"))
        );
        assert_eq!(
            operation.finish(&c, Ok(())),
            Err(Error("ARTIFACT_DEADLINE"))
        );
        assert_eq!(
            c.query_row("SELECT 1", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            1
        );
    }

    #[test]
    fn completion_cycles_and_excess_depth_refuse_before_further_descent() {
        let c = Connection::open_in_memory().unwrap();
        let mut p = profile(1000);
        p.limits.depth = 2;
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let first = completion_frame(&c, "first").unwrap();
        assert!(matches!(
            completion_frame(&c, "first"),
            Err(Error("CORRUPT_STORE"))
        ));
        let second = completion_frame(&c, "second").unwrap();
        assert!(matches!(
            completion_frame(&c, "third"),
            Err(Error("RESOURCE_LIMIT"))
        ));
        drop(second);
        drop(first);
        assert_eq!(operation.finish(&c, Ok(())), Err(Error("RESOURCE_LIMIT")));
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let first = completion_frame(&c, "first").unwrap();
        drop(first);
        assert_eq!(operation.finish(&c, Ok(())), Ok(()));
    }

    #[test]
    fn bootstrap_waiter_keeps_both_guards_depth_and_error_cleanup() {
        let native_id = format!("command:r128:{}", "a".repeat(32));
        let inline = CompletionProofName::new(&native_id).unwrap();
        assert_eq!(inline.as_str().unwrap(), format!("completion:{native_id}"));
        assert!(CompletionProofName::new(&format!("{native_id}a")).is_err());
        assert_eq!(
            CompletionProofName::new("λ").unwrap().as_str().unwrap(),
            "completion:λ"
        );
        let c = Connection::open_in_memory().unwrap();
        let mut p = profile(10000);
        p.limits.depth = 2;
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let first = completion_frame(&c, "first").unwrap();
        assert_eq!(
            memo_prepared(&c, "completion:first", || {
                let waiter = completion_bootstrap(&c, "first")?.unwrap();
                assert!(matches!(
                    completion_frame(&c, "first"),
                    Err(Error("CORRUPT_STORE"))
                ));
                assert!(matches!(
                    completion_frame_for_history(&c, "first", || Ok(false)),
                    Err(Error("CORRUPT_STORE"))
                ));
                let nested = completion_frame_for_history(&c, "first", || Ok(true))?;
                assert!(completion_bootstrap(&c, "first")?.is_none());
                assert!(matches!(
                    completion_frame_for_history(&c, "first", || panic!(
                        "full duplicate must refuse first"
                    )),
                    Err(Error("CORRUPT_STORE"))
                ));
                assert_eq!(
                    memo_prepared(&c, "completion:first", || {
                        assert_eq!(active(&c).unwrap().proofs.lock().unwrap().len(), 2);
                        assert_eq!(
                            memo_prepared(&c, "completion:first", || panic!("duplicate proof")),
                            Err(Error("CORRUPT_STORE"))
                        );
                        Err(Error("TEST_NATIVE_ERROR"))
                    }),
                    Err(Error("TEST_NATIVE_ERROR"))
                );
                assert_eq!(active(&c).unwrap().frames.lock().unwrap().len(), 2);
                drop(nested);
                drop(waiter);
                assert!(matches!(
                    completion_frame(&c, "first"),
                    Err(Error("CORRUPT_STORE"))
                ));
                assert_eq!(
                    memo_prepared(&c, "completion:first", || panic!("outer proof restored")),
                    Err(Error("CORRUPT_STORE"))
                );
                Err(Error("TEST_NATIVE_ERROR"))
            }),
            Err(Error("TEST_NATIVE_ERROR"))
        );
        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = memo_prepared(&c, "completion:first", || {
                let _waiter = completion_bootstrap(&c, "first")?.unwrap();
                let _nested = completion_frame_for_history(&c, "first", || Ok(true))?;
                memo_prepared(&c, "completion:first", || panic!("guard unwind control"))
            });
        }));
        assert!(unwind.is_err());
        assert!(active(&c).unwrap().frames.lock().unwrap().is_full("first"));
        assert!(active(&c).unwrap().proofs.lock().unwrap().is_empty());
        drop(first);
        assert!(active(&c).unwrap().frames.lock().unwrap().is_empty());
        assert!(active(&c).unwrap().proofs.lock().unwrap().is_empty());
        operation.finish(&c, Ok(())).unwrap();

        p.limits.depth = 1;
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let first = completion_frame(&c, "first").unwrap();
        assert_eq!(
            memo_prepared(&c, "completion:first", || {
                let _waiter = completion_bootstrap(&c, "first")?.unwrap();
                assert!(matches!(
                    completion_frame_for_history(&c, "first", || Ok(true)),
                    Err(Error("RESOURCE_LIMIT"))
                ));
                Err(Error("RESOURCE_LIMIT"))
            }),
            Err(Error("RESOURCE_LIMIT"))
        );
        drop(first);
        assert!(active(&c).unwrap().frames.lock().unwrap().is_empty());
        assert!(active(&c).unwrap().proofs.lock().unwrap().is_empty());
        assert_eq!(operation.finish(&c, Ok(())), Err(Error("RESOURCE_LIMIT")));
    }

    #[test]
    fn full_cache_retains_recent_completed_proofs_without_caching_pending_or_failed_loads() {
        let c = Connection::open_in_memory().unwrap();
        let mut p = profile(1000);
        p.query_rows = 2;
        let op = Operation::begin(&c, &p, Instant::now()).unwrap();
        for key in ["old", "recent"] {
            memo(&c, key, || Ok(Some(object!({"proof":key})))).unwrap();
        }
        memo(&c, "recent", || panic!("recent proof should be reused")).unwrap();
        memo(&c, "new", || Ok(Some(object!({"proof":"new"})))).unwrap();
        memo(&c, "new", || {
            panic!("full cache must admit a new completed proof")
        })
        .unwrap();
        memo(&c, "recent", || panic!("a hit must preserve recency")).unwrap();
        let mut reloaded = false;
        memo(&c, "old", || {
            reloaded = true;
            Ok(Some(object!({"proof":"old"})))
        })
        .unwrap();
        assert!(reloaded);
        let mut pending_loads = 0;
        for _ in 0..2 {
            memo(&c, "pending", || {
                pending_loads += 1;
                Ok(Some(object!({"state":"PERMITTED"})))
            })
            .unwrap();
            assert_eq!(
                memo(&c, "failed", || Err(Error("TEST_PROOF_FAILED"))),
                Err(Error("TEST_PROOF_FAILED"))
            );
        }
        assert_eq!(pending_loads, 2);
        let state = active(&c).unwrap();
        let cache = state.cache.lock().unwrap();
        assert_eq!(cache.values.len(), 2);
        assert!(cache.bytes <= state.cache_bytes);
        drop(cache);
        assert_eq!(op.finish(&c, Ok(())), Ok(()));
    }

    #[test]
    fn logical_shape_composition_preserves_exact_and_inherited_limits() {
        let c = Connection::open_in_memory().unwrap();
        let p = profile(10000);
        let member = object!({"items":[1,{"é":"\n".repeat(20)}]});
        let wrapper = object!({"command":true,"workflow":null});
        let full = object!({"command":true,"workflow":member});
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let (member_bytes, member_shape) = admit_logical_bounds(&c, &member).unwrap();
        let (wrapper_bytes, wrapper_shape) = admit_logical_bounds(&c, &wrapper).unwrap();
        let (bare_bytes, bare_shape) =
            admit_logical_bounds(&c, &object!({"command":true})).unwrap();
        let bytes = wrapper_bytes - 4 + member_bytes;
        let (full_bytes, full_shape) = admit_logical_bounds(&c, &full).unwrap();
        assert_eq!(bytes, full_bytes);
        assert_eq!(bare_bytes + "workflow".len() + 4 + member_bytes, full_bytes);
        assert_eq!(full_shape, LogicalShape { nodes: 7, depth: 4 });
        let exact = flow_model::Limits {
            bytes,
            nodes: 7,
            depth: 4,
            ..p.limits
        };
        let before = remaining_work(&c);
        assert_eq!(
            compose_logical_member(&c, wrapper_shape, member_shape, bytes, exact).unwrap(),
            full_shape
        );
        assert_eq!(before - remaining_work(&c), 1);
        let before = remaining_work(&c);
        assert_eq!(
            append_logical_member(&c, bare_shape, member_shape, bytes, exact).unwrap(),
            full_shape
        );
        assert_eq!(before - remaining_work(&c), 1);
        operation.finish(&c, Ok(())).unwrap();
        for limits in [
            flow_model::Limits {
                bytes: bytes - 1,
                ..exact
            },
            flow_model::Limits { nodes: 6, ..exact },
            flow_model::Limits { depth: 3, ..exact },
        ] {
            let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
            assert_eq!(
                compose_logical_member(&c, wrapper_shape, member_shape, bytes, limits),
                Err(Error("RESOURCE_LIMIT"))
            );
            assert_eq!(
                append_logical_member(&c, bare_shape, member_shape, bytes, limits),
                Err(Error("RESOURCE_LIMIT"))
            );
            operation.finish(&c, Ok(())).unwrap();
            // A looser nested caller cannot override its operation's limits.
            let mut inherited = profile(10000);
            inherited.limits = limits;
            let operation = Operation::begin(&c, &inherited, Instant::now()).unwrap();
            assert_eq!(
                compose_logical_member(&c, wrapper_shape, member_shape, bytes, p.limits),
                Err(Error("RESOURCE_LIMIT"))
            );
            assert_eq!(
                append_logical_member(&c, bare_shape, member_shape, bytes, p.limits),
                Err(Error("RESOURCE_LIMIT"))
            );
            operation.finish(&c, Ok(())).unwrap();
        }
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let available = remaining_work(&c);
        step(&c, available).unwrap();
        assert_eq!(
            compose_logical_member(&c, wrapper_shape, member_shape, bytes, exact),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(operation.finish(&c, Ok(())), Err(Error("RESOURCE_LIMIT")));
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let available = remaining_work(&c);
        step(&c, available).unwrap();
        assert_eq!(
            append_logical_member(&c, bare_shape, member_shape, bytes, exact),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(operation.finish(&c, Ok(())), Err(Error("RESOURCE_LIMIT")));
        assert_eq!(wrapper, object!({"command":true,"workflow":null}));
        for (wrapper, member) in [
            (
                LogicalShape {
                    nodes: usize::MAX,
                    depth: 0,
                },
                LogicalShape { nodes: 2, depth: 0 },
            ),
            (
                wrapper_shape,
                LogicalShape {
                    nodes: 1,
                    depth: usize::MAX,
                },
            ),
            (wrapper_shape, LogicalShape { nodes: 0, depth: 0 }),
            (LogicalShape { nodes: 0, depth: 0 }, member_shape),
        ] {
            assert_eq!(
                wrapper.with_member(member, p.limits),
                Err(Error("RESOURCE_LIMIT"))
            );
            assert_eq!(
                wrapper.with_appended_member(member, p.limits),
                Err(Error("RESOURCE_LIMIT"))
            );
        }
    }

    #[test]
    fn construction_shape_uses_existing_inline_storage_and_memo_owner() {
        let c = Connection::open_in_memory().unwrap();
        let mut p = profile(10000);
        p.query_rows = 1;
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let value = object!({"payload":[1,2,3]});
        let (bytes, shape) = admit_logical_bounds(&c, &value).unwrap();
        let owner = Arc::new(value);
        let plain = ReadValue::with_shared_size_bound(Arc::clone(&owner), bytes);
        assert_eq!(plain.optional_logical_shape(), None);
        let cold = memo_prepared(&c, "construction-shape", || {
            Ok(Some(ReadValue::with_shared_logical_shape(
                Arc::clone(&owner),
                bytes,
                shape,
            )))
        })
        .unwrap()
        .unwrap();
        let warm = memo_prepared(&c, "construction-shape", || panic!("expected memo hit"))
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&owner, &warm.shared_value()));
        assert_eq!(warm.optional_logical_shape(), Some(shape));
        assert_eq!(cold.extra_retained_bytes, plain.extra_retained_bytes);
        assert_eq!(operation.state.cache.lock().unwrap().bytes, bytes);
        memo_prepared(&c, "neighbor", || {
            Ok(Some(ReadValue::with_size_bound(Value::Null, 4)))
        })
        .unwrap();
        drop((cold, warm));
        let detached =
            ReadValue::with_shared_logical_shape(Arc::clone(&owner), bytes, shape).clone();
        drop(owner);
        assert_eq!(detached.optional_logical_shape(), Some(shape));
        assert_eq!(detached["payload"], object!([1, 2, 3]));
        operation.finish(&c, Ok(())).unwrap();
    }

    #[test]
    fn logical_shape_cache_counts_summary_and_preserves_evicted_handles() {
        let c = Connection::open_in_memory().unwrap();
        let value = object!({"payload":[1,2,3]});
        for rows in [0, 1] {
            let mut p = profile(10000);
            p.query_rows = rows;
            let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
            let (bytes, shape) = admit_logical_bounds(&c, &value).unwrap();
            let load = || {
                Ok(Some(ReadValue::with_logical_shape(
                    value.clone(),
                    bytes,
                    shape,
                )))
            };
            let cold = memo_prepared(&c, "logical-shape", load).unwrap().unwrap();
            let warm = memo_prepared(&c, "logical-shape", load).unwrap().unwrap();
            assert_eq!(warm.logical_shape().unwrap(), shape);
            if rows == 1 {
                assert!(std::ptr::eq(&*cold, &*warm));
                assert_eq!(
                    operation.state.cache.lock().unwrap().bytes,
                    bytes + std::mem::size_of::<LogicalShape>()
                );
            } else {
                assert!(!std::ptr::eq(&*cold, &*warm));
                assert_eq!(operation.state.cache.lock().unwrap().bytes, 0);
            }
            memo_prepared(&c, "neighbor", || {
                Ok(Some(ReadValue::with_size_bound(Value::Null, 4)))
            })
            .unwrap();
            assert_eq!(cold.logical_shape().unwrap(), shape);
            assert_eq!(&*cold, &value);
            operation.finish(&c, Ok(())).unwrap();
        }
    }

    #[test]
    fn construction_configuration_transfer_rejects_invalid_views_and_preserves_replacement() {
        // Ownership-mechanics inputs only, not native construction authority.
        let c = Connection::open_in_memory().unwrap();
        let mut p = profile(10000);
        p.query_rows = 1;
        let id = "command:r128:11111111111111111111111111111111";
        let key = format!("construction:{id}");
        let raw = object!({"state":"COMMITTED","intent_id":id,"configuration_resolutions":{"proof":"é\\\""}});
        let bytes = identity::canonical(&raw, p.limits).unwrap().len();
        let load = || ReadValue::with_size_bound(raw.clone(), bytes);
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        for invalid in [
            Value::Null,
            object!({"state":"INTENDED","intent_id":id,"configuration_resolutions":{}}),
            object!({"state":"COMMITTED","intent_id":null,"configuration_resolutions":{}}),
            object!({"state":"COMMITTED","intent_id":id}),
            object!({"state":"COMMITTED","intent_id":id,"configuration_resolutions":null}),
            object!({"state":"COMMITTED","intent_id":id,"configuration_resolutions":[]}),
            object!({"state":"COMMITTED","intent_id":id,"configuration_resolutions":"invalid"}),
        ] {
            assert_eq!(
                ReadValue::with_size_bound(invalid, 256).into_construction_configuration(&c, &p),
                Err(Error("CORRUPT_STORE"))
            );
        }
        let physical = ReadValue::with_workflow(
            raw.clone(),
            bytes,
            ReadValue::with_size_bound(Value::Null, 4),
            bytes,
            [1, 1, 1],
        )
        .unwrap();
        assert_eq!(
            physical.into_construction_configuration(&c, &p),
            Err(Error("CORRUPT_STORE"))
        );
        let old = memo_prepared(&c, &key, || Ok(Some(load())))
            .unwrap()
            .unwrap();
        memo_prepared(&c, "neighbor", || {
            Ok(Some(ReadValue::with_size_bound(Value::Null, 4)))
        })
        .unwrap();
        let replacement = memo_prepared(&c, &key, || Ok(Some(load())))
            .unwrap()
            .unwrap();
        assert!(!std::ptr::eq(&*old, &*replacement));
        assert_eq!(
            old.into_construction_configuration(&c, &p).unwrap(),
            raw["configuration_resolutions"]
        );
        let retained = memo_prepared(&c, &key, || {
            panic!("older construction must not evict same-key replacement")
        })
        .unwrap()
        .unwrap();
        assert!(std::ptr::eq(&*replacement, &*retained));
        memo_prepared(&c, "neighbor", || {
            Ok(Some(ReadValue::with_size_bound(Value::Null, 4)))
        })
        .unwrap();
        let mut empty = raw.clone();
        empty["configuration_resolutions"] = object!({});
        let empty = memo_prepared(&c, &key, || {
            Ok(Some(ReadValue::with_size_bound(empty, bytes)))
        })
        .unwrap()
        .unwrap();
        let pointer = &*empty as *const Value;
        let remaining = remaining_work(&c);
        assert_eq!(
            empty.into_construction_configuration(&c, &p).unwrap(),
            object!({})
        );
        assert_eq!(remaining - remaining_work(&c), 16);
        let retained_empty = memo_prepared(&c, &key, || {
            panic!("empty proof copy must not evict its construction")
        })
        .unwrap()
        .unwrap();
        assert_eq!(&*retained_empty as *const Value, pointer);
        assert_eq!(c.total_changes(), 0);
        operation.finish(&c, Ok(())).unwrap();
        for allowed in [16, 15, 0] {
            let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
            let budget = remaining_work(&c);
            step(&c, budget - allowed).unwrap();
            let mut empty = raw.clone();
            empty["configuration_resolutions"] = object!({});
            let result =
                ReadValue::with_size_bound(empty, bytes).into_construction_configuration(&c, &p);
            assert_eq!(
                operation.finish(&c, result),
                if allowed == 16 {
                    Ok(object!({}))
                } else {
                    Err(Error("RESOURCE_LIMIT"))
                }
            );
            assert_eq!(c.total_changes(), 0);
        }
    }

    #[test]
    fn source_command_transfer_counts_metadata_and_preserves_readers_and_replacements() {
        let c = Connection::open_in_memory().unwrap();
        let mut p = profile(10000);
        p.query_rows = 1;
        let key = "source-initial:profile:unit";
        let command = object!({"arguments":{"text":"\"é\\\n".repeat(25)}});
        let raw = object!({"command":command,"request_digest":"verified"});
        let command_bytes = identity::canonical(&command, p.limits).unwrap().len();
        let raw_bytes = identity::canonical(&raw, p.limits).unwrap().len();
        let load = || {
            ReadValue::with_size_bound(raw.clone(), raw_bytes)
                .with_source_command_size(command_bytes)
        };
        for (cached, surviving, evicted) in [
            (true, false, false),
            (true, true, false),
            (true, false, true),
            (true, true, true),
            (false, false, false),
        ] {
            let mut mode_profile = profile(10000);
            mode_profile.query_rows = usize::from(cached);
            let operation = Operation::begin(&c, &mode_profile, Instant::now()).unwrap();
            let proof = memo_prepared(&c, key, || load().map(Some))
                .unwrap()
                .unwrap();
            assert_eq!(proof.source_command_bytes().unwrap(), command_bytes);
            if cached {
                assert_eq!(
                    operation.state.cache.lock().unwrap().bytes,
                    raw_bytes + std::mem::size_of::<usize>()
                );
            }
            let reader = surviving.then(|| proof.clone());
            let pointer = proof["command"]["arguments"]["text"]
                .as_str()
                .unwrap()
                .as_ptr();
            if evicted {
                memo_prepared(&c, "neighbor", || {
                    Ok(Some(ReadValue::with_size_bound(Value::Null, 4)))
                })
                .unwrap();
            }
            let before = remaining_work(&c);
            let owned = proof.into_source_command(&c, key).unwrap();
            let cost = before - remaining_work(&c);
            assert_eq!(owned, command);
            if surviving {
                assert_ne!(
                    owned["arguments"]["text"].as_str().unwrap().as_ptr(),
                    pointer
                );
                assert!(cost >= command_bytes);
                assert_eq!(reader.unwrap()["command"], command);
            } else {
                assert_eq!(
                    owned["arguments"]["text"].as_str().unwrap().as_ptr(),
                    pointer
                );
                assert!(cost < command_bytes);
            }
            operation.finish(&c, Ok(())).unwrap();
        }
        for surviving in [false, true] {
            let required = (key.len() + 1) * 2 + 1 + if surviving { command_bytes } else { 0 };
            for remaining in [required, required - 1, 0] {
                let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
                let proof = load().unwrap();
                let reader = surviving.then(|| proof.clone());
                let available = remaining_work(&c);
                step(&c, available - remaining).unwrap();
                let result = proof.into_source_command(&c, key);
                if remaining == required {
                    assert_eq!(result.unwrap(), command);
                    operation.finish(&c, Ok(())).unwrap();
                } else {
                    assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
                    assert_eq!(operation.finish(&c, Ok(())), Err(Error("RESOURCE_LIMIT")));
                }
                if let Some(reader) = reader {
                    assert_eq!(reader["command"], command);
                }
            }
        }
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        assert_eq!(
            ReadValue::with_size_bound(raw.clone(), raw_bytes).into_source_command(&c, key),
            Err(Error("CORRUPT_STORE"))
        );
        assert_eq!(
            ReadValue::with_size_bound(raw.clone(), raw_bytes)
                .with_source_command_size(raw_bytes + 1)
                .unwrap_err(),
            Error("CORRUPT_STORE")
        );
        assert_eq!(
            load()
                .unwrap()
                .with_source_command_size(command_bytes)
                .unwrap_err(),
            Error("CORRUPT_STORE")
        );
        assert_eq!(
            ReadValue::with_size_bound(object!({"command":null}), 16)
                .with_source_command_size(4)
                .unwrap_err(),
            Error("CORRUPT_STORE")
        );
        let old = memo_prepared(&c, key, || load().map(Some))
            .unwrap()
            .unwrap();
        memo_prepared(&c, "neighbor", || {
            Ok(Some(ReadValue::with_size_bound(Value::Null, 4)))
        })
        .unwrap();
        let new = memo_prepared(&c, key, || load().map(Some))
            .unwrap()
            .unwrap();
        old.into_source_command(&c, key).unwrap();
        let retained = memo_prepared(&c, key, || {
            panic!("older SOURCE must not evict replacement")
        })
        .unwrap()
        .unwrap();
        assert!(std::ptr::eq(&*new, &*retained));
        operation.finish(&c, Ok(())).unwrap();
        let mut expiring = profile(10000);
        expiring.payload["limits"]["reader_lifetime_ms"] = "200".into();
        let operation = Operation::begin(&c, &expiring, Instant::now()).unwrap();
        let proof = load().unwrap();
        std::thread::sleep(Duration::from_millis(250));
        assert_eq!(
            proof.into_source_command(&c, key),
            Err(Error("ARTIFACT_DEADLINE"))
        );
        assert_eq!(
            operation.finish(&c, Ok(())),
            Err(Error("ARTIFACT_DEADLINE"))
        );
    }

    #[test]
    fn workflow_terminal_transfer_moves_unique_fields_and_charges_surviving_readers() {
        let c = Connection::open_in_memory().unwrap();
        let mut p = profile(10000);
        p.query_rows = 1;
        let command = object!({"text":"verified-command".repeat(20)});
        let run = object!({"payload":"verified-run".repeat(20)});
        let plan = object!({"payload":"verified-plan".repeat(20)});
        let raw = object!({"command":command,"records":{"run":run,"plan":plan},"construction":{"format":1}});
        let lengths = [&command, &run, &plan]
            .map(|value| identity::canonical(value, p.limits).unwrap().len());
        let bytes = identity::canonical(&raw, p.limits).unwrap().len();
        for (cached, surviving, evicted) in [
            (true, false, false),
            (true, true, false),
            (false, false, false),
            (true, false, true),
            (true, true, true),
        ] {
            let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
            let load = || {
                ReadValue::with_workflow(
                    raw.clone(),
                    bytes,
                    ReadValue::with_size_bound(object!({"verified":true}), 17),
                    bytes,
                    lengths,
                )
            };
            let proof = if cached {
                memo_prepared(&c, "workflow-initial:unit", || load().map(Some))
                    .unwrap()
                    .unwrap()
            } else {
                load().unwrap()
            };
            let reader = surviving.then(|| proof.clone());
            if evicted {
                memo_prepared(&c, "neighbor", || {
                    Ok(Some(ReadValue::with_size_bound(Value::Bool(true), 4)))
                })
                .unwrap();
            }
            let pointer = proof["command"]["text"].as_str().unwrap().as_ptr();
            let before = remaining_work(&c);
            let fields = proof
                .into_workflow_terminal_shared(&c, "workflow-initial:unit")
                .unwrap();
            let cost = before - remaining_work(&c);
            assert_eq!(fields, [command.clone(), run.clone(), plan.clone()]);
            let returned_pointer = fields[0]["text"].as_str().unwrap().as_ptr();
            if surviving {
                assert_ne!(pointer, returned_pointer);
                assert_eq!(reader.unwrap()["command"], command);
                assert!(cost >= lengths.iter().sum());
            } else {
                assert_eq!(pointer, returned_pointer);
                assert!(cost < lengths.iter().sum());
            }
            operation.finish(&c, Ok(())).unwrap();
        }
    }

    #[test]
    fn operation_view_token_refuses_retired_replaced_and_handed_off_scopes() {
        let c = Connection::open_in_memory().unwrap();
        let other = Connection::open_in_memory().unwrap();
        let p = profile(10000);
        let outer = Operation::begin(&c, &p, Instant::now()).unwrap();
        let nested = Operation::begin(&c, &p, Instant::now()).unwrap();
        assert_eq!(nested.check(&c), Ok(()));
        assert_eq!(nested.check(&other), Err(Error("CORRUPT_STORE")));
        outer.finish(&c, Ok(())).unwrap();
        assert_eq!(nested.check(&c), Err(Error("RESOURCE_LIMIT")));
        let replacement = Operation::begin(&c, &p, Instant::now()).unwrap();
        let before = remaining_work(&c);
        assert_eq!(nested.check(&c), Err(Error("RESOURCE_LIMIT")));
        assert_eq!(remaining_work(&c), before);
        assert_eq!(replacement.check(&c), Ok(()));
        drop(nested);
        assert_eq!(replacement.check(&c), Ok(()));
        replacement.finish(&c, Ok(())).unwrap();

        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        assert_eq!(operation.check(&c), Ok(()));
        commit_handoff(&c).unwrap();
        assert_eq!(operation.check(&c), Err(Error("RESOURCE_LIMIT")));
        // The refusal is local to fresh view authority, not a late failure of
        // already prepared durable-success cleanup under the same operation.
        assert_eq!(step(&c, 100000), Ok(()));
        assert_eq!(operation.finish(&c, Ok(())), Ok(()));
    }

    #[test]
    fn workflow_terminal_transfer_exact_work_expiry_and_replacement_controls() {
        let c = Connection::open_in_memory().unwrap();
        let p = profile(10000);
        let key = "workflow-initial:transfer-bound";
        let command = object!({"text":"verified".repeat(20)});
        let run = object!({"payload":[1,2]});
        let plan = object!({"payload":"unchanged"});
        let raw = object!({"command":command,"records":{"run":run,"plan":plan},"construction":{"format":1}});
        let lengths = [&command, &run, &plan]
            .map(|value| identity::canonical(value, p.limits).unwrap().len());
        let bytes = identity::canonical(&raw, p.limits).unwrap().len();
        let load = || {
            ReadValue::with_workflow(
                raw.clone(),
                bytes,
                ReadValue::with_size_bound(object!({}), 2),
                bytes,
                lengths,
            )
        };
        for surviving in [false, true] {
            let required = (key.len() + 1) * 2
                + 1
                + if surviving {
                    lengths.iter().sum::<usize>()
                } else {
                    0
                };
            for remaining in [required, required - 1, 0] {
                let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
                let proof = load().unwrap();
                let reader = surviving.then(|| proof.clone());
                let available = remaining_work(&c);
                step(&c, available - remaining).unwrap();
                let result = proof.into_workflow_terminal_shared(&c, key);
                if remaining == required {
                    assert_eq!(
                        result.unwrap(),
                        [command.clone(), run.clone(), plan.clone()]
                    );
                    operation.finish(&c, Ok(())).unwrap();
                } else {
                    assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
                    assert_eq!(operation.finish(&c, Ok(())), Err(Error("RESOURCE_LIMIT")));
                }
                if let Some(reader) = reader {
                    assert_eq!(reader["command"], command);
                }
            }
        }
        let mut one_row = profile(10000);
        one_row.query_rows = 1;
        let operation = Operation::begin(&c, &one_row, Instant::now()).unwrap();
        let older = memo_prepared(&c, key, || load().map(Some))
            .unwrap()
            .unwrap();
        memo_prepared(&c, "neighbor", || {
            Ok(Some(ReadValue::with_size_bound(Value::Null, 4)))
        })
        .unwrap();
        let newer = memo_prepared(&c, key, || load().map(Some))
            .unwrap()
            .unwrap();
        assert!(!std::ptr::eq(&*older, &*newer));
        older.into_workflow_terminal_shared(&c, key).unwrap();
        let retained = memo_prepared(&c, key, || {
            panic!("older handle must not release the replacement")
        })
        .unwrap()
        .unwrap();
        assert!(std::ptr::eq(&*newer, &*retained));
        operation.finish(&c, Ok(())).unwrap();

        let mut expiring = profile(10000);
        expiring.payload["limits"]["reader_lifetime_ms"] = "200".into();
        let operation = Operation::begin(&c, &expiring, Instant::now()).unwrap();
        let proof = load().unwrap();
        let reader = proof.clone();
        std::thread::sleep(Duration::from_millis(250));
        assert_eq!(
            proof.into_workflow_terminal_shared(&c, key),
            Err(Error("ARTIFACT_DEADLINE"))
        );
        assert_eq!(reader["command"], command);
        assert_eq!(
            operation.finish(&c, Ok(())),
            Err(Error("ARTIFACT_DEADLINE"))
        );
    }

    #[test]
    fn generic_workflow_ownership_returns_logical_members_not_physical_references() {
        let c = Connection::open_in_memory().unwrap();
        let p = profile(10000);
        let raw = object!({"construction":{"format":1},"state":"INTENDED"});
        let construction = object!({"definition":{"payload":"verified"},"state":"COMMITTED"});
        let logical = object!({"construction":construction,"state":"INTENDED"});
        let encoded = |value: &Value| identity::canonical(value, p.limits).unwrap().len();
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let proof = ReadValue::with_workflow(
            raw.clone(),
            encoded(&raw),
            ReadValue::with_size_bound(construction.clone(), encoded(&construction)),
            encoded(&logical),
            [0; 3],
        )
        .unwrap();
        let surviving = proof.clone();
        assert_eq!(proof.into_owned(&c).unwrap(), logical);
        assert_eq!(
            surviving.into_owned_releasing(&c, "not-cached").unwrap(),
            logical
        );
        operation.finish(&c, Ok(())).unwrap();
    }

    #[test]
    fn borrowed_cache_size_matches_canonical_limits_without_a_retained_byte_copy() {
        let c = Connection::open_in_memory().unwrap();
        let p = profile(10000);
        let values = [
            Value::Null,
            object!(false),
            object!(9007199254740991u64),
            object!([null, true, -17, "quotes\" controls\n and é 🚀"]),
            object!({"🚀":{"é":"λ"},"a":[0,1,2]}),
        ];
        for value in values {
            let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
            let state = active(&c).unwrap();
            let expected = identity::canonical(&value, p.limits).unwrap().len();
            assert_eq!(cache_size(&state, &value).unwrap(), expected);
            assert_eq!(admit_logical(&c, &value).unwrap(), expected);
            operation.finish(&c, Ok(())).unwrap();
        }
        let value = object!({"key":[1,2]});
        let bytes = identity::canonical(&value, p.limits).unwrap().len();
        for limits in [
            flow_model::Limits {
                bytes: bytes - 1,
                ..p.limits
            },
            flow_model::Limits {
                nodes: 3,
                ..p.limits
            },
            flow_model::Limits {
                depth: 1,
                ..p.limits
            },
        ] {
            let mut bounded = profile(10000);
            bounded.limits = limits;
            let operation = Operation::begin(&c, &bounded, Instant::now()).unwrap();
            assert_eq!(
                cache_size(&active(&c).unwrap(), &value),
                Err(Error("RESOURCE_LIMIT"))
            );
            assert_eq!(admit_logical(&c, &value), Err(Error("RESOURCE_LIMIT")));
            operation.finish(&c, Ok(())).unwrap();
        }
    }

    #[test]
    fn typed_space_retention_counts_both_forms_but_owned_json_charges_only_wire_bytes() {
        let c = Connection::open_in_memory().unwrap();
        let mut p = profile(10000);
        p.query_rows = 1;
        let record = flow_model::asset::AssetPayload::parse(
            "partition_space",
            &object!({"axes":["day"],"members":[{"day":{"tag":"int","decimal":"0"}}]}),
            p.limits,
        )
        .unwrap()
        .record(p.limits)
        .unwrap();
        let bytes = identity::canonical(&record, p.limits).unwrap().len();
        let load = || {
            step(&c, bytes * 4 + 256)?;
            ReadValue::with_partition_space(record.clone(), bytes, p.limits).map(Some)
        };
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let cold = memo_prepared(&c, "typed-space", load).unwrap().unwrap();
        assert_eq!(operation.state.cache.lock().unwrap().bytes, bytes * 2);
        let warm = memo_prepared(&c, "typed-space", || {
            panic!("completed content must be shared")
        })
        .unwrap()
        .unwrap();
        assert!(Arc::ptr_eq(
            &cold.partition_space().unwrap(),
            &warm.partition_space().unwrap()
        ));
        let before = remaining_work(&c);
        warm.reserve_owned(&c).unwrap();
        assert_eq!(before - remaining_work(&c), bytes);
        let before = remaining_work(&c);
        assert_eq!(warm.into_owned(&c).unwrap(), record);
        assert_eq!(before - remaining_work(&c), bytes + 1);
        memo_prepared(&c, "neighbor", || {
            Ok(Some(ReadValue::with_size_bound(Value::Bool(true), 4)))
        })
        .unwrap();
        assert_eq!(operation.state.cache.lock().unwrap().bytes, 4);
        let reloaded = memo_prepared(&c, "typed-space", load).unwrap().unwrap();
        assert!(!Arc::ptr_eq(
            &cold.partition_space().unwrap(),
            &reloaded.partition_space().unwrap()
        ));
        assert_eq!(operation.state.cache.lock().unwrap().bytes, bytes * 2);
        operation.finish(&c, Ok(())).unwrap();

        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let typed = memo_prepared(&c, "typed-space", load).unwrap().unwrap();
        assert_eq!(operation.state.cache.lock().unwrap().bytes, bytes * 2);
        let before = remaining_work(&c);
        assert_eq!(
            typed.into_owned_releasing(&c, "typed-space").unwrap(),
            record
        );
        assert_eq!(
            before - remaining_work(&c),
            ("typed-space".len() + 1) * 2 + 1
        );
        assert_eq!(operation.state.cache.lock().unwrap().bytes, 0);
        memo_prepared(&c, "typed-space", load).unwrap().unwrap();
        assert_eq!(operation.state.cache.lock().unwrap().bytes, bytes * 2);
        operation.finish(&c, Ok(())).unwrap();

        // Wire-size admission does not silently grant another retained copy.
        // A record fitting the wire cap can exceed the separate retention cap.
        let mut short = profile(10000);
        short.query_rows = 1;
        short.limits.bytes = bytes;
        let operation = Operation::begin(&c, &short, Instant::now()).unwrap();
        let uncached = memo_prepared(&c, "typed-space", || {
            step(&c, bytes * 4 + 256)?;
            ReadValue::with_partition_space(record.clone(), bytes, short.limits).map(Some)
        })
        .unwrap()
        .unwrap();
        assert!(uncached.partition_space().is_ok());
        assert_eq!(operation.state.cache.lock().unwrap().bytes, 0);
        assert!(operation.state.cache.lock().unwrap().values.is_empty());
        operation.finish(&c, Ok(())).unwrap();
    }

    #[test]
    fn compiled_calendar_retention_counts_typed_storage_and_evicts_without_lending_authority() {
        let c = Connection::open_in_memory().unwrap();
        let mut p = profile(10000);
        p.query_rows = 1;
        let mut raw = b"TZif\0".to_vec();
        raw.extend_from_slice(&[0; 15]);
        for count in [0u32, 0, 0, 0, 1, 2] {
            raw.extend_from_slice(&count.to_be_bytes());
        }
        raw.extend_from_slice(&0i32.to_be_bytes());
        raw.extend_from_slice(&[0, 0]);
        raw.extend_from_slice(b"X\0");
        let wire = object!({"axis":"hour"});
        let bytes = identity::canonical(&wire, p.limits).unwrap().len();
        let load = || {
            let calendar = flow_model::calendar::PinnedCalendar::from_tzif(
                &raw,
                0,
                86400,
                p.limits,
                &mut |n| step(&c, n),
            )?;
            ReadValue::with_calendar(wire.clone(), calendar).map(Some)
        };
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let cold = memo_prepared(&c, "time-derived", load).unwrap().unwrap();
        let retained = cold.calendar().unwrap().retained_bytes().unwrap();
        assert_eq!(
            operation.state.cache.lock().unwrap().bytes,
            bytes + retained
        );
        let warm = memo_prepared(&c, "time-derived", || panic!("reuse immutable derivation"))
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(
            &cold.calendar().unwrap(),
            &warm.calendar().unwrap()
        ));
        let before = remaining_work(&c);
        warm.reserve_owned(&c).unwrap();
        assert_eq!(before - remaining_work(&c), bytes);
        memo_prepared(&c, "neighbor", || {
            Ok(Some(ReadValue::with_size_bound(Value::Bool(true), 4)))
        })
        .unwrap();
        assert_eq!(operation.state.cache.lock().unwrap().bytes, 4);
        let reloaded = memo_prepared(&c, "time-derived", load).unwrap().unwrap();
        assert!(!Arc::ptr_eq(
            &cold.calendar().unwrap(),
            &reloaded.calendar().unwrap()
        ));
        assert_eq!(
            operation.state.cache.lock().unwrap().bytes,
            bytes + retained
        );
        operation.finish(&c, Ok(())).unwrap();
        let mut shared_profile = profile(10000);
        shared_profile.query_rows = 2;
        let operation = Operation::begin(&c, &shared_profile, Instant::now()).unwrap();
        let first = memo_prepared(&c, "calendar-computation", load)
            .unwrap()
            .unwrap();
        let shared = first.calendar().unwrap();
        let second = memo_prepared(&c, "another-binding", || {
            ReadValue::with_shared_calendar(wire.clone(), Arc::clone(&shared)).map(Some)
        })
        .unwrap()
        .unwrap();
        assert!(Arc::ptr_eq(
            &first.calendar().unwrap(),
            &second.calendar().unwrap()
        ));
        assert_eq!(
            operation.state.cache.lock().unwrap().bytes,
            2 * (bytes + retained)
        );
        // Eviction removes only that entry's accounted representation. An
        // extant reader still owns its calendar, without extending cache life.
        memo_prepared(&c, "neighbor", || {
            Ok(Some(ReadValue::with_size_bound(Value::Bool(true), 4)))
        })
        .unwrap();
        assert_eq!(
            operation.state.cache.lock().unwrap().bytes,
            bytes + retained + 4
        );
        assert!(Arc::ptr_eq(&shared, &first.calendar().unwrap()));
        operation.finish(&c, Ok(())).unwrap();
        // The JSON view can fit while its separate typed retention cannot.
        let mut short = profile(10000);
        short.query_rows = 1;
        short.limits.bytes = bytes;
        let operation = Operation::begin(&c, &short, Instant::now()).unwrap();
        let uncached = memo_prepared(&c, "time-derived", load).unwrap().unwrap();
        assert!(uncached.calendar().is_ok());
        assert!(operation.state.cache.lock().unwrap().values.is_empty());
        assert_eq!(operation.state.cache.lock().unwrap().bytes, 0);
        operation.finish(&c, Ok(())).unwrap();
        let hex = raw
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let record = flow_model::asset::AssetPayload::parse(
            "partition_time_axis",
            &object!({
            "space_revision_id":format!("partition_space:sha256:{}", "a".repeat(64)),
            "axis":"hour","tzif_hex":hex,"start_utc":"0","end_utc":"86400"}),
            p.limits,
        )
        .unwrap()
        .record(p.limits)
        .unwrap();
        let root_bytes = identity::canonical(&record, p.limits).unwrap().len();
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let cold = memo_prepared(&c, "time-root", || {
            step(&c, root_bytes * 4 + 256)?;
            ReadValue::with_time_axis(record.clone(), root_bytes, p.limits).map(Some)
        })
        .unwrap()
        .unwrap();
        let warm = memo_prepared(&c, "time-root", || panic!("retain validated syntax"))
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(
            &cold.time_axis().unwrap(),
            &warm.time_axis().unwrap()
        ));
        assert_eq!(operation.state.cache.lock().unwrap().bytes, root_bytes * 2);
        let before = remaining_work(&c);
        warm.reserve_owned(&c).unwrap();
        assert_eq!(before - remaining_work(&c), root_bytes);
        operation.finish(&c, Ok(())).unwrap();
        let space_record = flow_model::asset::AssetPayload::parse(
            "partition_space",
            &object!({"axes":["hour"],"members":[{"hour":{"tag":"int","decimal":"0"}}]}),
            p.limits,
        )
        .unwrap()
        .record(p.limits)
        .unwrap();
        let space =
            flow_model::partition::PinnedSpace::from_record(&space_record, p.limits).unwrap();
        let mut payload = record["payload"].clone();
        payload["space_revision_id"] = object!(space.id());
        let record =
            flow_model::asset::AssetPayload::parse("partition_time_axis", &payload, p.limits)
                .unwrap()
                .record(p.limits)
                .unwrap();
        let axis =
            flow_model::partition::time::ValidatedTimeAxis::from_record(&record, p.limits).unwrap();
        let fields = axis.fields();
        let calendar = fields.compile(&space, p.limits, &mut |_| Ok(())).unwrap();
        let pin = flow_model::partition::time::InvocationTimePin::from_calendar(
            record["record_id"].as_str().unwrap(),
            &space,
            "hour",
            &calendar,
            p.limits,
            &mut |_| Ok(()),
        )
        .unwrap();
        let pin_bytes = pin.retained_bytes().unwrap();
        let wire = pin.value(p.limits, &mut |_| Ok(())).unwrap();
        let wire_bytes = identity::canonical(&wire, p.limits).unwrap().len();
        let calendar_bytes = calendar.retained_bytes().unwrap();
        let expected_pin = pin.clone();
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let cold = memo_prepared(&c, "typed-pin", || {
            Ok(Some(
                ReadValue::with_calendar(wire, calendar)?.with_invocation_pin(pin)?,
            ))
        })
        .unwrap()
        .unwrap();
        let warm = memo_prepared(&c, "typed-pin", || panic!("retained validated pin"))
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(
            cold.invocation_pin.as_ref().unwrap(),
            warm.invocation_pin.as_ref().unwrap()
        ));
        assert_eq!(
            operation.state.cache.lock().unwrap().bytes,
            wire_bytes + calendar_bytes + pin_bytes
        );
        let before = remaining_work(&c);
        let shared = warm.shared_invocation_pin(&c).unwrap();
        assert_eq!(*shared, expected_pin);
        assert!(Arc::ptr_eq(&shared, cold.invocation_pin.as_ref().unwrap()));
        assert_eq!(before - remaining_work(&c), 1);
        let before = remaining_work(&c);
        assert_eq!(
            warm.invocation_pin_fields(&c).unwrap().horizon().unwrap(),
            (0, 86400)
        );
        assert_eq!(before - remaining_work(&c), 1);
        memo_prepared(&c, "evict-pin", || {
            Ok(Some(ReadValue::with_size_bound(Value::Bool(true), 4)))
        })
        .unwrap();
        assert_eq!(operation.state.cache.lock().unwrap().bytes, 4);
        operation.finish(&c, Ok(())).unwrap();
    }

    #[test]
    fn shared_proofs_do_not_copy_payloads_but_owned_materialization_is_precharged() {
        let c = Connection::open_in_memory().unwrap();
        let p = profile(1000);
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let original = memo_shared(&c, "large", || Ok(Some(object!({"data":"x".repeat(600)}))))
            .unwrap()
            .unwrap();
        let before = remaining_work(&c);
        for _ in 0..100 {
            let shared = memo_shared(&c, "large", || panic!("must use completed proof"))
                .unwrap()
                .unwrap();
            assert!(Arc::ptr_eq(&shared.value, &original.value));
        }
        assert_eq!(before - remaining_work(&c), 100);
        assert_eq!(original.into_owned(&c), Err(Error("RESOURCE_LIMIT")));
        assert_eq!(operation.finish(&c, Ok(())), Err(Error("RESOURCE_LIMIT")));
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let value = memo_shared(&c, "fresh", || Ok(Some(object!({"data":"small"}))))
            .unwrap()
            .unwrap();
        let encoded = value.bytes.unwrap();
        let before = remaining_work(&c);
        assert_eq!(value.into_owned(&c).unwrap(), object!({"data":"small"}));
        assert_eq!(before - remaining_work(&c), encoded + 1);
        operation.finish(&c, Ok(())).unwrap();
    }

    #[test]
    fn optional_response_size_failure_preserves_native_proof_but_not_pool_admission() {
        let c = Connection::open_in_memory().unwrap();
        let mut p = profile(2000);
        p.limits.bytes = 1;
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let value = memo_shared(&c, "native-proof", || Ok(Some(object!({"valid":true}))))
            .unwrap()
            .unwrap();
        assert_eq!(value["valid"], true);
        assert!(value.bytes.is_none());
        operation.finish(&c, Ok(())).unwrap();

        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let _value = memo_shared(&c, "native-proof", || Ok(Some(object!({"valid":true}))))
            .unwrap()
            .unwrap();
        assert_eq!(
            observation_budget(&c, &p).err().unwrap().0,
            "RESOURCE_LIMIT"
        );
        assert_eq!(
            operation.finish(&c, Ok(())).unwrap_err().0,
            "RESOURCE_LIMIT"
        );
    }

    #[test]
    fn unsized_pending_and_evicted_handles_keep_data_but_not_operation_authority() {
        let c = Connection::open_in_memory().unwrap();
        let outside = memo_shared(&c, "outside", || {
            Ok(Some(object!({"data":"x".repeat(100)})))
        })
        .unwrap()
        .unwrap();
        assert!(outside.bytes.is_none());
        let retained = outside.clone();
        let p = profile(2000);
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let before = remaining_work(&c);
        assert_eq!(outside.into_owned(&c).unwrap(), *retained);
        assert!(before - remaining_work(&c) > 200);
        let pending = memo_shared(&c, "pending", || Ok(Some(object!({"state":"INTENDED"}))))
            .unwrap()
            .unwrap();
        assert!(pending.bytes.is_none());
        assert_eq!(
            pending.into_owned(&c).unwrap(),
            object!({"state":"INTENDED"})
        );
        operation.state.stopped.store(2, Ordering::Relaxed);
        assert_eq!(retained.into_owned(&c), Err(Error("ARTIFACT_DEADLINE")));
        assert_eq!(
            operation.finish(&c, Ok(())),
            Err(Error("ARTIFACT_DEADLINE"))
        );
        let mut p = profile(2000);
        p.query_rows = 1;
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let evicted = memo_shared(&c, "old", || Ok(Some(object!({"data":"old"}))))
            .unwrap()
            .unwrap();
        memo_shared(&c, "new", || Ok(Some(object!({"data":"new"})))).unwrap();
        assert!(
            !active(&c)
                .unwrap()
                .cache
                .lock()
                .unwrap()
                .values
                .contains_key("old")
        );
        assert_eq!(evicted.into_owned(&c).unwrap(), object!({"data":"old"}));
        operation.finish(&c, Ok(())).unwrap();
    }

    #[test]
    fn proof_cache_is_operation_and_context_scoped_not_an_implicit_reuse_authority() {
        let c = Connection::open_in_memory().unwrap();
        let p = profile(1000);
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        assert_eq!(
            memo(&c, "context:cut1", || Ok(Some(object!({"data":1})))).unwrap(),
            Some(object!({"data":1}))
        );
        assert_eq!(
            memo(&c, "context:cut1", || panic!(
                "validated immutable proof should be shared"
            ))
            .unwrap(),
            Some(object!({"data":1}))
        );
        assert_eq!(
            memo(&c, "context:cut2", || Ok(Some(object!({"data":2})))).unwrap(),
            Some(object!({"data":2}))
        );
        assert_eq!(operation.finish(&c, Ok(())), Ok(()));
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        assert_eq!(
            memo(&c, "context:cut1", || Ok(Some(object!({"data":3})))).unwrap(),
            Some(object!({"data":3}))
        );
        assert_eq!(operation.finish(&c, Ok(())), Ok(()));
    }

    #[test]
    fn commit_handoff_cannot_report_a_late_budget_refusal_after_durable_mutation() {
        for remaining in 0..12 {
            let mut c = Connection::open_in_memory().unwrap();
            c.execute_batch("CREATE TABLE committed(value INTEGER)")
                .unwrap();
            let p = profile(1000);
            let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
            let tx = c.transaction().unwrap();
            tx.execute("INSERT INTO committed VALUES(1)", []).unwrap();
            operation
                .state
                .remaining
                .store(remaining, Ordering::Relaxed);
            commit_handoff(&tx).unwrap();
            let result = tx.commit().map_err(db_error);
            assert_eq!(
                operation.finish(&c, result),
                Ok(()),
                "remaining={remaining}"
            );
            assert_eq!(
                c.query_row("SELECT count(*) FROM committed", [], |row| row
                    .get::<_, i64>(0))
                    .unwrap(),
                1
            );
        }
    }

    #[test]
    fn expiry_after_successful_commit_preserves_the_committed_outcome() {
        let mut c = Connection::open_in_memory().unwrap();
        c.execute_batch("CREATE TABLE committed(value INTEGER)")
            .unwrap();
        let mut p = profile(1000);
        p.payload["limits"]["reader_lifetime_ms"] = "200".into();
        let operation = Operation::begin(&c, &p, Instant::now()).unwrap();
        let tx = c.transaction().unwrap();
        tx.execute("INSERT INTO committed VALUES(1)", []).unwrap();
        commit_handoff(&tx).unwrap();
        tx.commit().unwrap();
        std::thread::sleep(Duration::from_millis(250));
        assert_eq!(
            operation.finish(&c, Ok("durable receipt")),
            Ok("durable receipt")
        );
        assert_eq!(
            c.query_row("SELECT count(*) FROM committed", [], |row| row
                .get::<_, i64>(0))
                .unwrap(),
            1
        );
    }

    #[test]
    fn registered_record_cache_cannot_override_an_older_cut_or_different_owner() {
        let p = profile(100000);
        let path = std::env::current_dir()
            .unwrap()
            .join(format!("read-cache-test-{}", event_id("command").unwrap()));
        initialize(&path, "command:r128:00000000000000000000000000000021", &p).unwrap();
        {
            let mut store = Store::open(&path, &p).unwrap();
            let owner = store.stamp();
            let record = flow_model::asset::AssetPayload::Key(
                flow_model::asset::AssetKey::new("data", &["orders".to_owned()], p.limits).unwrap(),
            )
            .record(p.limits)
            .unwrap();
            let receipt = store
                .register_asset_record(
                    &owner,
                    "command:r128:00000000000000000000000000000022",
                    &record,
                )
                .unwrap();
            let cut = receipt["committed_sequence"]
                .as_str()
                .unwrap()
                .parse::<i64>()
                .unwrap();
            let id = record["record_id"].as_str().unwrap();
            let operation = Operation::begin(&store.connection, &p, Instant::now()).unwrap();
            let read = |owner: &OwnerStamp, cut| {
                context_records::read(
                    &store.connection,
                    &p,
                    owner,
                    cut,
                    id,
                    context_records::Kind::Asset("asset_key"),
                )
            };
            assert_eq!(read(&owner, cut).unwrap(), record);
            assert_eq!(read(&owner, cut - 1), Err(Error("CONTEXT_NOT_AT_CUT")));
            let other = OwnerStamp {
                incarnation: owner.incarnation.clone(),
                generation: owner.generation - 1,
            };
            assert!(read(&other, cut).is_err());
            let other = OwnerStamp {
                incarnation: "incarnation:r128:ffffffffffffffffffffffffffffffff".to_owned(),
                generation: owner.generation,
            };
            assert!(read(&other, cut).is_err());
            assert_eq!(read(&owner, cut).unwrap(), record);
            operation.finish(&store.connection, Ok(())).unwrap();
        }
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn genuine_registered_proofs_survive_pressure_reload_and_reject_first_invalid_after_cap() {
        registered_proof_pressure(None);
    }

    #[test]
    fn original_profile_pressure_refusal_is_translated_at_operation_boundary() {
        registered_proof_pressure(Some(100_000));
    }

    #[test]
    #[ignore = "injected outer work for reached cache oracles, not candidate/profile qualification"]
    fn diagnose_registered_proof_pressure_after_cold_asset_admission() {
        registered_proof_pressure(Some(200_000));
    }

    fn registered_proof_pressure(diagnostic_work: Option<usize>) {
        use std::os::unix::fs::PermissionsExt;

        let p = if diagnostic_work.is_none() {
            flow_model::profile::parse(
                include_bytes!("../../../profiles/candidates/builder-linux-dx008.json"),
                true,
            )
            .unwrap()
        } else {
            profile(100000)
        };
        let diagnostic_meter = diagnostic_work.map(profile);
        let outer = diagnostic_meter.as_ref().unwrap_or(&p);
        assert_eq!(outer.profile_id, p.profile_id);
        assert_eq!(outer.query_rows, p.query_rows);
        assert_eq!(
            (
                outer.limits.bytes,
                outer.limits.nodes,
                outer.limits.depth,
                outer.limits.integer_digits
            ),
            (
                p.limits.bytes,
                p.limits.nodes,
                p.limits.depth,
                p.limits.integer_digits
            )
        );
        assert_eq!(p.query_rows, 128);
        let diagnostic_directory = diagnostic_work.map(|_| {
            let directory = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("../../target")
                .canonicalize()
                .unwrap()
                .join(format!(
                    "proof-pressure-diagnostic-{}",
                    event_id("command").unwrap()
                ));
            std::fs::create_dir(&directory).unwrap();
            std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700)).unwrap();
            eprintln!(
                "proof_pressure_diagnostic_directory={}",
                directory.display()
            );
            directory
        });
        let path = diagnostic_directory
            .as_ref()
            .map(|out| out.join("workspace"))
            .unwrap_or_else(|| {
                std::env::current_dir().unwrap().join(format!(
                    "genuine-proof-pressure-{}",
                    event_id("command").unwrap()
                ))
            });
        initialize(&path, "command:r128:0000000000000000000000000000d001", &p).unwrap();
        {
            let mut store = Store::open(&path, &p).unwrap();
            let owner = store.stamp();
            let mut records = Vec::new();
            let mut first_cut = 0;
            for index in 0..131 {
                let record = flow_model::asset::AssetPayload::Key(
                    flow_model::asset::AssetKey::new(
                        "pressure",
                        &[format!("key{index:04}")],
                        p.limits,
                    )
                    .unwrap(),
                )
                .record(p.limits)
                .unwrap();
                let receipt = store
                    .register_asset_record(
                        &owner,
                        &format!("command:r128:{:032x}", 0xd100 + index),
                        &record,
                    )
                    .unwrap();
                if index == 0 {
                    first_cut = receipt["committed_sequence"]
                        .as_str()
                        .unwrap()
                        .parse::<i64>()
                        .unwrap();
                }
                records.push(record);
            }
            let cut = state(&store.connection).unwrap()["last_sequence"]
                .as_str()
                .unwrap()
                .parse::<i64>()
                .unwrap();
            let before = state(&store.connection).unwrap();
            if let Some(out) = &diagnostic_directory {
                store
                    .connection
                    .backup(rusqlite::MAIN_DB, out.join("input-metadata.sqlite"), None)
                    .unwrap();
            }
            let read = |index: usize, at: i64, stamp: &OwnerStamp| {
                context_records::read(
                    &store.connection,
                    &p,
                    stamp,
                    at,
                    records[index]["record_id"].as_str().unwrap(),
                    context_records::Kind::Asset("asset_key"),
                )
            };
            let writes = store.connection.total_changes();
            let operation = Operation::begin(&store.connection, outer, Instant::now()).unwrap();
            let initial = remaining_work(&store.connection);
            let original = read(0, cut, &owner).unwrap();
            for (index, record) in records.iter().enumerate().take(130).skip(1) {
                let result = read(index, cut, &owner);
                if result.is_err() {
                    eprintln!(
                        "proof_pressure_refusal_measurement {}",
                        object!({
                            "scope":"RETAINED_BUDGET_REFUSAL_ATTRIBUTION_NOT_CAP_ORACLE",
                            "failed_record_index":index,
                            "raw_error":result.as_ref().err().map(|error| error.0),
                            "latched_error":operation.state.failure().map(|error| error.0),
                            "remaining_work":remaining_work(&store.connection)
                        })
                    );
                    if diagnostic_work == Some(100_000) {
                        // SQLite can surface its interrupted progress callback
                        // as STORAGE_IO internally. The owning operation must
                        // return its latched RESOURCE_LIMIT, never that raw
                        // implementation error at the completed call boundary.
                        assert_eq!(operation.state.failure(), Some(Error("RESOURCE_LIMIT")));
                        assert_eq!(
                            operation.finish(&store.connection, result.map(|_| ())),
                            Err(Error("RESOURCE_LIMIT"))
                        );
                        assert_eq!(store.connection.total_changes(), writes);
                        return;
                    }
                }
                assert_eq!(result.unwrap(), *record);
            }
            assert_ne!(
                diagnostic_work,
                Some(100_000),
                "original refusal gate not reached"
            );
            let loading_work = initial - remaining_work(&store.connection);
            {
                let cache = operation.state.cache.lock().unwrap();
                assert_eq!(cache.values.len(), 128);
                assert!(cache.bytes <= operation.state.cache_bytes);
                assert!(
                    !cache
                        .values
                        .keys()
                        .any(|key| key.ends_with(records[0]["record_id"].as_str().unwrap()))
                );
            }
            let reloaded = read(0, cut, &owner).unwrap();
            let reload_work = initial - remaining_work(&store.connection) - loading_work;
            assert_eq!(reloaded, records[0]);
            assert!(!Arc::ptr_eq(&original.value, &reloaded.value));
            assert_eq!(
                read(0, first_cut - 1, &owner),
                Err(Error("CONTEXT_NOT_AT_CUT"))
            );
            let wrong = OwnerStamp {
                incarnation: owner.incarnation.clone(),
                generation: owner.generation - 1,
            };
            assert!(read(0, cut, &wrong).is_err());
            let wrong = OwnerStamp {
                incarnation: "incarnation:r128:ffffffffffffffffffffffffffffffff".into(),
                generation: owner.generation,
            };
            assert!(read(0, cut, &wrong).is_err());
            let first_total_work = initial - remaining_work(&store.connection);
            operation.finish(&store.connection, Ok(())).unwrap();
            assert!(active(&store.connection).is_none());
            assert_eq!(state(&store.connection).unwrap(), before);
            assert_eq!(store.connection.total_changes(), writes);
            // Corrupt before the fresh operation, never mutate a purportedly
            // immutable cached record mid-operation. It is first read after cap.
            store
                .connection
                .execute(
                    "UPDATE records SET body_digest=?2 WHERE record_id=?1",
                    params![
                        records[130]["record_id"].as_str(),
                        format!("sha256:{}", "0".repeat(64))
                    ],
                )
                .unwrap();
            let writes = store.connection.total_changes();
            let operation = Operation::begin(&store.connection, outer, Instant::now()).unwrap();
            let initial = remaining_work(&store.connection);
            for index in 0..130 {
                read(index, cut, &owner).unwrap();
            }
            assert_eq!(operation.state.cache.lock().unwrap().values.len(), 128);
            assert_eq!(read(130, cut, &owner), Err(Error("CORRUPT_STORE")));
            let corrupt_phase_work = initial - remaining_work(&store.connection);
            operation.finish(&store.connection, Ok(())).unwrap();
            assert_eq!(state(&store.connection).unwrap(), before);
            assert_eq!(store.connection.total_changes(), writes);
            eprintln!(
                "genuine_proof_pressure unique_valid=130 cap=128 evicted_reload=true invalid_first_after_cap=true fresh_scope=true cut_owner_incarnation_refuse=true"
            );
            if let Some(out) = &diagnostic_directory {
                let raw = canonical(&records[130]["payload"], &p).unwrap();
                store
                    .connection
                    .execute(
                        "UPDATE records SET body_digest=?2 WHERE record_id=?1",
                        params![
                            records[130]["record_id"].as_str(),
                            identity::blob_digest(&raw)
                        ],
                    )
                    .unwrap();
                let operation = Operation::begin(&store.connection, &p, Instant::now()).unwrap();
                assert_eq!(read(130, cut, &owner).unwrap(), records[130]);
                operation.finish(&store.connection, Ok(())).unwrap();
                let measurement = object!({
                    "scope":"EXPLORATORY_OUTER_WORK_NOT_PROFILE_OR_CAPACITY_QUALIFICATION",
                    "original_work":p.limit("parser_work").unwrap(),"injected_work":diagnostic_work,
                    "query_rows":p.query_rows,"document_bytes":p.limits.bytes,"document_nodes":p.limits.nodes,
                    "loading_130_work":loading_work,"evicted_reload_work":reload_work,
                    "first_phase_total_work":first_total_work,"corrupt_after_cap_phase_work":corrupt_phase_work,
                    "cache_cap_asserted":true,"evicted_reload_asserted":true,
                    "first_invalid_after_cap_asserted":true,"repair_reread_asserted":true,
                    "input_backup_sha256":identity::blob_digest(&std::fs::read(out.join("input-metadata.sqlite")).unwrap()),
                    "limitations":["original100k control remains failing; this is not availability restoration",
                        "cache wire limits and one surviving handle do not qualify heap/concurrent memory",
                        "SQL change counts and header checks are not whole-database/filesystem equivalence"]
                });
                std::fs::write(
                    out.join("measurements.json"),
                    serde_json::to_vec_pretty(&measurement).unwrap(),
                )
                .unwrap();
                eprintln!("proof_pressure_diagnostic_measurement {measurement}");
            }
        }
        if diagnostic_work.is_none() {
            std::fs::remove_dir_all(path).unwrap();
        }
    }
}
#[cfg(test)]
#[path = "routing_memo_independent_tests.rs"]
mod routing_memo_independent_tests;
