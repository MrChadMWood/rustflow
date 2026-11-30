//! Trusted planner binding for one non-TIME, single-dynamic-axis asset output.
use crate::native_worker::{GatedOncePlan, GatedOncePlanning};
use flow_core::partition::stable_write::bind_partition_write;
use flow_model::{
    Error, Limits,
    identity::blob_digest,
    native_task::{Invocation, LossPolicy, TRIGGER_RUN_PREFIX, canonical_predecessors},
    partition::{PartitionSelection, PinnedSpace, membership::PinnedMembership},
    protected_admission::{MAX_WRITE_SCOPES, StableKey, WriteScope, WriteSet},
};

const INVALID: Error = Error("INVALID_PARTITIONED_ONCE_PLAN");

/// The caller authenticates the asset, its membership lineage anchor, and
/// the output's non-TIME space binding. `invocation.inputs` is the digest of
/// the other already-pinned inputs, before binding this exact selection.
pub struct PartitionedOnceRequest<'a> {
    pub namespace: &'a StableKey,
    pub asset: &'a StableKey,
    pub trusted: &'a PinnedMembership,
    pub current: &'a PinnedMembership,
    pub space: &'a PinnedSpace,
    pub selection: &'a PartitionSelection,
    pub invocation: Invocation,
    pub predecessors: &'a [String],
    pub resources: &'a [StableKey],
}

/// Immutable trusted plan. The versioned selection is provenance, while the
/// independently stable partition scope is used for exclusion and guards.
pub struct PartitionedOncePlan {
    invocation: Invocation,
    predecessors: Vec<String>,
    writes: WriteSet,
    selection: PartitionSelection,
}

impl PartitionedOnceRequest<'_> {
    pub fn bind(
        self,
        limits: Limits,
        remaining_work: &mut usize,
    ) -> Result<PartitionedOncePlan, Error> {
        if !self.invocation.is_valid()
            || self.invocation.loss_policy != LossPolicy::Hold
            || self.invocation.id.run.starts_with(TRIGGER_RUN_PREFIX)
            || self.resources.len() >= MAX_WRITE_SCOPES
        {
            return Err(INVALID);
        }
        let predecessors =
            canonical_predecessors(&self.invocation.id, self.predecessors).ok_or(INVALID)?;
        let scope = bind_partition_write(
            self.asset,
            self.trusted,
            self.current,
            self.space,
            self.selection,
            limits,
            remaining_work,
        )?;
        let mut invocation = self.invocation;
        // All text fields are validated keys or content IDs, with no NULs.
        // The binder rejects TIME selections; space ID and index are exact.
        let pin = format!(
            "rustflow/partitioned-once-inputs/v1\0{}\0{}\0{}\0{}\0{}",
            self.namespace.as_str(),
            self.asset.as_str(),
            invocation.inputs,
            self.selection.space_revision_id(),
            self.selection.member_index(),
        );
        let work = pin.len() + 128 * (self.resources.len() + predecessors.len());
        *remaining_work = remaining_work
            .checked_sub(work)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        invocation.inputs = blob_digest(pin.as_bytes());
        let mut scopes = Vec::with_capacity(self.resources.len() + 1);
        scopes.push(scope);
        scopes.extend(self.resources.iter().cloned().map(WriteScope::Resource));
        Ok(PartitionedOncePlan {
            invocation,
            predecessors,
            writes: WriteSet::new(self.namespace.clone(), &scopes)?,
            selection: self.selection.clone(),
        })
    }
}

impl PartitionedOncePlan {
    pub fn invocation(&self) -> &Invocation {
        &self.invocation
    }
    pub fn writes(&self) -> &WriteSet {
        &self.writes
    }
    pub fn selection(&self) -> &PartitionSelection {
        &self.selection
    }

    pub fn submit<S: GatedOncePlanning>(&self, store: &mut S) -> Result<(), S::Error> {
        store.submit_planned_gated_once(&self.invocation, &self.predecessors, &self.writes)
    }

    /// Rebind the trusted request on restart, then check the original pins.
    /// Never infer the expected selection from a readiness page.
    pub fn recover<S: GatedOncePlanning>(
        &self,
        store: &S,
    ) -> Result<Option<GatedOncePlan>, S::Error> {
        GatedOncePlan::recover(store, &self.invocation, &self.predecessors, &self.writes)
    }
}
