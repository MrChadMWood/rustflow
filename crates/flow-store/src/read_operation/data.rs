use super::*;

/// One immutable wire tree with its content-derived data. No operation, owner,
/// cut, root or transaction witness lives in a memo entry.
#[derive(Clone, Debug)]
pub(super) struct ReadData {
    pub(super) value: Arc<Value>,
    pub(super) bytes: Option<usize>,
    pub(super) sidecar: Sidecar,
    pub(super) extra_retained_bytes: usize,
}

/// The attachment describes the wire tree's kind. Only the calendar and
/// allocation kinds have a second, optional content-derived representation.
#[derive(Clone, Debug)]
pub(super) enum Sidecar {
    Plain,
    PartitionSpace(Arc<flow_model::partition::PinnedSpace>),
    TimeAxis(Arc<flow_model::partition::time::ValidatedTimeAxis>),
    Calendar {
        calendar: Arc<flow_model::calendar::PinnedCalendar>,
        pin: Option<Arc<flow_model::partition::time::InvocationTimePin>>,
    },
    AssetPayload(Arc<flow_model::asset::AssetPayload>),
    TaskAssignments(Arc<flow_model::workflow::partitions::TaskPartitionAssignments>),
    Workflow(Arc<WorkflowMembers>),
    LogicalShape(LogicalShape),
    SourceCommandBytes(usize),
    FamilyEncoding(Arc<expansion_families::FamilyEncoding>),
    Allocation {
        encoding: Arc<expansion_children::AllocationEncoding>,
        slot: Option<Arc<expansion_children::AllocationSlotEncoding>>,
    },
}

impl ReadData {
    pub(super) fn for_memo(&self) -> Self {
        // The ordinary memo has never carried the slot encoding. Keep the
        // original (conservative) retention charge even when it is omitted.
        let sidecar = match &self.sidecar {
            Sidecar::Allocation { encoding, .. } => Sidecar::Allocation {
                encoding: Arc::clone(encoding),
                slot: None,
            },
            other => other.clone(),
        };
        Self {
            value: Arc::clone(&self.value),
            bytes: self.bytes,
            sidecar,
            extra_retained_bytes: self.extra_retained_bytes,
        }
    }
}

pub(super) struct CachedRead {
    pub(super) data: ReadData,
    pub(super) retained_bytes: usize,
    pub(super) used: usize,
}
