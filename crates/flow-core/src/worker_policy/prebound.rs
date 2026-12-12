//! Shared snapshot validation for native prebound placement. Backends supply
//! authoritative registrations, invocation pins and snapshot ordering.

use super::*;
use flow_model::native_task::{Rejection, valid_digest, valid_key};

const MAX_SNAPSHOT_BYTES: usize = 256 * 1024;
const MAX_BINDING_BYTES: usize = 8192;
const MAX_TASKS: usize = 256;
const MAX_GROUPS: usize = 64;
const MAX_WORKERS: usize = 32;
const MAX_FACTS: usize = 32;

/// Placement metadata from the trusted submitter. The executable digest is
/// separately pinned by the invocation, not by policy.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TaskPlacement {
    pub task: String,
    pub capabilities: BTreeSet<String>,
}

/// Complete deployment-controlled view. A missing incarnation is not approved
/// to claim under this revision, even if it has a worker row.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct PolicySnapshot {
    pub tasks: BTreeSet<String>,
    pub groups: BTreeMap<String, TaskGroup>,
    pub task_routes: BTreeMap<String, Route>,
    pub group_routes: Vec<(GroupSelector, Route)>,
    pub require_explicit_routes: bool,
    pub workers: BTreeMap<String, WorkerFacts>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PlacementDenial {
    UnboundInvocation,
    WorkerNotAccepted,
    Incompatible(Vec<Ineligible>),
}

#[derive(Debug)]
pub enum PlacementCheckError {
    Denied(PlacementDenial),
    InvalidStoredFacts,
}

fn require(ok: bool) -> Result<(), Rejection> {
    ok.then_some(()).ok_or(Rejection::Invalid)
}

fn labels(values: &BTreeSet<String>, max: usize) -> bool {
    values.len() <= max && values.iter().all(|value| valid_key(value))
}

impl TaskPlacement {
    fn valid(&self) -> bool {
        valid_key(&self.task) && labels(&self.capabilities, MAX_FACTS)
    }

    pub fn encode_for_submit(&self) -> Result<Vec<u8>, Rejection> {
        require(self.valid())?;
        serde_json::to_vec(self).map_err(|_| Rejection::Invalid)
    }
}

impl PolicySnapshot {
    /// Decode a canonical, bounded snapshot written at policy activation.
    pub fn decode_retained(bytes: &[u8]) -> Result<Self, PlacementCheckError> {
        use PlacementCheckError::InvalidStoredFacts;
        if bytes.len() > MAX_SNAPSHOT_BYTES {
            return Err(InvalidStoredFacts);
        }
        let snapshot: Self = serde_json::from_slice(bytes).map_err(|_| InvalidStoredFacts)?;
        if snapshot
            .encode_for_activation()
            .map_err(|_| InvalidStoredFacts)?
            != bytes
        {
            return Err(InvalidStoredFacts);
        }
        Ok(snapshot)
    }

    /// Compile task groups and routes for advisory eligibility checks. Use
    /// `encode_for_activation` to additionally validate selectors and slot uniqueness.
    pub fn compile(&self) -> Result<HardPolicy, Rejection> {
        let valid_route = |route: &Route| {
            [&route.slots, &route.pools, &route.queues]
                .into_iter()
                .flatten()
                .all(|set| labels(set, MAX_FACTS))
        };
        require(
            labels(&self.tasks, MAX_TASKS)
                && self.groups.len() <= MAX_GROUPS
                && self.groups.iter().all(|(name, group)| {
                    valid_key(name)
                        && labels(&group.tasks, MAX_TASKS)
                        && labels(&group.children, MAX_GROUPS)
                })
                && self.task_routes.len() <= MAX_TASKS
                && self
                    .task_routes
                    .iter()
                    .all(|(task, route)| valid_key(task) && valid_route(route))
                && self.group_routes.len() <= MAX_GROUPS * 2
                && self
                    .group_routes
                    .iter()
                    .all(|(group, route)| valid_key(&group.name) && valid_route(route))
                && self.workers.len() <= MAX_WORKERS
                && self.workers.iter().all(|(incarnation, worker)| {
                    valid_key(incarnation)
                        && valid_key(&worker.slot)
                        && labels(&worker.pools, MAX_FACTS)
                        && labels(&worker.queues, MAX_FACTS)
                        && labels(&worker.capabilities, MAX_FACTS)
                        && worker.supported.len() <= MAX_TASKS
                        && worker.supported.iter().all(|definition| {
                            valid_key(&definition.task) && valid_digest(&definition.revision)
                        })
                        && worker
                            .allow
                            .iter()
                            .chain([&worker.exclude])
                            .all(|selector| {
                                labels(&selector.tasks, MAX_TASKS)
                                    && selector.groups.len() <= MAX_GROUPS * 2
                                    && selector.groups.iter().all(|group| valid_key(&group.name))
                            })
                }),
        )?;
        let by_group: BTreeMap<_, _> = self.group_routes.iter().cloned().collect();
        require(by_group.len() == self.group_routes.len())?;
        let groups = TaskGroups::new(self.tasks.clone(), self.groups.clone())
            .map_err(|_| Rejection::Invalid)?;
        HardPolicy::compile(
            groups,
            Routes {
                by_task: self.task_routes.clone(),
                by_group,
                require_explicit: self.require_explicit_routes,
            },
        )
        .map_err(|_| Rejection::Invalid)
    }

    /// Validate a full proposed snapshot before taking write locks. The backend
    /// must still verify each referenced worker against current registration.
    pub fn encode_for_activation(&self) -> Result<Vec<u8>, Rejection> {
        let policy = self.compile()?;
        let mut slots = BTreeSet::new();
        for worker in self.workers.values() {
            require(slots.insert(&worker.slot))?;
            policy.for_worker(worker).map_err(|_| Rejection::Invalid)?;
        }
        let bytes = serde_json::to_vec(self).map_err(|_| Rejection::Invalid)?;
        require(bytes.len() <= MAX_SNAPSHOT_BYTES)?;
        Ok(bytes)
    }
}

/// Shared hard predicate over one accepted snapshot and the persisted claim
/// facts. Backends arbitrate which snapshot is current and fence the claimant.
pub fn check_accepted(
    snapshot: &[u8],
    placement: Option<&[u8]>,
    definition: &str,
    incarnation: &str,
    slot: &str,
) -> Result<(), PlacementCheckError> {
    use PlacementCheckError::{Denied, InvalidStoredFacts};
    if snapshot.len() > MAX_SNAPSHOT_BYTES || !valid_digest(definition) {
        return Err(InvalidStoredFacts);
    }
    let snapshot: PolicySnapshot =
        serde_json::from_slice(snapshot).map_err(|_| InvalidStoredFacts)?;
    let worker = snapshot
        .workers
        .get(incarnation)
        .ok_or(Denied(PlacementDenial::WorkerNotAccepted))?;
    if worker.slot != slot {
        return Err(InvalidStoredFacts);
    }
    let placement = placement.ok_or(Denied(PlacementDenial::UnboundInvocation))?;
    if placement.len() > MAX_BINDING_BYTES {
        return Err(InvalidStoredFacts);
    }
    let placement: TaskPlacement =
        serde_json::from_slice(placement).map_err(|_| InvalidStoredFacts)?;
    if !placement.valid() {
        return Err(InvalidStoredFacts);
    }
    let policy = snapshot.compile().map_err(|_| InvalidStoredFacts)?;
    let reasons = policy
        .for_worker(worker)
        .map_err(|_| InvalidStoredFacts)?
        .reasons(&TaskRequirements {
            definition: DefinitionRevision {
                task: placement.task,
                revision: definition.to_owned(),
            },
            capabilities: placement.capabilities,
        });
    if !reasons.is_empty() {
        return Err(Denied(PlacementDenial::Incompatible(reasons)));
    }
    Ok(())
}
