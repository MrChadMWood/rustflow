//! Shared snapshot validation for native prebound placement. Backends supply
//! authoritative registrations, invocation pins and snapshot ordering.

use super::*;
use flow_model::native_task::{Rejection, valid_digest, valid_key};

const MAX_SNAPSHOT_BYTES: usize = 256 * 1024;
const MAX_BINDING_BYTES: usize = 8192;
const MAX_TASKS: usize = 256;
pub const MAX_GROUPS: usize = 64;
pub const MAX_WORKERS: usize = 32;
pub const MAX_FACTS: usize = 32;

/// Placement metadata from the trusted submitter. The executable digest is
/// separately pinned by the invocation, not by policy.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TaskPlacement {
    pub task: String,
    pub capabilities: BTreeSet<String>,
    /// Hard runtime pins compared with the claimant's retained observation.
    /// Omitted from the bytes when absent, so unpinned bindings are unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime: Option<RuntimeRequirement>,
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
    /// Authored offline slots for ordinary discovery. These never admit work.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub offline_profiles: BTreeMap<String, WorkerFacts>,
    /// Launcher-measured runtimes keyed by logical slot, consumed by a cohort
    /// registration transaction and retained on each new worker row. Never part
    /// of the accepted policy bytes or of a generic activation.
    #[serde(skip)]
    pub registration_runtimes: BTreeMap<String, RuntimeObservation>,
}

#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct RetainedTaskCompatibility {
    pub compatible_registered_workers: Vec<String>,
    /// Every accepted registered incarnation with its hard-policy result, so
    /// an excluded worker is explained rather than omitted.
    pub registered_workers: Vec<RegisteredWorkerCompatibility>,
    pub offline_profiles: Vec<OfflineProfileCompatibility>,
}

#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct RegisteredWorkerCompatibility {
    pub worker_incarnation: String,
    pub compatible: bool,
    pub reasons: Vec<CompatibilityReason>,
    /// The incarnation's retained runtime observation, if any.
    pub runtime: Option<RuntimeObservation>,
}

#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct OfflineProfileCompatibility {
    pub worker_slot: String,
    pub compatible: bool,
    pub reasons: Vec<CompatibilityReason>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(tag = "code", rename_all = "snake_case")]
pub enum CompatibilityReason {
    UnknownTask,
    UnsupportedRevision,
    OutsideAllowList,
    ExplicitlyExcluded,
    SlotMismatch,
    PoolMismatch,
    QueueMismatch,
    MissingCapability { capability: String },
    RuntimeUnobserved,
    ImplementationMismatch { required: String, observed: String },
    InterpreterMismatch { required: String, observed: String },
    SdkMismatch { required: String, observed: String },
}

impl From<Ineligible> for CompatibilityReason {
    fn from(reason: Ineligible) -> Self {
        match reason {
            Ineligible::UnknownTask => Self::UnknownTask,
            Ineligible::UnsupportedRevision => Self::UnsupportedRevision,
            Ineligible::OutsideAllowList => Self::OutsideAllowList,
            Ineligible::ExplicitlyExcluded => Self::ExplicitlyExcluded,
            Ineligible::SlotMismatch => Self::SlotMismatch,
            Ineligible::PoolMismatch => Self::PoolMismatch,
            Ineligible::QueueMismatch => Self::QueueMismatch,
            Ineligible::MissingCapability(capability) => Self::MissingCapability { capability },
            Ineligible::Runtime(mismatch) => match mismatch {
                RuntimeMismatch::Unobserved => Self::RuntimeUnobserved,
                RuntimeMismatch::Implementation { required, observed } => {
                    Self::ImplementationMismatch { required, observed }
                }
                RuntimeMismatch::Interpreter { required, observed } => {
                    Self::InterpreterMismatch { required, observed }
                }
                RuntimeMismatch::Sdk { required, observed } => {
                    Self::SdkMismatch { required, observed }
                }
            },
        }
    }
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
        valid_key(&self.task)
            && labels(&self.capabilities, MAX_FACTS)
            && self.runtime.as_ref().is_none_or(RuntimeRequirement::valid)
    }

    /// Runtime reasons for one claimant observation; empty without a requirement.
    pub fn runtime_reasons(&self, observed: Option<&RuntimeObservation>) -> Vec<Ineligible> {
        self.runtime
            .as_ref()
            .map(|required| {
                required
                    .reasons(observed)
                    .into_iter()
                    .map(Ineligible::Runtime)
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Decode a retained canonical binding.
    pub fn decode_retained(bytes: &[u8]) -> Result<Self, PlacementCheckError> {
        use PlacementCheckError::InvalidStoredFacts;
        if bytes.len() > MAX_BINDING_BYTES {
            return Err(InvalidStoredFacts);
        }
        let binding: Self = serde_json::from_slice(bytes).map_err(|_| InvalidStoredFacts)?;
        if binding
            .encode_for_submit()
            .map_err(|_| InvalidStoredFacts)?
            != bytes
        {
            return Err(InvalidStoredFacts);
        }
        Ok(binding)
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
                && self.workers.len() + self.offline_profiles.len() <= MAX_WORKERS
                && self
                    .workers
                    .iter()
                    .chain(&self.offline_profiles)
                    .all(|(key, worker)| {
                        valid_key(key)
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
                                        && selector
                                            .groups
                                            .iter()
                                            .all(|group| valid_key(&group.name))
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
        for (slot, profile) in &self.offline_profiles {
            require(slot == &profile.slot && slots.insert(slot))?;
            policy.for_worker(profile).map_err(|_| Rejection::Invalid)?;
        }
        let bytes = serde_json::to_vec(self).map_err(|_| Rejection::Invalid)?;
        require(bytes.len() <= MAX_SNAPSHOT_BYTES)?;
        Ok(bytes)
    }

    /// Offline profiles may support a subset of the exact executable graph.
    /// A mismatching declaration contributes no support for that task.
    pub fn verify_offline_definitions(&self, revision: &str) -> Result<(), Rejection> {
        require(self.offline_profiles.values().all(|profile| {
            profile.supported.iter().all(|definition| {
                definition.revision == revision && self.tasks.contains(&definition.task)
            })
        }))
    }

    /// Explain recorded compatibility for one exact invocation. The adapter
    /// separately verifies the head's real worker registrations.
    ///
    /// `observed` holds the retained runtime observation of each registered
    /// incarnation read in the same snapshot (absent means none). Offline
    /// profiles have no registration and are compared on declarations only.
    pub fn discover_task(
        &self,
        task: &str,
        definition: &str,
        placement: Option<&[u8]>,
        observed: &BTreeMap<String, RuntimeObservation>,
    ) -> Result<RetainedTaskCompatibility, PlacementCheckError> {
        use PlacementCheckError::InvalidStoredFacts;
        self.verify_offline_definitions(definition)
            .map_err(|_| InvalidStoredFacts)?;
        let bytes = placement
            .filter(|bytes| bytes.len() <= MAX_BINDING_BYTES)
            .ok_or(InvalidStoredFacts)?;
        let binding: TaskPlacement =
            serde_json::from_slice(bytes).map_err(|_| InvalidStoredFacts)?;
        if binding.task != task
            || !valid_digest(definition)
            || binding
                .encode_for_submit()
                .map_err(|_| InvalidStoredFacts)?
                != bytes
        {
            return Err(InvalidStoredFacts);
        }
        let required = TaskRequirements {
            definition: DefinitionRevision {
                task: binding.task.clone(),
                revision: definition.into(),
            },
            capabilities: binding.capabilities.clone(),
        };
        let policy = self.compile().map_err(|_| InvalidStoredFacts)?;
        let reasons = |worker| -> Result<Vec<Ineligible>, PlacementCheckError> {
            Ok(policy
                .for_worker(worker)
                .map_err(|_| InvalidStoredFacts)?
                .reasons(&required))
        };
        let mut compatible_registered_workers = Vec::new();
        let mut registered_workers = Vec::with_capacity(self.workers.len());
        for (incarnation, worker) in &self.workers {
            let runtime = observed.get(incarnation);
            let mut reasons = reasons(worker)?;
            reasons.extend(binding.runtime_reasons(runtime));
            if reasons.is_empty() {
                compatible_registered_workers.push(incarnation.clone());
            }
            registered_workers.push(RegisteredWorkerCompatibility {
                worker_incarnation: incarnation.clone(),
                compatible: reasons.is_empty(),
                reasons: reasons.into_iter().map(CompatibilityReason::from).collect(),
                runtime: runtime.cloned(),
            });
        }
        let offline_profiles = self
            .offline_profiles
            .iter()
            .map(|(slot, worker)| {
                let reasons = reasons(worker)?;
                Ok(OfflineProfileCompatibility {
                    worker_slot: slot.clone(),
                    compatible: reasons.is_empty(),
                    reasons: reasons.into_iter().map(CompatibilityReason::from).collect(),
                })
            })
            .collect::<Result<_, PlacementCheckError>>()?;
        Ok(RetainedTaskCompatibility {
            compatible_registered_workers,
            registered_workers,
            offline_profiles,
        })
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

/// Claim-time predicate: the accepted declarations of `check_accepted` and the
/// binding's runtime requirement against the claimant's retained observation,
/// both read by the backend in the claim transaction. Declaration reasons come
/// first; an unbound invocation or unaccepted worker is reported unchanged.
pub fn check_claim_accepted(
    snapshot: &[u8],
    placement: Option<&[u8]>,
    definition: &str,
    incarnation: &str,
    slot: &str,
    observed: Option<&str>,
) -> Result<(), PlacementCheckError> {
    use PlacementCheckError::{Denied, InvalidStoredFacts};
    let policy = check_accepted(snapshot, placement, definition, incarnation, slot);
    let runtime = check_runtime(placement, observed)?;
    match policy {
        Ok(()) if runtime.is_empty() => Ok(()),
        Ok(()) => Err(Denied(PlacementDenial::Incompatible(runtime))),
        Err(Denied(PlacementDenial::Incompatible(mut reasons))) => {
            reasons.extend(runtime);
            Err(Denied(PlacementDenial::Incompatible(reasons)))
        }
        Err(error @ (Denied(_) | InvalidStoredFacts)) => Err(error),
    }
}

/// Runtime reasons for a retained binding and a retained observation alone.
/// A malformed binding or observation is invalid stored data, not a mismatch.
pub fn check_runtime(
    placement: Option<&[u8]>,
    observed: Option<&str>,
) -> Result<Vec<Ineligible>, PlacementCheckError> {
    use PlacementCheckError::InvalidStoredFacts;
    let observed = observed
        .map(RuntimeObservation::decode_retained)
        .transpose()
        .map_err(|_| InvalidStoredFacts)?;
    let Some(placement) = placement else {
        return Ok(Vec::new());
    };
    let binding: TaskPlacement = serde_json::from_slice(
        (placement.len() <= MAX_BINDING_BYTES)
            .then_some(placement)
            .ok_or(InvalidStoredFacts)?,
    )
    .map_err(|_| InvalidStoredFacts)?;
    if !binding.valid() {
        return Err(InvalidStoredFacts);
    }
    Ok(binding.runtime_reasons(observed.as_ref()))
}
