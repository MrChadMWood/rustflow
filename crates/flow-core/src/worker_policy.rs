//! Deterministic hard placement checks over accepted facts, not claim authority.

mod groups;
pub mod prebound;
pub use groups::{GroupError, GroupScope, GroupSelector, TaskGroup, TaskGroups, TaskSelection};

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct DefinitionRevision {
    pub task: String,
    pub revision: String,
}

/// Pinned executable definition and its trusted execution requirements.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskRequirements {
    pub definition: DefinitionRevision,
    /// All required facts must match (e.g. executor, runtime, integrations).
    pub capabilities: BTreeSet<String>,
}

/// Input supplied by the caller from accepted registration/profile state, not
/// from the claim request. This type does not establish acceptance or liveness.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct WorkerFacts {
    pub slot: String,
    pub pools: BTreeSet<String>,
    pub queues: BTreeSet<String>,
    pub supported: BTreeSet<DefinitionRevision>,
    pub capabilities: BTreeSet<String>,
    /// None defaults to all supported definitions; Some(empty) allows none.
    pub allow: Option<TaskSelection>,
    pub exclude: TaskSelection,
}

/// One effective hard route. Within a dimension any listed value matches;
/// across dimensions every configured constraint must match.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct Route {
    pub slots: Option<BTreeSet<String>>,
    pub pools: Option<BTreeSet<String>>,
    pub queues: Option<BTreeSet<String>>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Routes {
    pub by_task: BTreeMap<String, Route>,
    pub by_group: BTreeMap<GroupSelector, Route>,
    /// Reject tasks without an explicit task or group route instead of using shared mode.
    pub require_explicit: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PolicyError {
    Selector(GroupError),
    AmbiguousRoute {
        task: String,
        first: GroupSelector,
        second: GroupSelector,
    },
    MissingRoute {
        task: String,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Ineligible {
    UnknownTask,
    UnsupportedRevision,
    OutsideAllowList,
    ExplicitlyExcluded,
    SlotMismatch,
    PoolMismatch,
    QueueMismatch,
    MissingCapability(String),
}

/// Validated group membership and effective routes for one accepted policy view.
#[derive(Debug)]
pub struct HardPolicy {
    groups: TaskGroups,
    routes: BTreeMap<String, Route>,
}

impl HardPolicy {
    pub fn compile(groups: TaskGroups, routes: Routes) -> Result<Self, PolicyError> {
        let mut effective = routes.by_task;
        if let Some(task) = effective
            .keys()
            .find(|task| !groups.task_names().contains(*task))
        {
            return Err(PolicyError::Selector(GroupError::UnknownTask {
                task: task.clone(),
                group: None,
            }));
        }

        let mut inherited = BTreeMap::<_, (GroupSelector, Route)>::new();
        for (selector, route) in routes.by_group {
            let members = groups
                .expand(&TaskSelection {
                    groups: BTreeSet::from([selector.clone()]),
                    ..TaskSelection::default()
                })
                .map_err(PolicyError::Selector)?;
            for task in members {
                if effective.contains_key(&task) {
                    continue; // An explicit task route resolves any group overlap.
                }
                if let Some((first, existing)) = inherited.get(&task) {
                    if existing != &route {
                        return Err(PolicyError::AmbiguousRoute {
                            task,
                            first: first.clone(),
                            second: selector,
                        });
                    }
                } else {
                    inherited.insert(task, (selector.clone(), route.clone()));
                }
            }
        }
        effective.extend(
            inherited
                .into_iter()
                .map(|(task, (_, route))| (task, route)),
        );
        if routes.require_explicit
            && let Some(task) = groups
                .task_names()
                .iter()
                .find(|task| !effective.contains_key(*task))
        {
            return Err(PolicyError::MissingRoute { task: task.clone() });
        }
        Ok(Self {
            groups,
            routes: effective,
        })
    }

    /// Re-expand profile selectors against this policy, not the membership that
    /// was current when the profile was registered. Reuse for a batch inspection.
    pub fn for_worker<'a>(
        &'a self,
        worker: &'a WorkerFacts,
    ) -> Result<WorkerEligibility<'a>, GroupError> {
        Ok(WorkerEligibility {
            policy: self,
            worker,
            allow: worker
                .allow
                .as_ref()
                .map(|selection| self.groups.expand(selection))
                .transpose()?,
            exclude: self.groups.expand(&worker.exclude)?,
        })
    }
}

#[derive(Debug)]
pub struct WorkerEligibility<'a> {
    policy: &'a HardPolicy,
    worker: &'a WorkerFacts,
    allow: Option<BTreeSet<String>>,
    exclude: BTreeSet<String>,
}

impl WorkerEligibility<'_> {
    /// Empty means hard-compatible only. The same pairwise explanation works
    /// for worker-to-task and task-to-worker inspection, regardless of liveness.
    pub fn reasons(&self, task: &TaskRequirements) -> Vec<Ineligible> {
        let name = &task.definition.task;
        let worker = self.worker;
        if !self.policy.groups.task_names().contains(name) {
            return vec![Ineligible::UnknownTask];
        }

        let mut reasons = Vec::new();
        if !worker.supported.contains(&task.definition) {
            reasons.push(Ineligible::UnsupportedRevision);
        }
        if self
            .allow
            .as_ref()
            .is_some_and(|names| !names.contains(name))
        {
            reasons.push(Ineligible::OutsideAllowList);
        }
        if self.exclude.contains(name) {
            reasons.push(Ineligible::ExplicitlyExcluded);
        }
        if let Some(route) = self.policy.routes.get(name) {
            if route
                .slots
                .as_ref()
                .is_some_and(|slots| !slots.contains(&worker.slot))
            {
                reasons.push(Ineligible::SlotMismatch);
            }
            if route
                .pools
                .as_ref()
                .is_some_and(|pools| pools.is_disjoint(&worker.pools))
            {
                reasons.push(Ineligible::PoolMismatch);
            }
            if route
                .queues
                .as_ref()
                .is_some_and(|queues| queues.is_disjoint(&worker.queues))
            {
                reasons.push(Ineligible::QueueMismatch);
            }
        }
        reasons.extend(
            task.capabilities
                .difference(&worker.capabilities)
                .cloned()
                .map(Ineligible::MissingCapability),
        );
        reasons
    }
}
