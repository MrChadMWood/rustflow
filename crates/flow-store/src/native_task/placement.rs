//! Bounded SQLite placement snapshots for prebound native task commands.

use super::*;
use flow_core::worker_policy::{
    DefinitionRevision, GroupSelector, HardPolicy, Ineligible, Route, Routes, TaskGroup,
    TaskGroups, TaskRequirements, WorkerFacts,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

const MAX_SNAPSHOT_BYTES: usize = 256 * 1024;
const MAX_TASKS: usize = 256;
const MAX_GROUPS: usize = 64;
const MAX_WORKERS: usize = 32;
const MAX_FACTS: usize = 32;

/// Supplied by the trusted submitter from the pinned executable definition.
/// The revision is already pinned by `Invocation::definition`, not policy.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TaskPlacement {
    pub task: String,
    pub capabilities: BTreeSet<String>,
}

/// Complete deployment-controlled view. No entry means that incarnation is not
/// approved to claim under this revision, even if it has a worker row.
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

fn labels(values: &BTreeSet<String>, max: usize) -> bool {
    values.len() <= max && values.iter().all(|value| valid_key(value))
}

impl TaskPlacement {
    fn valid(&self) -> bool {
        valid_key(&self.task) && labels(&self.capabilities, MAX_FACTS)
    }
}

impl PolicySnapshot {
    fn compile(&self) -> Result<HardPolicy> {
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
        Ok(HardPolicy::compile(
            groups,
            Routes {
                by_task: self.task_routes.clone(),
                by_group,
                require_explicit: self.require_explicit_routes,
            },
        )
        .map_err(|_| Rejection::Invalid)?)
    }
}

impl SqliteTaskStore {
    /// Activate a full replacement snapshot using compare-and-set on its head.
    /// `None` is allowed only for first activation; no API restores unconfigured mode.
    pub fn activate_placement(
        &mut self,
        expected_revision: Option<i64>,
        snapshot: &PolicySnapshot,
    ) -> Result<i64> {
        require(expected_revision.is_none_or(|revision| revision > 0))?;
        let policy = snapshot.compile()?;
        let mut slots = BTreeSet::new();
        for worker in snapshot.workers.values() {
            require(slots.insert(&worker.slot))?;
            policy.for_worker(worker).map_err(|_| Rejection::Invalid)?;
        }
        let bytes = serde_json::to_vec(snapshot).map_err(|_| Rejection::Invalid)?;
        require(bytes.len() <= MAX_SNAPSHOT_BYTES)?;

        self.write(|tx, deployment| {
            let head: Option<i64> =
                tx.query_row("SELECT max(revision) FROM placement_policy", [], |r| {
                    r.get(0)
                })?;
            if head != expected_revision {
                return Err(Rejection::Conflict.into());
            }
            for (incarnation, worker) in &snapshot.workers {
                require(registered_slot(tx, deployment, incarnation)? == worker.slot)?;
            }
            let revision = head
                .unwrap_or(0)
                .checked_add(1)
                .ok_or(CommandError::Format)?;
            tx.execute(
                "INSERT INTO placement_policy (revision, snapshot) VALUES (?1, ?2)",
                params![revision, bytes],
            )?;
            Ok(revision)
        })
    }

    /// Submit immutable definition placement metadata alongside prebound work.
    /// Neither a policy edit nor a duplicate submit can change the binding.
    pub fn submit_placed(
        &mut self,
        invocation: &Invocation,
        placement: &TaskPlacement,
    ) -> Result<()> {
        require(placement.valid())?;
        let bytes = serde_json::to_vec(placement).map_err(|_| Rejection::Invalid)?;
        self.submit_bound(invocation, Some(&bytes))
    }

    pub(super) fn submit_bound(
        &mut self,
        invocation: &Invocation,
        placement: Option<&[u8]>,
    ) -> Result<()> {
        require(invocation.is_valid())?;
        self.write(|tx, _| {
            let id = &invocation.id;
            if let Some(stored) = read_invocation(tx, id)? {
                return if &stored.invocation == invocation && stored.placement.as_deref() == placement {
                    Ok(())
                } else {
                    Err(Rejection::Conflict.into())
                };
            }
            tx.execute("INSERT INTO invocation (run, revision, task, definition, inputs, output_contract, retry_safe, placement)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)", params![id.run, id.revision, id.task, invocation.definition,
                 invocation.inputs, invocation.output_contract, invocation.loss_policy == LossPolicy::RetrySafe, placement])?;
            Ok(())
        })
    }
}

pub(super) fn registered_slot(
    tx: &Connection,
    deployment: &Deployment,
    incarnation: &str,
) -> Result<String> {
    let slot: String = tx
        .query_row(
            "SELECT logical_id FROM worker WHERE incarnation = ?1 AND deployment = ?2",
            params![incarnation, deployment.incarnation],
            |r| r.get(0),
        )
        .optional()?
        .ok_or(Rejection::Stale)?;
    if !valid_key(&slot) {
        return Err(CommandError::Format);
    }
    Ok(slot)
}

pub(super) fn check_claim(
    tx: &Connection,
    invocation: &Invocation,
    placement: Option<&[u8]>,
    incarnation: &str,
    slot: &str,
) -> Result<Option<i64>> {
    let current: Option<(i64, Vec<u8>)> = tx
        .query_row(
            "SELECT revision, snapshot FROM placement_policy ORDER BY revision DESC LIMIT 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((revision, bytes)) = current else {
        return Ok(None); // Explicit prebound, unrestricted coordination mode.
    };
    if bytes.len() > MAX_SNAPSHOT_BYTES {
        return Err(CommandError::Format);
    }
    let snapshot: PolicySnapshot =
        serde_json::from_slice(&bytes).map_err(|_| CommandError::Format)?;
    let worker = snapshot
        .workers
        .get(incarnation)
        .ok_or(CommandError::PlacementDenied(
            PlacementDenial::WorkerNotAccepted,
        ))?;
    if worker.slot != slot {
        return Err(CommandError::Format);
    }
    let placement = placement.ok_or(CommandError::PlacementDenied(
        PlacementDenial::UnboundInvocation,
    ))?;
    let placement: TaskPlacement =
        serde_json::from_slice(placement).map_err(|_| CommandError::Format)?;
    if !placement.valid() {
        return Err(CommandError::Format);
    }
    let policy = snapshot.compile().map_err(|_| CommandError::Format)?;
    let reasons = policy
        .for_worker(worker)
        .map_err(|_| CommandError::Format)?
        .reasons(&TaskRequirements {
            definition: DefinitionRevision {
                task: placement.task,
                revision: invocation.definition.clone(),
            },
            capabilities: placement.capabilities,
        });
    if !reasons.is_empty() {
        return Err(CommandError::PlacementDenied(
            PlacementDenial::Incompatible(reasons),
        ));
    }
    Ok(Some(revision))
}
