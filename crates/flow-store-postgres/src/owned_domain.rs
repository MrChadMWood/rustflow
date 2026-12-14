//! Fixed scheduling domains for a closed PostgreSQL ordinary graph.

use super::*;
use flow_core::worker_policy::{
    CoverageProfile, DefinitionRevision, Routes, TaskGroups, TaskRequirements, TaskSelection,
    explain_domain_coverage,
};
use flow_model::preview_submission::PreviewSubmission;
use std::collections::{BTreeMap, BTreeSet};

/// An explicit domain and initial owner slot. An eligible offline slot queues
/// the domain without installing a worker incarnation.
pub struct DomainSpec {
    pub members: TaskSelection,
    pub owner_slot: String,
}

/// The admitting grant a worker observed. It is not a task attempt fence.
#[derive(Clone, Copy)]
pub struct DomainGrant<'a> {
    pub domain: &'a str,
    pub placement_revision: i64,
    pub generation: i64,
}

#[derive(Debug, PartialEq, Eq)]
pub struct DomainState {
    pub generation: i64,
    pub owner: Option<String>,
    pub draining: bool,
    pub eligible_slots: Vec<String>,
}

pub(super) struct BoundDomain<'a> {
    name: &'a str,
    members: Vec<&'a InvocationId>,
    eligible_slots: Vec<String>,
    owner_slot: Option<&'a str>,
}

pub(super) fn bind<'a>(
    tasks: &[PreviewSubmission<'a>],
    bindings: &BTreeMap<String, TaskPlacement>,
    policy: &PolicySnapshot,
    domains: &'a BTreeMap<String, DomainSpec>,
) -> Result<Vec<BoundDomain<'a>>, Error> {
    validate(!domains.is_empty() && domains.len() <= tasks.len())?;
    policy.encode_for_activation()?;
    let groups = || {
        TaskGroups::new(policy.tasks.clone(), policy.groups.clone()).map_err(|_| Rejection::Invalid)
    };
    let placement_groups = groups()?;
    let routes = Routes {
        by_task: policy.task_routes.clone(),
        by_group: policy.group_routes.iter().cloned().collect(),
        require_explicit: policy.require_explicit_routes,
    };
    let profiles = policy
        .workers
        .values()
        .map(|facts| {
            (
                facts.slot.clone(),
                CoverageProfile {
                    facts,
                    online: true,
                },
            )
        })
        .chain(policy.offline_profiles.values().map(|facts| {
            (
                facts.slot.clone(),
                CoverageProfile {
                    facts,
                    online: false,
                },
            )
        }))
        .collect();
    let mut assigned = BTreeSet::new();
    let mut result = Vec::with_capacity(domains.len());
    for (name, spec) in domains {
        validate(valid_key(name) && valid_key(&spec.owner_slot))?;
        let members = placement_groups
            .expand(&spec.members)
            .map_err(|_| Rejection::Invalid)?;
        let mut pins = Vec::new();
        let mut ids = Vec::new();
        for task in tasks
            .iter()
            .filter(|task| members.contains(&task.invocation.id.task))
        {
            let id = &task.invocation.id;
            validate(assigned.insert(id.task.as_str()))?;
            let binding = bindings.get(&id.task).ok_or(Rejection::Invalid)?;
            pins.push(TaskRequirements {
                definition: DefinitionRevision {
                    task: id.task.clone(),
                    revision: task.invocation.definition.clone(),
                },
                capabilities: binding.capabilities.clone(),
            });
            ids.push(id);
        }
        let coverage =
            explain_domain_coverage(groups()?, routes.clone(), &spec.members, &pins, &profiles)
                .map_err(|_| Rejection::Invalid)?;
        let online = *coverage
            .common_profiles
            .get(&spec.owner_slot)
            .ok_or(Rejection::Invalid)?;
        result.push(BoundDomain {
            name,
            members: ids,
            eligible_slots: coverage.common_profiles.into_keys().collect(),
            owner_slot: online.then_some(spec.owner_slot.as_str()),
        });
    }
    validate(assigned.len() == tasks.len())?;
    Ok(result)
}

pub(super) fn install(
    tx: &mut Transaction<'_>,
    domains: &[BoundDomain<'_>],
    workers: &BTreeMap<String, String>,
) -> Result<(), Error> {
    for domain in domains {
        let owner = domain
            .owner_slot
            .map(|slot| workers.get(slot).ok_or(Error::Invariant))
            .transpose()?;
        tx.execute(
            "INSERT INTO flow_native_v1.scheduling_domain (domain, eligible_slots, owner, draining)
             VALUES ($1,$2,$3,$4)",
            &[
                &domain.name,
                &domain.eligible_slots,
                &owner,
                &owner.is_none(),
            ],
        )?;
        for id in &domain.members {
            tx.execute(
                "INSERT INTO flow_native_v1.scheduling_domain_member (run, revision, task, domain)
                 VALUES ($1,$2,$3,$4)",
                &[&id.run, &id.revision, &id.task, &domain.name],
            )?;
        }
    }
    tx.execute(
        "UPDATE flow_native_v1.placement_head SET owned_domains = true WHERE singleton",
        &[],
    )?;
    Ok(())
}

pub(super) fn admits(
    tx: &mut impl TransactionSql,
    head: &placement::Head,
    id: &InvocationId,
    worker: &str,
    grant: Option<DomainGrant<'_>>,
) -> Result<bool, Error> {
    match (head.owned_domains, grant) {
        (false, None) => Ok(true),
        (true, Some(grant)) if head.revision == Some(grant.placement_revision) => {
            // This shared row lock survives the admission COMMIT and
            // arbitrates with both drain and handoff on the same domain.
            let [run, revision, task] = params(id);
            Ok(tx
                .query_opt(
                    "SELECT d.owner, d.generation, d.draining
                 FROM flow_native_v1.scheduling_domain_member m
                 JOIN flow_native_v1.scheduling_domain d USING (domain)
                 WHERE (m.run,m.revision,m.task,m.domain) = ($1,$2,$3,$4)
                 FOR SHARE OF d",
                    &[run, revision, task, &grant.domain],
                )?
                .is_some_and(|row| {
                    row.get::<_, Option<&str>>(0) == Some(worker)
                        && row.get::<_, i64>(1) == grant.generation
                        && !row.get::<_, bool>(2)
                }))
        }
        _ => Ok(false),
    }
}

fn state(row: Row) -> Result<DomainState, Error> {
    Ok(DomainState {
        generation: row.try_get(0)?,
        owner: row.try_get(1)?,
        draining: row.try_get(2)?,
        eligible_slots: row.try_get(3)?,
    })
}

fn locked(tx: &mut Transaction<'_>, domain: &str, expected: i64) -> Result<DomainState, Error> {
    if !placement::lock_head_state(tx, false)?.owned_domains {
        return Err(Rejection::Conflict.into());
    }
    let current = tx
        .query_opt(
            "SELECT generation, owner, draining, eligible_slots
         FROM flow_native_v1.scheduling_domain WHERE domain = $1 FOR UPDATE",
            &[&domain],
        )?
        .ok_or(Rejection::Stale)?;
    let current = state(current)?;
    if current.generation != expected {
        return Err(Rejection::Stale.into());
    }
    Ok(current)
}

impl PostgresTasks {
    /// Read the applied owner, including an offline or draining domain.
    pub fn owned_domain(&self, domain: &str) -> Result<Option<DomainState>, Error> {
        validate(valid_key(domain))?;
        self.inspect(|tx| {
            if !placement::read_head_state(tx)?.owned_domains {
                return Ok(None);
            }
            tx.query_opt(
                "SELECT generation, owner, draining, eligible_slots
                 FROM flow_native_v1.scheduling_domain WHERE domain = $1",
                &[&domain],
            )?
            .map(state)
            .transpose()
        })
    }

    /// Idempotently stop new claims on this generation without changing any
    /// admitted attempt, lease, outcome or hold.
    pub fn drain_owned_domain(
        &mut self,
        domain: &str,
        generation: i64,
    ) -> Result<DomainState, Error> {
        validate(valid_key(domain) && generation > 0)?;
        self.command(|tx| {
            let mut current = locked(tx, domain, generation)?;
            if !current.draining {
                tx.execute(
                    "UPDATE flow_native_v1.scheduling_domain SET draining = true WHERE domain = $1",
                    &[&domain],
                )?;
                current.draining = true;
            }
            Ok(current)
        })
    }

    /// Activate an eligible accepted incarnation only after native settlement
    /// of all active admissions. Held tasks remain held.
    pub fn handoff_owned_domain(
        &mut self,
        domain: &str,
        generation: i64,
        replacement: &str,
    ) -> Result<DomainState, Error> {
        validate(valid_key(domain) && generation > 0 && valid_key(replacement))?;
        self.command(|tx| {
            let current = locked(tx, domain, generation)?;
            if !current.draining || tx.query_one(
                "SELECT EXISTS (SELECT 1 FROM flow_native_v1.scheduling_domain_member m
                   JOIN flow_native_v1.invocation i USING (run, revision, task)
                   WHERE m.domain = $1 AND i.state = 'active')",
                &[&domain],
            )?.try_get::<_, bool>(0)? {
                return Err(Rejection::Conflict.into());
            }
            let slot = placement::registered_slot(tx, &self.deployment, replacement)?;
            let revision = placement::read_head(tx)?.ok_or(Error::Invariant)?;
            let policy = PolicySnapshot::decode_retained(&placement::read_policy(tx, revision)?)
                .map_err(|_| Error::Invariant)?;
            if !current.eligible_slots.contains(&slot)
                || !policy.workers.get(replacement).is_some_and(|facts| facts.slot == slot)
            {
                return Err(Rejection::Conflict.into());
            }
            let next = generation.checked_add(1).ok_or(Error::Invariant)?;
            state(tx.query_one(
                "UPDATE flow_native_v1.scheduling_domain SET generation = $2, owner = $3, draining = false
                 WHERE domain = $1 RETURNING generation, owner, draining, eligible_slots",
                &[&domain, &next, &replacement],
            )?)
        })
    }

    /// In-process native entry point; bounded socket workers use `Control`.
    pub fn claim_owned_ordinary(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
        grant: DomainGrant<'_>,
    ) -> Result<Option<Admission>, Error> {
        let request = claim_request(id, worker, lease_ms, grant)?;
        self.command(|tx| request.decide(tx, &self.deployment))
    }
}

pub(super) fn claim_request<'a>(
    id: &'a InvocationId,
    worker: &'a str,
    lease_ms: u32,
    grant: DomainGrant<'a>,
) -> Result<protected::ClaimRequest<'a>, Error> {
    validate(
        id.run == flow_store::native_task::local_preview::RUN
            && valid_key(grant.domain)
            && grant.placement_revision > 0
            && grant.generation > 0,
    )?;
    protected::ClaimRequest::new(
        id,
        worker,
        lease_ms,
        protected::ClaimRoute::OwnedOrdinary(grant),
    )?
    .ok_or_else(|| Rejection::Invalid.into())
}
