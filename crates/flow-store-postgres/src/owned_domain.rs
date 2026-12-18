//! Fixed scheduling domains for a closed PostgreSQL ordinary graph.

use super::*;
use flow_core::worker_policy::{
    CoverageProfile, DefinitionRevision, Routes, TaskGroups, TaskRequirements, TaskSelection,
    explain_domain_coverage,
};
use flow_model::preview_submission::PreviewSubmission;
use std::collections::{BTreeMap, BTreeSet};

// Owned installation requires an empty placement head. Later roster cuts
// append revisions; this first cut remains the authored profile pin.
pub(super) const INITIAL_REVISION: i64 = 1;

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

/// How a handoff treats domain members that still have an admitted attempt.
/// Both forms require the expected generation to be draining first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActiveTasks {
    /// Ordinary drain-first transfer: refuse while any member is active.
    Settle,
    /// Explicitly allowed transfer: each active member keeps its own claim,
    /// renewal and completion fence. The replacement cannot claim it while it
    /// is active; expiry and cancellation keep their ordinary recovery.
    Retain,
}

#[derive(Debug, PartialEq, Eq, serde::Serialize)]
pub struct DomainState {
    pub generation: i64,
    pub owner: Option<String>,
    pub draining: bool,
    pub eligible_slots: Vec<String>,
}

pub struct OwnedDomain {
    pub initial_slot: String,
    pub members: BTreeSet<String>,
    pub state: DomainState,
}

pub struct OwnedPlacement {
    pub revision: i64,
    pub domains: BTreeMap<String, OwnedDomain>,
    pub workers: BTreeMap<String, String>,
}

pub(super) struct BoundDomain<'a> {
    name: &'a str,
    members: Vec<&'a InvocationId>,
    eligible_slots: Vec<String>,
    initial_slot: &'a str,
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
        validate(coverage.common_profiles.contains_key(&spec.owner_slot))?;
        result.push(BoundDomain {
            name,
            members: ids,
            eligible_slots: coverage.common_profiles.into_keys().collect(),
            initial_slot: &spec.owner_slot,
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
        let owner = workers.get(domain.initial_slot);
        let digest = plan_digest(
            tx,
            domain.name,
            domain.initial_slot,
            &domain.eligible_slots,
            &domain
                .members
                .iter()
                .map(|id| id.task.as_str())
                .collect::<Vec<_>>(),
        )?;
        tx.execute(
            "INSERT INTO flow_native_v1.scheduling_domain (domain, initial_slot, eligible_slots, owner, draining, plan_digest)
             VALUES ($1,$2,$3,$4,$5,$6)",
            &[
                &domain.name,
                &domain.initial_slot,
                &domain.eligible_slots,
                &owner,
                &owner.is_none(),
                &digest,
            ],
        )?;
        record_generation(
            tx,
            domain.name,
            INITIAL_REVISION,
            1,
            owner.map(String::as_str),
            false,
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

pub(super) fn plan_digest(
    tx: &mut impl TransactionSql,
    domain: &str,
    initial_slot: &str,
    eligibility: &[String],
    members: &[&str],
) -> Result<String, Error> {
    #[derive(serde::Serialize)]
    struct Member {
        invocation: InvocationId,
        definition: String,
        inputs: String,
        output_contract: String,
        placement: Vec<u8>,
        predecessors: Vec<String>,
        retry_safe: bool,
        retry_delay_ms: Option<i32>,
    }
    let rows = tx.query(
        "SELECT run, revision, task, definition, inputs, output_contract,
                placement, predecessors, retry_safe, ordinary_retry_delay_ms
         FROM flow_native_v1.invocation
         WHERE task = ANY($1) ORDER BY run, revision, task",
        &[&members],
    )?;
    validate(rows.len() == members.len())?;
    let members = rows
        .into_iter()
        .map(|row| {
            Ok(Member {
                invocation: InvocationId {
                    run: row.try_get(0)?,
                    revision: row.try_get(1)?,
                    task: row.try_get(2)?,
                },
                definition: row.try_get(3)?,
                inputs: row.try_get(4)?,
                output_contract: row.try_get(5)?,
                placement: row.try_get(6)?,
                predecessors: row.try_get(7)?,
                retry_safe: row.try_get(8)?,
                retry_delay_ms: row.try_get(9)?,
            })
        })
        .collect::<Result<Vec<_>, Error>>()?;
    let bytes = serde_json::to_vec(&(
        "owned-scalar-domain-v1",
        domain,
        initial_slot,
        eligibility,
        members,
    ))
    .map_err(|_| Error::Invariant)?;
    Ok(flow_model::identity::blob_digest(&bytes))
}

fn record_generation(
    tx: &mut impl TransactionSql,
    domain: &str,
    revision: i64,
    generation: i64,
    owner: Option<&str>,
    registered: bool,
) -> Result<(), Error> {
    tx.execute(
        "INSERT INTO flow_native_v1.scheduling_domain_generation
            (domain, generation, placement_revision, owner, draining, registered)
         VALUES ($1,$2,$3,$4,$5,$6)",
        &[
            &domain,
            &generation,
            &revision,
            &owner,
            &owner.is_none(),
            &registered,
        ],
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

fn locked(
    tx: &mut Transaction<'_>,
    grant: DomainGrant<'_>,
    publish_roster: bool,
) -> Result<DomainState, Error> {
    let head = placement::lock_head_state(tx, publish_roster)?;
    if !head.owned_domains || head.revision != Some(grant.placement_revision) {
        return Err(Rejection::Stale.into());
    }
    let current = tx
        .query_opt(
            "SELECT generation, owner, draining, eligible_slots
         FROM flow_native_v1.scheduling_domain WHERE domain = $1 FOR UPDATE",
            &[&grant.domain],
        )?
        .ok_or(Rejection::Stale)?;
    let current = state(current)?;
    if current.generation != grant.generation {
        return Err(Rejection::Stale.into());
    }
    Ok(current)
}

fn require_settled(
    tx: &mut Transaction<'_>,
    domain: &str,
    current: &DomainState,
    active: ActiveTasks,
) -> Result<(), Error> {
    // Drain-first is mandatory in both forms: the expected generation stops
    // admitting before any transfer. Retaining active members never touches
    // their invocation or attempt rows.
    if !current.draining
        || active == ActiveTasks::Settle
            && tx
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM flow_native_v1.scheduling_domain_member m
           JOIN flow_native_v1.invocation i USING (run, revision, task)
           WHERE m.domain = $1 AND i.state = 'active')",
                    &[&domain],
                )?
                .try_get::<_, bool>(0)?
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

fn assign(
    tx: &mut Transaction<'_>,
    grant: DomainGrant<'_>,
    replacement: &str,
    revision: i64,
) -> Result<DomainState, Error> {
    let next = grant.generation.checked_add(1).ok_or(Error::Invariant)?;
    record_generation(
        tx,
        grant.domain,
        revision,
        next,
        Some(replacement),
        revision != grant.placement_revision,
    )?;
    state(tx.query_one(
        "UPDATE flow_native_v1.scheduling_domain SET generation = $2, owner = $3, draining = false
         WHERE domain = $1 RETURNING generation, owner, draining, eligible_slots",
        &[&grant.domain, &next, &replacement],
    )?)
}

pub(super) fn read_placement(tx: &mut impl TransactionSql) -> Result<OwnedPlacement, Error> {
    let head = placement::read_head_state(tx)?;
    let revision = head
        .revision
        .filter(|_| head.owned_domains)
        .ok_or(Rejection::Conflict)?;
    let policy = PolicySnapshot::decode_retained(&placement::read_policy(tx, revision)?)
        .map_err(|_| Error::Invariant)?;
    let workers = policy
        .workers
        .into_iter()
        .map(|(id, facts)| (facts.slot, id))
        .collect();
    let domains = tx.query(
        "SELECT d.domain, d.initial_slot, d.generation, d.owner, d.draining, d.eligible_slots,
                ARRAY(SELECT m.task FROM flow_native_v1.scheduling_domain_member m WHERE m.domain = d.domain)
         FROM flow_native_v1.scheduling_domain d",
        &[],
    )?.into_iter().map(|row| {
        Ok((row.try_get(0)?, OwnedDomain {
            initial_slot: row.try_get(1)?,
            state: DomainState {
                generation: row.try_get(2)?,
                owner: row.try_get(3)?,
                draining: row.try_get(4)?,
                eligible_slots: row.try_get(5)?,
            },
            members: row.try_get::<_, Vec<String>>(6)?.into_iter().collect(),
        }))
    }).collect::<Result<_, Error>>()?;
    Ok(OwnedPlacement {
        revision,
        domains,
        workers,
    })
}

pub(super) fn verify_domains(
    bound: &[BoundDomain<'_>],
    retained: &OwnedPlacement,
) -> Result<(), Error> {
    if bound.len() != retained.domains.len()
        || bound.iter().any(|domain| {
            retained.domains.get(domain.name).is_none_or(|retained| {
                retained.initial_slot != domain.initial_slot
                    || retained.state.eligible_slots != domain.eligible_slots
                    || !retained.members.iter().map(String::as_str).eq(domain
                        .members
                        .iter()
                        .map(|id| id.task.as_str())
                        .collect::<BTreeSet<_>>())
            })
        })
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

impl PostgresTasks {
    /// Inspect active domain grants and accepted incarnations without source.
    pub fn owned_placement(&self) -> Result<OwnedPlacement, Error> {
        self.inspect(|tx| {
            require_active_snapshot(tx)?;
            read_placement(tx)
        })
    }

    /// Read the applied owner, including an offline or draining domain.
    pub fn owned_domain(&self, domain: &str) -> Result<Option<DomainState>, Error> {
        validate(valid_key(domain))?;
        self.inspect(|tx| {
            require_active_snapshot(tx)?;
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
    pub fn drain_owned_domain(&mut self, grant: DomainGrant<'_>) -> Result<DomainState, Error> {
        validate_grant(grant)?;
        self.command(|tx| {
            let mut current = locked(tx, grant, false)?;
            if !current.draining {
                tx.execute(
                    "UPDATE flow_native_v1.scheduling_domain SET draining = true WHERE domain = $1",
                    &[&grant.domain],
                )?;
                if tx.execute(
                    "UPDATE flow_native_v1.scheduling_domain_generation SET draining = true
                     WHERE domain = $1 AND generation = $2 AND NOT draining",
                    &[&grant.domain, &grant.generation],
                )? != 1
                {
                    return Err(Error::Invariant);
                }
                current.draining = true;
            }
            Ok(current)
        })
    }

    /// Activate an eligible accepted incarnation for a drained generation.
    /// `Settle` requires native settlement of all active admissions; `Retain`
    /// leaves them on their own fences. Held tasks remain held.
    pub fn handoff_owned_domain(
        &mut self,
        grant: DomainGrant<'_>,
        replacement: &str,
        active: ActiveTasks,
    ) -> Result<DomainState, Error> {
        validate_grant(grant)?;
        validate(valid_key(replacement))?;
        self.command(|tx| {
            let current = locked(tx, grant, false)?;
            require_settled(tx, grant.domain, &current, active)?;
            let slot = placement::registered_slot(tx, &self.deployment, replacement)?;
            let policy = PolicySnapshot::decode_retained(&placement::read_policy(
                tx,
                grant.placement_revision,
            )?)
            .map_err(|_| Error::Invariant)?;
            if !current.eligible_slots.contains(&slot)
                || !policy
                    .workers
                    .get(replacement)
                    .is_some_and(|facts| facts.slot == slot)
            {
                return Err(Rejection::Conflict.into());
            }
            assign(tx, grant, replacement, grant.placement_revision)
        })
    }

    /// Register a fresh incarnation for an eligible retained offline slot or
    /// this domain's incumbent slot. Publish that one roster change and the
    /// handoff together. The previous registration remains historical; with
    /// `Retain`, its still-active attempts keep their original fences.
    pub fn handoff_owned_domain_fresh(
        &mut self,
        grant: DomainGrant<'_>,
        slot: &str,
        active: ActiveTasks,
    ) -> Result<(i64, DomainState), Error> {
        validate_grant(grant)?;
        validate(valid_key(slot))?;
        self.command(|tx| {
            local_preview::require_preview(tx, &self.deployment)?;
            // Match activation's lock order. No claim or operator can use an
            // intermediate roster, even for an unrelated domain.
            let current = locked(tx, grant, true)?;
            require_settled(tx, grant.domain, &current, active)?;
            if !current
                .eligible_slots
                .iter()
                .any(|eligible| eligible == slot)
            {
                return Err(Rejection::Conflict.into());
            }
            let mut policy = PolicySnapshot::decode_retained(&placement::read_policy(
                tx,
                grant.placement_revision,
            )?)
            .map_err(|_| Error::Invariant)?;
            let facts = if let Some(facts) = policy.offline_profiles.remove(slot) {
                facts
            } else {
                let incumbent = current.owner.as_ref().ok_or(Rejection::Conflict)?;
                let facts = policy
                    .workers
                    .remove(incumbent)
                    .filter(|facts| facts.slot == slot)
                    .ok_or(Rejection::Conflict)?;
                // Do not retire a registration that still owns another domain.
                if tx
                    .query_one(
                        "SELECT EXISTS (SELECT 1 FROM flow_native_v1.scheduling_domain
                                     WHERE owner = $1 AND domain <> $2)",
                        &[incumbent, &grant.domain],
                    )?
                    .try_get::<_, bool>(0)?
                {
                    return Err(Rejection::Conflict.into());
                }
                facts
            };
            // A domain handoff has no launcher measurement for the replacement.
            let replacement = register_worker_in(
                tx,
                &self.deployment,
                slot,
                None,
                &flow_model::native_lifecycle::WorkerHost::detect(),
            )?;
            policy.workers.insert(replacement.clone(), facts);
            let bytes = policy.encode_for_activation()?;
            let revision = placement::publish_locked(
                tx,
                &self.deployment,
                Some(grant.placement_revision),
                &policy,
                &bytes,
                true,
            )?;
            Ok((revision, assign(tx, grant, &replacement, revision)?))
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
        self.command(|tx| admit_in(tx, &self.deployment, request, grant))
    }
}

pub(super) fn admit_in(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    request: protected::ClaimRequest<'_>,
    grant: DomainGrant<'_>,
) -> Result<Option<Admission>, Error> {
    let admission = request.decide(tx, deployment)?;
    if let Some(admission) = &admission {
        let digest = grant_digest(grant, &admission.fence, &admission.predecessors)?;
        tx.execute(
            "INSERT INTO flow_native_v1.scheduling_domain_admission (attempt, domain, generation, grant_digest)
             VALUES ($1,$2,$3,$4)",
            &[&admission.fence.attempt, &grant.domain, &grant.generation, &digest],
        )?;
    }
    Ok(admission)
}

pub(super) fn grant_digest(
    grant: DomainGrant<'_>,
    fence: &Fence,
    predecessors: &[PredecessorEvidence],
) -> Result<String, Error> {
    let bytes = serde_json::to_vec(&(
        "owned-scalar-domain-admission-v1",
        grant.domain,
        grant.generation,
        grant.placement_revision,
        fence,
        predecessors,
    ))
    .map_err(|_| Error::Invariant)?;
    Ok(flow_model::identity::blob_digest(&bytes))
}

pub(super) fn claim_request<'a>(
    id: &'a InvocationId,
    worker: &'a str,
    lease_ms: u32,
    grant: DomainGrant<'a>,
) -> Result<protected::ClaimRequest<'a>, Error> {
    validate_grant(grant)?;
    validate(id.run == flow_store::native_task::local_preview::RUN)?;
    protected::ClaimRequest::new(
        id,
        worker,
        lease_ms,
        protected::ClaimRoute::OwnedOrdinary(grant),
    )?
    .ok_or_else(|| Rejection::Invalid.into())
}

fn validate_grant(grant: DomainGrant<'_>) -> Result<(), Error> {
    validate(valid_key(grant.domain) && grant.placement_revision > 0 && grant.generation > 0)
}
