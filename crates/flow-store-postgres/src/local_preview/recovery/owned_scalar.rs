//! Passive validation of settled owned scalar graphs under original authority.

use super::*;
use flow_core::worker_policy::prebound::check_accepted;

pub(in crate::local_preview) fn read(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    active: bool,
) -> Result<Vec<TaskSnapshot>, Error> {
    let origin = passive_origin(tx, deployment, active)?;
    validate(
        !outbox::local_history_bound(tx)?
            && !ordered_consumption::present(tx)?
            && !has_link(tx)?
            && !ordinary_object::exists(tx)?
            && !ordinary_deferral::has_evidence(tx)?
            && !stock_named::present(tx)?
            && tx
                .query_one(include_str!("../recovery.sql"), &[&false, &true, &false])?
                .try_get(0)?
            && tx
                .query_one(
                    include_str!("owned_scalar.sql"),
                    &[&origin.incarnation, &output_contract()],
                )?
                .try_get(0)?,
    )?;
    restore::validate_task_history(tx, &origin)?;
    let tasks = read_tasks(tx, &origin, None)?;
    let names: BTreeSet<_> = tasks.iter().map(|task| task.name.clone()).collect();
    let graph = tx.query_one("SELECT min(revision) FROM flow_native_v1.invocation", &[])?;
    let revision: &str = graph.try_get(0)?;
    let retained = owned_domain::read_placement(tx)?;
    let initial = read_policy(&placement::read_policy(tx, owned_domain::INITIAL_REVISION)?)?;
    validate_domains(tx, &retained, &initial)?;
    validate_roster(tx, &origin, &initial, &names, revision)?;
    Ok(tasks)
}

fn read_policy(bytes: &[u8]) -> Result<PolicySnapshot, Error> {
    let policy = PolicySnapshot::decode_retained(bytes).map_err(|_| Error::Invariant)?;
    validate(policy.encode_for_activation()? == bytes)?;
    Ok(policy)
}

fn validate_domains(
    tx: &mut Transaction<'_>,
    retained: &OwnedPlacement,
    initial: &PolicySnapshot,
) -> Result<(), Error> {
    for (name, domain) in &retained.domains {
        let pin = tx.query_one(
            "SELECT d.plan_digest, g.owner
             FROM flow_native_v1.scheduling_domain d
             JOIN flow_native_v1.scheduling_domain_generation g USING (domain)
             WHERE d.domain = $1 AND g.generation = 1",
            &[name],
        )?;
        let owner: Option<&str> = pin.try_get(1)?;
        let original_worker = initial
            .workers
            .iter()
            .find_map(|(id, facts)| (facts.slot == domain.initial_slot).then_some(id.as_str()));
        validate(
            !domain.members.is_empty()
                && owner == original_worker
                && domain.state.owner.as_ref().is_none_or(|owner| {
                    domain
                        .state
                        .eligible_slots
                        .iter()
                        .any(|slot| retained.workers.get(slot) == Some(owner))
                })
                && owned_domain::plan_digest(
                    tx,
                    name,
                    &domain.initial_slot,
                    &domain.state.eligible_slots,
                    &domain
                        .members
                        .iter()
                        .map(String::as_str)
                        .collect::<Vec<_>>(),
                )? == pin.try_get::<_, &str>(0)?,
        )?;
        let mut common: BTreeSet<_> = initial
            .workers
            .values()
            .map(|facts| facts.slot.as_str())
            .chain(initial.offline_profiles.keys().map(String::as_str))
            .collect();
        for task in tx.query(
            "SELECT i.task, i.definition, i.placement
             FROM flow_native_v1.scheduling_domain_member m
             JOIN flow_native_v1.invocation i USING (run, revision, task)
             WHERE m.domain = $1",
            &[name],
        )? {
            let candidates = initial
                // Owned domains carry no runtime requirements (the runner refuses them).
                .discover_task(
                    task.try_get(0)?,
                    task.try_get(1)?,
                    task.try_get(2)?,
                    &BTreeMap::new(),
                )
                .map_err(|_| Error::Invariant)?;
            let compatible: BTreeSet<_> = candidates
                .compatible_registered_workers
                .iter()
                .map(|id| initial.workers[id].slot.as_str())
                .chain(
                    candidates
                        .offline_profiles
                        .iter()
                        .filter(|row| row.compatible)
                        .map(|row| row.worker_slot.as_str()),
                )
                .collect();
            common.retain(|slot| compatible.contains(slot));
        }
        validate(
            common.contains(domain.initial_slot.as_str())
                && common
                    .into_iter()
                    .eq(domain.state.eligible_slots.iter().map(String::as_str)),
        )?;
    }
    Ok(())
}

fn validate_roster(
    tx: &mut Transaction<'_>,
    origin: &Deployment,
    initial: &PolicySnapshot,
    tasks: &BTreeSet<String>,
    graph: &str,
) -> Result<(), Error> {
    tx.batch_execute(
        "DECLARE owned_roster NO SCROLL CURSOR FOR
         SELECT revision, snapshot FROM flow_native_v1.placement_policy ORDER BY revision",
    )?;
    let mut previous = None;
    loop {
        let rows = tx.query("FETCH FORWARD 8 FROM owned_roster", &[])?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            let revision: i64 = row.try_get(0)?;
            let bytes: &[u8] = row.try_get(1)?;
            let policy = read_policy(bytes)?;
            validate(&policy.tasks == tasks)?;
            policy.verify_offline_definitions(graph)?;
            for (id, facts) in &policy.workers {
                validate(
                    facts.supported.len() == tasks.len()
                        && facts
                            .supported
                            .iter()
                            .all(|def| def.revision == graph && tasks.contains(&def.task))
                        && placement::read_registered_slot(tx, origin, id, false)? == facts.slot,
                )?;
            }
            let registered: Vec<_> = policy.workers.keys().map(String::as_str).collect();
            validate(
                tx.query_one(
                    "SELECT NOT EXISTS (
                   SELECT 1 FROM flow_native_v1.scheduling_domain_generation g
                   JOIN flow_native_v1.scheduling_domain d USING (domain)
                   JOIN flow_native_v1.worker w ON w.incarnation = g.owner
                   WHERE g.placement_revision = $1
                     AND (NOT (g.owner = ANY($2)) OR NOT (w.logical_id = ANY(d.eligible_slots)))
                 )",
                    &[&revision, &registered],
                )?
                .try_get(0)?,
            )?;
            if let Some(prior) = previous {
                let event = tx
                    .query_opt(
                        "SELECT g.owner, p.owner FROM flow_native_v1.scheduling_domain_generation g
                     JOIN flow_native_v1.scheduling_domain_generation p
                       ON (p.domain, p.generation) = (g.domain, g.generation - 1)
                     WHERE g.placement_revision = $1 AND g.registered",
                        &[&revision],
                    )?
                    .ok_or(Error::Invariant)?;
                validate_roster_transition(prior, &policy, initial, bytes, &event)?;
            }
            for claim in tx.query(
                "SELECT i.definition, i.placement, a.worker, w.logical_id, a.id, a.epoch,
                        a.run, a.revision, a.task, d.domain, d.generation, d.grant_digest, i.predecessors
                 FROM flow_native_v1.attempt a JOIN flow_native_v1.invocation i USING (run, revision, task)
                 JOIN flow_native_v1.worker w ON w.incarnation = a.worker
                 JOIN flow_native_v1.scheduling_domain_admission d ON d.attempt = a.id
                 WHERE a.placement_revision = $1",
                &[&revision],
            )? {
                let fence = Fence {
                    deployment: origin.clone(),
                    invocation: InvocationId { run: claim.try_get(6)?, revision: claim.try_get(7)?, task: claim.try_get(8)? },
                    epoch: claim.try_get(5)?,
                    attempt: claim.try_get(4)?,
                    worker_incarnation: claim.try_get(2)?,
                };
                let grant = DomainGrant {
                    domain: claim.try_get(9)?, generation: claim.try_get(10)?, placement_revision: revision,
                };
                let parents: Vec<String> = claim.try_get(12)?;
                let evidence = predecessors::successful(tx, &fence.invocation, &parents)?
                    .ok_or(Error::Invariant)?;
                validate(owned_domain::grant_digest(grant, &fence, &evidence)? == claim.try_get::<_, &str>(11)?)?;
                validate(check_accepted(bytes, claim.try_get(1)?, claim.try_get(0)?,
                                        claim.try_get(2)?, claim.try_get(3)?).is_ok())?;
            }
            previous = Some(policy);
        }
    }
    tx.batch_execute("CLOSE owned_roster")?;
    Ok(())
}

fn validate_roster_transition(
    mut prior: PolicySnapshot,
    current: &PolicySnapshot,
    initial: &PolicySnapshot,
    bytes: &[u8],
    event: &Row,
) -> Result<(), Error> {
    let mut added = current
        .workers
        .iter()
        .filter(|(id, _)| !prior.workers.contains_key(*id));
    let (owner, profile) = added.next().ok_or(Error::Invariant)?;
    validate(added.next().is_none() && !initial.workers.contains_key(owner))?;
    validate(event.try_get::<_, &str>(0)? == owner)?;
    let retained_profile = if let Some(profile) = prior.offline_profiles.remove(&profile.slot) {
        Some(profile)
    } else {
        let incumbent: &str = event
            .try_get::<_, Option<&str>>(1)?
            .ok_or(Error::Invariant)?;
        prior.workers.remove(incumbent)
    };
    validate(retained_profile.as_ref() == Some(profile))?;
    prior.workers.insert(owner.clone(), profile.clone());
    validate(prior.encode_for_activation()? == bytes)
}
