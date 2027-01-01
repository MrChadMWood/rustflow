//! Worker capability, routing policy, owned domains and the two
//! compatibility questions (`WP:17-22`): which workers can run this task,
//! and which tasks can this worker run. Every answer comes from the guard
//! functions the claim itself runs ([`crate::decide::verdicts`] and
//! [`crate::eligibility::evaluate`]), never from a second description.
//!
//! Placement writes (policy publication, domain assignment, capability
//! change) take the deployment lock exclusively. A claim holds that lock
//! shared while it reads the placement rows, so every claim is ordered
//! entirely before or entirely after each placement write (`P36`).

use crate::decide::{self, Verdict};
use crate::eligibility::{self, Eligibility, Ineligibility, PolicySpec};
use crate::plan::Diagnostic;
use crate::{Engine, Error, MAX_CAPABILITY_BYTES, Result, capability_revision, committed, require};
use flow_model::native_task::{InvocationId, MAX_DISCOVERY_PAGE, Rejection, valid_key};
use flow_store_api::*;

/// The result of a policy publication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Published {
    pub generation: i64,
    pub revision: String,
    /// The identical policy was already current; nothing was written.
    pub replayed: bool,
    /// Group names the policy references without defining. Plans may
    /// declare their members; until one does they select nothing.
    pub undefined_groups: Vec<String>,
}

/// One worker's answer for one task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerVerdict {
    pub worker: WorkerRow,
    /// Guards 5 and 6 evaluated for this worker.
    pub eligibility: Eligibility,
    /// Every guard's verdict for this worker, in guard order.
    pub guards: Vec<(&'static str, Verdict)>,
}

impl WorkerVerdict {
    /// Guards 5 and 6 admit: the worker may run this task.
    pub fn eligible(&self) -> bool {
        self.guard("5 ") && self.guard("6 ")
    }

    /// Guard 1 admits: the worker is registered under the current
    /// incarnation and is not draining.
    pub fn admitting(&self) -> bool {
        self.guard("1 ")
    }

    fn guard(&self, prefix: &str) -> bool {
        self.guards
            .iter()
            .any(|(name, verdict)| name.starts_with(prefix) && *verdict == Verdict::Admit)
    }

    /// The verdict a claim by this worker would act on now.
    pub fn verdict(&self) -> &Verdict {
        self.guards
            .iter()
            .map(|(_, verdict)| verdict)
            .find(|verdict| **verdict != Verdict::Admit)
            .unwrap_or(&Verdict::Admit)
    }
}

/// Which registered workers can run a task, and what excludes the others.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskExplanation {
    pub invocation: InvocationRow,
    pub policy: Option<PolicyRow>,
    /// The owned domain of the task with its current owner row, if any.
    pub domain: Option<(String, Option<DomainRow>)>,
    /// Task groups the task belongs to under the current policy.
    pub groups: Vec<String>,
    /// Live workers ([`crate::worker_live`]) of the current deployment
    /// incarnation after `after`, by incarnation.
    pub workers: Vec<WorkerVerdict>,
    /// Workers of the page that are not candidates because they exited or
    /// their heartbeat expired, with `"exited"` or `"expired"`.
    pub ignored: Vec<(WorkerRow, &'static str)>,
    /// Pass as `after` to continue; `None` when every worker was examined.
    pub next: Option<String>,
}

/// One task of a run from one worker's point of view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskView {
    pub invocation: InvocationRow,
    pub eligibility: Eligibility,
    /// `Some` when guard 6 refuses this worker.
    pub domain_refusal: Option<decide::Refusal>,
}

/// Which tasks a worker can run, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerInspection {
    pub worker: WorkerRow,
    pub capability: Option<String>,
    pub profile: std::result::Result<eligibility::WorkerProfile, String>,
    pub policy: Option<PolicyRow>,
    /// Domains whose current owner is this incarnation.
    pub owns: Vec<DomainRow>,
    /// With a run: its tasks after `after`, in task order.
    pub tasks: Vec<TaskView>,
    pub next: Option<String>,
    /// [`crate::worker_live`] at the read's backend time.
    pub live: bool,
    /// For every maintenance kind, why this worker may not claim its job
    /// (`None`: it may), under this handle's maintenance settings.
    pub maintenance: Vec<(
        MaintenanceKind,
        Option<crate::maintenance::MaintenanceRefusal>,
    )>,
}

fn invalid(code: &'static str, message: impl Into<String>) -> Error {
    Error::Invalid(vec![Diagnostic {
        code,
        task: None,
        message: message.into(),
    }])
}

impl<S: Store> Engine<S> {
    /// The document of a capability revision.
    pub fn capability(&mut self, revision: &str) -> Result<Option<String>> {
        require(flow_model::native_task::valid_digest(revision))?;
        Ok(self.store.begin(Intent::Read)?.load_capability(revision)?)
    }

    /// Accept a new capability document for a registered worker. The change
    /// is a new capability revision: claims from the next commit on use it;
    /// attempts already admitted keep the revision they recorded. Returns
    /// the current revision, or `None` when no such worker exists.
    pub fn update_capability(
        &mut self,
        incarnation: &str,
        capability: &str,
    ) -> Result<Option<String>> {
        require(
            valid_key(incarnation)
                && !capability.is_empty()
                && capability.len() <= MAX_CAPABILITY_BYTES,
        )?;
        let mut tx = self.store.begin(Intent::Write)?;
        let (row, _) = tx.lock_deployment()?;
        Self::active(&self.deployment, &row)?;
        let Some(worker) = tx.load_worker(incarnation)? else {
            return Ok(None);
        };
        if worker.deployment_incarnation != row.incarnation {
            return Err(Rejection::Stale.into());
        }
        let revision = capability_revision(capability);
        if worker.capability_revision == revision {
            return Ok(Some(revision));
        }
        tx.apply(vec![
            Mutation::InsertCapability(CapabilityRow {
                revision: revision.clone(),
                document: capability.to_owned(),
            }),
            Mutation::SetWorkerCapability {
                incarnation: incarnation.to_owned(),
                expect_revision: worker.capability_revision,
                revision: revision.clone(),
            },
        ])?;
        committed(tx)?;
        Ok(Some(revision))
    }

    /// Publish a routing policy as the next generation. The identical
    /// policy replays. With `expect_generation`, a different current
    /// generation is a conflict, so concurrent editors cannot overwrite each
    /// other. Admitted attempts keep the generation they recorded. A policy
    /// an applied project manages is refused with
    /// `RESOURCE_MANAGED_BY_PROJECT`; see
    /// [`Engine::publish_policy_overriding_project`].
    pub fn publish_policy(
        &mut self,
        spec: &PolicySpec,
        expect_generation: Option<i64>,
    ) -> Result<Published> {
        self.publish(spec, expect_generation, false)
    }

    /// As [`Engine::publish_policy`], also over the policy an applied
    /// project manages (`rflow policy publish --override-project`). The new
    /// generation is the record of the override: that project's next plan
    /// shows its policy `drifted` and its apply restores the project's.
    pub fn publish_policy_overriding_project(
        &mut self,
        spec: &PolicySpec,
        expect_generation: Option<i64>,
    ) -> Result<Published> {
        self.publish(spec, expect_generation, true)
    }

    fn publish(
        &mut self,
        spec: &PolicySpec,
        expect_generation: Option<i64>,
        override_project: bool,
    ) -> Result<Published> {
        let diagnostics = spec.validate();
        if !diagnostics.is_empty() {
            return Err(Error::Invalid(diagnostics));
        }
        let undefined_groups = spec.undefined_groups().into_iter().collect();
        let mut tx = self.store.begin(Intent::Write)?;
        let (row, now_ms) = tx.lock_deployment()?;
        Self::active(&self.deployment, &row)?;
        let head = tx.load_policy()?;
        let current = head.as_ref().map_or(0, |head| head.policy.generation);
        if let Some(head) = &head
            && head.policy.revision == spec.revision()
        {
            return Ok(Published {
                generation: current,
                revision: head.policy.revision.clone(),
                replayed: true,
                undefined_groups,
            });
        }
        if expect_generation.is_some_and(|expected| expected != current) {
            return Err(Rejection::Conflict.into());
        }
        if !override_project
            && let Some(row) =
                tx.load_resource(ResourceKind::RoutePolicy, crate::project::SINGLETON)?
            && row.managed_by != MANAGED_DIRECT
        {
            return Err(crate::project::refusal(
                crate::project::RESOURCE_MANAGED_BY_PROJECT,
                format!(
                    "the routing policy is managed by {}; change the project and apply it, \
                     or pass --override-project (its next plan shows the policy drifted)",
                    row.managed_by
                ),
            ));
        }
        let generation = current + 1;
        let (policy, groups) = spec.rows(generation, now_ms);
        let revision = policy.revision.clone();
        let mut mutations = vec![Mutation::InsertPolicy(policy)];
        mutations.extend(groups.into_iter().map(Mutation::InsertTaskGroup));
        tx.apply(mutations)?;
        committed(tx)?;
        Ok(Published {
            generation,
            revision,
            replayed: false,
            undefined_groups,
        })
    }

    /// The current policy, or `None` before the first publication.
    pub fn policy(&mut self) -> Result<Option<(PolicyRow, PolicySpec)>> {
        let head = self.store.begin(Intent::Read)?.load_policy()?;
        head.map(|head| {
            PolicySpec::from_head(&head)
                .map(|spec| (head.policy, spec))
                .ok_or_else(|| {
                    StoreError::Corrupt("stored policy does not match its revision".into()).into()
                })
        })
        .transpose()
    }

    /// Every owned domain row, by name.
    pub fn domains(&mut self) -> Result<Vec<DomainRow>> {
        Ok(self.store.begin(Intent::Read)?.load_domains()?)
    }

    /// Make `owner` the admitting owner of a domain of the current policy
    /// under a new generation, or release it (`None`). From this commit on
    /// the previous owner admits none of the domain's tasks; attempts it
    /// already holds keep their fences and complete or expire as usual, and
    /// the new owner cannot claim them while they run. The owner must be a
    /// registered, non-draining worker of the current incarnation that is
    /// eligible for every task the policy places in the domain
    /// (`DOMAIN_WITHOUT_COMMON_PROFILE` otherwise). Assigning the current
    /// owner again replays.
    pub fn assign_domain(&mut self, domain: &str, owner: Option<&str>) -> Result<DomainRow> {
        require(valid_key(domain) && owner.is_none_or(valid_key))?;
        let mut tx = self.store.begin(Intent::Write)?;
        let (row, now_ms) = tx.lock_deployment()?;
        Self::active(&self.deployment, &row)?;
        let head = tx.load_policy()?;
        let spec = match &head {
            Some(head) => PolicySpec::from_head(head).ok_or_else(|| {
                StoreError::Corrupt("stored policy does not match its revision".into())
            })?,
            None => PolicySpec::default(),
        };
        let Some(members) = eligibility::domain_members(&spec, domain) else {
            return Err(invalid(
                "UNKNOWN_DOMAIN",
                format!("the current policy defines no domain {domain}"),
            ));
        };
        let current = tx
            .load_domains()?
            .into_iter()
            .find(|row| row.name == domain);
        if current
            .as_ref()
            .is_some_and(|row| row.owner.as_deref() == owner)
        {
            return Ok(current.expect("checked"));
        }
        if let Some(owner) = owner {
            let Some(worker) = tx.load_worker(owner)? else {
                return Err(invalid(
                    "UNKNOWN_WORKER",
                    format!("no worker {owner} in this deployment"),
                ));
            };
            if worker.deployment_incarnation != row.incarnation
                || worker.drain_requested_at_ms.is_some()
                || worker.exited_at_ms.is_some()
            {
                return Err(invalid(
                    "WORKER_NOT_ADMITTING",
                    format!("worker {owner} is draining, exited or of an earlier incarnation"),
                ));
            }
            let placement = PlacementContext {
                capability: tx.load_capability(&worker.capability_revision)?,
                policy: head.clone(),
                domains: Vec::new(),
            };
            let mut found = Vec::new();
            for task in &members {
                // A policy-level member with no plan declarations, any
                // definition, the default queue. Plan requirements are
                // checked when a task is claimed.
                let probe = probe_invocation(task);
                let mut verdict = eligibility::evaluate(&probe, &worker, &placement);
                verdict.reasons.retain(|reason| {
                    !matches!(
                        reason,
                        Ineligibility::QueueNotServed(_) | Ineligibility::UnsupportedDefinition
                    )
                });
                if !verdict.reasons.is_empty() {
                    found.push(Diagnostic {
                        code: "DOMAIN_WITHOUT_COMMON_PROFILE",
                        task: Some(task.clone()),
                        message: format!(
                            "worker {owner} cannot run domain member {task}: {}",
                            verdict
                                .reasons
                                .iter()
                                .map(ToString::to_string)
                                .collect::<Vec<_>>()
                                .join(", ")
                        ),
                    });
                }
            }
            if !found.is_empty() {
                return Err(Error::Invalid(found));
            }
        }
        let next = DomainRow {
            name: domain.to_owned(),
            generation: current.as_ref().map_or(1, |row| row.generation + 1),
            owner: owner.map(str::to_owned),
            changed_at_ms: now_ms,
        };
        tx.apply(vec![
            Mutation::PutDomain {
                expect_generation: current.map(|row| row.generation),
                row: next.clone(),
            },
            Mutation::InsertDomainGeneration(next.clone()),
        ])?;
        committed(tx)?;
        Ok(next)
    }

    /// Which workers of the current incarnation can run `id`, and why the
    /// others cannot, from the claim guards in one read transaction.
    pub fn explain_task(
        &mut self,
        id: &InvocationId,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Option<TaskExplanation>> {
        require(
            id.is_valid()
                && after.is_none_or(valid_key)
                && (1..=MAX_DISCOVERY_PAGE).contains(&limit),
        )?;
        let mut tx = self.store.begin(Intent::Read)?;
        let Some(mut ctx) = tx.load_claim_context(&ClaimSelector {
            worker_incarnation: "-".to_owned(),
            queues: Vec::new(),
            only: Some(id.clone()),
            after: None,
            due_by_ms: None,
        })?
        else {
            return Ok(None);
        };
        Self::load_inputs(&mut tx, &mut ctx, self.limits.port_slices)?;
        Self::load_scopes(&mut tx, &mut ctx)?;
        crate::runs::ClaimLimits::default().fill(&mut tx, &mut ctx)?;
        ctx.placement = Self::load_placement(&mut tx, None)?;
        let page = tx.load_workers(after, limit)?;
        let next = (page.len() == limit as usize)
            .then(|| page.last().map(|row| row.incarnation.clone()))
            .flatten();
        let mut workers = Vec::new();
        let mut ignored = Vec::new();
        let mut summary = None;
        for worker in page {
            if worker.deployment_incarnation != ctx.deployment.incarnation {
                continue;
            }
            if !crate::worker_live(&worker, ctx.now_ms) {
                let why = if worker.exited_at_ms.is_some() {
                    "exited"
                } else {
                    "expired"
                };
                ignored.push((worker, why));
                continue;
            }
            ctx.placement.capability = tx.load_capability(&worker.capability_revision)?;
            ctx.worker = Some(worker.clone());
            let eligibility = eligibility::evaluate(&ctx.invocation, &worker, &ctx.placement);
            summary.get_or_insert_with(|| (eligibility.domain.clone(), eligibility.groups.clone()));
            workers.push(WorkerVerdict {
                guards: decide::verdicts(&ctx),
                eligibility,
                worker,
            });
        }
        let (domain, groups) = match summary {
            Some(found) => found,
            None => {
                // No worker: evaluate membership with an empty profile.
                let nobody = WorkerRow {
                    incarnation: "-".to_owned(),
                    deployment_incarnation: ctx.deployment.incarnation.clone(),
                    logical_id: "-".to_owned(),
                    host: "-".to_owned(),
                    registered_at_ms: 0,
                    capability_revision: String::new(),
                    drain_requested_at_ms: None,
                    last_seen_at_ms: 0,
                    named: false,
                    exited_at_ms: None,
                };
                let mut placement = ctx.placement.clone();
                placement.capability = Some("{}".to_owned());
                let found = eligibility::evaluate(&ctx.invocation, &nobody, &placement);
                (found.domain, found.groups)
            }
        };
        let domain = domain.map(|name| {
            let row = ctx
                .placement
                .domains
                .iter()
                .find(|row| row.name == name)
                .cloned();
            (name, row)
        });
        Ok(Some(TaskExplanation {
            invocation: ctx.invocation,
            policy: ctx.placement.policy.map(|head| head.policy),
            domain,
            groups,
            workers,
            ignored,
            next,
        }))
    }

    /// A worker's accepted capability, the policy it is judged by, the
    /// domains it owns and, with `run`, guards 5 and 6 for each of the
    /// run's tasks after `after`.
    pub fn inspect_worker(
        &mut self,
        incarnation: &str,
        run: Option<&str>,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Option<WorkerInspection>> {
        require(
            valid_key(incarnation)
                && run.is_none_or(valid_key)
                && after.is_none_or(valid_key)
                && (1..=MAX_DISCOVERY_PAGE).contains(&limit),
        )?;
        let mut tx = self.store.begin(Intent::Read)?;
        let (_, now_ms) = tx.load_deployment()?;
        let Some(worker) = tx.load_worker(incarnation)? else {
            return Ok(None);
        };
        let placement = Self::load_placement(&mut tx, Some(&worker))?;
        let mut tasks = Vec::new();
        let mut next = None;
        if let Some(run) = run {
            let page = tx.load_run_page(run, after, limit)?;
            if page.tasks.len() == limit as usize {
                next = page.tasks.last().map(|(row, _)| row.id.task.clone());
            }
            for (invocation, _) in page.tasks {
                let eligibility = eligibility::evaluate(&invocation, &worker, &placement);
                let domain_refusal = eligibility.domain.as_deref().and_then(|domain| {
                    eligibility::domain_owner(domain, &placement.domains, &worker).map(|row| {
                        decide::Refusal::NotDomainOwner {
                            domain: domain.to_owned(),
                            generation: row.map(|row| row.generation),
                            owner: row.and_then(|row| row.owner.clone()),
                        }
                    })
                });
                tasks.push(TaskView {
                    invocation,
                    eligibility,
                    domain_refusal,
                });
            }
        }
        let profile = placement
            .capability
            .as_deref()
            .map_or(Err("capability revision is not stored".to_owned()), |doc| {
                eligibility::WorkerProfile::parse(doc)
            });
        Ok(Some(WorkerInspection {
            maintenance: crate::maintenance::refusals(&profile, &self.maintenance),
            owns: placement
                .domains
                .iter()
                .filter(|row| row.owner.as_deref() == Some(worker.incarnation.as_str()))
                .cloned()
                .collect(),
            profile,
            capability: placement.capability,
            policy: placement.policy.map(|head| head.policy),
            live: crate::worker_live(&worker, now_ms),
            worker,
            tasks,
            next,
        }))
    }
}

/// A stand-in invocation of a policy-level domain member: no plan
/// declarations, its definition unknown (any worker supports it), the
/// default queue.
fn probe_invocation(task: &str) -> InvocationRow {
    InvocationRow {
        id: InvocationId {
            run: "-".to_owned(),
            revision: "-".to_owned(),
            task: task.to_owned(),
        },
        state: InvocationState::Waiting,
        epoch: 0,
        retries_used: 0,
        not_before_ms: 0,
        deadline_at_ms: None,
        attempt_timeout_ms: None,
        definition: String::new(),
        inputs: String::new(),
        output_contract: String::new(),
        output_slots: "[]".to_owned(),
        loss_policy: flow_model::native_task::LossPolicy::Hold,
        queue: crate::plan::DEFAULT_QUEUE.to_owned(),
        trigger_rule: TriggerRule::AllSuccess,
        retry: None,
        failure: None,
        cancel_requested: false,
        writes: "[]".to_owned(),
        once: false,
        placement: "{}".to_owned(),
        checkpoint: None,
        assets: "{}".to_owned(),
        gate: "{}".to_owned(),
    }
}
