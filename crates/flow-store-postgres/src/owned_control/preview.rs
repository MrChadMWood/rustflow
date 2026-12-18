//! Owned SQL for installed ordinary scalar and placed previews.

use super::*;
use flow_model::preview_submission::{
    PreviewSubmission, TerminalRules, validate_scalar_preview_plan,
};
use flow_store::native_task::local_preview::{
    DeferralWork, OrdinaryInputBindings, READY_PAGE, RUN, TaskSnapshot, output_contract,
};
use std::collections::{BTreeMap, BTreeSet};

// Bound predecessor checks per worker exchange independently of plan size.
const READY_CANDIDATES_PER_PAGE: u32 = 32;

pub struct PreviewSchedule<'a> {
    pub deadlines: &'a BTreeMap<String, i64>,
    pub checkpoint_root: Option<&'a InvocationId>,
    pub terminal_rules: &'a TerminalRules,
    /// Declared once-only scopes by task; empty for an ordinary plan.
    pub once: &'a flow_store::native_task::PreviewOnceScopes,
}

fn require_placed_scalar(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
) -> Result<(), Error> {
    local_preview::require_unlinked_preview(tx, deployment)?;
    if ordinary_deferral::root(tx)?.is_some()
        || ordinary_object::exists(tx)?
        || local_preview::stock_named::present(tx)?
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

impl Control {
    /// A reopened cohort may finish old admissions, but it cannot adopt new
    /// grants. Ignore ready work whose original owner was drained or replaced.
    pub fn owned_preview_has_work(
        &mut self,
        cohort: &OwnedPlacement,
        until: Instant,
    ) -> Result<bool, Error> {
        self.snapshot(until, |tx, deployment| {
            let current = owned_domain::read_placement(tx)?;
            if current.revision != cohort.revision {
                return Ok(false);
            }
            let mut uncovered = BTreeSet::new();
            let mut admitting = false;
            for (name, domain) in &cohort.domains {
                if !domain.state.draining
                    && domain.state.owner.is_some()
                    && current
                        .domains
                        .get(name)
                        .is_some_and(|now| now.state == domain.state)
                {
                    admitting = true;
                } else {
                    uncovered.extend(domain.members.iter().cloned());
                }
            }
            if admitting {
                local_preview::has_work_in(tx, deployment, &uncovered)
            } else {
                Ok(false)
            }
        })
    }

    /// Claim from an explicitly owned ordinary domain with a bounded exchange.
    /// A stale or draining grant is a miss and does not hand out a task fence.
    pub fn claim_owned_ordinary(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
        grant: DomainGrant<'_>,
        until: Instant,
    ) -> Result<Option<Admission>, Error> {
        let request = owned_domain::claim_request(id, worker, lease_ms, grant)?;
        self.command(until, |tx, deployment| {
            owned_domain::admit_in(tx, deployment, request, grant)
        })
    }

    /// Bind a launcher owner before any worker can claim. Fresh schema and
    /// plan commit together; resume verifies the supplied exact graph and the
    /// active incarnation in one read-only snapshot.
    pub fn open_scalar_preview(
        path: &Path,
        config: &Config,
        tasks: &[PreviewSubmission<'_>],
        inputs: Option<&OrdinaryInputBindings>,
        schedule: PreviewSchedule<'_>,
        fresh: bool,
        until: Instant,
    ) -> Result<Self, Error> {
        let PreviewSchedule {
            deadlines,
            checkpoint_root,
            terminal_rules,
            once,
        } = schedule;
        let once = (!once.is_empty()).then_some(once);
        if !terminal_rules.is_empty() {
            // The scalar launcher still seals DATA bindings for the graph as a
            // whole. Validation below requires each terminal task's own input
            // digest to be empty; ordinary siblings may still have inputs.
            validate(deadlines.is_empty() && checkpoint_root.is_none())?;
            local_preview::validate_control_plan(tasks, terminal_rules)?;
        } else if let Some(root) = checkpoint_root {
            validate(inputs.is_none())?;
            ordinary_deferral::validate_plan(tasks, deadlines, root)?;
        } else {
            validate_scalar_preview_plan(tasks)?;
        }
        validate(
            tasks[0].invocation.id.run == RUN
                && tasks[0].invocation.output_contract == output_contract()
                && (inputs.is_none()
                    || (deadlines.is_empty()
                        && tasks
                            .iter()
                            .all(|task| task.invocation.loss_policy == LossPolicy::Hold)))
                && deadlines.iter().all(|(name, &cutoff)| {
                    cutoff > 0
                        && tasks.iter().any(|task| {
                            task.invocation.id.task == *name
                                && task.invocation.loss_policy == LossPolicy::Hold
                                && task.retry.is_none()
                        })
                }),
        )?;
        let mut session = Session::connect_peer(PeerStartup::legacy_fixture(path, config), until)?;
        let deployment = if fresh {
            session.transaction(
                until,
                "START TRANSACTION ISOLATION LEVEL READ COMMITTED",
                WRITE_SETTINGS,
                |tx| {
                    let deployment = local_preview::initialize_preview(tx, None)?;
                    local_preview::submit_plan_in(
                        tx,
                        &deployment,
                        tasks,
                        inputs,
                        deadlines,
                        checkpoint_root,
                        terminal_rules,
                        once,
                    )?;
                    Ok(deployment)
                },
            )?
        } else {
            session.transaction(
                until,
                "START TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
                READ_SETTINGS,
                |tx| {
                    local_preview::require_preview_server(tx)?;
                    let deployment = local_preview::preview_deployment(tx)?;
                    verify_attach_format(tx)?;
                    local_preview::verify_plan_in(
                        tx,
                        &deployment,
                        tasks,
                        inputs,
                        deadlines,
                        checkpoint_root,
                        terminal_rules,
                        once,
                    )?;
                    Ok(deployment)
                },
            )?
        };
        Ok(Self {
            deployment,
            session: Some(session),
            retain_on_stale: false,
            report: None,
        })
    }

    pub fn deployment(&self) -> &Deployment {
        &self.deployment
    }

    pub fn register_preview_worker(
        &mut self,
        worker: &str,
        until: Instant,
    ) -> Result<String, Error> {
        self.register_preview_worker_on(
            worker,
            &flow_model::native_lifecycle::WorkerHost::detect(),
            until,
        )
    }

    /// Register one slot of a local process group with its detected host.
    pub fn register_preview_worker_slot(
        &mut self,
        worker: &str,
        (index, count): (usize, usize),
        until: Instant,
    ) -> Result<String, Error> {
        let host = flow_model::native_lifecycle::WorkerHost::detect_slot(index, count);
        validate(host.slot.is_some())?;
        self.register_preview_worker_on(worker, &host, until)
    }

    fn register_preview_worker_on(
        &mut self,
        worker: &str,
        host: &flow_model::native_lifecycle::WorkerHost,
        until: Instant,
    ) -> Result<String, Error> {
        validate(valid_key(worker))?;
        self.command(until, |tx, deployment| {
            register_worker_in(tx, deployment, worker, None, host)
        })
    }

    pub fn preview_ready(
        &mut self,
        after: Option<&InvocationId>,
        until: Instant,
    ) -> Result<ReadyPage, Error> {
        validate(after.is_none_or(InvocationId::is_valid))?;
        self.snapshot(until, |tx, _| {
            require_active_snapshot(tx)?;
            let mut page = ready_page(
                tx,
                include_str!("../ready.sql"),
                after,
                READY_CANDIDATES_PER_PAGE,
            )?;
            // Declared once-only tasks are not in the ordinary ready index;
            // offer their first admission with the final ordinary page.
            if page.next.is_none() {
                page.ready.extend(local_preview::once_ready(tx)?);
            }
            Ok(page)
        })
    }

    pub fn preview_deferral_work(
        &mut self,
        root: &InvocationId,
        until: Instant,
    ) -> Result<DeferralWork, Error> {
        self.snapshot(until, |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            ordinary_deferral::work(tx, deployment, root)
        })
    }

    pub fn claim_preview_continuation(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
        expected_policy: Option<i64>,
        until: Instant,
    ) -> Result<Option<(Admission, Vec<u8>)>, Error> {
        self.command(until, |tx, deployment| {
            ordinary_deferral::claim(tx, deployment, id, worker, lease_ms, expected_policy)
        })
    }

    pub fn preview_expired(&mut self, until: Instant) -> Result<Vec<InvocationId>, Error> {
        self.snapshot(until, |tx, _| {
            require_active_snapshot(tx)?;
            expired_in(tx, READY_PAGE)
        })
    }

    pub fn recover_preview_expired(
        &mut self,
        id: &InvocationId,
        until: Instant,
    ) -> Result<Recovery, Error> {
        // A lost deliberate once replacement is held like its original.
        validate((id.run == RUN || id.run == preview_once::REPEAT_RUN) && id.is_valid())?;
        self.command(until, |tx, deployment| {
            recover_expired_in(tx, deployment, id)
        })
    }

    pub fn preview_has_work(&mut self, until: Instant) -> Result<bool, Error> {
        self.preview_has_work_except(&BTreeSet::new(), until)
    }

    /// Ignore uncovered ready tasks when deciding whether to drain the cohort.
    /// Active dispatches still require supervision or an expiry sweep.
    pub fn preview_has_work_except(
        &mut self,
        uncovered: &BTreeSet<String>,
        until: Instant,
    ) -> Result<bool, Error> {
        self.snapshot(until, |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            local_preview::has_work_in(tx, deployment, uncovered)
        })
    }

    pub fn preview_snapshot(&mut self, until: Instant) -> Result<Vec<TaskSnapshot>, Error> {
        self.snapshot(until, |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            local_preview::snapshot_in(tx, deployment)
        })
    }

    #[cfg(target_os = "linux")]
    pub fn placed_json_snapshot(
        &mut self,
        until: Instant,
    ) -> Result<(i64, Vec<TaskSnapshot>), Error> {
        self.snapshot(until, |tx, deployment| {
            ordinary_object::preview_json(tx, deployment, true)?;
            let revision = placement::read_head(tx)?.ok_or(Error::Invariant)?;
            Ok((revision, local_preview::snapshot_in(tx, deployment)?))
        })
    }

    pub fn placed_preview_revision(&mut self, until: Instant) -> Result<i64, Error> {
        self.snapshot(until, |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            placement::read_head_state(tx)?
                .preview_revision()?
                .ok_or(Error::Invariant)
        })
    }

    pub fn placed_checkpoint_snapshot(
        &mut self,
        until: Instant,
    ) -> Result<(i64, Vec<TaskSnapshot>), Error> {
        self.snapshot(until, |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            let head = placement::read_head_state(tx)?
                .preview_revision()?
                .ok_or(Error::Invariant)?;
            validate(ordinary_deferral::root(tx)?.is_some())?;
            Ok((head, local_preview::snapshot_in(tx, deployment)?))
        })
    }

    pub fn placed_scalar_snapshot(
        &mut self,
        until: Instant,
    ) -> Result<(i64, Vec<TaskSnapshot>), Error> {
        self.snapshot(until, |tx, deployment| {
            let revision = placement::read_head_state(tx)?
                .preview_revision()?
                .ok_or(Rejection::Conflict)?;
            require_placed_scalar(tx, deployment)?;
            Ok((revision, local_preview::snapshot_in(tx, deployment)?))
        })
    }

    pub fn claim_placed_scalar(
        &mut self,
        id: &InvocationId,
        expected: PreviewSubmission<'_>,
        worker: &str,
        lease_ms: u32,
        revision: i64,
        until: Instant,
    ) -> Result<Option<Admission>, Error> {
        validate(id.run == RUN && revision > 0)?;
        if id != &expected.invocation.id {
            return Err(Rejection::Conflict.into());
        }
        let Some(request) = ordinary_claim(id, worker, lease_ms)? else {
            return Ok(None);
        };
        self.command(until, |tx, deployment| {
            let head = placement::lock_head_state(tx, false)?;
            if head.preview_revision()? != Some(revision) {
                return Ok(None);
            }
            require_placed_scalar(tx, deployment)?;
            request.decide_with_submission(tx, deployment, Some(expected))
        })
    }

    pub fn claim_placed_checkpoint(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
        revision: i64,
        until: Instant,
    ) -> Result<Option<Admission>, Error> {
        validate(id.run == RUN && revision > 0)?;
        let Some(request) = ordinary_claim(id, worker, lease_ms)? else {
            return Ok(None);
        };
        self.command(until, |tx, deployment| {
            let head = placement::lock_head_state(tx, false)?;
            if head.preview_revision()? != Some(revision) {
                return Ok(None);
            }
            local_preview::require_unlinked_preview(tx, deployment)?;
            validate(ordinary_deferral::root(tx)?.is_some() && !ordinary_object::exists(tx)?)?;
            request.decide(tx, deployment)
        })
    }

    #[cfg(target_os = "linux")]
    pub fn claim_placed_json(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
        revision: i64,
        until: Instant,
    ) -> Result<Option<Admission>, Error> {
        validate(id.run == RUN && revision > 0)?;
        let Some(request) = ordinary_claim(id, worker, lease_ms)? else {
            return Ok(None);
        };
        self.command(until, |tx, deployment| {
            let head = placement::lock_head_state(tx, false)?;
            ordinary_object::preview_json(tx, deployment, true)?;
            // Replacement is a harmless miss, not a denied claim that would
            // retire the command session before the worker can observe the head.
            if head.preview_revision()? != Some(revision) {
                return Ok(None);
            }
            request.decide(tx, deployment)
        })
    }

    #[cfg(target_os = "linux")]
    pub fn lookup_preview_json_predecessor(
        &mut self,
        commit: &str,
        with_bundle: bool,
        placed: bool,
        until: Instant,
    ) -> Result<Option<(Receipt, Option<flow_model::result_bundle::ResultBundle>)>, Error> {
        validate(valid_key(commit))?;
        self.snapshot(until, |tx, deployment| {
            ordinary_object::preview_json(tx, deployment, placed)?;
            checkpoint::lookup_preview_json_predecessor(tx, deployment, commit, with_bundle)
        })
    }

    #[cfg(target_os = "linux")]
    pub fn lookup_preview_bytes_predecessor(
        &mut self,
        commit: &str,
        with_bundle: bool,
        until: Instant,
    ) -> Result<Option<(Receipt, Option<flow_model::result_bundle::ResultBundle>)>, Error> {
        validate(valid_key(commit))?;
        self.snapshot(until, |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            checkpoint::lookup_preview_json_predecessor(tx, deployment, commit, with_bundle)
        })
    }
}
