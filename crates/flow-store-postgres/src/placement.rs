//! PostgreSQL publication, snapshot inspection and transaction ordering for prebound placement.

use super::*;

pub(super) enum CompletionPin<'a> {
    Named(&'a flow_model::result_bundle::NamedReturnContract),
    StockNamed {
        contract: &'a flow_model::result_bundle::NamedReturnContract,
        placed: bool,
    },
    PreviewRetry(Option<RetryPolicy>),
    PreviewCutoff(Option<i64>),
    PreviewDeferral(Option<i64>),
    Once {
        gated: bool,
    },
    Capture(&'a str),
    LateReported,
    Checked(&'a flow_model::result_bundle::CheckedOutputContract),
    Consumption(&'a str),
    Protected(&'a str),
    ProtectedConsumption {
        consumption: &'a str,
        binding: &'a str,
        intent: &'a str,
        gated_dispatch: bool,
    },
}
use flow_core::worker_policy::RuntimeObservation;
use flow_core::worker_policy::prebound::{
    PlacementCheckError, check_accepted, check_claim_accepted,
};
pub use flow_core::worker_policy::prebound::{PlacementDenial, PolicySnapshot, TaskPlacement};
use flow_store::native_task::{
    AdmittedPlacementSelector, PlacementWorkerSelector, RetainedPlacementDiscovery,
    RetainedPlacementExplanation, RetainedPlacementStatus, RuntimeCompatibility,
};

impl PostgresTasks {
    /// Discover exact selectors for one task in the installed ordinary policy
    /// and its admitted attempts, without consulting source or starting workers.
    pub fn discover_local_preview_placement(
        &self,
        task: &str,
    ) -> Result<Option<RetainedPlacementDiscovery>, Error> {
        validate(valid_key(task))?;
        Ok(self.discover_local_preview_placements(Some(task))?.pop())
    }

    /// Discover every task of the installed ordinary graph (or only `task`)
    /// from one read snapshot, in task-name order. An absent selected task
    /// returns an empty list.
    pub fn discover_local_preview_placements(
        &self,
        task: Option<&str>,
    ) -> Result<Vec<RetainedPlacementDiscovery>, Error> {
        use flow_store::native_task::local_preview::RUN;

        validate(task.is_none_or(valid_key))?;
        self.inspect_preview(|tx| {
            let head = read_head_state(tx)?
                .preview_revision()?
                .ok_or(Rejection::Conflict)?;
            let tasks = local_preview::snapshot_in(tx, &self.deployment)?;
            let mut selected = tasks
                .iter()
                .map(|row| row.name.clone())
                .filter(|name| task.is_none_or(|task| task == name))
                .collect::<Vec<_>>();
            selected.sort_unstable();
            selected.dedup();
            if selected.is_empty() {
                return Ok(Vec::new());
            }
            let bytes = read_policy(tx, head)?;
            let snapshot = PolicySnapshot::decode_retained(&bytes).map_err(|_| Error::Invariant)?;
            if snapshot.tasks.len() != tasks.len()
                || !tasks.iter().all(|row| snapshot.tasks.contains(&row.name))
            {
                return Err(Error::Invariant);
            }
            let mut current_workers = Vec::with_capacity(snapshot.workers.len());
            let mut observed = std::collections::BTreeMap::new();
            for (worker_incarnation, facts) in &snapshot.workers {
                let worker_slot =
                    read_registered_slot(tx, &self.deployment, worker_incarnation, false)?;
                if worker_slot != facts.slot {
                    return Err(Error::Invariant);
                }
                if let Some(runtime) = read_registered_runtime(tx, worker_incarnation)? {
                    observed.insert(
                        worker_incarnation.clone(),
                        RuntimeObservation::decode_retained(&runtime)
                            .map_err(|_| Error::Invariant)?,
                    );
                }
                current_workers.push((worker_incarnation.clone(), worker_slot));
            }
            let mut reports = Vec::with_capacity(selected.len());
            for task in selected {
                let id = InvocationId {
                    run: RUN.into(),
                    revision: tx.query_one(
                        "SELECT revision FROM flow_native_v1.invocation WHERE run = $1 AND task = $2",
                        &[&RUN, &task],
                    )?.try_get(0)?,
                    task,
                };
                let stored = read_invocation(tx, &id, false)?.ok_or(Error::Invariant)?;
                let compatibility = snapshot
                    .discover_task(
                        &id.task,
                        &stored.invocation.definition,
                        stored.placement.as_deref(),
                        &observed,
                    )
                    .map_err(|_| Error::Invariant)?;
                // The graph reader bounded the current epoch by the retry/deferral contract.
                let rows = tx.query(
                    "SELECT id, epoch, worker, placement_revision FROM flow_native_v1.attempt
                     WHERE (run, revision, task) = ($1, $2, $3) ORDER BY epoch LIMIT $4",
                    &[&id.run, &id.revision, &id.task, &(stored.epoch + 1)],
                )?;
                if rows.len() as i64 != stored.epoch {
                    return Err(Error::Invariant);
                }
                let mut attempts = Vec::with_capacity(rows.len());
                for row in rows {
                    let attempt = row.try_get(0)?;
                    let attempt_epoch: i64 = row.try_get(1)?;
                    let worker_incarnation: String = row.try_get(2)?;
                    let revision: i64 = row.try_get(3)?;
                    if attempt_epoch != attempts.len() as i64 + 1 || !(1..=head).contains(&revision)
                    {
                        return Err(Error::Invariant);
                    }
                    let worker_slot =
                        read_registered_slot(tx, &self.deployment, &worker_incarnation, false)?;
                    match check_policy(tx, revision, &stored, &worker_incarnation, &worker_slot) {
                        Err(Error::PlacementDenied(_)) => return Err(Error::Invariant),
                        other => other?,
                    }
                    attempts.push(AdmittedPlacementSelector {
                        attempt,
                        attempt_epoch,
                        placement_revision: revision,
                        worker: PlacementWorkerSelector {
                            worker_incarnation,
                            worker_slot,
                        },
                    });
                }
                reports.push(RetainedPlacementDiscovery {
                    deployment: self.deployment.clone(),
                    invocation: id,
                    definition: stored.invocation.definition,
                    placement_revision: head,
                    current_workers: current_workers
                        .iter()
                        .map(|(worker_incarnation, worker_slot)| PlacementWorkerSelector {
                            worker_incarnation: worker_incarnation.clone(),
                            worker_slot: worker_slot.clone(),
                        })
                        .collect(),
                    compatibility,
                    attempts,
                });
            }
            Ok(reports)
        })
    }

    /// Inspect the current policy for one exact invocation and worker incarnation
    /// in the attached active deployment, in one read-only snapshot. A worker
    /// not registered in that deployment is stale, not a policy denial. With
    /// a valid registration, `None` means the invocation is absent.
    /// The result is advisory and does not describe a prior attempt's policy.
    pub fn explain_retained_placement(
        &self,
        id: &InvocationId,
        worker_incarnation: &str,
    ) -> Result<Option<RetainedPlacementExplanation>, Error> {
        self.explain_placement(id, worker_incarnation, None)
    }

    /// Explain a configured attempt against its own retained policy.
    pub fn explain_admitted_placement(
        &self,
        id: &InvocationId,
        worker_incarnation: &str,
        epoch: i64,
    ) -> Result<Option<RetainedPlacementExplanation>, Error> {
        validate(epoch > 0)?;
        self.explain_placement(id, worker_incarnation, Some(epoch))
    }

    fn explain_placement(
        &self,
        id: &InvocationId,
        worker_incarnation: &str,
        epoch: Option<i64>,
    ) -> Result<Option<RetainedPlacementExplanation>, Error> {
        validate(id.is_valid() && valid_key(worker_incarnation))?;
        self.inspect(|tx| {
            require_active_snapshot(tx)?;
            let worker_slot =
                read_registered_slot(tx, &self.deployment, worker_incarnation, false)?;
            let Some(stored) = read_invocation(tx, id, false)? else {
                return Ok(None);
            };
            if !stored.invocation.is_valid() {
                return Err(Error::Invariant);
            }
            let placement_revision = if let Some(epoch) = epoch {
                // PostgreSQL retains the deployment on the worker row already
                // validated above. Attempts refer to that immutable worker.
                let Some(row) = tx.query_opt(
                    "SELECT placement_revision FROM flow_native_v1.attempt
                     WHERE (run, revision, task, epoch, worker) = ($1,$2,$3,$4,$5)
                       AND placement_revision IS NOT NULL",
                    &[&id.run, &id.revision, &id.task, &epoch, &worker_incarnation],
                )?
                else {
                    return Ok(None);
                };
                Some(row.try_get(0)?)
            } else {
                read_head(tx)?
            };
            let policy = if let Some(revision) = placement_revision {
                match check_policy(tx, revision, &stored, worker_incarnation, &worker_slot) {
                    Ok(()) => RetainedPlacementStatus::Compatible,
                    Err(Error::PlacementDenied(denial)) if epoch.is_none() => {
                        RetainedPlacementStatus::Denied(denial)
                    }
                    Err(Error::PlacementDenied(_)) => return Err(Error::Invariant),
                    Err(error) => return Err(error),
                }
            } else {
                RetainedPlacementStatus::Unconfigured
            };
            let (runtime, observed_runtime) = RuntimeCompatibility::evaluate(
                stored.placement.as_deref(),
                read_registered_runtime(tx, worker_incarnation)?.as_deref(),
            )
            .map_err(|_| Error::Invariant)?;
            // An admitted attempt passed the same runtime check at its claim.
            if epoch.is_some() && matches!(runtime, RuntimeCompatibility::Mismatch(..)) {
                return Err(Error::Invariant);
            }
            Ok(Some(RetainedPlacementExplanation {
                deployment: self.deployment.clone(),
                invocation: stored.invocation.id,
                definition: stored.invocation.definition,
                worker_incarnation: worker_incarnation.to_owned(),
                worker_slot,
                placement_revision,
                policy,
                runtime,
                observed_runtime,
            }))
        })
    }

    /// Publish a complete replacement snapshot with compare-and-set on the head.
    pub fn activate_placement(
        &mut self,
        expected_revision: Option<i64>,
        snapshot: &PolicySnapshot,
    ) -> Result<i64, Error> {
        validate(
            expected_revision.is_none_or(|revision| revision > 0)
                && snapshot.offline_profiles.is_empty()
                && snapshot.registration_runtimes.is_empty(),
        )?;
        let bytes = snapshot.encode_for_activation()?;
        self.command(|tx| {
            let head = lock_head_state(tx, true)?;
            // Preview publication must go through the closed-graph transaction.
            if head.installed_preview
                || local_preview::has_marker(tx)?
                || preview_materialization::has_marker(tx)?
                || head.revision != expected_revision
                || ordinary_deferral::has_evidence(tx)?
            {
                return Err(Rejection::Conflict.into());
            }
            publish_locked(tx, &self.deployment, head.revision, snapshot, &bytes, false)
        })
    }

    /// Submit with immutable definition placement metadata from a trusted planner.
    pub fn submit_placed(
        &mut self,
        invocation: &Invocation,
        placement: &TaskPlacement,
    ) -> Result<(), Error> {
        let bytes = placement.encode_for_submit()?;
        self.submit_bound(invocation, Some(&bytes), &[], None, None, None)
    }

    pub(super) fn submit_bound(
        &mut self,
        invocation: &Invocation,
        placement: Option<&[u8]>,
        predecessors: &[String],
        writes: Option<&flow_model::protected_admission::WriteSet>,
        output_contract: Option<&str>,
        pin: Option<CompletionPin<'_>>,
    ) -> Result<(), Error> {
        validate(
            invocation.is_valid()
                && invocation.id.run != preview_materialization::RUN
                && !invocation
                    .id
                    .run
                    .starts_with(flow_model::native_task::TRIGGER_RUN_PREFIX)
                // Approved runs are submitted only as one complete plan.
                && !flow_model::preview_submission::is_approved_run(&invocation.id.run),
        )?;
        let predecessors =
            canonical_predecessors(&invocation.id, predecessors).ok_or(Rejection::Invalid)?;
        if let Some(writes) = writes {
            validate(
                writes.namespace().as_str() == self.deployment.namespace
                    && !writes.scopes().is_empty()
                    && invocation.loss_policy == LossPolicy::Hold,
            )?;
        }
        let preview = matches!(&pin, Some(CompletionPin::PreviewRetry(_)));
        self.command(|tx| {
            if let Some(revision) = invocation.id.stock_ordinary_orders_predecessor() {
                checkpoint::owned_capture::guard_manual_submission(tx, &self.deployment, revision)?;
            }
            if preview {
                local_preview::require_preview(tx, &self.deployment)?;
                if lock_head(tx, false)?.is_some() {
                    return Err(Rejection::Conflict.into());
                }
            }
            if let Some(CompletionPin::Checked(contract)) = &pin
                && !materialization::subjects_exist(
                    tx,
                    &invocation.id,
                    &self.deployment.namespace,
                    contract,
                )?
            {
                return Err(Rejection::Conflict.into());
            }
            submit_bound_in(
                tx,
                invocation,
                placement,
                &predecessors,
                writes,
                output_contract,
                pin,
            )?;
            Ok(())
        })
    }
}

/// The caller holds the exclusive head lock and has checked the route and CAS.
pub(super) fn publish_locked(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    head: Option<i64>,
    snapshot: &PolicySnapshot,
    bytes: &[u8],
    installed_preview: bool,
) -> Result<i64, Error> {
    for (incarnation, worker) in &snapshot.workers {
        validate(registered_slot(tx, deployment, incarnation)? == worker.slot)?;
    }
    let revision = head.unwrap_or(0).checked_add(1).ok_or(Error::Invariant)?;
    tx.execute(
        "INSERT INTO flow_native_v1.placement_policy (revision, snapshot) VALUES ($1, $2)",
        &[&revision, &bytes],
    )?;
    tx.execute(
        "UPDATE flow_native_v1.placement_head SET revision = $1, installed_preview = $2 WHERE singleton",
        &[&revision, &installed_preview],
    )?;
    Ok(revision)
}

/// Insert or compare one invocation under the caller's active transaction.
/// The caller validates the route and supplies canonical predecessor pins.
/// Returns whether a new row was inserted.
pub(super) fn submit_bound_in(
    tx: &mut impl TransactionSql,
    invocation: &Invocation,
    placement: Option<&[u8]>,
    predecessors: &[String],
    writes: Option<&flow_model::protected_admission::WriteSet>,
    output_contract: Option<&str>,
    pin: Option<CompletionPin<'_>>,
) -> Result<bool, Error> {
    // Only a recorded deliberate repeat submits an ordinary once replacement.
    validate(invocation.id.run != preview_once::REPEAT_RUN)?;
    submit_bound_any(
        tx,
        invocation,
        placement,
        predecessors,
        writes,
        output_contract,
        pin,
    )
}

/// `submit_bound_in` without the reserved-run check, for the derived
/// replacement submitted with its deliberate repeat decision.
pub(super) fn submit_bound_any(
    tx: &mut impl TransactionSql,
    invocation: &Invocation,
    placement: Option<&[u8]>,
    predecessors: &[String],
    writes: Option<&flow_model::protected_admission::WriteSet>,
    output_contract: Option<&str>,
    pin: Option<CompletionPin<'_>>,
) -> Result<bool, Error> {
    validate(
        materialization::is_late_pin(&invocation.output_contract)
            == matches!(&pin, Some(CompletionPin::LateReported)),
    )?;
    let named_pin = match &pin {
        Some(CompletionPin::Named(contract)) => Some((*contract, false, false)),
        Some(CompletionPin::StockNamed { contract, placed }) => Some((*contract, true, *placed)),
        _ => None,
    };
    let named = if let Some((contract, stock, placed)) = named_pin {
        validate(
            (invocation.id.run == flow_store::native_task::local_preview::RUN) == stock
                && named_returns::evidence::matches_invocation(contract, invocation)
                && placement.is_some() == placed
                && predecessors.is_empty()
                && writes.is_none()
                && output_contract.is_none(),
        )?;
        Some(contract.canonical_bytes())
    } else {
        None
    };
    let once_only = matches!(&pin, Some(CompletionPin::Once { .. }));
    let preview = matches!(
        &pin,
        Some(
            CompletionPin::PreviewRetry(_)
                | CompletionPin::PreviewCutoff(_)
                | CompletionPin::PreviewDeferral(_)
        )
    );
    let checkpoint = matches!(&pin, Some(CompletionPin::PreviewDeferral(_)));
    let (retry, cutoff) = match &pin {
        Some(CompletionPin::PreviewRetry(retry)) => (*retry, None),
        Some(CompletionPin::PreviewCutoff(cutoff) | CompletionPin::PreviewDeferral(cutoff)) => {
            (None, *cutoff)
        }
        _ => (None, None),
    };
    // Callers authorize an extended budget or backoff only on the fresh
    // unconfigured scalar route; a placed binding never carries one.
    validate(
        retry.is_none_or(|policy| {
            policy.is_valid() && (!policy.is_extended() || placement.is_none())
        }),
    )?;
    let delay = retry.map(|policy| policy.delay_ms as i32);
    let retry_max = retry.map_or(1, |policy| i16::from(policy.max_retries));
    let retry_exponential = retry.is_some_and(|policy| {
        policy.backoff == flow_model::ordinary_retry::RetryBackoff::Exponential
    });
    let (
        capture_contract,
        consumption_contract,
        protected_binding,
        protected_consumption,
        gated_dispatch,
    ) = match pin {
        Some(CompletionPin::Capture(pin)) => (Some(pin), None, None, None, false),
        Some(CompletionPin::Consumption(pin)) => (None, Some(pin), None, None, false),
        Some(CompletionPin::Protected(pin)) => (None, None, Some(pin), None, false),
        Some(CompletionPin::ProtectedConsumption {
            consumption,
            binding,
            intent,
            gated_dispatch,
        }) => (
            None,
            Some(consumption),
            Some(binding),
            Some(intent),
            gated_dispatch,
        ),
        Some(CompletionPin::Once { gated }) => (None, None, None, None, gated),
        Some(
            CompletionPin::PreviewRetry(_)
            | CompletionPin::Named(_)
            | CompletionPin::StockNamed { .. }
            | CompletionPin::PreviewCutoff(_)
            | CompletionPin::PreviewDeferral(_)
            | CompletionPin::Checked(_)
            | CompletionPin::LateReported,
        )
        | None => (None, None, None, None, false),
    };
    let [run, rev, task] = params(&invocation.id);
    let scope_count = writes.map_or(0, |set| set.scopes().len() as i32);
    let written = tx.execute(
                "INSERT INTO flow_native_v1.invocation (run, revision, task, definition, inputs, output_contract, retry_safe, placement, predecessors, scope_count, required_outputs, capture_contract, consumption_contract, protected_binding, protected_consumption, gated_dispatch, once_only, ordinary_retry_delay_ms, named_returns, named_only, deadline_at_ms, checkpoint_v1, ordinary_retry_max, ordinary_retry_exponential)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24) ON CONFLICT (run, revision, task) DO NOTHING",
                &[run, rev, task, &invocation.definition, &invocation.inputs, &invocation.output_contract,
                   &(invocation.loss_policy == LossPolicy::RetrySafe), &placement, &predecessors, &scope_count, &output_contract, &capture_contract, &consumption_contract, &protected_binding, &protected_consumption, &gated_dispatch, &once_only, &delay, &named, &named.is_some(), &cutoff, &checkpoint, &retry_max, &retry_exponential],
            )?;
    if written == 0 {
        let prior = lock_invocation(tx, &invocation.id)?.ok_or(Error::Invariant)?;
        if &prior.invocation != invocation
            || prior.placement.as_deref() != placement
            || prior.predecessors != predecessors
            || prior.gated_dispatch != gated_dispatch
            || prior.once_only != once_only
            || prior.retry != retry
            || named_returns::read_raw(tx, &invocation.id)?.as_deref() != named
            || prior.deadline_at_ms != cutoff
            || prior.checkpoint_v1 != checkpoint
            || (preview && !prior.ordinary)
            || !write_scope::matches_declaration(tx, &invocation.id, writes)?
            || protected::read_binding(tx, &invocation.id)?.as_deref() != protected_binding
            || coverage::read_contract(tx, &invocation.id)?.as_deref() != output_contract
            || checkpoint::read_contract(tx, &invocation.id)?.as_deref() != capture_contract
            || !consumption::matches_pins(
                tx,
                &invocation.id,
                consumption_contract,
                protected_consumption,
            )?
        {
            return Err(Rejection::Conflict.into());
        }
    } else if !predecessors.is_empty() {
        // The child key cannot be in its own edge list. A concurrently
        // submitted parent can satisfy this only after committing;
        // mutually dependent submissions cannot both observe the other.
        let found: i64 = tx.query_one(
                    "SELECT count(*) FROM flow_native_v1.invocation WHERE run = $1 AND revision = $2 AND task = ANY($3)",
                    &[run, rev, &predecessors],
                )?.get(0);
        validate(found == predecessors.len() as i64)?;
    }
    if written != 0
        && let Some(writes) = writes
    {
        write_scope::declare(tx, &invocation.id, writes)?;
    }
    Ok(written != 0)
}

pub(super) struct Head {
    pub(super) revision: Option<i64>,
    pub(super) installed_preview: bool,
    pub(super) owned_domains: bool,
}

impl Head {
    pub(super) fn preview_revision(&self) -> Result<Option<i64>, Error> {
        if self.installed_preview != self.revision.is_some() {
            return Err(Error::Invariant);
        }
        Ok(self.revision)
    }
}

fn query_head(tx: &mut impl TransactionSql, lock: &str) -> Result<Head, Error> {
    let row = tx.query_opt(
        &format!("SELECT revision, installed_preview, owned_domains FROM flow_native_v1.placement_head WHERE singleton{lock}"),
        &[],
    )?.ok_or(Error::Invariant)?;
    Ok(Head {
        revision: row.try_get(0)?,
        installed_preview: row.try_get(1)?,
        owned_domains: row.try_get(2)?,
    })
}

pub(super) fn read_head_state(tx: &mut impl TransactionSql) -> Result<Head, Error> {
    query_head(tx, "")
}

pub(super) fn read_head(tx: &mut impl TransactionSql) -> Result<Option<i64>, Error> {
    Ok(read_head_state(tx)?.revision)
}

pub(super) fn lock_head(
    tx: &mut impl TransactionSql,
    activation: bool,
) -> Result<Option<i64>, Error> {
    Ok(lock_head_state(tx, activation)?.revision)
}

pub(super) fn lock_head_state(
    tx: &mut impl TransactionSql,
    activation: bool,
) -> Result<Head, Error> {
    // In READ COMMITTED the locking read returns the latest row after a wait.
    // Do not join the snapshot here: it may have committed while this statement waited.
    query_head(
        tx,
        if activation {
            " FOR UPDATE"
        } else {
            " FOR SHARE"
        },
    )
}

pub(super) fn registered_slot(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    incarnation: &str,
) -> Result<String, Error> {
    read_registered_slot(tx, deployment, incarnation, true)
}

pub(super) fn read_registered_slot(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    incarnation: &str,
    lock: bool,
) -> Result<String, Error> {
    Ok(read_registered_worker(tx, deployment, incarnation, lock)?.0)
}

/// A claimant's locked slot and its retained runtime observation, read in one
/// statement so the claim's runtime check costs no extra round trip.
pub(super) fn registered_worker(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    incarnation: &str,
) -> Result<(String, Option<String>), Error> {
    read_registered_worker(tx, deployment, incarnation, true)
}

fn read_registered_worker(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    incarnation: &str,
    lock: bool,
) -> Result<(String, Option<String>), Error> {
    let row = tx.query_opt(
        &format!("SELECT logical_id, runtime FROM flow_native_v1.worker WHERE incarnation = $1 AND deployment = $2{}",
            if lock { " FOR SHARE" } else { "" }),
        &[&incarnation, &deployment.incarnation],
    )?.ok_or(Rejection::Stale)?;
    let slot: String = row.try_get(0)?;
    if !valid_key(&slot) {
        return Err(Error::Invariant);
    }
    Ok((slot, row.try_get(1)?))
}

/// Declared policy alone for inspection and admitted-attempt validation.
pub(super) fn check_policy(
    tx: &mut impl TransactionSql,
    revision: i64,
    invocation: &LockedInvocation,
    incarnation: &str,
    slot: &str,
) -> Result<(), Error> {
    let snapshot = read_policy(tx, revision)?;
    check_accepted(
        &snapshot,
        invocation.placement.as_deref(),
        &invocation.invocation.definition,
        incarnation,
        slot,
    )
    .map_err(placement_error)
}

/// Claim-time placement: the accepted declarations at `revision` (if any) and
/// the binding's runtime requirement against the claimant's retained
/// observation, both read in the caller's claim transaction before admission.
pub(super) fn check_claim(
    tx: &mut impl TransactionSql,
    revision: Option<i64>,
    invocation: &LockedInvocation,
    incarnation: &str,
    slot: &str,
) -> Result<(), Error> {
    let observed = read_registered_runtime(tx, incarnation)?;
    check_claim_observed(tx, revision, invocation, incarnation, slot, observed)
}

/// `check_claim` with the claimant's runtime already read by `registered_worker`.
pub(super) fn check_claim_observed(
    tx: &mut impl TransactionSql,
    revision: Option<i64>,
    invocation: &LockedInvocation,
    incarnation: &str,
    slot: &str,
    observed: Option<String>,
) -> Result<(), Error> {
    let Some(revision) = revision else {
        let reasons = flow_core::worker_policy::prebound::check_runtime(
            invocation.placement.as_deref(),
            observed.as_deref(),
        )
        .map_err(placement_error)?;
        if !reasons.is_empty() {
            return Err(Error::PlacementDenied(PlacementDenial::Incompatible(
                reasons,
            )));
        }
        return Ok(());
    };
    let snapshot = read_policy(tx, revision)?;
    check_claim_accepted(
        &snapshot,
        invocation.placement.as_deref(),
        &invocation.invocation.definition,
        incarnation,
        slot,
        observed.as_deref(),
    )
    .map_err(placement_error)
}

fn placement_error(error: PlacementCheckError) -> Error {
    match error {
        PlacementCheckError::Denied(reason) => Error::PlacementDenied(reason),
        PlacementCheckError::InvalidStoredFacts => Error::Invariant,
    }
}

/// The retained runtime observation bytes of one registered incarnation.
pub(super) fn read_registered_runtime(
    tx: &mut impl TransactionSql,
    incarnation: &str,
) -> Result<Option<String>, Error> {
    Ok(tx
        .query_opt(
            "SELECT runtime FROM flow_native_v1.worker WHERE incarnation = $1",
            &[&incarnation],
        )?
        .map(|row| row.try_get::<_, Option<String>>(0))
        .transpose()?
        .flatten())
}

pub(super) fn read_policy(tx: &mut impl TransactionSql, revision: i64) -> Result<Vec<u8>, Error> {
    Ok(tx
        .query_opt(
            "SELECT snapshot FROM flow_native_v1.placement_policy WHERE revision = $1",
            &[&revision],
        )?
        .ok_or(Error::Invariant)?
        .try_get(0)?)
}
