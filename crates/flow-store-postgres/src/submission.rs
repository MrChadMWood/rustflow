//! Invocation submission and comparison under the caller's transaction.

use super::*;

pub(super) enum CompletionPin<'a> {
    Named(&'a flow_model::result_bundle::NamedReturnContract),
    StockNamed(&'a flow_model::result_bundle::NamedReturnContract),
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

impl PostgresTasks {
    pub(super) fn submit_bound(
        &mut self,
        invocation: &Invocation,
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
            submit_bound_in(tx, invocation, &predecessors, writes, output_contract, pin)?;
            Ok(())
        })
    }
}

/// Insert or compare one invocation under the caller's active transaction.
/// The caller validates the route and supplies canonical predecessor pins.
/// Returns whether a new row was inserted.
pub(super) fn submit_bound_in(
    tx: &mut impl TransactionSql,
    invocation: &Invocation,
    predecessors: &[String],
    writes: Option<&flow_model::protected_admission::WriteSet>,
    output_contract: Option<&str>,
    pin: Option<CompletionPin<'_>>,
) -> Result<bool, Error> {
    // Only a recorded deliberate repeat submits an ordinary once replacement.
    validate(invocation.id.run != preview_once::REPEAT_RUN)?;
    submit_bound_any(tx, invocation, predecessors, writes, output_contract, pin)
}

/// `submit_bound_in` without the reserved-run check, for the derived
/// replacement submitted with its deliberate repeat decision.
pub(super) fn submit_bound_any(
    tx: &mut impl TransactionSql,
    invocation: &Invocation,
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
        Some(CompletionPin::Named(contract)) => Some((*contract, false)),
        Some(CompletionPin::StockNamed(contract)) => Some((*contract, true)),
        _ => None,
    };
    let named = if let Some((contract, stock)) = named_pin {
        validate(
            (invocation.id.run == flow_store::native_task::local_preview::RUN) == stock
                && named_returns::evidence::matches_invocation(contract, invocation)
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
    validate(retry.is_none_or(|policy| policy.is_valid()))?;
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
            | CompletionPin::StockNamed(_)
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
                "INSERT INTO flow_native_v1.invocation (run, revision, task, definition, inputs, output_contract, retry_safe, predecessors, scope_count, required_outputs, capture_contract, consumption_contract, protected_binding, protected_consumption, gated_dispatch, once_only, ordinary_retry_delay_ms, named_returns, named_only, deadline_at_ms, checkpoint_v1, ordinary_retry_max, ordinary_retry_exponential)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23) ON CONFLICT (run, revision, task) DO NOTHING",
                &[run, rev, task, &invocation.definition, &invocation.inputs, &invocation.output_contract,
                   &(invocation.loss_policy == LossPolicy::RetrySafe), &predecessors, &scope_count, &output_contract, &capture_contract, &consumption_contract, &protected_binding, &protected_consumption, &gated_dispatch, &once_only, &delay, &named, &named.is_some(), &cutoff, &checkpoint, &retry_max, &retry_exponential],
            )?;
    if written == 0 {
        let prior = lock_invocation(tx, &invocation.id)?.ok_or(Error::Invariant)?;
        if &prior.invocation != invocation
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
    let row = tx
        .query_opt(
            &format!(
                "SELECT logical_id FROM flow_native_v1.worker WHERE incarnation = $1 AND deployment = $2{}",
                if lock { " FOR SHARE" } else { "" }
            ),
            &[&incarnation, &deployment.incarnation],
        )?
        .ok_or(Rejection::Stale)?;
    let slot: String = row.try_get(0)?;
    if !valid_key(&slot) {
        return Err(Error::Invariant);
    }
    Ok(slot)
}
