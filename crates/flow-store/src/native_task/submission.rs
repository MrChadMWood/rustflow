//! Native submission: the completion pin a route binds, and the row binding it writes.

use super::*;

pub(super) enum CompletionPin<'a> {
    Named(&'a flow_model::result_bundle::NamedReturnContract),
    NamedConsumer,
    NamedPreview(&'a flow_model::result_bundle::NamedReturnContract),
    LateReport,
    #[cfg(target_os = "linux")]
    MappedAdmission,
    #[cfg(target_os = "linux")]
    PreviewRetry(RetryPolicy),
    #[cfg(target_os = "linux")]
    FreshPreview(Option<RetryPolicy>),
    #[cfg(target_os = "linux")]
    KeyedChild,
    #[cfg(target_os = "linux")]
    PreviewMaterialization(Option<RetryPolicy>),
    #[cfg(target_os = "linux")]
    MonthlyMaterialization,
    #[cfg(target_os = "linux")]
    PreviewMaterializationFollower,
    #[cfg(target_os = "linux")]
    PreviewLocalTextCheck,
    Once {
        gated: bool,
    },
    Capture(&'a str),
    Consumption(&'a str),
    Protected(&'a str),
    Combined {
        binding: &'a str,
        plan: &'a str,
    },
    ProtectedConsumption {
        binding: &'a str,
        contract: &'a str,
        intent: &'a str,
        gated_dispatch: bool,
        gated_recipe: Option<&'a str>,
    },
}

impl SqliteTaskStore {
    pub(super) fn submit_bound(
        &mut self,
        invocation: &Invocation,
        predecessors: &[String],
        writes: Option<&flow_model::protected_admission::WriteSet>,
        output_contract: Option<&str>,
        pin: Option<CompletionPin<'_>>,
    ) -> Result<()> {
        self.write(Self::prepare_bound_submission(
            invocation,
            predecessors,
            writes,
            output_contract,
            pin,
        )?)
    }

    /// Prepare the same row binding for a single submit or an enclosing batch.
    /// The returned operation must run inside the active native write transaction.
    pub(super) fn prepare_bound_submission<'a>(
        invocation: &'a Invocation,
        predecessors: &[String],
        writes: Option<&'a flow_model::protected_admission::WriteSet>,
        output_contract: Option<&'a str>,
        pin: Option<CompletionPin<'a>>,
    ) -> Result<impl FnOnce(&Connection, &Deployment) -> Result<()> + use<'a>> {
        Self::prepare_submission(
            invocation,
            predecessors,
            writes,
            output_contract,
            pin,
            false,
            false,
            false,
        )
    }

    /// The ordered trigger caller must atomically retain the matching run
    /// and acknowledge its exact request around this submission.
    pub(super) fn prepare_ordered_sensor_submission<'a>(
        invocation: &'a Invocation,
        writes: &'a flow_model::protected_admission::WriteSet,
        pin: CompletionPin<'a>,
    ) -> Result<impl FnOnce(&Connection, &Deployment) -> Result<()> + use<'a>> {
        require(matches!(&pin, CompletionPin::ProtectedConsumption {
            gated_dispatch: true, gated_recipe: Some(recipe), ..
        } if super::ordered_consumption::is_ordered_recipe(recipe)))?;
        Self::prepare_submission(
            invocation,
            &[],
            Some(writes),
            None,
            Some(pin),
            true,
            false,
            false,
        )
    }

    #[cfg(target_os = "linux")]
    pub(super) fn prepare_scoped_sensor_submission<'a>(
        invocation: &'a Invocation,
        writes: &'a flow_model::protected_admission::WriteSet,
    ) -> Result<impl FnOnce(&Connection, &Deployment) -> Result<()> + use<'a>> {
        Self::prepare_submission(
            invocation,
            &[],
            Some(writes),
            None,
            None,
            true,
            false,
            false,
        )
    }

    #[cfg(target_os = "linux")]
    pub(super) fn prepare_campaign_stage_submission(
        invocation: &Invocation,
    ) -> Result<impl FnOnce(&Connection, &Deployment) -> Result<()> + use<'_>> {
        Self::prepare_submission(invocation, &[], None, None, None, true, false, false)
    }

    /// One owner-authorized replacement fetch for a definitively failed day.
    #[cfg(target_os = "linux")]
    pub(super) fn prepare_campaign_repair_submission(
        invocation: &Invocation,
    ) -> Result<impl FnOnce(&Connection, &Deployment) -> Result<()> + use<'_>> {
        Self::prepare_submission(invocation, &[], None, None, None, false, false, true)
    }

    #[cfg(target_os = "linux")]
    pub(super) fn prepare_campaign_apply_submission<'a>(
        invocation: &'a Invocation,
        writes: &'a flow_model::protected_admission::WriteSet,
        pin: CompletionPin<'a>,
    ) -> Result<impl FnOnce(&Connection, &Deployment) -> Result<()> + use<'a>> {
        require(matches!(
            pin,
            CompletionPin::ProtectedConsumption {
                gated_dispatch: true,
                gated_recipe: None,
                ..
            }
        ))?;
        Self::prepare_submission(
            invocation,
            &[],
            Some(writes),
            None,
            Some(pin),
            false,
            true,
            false,
        )
    }

    /// Format-77 transaction only, after the caller has checked fenced sensor
    /// acceptance and linked the exact original logical run in this writer.
    #[cfg(all(test, target_os = "linux"))]
    pub(super) fn prepare_sensor_root_submission<'a>(
        invocation: &'a Invocation,
        writes: &'a flow_model::protected_admission::WriteSet,
        pin: CompletionPin<'a>,
    ) -> Result<impl FnOnce(&Connection, &Deployment) -> Result<()> + use<'a>> {
        require(matches!(
            &pin,
            CompletionPin::ProtectedConsumption {
                gated_dispatch: true,
                gated_recipe: Some(_),
                ..
            }
        ))?;
        Self::prepare_submission(
            invocation,
            &[],
            Some(writes),
            None,
            Some(pin),
            true,
            false,
            false,
        )
    }

    #[allow(clippy::too_many_arguments, reason = "native submission route pins")]
    fn prepare_submission<'a>(
        invocation: &'a Invocation,
        predecessors: &[String],
        writes: Option<&'a flow_model::protected_admission::WriteSet>,
        output_contract: Option<&'a str>,
        pin: Option<CompletionPin<'a>>,
        sensor_root: bool,
        campaign_apply: bool,
        campaign_repair: bool,
    ) -> Result<impl FnOnce(&Connection, &Deployment) -> Result<()> + use<'a>> {
        require(
            invocation.is_valid()
                && invocation
                    .id
                    .run
                    .starts_with(flow_model::native_task::TRIGGER_RUN_PREFIX)
                    == sensor_root,
        )?;
        // Only a recorded deliberate repeat submits an ordinary once replacement.
        #[cfg(target_os = "linux")]
        require(
            invocation.id.run != super::preview_once::REPEAT_RUN
                && !invocation
                    .id
                    .run
                    .starts_with(super::scheduled_once::SCHEDULED_REPEAT_PREFIX),
        )?;
        #[cfg(target_os = "linux")]
        let keyed_child = matches!(pin, Some(CompletionPin::KeyedChild));
        #[cfg(not(target_os = "linux"))]
        let keyed_child = false;
        #[cfg(target_os = "linux")]
        require(
            (invocation.id.run == local_preview::RUN
                && invocation
                    .id
                    .task
                    .starts_with(super::keyed_children::TASK_PREFIX))
                == keyed_child,
        )?;
        #[cfg(target_os = "linux")]
        require(
            invocation
                .id
                .run
                .starts_with(super::backfill_campaign::APPLY_RUN_PREFIX)
                == campaign_apply,
        )?;
        #[cfg(target_os = "linux")]
        require(
            invocation
                .id
                .run
                .starts_with(super::backfill_campaign::REPAIR_RUN_PREFIX)
                == campaign_repair,
        )?;
        #[cfg(not(target_os = "linux"))]
        require(!campaign_apply && !campaign_repair)?;
        #[cfg(not(target_os = "linux"))]
        let origin_required = false;
        #[cfg(target_os = "linux")]
        let origin_required = {
            let mapped = matches!(pin, Some(CompletionPin::MappedAdmission));
            require(
                invocation
                    .id
                    .run
                    .starts_with(super::mapped_admission::RUN_PREFIX)
                    == mapped,
            )?;
            require(
                !mapped
                    || (predecessors.is_empty() && writes.is_some() && output_contract.is_none()),
            )?;
            mapped
        };
        let late = matches!(pin, Some(CompletionPin::LateReport));
        require(late == super::late_report::is_pin(&invocation.output_contract))?;
        require(!checkpoint::scheduled_empty_contract(
            &invocation.output_contract,
        ))?;
        require(invocation.definition != checkpoint::scheduled_batch_definition())?;
        #[cfg(target_os = "linux")]
        require(
            invocation.definition != super::trigger::catalog::scheduled_sealed_json::definition(),
        )?;
        if late {
            require(
                coverage::standalone_output_id(&invocation.id)
                    && invocation.loss_policy == LossPolicy::Hold
                    && predecessors.is_empty()
                    && writes.is_none()
                    && output_contract.is_none(),
            )?;
        }
        #[cfg(target_os = "linux")]
        require(
            (invocation.id.run == super::preview_materialization::RUN)
                == matches!(
                    pin,
                    Some(
                        CompletionPin::PreviewMaterialization(_)
                            | CompletionPin::PreviewMaterializationFollower
                    )
                ),
        )?;
        #[cfg(target_os = "linux")]
        require(
            (invocation.id.run == super::preview_materialization::monthly::RUN)
                == matches!(pin, Some(CompletionPin::MonthlyMaterialization)),
        )?;
        #[cfg(target_os = "linux")]
        require(
            (invocation.id.run == super::materialization::local_text_check::PREVIEW_CHECK_RUN)
                == matches!(pin, Some(CompletionPin::PreviewLocalTextCheck)),
        )?;
        let predecessors =
            canonical_predecessors(&invocation.id, predecessors).ok_or(Rejection::Invalid)?;
        let keys = serde_json::to_string(&predecessors).map_err(|_| Rejection::Invalid)?;
        let named_pin = match &pin {
            Some(CompletionPin::Named(contract)) => Some((*contract, false)),
            Some(CompletionPin::NamedPreview(contract)) => Some((*contract, true)),
            _ => None,
        };
        let named = if let Some((contract, preview)) = named_pin {
            require(
                (invocation.id.run == super::named_returns::LOCAL_RUN) == preview
                    && super::named_return_evidence::matches_invocation(contract, invocation)
                    && predecessors.is_empty()
                    && writes.is_none()
                    && output_contract.is_none(),
            )?;
            Some(contract.canonical_bytes())
        } else {
            None
        };
        let named_consumer = matches!(&pin, Some(CompletionPin::NamedConsumer));
        #[cfg(target_os = "linux")]
        let ordered_sensor = sensor_root
            && matches!(&pin, Some(CompletionPin::ProtectedConsumption {
            gated_dispatch: true, gated_recipe: Some(recipe), ..
        }) if super::ordered_consumption::is_ordered_recipe(recipe));
        let once_only = matches!(&pin, Some(CompletionPin::Once { .. }));
        let combined_plan = match &pin {
            Some(CompletionPin::Combined { plan, .. }) => Some(*plan),
            _ => None,
        };
        let retry: Option<RetryPolicy> = match &pin {
            #[cfg(target_os = "linux")]
            Some(CompletionPin::PreviewRetry(retry)) => Some(*retry),
            #[cfg(target_os = "linux")]
            Some(CompletionPin::FreshPreview(retry)) => *retry,
            #[cfg(target_os = "linux")]
            Some(CompletionPin::PreviewMaterialization(retry)) => *retry,
            _ => None,
        };
        #[cfg(target_os = "linux")]
        let fresh_preview = matches!(pin, Some(CompletionPin::FreshPreview(_)));
        let (
            capture_contract,
            consumption_contract,
            protected_binding,
            consumption_intent,
            gated_dispatch,
            gated_recipe,
        ) = match pin {
            Some(CompletionPin::Capture(pin)) => (Some(pin), None, None, None, false, None),
            Some(CompletionPin::Consumption(pin)) => (None, Some(pin), None, None, false, None),
            Some(CompletionPin::Protected(binding)) => {
                (None, None, Some(binding), None, false, None)
            }
            Some(CompletionPin::Combined { binding, .. }) => {
                (None, None, Some(binding), None, true, None)
            }
            Some(CompletionPin::ProtectedConsumption {
                binding,
                contract,
                intent,
                gated_dispatch,
                gated_recipe,
            }) => (
                None,
                Some(contract),
                Some(binding),
                Some(intent),
                gated_dispatch,
                gated_recipe,
            ),
            Some(CompletionPin::Once { gated }) => (None, None, None, None, gated, None),
            #[cfg(target_os = "linux")]
            Some(CompletionPin::MappedAdmission) => (None, None, None, None, false, None),
            #[cfg(target_os = "linux")]
            Some(
                CompletionPin::PreviewRetry(_)
                | CompletionPin::FreshPreview(_)
                | CompletionPin::KeyedChild
                | CompletionPin::PreviewMaterialization(_)
                | CompletionPin::MonthlyMaterialization
                | CompletionPin::PreviewMaterializationFollower
                | CompletionPin::PreviewLocalTextCheck,
            ) => (None, None, None, None, false, None),
            Some(
                CompletionPin::LateReport
                | CompletionPin::Named(_)
                | CompletionPin::NamedPreview(_)
                | CompletionPin::NamedConsumer,
            )
            | None => (None, None, None, None, false, None),
        };
        Ok(move |tx: &Connection, deployment: &Deployment| {
            #[cfg(target_os = "linux")]
            if !ordered_sensor
                && super::materialization::local_text_check::capture::present(
                    tx,
                    &deployment.namespace,
                )?
                && invocation.id.run != super::materialization::local_text_check::PREVIEW_CHECK_RUN
            {
                return Err(Rejection::Conflict.into());
            }
            #[cfg(target_os = "linux")]
            if deployment.namespace == super::local_preview::NAMESPACE
                && super::preview_materialization::closed(tx)?
            {
                return Err(Rejection::Conflict.into());
            }
            #[cfg(target_os = "linux")]
            if super::preview_materialization::monthly::exists(tx)? {
                return Err(Rejection::Conflict.into());
            }
            if !named_consumer && !keyed_child && predecessors::closed_preview_graph(tx)? {
                // Only the fresh whole-plan transaction may finish inserting
                // its declared graph after the first retry-safe row closes it.
                #[cfg(target_os = "linux")]
                let inserting_loss_plan =
                    fresh_preview && super::local_preview::loss_recovery_graph(tx)?;
                #[cfg(not(target_os = "linux"))]
                let inserting_loss_plan = false;
                if !inserting_loss_plan {
                    return Err(Rejection::Conflict.into());
                }
            }
            #[cfg(target_os = "linux")]
            if !fresh_preview
                && deployment.namespace == super::local_preview::NAMESPACE
                && invocation.id.run == super::local_preview::RUN
                && invocation.loss_policy == LossPolicy::RetrySafe
            {
                return Err(Rejection::Conflict.into());
            }
            if let Some(writes) = writes {
                require(
                    writes.namespace().as_str() == deployment.namespace
                        && !writes.scopes().is_empty()
                        && invocation.loss_policy == LossPolicy::Hold,
                )?;
            }
            let id = &invocation.id;
            #[cfg(target_os = "linux")]
            super::trigger::catalog::scheduled_sealed_json::require_manual_slot(tx, id)?;
            if let Some(stored) = read_invocation(tx, id)? {
                return if !super::executable_origin::guarded(tx, id)?
                    && &stored.invocation == invocation
                    && stored.predecessors == keys
                    && stored.retry == retry
                    && super::named_returns::read_raw(tx, id)?.as_deref() == named
                    && write_scope::matches_declaration(tx, id, writes)?
                    && coverage::read_contract(tx, id)?.as_deref() == output_contract
                    && checkpoint::read_contract(tx, id)?.as_deref() == capture_contract
                    && consumption::read_contract(tx, id)?.as_deref() == consumption_contract
                    && protected::read_binding(tx, id)?.as_deref() == protected_binding
                    && consumption::read_intent(tx, id)?.as_deref() == consumption_intent
                    && consumption::read_gated_recipe(tx, id)?.as_deref() == gated_recipe
                    && consumption::read_combined_plan(tx, id)?.as_deref() == combined_plan
                    && once::route(tx, id)? == once_only
                    && protected::gated_route(tx, id)? == gated_dispatch
                {
                    Ok(())
                } else {
                    Err(Rejection::Conflict.into())
                };
            }
            #[cfg(target_os = "linux")]
            if !fresh_preview
                && deployment.namespace == super::local_preview::NAMESPACE
                && super::preview_retry::has_extended_retry(tx)?
            {
                return Err(Rejection::Conflict.into());
            }
            if !predecessors.is_empty() {
                let found: i64 = tx.query_row(
                    "SELECT count(*) FROM invocation WHERE run = ?1 AND revision = ?2
                    AND task IN (SELECT value FROM json_each(?3))",
                    params![id.run, id.revision, keys],
                    |r| r.get(0),
                )?;
                require(found == predecessors.len() as i64)?;
            }
            if tx.execute("INSERT INTO invocation (run, revision, task, definition, inputs, output_contract, retry_safe, predecessors, scope_count, required_outputs, capture_contract, consumption_contract, protected_binding, protected_consumption, gated_dispatch, gated_recipe, once_only, combined_plan, retry_delay_ms, retry_max, retry_exponential, named_returns, named_only, origin_required)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24)", params![id.run, id.revision, id.task, invocation.definition,
                 invocation.inputs, invocation.output_contract, invocation.loss_policy == LossPolicy::RetrySafe, keys,
                 writes.map_or(0, |w| w.scopes().len() as i64), output_contract, capture_contract, consumption_contract, protected_binding, consumption_intent, gated_dispatch, gated_recipe, once_only, combined_plan,
                 retry.map(|policy| policy.delay_ms), retry.map(|policy| policy.max_retries),
                 retry.map(|policy| policy.backoff == RetryBackoff::Exponential), named, named.is_some(), origin_required])? != 1 {
                return Err(CommandError::Format);
            }
            if let Some(writes) = writes {
                write_scope::declare(tx, id, writes)?;
            }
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
