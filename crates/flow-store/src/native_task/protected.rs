//! Explicit native admission; no external dispatch or recovery resolution.
use super::*;
use flow_model::protected_admission::{MAX_APPLICATIONS, ProtectedAdmission};
use flow_model::{
    native_consumption::ProtectedConsumptionIntent, native_dispatch_gate::DispatchGate,
};

pub(super) fn gated_route(conn: &Connection, id: &InvocationId) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT gated_dispatch FROM invocation WHERE (run, revision, task) = (?1, ?2, ?3)",
        params![id.run, id.revision, id.task],
        |row| row.get(0),
    )?)
}

fn keys(raw: &str, namespace: &str) -> Result<impl Iterator<Item = (&'static str, String)>> {
    let (bound_namespace, operation, applications): (String, String, Vec<String>) =
        serde_json::from_str(raw).map_err(|_| CommandError::Format)?;
    if bound_namespace != namespace
        || !valid_key(&operation)
        || applications.len() > MAX_APPLICATIONS
        || !applications.iter().all(|key| valid_digest(key))
        || applications.windows(2).any(|p| p[0] >= p[1])
        || serde_json::to_string(&(&bound_namespace, &operation, &applications))
            .map_err(|_| CommandError::Format)?
            != raw
    {
        return Err(CommandError::Format);
    }
    Ok(std::iter::once(("operation", operation))
        .chain(applications.into_iter().map(|key| ("application", key))))
}

pub(super) fn read_binding(tx: &Connection, id: &InvocationId) -> Result<Option<String>> {
    Ok(tx.query_row(
        "SELECT protected_binding FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
        params![id.run, id.revision, id.task],
        |r| r.get(0),
    )?)
}

pub(super) enum ClaimRoute<'a> {
    Regular,
    #[cfg(target_os = "linux")]
    MappedWindowSink(super::mapped_window_sink::ExpectedPin<'a>),
    #[cfg(target_os = "linux")]
    ScheduledSealedJson(&'a Invocation),
    #[cfg(target_os = "linux")]
    CampaignStage,
    #[cfg(target_os = "linux")]
    CampaignApply,
    #[cfg(target_os = "linux")]
    PreviewTextCheck(&'a super::materialization::local_text_check::PreviewCheckAuthority<'a>),
    #[cfg(test)]
    DailyFixture(&'a super::daily_predecessor_fixture::Reservation),
    #[cfg(target_os = "linux")]
    Mapped(&'a super::mapped_admission::VerifiedMappedBinding<'a>),
    #[cfg(target_os = "linux")]
    DeferredOrdinary(&'a mut Option<Vec<u8>>),
    #[cfg(target_os = "linux")]
    LocalExecutable(&'a ExecutableOriginPin),
    #[cfg(target_os = "linux")]
    MonthlyMaterialization(
        &'a super::preview_materialization::monthly::StagedMonthlyMaterialization,
    ),
    #[cfg(target_os = "linux")]
    LocalNamedOrigin(super::executable_origin::NamedProducerOrigin<'a>),
    #[cfg(target_os = "linux")]
    NamedOriginConsumer {
        origin: super::executable_origin::NamedConsumerOrigin<'a>,
        producer: &'a Receipt,
        resolved: &'a mut Option<super::local_named_input::ResolvedInput>,
    },
    #[cfg(target_os = "linux")]
    LocalNamed {
        invocation: &'a Invocation,
        contract: &'a flow_model::result_bundle::NamedReturnContract,
        stock: bool,
    },
    #[cfg(target_os = "linux")]
    NamedConsumer {
        invocation: &'a Invocation,
        input: &'a LocalNamedInput,
        resolved: &'a mut Option<super::local_named_input::ResolvedInput>,
        stock: bool,
    },
    Gated,
    OrderedGated,
    Once,
    GatedOnce,
    Combined {
        recipe: &'a str,
        contract: &'a flow_model::native_consumption::CombinedConsumptionContract,
    },
}

enum AttemptOrigin<'a> {
    Scalar(&'a ExecutableOriginPin),
    #[cfg(target_os = "linux")]
    MonthlyMaterialization(
        &'a super::preview_materialization::monthly::StagedMonthlyMaterialization,
    ),
    #[cfg(target_os = "linux")]
    Mapped(&'a super::mapped_admission::VerifiedMappedBinding<'a>),
    #[cfg(target_os = "linux")]
    Named(super::executable_origin::NamedProducerOrigin<'a>),
    #[cfg(target_os = "linux")]
    NamedConsumer(super::executable_origin::NamedConsumerOrigin<'a>),
}

impl SqliteTaskStore {
    /// The trusted planner supplies canonical operation and application keys,
    /// validates accepted input references, and declares the complete write set.
    pub fn submit_protected(
        &mut self,
        invocation: &Invocation,
        admission: &ProtectedAdmission,
    ) -> Result<()> {
        self.submit_bound(
            invocation,
            None,
            &[],
            Some(admission.writes()),
            None,
            Some(placement::CompletionPin::Protected(
                &admission.binding_pin(),
            )),
        )
    }

    /// Reserve native admission explicitly. This library does not dispatch or
    /// retry an external operation. Ordinary workers cannot claim this work.
    pub fn claim_protected(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
        admission: &ProtectedAdmission,
    ) -> Result<Option<Admission>> {
        self.claim_inner(
            id,
            worker,
            lease_ms,
            Some(admission),
            None,
            ClaimRoute::Regular,
        )
    }

    /// Reserve exact gated consumption. The returned fence is not dispatch authority.
    pub fn reserve_gated_consumption(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
        admission: &ProtectedAdmission,
        intent: &ProtectedConsumptionIntent,
    ) -> Result<Option<Fence>> {
        self.claim_inner(
            id,
            worker,
            lease_ms,
            Some(admission),
            Some(&intent.canonical_json()),
            ClaimRoute::Gated,
        )
        .map(|value| value.map(|admission| admission.fence))
    }

    pub(super) fn claim_inner(
        &mut self,
        id: &InvocationId,
        worker_incarnation: &str,
        lease_ms: u32,
        protected: Option<&ProtectedAdmission>,
        expected_consumption: Option<&str>,
        mut route: ClaimRoute<'_>,
    ) -> Result<Option<Admission>> {
        require(
            id.is_valid()
                && valid_key(worker_incarnation)
                && (1..=MAX_LEASE_MS).contains(&lease_ms),
        )?;
        #[cfg(target_os = "linux")]
        let stock = matches!(self.schema, super::NativeSchema::Configured);
        #[cfg(test)]
        let writer = super::daily_predecessor_fixture::ClaimWriter {
            store: self,
            id,
            binding: match &route {
                ClaimRoute::DailyFixture(binding) => Some(*binding),
                _ => None,
            },
        };
        #[cfg(not(test))]
        let writer = self;
        writer.write(|tx, deployment| {
            #[cfg(target_os = "linux")]
            if stock
                && !super::backfill_campaign::stage_claim_allowed(tx, id, matches!(route, ClaimRoute::CampaignStage))?
            {
                return Ok(None);
            }
            #[cfg(target_os = "linux")]
            if stock {
                let campaign_apply = matches!(route, ClaimRoute::CampaignApply);
                if id.run.starts_with(super::backfill_campaign::APPLY_RUN_PREFIX) != campaign_apply
                    || (campaign_apply && !super::backfill_campaign::apply_allowed(tx, deployment, id, false)?)
                {
                    return Ok(None);
                }
            }
            #[cfg(target_os = "linux")]
            if (id.run == super::materialization::local_text_check::PREVIEW_CHECK_RUN)
                != matches!(route, ClaimRoute::PreviewTextCheck(_))
            {
                return Ok(None);
            }
            let slot = placement::registered_slot(tx, deployment, worker_incarnation)?;
            let Some(stored) = read_invocation(tx, id)? else {
                return Ok(None);
            };
            if stored.state != "ready" {
                return Ok(None);
            }
            #[cfg(target_os = "linux")]
            let keyed_predecessor = if stock {
                super::keyed_children::claim_predecessor(tx, deployment, id)?
            } else {
                None
            };
            #[cfg(target_os = "linux")]
            let mapped_sink = match &route {
                ClaimRoute::MappedWindowSink(expected) => {
                    require(stock && stored.epoch == 0 && protected.is_none() && expected_consumption.is_none())?;
                    Some(*expected)
                }
                _ => None,
            };
            #[cfg(target_os = "linux")]
            if stock && !super::mapped_window_sink::check_claim(tx, deployment, id, mapped_sink)? {
                return Ok(None);
            }
            #[cfg(target_os = "linux")]
            match &route {
                ClaimRoute::ScheduledSealedJson(expected)
                    if stored.epoch == 0 && &stored.invocation == *expected => (),
                ClaimRoute::ScheduledSealedJson(_) => return Ok(None),
                _ if stored.invocation.definition
                    == super::trigger::catalog::scheduled_sealed_json::definition() => return Ok(None),
                _ => (),
            }
            #[cfg(target_os = "linux")]
            let deferral_enabled = super::ordinary_deferral::enabled(tx)?;
            #[cfg(target_os = "linux")]
            let (deferred, continuation_wake) = if deferral_enabled {
                let private_continuation = matches!(route, ClaimRoute::DeferredOrdinary(_));
                if private_continuation {
                    if protected.is_some() || expected_consumption.is_some() {
                        return Err(Rejection::Conflict.into());
                    }
                    let Some(record) = super::ordinary_deferral::read(tx, deployment, &stored)? else {
                        return Ok(None);
                    };
                    let wake = record.next_wake.ok_or(CommandError::Format)?;
                    (Some(record), Some(wake))
                } else {
                    if super::ordinary_deferral::bound(tx, id)? {
                        return Ok(None);
                    }
                    if stored.epoch > 0 && stored.retry.is_some() {
                        if !matches!(route, ClaimRoute::Regular) {
                            return Err(CommandError::Format);
                        }
                        let wake = super::ordinary_deferral::closed_prefix(tx, &stored, stored.epoch, false)?
                            .ok_or(CommandError::Format)?;
                        (None, Some(wake))
                    } else if stored.epoch > 0 && id.run == local_preview::RUN
                        && stored.invocation.loss_policy == LossPolicy::Hold
                        && stored.invocation.output_contract == local_preview::output_contract()
                    {
                        // A noninitial ordinary Hold claim needs positive proof;
                        // losing both deferral witnesses cannot cold-start it.
                        return Err(CommandError::Format);
                    } else {
                        (None, None)
                    }
                }
            } else {
                if matches!(route, ClaimRoute::DeferredOrdinary(_)) {
                    return Err(CommandError::Format);
                }
                (None, None)
            };
            let StoredInvocation {
                invocation,
                epoch,
                placement,
                predecessors,
                retry,
                all_done,
                deadline_at_ms,
                ..
            } = stored;
            let ordinary = matches!(route, ClaimRoute::Regular);
            #[cfg(target_os = "linux")]
            let ordinary = ordinary || deferred.is_some() || matches!(route, ClaimRoute::ScheduledSealedJson(_));
            let origin = match &route {
                #[cfg(target_os = "linux")]
                ClaimRoute::Mapped(binding) => Some(AttemptOrigin::Mapped(binding)),
                #[cfg(target_os = "linux")]
                ClaimRoute::LocalExecutable(pin) => Some(AttemptOrigin::Scalar(pin)),
                #[cfg(target_os = "linux")]
                ClaimRoute::MonthlyMaterialization(plan) => Some(AttemptOrigin::MonthlyMaterialization(plan)),
                #[cfg(target_os = "linux")]
                ClaimRoute::LocalNamedOrigin(pin) => Some(AttemptOrigin::Named(*pin)),
                #[cfg(target_os = "linux")]
                ClaimRoute::NamedOriginConsumer { origin, .. } => Some(AttemptOrigin::NamedConsumer(*origin)),
                _ => None,
            };
            if origin.is_none() && super::executable_origin::guarded(tx, id)? {
                return Ok(None);
            }
            if origin.is_some() && (epoch != 0 || protected.is_some() || expected_consumption.is_some()) {
                return Err(Rejection::Conflict.into());
            }
            let private = super::named_returns::private_task(tx, id)?;
            let private_admitted = match &route {
                #[cfg(target_os = "linux")]
                ClaimRoute::LocalNamedOrigin(pin) => {
                    if !private || &invocation != pin.producer() {
                        return Err(Rejection::Conflict.into());
                    }
                    true
                }
                #[cfg(target_os = "linux")]
                ClaimRoute::NamedOriginConsumer { origin, .. } => {
                    if !private || &invocation != origin.consumer() {
                        return Err(Rejection::Conflict.into());
                    }
                    true
                }
                #[cfg(target_os = "linux")]
                ClaimRoute::LocalNamed { invocation: expected, contract, stock } => {
                    if !private || !super::named_returns::is_local(tx, id)? || epoch != 0 || protected.is_some() || expected_consumption.is_some()
                        || &invocation != *expected
                        || !(1..=if *stock { 3 } else { 2 }).contains(&SqliteTaskStore::read_local_preview(tx)?.1.len())
                        || super::named_returns::read_contract(tx, id)?.as_ref() != Some(*contract) {
                        return Err(Rejection::Conflict.into());
                    }
                    let retained = ordinary_inputs::read_named(tx)?;
                    if *stock != retained.is_some() || retained.is_some_and(|plan| !plan.is_producer(id)) {
                        return Err(Rejection::Conflict.into());
                    }
                    super::preview_retry::verify_pins(tx, expected, &[], None, placement.as_deref())?;
                    true
                }
                #[cfg(target_os = "linux")]
                ClaimRoute::NamedConsumer { invocation: expected, input, stock, .. } => {
                    if !private || super::named_returns::is_local(tx, id)? || epoch != 0 || &invocation != *expected
                        || !(2..=if *stock { 3 } else { 2 }).contains(&SqliteTaskStore::read_local_preview(tx)?.1.len()) {
                        return Err(Rejection::Conflict.into());
                    }
                    let retained = ordinary_inputs::read_named(tx)?;
                    if *stock != retained.is_some() || retained.is_some_and(|plan| {
                        !plan.matches_consumer(&expected.id, input)
                    }) {
                        return Err(Rejection::Conflict.into());
                    }
                    input.verify_pins(tx, expected, placement.as_deref())?;
                    true
                }
                _ if private => return Ok(None),
                _ => false,
            };
            #[cfg(target_os = "linux")]
            let objects = super::ordinary_object::read(tx)?;
            #[cfg(target_os = "linux")]
            if let Some(plan) = &objects {
                if !ordinary
                    || protected.is_some()
                    || expected_consumption.is_some()
                {
                    return Ok(None);
                }
                plan.codec(tx, id)?;
            }
            if deadline_at_ms.is_some()
                && (!ordinary
                    || protected.is_some()
                    || expected_consumption.is_some())
            {
                return Ok(None);
            }
            #[cfg(target_os = "linux")]
            if retry.is_some_and(|policy| policy.is_extended())
                && (all_done
                    || deployment.namespace != local_preview::NAMESPACE
                    || id.run != local_preview::RUN
                    || invocation.definition != id.revision
                    || (objects.is_none()
                        && (placement.is_some()
                            || invocation.output_contract != local_preview::output_contract()))
                    || !super::preview_retry::supports_extended_retry(tx, objects.as_ref())?)
            {
                return Err(CommandError::Format);
            }
            #[cfg(target_os = "linux")]
            if id.run == super::preview_materialization::RUN
                && !super::preview_materialization::dag::check_claim(tx, deployment, id)?
            {
                return Ok(None);
            }
            let combined_keys = match (consumption::read_combined_plan(tx, id)?, &route) {
                (Some(raw), ClaimRoute::Combined { recipe, contract }) => {
                    let retained =
                        consumption::checked_combined_plan(tx, &deployment.namespace, id, &raw)?;
                    if super::ordered_consumption::applies(tx, retained.intent())? {
                        return Ok(None);
                    }
                    if epoch != 0
                        || retained.digest() != contract.digest()
                        || retained.writes() != contract.writes()
                        || !consumption::matches_combined_recipe(&raw, recipe)?
                    {
                        return Err(Rejection::Conflict.into());
                    }
                    if !consumption::intent_pending(tx, retained.intent())? {
                        return Ok(None);
                    }
                    let pin = retained
                        .intent()
                        .binding_pin()
                        .map_err(|_| CommandError::Format)?;
                    Some(keys(&pin, &deployment.namespace)?.collect::<Vec<_>>())
                }
                (None, ClaimRoute::Combined { .. }) | (Some(_), _) => return Ok(None),
                (None, _) => None,
            };
            let gated = matches!(
                route,
                ClaimRoute::Gated | ClaimRoute::OrderedGated | ClaimRoute::GatedOnce | ClaimRoute::Combined { .. }
            );
            #[cfg(target_os = "linux")]
            let gated = gated || matches!(route, ClaimRoute::CampaignApply);
            let write_once = matches!(route, ClaimRoute::Once | ClaimRoute::GatedOnce);
            // A declared ordinary once scope uses the regular preview claim,
            // with the same guards, reservation and hold as the once route.
            #[cfg(target_os = "linux")]
            let write_once = write_once
                || (matches!(route, ClaimRoute::Regular)
                    && deployment.namespace == local_preview::NAMESPACE
                    && epoch == 0
                    && super::preview_once::is_preview_once(tx, id)?)
                // A bound scheduled once root uses the same regular claim.
                || (matches!(route, ClaimRoute::Regular)
                    && epoch == 0
                    && super::scheduled_once::is_scheduled_once(tx, id)?);
            if gated_route(tx, id)? != gated || once::route(tx, id)? != write_once {
                return Ok(None);
            }
            if gated
                && (super::non_start::is_selected_replacement(tx, id)?
                    || super::repeat::is_selected_replacement(tx, id)?
                    || (write_once && super::once_recovery::is_selected_replacement(tx, id)?))
            {
                return Ok(None);
            }
            if let Some(expected) = expected_consumption {
                let Some(stored) = consumption::read_intent(tx, id)? else {
                    return Ok(None);
                };
                if stored != expected {
                    return Err(Rejection::Conflict.into());
                }
            }
            if super::ordered_consumption::present(tx)? {
                match consumption::read_intent_pins(tx, id, &deployment.namespace)? {
                    Some((intent, _)) => {
                        if !super::ordered_consumption::allowed(tx, deployment, id, &intent, matches!(route, ClaimRoute::OrderedGated))? {
                            return Ok(None);
                        }
                    }
                    None if consumption::read_contract(tx, id)?.is_some() => return Ok(None),
                    None if matches!(route, ClaimRoute::OrderedGated) => return Ok(None),
                    None => {}
                }
            } else if let Some(raw) = consumption::read_gated_recipe(tx, id)?
                && flow_model::native_selection::ExactCaptureRequest::parse_retained(&raw).is_err()
            {
                return Err(CommandError::Format);
            } else if matches!(route, ClaimRoute::OrderedGated) {
                return Ok(None);
            }
            let stored = read_binding(tx, id)?;
            let retained = if let Some(keys) = combined_keys {
                keys
            } else {
                match (stored, protected) {
                    (None, None) => Vec::new(),
                    (Some(raw), Some(admission)) => {
                        if admission.writes().namespace().as_str() != deployment.namespace
                            || raw != admission.binding_pin()
                            || !write_scope::matches_declaration(tx, id, Some(admission.writes()))?
                        {
                            return Err(Rejection::Conflict.into());
                        }
                        if !consumption::still_pending(
                            tx,
                            &invocation,
                            &deployment.namespace,
                            &raw,
                        )? {
                            return Ok(None);
                        }
                        keys(&raw, &deployment.namespace)?.collect::<Vec<_>>()
                    }
                    _ => return Ok(None),
                }
            };
            #[cfg(target_os = "linux")]
            let retained_inputs = deferred.as_ref().and_then(|record| record.inputs.as_ref());
            #[cfg(not(target_os = "linux"))]
            let retained_inputs: Option<&Vec<PredecessorEvidence>> = None;
            let evidence = if let Some(inputs) = retained_inputs {
                Some(inputs.clone())
            } else if all_done {
                if !matches!(route, ClaimRoute::Regular)
                    || protected.is_some()
                    || expected_consumption.is_some()
                    || retry.is_some()
                    || epoch != 0
                    || placement.is_some()
                    || placement::head(tx)?.is_some()
                {
                    return Err(CommandError::Format);
                }
                #[cfg(target_os = "linux")]
                if deployment.namespace != local_preview::NAMESPACE
                    || id.run != local_preview::RUN
                    || invocation.definition != id.revision
                    || invocation.output_contract
                        != super::ordinary_object::read(tx)?
                            .map_or_else(local_preview::output_contract, |plan| plan.digest)
                    || invocation.loss_policy != LossPolicy::Hold
                {
                    return Err(CommandError::Format);
                }
                predecessors::terminal(tx, id, &predecessors)?
            } else {
                predecessors::successful(tx, id, &predecessors)?
            };
            let Some(predecessors) = evidence else {
                return Ok(None);
            };
            #[cfg(target_os = "linux")]
            if keyed_predecessor.is_some_and(|expected| predecessors.as_slice() != [expected]) {
                return Err(CommandError::Format);
            }
            let placement_revision = placement::check_claim(
                tx,
                &invocation,
                placement.as_deref(),
                worker_incarnation,
                &slot,
            )?;
            #[cfg(target_os = "linux")]
            if deferred.is_some() && !super::ordinary_deferral::replacement_ready(tx, id)? {
                return Ok(None);
            }
            // A retried standalone materialization batch keeps its original
            // reservation across attempts instead of reserving again.
            #[cfg(target_os = "linux")]
            let retained_generation = super::preview_materialization::retry::retained_generation(
                tx,
                id,
                epoch.checked_add(1).ok_or(CommandError::Format)?,
            )?;
            #[cfg(not(target_os = "linux"))]
            let retained_generation: Option<i64> = None;
            let Some(scoped) = write_scope::check_claim_except(tx, id, retained_generation)? else {
                return Ok(None);
            };
            require(retained_generation.is_none() || scoped)?;
            match &route {
                #[cfg(target_os = "linux")]
                ClaimRoute::PreviewTextCheck(authority) => {
                    authority.validate_claim(tx, deployment, id)?;
                }
                #[cfg(target_os = "linux")]
                ClaimRoute::MappedWindowSink(_) => require(scoped)?,
                _ => coverage::validate_pin(tx, &invocation, &deployment.namespace)?,
            }
            for (kind, key) in &retained {
                if tx.query_row(
                    "SELECT EXISTS (SELECT 1 FROM protected_key WHERE kind = ?1 AND key = ?2)",
                    params![kind, key],
                    |r| r.get::<_, bool>(0),
                )? {
                    return Ok(None);
                }
            }
            #[cfg(not(target_os = "linux"))]
            let (deferral_enabled, continuation_wake) = (false, None);
            let retry_eligible_at_ms = if deferral_enabled {
                continuation_wake
            } else if let Some(retry) = retry
                && epoch != 0
            {
                if !matches!(route, ClaimRoute::Regular) {
                    return Err(CommandError::Format);
                }
                let Some((failed_at_ms, eligible_at_ms)) = tx
                    .query_row(
                        "SELECT f.failed_at_ms, f.eligible_at_ms
                     FROM preview_retry_failure f JOIN attempt a USING (run, revision, task, epoch)
                     WHERE (f.run, f.revision, f.task, f.epoch) = (?1, ?2, ?3, ?4) AND a.state = 'retry_failed'",
                        params![id.run, id.revision, id.task, epoch],
                        |r| Ok((r.get(0)?, r.get::<_, i64>(1)?)),
                    )
                    .optional()?
                else {
                    return Err(CommandError::Format);
                };
                if retry.eligible_for_retry(failed_at_ms, epoch) != Some(eligible_at_ms) {
                    return Err(CommandError::Format);
                }
                Some(eligible_at_ms)
            } else {
                None
            };
            let at = now(tx)?;
            if deadline_at_ms.is_some_and(|deadline| deadline <= at)
                || retry_eligible_at_ms.is_some_and(|eligible| eligible > at)
            {
                return Ok(None);
            }
            let epoch = epoch.checked_add(1).ok_or(CommandError::Format)?;
            let gate = gated.then_some(DispatchGate::Reserved.label());
            #[cfg(target_os = "linux")]
            if let ClaimRoute::NamedConsumer { input, resolved, .. } = &mut route {
                **resolved = Some(input.resolve(tx, &predecessors)?);
            }
            let (fence, lease_until_ms) = begin_attempt_until(
                tx,
                deployment,
                id,
                epoch,
                worker_incarnation,
                cap_lease(at + i64::from(lease_ms), deadline_at_ms),
                placement_revision,
                gate,
                private_admitted,
                origin,
            )?;
            #[cfg(target_os = "linux")]
            if objects.is_some() && epoch == 1
                && super::ordinary_deferral::placed_root(tx)?.as_ref() == Some(id)
            {
                super::ordinary_deferral::retain_inputs(tx, &fence, &predecessors)?;
            }
            #[cfg(target_os = "linux")]
            if let ClaimRoute::NamedOriginConsumer { origin, producer, resolved } = &mut route {
                **resolved = Some(super::local_named_input::retain_origin_admission_link(
                    tx, origin.input(), producer, &fence, &predecessors,
                )?);
            }
            if scoped && retained_generation.is_none() {
                let _generation = write_scope::reserve(tx, id, epoch)?;
                #[cfg(target_os = "linux")]
                if mapped_sink.is_some() {
                    super::mapped_window_sink::retain_claim(tx, &fence, _generation, &predecessors)?;
                    active_deadline(tx, deployment, &fence, now(tx)?)?;
                }
            }
            if write_once {
                once::retain(tx, id, &deployment.namespace, &fence.attempt)?;
            }
            for (kind, key) in retained {
                tx.execute(
                    "INSERT INTO protected_key VALUES (?1,?2,?3)",
                    params![kind, key, fence.attempt],
                )?;
            }
            #[cfg(target_os = "linux")]
            if let (ClaimRoute::DeferredOrdinary(checkpoint), Some(record)) = (&mut route, deferred) {
                **checkpoint = Some(record.checkpoint);
            }
            Ok(Some(Admission {
                invocation,
                lease_until_ms,
                predecessors,
                fence,
            }))
        })
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn begin_attempt(
    conn: &Connection,
    deployment: &Deployment,
    id: &InvocationId,
    epoch: i64,
    worker: &str,
    lease_ms: u32,
    placement_revision: Option<i64>,
    gate: Option<&str>,
) -> Result<(Fence, i64)> {
    begin_attempt_until(
        conn,
        deployment,
        id,
        epoch,
        worker,
        now(conn)? + i64::from(lease_ms),
        placement_revision,
        gate,
        false,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn begin_attempt_until(
    conn: &Connection,
    deployment: &Deployment,
    id: &InvocationId,
    epoch: i64,
    worker: &str,
    lease_until_ms: i64,
    placement_revision: Option<i64>,
    gate: Option<&str>,
    private_admitted: bool,
    origin: Option<AttemptOrigin<'_>>,
) -> Result<(Fence, i64)> {
    // All attempt inserts, including recovery replacements, use this seam.
    match origin {
        #[cfg(target_os = "linux")]
        Some(AttemptOrigin::Mapped(binding)) => {
            if epoch != 1 || private_admitted || gate.is_some() || placement_revision.is_some() {
                return Err(Rejection::Conflict.into());
            }
            binding.check_first_claim(conn, deployment, id, worker)?;
        }
        Some(AttemptOrigin::Scalar(pin)) => {
            if pin.invocation().id != *id || epoch != 1 || private_admitted || gate.is_some() {
                return Err(Rejection::Conflict.into());
            }
            super::executable_origin::check_first_claim(conn, pin)?;
        }
        #[cfg(target_os = "linux")]
        Some(AttemptOrigin::MonthlyMaterialization(plan)) => {
            if epoch != 1 || private_admitted || gate.is_some() || placement_revision.is_some() {
                return Err(Rejection::Conflict.into());
            }
            plan.check_first_claim(conn, id)?;
        }
        #[cfg(target_os = "linux")]
        Some(AttemptOrigin::Named(pin)) => {
            if epoch != 1 || !private_admitted || gate.is_some() || placement_revision.is_some() {
                return Err(Rejection::Conflict.into());
            }
            pin.check_first_claim(conn, id)?;
        }
        #[cfg(target_os = "linux")]
        Some(AttemptOrigin::NamedConsumer(pin)) => {
            if epoch != 1
                || !private_admitted
                || gate.is_some()
                || placement_revision.is_some()
                || &pin.consumer().id != id
                || !pin.matches(conn, (0, "ready"))?
            {
                return Err(Rejection::Conflict.into());
            }
        }
        None if super::executable_origin::guarded(conn, id)? => {
            return Err(Rejection::Conflict.into());
        }
        None => (),
    }
    if super::named_returns::private_task(conn, id)? != private_admitted {
        return Err(Rejection::Conflict.into());
    }
    let attempt = conn.query_row("INSERT INTO attempt (id, run, revision, task, epoch, deployment, worker, deadline, placement_revision, state, dispatch_gate)
        VALUES (lower(hex(randomblob(16))), ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'dispatch', ?9) RETURNING id",
        params![id.run, id.revision, id.task, epoch, deployment.incarnation, worker, lease_until_ms, placement_revision, gate], |r| r.get(0))?;
    if conn.execute("UPDATE invocation SET epoch = ?4, state = 'claimed' WHERE (run, revision, task) = (?1, ?2, ?3) AND state = 'ready' AND epoch = ?4 - 1",
        params![id.run, id.revision, id.task, epoch])? != 1 {
        return Err(CommandError::Format);
    }
    Ok((
        Fence {
            deployment: deployment.clone(),
            invocation: id.clone(),
            worker_incarnation: worker.to_owned(),
            attempt,
            epoch,
        },
        lease_until_ms,
    ))
}

pub(super) fn validate_attempt_keys(
    conn: &Connection,
    attempt: &str,
    binding: &str,
    namespace: &str,
) -> Result<()> {
    let expected = keys(binding, namespace)?;
    let mut read = conn.prepare(
        "SELECT kind,key FROM protected_key WHERE attempt = ?1 ORDER BY kind DESC,key LIMIT ?2",
    )?;
    let actual = read
        .query_map(params![attempt, MAX_APPLICATIONS as i64 + 2], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if !actual
        .iter()
        .map(|(kind, key)| (kind.as_str(), key.as_str()))
        .eq(expected
            .collect::<Vec<_>>()
            .iter()
            .map(|(kind, key)| (*kind, key.as_str())))
    {
        return Err(CommandError::Format);
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub(super) fn validate_history(conn: &Connection, namespace: &str) -> Result<()> {
    let invalid_gate: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM attempt a JOIN invocation i USING (run,revision,task)
         LEFT JOIN dispatch_gate_seal s ON s.attempt = a.id
         LEFT JOIN write_reservation r ON r.generation = s.hold_generation
         LEFT JOIN non_start_use u ON u.attempt = a.id
         LEFT JOIN once_recovery_use ou ON ou.hold_generation = s.hold_generation
         WHERE i.gated_dispatch <> (a.dispatch_gate IS NOT NULL)
            OR (i.gated_dispatch AND a.state = 'accepted' AND a.dispatch_gate IS NOT 'authorized')
            OR coalesce(a.dispatch_gate = 'sealed_without_authorization', 0) <> (s.attempt IS NOT NULL)
            OR (s.attempt IS NOT NULL AND (a.state <> 'held' OR r.released <> (u.attempt IS NOT NULL OR ou.hold_generation IS NOT NULL)
                OR i.state NOT IN ('held', 'cancel_held')
                OR (s.original_hold_reason = 'cancelled_after_admission' AND i.state <> 'cancel_held')
                OR (a.run,a.revision,a.task,a.epoch) <> (r.run,r.revision,r.task,r.epoch))))",
        [],
        |row| row.get(0),
    )?;
    if invalid_gate {
        return Err(CommandError::Format);
    }
    let invalid: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM protected_key k JOIN attempt a ON a.id = k.attempt
        JOIN invocation i USING (run,revision,task) WHERE i.protected_binding IS NULL)",
        [],
        |r| r.get(0),
    )?;
    if invalid {
        return Err(CommandError::Format);
    }
    let mut stmt = conn.prepare(
        "SELECT i.protected_binding,a.id FROM invocation i
        LEFT JOIN attempt a USING (run,revision,task) WHERE i.protected_binding IS NOT NULL",
    )?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let raw: String = row.get(0)?;
        if let Some(attempt) = row.get::<_, Option<String>>(1)? {
            super::non_start::validate_key_owner(conn, &attempt, &raw, namespace)?;
        } else {
            let _validated = keys(&raw, namespace)?;
        }
    }
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
