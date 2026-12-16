//! Exact accepted source evidence and a separately scoped pending metadata page.
use super::*;
use flow_core::capture_order::InitialBoundary;
use flow_model::{
    asset::content_ref,
    native_consumption::ProtectedConsumptionIntent,
    native_selection::{CaptureSelection, CaptureSelectionRequest, ExactCaptureRequest},
    native_task::EmptyCapture,
};

/// Pins for the older accepted input and the completed-empty end of the window.
/// The exact input selection's cut must be the completed-empty source revision.
#[doc(hidden)]
pub struct CatalogCaptureWindowSelection<'a> {
    pub deployment: &'a Deployment,
    pub original: &'a ExactCaptureRequest,
    pub producer_commit: &'a str,
    pub empty: InitialBoundary<'a>,
    pub empty_window: &'a str,
}

/// Native operands only, not a portable snapshot ID or a static wire format.
#[derive(Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct CatalogCaptureWindow {
    pub original: CaptureSelection,
    pub producer_receipt: Receipt,
    /// Available only for a confirmed initial ordered load of a stock
    /// scheduled orders batch in the cross-run join.
    pub initial_orders_definitions: Option<(String, String)>,
    pub bound_check: Option<CatalogBoundCaptureCheck>,
    #[cfg(target_os = "linux")]
    pub recency: Option<CaptureRecency>,
    pub completed_empty: EmptyCapture,
    pub empty_receipt: Receipt,
    /// Bounds and policy of this page, not independent projector inputs.
    pub pending_after: i64,
    pub pending_limit: u32,
    pub pending_policy: String,
    pub pending: PendingCapturePage,
}

/// The public metadata subset of the accepted check bound to the ordered
/// scope. The retained approval and the report bytes stay in the workspace.
#[doc(hidden)]
#[derive(Debug, PartialEq, Eq, serde::Serialize)]
pub struct CatalogBoundCaptureCheck {
    scope_digest: String,
    pub subject_commit: String,
    pub subject: flow_model::check::CheckSubject,
    evaluator: InvocationId,
    pub evaluation_commit: String,
    pub contract: String,
    pub verdict: flow_model::check::Verdict,
    outcome_digest: String,
    report_digest: String,
    scope_check_pin: String,
}

#[doc(hidden)]
pub struct CatalogOrderedPassSelection<'a> {
    pub delivery: &'a CatalogConsumptionSelection,
    pub confirmation_commit: &'a str,
    pub evaluation_commit: &'a str,
    pub sensor_evaluation: &'a str,
}

#[doc(hidden)]
pub struct CatalogOrderedPass {
    pub consumption: CatalogConsumptionPoint,
    pub check: CatalogBoundCaptureCheck,
    pub trigger: String,
    pub admission: super::ordered_consumption::OrderedSensorRequest,
}

/// Additional pins from the trusted owner of a joined selection, not proof of
/// that owner's authority. The evaluator invocation must have selected the
/// original input at this exact capture cut, not just the same subject.
#[doc(hidden)]
pub struct CatalogCaptureWindowCheckSelection<'a> {
    pub check: &'a CatalogExactCheckSelection,
    pub result_id: &'a str,
    pub original_selection_digest: &'a str,
    pub pending_selection_digest: &'a str,
}

/// Metadata from one transaction, not a reusable cut or dispatch authority.
#[doc(hidden)]
pub struct CatalogCaptureWindowCheck {
    pub capture: CatalogCaptureWindow,
    /// Retained even on an exact miss; a publisher must bind the selected
    /// evaluator commit, not just the presence/absence of a verdict.
    pub evaluation_commit: String,
    /// The original subject is required. No accepted evaluator, or an accepted
    /// evaluator without a verdict for this subject, means exact Unknown.
    pub check: CatalogVersionCheckEvidence,
}

/// Exact confirmation and hold pins. The read route determines which
/// relationships between runs, scopes, and source cuts are required.
#[doc(hidden)]
pub struct CatalogCaptureWindowDeliverySelection<'a> {
    pub producer_run: &'a str,
    pub confirmed: &'a CatalogConsumptionSelection,
    pub confirmation_commit: &'a str,
    pub held: &'a CatalogConsumptionSelection,
    pub held_attempt: &'a str,
    pub hold_generation: i64,
}

/// Select a delivery whose held invocation belongs to a different run from
/// the confirmed invocation. Each capture receipt has its own exact run pin.
#[doc(hidden)]
pub struct CatalogCrossRunCaptureDeliverySelection<'a> {
    pub delivery: CatalogCaptureWindowDeliverySelection<'a>,
    pub empty_run: &'a str,
    pub held_producer_run: &'a str,
    #[cfg(target_os = "linux")]
    pub recency: Option<CaptureRecencyPolicy>,
}

#[doc(hidden)]
pub type CatalogExportCaptureDelivery = (
    CatalogAcceptedRun,
    CatalogCaptureWindow,
    CatalogConsumptionPoint,
    CatalogInvocationEvidence,
);

#[doc(hidden)]
pub struct CatalogIndependentDelivery {
    pub confirmed: CatalogConsumptionPoint,
    pub held: CatalogConsumptionPoint,
    pub hold: CatalogInvocationEvidence,
    pub source_schema: String,
    pub confirmed_reader: String,
    pub held_reader: String,
}

#[cfg(target_os = "linux")]
mod sealed_json;
#[cfg(target_os = "linux")]
pub use sealed_json::CatalogSealedJsonInbox;

impl SqliteTaskStore {
    /// Read only the held and confirmed initial deliveries at one native cut.
    /// The two exact recipes bind their own scope, reader, and operation.
    #[doc(hidden)]
    pub fn read_catalog_independent_delivery(
        &self,
        run: &str,
        pins: &CatalogCaptureWindowDeliverySelection<'_>,
    ) -> Result<(CatalogAcceptedRun, CatalogIndependentDelivery)> {
        let (confirmed, held) = (pins.confirmed, pins.held);
        let held_id = &held.consumer_invocation;
        require(
            self.conn.is_readonly(rusqlite::MAIN_DB)?
                && valid_key(pins.producer_run)
                && valid_key(pins.confirmation_commit)
                && valid_key(pins.held_attempt)
                && pins.hold_generation > 0
                && confirmed.consumer_invocation.run == run
                && held_id.run != run
                && ![run, held_id.run.as_str()].contains(&preview_materialization::RUN)
                && confirmed.operation != held.operation
                && confirmed.capture.as_request().cut == held.capture.as_request().cut
                && confirmed.capture.as_request().target != held.capture.as_request().target,
        )?;
        let (read, _, selected) = self.read_catalog_run_selection_at(
            run,
            &[],
            &[],
            &[],
            CatalogReadCut::AttachedReadOnly,
            |tx, read| {
                let (confirmation, confirmed_plan) =
                    self.read_catalog_consumption_plan_at(tx, confirmed)?;
                let (unresolved, held_plan) = self.read_catalog_consumption_plan_at(tx, held)?;
                let CatalogConsumptionEvidence::Confirmed(accepted) = &confirmation.evidence else {
                    return Err(Rejection::Conflict.into());
                };
                let ([original], [held_input]) = (confirmed_plan.batches(), held_plan.batches())
                else {
                    return Err(CommandError::Format);
                };
                require(
                    confirmation.producer_receipt == unresolved.producer_receipt
                        && confirmation
                            .producer_receipt
                            .completion
                            .fence
                            .invocation
                            .run
                            == pins.producer_run
                        && original.batch == held_input.batch
                        && original.reader != held_input.reader
                        && confirmed_plan.scope() != held_plan.scope()
                        && accepted.consumer_receipt.completion.commit == pins.confirmation_commit,
                )?;
                require_run_receipt(read, &accepted.consumer_receipt)?;
                let origin = InitialBoundary {
                    revision: original
                        .batch
                        .capture
                        .revision()
                        .ok_or(CommandError::Format)?,
                    commit: &original.batch.commit,
                };
                for (point, plan) in [(confirmed, &confirmed_plan), (held, &held_plan)] {
                    ordered_consumption::verify_catalog_sensor_admission(
                        tx,
                        &self.deployment,
                        &point.consumer_invocation,
                        &point.capture,
                        plan.scope(),
                        origin,
                        true,
                    )?;
                }
                let hold =
                    self.read_catalog_delivery_hold(tx, read, pins, &unresolved, &held_plan)?;
                Ok(CatalogIndependentDelivery {
                    confirmed: confirmation,
                    held: unresolved,
                    hold,
                    source_schema: original.batch.capture.schema.clone(),
                    confirmed_reader: original.reader.clone(),
                    held_reader: held_input.reader.clone(),
                })
            },
        )?;
        Ok((read, selected))
    }

    /// Read one settled PASS-gated initial delivery or correction, its
    /// retained admission, and exact accepted check in the same snapshot.
    pub(in crate::native_task) fn read_catalog_ordered_pass(
        &self,
        run: &str,
        batches: &[String],
        pins: &CatalogOrderedPassSelection<'_>,
    ) -> Result<(CatalogAcceptedRun, CatalogOrderedPass)> {
        let delivery = pins.delivery;
        require(
            self.conn.is_readonly(rusqlite::MAIN_DB)?
                && delivery.consumer_invocation.run == run
                && self.deployment.namespace != local_preview::NAMESPACE
                && valid_key(pins.confirmation_commit)
                && valid_key(pins.evaluation_commit)
                && valid_digest(pins.sensor_evaluation)
                && batches.len() == 1,
        )?;
        let (read, _, selected) =
            self.read_catalog_run_selection(run, &[], batches, &[], |tx, read| {
                let (point, plan) = self.read_catalog_consumption_plan_at(tx, delivery)?;
                let CatalogConsumptionEvidence::Confirmed(accepted) = &point.evidence else {
                    return Err(Rejection::Conflict.into());
                };
                require_run_receipt(read, &accepted.consumer_receipt)?;
                require(
                    accepted.consumer_receipt.completion.commit == pins.confirmation_commit
                        && read
                            .archives
                            .iter()
                            .flat_map(|batch| &batch.events)
                            .any(|event| event.event_id == pins.confirmation_commit),
                )?;
                let scope = plan.scope();
                let (check, trigger, admission) =
                    ordered_consumption::verify_catalog_pass_admission(
                        tx,
                        &self.deployment,
                        &delivery.consumer_invocation,
                        &delivery.capture,
                        scope,
                        pins.evaluation_commit,
                    )?;
                require(check.subject == point.materialization)?;
                let check = project_bound_check(check, scope)?;
                require(
                    check.evaluation_commit == pins.evaluation_commit
                        && check.verdict == flow_model::check::Verdict::Pass
                        && admission.evaluation == pins.sensor_evaluation
                        && admission.request == accepted.confirmation.operation(),
                )?;
                Ok(CatalogOrderedPass {
                    consumption: point,
                    check,
                    trigger,
                    admission,
                })
            })?;
        Ok((read, selected))
    }

    /// Read one capture window under the existing deployment-checked catalog
    /// transaction. Scope, reader and policy come from the independent pending
    /// selector; none is inferred from the producer or from empty completion.
    /// No CAS, source adapter or destination operations are performed.
    #[doc(hidden)]
    pub fn read_catalog_export_with_capture_window(
        &self,
        run: &str,
        pins: &CatalogCaptureWindowSelection<'_>,
        pending: &CaptureSelectionRequest<'_>,
    ) -> Result<(CatalogAcceptedRun, CatalogCaptureWindow)> {
        require(self.conn.is_readonly(rusqlite::MAIN_DB)?)?;
        validate_window(pins, pending)?;
        let (read, _, point) = self.read_catalog_run_selection(run, &[], &[], &[], |tx, _| {
            self.read_catalog_capture_window_at(tx, pins, pending)
        })?;
        require_run_receipt(&read, &point.producer_receipt)?;
        Ok((read, point))
    }

    /// Join exact capture, confirmation and native hold metadata in one
    /// read-only snapshot. Never contact a destination or use absence of a
    /// confirmation as evidence that a delivery did not happen.
    #[doc(hidden)]
    pub fn read_catalog_export_with_capture_delivery(
        &self,
        run: &str,
        pins: &CatalogCaptureWindowSelection<'_>,
        pending: &CaptureSelectionRequest<'_>,
        delivery: &CatalogCaptureWindowDeliverySelection<'_>,
    ) -> Result<CatalogExportCaptureDelivery> {
        require(delivery.held.consumer_invocation.run == run)?;
        self.read_capture_delivery(
            run,
            pins,
            pending,
            &CatalogCrossRunCaptureDeliverySelection {
                delivery: CatalogCaptureWindowDeliverySelection { ..*delivery },
                empty_run: delivery.producer_run,
                held_producer_run: delivery.producer_run,
                #[cfg(target_os = "linux")]
                recency: None,
            },
            &[],
        )
    }

    /// Read the confirmed consumer run and one explicitly pinned held
    /// invocation from another run, without broadening general catalog reads.
    #[doc(hidden)]
    pub fn read_catalog_export_with_cross_run_capture_delivery(
        &self,
        run: &str,
        pins: &CatalogCaptureWindowSelection<'_>,
        pending: &CaptureSelectionRequest<'_>,
        selection: &CatalogCrossRunCaptureDeliverySelection<'_>,
    ) -> Result<CatalogExportCaptureDelivery> {
        self.read_cross_run_capture_delivery(run, pins, pending, selection, &[])
    }

    pub(in crate::native_task) fn read_cross_run_capture_delivery(
        &self,
        run: &str,
        pins: &CatalogCaptureWindowSelection<'_>,
        pending: &CaptureSelectionRequest<'_>,
        selection: &CatalogCrossRunCaptureDeliverySelection<'_>,
        batches: &[String],
    ) -> Result<CatalogExportCaptureDelivery> {
        require(selection.delivery.held.consumer_invocation.run != run)?;
        self.read_capture_delivery(run, pins, pending, selection, batches)
    }

    fn read_capture_delivery(
        &self,
        run: &str,
        pins: &CatalogCaptureWindowSelection<'_>,
        pending: &CaptureSelectionRequest<'_>,
        selection: &CatalogCrossRunCaptureDeliverySelection<'_>,
        batches: &[String],
    ) -> Result<CatalogExportCaptureDelivery> {
        require(self.conn.is_readonly(rusqlite::MAIN_DB)?)?;
        validate_window(pins, pending)?;
        let delivery = &selection.delivery;
        let producer_runs = [
            delivery.producer_run,
            selection.empty_run,
            selection.held_producer_run,
        ];
        #[cfg(target_os = "linux")]
        require(selection.recency.is_none() || batches.is_empty())?;
        let (confirmed, held) = (delivery.confirmed, delivery.held);
        let held_id = &held.consumer_invocation;
        require(
            producer_runs.into_iter().all(valid_key)
                && valid_key(delivery.confirmation_commit)
                && valid_key(delivery.held_attempt)
                && delivery.hold_generation > 0
                && confirmed.consumer_invocation.run == run
                && run != preview_materialization::RUN
                && held_id.is_valid()
                && held_id.run != preview_materialization::RUN
                && &confirmed.consumer_invocation != held_id,
        )?;
        for selection in [confirmed, held] {
            let request = selection.capture.as_request();
            if selection.deployment != *pins.deployment
                || request.source != pending.source
                || request.cut > pending.cut
            {
                return Err(Rejection::Conflict.into());
            }
        }
        let (read, _, (window, confirmation, point)) =
            self.read_catalog_run_selection(run, &[], batches, &[], |tx, read| {
                let mut window = self.read_catalog_capture_window_at(tx, pins, pending)?;
                let (confirmation, _) = self.read_catalog_consumption_plan_at(tx, confirmed)?;
                let (held_point, held_plan) = self.read_catalog_consumption_plan_at(tx, held)?;
                let CatalogConsumptionEvidence::Confirmed(accepted) = &confirmation.evidence else {
                    return Err(Rejection::Conflict.into());
                };
                let [original] = window.original.batches() else {
                    return Err(CommandError::Format);
                };
                if [
                    &window.producer_receipt,
                    &window.empty_receipt,
                    &held_point.producer_receipt,
                ]
                .iter()
                .zip(producer_runs)
                .any(|(receipt, run)| receipt.completion.fence.invocation.run != run)
                    || accepted.consumer_receipt.completion.commit != delivery.confirmation_commit
                    || confirmation.producer_receipt != window.producer_receipt
                    || original.batch.materializations.as_slice()
                        != std::slice::from_ref(&confirmation.materialization)
                    || held_point.materialization.id == confirmation.materialization.id
                    || held_plan.scope() != accepted.confirmation.scope()
                    || held_plan.scope() != window.pending.selection.scope()
                    || !window.pending.selection.batches().iter().any(|batch| {
                        batch.batch.commit == held.producer_commit
                            && batch
                                .batch
                                .materializations
                                .contains(&held_point.materialization)
                    })
                {
                    return Err(Rejection::Conflict.into());
                }
                require_run_receipt(read, &accepted.consumer_receipt)?;
                #[cfg(target_os = "linux")]
                if let Some(policy) = selection.recency {
                    window.recency = Some(capture_freshness::read_capture_recency_at(
                        tx,
                        &window.producer_receipt,
                        policy,
                    )?);
                }
                let point =
                    self.read_catalog_delivery_hold(tx, read, delivery, &held_point, &held_plan)?;
                if held_id.run != run && original.batch.capture.expected_revision == 0 {
                    let producer =
                        read_invocation(tx, &window.producer_receipt.completion.fence.invocation)?
                            .ok_or(CommandError::Format)?;
                    let definition = producer.invocation.definition;
                    if definition == checkpoint::scheduled_batch_definition()
                        && let Some(consumer) = ordered_consumption::initial_catalog_definition(
                            tx,
                            &confirmed.consumer_invocation,
                            &confirmed.capture,
                        )?
                    {
                        window.initial_orders_definitions = Some((definition, consumer));
                    }
                }
                #[cfg(target_os = "linux")]
                if self.deployment.namespace != local_preview::NAMESPACE {
                    window.bound_check =
                        read_bound_delivery_check(tx, &self.deployment, &window, confirmed, held)?;
                }
                if !batches.is_empty() {
                    require(
                        window.bound_check.is_some()
                            && read
                                .archives
                                .iter()
                                .flat_map(|batch| &batch.events)
                                .any(|event| event.event_id == delivery.confirmation_commit),
                    )?;
                }
                Ok((window, confirmation, point))
            })?;
        Ok((read, window, confirmation, point))
    }

    fn read_catalog_delivery_hold(
        &self,
        tx: &rusqlite::Transaction<'_>,
        read: &CatalogAcceptedRun,
        pins: &CatalogCaptureWindowDeliverySelection<'_>,
        held: &CatalogConsumptionPoint,
        plan: &CaptureSelection,
    ) -> Result<CatalogInvocationEvidence> {
        let id = &pins.held.consumer_invocation;
        let hold = consumption::read_held(tx, id, &self.deployment.namespace)?
            .ok_or(Rejection::Conflict)?;
        let intent = ProtectedConsumptionIntent::for_selection(plan, &pins.held.operation)
            .map_err(CommandError::Selection)?;
        if held.evidence != CatalogConsumptionEvidence::Unknown
            || hold.intent != intent
            || hold.hold.summary.attempt != pins.held_attempt
            || hold.hold.summary.generation != pins.hold_generation
        {
            return Err(Rejection::Conflict.into());
        }
        let point = self
            .read_catalog_invocation_at(tx, id, read.captured_at)?
            .ok_or(CommandError::Format)?;
        if point.accepted.is_some()
            || point.recovery_hold != Some(CatalogRecoveryHold::Scoped(hold.hold))
            || read
                .tasks
                .iter()
                .any(|task| &task.receipt.completion.fence.invocation == id)
        {
            return Err(CommandError::Format);
        }
        Ok(point)
    }

    /// Join the exact original capture and its selected evaluator on one
    /// read-only cut. The pending page keeps its independent scope and pins.
    /// Never substitute a correction, even if its landing bytes are identical.
    #[doc(hidden)]
    pub fn read_catalog_export_with_capture_window_check(
        &self,
        run: &str,
        pins: &CatalogCaptureWindowSelection<'_>,
        pending: &CaptureSelectionRequest<'_>,
        joined: &CatalogCaptureWindowCheckSelection<'_>,
    ) -> Result<(CatalogAcceptedRun, CatalogCaptureWindowCheck)> {
        require(self.conn.is_readonly(rusqlite::MAIN_DB)?)?;
        validate_window(pins, pending)?;
        joined.check.validate()?;
        require(
            content_ref(joined.result_id, "result").is_ok()
                && valid_digest(joined.original_selection_digest)
                && valid_digest(joined.pending_selection_digest),
        )?;
        let (read, _, point) = self.read_catalog_run_selection(run, &[], &[], &[], |tx, _| {
            let capture = self.read_catalog_capture_window_at(tx, pins, pending)?;
            let [batch] = capture.original.batches() else {
                return Err(CommandError::Format);
            };
            let [original] = batch.batch.materializations.as_slice() else {
                return Err(CommandError::Format);
            };
            if capture.original.digest() != joined.original_selection_digest
                || capture.pending.selection.digest() != joined.pending_selection_digest
                || original.commit != joined.check.subject_commit
                || original.id != joined.check.materialization_id
                || original.check_subject().result_id != joined.result_id
            {
                return Err(Rejection::Conflict.into());
            }
            let check = self
                .read_catalog_version_check_at(tx, joined.check)?
                .ok_or(CommandError::Format)?;
            if &check.0 != original {
                return Err(CommandError::Format);
            }
            if let Some((receipt, _)) = &check.1 {
                let fence = &receipt.completion.fence;
                if fence.deployment != self.deployment {
                    return Err(Rejection::Stale.into());
                }
                let evaluator =
                    read_invocation(tx, &fence.invocation)?.ok_or(CommandError::Format)?;
                if evaluator.invocation.inputs != capture.original.digest() {
                    return Err(Rejection::Conflict.into());
                }
            }
            Ok(CatalogCaptureWindowCheck {
                capture,
                evaluation_commit: joined.check.evaluation_commit.clone(),
                check,
            })
        })?;
        // Both receipts come from the same transaction as the accepted run;
        // the separate exact-check native reader need not have this policy.
        require_run_receipt(&read, &point.capture.producer_receipt)?;
        if let Some((receipt, _)) = &point.check.1 {
            require_run_receipt(&read, receipt)?;
        }
        Ok((read, point))
    }

    fn read_catalog_capture_window_at(
        &self,
        tx: &rusqlite::Transaction<'_>,
        pins: &CatalogCaptureWindowSelection<'_>,
        pending: &CaptureSelectionRequest<'_>,
    ) -> Result<CatalogCaptureWindow> {
        let (original, producer_receipt) =
            self.read_catalog_capture_at(tx, pins.deployment, pins.original, pins.producer_commit)?;
        let [batch] = original.batches() else {
            return Err(CommandError::Format);
        };
        if batch.batch.capture.revision().ok_or(CommandError::Format)? >= pins.empty.revision {
            return Err(Rejection::Conflict.into());
        }
        let source = &batch.batch.capture.source;
        let namespace = &self.deployment.namespace;
        let empty_receipt =
            capture_order::completed_empty(tx, namespace, source, pins.empty, pins.empty_window)?
                .ok_or(Rejection::Conflict)?;
        if empty_receipt.completion.fence.deployment != self.deployment {
            return Err(Rejection::Stale.into());
        }
        // `completed_empty` has already verified this immutable envelope's
        // digest against the successful receipt, with no bundle or batch.
        let completed_empty =
            checkpoint::lookup_capture(tx, pins.empty.commit)?.ok_or(CommandError::Format)?;
        Ok(CatalogCaptureWindow {
            original,
            producer_receipt,
            initial_orders_definitions: None,
            bound_check: None,
            #[cfg(target_os = "linux")]
            recency: None,
            completed_empty,
            empty_receipt,
            pending_after: pending.after,
            pending_limit: pending.limit,
            pending_policy: pending.policy.into(),
            pending: self.read_pending_capture_page_at(tx, pending, true)?,
        })
    }
}

#[cfg(target_os = "linux")]
fn read_bound_delivery_check(
    tx: &rusqlite::Transaction<'_>,
    deployment: &Deployment,
    window: &CatalogCaptureWindow,
    confirmed: &CatalogConsumptionSelection,
    held: &CatalogConsumptionSelection,
) -> Result<Option<CatalogBoundCaptureCheck>> {
    use super::super::materialization::local_text_check::capture;

    let Some(check) = capture::read_bound_check(tx, deployment)? else {
        return Ok(None);
    };
    // Only the stopped stock cross-run sensor window publishes this join.
    // Use the two historical admissions; a held successor can still be unresolved.
    let [original] = window.original.batches() else {
        return Err(CommandError::Format);
    };
    require(window.initial_orders_definitions.is_some())?;
    let origin = InitialBoundary {
        revision: original
            .batch
            .capture
            .revision()
            .ok_or(CommandError::Format)?,
        commit: &original.batch.commit,
    };
    let scope = window.pending.selection.scope();
    let [original_trigger, held_trigger] =
        [(confirmed, true), (held, false)].map(|(point, first)| {
            ordered_consumption::verify_catalog_sensor_admission(
                tx,
                deployment,
                &point.consumer_invocation,
                &point.capture,
                scope,
                origin,
                first,
            )
        });
    require(original_trigger? == held_trigger?)?;

    // Do not label an unselected version. A check on the pending version is
    // distinct from the confirmed consumption of the original version.
    require(
        std::iter::once(original)
            .chain(window.pending.selection.batches())
            .any(|selected| selected.batch.materializations.contains(&check.subject)),
    )?;
    Ok(Some(project_bound_check(check, scope)?))
}

#[cfg(target_os = "linux")]
fn project_bound_check(
    check: PreviewLocalTextCheckBinding,
    scope: &flow_model::native_consumption::ConsumptionScope,
) -> Result<CatalogBoundCaptureCheck> {
    let (_, scope_check_pin) =
        super::super::materialization::local_text_check::capture::accepted_pin(&check)?;
    let PreviewTextCheckState::Accepted {
        receipt,
        report,
        verdict,
    } = check.state
    else {
        return Err(CommandError::Format);
    };
    let [slot] = check.contract.check_slots() else {
        return Err(CommandError::Format);
    };
    Ok(CatalogBoundCaptureCheck {
        scope_digest: scope.digest(),
        subject_commit: check.subject.commit,
        subject: slot.subject.clone(),
        evaluator: receipt.completion.fence.invocation,
        evaluation_commit: receipt.completion.commit,
        contract: slot.contract.clone(),
        verdict,
        outcome_digest: receipt.completion.outcome,
        report_digest: report.blob_digest().into(),
        scope_check_pin,
    })
}

fn validate_window(
    pins: &CatalogCaptureWindowSelection<'_>,
    pending: &CaptureSelectionRequest<'_>,
) -> Result<()> {
    let original = pins.original.as_request();
    require(
        pending.is_valid()
            && pending.exact_inputs.is_none()
            && valid_key(pins.empty.commit)
            && pins.empty.revision > 0
            && valid_digest(pins.empty_window),
    )?;
    if pending.source != original.source
        || pending.cut != original.cut
        || original.cut != pins.empty.revision
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

fn require_run_receipt(read: &CatalogAcceptedRun, receipt: &Receipt) -> Result<()> {
    if !read.tasks.iter().any(|task| &task.receipt == receipt) {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}
