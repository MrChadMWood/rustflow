use super::*;
use flow_model::native_consumption::ConsumptionConfirmation;
use flow_model::native_task::{AcceptedCaptureBatch, CaptureBatchPage, Checkpoint, EmptyCapture};
use flow_model::result_bundle::{NativeMaterialization, ResultBundle};
use flow_store::native_task::local_preview::{
    NAMESPACE, RUN, artifact_output_contract, failed_outcome, preview_artifact,
};
use flow_store::native_task::preview_materialization::preview_outputs;
use named_returns::evidence::Evidence as NamedEvidence;

pub(super) mod owned_capture;
pub(super) use owned_capture::validate_ordered_history;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Evidence {
    Standard,
    StockNamed,
    VerifiedLocalReturn,
    VerifiedLocalMaterialization,
    VerifiedLocalMixed,
    VerifiedS3Return,
    VerifiedCheckedS3,
    VerifiedLateS3,
    /// An ordinary asset task's local materializations, verified durable.
    VerifiedLocalAsset,
}

pub(super) struct PreparedAcceptance<'a> {
    completion: &'a Completion,
    capture: Option<&'a EmptyCapture>,
    bundle: Option<&'a ResultBundle>,
    confirmation: Option<&'a ConsumptionConfirmation>,
    route: Evidence,
    named: Option<NamedEvidence<'a>>,
    prepared: Option<(&'a EmptyCapture, i64, String)>,
    batch_digest: Option<String>,
    owned_predecessor: Option<&'a Checkpoint>,
}

pub(super) fn read_contract(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
) -> Result<Option<String>, Error> {
    Ok(tx.query_one("SELECT capture_contract FROM flow_native_v1.invocation WHERE (run,revision,task) = ($1,$2,$3)", &params(id))?.try_get(0)?)
}

impl PostgresTasks {
    /// Plan a bounded page of accepted inputs without authorizing dispatch.
    pub fn plan_capture_inputs(
        &self,
        request: &flow_model::native_selection::CaptureSelectionRequest<'_>,
    ) -> Result<flow_model::native_selection::CaptureSelection, Error> {
        validate(request.is_valid())?;
        let page =
            self.capture_batches(request.source, request.cut, request.after, request.limit)?;
        flow_model::native_selection::CaptureSelection::from_page(
            &self.deployment.namespace,
            request,
            page,
        )
        .map_err(Error::Selection)
    }

    /// Page whole nonempty batches at a previously observed source revision.
    /// This is historical metadata, not a claim or consumption decision.
    pub fn capture_batches(
        &self,
        source: &str,
        cut: i64,
        after: i64,
        limit: u32,
    ) -> Result<CaptureBatchPage, Error> {
        validate(valid_key(source) && CaptureBatchPage::valid_range(cut, after, limit))?;
        self.inspect(|tx| {
            Self::read_capture_batches(tx, &self.deployment.namespace, source, cut, after, limit)
        })
    }

    pub(super) fn read_capture_batches(
        tx: &mut impl TransactionSql,
        namespace: &str,
        source: &str,
        cut: i64,
        after: i64,
        limit: u32,
    ) -> Result<CaptureBatchPage, Error> {
        Self::read_capture_batches_for(tx, namespace, source, cut, after, limit, false)
    }

    pub(super) fn read_capture_batches_for(
        tx: &mut impl TransactionSql,
        namespace: &str,
        source: &str,
        cut: i64,
        after: i64,
        limit: u32,
        local_orders: bool,
    ) -> Result<CaptureBatchPage, Error> {
        validate(cut <= read_checkpoint(tx, source)?.revision)?;
        if local_orders {
            validate(ordered_consumption::local_orders_source(namespace, source))?;
        }
        let rows = tx.query("SELECT c.source,c.revision,c.next_cursor,c.window_digest,c.schema_digest,
                    c.commit_id,c.batch_digest,a.bundle,a.outcome,a.succeeded
                FROM flow_native_v1.source_capture c JOIN flow_native_v1.acceptance a USING (commit_id)
                WHERE c.source = $1 AND c.revision > $2 AND c.revision <= $3 AND c.batch_digest IS NOT NULL
                ORDER BY c.revision LIMIT $4", &[&source,&after,&cut,&(i64::from(limit) + 1)])?;
        let mut batches = Vec::with_capacity(rows.len());
        for row in rows {
            let capture = evidence(&row)?;
            let commit: String = row.try_get(5)?;
            let digest: &str = row.try_get(6)?;
            let bytes: &[u8] = row.try_get(7)?;
            let bundle = if local_orders {
                let bundle = ResultBundle::parse(bytes).map_err(Error::Artifact)?;
                validate(bundle.canonical_bytes() == bytes && bundle.outcome_digest() == digest)?;
                bundle
            } else {
                bundle::decode_bytes(bytes, digest, namespace)?
            };
            if !valid_key(&commit)
                || !row.try_get::<_, bool>(9)?
                || capture.batch_outcome_digest(digest).as_deref() != Some(row.try_get(8)?)
            {
                return Err(Error::Invariant);
            }
            if local_orders {
                validate_ordered_history(tx, namespace, &commit, &capture, Some(&bundle))?;
            } else if materialization::s3_outputs(&bundle).is_none() {
                return Err(Error::Invariant);
            }
            let materializations = NativeMaterialization::from_accepted_bundle(&commit, &bundle);
            batches.push(AcceptedCaptureBatch {
                commit,
                capture,
                materializations,
            });
        }
        Ok(CaptureBatchPage::from_rows(cut, limit, batches))
    }
    /// Read the latest accepted revision in the same snapshot as deployment identity.
    pub fn checkpoint(&self, source: &str) -> Result<Checkpoint, Error> {
        validate(valid_key(source))?;
        self.inspect(|tx| read_checkpoint(tx, source))
    }

    /// Accept explicit completed-empty evidence and advance the source in one commit.
    pub fn complete_empty_capture(
        &mut self,
        completion: &Completion,
        capture: &EmptyCapture,
    ) -> Result<Receipt, Error> {
        self.complete_inner(completion, Some(capture), None)
    }

    pub(super) fn complete_inner(
        &self,
        completion: &Completion,
        capture: Option<&EmptyCapture>,
        bundle: Option<&ResultBundle>,
    ) -> Result<Receipt, Error> {
        self.complete_evidence(completion, capture, bundle, None)
    }

    pub(super) fn complete_verified_checked_s3(
        &self,
        completion: &Completion,
        bundle: &ResultBundle,
    ) -> Result<Receipt, Error> {
        self.accept_evidence(
            completion,
            None,
            Some(bundle),
            None,
            Evidence::VerifiedCheckedS3,
            None,
        )
    }

    pub(super) fn complete_verified_s3_late(
        &self,
        completion: &Completion,
        bundle: &ResultBundle,
    ) -> Result<Receipt, Error> {
        self.accept_evidence(
            completion,
            None,
            Some(bundle),
            None,
            Evidence::VerifiedLateS3,
            None,
        )
    }

    pub(super) fn replay_s3_late(
        &self,
        completion: &Completion,
        bundle: &ResultBundle,
    ) -> Result<Receipt, Error> {
        self.command(|tx| {
            let retained = replay_completion(
                tx,
                &self.deployment.namespace,
                completion,
                None,
                Some(bundle.canonical_bytes()),
                None,
                None,
            )?
            .ok_or(Error::Invariant)?;
            if !materialization::late_route(tx, &completion.fence.invocation)? {
                return Err(Error::Invariant);
            }
            Ok(retained)
        })
    }

    pub(super) fn complete_evidence(
        &self,
        completion: &Completion,
        capture: Option<&EmptyCapture>,
        bundle: Option<&ResultBundle>,
        confirmation: Option<&ConsumptionConfirmation>,
    ) -> Result<Receipt, Error> {
        self.accept_evidence(
            completion,
            capture,
            bundle,
            confirmation,
            Evidence::Standard,
            None,
        )
    }

    #[cfg(target_os = "linux")]
    pub(super) fn complete_verified_local_bundle(
        &self,
        completion: &Completion,
        bundle: &ResultBundle,
    ) -> Result<Receipt, Error> {
        self.accept_evidence(
            completion,
            None,
            Some(bundle),
            None,
            Evidence::VerifiedLocalReturn,
            None,
        )
    }

    pub(super) fn complete_verified_local_materialization(
        &self,
        completion: &Completion,
        bundle: &ResultBundle,
    ) -> Result<Receipt, Error> {
        self.accept_evidence(
            completion,
            None,
            Some(bundle),
            None,
            Evidence::VerifiedLocalMaterialization,
            None,
        )
    }

    pub(super) fn preflight_preview_mixed(
        &self,
        completion: &Completion,
        bundle: &ResultBundle,
    ) -> Result<Option<Receipt>, Error> {
        self.command(|tx| {
            let fence = &completion.fence;
            if fence.deployment != self.deployment {
                return Err(Rejection::Stale.into());
            }
            let id = &fence.invocation;
            let head = placement::lock_head_state(tx, false)?;
            let invocation = lock_invocation(tx, id)?;
            preview_materialization::verify_mixed_request(tx, &self.deployment, id, &head, bundle)?;
            let replay = replay_completion(
                tx,
                &self.deployment.namespace,
                completion,
                None,
                Some(bundle.canonical_bytes()),
                None,
                None,
            )?;
            if replay.is_none() {
                active_fence(tx, invocation.as_ref(), fence)?;
            }
            Ok(replay)
        })
    }

    pub(super) fn complete_verified_preview_mixed(
        &self,
        completion: &Completion,
        bundle: &ResultBundle,
    ) -> Result<Receipt, Error> {
        self.accept_evidence(
            completion,
            None,
            Some(bundle),
            None,
            Evidence::VerifiedLocalMixed,
            None,
        )
    }

    #[cfg(target_os = "linux")]
    pub(super) fn replay_local_bundle(
        &self,
        completion: &Completion,
        bundle: &ResultBundle,
    ) -> Result<Receipt, Error> {
        self.command(|tx| {
            let id = &completion.fence.invocation;
            if id.run == preview_materialization::RUN {
                let head = placement::lock_head_state(tx, false)?;
                lock_invocation(tx, id)?.ok_or(Error::Invariant)?;
                preview_materialization::verify_route(tx, &self.deployment, id, &head)?;
            }
            let prior = replay_completion(
                tx,
                &self.deployment.namespace,
                completion,
                None,
                Some(bundle.canonical_bytes()),
                None,
                None,
            )?
            .ok_or(Error::Invariant)?;
            ordinary_object::validate_replay(tx, &self.deployment, completion, Some(bundle), true)?;
            Ok(prior)
        })
    }

    pub(super) fn accept_named(
        &self,
        completion: &Completion,
        named: NamedEvidence<'_>,
    ) -> Result<Receipt, Error> {
        self.accept_evidence(
            completion,
            None,
            None,
            None,
            Evidence::Standard,
            Some(named),
        )
    }

    #[cfg(target_os = "linux")]
    pub(super) fn accept_stock_named(
        &self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        named: Option<NamedEvidence<'_>>,
    ) -> Result<Receipt, Error> {
        self.accept_evidence(completion, None, bundle, None, Evidence::StockNamed, named)
    }

    fn accept_evidence(
        &self,
        completion: &Completion,
        capture: Option<&EmptyCapture>,
        bundle: Option<&ResultBundle>,
        confirmation: Option<&ConsumptionConfirmation>,
        route: Evidence,
        named: Option<NamedEvidence<'_>>,
    ) -> Result<Receipt, Error> {
        let prepared =
            PreparedAcceptance::new(completion, capture, bundle, confirmation, route, named)?;
        self.command(|tx| prepared.decide(tx, &self.deployment))
    }
}

pub(super) fn validate_preview_inline(
    deployment: &Deployment,
    completion: &Completion,
    bundle: Option<&ResultBundle>,
) -> Result<(), Error> {
    use flow_store::native_task::local_preview::RUN;
    validate_inline_route(
        deployment,
        completion,
        bundle,
        completion.fence.invocation.run == RUN,
    )
}

/// The same inline scalar evidence for an operator-approved run.
#[cfg(all(unix, feature = "unix-control"))]
pub(super) fn validate_approved_inline(
    deployment: &Deployment,
    completion: &Completion,
    bundle: Option<&ResultBundle>,
) -> Result<(), Error> {
    validate_inline_route(
        deployment,
        completion,
        bundle,
        flow_model::preview_submission::is_approved_run(&completion.fence.invocation.run),
    )
}

fn validate_inline_route(
    deployment: &Deployment,
    completion: &Completion,
    bundle: Option<&ResultBundle>,
    route: bool,
) -> Result<(), Error> {
    use flow_store::native_task::local_preview::{NAMESPACE, matches_scalar_failure};
    validate(
        route
            && deployment.namespace == NAMESPACE
            && completion.fence.deployment.namespace == NAMESPACE
            && valid_fence(&completion.fence)
            && valid_key(&completion.commit)
            && match bundle {
                Some(bundle) => {
                    bundle.is_inline_ordinary()
                        && bundle.workspace() == NAMESPACE
                        && bundle.status() == completion.status
                        && bundle.outcome_digest() == completion.outcome
                }
                None => {
                    completion.status == OutcomeStatus::Failed
                        && matches_scalar_failure(&completion.outcome)
                }
            },
    )
}

#[cfg(all(
    unix,
    any(test, feature = "unix-control", feature = "remote-pg-startup")
))]
pub(super) fn prepare_preview_inline<'a>(
    deployment: &Deployment,
    completion: &'a Completion,
    bundle: Option<&'a ResultBundle>,
) -> Result<PreparedAcceptance<'a>, Error> {
    validate_preview_inline(deployment, completion, bundle)?;
    PreparedAcceptance::new(completion, None, bundle, None, Evidence::Standard, None)
}

#[cfg(all(unix, feature = "unix-control"))]
pub(super) fn prepare_approved_inline<'a>(
    deployment: &Deployment,
    completion: &'a Completion,
    bundle: Option<&'a ResultBundle>,
) -> Result<PreparedAcceptance<'a>, Error> {
    validate_approved_inline(deployment, completion, bundle)?;
    PreparedAcceptance::new(completion, None, bundle, None, Evidence::Standard, None)
}

#[cfg(all(
    unix,
    any(test, feature = "unix-control", feature = "remote-pg-startup")
))]
pub(super) fn lookup_preview_result(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    completion: &Completion,
    bundle: Option<&ResultBundle>,
) -> Result<Option<Receipt>, Error> {
    let accepted = replay_completion(
        tx,
        &deployment.namespace,
        completion,
        None,
        bundle.map(ResultBundle::canonical_bytes),
        None,
        None,
    )?;
    if accepted.is_some() {
        ordinary_object::validate_replay(tx, deployment, completion, bundle, true)?;
    }
    Ok(accepted)
}

#[cfg(all(target_os = "linux", feature = "unix-control"))]
/// `managed_return` selects a runner-managed object return (local CAS or a
/// configured versioned S3 version) instead of an inline ordinary value.
pub(super) fn prepare_preview_json<'a>(
    completion: &'a Completion,
    bundle: Option<&'a ResultBundle>,
    managed_return: bool,
) -> Result<PreparedAcceptance<'a>, Error> {
    validate(
        completion.fence.deployment.namespace == NAMESPACE
            && completion.fence.invocation.run == RUN
            && match bundle {
                Some(bundle) => {
                    bundle.workspace() == NAMESPACE
                        && bundle.status() == completion.status
                        && bundle.outcome_digest() == completion.outcome
                        && (if managed_return {
                            bundle::managed_return(bundle).is_some()
                        } else {
                            bundle.is_inline_ordinary()
                        })
                }
                None => {
                    !managed_return
                        && completion.status == OutcomeStatus::Failed
                        && ordinary_object::matches_failure(&completion.outcome)
                }
            },
    )?;
    let route = match bundle {
        Some(bundle) if managed_return && bundle::local_return(bundle).is_some() => {
            Evidence::VerifiedLocalReturn
        }
        Some(_) if managed_return => Evidence::VerifiedS3Return,
        _ => Evidence::Standard,
    };
    PreparedAcceptance::new(completion, None, bundle, None, route, None)
}

#[cfg(all(target_os = "linux", feature = "unix-control"))]
pub(super) fn prepare_preview_named<'a>(
    completion: &'a Completion,
    bundle: Option<&'a ResultBundle>,
    named: Option<NamedEvidence<'a>>,
) -> Result<PreparedAcceptance<'a>, Error> {
    PreparedAcceptance::new(completion, None, bundle, None, Evidence::StockNamed, named)
}

/// An ordinary asset task's local materializations and check verdicts. The
/// caller verifies every blob durable before retaining this envelope.
#[cfg(all(target_os = "linux", feature = "unix-control"))]
pub(super) fn prepare_preview_asset<'a>(
    completion: &'a Completion,
    bundle: &'a ResultBundle,
) -> Result<PreparedAcceptance<'a>, Error> {
    validate(
        completion.fence.deployment.namespace == NAMESPACE
            && completion.fence.invocation.run == RUN
            && completion.status == OutcomeStatus::Succeeded
            && bundle.workspace() == NAMESPACE
            && bundle.status() == completion.status
            && bundle.outcome_digest() == completion.outcome
            && bundle.canonical_bytes().len() <= ordinary_assets::MAX_BUNDLE_BYTES,
    )?;
    PreparedAcceptance::new(
        completion,
        None,
        Some(bundle),
        None,
        Evidence::VerifiedLocalAsset,
        None,
    )
}

#[cfg(feature = "unix-control")]
pub(super) fn prepare_preview_materialization<'a>(
    completion: &'a Completion,
    bundle: Option<&'a ResultBundle>,
) -> Result<PreparedAcceptance<'a>, Error> {
    validate(
        completion.fence.invocation.run == preview_materialization::RUN
            && match bundle {
                Some(bundle) => {
                    bundle.workspace() == NAMESPACE
                        && bundle.status() == completion.status
                        && bundle.outcome_digest() == completion.outcome
                }
                None => {
                    completion.status == OutcomeStatus::Failed
                        && completion.outcome == failed_outcome()
                }
            },
    )?;
    let route = match bundle {
        Some(bundle) if preview_outputs(bundle).is_some() => Evidence::VerifiedLocalMaterialization,
        Some(bundle) if preview_materialization::mixed_reference(bundle).is_some() => {
            Evidence::VerifiedLocalMixed
        }
        Some(bundle) if bundle::local_return(bundle).is_some() => Evidence::VerifiedLocalReturn,
        Some(bundle) if !(bundle.is_inline_ordinary() || bundle.empty_outputs().is_some()) => {
            return Err(Rejection::Invalid.into());
        }
        _ => Evidence::Standard,
    };
    PreparedAcceptance::new(completion, None, bundle, None, route, None)
}

#[cfg(all(target_os = "linux", feature = "unix-control"))]
pub(super) fn lookup_preview_named(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    completion: &Completion,
    bundle: Option<&ResultBundle>,
    named: Option<&flow_model::result_bundle::NamedReturnBundle>,
) -> Result<Option<Receipt>, Error> {
    let bytes = bundle
        .map(ResultBundle::canonical_bytes)
        .or_else(|| named.map(|bundle| bundle.canonical_bytes()));
    let receipt = replay_completion(
        tx,
        &deployment.namespace,
        completion,
        None,
        bytes,
        None,
        named.map(|_| named_returns::Storage::LocalPreview),
    )?;
    if receipt.is_some() {
        local_preview::stock_named::check_completion(
            tx, deployment, completion, bundle, named, true,
        )?;
    }
    Ok(receipt)
}

#[cfg(all(target_os = "linux", feature = "unix-control"))]
pub(super) fn lookup_preview_json_predecessor(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    commit: &str,
    with_bundle: bool,
) -> Result<Option<(Receipt, Option<ResultBundle>)>, Error> {
    let Some(row) = tx.query_opt(LOOKUP, &[&commit])? else {
        return Ok(None);
    };
    let bundle = row
        .try_get::<_, Option<&[u8]>>(11)?
        .map(|bytes| ResultBundle::parse(bytes).map_err(|_| Error::Invariant))
        .transpose()?;
    let accepted = receipt(row, &deployment.namespace);
    if ordinary_assets::read(tx, &accepted.completion.fence.invocation)?.is_some() {
        return lookup_asset_predecessor(tx, deployment, accepted, bundle, with_bundle);
    }
    let managed = bundle.as_ref().and_then(bundle::managed_return).is_some();
    prepare_preview_json(&accepted.completion, bundle.as_ref(), managed)?;
    // Compare the canonical bytes and original fence and validate the retained
    // codec against the exact invocation before exposing any input reference.
    lookup_preview_result(tx, deployment, &accepted.completion, bundle.as_ref())?
        .ok_or(Error::Invariant)?;
    if with_bundle && bundle.is_none() {
        return Err(Error::Invariant);
    }
    Ok(Some((accepted, bundle.filter(|_| with_bundle))))
}

#[cfg(all(
    unix,
    any(test, feature = "unix-control", feature = "remote-pg-startup")
))]
pub(super) fn lookup_preview_predecessor(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    commit: &str,
    with_bundle: bool,
) -> Result<Option<(Receipt, Option<ResultBundle>)>, Error> {
    let Some(row) = tx.query_opt(LOOKUP, &[&commit])? else {
        return Ok(None);
    };
    let canonical: Option<&[u8]> = row.try_get(11)?;
    let bundle = canonical
        .map(|bytes| bundle::decode_bytes(bytes, row.try_get(9)?, &deployment.namespace))
        .transpose()?;
    let accepted = receipt(row, &deployment.namespace);
    if ordinary_assets::read(tx, &accepted.completion.fence.invocation)?.is_some() {
        return lookup_asset_predecessor(tx, deployment, accepted, bundle, with_bundle);
    }
    validate_preview_inline(deployment, &accepted.completion, bundle.as_ref())?;
    lookup_preview_result(tx, deployment, &accepted.completion, bundle.as_ref())?
        .ok_or(Error::Invariant)?;
    if with_bundle && bundle.is_none() {
        return Err(Error::Invariant);
    }
    Ok(Some((accepted, bundle.filter(|_| with_bundle))))
}

/// An ordinary asset task as a predecessor: its exact accepted receipt is
/// control evidence only. No task takes a data input from its outputs.
#[cfg(all(
    unix,
    any(test, feature = "unix-control", feature = "remote-pg-startup")
))]
fn lookup_asset_predecessor(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    accepted: Receipt,
    bundle: Option<ResultBundle>,
    with_bundle: bool,
) -> Result<Option<(Receipt, Option<ResultBundle>)>, Error> {
    if with_bundle {
        return Err(Rejection::Conflict.into());
    }
    lookup_preview_result(tx, deployment, &accepted.completion, bundle.as_ref())?
        .ok_or(Error::Invariant)?;
    Ok(Some((accepted, None)))
}

#[cfg(all(unix, feature = "unix-control"))]
pub(super) fn lookup_approved_predecessor(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    commit: &str,
    with_bundle: bool,
) -> Result<Option<(Receipt, Option<ResultBundle>)>, Error> {
    let Some(row) = tx.query_opt(LOOKUP, &[&commit])? else {
        return Ok(None);
    };
    let canonical: Option<&[u8]> = row.try_get(11)?;
    let bundle = canonical
        .map(|bytes| bundle::decode_bytes(bytes, row.try_get(9)?, &deployment.namespace))
        .transpose()?;
    let accepted = receipt(row, &deployment.namespace);
    validate_approved_inline(deployment, &accepted.completion, bundle.as_ref())?;
    lookup_preview_result(tx, deployment, &accepted.completion, bundle.as_ref())?
        .ok_or(Error::Invariant)?;
    if with_bundle && bundle.is_none() {
        return Err(Error::Invariant);
    }
    Ok(Some((accepted, bundle.filter(|_| with_bundle))))
}

pub(super) fn prepare_verified_s3_return(
    verified: bundle::VerifiedS3Return<'_>,
) -> Result<PreparedAcceptance<'_>, Error> {
    let (completion, bundle) = verified.exact();
    PreparedAcceptance::new(
        completion,
        None,
        Some(bundle),
        None,
        Evidence::VerifiedS3Return,
        None,
    )
}

pub(super) fn replay_s3_return(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    completion: &Completion,
    bundle: &ResultBundle,
) -> Result<Receipt, Error> {
    let prior = replay_completion(
        tx,
        &deployment.namespace,
        completion,
        None,
        Some(bundle.canonical_bytes()),
        None,
        None,
    )?
    .ok_or(Error::Invariant)?;
    ordinary_object::validate_replay(tx, deployment, completion, Some(bundle), true)?;
    Ok(prior)
}

impl<'a> PreparedAcceptance<'a> {
    #[cfg(all(unix, feature = "unix-control"))]
    pub(super) fn retain_preview(
        &self,
        tx: &mut impl TransactionSql,
        deployment: &Deployment,
    ) -> Result<(), Error> {
        validate(self.capture.is_none() && self.confirmation.is_none())?;
        preview_completion::retain(
            tx,
            deployment,
            self.completion,
            self.bundle.map(ResultBundle::canonical_bytes).or_else(|| {
                self.named
                    .as_ref()
                    .map(|named| named.bundle().canonical_bytes())
            }),
        )
    }

    fn new(
        completion: &'a Completion,
        capture: Option<&'a EmptyCapture>,
        bundle: Option<&'a ResultBundle>,
        confirmation: Option<&'a ConsumptionConfirmation>,
        route: Evidence,
        named: Option<NamedEvidence<'a>>,
    ) -> Result<Self, Error> {
        let asset = route == Evidence::VerifiedLocalAsset;
        validate(
            valid_fence(&completion.fence)
                && valid_key(&completion.commit)
                && valid_digest(&completion.outcome)
                && (named.is_none()
                    || (matches!(route, Evidence::Standard | Evidence::StockNamed)
                        && bundle.is_none()
                        && capture.is_none()
                        && confirmation.is_none()))
                && (!asset
                    || (capture.is_none()
                        && confirmation.is_none()
                        && named.is_none()
                        && bundle.and_then(ordinary_assets::local_outputs).is_some()))
                && (asset || Self::route_shape(route, capture, bundle, confirmation)),
        )?;
        let batch_digest = capture.and(bundle).map(ResultBundle::outcome_digest);
        let prepared = capture
            .map(|capture| {
                let outcome = match &batch_digest {
                    Some(digest) => capture.batch_outcome_digest(digest),
                    None => capture.outcome_digest(),
                };
                validate(
                    completion.status == OutcomeStatus::Succeeded
                        && outcome.as_ref() == Some(&completion.outcome),
                )?;
                let revision = capture.revision().ok_or(Rejection::Invalid)?;
                let contract = capture.contract_digest().ok_or(Rejection::Invalid)?;
                Ok::<_, Error>((capture, revision, contract))
            })
            .transpose()?;

        Ok(Self {
            completion,
            capture,
            bundle,
            confirmation,
            route,
            named,
            prepared,
            batch_digest,
            owned_predecessor: None,
        })
    }

    /// Each verified evidence route matches exactly its bundle shape.
    fn route_shape(
        route: Evidence,
        capture: Option<&EmptyCapture>,
        bundle: Option<&ResultBundle>,
        confirmation: Option<&ConsumptionConfirmation>,
    ) -> bool {
        bundle.and_then(bundle::local_return).is_some() == (route == Evidence::VerifiedLocalReturn)
            && bundle.and_then(preview_outputs).is_some()
                == (route == Evidence::VerifiedLocalMaterialization)
            && bundle.is_some_and(|b| b.mixed_outputs().is_some())
                == (route == Evidence::VerifiedLocalMixed)
            && bundle.and_then(bundle::s3_return).is_some() == (route == Evidence::VerifiedS3Return)
            && bundle.is_some_and(|b| b.checked_materialized_outputs().is_some())
                == (route == Evidence::VerifiedCheckedS3)
            && bundle.is_some_and(|b| b.late_reported_materializations().is_some())
                == (route == Evidence::VerifiedLateS3)
            && (route != Evidence::VerifiedLateS3
                || (capture.is_none()
                    && confirmation.is_none()
                    && bundle.and_then(materialization::late_s3_outputs).is_some()))
            && (route != Evidence::VerifiedCheckedS3
                || (capture.is_none()
                    && confirmation.is_none()
                    && bundle
                        .and_then(materialization::checked_s3_outputs)
                        .is_some()))
    }

    // The adapter must have taken the active deployment lock in this transaction.
    pub(super) fn decide<T: TransactionSql>(
        self,
        tx: &mut T,
        deployment: &Deployment,
    ) -> Result<Receipt, Error> {
        let Self {
            completion,
            capture,
            bundle,
            confirmation,
            route,
            named,
            prepared,
            batch_digest,
            owned_predecessor,
        } = self;
        let bytes = bundle
            .map(ResultBundle::canonical_bytes)
            .or_else(|| named.as_ref().map(|n| n.bundle().canonical_bytes()));
        let consumed = confirmation.map(ConsumptionConfirmation::canonical_json);
        let ordinary = capture.is_none() && confirmation.is_none();
        let id = &completion.fence.invocation;
        let owned_position = id.stock_ordinary_orders_predecessor();
        let scheduled_owned = owned_capture::is_scheduled(id);
        if let Some(predecessor) = owned_predecessor {
            validate(
                (scheduled_owned || owned_position == Some(predecessor.revision))
                    && capture.is_some()
                    && completion.status == OutcomeStatus::Succeeded
                    && route == Evidence::Standard,
            )?;
        } else if ((owned_position.is_some() || scheduled_owned)
            && completion.status == OutcomeStatus::Succeeded)
            || (capture.is_some()
                && bundle.is_some_and(|bundle| materialization::s3_outputs(bundle).is_none()))
        {
            return Err(Rejection::Conflict.into());
        }
        let replay = |tx: &mut T| {
            let prior = replay_completion(
                tx,
                &deployment.namespace,
                completion,
                capture,
                bytes,
                consumed.as_deref(),
                named.as_ref().map(|_| {
                    if route == Evidence::StockNamed {
                        named_returns::Storage::LocalPreview
                    } else {
                        named_returns::Storage::VersionedS3
                    }
                }),
            )?;
            if prior.is_some() {
                if let Some(predecessor) = owned_predecessor {
                    let stored = read_invocation(tx, id, false)?.ok_or(Error::Invariant)?;
                    owned_capture::validate_issued(
                        tx,
                        &deployment.namespace,
                        &stored,
                        predecessor,
                        capture.ok_or(Error::Invariant)?,
                        bundle,
                    )?;
                }
                local_preview::stock_named::check_completion(
                    tx,
                    deployment,
                    completion,
                    bundle,
                    named.as_ref().map(NamedEvidence::bundle),
                    route == Evidence::StockNamed,
                )?;
                if route == Evidence::VerifiedLateS3
                    && !materialization::late_route(tx, &completion.fence.invocation)?
                {
                    return Err(Error::Invariant);
                }
                ordinary_object::validate_replay(tx, deployment, completion, bundle, ordinary)?;
            }
            Ok::<_, Error>(prior)
        };
        if route == Evidence::VerifiedLocalMixed && id.run != preview_materialization::RUN {
            return Err(Rejection::Conflict.into());
        }
        if id.run != preview_materialization::RUN
            && let Some(accepted) = replay(tx)?
        {
            return Ok(accepted);
        }
        let materialization_head = if id.run == preview_materialization::RUN {
            if capture.is_some() || confirmation.is_some() {
                return Err(Rejection::Conflict.into());
            }
            Some(placement::lock_head_state(tx, false)?)
        } else {
            if route == Evidence::VerifiedLocalMaterialization {
                return Err(Rejection::Conflict.into());
            }
            None
        };
        // A configured-S3 runner return takes the same placement lock as a
        // local one; the operator shared-S3 route has no placement head.
        let runner_return = route == Evidence::VerifiedLocalReturn
            || route == Evidence::VerifiedLocalAsset
            || (route == Evidence::VerifiedS3Return
                && deployment.namespace == NAMESPACE
                && id.run == RUN
                && ordinary_object::has_configured_s3(tx, deployment)?);
        let local_return_head = if runner_return && materialization_head.is_none() {
            local_preview::require_preview(tx, deployment)?;
            // Match claim lock order; completion uses the admitted fence even
            // if the installed policy has since been replaced.
            Some(placement::lock_head_state(tx, false)?)
        } else {
            None
        };
        let invocation = lock_invocation(tx, id)?;
        if route == Evidence::VerifiedLocalMixed {
            preview_materialization::verify_mixed_request(
                tx,
                deployment,
                id,
                materialization_head.as_ref().ok_or(Error::Invariant)?,
                bundle.ok_or(Error::Invariant)?,
            )?;
        }
        // A same-task completion may have committed while we waited on its lock.
        if let Some(accepted) = replay(tx)? {
            if route != Evidence::VerifiedLocalMixed
                && let Some(head) = &materialization_head
            {
                preview_materialization::verify_route(tx, deployment, id, head)?;
            }
            return Ok(accepted);
        }
        if &completion.fence.deployment != deployment {
            return Err(Rejection::Stale.into());
        }
        if let Some((capture, _, contract)) = &prepared {
            let invocation = invocation.as_ref().ok_or(Rejection::Stale)?;
            let pinned = read_contract(tx, id)?;
            if if bundle.is_some() {
                pinned.as_ref() != Some(contract)
            } else {
                pinned.is_some() || invocation.invocation.output_contract != *contract
            } {
                return Err(Rejection::Conflict.into());
            }
            // A dynamic empty capture binds only an opaque digest at
            // submission. It cannot share a route with a worker checkpoint.
            if invocation.invocation.loss_policy == LossPolicy::RetrySafe
                && worker_checkpoint::has_pin(tx, id)?
            {
                return Err(Rejection::Conflict.into());
            }
            if let Some(predecessor) = owned_predecessor {
                owned_capture::validate_issued(
                    tx,
                    &deployment.namespace,
                    invocation,
                    predecessor,
                    capture,
                    bundle,
                )?;
            }
            lock_source(tx, &capture.source)?;
        }
        // Sample the database clock *after* the source lock wait, not before it.
        let (attempt, _) = active_fence(tx, invocation.as_ref(), &completion.fence)?;
        if !preview_completion::agrees(attempt.preview_completion.as_deref(), completion, bytes)? {
            return Err(Rejection::Conflict.into());
        }
        let invocation = invocation.as_ref().ok_or(Error::Invariant)?;
        local_preview::stock_named::check_completion(
            tx,
            deployment,
            completion,
            bundle,
            named.as_ref().map(NamedEvidence::bundle),
            route == Evidence::StockNamed,
        )?;
        ordinary_deferral::validate_dispatch(tx, deployment, invocation)?;
        let contract = named_returns::read_contract(tx, id)?;
        match (&contract, &named) {
            (Some(contract), Some(named)) => {
                named.check_verified(contract).map_err(Error::Artifact)?
            }
            (Some(_), None)
                if completion.status == OutcomeStatus::Failed && bundle.is_none() && ordinary => {}
            (None, None) => (),
            _ => return Err(Rejection::Conflict.into()),
        }
        // An ordinary asset task's outputs are verified against its own pin;
        // it shares only the graph's failure encoding.
        // Only a declared-write route can carry an asset pin.
        let asset = if deployment.namespace == NAMESPACE
            && id.run == RUN
            && !invocation.ordinary
            && !invocation.once_only
            && !invocation.protected
            && invocation.invocation.loss_policy == LossPolicy::Hold
        {
            ordinary_assets::read(tx, id)?
        } else {
            None
        };
        if (route == Evidence::VerifiedLocalAsset) != (asset.is_some() && bundle.is_some()) {
            return Err(Rejection::Conflict.into());
        }
        let object_plan = if let Some(contract) = &asset {
            validate(ordinary)?;
            ordinary_assets::validate_completion(
                tx,
                deployment,
                contract,
                completion,
                bundle,
                route == Evidence::VerifiedLocalAsset,
            )?;
            true
        } else {
            ordinary_object::validate_completion(
                tx, deployment, invocation, completion, bundle, ordinary,
            )?
        };
        if let Some(head) = materialization_head {
            use preview_materialization::Role;
            let role = if route == Evidence::VerifiedLocalMixed {
                Role::MixedProducer // checked above under the same lock
            } else {
                preview_materialization::verify_route(tx, deployment, id, &head)?
            };
            if !match completion.status {
                OutcomeStatus::Succeeded => match role {
                    Role::Producer => route == Evidence::VerifiedLocalMaterialization,
                    Role::CompletedEmptyProducer => {
                        route == Evidence::Standard
                            && bundle.is_some_and(|b| b.empty_outputs().is_some())
                    }
                    Role::MixedProducer => route == Evidence::VerifiedLocalMixed,
                    Role::ArtifactPrerequisite if route == Evidence::VerifiedLocalReturn => true,
                    Role::ArtifactPrerequisite | Role::Scalar => {
                        bundle.is_some_and(ResultBundle::is_inline_ordinary)
                    }
                },
                OutcomeStatus::Failed => {
                    bundle.is_none()
                        && (!role.is_producer() || completion.outcome == failed_outcome())
                }
            } {
                return Err(Rejection::Conflict.into());
            }
        } else if route == Evidence::VerifiedLocalReturn {
            if !object_plan {
                let head = local_return_head.ok_or(Error::Invariant)?;
                if head.revision.is_some() || head.installed_preview {
                    return Err(Rejection::Conflict.into());
                }
                validate(bundle.and_then(preview_artifact).is_some())?;
                bundle::validate_artifact_invocation(tx, invocation)?;
            }
        } else if deployment.namespace == NAMESPACE
            && id.run == RUN
            && invocation.invocation.output_contract == artifact_output_contract()
            && !(capture.is_none()
                && confirmation.is_none()
                && match completion.status {
                    OutcomeStatus::Succeeded => {
                        bundle.is_some_and(ResultBundle::is_inline_ordinary)
                    }
                    OutcomeStatus::Failed => {
                        bundle.is_none()
                            && flow_store::native_task::local_preview::matches_scalar_failure(
                                &completion.outcome,
                            )
                    }
                })
        {
            return Err(Rejection::Conflict.into());
        }
        if !object_plan {
            ordinary_retry::validate_completion(invocation, completion, bundle)?;
        }
        if invocation.gated_dispatch
            && dispatch_gate::gate(tx, &attempt.id)?
                != Some(flow_model::native_dispatch_gate::DispatchGate::Authorized)
        {
            return Err(Rejection::Conflict.into());
        }
        let protected_consumption =
            consumption::validate_completion(tx, &invocation.invocation, completion, confirmation)?;
        // A checked S3 bundle does not advance a source. It cannot satisfy
        // a capture pin, and coverage below still requires its checked pin.
        if prepared.is_none()
            && completion.status == OutcomeStatus::Succeeded
            && read_contract(tx, id)?.is_some()
        {
            return Err(Rejection::Conflict.into());
        }
        if owned_predecessor.is_none() {
            coverage::validate_completion(
                tx,
                &invocation.invocation,
                completion,
                bundle,
                &deployment.namespace,
            )?;
        }
        if let Some((capture, _, _)) = &prepared {
            let head = read_checkpoint(tx, &capture.source)?;
            if head.revision != capture.expected_revision
                || owned_predecessor.is_some_and(|predecessor| predecessor != &head)
            {
                return Err(Rejection::Stale.into());
            }
        }
        let [run, rev, task] = params(id);
        let inserted = tx.execute(
                "INSERT INTO flow_native_v1.acceptance
                   (commit_id, run, revision, task, attempt, succeeded, outcome, captured, bundle, bundled, consumption, named_bundle)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) ON CONFLICT (commit_id) DO NOTHING",
                &[
                    &completion.commit,
                    run,
                    rev,
                    task,
                    &attempt.id,
                    &(completion.status == OutcomeStatus::Succeeded),
                    &completion.outcome,
                    &prepared.is_some(),
                    &bytes,
                    &bytes.is_some(),
                    &consumed,
                    &named.is_some(),
                ],
            )?;
        if inserted == 0 {
            // Cross-task commit-ID collision. A new statement sees the winner
            // after the unique index wait; a conflict rolls back this transaction.
            return replay(tx)?.ok_or(Error::Invariant);
        }
        if let Some(confirmation) = confirmation {
            consumption::record(tx, &completion.commit, confirmation, protected_consumption)?;
        }
        if let (Some(contract), Some(named)) = (&contract, &named) {
            named.check_verified(contract).map_err(Error::Artifact)?;
        }
        // Competing inserts may have waited on receipt or application keys.
        let accepted_at = clock_ms(tx)?;
        if accepted_at >= cap_lease(attempt.deadline, invocation.deadline_at_ms) {
            return Err(Rejection::Stale.into());
        }
        if invocation.deadline_at_ms.is_some() {
            // Preserve the post-wait database decision time, not the
            // original fence check or the caller's artifact I/O time.
            tx.execute(
                    "UPDATE flow_native_v1.acceptance SET cutoff_accepted_at_ms = $2 WHERE commit_id = $1",
                    &[&completion.commit, &accepted_at],
                )?;
        }
        write_scope::finish(tx, completion)?;
        if let Some((capture, revision, _)) = prepared {
            tx.execute(
                    "INSERT INTO flow_native_v1.source_capture
                       (source, revision, commit_id, next_cursor, window_digest, schema_digest, batch_digest)
                     VALUES ($1, $2, $3, $4, $5, $6, $7)",
                    &[
                        &capture.source,
                        &revision,
                        &completion.commit,
                        &capture.next_cursor,
                        &capture.window,
                        &capture.schema,
                        &batch_digest,
                    ],
                )?;
        }
        end_attempt(tx, id, &attempt.id, "complete", "complete")?;
        // A deliberate ordinary once replacement's success is also the
        // original's accepted result, in this same transaction.
        if id.run == preview_once::REPEAT_RUN
            && completion.status == OutcomeStatus::Succeeded
            && !preview_once::adopt(tx, deployment, &attempt.id, &completion.commit)?
        {
            return Err(Error::Invariant);
        }
        Ok(Receipt {
            completion: completion.clone(),
        })
    }
}

fn lock_source(tx: &mut impl TransactionSql, source: &str) -> Result<(), Error> {
    tx.execute(
        "INSERT INTO flow_native_v1.capture_source (source) VALUES ($1) ON CONFLICT DO NOTHING",
        &[&source],
    )?;
    tx.query_one(
        "SELECT 1 FROM flow_native_v1.capture_source WHERE source = $1 FOR UPDATE",
        &[&source],
    )?;
    // Read the head in a later READ COMMITTED statement: the preceding lock
    // may have waited for an accepted capture that was not yet visible.
    Ok(())
}

fn read_checkpoint(tx: &mut impl TransactionSql, source: &str) -> Result<Checkpoint, Error> {
    Ok(tx
        .query_opt(
            "SELECT revision, next_cursor FROM flow_native_v1.source_capture
             WHERE source = $1 ORDER BY revision DESC LIMIT 1",
            &[&source],
        )?
        .map_or_else(Checkpoint::default, |row| Checkpoint {
            revision: row.get(0),
            cursor: Some(row.get(1)),
        }))
}

fn evidence(row: &Row) -> Result<EmptyCapture, Error> {
    Ok(EmptyCapture {
        source: row.try_get(0)?,
        expected_revision: row
            .try_get::<_, i64>(1)?
            .checked_sub(1)
            .ok_or(Error::Invariant)?,
        next_cursor: row.try_get(2)?,
        window: row.try_get(3)?,
        schema: row.try_get(4)?,
    })
}

fn replay_completion(
    tx: &mut impl TransactionSql,
    namespace: &str,
    requested: &Completion,
    capture: Option<&EmptyCapture>,
    bundle: Option<&[u8]>,
    consumption: Option<&str>,
    named_storage: Option<named_returns::Storage>,
) -> Result<Option<Receipt>, Error> {
    let Some(row) = tx.query_opt(LOOKUP, &[&requested.commit])? else {
        return Ok(None);
    };
    if !row.try_get::<_, bool>("cutoff_valid")? {
        return Err(Error::Invariant);
    }
    let captured: bool = row.try_get(10)?;
    let retained: Option<&[u8]> = row.try_get(11)?;
    if retained != bundle
        || row.try_get::<_, Option<&str>>(12)? != consumption
        || row.try_get::<_, bool>("reconciled")?
    {
        return Err(Rejection::Conflict.into());
    }
    if !preview_completion::agrees(row.try_get("preview_completion")?, requested, bundle)? {
        return Err(Rejection::Conflict.into());
    }
    let expects_named = named_storage.is_some();
    let named_accepted = named_returns::validate_accepted_storage(
        tx,
        &row,
        namespace,
        named_storage.unwrap_or(named_returns::Storage::VersionedS3),
    )?;
    let accepted = receipt(row, namespace);
    if &accepted.completion != requested || captured != capture.is_some() {
        return Err(Rejection::Conflict.into());
    }
    if named_accepted.is_some() != expects_named {
        return Err(Rejection::Conflict.into());
    }
    if let Some(capture) = capture {
        let row = tx
            .query_opt(
                "SELECT source, revision, next_cursor, window_digest, schema_digest
                 FROM flow_native_v1.source_capture WHERE commit_id = $1",
                &[&requested.commit],
            )?
            .ok_or(Error::Invariant)?;
        if evidence(&row)? != *capture {
            return Err(Rejection::Conflict.into());
        }
    }
    Ok(Some(accepted))
}

pub(super) fn validate_capture_history(tx: &mut Transaction<'_>) -> Result<(), Error> {
    tx.batch_execute(
        "DECLARE restored_captures NO SCROLL CURSOR FOR
           SELECT e.source, e.revision, e.next_cursor, e.window_digest, e.schema_digest,
                  a.outcome, i.output_contract, e.batch_digest, i.capture_contract
           FROM flow_native_v1.source_capture e
           JOIN flow_native_v1.acceptance a USING (commit_id)
           JOIN flow_native_v1.invocation i
             ON (i.run, i.revision, i.task) = (a.run, a.revision, a.task)",
    )?;
    loop {
        let rows = tx.query("FETCH FORWARD 64 FROM restored_captures", &[])?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            let capture = evidence(&row)?;
            let (outcome, pin) = match row.try_get::<_, Option<&str>>(7)? {
                Some(batch) => (
                    capture.batch_outcome_digest(batch),
                    row.try_get::<_, Option<&str>>(8)?,
                ),
                None => (capture.outcome_digest(), Some(row.try_get::<_, &str>(6)?)),
            };
            if outcome.as_deref() != Some(row.try_get(5)?)
                || pin.is_none()
                || capture.contract_digest().as_deref() != pin
            {
                return Err(Error::Invariant);
            }
        }
    }
    tx.batch_execute("CLOSE restored_captures")?;
    Ok(())
}
