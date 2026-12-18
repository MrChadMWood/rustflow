//! Fenced outcome acceptance. Artifact verification stays outside SQL.

#[cfg(target_os = "linux")]
use super::local_named_attempt::Authority as PrivateAuthority;
#[cfg(target_os = "linux")]
use super::materialization::local_text_check::{PREVIEW_CHECK_RUN, PreviewCheckAuthority};
use super::named_return_evidence::Evidence as NamedEvidence;
use super::{
    CommandError, Completion, OutcomeStatus, Receipt, Rejection, Result, SqliteTaskStore,
    active_deadline, cap_lease, lookup, now, require, valid_digest, valid_fence, valid_key,
};
use flow_model::native_task::EmptyCapture;
#[cfg(not(target_os = "linux"))]
type PrivateAuthority<'a> = &'a std::convert::Infallible;
use flow_model::result_bundle::{ProposedOutcome, ResultBundle, ReturnValue};
use rusqlite::{OptionalExtension, params};

#[cfg(all(test, target_os = "linux"))]
use super::freshness_fixture::{self, Evidence as FreshnessEvidence};
#[cfg(not(all(test, target_os = "linux")))]
type FreshnessEvidence<'a> = &'a std::convert::Infallible;
#[cfg(target_os = "linux")]
use super::trigger::sensor_acceptance::{self, Evidence as SensorEvidence};

pub(super) struct LocalEvidence<'a> {
    verified: bool,
    #[cfg(target_os = "linux")]
    preview_check: Option<&'a PreviewCheckAuthority<'a>>,
    #[cfg(target_os = "linux")]
    capture_prefix: Option<&'a super::capture_event_time::Attachment>,
    freshness: Option<FreshnessEvidence<'a>>,
    #[cfg(target_os = "linux")]
    sensor: Option<SensorEvidence<'a>>,
    #[cfg(target_os = "linux")]
    monthly: Option<&'a super::preview_materialization::monthly::MonthlyMaterializationAttempt<'a>>,
}

impl From<bool> for LocalEvidence<'_> {
    fn from(verified: bool) -> Self {
        Self {
            verified,
            #[cfg(target_os = "linux")]
            preview_check: None,
            #[cfg(target_os = "linux")]
            capture_prefix: None,
            freshness: None,
            #[cfg(target_os = "linux")]
            sensor: None,
            #[cfg(target_os = "linux")]
            monthly: None,
        }
    }
}

#[cfg(target_os = "linux")]
impl<'a> From<&'a super::preview_materialization::monthly::MonthlyMaterializationAttempt<'a>>
    for LocalEvidence<'a>
{
    fn from(
        attempt: &'a super::preview_materialization::monthly::MonthlyMaterializationAttempt<'a>,
    ) -> Self {
        Self {
            monthly: Some(attempt),
            ..true.into()
        }
    }
}

#[cfg(target_os = "linux")]
impl<'a> From<&'a super::capture_event_time::Attachment> for LocalEvidence<'a> {
    fn from(attachment: &'a super::capture_event_time::Attachment) -> Self {
        Self {
            capture_prefix: Some(attachment),
            ..true.into()
        }
    }
}

#[cfg(target_os = "linux")]
impl<'a> From<&'a PreviewCheckAuthority<'a>> for LocalEvidence<'a> {
    fn from(authority: &'a PreviewCheckAuthority<'a>) -> Self {
        Self {
            preview_check: Some(authority),
            ..true.into()
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
impl<'a> From<FreshnessEvidence<'a>> for LocalEvidence<'a> {
    fn from(freshness: FreshnessEvidence<'a>) -> Self {
        Self {
            verified: true,
            preview_check: None,
            capture_prefix: None,
            freshness: Some(freshness),
            sensor: None,
            monthly: None,
        }
    }
}

#[cfg(target_os = "linux")]
impl<'a> From<SensorEvidence<'a>> for LocalEvidence<'a> {
    fn from(sensor: SensorEvidence<'a>) -> Self {
        Self {
            verified: true,
            preview_check: None,
            capture_prefix: None,
            freshness: None,
            sensor: Some(sensor),
            monthly: None,
        }
    }
}

pub(super) fn artifact_return(
    bundle: &ResultBundle,
) -> Option<&flow_model::artifact_ref::ArtifactRef> {
    match bundle.proposal() {
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(reference)),
            outputs,
            checks,
        } if outputs.is_empty() && checks.is_empty() && reference.s3_object().is_none() => {
            Some(reference)
        }
        _ => None,
    }
}

pub(super) fn decode_retained_bundle(
    bytes: &[u8],
    succeeded: bool,
    digest: &str,
    namespace: &str,
) -> Result<ResultBundle> {
    let bundle = ResultBundle::parse(bytes).map_err(|_| CommandError::Format)?;
    #[cfg(target_os = "linux")]
    let mixed = super::preview_materialization::valid_mixed_bundle(&bundle);
    #[cfg(not(target_os = "linux"))]
    let mixed = false;
    if !succeeded
        || !(bundle.is_inline_ordinary()
            || artifact_return(&bundle).is_some()
            || bundle.empty_outputs().is_some()
            || super::materialization::local_outputs(&bundle).is_some()
            || super::materialization::checked_local_outputs(&bundle).is_some()
            || mixed)
        || bundle.workspace() != namespace
        || bundle.canonical_bytes() != bytes
        || bundle.outcome_digest() != digest
    {
        return Err(CommandError::Format);
    }
    Ok(bundle)
}

impl SqliteTaskStore {
    /// Accept an ordinary successful inline result without outputs or checks.
    /// The store namespace must be the bundle's stable workspace ID. Required
    /// resource admission must already have happened at claim; any prebound
    /// exclusion releases with acceptance. This path does not publish semantic
    /// outputs. Digest-only completion is a distinct request, not a replay.
    pub fn complete_bundle(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
    ) -> Result<Receipt> {
        require(
            bundle.is_inline_ordinary()
                && bundle.workspace() == self.deployment.namespace
                && bundle.status() == completion.status
                && bundle.outcome_digest() == completion.outcome,
        )?;
        self.complete_prepared(completion, Some(bundle), None)
    }

    /// Accept one ordinary return backed by this deployment's trusted local CAS.
    /// No asset outputs or checks are accepted here. Verification and sync run
    /// before entering SQL; the CAS must not be mutated or collected behind the API.
    #[cfg(target_os = "linux")]
    pub fn complete_local_bundle(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        artifacts: &crate::native_artifacts::LocalArtifacts,
        byte_limit: u64,
        deadline: std::time::Instant,
    ) -> Result<Receipt> {
        require(
            valid_fence(&completion.fence)
                && valid_key(&completion.commit)
                && bundle.workspace() == self.deployment.namespace
                && bundle.status() == completion.status
                && bundle.outcome_digest() == completion.outcome,
        )?;
        let reference = artifact_return(bundle).ok_or(Rejection::Invalid)?;
        require(completion.fence.invocation.run != super::preview_materialization::monthly::RUN)?;
        if super::named_returns::private_task(&self.conn, &completion.fence.invocation)? {
            return Err(Rejection::Conflict.into());
        }
        if completion.fence.invocation.run == super::preview_materialization::RUN {
            require(
                super::local_preview::preview_artifact(bundle).is_some()
                    && !super::preview_materialization::standalone_coverage_route(
                        &self.conn,
                        &completion.fence.invocation,
                    )?,
            )?;
        }
        // Historical acceptance is independent of present object availability.
        // The transaction still rechecks deployment authority and compares the
        // entire command. Accepted rows are immutable and never removed.
        if lookup(&self.conn, &self.deployment.namespace, &completion.commit)?.is_some() {
            return self.complete_with(completion, Some(bundle), None, None, true, None, None);
        }
        let byte_limit = if let Some(plan) = super::ordinary_object::read(&self.conn)? {
            let codec = plan
                .codec(&self.conn, &completion.fence.invocation)?
                .ok_or(Rejection::Invalid)?;
            require(super::ordinary_object::matches_success(bundle, Some(codec)))?;
            byte_limit.min(codec.max_bytes)
        } else {
            byte_limit
        };
        artifacts
            .verify_durable(reference, byte_limit, deadline)
            .map_err(CommandError::Artifact)?;
        self.complete_with(completion, Some(bundle), None, None, true, None, None)
    }

    /// Accept one explicitly pinned standalone mixed batch. Reject wrong kinds
    /// and bindings before reading CAS, and recheck the live fence and pin under
    /// the same writer transaction that publishes the receipt and outbox event.
    #[cfg(target_os = "linux")]
    pub fn complete_preview_mixed(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        cas: &crate::native_artifacts::LocalArtifacts,
        byte_limit: u64,
        deadline: std::time::Instant,
    ) -> Result<Receipt> {
        use super::preview_materialization::{self as preview, dag};

        let fence = &completion.fence;
        let namespace = &self.deployment.namespace;
        require(
            valid_fence(fence)
                && valid_key(&completion.commit)
                && namespace == super::local_preview::NAMESPACE
                && fence.invocation.run == preview::RUN
                && preview::valid_mixed_bundle(bundle)
                && completion.status == bundle.status()
                && completion.outcome == bundle.outcome_digest(),
        )?;
        let replay = {
            let tx = self.conn.unchecked_transaction()?;
            super::require_active(&tx, &self.deployment)?;
            let replay = lookup(&tx, namespace, &completion.commit)?.is_some();
            if !replay {
                active_deadline(&tx, &self.deployment, fence, now(&tx)?)?;
            }
            require(dag::role(&tx, &fence.invocation)? == dag::Role::MixedProducer)?;
            if !super::coverage::matches_mixed(&tx, &fence.invocation, namespace, bundle)? {
                return Err(Rejection::Conflict.into());
            }
            tx.commit()?;
            replay
        };
        if !replay {
            super::materialization::verify_local_outputs(bundle, cas, byte_limit, deadline)?;
        }
        self.complete_with(completion, Some(bundle), None, None, true, None, None)
    }

    /// Read a verified canonical bundle by commit ID, including while inactive.
    /// This verifies metadata, not artifact bytes. A late report remains tagged
    /// history; use `lookup_late_reported_materializations` for its attribution.
    pub fn lookup_bundle(&self, commit: &str) -> Result<Option<ResultBundle>> {
        require(valid_key(commit))?;
        let tx = self.conn.unchecked_transaction()?;
        let bundle = self.read_bundle(&tx, commit)?;
        tx.commit()?;
        Ok(bundle)
    }

    pub(super) fn read_bundle(
        &self,
        conn: &rusqlite::Connection,
        commit: &str,
    ) -> Result<Option<ResultBundle>> {
        Self::read_bundle_at(conn, &self.deployment.namespace, commit)
    }

    pub(super) fn read_bundle_at(
        conn: &rusqlite::Connection,
        namespace: &str,
        commit: &str,
    ) -> Result<Option<ResultBundle>> {
        if super::named_returns::read_accepted(conn, commit, namespace)?.is_some() {
            return Ok(None);
        }
        let stored = conn
            .query_row(
                "SELECT a.run,a.revision,a.task,a.bundle,a.succeeded,coalesce(c.batch_digest,a.digest),i.combined_plan,a.consumption,
                    i.output_contract,a.captured = 0 AND a.reconciled = 0 AND c.commit_id IS NULL
                 FROM accepted a JOIN invocation i USING (run,revision,task)
                 LEFT JOIN source_capture c USING (commit_id)
                 WHERE a.commit_id = ?1 AND a.bundle IS NOT NULL AND i.named_only = 0 AND a.named_bundle = 0",
                [commit],
                |row| Ok((super::read_id(row)?, row.get::<_, Vec<u8>>(3)?, row.get::<_, bool>(4)?,
                    row.get::<_, String>(5)?, row.get::<_, Option<String>>(6)?, row.get::<_, Option<String>>(7)?,
                    row.get::<_, String>(8)?, row.get::<_, bool>(9)?)),
            )
            .optional()?;
        let Some((id, bytes, succeeded, digest, plan, consumption, pin, uncaptured)) = stored
        else {
            return Ok(None);
        };
        if super::late_report::is_pin(&pin) {
            if !succeeded
                || !uncaptured
                || consumption.is_some()
                || !super::late_report::valid_route(conn, &id)?
            {
                return Err(CommandError::Format);
            }
            return super::late_report::decode_retained(&bytes, &digest, namespace).map(Some);
        }
        let bundle = if let Some(plan) = plan {
            let raw = consumption.ok_or(CommandError::Format)?;
            let confirmation =
                flow_model::native_consumption::ConsumptionConfirmation::parse_retained(
                    &raw, namespace,
                )
                .map_err(|_| CommandError::Format)?;
            super::consumption::decode_combined_bundle(
                conn,
                namespace,
                &id,
                &plan,
                &bytes,
                &digest,
                &confirmation,
            )?
        } else {
            if consumption.is_some() {
                return Err(CommandError::Format);
            }
            let bundle = decode_retained_bundle(&bytes, succeeded, &digest, namespace)?;
            #[cfg(target_os = "linux")]
            if let Some(contract) = super::ordinary_assets::read(conn, &id)? {
                // An asset task's verdicts name its own materializations.
                if !uncaptured || !contract.matches(&bundle, commit) {
                    return Err(CommandError::Format);
                }
                return Ok(Some(bundle));
            }
            if bundle.checked_materialized_outputs().is_some() {
                super::coverage::validate_retained_checked(conn, &id, namespace, &bundle)?;
            }
            #[cfg(target_os = "linux")]
            if (bundle.mixed_outputs().is_some()
                || super::preview_materialization::mixed_route(conn, &id)?)
                && (!super::coverage::matches_mixed(conn, &id, namespace, &bundle)?
                    || super::checkpoint::lookup_capture(conn, commit)?.is_some())
            {
                return Err(CommandError::Format);
            }
            bundle
        };
        #[cfg(target_os = "linux")]
        if let Some(plan) = super::ordinary_object::read(conn)? {
            let codec = plan.codec(conn, &id)?;
            if !uncaptured || !super::ordinary_object::matches_success(&bundle, codec) {
                return Err(CommandError::Format);
            }
        }
        Ok(Some(bundle))
    }

    pub(super) fn complete_prepared(
        &mut self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        capture: Option<&EmptyCapture>,
    ) -> Result<Receipt> {
        self.complete_evidence(completion, bundle, capture, None)
    }

    pub(super) fn complete_evidence(
        &mut self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        capture: Option<&EmptyCapture>,
        confirmation: Option<&flow_model::native_consumption::ConsumptionConfirmation>,
    ) -> Result<Receipt> {
        self.complete_with(completion, bundle, capture, confirmation, false, None, None)
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "shared native completion evidence seam"
    )]
    pub(super) fn complete_with<'a>(
        &mut self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        capture: Option<&EmptyCapture>,
        confirmation: Option<&flow_model::native_consumption::ConsumptionConfirmation>,
        local: impl Into<LocalEvidence<'a>>,
        named: Option<NamedEvidence<'_>>,
        private: Option<PrivateAuthority<'_>>,
    ) -> Result<Receipt> {
        let LocalEvidence {
            verified: local_artifact,
            #[cfg(target_os = "linux")]
            preview_check,
            #[cfg(target_os = "linux")]
            capture_prefix,
            freshness,
            #[cfg(target_os = "linux")]
            sensor,
            #[cfg(target_os = "linux")]
            monthly,
        } = local.into();
        #[cfg(all(test, target_os = "linux"))]
        let freshness_fixture = matches!(self.schema, super::NativeSchema::FreshnessFixture);
        #[cfg(all(test, target_os = "linux"))]
        let sensor_fixture = matches!(self.schema, super::NativeSchema::SensorFixture);
        #[cfg(all(test, target_os = "linux"))]
        let retain_landing_clock = !(freshness_fixture || sensor_fixture);
        #[cfg(all(not(test), target_os = "linux"))]
        let retain_landing_clock = true;
        #[cfg(not(all(test, target_os = "linux")))]
        let _ = freshness;
        #[cfg(target_os = "linux")]
        let stock = matches!(self.schema, super::NativeSchema::Configured);
        #[cfg(target_os = "linux")]
        require(
            capture_prefix.is_none()
                || (stock
                    && capture.is_some()
                    && confirmation.is_none()
                    && named.is_none()
                    && private.is_none()
                    && preview_check.is_none()),
        )?;
        #[cfg(all(test, target_os = "linux"))]
        require(
            freshness.is_none()
                || (freshness_fixture
                    && bundle.is_some()
                    && confirmation.is_none()
                    && named.is_none()
                    && private.is_none()),
        )?;
        #[cfg(target_os = "linux")]
        require(
            sensor.is_none()
                || (bundle.is_some()
                    && capture.is_none()
                    && confirmation.is_none()
                    && named.is_none()
                    && private.is_none()
                    && preview_check.is_none()),
        )?;
        require(
            valid_fence(&completion.fence)
                && valid_key(&completion.commit)
                && valid_digest(&completion.outcome)
                && (named.is_none()
                    || (bundle.is_none()
                        && capture.is_none()
                        && confirmation.is_none()
                        && !local_artifact)),
        )?;
        self.write(|tx, deployment| {
            let bytes = bundle.map(ResultBundle::canonical_bytes).or_else(|| named.as_ref().map(|n| n.bundle().canonical_bytes()));
            let consumed = confirmation.map(|value| value.canonical_json());
            let fence = &completion.fence;
            #[cfg(target_os = "linux")]
            let monthly_route = stock && fence.invocation.run == super::preview_materialization::monthly::RUN;
            #[cfg(not(target_os = "linux"))]
            let monthly_route = false;
            #[cfg(target_os = "linux")]
            {
                require(monthly_route == monthly.is_some())?;
                if let Some(attempt) = monthly {
                    require(capture.is_none() && confirmation.is_none() && named.is_none()
                        && private.is_none() && preview_check.is_none() && sensor.is_none())?;
                    attempt.validate_completion(tx, completion, bundle.ok_or(Rejection::Invalid)?)?;
                }
            }
            #[cfg(target_os = "linux")]
            let campaign_stage = stock
                && super::backfill_campaign::validate_stage_completion(tx, completion, bundle, local_artifact)?;
            #[cfg(not(target_os = "linux"))]
            let campaign_stage = false;
            if campaign_stage {
                require(capture.is_none() && confirmation.is_none() && named.is_none() && private.is_none())?;
            }
            #[cfg(target_os = "linux")]
            if stock && super::capture_event_time::selected(&fence.invocation) != capture_prefix.is_some() {
                return Err(Rejection::Conflict.into());
            }
            #[cfg(target_os = "linux")]
            if (fence.invocation.run == PREVIEW_CHECK_RUN) != preview_check.is_some() {
                return Err(Rejection::Conflict.into());
            }
            #[cfg(target_os = "linux")]
            if let Some(authority) = preview_check {
                require(capture.is_none() && confirmation.is_none() && named.is_none() && private.is_none())?;
                authority.validate_completion(tx, deployment, completion, bundle.ok_or(Rejection::Invalid)?)?;
            }
            let private_task = super::named_returns::private_task(tx, &fence.invocation)?;
            #[cfg(target_os = "linux")]
            let scalar_origin = matches!(private, Some(PrivateAuthority::ExecutableOrigin(_)));
            #[cfg(not(target_os = "linux"))]
            let scalar_origin = false;
            #[cfg(target_os = "linux")]
            let named_origin = matches!(private, Some(PrivateAuthority::OriginProducer(_) | PrivateAuthority::SdkProducer(_)));
            #[cfg(not(target_os = "linux"))]
            let named_origin = false;
            #[cfg(target_os = "linux")]
            let consumer_origin = matches!(private, Some(PrivateAuthority::OriginConsumer { .. } | PrivateAuthority::SdkConsumer { .. }));
            #[cfg(target_os = "linux")]
            let managed_named_consumer = matches!(private, Some(PrivateAuthority::SdkConsumer { .. }));
            #[cfg(not(target_os = "linux"))]
            let managed_named_consumer = false;
            #[cfg(not(target_os = "linux"))]
            let consumer_origin = false;
            #[cfg(target_os = "linux")]
            let mapped = matches!(private, Some(PrivateAuthority::MappedResult(_)));
            #[cfg(not(target_os = "linux"))]
            let mapped = false;
            let origin = scalar_origin || named_origin || consumer_origin || mapped;
            if private_task != (private.is_some() && !scalar_origin && !mapped)
                || super::executable_origin::guarded(tx, &fence.invocation)? != (origin || monthly_route)
                || (origin && (capture.is_some() || confirmation.is_some() || local_artifact != managed_named_consumer))
            {
                return Err(Rejection::Conflict.into());
            }
            let named_contract = super::named_returns::read_contract(tx, &fence.invocation)?;
            let prior_receipt = lookup(tx, &deployment.namespace, &completion.commit)?;
            #[cfg(target_os = "linux")]
            let mapped_sink = stock && super::mapped_window_sink::validate_completion(
                tx, deployment, completion, bundle, prior_receipt.is_some(),
            )?;
            #[cfg(not(target_os = "linux"))]
            let mapped_sink = false;
            if mapped_sink {
                require(capture.is_none() && confirmation.is_none() && named.is_none()
                    && private.is_none() && (completion.status == OutcomeStatus::Failed || local_artifact))?;
            }
            if named_origin && prior_receipt.is_none() && matches!(named, Some(NamedEvidence::Replay(_))) {
                return Err(Rejection::Conflict.into());
            }
            #[cfg(target_os = "linux")]
            let link = private.as_ref().map(|authority| {
                authority.check(tx, completion, named_contract.as_ref(), named.as_ref().map(NamedEvidence::bundle), bundle, prior_receipt.is_some())
            }).transpose()?.flatten();
            #[cfg(not(target_os = "linux"))]
            let link: Option<Vec<u8>> = None;
            if let Some(receipt) = prior_receipt {
                // Compare the full fenced command and the exact canonical bytes (or
                // their absence); a digest-only acceptance cannot later gain a bundle.
                if &receipt.completion != completion {
                    return Err(Rejection::Conflict.into());
                }
                #[cfg(target_os = "linux")]
                if stock && (capture.is_some() || capture_prefix.is_some()) {
                    let retained = super::capture_event_time::read_attachment(tx, &completion.commit)?;
                    if retained.as_ref().map(|(bytes, digest)| (bytes.as_slice(), digest.as_str()))
                        != capture_prefix.map(|attachment| (attachment.bytes.as_slice(), attachment.commitment.as_str()))
                    {
                        return Err(Rejection::Conflict.into());
                    }
                }
                #[cfg(all(test, target_os = "linux"))]
                if freshness_fixture {
                    if let Some(evidence) = &freshness {
                        freshness_fixture::check_target(evidence.attachment(), completion, bundle.ok_or(Rejection::Invalid)?, capture)?;
                    }
                    freshness_fixture::compare_replay(tx, completion, freshness.as_ref())?;
                }
                #[cfg(target_os = "linux")]
                if let Some(evidence) = &sensor {
                    sensor_acceptance::compare_replay(tx, deployment, completion, bundle, Some(evidence))?;
                } else {
                    sensor_acceptance::require_attachment(tx, completion)?;
                }
                let (stored, captured, prior, reconciled): (Option<Vec<u8>>, bool, Option<String>, bool) = tx.query_row(
                    "SELECT bundle, captured, consumption, reconciled FROM accepted WHERE commit_id = ?1",
                    [&completion.commit],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )?;
                if reconciled {
                    return Err(Rejection::Conflict.into());
                }
                let accepted = super::named_returns::read_accepted(tx, &completion.commit, &deployment.namespace)?;
                match (accepted, &named) {
                    (None, None) => (),
                    (Some((accepted, bundle)), Some(named)) if accepted == receipt && &bundle == named.bundle() => (),
                    _ => return Err(Rejection::Conflict.into()),
                }
                #[cfg(target_os = "linux")]
                if let Some(link) = &link {
                    super::local_named_input::verify_link(tx, &completion.commit, link)?;
                }
                let retained = super::checkpoint::lookup_capture(tx, &completion.commit)?;
                if captured != retained.is_some() {
                    return Err(CommandError::Format);
                }
                return if stored.as_deref() == bytes && retained.as_ref() == capture && prior == consumed {
                    Ok(receipt)
                } else {
                    Err(Rejection::Conflict.into())
                };
            }
            #[cfg(all(test, target_os = "linux"))]
            if matches!(freshness, Some(FreshnessEvidence::Replay(_))) {
                return Err(Rejection::Conflict.into());
            }
            let lease = active_deadline(tx, deployment, fence, now(tx)?)?;
            #[cfg(target_os = "linux")]
            if sensor.is_none() {
                sensor_acceptance::require_attachment(tx, completion)?;
            }
            match (&named_contract, &named) {
                (Some(contract), Some(named)) => named.check_verified(contract).map_err(CommandError::Artifact)?,
                (Some(_), None) if super::named_returns::matches_failure(&fence.invocation, &completion.outcome)
                    && completion.status == OutcomeStatus::Failed
                    && bundle.is_none() && capture.is_none() && confirmation.is_none() => (),
                (None, None) => (),
                _ => return Err(Rejection::Conflict.into()),
            }
            #[cfg(target_os = "linux")]
            let objects = super::ordinary_object::read(tx)?;
            // An ordinary asset task's outputs are verified against its own
            // pin below; it shares only the plan's failure encoding.
            #[cfg(target_os = "linux")]
            let asset_task = super::ordinary_assets::route(tx, &fence.invocation)?;
            #[cfg(target_os = "linux")]
            if asset_task {
                require(capture.is_none() && confirmation.is_none() && match completion.status {
                    OutcomeStatus::Failed => bundle.is_none()
                        && super::ordinary_assets::matches_failure(tx, &completion.outcome)?,
                    OutcomeStatus::Succeeded => bundle.is_some() && local_artifact,
                })?;
            }
            #[cfg(target_os = "linux")]
            if let Some(plan) = objects.as_ref().filter(|_| !asset_task) {
                let codec = plan.codec(tx, &completion.fence.invocation)?;
                require(capture.is_none() && confirmation.is_none() && match completion.status {
                    OutcomeStatus::Failed => bundle.is_none()
                        && super::ordinary_object::matches_failure(&completion.outcome),
                    OutcomeStatus::Succeeded => bundle.is_some_and(|bundle| {
                        (codec.is_none() || local_artifact)
                            && super::ordinary_object::matches_success(bundle, codec)
                    }),
                })?;
            }
            // An object graph's joins and cutoffs were checked against its
            // retained descriptor above; scalar graphs keep inline returns.
            #[cfg(target_os = "linux")]
            if objects.is_none()
                && (super::predecessors::control_graph(tx)? || super::predecessors::deadline_graph(tx)?)
            {
                require(capture.is_none() && confirmation.is_none() && match completion.status {
                    OutcomeStatus::Failed => bundle.is_none()
                        && super::local_preview::matches_scalar_failure(&completion.outcome),
                    OutcomeStatus::Succeeded => bundle.is_some_and(|bundle| {
                        bundle.is_inline_ordinary() && bundle.canonical_bytes().len() <= 512
                    }),
                })?;
            }
            #[cfg(target_os = "linux")]
            if fence.invocation.run == super::preview_materialization::RUN {
                let role = super::preview_materialization::dag::role(tx, &fence.invocation)?;
                require(capture.is_none() && confirmation.is_none() && match completion.status {
                    OutcomeStatus::Failed => bundle.is_none(),
                    OutcomeStatus::Succeeded => bundle.is_some_and(|bundle| role.accepts(bundle, local_artifact)),
                })?;
            }
            #[cfg(target_os = "linux")]
            if objects.is_none()
                && !managed_named_consumer
                && deployment.namespace == super::local_preview::NAMESPACE
                && fence.invocation.run == super::local_preview::RUN
                && let Some(bundle) = bundle
                && artifact_return(bundle).is_some()
            {
                let stored = super::read_invocation(tx, &fence.invocation)?
                    .ok_or(Rejection::Stale)?;
                require(stored.invocation.output_contract == super::local_preview::artifact_output_contract()
                    && super::local_preview::preview_artifact(bundle).is_some())?;
            }
            if !super::once_provenance::matches_if_recorded(tx, completion, bundle.is_none() && capture.is_none() && confirmation.is_none())? {
                return Err(Rejection::Conflict.into());
            }
            if super::protected::gated_route(tx, &fence.invocation)?
                && super::dispatch_gate::gate(tx, &fence.attempt)? != Some(flow_model::native_dispatch_gate::DispatchGate::Authorized) {
                return Err(Rejection::Conflict.into());
            }
            if let Some(plan) = super::consumption::read_combined_plan(tx, &fence.invocation)? {
                if capture.is_some() { return Err(Rejection::Conflict.into()); }
                match (completion.status, bundle, confirmation) {
                    (OutcomeStatus::Succeeded, Some(bundle), Some(confirmation)) => {
                        let contract = super::consumption::checked_combined_plan(tx, &deployment.namespace, &fence.invocation, &plan)?;
                        if super::materialization::local_outputs(bundle).is_none()
                            || contract.outcome_digest(confirmation, bundle).ok().as_deref() != Some(&completion.outcome)
                            || !super::combined_provenance::matches_if_recorded(tx, &fence.attempt, &contract.digest(), bundle)?
                        { return Err(Rejection::Conflict.into()); }
                        let scope = confirmation.scope().digest();
                        for input in confirmation.applied() {
                            if super::consumption::lookup_input(tx, &scope, input)?.is_some() {
                                return Err(Rejection::Conflict.into());
                            }
                        }
                    }
                    (OutcomeStatus::Failed, None, None) => (),
                    _ => return Err(Rejection::Conflict.into()),
                }
            } else {
                if bundle.is_some() && confirmation.is_some() { return Err(Rejection::Conflict.into()); }
                super::consumption::validate_completion(tx, completion, confirmation)?;
                #[cfg(target_os = "linux")]
                let generic_coverage = preview_check.is_none();
                #[cfg(not(target_os = "linux"))]
                let generic_coverage = true;
                if generic_coverage && !campaign_stage && !mapped_sink {
                    super::coverage::validate_completion(tx, completion, bundle, &deployment.namespace)?;
                }
            }
            let batch_digest = capture.and(bundle).map(ResultBundle::outcome_digest);
            super::checkpoint::validate_advance(tx, completion, capture, batch_digest.as_deref())?;
            if !mapped {
                super::write_scope::finish(tx, completion)?;
            }
            let id = &fence.invocation;
            let cutoff_accepted_at_ms = if lease.cutoff.is_some() {
                let at = now(tx)?;
                if cap_lease(lease.expires_at_ms, lease.cutoff) <= at {
                    return Err(Rejection::Stale.into());
                }
                Some(at)
            } else {
                None
            };
            if let (Some(contract), Some(named)) = (&named_contract, &named) {
                named.check_verified(contract).map_err(CommandError::Artifact)?;
            }
            if named.is_some() || consumer_origin || mapped || mapped_sink {
                active_deadline(tx, deployment, fence, now(tx)?)?;
            }
            #[cfg(all(test, target_os = "linux"))]
            if let Some(evidence) = &freshness {
                freshness_fixture::check_target(evidence.attachment(), completion, bundle.ok_or(Rejection::Invalid)?, capture)?;
                active_deadline(tx, deployment, fence, now(tx)?)?;
            }
            #[cfg(target_os = "linux")]
            if let Some(evidence) = &sensor {
                evidence.stage_fresh(tx, deployment, completion, bundle.ok_or(Rejection::Invalid)?)?;
                active_deadline(tx, deployment, fence, now(tx)?)?;
            }
            #[cfg(target_os = "linux")]
            if let Some(attachment) = capture_prefix {
                attachment.check(tx, completion, bundle.ok_or(Rejection::Invalid)?, capture.ok_or(Rejection::Invalid)?)?;
                active_deadline(tx, deployment, fence, now(tx)?)?;
            }
            // The accepted-row insert also appends the outbox event via the schema
            // trigger. Rollback leaves neither observable.
            macro_rules! insert_accepted {
                ($columns:literal, $slots:literal $(, $extra:expr)*) => {
                    tx.execute(
                        concat!(
                            "INSERT INTO accepted (commit_id, run, revision, task, epoch, succeeded, digest, bundle, captured, bundled, consumption, cutoff_accepted_at_ms, named_bundle, named_input",
                            $columns, ") VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14", $slots, ")",
                        ),
                        params![completion.commit, id.run, id.revision, id.task, fence.epoch,
                            completion.status == OutcomeStatus::Succeeded, completion.outcome, bytes, capture.is_some(), bytes.is_some(), consumed, cutoff_accepted_at_ms, named.is_some(), link $(, $extra)*],
                    )
                };
            }
            #[cfg(target_os = "linux")]
            let fields = capture_prefix.map(|value| (value.bytes.as_slice(), value.commitment.as_str()));
            #[cfg(all(test, target_os = "linux"))]
            let fields = fields.or_else(|| freshness.as_ref().map(|evidence| {
                let attachment = evidence.attachment();
                (attachment.bytes(), attachment.commitment())
            }));
            #[cfg(target_os = "linux")]
            let inserted = if let Some((bytes, commitment)) = fields {
                insert_accepted!(", freshness_v1_reference, freshness_v1_commitment", ", ?15, ?16",
                    bytes, commitment)
            } else {
                insert_accepted!("", "")
            };
            #[cfg(not(target_os = "linux"))]
            let inserted = insert_accepted!("", "");
            inserted?;
            #[cfg(target_os = "linux")]
            if campaign_stage {
                super::backfill_campaign::record_stage_completion(tx, completion)?;
            }
            #[cfg(target_os = "linux")]
            if let Some(evidence) = &sensor {
                evidence.bind(tx, completion)?;
            }
            // The private mapped format cannot release with no terminal row.
            // Keep both operations (and their structural joins) in this same
            // native acceptance transaction; all other routes keep their order.
            if mapped {
                super::write_scope::finish(tx, completion)?;
            }
            if let Some(confirmation) = confirmation {
                super::consumption::record(tx, &completion.commit, confirmation)?;
            }
            if let Some(capture) = capture {
                super::checkpoint::record_advance(tx, &completion.commit, capture, batch_digest.as_deref())?;
                #[cfg(target_os = "linux")]
                if retain_landing_clock && batch_digest.is_some() {
                    super::checkpoint::record_landing_clock(tx, &completion.commit)?;
                }
            }
            tx.execute("UPDATE attempt SET state = 'accepted' WHERE id = ?1", [&fence.attempt])?;
            tx.execute("UPDATE invocation SET state = 'accepted' WHERE (run, revision, task) = (?1, ?2, ?3)",
                params![id.run, id.revision, id.task])?;
            // A deliberate ordinary once replacement's success is also the
            // original's accepted result, in this same transaction.
            #[cfg(target_os = "linux")]
            if (id.run == super::preview_once::REPEAT_RUN
                || id.run.starts_with(super::scheduled_once::SCHEDULED_REPEAT_PREFIX))
                && completion.status == OutcomeStatus::Succeeded
                && !super::preview_once::adopt(tx, deployment, &fence.attempt, &completion.commit)?
            {
                return Err(CommandError::Format);
            }
            Ok(Receipt { completion: completion.clone() })
        })
    }
}
