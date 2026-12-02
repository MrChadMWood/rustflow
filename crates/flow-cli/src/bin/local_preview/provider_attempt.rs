//! One internal ordinary preparation, without selecting work or writing SQL.

use super::{
    Entry, Error, ResolvedInputs, StagedReply,
    admission::{
        Demand, LocalAdmission, Permit, ProviderPermit, Refusal, provider_handoff::ProviderHandoff,
    },
    check_claim, child,
    object_io::{
        InputResolver,
        provider::{ProviderObjects, UploadFailure},
    },
    stage_and_exchange,
    wire::{AttemptReply, WireValue},
};
use flow_model::{
    artifact_ref::ArtifactRef,
    native_task::{Admission, LossPolicy},
    ordinary_object::{ObjectFailure, ObjectPlan},
};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[derive(Debug)]
pub(super) enum Failure {
    Admission(Refusal),
    ChildOrAuthority(Error),
    Stage(ObjectFailure),
    BodyFailed,
    Upload(UploadFailure),
    OutputUnverified,
    CleanupUnconfirmed,
}

pub(super) enum Prepared {
    Value(WireValue),
    /// Exact immutable bytes verified locally; still no native acceptance.
    Provisional(ArtifactRef),
}

/// Consumes the reservation and handoff once. Input identities must come from
/// the ordinary caller's verified predecessor receipts for this acknowledged
/// claim, not from the deployment channel. The deployment must preselect an
/// absolute work cutoff inside that fence; no renewal is attempted here.
pub(super) fn prepare(
    pool: &LocalAdmission,
    entry: &Entry<'_>,
    (claim, claim_started): (&Admission, Instant),
    inputs: ResolvedInputs<'_>,
    objects: &ObjectPlan,
    (provider, handoff): (&ProviderObjects, ProviderHandoff),
    launch: child::Launch<'_>,
) -> Result<Prepared, Failure> {
    check_claim(entry, claim).map_err(Failure::ChildOrAuthority)?;
    if matches!(launch, child::Launch::Direct(_))
        || entry.invocation.loss_policy != LossPolicy::Hold
        || entry.invocation.output_contract != objects.digest()
    {
        return Err(Failure::Admission(Refusal::Invalid));
    }
    // Do not accept unused / mismatched bindings or undercharge a staged edge.
    let (inline, refs) = &inputs;
    if inline
        .keys()
        .chain(refs.keys())
        .any(|&name| !entry.task.inputs.values().any(|n| n == name))
        || entry.task.inputs.values().any(|name| {
            let staged = objects.outputs.contains_key(name);
            refs.contains_key(name.as_str()) != staged
                || inline.contains_key(name.as_str()) == staged
        })
    {
        return Err(Failure::Admission(Refusal::Invalid));
    }
    let demand = Demand::for_task(entry.task, objects).map_err(Failure::Admission)?;
    let (local, provider_permit) = pool.try_attempt(&demand).map_err(Failure::Admission)?;
    let mut provider_permit = provider_permit.ok_or(Failure::Admission(Refusal::Invalid))?;
    let deadline = provider
        .attach(handoff, &mut provider_permit)
        .map_err(Failure::Admission)?;
    let live = || {
        // Require the *whole remaining budget* to fit inside the last
        // confirmed lease, with the same margin as the ordinary legacy child.
        let now = Instant::now();
        now < deadline
            && deadline
                <= claim_started
                    + Duration::from_millis(u64::from(child::LEASE_MS - child::LEASE_MARGIN_MS))
            && SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .is_ok_and(|wall| {
                    wall.saturating_add(deadline.saturating_duration_since(now))
                        .saturating_add(Duration::from_millis(u64::from(child::LEASE_MARGIN_MS)))
                        .as_millis()
                        < claim.lease_until_ms as u128
                })
            && claim.lease_until_ms > 0
    };
    let check = || {
        if live() && provider_permit.check_ready(0).is_ok() {
            Ok(())
        } else {
            Err(Error::LeaseLost)
        }
    };
    let mut child_slot = ChildSlot {
        permit: Some(local),
        unconfirmed: false,
    };
    check().map_err(Failure::ChildOrAuthority)?;
    let result = stage_and_exchange(
        entry,
        inputs,
        Some(objects),
        Some(InputResolver::Provider(provider, &provider_permit)),
        deadline,
        check,
        |request, descriptors| {
            child_slot.unconfirmed = true;
            let reply = child::run_provider(launch, request, descriptors, live)?;
            child_slot.unconfirmed = false;
            Ok(reply)
        },
    );
    confirmed(&provider_permit)?;
    check().map_err(Failure::ChildOrAuthority)?;
    match result.map_err(Failure::ChildOrAuthority)? {
        StagedReply::Object(stage, size, limit) => {
            let prefix = stage.freeze(limit, size).map_err(Failure::Stage)?;
            check().map_err(Failure::ChildOrAuthority)?;
            let reference = provider.upload_once(&provider_permit, prefix, deadline);
            if matches!(
                reference,
                Err(UploadFailure::OutcomeUnknown | UploadFailure::InvalidAcknowledgedReference)
            ) {
                // This classification takes precedence over local cleanup.
                return reference
                    .map(Prepared::Provisional)
                    .map_err(Failure::Upload);
            }
            confirmed(&provider_permit)?;
            let reference = reference.map_err(Failure::Upload)?;
            check().map_err(Failure::ChildOrAuthority)?;
            let verified = provider.verify_return(&provider_permit, &reference, limit, deadline);
            confirmed(&provider_permit)?;
            verified.map_err(|_| Failure::OutputUnverified)?;
            check().map_err(Failure::ChildOrAuthority)?;
            Ok(Prepared::Provisional(reference))
        }
        StagedReply::Other(AttemptReply::Succeeded(value @ WireValue::Scalar(_))) => {
            Ok(Prepared::Value(value))
        }
        StagedReply::Other(AttemptReply::ObjectFailed(stage)) => Err(Failure::Stage(stage)),
        // No automatic retry, even if an untrusted task requests it.
        StagedReply::Other(_) => Err(Failure::BodyFailed),
    }
}

fn confirmed(permit: &ProviderPermit<'_>) -> Result<(), Failure> {
    permit
        .check_ready(0)
        .map_err(|_| Failure::CleanupUnconfirmed)
}

struct ChildSlot<'a> {
    permit: Option<Permit<'a>>,
    unconfirmed: bool,
}

impl Drop for ChildSlot<'_> {
    fn drop(&mut self) {
        if self.unconfirmed
            && let Some(permit) = self.permit.take()
        {
            permit.retain();
        }
    }
}
