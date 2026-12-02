//! One internal ordinary preparation, without selecting work or writing SQL.

use super::{
    Entry, Error, ResolvedInputs, StagedReply,
    admission::{
        Demand, LocalAdmission, Permit, ProviderPermit, Refusal, provider_handoff::ProviderHandoff,
    },
    check_claim, child,
    lease::Window,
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
use std::{
    cell::Cell,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const PROVIDER_IO: Duration = Duration::from_secs(3);

pub(super) enum Authority {
    Initial,
    #[cfg(test)]
    Renewable(super::lease::postgres::ReservedControl, u32),
}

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

pub(super) enum Staged<'a> {
    Value(WireValue),
    Uploaded(Box<UploadedReturn<'a>>),
}

/// One provisional upload with its original reservation and absolute cutoff.
/// The caller can choose local verification or let the native store verify
/// and fence acceptance, but neither path can repeat the PUT.
pub(super) struct UploadedReturn<'a> {
    provider: &'a ProviderObjects,
    permit: ProviderPermit<'a>,
    _slot: ChildSlot<'a>,
    reference: ArtifactRef,
    limit: u64,
    deadline: Instant,
    claim: &'a Admission,
    claim_started: Instant,
    window: Option<Window>,
}

impl UploadedReturn<'_> {
    fn check(&self) -> Result<(), Failure> {
        check(&self.permit, || {
            live(self.claim, self.claim_started, self.deadline, self.window)
        })
        .map_err(Failure::ChildOrAuthority)
    }

    pub(super) fn verify(self) -> Result<ArtifactRef, Failure> {
        self.check()?;
        let verified = self.provider.verify_return(
            &self.permit,
            &self.reference,
            self.limit,
            io_deadline(self.deadline, self.window),
        );
        confirmed(&self.permit)?;
        verified.map_err(|_| Failure::OutputUnverified)?;
        self.check()?;
        Ok(self.reference)
    }

    #[cfg(test)]
    pub(super) fn reference(&self) -> &ArtifactRef {
        &self.reference
    }

    #[cfg(test)]
    pub(super) fn window(&self) -> Option<Window> {
        self.window
    }

    #[cfg(test)]
    pub(super) fn complete(
        &self,
        store: &mut flow_store_postgres::PostgresTasks,
        completion: &flow_model::native_task::Completion,
        bundle: &flow_model::result_bundle::ResultBundle,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<flow_model::native_task::Receipt, flow_store_postgres::Error> {
        self.check_envelope(completion, bundle)?;
        if self.window.is_some() {
            return Err(flow_store_postgres::Error::ControlUnacknowledged);
        }
        // Replay remains metadata-only even once this attempt loses local
        // authority; an expired verification deadline prevents even a
        // zero-byte fresh GET.
        let deadline = if self.check().is_ok() {
            self.deadline.min(deadline)
        } else {
            Instant::now()
        };
        self.provider.complete_return(
            &self.permit,
            store,
            completion,
            bundle,
            self.limit.min(byte_limit),
            deadline,
        )
    }

    #[cfg(test)]
    pub(super) fn complete_owned(
        &self,
        store: &mut flow_store_postgres::owned_control::Acceptance,
        completion: &flow_model::native_task::Completion,
        bundle: &flow_model::result_bundle::ResultBundle,
        preflight: Instant,
        acceptance: Instant,
    ) -> Result<flow_model::native_task::Receipt, flow_store_postgres::Error> {
        use flow_store_postgres::{Error as PgError, owned_control::CompletionDeadlines};

        self.check_envelope(completion, bundle)?;
        self.check().map_err(|_| PgError::ControlUnacknowledged)?;
        let authority = self
            .window
            .map_or(self.deadline, |w| self.deadline.min(w.io_deadline()));
        let preflight = preflight.min(authority);
        let acceptance = acceptance.min(authority);
        if Instant::now() >= preflight.min(acceptance) {
            return Err(PgError::ControlUnacknowledged);
        }
        let reader = self.provider.acceptance_reader(&self.permit, bundle)?;
        store.complete_s3_bundle(
            completion,
            bundle,
            &reader,
            self.limit,
            CompletionDeadlines {
                artifact: io_deadline(acceptance, self.window),
                preflight,
                acceptance,
            },
        )
    }

    #[cfg(test)]
    fn check_envelope(
        &self,
        completion: &flow_model::native_task::Completion,
        bundle: &flow_model::result_bundle::ResultBundle,
    ) -> Result<(), flow_store_postgres::Error> {
        use flow_model::{
            native_task::Rejection,
            result_bundle::{ProposedOutcome, ReturnValue},
        };

        if completion.fence != self.claim.fence
            || !matches!(bundle.proposal(), ProposedOutcome::Succeeded {
                returned: Some(ReturnValue::Artifact(reference)), ..
            } if reference == &self.reference)
        {
            return Err(Rejection::Invalid.into());
        }
        Ok(())
    }
}

pub(super) fn prepare(
    pool: &LocalAdmission,
    entry: &Entry<'_>,
    authority: (&Admission, Instant),
    inputs: ResolvedInputs<'_>,
    objects: &ObjectPlan,
    provider: (&ProviderObjects, ProviderHandoff),
    launch: child::Launch<'_>,
) -> Result<Prepared, Failure> {
    match stage(pool, entry, authority, inputs, objects, provider, launch)? {
        Staged::Value(value) => Ok(Prepared::Value(value)),
        Staged::Uploaded(upload) => upload.verify().map(Prepared::Provisional),
    }
}

/// Consumes the reservation and handoff once. Input identities must come from
/// the ordinary caller's verified predecessor receipts for this acknowledged
/// claim, not from the deployment channel. This entry requires the fixed
/// cutoff to fit inside the first acknowledged fence.
pub(super) fn stage<'a>(
    pool: &'a LocalAdmission,
    entry: &Entry<'_>,
    authority: (&'a Admission, Instant),
    inputs: ResolvedInputs<'_>,
    objects: &ObjectPlan,
    provider: (&'a ProviderObjects, ProviderHandoff),
    launch: child::Launch<'_>,
) -> Result<Staged<'a>, Failure> {
    stage_with(
        pool,
        entry,
        authority,
        inputs,
        objects,
        provider,
        (launch, Authority::Initial),
    )
}

/// Renew only while the interruptible child exchange owns the task. In/out
/// provider I/O runs under a single acknowledged window, with no concurrent
/// renewal that could invalidate it mid-exchange. Native acceptance still
/// fences independently against authoritative PostgreSQL state.
pub(super) fn stage_with<'a>(
    pool: &'a LocalAdmission,
    entry: &Entry<'_>,
    (claim, claim_started): (&'a Admission, Instant),
    inputs: ResolvedInputs<'_>,
    objects: &ObjectPlan,
    (provider, handoff): (&'a ProviderObjects, ProviderHandoff),
    (launch, authority): (child::Launch<'_>, Authority),
) -> Result<Staged<'a>, Failure> {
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
    let window = Cell::new(match &authority {
        Authority::Initial => None,
        #[cfg(test)]
        Authority::Renewable(control, lease_ms) => {
            Some(control.initial_window(claim, claim_started, *lease_ms))
        }
    });
    let deadline = provider
        .attach(
            handoff,
            &mut provider_permit,
            window
                .get()
                .map(|w| w.io_deadline().min(Instant::now() + PROVIDER_IO)),
        )
        .map_err(Failure::Admission)?;
    let live = || live(claim, claim_started, deadline, window.get());
    let check = || check(&provider_permit, live);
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
        io_deadline(deadline, window.get()),
        check,
        |request, descriptors| {
            child_slot.unconfirmed = true;
            let reply = match authority {
                Authority::Initial => child::run_provider(launch, request, descriptors, live)?,
                #[cfg(test)]
                Authority::Renewable(control, first_lease_ms) => {
                    let (reply, confirmed) =
                        control.supervise_claim(claim, claim_started, first_lease_ms, |watch| {
                            child::run_provider(launch, request, descriptors, || {
                                Instant::now() < deadline && watch.check().is_ok()
                            })
                        })?;
                    window.set(Some(confirmed));
                    reply
                }
            };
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
            let reference = provider.upload_once(
                &provider_permit,
                prefix,
                io_deadline(deadline, window.get()),
            );
            if matches!(
                reference,
                Err(UploadFailure::OutcomeUnknown | UploadFailure::InvalidAcknowledgedReference)
            ) {
                // This classification takes precedence over local cleanup.
                return Err(Failure::Upload(reference.unwrap_err()));
            }
            confirmed(&provider_permit)?;
            let reference = reference.map_err(Failure::Upload)?;
            check().map_err(Failure::ChildOrAuthority)?;
            Ok(Staged::Uploaded(Box::new(UploadedReturn {
                provider,
                permit: provider_permit,
                _slot: child_slot,
                reference,
                limit,
                deadline,
                claim,
                claim_started,
                window: window.get(),
            })))
        }
        StagedReply::Other(AttemptReply::Succeeded(value @ WireValue::Scalar(_))) => {
            Ok(Staged::Value(value))
        }
        StagedReply::Other(AttemptReply::ObjectFailed(stage)) => Err(Failure::Stage(stage)),
        // No automatic retry, even if an untrusted task requests it.
        StagedReply::Other(_) => Err(Failure::BodyFailed),
    }
}

fn io_deadline(deadline: Instant, window: Option<Window>) -> Instant {
    window.map_or(deadline, |window| {
        deadline
            .min(window.io_deadline())
            .min(Instant::now() + PROVIDER_IO)
    })
}

fn live(
    claim: &Admission,
    claim_started: Instant,
    deadline: Instant,
    window: Option<Window>,
) -> bool {
    let now = Instant::now();
    if let Some(window) = window {
        return now < deadline && window.check().is_ok();
    }
    // Without supervision require the whole remaining budget to fit inside
    // the first confirmed lease.
    now < deadline
        && deadline
            <= claim_started
                + Duration::from_millis(u64::from(child::LEASE_MS - child::LEASE_MARGIN_MS))
        && claim.lease_until_ms > 0
        && SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .is_ok_and(|wall| {
                wall.saturating_add(deadline.saturating_duration_since(now))
                    .saturating_add(Duration::from_millis(u64::from(child::LEASE_MARGIN_MS)))
                    .as_millis()
                    < claim.lease_until_ms as u128
            })
}

fn check(permit: &ProviderPermit<'_>, live: impl FnOnce() -> bool) -> Result<(), Error> {
    if live() && permit.check_ready(0).is_ok() {
        Ok(())
    } else {
        Err(Error::LeaseLost)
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
