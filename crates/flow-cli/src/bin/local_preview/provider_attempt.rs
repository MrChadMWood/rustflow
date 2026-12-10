//! One internal ordinary claim-to-preparation handoff, without selecting work.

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
    native_task::{Admission, InvocationId, LossPolicy},
    ordinary_object::{ObjectFailure, ObjectPlan},
};
use flow_store_postgres::Error as PgError;
use std::{
    cell::Cell,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const PROVIDER_IO: Duration = Duration::from_secs(3);

pub(super) enum Authority {
    Initial,
    #[cfg(any(test, feature = "operator-shared-worker"))]
    // The box changes layout only: the reservation still has one owner.
    Renewable(Box<super::lease::postgres::ReservedControl>, u32),
}

#[derive(Debug)]
pub(super) enum ClaimFailure {
    Admission(Refusal),
    Rejected(PgError),
    Unacknowledged(PgError),
    Mismatched(Error),
}

/// The exact entry and codec plan used to size the lane stay borrowed through
/// handoff. Staging receives neither a replacement shape nor a different fence.
#[must_use]
pub(super) struct ClaimedAttempt<'pool, 'plan> {
    entry: &'plan Entry<'plan>,
    objects: &'plan ObjectPlan,
    claim: Admission,
    started: Instant,
    local: Permit<'pool>,
    provider: ProviderPermit<'pool>,
}

impl ClaimedAttempt<'_, '_> {
    pub(super) fn admission(&self) -> &Admission {
        &self.claim
    }

    pub(super) fn started(&self) -> Instant {
        self.started
    }
}

/// Call the trusted ordinary native claim once, for the supplied exact ID,
/// only after local admission. Native claim is synchronous here, not bounded
/// by the provider/child deadline. No selection, retry, or fallback.
pub(super) fn claim_with<'pool, 'plan>(
    pool: &'pool LocalAdmission,
    entry: &'plan Entry<'plan>,
    objects: &'plan ObjectPlan,
    claim: impl FnOnce(&InvocationId) -> Result<Option<Admission>, PgError>,
) -> Result<Option<ClaimedAttempt<'pool, 'plan>>, ClaimFailure> {
    if entry.task.name != entry.invocation.id.task
        || entry.invocation.loss_policy != LossPolicy::Hold
        || entry.invocation.output_contract != objects.digest()
    {
        return Err(ClaimFailure::Admission(Refusal::Invalid));
    }
    let demand = Demand::for_task(entry.task, objects).map_err(ClaimFailure::Admission)?;
    let (local, provider) = pool.try_attempt(&demand).map_err(ClaimFailure::Admission)?;
    let provider = provider.ok_or(ClaimFailure::Admission(Refusal::Invalid))?;
    let mut in_flight = ClaimCharge {
        pool,
        local: Some(local),
    };
    let started = Instant::now();
    let claim = match claim(&entry.invocation.id) {
        Ok(Some(claim)) => claim,
        Ok(None) => {
            drop(in_flight.local.take());
            return Ok(None);
        }
        // The synchronous store returns a domain/placement refusal without
        // committing the claim. Other errors provide no such evidence here.
        Err(error @ (PgError::Rejected(_) | PgError::PlacementDenied(_))) => {
            drop(in_flight.local.take());
            return Err(ClaimFailure::Rejected(error));
        }
        Err(error) => return Err(ClaimFailure::Unacknowledged(error)),
    };
    check_claim(entry, &claim).map_err(ClaimFailure::Mismatched)?;
    Ok(Some(ClaimedAttempt {
        entry,
        objects,
        claim,
        started,
        local: in_flight.local.take().expect("live claim charge"),
        provider,
    }))
}

struct ClaimCharge<'a> {
    pool: &'a LocalAdmission,
    local: Option<Permit<'a>>,
}

impl Drop for ClaimCharge<'_> {
    fn drop(&mut self) {
        if let Some(local) = self.local.take() {
            self.pool.retain_claim_debt(local);
        }
    }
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
    claim: Admission,
    claim_started: Instant,
    window: Option<Window>,
}

impl UploadedReturn<'_> {
    fn check(&self) -> Result<(), Failure> {
        check(&self.permit, || {
            live(&self.claim, self.claim_started, self.deadline, self.window)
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

    #[cfg(any(test, feature = "operator-shared-worker"))]
    pub(super) fn reference(&self) -> &ArtifactRef {
        &self.reference
    }

    #[cfg(test)]
    pub(super) fn window(&self) -> Option<Window> {
        self.window
    }

    #[cfg(any(test, feature = "operator-shared-worker"))]
    pub(super) fn publication_authority(&self) -> Option<(&Admission, Window)> {
        self.check().ok()?;
        self.window.map(|window| (&self.claim, window))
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

    #[cfg(any(test, feature = "operator-shared-worker"))]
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

    #[cfg(any(test, feature = "operator-shared-worker"))]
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
    attempt: ClaimedAttempt<'_, '_>,
    inputs: ResolvedInputs<'_>,
    provider: (&ProviderObjects, ProviderHandoff),
    launch: child::Launch<'_>,
) -> Result<Prepared, Failure> {
    match stage(attempt, inputs, provider, launch)? {
        Staged::Value(value) => Ok(Prepared::Value(value)),
        Staged::Uploaded(upload) => upload.verify().map(Prepared::Provisional),
    }
}

/// Consumes the reservation and handoff once. Input identities must come from
/// the ordinary caller's verified predecessor receipts for this acknowledged
/// claim, not from the deployment channel. This entry requires the fixed
/// cutoff to fit inside the first acknowledged fence.
pub(super) fn stage<'a>(
    attempt: ClaimedAttempt<'a, '_>,
    inputs: ResolvedInputs<'_>,
    provider: (&'a ProviderObjects, ProviderHandoff),
    launch: child::Launch<'_>,
) -> Result<Staged<'a>, Failure> {
    stage_with(attempt, inputs, provider, (launch, Authority::Initial))
}

/// Called only after the provider copy has verified and sealed this exact
/// reference. The operator input resolver already required native replay for
/// the same claim edge; use its native outcome pin again at this boundary.
#[cfg(any(test, feature = "operator-shared-worker"))]
pub(super) fn verify_retained_json(
    claim: &Admission,
    selected: &InvocationId,
    objects: &ObjectPlan,
    producer: &str,
    reference: &ArtifactRef,
) -> super::Result<()> {
    use flow_model::{
        ordinary_object::{CodecId, MAX_OBJECT_BYTES, ObjectCodec},
        ordinary_object_reuse::{
            ArtifactAccess, CandidateEvidence, Compatibility, RetainedObject, assess,
        },
    };
    if selected != &claim.invocation.id {
        return Err(Error::RetainedDecoder);
    }
    let pin = claim
        .predecessors
        .iter()
        .find(|pin| pin.task == producer)
        .ok_or(Error::RetainedDecoder)?;
    let requested = objects
        .outputs
        .get(producer)
        .ok_or(Error::RetainedDecoder)?;
    // The approved SDK supplies JSON v1 with a configurable bound up to
    // MAX_OBJECT_BYTES. Only the byte budget is requested by the pin; the
    // implementation's id, version and absence of a module are independent.
    let capability = (1..=MAX_OBJECT_BYTES)
        .contains(&requested.max_bytes)
        .then_some(ObjectCodec {
            id: CodecId::Json,
            version: 1,
            max_bytes: requested.max_bytes,
            module: None,
        });
    let decision = assess(
        RetainedObject {
            producer,
            source_revision: &claim.invocation.id.revision,
            output_contract: &claim.invocation.output_contract,
            objects: Some(objects),
            outcome: &pin.outcome,
            artifact: reference,
        },
        CandidateEvidence {
            source_revision: Some(&selected.revision),
            codec: capability.as_ref(),
            access: ArtifactAccess::Verified(reference),
        },
    );
    match decision {
        Compatibility::VerifiedExact(_) => Ok(()),
        _ => Err(Error::RetainedDecoder),
    }
}

/// Renew only while the interruptible child exchange owns the task. In/out
/// provider I/O runs under a single acknowledged window, with no concurrent
/// renewal that could invalidate it mid-exchange. Native acceptance still
/// fences independently against authoritative PostgreSQL state.
pub(super) fn stage_with<'a>(
    attempt: ClaimedAttempt<'a, '_>,
    inputs: ResolvedInputs<'_>,
    (provider, handoff): (&'a ProviderObjects, ProviderHandoff),
    (launch, authority): (child::Launch<'_>, Authority),
) -> Result<Staged<'a>, Failure> {
    let ClaimedAttempt {
        entry,
        objects,
        claim,
        started: claim_started,
        local,
        provider: mut provider_permit,
    } = attempt;
    if matches!(launch, child::Launch::Direct(_)) {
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
    let window: Cell<Option<Window>> = Cell::new(match &authority {
        Authority::Initial => None,
        #[cfg(any(test, feature = "operator-shared-worker"))]
        Authority::Renewable(control, lease_ms) => {
            Some(control.initial_window(&claim, claim_started, *lease_ms))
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
    let live = || live(&claim, claim_started, deadline, window.get());
    let check = || check(&provider_permit, live);
    let verify_input = |_: &str, _: &ArtifactRef| Ok(());
    #[cfg(any(test, feature = "operator-shared-worker"))]
    let verify_input = |producer: &str, reference: &ArtifactRef| {
        if let child::Launch::DeploymentFixture(endpoint) = launch
            && let Some(selected) = endpoint.approved_json_invocation()
        {
            return verify_retained_json(&claim, selected, objects, producer, reference);
        }
        // Legacy fixtures and the existing direct/trusted launch paths are
        // not the bound operator route; receive_connected requires T2.
        verify_input(producer, reference)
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
        io_deadline(deadline, window.get()),
        (check, verify_input),
        |request, descriptors| {
            child_slot.unconfirmed = true;
            let reply = match authority {
                Authority::Initial => child::run_provider(launch, &request, descriptors, live)?,
                #[cfg(any(test, feature = "operator-shared-worker"))]
                Authority::Renewable(control, first_lease_ms) => {
                    let (reply, confirmed) = control.supervise_claim(
                        &claim,
                        claim_started,
                        first_lease_ms,
                        |watch| {
                            child::run_provider(launch, &request, descriptors, || {
                                Instant::now() < deadline && watch.check().is_ok()
                            })
                        },
                    )?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::{admission::Limits, wire::Task};
    use flow_model::{
        identity::blob_digest,
        native_task::{Deployment, Fence, Invocation, Rejection},
    };

    fn configured() -> (Task, ObjectPlan) {
        let task: Task = serde_json::from_str(
            r#"{"name":"out","inputs":{},"output_codec":{"id":"json","version":1,"max_bytes":8}}"#,
        )
        .unwrap();
        let objects = ObjectPlan {
            outputs: [(task.name.clone(), task.output_codec.clone().unwrap())].into(),
        };
        (task, objects)
    }

    fn entry<'a>(task: &'a Task, plan: &ObjectPlan) -> Entry<'a> {
        let digest = blob_digest(b"fixture");
        Entry {
            task,
            source: "",
            invocation: Invocation {
                id: InvocationId {
                    run: "fixture".into(),
                    revision: digest.clone(),
                    task: task.name.clone(),
                },
                definition: digest.clone(),
                inputs: digest,
                output_contract: plan.digest(),
                loss_policy: LossPolicy::Hold,
            },
            predecessors: vec![],
            retained: Default::default(),
            retained_objects: Default::default(),
        }
    }

    fn acknowledged(entry: &Entry<'_>) -> Admission {
        Admission {
            fence: Fence {
                deployment: Deployment {
                    namespace: "fixture".into(),
                    incarnation: "test".into(),
                },
                invocation: entry.invocation.id.clone(),
                worker_incarnation: "worker".into(),
                attempt: "one".into(),
                epoch: 1,
            },
            invocation: entry.invocation.clone(),
            lease_until_ms: i64::MAX,
            predecessors: vec![],
        }
    }

    fn pool(tasks: u64, fds: u64) -> LocalAdmission {
        LocalAdmission::new(Limits {
            tasks,
            stage_bytes: 16, // one local 8-byte stage plus one provider copy
            fds,
            providers: 1,
            control_slots: 1,
            control_fds: 3,
            attempt_fds: 5,
            provider_fds: 5,
        })
        .unwrap()
    }

    #[test]
    fn preclaim_refuses_bad_shape_without_calling_claim() {
        let (task, plan) = configured();
        let mut entry = entry(&task, &plan);
        let pool = pool(1, 16);
        let wrong = ObjectPlan {
            outputs: Default::default(),
        };
        assert!(matches!(
            claim_with(&pool, &entry, &wrong, |_| panic!("invalid entry")),
            Err(ClaimFailure::Admission(Refusal::Invalid))
        ));
        entry.invocation.id.task = "other".into();
        assert!(matches!(
            claim_with(&pool, &entry, &plan, |_| panic!("wrong task")),
            Err(ClaimFailure::Admission(Refusal::Invalid))
        ));
    }

    #[test]
    fn preclaim_holds_single_charge_and_refunds_known_no_claim() {
        let (task, plan) = configured();
        let entry = entry(&task, &plan);
        let pool = pool(1, 16);
        let assert_occupied = || {
            assert!(matches!(
                claim_with(&pool, &entry, &plan, |_| panic!("saturated")),
                Err(ClaimFailure::Admission(Refusal::Saturated))
            ));
        };
        assert!(
            claim_with(&pool, &entry, &plan, |id| {
                assert_eq!(*id, entry.invocation.id);
                assert_occupied();
                Ok(None)
            })
            .unwrap()
            .is_none()
        );
        assert!(matches!(
            claim_with(&pool, &entry, &plan, |_| Err(Rejection::Inactive.into())),
            Err(ClaimFailure::Rejected(PgError::Rejected(
                Rejection::Inactive
            )))
        ));
        let attempt = claim_with(&pool, &entry, &plan, |_| Ok(Some(acknowledged(&entry))))
            .unwrap()
            .unwrap();
        assert_eq!(attempt.admission().fence.attempt, "one");
        assert_occupied();
        drop(attempt);
        assert!(claim_with(&pool, &entry, &plan, |_| Ok(None)).is_ok());
    }

    #[test]
    fn preclaim_uncertainty_retains_only_task_and_sql_headroom() {
        let (task, plan) = configured();
        let entry = entry(&task, &plan);
        for (fds, can_fit) in [(20, false), (21, true)] {
            let pool = pool(2, fds);
            assert!(matches!(
                claim_with(&pool, &entry, &plan, |_| Err(
                    PgError::ControlUnacknowledged
                )),
                Err(ClaimFailure::Unacknowledged(PgError::ControlUnacknowledged))
            ));
            // With one more FD of headroom, all the same stage bytes and the
            // only provider slot are reusable, but the original task slot isn't.
            assert_eq!(
                claim_with(&pool, &entry, &plan, |_| Ok(None)).is_ok(),
                can_fit
            );
            assert!(pool.try_control(3).is_ok());
        }

        let pool = pool(1, 21);
        let mut wrong = acknowledged(&entry);
        wrong.fence.invocation.run = "other".into();
        assert!(matches!(
            claim_with(&pool, &entry, &plan, |_| Ok(Some(wrong))),
            Err(ClaimFailure::Mismatched(Error::Native))
        ));
        assert!(matches!(
            claim_with(&pool, &entry, &plan, |_| panic!(
                "unknown charge was not refunded"
            )),
            Err(ClaimFailure::Admission(Refusal::Saturated))
        ));
    }
}
