//! Run ordinary and declared gated tasks through native per-invocation commands.

use crate::protected_consumption::{
    Dispatch, DispatchError, DispatchResult, ProtectedDestination, dispatch_gated,
};
use flow_model::identity::blob_digest;
use flow_model::native_selection::{
    CaptureSelection, CaptureSelectionRequest, ExactCaptureRequest,
};
use flow_model::native_task::{
    Admission, Completion, Deployment, Fence, Invocation, InvocationId, OutcomeStatus, ReadyPage,
    Receipt, Rejection, TaskCommands, valid_key,
};
pub use flow_model::once_admission::{GatedOnceCommands, GatedOncePlanning};
use flow_model::once_recovery::OnceRecoveryRequest;
pub use flow_model::once_recovery::OnceReplacementCommands;
use flow_model::protected_admission::WriteSet;
use flow_store::native_task::{CommandError, SqliteTaskStore};
use std::fmt;

/// Discover bounded SQLite candidates without claiming them. Continue on
/// `next` even if `ready` is empty, and restart from `None` for another sweep.
/// Recover a candidate with trusted configuration before attempting dispatch.
pub fn discover_gated_tasks(
    store: &SqliteTaskStore,
    after: Option<&InvocationId>,
    limit: u32,
) -> Result<ReadyPage, CommandError> {
    store.ready_planned_gated(after, limit)
}

/// Exact trusted planner pins matched on an active deployment incarnation. This
/// value is neither readiness nor dispatch authority.
pub struct GatedOncePlan {
    deployment: Deployment,
    invocation: Invocation,
}

impl GatedOncePlan {
    /// The expected invocation, predecessor set and writes must come from
    /// trusted configuration. The store retains them immutably for this ID.
    pub fn recover<S: GatedOncePlanning>(
        store: &S,
        invocation: &Invocation,
        predecessors: &[String],
        writes: &WriteSet,
    ) -> Result<Option<Self>, S::Error> {
        Ok(store
            .recover_planned_gated_once(invocation, predecessors, writes)?
            .then(|| Self {
                deployment: store.deployment().clone(),
                invocation: invocation.clone(),
            }))
    }
}

/// Exact handoff from trusted SQLite submission to the native worker.
/// The selection and destination declaration must come from the deploying
/// planner, not a worker's request. This value does not grant dispatch authority.
pub struct GatedTaskPlan {
    deployment: Deployment,
    id: InvocationId,
    request: ExactCaptureRequest,
    operation: String,
    writes: WriteSet,
}

impl GatedTaskPlan {
    /// Submit with immutable predecessor, exact input, intent and write pins.
    /// A repeated submit must match those pins. Loss policy is always Hold.
    pub fn submit(
        store: &mut SqliteTaskStore,
        id: InvocationId,
        definition: String,
        predecessors: &[String],
        request: &CaptureSelectionRequest<'_>,
        operation: &str,
        writes: &WriteSet,
    ) -> Result<Self, CommandError> {
        let request = store.submit_planned_gated_consumption(
            id.clone(),
            definition,
            predecessors,
            request,
            operation,
            writes,
        )?;
        Ok(Self {
            deployment: store.deployment().clone(),
            id,
            request,
            operation: operation.into(),
            writes: writes.clone(),
        })
    }

    /// Reconstruct a planned task by exact ID on an active deployment. The
    /// expected operation, scope digest and writes must come from the same
    /// trusted configuration used to provision the destination adapter, never
    /// from recovered database fields. None does not authorize another route.
    pub fn recover(
        store: &SqliteTaskStore,
        id: &InvocationId,
        operation: &str,
        scope_digest: &str,
        writes: &WriteSet,
    ) -> Result<Option<Self>, CommandError> {
        Ok(store
            .recover_planned_gated_consumption(id, operation, scope_digest, writes)?
            .map(|request| Self {
                deployment: store.deployment().clone(),
                id: id.clone(),
                request,
                operation: operation.into(),
                writes: writes.clone(),
            }))
    }

    /// Use the registered native worker and common gated dispatch path.
    /// Neither predecessor readiness nor this plan substitutes for a fresh,
    /// acknowledged reservation and dispatch grant. No fallback to ordinary
    /// execution or a replacement route is allowed.
    pub fn run(
        &self,
        store: &mut SqliteTaskStore,
        destination: &mut impl ProtectedDestination,
        worker: &str,
        lease_ms: u32,
        inputs_available: impl FnOnce(&CaptureSelection) -> bool,
    ) -> Result<DispatchResult, DispatchError<CommandError>> {
        if store.deployment() != &self.deployment {
            return Err(DispatchError::InvalidIntent(flow_model::Error(
                "PROTECTED_PLAN_DEPLOYMENT_MISMATCH",
            )));
        }
        dispatch_gated(
            store,
            destination,
            Dispatch {
                id: &self.id,
                worker,
                lease_ms,
                request: &self.request.as_request(),
                operation: &self.operation,
                writes: &self.writes,
            },
            inputs_available,
        )
    }
}

#[derive(Debug)]
pub struct Accepted<T> {
    pub value: T,
    pub receipt: Receipt,
}

pub enum RunError<C, P> {
    /// Admission was not confirmed. The body did not run, even if admission committed.
    Claim(C),
    /// The dispatch grant was not confirmed. Neither callback ran.
    Authorization(C),
    /// The body returned, but its outcome could not be prepared. No completion was sent.
    Prepare(P),
    /// The outcome was prepared, but acceptance was not confirmed. The retained envelope
    /// can be compared with a receipt from lookup or replayed verbatim; do not rerun the body.
    Complete { request: Box<Completion>, source: C },
}

impl<C, P> fmt::Debug for RunError<C, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Preparation and driver errors may include private data. Keep typed
        // causes available to callers without including them in routine debug output.
        f.write_str(match self {
            Self::Claim(_) => "RunError::Claim",
            Self::Authorization(_) => "RunError::Authorization",
            Self::Prepare(_) => "RunError::Prepare",
            Self::Complete { .. } => "RunError::Complete",
        })
    }
}

/// Claim, run and accept one ordinary task. `Ok(None)` means no admission; neither
/// callback ran. `worker_incarnation` must come from a committed worker registration.
///
/// The command implementation must return the admission only after commit, and keep
/// no open transaction across callbacks. Every ordinary return succeeds (`false`
/// and `None` are values, not status signals). `prepare` encodes or persists the
/// exact nonsecret outcome bytes for this contract, outside SQL. Only their digest
/// and fenced control metadata go to the store. Do not use a hash as secret redaction.
///
/// This entry does not catch panics, renew claims, or stop a body on expiry. A
/// panic or preparation error leaves the attempt for lease recovery; the store
/// rejects a late completion even if the body returned normally.
pub fn run_ordinary<S: TaskCommands, T, P>(
    store: &mut S,
    invocation: &InvocationId,
    worker_incarnation: &str,
    lease_ms: u32,
    body: impl FnOnce(&Admission) -> T,
    prepare: impl FnOnce(&T) -> Result<Vec<u8>, P>,
) -> Result<Option<Accepted<T>>, RunError<S::Error, P>> {
    let Some(admission) = store
        .claim(invocation, worker_incarnation, lease_ms)
        .map_err(RunError::Claim)?
    else {
        return Ok(None);
    };
    let value = body(&admission);
    finish(store, admission.fence, value, prepare).map(Some)
}

/// Run a planned first attempt, after checking the availability of its exact
/// inputs. The availability callback must be read-only. Neither execution nor
/// outcome preparation runs without fresh reservation and gate acknowledgments.
/// `Ok(None)` does not establish that no attempt or grant exists. Do not retry
/// dispatch after ambiguity, and never fall back to a replacement or ordinary route.
pub fn run_gated_once<S: GatedOnceCommands, T, P>(
    store: &mut S,
    plan: &GatedOncePlan,
    worker_incarnation: &str,
    lease_ms: u32,
    inputs_available: impl FnOnce(&Invocation) -> bool,
    body: impl FnOnce(&Fence) -> T,
    prepare: impl FnOnce(&T) -> Result<Vec<u8>, P>,
) -> Result<Option<Accepted<T>>, RunError<S::Error, P>> {
    if store.deployment() != &plan.deployment {
        return Err(RunError::Claim(Rejection::Stale.into()));
    }
    if !inputs_available(&plan.invocation) {
        return Ok(None);
    }
    let Some(fence) = authorize_first_attempt(store, plan, worker_incarnation, lease_ms)? else {
        return Ok(None);
    };
    let value = body(&fence);
    finish(store, fence, value, prepare).map(Some)
}

/// Shared gate for both trusted first-attempt worker entry points.
pub(crate) fn authorize_first_attempt<S: GatedOnceCommands, P>(
    store: &mut S,
    plan: &GatedOncePlan,
    worker_incarnation: &str,
    lease_ms: u32,
) -> Result<Option<Fence>, RunError<S::Error, P>> {
    if store.deployment() != &plan.deployment {
        return Err(RunError::Claim(Rejection::Stale.into()));
    }
    let Some(fence) = store
        .reserve_gated_once(&plan.invocation.id, worker_incarnation, lease_ms)
        .map_err(RunError::Claim)?
    else {
        return Ok(None);
    };
    if fence.invocation != plan.invocation.id
        || fence.deployment != plan.deployment
        || &fence.deployment != store.deployment()
        || fence.worker_incarnation != worker_incarnation
        || fence.epoch != 1
        || !valid_key(&fence.attempt)
    {
        return Err(RunError::Claim(Rejection::Conflict.into()));
    }
    if !store
        .authorize_gated_dispatch(&fence)
        .map_err(RunError::Authorization)?
    {
        return Ok(None);
    }
    Ok(Some(fence))
}

/// Run one named write-once replacement through the trusted native worker seam.
/// The caller must independently select the exact body and input pins from trusted
/// configuration. An acknowledged reservation alone is not permission to run.
/// `Ok(None)` means neither callback ran, not that no reservation or grant exists.
/// Do not retry dispatch after a missing acknowledgment, panic, or completion error.
pub fn run_once_replacement<S: OnceReplacementCommands, T, P>(
    store: &mut S,
    decision: &OnceRecoveryRequest,
    worker_incarnation: &str,
    lease_ms: u32,
    body: impl FnOnce(&Fence) -> T,
    prepare: impl FnOnce(&T) -> Result<Vec<u8>, P>,
) -> Result<Option<Accepted<T>>, RunError<S::Error, P>> {
    let Some(fence) = store
        .reserve_once_recovery(decision, worker_incarnation, lease_ms)
        .map_err(RunError::Claim)?
    else {
        return Ok(None);
    };
    if fence.invocation != decision.replacement
        || fence.deployment != decision.authority
        || &fence.deployment != store.deployment()
        || fence.worker_incarnation != worker_incarnation
        || fence.epoch != 1
        || !valid_key(&fence.attempt)
        || fence.attempt == decision.original.summary.attempt
    {
        return Err(RunError::Claim(Rejection::Conflict.into()));
    }
    if !store
        .authorize_gated_dispatch(&fence)
        .map_err(RunError::Authorization)?
    {
        return Ok(None);
    }
    let value = body(&fence);
    finish(store, fence, value, prepare).map(Some)
}

pub(crate) fn finish<S: TaskCommands, T, P>(
    store: &mut S,
    fence: Fence,
    value: T,
    prepare: impl FnOnce(&T) -> Result<Vec<u8>, P>,
) -> Result<Accepted<T>, RunError<S::Error, P>> {
    let outcome = prepare(&value).map_err(RunError::Prepare)?;
    accept_prepared(store, prepared_completion(fence, &outcome), value)
}

pub(crate) fn prepared_completion(fence: Fence, outcome: &[u8]) -> Completion {
    Completion {
        commit: ordinary_commit(&fence),
        fence,
        status: OutcomeStatus::Succeeded,
        outcome: blob_digest(outcome),
    }
}

pub(crate) fn accept_prepared<S: TaskCommands, T, P>(
    store: &mut S,
    request: Completion,
    value: T,
) -> Result<Accepted<T>, RunError<S::Error, P>> {
    let receipt = store
        .complete(&request)
        .map_err(|source| RunError::Complete {
            request: Box::new(request),
            source,
        })?;
    Ok(Accepted { value, receipt })
}

// The fence's bounded keys cannot contain NUL. Include the complete fence so that
// even reused keys under a future deployment incarnation cannot reuse a commit ID.
fn ordinary_commit(fence: &Fence) -> String {
    blob_digest(
        format!(
            "rustflow-ordinary-task-v1\0{}\0{}\0{}\0{}\0{}\0{}\0{}\0{}",
            fence.deployment.namespace,
            fence.deployment.incarnation,
            fence.invocation.run,
            fence.invocation.revision,
            fence.invocation.task,
            fence.worker_incarnation,
            fence.attempt,
            fence.epoch,
        )
        .as_bytes(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use flow_model::native_task::{Deployment, LossPolicy, Recovery, Rejection};

    #[derive(Clone, Copy, Debug)]
    enum AckError {
        Rejected,
        Lost,
    }

    impl From<Rejection> for AckError {
        fn from(_: Rejection) -> Self {
            Self::Rejected
        }
    }

    // Script only the command acknowledgements needed for runtime control-flow tests.
    // Durable admission and concurrency are exercised by native_worker_sqlite.rs.
    struct Commands {
        admission: Result<Option<Admission>, AckError>,
        accepted: Option<Receipt>,
    }

    impl TaskCommands for Commands {
        type Error = AckError;

        fn claim(
            &mut self,
            _: &InvocationId,
            _: &str,
            _: u32,
        ) -> Result<Option<Admission>, AckError> {
            self.admission.clone()
        }

        fn complete(&mut self, completion: &Completion) -> Result<Receipt, AckError> {
            assert!(self.accepted.is_none());
            self.accepted = Some(Receipt {
                completion: completion.clone(),
            });
            // The command committed in the script, but its caller did not receive a receipt.
            Err(AckError::Lost)
        }

        fn lookup(&self, commit: &str) -> Result<Option<Receipt>, AckError> {
            Ok(self
                .accepted
                .clone()
                .filter(|r| r.completion.commit == commit))
        }

        fn deployment(&self) -> &Deployment {
            unreachable!()
        }
        fn register_worker(&mut self, _: &str) -> Result<String, AckError> {
            unreachable!()
        }
        fn submit(&mut self, _: &Invocation) -> Result<(), AckError> {
            unreachable!()
        }
        fn ready(
            &self,
            _: Option<&InvocationId>,
            _: u32,
        ) -> Result<flow_model::native_task::ReadyPage, AckError> {
            unreachable!()
        }
        fn expired(&self, _: u32) -> Result<Vec<InvocationId>, AckError> {
            unreachable!()
        }
        fn renew(&mut self, _: &Fence, _: u32) -> Result<i64, AckError> {
            unreachable!()
        }
        fn recover_expired(&mut self, _: &InvocationId) -> Result<Recovery, AckError> {
            unreachable!()
        }
        fn cancel(
            &mut self,
            _: &InvocationId,
        ) -> Result<flow_model::native_task::Cancellation, AckError> {
            unreachable!()
        }
    }

    fn admission() -> Admission {
        let id = InvocationId {
            run: "r".into(),
            revision: "rev".into(),
            task: "t".into(),
        };
        Admission {
            invocation: Invocation {
                id: id.clone(),
                definition: blob_digest(b"definition"),
                inputs: blob_digest(b"inputs"),
                output_contract: blob_digest(b"output"),
                loss_policy: LossPolicy::Hold,
            },
            fence: Fence {
                invocation: id,
                deployment: Deployment {
                    namespace: "ns".into(),
                    incarnation: "d".into(),
                },
                worker_incarnation: "w".into(),
                attempt: "a".into(),
                epoch: 1,
            },
            lease_until_ms: 100,
            predecessors: vec![],
        }
    }

    #[test]
    fn no_dispatch_without_confirmed_admission() {
        let mut store = Commands {
            admission: Ok(None),
            accepted: None,
        };
        let id = admission().invocation.id;
        let never = |_: &Admission| -> bool { panic!("body ran without admission") };
        let prepare = |_: &bool| -> Result<Vec<u8>, ()> { panic!("prepared without a body") };
        assert!(matches!(
            run_ordinary(&mut store, &id, "w", 10, never, prepare),
            Ok(None)
        ));
        store.admission = Err(AckError::Lost);
        assert!(matches!(
            run_ordinary(&mut store, &id, "w", 10, never, prepare),
            Err(RunError::Claim(AckError::Lost))
        ));
        assert!(store.accepted.is_none());
    }

    #[test]
    fn preparation_failure_does_not_submit_completion() {
        let admission = admission();
        let id = admission.invocation.id.clone();
        let mut store = Commands {
            admission: Ok(Some(admission)),
            accepted: None,
        };
        let error = run_ordinary(
            &mut store,
            &id,
            "w",
            10,
            |_| false,
            |_| Err("private-encoder-detail"),
        )
        .unwrap_err();
        assert_eq!(format!("{error:?}"), "RunError::Prepare");
        assert!(matches!(error, RunError::Prepare("private-encoder-detail")));
        assert!(store.accepted.is_none());
    }

    #[test]
    fn completion_error_preserves_exact_reconciliation_envelope() {
        let admission = admission();
        let id = admission.invocation.id.clone();
        let mut store = Commands {
            admission: Ok(Some(admission.clone())),
            accepted: None,
        };
        let Err(RunError::Complete {
            request,
            source: AckError::Lost,
        }) = run_ordinary(
            &mut store,
            &id,
            "w",
            10,
            |actual| {
                assert_eq!(*actual, admission);
                false
            },
            |value| {
                assert!(!value);
                serde_json::to_vec(value)
            },
        )
        else {
            panic!("missing completion envelope")
        };
        assert_eq!(request.status, OutcomeStatus::Succeeded);
        assert_eq!(request.outcome, blob_digest(b"false"));
        assert_eq!(
            store.lookup(&request.commit).unwrap().unwrap().completion,
            *request
        );
    }
}
