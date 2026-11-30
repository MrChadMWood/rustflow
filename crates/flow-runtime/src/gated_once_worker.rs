//! Trusted worker routing for one deployment-owned gated write-once registration.
use crate::native_worker::{
    Accepted, GatedOncePlan, GatedOncePlanning, RunError, accept_prepared, authorize_first_attempt,
    prepared_completion,
};
use flow_model::{
    native_task::{Completion, Deployment, Fence, Invocation, InvocationId},
    protected_admission::WriteSet,
};
use flow_store::native_task::SqliteTaskStore;

/// The registered worker requires a fresh durable producer acknowledgment
/// before it sends native acceptance. A replay returns `false`.
pub trait RegisteredOnceCommands: GatedOncePlanning {
    fn record_once_completion_provenance(
        &mut self,
        completion: &Completion,
    ) -> Result<bool, Self::Error>;
}

impl RegisteredOnceCommands for SqliteTaskStore {
    fn record_once_completion_provenance(
        &mut self,
        completion: &Completion,
    ) -> Result<bool, Self::Error> {
        SqliteTaskStore::record_once_completion_provenance(self, completion)
    }
}

/// Configure this binding together with its registered body, independently of
/// the request or readiness page. The invocation carries the exact definition,
/// input and output contract digests used by the deploying planner.
pub struct GatedOnceBinding<'a> {
    pub deployment: &'a Deployment,
    pub invocation: &'a Invocation,
    pub predecessors: &'a [String],
    pub writes: &'a WriteSet,
    /// From an acknowledged native worker registration.
    pub worker_incarnation: &'a str,
    pub lease_ms: u32,
}

/// Deployment-registered implementation of the expected definition and output
/// contract. This trusted Rust interface does not sandbox the implementation.
pub trait GatedOnceBody {
    type Inputs;
    type Value;
    type Error;

    /// Read-only: resolve and verify the exact immutable inputs against the
    /// invocation's pins. Return their verified bytes or immutable handles,
    /// not mutable locators to reopen in the body. `None` means unavailable.
    fn load_inputs(&mut self, invocation: &Invocation)
    -> Result<Option<Self::Inputs>, Self::Error>;

    fn run(&mut self, fence: &Fence, inputs: Self::Inputs) -> Self::Value;

    /// Produce the exact nonsecret ordinary outcome bytes for the pinned contract.
    fn prepare(&mut self, value: &Self::Value) -> Result<Vec<u8>, Self::Error>;
}

pub enum RegisteredOnceError<C, P> {
    DeploymentMismatch,
    Plan(C),
    Inputs(P),
    /// The body ran and prepared its result. No acceptance was sent. Consult
    /// held provenance separately; do not retry dispatch or infer non-commit.
    ProvenanceUnconfirmed {
        request: Box<Completion>,
        source: Option<C>,
    },
    Run(RunError<C, P>),
}

impl<C, P> std::fmt::Debug for RegisteredOnceError<C, P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DeploymentMismatch => f.write_str("RegisteredOnceError::DeploymentMismatch"),
            Self::Plan(_) => f.write_str("RegisteredOnceError::Plan"),
            Self::Inputs(_) => f.write_str("RegisteredOnceError::Inputs"),
            Self::ProvenanceUnconfirmed { .. } => {
                f.write_str("RegisteredOnceError::ProvenanceUnconfirmed")
            }
            Self::Run(error) => f
                .debug_tuple("RegisteredOnceError::Run")
                .field(error)
                .finish(),
        }
    }
}

pub type RegisteredOnceResult<T, C, P> = Result<Option<Accepted<T>>, RegisteredOnceError<C, P>>;

/// The selector can only match a registered invocation; it cannot supply
/// pins or select an implementation. No miss or error falls back to ordinary
/// execution or replacement. `None` is not proof no admission committed.
/// Do not retry dispatch after an ambiguous response.
pub fn run_registered_once<S: RegisteredOnceCommands, B: GatedOnceBody>(
    store: &mut S,
    binding: &GatedOnceBinding<'_>,
    selector: &InvocationId,
    body: &mut B,
) -> RegisteredOnceResult<B::Value, S::Error, B::Error> {
    if selector != &binding.invocation.id {
        return Ok(None);
    }
    if store.deployment() != binding.deployment {
        return Err(RegisteredOnceError::DeploymentMismatch);
    }
    let Some(plan) = GatedOncePlan::recover(
        store,
        binding.invocation,
        binding.predecessors,
        binding.writes,
    )
    .map_err(RegisteredOnceError::Plan)?
    else {
        return Ok(None);
    };
    let Some(inputs) = body
        .load_inputs(binding.invocation)
        .map_err(RegisteredOnceError::Inputs)?
    else {
        return Ok(None);
    };
    let Some(fence) =
        authorize_first_attempt(store, &plan, binding.worker_incarnation, binding.lease_ms)
            .map_err(RegisteredOnceError::Run)?
    else {
        return Ok(None);
    };
    let value = body.run(&fence, inputs);
    let outcome = body
        .prepare(&value)
        .map_err(|error| RegisteredOnceError::Run(RunError::Prepare(error)))?;
    let request = prepared_completion(fence, &outcome);
    match store.record_once_completion_provenance(&request) {
        Ok(true) => (),
        result => {
            return Err(RegisteredOnceError::ProvenanceUnconfirmed {
                request: Box::new(request),
                source: result.err(),
            });
        }
    }
    accept_prepared(store, request, value)
        .map(Some)
        .map_err(RegisteredOnceError::Run)
}
