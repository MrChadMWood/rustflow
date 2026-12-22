use flow_core::worker_policy::prebound::PlacementDenial;
use flow_model::{
    identity::blob_digest,
    native_task::{
        Admission, Cancellation, Completion, Deployment, Invocation, InvocationId, LossPolicy,
        OutcomeStatus, PredecessorEvidence, RunCancellation, RunCancellationOutcome, TaskCommands,
        valid_key,
    },
    ordinary_object::{AttemptFailure, CodecId, ObjectCodec, ObjectFailure, ObjectPlan},
    preview_submission::{PreviewBudgets, PreviewSubmission, TerminalRule, TerminalRules},
    protected_admission::{StableKey, WriteScope, WriteSet},
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::native_task::local_preview::{
    MAX_ARTIFACT_BYTES, NAMESPACE, NamedRerunBackend, OrdinaryInputBindings, PreviewAssetSelection,
    PreviewEnvironment, PreviewRepair, PreviewRerun, PreviewRerunError, READY_PAGE, ROUTE_TASKS,
    RUN, TaskSnapshot, TaskState, artifact_output_contract, failed_outcome, output_contract,
    preview_artifact, preview_value_artifact, valid_preview_asset_key,
};
use flow_store::native_task::{PreviewOnceScopes, SqliteTaskStore};
use flow_store::{
    native_artifacts::LocalArtifacts, native_task::keyed_children::KeyedChildInspection,
};
use flow_store_postgres::PostgresTasks;
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    io::{self, Read, Write},
    os::fd::AsRawFd,
    path::{Path, PathBuf},
    process::ExitCode,
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant},
};

#[path = "admission.rs"]
#[allow(
    dead_code,
    reason = "private shared composition; no installed selector"
)]
mod admission;
#[path = "approved_runs.rs"]
mod approved_runs;
#[path = "child.rs"]
mod child;
#[cfg(test)]
#[path = "db_host_registration.rs"]
mod db_host_registration;
#[path = "deployment.rs"]
mod deployment;
#[path = "engine.rs"]
mod engine;
// Not wired yet: see the module.
#[cfg_attr(not(test), allow(dead_code))]
#[path = "engine_checkpoint.rs"]
mod engine_checkpoint;
#[cfg(all(target_os = "linux", not(test)))]
#[path = "engine_read.rs"]
pub(crate) mod engine_read;
#[path = "inbox_delivery.rs"]
mod inbox_delivery;
#[path = "keyed.rs"]
mod keyed;
#[path = "lease.rs"]
mod lease;
#[path = "port_origin/mapped.rs"]
pub(crate) mod mapped;
#[path = "mapped_window.rs"]
mod mapped_window;
#[path = "materialize.rs"]
mod materialize;
#[path = "monthly_materialization.rs"]
pub(crate) mod monthly_materialization;
#[path = "named.rs"]
mod named;
#[path = "object_io.rs"]
mod object_io;
use object_io::{ObjectStore, OwnedObjectStore};
#[cfg(feature = "operator-shared-worker")]
#[path = "operator_shared_receipt.rs"]
pub(crate) mod operator_shared_receipt;
#[cfg(feature = "operator-shared-worker")]
#[path = "operator_worker.rs"]
pub(crate) mod operator_worker;
#[path = "ordinary_all.rs"]
pub(super) mod ordinary_all;
#[path = "placement.rs"]
mod placement;
#[path = "plan_invocation.rs"]
mod plan_invocation;
#[cfg(test)]
#[path = "port_origin.rs"]
mod port_origin;
#[cfg(test)]
#[path = "postgres_test_support.rs"]
mod postgres_test_support;
#[path = "provider_attempt.rs"]
#[allow(dead_code, reason = "no installed shared preparation route")]
mod provider_attempt;
#[path = "recovery.rs"]
mod recovery;
#[path = "scalar_postgres.rs"]
mod scalar_postgres;
#[path = "store.rs"]
mod store;

pub(crate) fn connect_catalog_postgres() -> Result<postgres::Client> {
    store::SocketEndpoint::from_env()?.connect(true)
}
#[path = "trigger_launch.rs"]
pub(crate) mod trigger_launch;
#[cfg(test)]
#[path = "typed_config.rs"]
mod typed_config;
#[path = "wire.rs"]
mod wire;
use child::authored_deferral;
use store::{Backend, PreviewStore, SocketEndpoint, initialize_sqlite};
use wire::rules::{Command, Kind, Phase};
use wire::{AttemptReply, Plan, Request, Scalar, Task, WireValue};

#[derive(Debug)]
pub(crate) enum Error {
    Usage,
    /// The plan has more tasks than the configured limit (the value).
    PlanTooLarge(usize),
    /// `RUSTFLOW_MAX_PLAN_TASKS` is not a decimal limit within the ceiling.
    PlanLimitConfig,
    /// A specialized-route plan exceeds that route's task bound.
    RouteTooLarge,
    /// Plan budgets are outside their validated bounds or relations.
    BudgetsInvalid,
    /// Configured budgets on a route that does not apply them.
    BudgetsUnsupported,
    RetainedInspection(flow_model::Error),
    RetainedLaunch(flow_model::Error),
    AllMapping(flow_model::Error),
    Contract,
    /// A plan refused by the admission table: its diagnostics in table order.
    Plan(Vec<wire::rules::Diagnostic>),
    KeyedExpansion(flow_model::Error),
    ResumeMismatch,
    LinkedResumeMismatch,
    RerunMismatch,
    RerunSelection,
    AssetSelection(String),
    RerunUncertain(String),
    RerunMissingSuccess(String),
    RerunLinkedSource,
    RerunOnceOnly(String),
    RepairMismatch,
    RepairContract,
    DatabasePath,
    Postgres,
    PostgresProvision,
    PostgresFirstRun,
    Native,
    CancelNotFound,
    CancelExclusionReleased,
    CancelUnknown,
    Child,
    LeaseLost,
    /// One renewal exchange did not finish within the plan's exchange budget.
    ExchangeBudget,
    /// The task process did not finish within the plan's task budget.
    TaskBudget,
    LeaseRenewalStale,
    CompletionStale,
    CompletionUnknown,
    Output,
    Artifact,
    /// A configured S3 object store refused with this exact code.
    ObjectStore(&'static str),
    /// The configured object store is outside this command's route.
    ObjectStoreUnsupported,
    #[cfg(any(test, feature = "operator-shared-worker"))]
    RetainedDecoder,
    Materialization,
    MaterializationStaging,
    PlacementConfig,
    PlacementRoutes(String),
    PlacementDomainCoverage(String),
    PlacementConflict,
    DomainConflict,
    PlacementImpossible(String),
    PlacementOffline(String),
    PlacementRetentionUnsupported,
    PlacementDenied(PlacementDenial),
    PlacementUnsupported,
    PlacementNotConfigured,
    PlacementInvocationMissing,
    PlacementAttemptMissing,
    PlacementRegistrationStale,
    Recovery,
    InboxConfig,
    InboxUnconfirmed,
    /// A definite ordered-declaration refusal decided before any write.
    OrderRefused(flow_core::capture_order::OrderRefusal),
    /// Another definite PostgreSQL ordered declaration or reservation
    /// refusal (read-only, or rolled back before any dispatch grant).
    OrderedDeclarationRefused,
    /// A selected landing is already consumed by another invocation of this
    /// inbox consumer; read from immutable accepted consumption.
    MemberConsumed,
    /// Another attempt already owns this exact capture request and has not
    /// been accepted (its retained status); this command claimed and read
    /// nothing.
    HandoffClaimed(&'static str),
    CaptureConfig,
    CaptureSnapshot,
    NotApproved,
    ApprovalConflict,
    /// An execution-engine command failed; the message starts with its code.
    Engine(String),
}

impl Error {
    /// Definite ordered refusals use their flow-model command category;
    /// every other local preview failure keeps the usage/refusal status 2.
    fn exit_code(&self) -> u8 {
        let code = match self {
            Self::OrderRefused(refusal) => refusal.code(),
            Self::OrderedDeclarationRefused => "ORDERED_DECLARATION_REFUSED",
            Self::MemberConsumed => "INBOX_MEMBER_ALREADY_CONSUMED",
            Self::HandoffClaimed(_) => "HANDOFF_ALREADY_CLAIMED",
            _ => return 2,
        };
        flow_model::command::category(flow_model::Error(code)).1
    }

    fn message(&self) -> std::borrow::Cow<'static, str> {
        match self {
            Self::Usage => {
                "usage: flow-local {run,resume,resume-linked} (--db PATH | --postgres) --python ABSOLUTE_PATH --workers {1,2} | flow-local run --retained NAME | flow-local rerun --from-db PATH --task TASK... (--db PATH | --dry-run) --python ABSOLUTE_PATH --workers {1,2} | flow-local rerun-postgres --task TASK... (--target-database NAME | --dry-run) --python ABSOLUTE_PATH --workers {1,2} | flow-local inspect (--db PATH | --postgres | --retained NAME) | flow-local discover-placement (TASK | --worker WORKER_INCARNATION) (--db PATH | --postgres) | flow-local inspect-placement RUN REVISION TASK WORKER_INCARNATION (--db PATH | --postgres) | flow-local cancel TASK (--db PATH | --postgres) | flow-local artifact-restore TASK FILE (--db PATH | --postgres) --artifact-root ABSOLUTE_PATH [--slot SLOT]"
            }
            Self::Engine(message) => return message.clone().into(),
            Self::RetainedInspection(error) | Self::RetainedLaunch(error) | Self::AllMapping(error) => {
                return error.to_string().into();
            }
            Self::Contract => "invalid version-1 DAG request",
            Self::Plan(diagnostics) => {
                let Some(first) = diagnostics.first() else {
                    return "invalid version-1 DAG request".into();
                };
                return match diagnostics.len() - 1 {
                    0 => first.line(),
                    more => format!("{} (+{more} more; see flow-local plan check --json)", first.line()),
                }
                .into();
            }
            Self::PlanTooLarge(limit) => return format!("PLAN_TOO_LARGE: the plan has more than {limit} tasks, the configured limit; set RUSTFLOW_MAX_PLAN_TASKS (at most {}) or split the plan; nothing was written", flow_model::preview_submission::MAX_PLAN_TASKS).into(),
            Self::PlanLimitConfig => return format!("PLAN_LIMIT_INVALID: RUSTFLOW_MAX_PLAN_TASKS must be a decimal integer from 1 to {}; nothing was written", flow_model::preview_submission::MAX_PLAN_TASKS).into(),
            Self::RouteTooLarge => return format!("PLAN_TOO_LARGE_FOR_ROUTE: placement, named returns, deferral, once-only, keyed, mapped, materialization, repair, asset and retry-safe plans support at most {ROUTE_TASKS} tasks; nothing was written").into(),
            Self::BudgetsInvalid => "BUDGETS_INVALID: task_ms must be 1000 to 86400000, exchange_ms 1000 to 60000, and staging_ms 10 to six exchanges (milliseconds); nothing was written",
            Self::BudgetsUnsupported => "BUDGETS_UNSUPPORTED: configured budgets apply to unconfigured run and resume on SQLite or dedicated PostgreSQL without placement, deferral, named returns or materialization; nothing was written",
            Self::KeyedExpansion(error) => return format!("keyed child expansion refused: {error}").into(),
            #[cfg(any(test, feature = "operator-shared-worker"))]
            Self::RetainedDecoder => "retained decoder compatibility not verified",
            Self::ResumeMismatch => "resume plan does not match the retained DAG",
            Self::NotApproved => "run has no current approval for this exact plan; no attempt was created",
            Self::ApprovalConflict => "plan does not match the retained run, its approval, or the approved-run database",
            Self::LinkedResumeMismatch => "linked resume requires the retained target and exact original and pinned repair source",
            Self::RerunMismatch => "rerun source does not match the retained DAG",
            Self::RerunSelection => "rerun requires distinct named tasks in the original DAG",
            Self::AssetSelection(key) => return format!("no declared producer for asset {key}").into(),
            Self::RerunOnceOnly(task) => return format!("selected task {task} declares a once-only scope; its retained admission forbids another execution, so resolve it on the original database with flow recovery").into(),
            Self::RerunUncertain(task) => return format!("selected task {task} has no accepted outcome or permanent failure barrier").into(),
            Self::RerunMissingSuccess(task) => return format!("omitted prerequisite {task} lacks exact retained success").into(),
            Self::RerunLinkedSource => "a linked rerun cannot be the source of another rerun",
            Self::RepairMismatch => "repair requires distinct explicitly selected tasks and changes confined to exactly those bodies",
            Self::RepairContract => "repair changes a task declaration or input/output contract; retained results are reused only for changes confined to exactly those bodies, so run the changed source as a new run",
            Self::DatabasePath => "run requires a fresh private database path",
            Self::Postgres => "local PostgreSQL configuration, connection or native store failed",
            Self::PostgresProvision => "PostgreSQL provisioning not confirmed; check recovery-status for the selected database",
            Self::PostgresFirstRun => "preprovisioned PostgreSQL admission not confirmed; check the exact incarnation and inspect before attempting normal resume",
            Self::Native => "native task coordination or inspection failed",
            Self::CancelNotFound => "no matching task in the existing local preview",
            Self::CancelExclusionReleased => {
                "task exclusion has already been released; cancellation not acknowledged"
            }
            Self::CancelUnknown => {
                "could not confirm local preview cancellation; inspect the retained task state"
            }
            Self::Child => "local worker exchange did not complete safely",
            Self::LeaseLost => "local worker authority could not be confirmed; inspect the retained task state",
            Self::ExchangeBudget => "EXCHANGE_BUDGET_EXCEEDED: a lease renewal did not finish within the plan's exchange budget, so local worker authority could not be confirmed; the task process was stopped and the attempt stays held until recovery; inspect the retained task state",
            Self::TaskBudget => "TASK_BUDGET_EXCEEDED: a task process ran past the plan's task budget and its process group was killed; the attempt stays held until recovery because its effects may have begun; inspect the retained task state",
            Self::LeaseRenewalStale => "local worker renewal refused by the native fence",
            Self::CompletionStale => "local worker completion refused by the native fence",
            Self::CompletionUnknown => "local worker completion not confirmed; inspect the retained task state before proceeding",
            Self::Output => "could not write local report",
            Self::Artifact => "local artifacts require an exact artifact-enabled plan and verified bytes in a trusted root",
            Self::ObjectStore(code) => return format!("{code}: configured object store refused; no attempt was accepted (check the store configuration, versioning, reachability and the exact retained object version)").into(),
            Self::ObjectStoreUnsupported => "--object-store supports PostgreSQL run and resume of a managed-object graph (unconfigured built-in JSON, or configured placement with built-in JSON, trusted pickle or a pinned custom codec); it excludes owned domains, named outputs, byte artifacts, preprovisioned first runs, max-attempts, linked execution, restore and passive copy",
            Self::Materialization => "materialization could not be confirmed; inspect the exact asset and do not assume the task did not run",
            Self::MaterializationStaging => "materialization output staging failed in the local artifact store",
            Self::PlacementConfig => "invalid placement configuration",
            Self::PlacementRoutes(detail) => return format!("invalid placement configuration: {detail}").into(),
            Self::PlacementDomainCoverage(detail) => return format!("impossible configuration: {detail}").into(),
            Self::PlacementConflict => "could not confirm placement activation; inspect the current revision and check the exact source and capability requirements",
            Self::DomainConflict => "placement domain operation not confirmed; inspect the current domain, token and eligible workers",
            Self::PlacementImpossible(task) => return format!("impossible configuration: no compatible profile for {task}").into(),
            Self::PlacementOffline(task) => return format!("offline capacity: no online compatible profile for {task}").into(),
            Self::PlacementRetentionUnsupported => "retain_offline requires a fresh configured scalar or supported local object run, or an exact configured resume of non-owned scalar work (SQLite or dedicated local PostgreSQL) or stock named JSON (SQLite only); checkpoints and assets are unsupported",
            Self::PlacementDenied(_) => "native claim denied by configured placement",
            Self::PlacementUnsupported => "configured placement supports scalar/control tasks, managed objects (built-in JSON, trusted pickle or a pinned custom codec) and stock named JSON on local SQLite or dedicated-socket PostgreSQL, and fresh all-required materialization of one standalone producer; owned domains require dedicated-socket PostgreSQL scalar or managed-object graphs",
            Self::PlacementNotConfigured => "no installed placement policy",
            Self::PlacementInvocationMissing => "no matching retained invocation",
            Self::PlacementAttemptMissing => "no matching configured attempt for this worker",
            Self::PlacementRegistrationStale => "worker registration or deployment is stale or absent",
            Self::Recovery => "local recovery could not be confirmed; check recovery-status, the expected incarnation, and any retained artifact bytes before retrying",
            Self::InboxConfig => "invalid or mismatched private inbox delivery configuration",
            Self::InboxUnconfirmed => "inbox delivery not confirmed; resolve the exact retained plan, do not repeat",
            Self::OrderRefused(refusal) => {
                use flow_core::capture_order::OrderRefusal;
                let reason = match refusal {
                    OrderRefusal::ScopeAlreadyInitial => "the bound scope already has another initial batch; name the exact accepted predecessor",
                    OrderRefusal::PredecessorMissing => "the named prior is not this batch's immediate predecessor in the bound scope",
                    OrderRefusal::BatchOutOfOrder => "the named prior does not precede this batch in source order",
                    OrderRefusal::ContractMismatch => "the request's strict or grouped contract differs from the bound scope's contract",
                    OrderRefusal::SelectionMismatch => "the named landings are not the adjacent nonempty landings in source order up to the cut (for example, a group that skips a landing)",
                };
                return format!("{}: ordered delivery refused before any write; nothing was declared, reserved or delivered: {reason}", refusal.code()).into();
            }
            Self::OrderedDeclarationRefused => "ORDERED_DECLARATION_REFUSED: ordered delivery refused before any dispatch; nothing was reserved or delivered: the native store refused the declaration or claim, for example pins other than the target's bound order or retained declaration (its previous accepted nonempty batch, empty origin, predicate or placement binding) or an unregistered worker",
            Self::MemberConsumed => "INBOX_MEMBER_ALREADY_CONSUMED: inbox delivery refused before any write; nothing was declared, reserved or delivered: a group member is already consumed by another delivery to this target",
            Self::HandoffClaimed(status) => return format!("HANDOFF_ALREADY_CLAIMED: another attempt already owns this request and it is {status}; this command claimed nothing and read no source; repeat the handoff later to read its original receipt").into(),
            Self::CaptureConfig => "invalid local capture workspace or pins; capture init requires a fresh directory",
            Self::CaptureSnapshot => "invalid or mismatched orders snapshot, digest, or sequence window",
        }.into()
    }
}

impl From<PreviewRerunError> for Error {
    fn from(error: PreviewRerunError) -> Self {
        match error {
            PreviewRerunError::Native(error) => error.into(),
            PreviewRerunError::Mismatch => Self::RerunMismatch,
            PreviewRerunError::InvalidSelection => Self::RerunSelection,
            PreviewRerunError::Uncertain(task) if wire::identifier(&task) => {
                Self::RerunUncertain(task)
            }
            PreviewRerunError::MissingSuccess(task) if wire::identifier(&task) => {
                Self::RerunMissingSuccess(task)
            }
            PreviewRerunError::LinkedSource => Self::RerunLinkedSource,
            PreviewRerunError::OnceOnly(task) if wire::identifier(&task) => {
                Self::RerunOnceOnly(task)
            }
            _ => Self::Native,
        }
    }
}

type Result<T> = std::result::Result<T, Error>;

enum Args {
    RestoreArtifact {
        target: RestoreTarget,
        file: PathBuf,
        backend: Backend,
        root: PathBuf,
    },
    Rerun {
        from_db: PathBuf,
        db: Option<PathBuf>,
        selected: Vec<String>,
        assets: Vec<String>,
        include_downstream: bool,
        include_upstream: bool,
        repair_tasks: Vec<String>,
        artifact_root: Option<PathBuf>,
        python: PathBuf,
        workers: usize,
        stop_after_attempt: bool,
    },
    PostgresRerun {
        target_database: Option<String>,
        selected: Vec<String>,
        assets: Vec<String>,
        include_downstream: bool,
        include_upstream: bool,
        repair_tasks: Vec<String>,
        artifact_root: Option<PathBuf>,
        python: PathBuf,
        workers: usize,
        stop_after_attempt: bool,
    },
    Execute {
        mode: Mode,
        backend: Backend,
        artifact_root: Option<PathBuf>,
        /// Owner-private configuration of a versioned S3 object store.
        object_store: Option<PathBuf>,
        python: PathBuf,
        workers: usize,
        stop_after_attempt: bool,
        environment: Option<PreviewEnvironment>,
        expected_incarnation: Option<String>,
    },
    Inspect {
        backend: Backend,
    },
    InspectAttempts {
        backend: Backend,
    },
    InspectPlacement {
        backend: Backend,
        invocation: InvocationId,
        worker: String,
        epoch: Option<i64>,
    },
    DiscoverPlacement {
        backend: Backend,
        selector: DiscoverySelector,
    },
    PlacementDomain(placement::domain_operator::Command),
    InspectRetained {
        name: String,
    },
    RunRetained {
        name: String,
    },
    InspectEnvironment {
        db: PathBuf,
    },
    Cancel {
        backend: Backend,
        task: String,
    },
    CancelRun {
        backend: Backend,
    },
}

enum RestoreTarget {
    Task { task: String, slot: Option<String> },
    Materialization(String),
}

/// Retained placement discovery in either direction: the workers for one
/// task, or the tasks for one registered worker incarnation.
enum DiscoverySelector {
    Task(String),
    Worker(String),
}

#[derive(Clone, Copy)]
enum Mode {
    Run,
    Resume,
    LinkedResume,
}

impl Args {
    fn parse(args: impl Iterator<Item = OsString>) -> Result<Self> {
        let mut args = args.peekable();
        let mut placement = None;
        let mut placement_epoch = None;
        let mut discover_placement = None;
        let mut cancel_run = false;
        let mut inspect_attempts = false;
        let (mode, task) = match args.next().as_deref().and_then(|arg| arg.to_str()) {
            Some("run") => {
                if args.peek().is_some_and(|flag| flag == "--retained") {
                    args.next();
                    let name = args
                        .next()
                        .and_then(|name| name.into_string().ok())
                        .ok_or(Error::Usage)?;
                    if args.next().is_some() {
                        return Err(Error::Usage);
                    }
                    return Ok(Self::RunRetained { name });
                }
                (Some(Mode::Run), None)
            }
            Some("resume") => (Some(Mode::Resume), None),
            Some("resume-linked") => (Some(Mode::LinkedResume), None),
            Some("artifact-restore") => return Self::parse_artifact_restore(args, false),
            Some("artifact-restore-materialization") => {
                return Self::parse_artifact_restore(args, true);
            }
            Some("rerun") => return Self::parse_rerun(args, false),
            Some("rerun-postgres") => return Self::parse_rerun(args, true),
            Some("inspect") => {
                if args.peek().is_some_and(|flag| flag == "--retained") {
                    args.next();
                    let name = args
                        .next()
                        .and_then(|name| name.into_string().ok())
                        .ok_or(Error::Usage)?;
                    if args.next().is_some() {
                        return Err(Error::Usage);
                    }
                    return Ok(Self::InspectRetained { name });
                }
                (None, None)
            }
            Some("inspect-placement") => {
                let mut key = || {
                    args.next()
                        .and_then(|value| value.into_string().ok())
                        .filter(|value| valid_key(value))
                        .ok_or(Error::Usage)
                };
                let invocation = InvocationId {
                    run: key()?,
                    revision: key()?,
                    task: key()?,
                };
                placement = Some((invocation, key()?));
                (None, None)
            }
            Some("discover-placement") => {
                let mut key = || {
                    args.next()
                        .and_then(|value| value.into_string().ok())
                        .filter(|key| valid_key(key))
                        .ok_or(Error::Usage)
                };
                let first = key()?;
                discover_placement = Some(if first == "--worker" {
                    DiscoverySelector::Worker(key()?)
                } else {
                    DiscoverySelector::Task(first)
                });
                (None, None)
            }
            Some("placement-domain") => {
                return placement::domain_operator::Command::parse(args).map(Self::PlacementDomain);
            }
            Some("inspect-environment") => {
                if args.next().as_deref() != Some(std::ffi::OsStr::new("--db")) {
                    return Err(Error::Usage);
                }
                let db = args
                    .next()
                    .filter(|p| !p.is_empty() && p != "--postgres")
                    .ok_or(Error::Usage)?
                    .into();
                if args.next().is_some() {
                    return Err(Error::Usage);
                }
                return Ok(Self::InspectEnvironment { db });
            }
            Some("cancel") => {
                let task = args
                    .next()
                    .and_then(|name| name.into_string().ok())
                    .filter(|name| wire::identifier(name))
                    .ok_or(Error::Usage)?;
                (None, Some(task))
            }
            Some("cancel-run") => {
                cancel_run = true;
                (None, None)
            }
            Some("inspect-attempts") => {
                inspect_attempts = true;
                (None, None)
            }
            _ => return Err(Error::Usage),
        };
        let (mut backend, mut python, mut workers, mut artifact_root) = (None, None, None, None);
        let mut object_store = None;
        let mut environment = None;
        let mut expected_incarnation = None;
        let mut stop_after_attempt = false;
        while let Some(flag) = args.next() {
            let mut value = || {
                args.next()
                    .filter(|value| !value.is_empty())
                    .ok_or(Error::Usage)
            };
            match flag.to_str() {
                Some("--expect-incarnation")
                    if matches!(mode, Some(Mode::Run | Mode::Resume))
                        && expected_incarnation.is_none() =>
                {
                    expected_incarnation = Some(
                        value()?
                            .into_string()
                            .ok()
                            .filter(|id| valid_key(id))
                            .ok_or(Error::Usage)?,
                    );
                }
                Some("--environment-json")
                    if matches!(mode, Some(Mode::Run)) && environment.is_none() =>
                {
                    let raw = value()?;
                    environment = Some(
                        PreviewEnvironment::parse(raw.to_str().ok_or(Error::Usage)?)
                            .map_err(|_| Error::Usage)?,
                    );
                }
                Some("--artifact-root") if mode.is_some() && artifact_root.is_none() => {
                    artifact_root = Some(absolute_path(value()?)?);
                }
                Some("--object-store")
                    if matches!(mode, Some(Mode::Run | Mode::Resume)) && object_store.is_none() =>
                {
                    object_store = Some(absolute_path(value()?)?);
                }
                Some("--max-attempts")
                    if matches!(mode, Some(Mode::Run | Mode::Resume | Mode::LinkedResume))
                        && !stop_after_attempt =>
                {
                    if value()? != "1" {
                        return Err(Error::Usage);
                    }
                    stop_after_attempt = true;
                }
                Some("--db") if backend.is_none() => {
                    let path = value()?;
                    if path == "--postgres"
                        || ((mode.is_none() && task.is_none() || matches!(mode, Some(Mode::Run)))
                            && path == "--retained")
                    {
                        return Err(Error::Usage);
                    }
                    backend = Some(Backend::Sqlite(PathBuf::from(path)));
                }
                Some("--postgres") if backend.is_none() => {
                    backend = Some(Backend::Postgres);
                }
                Some("--attempt-epoch") if placement.is_some() && placement_epoch.is_none() => {
                    placement_epoch = Some(
                        value()?
                            .to_str()
                            .and_then(|epoch| epoch.parse::<i64>().ok())
                            .filter(|epoch| *epoch > 0)
                            .ok_or(Error::Usage)?,
                    );
                }
                Some("--python") if mode.is_some() && python.is_none() => {
                    let path = PathBuf::from(value()?);
                    if !path.is_absolute() || !path.is_file() {
                        return Err(Error::Usage);
                    }
                    python = Some(path);
                }
                Some("--workers") if mode.is_some() && workers.is_none() => match value()?.to_str()
                {
                    Some("1") => workers = Some(1),
                    Some("2") => workers = Some(2),
                    _ => return Err(Error::Usage),
                },
                _ => return Err(Error::Usage),
            }
        }
        let backend = backend.ok_or(Error::Usage)?;
        if environment.is_some() && !matches!(backend, Backend::Sqlite(_)) {
            return Err(Error::Usage);
        }
        if expected_incarnation.is_some()
            && !(artifact_root.is_some()
                && (matches!((&backend, mode), (Backend::Sqlite(_), Some(Mode::Resume)))
                    || (matches!((&backend, mode), (Backend::Postgres, Some(Mode::Run)))
                        && !stop_after_attempt)))
        {
            return Err(Error::Usage);
        }
        if let Some(mode) = mode {
            if object_store.is_some()
                && (artifact_root.is_some() || !matches!(backend, Backend::Postgres))
            {
                return Err(Error::Usage);
            }
            Ok(Self::Execute {
                mode,
                backend,
                artifact_root,
                object_store,
                python: python.ok_or(Error::Usage)?,
                workers: workers.ok_or(Error::Usage)?,
                stop_after_attempt,
                environment,
                expected_incarnation,
            })
        } else if let Some(task) = task {
            Ok(Self::Cancel { backend, task })
        } else if let Some((invocation, worker)) = placement {
            Ok(Self::InspectPlacement {
                backend,
                invocation,
                worker,
                epoch: placement_epoch,
            })
        } else if let Some(selector) = discover_placement {
            Ok(Self::DiscoverPlacement { backend, selector })
        } else if cancel_run {
            Ok(Self::CancelRun { backend })
        } else if inspect_attempts {
            Ok(Self::InspectAttempts { backend })
        } else {
            Ok(Self::Inspect { backend })
        }
    }

    fn parse_artifact_restore(
        mut args: impl Iterator<Item = OsString>,
        materialization: bool,
    ) -> Result<Self> {
        let key = args
            .next()
            .and_then(|value| value.into_string().ok())
            .filter(|name| {
                if materialization {
                    valid_preview_asset_key(name)
                } else {
                    wire::identifier(name)
                }
            })
            .ok_or(Error::Usage)?;
        let file = args
            .next()
            .filter(|value| !value.is_empty())
            .ok_or(Error::Usage)?
            .into();
        let (mut backend, mut root, mut slot) = (None, None, None);
        while let Some(flag) = args.next() {
            let mut value = || {
                args.next()
                    .filter(|value| !value.is_empty())
                    .ok_or(Error::Usage)
            };
            match flag.to_str() {
                Some("--db") if backend.is_none() => {
                    let path = value()?;
                    if path == "--postgres" {
                        return Err(Error::Usage);
                    }
                    backend = Some(Backend::Sqlite(path.into()));
                }
                Some("--postgres") if backend.is_none() => backend = Some(Backend::Postgres),
                Some("--artifact-root") if root.is_none() => root = Some(absolute_path(value()?)?),
                Some("--slot") if !materialization && slot.is_none() => {
                    slot = Some(
                        value()?
                            .into_string()
                            .ok()
                            .filter(|name| name != "result" && wire::identifier(name))
                            .ok_or(Error::Usage)?,
                    );
                }
                _ => return Err(Error::Usage),
            }
        }
        Ok(Self::RestoreArtifact {
            target: if materialization {
                RestoreTarget::Materialization(key)
            } else {
                RestoreTarget::Task { task: key, slot }
            },
            file,
            backend: backend.ok_or(Error::Usage)?,
            root: root.ok_or(Error::Usage)?,
        })
    }

    fn parse_rerun(mut args: impl Iterator<Item = OsString>, postgres: bool) -> Result<Self> {
        let (mut from_db, mut db, mut python, mut workers) = (None, None, None, None);
        let mut target_database = None;
        let mut dry = false;
        let (mut include_downstream, mut include_upstream) = (false, false);
        let mut names = BTreeSet::new();
        let mut assets = BTreeSet::new();
        let mut selected = Vec::new();
        let mut repair_tasks = BTreeSet::new();
        let mut artifact_root = None;
        let mut stop_after_attempt = false;
        while let Some(flag) = args.next() {
            let mut value = || args.next().filter(|v| !v.is_empty()).ok_or(Error::Usage);
            match flag.to_str() {
                Some("--max-attempts") if !stop_after_attempt && value()? == "1" => {
                    stop_after_attempt = true;
                }
                Some("--artifact-root") if artifact_root.is_none() => {
                    artifact_root = Some(absolute_path(value()?)?);
                }
                Some("--from-db") if !postgres && from_db.is_none() => {
                    from_db = Some(PathBuf::from(value()?))
                }
                Some("--db") if !postgres && db.is_none() && !dry => {
                    db = Some(PathBuf::from(value()?))
                }
                Some("--target-database") if postgres && target_database.is_none() && !dry => {
                    let name = value()?.into_string().map_err(|_| Error::Usage)?;
                    if name.len() > 63 || !wire::identifier(&name) {
                        return Err(Error::Usage);
                    }
                    target_database = Some(name);
                }
                Some("--dry-run") if db.is_none() && target_database.is_none() && !dry => {
                    dry = true
                }
                Some("--include-downstream") if !include_downstream => include_downstream = true,
                Some("--include-upstream") if !include_upstream => include_upstream = true,
                Some("--repair-task") if repair_tasks.len() < ROUTE_TASKS as usize => {
                    let task = value()?.into_string().map_err(|_| Error::RepairMismatch)?;
                    if !wire::identifier(&task) || !repair_tasks.insert(task) {
                        return Err(Error::RepairMismatch);
                    }
                }
                Some("--python") if python.is_none() => {
                    let path = PathBuf::from(value()?);
                    if !path.is_absolute() || !path.is_file() {
                        return Err(Error::Usage);
                    }
                    python = Some(path);
                }
                Some("--workers") if workers.is_none() => match value()?.to_str() {
                    Some("1") => workers = Some(1),
                    Some("2") => workers = Some(2),
                    _ => return Err(Error::Usage),
                },
                Some("--task") if selected.len() < ROUTE_TASKS as usize => {
                    let name = value()?.into_string().map_err(|_| Error::Usage)?;
                    if !wire::identifier(&name) || !names.insert(name.clone()) {
                        return Err(Error::RerunSelection);
                    }
                    selected.push(name);
                }
                Some("--asset") if assets.len() < 64 => {
                    let key = value()?.into_string().map_err(|_| Error::Usage)?;
                    if !valid_preview_asset_key(&key) || !assets.insert(key) {
                        return Err(Error::Usage);
                    }
                }
                _ => return Err(Error::Usage),
            }
        }
        if (db.is_none() && target_database.is_none() && !dry)
            || (selected.is_empty() && assets.is_empty())
        {
            return Err(Error::Usage);
        }
        if !repair_tasks.is_subset(&names) {
            return Err(Error::RepairMismatch);
        }
        let repair_tasks = repair_tasks.into_iter().collect();
        let assets = assets.into_iter().collect();
        if postgres {
            return Ok(Self::PostgresRerun {
                target_database,
                selected,
                assets,
                include_downstream,
                include_upstream,
                repair_tasks,
                artifact_root,
                python: python.ok_or(Error::Usage)?,
                workers: workers.ok_or(Error::Usage)?,
                stop_after_attempt,
            });
        }
        Ok(Self::Rerun {
            from_db: from_db.ok_or(Error::Usage)?,
            db,
            selected,
            assets,
            include_downstream,
            include_upstream,
            repair_tasks,
            artifact_root,
            python: python.ok_or(Error::Usage)?,
            workers: workers.ok_or(Error::Usage)?,
            stop_after_attempt,
        })
    }
}

/// `flow-local plan rules --tsv` prints the refusal ledger;
/// `flow-local plan check --json [--yaml] [--config] COMMAND ARGS...` reads
/// the plan frame of an execution command from stdin and reports every
/// admission-table diagnostic for that exact request without opening any
/// store. Exit 0 when admitted, 1 with diagnostics.
fn plan_command(mut args: impl Iterator<Item = OsString>) -> Result<u8> {
    match args.next().as_deref().and_then(std::ffi::OsStr::to_str) {
        Some("rules") => {
            if args.next().as_deref() != Some(std::ffi::OsStr::new("--tsv")) {
                return Err(Error::Usage);
            }
            // `--all` adds the rows that now guard only the frozen old routes.
            let all = match args.next() {
                None => false,
                Some(flag) if flag == "--all" && args.next().is_none() => true,
                Some(_) => return Err(Error::Usage),
            };
            let mut output = io::stdout().lock();
            output
                .write_all(wire::rules::ledger_with(all).as_bytes())
                .and_then(|()| output.flush())
                .map_err(|_| Error::Output)?;
            return Ok(0);
        }
        Some("check") => {}
        Some("route") => {
            if args.next().as_deref() != Some(std::ffi::OsStr::new("--json")) {
                return Err(Error::Usage);
            }
            return engine::route_command(args, io::stdin().lock());
        }
        _ => return Err(Error::Usage),
    }
    if args.next().as_deref() != Some(std::ffi::OsStr::new("--json")) {
        return Err(Error::Usage);
    }
    let diagnostics = plan_check(args, io::stdin().lock())?;
    let admitted = diagnostics.is_empty();
    write_response(&serde_json::json!({
        "version": 1,
        "ok": admitted,
        "diagnostics": diagnostics,
    }))?;
    Ok(if admitted { 0 } else { 1 })
}

/// `flow-local plan check --json [--yaml] [--config] ARGS`: every admission
/// table diagnostic for one execution command line and its plan frame.
pub(crate) fn plan_check(
    args: impl Iterator<Item = OsString>,
    stdin: impl Read,
) -> Result<Vec<wire::rules::Diagnostic>> {
    let mut args = args.peekable();
    let (mut yaml, mut config) = (false, false);
    loop {
        match args.peek().and_then(|arg| arg.to_str()) {
            Some("--yaml") if !yaml => yaml = true,
            Some("--config") if !config => config = true,
            _ => break,
        }
        args.next();
    }
    let args: Vec<OsString> = args.collect();
    let mut request = check_request(args.into_iter())?;
    request.yaml = yaml;
    request.config = config;
    // Every run/resume of a plan without legacy facets goes to the engine;
    // `--expect-incarnation` is read only by an old route (the engine refuses
    // it as usage), so such a request keeps the old routes' rows.
    let routes =
        matches!(request.command, Command::Run | Command::Resume) && !request.expected_incarnation;
    let postgres = request.postgres;
    let mut structure = Vec::new();
    let mut found = Plan::check_request(
        stdin,
        &request,
        |plan| {
            plan.monthly_window
                .as_ref()
                .and_then(|window| window.validate(plan).ok())
                .map(|sink| sink.is_some())
        },
        |plan| {
            let engine = routes && engine::legacy_facets(plan, postgres).is_empty();
            // Structural columns are checked as the engine will check them
            // at submission, before any store is opened.
            if engine && plan.has_structure() {
                structure = engine::structure_refusals(plan)
                    .into_iter()
                    .map(|refusal| wire::rules::structure(refusal, plan))
                    .collect();
            }
            engine
        },
    );
    found.extend(structure);
    Ok(found)
}

/// The facts of one execution command line that the admission table reads.
/// Unlike `Args::parse` it does not refuse flag combinations: those are
/// table rows reported as diagnostics.
fn check_request(mut args: impl Iterator<Item = OsString>) -> Result<wire::rules::Request> {
    let command = match args.next().as_deref().and_then(std::ffi::OsStr::to_str) {
        Some("run") => Command::Run,
        Some("resume") => Command::Resume,
        Some("resume-linked") => Command::ResumeLinked,
        Some("rerun") => Command::Rerun,
        Some("rerun-postgres") => Command::RerunPostgres,
        _ => return Err(Error::Usage),
    };
    let mut request = wire::rules::Request {
        command,
        postgres: command == Command::RerunPostgres,
        artifact_root: false,
        object_store: false,
        workers: 1,
        max_attempts: false,
        expected_incarnation: false,
        environment: false,
        yaml: false,
        config: false,
        asset_seeds: false,
        repair_tasks: 0,
    };
    while let Some(flag) = args.next() {
        let flag = flag.into_string().map_err(|_| Error::Usage)?;
        match flag.as_str() {
            "--postgres" => request.postgres = true,
            "--include-downstream" | "--include-upstream" | "--dry-run" | "--trust-codecs" => {}
            "--db"
            | "--from-db"
            | "--python"
            | "--target-database"
            | "--task"
            | "--asset"
            | "--repair-task"
            | "--artifact-root"
            | "--object-store"
            | "--environment-json"
            | "--expect-incarnation"
            | "--workers"
            | "--slots"
            | "--run"
            | "--max-attempts" => {
                let value = args.next().ok_or(Error::Usage)?;
                match flag.as_str() {
                    "--asset" => request.asset_seeds = true,
                    "--repair-task" => request.repair_tasks += 1,
                    "--artifact-root" => request.artifact_root = true,
                    "--object-store" => request.object_store = true,
                    "--environment-json" => request.environment = true,
                    "--expect-incarnation" => request.expected_incarnation = true,
                    "--max-attempts" => request.max_attempts = true,
                    "--workers" => {
                        request.workers = value
                            .to_str()
                            .and_then(|workers| workers.parse().ok())
                            .ok_or(Error::Usage)?;
                    }
                    _ => {}
                }
            }
            _ => return Err(Error::Usage),
        }
    }
    Ok(request)
}

/// The table request of an ordinary run or resume command.
#[allow(clippy::too_many_arguments, clippy::fn_params_excessive_bools)]
fn execute_request(
    mode: Mode,
    backend: &Backend,
    artifact_root: bool,
    object_store: bool,
    workers: usize,
    max_attempts: bool,
    expected_incarnation: bool,
    environment: bool,
) -> wire::rules::Request {
    wire::rules::Request {
        command: match mode {
            Mode::Run => Command::Run,
            Mode::Resume => Command::Resume,
            Mode::LinkedResume => Command::ResumeLinked,
        },
        postgres: matches!(backend, Backend::Postgres),
        artifact_root,
        object_store,
        workers,
        max_attempts,
        expected_incarnation,
        environment,
        yaml: false,
        config: false,
        asset_seeds: false,
        repair_tasks: 0,
    }
}

/// Refuse with the first diagnostic of one run/resume table phase, as the
/// error the ordered checks it replaced returned.
fn admit(
    plan: &Plan,
    request: &wire::rules::Request,
    window_sink: Option<bool>,
    phase: Phase,
) -> Result<()> {
    let diagnostics = plan.diagnose(
        Plan::ordinary_read(request.postgres),
        Some(request),
        window_sink,
        phase,
    );
    match diagnostics.first().map(|diagnostic| diagnostic.kind) {
        Some(Kind::ObjectStoreUnsupported) => Err(Error::ObjectStoreUnsupported),
        Some(Kind::Usage) => Err(Error::Usage),
        Some(Kind::RepairMismatch) => Err(Error::RepairMismatch),
        _ => wire::refuse(diagnostics),
    }
}

fn absolute_path(value: OsString) -> Result<PathBuf> {
    let path = PathBuf::from(value);
    if path.is_absolute() {
        Ok(path)
    } else {
        Err(Error::Usage)
    }
}

#[cfg(test)]
mod refusal_code_tests {
    use super::Error;
    use flow_core::capture_order::OrderRefusal;

    #[test]
    fn definite_refusals_use_their_category_and_unconfirmed_stays_two() {
        for refusal in [
            OrderRefusal::ScopeAlreadyInitial,
            OrderRefusal::PredecessorMissing,
            OrderRefusal::BatchOutOfOrder,
            OrderRefusal::ContractMismatch,
            OrderRefusal::SelectionMismatch,
        ] {
            let error = Error::OrderRefused(refusal);
            assert_eq!(error.exit_code(), 7);
            assert!(error.message().starts_with(&format!(
                "{}: ordered delivery refused before any write; nothing was declared",
                refusal.code()
            )));
        }
        for (error, code) in [
            (
                Error::OrderedDeclarationRefused,
                "ORDERED_DECLARATION_REFUSED",
            ),
            (Error::MemberConsumed, "INBOX_MEMBER_ALREADY_CONSUMED"),
            (
                Error::HandoffClaimed("unsettled"),
                "HANDOFF_ALREADY_CLAIMED",
            ),
        ] {
            assert_eq!(error.exit_code(), 7);
            assert!(error.message().starts_with(code));
        }
        assert_eq!(Error::InboxUnconfirmed.exit_code(), 2);
        assert!(Error::InboxUnconfirmed.message().contains("not confirmed"));
        assert_eq!(Error::Postgres.exit_code(), 2);
    }
}

#[cfg(test)]
mod selection_args_tests {
    use super::*;

    fn args(verb: &str, options: &[&str]) -> Result<Args> {
        let python = std::env::current_exe().unwrap();
        Args::parse(
            std::iter::once(verb.into())
                .chain(options.iter().copied().map(OsString::from))
                .chain([
                    "--python".into(),
                    python.into_os_string(),
                    "--workers".into(),
                    "1".into(),
                ]),
        )
    }

    #[test]
    fn environment_arguments_are_restricted_to_sqlite_launch_and_passive_read() {
        let report = concat!(
            r#"{"version":1,"python":{"implementation":"CPython","version":"3.14.7"},"#,
            r#""platform":{"system":"Linux","machine":"x86_64"},"#,
            r#""distribution":{"name":"rustflow-local-preview","version":"0.1.0"}}"#
        );
        let options = ["--db", "run.sqlite", "--environment-json", report];
        assert!(matches!(
            args("run", &options),
            Ok(Args::Execute {
                environment: Some(_),
                ..
            })
        ));
        assert!(args("resume", &options).is_err());
        assert!(args("resume-linked", &options).is_err());
        let postgres = ["--postgres", "--environment-json", report];
        assert!(args("run", &postgres).is_err());
        let mut invalid = options;
        invalid[3] = "{}";
        assert!(args("run", &invalid).is_err());
        let inspect = |options: &[&str]| {
            Args::parse(
                std::iter::once("inspect-environment")
                    .chain(options.iter().copied())
                    .map(OsString::from),
            )
        };
        assert!(matches!(
            inspect(&["--db", "run.sqlite"]),
            Ok(Args::InspectEnvironment { .. })
        ));
        assert!(inspect(&["--postgres"]).is_err());
        assert!(inspect(&["--db", "run.sqlite", "--postgres"]).is_err());
    }

    #[test]
    fn postgres_rerun_requires_one_destination_and_exact_named_selection() {
        let parse =
            |options: &[&str]| args("rerun-postgres", &[&["--task", "B"], options].concat());
        assert!(matches!(
            parse(&["--dry-run"]),
            Ok(Args::PostgresRerun {
                target_database: None,
                ..
            })
        ));
        assert!(
            matches!(parse(&["--target-database", "fresh_1"]), Ok(Args::PostgresRerun { target_database: Some(name), .. }) if name == "fresh_1")
        );
        for options in [
            &["--dry-run", "--target-database", "fresh_1"][..],
            &["--target-database", "fresh_1", "--dry-run"],
            &["--target-database", "host=/tmp"],
            &["--dry-run", "--artifact-root", "relative"],
            &["--dry-run", "--from-db", "source.sqlite"],
        ] {
            assert!(matches!(parse(options), Err(Error::Usage)));
        }
        assert!(
            matches!(parse(&["--dry-run", "--include-upstream", "--include-downstream", "--repair-task", "B"]),
            Ok(Args::PostgresRerun {include_upstream: true, include_downstream: true, repair_tasks, ..}) if repair_tasks == ["B"])
        );
        assert!(matches!(
            parse(&["--dry-run", "--repair-task", "C"]),
            Err(Error::RepairMismatch)
        ));
    }

    #[test]
    fn repairs_are_distinct_explicit_seeds_in_canonical_order() {
        for (verb, source) in [
            ("rerun", &["--from-db", "source.sqlite"][..]),
            ("rerun-postgres", &[][..]),
        ] {
            let parse = |flags: &[&str]| {
                args(
                    verb,
                    &[source, &["--dry-run", "--task", "B", "--task", "C"], flags].concat(),
                )
            };
            let result = parse(&["--repair-task", "C", "--repair-task", "B"]);
            assert!(
                matches!(result, Ok(Args::Rerun {repair_tasks, ..} | Args::PostgresRerun {repair_tasks, ..}) if repair_tasks == ["B", "C"])
            );
            assert!(matches!(
                parse(&["--repair-task", "B", "--repair-task", "B"]),
                Err(Error::RepairMismatch)
            ));
            assert!(matches!(
                parse(&["--include-downstream", "--repair-task", "D"]),
                Err(Error::RepairMismatch)
            ));
        }
    }

    #[test]
    fn expansion_flags_only_apply_to_rerun_and_cannot_be_repeated() {
        let rerun = ["--from-db", "original.sqlite", "--task", "B", "--dry-run"];
        let flags = ["--include-downstream", "--include-upstream"];
        assert!(matches!(
            args("rerun", &rerun),
            Ok(Args::Rerun {
                include_downstream: false,
                include_upstream: false,
                ..
            })
        ));
        assert!(matches!(
            args("rerun", &[rerun.as_slice(), &flags].concat()),
            Ok(Args::Rerun {
                include_downstream: true,
                include_upstream: true,
                ..
            })
        ));
        for flag in flags {
            assert!(matches!(
                args("rerun", &[rerun.as_slice(), &[flag, flag]].concat()),
                Err(Error::Usage)
            ));
            assert!(matches!(
                args("resume", &["--db", "original.sqlite", flag]),
                Err(Error::Usage)
            ));
        }
    }

    #[test]
    fn linked_resume_accepts_one_backend_without_selection_options() {
        assert!(matches!(
            args("resume-linked", &["--db", "target.sqlite"]),
            Ok(Args::Execute {
                mode: Mode::LinkedResume,
                backend: Backend::Sqlite(_),
                ..
            })
        ));
        assert!(matches!(
            args("resume-linked", &["--postgres"]),
            Ok(Args::Execute {
                mode: Mode::LinkedResume,
                backend: Backend::Postgres,
                ..
            })
        ));
        assert!(matches!(
            args("resume-linked", &["--postgres", "--artifact-root", "/tmp"]),
            Ok(Args::Execute { artifact_root: Some(root), .. }) if root == Path::new("/tmp")
        ));
        // A bounded continuation takes exactly one attempt per command.
        assert!(matches!(
            args(
                "resume-linked",
                &["--db", "target.sqlite", "--max-attempts", "1"]
            ),
            Ok(Args::Execute {
                mode: Mode::LinkedResume,
                stop_after_attempt: true,
                ..
            })
        ));
        assert!(matches!(
            args("resume-linked", &["--postgres", "--max-attempts", "2"]),
            Err(Error::Usage)
        ));
        for extra in ["--from-db", "--task", "--repair-task", "--include-upstream"] {
            assert!(matches!(
                args("resume-linked", &["--db", "target.sqlite", extra, "A"]),
                Err(Error::Usage)
            ));
        }
    }

    #[test]
    fn exact_artifact_restore_requires_one_backend_and_absolute_root() {
        let parse = |options: &[&str]| {
            Args::parse(
                ["artifact-restore", "producer", "backup.bin"]
                    .into_iter()
                    .chain(options.iter().copied())
                    .map(OsString::from),
            )
        };
        assert!(matches!(
            parse(&["--postgres", "--artifact-root", "/cas"]),
            Ok(Args::RestoreArtifact {
                backend: Backend::Postgres,
                ..
            })
        ));
        assert!(matches!(
            parse(&["--db", "run.sqlite", "--artifact-root", "/cas"]),
            Ok(Args::RestoreArtifact {
                backend: Backend::Sqlite(_),
                ..
            })
        ));
        assert!(matches!(
            parse(&["--db", "run.sqlite", "--slot", "right", "--artifact-root", "/cas"]),
            Ok(Args::RestoreArtifact { target: RestoreTarget::Task { task, slot: Some(slot) }, .. })
                if task == "producer" && slot == "right"
        ));
        assert!(matches!(
            parse(&["--postgres", "--slot", "right", "--artifact-root", "/cas"]),
            Ok(Args::RestoreArtifact {
                target: RestoreTarget::Task { task, slot: Some(slot) },
                backend: Backend::Postgres,
                ..
            }) if task == "producer" && slot == "right"
        ));
        for options in [
            &["--postgres", "--artifact-root", "relative"][..],
            &[
                "--postgres",
                "--db",
                "run.sqlite",
                "--artifact-root",
                "/cas",
            ],
            &["--db", "--postgres", "--artifact-root", "/cas"],
            &["--postgres", "--slot", "result", "--artifact-root", "/cas"],
            &[
                "--db",
                "run.sqlite",
                "--artifact-root",
                "/cas",
                "--slot",
                "result",
            ],
            &[
                "--db",
                "run.sqlite",
                "--artifact-root",
                "/cas",
                "--slot",
                "right",
                "--slot",
                "left",
            ],
        ] {
            assert!(matches!(parse(options), Err(Error::Usage)));
        }
    }

    #[test]
    fn materialization_artifact_restore_requires_an_asset_and_one_backend() {
        let parse = |key, options: &[&str]| {
            Args::parse(
                ["artifact-restore-materialization", key, "backup.bin"]
                    .into_iter()
                    .chain(options.iter().copied())
                    .map(OsString::from),
            )
        };
        let sqlite = ["--db", "run.sqlite", "--artifact-root", "/cas"];
        assert!(matches!(
            parse("ns:key", &sqlite),
            Ok(Args::RestoreArtifact {
                target: RestoreTarget::Materialization(key),
                backend: Backend::Sqlite(_), ..
            }) if key == "ns:key"
        ));
        assert!(parse("producer", &sqlite).is_err());
        assert!(
            parse(
                "ns:key",
                &[
                    "--db",
                    "run.sqlite",
                    "--artifact-root",
                    "/cas",
                    "--slot",
                    "left"
                ]
            )
            .is_err()
        );
        let postgres = ["--postgres", "--artifact-root", "/cas"];
        assert!(matches!(
            parse("ns:key", &postgres),
            Ok(Args::RestoreArtifact {
                target: RestoreTarget::Materialization(key),
                backend: Backend::Postgres, ..
            }) if key == "ns:key"
        ));
        for flags in [
            &["--artifact-root", "/cas"][..],
            &[
                "--postgres",
                "--db",
                "run.sqlite",
                "--artifact-root",
                "/cas",
            ],
            &[
                "--db",
                "run.sqlite",
                "--postgres",
                "--artifact-root",
                "/cas",
            ],
            &["--db", "--postgres", "--artifact-root", "/cas"],
            &["--postgres", "--postgres", "--artifact-root", "/cas"],
        ] {
            assert!(matches!(parse("ns:key", flags), Err(Error::Usage)));
        }
        assert!(parse("ns:key", &["--db", "run.sqlite", "--artifact-root", "cas"]).is_err());
    }
}

pub fn main() -> ExitCode {
    match command() {
        Ok(code) => ExitCode::from(code),
        Err(error) => {
            eprintln!("flow-local: {}", error.message());
            ExitCode::from(error.exit_code())
        }
    }
}

fn command() -> Result<u8> {
    let all: Vec<OsString> = std::env::args_os().skip(1).collect();
    // The dispatcher: engine commands, and run/resume of a plan without
    // legacy facets, go to the execution engine; the rest is unchanged.
    let mut planned = None;
    if deployment::owns(&all) {
        return deployment::command(all);
    }
    if engine::owns(&all)? {
        match engine::command(all.clone(), io::stdin().lock())? {
            engine::Outcome::Exit(code) | engine::Outcome::Reply(_, code) => return Ok(code),
            engine::Outcome::Legacy(raw) => planned = Some(raw),
        }
    }
    engine::refuse_engine_store(&all)?;
    let mut args = all.into_iter().peekable();
    match args.peek().and_then(|arg| arg.to_str()) {
        Some("provision-postgres") => {
            args.next();
            return recovery::provision_postgres(args);
        }
        Some("capture") => {
            args.next();
            return inbox_delivery::workspace::execute(args, io::stdin().lock()).map_err(|error| {
                match error {
                    Error::InboxConfig | Error::DatabasePath => Error::CaptureConfig,
                    error => error,
                }
            });
        }
        Some("operator-inbox-delivery") => {
            args.next();
            return inbox_delivery::execute(args);
        }
        Some("explain") => {
            args.next();
            return explain(args, io::stdin().lock());
        }
        Some("authoring-yaml") => {
            args.next();
            if args.next().is_some() {
                return Err(Error::Usage);
            }
            return authoring_yaml(io::stdin().lock(), flow_frontends::validate_ordinary_yaml);
        }
        Some("authoring-assets") => {
            args.next();
            if args.next().is_some() {
                return Err(Error::Usage);
            }
            return authoring_yaml(io::stdin().lock(), flow_frontends::validate_assets_yaml);
        }
        Some("materialize") => {
            args.next();
            return materialize::run(args);
        }
        Some("plan") => {
            args.next();
            return plan_command(args);
        }
        Some("limits") => {
            args.next();
            if args.next().as_deref() != Some(std::ffi::OsStr::new("--json"))
                || args.next().is_some()
            {
                return Err(Error::Usage);
            }
            let mut limits =
                serde_json::to_value(wire::rules::static_limits()).map_err(|_| Error::Output)?;
            limits["version"] = 1.into();
            limits["max_plan_tasks"] = wire::configured_task_limit()?.into();
            write_response(&limits)?;
            return Ok(0);
        }
        Some("approved-runs") => {
            args.next();
            return approved_runs::execute(args);
        }
        Some("inspect-materialization") => {
            args.next();
            return materialize::inspect(args);
        }
        _ => {}
    }
    if let Some(operation) = args.peek().and_then(|arg| recovery::Operation::parse(arg)) {
        args.next();
        return recovery::run(operation, args);
    }
    match Args::parse(args)? {
        Args::InspectEnvironment { db } => {
            let environment = store::open_sqlite_read_only(&db)?
                .local_preview_environment()?
                .ok_or(Error::Native)?;
            write_response(&environment)?;
            Ok(0)
        }
        Args::RestoreArtifact {
            target,
            file,
            backend,
            root,
        } => match target {
            RestoreTarget::Task { task, slot } => {
                restore_artifact(&task, slot.as_deref(), &file, &backend, &root)
            }
            RestoreTarget::Materialization(asset) => {
                let (task, commit, artifact) = match &backend {
                    Backend::Sqlite(db) => store::open_sqlite_read_only(db)?
                        .preview_materialization_restore_target(&asset)?,
                    Backend::Postgres => PostgresTasks::preview_materialization_restore_target(
                        &mut SocketEndpoint::from_env()?.connect(true)?,
                        &asset,
                    )?,
                };
                restore_artifact_bytes(&artifact, &file, &root, NAMESPACE, MAX_ARTIFACT_BYTES)?;
                write_response(&serde_json::json!({
                    "version": 1, "task": task, "asset": asset, "commit": commit,
                    "artifact": artifact.to_value(),
                }))?;
                Ok(0)
            }
        },
        Args::InspectAttempts { backend } => {
            let (lifecycle, tasks) = backend.lifecycle()?;
            write_response(&lifecycle_report(lifecycle, &tasks))?;
            Ok(0)
        }
        Args::Inspect { backend } => {
            let view = backend.snapshot()?;
            report_inspection(
                view.tasks,
                view.link.as_ref(),
                view.placement_revision,
                view.keyed,
                view.run_cancellation.as_ref(),
                view.budgets,
            )?;
            Ok(0)
        }
        Args::InspectPlacement {
            backend,
            invocation,
            worker,
            epoch,
        } => {
            let report = backend.explain_retained_placement(&invocation, &worker, epoch)?;
            write_response(&placement::retained_report(report, epoch))?;
            Ok(0)
        }
        Args::DiscoverPlacement {
            backend,
            selector: DiscoverySelector::Task(task),
        } => {
            #[derive(Serialize)]
            struct Response {
                version: u8,
                #[serde(flatten)]
                report: flow_store::native_task::RetainedPlacementDiscovery,
            }
            write_response(&Response {
                version: 1,
                report: backend.discover_placement(&task)?,
            })?;
            Ok(0)
        }
        Args::DiscoverPlacement {
            backend,
            selector: DiscoverySelector::Worker(worker),
        } => {
            write_response(&placement::worker_discovery(&backend, &worker)?)?;
            Ok(0)
        }
        Args::PlacementDomain(command) => command.execute(),
        Args::InspectRetained { name } => {
            let evidence = crate::named_operator::inspect_retained(&name)
                .map_err(Error::RetainedInspection)?;
            write_response(&evidence)?;
            Ok(0)
        }
        Args::RunRetained { name } => {
            let evidence =
                crate::named_operator::run_retained(&name).map_err(Error::RetainedLaunch)?;
            write_response(&evidence)?;
            Ok(0)
        }
        Args::PostgresRerun {
            target_database,
            selected,
            assets,
            include_downstream,
            include_upstream,
            repair_tasks,
            artifact_root,
            python,
            workers,
            stop_after_attempt,
        } => {
            let mut plan = Plan::read_linked(io::stdin().lock())?;
            if plan.has_all_done()
                || (plan.has_extended_retry() && !plan.has_objects())
                || plan.has_deadlines()
                || !supports_linked_objects(&plan, true)
                || (plan.has_objects() && repair_tasks.len() > 1)
                || (stop_after_attempt
                    && (target_database.is_none() || workers != 1 || !plan.has_objects()))
            {
                return Err(Error::Contract);
            }
            if plan.placement.is_some() {
                return Err(Error::PlacementUnsupported);
            }
            validate_named_selection(
                &plan,
                &selected,
                &assets,
                include_downstream || include_upstream,
                &repair_tasks,
            )?;
            child::verify_declarations(&python, &plan)?;
            let cas = artifact_store(&plan, artifact_root.as_deref(), false)?;
            let repaired = plan.repair_source.take();
            let repair = rerun_repair(&repair_tasks, repaired.as_deref())?;
            let selected = asset_seeds(&plan, selected, &assets)?;
            let original = Graph::new_postgres_local_json(&plan)?;
            let source_endpoint = SocketEndpoint::from_env()?;
            let target_endpoint = target_database
                .as_deref()
                .map(|database| source_endpoint.for_target_database(database))
                .transpose()?;
            let source = source_endpoint.open_read_only()?;
            if source.local_preview_placement_revision()?.is_some() {
                return Err(Error::PlacementUnsupported);
            }
            let mut link = if let Some(named) = &original.named {
                named.prepare_postgres_rerun(&source, &original, &selected[0])?
            } else if let Some(once) = original.once_scopes()? {
                // A selection touching a declared once task is refused before
                // any target exists; unrelated tasks read its accepted value.
                source.prepare_local_preview_once_selection(
                    &original.submissions(),
                    &selected,
                    include_downstream,
                    include_upstream,
                    &once,
                )?
            } else {
                source.prepare_local_preview_selection(
                    &original.submissions(),
                    &selected,
                    include_downstream,
                    include_upstream,
                    original.objects.as_ref(),
                )?
            };
            link.asset_selection = asset_scope(&plan, &link, assets)?;
            pin_repair(&mut link, &python, &plan, repair)?;
            let mut graph =
                original.selected(&link, repair, cas.as_ref().map(OwnedObjectStore::view))?;
            graph.stop_after_attempt = stop_after_attempt;
            if graph.objects.is_some() {
                preflight_linked_objects(&graph, &[], cas.as_ref().map(OwnedObjectStore::view))?;
            }
            let Some(endpoint) = target_endpoint else {
                write_response(&DryRunReport {
                    version: 1,
                    rerun: RerunReport::new(&link)?,
                })?;
                return Ok(0);
            };
            let target = endpoint.initialize_rerun(&link)?;
            run_postgres_bound(
                &endpoint,
                target,
                &python,
                Workers::Unconfigured(workers),
                &graph,
                Some(&link),
                cas.as_ref().map(OwnedObjectStore::view),
            )
        }
        Args::Rerun {
            from_db,
            db,
            selected,
            assets,
            include_downstream,
            include_upstream,
            repair_tasks,
            artifact_root,
            python,
            workers,
            stop_after_attempt,
        } => {
            let mut plan = Plan::read_linked(io::stdin().lock())?;
            if plan.has_all_done()
                || (plan.has_extended_retry() && !plan.has_objects())
                || plan.has_deadlines()
                || !supports_linked_objects(&plan, false)
                || (stop_after_attempt && (db.is_none() || workers != 1 || !plan.has_objects()))
            {
                return Err(Error::Contract);
            }
            if plan.placement.is_some() {
                return Err(Error::PlacementUnsupported);
            }
            validate_named_selection(
                &plan,
                &selected,
                &assets,
                include_downstream || include_upstream,
                &repair_tasks,
            )?;
            child::verify_declarations(&python, &plan)?;
            let cas = artifact_store(&plan, artifact_root.as_deref(), false)?;
            let repaired = plan.repair_source.take();
            let repair = rerun_repair(&repair_tasks, repaired.as_deref())?;
            let selected = asset_seeds(&plan, selected, &assets)?;
            let original = Graph::new(&plan)?;
            let from_db = from_db.canonicalize().map_err(|_| Error::Native)?;
            let db = db
                .as_deref()
                .map(|db| store::rerun_target(&from_db, db))
                .transpose()?;
            let source = store::open_sqlite_read_only(&from_db)?;
            if source.local_preview_placement_revision()?.is_some() {
                return Err(Error::PlacementUnsupported);
            }
            let mut link = if let Some(named) = &original.named {
                named.prepare_rerun(&source, &original, &selected[0])?
            } else if let Some(once) = original.once_scopes()? {
                source.prepare_local_preview_once_selection(
                    &original.submissions(),
                    &selected,
                    include_downstream,
                    include_upstream,
                    &once,
                )?
            } else {
                source.prepare_local_preview_selection(
                    &original.submissions(),
                    &selected,
                    include_downstream,
                    include_upstream,
                    original.objects.as_ref(),
                )?
            };
            link.asset_selection = asset_scope(&plan, &link, assets)?;
            pin_repair(&mut link, &python, &plan, repair)?;
            let mut graph =
                original.selected(&link, repair, cas.as_ref().map(OwnedObjectStore::view))?;
            graph.stop_after_attempt = stop_after_attempt;
            if graph.objects.is_some() {
                preflight_linked_objects(&graph, &[], cas.as_ref().map(OwnedObjectStore::view))?;
            }
            let Some(db) = db else {
                write_response(&DryRunReport {
                    version: 1,
                    rerun: RerunReport::new(&link)?,
                })?;
                return Ok(0);
            };
            let mut target = initialize_sqlite(&db)?;
            target.submit_local_preview_rerun(&link)?;
            run_workers(
                &target,
                &python,
                Workers::Unconfigured(workers),
                &graph,
                Some(&link),
                (cas.as_ref().map(OwnedObjectStore::view), None),
                |deployment| store::open_sqlite_worker(&db, deployment),
            )
        }
        Args::Cancel { backend, task } => {
            let disposition = match backend.cancel(&task)? {
                Cancellation::CancelledBeforeDispatch => Disposition::CancelledBeforeDispatch,
                Cancellation::HeldForRecovery => Disposition::Held,
                Cancellation::AlreadyAccepted => Disposition::AlreadyAccepted,
                Cancellation::NotFound => return Err(Error::CancelNotFound),
                Cancellation::ExclusionReleased => return Err(Error::CancelExclusionReleased),
            };
            write_response(&CancellationReport {
                version: 1,
                task,
                disposition,
            })
            .map_err(|_| Error::CancelUnknown)?;
            Ok(0)
        }
        Args::CancelRun { backend } => {
            let cancellation = backend.cancel_run()?;
            write_response(&RunCancellationAck {
                version: 1,
                cancellation: RunCancellationReport::new(&cancellation),
            })
            .map_err(|_| Error::CancelUnknown)?;
            Ok(0)
        }
        Args::Execute {
            mode: Mode::LinkedResume,
            backend,
            artifact_root,
            python,
            workers,
            stop_after_attempt,
            ..
        } => resume_linked(
            backend,
            &python,
            workers,
            artifact_root.as_deref(),
            stop_after_attempt,
        ),
        Args::Execute {
            mode,
            backend,
            artifact_root,
            object_store,
            python,
            workers,
            stop_after_attempt,
            environment,
            expected_incarnation,
        } => {
            let input: Box<dyn Read> = match planned.take() {
                Some(raw) => Box::new(io::Cursor::new(raw)),
                None => Box::new(io::stdin().lock()),
            };
            let plan = if matches!(mode, Mode::Run | Mode::Resume) {
                match backend {
                    Backend::Sqlite(_) => Plan::read_ordinary_sqlite(input)?,
                    Backend::Postgres => Plan::read_ordinary_postgres(input)?,
                }
            } else {
                Plan::read(input)?
            };
            let checked = execute_request(
                mode,
                &backend,
                artifact_root.is_some(),
                object_store.is_some(),
                workers,
                stop_after_attempt,
                expected_incarnation.is_some(),
                environment.is_some(),
            );
            if let Some(all) = &plan.all_mapping {
                // Keep the ordinary first-run environment observation; it
                // is diagnostic metadata, not mapping or dispatch authority.
                admit(&plan, &checked, None, Phase::Mapping)?;
                all.validate(&plan).map_err(Error::AllMapping)?;
            }
            if let Some(window) = &plan.monthly_window {
                if let Some((request, pin)) = window.validate(&plan).map_err(|_| Error::Contract)? {
                    let Backend::Sqlite(db) = backend else {
                        return Err(Error::Contract);
                    };
                    admit(&plan, &checked, Some(true), Phase::Window)?;
                    let mut graph = Graph::build(&plan, pin.invocation().revision.clone())?;
                    graph.stop_after_attempt = stop_after_attempt;
                    graph.entries[*graph
                        .by_name
                        .get(pin.invocation().task.as_str())
                        .ok_or(Error::Contract)?]
                    .invocation
                    .output_contract = pin.output_contract().to_owned();
                    graph.mapped_sink = Some(pin);
                    child::verify_declarations(&python, &plan)?;
                    return mapped_window::run(
                        (&db, artifact_root.as_deref().ok_or(Error::Artifact)?),
                        mode,
                        expected_incarnation.as_deref(),
                        &python,
                        &graph,
                        &request,
                    );
                }
                admit(&plan, &checked, Some(false), Phase::Window)?;
            }
            // The run/resume admission matrix: object store, expected
            // incarnation, storage, attempts, trigger rules, retries,
            // deadlines, environment report, repair and owned domains.
            admit(&plan, &checked, None, Phase::Admission)?;
            // Either a private local CAS root or a configured S3 store holds
            // the managed objects of this graph.
            let has_storage = artifact_root.is_some() || object_store.is_some();
            let pg_local_json = matches!(backend, Backend::Postgres) && plan.has_objects();
            if plan.has_deferral() && !plan.has_objects() {
                authored_deferral::verify(&python, &plan)?;
            } else {
                child::verify_declarations(&python, &plan)?;
            }
            let mut graph = if pg_local_json {
                Graph::new_postgres_objects(
                    &plan,
                    if object_store.is_some() {
                        flow_store_postgres::ManagedObjectStorage::VersionedS3
                    } else {
                        flow_store_postgres::ManagedObjectStorage::LocalCas
                    },
                )?
            } else {
                Graph::new(&plan)?
            };
            graph.stop_after_attempt = stop_after_attempt;
            let prepared = plan
                .placement
                .as_ref()
                .map(|config| {
                    let sqlite = matches!(backend, Backend::Sqlite(_));
                    let placed_objects = (plan.has_named() || plan.is_placed_object_plan())
                        && has_storage
                        && !stop_after_attempt;
                    if (!placed_objects && (plan.artifacts || has_storage)) || workers != 1 {
                        return Err(Error::PlacementUnsupported);
                    }
                    let objects = if !placed_objects {
                        placement::ObjectRoute::None
                    } else if sqlite && graph.named.is_some() {
                        // The ordinary placed named plan accepts only stock JSON.
                        // Its existing exact transaction retains the selected
                        // input edges and installs only the new placement policy.
                        placement::ObjectRoute::SqliteNamed
                    } else {
                        placement::ObjectRoute::Placed
                    };
                    let probed = config.probe(&python, &graph)?;
                    config.prepare_observed(&graph, mode, objects, probed)
                })
                .transpose()?;
            match backend {
                Backend::Sqlite(db) => {
                    if matches!(mode, Mode::Run) {
                        store::require_fresh_sqlite(&db)?;
                    }
                    let cas =
                        artifact_store(&plan, artifact_root.as_deref(), matches!(mode, Mode::Run))?;
                    if let Some(template) = &plan.keyed_child {
                        let mut store = match mode {
                            Mode::Run => initialize_sqlite(&db)?,
                            Mode::Resume => {
                                let reader = store::open_sqlite_read_only(&db)?;
                                store::open_sqlite_worker(&db, reader.deployment())?
                            }
                            Mode::LinkedResume => return Err(Error::Contract),
                        };
                        graph.keyed = Some(keyed::Work::bind(&mut store, mode, &graph, template)?);
                        return run_workers(
                            &store,
                            &python,
                            Workers::Unconfigured(workers),
                            &graph,
                            None,
                            (cas.as_ref().map(OwnedObjectStore::view), None),
                            |deployment| store::open_sqlite_worker(&db, deployment),
                        );
                    }
                    run(
                        match mode {
                            Mode::Run => initialize_sqlite(&db)?,
                            Mode::Resume => {
                                let reader = store::open_sqlite_read_only(&db)?;
                                if prepared.is_some() {
                                    store::open_sqlite_worker(&db, reader.deployment())?
                                } else {
                                    reader
                                }
                            }
                            Mode::LinkedResume => return Err(Error::Usage),
                        },
                        mode,
                        Launch::new(workers, prepared, environment.as_ref()),
                        &graph,
                        cas.as_ref().map(OwnedObjectStore::view),
                        |store, workers| {
                            if matches!(mode, Mode::Resume) && graph.once_scopes()?.is_some() {
                                let mut owner = store::open_sqlite_worker(&db, store.deployment())?;
                                run_once_replacements(&mut owner, &python, &graph)?;
                            }
                            run_workers(
                                &store,
                                &python,
                                workers,
                                &graph,
                                None,
                                (cas.as_ref().map(OwnedObjectStore::view), None),
                                |deployment| store::open_sqlite_worker(&db, deployment),
                            )
                        },
                    )
                }
                Backend::Postgres => {
                    let endpoint = SocketEndpoint::from_env()?;
                    if let Some(owned) = prepared.as_ref().filter(|config| config.domains.is_some())
                    {
                        return scalar_postgres::run_owned(
                            &endpoint,
                            &python,
                            mode,
                            (&graph, &plan, artifact_root.as_deref()),
                            owned,
                        );
                    }
                    if let Some(incarnation) = expected_incarnation {
                        let cas = artifact_store(&plan, artifact_root.as_deref(), false)?;
                        let store = PostgresTasks::launch_preprovisioned_local_json(
                            endpoint.connect(false)?,
                            Deployment {
                                namespace: NAMESPACE.into(),
                                incarnation,
                            },
                            &graph.submissions(),
                            graph.objects.as_ref().ok_or(Error::Contract)?,
                            &graph.input_bindings(),
                        )
                        .map_err(|_| Error::PostgresFirstRun)?;
                        return run_postgres_bound(
                            &endpoint,
                            store,
                            &python,
                            Workers::Unconfigured(workers),
                            &graph,
                            None,
                            cas.as_ref().map(OwnedObjectStore::view),
                        );
                    }
                    if prepared.is_none()
                        && !graph.artifacts
                        && graph.objects.is_none()
                        && !has_storage
                    {
                        return run_postgres_scalar(&endpoint, mode, &python, workers, &graph);
                    }
                    if plan.artifacts && has_storage && matches!(mode, Mode::Run) {
                        endpoint.require_fresh()?;
                    }
                    // A configured store is checked (versioning enabled,
                    // credentials accepted) before the database is written.
                    let cas = match &object_store {
                        Some(path) => Some(configured_object_store(path)?),
                        None => artifact_store(
                            &plan,
                            artifact_root.as_deref(),
                            matches!(mode, Mode::Run),
                        )?,
                    };
                    let storage = cas.as_ref().map(|store| store.view().storage());
                    let open = |store: Result<PostgresTasks>| {
                        store.map(|mut store| {
                            if let Some(storage) = storage {
                                store.set_managed_object_storage(storage);
                            }
                            store
                        })
                    };
                    // Terminal rules are pinned only while the original
                    // incarnation is created: install a fresh scheduled
                    // object graph in its bootstrap transaction.
                    if matches!(mode, Mode::Run)
                        && prepared.is_none()
                        && let Some(objects) =
                            graph.objects.as_ref().filter(|_| graph.has_schedule())
                    {
                        let store = PostgresTasks::initialize_local_object_schedule(
                            endpoint.connect(false)?,
                            storage.ok_or(Error::Contract)?,
                            &graph.submissions(),
                            objects,
                            None,
                            &graph.terminal_rules(),
                            &graph.deadlines(),
                        )?;
                        return run_postgres_bound(
                            &endpoint,
                            store,
                            &python,
                            Workers::Unconfigured(workers),
                            &graph,
                            None,
                            cas.as_ref().map(OwnedObjectStore::view),
                        );
                    }
                    // A placed object checkpoint runs on the placed managed
                    // object route; only a scalar root uses the checkpoint route.
                    let placed_checkpoint = graph.deferral_root().is_some()
                        && prepared.is_some()
                        && graph.objects.is_none();
                    run(
                        match mode {
                            Mode::Run => open(endpoint.initialize())?,
                            Mode::Resume => {
                                let reader = open(endpoint.open_read_only())?;
                                if prepared.is_some() {
                                    open(endpoint.open_worker(reader.deployment()))?
                                } else {
                                    reader
                                }
                            }
                            Mode::LinkedResume => return Err(Error::Usage),
                        },
                        mode,
                        Launch::new(workers, prepared, None),
                        &graph,
                        cas.as_ref().map(OwnedObjectStore::view),
                        |store, workers| {
                            if placed_checkpoint {
                                let cohort = postgres_cohort(
                                    &endpoint,
                                    store,
                                    &workers,
                                    scalar_postgres::Route::PlacedCheckpoint,
                                )?;
                                run_postgres_workers(cohort, &python, workers, &graph, None, None)
                            } else {
                                run_postgres_bound(
                                    &endpoint,
                                    store,
                                    &python,
                                    workers,
                                    &graph,
                                    None,
                                    cas.as_ref().map(OwnedObjectStore::view),
                                )
                            }
                        },
                    )
                }
            }
        }
    }
}

fn explain(mut args: impl Iterator<Item = OsString>, input: impl Read) -> Result<u8> {
    let mut python = None;
    let mut task = None;
    let mut worker = None;
    while let Some(flag) = args.next() {
        let value = args.next().ok_or(Error::Usage)?;
        match flag.to_str() {
            Some("--python") if python.is_none() => python = Some(absolute_path(value)?),
            Some("--task") if task.is_none() && worker.is_none() => {
                let name = value.into_string().map_err(|_| Error::Usage)?;
                if !wire::identifier(&name) {
                    return Err(Error::Usage);
                }
                task = Some(name);
            }
            Some("--worker") if task.is_none() && worker.is_none() => {
                let slot = value.into_string().map_err(|_| Error::Usage)?;
                if !flow_model::native_task::valid_key(&slot) {
                    return Err(Error::Usage);
                }
                worker = Some(slot);
            }
            _ => return Err(Error::Usage),
        }
    }
    let python = python.ok_or(Error::Usage)?;
    if task.is_none() && worker.is_none() {
        return Err(Error::Usage);
    }
    let plan = Plan::read(input)?;
    if plan.artifacts
        || plan.repair_source.is_some()
        || plan.has_all_done()
        || plan.has_extended_retry()
        || plan.has_deadlines()
        || plan.tasks.iter().any(|task| !task.assets.is_empty())
    {
        return Err(Error::Contract);
    }
    let config = plan.placement.as_ref().ok_or(Error::PlacementConfig)?;
    child::verify_declarations(&python, &plan)?;
    let graph = Graph::new(&plan)?;
    let probed = config.probe(&python, &graph)?;
    let matches = config.explain_observed(&graph, task.as_deref(), worker.as_deref(), &probed)?;
    #[derive(Serialize)]
    struct Explanation {
        version: u8,
        plan_revision: String,
        matches: Vec<placement::CompatibilityRow>,
    }
    write_response(&Explanation {
        version: 1,
        plan_revision: plan.digest()?,
        matches,
    })?;
    Ok(0)
}

/// Parse a YAML DAG (`authoring-yaml`) or an asset-roles file
/// (`authoring-assets`) and print its passive report.
fn authoring_yaml(
    input: impl Read,
    validate: fn(&str) -> std::result::Result<String, flow_frontends::Failure>,
) -> Result<u8> {
    // This route is passive: it cannot select a backend or start a worker.
    let mut bytes = Vec::new();
    input
        .take(wire::MAX_SOURCE_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| Error::Contract)?;
    if bytes.is_empty() || bytes.len() > wire::MAX_SOURCE_BYTES || bytes.contains(&0) {
        return Err(Error::Contract);
    }
    let source = std::str::from_utf8(&bytes).map_err(|_| Error::Contract)?;
    match validate(source) {
        Ok(report) => {
            writeln!(io::stdout().lock(), "{report}").map_err(|_| Error::Output)?;
            Ok(0)
        }
        Err(error) => {
            // A parser diagnostic may contain user-selected keys or paths.
            // Report only the fixed code and numeric source coordinates.
            let diagnostic = error
                .diagnostic
                .as_deref()
                .and_then(|text| serde_json::from_str::<serde_json::Value>(text).ok());
            let coords = |name: &str| {
                let span = diagnostic.as_ref()?.get("error")?.get(name)?;
                Some((span.get("line")?.as_u64()?, span.get("column")?.as_u64()?))
            };
            let mut stderr = io::stderr().lock();
            write!(stderr, "flow-local: {}", error.code).map_err(|_| Error::Output)?;
            if let Some((line, column)) = coords("source") {
                write!(stderr, " at line {line}, column {column}").map_err(|_| Error::Output)?;
            }
            if let Some((line, column)) = coords("first_source") {
                write!(stderr, " (first at line {line}, column {column})")
                    .map_err(|_| Error::Output)?;
            }
            writeln!(stderr).map_err(|_| Error::Output)?;
            Ok(2)
        }
    }
}

fn restore_artifact(
    task: &str,
    slot: Option<&str>,
    path: &Path,
    backend: &Backend,
    root: &Path,
) -> Result<u8> {
    let view = if slot.is_some() {
        backend.snapshot_for_slot_restore()?
    } else {
        backend.snapshot()?
    };
    let state = view
        .tasks
        .into_iter()
        .find(|row| row.name == task)
        .map(|row| row.state);
    let report = match (slot, view.placement_revision, state) {
        (
            Some(slot),
            placement,
            Some(TaskState::StockNamedSucceeded {
                bundle, contract, ..
            }),
        ) => {
            // The stock snapshot authenticates the whole local bundle and codec
            // contract (JSON-only on PostgreSQL). Repair opens only this slot.
            if !flow_model::result_bundle::NamedReturnContract::is_builtin_pair(contract.slots()) {
                return Err(Error::Artifact);
            }
            let artifact = bundle.proposal().slots().get(slot).ok_or(Error::Artifact)?;
            let codec = contract.slots().get(slot).ok_or(Error::Artifact)?;
            if placement.is_some() && (view.link.is_some() || codec.id != CodecId::Json) {
                return Err(Error::Artifact);
            }
            restore_artifact_bytes(artifact, path, root, NAMESPACE, codec.max_bytes)?;
            serde_json::json!({
                "version": 1,
                "task": task,
                "slot": slot,
                "object": ReportObject { artifact: artifact.to_value(), codec: codec.clone() },
            })
        }
        (None, None, Some(TaskState::Succeeded { bundle, .. })) => {
            let artifact = preview_artifact(&bundle).ok_or(Error::Artifact)?;
            restore_artifact_bytes(artifact, path, root, NAMESPACE, MAX_ARTIFACT_BYTES)?;
            serde_json::json!({"version": 1, "task": task, "artifact": artifact.to_value()})
        }
        // The native snapshots verify the accepted bundle and retained codec.
        // Repair only copies the exact accepted bytes; decoding belongs to
        // a compatible worker. PostgreSQL placement still admits only JSON.
        (None, Some(_), Some(TaskState::ObjectSucceeded { bundle, codec, .. }))
            if codec.is_valid()
                && match codec.id {
                    CodecId::Json => true,
                    CodecId::Pickle => matches!(backend, Backend::Sqlite(_)),
                    CodecId::Custom => false,
                } =>
        {
            let artifact = object_reference(&bundle)?;
            restore_artifact_bytes(artifact, path, root, NAMESPACE, codec.max_bytes)?;
            serde_json::json!({
                "version": 1,
                "task": task,
                "object": ReportObject { artifact: artifact.to_value(), codec },
            })
        }
        (None, Some(_), _) => return Err(Error::PlacementUnsupported),
        _ => return Err(Error::Artifact),
    };
    write_response(&report)?;
    Ok(0)
}

fn restore_artifact_bytes(
    artifact: &flow_model::artifact_ref::ArtifactRef,
    path: &Path,
    root: &Path,
    namespace: &str,
    byte_limit: u64,
) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(5);
    let cas = LocalArtifacts::open(root, namespace).map_err(|_| Error::Artifact)?;
    let bytes = read_artifact_backup(path, artifact.byte_count(), byte_limit, deadline)?;
    cas.restore_exact(artifact, &bytes, byte_limit, deadline)
        .map_err(|_| Error::Artifact)
}

fn read_artifact_backup(
    path: &Path,
    count: u64,
    byte_limit: u64,
    deadline: Instant,
) -> Result<Vec<u8>> {
    use rustix::fs::{Mode, OFlags, PROC_SUPER_MAGIC, fstatfs, open, openat};
    if count > byte_limit || Instant::now() >= deadline {
        return Err(Error::Artifact);
    }
    // Check a pinned descriptor before opening for I/O: no device opens or
    // FIFO reads, and no pathname replacement between the check and read.
    let entry = std::fs::File::from(
        open(
            path,
            OFlags::PATH | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(|_| Error::Artifact)?,
    );
    let meta = entry.metadata().map_err(|_| Error::Artifact)?;
    if !meta.is_file() || meta.len() != count {
        return Err(Error::Artifact);
    }
    let proc = open(
        "/proc/self/fd",
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|_| Error::Artifact)?;
    if fstatfs(&proc).map_err(|_| Error::Artifact)?.f_type != PROC_SUPER_MAGIC {
        return Err(Error::Artifact);
    }
    let input = openat(
        &proc,
        entry.as_raw_fd().to_string(),
        OFlags::RDONLY | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|_| Error::Artifact)?;
    let mut input = std::fs::File::from(input);
    let length = usize::try_from(count).map_err(|_| Error::Artifact)?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(length)
        .map_err(|_| Error::Artifact)?;
    bytes.resize(length, 0);
    for chunk in bytes.chunks_mut(64 * 1024) {
        if Instant::now() >= deadline {
            return Err(Error::Artifact);
        }
        input.read_exact(chunk).map_err(|_| Error::Artifact)?;
    }
    if Instant::now() >= deadline
        || input.read(&mut [0]).map_err(|_| Error::Artifact)? != 0
        || Instant::now() >= deadline
    {
        return Err(Error::Artifact);
    }
    Ok(bytes)
}

fn artifact_store(
    plan: &Plan,
    root: Option<&Path>,
    create: bool,
) -> Result<Option<OwnedObjectStore>> {
    match (plan.artifacts, root) {
        (false, None) => Ok(None),
        (true, Some(root)) => (if create {
            LocalArtifacts::initialize(root, NAMESPACE)
        } else {
            LocalArtifacts::open(root, NAMESPACE)
        })
        .map(|cas| Some(OwnedObjectStore::Local(cas)))
        .map_err(|_| Error::Artifact),
        _ => Err(Error::Artifact),
    }
}

/// Open the deployment-configured versioned S3 object store for a managed
/// object graph and refuse before any database change unless the bucket
/// has versioning enabled.
fn configured_object_store(path: &Path) -> Result<OwnedObjectStore> {
    let store = object_io::s3::S3Store::from_file(path).map_err(Error::ObjectStore)?;
    store
        .require_versioned(Instant::now() + Duration::from_secs(10))
        .map_err(Error::ObjectStore)?;
    Ok(OwnedObjectStore::S3(store))
}

fn rerun_repair<'a, 'b>(
    tasks: &'a [String],
    edited: Option<&'b str>,
) -> Result<Option<(&'a [String], &'b str)>> {
    match (tasks, edited) {
        ([], None) => Ok(None),
        ([_, ..], Some(edited)) => Ok(Some((tasks, edited))),
        _ => Err(Error::RepairMismatch),
    }
}

fn asset_seeds(plan: &Plan, mut tasks: Vec<String>, assets: &[String]) -> Result<Vec<String>> {
    let producers = plan.asset_producers()?;
    for key in assets {
        let producer = producers
            .get(key.as_str())
            .ok_or_else(|| Error::AssetSelection(key.clone()))?;
        if !tasks.iter().any(|task| task == *producer) {
            tasks.push((*producer).to_owned());
        }
    }
    Ok(tasks)
}

fn asset_scope(
    plan: &Plan,
    link: &PreviewRerun,
    requested: Vec<String>,
) -> Result<Option<PreviewAssetSelection>> {
    let selected: BTreeSet<_> = link.tasks.iter().map(|task| task.name.as_str()).collect();
    let affected: BTreeMap<_, _> = plan
        .asset_producers()?
        .into_iter()
        .filter(|(_, producer)| selected.contains(producer))
        .map(|(key, producer)| (key.to_owned(), producer.to_owned()))
        .collect();
    Ok((!affected.is_empty()).then_some(PreviewAssetSelection {
        requested,
        affected,
    }))
}

fn pin_repair(
    link: &mut PreviewRerun,
    python: &Path,
    plan: &Plan,
    repair: Option<(&[String], &str)>,
) -> Result<()> {
    if let Some((tasks, repaired)) = repair {
        child::verify_repair(python, plan, repaired, tasks)?;
        link.repair = Some(PreviewRepair::new(
            tasks.to_vec(),
            blob_digest(repaired.as_bytes()),
        ));
    }
    Ok(())
}

fn validate_named_selection(
    plan: &Plan,
    selected: &[String],
    assets: &[String],
    expand: bool,
    repair_tasks: &[String],
) -> Result<()> {
    if plan.has_named()
        && (selected.len() != 1 || !assets.is_empty() || expand || !repair_tasks.is_empty())
    {
        return Err(Error::Contract);
    }
    Ok(())
}

fn resume_linked(
    backend: Backend,
    python: &Path,
    workers: usize,
    root: Option<&Path>,
    stop_after_attempt: bool,
) -> Result<u8> {
    let mut plan = Plan::read_linked(io::stdin().lock())?;
    // A bounded continuation runs at most one attempt with one worker, as a
    // bounded linked launch does; it is per command and never authorizes
    // another attempt of an uncertain one.
    if plan.has_all_done()
        || (plan.has_extended_retry() && !plan.has_objects())
        || plan.has_deadlines()
        || !supports_linked_objects(&plan, matches!(backend, Backend::Postgres))
        || (stop_after_attempt && (workers != 1 || !plan.has_objects()))
    {
        return Err(Error::Contract);
    }
    if plan.placement.is_some() {
        return Err(Error::PlacementUnsupported);
    }
    child::verify_declarations(python, &plan)?;
    let cas = artifact_store(&plan, root, false)?;
    let repaired = plan.repair_source.take();
    match backend {
        Backend::Sqlite(db) => continue_linked(
            store::open_sqlite_read_only(&db)?,
            python,
            &plan,
            &Graph::new(&plan)?,
            repaired.as_deref(),
            cas.as_ref().map(OwnedObjectStore::view),
            stop_after_attempt,
            |target, graph, link| {
                run_workers(
                    &target,
                    python,
                    Workers::Unconfigured(workers),
                    graph,
                    Some(link),
                    (cas.as_ref().map(OwnedObjectStore::view), None),
                    |deployment| store::open_sqlite_worker(&db, deployment),
                )
            },
        ),
        Backend::Postgres => {
            let endpoint = SocketEndpoint::from_env()?;
            continue_linked(
                endpoint.open_read_only()?,
                python,
                &plan,
                &Graph::new_postgres_local_json(&plan)?,
                repaired.as_deref(),
                cas.as_ref().map(OwnedObjectStore::view),
                stop_after_attempt,
                |target, graph, link| {
                    run_postgres_bound(
                        &endpoint,
                        target,
                        python,
                        Workers::Unconfigured(workers),
                        graph,
                        Some(link),
                        cas.as_ref().map(OwnedObjectStore::view),
                    )
                },
            )
        }
    }
}

/// Linked object revisions keep each task's exact classified retry policy
/// (fixed or the bounded budget of the unconfigured object route); linked
/// scalar revisions keep one fixed retry.
fn supports_linked_objects(plan: &Plan, postgres: bool) -> bool {
    plan.object_plan().is_none_or(|objects| {
        objects.is_builtin_json()
            || (!postgres && plan.repair_source.is_none() && objects.uses_builtin_codecs())
    })
}

#[allow(clippy::too_many_arguments)]
fn continue_linked<S: PreviewStore + Send>(
    target: S,
    python: &Path,
    plan: &Plan,
    original: &Graph<'_>,
    edited: Option<&str>,
    cas: Option<ObjectStore<'_>>,
    stop_after_attempt: bool,
    execute: impl FnOnce(S, &Graph<'_>, &PreviewRerun) -> Result<u8>,
) -> Result<u8>
where
    Error: From<S::Error>,
{
    let parent_revision = plan.digest()?;
    let link = target
        .verify_local_preview_linked_resume(&parent_revision)
        .map_err(|_| Error::LinkedResumeMismatch)?;
    let requested = link
        .asset_selection
        .as_ref()
        .map_or_else(Vec::new, |scope| scope.requested.clone());
    if asset_scope(plan, &link, requested)? != link.asset_selection {
        return Err(Error::LinkedResumeMismatch);
    }
    let repair = match (&link.repair, edited) {
        (None, None) => None,
        (Some(pin), Some(source)) if pin.source_digest() == blob_digest(source.as_bytes()) => {
            child::verify_repair(python, plan, source, pin.tasks())?;
            Some((pin.tasks(), source))
        }
        _ => return Err(Error::LinkedResumeMismatch),
    };
    let mut graph = original.selected(&link, repair, cas)?;
    graph.stop_after_attempt = stop_after_attempt;
    if graph.objects.is_some() {
        preflight_linked_objects(&graph, &target.snapshot()?, cas)?;
    } else if cas.is_some() {
        preflight_artifacts(&target.snapshot()?, &graph, cas)?;
    }
    execute(target, &graph, &link)
}

fn run<S: PreviewStore + Send>(
    mut store: S,
    mode: Mode,
    launch: Launch<'_>,
    graph: &Graph<'_>,
    cas: Option<ObjectStore<'_>>,
    execute: impl FnOnce(S, Workers) -> Result<u8>,
) -> Result<u8>
where
    Error: From<S::Error>,
{
    let tasks = graph.submissions();
    let rules = graph.terminal_rules();
    let deadlines = graph.deadlines();
    let workers = match launch {
        Launch::Configured(mut placement) => {
            let (revision, incarnations) = if let Some(named) = &graph.named {
                named.configure(&mut store, graph, &tasks, &placement)?
            } else if let Some(objects) = &graph.objects {
                let checkpoint = graph.deferral_root();
                let cut = placement
                    .expected
                    .map(|expected| -> Result<_> {
                        let cut = if let Some(consumer) = checkpoint {
                            store.verify_local_object_checkpoint_placement(
                                &tasks,
                                &placement.bindings,
                                expected,
                                objects,
                                consumer,
                            )?
                        } else {
                            store.verify_local_object_placement(
                                &tasks,
                                &placement.bindings,
                                expected,
                                objects,
                            )?
                        };
                        preflight_objects(graph, &cut, cas, ObjectPreflight::PlacedReplacement)?;
                        Ok((expected, cut))
                    })
                    .transpose()?;
                let exact = cut
                    .as_ref()
                    .map(|(revision, rows)| (*revision, rows.as_slice()));
                let inputs = graph.input_bindings();
                if let Some(consumer) = checkpoint {
                    store.configure_local_object_checkpoint_placement(
                        &tasks,
                        &placement.bindings,
                        exact,
                        &placement.snapshot,
                        (objects, &inputs, consumer),
                    )?
                } else {
                    store.configure_local_object_placement(
                        &tasks,
                        &placement.bindings,
                        exact,
                        &placement.snapshot,
                        objects,
                        &inputs,
                    )?
                }
            } else if let Some(root) = graph.deferral_root() {
                store.configure_local_preview_deferral(
                    &tasks,
                    &placement.bindings,
                    placement.expected,
                    &placement.snapshot,
                    root,
                )?
            } else {
                store.configure_local_preview(
                    &tasks,
                    &placement.bindings,
                    placement.expected,
                    &placement.snapshot,
                )?
            };
            if incarnations.keys().ne(placement.eligible.keys())
                || incarnations.values().collect::<BTreeSet<_>>().len() != incarnations.len()
            {
                return Err(Error::PlacementConflict);
            }
            let cohort = incarnations
                .into_iter()
                .map(|(slot, id)| CohortMember {
                    id,
                    eligible: placement.eligible.remove(&slot).expect("checked slot"),
                    python: placement.pythons.remove(&slot),
                })
                .collect();
            Workers::Configured(
                revision,
                cohort,
                placement.offline_only,
                placement.preference,
            )
        }
        Launch::Unconfigured(workers, environment) => {
            let inputs: Option<OrdinaryInputBindings> = (rules.is_empty()
                && deadlines.is_empty()
                && graph.deferral_root().is_none()
                && tasks
                    .iter()
                    .all(|task| task.invocation.loss_policy == LossPolicy::Hold))
            .then(|| graph.input_bindings());
            if let Some(named) = &graph.named {
                named.bind(
                    &mut store,
                    mode,
                    graph,
                    cas.and_then(ObjectStore::local).ok_or(Error::Artifact)?,
                )?;
            } else if !graph.assets.is_empty() {
                // Recording asset tasks pin their own output contracts beside
                // the graph's object or byte contract; no rules or cutoffs.
                match mode {
                    Mode::Run if environment.is_some() => store
                        .sqlite_mut()?
                        .submit_local_asset_plan_with_environment(
                            &tasks,
                            environment,
                            graph.objects.as_ref(),
                            inputs.as_ref(),
                            &graph.assets,
                        )?,
                    Mode::Run => store.submit_local_asset_plan(
                        &tasks,
                        graph.objects.as_ref(),
                        inputs.as_ref(),
                        &graph.assets,
                    )?,
                    Mode::Resume => {
                        store
                            .verify_local_asset_plan(
                                &tasks,
                                graph.objects.as_ref(),
                                inputs.as_ref(),
                                &graph.assets,
                            )
                            .map_err(|_| Error::ResumeMismatch)?;
                    }
                    Mode::LinkedResume => return Err(Error::Usage),
                }
            } else if let Some(once) = graph.once_scopes()? {
                match mode {
                    Mode::Run => store.sqlite_mut()?.submit_local_preview_once_plan(
                        &tasks,
                        environment,
                        inputs.as_ref(),
                        &once,
                    )?,
                    Mode::Resume => store
                        .sqlite()?
                        .verify_local_preview_once_plan(&tasks, inputs.as_ref(), &once)
                        .map_err(|_| Error::ResumeMismatch)?,
                    Mode::LinkedResume => return Err(Error::Usage),
                }
            } else {
                match (mode, graph.deferral_root()) {
                    // A RetrySafe checkpoint root is recorded with the plan,
                    // so its declaration permits only checkpoint re-entry.
                    (Mode::Run, Some(root))
                        if tasks.iter().any(|task| {
                            task.invocation.id == *root
                                && task.invocation.loss_policy == LossPolicy::RetrySafe
                        }) =>
                    {
                        store.sqlite_mut()?.submit_local_preview_reentry_plan(
                            &tasks,
                            environment,
                            root,
                        )?
                    }
                    (Mode::Run, _) => store.submit_local_preview_plan(
                        &tasks,
                        environment,
                        &rules,
                        &deadlines,
                        graph.objects.as_ref(),
                        inputs.as_ref(),
                    )?,
                    (Mode::Resume, Some(id)) => {
                        let sqlite = store.sqlite()?;
                        sqlite
                            .verify_local_preview_deferral_plan(&tasks, &deadlines, id)
                            .map_err(|_| Error::ResumeMismatch)?;
                        if !sqlite.local_preview_deferral_work(id)?.has_work {
                            return Ok(u8::from(!report_run(&store, None)?));
                        }
                    }
                    (Mode::Resume, None) => {
                        let object_snapshot = store
                            .verify_local_preview_plan(
                                &tasks,
                                &rules,
                                &deadlines,
                                graph.objects.as_ref(),
                                inputs.as_ref(),
                            )
                            .map_err(|_| Error::ResumeMismatch)?;
                        if let Some(snapshot) = object_snapshot {
                            preflight_objects(
                                graph,
                                &snapshot,
                                cas,
                                ObjectPreflight::NeverDispatched,
                            )?;
                        } else if cas.is_some() && graph.objects.is_none() {
                            preflight_artifacts(&store.snapshot()?, graph, cas)?;
                        }
                        // Terminal-control and deadline plans are unconfigured
                        // scalars. If no work is ready or dispatched, report
                        // without registering a new worker, even when a hook
                        // was not applicable or one of the tasks failed.
                        if (!deadlines.is_empty() || !rules.is_empty())
                            && !store.has_work(&BTreeSet::new())?
                        {
                            return Ok(u8::from(!report_run(&store, None)?));
                        }
                    }
                    (Mode::LinkedResume, _) => return Err(Error::Usage),
                }
                // Record configured budgets beside the verified plan before
                // any claim; a resume replays the same record exactly.
                if graph.budgets != PreviewBudgets::DEFAULT {
                    store.record_budgets(&tasks[0].invocation.id.revision, graph.budgets)?;
                }
            }
            if matches!(mode, Mode::Resume) && graph.deferral_root().is_none() {
                let snapshot = store.snapshot()?;
                if all_succeeded(&snapshot) {
                    let revision = store.local_preview_placement_revision()?;
                    return Ok(u8::from(!report(snapshot, None, revision)?));
                }
            }
            Workers::Unconfigured(workers)
        }
    };
    execute(store, workers)
}

enum Launch<'a> {
    Unconfigured(usize, Option<&'a PreviewEnvironment>),
    Configured(Box<placement::Prepared>),
}

impl<'a> Launch<'a> {
    fn new(
        workers: usize,
        placement: Option<placement::Prepared>,
        environment: Option<&'a PreviewEnvironment>,
    ) -> Self {
        placement.map_or_else(
            || Self::Unconfigured(workers, environment),
            |config| Self::Configured(Box::new(config)),
        )
    }
}

enum Workers {
    Unconfigured(usize),
    Configured(
        i64,
        Vec<CohortMember>,
        BTreeSet<String>,
        Option<placement::Preference>,
    ),
}

impl Workers {
    fn len(&self) -> usize {
        match self {
            Self::Unconfigured(count) => *count,
            Self::Configured(_, members, _, _) => members.len(),
        }
    }

    fn members(&self) -> Vec<Worker<'_>> {
        match self {
            Self::Unconfigured(count) => (1..=*count)
                .map(|index| Worker::Unconfigured(index, *count))
                .collect(),
            Self::Configured(revision, members, offline_only, preference) => members
                .iter()
                .enumerate()
                .map(|(index, member)| {
                    Worker::Configured(
                        *revision,
                        member,
                        offline_only,
                        preference.as_ref().map(|rank| rank.worker(index)),
                    )
                })
                .collect(),
        }
    }
}

struct CohortMember {
    id: String,
    eligible: BTreeSet<String>,
    /// The slot's measured interpreter; `None` uses the runner's interpreter.
    python: Option<PathBuf>,
}

impl Worker<'_> {
    /// The interpreter this worker launches task code with.
    fn python<'p>(&'p self, default: &'p Path) -> &'p Path {
        match self {
            Self::Configured(_, member, ..) => member.python.as_deref().unwrap_or(default),
            Self::Unconfigured(..) => default,
        }
    }
}

enum Worker<'a> {
    // One-based index and the worker count of the local process group.
    Unconfigured(usize, usize),
    Configured(
        i64,
        &'a CohortMember,
        &'a BTreeSet<String>,
        Option<placement::RankedWorker<'a>>,
    ),
}

struct StopOnUnwind<'a>(&'a AtomicBool);

impl Drop for StopOnUnwind<'_> {
    fn drop(&mut self) {
        if thread::panicking() {
            self.0.store(true, Ordering::Relaxed);
        }
    }
}

fn run_workers<S: PreviewStore + Send>(
    store: &S,
    python: &Path,
    workers: Workers,
    graph: &Graph<'_>,
    link: Option<&PreviewRerun>,
    (cas, named_endpoint): (Option<ObjectStore<'_>>, Option<&SocketEndpoint>),
    open_worker: impl Fn(&Deployment) -> Result<S> + Sync,
) -> Result<u8>
where
    Error: From<S::Error>,
{
    let deployment = store.deployment();
    let configured = matches!(workers, Workers::Configured(..));
    let deferral = graph.deferral_root();
    let renewable = named_endpoint.is_none()
        && (graph.named.is_some()
            || S::ORDINARY_RENEWAL
                && (graph.objects.is_some()
                    || (deferral.is_none() && !configured && link.is_none() && !graph.artifacts)));
    let worker_error = run_worker_cohort(
        workers.members(),
        |worker, stop| {
            let store = open_worker(deployment)?;
            // Ordinary SQLite reserves one control connection before any claim.
            // Its renewal exchanges wait at most the plan's exchange budget.
            let control = renewable.then(|| open_worker(deployment)).transpose()?;
            if let Some(control) = &control {
                control.bound_exchange(graph.budgets)?;
            }
            let named = named_endpoint
                .map(|endpoint| scalar_postgres::NamedAcceptance::attach(endpoint, deployment))
                .transpose()?;
            let python = worker.python(python).to_owned();
            work(
                WorkerDb::Standard(store),
                (control, named),
                &python,
                graph,
                worker,
                cas,
                stop,
            )
        },
        |_| true,
    );
    if (configured
        || graph.objects.is_some()
        || graph.named.is_some()
        || deferral.is_some()
        || graph.mapped_sink.is_some())
        && let Some(cause) = worker_error
    {
        // The cohort stopped on an uncertain exchange or authority failure.
        // Exit without a success/incomplete report; inspect durable state.
        return Err(cause);
    }
    if let Some(id) = deferral {
        return Ok(u8::from(!report(
            store.sqlite()?.local_preview_deferral_snapshot(id)?,
            None,
            store.local_preview_placement_revision()?,
        )?));
    }
    if let Some(pin) = &graph.mapped_sink {
        return mapped_window::report(store.sqlite()?, pin);
    }
    if graph.keyed.is_some() {
        let (tasks, keyed) = store
            .sqlite()?
            .inspect_local_keyed_children()?
            .ok_or(Error::Native)?;
        return Ok(u8::from(!report_with_keyed(
            tasks,
            None,
            None,
            Some(keyed),
        )?));
    }
    let all_succeeded = report_run(store, link)?;
    if let Some(cause) = worker_error {
        return Err(cause);
    }
    Ok(u8::from(!all_succeeded))
}

fn run_postgres_scalar(
    endpoint: &SocketEndpoint,
    mode: Mode,
    python: &Path,
    workers: usize,
    graph: &Graph<'_>,
) -> Result<u8> {
    let cohort = scalar_postgres::Cohort::open(endpoint, mode, graph, workers)?;
    // Record configured budgets beside the admitted or verified plan before
    // any worker claims; a resume replays the same record exactly.
    if graph.budgets != PreviewBudgets::DEFAULT {
        let revision = &graph.entries[0].invocation.id.revision;
        endpoint
            .open_worker(cohort.deployment())?
            .record_local_preview_budgets(revision, graph.budgets)
            .map_err(|_| Error::ResumeMismatch)?;
    }
    // After the exact plan comparison, run each recorded deliberate repeat
    // of a declared once task once under its own fence and gate grant;
    // downstream work then runs on the cohort with the adopted result.
    if matches!(mode, Mode::Resume) && graph.once_scopes()?.is_some() && cohort.has_workers() {
        let mut owner = endpoint.open_worker(cohort.deployment())?;
        run_once_replacements(&mut owner, python, graph)?;
    }
    run_postgres_workers(
        cohort,
        python,
        Workers::Unconfigured(workers),
        graph,
        None,
        None,
    )
}

fn postgres_cohort(
    endpoint: &SocketEndpoint,
    store: PostgresTasks,
    workers: &Workers,
    route: scalar_postgres::Route,
) -> Result<scalar_postgres::Cohort> {
    let count = workers.len();
    let deployment = store.deployment().clone();
    drop(store);
    scalar_postgres::Cohort::attach_bound(endpoint, deployment, count, route)
}

fn run_postgres_bound(
    endpoint: &SocketEndpoint,
    store: PostgresTasks,
    python: &Path,
    workers: Workers,
    graph: &Graph<'_>,
    link: Option<&PreviewRerun>,
    cas: Option<ObjectStore<'_>>,
) -> Result<u8> {
    let placed = matches!(workers, Workers::Configured(..));
    let route = if graph.named.is_some() {
        return run_workers(
            &store,
            python,
            workers,
            graph,
            link,
            (cas, Some(endpoint)),
            |deployment| endpoint.open_worker(deployment),
        );
    } else if graph.objects.is_some() {
        scalar_postgres::Route::Json { placed }
    } else if placed {
        scalar_postgres::Route::PlacedScalar
    } else if graph.artifacts {
        scalar_postgres::Route::Bytes
    } else {
        scalar_postgres::Route::Scalar
    };
    let cohort = postgres_cohort(endpoint, store, &workers, route)?;
    run_postgres_workers(cohort, python, workers, graph, link, cas)
}

fn run_postgres_workers(
    mut cohort: scalar_postgres::Cohort,
    python: &Path,
    workers: Workers,
    graph: &Graph<'_>,
    link: Option<&PreviewRerun>,
    cas: Option<ObjectStore<'_>>,
) -> Result<u8> {
    for worker in &mut cohort.workers {
        worker.set_budgets(graph.budgets);
    }
    // All sessions are attached before any native claim is issued, including
    // the independent readback and each worker's renewal/acceptance owners.
    let owned_workers = std::mem::take(&mut cohort.workers)
        .into_iter()
        .zip(workers.members())
        .collect();
    let uncertain =
        |error: &Error| !matches!(error, Error::CompletionStale | Error::LeaseRenewalStale);
    if let Some(error) = run_worker_cohort(
        owned_workers,
        |(owner, worker), stop| {
            let python = worker.python(python).to_owned();
            work::<PostgresTasks>(
                WorkerDb::Postgres(Box::new(owner)),
                (None, None),
                &python,
                graph,
                worker,
                cas,
                stop,
            )
        },
        uncertain,
    ) {
        // An unacknowledged renewal or completion exchange leaves authority
        // or acceptance unconfirmed: report nothing and keep its precise error.
        let unconfirmed = matches!(
            error,
            Error::LeaseLost | Error::ExchangeBudget | Error::CompletionUnknown
        );
        if cas.is_none()
            && (!uncertain(&error)
                || (cohort.unconfigured_scalar()
                    && graph.deferral_root().is_none()
                    && !unconfirmed))
        {
            // Preserve the scalar route's bounded report on definitive refusal.
            // The unconfigured scalar route reports durable state like SQLite
            // after a lost or failed body whose exchanges were acknowledged.
            cohort.report(link)?;
        }
        return Err(error);
    }
    cohort.report(link)
}

fn run_worker_cohort<W: Send>(
    workers: Vec<W>,
    execute: impl Fn(W, &AtomicBool) -> Result<Option<Error>> + Sync,
    stop_on_error: impl Fn(&Error) -> bool + Sync,
) -> Option<Error> {
    let stop = AtomicBool::new(false);
    thread::scope(|scope| {
        let mut handles = Vec::with_capacity(workers.len());
        let mut error = None;
        let execute = &execute;
        let stop_on_error = &stop_on_error;
        let stop = &stop;
        for worker in workers {
            match thread::Builder::new().spawn_scoped(scope, move || {
                let _guard = StopOnUnwind(stop);
                let result = execute(worker, stop);
                if matches!(&result, Ok(Some(cause)) | Err(cause) if stop_on_error(cause)) {
                    stop.store(true, Ordering::Relaxed);
                }
                result
            }) {
                Ok(handle) => handles.push(handle),
                Err(_) => {
                    stop.store(true, Ordering::Relaxed);
                    error = Some(Error::Native);
                }
            }
        }
        for handle in handles {
            match handle.join() {
                Ok(Ok(None)) => (),
                Ok(Ok(Some(cause)) | Err(cause)) => {
                    if error.as_ref().is_none_or(|earlier| !stop_on_error(earlier))
                        || stop_on_error(&cause)
                    {
                        error = Some(cause);
                    }
                }
                Err(_) => error = Some(Error::Native),
            }
        }
        error
    })
}

fn report_run(store: &impl PreviewStore, link: Option<&PreviewRerun>) -> Result<bool> {
    report(
        store.snapshot()?,
        link,
        store.local_preview_placement_revision()?,
    )
}

fn all_succeeded(snapshot: &[TaskSnapshot]) -> bool {
    // A temporarily empty ready queue can still have recovery or future work.
    // Return directly only when every task already has an accepted success.
    !snapshot.is_empty()
        && snapshot.iter().all(|row| {
            matches!(
                row.state,
                TaskState::Succeeded { .. }
                    | TaskState::ObjectSucceeded { .. }
                    | TaskState::StockNamedSucceeded { .. }
            )
        })
}

struct Entry<'a> {
    task: &'a Task,
    source: &'a str,
    invocation: Invocation,
    predecessors: Vec<String>,
    retained: BTreeMap<String, WireValue>,
    retained_objects: BTreeMap<String, flow_model::artifact_ref::ArtifactRef>,
}

impl Entry<'_> {
    fn submission(&self) -> PreviewSubmission<'_> {
        PreviewSubmission {
            invocation: &self.invocation,
            predecessors: &self.predecessors,
            // Once-only admission forbids automatic repeat after dispatch, so
            // the native plan retains no RetryPolicy for a once task. The
            // authored declaration stays pinned by the plan revision.
            retry: if self.task.once.is_some() {
                None
            } else {
                self.task.retry
            },
        }
    }
}

struct Graph<'a> {
    artifacts: bool,
    /// Pinned project origins of custom codec modules (SQLite placed objects).
    codec_origins: &'a [(String, String)],
    objects: Option<ObjectPlan>,
    named: Option<named::Graph>,
    keyed: Option<keyed::Work>,
    mapped_sink: Option<mapped::ordinary_window::PublicationPin>,
    /// Ordinary `flow run` tasks recording declared assets, by task name.
    assets: flow_store::native_task::OrdinaryAssetTasks,
    stop_after_attempt: bool,
    /// The plan's task, exchange and staging budgets (pinned by its revision).
    budgets: PreviewBudgets,
    entries: Vec<Entry<'a>>,
    by_name: BTreeMap<&'a str, usize>,
}

impl<'a> Graph<'a> {
    fn deferral_root(&self) -> Option<&InvocationId> {
        self.entries
            .iter()
            .find(|entry| entry.task.deferral.is_some())
            .map(|entry| &entry.invocation.id)
    }

    fn new(plan: &'a Plan) -> Result<Self> {
        Self::build(plan, plan.digest()?)
    }

    fn build(plan: &'a Plan, revision: String) -> Result<Self> {
        Self::build_with(plan, revision, ObjectPlan::digest)
    }

    fn new_postgres_local_json(plan: &'a Plan) -> Result<Self> {
        Self::new_postgres_objects(plan, flow_store_postgres::ManagedObjectStorage::LocalCas)
    }

    fn new_postgres_objects(
        plan: &'a Plan,
        storage: flow_store_postgres::ManagedObjectStorage,
    ) -> Result<Self> {
        Self::build_with(plan, plan.digest()?, |objects| {
            PostgresTasks::managed_output_contract(objects, storage)
        })
    }

    fn build_with(
        plan: &'a Plan,
        revision: String,
        object_contract: impl FnOnce(&ObjectPlan) -> String,
    ) -> Result<Self> {
        let objects = plan.object_plan();
        let contract = if let Some(objects) = &objects {
            object_contract(objects)
        } else if plan.artifacts {
            artifact_output_contract()
        } else {
            output_contract()
        };
        let mut entries = Vec::new();
        let mut by_name = BTreeMap::new();
        let mut assets = flow_store::native_task::OrdinaryAssetTasks::new();
        for task in plan.topological()? {
            let invocation = if task.record_assets {
                let checks = task
                    .checks
                    .iter()
                    .map(|(name, check)| {
                        (
                            name.clone(),
                            check.asset.clone(),
                            check
                                .severity
                                .unwrap_or(flow_model::result_bundle::CheckSeverity::Error),
                        )
                    })
                    .collect::<Vec<_>>();
                let pinned = flow_store::native_task::preview_materialization::PreviewMaterialization::ordinary_contract(
                    &task.name,
                    &revision,
                    &task.assets,
                    task.subsettable,
                    &checks,
                )
                .map_err(|_| Error::Contract)?;
                let invocation = plan_invocation::lower(task, &revision, &pinned.digest())?;
                assets.insert(task.name.clone(), pinned);
                invocation
            } else {
                plan_invocation::lower(task, &revision, &contract)?
            };
            by_name.insert(task.name.as_str(), entries.len());
            entries.push(Entry {
                task,
                source: &plan.source,
                invocation,
                predecessors: task.predecessors(),
                retained: BTreeMap::new(),
                retained_objects: BTreeMap::new(),
            });
        }
        let named = plan
            .has_named()
            .then(|| named::Graph::build(plan, &mut entries, &by_name))
            .transpose()?;
        Ok(Self {
            artifacts: plan.artifacts,
            codec_origins: &plan.codec_origins,
            objects,
            named,
            keyed: None,
            mapped_sink: None,
            assets,
            stop_after_attempt: false,
            budgets: plan.budgets.unwrap_or_default(),
            entries,
            by_name,
        })
    }

    /// Whether the graph pins terminal rules or absolute task cutoffs.
    fn has_schedule(&self) -> bool {
        self.entries
            .iter()
            .any(|entry| entry.task.trigger_rule.is_some() || entry.task.deadline_at_ms.is_some())
    }

    fn deadlines(&self) -> BTreeMap<String, i64> {
        self.entries
            .iter()
            .filter_map(|entry| {
                entry
                    .task
                    .deadline_at_ms
                    .map(|cutoff| (entry.task.name.clone(), cutoff))
            })
            .collect()
    }

    fn terminal_rules(&self) -> TerminalRules {
        self.entries
            .iter()
            .filter_map(|entry| {
                entry
                    .task
                    .trigger_rule
                    .and_then(wire::TriggerRule::terminal)
                    .map(|rule| (entry.task.name.clone(), rule))
            })
            .collect()
    }

    fn input_bindings(&self) -> OrdinaryInputBindings {
        self.entries
            .iter()
            .map(|entry| (entry.task.name.clone(), entry.task.inputs.clone()))
            .collect()
    }

    /// Complete declared once-only scopes, keyed by task, in the preview namespace.
    fn once_scopes(&self) -> Result<Option<PreviewOnceScopes>> {
        let namespace = StableKey::new(NAMESPACE).map_err(|_| Error::Contract)?;
        let mut scopes = PreviewOnceScopes::new();
        for entry in &self.entries {
            let Some(declared) = &entry.task.once else {
                continue;
            };
            let writes = declared
                .iter()
                .map(|scope| {
                    Ok(WriteScope::Asset {
                        asset: StableKey::new(&scope.asset).map_err(|_| Error::Contract)?,
                        partition: scope
                            .partition
                            .as_deref()
                            .map(StableKey::new)
                            .transpose()
                            .map_err(|_| Error::Contract)?,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            scopes.insert(
                entry.task.name.clone(),
                WriteSet::new(namespace.clone(), &writes).map_err(|_| Error::Contract)?,
            );
        }
        Ok((!scopes.is_empty()).then_some(scopes))
    }

    fn submissions(&self) -> Vec<PreviewSubmission<'_>> {
        self.entries.iter().map(Entry::submission).collect()
    }

    fn selected(
        &self,
        link: &PreviewRerun,
        repair: Option<(&[String], &'a str)>,
        cas: Option<ObjectStore<'_>>,
    ) -> Result<Self> {
        if (link.named_input.is_none() && link.objects != self.objects)
            || (link.artifacts || link.objects.is_some()) != self.artifacts
        {
            return Err(Error::Artifact);
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        match (&link.repair, repair) {
            (None, None) => {}
            (Some(pin), Some((tasks, source)))
                if pin.tasks() == tasks
                    && pin.source_digest() == blob_digest(source.as_bytes()) => {}
            _ => return Err(Error::RepairMismatch),
        }
        let mut by_name = BTreeMap::new();
        let invocations = if let Some(pin) = &link.named_input {
            // The original named producer contract authenticates the evidence;
            // the target uses the linked managed-object decoder projection.
            match pin.backend() {
                NamedRerunBackend::Sqlite => link.invocations()?,
                NamedRerunBackend::Postgres => link
                    .invocations_with_object_contract(PostgresTasks::local_json_output_contract)?,
            }
        } else {
            link.invocations_with_object_contract(|_| {
                self.entries[0].invocation.output_contract.clone()
            })?
        };
        let entries = link
            .tasks
            .iter()
            .zip(invocations)
            .map(|(selected, invocation)| {
                let original = self
                    .by_name
                    .get(selected.name.as_str())
                    .ok_or(Error::Native)?;
                match (&self.named, &link.named_input) {
                    (Some(named), Some(pin)) if named.matches_link(*original, pin) => {}
                    (None, None) => {}
                    _ => return Err(Error::LinkedResumeMismatch),
                }
                let original = &self.entries[*original];
                let task = original.task;
                let resolved: BTreeSet<_> = selected
                    .predecessors
                    .iter()
                    .chain(selected.retained.keys())
                    .collect();
                if selected.source_inputs != original.invocation.inputs
                    || selected.retry != task.retry
                    || !resolved.into_iter().eq(&original.predecessors)
                {
                    return Err(Error::Native);
                }
                let mut retained_objects = BTreeMap::new();
                let mut retained = BTreeMap::new();
                for (producer, result) in &selected.retained {
                    if !task.inputs.values().any(|upstream| upstream == producer) {
                        continue; // Omitted control-only predecessors need no bytes.
                    }
                    if let Some(reference) = link.retained_object(producer, result) {
                        retained_objects.insert(producer.clone(), reference);
                        continue;
                    }
                    let value = if link.artifacts && result.value.is_object() {
                        let reference =
                            preview_value_artifact(&result.value).ok_or(Error::Artifact)?;
                        read_artifact(cas, &reference, deadline)?
                    } else {
                        WireValue::Scalar(
                            serde_json::from_value::<Scalar>(result.value.clone())
                                .map_err(|_| Error::Native)?,
                        )
                    };
                    retained.insert(producer.clone(), value);
                }
                by_name.insert(task.name.as_str(), by_name.len());
                Ok(Entry {
                    task,
                    source: repair
                        .filter(|(names, _)| names.binary_search(&task.name).is_ok())
                        .map_or(original.source, |(_, source)| source),
                    invocation,
                    predecessors: selected.predecessors.clone(),
                    retained,
                    retained_objects,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        // A linked rerun target records no plan budgets of its own.
        if self.budgets != PreviewBudgets::DEFAULT {
            return Err(Error::BudgetsUnsupported);
        }
        Ok(Self {
            artifacts: self.artifacts,
            codec_origins: self.codec_origins,
            objects: link.objects.clone(),
            named: None,
            keyed: None,
            mapped_sink: None,
            assets: Default::default(),
            stop_after_attempt: false,
            budgets: PreviewBudgets::DEFAULT,
            entries,
            by_name,
        })
    }
}

fn read_artifact(
    cas: Option<ObjectStore<'_>>,
    reference: &flow_model::artifact_ref::ArtifactRef,
    deadline: Instant,
) -> Result<WireValue> {
    cas.and_then(ObjectStore::local)
        .ok_or(Error::Artifact)?
        .read_verified(reference, MAX_ARTIFACT_BYTES, deadline)
        .map_err(|_| Error::Artifact)
        .and_then(|bytes| WireValue::bytes(&bytes))
}

fn preflight_artifacts(
    snapshot: &[TaskSnapshot],
    graph: &Graph<'_>,
    cas: Option<ObjectStore<'_>>,
) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut required = BTreeSet::new();
    for row in snapshot {
        if matches!(
            row.state,
            TaskState::Queued | TaskState::RetryWaiting { .. } | TaskState::InFlight
        ) {
            let entry = graph.by_name.get(row.name.as_str()).ok_or(Error::Native)?;
            required.extend(graph.entries[*entry].task.inputs.values());
        }
    }
    for row in snapshot {
        if required.contains(&row.name)
            && let TaskState::Succeeded { bundle, .. } = &row.state
            && let Some(reference) = preview_artifact(bundle)
        {
            read_artifact(cas, reference, deadline)?;
        }
    }
    Ok(())
}

/// Fail before creating a target or registering a continuation worker. Only
/// inputs of unfinished consumers are required, not old recomputed outputs.
/// Dispatch stages and verifies again; this read is not a grant or a byte cache.
fn preflight_linked_objects(
    graph: &Graph<'_>,
    snapshot: &[TaskSnapshot],
    cas: Option<ObjectStore<'_>>,
) -> Result<()> {
    preflight_objects(graph, snapshot, cas, ObjectPreflight::Linked)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ObjectPreflight {
    Linked,
    NeverDispatched,
    PlacedReplacement,
}

fn preflight_objects(
    graph: &Graph<'_>,
    snapshot: &[TaskSnapshot],
    cas: Option<ObjectStore<'_>>,
    scope: ObjectPreflight,
) -> Result<()> {
    let objects = graph.objects.as_ref().ok_or(Error::Native)?;
    let cas = cas.ok_or(Error::Artifact)?;
    let deadline = Instant::now() + lease::STAGING_LIMIT;
    let states: BTreeMap<_, _> = snapshot
        .iter()
        .map(|row| (row.name.as_str(), &row.state))
        .collect();
    // Definitive failures cannot become inputs. Outside linked recovery,
    // neither can an already held prerequisite.
    let mut blocked: BTreeSet<_> = snapshot
        .iter()
        .filter(|row| {
            matches!(
                row.state,
                TaskState::Failed { .. }
                    | TaskState::ObjectFailed { .. }
                    | TaskState::Cancelled
                    | TaskState::DeadlineExpired { .. }
            ) || (scope != ObjectPreflight::Linked && matches!(row.state, TaskState::Held))
        })
        .map(|row| row.name.as_str())
        .collect();
    loop {
        let before = blocked.len();
        for row in snapshot {
            if matches!(row.state, TaskState::Queued)
                && row
                    .predecessors
                    .iter()
                    .any(|parent| blocked.contains(parent.as_str()))
            {
                blocked.insert(row.name.as_str());
            }
        }
        if blocked.len() == before {
            break;
        }
    }
    let mut checked = BTreeSet::new();
    for entry in &graph.entries {
        if blocked.contains(entry.task.name.as_str()) {
            continue;
        }
        let required = match states.get(entry.task.name.as_str()) {
            Some(TaskState::Queued) => true,
            Some(TaskState::Deferred { .. } | TaskState::RetryWaiting { .. }) => {
                scope == ObjectPreflight::PlacedReplacement
            }
            Some(TaskState::InFlight) => scope == ObjectPreflight::Linked,
            _ => snapshot.is_empty() && scope == ObjectPreflight::Linked,
        };
        if !required {
            continue;
        }
        let mut remaining = admission::MAX_INPUT_STAGE_BYTES;
        let inputs: BTreeSet<_> = entry.task.inputs.values().collect();
        for producer in inputs {
            let Some(codec) = objects.outputs.get(producer) else {
                continue;
            };
            let reference = if let Some(reference) = entry.retained_objects.get(producer) {
                reference
            } else if let Some(TaskState::ObjectSucceeded { bundle, .. }) =
                states.get(producer.as_str())
            {
                object_reference(bundle)?
            } else {
                continue;
            };
            remaining = remaining
                .checked_sub(reference.byte_count())
                .ok_or(Error::Artifact)?;
            if checked.insert((reference.blob_digest(), reference.byte_count())) {
                cas.verify(reference, codec.max_bytes, deadline)
                    .map_err(|error| match cas {
                        ObjectStore::Local(_) => Error::Artifact,
                        // Name the exact refusal: unavailable store, missing or
                        // mismatched version, or digest/length mismatch.
                        ObjectStore::S3(_) => Error::ObjectStore(error.0),
                    })?;
            }
        }
    }
    Ok(())
}

enum WorkerDb<S> {
    Standard(S),
    Postgres(Box<scalar_postgres::Worker>),
}

impl<S: PreviewStore> WorkerDb<S>
where
    Error: From<S::Error>,
{
    fn retired(&self) -> bool {
        matches!(self, Self::Postgres(worker) if worker.retired())
    }

    fn register_worker(&mut self, name: &str) -> Result<String> {
        match self {
            Self::Standard(store) => Ok(store.register_worker(name)?),
            Self::Postgres(worker) => worker.register_worker(name),
        }
    }

    fn register_worker_slot(&mut self, name: &str, index: usize, count: usize) -> Result<String> {
        match self {
            Self::Standard(store) => store.register_worker_slot(name, index, count),
            Self::Postgres(worker) => worker.register_worker_slot(name, index, count),
        }
    }

    /// Stage the worker-reported instants, usage and redacted failure for
    /// the transaction that ends `fence`; never a separate round trip.
    fn stage_attempt_report(
        &mut self,
        fence: &flow_model::native_task::Fence,
        result: &AttemptResult,
    ) {
        let Some(wire) = wire::take_report() else {
            return;
        };
        let report = wire.attempt_report(!matches!(result, AttemptResult::Finished(..)));
        // Telemetry never changes the attempt outcome: an unusable report
        // is dropped rather than recorded.
        let _ = match self {
            Self::Standard(store) => store.stage_attempt_report(&fence.attempt, report),
            Self::Postgres(worker) => worker.stage_attempt_report(&fence.attempt, report),
        };
    }

    fn clear_attempt_report(&mut self) {
        match self {
            Self::Standard(store) => store.clear_attempt_report(),
            Self::Postgres(worker) => worker.clear_attempt_report(),
        }
    }

    fn local_preview_placement_revision(&mut self) -> Result<Option<i64>> {
        match self {
            Self::Standard(store) => store.local_preview_placement_revision(),
            Self::Postgres(worker) => worker.placement_revision().map(Some),
        }
    }

    fn expired(&mut self) -> Result<Vec<InvocationId>> {
        match self {
            Self::Standard(store) => Ok(store.expired(READY_PAGE)?),
            Self::Postgres(worker) => worker.expired(),
        }
    }

    fn recover_expired(&mut self, id: &InvocationId) -> Result<()> {
        match self {
            Self::Standard(store) => {
                store.recover_expired(id)?;
                Ok(())
            }
            Self::Postgres(worker) => worker.recover_expired(id),
        }
    }

    fn ready(
        &mut self,
        after: Option<&InvocationId>,
    ) -> Result<(Vec<InvocationId>, Option<InvocationId>)> {
        match self {
            Self::Standard(store) => {
                let page = store.ready(after, READY_PAGE)?;
                Ok((page.ready, page.next))
            }
            Self::Postgres(worker) => {
                let page = worker.ready(after)?;
                Ok((page.ready, page.next))
            }
        }
    }

    fn claim(
        &mut self,
        id: &InvocationId,
        entry: &Entry<'_>,
        worker: &str,
        started: Instant,
        revision: Option<i64>,
        budgets: PreviewBudgets,
    ) -> Result<Option<Admission>> {
        match self {
            Self::Standard(store) => Ok(store.claim(id, worker, budgets.lease_ms())?),
            Self::Postgres(store) => store.claim(
                id,
                entry.submission(),
                entry.task.once.is_some(),
                worker,
                started,
                revision,
            ),
        }
    }

    fn record_preview_retry(
        &mut self,
        fence: &flow_model::native_task::Fence,
        timing: Publication,
    ) -> Result<bool> {
        match self {
            Self::Standard(store) => store.record_preview_retry(fence),
            Self::Postgres(worker) => worker.record_retry(fence, timing),
        }
    }

    fn cancel(&mut self, id: &InvocationId) -> Result<()> {
        match self {
            Self::Standard(store) => {
                store.cancel(id)?;
                Ok(())
            }
            // No cancellation-by-invocation after an uncertain owned command.
            Self::Postgres(_) => Err(Error::CompletionUnknown),
        }
    }

    fn has_work(&mut self, offline_only: &BTreeSet<String>) -> Result<bool> {
        match self {
            Self::Standard(store) => store.has_work(offline_only),
            Self::Postgres(worker) => worker.has_work(offline_only),
        }
    }

    fn deferral_work(
        &mut self,
        id: &InvocationId,
    ) -> Result<flow_store::native_task::local_preview::DeferralWork> {
        match self {
            Self::Standard(store) => Ok(store.sqlite()?.local_preview_deferral_work(id)?),
            Self::Postgres(worker) => worker.deferral_work(id),
        }
    }

    fn claim_continuation(
        &mut self,
        id: &InvocationId,
        worker: &str,
        started: Instant,
        revision: Option<i64>,
    ) -> Result<Option<(Admission, Vec<u8>)>> {
        match self {
            Self::Standard(store) => Ok(store.sqlite_mut()?.claim_deferred_ordinary_preview(
                id,
                worker,
                child::LEASE_MS,
            )?),
            Self::Postgres(store) => store.claim_continuation(id, worker, started, revision),
        }
    }

    fn defer(
        &mut self,
        fence: &flow_model::native_task::Fence,
        delay_ms: u32,
        bytes: &[u8],
        timing: Publication,
    ) -> Result<()> {
        timing.check()?;
        match self {
            Self::Standard(store) => store
                .sqlite_mut()?
                .defer_ordinary_preview(fence, delay_ms, bytes)
                .map(|_| ())
                .map_err(|_| Error::CompletionUnknown),
            Self::Postgres(worker) => worker.defer(fence, delay_ms, bytes, timing),
        }
    }
}

impl<S: PreviewStore> PredecessorReader for WorkerDb<S>
where
    Error: From<S::Error>,
{
    fn predecessor(
        &self,
        claim: &Admission,
        evidence: &PredecessorEvidence,
        rule: Option<TerminalRule>,
        with_data: bool,
        timing: Preparation<'_>,
    ) -> Result<Option<ResultBundle>> {
        match self {
            Self::Standard(store) => store.predecessor(claim, evidence, rule, with_data, timing),
            Self::Postgres(worker) => {
                let (receipt, bundle) = worker.predecessor(&evidence.commit, with_data, timing)?;
                verify_predecessor_receipt(&receipt.completion, claim, evidence, rule)?;
                if let Some(bundle) = &bundle {
                    verify_predecessor_bundle(bundle, evidence)?;
                }
                Ok(bundle)
            }
        }
    }
}

impl<S: PreviewStore> WorkerDb<S>
where
    Error: From<S::Error>,
{
    fn write_assets(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        cas: &LocalArtifacts,
        timing: Publication,
    ) -> Result<flow_model::native_task::Receipt> {
        match self {
            Self::Standard(store) => store
                .sqlite_mut()?
                .complete_local_materializations(
                    completion,
                    bundle,
                    cas,
                    wire::MAX_ARTIFACT_BYTES as u64,
                    timing.verification_deadline(),
                )
                .map_err(<Error as From<flow_store::native_task::CommandError>>::from),
            Self::Postgres(worker) => worker.complete_assets(completion, bundle, cas, timing),
        }
    }

    fn retains_assets(&self, completion: &Completion, bundle: &ResultBundle) -> bool {
        match self {
            Self::Standard(store) => store.retains_original(completion, Some(bundle)),
            Self::Postgres(worker) => worker.retains_assets(completion, bundle),
        }
    }
}

impl<S: PreviewStore> OutcomeWriter for WorkerDb<S>
where
    Error: From<S::Error>,
{
    fn write_outcome(
        &mut self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        artifact: Option<(ObjectStore<'_>, Option<u64>)>,
        timing: Publication,
    ) -> Result<flow_model::native_task::Receipt> {
        match self {
            Self::Standard(store) => store.write_outcome(completion, bundle, artifact, timing),
            Self::Postgres(worker) => worker.complete(completion, bundle, artifact, timing),
        }
    }

    fn retains_original(&self, completion: &Completion, bundle: Option<&ResultBundle>) -> bool {
        match self {
            Self::Standard(store) => store.retains_original(completion, bundle),
            Self::Postgres(worker) => worker.retains_exact(completion, bundle),
        }
    }
}

fn work<S: PreviewStore + Send>(
    mut store: WorkerDb<S>,
    (mut control, mut named_acceptance): (Option<S>, Option<scalar_postgres::NamedAcceptance>),
    python: &Path,
    graph: &Graph<'_>,
    worker: Worker<'_>,
    cas: Option<ObjectStore<'_>>,
    stop: &AtomicBool,
) -> Result<Option<Error>>
where
    Error: From<S::Error>,
{
    let no_exclusions = BTreeSet::new();
    let (revision, worker, eligible, offline_only, rank) = match worker {
        Worker::Unconfigured(index, count) => (
            None,
            store.register_worker_slot(&format!("local-worker-{index}"), index - 1, count)?,
            None,
            &no_exclusions,
            None,
        ),
        Worker::Configured(revision, member, offline_only, rank) => (
            Some(revision),
            member.id.clone(),
            Some(&member.eligible),
            offline_only,
            rank,
        ),
    };
    let managed = graph.objects.is_some() || graph.named.is_some() || graph.mapped_sink.is_some();
    let postgres = matches!(store, WorkerDb::Postgres(_));
    let renewable = control.is_some() || postgres;
    let deferral = graph.deferral_root();
    let named_revision = graph
        .named
        .as_ref()
        .map(|_| graph.entries[0].invocation.id.revision.as_str());
    let stop_on_error = revision.is_some()
        || managed
        || renewable
        || named_acceptance.is_some()
        || deferral.is_some();
    let mut exchange_error = None;
    let mut seal = None;
    // One bounded page per poll. After an attempt the same page window is
    // read again; a window without ready work advances the cursor; a new
    // sweep starts from the first key only after the current one ends.
    let mut ready_after = None;
    let mut ran_in_sweep = false;
    loop {
        if store.retired()
            || named_acceptance.as_ref().is_some_and(|owned| owned.retired)
            || (stop_on_error && stop.load(Ordering::Relaxed))
            || (revision.is_some() && store.local_preview_placement_revision()? != revision)
        {
            return Ok(exchange_error);
        }
        let cut = deferral.map(|id| store.deferral_work(id)).transpose()?;
        for expired in store.expired()? {
            store.recover_expired(&expired)?;
        }
        let continuation = cut
            .as_ref()
            .filter(|cut| cut.continuation_due)
            .and(deferral);
        let deferred_graph_has_work = cut.as_ref().map(|cut| cut.has_work);
        let (ready, next_ready) = match cut {
            Some(cut) => (cut.ordinary, None),
            None => match (named_revision, &mut store) {
                (Some(revision), WorkerDb::Standard(store)) if S::ORDINARY_RENEWAL => (
                    store
                        .sqlite()?
                        .local_named_ready(revision, READY_PAGE)?
                        .ready,
                    None,
                ),
                (_, store) => store.ready(ready_after.as_ref())?,
            },
        };
        if let (Some(keyed), None) = (&graph.keyed, &seal) {
            let WorkerDb::Standard(store) = &mut store else {
                return Err(Error::Contract);
            };
            seal = keyed.expand(
                store.sqlite_mut()?,
                cas.and_then(ObjectStore::local).ok_or(Error::Artifact)?,
            )?;
            if seal.as_ref().is_some_and(|seal| !seal.children.is_empty()) {
                // The batch may just have become visible after the ready read.
                continue;
            }
        }
        let mut ran = false;
        for id in ready.into_iter().chain(continuation.cloned()) {
            if stop_on_error && stop.load(Ordering::Relaxed) {
                return Ok(exchange_error);
            }
            let bound_entry;
            let mut keyed_binding = None;
            let (index, entry) = if let Some(&index) = graph.by_name.get(id.task.as_str()) {
                (index, &graph.entries[index])
            } else {
                let keyed = graph.keyed.as_ref().ok_or(Error::Native)?;
                let seal = seal.as_ref().ok_or(Error::Native)?;
                let child = seal
                    .children
                    .iter()
                    .find(|child| child.invocation == id)
                    .ok_or(Error::Native)?;
                bound_entry = keyed.entry(&graph.entries[0], child);
                keyed_binding = Some((seal, child.row.as_str()));
                (0, &bound_entry)
            };
            if id != entry.invocation.id {
                return Err(Error::Native);
            }
            // Advisory filtering keeps idle workers from attempting hard-denied
            // pairs. The native transaction still checks current authority.
            if eligible.is_some_and(|tasks| !tasks.contains(&id.task)) {
                continue;
            }
            // A cohort-local ranking guard affects only when we try. It
            // spans the attempt without holding the availability mutex.
            let _considering = if let Some(rank) = &rank {
                let Some(considering) = rank.consider(&id.task, index) else {
                    continue;
                };
                Some(considering)
            } else {
                None
            };
            let started = Instant::now();
            let result = if let Some(pin) = graph
                .mapped_sink
                .as_ref()
                .filter(|pin| pin.invocation() == &id)
            {
                let WorkerDb::Standard(store) = &mut store else {
                    return Err(Error::Contract);
                };
                let store = store.sqlite_mut()?;
                let Some(claim) = mapped_window::claim(store, pin, &worker)? else {
                    continue;
                };
                ran = true;
                mapped_window::publish(
                    store,
                    control.as_mut().ok_or(Error::Contract)?,
                    entry,
                    &claim,
                    (
                        python,
                        cas.and_then(ObjectStore::local).ok_or(Error::Artifact)?,
                    ),
                    (pin, started),
                )
            } else if let Some(named) = &graph.named {
                let WorkerDb::Standard(store) = &mut store else {
                    return Err(Error::Contract);
                };
                let attempt = match named.claim(store, index, entry, &worker) {
                    Ok(Some(attempt)) => attempt,
                    Ok(None) => continue,
                    Err(Error::PlacementDenied(PlacementDenial::WorkerNotAccepted))
                        if revision.is_some()
                            && store.local_preview_placement_revision()? != revision =>
                    {
                        return Ok(exchange_error);
                    }
                    Err(error) => return Err(error),
                };
                ran = true;
                named.execute(
                    attempt,
                    store,
                    (control.as_mut(), named_acceptance.as_mut()),
                    entry,
                    (
                        python,
                        cas.and_then(ObjectStore::local).ok_or(Error::Artifact)?,
                    ),
                    started,
                )
            } else {
                let claimed = if continuation == Some(&id) {
                    store
                        .claim_continuation(&id, &worker, started, revision)
                        .map(|claim| claim.map(|(claim, bytes)| (claim, Some(bytes))))
                } else {
                    store
                        .claim(&id, entry, &worker, started, revision, graph.budgets)
                        .map(|claim| claim.map(|claim| (claim, None)))
                };
                let (claim, checkpoint) = match claimed {
                    Ok(Some(claim)) => claim,
                    Ok(None) => continue,
                    Err(Error::PlacementDenied(PlacementDenial::WorkerNotAccepted))
                        if revision.is_some()
                            && store.local_preview_placement_revision()? != revision =>
                    {
                        return Ok(exchange_error);
                    }
                    Err(error) => return Err(error),
                };
                let phase = deferral
                    .map(|_| authored_deferral::phase(entry, &claim, checkpoint))
                    .transpose()?;
                ran = true;
                let prepare = |timing: Preparation<'_>| {
                    if let Some((seal, row)) = keyed_binding {
                        return keyed::execute(python, entry, &claim, seal, row, timing);
                    }
                    let launch = match (&phase, &graph.objects) {
                        (Some(phase), None) => {
                            return authored_deferral::execute(
                                &store, python, entry, &claim, phase, timing,
                            );
                        }
                        (Some(authored_deferral::Phase::First), Some(_)) => {
                            child::Launch::ObjectCheckpoint {
                                python,
                                checkpoint: None,
                            }
                        }
                        (Some(authored_deferral::Phase::Continuation(bytes)), Some(_)) => {
                            child::Launch::ObjectCheckpoint {
                                python,
                                checkpoint: Some(bytes),
                            }
                        }
                        _ => child::Launch::Direct(python),
                    };
                    if let Some(contract) = graph.assets.get(&entry.task.name) {
                        return execute_recorded(
                            &store,
                            launch,
                            entry,
                            &claim,
                            timing,
                            cas,
                            graph.objects.as_ref(),
                            contract,
                        );
                    }
                    execute(
                        &store,
                        launch,
                        entry,
                        &claim,
                        timing,
                        cas,
                        graph.objects.as_ref(),
                    )
                };
                let prepare = |timing: Preparation<'_>| {
                    let result = prepare(timing)?;
                    let artifact = matches!(
                        &result,
                        AttemptResult::Finished(ReturnValue::Artifact(_), _)
                    );
                    Ok((result, artifact))
                };
                wire::take_report();
                let prepared = match &store {
                    WorkerDb::Standard(_) => prepare_budgeted(
                        control.as_mut(),
                        &claim,
                        started,
                        entry.task.deadline_at_ms,
                        graph.budgets,
                        prepare,
                    ),
                    WorkerDb::Postgres(worker) => {
                        worker.supervise(&claim, started, entry.task.deadline_at_ms, stop, prepare)
                    }
                };
                if let Ok((result, _)) = &prepared {
                    store.stage_attempt_report(&claim.fence, result);
                }
                let ended = match prepared {
                    Ok((AttemptResult::Deferred { delay_ms, bytes }, timing)) => {
                        store.defer(&claim.fence, delay_ms, &bytes, timing)
                    }
                    Ok((result, timing)) => {
                        let retry = if matches!(&result, AttemptResult::Retryable) {
                            timing.check().and_then(|()| {
                                store
                                    .record_preview_retry(&claim.fence, timing)
                                    .map_err(|error| timing.unconfirmed(error))
                            })
                        } else {
                            Ok(false)
                        };
                        match retry {
                            Ok(true) => Ok(()),
                            Ok(false) if matches!(result, AttemptResult::Recorded(_)) => {
                                let AttemptResult::Recorded(bundle) = result else {
                                    return Err(Error::Contract);
                                };
                                finish_recorded(&mut store, &claim, &bundle, cas, timing)
                            }
                            Ok(false) => {
                                let (value, stage, limit) = match result {
                                    AttemptResult::Recorded(_) => return Err(Error::Contract),
                                    AttemptResult::Finished(value, limit) => {
                                        (Some(value), None, limit)
                                    }
                                    AttemptResult::Failed(stage) => (None, stage, None),
                                    AttemptResult::Retryable => (None, None, None),
                                    AttemptResult::Deferred { .. } => return Err(Error::Contract),
                                };
                                finish(&mut store, &claim, value, stage, cas, limit, timing)
                                    .map(|_| ())
                            }
                            Err(error) if renewable => Err(error),
                            // Legacy callers also must not cancel an unconfirmed
                            // retry record by invocation.
                            Err(error) => return Err(error),
                        }
                    }
                    Err(error) => Err(error),
                };
                // A report not recorded with its attempt's end is not kept.
                store.clear_attempt_report();
                ended
            };
            if let Err(error) = result {
                if postgres
                    && named_acceptance.is_none()
                    && revision.is_none()
                    && deferral.is_none()
                    && !managed
                    && !store.retired()
                {
                    // Unconfigured scalar PostgreSQL, as on SQLite: no
                    // completion is unconfirmed (a lost or failed body, or a
                    // definitive stale refusal) and this worker's renewal and
                    // acceptance owners are intact. Leave this fence alone;
                    // under Hold, expiry cannot admit a repeat. Other ready
                    // tasks still finish while native expiry settles it.
                    exchange_error = Some(error);
                    break;
                }
                if postgres || named_acceptance.is_some() {
                    // The bounded owner retires. The cohort only stops other
                    // workers when this was not a definitive stale refusal.
                    return Ok(Some(error));
                }
                if deferral.is_some()
                    || managed
                    || (renewable && matches!(error, Error::CompletionUnknown))
                {
                    // Neither repeat the mutation nor cancel by invocation:
                    // the commit may have landed, and a different fence may
                    // already own recovery. Expiry holds unresolved attempts.
                    stop.store(true, Ordering::Relaxed);
                    return Ok(Some(error));
                }
                if renewable {
                    // No completion was issued. Leave this fence alone; under
                    // Hold, expiry cannot admit a repeat. Other ready scalar
                    // tasks can still finish while native expiry settles it.
                    exchange_error = Some(error);
                    break;
                }
                // No more authority is granted after an uncertain exchange or
                // acceptance error. Cancellation of a claim preserves the hold;
                // if acceptance already committed, its receipt stays unchanged.
                if revision.is_some() {
                    stop.store(true, Ordering::Relaxed);
                }
                store.cancel(&id)?;
                if revision.is_some() {
                    return Ok(Some(error));
                }
                exchange_error = Some(error);
            }
            if graph.stop_after_attempt {
                return Ok(exchange_error);
            }
            break; // consult native readiness again after every attempt
        }
        if ran {
            // Read this page window again: an attempt may have made more of
            // it ready. Work behind the cursor is found by the next sweep.
            ran_in_sweep = true;
        } else {
            ready_after = next_ready;
            if ready_after.is_some() {
                // An empty or filtered page may still have a scanned frontier.
                // Exhaust the sweep before asking whether the cohort can drain.
                continue;
            }
            if std::mem::take(&mut ran_in_sweep) {
                // This sweep made progress; attempts may have readied work
                // behind its cursor. Start the next sweep immediately.
                continue;
            }
            let has_work = if let Some(pin) = &graph.mapped_sink {
                let WorkerDb::Standard(store) = &store else {
                    return Err(Error::Contract);
                };
                mapped_window::has_work(store.sqlite()?, pin)?
            } else {
                match deferred_graph_has_work {
                    Some(has_work) => has_work,
                    None => match (named_revision, &mut store) {
                        (Some(revision), WorkerDb::Standard(store)) if S::ORDINARY_RENEWAL => store
                            .sqlite()?
                            .local_named_has_work_except(revision, offline_only)?,
                        (_, store) => store.has_work(offline_only)?,
                    },
                }
            };
            if !has_work {
                return Ok(exchange_error);
            }
            thread::sleep(Duration::from_millis(20));
        }
    }
}

/// Run each recorded, unused deliberate repeat of an ordinary once task
/// exactly through its native fence: reserve the recorded replacement, take
/// a fresh gate grant, run the original's body on the original's pinned
/// inputs and accept the result on the replacement fence. Native acceptance
/// makes the original adopt that result. A lost or uncertain replacement
/// stays held; nothing here retries or cancels it.
fn run_once_replacements<S>(store: &mut S, python: &Path, graph: &Graph<'_>) -> Result<()>
where
    S: OnceReplacementStore,
    Error: From<S::Error>,
{
    let pending = store.pending_once_repeats()?;
    // A cancelled run starts no work, including a recorded repeat.
    if pending.is_empty() || store.once_run_cancelled()? {
        return Ok(());
    }
    let worker = store.register_worker("local-once-replacement")?;
    for decision in pending {
        let original = &decision.original.summary.invocation;
        let entry = graph
            .by_name
            .get(original.task.as_str())
            .map(|&index| &graph.entries[index])
            .filter(|entry| entry.invocation.id == *original && entry.task.once.is_some())
            .ok_or(Error::Native)?;
        let inputs = store.once_replacement_inputs(original)?;
        let started = Instant::now();
        let lease_until_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| Error::Native)?
            .as_millis() as i64
            + i64::from(child::LEASE_MS);
        let Some(fence) = store.reserve_once_recovery(&decision, &worker, child::LEASE_MS)? else {
            continue;
        };
        if fence.invocation != decision.replacement || !store.authorize_gated_dispatch(&fence)? {
            // No grant: nothing may run. The reservation stays held.
            continue;
        }
        // Inputs and the child launch use the original's exact plan entry;
        // only acceptance uses the replacement's fence.
        let input_claim = Admission {
            fence: flow_model::native_task::Fence {
                invocation: original.clone(),
                ..fence.clone()
            },
            invocation: entry.invocation.clone(),
            lease_until_ms,
            predecessors: inputs,
        };
        let result = execute(
            &*store,
            child::Launch::Direct(python),
            entry,
            &input_claim,
            Preparation::Legacy(started),
            None,
            None,
        )?;
        let (value, stage) = match result {
            AttemptResult::Finished(value, _) => (Some(value), None),
            AttemptResult::Failed(stage) => (None, stage),
            // A deliberate repeat is one attempt; a classified retry is a failure.
            AttemptResult::Retryable => (None, None),
            AttemptResult::Deferred { .. } | AttemptResult::Recorded(_) => {
                return Err(Error::Contract);
            }
        };
        let claim = Admission {
            fence,
            invocation: entry.invocation.clone(),
            lease_until_ms,
            predecessors: vec![],
        };
        finish(
            store,
            &claim,
            value,
            stage,
            None,
            None,
            Publication::Legacy(started),
        )?;
    }
    Ok(())
}

/// The native reads that a deliberate ordinary once replacement run needs
/// besides its fenced reservation, gate grant and acceptance.
trait OnceReplacementStore: PreviewStore + flow_model::once_recovery::OnceReplacementCommands {
    fn pending_once_repeats(&self) -> Result<Vec<flow_model::once_recovery::OnceRecoveryRequest>>;
    fn once_replacement_inputs(&self, original: &InvocationId) -> Result<Vec<PredecessorEvidence>>;
    fn once_run_cancelled(&self) -> Result<bool>;
}

impl OnceReplacementStore for SqliteTaskStore {
    fn pending_once_repeats(&self) -> Result<Vec<flow_model::once_recovery::OnceRecoveryRequest>> {
        Ok(self.pending_preview_once_repeats()?)
    }

    fn once_replacement_inputs(&self, original: &InvocationId) -> Result<Vec<PredecessorEvidence>> {
        Ok(self.preview_once_replacement_inputs(original)?)
    }

    fn once_run_cancelled(&self) -> Result<bool> {
        Ok(self.local_preview_run_cancellation()?.is_some())
    }
}

impl OnceReplacementStore for PostgresTasks {
    fn pending_once_repeats(&self) -> Result<Vec<flow_model::once_recovery::OnceRecoveryRequest>> {
        Ok(self.pending_preview_once_repeats()?)
    }

    fn once_replacement_inputs(&self, original: &InvocationId) -> Result<Vec<PredecessorEvidence>> {
        Ok(self.preview_once_replacement_inputs(original)?)
    }

    fn once_run_cancelled(&self) -> Result<bool> {
        // The native reservation refuses a replacement under a run-wide
        // cancellation in its own transaction.
        Ok(false)
    }
}

fn check_claim(entry: &Entry<'_>, claim: &Admission) -> Result<()> {
    if claim.invocation != entry.invocation
        || claim.fence.invocation != entry.invocation.id
        || !claim
            .predecessors
            .iter()
            .map(|e| &e.task)
            .eq(&entry.predecessors)
    {
        return Err(Error::Native);
    }
    Ok(())
}

fn object_reference(bundle: &ResultBundle) -> Result<&flow_model::artifact_ref::ArtifactRef> {
    match bundle.proposal() {
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(reference)),
            outputs,
            checks,
        } if outputs.is_empty() && checks.is_empty() => Ok(reference),
        _ => Err(Error::Native),
    }
}

enum AttemptResult {
    Finished(ReturnValue, Option<u64>),
    /// An ordinary asset task's durable outputs and check verdicts.
    Recorded(ResultBundle),
    Failed(Option<AttemptFailure>),
    Retryable,
    Deferred {
        delay_ms: u32,
        bytes: Vec<u8>,
    },
}

#[derive(Clone, Copy)]
enum Preparation<'a> {
    Legacy(Instant),
    Renewing(&'a lease::Watch<'a>),
}

impl Preparation<'_> {
    fn check(self) -> Result<()> {
        match self {
            Self::Legacy(_) => Ok(()),
            Self::Renewing(watch) => watch.check(),
        }
    }

    fn staging_deadline(self) -> Instant {
        match self {
            Self::Legacy(started) => started + lease::STAGING_LIMIT,
            // Each staging step has the plan's own staging budget.
            Self::Renewing(watch) => {
                Instant::now() + Duration::from_millis(u64::from(watch.budgets().staging_ms))
            }
        }
    }
}

fn prepare_attempt<T>(
    control: Option<&mut (impl TaskCommands + Send)>,
    claim: &Admission,
    started: Instant,
    cutoff: Option<i64>,
    prepare: impl FnOnce(Preparation<'_>) -> Result<(T, bool)>,
) -> Result<(T, Publication)> {
    prepare_budgeted(
        control,
        claim,
        started,
        cutoff,
        PreviewBudgets::DEFAULT,
        prepare,
    )
}

/// Prepare one attempt under the plan's task, exchange and staging budgets.
fn prepare_budgeted<T>(
    control: Option<&mut (impl TaskCommands + Send)>,
    claim: &Admission,
    started: Instant,
    cutoff: Option<i64>,
    budgets: PreviewBudgets,
    prepare: impl FnOnce(Preparation<'_>) -> Result<(T, bool)>,
) -> Result<(T, Publication)> {
    if let Some(control) = control {
        let ((result, artifact), window) =
            lease::supervise(control, claim, started, budgets, |watch| {
                prepare(Preparation::Renewing(watch))
            })?;
        let window = window.for_completion(control, claim, cutoff, artifact)?;
        Ok((result, Publication::Fenced(window)))
    } else {
        let (result, _) = prepare(Preparation::Legacy(started))?;
        Ok((result, Publication::Legacy(started)))
    }
}

fn execute(
    store: &impl PredecessorReader,
    launch: child::Launch<'_>,
    entry: &Entry<'_>,
    claim: &Admission,
    timing: Preparation<'_>,
    cas: Option<ObjectStore<'_>>,
    objects: Option<&ObjectPlan>,
) -> Result<AttemptResult> {
    let reply = exchange(store, launch, entry, claim, timing, cas, objects, |_| ())?;
    let deadline = timing.staging_deadline();
    match reply {
        StagedReply::Object(stage, size, limit) => {
            let cas = cas.ok_or(Error::Artifact)?;
            Ok(
                match stage
                    .freeze(limit, size)
                    .and_then(|prefix| prefix.store(cas, deadline))
                {
                    Ok(reference) => {
                        AttemptResult::Finished(ReturnValue::Artifact(reference), Some(limit))
                    }
                    Err(stage) => AttemptResult::Failed(Some(AttemptFailure::Object(stage))),
                },
            )
        }
        StagedReply::Other(AttemptReply::ObjectFailed(stage)) => {
            Ok(AttemptResult::Failed(Some(AttemptFailure::Object(stage))))
        }
        StagedReply::Other(AttemptReply::ResourceFailed(stage))
            if !entry.task.resources.is_empty() =>
        {
            // The shared worker also serves specialized roots whose terminal
            // contracts only carry a generic failure.
            Ok(AttemptResult::Failed(
                (claim.fence.invocation.run == RUN).then_some(AttemptFailure::Resource(stage)),
            ))
        }
        StagedReply::Other(AttemptReply::Succeeded(value)) => Ok(AttemptResult::Finished(
            stage_wire_return(value, cas, deadline)?,
            None,
        )),
        StagedReply::Other(AttemptReply::Failed) => Ok(AttemptResult::Failed(None)),
        StagedReply::Other(AttemptReply::Retryable) => Ok(AttemptResult::Retryable),
        StagedReply::Other(AttemptReply::Deferred { delay_ms, bytes })
            if matches!(
                launch,
                child::Launch::ObjectCheckpoint {
                    checkpoint: None,
                    ..
                }
            ) =>
        {
            Ok(AttemptResult::Deferred { delay_ms, bytes })
        }
        _ => Err(Error::Child),
    }
}

/// Run an ordinary asset task: its reply names the produced declared keys
/// and any check verdicts. All bytes are durable in the local artifact root
/// before the one proposal naming them is built; a declared check without a
/// reported result is recorded as not run.
#[allow(clippy::too_many_arguments)]
fn execute_recorded(
    store: &impl PredecessorReader,
    launch: child::Launch<'_>,
    entry: &Entry<'_>,
    claim: &Admission,
    timing: Preparation<'_>,
    cas: Option<ObjectStore<'_>>,
    objects: Option<&ObjectPlan>,
    contract: &flow_model::result_bundle::AssetOutputContract,
) -> Result<AttemptResult> {
    let checks = entry.task.checks.keys().map(String::as_str).collect();
    let reply = exchange(
        store,
        launch,
        entry,
        claim,
        timing,
        cas,
        objects,
        |request| {
            request.recorded_assets = Some(wire::RecordedAssets {
                assets: &entry.task.assets,
                subset: entry.task.subsettable,
                checks,
            });
        },
    )?;
    let (outputs, verdicts) = match reply {
        StagedReply::Other(AttemptReply::Recorded(outputs, verdicts)) => (outputs, verdicts),
        StagedReply::Other(AttemptReply::Failed) => return Ok(AttemptResult::Failed(None)),
        StagedReply::Other(AttemptReply::ObjectFailed(stage)) if objects.is_some() => {
            return Ok(AttemptResult::Failed(Some(AttemptFailure::Object(stage))));
        }
        StagedReply::Other(AttemptReply::ResourceFailed(stage))
            if !entry.task.resources.is_empty() =>
        {
            return Ok(AttemptResult::Failed(Some(AttemptFailure::Resource(stage))));
        }
        _ => return Err(Error::Child),
    };
    let local = cas.and_then(ObjectStore::local).ok_or(Error::Artifact)?;
    let deadline = timing.staging_deadline();
    let references = outputs
        .into_iter()
        .map(|(asset, bytes)| {
            timing.check()?;
            let reference = local
                .install(bytes.as_slice(), wire::MAX_ARTIFACT_BYTES as u64, deadline)
                .map_err(|_| Error::Artifact)?;
            Ok((asset, reference))
        })
        .collect::<Result<BTreeMap<_, _>>>()?;
    // A reply outside the pinned keys, completeness or checks is a child
    // contract error, never a partial success.
    let bundle = contract
        .bundle(
            NAMESPACE,
            &format!("local:{}", claim.fence.attempt),
            references,
            &verdicts,
        )
        .map_err(|_| Error::Child)?;
    Ok(AttemptResult::Recorded(bundle))
}

#[allow(clippy::too_many_arguments)]
fn exchange<'a>(
    store: &impl PredecessorReader,
    launch: child::Launch<'_>,
    entry: &'a Entry<'a>,
    claim: &'a Admission,
    timing: Preparation<'_>,
    cas: Option<ObjectStore<'_>>,
    objects: Option<&'a ObjectPlan>,
    configure: impl FnOnce(&mut Request<'a>),
) -> Result<StagedReply> {
    check_claim(entry, claim)?;
    let deadline = timing.staging_deadline();
    let mut inline: BTreeMap<_, _> = entry
        .retained
        .iter()
        .map(|(name, value)| (name.as_str(), value.clone()))
        .collect();
    let mut references: BTreeMap<_, _> = entry
        .retained_objects
        .iter()
        .map(|(name, reference)| (name.as_str(), reference.clone()))
        .collect();
    for evidence in &claim.predecessors {
        timing.check()?;
        // Control-only edges carry no result data.
        let with_data = entry
            .task
            .inputs
            .values()
            .any(|upstream| upstream == &evidence.task);
        let Some(bundle) = store.predecessor(
            claim,
            evidence,
            entry.task.terminal_rule(),
            with_data,
            timing,
        )?
        else {
            continue;
        };
        if objects.is_some_and(|plan| plan.outputs.contains_key(&evidence.task)) {
            references.insert(evidence.task.as_str(), object_reference(&bundle)?.clone());
        } else {
            let value = if let Some(reference) = preview_artifact(&bundle) {
                if objects.is_some() {
                    return Err(Error::Native);
                }
                read_artifact(cas, reference, deadline)?
            } else {
                WireValue::Scalar(Scalar::from_bundle(&bundle)?)
            };
            inline.insert(evidence.task.as_str(), value);
        }
    }
    stage_and_exchange(
        entry,
        (inline, references),
        objects,
        cas.map(ObjectStore::resolver),
        deadline,
        (|| timing.check(), |_, _| Ok(())),
        |mut request, descriptors| {
            configure(&mut request);
            match timing {
                Preparation::Legacy(started) => child::run_launched(
                    launch,
                    &request,
                    descriptors,
                    started,
                    claim.lease_until_ms,
                ),
                Preparation::Renewing(watch) => {
                    child::run_renewed(launch, &request, descriptors, watch)
                }
            }
        },
    )
}

type ResolvedInputs<'a> = (
    BTreeMap<&'a str, WireValue>,
    BTreeMap<&'a str, flow_model::artifact_ref::ArtifactRef>,
);

enum StagedReply {
    Object(object_io::StagedObject, u64, u64),
    Other(AttemptReply),
}

fn stage_and_exchange<'a>(
    entry: &'a Entry<'a>,
    (inline, references): ResolvedInputs<'a>,
    objects: Option<&'a ObjectPlan>,
    resolver: Option<object_io::InputResolver<'_>>,
    deadline: Instant,
    (check, verify_input): (
        impl Fn() -> Result<()>,
        impl Fn(&str, &flow_model::artifact_ref::ArtifactRef) -> Result<()>,
    ),
    run: impl FnOnce(Request<'a>, Vec<std::os::fd::OwnedFd>) -> Result<AttemptReply>,
) -> Result<StagedReply> {
    use object_io::StagedObject;
    let failure = |stage| Ok(StagedReply::Other(AttemptReply::ObjectFailed(stage)));
    let mut stages = BTreeMap::new();
    let mut remaining = admission::MAX_INPUT_STAGE_BYTES;
    for (producer, reference) in &references {
        check()?;
        let codec = objects
            .and_then(|plan| plan.outputs.get(*producer))
            .ok_or(Error::Native)?;
        let Some(left) = remaining.checked_sub(reference.byte_count()) else {
            return failure(ObjectFailure::SizeLimit);
        };
        remaining = left;
        let Ok(stage) = StagedObject::input(
            resolver.ok_or(Error::Artifact)?,
            reference,
            codec.max_bytes,
            deadline,
        ) else {
            return failure(ObjectFailure::InputRead);
        };
        verify_input(producer, reference)?;
        stages.insert(*producer, (stage, codec));
    }
    check()?;
    let mut inputs = BTreeMap::new();
    let mut files = BTreeMap::new();
    let mut descriptors = Vec::new();
    for (name, upstream) in &entry.task.inputs {
        if let Some((stage, codec)) = stages.get(upstream.as_str()) {
            if descriptors.len() == child::MAX_STAGE_INPUTS {
                return Err(Error::Native);
            }
            let Ok(fd) = stage.reader() else {
                return failure(ObjectFailure::InputRead);
            };
            files.insert(
                name.as_str(),
                wire::ObjectFile {
                    slot: descriptors.len(),
                    size: Some(references[upstream.as_str()].byte_count()),
                    codec,
                },
            );
            descriptors.push(fd);
        } else {
            inputs.insert(
                name.as_str(),
                inline.get(upstream.as_str()).ok_or(Error::Native)?.clone(),
            );
        }
    }
    drop(stages); // the independent read-only descriptions now own the copies
    let output_slot = descriptors.len();
    let output = if let Some(codec) = &entry.task.output_codec {
        let Ok(stage) = StagedObject::output(codec.max_bytes) else {
            return failure(ObjectFailure::OutputWrite);
        };
        let Ok(fd) = stage.writer() else {
            return failure(ObjectFailure::OutputWrite);
        };
        descriptors.push(fd);
        Some((stage, codec))
    } else {
        None
    };
    let request = Request {
        version: 1,
        source: entry.source,
        task: &entry.task.name,
        inputs,
        object_io: objects.map(|_| wire::ObjectIo {
            inputs: files,
            outputs: BTreeMap::new(),
            codec_origins: &[],
            output: output.as_ref().map(|(_, codec)| wire::ObjectFile {
                slot: output_slot,
                size: None,
                codec,
            }),
        }),
        artifacts: objects.is_none() && resolver.is_some(),
        materialization_assets: &[],
        materialization_slots: None,
        requested_asset: None,
        requested_assets: None,
        completed_empty: false,
        empty_asset: None,
        recorded_assets: None,
    };
    let reply = run(request, descriptors)?;
    check()?;
    match reply {
        AttemptReply::Object(size) => {
            let (stage, codec) = output.ok_or(Error::Child)?;
            Ok(StagedReply::Object(stage, size, codec.max_bytes))
        }
        reply => Ok(StagedReply::Other(reply)),
    }
}

trait PredecessorReader {
    fn predecessor(
        &self,
        claim: &Admission,
        evidence: &PredecessorEvidence,
        rule: Option<TerminalRule>,
        with_data: bool,
        timing: Preparation<'_>,
    ) -> Result<Option<ResultBundle>>;
}

impl<S: PreviewStore> PredecessorReader for S
where
    Error: From<S::Error>,
{
    fn predecessor(
        &self,
        claim: &Admission,
        evidence: &PredecessorEvidence,
        rule: Option<TerminalRule>,
        with_data: bool,
        _timing: Preparation<'_>,
    ) -> Result<Option<ResultBundle>> {
        verify_predecessor(self, claim, evidence, rule)?;
        with_data
            .then(|| predecessor_bundle(self, evidence))
            .transpose()
    }
}

fn verify_predecessor<S: PreviewStore>(
    store: &S,
    claim: &Admission,
    evidence: &PredecessorEvidence,
    rule: Option<TerminalRule>,
) -> Result<()>
where
    Error: From<S::Error>,
{
    let receipt = store
        .lookup(&evidence.commit)?
        .ok_or(Error::Native)?
        .completion;
    verify_predecessor_receipt(&receipt, claim, evidence, rule)
}

fn verify_predecessor_receipt(
    receipt: &Completion,
    claim: &Admission,
    evidence: &PredecessorEvidence,
    rule: Option<TerminalRule>,
) -> Result<()> {
    let id = &receipt.fence.invocation;
    // Accepted history retains its original fence, even after restore.
    let accepted = match receipt.status {
        OutcomeStatus::Succeeded => true,
        // A join settles on a definitive scalar failure or managed-object
        // stage failure, as the native claim decided.
        OutcomeStatus::Failed => {
            rule.is_some_and(TerminalRule::accepts_failed_parent)
                && (receipt.outcome == failed_outcome()
                    || ObjectFailure::from_digest(&receipt.outcome).is_some())
        }
    };
    if receipt.commit != evidence.commit
        || !accepted
        || receipt.outcome != evidence.outcome
        || receipt.fence.deployment.namespace != claim.fence.deployment.namespace
        || id.run != claim.invocation.id.run
        || id.revision != claim.invocation.id.revision
        || id.task != evidence.task
    {
        return Err(Error::Native);
    }
    Ok(())
}

fn predecessor_bundle<S: PreviewStore>(
    store: &S,
    evidence: &PredecessorEvidence,
) -> Result<ResultBundle> {
    let bundle = store
        .lookup_bundle(&evidence.commit)?
        .ok_or(Error::Native)?;
    verify_predecessor_bundle(&bundle, evidence)?;
    Ok(bundle)
}

fn verify_predecessor_bundle(bundle: &ResultBundle, evidence: &PredecessorEvidence) -> Result<()> {
    if bundle.outcome_digest() != evidence.outcome {
        return Err(Error::Native);
    }
    Ok(())
}

fn stage_wire_return(
    value: WireValue,
    cas: Option<ObjectStore<'_>>,
    deadline: Instant,
) -> Result<ReturnValue> {
    match value {
        WireValue::Scalar(value) => Ok(value.into_return()),
        value => {
            let bytes = value.into_bytes().ok_or(Error::Artifact)?;
            cas.and_then(ObjectStore::local)
                .ok_or(Error::Artifact)?
                .install(bytes.as_slice(), MAX_ARTIFACT_BYTES, deadline)
                .map(ReturnValue::Artifact)
                .map_err(|_| Error::Artifact)
        }
    }
}

#[cfg(test)]
fn accept_return<S: PreviewStore>(
    store: &mut S,
    claim: &Admission,
    value: Option<WireValue>,
    cas: Option<ObjectStore<'_>>,
    started: Instant,
) -> Result<Option<flow_model::artifact_ref::ArtifactRef>>
where
    Error: From<S::Error>,
{
    let deadline = started + Duration::from_secs(30);
    let value = value
        .map(|value| stage_wire_return(value, cas, deadline))
        .transpose()?;
    finish(
        store,
        claim,
        value,
        None,
        cas,
        None,
        Publication::Legacy(started),
    )
}

#[derive(Clone, Copy)]
enum Publication {
    Legacy(Instant),
    Fenced(lease::Window),
}

impl Publication {
    fn check(self) -> Result<()> {
        match self {
            Self::Legacy(_) => Ok(()),
            Self::Fenced(window) => window.check(),
        }
    }

    fn verification_deadline(self) -> Instant {
        match self {
            Self::Legacy(started) => started + lease::STAGING_LIMIT,
            Self::Fenced(window) => window.verification_deadline(),
        }
    }

    fn unconfirmed(self, error: impl Into<Error>) -> Error {
        match (self, error.into()) {
            (Self::Legacy(_), error) => error,
            // A native stale-fence rejection is definitive. Never turn it
            // into a lost acknowledgement or cancel by invocation.
            (Self::Fenced(_), Error::CompletionStale) => Error::CompletionStale,
            (Self::Fenced(_), _) => Error::CompletionUnknown,
        }
    }

    fn confirm(
        self,
        store: &impl OutcomeWriter,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        response: Result<flow_model::native_task::Receipt>,
    ) -> Result<()> {
        self.confirm_exact(completion, response, || {
            store.retains_original(completion, bundle)
        })
    }

    fn confirm_exact(
        self,
        completion: &Completion,
        response: Result<flow_model::native_task::Receipt>,
        retained: impl FnOnce() -> bool,
    ) -> Result<()> {
        let error = match response {
            Ok(receipt) if receipt.completion == *completion => return Ok(()),
            Ok(_) => Error::Native,
            Err(error) => error,
        };
        let error = self.unconfirmed(error);
        if matches!(error, Error::CompletionUnknown) && retained() {
            return Ok(());
        }
        // Absence, mismatch, or an unreadable store never proves that the
        // original transaction cannot commit. Do not retry or cancel here.
        Err(error)
    }
}

trait OutcomeWriter {
    fn write_outcome(
        &mut self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        artifact: Option<(ObjectStore<'_>, Option<u64>)>,
        timing: Publication,
    ) -> Result<flow_model::native_task::Receipt>;

    fn retains_original(&self, completion: &Completion, bundle: Option<&ResultBundle>) -> bool;
}

impl<S: PreviewStore> OutcomeWriter for S
where
    Error: From<S::Error>,
{
    fn write_outcome(
        &mut self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        artifact: Option<(ObjectStore<'_>, Option<u64>)>,
        timing: Publication,
    ) -> Result<flow_model::native_task::Receipt> {
        match (bundle, artifact) {
            (Some(bundle), Some((cas, limit))) => self.complete_artifact(
                completion,
                bundle,
                cas.local().ok_or(Error::Artifact)?,
                limit,
                timing.verification_deadline(),
            ),
            (Some(bundle), None) => self.complete_bundle(completion, bundle),
            (None, _) => self.complete(completion).map_err(Error::from),
        }
    }

    fn retains_original(&self, completion: &Completion, bundle: Option<&ResultBundle>) -> bool {
        self.retains_exact_completion(completion, bundle)
    }
}

/// Accept an ordinary asset task's proposal against its pinned contract.
fn finish_recorded<S: PreviewStore>(
    store: &mut WorkerDb<S>,
    claim: &Admission,
    bundle: &ResultBundle,
    cas: Option<ObjectStore<'_>>,
    timing: Publication,
) -> Result<()>
where
    Error: From<S::Error>,
{
    let completion = Completion {
        fence: claim.fence.clone(),
        commit: format!("local:{}", claim.fence.attempt),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    timing.check()?;
    let local = cas.and_then(ObjectStore::local).ok_or(Error::Artifact)?;
    let response = store.write_assets(&completion, bundle, local, timing);
    timing.confirm_exact(&completion, response, || {
        store.retains_assets(&completion, bundle)
    })
}

fn finish(
    store: &mut impl OutcomeWriter,
    claim: &Admission,
    value: Option<ReturnValue>,
    stage: Option<AttemptFailure>,
    cas: Option<ObjectStore<'_>>,
    object_limit: Option<u64>,
    timing: Publication,
) -> Result<Option<flow_model::artifact_ref::ArtifactRef>> {
    let artifact = match &value {
        Some(ReturnValue::Artifact(reference)) => Some(reference.clone()),
        _ => None,
    };
    let bundle = value
        .map(|returned| {
            ResultBundle::new(
                NAMESPACE,
                ProposedOutcome::Succeeded {
                    returned: Some(returned),
                    outputs: vec![],
                    checks: vec![],
                },
            )
        })
        .transpose()
        .map_err(|_| Error::Native)?;
    let completion = Completion {
        fence: claim.fence.clone(),
        commit: format!("local:{}", claim.fence.attempt),
        status: if bundle.is_some() {
            OutcomeStatus::Succeeded
        } else {
            OutcomeStatus::Failed
        },
        outcome: bundle.as_ref().map_or_else(
            || stage.map_or_else(failed_outcome, AttemptFailure::digest),
            ResultBundle::outcome_digest,
        ),
    };
    timing.check()?;
    let stored_artifact = if artifact.is_some() {
        Some((cas.ok_or(Error::Artifact)?, object_limit))
    } else {
        None
    };
    let response = store.write_outcome(&completion, bundle.as_ref(), stored_artifact, timing);
    if matches!(response, Err(Error::Artifact))
        && stored_artifact.is_some()
        && object_limit.is_some()
    {
        // Only a definite storage refusal can become a known stage failure.
        return finish(
            store,
            claim,
            None,
            Some(AttemptFailure::Object(ObjectFailure::OutputWrite)),
            cas,
            None,
            timing,
        );
    }
    timing.confirm(store, &completion, bundle.as_ref(), response)?;
    Ok(artifact)
}

#[derive(Serialize)]
struct CancellationReport {
    version: u8,
    task: String,
    disposition: Disposition,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Disposition {
    CancelledBeforeDispatch,
    Held,
    AlreadyAccepted,
    /// Only within a run-wide report: the dispatched attempt stays fenced
    /// with its assessed exclusion released; it is not a cancelled task.
    ExclusionReleased,
}

impl Disposition {
    fn of(cancellation: Cancellation) -> Self {
        match cancellation {
            Cancellation::CancelledBeforeDispatch => Self::CancelledBeforeDispatch,
            Cancellation::AlreadyAccepted => Self::AlreadyAccepted,
            Cancellation::ExclusionReleased => Self::ExclusionReleased,
            // Never reached through a committed run intent; report it as
            // unresolved rather than as a cancellation.
            Cancellation::HeldForRecovery | Cancellation::NotFound => Self::Held,
        }
    }
}

#[derive(Serialize)]
struct RunCancellationAck {
    version: u8,
    #[serde(flatten)]
    cancellation: RunCancellationReport,
}

/// The run-wide intent is always reported with each task's native winner.
/// Its outcome is `cancelled` only when no task was ever dispatched.
#[derive(Serialize)]
struct RunCancellationReport {
    scope: &'static str,
    outcome: &'static str,
    tasks: BTreeMap<String, Disposition>,
}

impl RunCancellationReport {
    fn new(cancellation: &RunCancellation) -> Self {
        Self {
            scope: "run",
            outcome: match cancellation.outcome() {
                RunCancellationOutcome::Cancelled => "cancelled",
                RunCancellationOutcome::Unresolved => "unresolved",
                RunCancellationOutcome::PartiallyCompleted => "partially_completed",
                RunCancellationOutcome::AlreadyCompleted => "already_completed",
            },
            tasks: cancellation
                .tasks
                .iter()
                .map(|(task, outcome)| (task.clone(), Disposition::of(*outcome)))
                .collect(),
        }
    }
}

#[derive(Serialize)]
struct Report {
    version: u8,
    tasks: BTreeMap<String, Outcome>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    follow_ups: TerminalRules,
    #[serde(skip_serializing_if = "Option::is_none")]
    rerun: Option<RerunReport>,
    #[serde(skip_serializing_if = "Option::is_none")]
    placement_revision: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    keyed_children: Option<KeyedChildInspection>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cancellation: Option<RunCancellationReport>,
    /// The plan's recorded budgets, shown only when the plan configured them.
    #[serde(skip_serializing_if = "Option::is_none")]
    budgets: Option<PreviewBudgets>,
}

#[derive(Serialize)]
struct DryRunReport {
    version: u8,
    rerun: RerunReport,
}

#[derive(Serialize)]
struct RerunReport {
    parent: Deployment,
    parent_revision: String,
    revision: String,
    selected: Vec<String>,
    reused: BTreeMap<String, BTreeMap<String, ReusedReceipt>>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    recomputed: BTreeMap<String, PriorArtifactReceipt>,
    #[serde(skip_serializing_if = "Option::is_none")]
    repair: Option<PreviewRepair>,
    #[serde(skip_serializing_if = "Option::is_none")]
    asset_selection: Option<PreviewAssetSelection>,
    #[serde(skip_serializing_if = "Option::is_none")]
    objects: Option<ObjectPlan>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    retained_objects: BTreeMap<String, serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    named_input: Option<NamedInputReport>,
}

#[derive(Serialize)]
struct NamedInputReport {
    parameter: String,
    slot: String,
    original_failure: ReusedReceipt,
}

#[derive(Serialize)]
struct ReusedReceipt {
    commit: String,
    outcome: String,
}

#[derive(Serialize)]
struct PriorArtifactReceipt {
    commit: String,
    outcome: String,
    artifact: serde_json::Value,
}

impl RerunReport {
    fn new(link: &PreviewRerun) -> Result<Self> {
        let retained_objects = link
            .tasks
            .iter()
            .flat_map(|task| &task.retained)
            .filter(|(producer, _)| {
                link.objects
                    .as_ref()
                    .is_some_and(|p| p.outputs.contains_key(*producer))
            })
            .map(|(producer, receipt)| (producer.clone(), receipt.value.clone()))
            .collect();
        Ok(Self {
            objects: link.objects.clone(),
            retained_objects,
            named_input: link.named_input.as_ref().map(|pin| NamedInputReport {
                parameter: pin.parameter().into(),
                slot: pin.slot().into(),
                original_failure: ReusedReceipt {
                    commit: pin.failed_consumer().commit.clone(),
                    outcome: pin.failed_consumer().outcome.clone(),
                },
            }),
            repair: link.repair.clone(),
            asset_selection: link.asset_selection.clone(),
            parent: link.parent.clone(),
            parent_revision: link.parent_revision.clone(),
            revision: link.revision()?,
            selected: link.tasks.iter().map(|task| task.name.clone()).collect(),
            recomputed: link
                .recomputed
                .iter()
                .map(|(task, receipt)| {
                    (
                        task.clone(),
                        PriorArtifactReceipt {
                            commit: receipt.commit.clone(),
                            outcome: receipt.outcome.clone(),
                            artifact: receipt.value.clone(),
                        },
                    )
                })
                .collect(),
            reused: link
                .tasks
                .iter()
                .filter(|task| !task.retained.is_empty())
                .map(|task| {
                    (
                        task.name.clone(),
                        task.retained
                            .iter()
                            .map(|(producer, receipt)| {
                                (
                                    producer.clone(),
                                    ReusedReceipt {
                                        commit: receipt.commit.clone(),
                                        outcome: receipt.outcome.clone(),
                                    },
                                )
                            })
                            .collect(),
                    )
                })
                .collect(),
        })
    }
}

#[derive(Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum Outcome {
    Succeeded {
        #[serde(flatten)]
        returned: ReportReturn,
        worker: String,
    },
    Failed {
        worker: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        stage: Option<AttemptFailure>,
    },
    Blocked,
    NotApplicable,
    Pending,
    RetryWaiting {
        eligible_at_ms: i64,
    },
    Deferred {
        eligible_at_ms: i64,
    },
    DeadlineExpired {
        deadline_at_ms: i64,
    },
    Cancelled,
    Held,
}

#[derive(Serialize)]
#[serde(untagged)]
enum ReportReturn {
    Scalar {
        value: Scalar,
    },
    Bytes {
        artifact: serde_json::Value,
    },
    Object {
        object: ReportObject,
    },
    Named {
        named_outputs: BTreeMap<String, ReportObject>,
    },
    Assets {
        assets: BTreeMap<String, ReportAsset>,
    },
}

/// One recorded asset of an accepted ordinary asset task.
#[derive(Serialize)]
struct ReportAsset {
    materialization: String,
    artifact: serde_json::Value,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    checks: BTreeMap<String, ReportCheck>,
}

#[derive(Serialize)]
struct ReportCheck {
    severity: flow_model::result_bundle::CheckSeverity,
    verdict: &'static str,
}

fn report_assets(
    commit: &str,
    bundle: &ResultBundle,
    contract: &flow_model::result_bundle::AssetOutputContract,
) -> Result<BTreeMap<String, ReportAsset>> {
    use flow_model::check::Verdict;
    Ok(contract
        .recorded(commit, bundle)
        .ok_or(Error::Native)?
        .into_iter()
        .map(|asset| {
            let checks = asset
                .checks
                .into_iter()
                .map(|(name, severity, verdict)| {
                    let verdict = match verdict {
                        Verdict::Pass => "pass",
                        Verdict::Fail => "fail",
                        Verdict::Error => "error",
                        Verdict::NotRun => "not_run",
                    };
                    (name, ReportCheck { severity, verdict })
                })
                .collect();
            (
                asset.key,
                ReportAsset {
                    materialization: asset.materialization.id,
                    artifact: asset.materialization.artifact.to_value(),
                    checks,
                },
            )
        })
        .collect())
}

#[derive(Serialize)]
struct ReportObject {
    artifact: serde_json::Value,
    codec: ObjectCodec,
}

fn report(
    snapshot: Vec<TaskSnapshot>,
    link: Option<&PreviewRerun>,
    placement_revision: Option<i64>,
) -> Result<bool> {
    report_with_keyed(snapshot, link, placement_revision, None)
}

fn report_with_keyed(
    snapshot: Vec<TaskSnapshot>,
    link: Option<&PreviewRerun>,
    placement_revision: Option<i64>,
    keyed_children: Option<KeyedChildInspection>,
) -> Result<bool> {
    report_inspection(
        snapshot,
        link,
        placement_revision,
        keyed_children,
        None,
        None,
    )
}

fn report_inspection(
    snapshot: Vec<TaskSnapshot>,
    link: Option<&PreviewRerun>,
    placement_revision: Option<i64>,
    keyed_children: Option<KeyedChildInspection>,
    cancellation: Option<&RunCancellation>,
    budgets: Option<PreviewBudgets>,
) -> Result<bool> {
    let mut tasks = BTreeMap::new();
    let mut dependencies = BTreeMap::new();
    let mut follow_ups = TerminalRules::new();
    // Project the one native read snapshot. Blocked work has no fabricated claim
    // or failed receipt: it has an impossible required-success predecessor.
    for row in snapshot {
        if !wire::identifier(&row.name)
            && !keyed_children
                .as_ref()
                .and_then(|keyed| keyed.children.as_ref())
                .is_some_and(|children| children.values().any(|id| id == &row.name))
        {
            return Err(Error::Native);
        }
        if let Some(rule) = row.terminal_rule.filter(|rule| rule.is_hook()) {
            follow_ups.insert(row.name.clone(), rule);
        }
        let state = match row.state {
            TaskState::Queued => {
                dependencies.insert(row.name.clone(), (row.predecessors, row.terminal_rule));
                Outcome::Pending
            }
            TaskState::InFlight => Outcome::Pending,
            TaskState::RetryWaiting { eligible_at_ms } => Outcome::RetryWaiting { eligible_at_ms },
            TaskState::Deferred { eligible_at_ms } => Outcome::Deferred { eligible_at_ms },
            TaskState::DeadlineExpired { deadline_at_ms } => {
                Outcome::DeadlineExpired { deadline_at_ms }
            }
            TaskState::Cancelled => Outcome::Cancelled,
            TaskState::Held => Outcome::Held,
            TaskState::Failed { worker, resource } => Outcome::Failed {
                worker,
                stage: resource.map(AttemptFailure::Resource),
            },
            TaskState::ObjectFailed { worker, stage } => Outcome::Failed {
                worker,
                stage: Some(AttemptFailure::Object(stage)),
            },
            // The ordinary report has no representation for a private named return.
            TaskState::NamedSucceeded { .. } => return Err(Error::Contract),
            TaskState::StockNamedSucceeded {
                worker,
                bundle,
                contract,
            } => Outcome::Succeeded {
                worker,
                returned: ReportReturn::Named {
                    named_outputs: bundle
                        .proposal()
                        .slots()
                        .iter()
                        .map(|(name, reference)| {
                            let codec = contract.slots().get(name).ok_or(Error::Native)?.clone();
                            Ok((
                                name.clone(),
                                ReportObject {
                                    artifact: reference.to_value(),
                                    codec,
                                },
                            ))
                        })
                        .collect::<Result<_>>()?,
                },
            },
            TaskState::ObjectSucceeded {
                worker,
                bundle,
                codec,
            } => Outcome::Succeeded {
                worker,
                returned: ReportReturn::Object {
                    object: ReportObject {
                        artifact: object_reference(&bundle)?.to_value(),
                        codec,
                    },
                },
            },
            TaskState::AssetSucceeded {
                worker,
                commit,
                bundle,
                contract,
            } => Outcome::Succeeded {
                worker,
                returned: ReportReturn::Assets {
                    assets: report_assets(&commit, &bundle, &contract)?,
                },
            },
            TaskState::Succeeded { worker, bundle } => Outcome::Succeeded {
                worker,
                returned: match preview_artifact(&bundle) {
                    Some(reference) => ReportReturn::Bytes {
                        artifact: reference.to_value(),
                    },
                    None => ReportReturn::Scalar {
                        value: Scalar::from_bundle(&bundle)?,
                    },
                },
            },
        };
        tasks.insert(row.name, state);
    }
    loop {
        let mut changed = false;
        for (name, (predecessors, rule)) in &dependencies {
            if matches!(tasks[name], Outcome::Pending) {
                let mut blocked = false;
                let (mut successes, mut failures) = (0, 0);
                for upstream in predecessors {
                    let state = tasks.get(upstream).ok_or(Error::Native)?;
                    match state {
                        Outcome::Succeeded { .. } => successes += 1,
                        Outcome::Failed { .. } => failures += 1,
                        _ => (),
                    }
                    blocked |= matches!(
                        state,
                        Outcome::Blocked
                            | Outcome::NotApplicable
                            | Outcome::Cancelled
                            | Outcome::Held
                            | Outcome::DeadlineExpired { .. }
                    ) || (rule.is_none() && matches!(state, Outcome::Failed { .. }));
                }
                if blocked {
                    tasks.insert(name.clone(), Outcome::Blocked);
                    changed = true;
                } else if let Some(rule) = rule.filter(|rule| rule.is_hook())
                    && successes + failures == predecessors.len()
                    && !rule.applies(successes, predecessors.len())
                {
                    tasks.insert(name.clone(), Outcome::NotApplicable);
                    changed = true;
                }
            }
        }
        if !changed {
            break;
        }
    }
    let all_succeeded = keyed_children
        .as_ref()
        .is_none_or(|keyed| keyed.children.is_some())
        && tasks.iter().all(|(name, outcome)| {
            matches!(outcome, Outcome::Succeeded { .. })
                || (follow_ups.contains_key(name)
                    && matches!(
                        outcome,
                        Outcome::Failed { .. } | Outcome::NotApplicable | Outcome::Blocked
                    ))
        });
    write_response(&Report {
        version: 1,
        tasks,
        follow_ups,
        rerun: link.map(RerunReport::new).transpose()?,
        placement_revision,
        keyed_children,
        cancellation: cancellation.map(RunCancellationReport::new),
        budgets,
    })?;
    Ok(all_succeeded)
}

/// Recorded lifecycle instants as JSON. A run is finished when no attempt is
/// live and every task is terminal or blocked by an unsuccessful required
/// predecessor; its finish is its last recorded end.
fn lifecycle_report(
    lifecycle: flow_model::native_lifecycle::LifecycleSnapshot,
    tasks: &[TaskSnapshot],
) -> serde_json::Value {
    // Queued work without a follow-up rule is blocked once a predecessor
    // cannot succeed; propagate that through the graph.
    let mut unsuccessful: BTreeSet<&str> = tasks
        .iter()
        .filter(|row| {
            matches!(
                row.state,
                TaskState::Failed { .. } | TaskState::Cancelled | TaskState::DeadlineExpired { .. }
            )
        })
        .map(|row| row.name.as_str())
        .collect();
    loop {
        let blocked: Vec<&str> = tasks
            .iter()
            .filter(|row| {
                matches!(row.state, TaskState::Queued)
                    && row.terminal_rule.is_none()
                    && !unsuccessful.contains(row.name.as_str())
                    && row
                        .predecessors
                        .iter()
                        .any(|name| unsuccessful.contains(name.as_str()))
            })
            .map(|row| row.name.as_str())
            .collect();
        if blocked.is_empty() {
            break;
        }
        unsuccessful.extend(blocked);
    }
    let settled = tasks.iter().all(|row| match row.state {
        TaskState::Queued => unsuccessful.contains(row.name.as_str()),
        TaskState::InFlight
        | TaskState::RetryWaiting { .. }
        | TaskState::Deferred { .. }
        | TaskState::Held => false,
        _ => true,
    });
    let runs: Vec<_> = lifecycle
        .runs
        .iter()
        .map(|run| {
            let finished = (settled && run.running_attempts == 0)
                .then_some(run.last_ended_at_ms)
                .flatten();
            serde_json::json!({
                "run": run.run,
                "revision": run.revision,
                "invocations": run.invocations,
                "attempts": run.attempts,
                "running_attempts": run.running_attempts,
                "created_at_ms": run.created_at_ms,
                "started_at_ms": run.started_at_ms,
                "finished_at_ms": finished,
            })
        })
        .collect();
    serde_json::json!({
        "version": 1,
        "clock": "coordinator database milliseconds; report instants are worker-reported",
        "read_at_ms": lifecycle.read_at_ms,
        "runs": runs,
        "workers": lifecycle.workers,
        "attempts": lifecycle.attempts,
    })
}

fn write_response(response: &impl Serialize) -> Result<()> {
    let mut output = io::stdout().lock();
    serde_json::to_writer(&mut output, response).map_err(|_| Error::Output)?;
    output
        .write_all(b"\n")
        .and_then(|()| output.flush())
        .map_err(|_| Error::Output)
}
