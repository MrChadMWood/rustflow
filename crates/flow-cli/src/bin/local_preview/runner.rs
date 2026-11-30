use flow_model::{
    identity::blob_digest,
    native_task::{
        Admission, Cancellation, Completion, Deployment, Invocation, InvocationId, LossPolicy,
        OutcomeStatus,
    },
    result_bundle::ResultBundle,
};
use flow_store::native_task::local_preview::{
    MAX_TASKS, NAMESPACE, RUN, TaskSnapshot, TaskState, failed_outcome, output_contract,
};
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    io::{self, Write},
    path::{Path, PathBuf},
    process::ExitCode,
    thread,
    time::{Duration, Instant},
};

#[path = "child.rs"]
mod child;
#[path = "store.rs"]
mod store;
#[path = "wire.rs"]
mod wire;
use store::{Backend, PreviewStore, SocketEndpoint, initialize_sqlite};
use wire::{AttemptReply, Plan, Request, Scalar, Task};

#[derive(Clone, Copy, Debug)]
enum Error {
    Usage,
    Contract,
    ResumeMismatch,
    DatabasePath,
    Postgres,
    Native,
    CancelNotFound,
    CancelExclusionReleased,
    CancelUnknown,
    Child,
    Output,
}

impl Error {
    fn message(self) -> &'static str {
        match self {
            Self::Usage => {
                "usage: flow-local {run,resume} (--db PATH | --postgres) --python ABSOLUTE_PATH --workers {1,2} | flow-local inspect (--db PATH | --postgres) | flow-local cancel TASK (--db PATH | --postgres)"
            }
            Self::Contract => "invalid version-1 ordinary DAG request",
            Self::ResumeMismatch => "resume plan does not match the retained ordinary DAG",
            Self::DatabasePath => "run requires a fresh private database path",
            Self::Postgres => "local PostgreSQL configuration, connection or native store failed",
            Self::Native => "native task coordination or inspection failed",
            Self::CancelNotFound => "no matching task in the existing local preview",
            Self::CancelExclusionReleased => {
                "task exclusion has already been released; cancellation not acknowledged"
            }
            Self::CancelUnknown => {
                "could not confirm local preview cancellation; inspect the retained task state"
            }
            Self::Child => "local worker exchange did not complete safely",
            Self::Output => "could not write local report",
        }
    }
}

type Result<T> = std::result::Result<T, Error>;

enum Args {
    Execute {
        mode: Mode,
        backend: Backend,
        python: PathBuf,
        workers: usize,
    },
    Inspect {
        backend: Backend,
    },
    Cancel {
        backend: Backend,
        task: String,
    },
}

#[derive(Clone, Copy)]
enum Mode {
    Run,
    Resume,
}

impl Args {
    fn parse(mut args: impl Iterator<Item = OsString>) -> Result<Self> {
        let (mode, task) = match args.next().as_deref().and_then(|arg| arg.to_str()) {
            Some("run") => (Some(Mode::Run), None),
            Some("resume") => (Some(Mode::Resume), None),
            Some("inspect") => (None, None),
            Some("cancel") => {
                let task = args
                    .next()
                    .and_then(|name| name.into_string().ok())
                    .filter(|name| wire::identifier(name))
                    .ok_or(Error::Usage)?;
                (None, Some(task))
            }
            _ => return Err(Error::Usage),
        };
        let (mut backend, mut python, mut workers) = (None, None, None);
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
                    backend = Some(Backend::Sqlite(PathBuf::from(path)));
                }
                Some("--postgres") if backend.is_none() => backend = Some(Backend::Postgres),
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
        if let Some(mode) = mode {
            Ok(Self::Execute {
                mode,
                backend,
                python: python.ok_or(Error::Usage)?,
                workers: workers.ok_or(Error::Usage)?,
            })
        } else if let Some(task) = task {
            Ok(Self::Cancel { backend, task })
        } else {
            Ok(Self::Inspect { backend })
        }
    }
}

pub fn main() -> ExitCode {
    match command() {
        Ok(code) => ExitCode::from(code),
        Err(error) => {
            eprintln!("flow-local: {}", error.message());
            ExitCode::from(2)
        }
    }
}

fn command() -> Result<u8> {
    match Args::parse(std::env::args_os().skip(1))? {
        Args::Inspect { backend } => {
            report(backend.snapshot()?)?;
            Ok(0)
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
        Args::Execute {
            mode,
            backend,
            python,
            workers,
        } => {
            let plan = Plan::read(io::stdin().lock())?;
            let graph = Graph::new(&plan)?;
            if matches!(mode, Mode::Resume)
                && !graph.entries.iter().any(|entry| entry.task.retry.is_some())
            {
                return Err(Error::Contract);
            }
            match backend {
                Backend::Sqlite(db) => run(
                    match mode {
                        Mode::Run => initialize_sqlite(&db)?,
                        Mode::Resume => store::open_sqlite_read_only(&db)?,
                    },
                    mode,
                    &python,
                    workers,
                    &graph,
                    |deployment| store::open_sqlite_worker(&db, deployment),
                ),
                Backend::Postgres => {
                    let endpoint = SocketEndpoint::from_env()?;
                    run(
                        match mode {
                            Mode::Run => endpoint.initialize()?,
                            Mode::Resume => endpoint.open_read_only()?,
                        },
                        mode,
                        &python,
                        workers,
                        &graph,
                        |deployment| endpoint.open_worker(deployment),
                    )
                }
            }
        }
    }
}

fn run<S: PreviewStore>(
    mut store: S,
    mode: Mode,
    python: &Path,
    workers: usize,
    graph: &Graph<'_>,
    open_worker: impl Fn(&Deployment) -> Result<S> + Sync,
) -> Result<u8>
where
    Error: From<S::Error>,
{
    match mode {
        Mode::Run => {
            for entry in &graph.entries {
                store.submit_preview_retry(
                    &entry.invocation,
                    &entry.predecessors,
                    entry.task.retry,
                )?;
            }
        }
        Mode::Resume => {
            // Verified read-only before registering workers or making any claims.
            // Each worker attaches to this exact retained deployment.
            if store.snapshot()?.len() != graph.entries.len() {
                return Err(Error::ResumeMismatch);
            }
            for entry in &graph.entries {
                store.verify_preview_retry(
                    &entry.invocation,
                    &entry.predecessors,
                    entry.task.retry,
                )?;
            }
        }
    }

    let deployment = store.deployment();
    let worker_error = thread::scope(|scope| {
        let mut handles = Vec::with_capacity(workers);
        let mut error = None;
        let open_worker = &open_worker;
        for worker in 1..=workers {
            match thread::Builder::new().spawn_scoped(scope, move || {
                work(open_worker(deployment)?, python, graph, worker)
            }) {
                Ok(handle) => handles.push(handle),
                Err(_) => error = Some(Error::Native),
            }
        }
        for handle in handles {
            match handle.join() {
                Ok(Ok(None)) => (),
                Ok(Ok(Some(cause)) | Err(cause)) => error = Some(cause),
                Err(_) => error = Some(Error::Native),
            }
        }
        error
    });
    let all_succeeded = report(store.snapshot()?)?;
    if let Some(cause) = worker_error {
        return Err(cause);
    }
    Ok(u8::from(!all_succeeded))
}

struct Entry<'a> {
    task: &'a Task,
    invocation: Invocation,
    predecessors: Vec<String>,
}

struct Graph<'a> {
    source: &'a str,
    entries: Vec<Entry<'a>>,
    by_name: BTreeMap<&'a str, usize>,
}

impl<'a> Graph<'a> {
    fn new(plan: &'a Plan) -> Result<Self> {
        let revision = plan.digest()?;
        let contract = output_contract();
        let mut entries = Vec::new();
        let mut by_name = BTreeMap::new();
        for task in plan.topological()? {
            // The full plan revision pins control edges; this pin is only for
            // keyword bindings, with the same encoding for data-only plans.
            let mut bytes = b"rustflow/local-preview/bindings/v1\0".to_vec();
            serde_json::to_writer(&mut bytes, &task.inputs).map_err(|_| Error::Contract)?;
            let invocation = Invocation {
                id: InvocationId {
                    run: RUN.into(),
                    revision: revision.clone(),
                    task: task.name.clone(),
                },
                definition: revision.clone(),
                inputs: blob_digest(&bytes),
                output_contract: contract.clone(),
                loss_policy: LossPolicy::Hold,
            };
            by_name.insert(task.name.as_str(), entries.len());
            entries.push(Entry {
                task,
                invocation,
                predecessors: task.predecessors(),
            });
        }
        Ok(Self {
            source: &plan.source,
            entries,
            by_name,
        })
    }
}

fn work<S: PreviewStore>(
    mut store: S,
    python: &Path,
    graph: &Graph<'_>,
    worker: usize,
) -> Result<Option<Error>>
where
    Error: From<S::Error>,
{
    let worker = store.register_worker(&format!("local-worker-{worker}"))?;
    let mut exchange_error = None;
    loop {
        for expired in store.expired(MAX_TASKS)? {
            store.recover_expired(&expired)?;
        }
        let mut ran = false;
        for id in store.ready(None, MAX_TASKS)?.ready {
            let entry = graph
                .by_name
                .get(id.task.as_str())
                .map(|&i| &graph.entries[i])
                .ok_or(Error::Native)?;
            if id != entry.invocation.id {
                return Err(Error::Native);
            }
            let started = Instant::now();
            let Some(claim) = store.claim(&id, &worker, child::LEASE_MS)? else {
                continue;
            };
            ran = true;
            let result = match execute(&store, python, graph.source, entry, &claim, started) {
                Ok(AttemptReply::Succeeded(value)) => finish(&mut store, &claim, Some(value)),
                Ok(AttemptReply::Failed) => finish(&mut store, &claim, None),
                Ok(AttemptReply::Retryable) => {
                    // Do not issue a second mutation on an unknown recording
                    // result: cancelling by invocation could target a newer attempt.
                    if store.record_preview_retry(&claim.fence)? {
                        Ok(())
                    } else {
                        finish(&mut store, &claim, None)
                    }
                }
                Err(error) => Err(error),
            };
            if let Err(error) = result {
                // No more authority is granted after an uncertain exchange or
                // acceptance error. Cancellation of a claim preserves the hold;
                // if acceptance already committed, its receipt stays unchanged.
                store.cancel(&id)?;
                exchange_error = Some(error);
            }
            break; // consult native readiness again after every attempt
        }
        if !ran {
            if !store.has_work()? {
                return Ok(exchange_error);
            }
            thread::sleep(Duration::from_millis(20));
        }
    }
}

fn execute<S: PreviewStore>(
    store: &S,
    python: &Path,
    source: &str,
    entry: &Entry<'_>,
    claim: &Admission,
    started: Instant,
) -> Result<AttemptReply>
where
    Error: From<S::Error>,
{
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
    let data_producers: BTreeSet<_> = entry.task.inputs.values().collect();
    let mut by_task = BTreeMap::new();
    for evidence in &claim.predecessors {
        let receipt = store
            .lookup(&evidence.commit)?
            .ok_or(Error::Native)?
            .completion;
        let id = &receipt.fence.invocation;
        // Accepted history retains its original fence, even after restore;
        // match the predecessor invocation, not the new claim's incarnation.
        if receipt.commit != evidence.commit
            || receipt.status != OutcomeStatus::Succeeded
            || receipt.outcome != evidence.outcome
            || receipt.fence.deployment.namespace != claim.fence.deployment.namespace
            || id.run != claim.invocation.id.run
            || id.revision != claim.invocation.id.revision
            || id.task != evidence.task
        {
            return Err(Error::Native);
        }
        // A control-only edge requires accepted success, not result data.
        if !data_producers.contains(&evidence.task) {
            continue;
        }
        let bundle = store.lookup_bundle(&receipt.commit)?.ok_or(Error::Native)?;
        if bundle.outcome_digest() != evidence.outcome {
            return Err(Error::Native);
        }
        by_task.insert(&evidence.task, Scalar::from_bundle(&bundle)?);
    }
    let mut inputs = BTreeMap::new();
    for (parameter, upstream) in &entry.task.inputs {
        inputs.insert(
            parameter.as_str(),
            *by_task.get(upstream).ok_or(Error::Native)?,
        );
    }
    let request = Request {
        version: 1,
        source,
        task: &entry.task.name,
        inputs,
    };
    child::run(python, &request, started, claim.lease_until_ms)
}

fn finish<S: PreviewStore>(store: &mut S, claim: &Admission, value: Option<Scalar>) -> Result<()>
where
    Error: From<S::Error>,
{
    let bundle = value
        .map(|value| ResultBundle::new(NAMESPACE, value.proposal()))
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
        outcome: bundle
            .as_ref()
            .map_or_else(failed_outcome, ResultBundle::outcome_digest),
    };
    let receipt = match bundle {
        Some(bundle) => store.complete_bundle(&completion, &bundle)?,
        None => store.complete(&completion)?,
    };
    if receipt.completion != completion {
        return Err(Error::Native);
    }
    Ok(())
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
}

#[derive(Serialize)]
struct Report {
    version: u8,
    tasks: BTreeMap<String, Outcome>,
}

#[derive(Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum Outcome {
    Succeeded { value: Scalar, worker: String },
    Failed { worker: String },
    Blocked,
    Pending,
    RetryWaiting { eligible_at_ms: i64 },
    Cancelled,
    Held,
}

fn report(snapshot: Vec<TaskSnapshot>) -> Result<bool> {
    let mut tasks = BTreeMap::new();
    let mut dependencies = BTreeMap::new();
    // Project the one native read snapshot. Blocked work has no fabricated claim
    // or failed receipt: it has an impossible required-success predecessor.
    for row in snapshot {
        if !wire::identifier(&row.name) {
            return Err(Error::Native);
        }
        let state = match row.state {
            TaskState::Queued => {
                dependencies.insert(row.name.clone(), row.predecessors);
                Outcome::Pending
            }
            TaskState::InFlight => Outcome::Pending,
            TaskState::RetryWaiting { eligible_at_ms } => Outcome::RetryWaiting { eligible_at_ms },
            TaskState::Cancelled => Outcome::Cancelled,
            TaskState::Held => Outcome::Held,
            TaskState::Failed { worker } => Outcome::Failed { worker },
            TaskState::Succeeded { worker, bundle } => Outcome::Succeeded {
                worker,
                value: Scalar::from_bundle(&bundle)?,
            },
        };
        tasks.insert(row.name, state);
    }
    loop {
        let mut changed = false;
        for (name, predecessors) in &dependencies {
            if matches!(tasks[name], Outcome::Pending) {
                let mut blocked = false;
                for upstream in predecessors {
                    blocked |= matches!(
                        tasks.get(upstream).ok_or(Error::Native)?,
                        Outcome::Failed { .. }
                            | Outcome::Blocked
                            | Outcome::Cancelled
                            | Outcome::Held
                    );
                }
                if blocked {
                    tasks.insert(name.clone(), Outcome::Blocked);
                    changed = true;
                }
            }
        }
        if !changed {
            break;
        }
    }
    let all_succeeded = tasks
        .values()
        .all(|outcome| matches!(outcome, Outcome::Succeeded { .. }));
    write_response(&Report { version: 1, tasks })?;
    Ok(all_succeeded)
}

fn write_response(response: &impl Serialize) -> Result<()> {
    let mut output = io::stdout().lock();
    serde_json::to_writer(&mut output, response).map_err(|_| Error::Output)?;
    output
        .write_all(b"\n")
        .and_then(|()| output.flush())
        .map_err(|_| Error::Output)
}
