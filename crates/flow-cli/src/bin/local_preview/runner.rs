use flow_model::{
    identity::blob_digest,
    native_task::{
        Admission, Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus, TaskCommands,
    },
    result_bundle::ResultBundle,
};
use flow_store::native_task::{
    SqliteTaskStore,
    local_preview::{MAX_TASKS, NAMESPACE, RUN, TaskState, failed_outcome, output_contract},
};
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
    process::ExitCode,
    thread,
    time::{Duration, Instant},
};

#[path = "child.rs"]
mod child;
#[path = "wire.rs"]
mod wire;
use wire::{Plan, Request, Scalar, Task};

#[derive(Clone, Copy, Debug)]
enum Error {
    Usage,
    Contract,
    DatabasePath,
    Native,
    Child,
    Output,
}

impl Error {
    fn message(self) -> &'static str {
        match self {
            Self::Usage => {
                "usage: flow-local run --db PATH --python ABSOLUTE_PATH --workers {1,2} | flow-local inspect --db PATH"
            }
            Self::Contract => "invalid version-1 ordinary DAG request",
            Self::DatabasePath => "run requires a fresh private database path",
            Self::Native => "native SQLite coordination or inspection failed",
            Self::Child => "local worker exchange did not complete safely",
            Self::Output => "could not write local report",
        }
    }
}

impl From<flow_store::native_task::CommandError> for Error {
    fn from(_: flow_store::native_task::CommandError) -> Self {
        Self::Native
    }
}

type Result<T> = std::result::Result<T, Error>;

enum Args {
    Run {
        db: PathBuf,
        python: PathBuf,
        workers: usize,
    },
    Inspect {
        db: PathBuf,
    },
}

impl Args {
    fn parse(mut args: impl Iterator<Item = OsString>) -> Result<Self> {
        let run = match args.next().as_deref().and_then(|arg| arg.to_str()) {
            Some("run") => true,
            Some("inspect") => false,
            _ => return Err(Error::Usage),
        };
        let (mut db, mut python, mut workers) = (None, None, None);
        while let Some(flag) = args.next() {
            let value = args
                .next()
                .filter(|value| !value.is_empty())
                .ok_or(Error::Usage)?;
            match flag.to_str() {
                Some("--db") if db.is_none() => db = Some(PathBuf::from(value)),
                Some("--python") if run && python.is_none() => {
                    let path = PathBuf::from(value);
                    if !path.is_absolute() || !path.is_file() {
                        return Err(Error::Usage);
                    }
                    python = Some(path);
                }
                Some("--workers") if run && workers.is_none() => match value.to_str() {
                    Some("1") => workers = Some(1),
                    Some("2") => workers = Some(2),
                    _ => return Err(Error::Usage),
                },
                _ => return Err(Error::Usage),
            }
        }
        let db = db.ok_or(Error::Usage)?;
        if run {
            Ok(Self::Run {
                db,
                python: python.ok_or(Error::Usage)?,
                workers: workers.ok_or(Error::Usage)?,
            })
        } else {
            Ok(Self::Inspect { db })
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
        Args::Inspect { db } => {
            report(&SqliteTaskStore::open_read_only(&db)?)?;
            Ok(0)
        }
        Args::Run {
            db,
            python,
            workers,
        } => {
            let plan = Plan::read(io::stdin().lock())?;
            let graph = Graph::new(&plan)?;
            let mut store = initialize(&db)?;
            for entry in &graph.entries {
                store.submit_after(&entry.invocation, None, &entry.predecessors)?;
            }

            let worker_error = thread::scope(|scope| {
                let mut handles = Vec::with_capacity(workers);
                let mut error = None;
                let (db, python, graph) = (&db, &python, &graph);
                for worker in 1..=workers {
                    match thread::Builder::new()
                        .spawn_scoped(scope, move || work(db, python, graph, worker))
                    {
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
            let all_succeeded = report(&store)?;
            if let Some(cause) = worker_error {
                return Err(cause);
            }
            Ok(u8::from(!all_succeeded))
        }
    }
}

fn initialize(db: &Path) -> Result<SqliteTaskStore> {
    // Ordinary SQLite WAL files are authoritative coordination files, never
    // reuse orphaned auxiliaries. The parent directory must be trusted.
    for suffix in ["", "-wal", "-shm", "-journal"] {
        let mut path = db.as_os_str().to_owned();
        path.push(suffix);
        match fs::symlink_metadata(path) {
            Err(err) if err.kind() == io::ErrorKind::NotFound => (),
            _ => return Err(Error::DatabasePath),
        }
    }
    SqliteTaskStore::initialize(db, NAMESPACE).map_err(Into::into)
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
            let predecessors = task
                .inputs
                .values()
                .cloned()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            by_name.insert(task.name.as_str(), entries.len());
            entries.push(Entry {
                task,
                invocation,
                predecessors,
            });
        }
        Ok(Self {
            source: &plan.source,
            entries,
            by_name,
        })
    }
}

fn work(db: &Path, python: &Path, graph: &Graph<'_>, worker: usize) -> Result<Option<Error>> {
    let mut store = SqliteTaskStore::open(db)?;
    if store.deployment().namespace != NAMESPACE {
        return Err(Error::Native);
    }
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
            if let Err(error) = execute(&mut store, python, graph.source, entry, &claim, started) {
                // No more authority is granted after an uncertain exchange or
                // acceptance error. Cancellation of a claim preserves the hold;
                // if acceptance already committed, its receipt stays unchanged.
                store.cancel(&id)?;
                exchange_error = Some(error);
            }
            break; // consult native readiness again after every attempt
        }
        if !ran {
            if !store.local_preview_has_work()? {
                return Ok(exchange_error);
            }
            thread::sleep(Duration::from_millis(20));
        }
    }
}

fn execute(
    store: &mut SqliteTaskStore,
    python: &Path,
    source: &str,
    entry: &Entry<'_>,
    claim: &Admission,
    started: Instant,
) -> Result<()> {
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
    let mut by_task = BTreeMap::new();
    for evidence in &claim.predecessors {
        let receipt = store
            .lookup(&evidence.commit)?
            .ok_or(Error::Native)?
            .completion;
        let id = &receipt.fence.invocation;
        if receipt.status != OutcomeStatus::Succeeded
            || receipt.outcome != evidence.outcome
            || id.run != claim.invocation.id.run
            || id.revision != claim.invocation.id.revision
            || id.task != evidence.task
        {
            return Err(Error::Native);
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
    let value = child::run(python, &request, started, claim.lease_until_ms)?;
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
    Held,
}

fn report(store: &SqliteTaskStore) -> Result<bool> {
    let mut tasks = BTreeMap::new();
    let mut dependencies = BTreeMap::new();
    // Project the one native read snapshot. Blocked work has no fabricated claim
    // or failed receipt: it has an impossible required-success predecessor.
    for row in store.local_preview_snapshot()? {
        if !wire::identifier(&row.name) {
            return Err(Error::Native);
        }
        let state = match row.state {
            TaskState::Queued => {
                dependencies.insert(row.name.clone(), row.predecessors);
                Outcome::Pending
            }
            TaskState::InFlight => Outcome::Pending,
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
                        Outcome::Failed { .. } | Outcome::Blocked | Outcome::Held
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
    let mut output = io::stdout().lock();
    serde_json::to_writer(&mut output, &Report { version: 1, tasks }).map_err(|_| Error::Output)?;
    output
        .write_all(b"\n")
        .and_then(|()| output.flush())
        .map_err(|_| Error::Output)?;
    Ok(all_succeeded)
}
