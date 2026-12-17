//! Operator-approved ordinary runs in one local PostgreSQL database.
//!
//! The deployment operator submits, approves and revokes exact plans. A
//! worker cohort is given a bounded set of `(run, source)` plans; it lowers
//! each to its exact pins and claims ready work of any supplied run only
//! under that run's current approval, checked inside the claim transaction.

use super::{
    AttemptResult, Error, Graph, Result, Scalar, SocketEndpoint, WorkerDb, child,
    execute as execute_attempt, finish, run_worker_cohort, scalar_postgres, wire::Plan,
    write_response,
};
use flow_model::{
    native_task::{InvocationId, valid_digest},
    preview_submission::{approved_plan_pins, approved_run_id, validate_approved_plan},
};
use flow_store_postgres::{ApprovalRecord, ApprovalState, Error as PgError, PostgresTasks};
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    io::{self, Read},
    path::{Path, PathBuf},
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

/// Bound on plans one worker invocation resolves.
const MAX_PLANS: usize = 8;
const MAX_WORK_BYTES: u64 = 4 * 1024 * 1024;

struct Options {
    run: Option<String>,
    revision: Option<String>,
    python: Option<PathBuf>,
    workers: Option<usize>,
}

pub(super) fn execute(mut args: impl Iterator<Item = OsString>) -> Result<u8> {
    let operation = args
        .next()
        .and_then(|arg| arg.into_string().ok())
        .ok_or(Error::Usage)?;
    let mut postgres = false;
    let mut options = Options {
        run: None,
        revision: None,
        python: None,
        workers: None,
    };
    while let Some(flag) = args.next() {
        let flag = flag.into_string().map_err(|_| Error::Usage)?;
        let mut value = || args.next().ok_or(Error::Usage);
        match flag.as_str() {
            "--postgres" if !postgres => postgres = true,
            "--run" if options.run.is_none() => {
                options.run = Some(value()?.into_string().map_err(|_| Error::Usage)?);
            }
            "--revision" if options.revision.is_none() => {
                options.revision = Some(value()?.into_string().map_err(|_| Error::Usage)?);
            }
            "--python" if options.python.is_none() => {
                let path = PathBuf::from(value()?);
                if !path.is_absolute() {
                    return Err(Error::Usage);
                }
                options.python = Some(path);
            }
            "--workers" if options.workers.is_none() => {
                let count = value()?
                    .into_string()
                    .ok()
                    .and_then(|count| count.parse().ok())
                    .filter(|count| (1..=2).contains(count))
                    .ok_or(Error::Usage)?;
                options.workers = Some(count);
            }
            _ => return Err(Error::Usage),
        }
    }
    if !postgres {
        return Err(Error::Usage);
    }
    match (operation.as_str(), options) {
        (
            operation @ ("submit" | "approve"),
            Options {
                run: Some(name),
                revision: None,
                python: None,
                workers: None,
            },
        ) => {
            let plan = Plan::read_ordinary_postgres(io::stdin().lock())?;
            let run = approved_run_id(&name).ok_or(Error::Usage)?;
            let graph = approved_graph(&plan, &run)?;
            let tasks = graph.submissions();
            let pins = approved_plan_pins(&tasks).map_err(|_| Error::Contract)?;
            let mut store = open_admin()?;
            if operation == "submit" {
                let inserted = store.submit_approved_run(&tasks).map_err(admin_error)?;
                #[derive(Serialize)]
                struct Submitted<'a> {
                    version: u8,
                    run: &'a str,
                    revision: &'a str,
                    plan_pins: &'a str,
                    inserted: bool,
                }
                write_response(&Submitted {
                    version: 1,
                    run: &run,
                    revision: &tasks[0].invocation.id.revision,
                    plan_pins: &pins,
                    inserted,
                })?;
            } else {
                let approval = store.approve_run(&tasks).map_err(admin_error)?;
                write_record(&approval)?;
            }
            Ok(0)
        }
        (
            "revoke",
            Options {
                run: Some(name),
                revision: Some(revision),
                python: None,
                workers: None,
            },
        ) => {
            let run = approved_run_id(&name).ok_or(Error::Usage)?;
            if !valid_digest(&revision) {
                return Err(Error::Usage);
            }
            let record = open_existing(false)?
                .revoke_run(&run, &revision)
                .map_err(admin_error)?;
            write_record(&record)?;
            Ok(0)
        }
        (
            "status",
            Options {
                run: None,
                revision: None,
                python: None,
                workers: None,
            },
        ) => {
            #[derive(Serialize)]
            struct Status {
                version: u8,
                approvals: Vec<ApprovalRecord>,
            }
            let approvals = open_existing(true)?.approved_runs().map_err(admin_error)?;
            write_response(&Status {
                version: 1,
                approvals,
            })?;
            Ok(0)
        }
        (
            "work",
            Options {
                run: None,
                revision: None,
                python: Some(python),
                workers: Some(workers),
            },
        ) => work(&python, workers),
        _ => Err(Error::Usage),
    }
}

fn write_record(record: &ApprovalRecord) -> Result<()> {
    #[derive(Serialize)]
    struct Recorded<'a> {
        version: u8,
        approval: &'a ApprovalRecord,
    }
    write_response(&Recorded {
        version: 1,
        approval: record,
    })
}

fn admin_error(error: PgError) -> Error {
    match error {
        PgError::NotApproved => Error::NotApproved,
        PgError::Rejected(flow_model::native_task::Rejection::Conflict) => Error::ApprovalConflict,
        PgError::Rejected(flow_model::native_task::Rejection::Invalid) => Error::Contract,
        _ => Error::Postgres,
    }
}

/// Initialize a fresh database as an approved-run deployment, or open one.
fn open_admin() -> Result<PostgresTasks> {
    let endpoint = SocketEndpoint::from_env()?;
    if endpoint.require_fresh().is_ok()
        && let Ok(store) = endpoint.initialize()
    {
        return Ok(store);
    }
    Ok(PostgresTasks::open_local_preview(endpoint.connect(false)?)?)
}

fn open_existing(read_only: bool) -> Result<PostgresTasks> {
    let endpoint = SocketEndpoint::from_env()?;
    Ok(PostgresTasks::open_local_preview(
        endpoint.connect(read_only)?,
    )?)
}

/// Lower one plan for an approved run: ordinary inline scalar tasks with
/// Hold or retry-safe loss and data or control predecessors only.
fn approved_graph<'a>(plan: &'a Plan, run: &str) -> Result<Graph<'a>> {
    if plan.placement.is_some()
        || plan.artifacts
        || plan.has_objects()
        || plan.has_named()
        || plan.has_all_done()
        || plan.has_deadlines()
        || plan.has_deferral()
        || plan.keyed_child.is_some()
        || plan.monthly_window.is_some()
        || plan.all_mapping.is_some()
        || plan.repair_source.is_some()
        || !plan.codec_origins.is_empty()
        || plan.requested_asset.is_some()
        || plan.requested_assets.is_some()
        || plan.completed_empty
        || plan.empty_asset.is_some()
        || plan.tasks.iter().any(|task| {
            task.retry.is_some()
                || task.trigger_rule.is_some()
                || task.deferral.is_some()
                || task.semantic_yield.is_some()
                || task.output_codec.is_some()
                || task.deadline_at_ms.is_some()
                || task.subsettable
                || !task.assets.is_empty()
                || !task.resources.is_empty()
                || !task.input_slots.is_empty()
                || !task.named_outputs.is_empty()
        })
    {
        return Err(Error::Contract);
    }
    let mut graph = Graph::new(plan)?;
    for entry in &mut graph.entries {
        entry.invocation.id.run = run.to_owned();
    }
    validate_approved_plan(&graph.submissions()).map_err(|_| Error::Contract)?;
    Ok(graph)
}

struct Approved<'a> {
    name: String,
    graph: Graph<'a>,
    pins: String,
}

impl Approved<'_> {
    fn id(&self) -> &InvocationId {
        &self.graph.entries[0].invocation.id
    }

    fn key(&self) -> (&str, &str) {
        let id = self.id();
        (&id.run, &id.revision)
    }
}

fn read_plans() -> Result<Vec<(String, Plan)>> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Entry {
        run: String,
        plan: serde_json::Value,
    }
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Request {
        version: u8,
        plans: Vec<Entry>,
    }
    let mut raw = Vec::new();
    io::stdin()
        .lock()
        .take(MAX_WORK_BYTES + 1)
        .read_to_end(&mut raw)
        .map_err(|_| Error::Contract)?;
    if raw.len() as u64 > MAX_WORK_BYTES {
        return Err(Error::Contract);
    }
    let request: Request = serde_json::from_slice(&raw).map_err(|_| Error::Contract)?;
    if request.version != 1 || request.plans.is_empty() || request.plans.len() > MAX_PLANS {
        return Err(Error::Contract);
    }
    let mut names = BTreeSet::new();
    request
        .plans
        .into_iter()
        .map(|entry| {
            if !names.insert(entry.run.clone()) {
                return Err(Error::Contract);
            }
            let bytes = serde_json::to_vec(&entry.plan).map_err(|_| Error::Contract)?;
            Ok((entry.run, Plan::read_ordinary_postgres(bytes.as_slice())?))
        })
        .collect()
}

fn work(python: &Path, workers: usize) -> Result<u8> {
    let plans = read_plans()?;
    let mut approved = Vec::with_capacity(plans.len());
    for (name, plan) in &plans {
        child::verify_declarations(python, plan)?;
        let run = approved_run_id(name).ok_or(Error::Contract)?;
        let graph = approved_graph(plan, &run)?;
        let pins = approved_plan_pins(&graph.submissions()).map_err(|_| Error::Contract)?;
        approved.push(Approved {
            name: name.clone(),
            graph,
            pins,
        });
    }
    let endpoint = SocketEndpoint::from_env()?;
    let mut cohort = scalar_postgres::Cohort::open_approved(&endpoint, workers)?;
    let owners = std::mem::take(&mut cohort.workers);
    let refused = Mutex::new(BTreeSet::<String>::new());
    let uncertain =
        |error: &Error| !matches!(error, Error::CompletionStale | Error::LeaseRenewalStale);
    let failure = run_worker_cohort(
        owners.into_iter().enumerate().collect(),
        |(index, owner), stop| work_one(owner, index + 1, python, &approved, &refused, stop),
        uncertain,
    );
    if let Some(error) = failure {
        if !uncertain(&error) {
            report(&mut cohort, &approved, &refused)?;
        }
        return Err(error);
    }
    report(&mut cohort, &approved, &refused)
}

fn work_one(
    owner: scalar_postgres::Worker,
    index: usize,
    python: &Path,
    plans: &[Approved<'_>],
    refused: &Mutex<BTreeSet<String>>,
    stop: &AtomicBool,
) -> Result<Option<Error>> {
    let mut store = WorkerDb::<PostgresTasks>::Postgres(Box::new(owner));
    let worker = store.register_worker(&format!("approved-worker-{index}"))?;
    let supervised: Vec<_> = plans.iter().map(Approved::key).collect();
    let refused_runs = || {
        refused
            .lock()
            .map(|set| set.clone())
            .map_err(|_| Error::Native)
    };
    let mut ready_after = None;
    loop {
        if store.retired() || stop.load(Ordering::Relaxed) {
            return Ok(None);
        }
        // Durable expiry discovery; no wake hint or in-memory queue.
        for expired in store.expired()? {
            store.recover_expired(&expired)?;
        }
        let (ready, next) = store.ready(ready_after.as_ref())?;
        let mut ran = false;
        for id in ready {
            if stop.load(Ordering::Relaxed) {
                return Ok(None);
            }
            // Advisory routing: a ready key selects only an operator-supplied
            // plan; it never supplies a source path or plan digest itself.
            let Some(plan) = plans
                .iter()
                .find(|plan| plan.key() == (id.run.as_str(), id.revision.as_str()))
            else {
                continue;
            };
            if refused_runs()?.contains(&id.run) {
                continue;
            }
            let &index = plan
                .graph
                .by_name
                .get(id.task.as_str())
                .ok_or(Error::Native)?;
            let entry = &plan.graph.entries[index];
            if id != entry.invocation.id {
                return Err(Error::Native);
            }
            let started = Instant::now();
            let WorkerDb::Postgres(owner) = &mut store else {
                return Err(Error::Contract);
            };
            let claim = match owner.claim_approved(entry.submission(), &plan.pins, &worker, started)
            {
                Ok(Some(claim)) => claim,
                Ok(None) => continue,
                Err(Error::NotApproved) => {
                    refused
                        .lock()
                        .map_err(|_| Error::Native)?
                        .insert(id.run.clone());
                    continue;
                }
                Err(error) => return Ok(Some(error)),
            };
            ran = true;
            let prepared = {
                let WorkerDb::Postgres(owner) = &store else {
                    return Err(Error::Contract);
                };
                owner.supervise(&claim, started, None, stop, |timing| {
                    execute_attempt(
                        &store,
                        child::Launch::Direct(python),
                        entry,
                        &claim,
                        timing,
                        None,
                        None,
                    )
                    .map(|result| (result, false))
                })
            };
            let result = match prepared {
                Ok((AttemptResult::Finished(value, _), timing)) => {
                    finish(&mut store, &claim, Some(value), None, None, None, timing).map(|_| ())
                }
                Ok((AttemptResult::Failed(stage), timing)) => {
                    finish(&mut store, &claim, None, stage, None, None, timing).map(|_| ())
                }
                Ok(_) => Err(Error::Contract),
                Err(error) => Err(error),
            };
            if let Err(error) = result {
                // The owner retires; never repeat or cancel an uncertain exchange.
                return Ok(Some(error));
            }
            break; // consult durable readiness again after every attempt
        }
        if ran {
            // The acceptance may have unblocked work behind the cursor.
            ready_after = None;
            continue;
        }
        ready_after = next;
        if ready_after.is_some() {
            continue;
        }
        let refused_now = refused_runs()?;
        let admissible: Vec<_> = supervised
            .iter()
            .copied()
            .filter(|(run, _)| !refused_now.contains(*run))
            .collect();
        let WorkerDb::Postgres(owner) = &mut store else {
            return Err(Error::Contract);
        };
        if !owner.approved_has_work(&supervised, &admissible)? {
            return Ok(None);
        }
        thread::sleep(Duration::from_millis(20));
    }
}

#[derive(Serialize)]
struct TaskReport {
    state: String,
    epoch: i64,
    attempts: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    succeeded: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    value: Option<Scalar>,
}

#[derive(Serialize)]
struct RunReport {
    run: String,
    revision: String,
    plan_pins: String,
    approval: &'static str,
    refused: bool,
    tasks: BTreeMap<String, TaskReport>,
}

fn report(
    cohort: &mut scalar_postgres::Cohort,
    plans: &[Approved<'_>],
    refused: &Mutex<BTreeSet<String>>,
) -> Result<u8> {
    let keys: Vec<_> = plans.iter().map(Approved::key).collect();
    let (records, tasks) = cohort.approved_snapshot(&keys)?;
    let refused = refused.lock().map_err(|_| Error::Native)?.clone();
    let mut runs = BTreeMap::new();
    let mut complete = true;
    for plan in plans {
        let (run, revision) = plan.key();
        let approval = match records
            .iter()
            .find(|record| record.run == run && record.revision == revision)
        {
            Some(record) if record.state == ApprovalState::Approved => "approved",
            Some(_) => "revoked",
            None => "missing",
        };
        let mut reports = BTreeMap::new();
        for task in tasks
            .iter()
            .filter(|task| (task.id.run.as_str(), task.id.revision.as_str()) == (run, revision))
        {
            let value = task.bundle.as_ref().map(Scalar::from_bundle).transpose()?;
            complete &= task.succeeded == Some(true);
            reports.insert(
                task.id.task.clone(),
                TaskReport {
                    state: task.state.clone(),
                    epoch: task.epoch,
                    attempts: task.attempts,
                    succeeded: task.succeeded,
                    value,
                },
            );
        }
        complete &= reports.len() == plan.graph.entries.len();
        runs.insert(
            plan.name.clone(),
            RunReport {
                run: run.to_owned(),
                revision: revision.to_owned(),
                plan_pins: plan.pins.clone(),
                approval,
                refused: refused.contains(run),
                tasks: reports,
            },
        );
    }
    #[derive(Serialize)]
    struct Report {
        version: u8,
        runs: BTreeMap<String, RunReport>,
    }
    write_response(&Report { version: 1, runs })?;
    Ok(u8::from(!complete))
}
