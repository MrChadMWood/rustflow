//! `flow-local artifact-restore` and the DATA ancestry of `rflow catalog
//! upstream` over an execution-engine deployment.
//!
//! `artifact-restore TASK FILE (--db PATH | --postgres) [--run RUN]
//! [--slot SLOT] (--artifact-root DIR | --object-store CONFIG ...)` puts an
//! exact copy of one accepted external output value back at its content
//! address. The deployment is only read: the accepted outcome, its output
//! rows and every record stay as they are, and the copy is checked against
//! the recorded size and digest before the store is touched. A missing
//! object is written; an object that no longer verifies is replaced by the
//! store's atomic `put` of the verified copy; an intact object is left
//! alone. A consumer that waits for the bytes (guard 8) is dispatched by the
//! next `resume`, which verifies them again.
//!
//! An output whose value retention let go (`found: "expired"`) is restored
//! in the deployment as well: an inline value's verified bytes are put back
//! in its row (no store is needed), an external value's object is stored
//! first, and the output's `expired` record is cleared in the same
//! transaction ([`Engine::restore_value`]). A value of a run the policy
//! still lets go is expired again by the next `retention.values` pass; pin
//! the run (`rflow retention pin`) to keep it.
//!
//! [`upstream`] answers `rflow catalog upstream DB TASK ATTEMPT` for an
//! engine deployment: from one accepted attempt, the accepted (or, in a
//! linked run, bound) outcome of every task whose value it received, and
//! each DATA edge with the output slot it read, at one read snapshot.

use super::{
    Error, Outcome, Result, SocketEndpoint, Target, engine_error, open_postgres, open_sqlite,
    open_sqlite_read, select_run, wire,
};
use flow_engine::{Engine, PlanSpec};
use flow_model::identity::BlobHasher;
use flow_model::native_task::{OutcomeStatus, valid_key};
use flow_runtime::flow_artifacts::{ArtifactError, ArtifactStore, LocalCas};
use flow_store_api::read::{self, Scope, Sessions};
use flow_store_api::{
    EdgeKind, Intent, InvocationRow, InvocationState, OutputRow, Representation, Store, StoreError,
};
use serde_json::{Value, json};
use std::collections::{BTreeSet, VecDeque};
use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io::{Read, Seek};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

const FLAGS: &[&str] = &[
    "--db",
    "--postgres",
    "--run",
    "--artifact-root",
    "--object-store",
];

fn usage(message: impl std::fmt::Display) -> Error {
    Error::Engine(format!(
        "ENGINE_ARTIFACT_RESTORE_USAGE: {message}; usage: rflow artifact-restore TASK FILE \
         (--db PATH | --postgres) [--run-id RUN] [--slot SLOT] (--artifact-root DIR | \
         --object-store CONFIG); nothing was written"
    ))
}

fn refused(code: &str, message: impl std::fmt::Display) -> Error {
    Error::Engine(format!(
        "ENGINE_ARTIFACT_RESTORE_{code}: {message}; nothing was written"
    ))
}

/// Whether `artifact-restore ...` (verb included) names an execution-engine
/// deployment: a `--db` file in the engine's format, or `--postgres` whose
/// database holds an engine deployment and no PreviewStore schema (with both,
/// `--run` selects the engine).
pub fn owns(args: &[OsString]) -> bool {
    if args.first().and_then(|verb| verb.to_str()) != Some("artifact-restore") {
        return false;
    }
    for pair in args.windows(2) {
        if pair[0] == "--db" {
            let path = Path::new(&pair[1]);
            return path.is_file()
                && flow_store::v2::SqliteStore::open_read_only(path)
                    .ok()
                    .and_then(|store| Engine::open(store).ok())
                    .is_some();
        }
    }
    if !args.iter().any(|arg| arg == "--postgres") {
        return false;
    }
    let Ok(endpoint) = SocketEndpoint::from_env() else {
        return false;
    };
    let Ok(mut client) = endpoint.connect_engine(false) else {
        return false;
    };
    let schemas = client
        .query_one(
            "SELECT to_regnamespace($1) IS NOT NULL, \
             to_regnamespace('flow_native_v1') IS NOT NULL",
            &[&super::SCHEMA],
        )
        .map(|row| (row.get::<_, bool>(0), row.get::<_, bool>(1)));
    match schemas {
        Ok((true, false)) => true,
        Ok((true, true)) => args.iter().any(|arg| arg == "--run"),
        _ => false,
    }
}

/// One invocation of `run` and the commit of its accepted outcome (its own
/// attempt's, or the bound parent acceptance of a linked run).
fn accepted<S: Store>(
    engine: &mut Engine<S>,
    run: &str,
    task: &str,
) -> Result<(InvocationRow, Option<String>)> {
    let mut after: Option<String> = None;
    loop {
        let page = engine
            .run_page(
                run,
                after.as_deref(),
                flow_model::native_task::MAX_DISCOVERY_PAGE,
            )
            .map_err(engine_error)?;
        if page.run.is_none() {
            return Err(Error::Engine(format!(
                "ENGINE_RUN_NOT_FOUND: no run {run} in this deployment"
            )));
        }
        let full = page.tasks.len() == flow_model::native_task::MAX_DISCOVERY_PAGE as usize;
        if let Some((invocation, attempt)) = page
            .tasks
            .iter()
            .find(|(invocation, _)| invocation.id.task == task)
        {
            let commit = match attempt.as_ref().and_then(|attempt| attempt.commit.clone()) {
                Some(commit) if invocation.state == InvocationState::Succeeded => Some(commit),
                _ if invocation.state == InvocationState::Succeeded => {
                    super::rerun::bound_commit(engine, invocation)?
                }
                _ => None,
            };
            return Ok((invocation.clone(), commit));
        }
        match page.tasks.last() {
            Some((last, _)) if full => after = Some(last.id.task.clone()),
            _ => {
                return Err(refused("TASK", format!("run {run} has no task {task}")));
            }
        }
    }
}

/// The stores the command names. A directory must already be an
/// initialized artifact store: restore never creates one.
fn stores(root: Option<&Path>, config: Option<&Path>) -> Result<Vec<Box<dyn ArtifactStore>>> {
    let mut stores: Vec<Box<dyn ArtifactStore>> = Vec::new();
    if let Some(root) = root {
        let initialized = std::fs::symlink_metadata(root.join("store-id"))
            .is_ok_and(|meta| meta.is_file())
            && std::fs::symlink_metadata(root.join("sha256")).is_ok_and(|meta| meta.is_dir());
        if !initialized {
            return Err(refused(
                "STORE",
                format!(
                    "{} is not an initialized artifact store (it has no store-id); give the \
                     run's own --artifact-root",
                    root.display()
                ),
            ));
        }
        stores.push(Box::new(LocalCas::open(root).map_err(|error| {
            refused(
                "STORE",
                format!("the artifact root cannot be used: {error}"),
            )
        })?));
    }
    if let Some(config) = config {
        #[cfg(target_os = "linux")]
        stores.push(Box::new(
            flow_runtime::flow_artifacts::S3Store::from_file(config).map_err(|error| {
                refused("STORE", format!("the object store cannot be used: {error}"))
            })?,
        ));
        #[cfg(not(target_os = "linux"))]
        {
            let _ = config;
            return Err(refused(
                "STORE",
                "the S3 store is not available on this platform",
            ));
        }
    }
    Ok(stores)
}

fn output_json(output: &OutputRow) -> Value {
    let mut row = json!({
        "codec_contract": output.codec_contract,
        "representation": match output.representation {
            Representation::Inline => "inline",
            Representation::External => "external",
        },
        "size": output.size,
        "digest": output.digest,
    });
    if let Some(store) = &output.store {
        row["store"] = store.clone().into();
    }
    row
}

/// Open `path` (never through a symbolic link) and check that it holds
/// exactly the recorded bytes.
fn verified_copy(path: &Path, output: &OutputRow) -> Result<File> {
    let mismatch = || {
        refused(
            "MISMATCH",
            format!(
                "{} is not an exact copy of the accepted value ({} bytes, {})",
                path.display(),
                output.size,
                output.digest
            ),
        )
    };
    let mut file = File::options()
        .read(true)
        .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
        .open(path)
        .map_err(|_| mismatch())?;
    let meta = file.metadata().map_err(|_| mismatch())?;
    if !meta.is_file() || i64::try_from(meta.len()).ok() != Some(output.size) {
        return Err(mismatch());
    }
    let mut hasher = BlobHasher::default();
    let mut buffer = vec![0; 64 * 1024];
    loop {
        let count = file.read(&mut buffer).map_err(|_| mismatch())?;
        if count == 0 {
            break;
        }
        hasher.update(&buffer[..count]).map_err(|_| mismatch())?;
    }
    let (digest, size) = hasher.finish();
    if digest != output.digest || i64::try_from(size).ok() != Some(output.size) {
        return Err(mismatch());
    }
    file.rewind().map_err(|_| mismatch())?;
    Ok(file)
}

/// `artifact-restore TASK FILE ...` (verb consumed).
pub fn restore(args: Vec<OsString>) -> Result<Outcome> {
    let mut args = args.into_iter();
    let task = args
        .next()
        .and_then(|task| task.into_string().ok())
        .filter(|task| wire::task_name(task))
        .ok_or_else(|| usage("TASK must be a task name"))?;
    let file = args
        .next()
        .filter(|file| !file.is_empty())
        .map(PathBuf::from)
        .ok_or_else(|| usage("FILE is required"))?;
    let mut slot = None;
    let mut rest = Vec::new();
    while let Some(flag) = args.next() {
        if flag == "--slot" {
            let value = args
                .next()
                .and_then(|value| value.into_string().ok())
                .filter(|value| valid_key(value))
                .ok_or_else(|| usage("--slot needs an output name"))?;
            if slot.replace(value).is_some() {
                return Err(usage("--slot is given twice"));
            }
            continue;
        }
        let takes_value = flag != "--postgres";
        rest.push(flag);
        if takes_value {
            rest.extend(args.next());
        }
    }
    let options = super::parse_options(rest.into_iter(), FLAGS, None)
        .map_err(|_| usage("the options are malformed"))?;
    let (root, config) = (
        options.storage.artifact_root.clone(),
        options.storage.object_store.clone(),
    );
    let target = Target::from_backend(options.sqlite.clone(), options.postgres)?;
    let (run, commit, outputs) = with_reader!(&target, |engine| {
        let run = match options.run.clone() {
            Some(run) => run,
            None => select_run(engine, None)?,
        };
        let (invocation, commit) = accepted(engine, &run, &task)?;
        let Some(commit) = commit else {
            return Err(refused(
                "NOT_ACCEPTED",
                format!(
                    "task {task} of run {run} is {}; only an accepted success has stored values",
                    invocation.state.as_str()
                ),
            ));
        };
        let outputs = engine.outputs(&commit).map_err(engine_error)?;
        (run, commit, outputs)
    })?;
    let names = || {
        outputs
            .iter()
            .map(|output| output.slot.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    };
    let output = match &slot {
        Some(slot) => outputs.iter().find(|output| &output.slot == slot),
        None => outputs
            .iter()
            .find(|output| output.slot == super::RETURN_SLOT),
    }
    .ok_or_else(|| {
        refused(
            "SLOT",
            match &slot {
                Some(slot) => format!(
                    "task {task} has no output {slot}; its outputs are {}",
                    names()
                ),
                None => format!(
                    "task {task} has the outputs {}; name one with --slot",
                    names()
                ),
            },
        )
    })?;
    let expired = output.expired_at_ms.is_some();
    if expired && output.representation == Representation::Inline {
        let mut copy = verified_copy(&file, output)?;
        let mut bytes = Vec::with_capacity(usize::try_from(output.size).unwrap_or(0));
        copy.read_to_end(&mut bytes)
            .map_err(|_| refused("MISMATCH", format!("{} could not be read", file.display())))?;
        with_engine!(&target, false, |engine| engine
            .restore_value(&commit, &output.slot, &bytes)
            .map_err(|error| match error {
                flow_engine::Error::Rejected(_) => refused(
                    "MISMATCH",
                    format!("{} changed while it was copied", file.display()),
                ),
                other => engine_error(other),
            })?)?;
        return Ok(reply(&run, &task, output, "expired"));
    }
    if root.is_none() && config.is_none() {
        return Err(usage(
            "name the store with --artifact-root or --object-store",
        ));
    }
    let artifact = output.artifact().ok_or_else(|| {
        refused(
            "INLINE",
            format!(
                "output {} of task {task} is stored in the deployment itself (inline); there are \
                 no store bytes to restore",
                output.slot
            ),
        )
    })?;
    let stores = stores(root.as_deref(), config.as_deref())?;
    let store = stores
        .iter()
        .find(|store| store.identity() == artifact.store)
        .ok_or_else(|| {
            refused(
                "STORE",
                format!(
                    "output {} of task {task} is in store {}; the given stores are {}",
                    output.slot,
                    artifact.store,
                    stores
                        .iter()
                        .map(|store| store.identity())
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
            )
        })?;
    let mut copy = verified_copy(&file, output)?;
    let unreachable =
        |error: ArtifactError| refused("STORE", format!("the artifact store failed: {error}"));
    let size = u64::try_from(artifact.size).map_err(|_| unreachable(ArtifactError::Corrupt))?;
    let put = |copy: &mut File| -> Result<()> {
        copy.rewind()
            .map_err(|_| refused("MISMATCH", format!("{} could not be read", file.display())))?;
        match store.put(&artifact.digest, size, copy) {
            Ok(_) => {}
            // The copy changed after it was checked.
            Err(ArtifactError::Corrupt) => {
                return Err(refused(
                    "MISMATCH",
                    format!("{} changed while it was copied", file.display()),
                ));
            }
            Err(error) => return Err(unreachable(error)),
        }
        store.verify(&artifact).map_err(unreachable)
    };
    let found = match store.verify(&artifact) {
        Ok(()) => "intact",
        Err(ArtifactError::Missing) => "missing",
        Err(ArtifactError::Corrupt) => "corrupt",
        Err(error) => return Err(unreachable(error)),
    };
    if found != "intact" {
        put(&mut copy)?;
    }
    if !expired {
        return Ok(reply(&run, &task, output, found));
    }
    // The object is in place; record the value back. While the orphan
    // sweep is removing the object, store it again and record that first.
    with_engine!(&target, false, |engine| {
        let mut rounds = 0;
        loop {
            match engine.restore_value(&commit, &output.slot, &[]) {
                Ok(restored) => break restored,
                Err(flow_engine::Error::StoreAgain(rows)) if rounds < 3 => {
                    rounds += 1;
                    put(&mut copy)?;
                    for row in rows {
                        engine.stored_again(&row).map_err(engine_error)?;
                    }
                }
                Err(error) => return Err(engine_error(error)),
            }
        }
    })?;
    Ok(reply(&run, &task, output, "expired"))
}

/// `found`: `intact`, `missing` or `corrupt` for the store's object, or
/// `expired` when the value was restored in the deployment too (a value
/// restored concurrently by another command also answers `expired`).
fn reply(run: &str, task: &str, output: &OutputRow, found: &str) -> Outcome {
    Outcome::Reply(
        json!({
            "version": 1,
            "route": "engine",
            "run": run,
            "task": task,
            "slot": output.slot,
            "found": found,
            "output": output_json(output),
        }),
        0,
    )
}

/// Rows per table the ancestry snapshot may hold; beyond it the read is
/// refused rather than truncated.
const MAX_ROWS: usize = 1 << 21;

const UNAVAILABLE: &str = "ORDINARY_ANCESTRY_UNAVAILABLE";
const SOURCE: &str = "CATALOG_SOURCE_FAILED";

/// The run's stored plan, if it still has the run's revision.
fn stored_plan(
    snapshot: &read::Snapshot,
    run: &str,
) -> std::result::Result<PlanSpec, &'static str> {
    let revision = &snapshot
        .runs
        .iter()
        .find(|row| row.run == run)
        .ok_or(UNAVAILABLE)?
        .revision;
    snapshot
        .plans
        .get(revision)
        .and_then(|document| PlanSpec::parse(document))
        .filter(|plan| plan.revision() == *revision)
        .ok_or(UNAVAILABLE)
}

/// Ancestry is only reported from rows that are exactly the run's plan: the
/// task's invocation pins the planned definition and inputs, and its stored
/// edges are the planned edges. A store whose rows were changed after
/// admission reports no ancestry rather than a different one.
fn planned(
    plan: &PlanSpec,
    invocation: Option<&InvocationRow>,
    into: &[flow_store_api::EdgeRow],
) -> std::result::Result<(), &'static str> {
    let invocation = invocation.ok_or(UNAVAILABLE)?;
    let task = plan
        .tasks
        .iter()
        .find(|task| task.task == invocation.id.task)
        .ok_or(UNAVAILABLE)?;
    let key = |predecessor: &str,
               kind,
               slot: &Option<String>,
               parameter: &Option<String>,
               optional,
               binding| {
        (
            predecessor.to_owned(),
            kind,
            slot.clone(),
            parameter.clone(),
            optional,
            binding,
        )
    };
    let mut expected: Vec<_> = task
        .after
        .iter()
        .map(|e| {
            key(
                &e.predecessor,
                e.kind,
                &e.slot,
                &e.parameter,
                e.optional,
                e.binding,
            )
        })
        .collect();
    let mut stored: Vec<_> = into
        .iter()
        .map(|e| {
            key(
                &e.predecessor,
                e.kind,
                &e.slot,
                &e.parameter,
                e.optional,
                e.binding,
            )
        })
        .collect();
    expected.sort_unstable();
    stored.sort_unstable();
    if invocation.definition == task.definition
        && invocation.inputs == task.inputs
        && expected == stored
    {
        Ok(())
    } else {
        Err(UNAVAILABLE)
    }
}

/// The DATA ancestry of one accepted attempt of an engine deployment, or
/// `Ok(None)` when `selector` (a SQLite path or `--postgres`) is not an
/// engine deployment holding that attempt, so the old reader answers.
pub fn upstream(
    selector: &OsStr,
    task: &str,
    attempt: &str,
) -> std::result::Result<Option<Value>, &'static str> {
    if !(wire::task_name(task) && valid_key(attempt)) {
        return Err(UNAVAILABLE);
    }
    if selector == "--postgres" {
        let endpoint = SocketEndpoint::from_env().map_err(|_| SOURCE)?;
        let client = endpoint.connect_engine(false).map_err(|_| SOURCE)?;
        let store = match flow_store_postgres::v2::PostgresStore::open(client, super::SCHEMA) {
            Ok(store) => store,
            Err(StoreError::Format { .. }) => return Ok(None),
            Err(_) => return Err(SOURCE),
        };
        // A database may hold PreviewStore runs beside the engine's: an
        // attempt the engine does not know is the old reader's to answer.
        return match ancestry(store, task, attempt) {
            Err(UNAVAILABLE) => Ok(None),
            other => other.map(Some),
        };
    }
    let store = match flow_store::v2::SqliteStore::open_read_only(Path::new(selector)) {
        Ok(store) => store,
        Err(StoreError::Format { .. }) => return Ok(None),
        Err(_) => return Err(SOURCE),
    };
    ancestry(store, task, attempt).map(Some)
}

fn ancestry<S: Store + Sessions>(
    mut store: S,
    task: &str,
    attempt: &str,
) -> std::result::Result<Value, &'static str> {
    let snapshot = read::session(&mut store, Intent::Read, |session| {
        read::snapshot(session, Scope::Deployment, MAX_ROWS)
    })
    .map_err(|_| SOURCE)?
    .ok_or(SOURCE)?;
    let root = snapshot
        .acceptances
        .iter()
        .find(|row| row.attempt == attempt && row.invocation.task == task)
        .filter(|row| row.status == OutcomeStatus::Succeeded)
        .ok_or(UNAVAILABLE)?;
    let run = root.invocation.run.clone();
    let plan = stored_plan(&snapshot, &run)?;
    let mut engine = Engine::open(store).map_err(|_| SOURCE)?;
    let mut seen = BTreeSet::from([task.to_owned()]);
    let mut pending = VecDeque::from([task.to_owned()]);
    let mut nodes = Vec::new();
    let mut edges = Vec::new();
    while let Some(name) = pending.pop_front() {
        // The task's accepted success in this run, or the acceptance a
        // linked run bound for it (in the run that accepted it).
        let mut node = match snapshot.acceptance(&run, &name) {
            Some(own) => {
                if own.status != OutcomeStatus::Succeeded {
                    return Err(UNAVAILABLE);
                }
                json!({"task": name, "attempt": own.attempt, "commit": own.commit,
                       "outcome": own.outcome})
            }
            None => {
                let binding = engine
                    .binding(&run, &name)
                    .map_err(|_| SOURCE)?
                    .ok_or(UNAVAILABLE)?;
                let bound = snapshot
                    .acceptances
                    .iter()
                    .find(|row| row.commit == binding.commit)
                    // The bound acceptance is this task's, in the run the
                    // binding names: never another task's equal value.
                    .filter(|row| {
                        row.status == OutcomeStatus::Succeeded
                            && row.invocation.task == name
                            && row.invocation.run == binding.source_run
                    })
                    .ok_or(UNAVAILABLE)?;
                json!({"task": name, "attempt": bound.attempt, "commit": bound.commit,
                       "outcome": bound.outcome, "bound_from": binding.source_run})
            }
        };
        let succeeded = |predecessor: &str| {
            snapshot
                .invocation(&run, predecessor)
                .is_some_and(|row| row.state == InvocationState::Succeeded)
        };
        let into = snapshot.edges_into(&run, &name);
        planned(&plan, snapshot.invocation(&run, &name), into)?;
        let supplied: BTreeSet<&str> = into
            .iter()
            .filter(|edge| edge.kind == EdgeKind::Data && succeeded(&edge.predecessor))
            .map(|edge| edge.predecessor.as_str())
            .collect();
        let mut control_only: Vec<&str> = into
            .iter()
            .filter(|edge| edge.kind == EdgeKind::Control)
            .map(|edge| edge.predecessor.as_str())
            .filter(|predecessor| !supplied.contains(predecessor))
            .collect();
        control_only.sort_unstable();
        control_only.dedup();
        node["control_only"] = control_only.into();
        nodes.push(node);
        for edge in into.iter().filter(|edge| {
            edge.kind == EdgeKind::Data && supplied.contains(edge.predecessor.as_str())
        }) {
            edges.push(json!({
                "consumer": name,
                "input": edge.parameter,
                "upstream": edge.predecessor,
                "upstream_slot": edge.slot,
            }));
            if seen.insert(edge.predecessor.clone()) {
                pending.push_back(edge.predecessor.clone());
            }
        }
    }
    // Nodes by task and edges by (consumer, input): one order for one graph.
    nodes.sort_by(|a, b| a["task"].as_str().cmp(&b["task"].as_str()));
    edges.sort_by(|a, b| {
        (a["consumer"].as_str(), a["input"].as_str())
            .cmp(&(b["consumer"].as_str(), b["input"].as_str()))
    });
    Ok(json!({
        "scope": "ORDINARY_ACCEPTED_TASK_DATA",
        "route": "engine",
        "ancestry": {
            "deployment": {
                "namespace": snapshot.deployment.namespace,
                "incarnation": snapshot.deployment.incarnation,
            },
            "root": {"run": run, "revision": root.invocation.revision, "task": task},
            "nodes": nodes,
            "edges": edges,
        },
    }))
}
