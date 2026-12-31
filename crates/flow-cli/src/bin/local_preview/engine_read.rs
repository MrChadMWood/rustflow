//! `flow-local __engine_read`: the shared v2 reader over an execution-engine
//! deployment, on SQLite (`--db PATH`, repeatable for a workspace), the
//! PostgreSQL deployment named by `RUSTFLOW_POSTGRES_DSN` (`--postgres`), or
//! the deployment of a backend profile (`--profile FILE` or `--backend NAME`,
//! as `rflow ... --target T` resolves to; the only source when given).
//!
//! ```text
//! __engine_read export-workspace DEST  SOURCE...   static rustflow.read/2 catalog
//! __engine_read history ARCHIVE [--limit N] [--object-store FILE] SOURCE
//!                                                  outcome and run batches
//! __engine_read history-compact ARCHIVE SOURCE      pack acknowledged outcome batches
//! __engine_read history-read ARCHIVE [--generation G] [--after BATCH] [--limit N] SOURCE
//!                                                  outcome batches as of one generation
//! __engine_read openlineage [--run RUN] SOURCE      OpenLineage 2-0-2 declared and run events
//! __engine_read lineage-emit --to DEST... [--object-store FILE] [OPTIONS] SOURCE
//!                                                  durable segments
//! __engine_read inspect --run RUN SOURCE            one run with every attempt
//! ```
//!
//! `export-workspace` and `openlineage` publish the failure class of a
//! failed attempt; `--failure-messages` adds its redacted message. `inspect`
//! is local and always shows the redacted message. With `--source`
//! (`generate.source-in-exports`) they also publish each declared task's
//! source text; each applies the registered flows' `generate.*` overrides.
//!
//! Every reader read is one snapshot; only `history`, `history-compact`
//! and `lineage-emit` write (their reservation, acknowledgement and pack
//! rows). Their destination
//! is a directory, or an `s3://bucket/prefix` URL with `--object-store
//! FILE`, the S3 store configuration whose endpoint and keys reach it.
use super::engine::SCHEMA;
use super::store::SocketEndpoint;
use flow_model::Error;
use flow_store::v2::SqliteStore;
use flow_store_api::read::{self, Scope, Sessions, Snapshot};
use flow_store_api::{Intent, StoreError};
use flow_store_postgres::v2::PostgresStore;
use serde_json::{Value, json};
use std::ffi::OsString;
use std::path::{Path, PathBuf};

/// Deployment snapshots with their backend (`sqlite` or `postgres`).
pub(crate) type Sources = [(Snapshot, &'static str)];

/// The deployment's OpenLineage job namespace, the declared (static job
/// and dataset) events, the run events and the events skipped as too large.
pub(crate) type Lineage = (String, Vec<Value>, Vec<Value>, Vec<Value>);

/// Remove (or with `true` only list) a catalog destination's generations
/// beyond `keep`.
pub(crate) type Prune = fn(&Path, Option<u32>, bool) -> Result<Vec<String>, Error>;

/// [`Exporters::lineage`]: `(snapshot, run, failure messages, evaluator
/// runs, task source)`.
pub(crate) type LineageExport =
    fn(&Snapshot, Option<&str>, bool, bool, bool) -> Result<Lineage, Error>;

/// The presentation side, which lives with the catalog commands of the
/// installed binary that links this reader.
pub(crate) struct Exporters {
    /// Publish one rustflow.read/2 generation from `(snapshot, backend)`s
    /// under the export options given (`--failure-messages`,
    /// `--runs-per-flow N`, `--days N`, `--keep-generations N`), which the
    /// publisher parses.
    pub publish: fn(&Path, &Sources, &[OsString]) -> Result<Value, Error>,
    /// Whether `publish` with these arguments would change the
    /// destination. Reads only.
    pub pending: fn(&Path, &Sources, &[OsString]) -> Result<bool, Error>,
    /// Remove the generations of a destination beyond `keep`, or with
    /// `true` only list them: the generations, in name order.
    pub prune: Prune,
    /// OpenLineage events of one run, or of every run, with or without
    /// redacted failure messages: `(namespace, declared, events, skipped)`.
    /// The third flag includes sensor and recovery evaluator runs, the
    /// last each declared task's source text.
    pub lineage: LineageExport,
    /// Every event of a deployment snapshot, exported or skipped, with its
    /// identity, for durable emission ([`lineage_emit`]); the flags as for
    /// `lineage`.
    pub emission: fn(&Snapshot, bool, bool, bool) -> Result<lineage_emit::Emission, Error>,
    /// Rows per table one snapshot may hold.
    pub max_rows: usize,
}

#[path = "lineage_emit.rs"]
pub(crate) mod lineage_emit;

/// The exporters of the installed binary, set once at its start. A build
/// without them (tests) leaves it empty, and its workers never claim
/// `catalog.export`.
pub(crate) static INSTALLED: std::sync::OnceLock<Exporters> = std::sync::OnceLock::new();

/// One whole-deployment snapshot of an open store, in one read session.
pub(crate) fn deployment_snapshot(
    store: &mut dyn Sessions,
    max_rows: usize,
) -> Result<Snapshot, Error> {
    read::session(store, Intent::Read, |session| {
        read::snapshot(session, Scope::Deployment, max_rows)
    })
    .map_err(store_error)?
    .ok_or(TOO_LARGE)
}

const USAGE: Error = Error("INVALID_ARGUMENTS");
const SOURCE: Error = Error("ENGINE_SOURCE_FAILED");
const FORMAT: Error = Error("ENGINE_STORE_FORMAT");
const TOO_LARGE: Error = Error("ENGINE_READ_TOO_LARGE");
const NOT_FOUND: Error = Error("ENGINE_RUN_NOT_FOUND");

enum Source {
    Sqlite(PathBuf),
    Postgres,
    Profile(Box<super::deployment::Profile>),
}

enum Opened {
    Sqlite(SqliteStore),
    Postgres(Box<PostgresStore>),
}

impl Opened {
    fn backend(&self) -> &'static str {
        match self {
            Self::Sqlite(_) => "sqlite",
            Self::Postgres(_) => "postgres",
        }
    }

    fn sessions(&mut self) -> &mut dyn Sessions {
        match self {
            Self::Sqlite(store) => store,
            Self::Postgres(store) => store.as_mut(),
        }
    }
}

fn store_error(error: StoreError) -> Error {
    match error {
        StoreError::Format { .. } => FORMAT,
        _ => SOURCE,
    }
}

fn open(source: &Source, write: bool) -> Result<Opened, Error> {
    match source {
        Source::Sqlite(path) => {
            if !path.is_file() {
                return Err(SOURCE);
            }
            SqliteStore::open(path)
                .map(Opened::Sqlite)
                .map_err(store_error)
        }
        Source::Postgres => {
            let endpoint = SocketEndpoint::from_env().map_err(|_| SOURCE)?;
            let client = endpoint.connect_engine(!write).map_err(|_| SOURCE)?;
            PostgresStore::open(client, SCHEMA)
                .map(|store| Opened::Postgres(Box::new(store)))
                .map_err(store_error)
        }
        Source::Profile(profile) => match profile.open_store() {
            Ok(super::deployment::ProfileStore::Sqlite(store)) => Ok(Opened::Sqlite(store)),
            Ok(super::deployment::ProfileStore::Postgres(store)) => Ok(Opened::Postgres(store)),
            Err(_) => Err(SOURCE),
        },
    }
}

/// `--profile FILE` or `--backend NAME` off `args`, as the source of a
/// command that names no other.
fn profile_source(args: &[OsString]) -> Result<(Option<Source>, Vec<OsString>), Error> {
    let (profile, rest) =
        super::deployment::profile_args(args.to_vec()).map_err(|error| match error {
            super::Error::Usage => USAGE,
            _ => SOURCE,
        })?;
    Ok((
        profile.map(|profile| Source::Profile(Box::new(profile))),
        rest,
    ))
}

fn snapshot(opened: &mut Opened, scope: Scope<'_>, max_rows: usize) -> Result<Snapshot, Error> {
    read::session(opened.sessions(), Intent::Read, |session| {
        read::snapshot(session, scope, max_rows)
    })
    .map_err(store_error)?
    .ok_or(TOO_LARGE)
}

/// Positional operands, `--run`, `--limit` and the sources.
#[derive(Default)]
struct Args {
    operands: Vec<OsString>,
    run: Option<String>,
    limit: Option<u32>,
    failure_messages: bool,
    /// `openlineage`: also export sensor and recovery evaluator runs.
    include_evaluations: bool,
    /// `openlineage` and `export-workspace`: carry each task's source text.
    source: bool,
    /// Catalog export options, passed to the publisher as given.
    export: Vec<OsString>,
    /// `history`'s S3 store configuration for an `s3://` archive.
    object_store: Option<PathBuf>,
    /// `history-read`: the pinned generation and the page cursor.
    generation: Option<i64>,
    after: Option<String>,
    sources: Vec<Source>,
}

fn parse(args: &[OsString]) -> Result<Args, Error> {
    let mut out = Args::default();
    let (profile, args) = profile_source(args)?;
    let mut rest = args.iter();
    while let Some(arg) = rest.next() {
        let text = |value: Option<&OsString>| {
            value
                .and_then(|v| v.to_str())
                .filter(|v| !v.is_empty())
                .map(str::to_owned)
                .ok_or(USAGE)
        };
        match arg.to_str() {
            Some("--db") => out
                .sources
                .push(Source::Sqlite(PathBuf::from(rest.next().ok_or(USAGE)?))),
            Some("--postgres") => {
                if out.sources.iter().any(|s| matches!(s, Source::Postgres)) {
                    return Err(USAGE);
                }
                out.sources.push(Source::Postgres);
            }
            Some("--run") if out.run.is_none() => out.run = Some(text(rest.next())?),
            Some("--generation") if out.generation.is_none() => {
                out.generation = Some(
                    text(rest.next())?
                        .parse()
                        .ok()
                        .filter(|n| *n >= 0)
                        .ok_or(USAGE)?,
                );
            }
            Some("--after") if out.after.is_none() => out.after = Some(text(rest.next())?),
            Some("--object-store") if out.object_store.is_none() => {
                out.object_store = Some(PathBuf::from(text(rest.next())?));
            }
            Some("--failure-messages") if !out.failure_messages => out.failure_messages = true,
            Some("--include-evaluations") if !out.include_evaluations => {
                out.include_evaluations = true;
            }
            Some("--source") if !out.source => out.source = true,
            Some(flag @ ("--runs-per-flow" | "--days" | "--keep-generations")) => {
                out.export.push(flag.into());
                out.export.push(rest.next().ok_or(USAGE)?.clone());
            }
            Some("--limit") if out.limit.is_none() => {
                out.limit = Some(
                    text(rest.next())?
                        .parse()
                        .ok()
                        .filter(|n| (1..=flow_model::native_task::MAX_DISCOVERY_PAGE).contains(n))
                        .ok_or(USAGE)?,
                );
            }
            Some(flag) if flag.starts_with("--") => return Err(USAGE),
            _ => out.operands.push(arg.clone()),
        }
    }
    match profile {
        Some(_) if !out.sources.is_empty() => return Err(USAGE),
        Some(profile) => out.sources.push(profile),
        None if out.sources.is_empty() => return Err(USAGE),
        None => {}
    }
    Ok(out)
}

pub(crate) fn execute(args: &[OsString], exporters: &Exporters) -> Result<Value, Error> {
    let [verb, rest @ ..] = args else {
        return Err(USAGE);
    };
    if verb == "lineage-emit" {
        return emit_lineage(rest, exporters);
    }
    let args = parse(rest)?;
    let single = || match args.sources.as_slice() {
        [one] => Ok(one),
        _ => Err(USAGE),
    };
    if args.include_evaluations && verb != "openlineage" {
        return Err(USAGE);
    }
    if args.source && verb != "openlineage" && verb != "export-workspace" {
        return Err(USAGE);
    }
    match (verb.to_str(), args.operands.as_slice()) {
        (Some("export-workspace"), [destination]) => {
            if args.run.is_some() || args.limit.is_some() || args.sources.len() > 8 {
                return Err(USAGE);
            }
            let mut snapshots = Vec::with_capacity(args.sources.len());
            for source in &args.sources {
                let mut opened = open(source, false)?;
                snapshots.push((
                    snapshot(&mut opened, Scope::Deployment, exporters.max_rows)?,
                    opened.backend(),
                ));
            }
            let mut options = args.export.clone();
            if args.failure_messages {
                options.push("--failure-messages".into());
            }
            if args.source {
                options.push("--source".into());
            }
            (exporters.publish)(Path::new(destination), &snapshots, &options)
        }
        _ if !args.export.is_empty() && verb != "export-workspace" => Err(USAGE),
        (Some("history"), [archive]) => {
            if args.run.is_some() || args.failure_messages {
                return Err(USAGE);
            }
            history(
                single()?,
                Path::new(archive),
                args.object_store.as_deref(),
                args.limit
                    .unwrap_or(flow_model::native_task::MAX_DISCOVERY_PAGE),
            )
        }
        _ if (args.generation.is_some() || args.after.is_some()) && verb != "history-read" => {
            Err(USAGE)
        }
        (Some("history-compact"), [archive]) => {
            if args.run.is_some() || args.failure_messages || args.limit.is_some() {
                return Err(USAGE);
            }
            let archive = target(
                Path::new(archive),
                args.object_store.as_deref(),
                "HISTORY_ARCHIVE_FAILED",
            )?;
            let mut opened = open(single()?, true)?;
            let backend = opened.backend();
            super::history_compact::compact(opened.sessions(), backend, &archive)
        }
        (Some("history-read"), [archive]) => {
            if args.run.is_some() || args.failure_messages {
                return Err(USAGE);
            }
            let limit = args
                .limit
                .unwrap_or(super::history_compact::DEFAULT_READ_PAGE);
            if limit > super::history_compact::MAX_READ_PAGE {
                return Err(USAGE);
            }
            let archive = target(
                Path::new(archive),
                args.object_store.as_deref(),
                "HISTORY_ARCHIVE_FAILED",
            )?;
            let mut opened = open(single()?, false)?;
            let backend = opened.backend();
            super::history_compact::read(
                opened.sessions(),
                backend,
                &archive,
                args.generation,
                args.after.as_deref(),
                limit,
            )
        }
        (Some("openlineage"), []) => {
            if args.limit.is_some() {
                return Err(USAGE);
            }
            let mut opened = open(single()?, false)?;
            let scope = args.run.as_deref().map_or(Scope::Deployment, Scope::Run);
            let snapshot = snapshot(&mut opened, scope, exporters.max_rows)?;
            if args.run.is_some() && snapshot.runs.is_empty() {
                return Err(NOT_FOUND);
            }
            let (namespace, declared, events, skipped) = (exporters.lineage)(
                &snapshot,
                args.run.as_deref(),
                args.failure_messages,
                args.include_evaluations,
                args.source,
            )?;
            Ok(json!({"schema":"rustflow.openlineage-export/1",
                "deployment":snapshot.deployment.incarnation,"namespace":namespace,
                "declared":declared,"events":events,"skipped":skipped}))
        }
        (Some("inspect"), []) => {
            let run = args.run.as_deref().ok_or(USAGE)?;
            if args.limit.is_some() || args.failure_messages {
                return Err(USAGE);
            }
            let mut opened = open(single()?, false)?;
            let snapshot = snapshot(&mut opened, Scope::Run(run), exporters.max_rows)?;
            inspect(&snapshot, opened.backend())
        }
        _ => Err(USAGE),
    }
}

/// Rows per table an attempt-history read may hold (as the catalog
/// source's `engine_source::MAX_ROWS`).
const INSPECT_ROWS: usize = 1 << 21;

/// The attempt history of one run, for the old command form
/// `inspect-attempts --db PATH | --postgres` once its run is chosen.
pub(crate) fn inspect_run(source: &[OsString], run: &str) -> Result<Value, Error> {
    let args = parse(source)?;
    let [one] = args.sources.as_slice() else {
        return Err(USAGE);
    };
    if args.run.is_some()
        || args.limit.is_some()
        || args.failure_messages
        || args.include_evaluations
        || args.source
        || !args.export.is_empty()
        || !args.operands.is_empty()
    {
        return Err(USAGE);
    }
    let mut opened = open(one, false)?;
    let snapshot = snapshot(&mut opened, Scope::Run(run), INSPECT_ROWS)?;
    inspect(&snapshot, opened.backend())
}

/// `lineage-emit --to DEST... [--object-store FILE] [--events F,..]
/// [--failure-messages] [--limit N] (--db PATH | --postgres | --profile FILE
/// | --backend NAME)`.
fn emit_lineage(args: &[OsString], exporters: &Exporters) -> Result<Value, Error> {
    let mut destinations = Vec::new();
    let mut object_store = None;
    let (mut source, args) = profile_source(args)?;
    let profiled = source.is_some();
    let mut options = Vec::new();
    let mut rest = args.iter();
    while let Some(arg) = rest.next() {
        match arg.to_str() {
            Some("--to") => destinations.push(PathBuf::from(rest.next().ok_or(USAGE)?)),
            Some("--object-store") if object_store.is_none() => {
                object_store = Some(PathBuf::from(rest.next().ok_or(USAGE)?));
            }
            Some("--db") if source.is_none() && !profiled => {
                source = Some(Source::Sqlite(PathBuf::from(rest.next().ok_or(USAGE)?)));
            }
            Some("--postgres") if source.is_none() && !profiled => {
                source = Some(Source::Postgres);
            }
            Some(flag @ ("--events" | "--limit")) => {
                options.push(OsString::from(flag));
                options.push(rest.next().ok_or(USAGE)?.clone());
            }
            Some("--failure-messages" | "--include-evaluations" | "--source") => {
                options.push(arg.clone());
            }
            _ => return Err(USAGE),
        }
    }
    let options = lineage_emit::Options::parse(&options)?;
    let targets = destinations
        .iter()
        .map(|destination| {
            target(
                destination,
                object_store.as_deref(),
                "LINEAGE_DESTINATION_FAILED",
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut opened = open(&source.ok_or(USAGE)?, true)?;
    let backend = opened.backend();
    lineage_emit::emit(opened.sessions(), backend, exporters, &targets, &options)
}

/// A command's destination: a directory, or an `s3://` URL with an object
/// store configuration; `--object-store` without a URL, or a URL without
/// it, is a usage error, and an unusable configuration is `failed`.
fn target(
    destination: &Path,
    object_store: Option<&Path>,
    failed: &'static str,
) -> Result<super::destination::Target, Error> {
    let url = destination
        .to_str()
        .is_some_and(|text| text.contains("://"));
    if url != object_store.is_some()
        || url
            && destination
                .to_str()
                .and_then(super::destination::s3_url)
                .is_none()
    {
        return Err(USAGE);
    }
    super::destination::from_command(destination, object_store).map_err(|_| Error(failed))
}

fn history(
    source: &Source,
    archive: &Path,
    object_store: Option<&Path>,
    limit: u32,
) -> Result<Value, Error> {
    let archive = target(archive, object_store, "HISTORY_ARCHIVE_FAILED")?;
    let mut opened = open(source, true)?;
    let backend = opened.backend();
    super::history_export::export(opened.sessions(), backend, &archive, limit)
}

/// The units one invocation occupies, each with its stream's standing at
/// the snapshot: the unit's facts and the accepted success that owns them.
fn order_json(s: &Snapshot, run: &str, task: &str) -> Vec<Value> {
    s.members_of(run, task)
        .iter()
        .map(|m| {
            let unit = s.unit(&m.stream, &m.position);
            json!({"stream":m.stream,"position":m.position,
                "label":unit.map(|u| &u.label),
                "facts":unit.map(|u| u.facts.iter().map(|f| f.as_str()).collect::<Vec<_>>()),
                "grouped":unit.map(|u| u.grouped),
                "evidence":unit.and_then(|u| u.commit.as_ref().map(|commit| json!({
                    "commit":commit,"run":u.run,"task":u.task,
                    "accepted_at_ms":u.accepted_at_ms})))})
        })
        .collect()
}

/// Guard 9's retained decisions of one invocation, each gate tree parsed.
fn gate_decisions_json(s: &Snapshot, run: &str, task: &str) -> Vec<Value> {
    s.decisions_of(run, task)
        .iter()
        .map(|d| {
            json!({"epoch":d.epoch,"kind":d.kind.as_str(),
                "gates":serde_json::from_str::<Value>(&d.gates).unwrap_or(Value::Null),
                "cut_ms":d.cut_ms,"decided_at_ms":d.decided_at_ms})
        })
        .collect()
}

/// One run with its invocations, edges and every attempt.
fn inspect(s: &Snapshot, backend: &str) -> Result<Value, Error> {
    let [run] = s.runs.as_slice() else {
        return Err(NOT_FOUND);
    };
    let invocations: Vec<Value> = s
        .invocations
        .iter()
        .map(|i| {
            let accepted = s.acceptance(&i.id.run, &i.id.task);
            json!({"task":i.id.task,"state":i.state.as_str(),"epoch":i.epoch,
                "retries_used":i.retries_used,"trigger_rule":i.trigger_rule.as_str(),
                "queue":i.queue,"failure":i.failure,"attempt_timeout_ms":i.attempt_timeout_ms,
                "after":s.edges_into(&i.id.run, &i.id.task).iter().map(|e| json!({
                    "task":e.predecessor,"kind":e.kind.as_str(),"slot":e.slot,
                    "parameter":e.parameter,"optional":e.optional})).collect::<Vec<_>>(),
                "accepted":accepted.map(|a| json!({"commit":a.commit,"attempt":a.attempt,
                    "status":match a.status {
                        flow_model::native_task::OutcomeStatus::Succeeded => "succeeded",
                        flow_model::native_task::OutcomeStatus::Failed => "failed",
                    },
                    "outcome":a.outcome,"accepted_at_ms":a.accepted_at_ms,
                    "outputs":s.outputs_of(&a.commit).iter().map(|o| json!({"slot":o.slot,
                        "size":o.size,"digest":o.digest})).collect::<Vec<_>>()})),
                "attempts":s.attempts_of(&i.id.run, &i.id.task).iter().map(|a| {
                    let report: Value = serde_json::from_slice(&a.report).unwrap_or(Value::Null);
                    // The generation settings the attempt ran under (PC-09).
                    let generate = flow_engine::generation::GenerationSettings::of_record(
                        &a.placement,
                    )
                    .record();
                    json!({"id":a.id,"epoch":a.epoch,"state":a.state.as_str(),
                        "worker":a.worker_incarnation,"started_at_ms":a.started_at_ms,
                        "lease_until_ms":a.lease_until_ms,"ended_at_ms":a.ended_at_ms,
                        "commit":a.commit,
                        "failure_class":a.failure_class,"report":report,"generate":generate})
                }).collect::<Vec<_>>(),
                "order":order_json(s, &i.id.run, &i.id.task),
                "gate_decisions":gate_decisions_json(s, &i.id.run, &i.id.task)})
        })
        .collect();
    Ok(
        json!({"schema":"rustflow.engine-inspect/1","backend":backend,
        "deployment":s.deployment.incarnation,"read_at_ms":s.read_at_ms,
        "run":{"id":run.run,"revision":run.revision,"created_at_ms":run.created_at_ms,
            "tasks":run.tasks,"sealed":run.sealed,
            "cancel_requested_at_ms":run.cancel_requested_at_ms},
        "invocations":invocations,
        "workers":s.workers.iter().map(|w| json!({"incarnation":w.incarnation,
            "logical_id":w.logical_id,"host":w.host})).collect::<Vec<_>>()}),
    )
}
