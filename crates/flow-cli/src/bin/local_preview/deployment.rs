//! Shared deployments of the execution engine.
//!
//! A *backend profile* names one deployment: a SQLite file, or one schema of
//! one PostgreSQL database reached over a Unix socket or TCP with verified
//! TLS (`flow_store_postgres::transport`). Several deployments may share a
//! database, one per schema. Every node that names the same profile joins the same
//! deployment:
//!
//! - `deploy init` creates the deployment, in a new schema or an existing
//!   one that is completely empty and owned by the login (no other existing
//!   schema is adopted);
//! - `deploy status` reads it and its workers;
//! - `deploy submit --run RUN` submits a plan (stdin, from the SDK) without
//!   executing it, `deploy inspect --run RUN` reports a run and
//!   `deploy cancel --run RUN [--task TASK]` cancels it or one task;
//! - `recovery list | inspect | resolve` with a profile flag resolve the
//!   deployment's holds (`engine_recovery`);
//! - `worker` registers this node with its measured capability and serves
//!   every run of the deployment until it is drained, stopped or idle;
//! - `workers list` and `workers drain INCARNATION` operate the registry;
//! - `workers inspect`, `tasks explain`, `policy …` and `domains …` (in
//!   [`eligibility`]) answer and change which workers may run
//!   which tasks;
//! - `maintenance status` reports the deployment's maintenance jobs, which
//!   `worker` claims when it is idle unless started with `--no-maintenance`.
//!
//! Leases and every decision use the database's clock only. Placement is not
//! isolation: a worker that can reach the control database can act as any
//! worker of the deployment (see the shared-deployments runbook).

use super::engine;
use super::wire::Plan;
use super::{Error, Result, write_response};
use flow_engine::automation::fill;
use flow_engine::eligibility::{Bounds, MAX_BOUND, Roles, WorkerProfile};
use flow_engine::{Engine, MAX_EXPLANATION_BYTES, MaintenanceSettings, MaintenanceStatus};
use flow_model::native_task::{LossPolicy, MAX_DISCOVERY_PAGE, Rejection, valid_key};
use flow_runtime::exec::{
    CatalogHook, ExecOptions, Exit, HistoryHook, ImportHook, LineageHook, Maintenance,
    python::PythonPrograms, serve_with_exit,
};
use flow_store_api::{
    AutomationKind, MaintenanceJobRow, MaintenanceKind, MaintenanceState, Store, StoreError,
    WorkerRow,
};
use flow_store_postgres::transport::Endpoint;
use flow_store_postgres::v2::{Existing, PostgresStore};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::io::{BufRead, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

const PROFILE_LIMIT: u64 = 64 * 1024;
const PASSWORD_LIMIT: u64 = 1024;
const MAX_SLOTS: usize = 64;
const MAX_QUEUES: usize = 32;
/// Default namespace of a deployment a profile initializes.
const DEFAULT_NAMESPACE: &str = "deployment";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProfileFile {
    version: u32,
    backend: String,
    #[serde(default)]
    url: Option<String>,
    #[serde(default)]
    password_file: Option<PathBuf>,
    /// The name of an environment variable holding the password.
    #[serde(default)]
    password_env: Option<String>,
    #[serde(default)]
    schema: Option<String>,
    #[serde(default)]
    path: Option<PathBuf>,
    #[serde(default)]
    namespace: Option<String>,
    /// Keep the deployment's group roles (`grants`). PostgreSQL only.
    #[serde(default)]
    roles: bool,
    /// The roles' name prefix; the schema by default.
    #[serde(default)]
    role_prefix: Option<String>,
    /// `rflow run --apply` creates the deployment when its schema does not
    /// exist. PostgreSQL only; off by default.
    #[serde(default)]
    create_schema: bool,
}

#[derive(Clone)]
enum Backend {
    Sqlite(PathBuf),
    Postgres {
        endpoint: Arc<Endpoint>,
        schema: String,
    },
}

/// One parsed backend profile. Holds a password: no `Debug`.
pub struct Profile {
    backend: Backend,
    namespace: String,
    /// `roles`: the owner commands keep `<prefix>_read` and `<prefix>_runtime`.
    roles: bool,
    role_prefix: Option<String>,
    /// `create_schema`: `deploy ensure` creates a missing schema.
    create_schema: bool,
}

fn refused(code: &str, message: impl std::fmt::Display) -> Error {
    Error::Engine(format!("{code}: {message}"))
}

fn schedule_not_found(name: &str) -> Error {
    refused(
        "SCHEDULE_NOT_FOUND",
        format!("no schedule {name} in this deployment"),
    )
}

fn private_file(path: &Path, limit: u64, what: &str) -> Result<Vec<u8>> {
    if !path.is_absolute() {
        return Err(refused(
            "DEPLOY_PROFILE",
            format!("{what} must be an absolute path"),
        ));
    }
    let metadata = std::fs::symlink_metadata(path)
        .map_err(|_| refused("DEPLOY_PROFILE", format!("cannot read the {what}")))?;
    if !metadata.is_file() {
        return Err(refused(
            "DEPLOY_PROFILE",
            format!("the {what} is not a regular file"),
        ));
    }
    // No host hardening: a file other users may read is used after a warning.
    flow_runtime::flow_artifacts::private::warn_unless_private(what, path, &metadata);
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .and_then(|file| file.take(limit + 1).read_to_end(&mut bytes))
        .map_err(|_| refused("DEPLOY_PROFILE", format!("cannot read the {what}")))?;
    if bytes.len() as u64 > limit {
        return Err(refused(
            "DEPLOY_PROFILE",
            format!("the {what} is too large"),
        ));
    }
    Ok(bytes)
}

impl Profile {
    /// Whether the deployment is a PostgreSQL schema.
    pub(crate) fn is_postgres(&self) -> bool {
        matches!(self.backend, Backend::Postgres { .. })
    }

    /// `--profile FILE`, or `--backend NAME` from the profile directory:
    /// `$RUSTFLOW_PROFILE_DIR`, else `$XDG_CONFIG_HOME/rustflow/backends`,
    /// else `~/.config/rustflow/backends`.
    fn locate(profile: Option<PathBuf>, backend: Option<String>) -> Result<PathBuf> {
        match (profile, backend) {
            (Some(path), None) => Ok(path),
            (None, Some(name)) => {
                let dir = std::env::var_os("RUSTFLOW_PROFILE_DIR")
                    .map(PathBuf::from)
                    .or_else(|| {
                        std::env::var_os("XDG_CONFIG_HOME")
                            .map(|base| PathBuf::from(base).join("rustflow/backends"))
                    })
                    .or_else(|| {
                        std::env::var_os("HOME")
                            .map(|home| PathBuf::from(home).join(".config/rustflow/backends"))
                    })
                    .filter(|dir| dir.is_absolute())
                    .ok_or_else(|| {
                        refused("DEPLOY_PROFILE", "no profile directory; use --profile FILE")
                    })?;
                Ok(dir.join(format!("{name}.json")))
            }
            (None, None) => Err(refused(
                "DEPLOYMENT_REQUIRED",
                "name the deployment with one of --target T, --backend NAME and --profile FILE",
            )),
            _ => Err(Error::Usage),
        }
    }

    pub fn load(path: &Path) -> Result<Self> {
        let bytes = private_file(path, PROFILE_LIMIT, "backend profile")?;
        let file: ProfileFile = serde_json::from_slice(&bytes).map_err(|error| {
            refused(
                "DEPLOY_PROFILE",
                format!("the backend profile is not a version 1 profile: {error}"),
            )
        })?;
        if file.version != 1 {
            return Err(refused(
                "DEPLOY_PROFILE",
                "only profile version 1 is supported",
            ));
        }
        let namespace = file
            .namespace
            .unwrap_or_else(|| DEFAULT_NAMESPACE.to_owned());
        if !valid_key(&namespace) {
            return Err(refused("DEPLOY_PROFILE", "namespace is not a valid key"));
        }
        let backend = match (file.backend.as_str(), file.url, file.path) {
            ("postgres", Some(url), None) => {
                let schema = file.schema.ok_or_else(|| {
                    refused(
                        "DEPLOY_PROFILE",
                        "a PostgreSQL profile names its deployment's schema",
                    )
                })?;
                if !plain_identifier(&schema) {
                    return Err(refused(
                        "DEPLOY_PROFILE",
                        "schema must be a lower-case identifier of at most 63 bytes",
                    ));
                }
                let mut endpoint =
                    Endpoint::parse(&url).map_err(|error| refused("DEPLOY_PROFILE", error))?;
                if endpoint.has_password() {
                    return Err(refused(
                        "DEPLOY_PROFILE",
                        "the URL holds a password; put it in password_file (mode 0600)",
                    ));
                }
                let password = match (file.password_file, file.password_env) {
                    (Some(_), Some(_)) => {
                        return Err(refused(
                            "DEPLOY_PROFILE",
                            "name password_file or password_env, not both",
                        ));
                    }
                    (Some(password_file), None) => {
                        let mut password =
                            private_file(&password_file, PASSWORD_LIMIT, "password file")?;
                        while password.last().is_some_and(|b| *b == b'\n' || *b == b'\r') {
                            password.pop();
                        }
                        if password.is_empty() {
                            return Err(refused("DEPLOY_PROFILE", "the password file is empty"));
                        }
                        Some(password)
                    }
                    (None, Some(name)) => {
                        // The name is shown in errors; the value never is.
                        let value = std::env::var_os(&name)
                            .filter(|value| !value.is_empty())
                            .ok_or_else(|| {
                                refused(
                                    "DEPLOY_PROFILE",
                                    format!("password_env names {name}, which is not set"),
                                )
                            })?;
                        let bytes = value.into_encoded_bytes();
                        if bytes.len() as u64 > PASSWORD_LIMIT {
                            return Err(refused("DEPLOY_PROFILE", "the password is too large"));
                        }
                        Some(bytes)
                    }
                    (None, None) => None,
                };
                if let Some(password) = password {
                    endpoint = endpoint.with_password(&password);
                }
                Backend::Postgres {
                    endpoint: Arc::new(endpoint),
                    schema,
                }
            }
            ("sqlite", None, Some(path))
                if file.schema.is_none()
                    && file.password_file.is_none()
                    && file.password_env.is_none()
                    && !file.create_schema =>
            {
                if !path.is_absolute() {
                    return Err(refused("DEPLOY_PROFILE", "path must be absolute"));
                }
                Backend::Sqlite(path)
            }
            _ => {
                return Err(refused(
                    "DEPLOY_PROFILE",
                    "backend is \"postgres\" (url, schema, optional password_file or password_env, \
                     create_schema) or \"sqlite\" (path)",
                ));
            }
        };
        let sqlite = matches!(backend, Backend::Sqlite(_));
        if sqlite && (file.roles || file.role_prefix.is_some()) {
            grants::ignored_on_sqlite();
        }
        let profile = Self {
            backend,
            namespace,
            // Kept on SQLite too, for `deploy check`; nothing else reads them there.
            roles: file.roles,
            role_prefix: file.role_prefix,
            create_schema: file.create_schema,
        };
        // A bad prefix is refused when the profile loads, not when it is used.
        grants::names(&profile, None)?;
        grants::remember(&profile);
        Ok(profile)
    }

    fn describe(&self) -> Value {
        match &self.backend {
            Backend::Sqlite(path) => json!({"backend": "sqlite", "path": path}),
            Backend::Postgres { endpoint, schema } => json!({
                "backend": "postgres",
                "endpoint": endpoint.describe(),
                "tls": endpoint.mode().as_str(),
                "schema": schema,
            }),
        }
    }

    fn connector(endpoint: &Arc<Endpoint>) -> flow_store_postgres::v2::Connector {
        let endpoint = endpoint.clone();
        Box::new(move || endpoint.connect())
    }

    /// The deployment's store, for the shared reader (`__engine_read ...
    /// --profile FILE`, as `--target T` resolves to).
    #[cfg(all(target_os = "linux", not(test)))]
    pub(crate) fn open_store(&self) -> Result<ProfileStore> {
        match &self.backend {
            Backend::Sqlite(path) => open_sqlite_deployment(path).map(ProfileStore::Sqlite),
            Backend::Postgres { endpoint, schema } => {
                open_postgres(endpoint, schema, self.create_schema)
                    .map(|store| ProfileStore::Postgres(Box::new(store)))
            }
        }
    }
}

/// A profile's opened store ([`Profile::open_store`]).
#[cfg(all(target_os = "linux", not(test)))]
pub(crate) enum ProfileStore {
    Sqlite(flow_store::v2::SqliteStore),
    Postgres(Box<PostgresStore>),
}

/// What PostgreSQL accepts unquoted and `PostgresStore` renders.
fn plain_identifier(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 63
        && name.as_bytes()[0].is_ascii_lowercase()
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        && !name.starts_with("pg_")
}

fn store_error(error: StoreError) -> Error {
    match error {
        StoreError::Format { found } => refused(
            "DEPLOY_NOT_FOUND",
            format!("the profile's deployment is not usable ({found}); run `rflow deploy init`"),
        ),
        StoreError::Transient(message) => refused("DEPLOY_UNREACHABLE", message),
        StoreError::Denied(message) => grants::permission(&message),
        StoreError::Backend(source) => refused(
            "DEPLOY_STORE",
            format!("store backend operation failed: {source}"),
        ),
        other => refused("DEPLOY_STORE", other),
    }
}

/// A schedule's `flow_runs` (the unfinished runs and open recovery holds of
/// its flow) and, when they explain why it starts nothing, an `attention`
/// line that says what to do. `skipping`: whether its newest request was
/// skipped at the flow's active-run limit (`rflow schedules show`); unknown
/// in a list, where open holds alone are named.
fn flow_runs(
    schedule: &mut Value,
    flow: &str,
    usage: &flow_store_api::FlowUsage,
    skipping: Option<bool>,
) {
    schedule["flow_runs"] = json!({
        "unfinished": usage.unfinished_runs,
        "open_holds": usage.open_holds,
    });
    let holds = usage.open_holds;
    let attention = match skipping {
        Some(true) if holds > 0 => Some(format!(
            "ticks are skipped: flow {flow} is at its max-active-runs (on-limit: skip), and \
             {holds} open recovery hold(s) keep its unfinished runs active until you resolve \
             them; see `rflow recovery list` and `rflow recovery resolve`"
        )),
        Some(true) => Some(format!(
            "ticks are skipped: flow {flow} is at its max-active-runs (on-limit: skip) while \
             {} of its runs are unfinished; see `rflow runs list`",
            usage.unfinished_runs
        )),
        _ if holds > 0 => Some(format!(
            "{holds} open recovery hold(s) keep runs of flow {flow} active; at its \
             max-active-runs new ticks wait or are skipped until you resolve them; see \
             `rflow recovery list` and `rflow recovery resolve`"
        )),
        _ => None,
    };
    schedule["attention"] = attention.map_or(Value::Null, Value::from);
}

/// Open the SQLite deployment at `path`; a missing file is named, with the
/// command that creates it.
pub(crate) fn open_sqlite_deployment(path: &Path) -> Result<flow_store::v2::SqliteStore> {
    if !path.exists() {
        return Err(refused(
            "DEPLOY_NOT_FOUND",
            format!(
                "no deployment at {}; create it with `rflow deploy init` and the same \
                 --target, --backend or --profile (or apply and run a project flow with \
                 `rflow run --target T FLOW --apply`)",
                path.display()
            ),
        ));
    }
    flow_store::v2::SqliteStore::open(path).map_err(store_error)
}

/// Open the PostgreSQL deployment in `schema`. A schema that does not
/// exist is refused by name (`DEPLOY_SCHEMA_MISSING`) with the ways to
/// create it; `create_schema`: the profile already lets `rflow run --apply`
/// create it.
pub(crate) fn open_postgres(
    endpoint: &Arc<Endpoint>,
    schema: &str,
    create_schema: bool,
) -> Result<PostgresStore> {
    match PostgresStore::open_with(Profile::connector(endpoint), schema) {
        Ok(store) => Ok(store),
        Err(error @ StoreError::Format { .. }) => {
            // Only the refusal reads the catalog again.
            let found = endpoint.connect().ok().and_then(|mut client| {
                flow_store_postgres::v2::schema_state(&mut client, schema).ok()
            });
            Err(match found {
                Some(None) => schema_missing(schema, create_schema),
                Some(Some(state)) if state.count == 0 => {
                    let forward = if create_schema {
                        "the target sets create-schema, so `rflow run --target T FLOW --apply` \
                         initialises it"
                    } else {
                        "initialise it with `rflow deploy init` and the same --target, --backend \
                         or --profile"
                    };
                    refused(
                        "DEPLOY_NOT_FOUND",
                        format!(
                            "PostgreSQL schema {schema} exists but is empty: it holds no \
                             deployment yet; {forward}, run as its owner {owner} (an empty \
                             schema is initialised only by the login that owns it); nothing \
                             was written",
                            owner = state.owner
                        ),
                    )
                }
                Some(Some(state)) if !state.deployment => refused(
                    "DEPLOY_NOT_FOUND",
                    format!(
                        "PostgreSQL schema {schema} holds no deployment and is not \
                         empty{listed}; a schema that holds anything is never adopted: name \
                         another schema; nothing was written",
                        listed = listed(state.count, &state.objects)
                    ),
                ),
                _ => store_error(error),
            })
        }
        Err(error) => Err(store_error(error)),
    }
}

/// `DEPLOY_SCHEMA_MISSING`: the profile's schema does not exist.
fn schema_missing(schema: &str, create_schema: bool) -> Error {
    let forward = if create_schema {
        "the target sets create-schema, so `rflow run --target T FLOW --apply` creates it; \
         or create it with `rflow deploy init` and the same --target, --backend or \
         --profile, as a login with CREATE on the database (or have an administrator \
         create the schema empty and owned by the login, which either command then \
         initialises)"
    } else {
        "create it with `rflow deploy init` and the same --target, --backend or --profile, \
         as a login with CREATE on the database (an administrator may run it, grant \
         CREATE ON DATABASE to the login, or create the schema empty and owned by the \
         login, which `rflow deploy init` then initialises), or set `create-schema: true` \
         on the target's \
         postgres backend (`\"create_schema\": true` in a backend profile) so that \
         `rflow run --target T FLOW --apply` creates it"
    };
    refused(
        "DEPLOY_SCHEMA_MISSING",
        format!(
            "PostgreSQL schema {schema} does not exist, so there is no deployment to open; \
             nothing was written; {forward}"
        ),
    )
}

/// `DEPLOY_PERMISSION` for a login that may not create the deployment's
/// schema, with PostgreSQL's own message.
fn create_denied(schema: &str, message: &str) -> Error {
    refused(
        "DEPLOY_PERMISSION",
        format!(
            "cannot create PostgreSQL schema {schema}: {message}; creating a deployment's \
             schema needs CREATE on the database: run `rflow deploy init` as a login that has \
             it, have an administrator grant CREATE ON DATABASE to this login, or have an \
             administrator create the schema empty and owned by this login (`CREATE SCHEMA \
             {schema} AUTHORIZATION <login>`), which `rflow deploy init` then initialises \
             without CREATE on the database; nothing was written"
        ),
    )
}

fn engine_error(error: flow_engine::Error) -> Error {
    match error {
        flow_engine::Error::Store(error) => store_error(error),
        flow_engine::Error::CommitUnknown => refused(
            "DEPLOY_COMMIT_UNKNOWN",
            "the outcome is unknown; repeat the same command (it is idempotent)",
        ),
        other => refused("DEPLOY_REJECTED", engine::refused_text(&other)),
    }
}

/// Open the profile's deployment and evaluate `$body` with
/// `$engine: &mut Engine<_>`, as a `Result`.
macro_rules! with_profile {
    ($profile:expr, |$engine:ident| $body:expr) => {
        match &$profile.backend {
            Backend::Sqlite(path) => (|| -> Result<_> {
                let store = crate::runner::deployment::open_sqlite_deployment(path)?;
                let mut opened = Engine::open(store).map_err(engine_error)?;
                let $engine = &mut opened;
                $body
            })(),
            Backend::Postgres { endpoint, schema } => (|| -> Result<_> {
                let store = crate::runner::deployment::open_postgres(
                    endpoint,
                    schema,
                    $profile.create_schema,
                )?;
                let mut opened = Engine::open(store).map_err(engine_error)?;
                let $engine = &mut opened;
                $body
            })(),
        }
    };
}

// After `with_profile!`, which it uses.
mod backfills;
mod consumers;
pub(super) mod eligibility;
mod grants;
pub(super) mod limits;
mod lineage_import;
mod maintenance_run;
mod partitions;
mod sources;
mod streams;
// `pub(super)` for `rflow recovery evaluators`.
pub(super) mod project;

/// Work on a deployment's engine, whichever backend its profile names.
pub(crate) trait EngineJob {
    type Output;
    fn run<S: Store>(self, engine: &mut Engine<S>) -> Result<Self::Output>;
}

/// Run `job` on the engine of `profile`'s deployment.
pub(crate) fn with_engine<J: EngineJob>(profile: &Profile, job: J) -> Result<J::Output> {
    with_profile!(profile, |engine| job.run(engine))
}

/// The owner step of a command that recreates a schema (`restore
/// activate`): with the profile's `roles` on, grant the group roles again.
pub(crate) fn maintain_roles(profile: &Profile) -> Option<Value> {
    grants::maintain(profile)
}

/// Split `--backend NAME | --profile FILE` (at most one) off a command line.
/// A relative profile path is taken from the current directory.
pub(crate) fn profile_args(args: Vec<OsString>) -> Result<(Option<Profile>, Vec<OsString>)> {
    let (mut profile, mut backend, mut rest) = (None, None, Vec::new());
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let slot = match arg.to_str() {
            Some("--profile") => &mut profile,
            Some("--backend") => &mut backend,
            _ => {
                rest.push(arg);
                continue;
            }
        };
        let value = args
            .next()
            .filter(|value| !value.is_empty())
            .ok_or(Error::Usage)?;
        if slot.replace(value).is_some() {
            return Err(Error::Usage);
        }
    }
    let profile = match (profile, backend) {
        (None, None) => None,
        (profile, backend) => {
            let profile = profile
                .map(|path| std::env::current_dir().map(|cwd| cwd.join(path)))
                .transpose()
                .map_err(|_| Error::Usage)?;
            let backend = backend
                .map(|name| name.into_string().ok().filter(|name| valid_key(name)))
                .map(|name| name.ok_or(Error::Usage))
                .transpose()?;
            Some(Profile::load(&Profile::locate(profile, backend)?)?)
        }
    };
    Ok((profile, rest))
}

/// Commands this module owns.
pub fn owns(args: &[OsString]) -> bool {
    // `limits native` is the size-limit table, answered without a
    // deployment; every other `limits` verb reads one.
    if args.first().and_then(|arg| arg.to_str()) == Some("limits") {
        return args.get(1).and_then(|arg| arg.to_str()) != Some("native");
    }
    // `lineage imports` reads a deployment; `lineage emit` is not this
    // module's.
    if args.first().and_then(|arg| arg.to_str()) == Some("lineage") {
        return args.get(1).and_then(|arg| arg.to_str()) == Some("imports");
    }
    matches!(
        args.first().and_then(|arg| arg.to_str()),
        Some(
            "deploy"
                | "worker"
                | "workers"
                | "tasks"
                | "policy"
                | "domains"
                | "maintenance"
                | "project"
                | "retention"
                | "schedules"
                | "triggers"
                | "backfills"
                | "sensors"
                | "partitions"
                | "streams"
                | "sources"
                | "consumers"
        )
    )
}

#[derive(Default)]
struct Options {
    profile: Option<PathBuf>,
    backend: Option<String>,
    run: Option<String>,
    /// `deploy submit --flow`: a registered flow instead of a plan on stdin.
    flow: Option<String>,
    /// `deploy submit --as-flow NAME` (`rflow run --target T FLOW`): the plan
    /// on stdin is a new run of flow NAME.
    as_flow: Option<String>,
    /// `deploy submit --param KEY=VALUE` (repeatable): the run's context
    /// `{"params": {KEY: VALUE}}`.
    params: BTreeMap<String, String>,
    /// `deploy submit --schedule NAME --tick INSTANT` (`rflow run --target T
    /// FLOW --schedule NAME --tick INSTANT`): the run context of that tick.
    schedule: Option<String>,
    tick: Option<i64>,
    /// `project apply --actor | --source-ref`: recorded with the revision.
    actor: Option<String>,
    source_ref: Option<String>,
    python: Option<PathBuf>,
    slots: Option<usize>,
    queues: Vec<String>,
    logical_id: Option<String>,
    lease_ms: Option<u32>,
    idle_exit: Option<Duration>,
    replace: Option<String>,
    control_stdin: bool,
    /// `rflow worker --no-maintenance`: claim no maintenance job.
    no_maintenance: bool,
    /// Test options of `rflow worker`: the `workers.reap` idle age, and the
    /// maintenance ordering hook (`flow_runtime::exec::Maintenance::hold`).
    reap_idle_ms: Option<i64>,
    maintenance_hold: Option<PathBuf>,
    /// Test options: the first claim the hold stops, and the interval of
    /// `retention.runs` passes.
    maintenance_hold_from: Option<u32>,
    retention_interval_ms: Option<i64>,
    /// Test option: the `catalog.export` interval.
    catalog_interval_ms: Option<i64>,
    /// Test option: the `lineage.emit` interval.
    lineage_interval_ms: Option<i64>,
    /// Test option: the `history.export` interval.
    history_interval_ms: Option<i64>,
    /// Test option: the `artifacts.sweep` interval.
    sweep_interval_ms: Option<i64>,
    /// `worker --artifact-root DIR | --object-store CONFIG`: the stores the
    /// worker reads and publishes to (the first; an object store first).
    artifact_root: Option<PathBuf>,
    object_store: Option<PathBuf>,
    /// `--artifact-s3 LOCATION`: a project target's `artifacts: {s3: ...}`
    /// in place of `--object-store` (its credentials by reference only).
    artifact_s3: Option<String>,
    /// `retention pin --reason`.
    reason: Option<String>,
    /// `rflow worker --role R`, `--max-wall`, `--max-items`: narrow the
    /// worker's profile (stored in its capability).
    roles: Vec<String>,
    max_wall_ms: Option<u64>,
    max_items: Option<u64>,
    /// Test option until project settings supply `maintenance.strict`.
    maintenance_strict: bool,
    /// Test option: the roles and bounds of a profile document that the
    /// flags narrow, as `--profile-name` reads them from the deployment.
    profile_document: Option<PathBuf>,
    /// `rflow worker --profile-name P`: the worker profile a project
    /// applied; flags may only narrow it.
    profile_name: Option<String>,
    /// The applied profile's capability document, read at start.
    named_profile: Option<Value>,
    /// `rflow worker --once` (`rflow run --target`): do the work available
    /// now and exit; with none, exit without registering.
    once: bool,
    /// `rflow run --target T FLOW`: the run it started, whose state the
    /// worker's `exited` event reports with the runs it worked on.
    report_run: Option<String>,
    /// `rflow backfills wait NAME`: the campaign the worker works on until
    /// it ends or waits for nothing timed.
    await_backfill: Option<String>,
    after: Option<String>,
    limit: Option<u32>,
    /// `triggers resume --catch-up latest|all|none`.
    trigger_catch_up: Option<String>,
    /// `sensors reset --cursor JSON | --clear`, `sensors show --evaluation N`.
    cursor: Option<Value>,
    clear: bool,
    evaluation: Option<i64>,
    /// `schedules skip --at`: the tick, Unix seconds.
    at: Option<i64>,
    /// `schedules show --next N`: how many next ticks to list.
    next: Option<u32>,
    positional: Option<String>,
    task: Option<String>,
    owner: Option<String>,
    expect_generation: Option<i64>,
    /// `policy publish --override-project`: publish over the policy an
    /// applied project manages.
    override_project: bool,
    /// `rflow worker` placement declarations (stored in its capability).
    pools: Vec<String>,
    capabilities: Vec<String>,
    allow_tasks: Vec<String>,
    allow_groups: Vec<String>,
    exclude_tasks: Vec<String>,
    exclude_groups: Vec<String>,
    /// `maintenance run --job KIND` (repeats) and `--dry-run`.
    jobs: Vec<String>,
    dry_run: bool,
    /// `deploy grants --apply | --role-prefix P | --json`.
    apply: bool,
    role_prefix: Option<String>,
    json: bool,
}

/// Flags that may repeat.
const REPEATED: [&str; 10] = [
    "--job",
    "--param",
    "--queue",
    "--role",
    "--pool",
    "--capability",
    "--allow-task",
    "--allow-group",
    "--exclude-task",
    "--exclude-group",
];
const MAX_DECLARED: usize = 256;

fn parse(
    args: impl Iterator<Item = OsString>,
    allowed: &[&str],
    positional: bool,
) -> Result<Options> {
    let mut options = Options::default();
    let mut args = args.map(|arg| arg.into_string().map_err(|_| Error::Usage));
    let key = |value: String| {
        Some(value)
            .filter(|value| valid_key(value))
            .ok_or(Error::Usage)
    };
    let number = |value: String| value.parse::<u64>().map_err(|_| Error::Usage);
    let mut seen: Vec<String> = Vec::new();
    while let Some(flag) = args.next().transpose()? {
        if !allowed.contains(&flag.as_str()) {
            if positional && options.positional.is_none() && !flag.starts_with('-') {
                options.positional = Some(key(flag)?);
                continue;
            }
            return Err(Error::Usage);
        }
        if !REPEATED.contains(&flag.as_str()) && seen.contains(&flag) {
            return Err(Error::Usage);
        }
        seen.push(flag.clone());
        if flag == "--control-stdin" {
            options.control_stdin = true;
            continue;
        }
        if flag == "--no-maintenance" {
            options.no_maintenance = true;
            continue;
        }
        if flag == "--maintenance-strict" {
            options.maintenance_strict = true;
            continue;
        }
        if flag == "--once" {
            options.once = true;
            continue;
        }
        // Output is always JSON; `--json` says so explicitly.
        if flag == "--json" {
            options.json = true;
            continue;
        }
        if flag == "--apply" {
            options.apply = true;
            continue;
        }
        if flag == "--dry-run" {
            options.dry_run = true;
            continue;
        }
        if flag == "--override-project" {
            options.override_project = true;
            continue;
        }
        if flag == "--clear" {
            options.clear = true;
            continue;
        }
        let value = args
            .next()
            .transpose()?
            .filter(|value| !value.is_empty())
            .ok_or(Error::Usage)?;
        match flag.as_str() {
            "--profile" => {
                let path = PathBuf::from(value);
                if !path.is_absolute() {
                    return Err(Error::Usage);
                }
                options.profile = Some(path);
            }
            "--backend" => options.backend = Some(key(value)?),
            "--cursor" => {
                options.cursor = Some(serde_json::from_str(&value).map_err(|_| Error::Usage)?);
            }
            "--evaluation" => {
                options.evaluation = Some(
                    i64::try_from(number(value)?)
                        .ok()
                        .filter(|n| *n >= 1)
                        .ok_or(Error::Usage)?,
                );
            }
            "--run" => options.run = Some(key(value)?),
            "--report-run" => options.report_run = Some(key(value)?),
            "--await-backfill" => options.await_backfill = Some(key(value)?),
            "--flow" => options.flow = Some(key(value)?),
            "--as-flow" => options.as_flow = Some(key(value)?),
            "--schedule" => options.schedule = Some(key(value)?),
            "--tick" => {
                options.tick = Some(flow_core::tick::parse_rfc3339(&value).ok_or_else(|| {
                    refused(
                        "SCHEDULE_NOT_A_TICK",
                        format!("--tick {value:?} is not a UTC instant YYYY-MM-DDTHH:MM:SSZ"),
                    )
                })?);
            }
            "--param" => {
                let (name, text) = value.split_once('=').ok_or(Error::Usage)?;
                if !param_name(name)
                    || options.params.len() == MAX_PARAMS
                    || options.params.insert(name.into(), text.into()).is_some()
                {
                    return Err(Error::Usage);
                }
            }
            "--actor" | "--source-ref" => {
                if value.len() > 256 || value.chars().any(char::is_control) {
                    return Err(Error::Usage);
                }
                if flag == "--actor" {
                    options.actor = Some(value);
                } else {
                    options.source_ref = Some(value);
                }
            }
            "--python" => {
                let path = PathBuf::from(value);
                if !path.is_absolute() {
                    return Err(Error::Usage);
                }
                options.python = Some(path);
            }
            "--artifact-root" | "--object-store" => {
                let path = std::path::absolute(&value).map_err(|_| Error::Usage)?;
                let slot = if flag == "--artifact-root" {
                    &mut options.artifact_root
                } else {
                    &mut options.object_store
                };
                if slot.replace(path).is_some() {
                    return Err(Error::Usage);
                }
            }
            "--artifact-s3" => {
                if options.artifact_s3.replace(value).is_some() {
                    return Err(Error::Usage);
                }
            }
            "--slots" => {
                let slots = usize::try_from(number(value)?).map_err(|_| Error::Usage)?;
                if !(1..=MAX_SLOTS).contains(&slots) {
                    return Err(Error::Usage);
                }
                options.slots = Some(slots);
            }
            "--queue" => {
                if options.queues.len() == MAX_QUEUES {
                    return Err(Error::Usage);
                }
                options.queues.push(key(value)?);
            }
            "--logical-id" => options.logical_id = Some(key(value)?),
            "--lease-ms" => {
                options.lease_ms = Some(
                    u32::try_from(number(value)?)
                        .ok()
                        .filter(|ms| (1_000..=600_000).contains(ms))
                        .ok_or(Error::Usage)?,
                );
            }
            "--idle-exit" => {
                let seconds = number(value)?;
                if !(1..=86_400).contains(&seconds) {
                    return Err(Error::Usage);
                }
                options.idle_exit = Some(Duration::from_secs(seconds));
            }
            "--reap-idle-ms" => {
                options.reap_idle_ms = Some(
                    i64::try_from(number(value)?)
                        .ok()
                        .filter(|ms| *ms >= 1)
                        .ok_or(Error::Usage)?,
                );
            }
            "--maintenance-hold-step" => {
                options.maintenance_hold_from = Some(
                    u32::try_from(number(value)?)
                        .ok()
                        .filter(|n| *n >= 1)
                        .ok_or(Error::Usage)?,
                );
            }
            "--retention-interval-ms" => {
                options.retention_interval_ms = Some(
                    i64::try_from(number(value)?)
                        .ok()
                        .filter(|ms| *ms >= 1)
                        .ok_or(Error::Usage)?,
                );
            }
            "--catalog-interval-ms" => {
                options.catalog_interval_ms = Some(
                    i64::try_from(number(value)?)
                        .ok()
                        .filter(|ms| *ms >= 1)
                        .ok_or(Error::Usage)?,
                );
            }
            "--lineage-interval-ms" => {
                options.lineage_interval_ms = Some(
                    i64::try_from(number(value)?)
                        .ok()
                        .filter(|ms| *ms >= 1)
                        .ok_or(Error::Usage)?,
                );
            }
            "--history-interval-ms" => {
                options.history_interval_ms = Some(
                    i64::try_from(number(value)?)
                        .ok()
                        .filter(|ms| *ms >= 1)
                        .ok_or(Error::Usage)?,
                );
            }
            "--sweep-interval-ms" => {
                options.sweep_interval_ms = Some(
                    i64::try_from(number(value)?)
                        .ok()
                        .filter(|ms| *ms >= 1)
                        .ok_or(Error::Usage)?,
                );
            }
            "--reason" => {
                if value.len() > MAX_EXPLANATION_BYTES || value.chars().any(char::is_control) {
                    return Err(Error::Usage);
                }
                options.reason = Some(value);
            }
            "--maintenance-hold-file" => {
                let path = PathBuf::from(value);
                if !path.is_absolute() {
                    return Err(Error::Usage);
                }
                options.maintenance_hold = Some(path);
            }
            "--profile-document" => {
                let path = PathBuf::from(value);
                if !path.is_absolute() {
                    return Err(Error::Usage);
                }
                options.profile_document = Some(path);
            }
            "--profile-name" => options.profile_name = Some(key(value)?),
            "--job" => {
                if options.jobs.len() == MAX_DECLARED {
                    return Err(Error::Usage);
                }
                options.jobs.push(key(value)?);
            }
            "--role" => {
                if options.roles.len() == MAX_DECLARED {
                    return Err(Error::Usage);
                }
                options.roles.push(key(value)?);
            }
            "--max-wall" => options.max_wall_ms = Some(wall_ms(&value)?),
            "--max-items" => {
                options.max_items = Some(
                    Some(number(value)?)
                        .filter(|n| (1..=MAX_BOUND).contains(n))
                        .ok_or(Error::Usage)?,
                );
            }
            "--replace" => options.replace = Some(key(value)?),
            "--task" => options.task = Some(key(value)?),
            "--owner" => options.owner = Some(key(value)?),
            "--role-prefix" => options.role_prefix = Some(value),
            "--expect-generation" => {
                options.expect_generation = Some(
                    i64::try_from(number(value)?)
                        .ok()
                        .filter(|n| *n >= 0)
                        .ok_or(Error::Usage)?,
                );
            }
            "--pool" | "--capability" | "--allow-task" | "--allow-group" | "--exclude-task"
            | "--exclude-group" => {
                let list = match flag.as_str() {
                    "--pool" => &mut options.pools,
                    "--capability" => &mut options.capabilities,
                    "--allow-task" => &mut options.allow_tasks,
                    "--allow-group" => &mut options.allow_groups,
                    "--exclude-task" => &mut options.exclude_tasks,
                    _ => &mut options.exclude_groups,
                };
                if list.len() == MAX_DECLARED {
                    return Err(Error::Usage);
                }
                list.push(key(value)?);
            }
            "--after" => options.after = Some(key(value)?),
            "--catch-up" => options.trigger_catch_up = Some(value),
            // `schedules skip --at`: a tick, `YYYY-MM-DDTHH:MM:SSZ` or its
            // request key `YYYYMMDDTHHMMSSZ`.
            "--at" => {
                options.at = Some(
                    flow_core::tick::parse_rfc3339(&value)
                        .or_else(|| flow_core::tick::parse_key(&value))
                        .ok_or_else(|| {
                            refused(
                                "SCHEDULE_NOT_A_TICK",
                                format!(
                                    "--at {value:?} is not a UTC instant YYYY-MM-DDTHH:MM:SSZ \
                                     or a tick key YYYYMMDDTHHMMSSZ"
                                ),
                            )
                        })?,
                );
            }
            "--next" => {
                options.next = Some(
                    u32::try_from(number(value)?)
                        .ok()
                        .filter(|n| *n <= flow_engine::automation::schedule::MAX_NEXT_TICKS)
                        .ok_or(Error::Usage)?,
                );
            }
            "--limit" => {
                options.limit = Some(
                    u32::try_from(number(value)?)
                        .ok()
                        .filter(|n| (1..=MAX_DISCOVERY_PAGE).contains(n))
                        .ok_or(Error::Usage)?,
                );
            }
            _ => return Err(Error::Usage),
        }
    }
    Ok(options)
}

impl Options {
    fn profile(&mut self) -> Result<Profile> {
        let path = Profile::locate(self.profile.take(), self.backend.take())?;
        Profile::load(&path)
    }
}

const PROFILE_FLAGS: [&str; 2] = ["--profile", "--backend"];

fn with_flags(extra: &[&'static str]) -> Vec<&'static str> {
    PROFILE_FLAGS.iter().chain(extra).copied().collect()
}

/// `rflow triggers list|show|pause|resume`: the project's
/// triggers, automations of kind `condition`.
fn triggers(mut args: std::vec::IntoIter<OsString>) -> Result<u8> {
    use flow_engine::automation::condition::{self, Resume};
    let operation = args.next().and_then(|verb| verb.into_string().ok());
    let not_found = |name: &str| {
        refused(
            condition::TRIGGER_NOT_FOUND,
            format!("no trigger {name} in this deployment"),
        )
    };
    match operation.as_deref() {
        Some("list") => {
            let mut options = parse(args, &with_flags(&["--json", "--after", "--limit"]), false)?;
            let (after, limit) = (options.after.take(), options.limit.take());
            let profile = options.profile()?;
            let rows = with_profile!(profile, |engine| engine
                .list_automations(
                    AutomationKind::Condition,
                    after.as_deref(),
                    limit.unwrap_or(MAX_DISCOVERY_PAGE)
                )
                .map_err(project_error))?;
            write_response(&json!({
                "version": 1,
                "deployment": profile.describe(),
                // An automatic backfill policy is a condition, not a trigger.
                "triggers": rows.iter().filter(|row| !fill::is_policy(row))
                    .map(project::automation_json).collect::<Vec<_>>(),
                "next_after": (rows.len() == limit.unwrap_or(MAX_DISCOVERY_PAGE) as usize)
                    .then(|| rows.last().map(|row| row.name.clone())).flatten(),
            }))?;
            Ok(0)
        }
        Some("show") => {
            let mut options = parse(args, &with_flags(&["--json", "--after", "--limit"]), true)?;
            let name = options.positional.take().ok_or(Error::Usage)?;
            let (after, limit) = (options.after.take(), options.limit.take());
            let profile = options.profile()?;
            let view = with_profile!(profile, |engine| engine
                .show_automation(&name, after.as_deref(), limit.unwrap_or(20))
                .map_err(project_error))?;
            let Some(view) = view.filter(|view| {
                view.row.kind == AutomationKind::Condition && !fill::is_policy(&view.row)
            }) else {
                return Err(not_found(&name));
            };
            let mut response = project::automation_view_json(&view);
            response["deployment"] = profile.describe();
            write_response(&response)?;
            Ok(0)
        }
        Some(verb @ ("pause" | "resume")) => {
            let flags: &[&str] = if verb == "resume" {
                &["--json", "--catch-up"]
            } else {
                &["--json"]
            };
            let mut options = parse(args, &with_flags(flags), true)?;
            let name = options.positional.take().ok_or(Error::Usage)?;
            // A trigger's name has no `.`; `SCHEDULE.fill` is a policy, paused
            // with its schedule.
            if name.contains('.') {
                return Err(not_found(&name));
            }
            let resume = match options.trigger_catch_up.take() {
                None => Resume::Latest,
                Some(text) => Resume::parse(&text).ok_or(Error::Usage)?,
            };
            let profile = options.profile()?;
            let row = with_profile!(profile, |engine| if verb == "pause" {
                engine.pause_trigger(&name)
            } else {
                engine.resume_trigger(&name, resume)
            }
            .map_err(project_error))?;
            write_response(&json!({
                "version": 1,
                "deployment": profile.describe(),
                "trigger": project::automation_json(&row),
            }))?;
            Ok(0)
        }
        _ => Err(Error::Usage),
    }
}

/// `flow-local deploy … | worker … | workers …`.
pub fn command(args: Vec<OsString>) -> Result<u8> {
    let mut args = args.into_iter();
    let verb = args.next().and_then(|verb| verb.into_string().ok());
    match verb.as_deref() {
        Some("deploy") => {
            let operation = args.next().and_then(|verb| verb.into_string().ok());
            match operation.as_deref() {
                Some("init") => init(parse(args, &PROFILE_FLAGS, false)?.profile()?),
                Some("ensure") => ensure(parse(args, &PROFILE_FLAGS, false)?.profile()?),
                Some("status") => status(parse(args, &PROFILE_FLAGS, false)?.profile()?),
                Some("grants") => {
                    let mut options = parse(
                        args,
                        &with_flags(&["--apply", "--role-prefix", "--json"]),
                        false,
                    )?;
                    let prefix = options.role_prefix.take();
                    let (apply, json) = (options.apply, options.json);
                    grants::command(&options.profile()?, apply, prefix.as_deref(), json)
                }
                Some("check") => {
                    grants::check(&parse(args, &with_flags(&["--json"]), false)?.profile()?)
                }
                Some("submit") => {
                    // `--partition`, `--partitions` and `--dry-run`.
                    let (selection, args) = engine::partitions::Selection::take(args.collect())?;
                    let mut options = parse(
                        args.into_iter(),
                        &with_flags(&[
                            "--run",
                            "--flow",
                            "--as-flow",
                            "--param",
                            "--schedule",
                            "--tick",
                        ]),
                        false,
                    )?;
                    let run = options.run.take();
                    let params = std::mem::take(&mut options.params);
                    let tick = match (options.schedule.take(), options.tick.take()) {
                        (Some(schedule), Some(at_s)) => Some(Tick { schedule, at_s }),
                        (None, None) => None,
                        _ => return Err(Error::Usage),
                    };
                    // A tick's run context is the schedule's, partitions
                    // included.
                    if tick.is_some() && (!selection.is_empty() || selection.dry_run) {
                        return Err(Error::Usage);
                    }
                    match (options.flow.take(), options.as_flow.take()) {
                        (Some(flow), None) => {
                            let run = match (run, selection.dry_run) {
                                (Some(run), _) => run,
                                (None, true) => "dry-run".to_owned(),
                                (None, false) => return Err(Error::Usage),
                            };
                            submit_flow(
                                options.profile()?,
                                &flow,
                                &run,
                                &params,
                                tick.as_ref(),
                                &selection,
                            )
                        }
                        (None, Some(flow)) => submit_as(
                            options.profile()?,
                            &flow,
                            run.as_deref(),
                            &params,
                            tick.as_ref(),
                            &selection,
                            std::io::stdin().lock(),
                        ),
                        (None, None) if tick.is_none() => submit(
                            options.profile()?,
                            run.as_deref(),
                            &params,
                            &selection,
                            std::io::stdin().lock(),
                        ),
                        _ => Err(Error::Usage),
                    }
                }
                Some("inspect") => {
                    let mut options = parse(args, &with_flags(&["--run"]), false)?;
                    let run = options.run.take().ok_or(Error::Usage)?;
                    let profile = options.profile()?;
                    let report =
                        with_profile!(profile, |engine| engine::report_with(engine, &run))?;
                    write_response(&report.json)?;
                    Ok(0)
                }
                Some("cancel") => {
                    let mut options = parse(args, &with_flags(&["--run", "--task"]), false)?;
                    let run = options.run.take().ok_or(Error::Usage)?;
                    let task = options.task.take();
                    let profile = options.profile()?;
                    let response = with_profile!(profile, |engine| engine::cancel(
                        engine,
                        &run,
                        task.as_deref()
                    ))?;
                    let found = response["found"] == true;
                    write_response(&response)?;
                    Ok(u8::from(!found))
                }
                _ => Err(Error::Usage),
            }
        }
        Some("worker") => worker(parse(
            args,
            &with_flags(&[
                "--python",
                "--slots",
                "--queue",
                "--logical-id",
                "--lease-ms",
                "--idle-exit",
                "--replace",
                "--control-stdin",
                "--pool",
                "--capability",
                "--allow-task",
                "--allow-group",
                "--exclude-task",
                "--exclude-group",
                "--no-maintenance",
                "--reap-idle-ms",
                "--maintenance-hold-file",
                "--maintenance-hold-step",
                "--retention-interval-ms",
                "--catalog-interval-ms",
                "--lineage-interval-ms",
                "--history-interval-ms",
                "--sweep-interval-ms",
                "--artifact-root",
                "--object-store",
                "--artifact-s3",
                "--role",
                "--max-wall",
                "--max-items",
                "--maintenance-strict",
                "--profile-document",
                "--profile-name",
                "--once",
                "--report-run",
                "--await-backfill",
            ]),
            false,
        )?),
        Some("maintenance") => {
            let operation = args.next().and_then(|verb| verb.into_string().ok());
            match operation.as_deref() {
                Some("status") => {
                    let mut options = parse(args, &with_flags(&["--json"]), false)?;
                    let profile = options.profile()?;
                    let (status, applied) = with_profile!(profile, |engine| Ok((
                        engine.maintenance().map_err(engine_error)?,
                        engine.applied_automatic().map_err(engine_error)?,
                    )))?;
                    let (automatic, origin) = automatic(&profile, applied);
                    write_response(&json!({
                        "version": 1,
                        "deployment": profile.describe(),
                        // Whether workers take the kinds that delete.
                        "automatic": {"value": automatic, "origin": origin},
                        "now_ms": status.now_ms,
                        "jobs": status
                            .jobs
                            .iter()
                            .map(|job| maintenance_job_json(job, &status))
                            .collect::<Vec<_>>(),
                    }))?;
                    Ok(0)
                }
                Some("run") => maintenance_run::command(parse(
                    args,
                    &with_flags(&[
                        "--python",
                        "--job",
                        "--dry-run",
                        "--json",
                        "--lease-ms",
                        "--reap-idle-ms",
                        "--retention-interval-ms",
                        "--sweep-interval-ms",
                        "--artifact-root",
                        "--object-store",
                        "--artifact-s3",
                    ]),
                    false,
                )?),
                _ => Err(Error::Usage),
            }
        }
        Some("backfills") => backfills::command(args.collect()),
        Some("partitions") => partitions::command(args.collect()),
        Some("streams") => streams::command(args.collect()),
        Some("sources") => sources::command(args.collect()),
        Some("lineage") => {
            let operation = args.next().and_then(|verb| verb.into_string().ok());
            match operation.as_deref() {
                Some("imports") => lineage_import::command(args.collect()),
                _ => Err(Error::Usage),
            }
        }
        Some("consumers") => consumers::command(args.collect()),
        Some("limits") => limits::command(args.collect()),
        Some("schedules") => {
            let operation = args.next().and_then(|verb| verb.into_string().ok());
            match operation.as_deref() {
                Some("list") => {
                    let mut options =
                        parse(args, &with_flags(&["--json", "--after", "--limit"]), false)?;
                    let (after, limit) = (options.after.take(), options.limit.take());
                    let profile = options.profile()?;
                    let (rows, usage) = with_profile!(profile, |engine| {
                        let rows = engine
                            .list_automations(
                                AutomationKind::Schedule,
                                after.as_deref(),
                                limit.unwrap_or(MAX_DISCOVERY_PAGE),
                            )
                            .map_err(project_error)?;
                        let usage = rows
                            .iter()
                            .map(|row| match &row.flow {
                                Some(flow) => {
                                    engine.flow_usage(flow).map(Some).map_err(engine_error)
                                }
                                None => Ok(None),
                            })
                            .collect::<Result<Vec<_>>>()?;
                        Ok::<_, Error>((rows, usage))
                    })?;
                    let schedules = rows
                        .iter()
                        .zip(&usage)
                        .map(|(row, usage)| {
                            let mut schedule = project::automation_json(row);
                            if let (Some(flow), Some(usage)) = (&row.flow, usage) {
                                flow_runs(&mut schedule, flow, usage, None);
                            }
                            schedule
                        })
                        .collect::<Vec<_>>();
                    write_response(&json!({
                        "version": 1,
                        "deployment": profile.describe(),
                        "schedules": schedules,
                        "next_after": (rows.len() == limit.unwrap_or(MAX_DISCOVERY_PAGE) as usize)
                            .then(|| rows.last().map(|row| row.name.clone())).flatten(),
                    }))?;
                    Ok(0)
                }
                Some("show") => {
                    let mut options = parse(
                        args,
                        &with_flags(&["--json", "--after", "--limit", "--next"]),
                        true,
                    )?;
                    let name = options.positional.take().ok_or(Error::Usage)?;
                    let (after, limit) = (options.after.take(), options.limit.take());
                    let next = options.next.take().unwrap_or(5);
                    let profile = options.profile()?;
                    let policy = fill::name(&name);
                    let (view, backfill) = with_profile!(profile, |engine| {
                        let view = engine
                            .show_schedule(&name, after.as_deref(), limit.unwrap_or(20), next)
                            .map_err(project_error)?;
                        // Its automatic backfill policy, if any.
                        let backfill = engine
                            .show_automation(&policy, None, 5)
                            .map_err(project_error)?
                            .filter(|view| fill::is_policy(&view.row));
                        let usage = match view.as_ref().and_then(|view| view.row.flow.as_ref()) {
                            Some(flow) => Some(engine.flow_usage(flow).map_err(engine_error)?),
                            None => None,
                        };
                        Ok::<_, Error>((view.map(|view| (view, usage)), backfill))
                    })?;
                    let (view, usage) = match view {
                        Some((view, usage)) => (Some(view), usage),
                        None => (None, None),
                    };
                    let Some(view) = view.filter(|view| view.row.kind == AutomationKind::Schedule)
                    else {
                        return Err(schedule_not_found(&name));
                    };
                    let mut response = project::automation_view_json(&view);
                    response["deployment"] = profile.describe();
                    if let (Some(usage), Some(flow)) = (&usage, &view.row.flow) {
                        // The newest request first: is the schedule skipping
                        // ticks at the flow's active-run limit right now?
                        let skipping = view
                            .requests
                            .iter()
                            .max_by_key(|request| (request.created_at_ms, request.key.clone()))
                            .is_some_and(|request| {
                                request.reason == Some(flow_store_api::RequestReason::RunLimit)
                            });
                        flow_runs(&mut response["schedule"], flow, usage, Some(skipping));
                    }
                    // The policy, where it has considered through, the
                    // backfill it last started, and its latest evaluations.
                    response["backfill"] = backfill.map_or(Value::Null, |policy| {
                        let cursor = fill::Cursor::parse(policy.row.cursor.as_deref());
                        json!({
                            "policy": project::automation_json(&policy.row),
                            "through": cursor.as_ref().and_then(|c| c.through)
                                .map(flow_core::tick::rfc3339),
                            "open": cursor.as_ref().and_then(|c| c.open.clone()),
                            "started": cursor.as_ref().map_or(0, |c| c.started),
                            "evaluations": project::automation_view_json(&policy)["evaluations"],
                        })
                    });
                    write_response(&response)?;
                    Ok(0)
                }
                Some(verb @ ("pause" | "resume")) => {
                    let mut options = parse(args, &with_flags(&["--json"]), true)?;
                    let name = options.positional.take().ok_or(Error::Usage)?;
                    let profile = options.profile()?;
                    let operated = with_profile!(profile, |engine| (if verb == "pause" {
                        engine.pause_automation(AutomationKind::Schedule, &name)
                    } else {
                        engine.resume_automation(AutomationKind::Schedule, &name)
                    })
                    .map_err(project_error))?
                    .ok_or_else(|| schedule_not_found(&name))?;
                    write_response(&json!({
                        "version": 1,
                        "deployment": profile.describe(),
                        "schedule": project::automation_json(&operated.row),
                        "changed": operated.changed,
                    }))?;
                    Ok(0)
                }
                Some("skip") => {
                    let mut options =
                        parse(args, &with_flags(&["--json", "--at", "--reason"]), true)?;
                    let name = options.positional.take().ok_or(Error::Usage)?;
                    let at = options.at.take().ok_or_else(|| {
                        refused("SCHEDULE_SKIP", "name the tick to skip with --at INSTANT")
                    })?;
                    let reason = options.reason.take().ok_or_else(|| {
                        refused(
                            "SCHEDULE_SKIP",
                            "say why the tick is skipped with --reason TEXT",
                        )
                    })?;
                    let profile = options.profile()?;
                    let skipped = with_profile!(profile, |engine| engine
                        .skip_tick(&name, at, &reason)
                        .map_err(project_error))?
                    .ok_or_else(|| schedule_not_found(&name))?;
                    write_response(&json!({
                        "version": 1,
                        "deployment": profile.describe(),
                        "schedule": name,
                        "request": project::request_json(&skipped.request),
                        "replayed": skipped.replayed,
                    }))?;
                    Ok(0)
                }
                _ => Err(Error::Usage),
            }
        }
        Some("triggers") => triggers(args),
        Some("sensors") => sensors(args),
        Some("retention") => {
            let operation = args.next().and_then(|verb| verb.into_string().ok());
            match operation.as_deref() {
                Some("explain") => {
                    let mut options =
                        parse(args, &with_flags(&["--json", "--after", "--limit"]), true)?;
                    let run = options.positional.take();
                    let (after, limit) = (options.after.take(), options.limit.take());
                    let profile = options.profile()?;
                    let report = with_profile!(profile, |engine| engine
                        .explain_retention(
                            run.as_deref(),
                            after.as_deref(),
                            limit.unwrap_or(MAX_DISCOVERY_PAGE)
                        )
                        .map_err(project_error))?;
                    let Some(report) = report else {
                        return Err(refused(
                            "RUN_NOT_FOUND",
                            format!(
                                "no run {} in this deployment",
                                run.as_deref().unwrap_or_default()
                            ),
                        ));
                    };
                    let mut json = report.json();
                    json["deployment"] = profile.describe();
                    write_response(&json)?;
                    Ok(0)
                }
                Some("explain-automation") => {
                    let mut options =
                        parse(args, &with_flags(&["--json", "--after", "--limit"]), true)?;
                    let name = options.positional.take().ok_or(Error::Usage)?;
                    let (after, limit) = (options.after.take(), options.limit.take());
                    let profile = options.profile()?;
                    let report = with_profile!(profile, |engine| engine
                        .explain_automation_retention(
                            &name,
                            after.as_deref(),
                            limit.unwrap_or(MAX_DISCOVERY_PAGE)
                        )
                        .map_err(project_error))?;
                    let Some(report) = report else {
                        return Err(refused(
                            "AUTOMATION_NOT_FOUND",
                            format!("no automation {name} in this deployment"),
                        ));
                    };
                    let mut json = report.json();
                    json["deployment"] = profile.describe();
                    write_response(&json)?;
                    Ok(0)
                }
                Some(verb @ ("pin" | "unpin")) => {
                    let allowed = if verb == "pin" {
                        with_flags(&["--json", "--reason"])
                    } else {
                        with_flags(&["--json"])
                    };
                    let mut options = parse(args, &allowed, true)?;
                    let run = options.positional.take().ok_or(Error::Usage)?;
                    let reason = options.reason.take();
                    let profile = options.profile()?;
                    let response = if verb == "pin" {
                        let pin = with_profile!(profile, |engine| engine
                            .pin_run(&run, reason.as_deref())
                            .map_err(project_error))?;
                        json!({
                            "version": 1,
                            "run": run,
                            "pinned": true,
                            "reason": pin.reason,
                            "pinned_at_ms": pin.pinned_at_ms,
                        })
                    } else {
                        let existed = with_profile!(profile, |engine| engine
                            .unpin_run(&run)
                            .map_err(project_error))?;
                        json!({"version": 1, "run": run, "pinned": false, "was_pinned": existed})
                    };
                    write_response(&response)?;
                    Ok(0)
                }
                _ => Err(Error::Usage),
            }
        }
        Some("project") => {
            let operation = args.next().and_then(|verb| verb.into_string().ok());
            match operation.as_deref() {
                Some("plan") => {
                    let mut options = parse(args, &with_flags(&["--json"]), false)?;
                    project_plan(options.profile()?, std::io::stdin().lock())
                }
                Some("apply") => {
                    let mut options = parse(
                        args,
                        &with_flags(&["--json", "--actor", "--source-ref"]),
                        false,
                    )?;
                    let (actor, source_ref) = (options.actor.take(), options.source_ref.take());
                    project_apply(
                        options.profile()?,
                        actor,
                        source_ref,
                        std::io::stdin().lock(),
                    )
                }
                Some("status") => {
                    let mut options = parse(args, &with_flags(&["--json"]), false)?;
                    project_status(options.profile()?)
                }
                _ => Err(Error::Usage),
            }
        }
        Some(verb @ ("tasks" | "policy" | "domains")) => eligibility::command(verb, args),
        Some("workers") if args.as_slice().first().and_then(|a| a.to_str()) == Some("inspect") => {
            eligibility::command("workers", args)
        }
        Some("workers") => {
            let operation = args.next().and_then(|verb| verb.into_string().ok());
            match operation.as_deref() {
                Some("list") => {
                    let mut options = parse(args, &with_flags(&["--after", "--limit"]), false)?;
                    let limit = options.limit.unwrap_or(MAX_DISCOVERY_PAGE);
                    let after = options.after.take();
                    let profile = options.profile()?;
                    let rows = with_profile!(profile, |engine| {
                        let rows = engine
                            .workers(after.as_deref(), limit)
                            .map_err(engine_error)?;
                        with_capabilities(engine, rows)
                    })?;
                    let next = (rows.len() == limit as usize)
                        .then(|| rows.last().map(|(row, _)| row.incarnation.clone()))
                        .flatten();
                    write_response(&json!({
                        "version": 1,
                        "deployment": profile.describe(),
                        "workers": rows.iter().map(|(row, doc)| worker_json(row, doc.as_deref())).collect::<Vec<_>>(),
                        "next": next,
                    }))?;
                    Ok(0)
                }
                Some("drain") => {
                    let mut options = parse(args, &PROFILE_FLAGS, true)?;
                    let incarnation = options.positional.take().ok_or(Error::Usage)?;
                    let profile = options.profile()?;
                    let drained = with_profile!(profile, |engine| engine
                        .drain_worker(&incarnation)
                        .map_err(engine_error))?;
                    write_response(&json!({
                        "version": 1,
                        "incarnation": incarnation,
                        "found": drained.is_some(),
                        "drain_requested_at_ms": drained,
                    }))?;
                    Ok(u8::from(drained.is_none()))
                }
                _ => Err(Error::Usage),
            }
        }
        _ => Err(Error::Usage),
    }
}

/// Workers with their accepted capability documents.
fn with_capabilities<S: Store>(
    engine: &mut Engine<S>,
    rows: Vec<WorkerRow>,
) -> Result<Vec<(WorkerRow, Option<String>)>> {
    rows.into_iter()
        .map(|row| {
            let document = engine
                .capability(&row.capability_revision)
                .map_err(engine_error)?;
            Ok((row, document))
        })
        .collect()
}

/// One maintenance job as `rflow maintenance status` reports it.
pub(super) fn maintenance_job_json(job: &MaintenanceJobRow, status: &MaintenanceStatus) -> Value {
    let now_ms = status.now_ms;
    let leased = job.state == MaintenanceState::Leased;
    json!({
        "kind": job.kind.as_str(),
        "scope": job.scope,
        // A kind this build has no step for is listed and never claimed.
        "implemented": job.kind.implemented(),
        // Held back while the deployment's maintenance is not automatic.
        "deletes": job.kind.deletes(),
        "state": job.state.as_str(),
        "epoch": job.epoch,
        "lease": leased.then(|| json!({
            "owner": job.owner,
            "until_ms": job.lease_until_ms,
            "expired": job.lease_until_ms.is_none_or(|until| until <= now_ms),
        })),
        "next_due_at_ms": job.due_at_ms,
        // Of a kind with a step and with work (`retention.runs` needs a
        // policy rule or an expiring run).
        "due": status.due(job),
        "last_success_at_ms": job.last_success_at_ms,
        "last_items_removed": job.last_items,
        "items_removed": job.total_items,
        "last_error": job.last_error,
        "cursor": job.cursor,
    })
}

fn worker_json(row: &WorkerRow, capability: Option<&str>) -> Value {
    json!({
        "incarnation": row.incarnation,
        "logical_id": row.logical_id,
        "host": row.host,
        "registered_at_ms": row.registered_at_ms,
        "capability_revision": row.capability_revision,
        "capability": capability
            .and_then(|doc| serde_json::from_str::<Value>(doc).ok())
            .unwrap_or(Value::Null),
        "draining": row.drain_requested_at_ms.is_some(),
        "drain_requested_at_ms": row.drain_requested_at_ms,
        "last_seen_at_ms": row.last_seen_at_ms,
        "named": row.named,
        "exited": row.exited_at_ms.is_some(),
        "exited_at_ms": row.exited_at_ms,
    })
}

fn init(profile: Profile) -> Result<u8> {
    let deployment = match &profile.backend {
        Backend::Sqlite(path) => Created {
            deployment: create_sqlite(path, &profile.namespace)?
                .deployment()
                .clone(),
            adopted: false,
        },
        Backend::Postgres { endpoint, schema } => {
            let client = endpoint
                .connect()
                .map_err(|error| refused("DEPLOY_UNREACHABLE", error))?;
            create_postgres(client, schema, &profile.namespace)?
                .map_err(|existing| left_alone(schema, &existing))?
        }
    };
    created(&profile, &deployment)
}

/// Create a SQLite deployment at `path`, where no file is, and its directory
/// (private) when that is missing.
fn create_sqlite(path: &Path, namespace: &str) -> Result<Engine<flow_store::v2::SqliteStore>> {
    if path.exists() {
        return Err(refused(
            "DEPLOY_EXISTS",
            "a file is already at the profile's path; nothing was written",
        ));
    }
    if let Some(directory) = path.parent().filter(|dir| !dir.exists()) {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(directory)
            .map_err(|error| {
                refused(
                    "DEPLOY_STORE",
                    format!(
                        "cannot create the directory {}: {error}",
                        directory.display()
                    ),
                )
            })?;
    }
    flow_store::v2::SqliteStore::initialize(path, namespace)
        .map_err(store_error)
        .and_then(|store| Engine::open(store).map_err(engine_error))
}

/// Create the deployment in the new schema `schema`, or in an existing one
/// that is completely empty and owned by the login (`adopted`); `Existing`
/// for any other existing schema (nothing is written).
fn create_postgres(
    client: postgres::Client,
    schema: &str,
    namespace: &str,
) -> Result<std::result::Result<Created, Existing>> {
    match PostgresStore::create(client, schema, namespace) {
        Ok(Ok((store, adopted))) => Ok(Ok(Created {
            deployment: Engine::open(store)
                .map_err(engine_error)?
                .deployment()
                .clone(),
            adopted,
        })),
        Ok(Err(existing)) => Ok(Err(existing)),
        // A schema created at the same moment outside `rflow`.
        Err(StoreError::Conflict(_)) => Ok(Err(Existing::NotEmpty {
            deployment: false,
            count: 0,
            objects: Vec::new(),
        })),
        Err(StoreError::Denied(message)) => Err(create_denied(schema, &message)),
        Err(error) => Err(store_error(error)),
    }
}

/// ` (N object(s): a, b, ...)`, or nothing when no object is named.
fn listed(count: i64, objects: &[String]) -> String {
    if objects.is_empty() {
        return String::new();
    }
    let more = if count > objects.len() as i64 {
        ", ..."
    } else {
        ""
    };
    format!(" ({count} object(s): {}{more})", objects.join(", "))
}

/// A deployment just created; `adopted`: in a PostgreSQL schema that
/// existed, empty.
struct Created {
    deployment: flow_model::native_task::Deployment,
    adopted: bool,
}

/// The refusal for an existing schema that `create_postgres` left alone:
/// `DEPLOY_EXISTS` when it holds anything, `DEPLOY_NOT_OWNER` when it is
/// empty but another role owns it.
fn left_alone(schema: &str, existing: &Existing) -> Error {
    match existing {
        Existing::NotEmpty {
            deployment: true, ..
        } => refused(
            "DEPLOY_EXISTS",
            format!(
                "PostgreSQL schema {schema} already holds a deployment, and a deployment is \
                 never adopted (`rflow deploy status` reads it); nothing was written"
            ),
        ),
        Existing::NotEmpty { count, objects, .. } => {
            let listed = listed(*count, objects);
            refused(
                "DEPLOY_EXISTS",
                format!(
                    "PostgreSQL schema {schema} already exists and is not empty{listed}; a \
                     schema that holds anything is never adopted: `rflow deploy init` \
                     initialises only a new schema or an existing one that is completely \
                     empty and owned by the login; name another schema; nothing was written"
                ),
            )
        }
        Existing::Foreign { owner, login } => refused(
            "DEPLOY_NOT_OWNER",
            format!(
                "PostgreSQL schema {schema} is empty but owned by {owner}, not by the login \
                 {login}, so it is not initialised: an administrator can run `ALTER SCHEMA \
                 {schema} OWNER TO {login}`, or run `rflow deploy init` as {owner}; nothing \
                 was written"
            ),
        ),
    }
}

/// The report of a deployment just created, after the group roles the
/// profile keeps; on PostgreSQL, `"adopted"` says whether its schema
/// existed (empty, owned by the login) or was created.
fn created(profile: &Profile, created: &Created) -> Result<u8> {
    let deployment = &created.deployment;
    let mut report = json!({
        "version": 1,
        "created": true,
        "deployment": profile.describe(),
        "namespace": deployment.namespace,
        "incarnation": deployment.incarnation,
    });
    if matches!(profile.backend, Backend::Postgres { .. }) {
        report["adopted"] = created.adopted.into();
    }
    // The deployment exists whatever happens to the roles: an unfinished
    // step is reported, with the SQL for someone who may create roles.
    if let Some(roles) = grants::maintain(profile) {
        report["roles"] = roles;
    }
    write_response(&report)?;
    Ok(0)
}

/// `deploy ensure`, what `rflow run --target T --apply` runs first: with
/// `create_schema` in a PostgreSQL profile, a schema that does not exist, or
/// that is completely empty and owned by the login, is given its deployment
/// as `deploy init` gives it; an empty schema another role owns is refused
/// as `deploy init` refuses it. Otherwise, and when the schema holds
/// anything, it writes nothing and reports `"created": false`; opening the
/// deployment then says what is wrong with it. Not a documented command.
fn ensure(profile: Profile) -> Result<u8> {
    if let (true, Backend::Postgres { endpoint, schema }) =
        (profile.create_schema, &profile.backend)
    {
        let client = endpoint
            .connect()
            .map_err(|error| refused("DEPLOY_UNREACHABLE", error))?;
        // Another `ensure` may create it first: then nothing is written here.
        match create_postgres(client, schema, &profile.namespace)? {
            Ok(deployment) => return created(&profile, &deployment),
            Err(existing @ Existing::Foreign { .. }) => {
                return Err(left_alone(schema, &existing));
            }
            Err(Existing::NotEmpty { .. }) => {}
        }
    }
    write_response(&json!({
        "version": 1,
        "created": false,
        "deployment": profile.describe(),
    }))?;
    Ok(0)
}

fn status(profile: Profile) -> Result<u8> {
    let (deployment, workers, runs) = with_profile!(profile, |engine| {
        let workers = engine
            .workers(None, MAX_DISCOVERY_PAGE)
            .map_err(engine_error)?;
        let workers = with_capabilities(engine, workers)?;
        let runs = engine
            .runs(None, MAX_DISCOVERY_PAGE)
            .map_err(engine_error)?;
        Ok((engine.deployment().clone(), workers, runs))
    })?;
    write_response(&json!({
        "version": 1,
        "deployment": profile.describe(),
        "namespace": deployment.namespace,
        "incarnation": deployment.incarnation,
        "workers": workers.iter().map(|(row, doc)| worker_json(row, doc.as_deref())).collect::<Vec<_>>(),
        "draining": workers.iter().filter(|(row, _)| row.drain_requested_at_ms.is_some()).count(),
        "runs": runs.len(),
        "pending": pending_json(&profile)?,
    }))?;
    Ok(0)
}

/// Submit a plan (stdin) without executing it. Workers of the
/// deployment run it. The same run name and plan repeat idempotently and
/// write nothing. Without a run name, the one unfinished run of the plan
/// revision is continued (nothing is written once its submission is
/// complete), or the next run of the revision is admitted when none is
/// unfinished, as a plain `rflow run` chooses. The report's `action` is
/// `started`, `replayed` or `continued`.
fn submit(
    profile: Profile,
    run: Option<&str>,
    params: &BTreeMap<String, String>,
    selection: &engine::partitions::Selection,
    stdin: impl Read,
) -> Result<u8> {
    let mut raw = Vec::new();
    stdin
        .take(super::wire::MAX_RUN_BYTES as u64 + 1)
        .read_to_end(&mut raw)
        .map_err(|_| Error::Contract)?;
    let postgres = matches!(profile.backend, Backend::Postgres { .. });
    let mut lowered = lower_submission(raw, postgres, run)?;
    lowered.request = with_params(lowered.request, params)?;
    lowered.request = engine::partitions::with_selection(
        lowered.request,
        Some(&lowered.plan.partitions),
        selection,
    )?;
    if selection.dry_run {
        return dry_run(&profile, &lowered.plan, &lowered.request);
    }
    let revision = lowered.plan.revision();
    let context = lowered
        .request
        .context
        .clone()
        .filter(|_| !selection.is_empty());
    let (report, action) = with_profile!(profile, |engine| {
        let mut continued = false;
        if run.is_none() {
            match engine::choose_run_of(engine, &revision, context.as_deref())? {
                engine::Choice::Continue(row) if row.sealed => {
                    return Ok((engine::report_with(engine, &row.run)?, "continued"));
                }
                // An unsealed submission is finished by the same call.
                engine::Choice::Continue(row) => {
                    continued = true;
                    lowered.request.run = Some(row.run);
                }
                engine::Choice::Start(key) => lowered.request.run = Some(key),
            }
        }
        let submitted =
            engine
                .submit(&lowered.plan, &lowered.request)
                .map_err(|error| match error {
                    flow_engine::Error::Invalid(found)
                        if found.first().is_some_and(|d| {
                            [
                                "RUN_EXPIRED",
                                flow_engine::INVALID_RUN_CONTEXT,
                                flow_engine::RUN_CONTEXT_TOO_LARGE,
                            ]
                            .contains(&d.code)
                        }) =>
                    {
                        refused(found[0].code, &found[0].message)
                    }
                    other => engine_error(other),
                })?;
        let action = match (continued, submitted.replayed) {
            (true, _) => "continued",
            (false, true) => "replayed",
            (false, false) => "started",
        };
        Ok((engine::report_with(engine, &submitted.run)?, action))
    })?;
    let mut json = report.json;
    json["action"] = action.into();
    write_response(&json)?;
    Ok(0)
}

/// Most `--param` values of one submission; the context they make is
/// bounded by `flow_engine::CONTEXT_BYTES` as well.
const MAX_PARAMS: usize = 64;

/// A `--param` name: a Python identifier of at most 64 bytes, so a body
/// reads `run_context().params[NAME]`.
fn param_name(name: &str) -> bool {
    let mut chars = name.chars();
    name.len() <= 64
        && chars
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// `request` carrying the manual run context `{"params": {KEY: VALUE}}` of
/// `--param KEY=VALUE`, its digest the request's parameters; unchanged
/// without parameters. A context over `flow_engine::CONTEXT_BYTES` is
/// refused with `RUN_CONTEXT_TOO_LARGE`, nothing written.
fn with_params(
    request: flow_engine::RunRequest,
    params: &BTreeMap<String, String>,
) -> Result<flow_engine::RunRequest> {
    if params.is_empty() {
        return Ok(request);
    }
    let context = flow_engine::context_document(&json!({ "params": params }))
        .map_err(|found| refused(found.code, &found.message))?;
    Ok(flow_engine::RunRequest {
        deadline_at_ms: request.deadline_at_ms,
        max_running: request.max_running,
        ..flow_engine::RunRequest::with_context(request.run, context)
    })
}

/// `--schedule NAME --tick INSTANT`: the run is the one that schedule
/// would start at that tick.
struct Tick {
    schedule: String,
    at_s: i64,
}

/// `request` with the run context of `tick` of schedule `tick.schedule`,
/// which must run `flow`, and `params`; unchanged without a tick.
fn at_tick<S: Store>(
    engine: &mut Engine<S>,
    request: flow_engine::RunRequest,
    flow: &str,
    params: &BTreeMap<String, String>,
    tick: Option<&Tick>,
) -> Result<flow_engine::RunRequest> {
    let Some(tick) = tick else {
        return Ok(request);
    };
    let context = engine
        .schedule_tick_context(&tick.schedule, flow, tick.at_s, params)
        .map_err(project_error)?;
    Ok(flow_engine::RunRequest {
        deadline_at_ms: request.deadline_at_ms,
        max_running: request.max_running,
        ..flow_engine::RunRequest::with_context(request.run, context)
    })
}

/// `rflow deploy submit --flow NAME`: a run of the registered flow's current
/// revision, with nothing read from this node.
fn submit_flow(
    profile: Profile,
    flow: &str,
    run: &str,
    params: &BTreeMap<String, String>,
    tick: Option<&Tick>,
    selection: &engine::partitions::Selection,
) -> Result<u8> {
    let request = with_params(
        flow_engine::RunRequest {
            run: Some(run.to_owned()),
            parameters: engine::empty_parameters(),
            deadline_at_ms: None,
            max_running: None,
            context: None,
        },
        params,
    )?;
    let reply = with_profile!(profile, |engine| {
        let request = at_tick(engine, request.clone(), flow, params, tick)?;
        let request = if selection.is_empty() && !selection.dry_run {
            request
        } else {
            let plan = flow_plan(engine, flow)?;
            let request =
                engine::partitions::with_selection(request, Some(&plan.partitions), selection)?;
            if selection.dry_run {
                let slices = engine.plan_slices(&plan, &request).map_err(project_error)?;
                return Ok(Ok(engine::partitions::dry_run_json(
                    &plan, &request, &slices,
                )));
            }
            request
        };
        let submitted = match engine.submit_flow(flow, &request) {
            Err(error) => return skipped(error, flow).map(Err),
            Ok(submitted) => submitted,
        };
        let mut json = engine::report_with(engine, &submitted.run)?.json;
        with_run_limit(engine, &submitted.run, &mut json)?;
        Ok(Ok(json))
    })?;
    finish_submission(reply)
}

/// The exit status of a submission that started nothing because its flow is
/// at its active-run limit with `on-limit: skip` (`RUN_LIMIT_REACHED`).
pub(crate) const RUN_LIMIT_EXIT: u8 = 3;

/// The `skipped` reply of a refusal at the flow's active-run limit; any
/// other refusal is an error.
fn skipped(error: flow_engine::Error, flow: &str) -> Result<Value> {
    match error {
        flow_engine::Error::Invalid(found)
            if found
                .first()
                .is_some_and(|d| d.code == flow_engine::RUN_LIMIT_REACHED) =>
        {
            Ok(json!({
                "version": 1,
                "action": "skipped",
                "code": flow_engine::RUN_LIMIT_REACHED,
                "flow": flow,
                "message": found[0].message,
            }))
        }
        flow_engine::Error::Invalid(found)
            if found.first().is_some_and(|d| d.code == "RUN_EXPIRED") =>
        {
            Err(refused("RUN_EXPIRED", &found[0].message))
        }
        other => Err(project_error(other)),
    }
}

/// Write a submission's reply: the run report, or the `skipped` reply with
/// its code on stderr and exit status [`RUN_LIMIT_EXIT`].
fn finish_submission(reply: std::result::Result<Value, Value>) -> Result<u8> {
    match reply {
        Ok(json) => {
            write_response(&json)?;
            Ok(0)
        }
        Err(json) => {
            write_response(&json)?;
            eprintln!(
                "rflow: {}: {}",
                flow_engine::RUN_LIMIT_REACHED,
                json["message"].as_str().unwrap_or_default()
            );
            Ok(RUN_LIMIT_EXIT)
        }
    }
}

/// Add `run_limit` to a run report when the run's flow has an active-run
/// limit: the limit, how many active runs are ahead and whether the run
/// waits for one of them to finish.
fn with_run_limit<S: Store>(engine: &mut Engine<S>, run: &str, json: &mut Value) -> Result<()> {
    if let Some(view) = engine.run_limit_view(run).map_err(engine_error)? {
        json["run_limit"] = json!({
            "flow": view.flow,
            "max_active_runs": view.limit.max_active,
            "on_limit": view.limit.on_limit.as_str(),
            "ahead": view.ahead,
            "waiting": view.waiting(),
        });
    }
    Ok(())
}

/// `rflow run --target T FLOW`: the plan on stdin as a run of flow `flow`.
/// Without a run name every call admits a new run under a generated key;
/// with one, the same name and plan replay. `rflow run --target` first
/// refuses a target that has not applied its project
/// (`PROJECT_NOT_APPLIED`), so the flow's applied values, such as its
/// active-run limit, are the project's.
fn submit_as(
    profile: Profile,
    flow: &str,
    run: Option<&str>,
    params: &BTreeMap<String, String>,
    tick: Option<&Tick>,
    selection: &engine::partitions::Selection,
    stdin: impl Read,
) -> Result<u8> {
    let mut raw = Vec::new();
    stdin
        .take(super::wire::MAX_RUN_BYTES as u64 + 1)
        .read_to_end(&mut raw)
        .map_err(|_| Error::Contract)?;
    let postgres = matches!(profile.backend, Backend::Postgres { .. });
    let mut lowered = lower_submission(raw, postgres, run)?;
    lowered.request = with_params(lowered.request, params)?;
    lowered.request = engine::partitions::with_selection(
        lowered.request,
        Some(&lowered.plan.partitions),
        selection,
    )?;
    if selection.dry_run {
        return dry_run(&profile, &lowered.plan, &lowered.request);
    }
    let reply = with_profile!(profile, |engine| {
        let request = at_tick(engine, lowered.request.clone(), flow, params, tick)?;
        let submitted = match engine.submit_as(&lowered.plan, &request, flow) {
            Err(error) => return skipped(error, flow).map(Err),
            Ok(submitted) => submitted,
        };
        let mut json = engine::report_with(engine, &submitted.run)?.json;
        json["action"] = if submitted.replayed {
            "replayed"
        } else {
            "started"
        }
        .into();
        with_run_limit(engine, &submitted.run, &mut json)?;
        Ok(Ok(json))
    })?;
    finish_submission(reply)
}

/// `deploy submit --dry-run`: the port slices the run would have; writes
/// nothing.
fn dry_run(
    profile: &Profile,
    plan: &flow_engine::PlanSpec,
    request: &flow_engine::RunRequest,
) -> Result<u8> {
    let slices = with_profile!(profile, |engine| engine
        .plan_slices(plan, request)
        .map_err(project_error))?;
    write_response(&engine::partitions::dry_run_json(plan, request, &slices))?;
    Ok(0)
}

/// The plan of registered flow `flow`'s current revision.
fn flow_plan<S: Store>(engine: &mut Engine<S>, flow: &str) -> Result<flow_engine::PlanSpec> {
    use flow_store_api::Tx as _;
    let mut tx = engine
        .store_mut()
        .begin(flow_store_api::Intent::Read)
        .map_err(store_error)?;
    let revision = match tx.load_flow(flow).map_err(store_error)? {
        Some(row) => row.revision,
        None => {
            return Err(refused(
                "FLOW_NOT_REGISTERED",
                format!("no applied project registers flow {flow}"),
            ));
        }
    };
    let document = tx
        .load_plan(&revision)
        .map_err(store_error)?
        .ok_or(Error::Contract)?;
    flow_engine::PlanSpec::parse(&document).ok_or(Error::Contract)
}

/// An engine refusal with its stable code, for the project commands.
fn project_error(error: flow_engine::Error) -> Error {
    match error {
        flow_engine::Error::Invalid(found) if !found.is_empty() => {
            refused(found[0].code, &found[0].message)
        }
        flow_engine::Error::Rejected(Rejection::Conflict) => {
            refused("DEPLOY_RUN_CONFLICT", "the run id names another submission")
        }
        other => engine_error(other),
    }
}

/// The largest desired-state frame `rflow project plan` reads.
const MAX_DESIRED_BYTES: u64 = 1 << 30;

/// `rflow project plan`: the desired state on stdin (from `rflow project
/// plan` in Python), the canonical plan document on stdout.
fn project_plan(profile: Profile, stdin: impl Read) -> Result<u8> {
    let mut raw = Vec::new();
    stdin
        .take(MAX_DESIRED_BYTES + 1)
        .read_to_end(&mut raw)
        .map_err(|_| Error::Contract)?;
    if raw.len() as u64 > MAX_DESIRED_BYTES {
        return Err(refused(
            "PROJECT_INVALID",
            "the project is too large to plan",
        ));
    }
    let postgres = matches!(profile.backend, Backend::Postgres { .. });
    let mut desired = project::desired(&raw, |sdk| {
        lower_submission(sdk.to_vec(), postgres, None).map(|lowered| lowered.plan)
    })?;
    desired.warnings.extend(grants::plan_warnings(&profile)?);
    let plan = if no_deployment(&profile) {
        plan_for_new_target(&profile.namespace, &desired)?
    } else {
        with_profile!(profile, |engine| engine
            .plan_project(&desired)
            .map_err(project_error))?
    };
    let mut out = std::io::stdout().lock();
    out.write_all(&plan.document)
        .and_then(|()| out.flush())
        .map_err(super::io_output_error)?;
    Ok(0)
}

/// Whether the profile's target has no deployment yet and `rflow project
/// apply` can create it: no file at a SQLite path. A PostgreSQL target is
/// opened as it is, so that a missing schema or deployment is refused with
/// the way to create it (`rflow deploy init`, or `create-schema`).
fn no_deployment(profile: &Profile) -> bool {
    match &profile.backend {
        Backend::Sqlite(path) => !path.exists() && path.symlink_metadata().is_err(),
        Backend::Postgres { .. } => false,
    }
}

/// The plan of `desired` for a target with no deployment: computed on a new
/// SQLite deployment of `namespace` in a private scratch directory, removed
/// afterwards, so that every flow and resource is `create`
/// ([`Engine::plan_project_for_new_deployment`]).
fn plan_for_new_target(
    namespace: &str,
    desired: &flow_engine::project::Desired,
) -> Result<flow_engine::project::ProjectPlan> {
    struct Scratch(PathBuf);
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos());
    let directory =
        std::env::temp_dir().join(format!("rflow-plan-{}-{nonce:x}", std::process::id()));
    let scratch_error = |error: std::io::Error| {
        refused(
            "DEPLOY_STORE",
            format!("cannot create a scratch directory to plan a new target: {error}"),
        )
    };
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&directory)
            .map_err(scratch_error)?;
    }
    let scratch = Scratch(directory);
    let mut engine = create_sqlite(&scratch.0.join("deployment.db"), namespace)?;
    engine
        .plan_project_for_new_deployment(desired)
        .map_err(project_error)
}

/// `rflow project apply`: the plan document on stdin. A plan computed for a
/// target with no deployment (its `target.incarnation` is null) creates a
/// SQLite target that still does not exist, as `rflow run --apply` does,
/// and applies to it.
fn project_apply(
    profile: Profile,
    actor: Option<String>,
    source_ref: Option<String>,
    stdin: impl Read,
) -> Result<u8> {
    let mut raw = Vec::new();
    stdin
        .take(MAX_DESIRED_BYTES * 2 + 1)
        .read_to_end(&mut raw)
        .map_err(|_| Error::Contract)?;
    let for_new_target = serde_json::from_slice::<Value>(&raw)
        .is_ok_and(|plan| plan["target"]["incarnation"].is_null());
    let mut created = false;
    if let Backend::Sqlite(path) = &profile.backend
        && for_new_target
        && no_deployment(&profile)
    {
        create_sqlite(path, &profile.namespace)?;
        created = true;
    }
    let applied = with_profile!(profile, |engine| engine
        .apply_project(&raw, actor.as_deref(), source_ref.as_deref())
        .map_err(project_error))?;
    write_response(&json!({
        "version": 1,
        "deployment": profile.describe(),
        "created": created,
        "generation": applied.generation,
        "plan_digest": applied.plan_digest,
        "replayed": applied.replayed,
        "changes": applied.changes,
        "policy_generation": applied.policy_generation,
    }))?;
    Ok(0)
}

/// `rflow project status`: what the deployment last applied.
fn project_status(profile: Profile) -> Result<u8> {
    let status = with_profile!(profile, |engine| engine
        .project_status()
        .map_err(project_error))?;
    write_response(&project::status_json(&status, profile.describe()))?;
    Ok(0)
}

/// Lower one SDK plan frame as `rflow deploy submit` admits it.
/// `flow-local sensors list | show NAME [--evaluation N] | pause NAME |
/// resume NAME | reset NAME (--cursor JSON | --clear) | evaluate NAME
/// --actor A`.
fn sensors(mut args: impl Iterator<Item = OsString>) -> Result<u8> {
    let operation = args.next().and_then(|verb| verb.into_string().ok());
    let not_found = |name: &str| {
        refused(
            flow_engine::automation::sensor::SENSOR_NOT_FOUND,
            format!("no sensor {name} in this deployment"),
        )
    };
    match operation.as_deref() {
        Some("list") => {
            let mut options = parse(args, &with_flags(&["--json", "--after", "--limit"]), false)?;
            let (after, limit) = (options.after.take(), options.limit.take());
            let limit = limit.unwrap_or(MAX_DISCOVERY_PAGE);
            let profile = options.profile()?;
            let rows = with_profile!(profile, |engine| engine
                .list_automations(AutomationKind::Sensor, after.as_deref(), limit)
                .map_err(project_error))?;
            write_response(&json!({
                "version": 1,
                "deployment": profile.describe(),
                "sensors": rows.iter().map(project::automation_json).collect::<Vec<_>>(),
                "next_after": (rows.len() == limit as usize)
                    .then(|| rows.last().map(|row| row.name.clone())).flatten(),
            }))?;
            Ok(0)
        }
        Some("show") => {
            let mut options = parse(
                args,
                &with_flags(&["--json", "--after", "--limit", "--evaluation"]),
                true,
            )?;
            let name = options.positional.take().ok_or(Error::Usage)?;
            let (after, limit) = (options.after.take(), options.limit.take());
            let evaluation = options.evaluation.take();
            let profile = options.profile()?;
            let view = with_profile!(profile, |engine| engine
                .show_automation(&name, after.as_deref(), limit.unwrap_or(20))
                .map_err(project_error))?;
            let Some(view) = view.filter(|view| view.row.kind == AutomationKind::Sensor) else {
                return Err(not_found(&name));
            };
            let mut response = project::automation_view_json(&view);
            if let Some(object) = response.as_object_mut()
                && let Some(row) = object.remove("schedule")
            {
                object.insert("sensor".into(), row);
            }
            if let Some(n) = evaluation {
                let found = with_profile!(profile, |engine| engine
                    .sensor_evaluation(&name, n)
                    .map_err(project_error))?;
                let Some(found) = found else {
                    return Err(refused(
                        "SENSOR_EVALUATION_NOT_FOUND",
                        format!("sensor {name} recorded no evaluation {n}"),
                    ));
                };
                response["evaluation"] = project::evaluation_json(&found);
            }
            response["deployment"] = profile.describe();
            write_response(&response)?;
            Ok(0)
        }
        // `rflow sensors evaluate NAME --target T` (the Python command
        // checks the target applied its project first): one manual
        // evaluation, started as if the sensor were due.
        Some("evaluate") => {
            let mut options = parse(args, &with_flags(&["--json", "--actor"]), true)?;
            let name = options.positional.take().ok_or(Error::Usage)?;
            let actor = options.actor.take().ok_or(Error::Usage)?;
            let profile = options.profile()?;
            let row = with_profile!(profile, |engine| engine
                .evaluate_sensor(&name, &actor)
                .map_err(project_error))?;
            write_response(&json!({
                "version": 1,
                "deployment": profile.describe(),
                "sensor": project::automation_json(&row),
                "evaluation": row.evaluation,
                "run": row.evaluation_run,
                "manual": {"actor": actor, "at_ms": row.last_evaluated_at_ms},
            }))?;
            Ok(0)
        }
        Some(verb @ ("pause" | "resume" | "reset")) => {
            let flags: &[&str] = if verb == "reset" {
                &["--json", "--cursor", "--clear"]
            } else {
                &["--json"]
            };
            let mut options = parse(args, &with_flags(flags), true)?;
            let name = options.positional.take().ok_or(Error::Usage)?;
            let cursor = options.cursor.take();
            if verb == "reset" && cursor.is_some() == options.clear {
                return Err(Error::Usage);
            }
            let profile = options.profile()?;
            let row = with_profile!(profile, |engine| match verb {
                "pause" => engine.pause_sensor(&name),
                "resume" => engine.resume_sensor(&name),
                _ => engine.reset_sensor_cursor(&name, cursor.as_ref()),
            }
            .map_err(project_error))?;
            write_response(&json!({
                "version": 1,
                "deployment": profile.describe(),
                "sensor": project::automation_json(&row),
            }))?;
            Ok(0)
        }
        _ => Err(Error::Usage),
    }
}

/// The frame's evaluator mark (`"evaluator": "sensor"`), removed
/// from the frame the plan reader reads.
fn split_evaluator(raw: Vec<u8>) -> Result<(Vec<u8>, Option<flow_engine::Evaluator>)> {
    let Ok(Value::Object(mut document)) = serde_json::from_slice::<Value>(&raw) else {
        return Ok((raw, None));
    };
    let Some(mark) = document.remove("evaluator") else {
        return Ok((raw, None));
    };
    let evaluator = serde_json::from_value(mark).map_err(|_| {
        refused(
            "DEPLOY_PLAN_INVALID",
            "the evaluator mark is not a known evaluator kind; nothing was written",
        )
    })?;
    let rest = serde_json::to_vec(&Value::Object(document)).map_err(|_| Error::Contract)?;
    Ok((rest, Some(evaluator)))
}

fn lower_submission(raw: Vec<u8>, postgres: bool, run: Option<&str>) -> Result<engine::Lowered> {
    let (raw, evaluator) = split_evaluator(raw)?;
    let (raw, declared) = eligibility::split_declarations(raw)?;
    let mut facets = Vec::new();
    let routed = Plan::read_ordinary_routed(&raw[..], postgres, |plan| {
        facets = engine::legacy_facets(plan, postgres);
        facets.is_empty()
    });
    if !facets.is_empty() {
        return Err(refused(
            "DEPLOY_ROUTE_UNAVAILABLE",
            format!(
                "a shared deployment runs only execution-engine plans; this plan needs {}",
                facets
                    .iter()
                    .map(|facet| facet.name)
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        ));
    }
    let (plan, _) = routed?;
    let mut lowered = engine::lower(&plan, run)?;
    lowered.plan.placement = declared;
    // An evaluator's result is its evaluation, not an output, and its
    // body only reads: a lost attempt is run again.
    if evaluator.is_some() {
        for task in &mut lowered.plan.tasks {
            task.outputs.clear();
            task.loss_policy = LossPolicy::RetrySafe;
        }
    }
    lowered.plan.evaluator = evaluator;
    Ok(lowered)
}

/// What this node measures about itself; stored with its registration.
/// Keys are sorted: equal measurements give equal documents.
fn measure(
    python: &Path,
    slots: usize,
    options: &Options,
    roles: &Roles,
    bounds: &Bounds,
    destinations: Option<&std::collections::BTreeSet<String>>,
) -> String {
    let queues = &options.queues;
    let cpus = std::thread::available_parallelism().map_or(1, usize::from);
    let memory = std::fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|text| {
            text.lines()
                .find_map(|line| line.strip_prefix("MemTotal:"))
                .and_then(|value| value.trim().strip_suffix("kB"))
                .and_then(|kb| kb.trim().parse::<u64>().ok())
                .map(|kb| kb * 1024)
        });
    let python_version = std::process::Command::new(python)
        .args([
            "-I",
            "-c",
            "import sys; print('%d.%d.%d' % sys.version_info[:3])",
        ])
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .output()
        .ok()
        .filter(|out| out.status.success())
        .and_then(|out| String::from_utf8(out.stdout).ok())
        .map(|text| text.trim().to_owned())
        .filter(|text| text.len() <= 32 && !text.is_empty());
    // Empty: every queue.
    let mut queues = queues.to_vec();
    queues.sort_unstable();
    queues.dedup();
    let set = |list: &[String]| {
        list.iter()
            .cloned()
            .collect::<std::collections::BTreeSet<_>>()
    };
    let selection =
        |tasks: &[String], groups: &[String]| json!({"tasks": set(tasks), "groups": set(groups)});
    // serde_json's map is ordered by key here (no `preserve_order`).
    let mut document = json!({
        "allow": (!options.allow_tasks.is_empty() || !options.allow_groups.is_empty())
            .then(|| selection(&options.allow_tasks, &options.allow_groups)),
        "arch": std::env::consts::ARCH,
        "capabilities": set(&options.capabilities),
        "cpus": cpus,
        "exclude": selection(&options.exclude_tasks, &options.exclude_groups),
        "flow": env!("CARGO_PKG_VERSION"),
        "memory_bytes": memory,
        "os": std::env::consts::OS,
        "pools": set(&options.pools),
        "python": python_version,
        "queues": queues,
        "slots": slots,
    });
    // Present only when declared: the default is every role, unbounded.
    if let Some(names) = &roles.declared {
        document["roles"] = json!(names);
    }
    if let Some(bounds) = bounds.json() {
        document["bounds"] = bounds;
    }
    // Present only when the profile declares them: the default is every
    // destination.
    if let Some(destinations) = destinations {
        document["destinations"] = json!(destinations);
    }
    document.to_string()
}

/// `--max-wall`: whole seconds, or a number with `ms`, `s`, `m` or `h`.
fn wall_ms(value: &str) -> Result<u64> {
    let (digits, unit) = if let Some(digits) = value.strip_suffix("ms") {
        (digits, 1)
    } else if let Some(digits) = value.strip_suffix('s') {
        (digits, 1_000)
    } else if let Some(digits) = value.strip_suffix('m') {
        (digits, 60_000)
    } else if let Some(digits) = value.strip_suffix('h') {
        (digits, 3_600_000)
    } else {
        (value, 1_000)
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(Error::Usage);
    }
    digits
        .parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(unit))
        .filter(|ms| (1..=MAX_BOUND).contains(ms))
        .ok_or(Error::Usage)
}

const PROFILE_DOCUMENT_LIMIT: u64 = 64 * 1024;

/// The roles and bounds this worker registers: its flags over the profile
/// (the `--profile-document` test option, else the default profile: every
/// role, unbounded). Flags may only narrow the profile; a flag that would
/// widen it is refused before anything is written.
/// The roles and bounds of the worker, and the destinations its profile
/// declares (`None`: undeclared, every destination).
type Profiled = (Roles, Bounds, Option<std::collections::BTreeSet<String>>);

fn worker_profile(options: &Options) -> Result<Profiled> {
    let base = match &options.profile_document {
        None if options.named_profile.is_some() => {
            let document = options.named_profile.as_ref().map(Value::to_string);
            WorkerProfile::parse(document.as_deref().unwrap_or("{}"))
                .map_err(|error| refused("WORKER_PROFILE", error))?
        }
        None => WorkerProfile::default(),
        Some(path) => {
            let mut bytes = Vec::new();
            std::fs::File::open(path)
                .and_then(|file| {
                    file.take(PROFILE_DOCUMENT_LIMIT + 1)
                        .read_to_end(&mut bytes)
                })
                .map_err(|_| refused("WORKER_PROFILE", "cannot read the profile document"))?;
            if bytes.len() as u64 > PROFILE_DOCUMENT_LIMIT {
                return Err(refused(
                    "WORKER_PROFILE",
                    "the profile document is too large",
                ));
            }
            let text = String::from_utf8(bytes)
                .map_err(|_| refused("WORKER_PROFILE", "the profile document is not UTF-8"))?;
            WorkerProfile::parse(&text).map_err(|error| refused("WORKER_PROFILE", error))?
        }
    };
    let requested = if options.roles.is_empty() {
        Roles::default()
    } else {
        Roles::of(options.roles.iter().cloned())
            .map_err(|error| refused("WORKER_PROFILE", error))?
    };
    let widened = |error: String| {
        refused(
            "WORKER_PROFILE_WIDENED",
            format!("{error}; command-line flags may only narrow a profile; nothing was written"),
        )
    };
    let roles = base.roles.narrow(&requested).map_err(widened)?;
    let bounds = base
        .bounds
        .narrow(&Bounds {
            max_wall_ms: options.max_wall_ms,
            max_items: options.max_items,
        })
        .map_err(widened)?;
    Ok((roles, bounds, base.destinations))
}

/// Apply a named profile's placement to the flags: an absent flag takes the
/// profile's value, a given one must lie within it. Pools, capabilities and
/// an allow list only within the profile's; queues within the profile's
/// unless it serves every queue; exclusions add up; slots at most the
/// profile's.
fn narrow_to(options: &mut Options, named: &Value) -> Result<()> {
    let widened = |what: &str| {
        refused(
            "WORKER_PROFILE_WIDENED",
            format!(
                "{what} is not within the worker profile; command-line flags may only narrow a profile; nothing was written"
            ),
        )
    };
    let names = |value: &Value| -> Vec<String> {
        value
            .as_array()
            .map(|items| {
                items
                    .iter()
                    .filter_map(|item| item.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default()
    };
    let within = |flags: &mut Vec<String>, profile: Vec<String>, every: bool, what: &str| {
        if flags.is_empty() {
            *flags = profile;
        } else if !(every && profile.is_empty()) && flags.iter().any(|flag| !profile.contains(flag))
        {
            return Err(widened(what));
        }
        Ok(())
    };
    within(&mut options.pools, names(&named["pools"]), false, "--pool")?;
    within(
        &mut options.capabilities,
        names(&named["capabilities"]),
        false,
        "--capability",
    )?;
    within(
        &mut options.queues,
        names(&named["queues"]),
        true,
        "--queue",
    )?;
    if named["allow"].is_object() {
        let mut tasks = std::mem::take(&mut options.allow_tasks);
        let mut groups = std::mem::take(&mut options.allow_groups);
        if tasks.is_empty() && groups.is_empty() {
            tasks = names(&named["allow"]["tasks"]);
            groups = names(&named["allow"]["groups"]);
        } else {
            within(
                &mut tasks,
                names(&named["allow"]["tasks"]),
                false,
                "--allow-task",
            )?;
            within(
                &mut groups,
                names(&named["allow"]["groups"]),
                false,
                "--allow-group",
            )?;
        }
        (options.allow_tasks, options.allow_groups) = (tasks, groups);
    }
    for (flags, key) in [
        (&mut options.exclude_tasks, "tasks"),
        (&mut options.exclude_groups, "groups"),
    ] {
        for name in names(&named["exclude"][key]) {
            if !flags.contains(&name) {
                flags.push(name);
            }
        }
    }
    if let Some(limit) = named["slots"]
        .as_u64()
        .and_then(|n| usize::try_from(n).ok())
    {
        match options.slots {
            None => options.slots = Some(limit),
            Some(slots) if slots > limit => return Err(widened("--slots")),
            Some(_) => {}
        }
    }
    if options.idle_exit.is_none() {
        options.idle_exit = named["idle_exit_ms"].as_u64().map(Duration::from_millis);
    }
    Ok(())
}

/// One maintenance kind's role guard for this worker, as reported.
/// A kind the worker does not take because the deployment's maintenance is
/// not automatic is reported with the code `not_automatic`.
pub(super) fn maintenance_kinds_json(
    kinds: &[(
        flow_store_api::MaintenanceKind,
        Option<flow_engine::MaintenanceRefusal>,
    )],
    taken: &[MaintenanceKind],
) -> Value {
    kinds
        .iter()
        .map(|(kind, refusal)| {
            let reason = match refusal {
                Some(refusal) => Some(match refusal.detail() {
                    Some(detail) => json!({"code": refusal.code(), "detail": detail}),
                    None => json!({"code": refusal.code()}),
                }),
                None if !taken.contains(kind) => Some(json!({"code": "not_automatic"})),
                None => None,
            };
            json!({
                "kind": kind.as_str(),
                "claimable": reason.is_none(),
                "reason": reason,
            })
        })
        .collect::<Vec<_>>()
        .into()
}

fn hostname() -> String {
    let name: String = std::fs::read_to_string("/proc/sys/kernel/hostname")
        .unwrap_or_default()
        .trim()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || "_-.".contains(*c))
        .take(128)
        .collect();
    if name.is_empty() {
        "host".to_owned()
    } else {
        name
    }
}

/// Write one worker event. A closed stdout does not stop the worker: it
/// finishes its work, and the command ends with the closed-output status.
fn event(value: &Value) -> Result<()> {
    if super::stdout_closed() {
        return Ok(());
    }
    match write_response(value) {
        Err(Error::ClosedOutput) => Ok(()),
        result => result,
    }
}

/// Whether the deployment's maintenance that deletes runs on its own: the
/// applied `auto-maintenance` of its target, else the backend's default
/// (off for SQLite, on for PostgreSQL). With its origin, as `flow
/// maintenance status` reports it.
fn automatic(profile: &Profile, applied: Option<bool>) -> (bool, &'static str) {
    match applied {
        Some(value) => (value, "explicit"),
        None => (
            matches!(profile.backend, Backend::Postgres { .. }),
            "derived",
        ),
    }
}

/// The maintenance kinds a worker claims (its roles still guard each):
/// every kind while maintenance is automatic or the worker declared its
/// roles (`--role maintenance`, `maintenance:KIND`, a profile's `roles`),
/// else only those that delete nothing. A worker with the default roles
/// does not delete on a deployment whose maintenance is not automatic.
fn automatic_kinds(automatic: bool, declared: bool) -> Vec<MaintenanceKind> {
    let taken = automatic || declared;
    MaintenanceKind::ALL
        .iter()
        .copied()
        .filter(|kind| taken || !kind.deletes())
        .collect()
}

/// How a worker was started: `rflow worker` (and `rflow run --target`), or
/// `rflow maintenance run`, which takes exactly these kinds now.
enum Mode {
    Worker,
    MaintenanceRun(Vec<MaintenanceKind>),
}

/// The most unsuccessful runs an `exited` event names.
const MAX_NAMED_RUNS: usize = 20;

/// The `runs` of a worker's `exited` event: how many of the runs it worked
/// on (and the run `rflow run --target` started) are in each state now,
/// and the first unsuccessful ones (`failed`, `blocked`, `cancelled`) by
/// name. `rflow run --target` decides its exit status from it.
fn runs_json(
    profile: &Profile,
    report: Option<&flow_runtime::exec::WorkerReport>,
    started: Option<&str>,
) -> Result<Value> {
    let mut runs: Vec<&str> = report
        .map(|report| report.runs.iter().map(String::as_str).collect())
        .unwrap_or_default();
    if let Some(run) = started
        && !runs.contains(&run)
    {
        runs.push(run);
    }
    let states = with_profile!(profile, |engine| {
        runs.iter()
            .map(|run| Ok((*run, engine::current_run_state(engine, run)?)))
            .collect::<Result<Vec<_>>>()
    })?;
    // Tasks of the started run, left active, that wait for their gate: an
    // order's previous position, or a task's or an asset's facts.
    let gated: Vec<Value> = match started {
        Some(run)
            if states
                .iter()
                .any(|(found, state)| *found == run && *state == Some("active")) =>
        {
            with_profile!(profile, |engine| engine
                .task_waits(run)
                .map_err(engine_error))?
            .into_iter()
            .filter_map(|wait| match wait.wait {
                flow_engine::Wait::Gate {
                    subject,
                    reason,
                    held,
                } => Some(json!({
                    "run": run,
                    "task": wait.task,
                    "subject": subject,
                    "reason": reason,
                    "held": held,
                })),
                _ => None,
            })
            .collect()
        }
        _ => Vec::new(),
    };
    let mut counts: BTreeMap<&str, u64> = ["active", "blocked", "cancelled", "failed", "succeeded"]
        .into_iter()
        .map(|state| (state, 0))
        .collect();
    let mut unsuccessful = Vec::new();
    for (run, state) in states {
        let Some(state) = state else { continue };
        let state = match state {
            "cancelling" | "expiring" => "active",
            other => other,
        };
        *counts.entry(state).or_default() += 1;
        if matches!(state, "failed" | "blocked" | "cancelled")
            && unsuccessful.len() < MAX_NAMED_RUNS
        {
            unsuccessful.push(json!({"run": run, "state": state}));
        }
    }
    let mut out = json!(counts);
    out["untracked"] = report.map_or(0, |report| report.runs_untracked).into();
    out["unsuccessful"] = unsuccessful.into();
    if !gated.is_empty() {
        out["gated"] = gated.into();
    }
    if let Some(run) = started {
        out["started"] = run.into();
        // Tasks of the started run that only an operator moves: parked for
        // a limit paused with no end, or whose slots recovery holds retain.
        if let Some(report) = report
            && !(report.awaited_paused.is_empty() && report.awaited_held.is_empty())
        {
            out["waiting"] = json!({
                "run": run,
                "paused": report.awaited_paused,
                "held": report.awaited_held,
            });
        }
    }
    Ok(out)
}

/// The deployment's unfinished work by why it is not running
/// ([`flow_store_api::read::pending`]), as the `exited` event and
/// `rflow deploy status` print it.
fn pending_json(profile: &Profile) -> Result<Value> {
    let pending = with_profile!(profile, |engine| {
        flow_store_api::read::session(
            engine.store_mut(),
            flow_store_api::Intent::Read,
            |session| flow_store_api::read::pending(session),
        )
        .map_err(store_error)
    })?;
    Ok(json!({
        "ready": pending.ready,
        "oldest_ready_at_ms": pending.oldest_ready_at_ms,
        "named_limit": pending.named_limit,
        "not_before": pending.not_before,
        "waiting": pending.waiting,
        "running": pending.running,
        "deferred": pending.deferred,
        "held": pending.held,
        "blocked_runs": pending.blocked_runs,
    }))
}

/// `rflow worker`: join the profile's deployment and serve it.
fn worker(options: Options) -> Result<u8> {
    let started = options.report_run.clone();
    let Served {
        exit,
        report,
        profile,
        ..
    } = serve_worker(options, &Mode::Worker)?;
    let runs = runs_json(&profile, report.as_ref(), started.as_deref())?;
    let pending = pending_json(&profile)?;
    let Some(report) = report else {
        // `--once` found nothing this worker could do and registered nothing.
        event(&json!({
            "event": "exited",
            "exit": "no_work",
            "registered": false,
            "claimed": 0,
            "maintenance": [],
            "awaits": 0,
            "runs": runs,
            "pending": pending,
        }))?;
        return Ok(0);
    };
    event(&json!({
        "event": "exited",
        "exit": match exit {
            Some(Exit::Drained) => "drained",
            Some(Exit::Idle) => "idle",
            Some(Exit::Interrupted) => "interrupted",
            Some(Exit::Deadline) => "deadline",
            Some(Exit::Settled) => "settled",
            Some(Exit::AttemptLimit) => "attempt_limit",
            Some(Exit::Bounded) | None => "bounded",
        },
        "registered": true,
        "incarnation": report.incarnation,
        "claimed": report.claimed,
        "succeeded": report.succeeded,
        "failed": report.failed,
        "lost": report.lost,
        "rejected": report.rejected,
        "abandoned": report.abandoned,
        "recovered_ready": report.recovered_ready,
        "recovered_held": report.recovered_held,
        "unknown_commits": report.unknown_commits,
        "maintenance_checks": report.maintenance_checks,
        "automation": {
            "passes": report.automation_passes,
            "requested": report.automation_requested,
            "dispatched": report.automation_dispatched,
            "skipped": report.automation_skipped,
        },
        "next_due_at_ms": report.next_automation_ms,
        "awaits": report.awaits,
        "runs": runs,
        "pending": pending,
        "maintenance": report.maintenance.iter().map(|step| json!({
            "kind": step.kind.as_str(),
            "epoch": step.epoch,
            "items": step.items,
            "refused": step.refused,
        })).collect::<Vec<_>>(),
    }))?;
    Ok(if exit == Some(Exit::Interrupted) {
        3
    } else {
        0
    })
}

/// What one served worker did, and the deployment it served.
struct Served {
    profile: Profile,
    exit: Option<Exit>,
    /// `None`: `--once` found nothing to do and registered nothing.
    report: Option<flow_runtime::exec::WorkerReport>,
    /// The artifact store identity the sweep used, when it had one.
    publication: Option<String>,
}

/// Register a worker on the profile's deployment and serve it until it
/// exits.
fn serve_worker(mut options: Options, mode: &Mode) -> Result<Served> {
    let python = options.python.take().ok_or(Error::Usage)?;
    let profile = options.profile()?;
    // The applied project settings and named profile, read once at start:
    // restart workers after an apply changes them. Flags still override the
    // settings and may only narrow the profile.
    let name = options.profile_name.clone();
    let (applied, named, applied_automatic) = with_profile!(profile, |engine| {
        let applied = engine.applied_maintenance().map_err(engine_error)?;
        let named = match &name {
            Some(name) => engine.applied_worker_profile(name).map_err(engine_error)?,
            None => None,
        };
        let automatic = engine.applied_automatic().map_err(engine_error)?;
        Ok((applied, named, automatic))
    })?;
    if let Some(name) = &options.profile_name {
        if options.profile_document.is_some() {
            return Err(Error::Usage);
        }
        let named = named.ok_or_else(|| {
            refused(
                "WORKER_PROFILE",
                format!("no applied project has worker profile {name}; nothing was written"),
            )
        })?;
        narrow_to(&mut options, &named)?;
        options.named_profile = Some(named);
    }
    let slots = options.slots.unwrap_or(1);
    let host = hostname();
    // An explicit `--logical-id` names a slot: a second live incarnation of
    // it is refused (`WORKER_SLOT_LIVE`) unless it replaces that one.
    let named = options.logical_id.is_some();
    let logical_id = options.logical_id.take().unwrap_or_else(|| host.clone());
    let (roles, bounds, destinations) = worker_profile(&options)?;
    let (kinds, prune) = match mode {
        Mode::Worker => {
            let automatic = automatic(&profile, applied_automatic).0;
            let declared = roles.is_declared();
            (automatic_kinds(automatic, declared), automatic || declared)
        }
        Mode::MaintenanceRun(kinds) => (kinds.clone(), true),
    };
    let capability = measure(
        &python,
        slots,
        &options,
        &roles,
        &bounds,
        destinations.as_ref(),
    );
    let settings = MaintenanceSettings {
        worker_idle_ms: options.reap_idle_ms.unwrap_or(applied.worker_idle_ms),
        strict: options.maintenance_strict || applied.strict,
        batch: applied.batch,
        retention_interval_ms: options
            .retention_interval_ms
            .unwrap_or(applied.retention_interval_ms),
        catalog_interval_ms: options
            .catalog_interval_ms
            .unwrap_or(applied.catalog_interval_ms),
        lineage_interval_ms: options
            .lineage_interval_ms
            .unwrap_or(applied.lineage_interval_ms),
        history_interval_ms: options
            .history_interval_ms
            .unwrap_or(applied.history_interval_ms),
        sweep_interval_ms: options
            .sweep_interval_ms
            .unwrap_or(applied.sweep_interval_ms),
    };
    // `--once` does what is available now: it exits as soon as the store
    // shows nothing it may do, with no idle wait.
    let idle_exit = options.idle_exit.or(options.once.then_some(ONCE_IDLE_EXIT));
    let drain = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    if options.control_stdin {
        // The SDK's `rflow worker` holds the other end: `drain` on the first
        // SIGTERM/SIGINT, `stop` on the second; end of input (the parent is
        // gone) stops this worker too.
        let (drain, stop) = (drain.clone(), stop.clone());
        std::thread::spawn(move || {
            let stdin = std::io::stdin();
            for line in stdin.lock().lines() {
                match line.as_deref().map(str::trim) {
                    Ok("drain") => drain.store(true, Ordering::SeqCst),
                    Ok(_) => {}
                    Err(_) => break,
                }
                if matches!(line.as_deref().map(str::trim), Ok("stop")) {
                    break;
                }
            }
            stop.store(true, Ordering::SeqCst);
        });
    }
    let artifacts = super::engine::configured_stores(
        options.artifact_root.as_deref(),
        options.object_store.as_deref(),
        options.artifact_s3.as_deref(),
    )
    .map_err(|error| {
        refused(
            "ARTIFACTS_UNREACHABLE",
            format!("the configured artifact store cannot be used: {error}"),
        )
    })?;
    let base = ExecOptions {
        slots,
        lease_ms: options.lease_ms.unwrap_or(ExecOptions::default().lease_ms),
        idle_exit,
        // `rflow run --target T FLOW` works until the run it started has
        // nothing left that waits for a stored time.
        await_run: options.report_run.take(),
        // `rflow backfills wait NAME` works until the campaign ends.
        await_backfill: options.await_backfill.take(),
        stop: Some(stop),
        drain: Some(drain),
        queues: options.queues.clone(),
        worker: logical_id.clone(),
        host: host.clone(),
        capability: Some(capability.clone()),
        artifacts,
        maintenance: (!options.no_maintenance).then(|| Maintenance {
            kinds: kinds.clone(),
            settings,
            hold: options.maintenance_hold.take(),
            hold_from: options.maintenance_hold_from.unwrap_or(1),
            catalog: catalog_hook(&profile, prune),
            lineage: lineage_hook(&profile),
            history: history_hook(&profile),
            imports: import_hook(&profile),
        }),
        ..ExecOptions::default()
    };
    let publication = base
        .artifacts
        .publication()
        .map(|store| store.identity().to_owned());
    let programs = PythonPrograms::new(python);
    let replace = options.replace.take();
    let serve = Serve {
        replace: replace.as_deref(),
        named,
        // An explicit `--idle-exit` with `--once` (`rflow run --target T
        // --idle-exit S`) waits up to that long for work, such as a
        // schedule's next tick, even when none is available now.
        once: options.once && options.idle_exit.is_none(),
        settings: (!options.no_maintenance).then_some(settings),
        kinds: &kinds,
        quiet: matches!(mode, Mode::MaintenanceRun(_)),
    };
    let result = with_profile!(profile, |engine| {
        serve_profile(engine, &programs, base, &serve, &profile)
    })?;
    let (exit, report) = match result {
        Some((exit, report)) => (Some(exit), Some(report)),
        None => (None, None),
    };
    Ok(Served {
        profile,
        exit,
        report,
        publication,
    })
}

/// Whether `catalog.export` is work for this worker: it has a publisher,
/// its declared destinations list every catalog destination, and the
/// read-only probe finds a change.
fn catalog_available(
    profile: &std::result::Result<WorkerProfile, String>,
    status: &MaintenanceStatus,
    catalog: Option<&CatalogHook>,
) -> bool {
    let (Ok(profile), Some(export), Some(catalog)) = (profile, &status.catalog, catalog) else {
        return false;
    };
    flow_engine::catalog::destination_refusal(profile, export).is_none()
        && catalog.0.pending(export)
}

/// The `catalog.export` step of this worker, when the binary links the
/// installed exporter.
#[cfg(not(test))]
fn catalog_hook(profile: &Profile, prune: bool) -> Option<CatalogHook> {
    CatalogJob::hook(profile, prune)
}

#[cfg(test)]
fn catalog_hook(_profile: &Profile, _prune: bool) -> Option<CatalogHook> {
    None
}

/// The `catalog.export` step of a worker: the deployment's own store, read
/// in one snapshot by the shared reader, published to each local-directory
/// destination by the installed catalog exporter (as `rflow catalog
/// export-engine` does). Absent in a build without the exporter.
#[cfg(not(test))]
struct CatalogJob {
    backend: Backend,
    exporters: &'static super::engine_read::Exporters,
    /// Remove generations beyond `retention.catalog.keep-generations`:
    /// only while maintenance is automatic. Without it a step removes
    /// only generations it staged and never served.
    prune: bool,
}

#[cfg(not(test))]
impl CatalogJob {
    fn hook(profile: &Profile, prune: bool) -> Option<CatalogHook> {
        let exporters = super::engine_read::INSTALLED.get()?;
        Some(CatalogHook(Arc::new(Self {
            backend: profile.backend.clone(),
            exporters,
            prune,
        })))
    }

    fn options(&self, export: &flow_engine::catalog::CatalogExport) -> Vec<OsString> {
        if self.prune {
            return export_options(export);
        }
        export_options(&flow_engine::catalog::CatalogExport {
            keep_generations: None,
            ..export.clone()
        })
    }

    fn sources(
        &self,
    ) -> std::result::Result<[(flow_store_api::read::Snapshot, &'static str); 1], flow_model::Error>
    {
        let source = match &self.backend {
            Backend::Sqlite(path) => {
                let mut store = flow_store::v2::SqliteStore::open_read_only(path)
                    .map_err(|_| flow_model::Error("ENGINE_SOURCE_FAILED"))?;
                (
                    super::engine_read::deployment_snapshot(&mut store, self.exporters.max_rows)?,
                    "sqlite",
                )
            }
            Backend::Postgres { endpoint, schema } => {
                let mut store = PostgresStore::open_with(Profile::connector(endpoint), schema)
                    .map_err(|_| flow_model::Error("ENGINE_SOURCE_FAILED"))?;
                (
                    super::engine_read::deployment_snapshot(&mut store, self.exporters.max_rows)?,
                    "postgres",
                )
            }
        };
        Ok([source])
    }
}

#[cfg(not(test))]
fn export_options(export: &flow_engine::catalog::CatalogExport) -> Vec<OsString> {
    export.options().into_iter().map(OsString::from).collect()
}

#[cfg(not(test))]
impl flow_runtime::exec::CatalogPublisher for CatalogJob {
    fn pending(&self, export: &flow_engine::catalog::CatalogExport) -> bool {
        let Ok(sources) = self.sources() else {
            // Let the step run and record the failure.
            return true;
        };
        let options = self.options(export);
        export.destinations.iter().any(|destination| {
            (self.exporters.pending)(Path::new(&destination.directory), &sources, &options)
                .unwrap_or(true)
        })
    }

    fn publish(
        &self,
        export: &flow_engine::catalog::CatalogExport,
    ) -> std::result::Result<Vec<String>, String> {
        let sources = self.sources().map_err(|error| error.0.to_owned())?;
        let options = self.options(export);
        let mut published = Vec::new();
        for destination in &export.destinations {
            let directory = Path::new(&destination.directory);
            // The destination itself is created owner-private; its parent
            // must exist.
            use std::os::unix::fs::DirBuilderExt;
            match std::fs::DirBuilder::new().mode(0o700).create(directory) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(_) => return Err("CATALOG_DESTINATION_FAILED".to_owned()),
            }
            let reply = (self.exporters.publish)(directory, &sources, &options)
                .map_err(|error| error.0.to_owned())?;
            if reply["unchanged"] == json!(false)
                && let Some(generation) = reply["generation"].as_str()
                && !published.iter().any(|known| known == generation)
            {
                published.push(generation.to_owned());
            }
        }
        Ok(published)
    }
}

/// Whether `lineage.emit` is work for this worker, as
/// [`catalog_available`] decides for `catalog.export`.
fn lineage_available(
    profile: &std::result::Result<WorkerProfile, String>,
    status: &MaintenanceStatus,
    lineage: Option<&LineageHook>,
) -> bool {
    let (Ok(profile), Some(emit), Some(lineage)) = (profile, &status.lineage, lineage) else {
        return false;
    };
    flow_engine::lineage::destination_refusal(profile, emit).is_none() && lineage.0.pending(emit)
}

/// The `lineage.emit` step of this worker, when the binary links the
/// installed exporter.
#[cfg(not(test))]
fn lineage_hook(profile: &Profile) -> Option<LineageHook> {
    let exporters = super::engine_read::INSTALLED.get()?;
    Some(LineageHook(Arc::new(LineageJob {
        backend: profile.backend.clone(),
        exporters,
    })))
}

#[cfg(test)]
fn lineage_hook(_profile: &Profile) -> Option<LineageHook> {
    None
}

/// The `lineage.emit` step of a worker: the deployment's own store,
/// emitted to each lineage destination by the durable emitter (as
/// `rflow lineage emit` does). Absent in a build without the exporter.
#[cfg(not(test))]
struct LineageJob {
    backend: Backend,
    exporters: &'static super::engine_read::Exporters,
}

#[cfg(not(test))]
impl LineageJob {
    fn with_store<T>(
        &self,
        body: impl FnOnce(
            &mut dyn flow_store_api::read::Sessions,
            &'static str,
        ) -> std::result::Result<T, flow_model::Error>,
    ) -> std::result::Result<T, flow_model::Error> {
        match &self.backend {
            Backend::Sqlite(path) => {
                let mut store = flow_store::v2::SqliteStore::open(path)
                    .map_err(|_| flow_model::Error("ENGINE_SOURCE_FAILED"))?;
                body(&mut store, "sqlite")
            }
            Backend::Postgres { endpoint, schema } => {
                let mut store = PostgresStore::open_with(Profile::connector(endpoint), schema)
                    .map_err(|_| flow_model::Error("ENGINE_SOURCE_FAILED"))?;
                body(&mut store, "postgres")
            }
        }
    }

    fn options(
        emit: &flow_engine::lineage::LineageEmit,
    ) -> std::result::Result<super::engine_read::lineage_emit::Options, flow_model::Error> {
        let options: Vec<OsString> = emit.options().into_iter().map(OsString::from).collect();
        super::engine_read::lineage_emit::Options::parse(&options)
    }
}

#[cfg(not(test))]
impl flow_runtime::exec::LineageEmitter for LineageJob {
    fn pending(&self, emit: &flow_engine::lineage::LineageEmit) -> bool {
        let Ok(options) = Self::options(emit) else {
            return true;
        };
        // An error lets the step run and record the failure.
        self.with_store(|store, _| {
            super::engine_read::lineage_emit::pending(store, self.exporters, &options)
        })
        .unwrap_or(true)
    }

    fn emit(
        &self,
        emit: &flow_engine::lineage::LineageEmit,
    ) -> std::result::Result<Vec<String>, String> {
        let options = Self::options(emit).map_err(|error| error.0.to_owned())?;
        let destinations = emit
            .destinations
            .iter()
            .map(|destination| super::destination::open(&destination.location))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|_| "LINEAGE_DESTINATION_FAILED".to_owned())?;
        let reply = self
            .with_store(|store, backend| {
                super::engine_read::lineage_emit::emit(
                    store,
                    backend,
                    self.exporters,
                    &destinations,
                    &options,
                )
            })
            .map_err(|error| error.0.to_owned())?;
        Ok(reply["batches"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|batch| batch["batch"].as_str().map(str::to_owned))
            .collect())
    }
}

/// Whether `history.export` is work for this worker, as
/// [`lineage_available`] decides for `lineage.emit`.
fn history_available(
    profile: &std::result::Result<WorkerProfile, String>,
    status: &MaintenanceStatus,
    history: Option<&HistoryHook>,
) -> bool {
    let (Ok(profile), Some(export), Some(history)) = (profile, &status.history, history) else {
        return false;
    };
    flow_engine::history::destination_refusal(profile, export).is_none()
        && history.0.pending(export)
}

/// The `history.export` step of this worker.
#[cfg(not(test))]
fn history_hook(profile: &Profile) -> Option<HistoryHook> {
    Some(HistoryHook(Arc::new(HistoryJob {
        backend: profile.backend.clone(),
    })))
}

#[cfg(test)]
fn history_hook(_profile: &Profile) -> Option<HistoryHook> {
    None
}

/// The `history.export` step of a worker: the deployment's own store,
/// exported to the history destination as `rflow history export-engine`
/// does.
#[cfg(not(test))]
struct HistoryJob {
    backend: Backend,
}

#[cfg(not(test))]
impl HistoryJob {
    fn with_store<T>(
        &self,
        body: impl FnOnce(
            &mut dyn flow_store_api::read::Sessions,
            &'static str,
        ) -> std::result::Result<T, flow_model::Error>,
    ) -> std::result::Result<T, flow_model::Error> {
        match &self.backend {
            Backend::Sqlite(path) => {
                let mut store = flow_store::v2::SqliteStore::open(path)
                    .map_err(|_| flow_model::Error("ENGINE_SOURCE_FAILED"))?;
                body(&mut store, "sqlite")
            }
            Backend::Postgres { endpoint, schema } => {
                let mut store = PostgresStore::open_with(Profile::connector(endpoint), schema)
                    .map_err(|_| flow_model::Error("ENGINE_SOURCE_FAILED"))?;
                body(&mut store, "postgres")
            }
        }
    }
}

#[cfg(not(test))]
impl flow_runtime::exec::HistoryExporter for HistoryJob {
    fn pending(&self, _export: &flow_engine::history::HistoryExport) -> bool {
        // An error lets the step run and record the failure.
        self.with_store(|store, _| super::history_export::pending(store))
            .unwrap_or(true)
    }

    fn export(
        &self,
        export: &flow_engine::history::HistoryExport,
    ) -> std::result::Result<Vec<String>, String> {
        let archive = super::destination::open(&export.location)
            .map_err(|_| "HISTORY_ARCHIVE_FAILED".to_owned())?;
        let reply = self
            .with_store(|store, backend| {
                super::history_export::export(store, backend, &archive, MAX_DISCOVERY_PAGE)
            })
            .map_err(|error| error.0.to_owned())?;
        Ok(["batches", "run_batches", "automation_evaluations"]
            .iter()
            .flat_map(|series| reply[*series].as_array().cloned().unwrap_or_default())
            .filter_map(|batch| {
                batch["batch"]
                    .as_str()
                    .or(batch["manifest"].as_str())
                    .map(str::to_owned)
            })
            .collect())
    }
}

/// Whether `lineage.import` is work for this worker: an import is applied
/// and the importer's probe finds something to record.
fn import_available(status: &MaintenanceStatus, imports: Option<&ImportHook>) -> bool {
    let (Some(applied), Some(hook)) = (&status.imports, imports) else {
        return false;
    };
    hook.0.pending(applied)
}

/// The `lineage.import` step of this worker.
fn import_hook(profile: &Profile) -> Option<ImportHook> {
    Some(ImportHook(Arc::new(ImportJob {
        backend: profile.backend.clone(),
    })))
}

/// The `lineage.import` step of a worker: the deployment's own store, read
/// into as `rflow lineage imports step` does.
struct ImportJob {
    backend: Backend,
}

impl flow_runtime::exec::LineageImporter for ImportJob {
    fn pending(&self, imports: &flow_engine::lineage_import::LineageImports) -> bool {
        lineage_import::pending(&self.backend, imports)
    }

    fn import(
        &self,
        imports: &flow_engine::lineage_import::LineageImports,
    ) -> std::result::Result<Vec<String>, String> {
        lineage_import::job_step(&self.backend, imports)
    }
}

/// The maintenance hooks a `--once` worker probes.
struct Hooks {
    catalog: Option<CatalogHook>,
    lineage: Option<LineageHook>,
    history: Option<HistoryHook>,
    imports: Option<ImportHook>,
}

/// How long `--once` waits with nothing claimable before it exits: not at
/// all. The exit is decided from the store ([`ExecOptions::idle_exit`]).
const ONCE_IDLE_EXIT: Duration = Duration::ZERO;

/// What `serve_profile` does besides serving.
struct Serve<'a> {
    replace: Option<&'a str>,
    /// The worker named its logical slot with `--logical-id`.
    named: bool,
    /// Register only if there is work this worker could do now.
    once: bool,
    /// The maintenance settings, or `None` with `--no-maintenance`.
    settings: Option<MaintenanceSettings>,
    /// The maintenance kinds this worker claims.
    kinds: &'a [MaintenanceKind],
    /// `rflow maintenance run`: print no `registered` event.
    quiet: bool,
}

/// Whether a run has work a worker could move now: its submission is
/// unfinished, or a task is waiting, ready, running (its lease may need
/// recovery), deferred or waiting to retry. A held task waits for an
/// operator, so a run with only held work has none.
fn movable<S: Store>(engine: &mut Engine<S>, row: &flow_store_api::RunRow) -> Result<bool> {
    use flow_store_api::InvocationState as State;
    if !row.sealed {
        return Ok(true);
    }
    let Some(summary) = engine.run_summary(&row.run).map_err(engine_error)? else {
        return Ok(false);
    };
    Ok(summary.states.iter().any(|(state, count)| {
        *count > 0
            && matches!(
                state,
                State::Waiting | State::Ready | State::Running | State::Deferred | State::RetryWait
            )
    }))
}

/// Whether a worker with this capability has anything to do now: a run with
/// movable work (when it holds `tasks`), or a due maintenance job its roles
/// hold. Reads only.
fn work_available<S: Store>(
    engine: &mut Engine<S>,
    capability: &str,
    settings: Option<&MaintenanceSettings>,
    kinds: &[MaintenanceKind],
    hooks: Hooks,
) -> Result<bool> {
    let profile = WorkerProfile::parse(capability);
    if let Some(settings) = settings {
        let status = engine.maintenance().map_err(engine_error)?;
        let held = status.jobs.iter().any(|job| {
            kinds.contains(&job.kind)
                && status.claimable(job)
                && flow_engine::maintenance::refusal(&profile, settings, job.kind).is_none()
                && (job.kind != MaintenanceKind::CatalogExport
                    || catalog_available(&profile, &status, hooks.catalog.as_ref()))
                && (job.kind != MaintenanceKind::LineageEmit
                    || lineage_available(&profile, &status, hooks.lineage.as_ref()))
                && (job.kind != MaintenanceKind::HistoryExport
                    || history_available(&profile, &status, hooks.history.as_ref()))
                && (job.kind != MaintenanceKind::LineageImport
                    || import_available(&status, hooks.imports.as_ref()))
        });
        if held {
            return Ok(true);
        }
    }
    // An automation due, or a request ready to dispatch, is work for a
    // worker holding `automation`.
    if profile
        .as_ref()
        .is_ok_and(|profile| profile.roles.automation())
        && engine.automation_work().map_err(engine_error)?.due()
    {
        return Ok(true);
    }
    if !profile.as_ref().is_ok_and(|profile| profile.roles.tasks()) {
        return Ok(false);
    }
    let mut after: Option<String> = None;
    loop {
        let page = engine
            .runs(after.as_deref(), MAX_DISCOVERY_PAGE)
            .map_err(engine_error)?;
        for row in &page {
            if movable(engine, row)? {
                return Ok(true);
            }
        }
        match page.last() {
            Some(last) if page.len() == MAX_DISCOVERY_PAGE as usize => {
                after = Some(last.run.clone());
            }
            _ => return Ok(false),
        }
    }
}

fn serve_profile<S: Store>(
    engine: &mut Engine<S>,
    programs: &PythonPrograms,
    mut options: ExecOptions,
    serve: &Serve<'_>,
    profile: &Profile,
) -> Result<Option<(Exit, flow_runtime::exec::WorkerReport)>> {
    let replace = serve.replace;
    // The artifact stores this worker reads are part of what it registers
    // (guard 8 admits a task whose input is in a store only on a worker
    // that named it), and of what the look for available work reads.
    let capability = options
        .artifacts
        .capability(
            options
                .capability
                .as_deref()
                .unwrap_or(flow_engine::EMPTY_CAPABILITY),
        )
        .ok_or_else(|| {
            refused(
                "DEPLOY_PROFILE",
                "the worker capability is not a JSON object",
            )
        })?;
    options.capability = Some(capability.clone());
    let catalog = options
        .maintenance
        .as_ref()
        .and_then(|maintenance| maintenance.catalog.clone());
    let lineage = options
        .maintenance
        .as_ref()
        .and_then(|maintenance| maintenance.lineage.clone());
    let history = options
        .maintenance
        .as_ref()
        .and_then(|maintenance| maintenance.history.clone());
    let imports = options
        .maintenance
        .as_ref()
        .and_then(|maintenance| maintenance.imports.clone());
    if serve.once
        && !work_available(
            engine,
            &capability,
            serve.settings.as_ref(),
            serve.kinds,
            Hooks {
                catalog,
                lineage,
                history,
                imports,
            },
        )?
    {
        // A worker that awaits the run it was started for serves it while
        // a task of that run waits for a stored time or for a limit an
        // operator moves, though nothing is claimable now.
        let waits = match &options.await_run {
            Some(run) => engine.run_due(run).map_err(engine_error)?,
            None => None,
        };
        // A worker that awaits a campaign serves it while something of it
        // waits for a stored time.
        let campaign = match &options.await_backfill {
            Some(name) => engine.backfill_due(name).map_err(engine_error)?,
            None => None,
        };
        if !waits.is_some_and(|waits| {
            waits.due_ms.is_some() || !waits.paused.is_empty() || !waits.held.is_empty()
        }) && !campaign.is_some_and(|due| due.due_ms.is_some())
        {
            return Ok(None);
        }
    }
    if let Some(old) = replace {
        let row = engine.worker(old).map_err(engine_error)?;
        if row.is_none() {
            return Err(refused(
                "DEPLOY_WORKER_NOT_FOUND",
                format!("no worker {old} in this deployment; nothing was written"),
            ));
        }
    }
    // The replaced incarnation drains in the registration's transaction: it
    // finishes what it holds and admits nothing new. A registration whose
    // commit is unknown is repeated with the same incarnation.
    let fresh = engine.new_incarnation().map_err(engine_error)?;
    let registration = flow_engine::Registration {
        incarnation: &fresh,
        logical_id: &options.worker,
        host: &options.host,
        capability: options
            .capability
            .as_deref()
            .unwrap_or(flow_engine::EMPTY_CAPABILITY),
        named: serve.named,
        replace,
    };
    let registered = loop {
        match engine.register(&registration) {
            Ok(registered) => break registered,
            Err(
                flow_engine::Error::CommitUnknown
                | flow_engine::Error::Store(StoreError::Transient(_)),
            ) => {
                std::thread::sleep(Duration::from_millis(200));
            }
            Err(flow_engine::Error::Invalid(found))
                if found
                    .first()
                    .is_some_and(|d| d.code == flow_engine::WORKER_SLOT_LIVE) =>
            {
                return Err(refused(
                    flow_engine::WORKER_SLOT_LIVE,
                    format!("{}; nothing was written", found[0].message),
                ));
            }
            Err(error) => return Err(engine_error(error)),
        }
    };
    let incarnation = registered.incarnation;
    let replaced = registered.replaced_drain_requested_at_ms;
    let deployment = engine.deployment().clone();
    let quiet = serve.quiet;
    (!quiet).then(|| event(&json!({
        "event": "registered",
        "pid": std::process::id(),
        "incarnation": incarnation,
        "logical_id": options.worker,
        "host": options.host,
        "capability_revision": flow_engine::capability_revision(
            options.capability.as_deref().unwrap_or(flow_engine::EMPTY_CAPABILITY)
        ),
        "capability": options.capability.as_deref().and_then(|c| serde_json::from_str::<Value>(c).ok()),
        "deployment": profile.describe(),
        "namespace": deployment.namespace,
        "deployment_incarnation": deployment.incarnation,
        "replaced": replace,
        "replaced_drain_requested_at_ms": replaced,
        "named": serve.named,
        // Named incarnations of this slot found dead and recorded as exited.
        "retired": registered.retired,
        "maintenance_kinds": serve.settings.as_ref().map(|settings| maintenance_kinds_json(
            &flow_engine::maintenance::refusals(&WorkerProfile::parse(&capability), settings),
            serve.kinds,
        )),
    }))).transpose()?;
    options.incarnation = Some(incarnation);
    serve_with_exit(engine, programs, &options)
        .map(Some)
        .map_err(|error| refused("DEPLOY_WORKER", error))
}

#[cfg(test)]
mod lowering_tests {
    use super::*;

    /// On a project target a recording task's `retry_safe` loss policy and
    /// its retry lower onto the engine plan beside its asset slots.
    #[test]
    fn a_recording_task_keeps_its_loss_policy_and_retry_on_a_project_target() {
        let raw = serde_json::json!({
            "version": 1,
            "source": "def a():\n    return 1\n",
            "tasks": [{
                "name": "a",
                "inputs": {},
                "assets": ["history:raw"],
                "record_assets": true,
                "retry": {"delay_ms": 1000, "max_retries": 2},
                "loss_policy": "retry_safe",
            }],
        });
        let lowered =
            lower_submission(serde_json::to_vec(&raw).unwrap(), false, Some("history")).unwrap();
        let [a] = &lowered.plan.tasks[..] else {
            panic!("one task")
        };
        assert_eq!(a.loss_policy, LossPolicy::RetrySafe);
        assert_eq!(a.retry.as_ref().map(|r| r.max_retries), Some(2));
        assert_eq!(
            lowered.plan.assets["a"].outputs,
            std::collections::BTreeMap::from([("history:raw".to_owned(), "asset_00".to_owned())])
        );
    }
}
