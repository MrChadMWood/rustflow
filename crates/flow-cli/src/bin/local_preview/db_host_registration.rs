//! DB-host lowering and guarded native registration shared by the private owners.

#[cfg(not(test))]
use super::prepared_record::PreparedOrdinary;
#[cfg(test)]
use super::{Graph, recovery::prepared_ordinary::PreparedOrdinary};
use super::{plan_invocation, wire::Plan};
#[cfg(test)]
use flow_model::native_task::TaskCommands;
use flow_model::{
    identity::blob_digest,
    native_task::{Deployment, InvocationId},
    preview_submission::PreviewSubmission,
};
#[cfg(test)]
use flow_store_postgres::owned_control::register_db_host_once;
use flow_store_postgres::{
    Error as PostgresError,
    owned_control::{
        RegistrationPins, RegistrationSelection, RetainedRegistration, StartupAllowance,
        register_retained_db_host_once,
    },
};
use rustix::time::{ClockId, clock_gettime};
use serde::Deserialize;
#[cfg(test)]
use std::io::{self, Read};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    time::{Duration, Instant},
};

#[path = "db_host_custody.rs"]
mod custody;
#[cfg(test)]
#[path = "db_host_native_owner.rs"]
mod native_owner;
#[cfg(all(not(test), feature = "operator-db-host-registration"))]
#[path = "db_host_retained_owner.rs"]
pub(crate) mod retained_owner;

const MAX_LAUNCH: usize = 128 * 1024;
#[cfg(test)]
const MAX_SCOPE: usize = 4096;
#[cfg(test)]
const FIXTURE_REQUEST_BYTES: u64 = (6 * (MAX_LAUNCH + MAX_SCOPE) + 128) as u64;

#[cfg(test)]
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FixtureRequest {
    scope: String,
    plan: String,
    cutoff_ns: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ImportPins {
    plan_sha256: String,
    socket_path: PathBuf,
    system_identifier: u64,
    database_oid: u32,
    database: String,
    role: String,
    deployment: Deployment,
    invocation: InvocationId,
    predecessors: usize,
    task_cutoff_ms: i64,
}

impl ImportPins {
    fn registration(&self) -> RegistrationPins<'_> {
        RegistrationPins {
            socket: &self.socket_path,
            system_identifier: self.system_identifier,
            database_oid: self.database_oid,
            database: &self.database,
            role: &self.role,
            deployment: &self.deployment,
            invocation: &self.invocation,
            predecessors: self.predecessors,
            task_cutoff_ms: self.task_cutoff_ms,
        }
    }

    fn plan(&self, bytes: &[u8]) -> std::result::Result<Plan, &'static str> {
        if bytes.is_empty() || bytes.len() > MAX_LAUNCH || blob_digest(bytes) != self.plan_sha256 {
            return Err("refused");
        }
        Plan::read(bytes).map_err(|_| "refused")
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RetainedImportPins {
    registration: ImportPins,
    previous_postmaster_us: i64,
    postmaster_us: i64,
    role_oid: u32,
    worker: String,
    deadlines: BTreeMap<String, i64>,
    binding: [String; 4],
}

#[cfg(test)]
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RetainedFixtureRequest {
    scope: String,
    plan: String,
    prepared: String,
    cutoff_ns: u64,
}

/// Safe application-side entry of the proposed synchronous ABI. The caller
/// owns the live debit/epoch guard; none of these data can authorize an import.
#[cfg(test)]
fn import(
    scope: &[u8],
    exact_plan: &[u8],
    cutoff_ns: u64,
) -> std::result::Result<RegistrationSelection, &'static str> {
    let until = local_cutoff(cutoff_ns)?;
    if scope.is_empty() || scope.len() > MAX_SCOPE {
        return Err("refused");
    }
    let pins: ImportPins = serde_json::from_slice(scope).map_err(|_| "refused")?;
    let plan = pins.plan(exact_plan)?;
    let graph = Graph::new(&plan).map_err(|_| "refused")?;
    let objects = graph.objects.as_ref().ok_or("refused")?;
    // The Python handoff has checked the exact live durable debit under
    // its epoch guard. The test driver is trusted to invoke this once
    // synchronously; this JSON is not an authorization format.
    register_db_host_once(
        StartupAllowance::provisioned_once(),
        pins.registration(),
        &graph.submissions(),
        objects,
        until,
    )
    .map_err(import_error)
}

fn local_cutoff(cutoff_ns: u64) -> std::result::Result<Instant, &'static str> {
    // Sample Instant first to round conservatively; do not give parsing or
    // startup a fresh timeout. Both clocks are local to the DB host.
    let instant = Instant::now();
    let mono = clock_gettime(ClockId::Monotonic);
    let now_ns = u64::try_from(mono.tv_sec)
        .ok()
        .and_then(|secs| secs.checked_mul(1_000_000_000))
        .and_then(|ns| ns.checked_add(u64::try_from(mono.tv_nsec).ok()?))
        .ok_or("refused")?;
    cutoff_ns
        .checked_sub(now_ns)
        .filter(|&ns| ns > 0)
        .and_then(|ns| instant.checked_add(Duration::from_nanos(ns)))
        .ok_or("refused")
}

#[cfg(test)]
fn import_retained(
    scope: &[u8],
    exact_plan: &[u8],
    original: &[u8],
    cutoff_ns: u64,
) -> std::result::Result<RegistrationSelection, &'static str> {
    let until = local_cutoff(cutoff_ns)?;
    if scope.is_empty() || scope.len() > MAX_SCOPE {
        return Err("refused");
    }
    let pins: RetainedImportPins = serde_json::from_slice(scope).map_err(|_| "refused")?;
    register_retained(&pins, exact_plan, original, until)
}

fn register_retained(
    pins: &RetainedImportPins,
    exact_plan: &[u8],
    original: &[u8],
    until: Instant,
) -> std::result::Result<RegistrationSelection, &'static str> {
    let plan = pins.registration.plan(exact_plan)?;
    let objects = plan.object_plan().ok_or("refused")?;
    let revision = plan.digest().map_err(|_| "refused")?;
    let contract = objects.digest();
    let tasks = plan
        .topological()
        .map_err(|_| "refused")?
        .into_iter()
        .map(|task| {
            plan_invocation::lower(task, &revision, &contract)
                .map(|invocation| (invocation, task.predecessors(), task.retry))
                .map_err(|_| "refused")
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let submissions: Vec<_> = tasks
        .iter()
        .map(|(invocation, predecessors, retry)| PreviewSubmission {
            invocation,
            predecessors,
            retry: *retry,
        })
        .collect();
    let prepared = PreparedOrdinary::decode(original).map_err(|_| "refused")?;
    let (completion, bundle) = prepared.envelope();
    if pins.binding.each_ref().map(String::as_str)
        != [
            completion.fence.deployment.namespace.as_str(),
            completion.fence.deployment.incarnation.as_str(),
            completion.fence.attempt.as_str(),
            completion.commit.as_str(),
        ]
    {
        return Err("refused");
    }
    register_retained_db_host_once(
        StartupAllowance::provisioned_once(),
        RetainedRegistration {
            target: pins.registration.registration(),
            previous_postmaster_us: pins.previous_postmaster_us,
            postmaster_us: pins.postmaster_us,
            role_oid: pins.role_oid,
            worker: &pins.worker,
            original: completion,
            bundle,
        },
        &submissions,
        &objects,
        &pins.deadlines,
        until,
    )
    .map_err(import_error)
}

fn import_error(error: PostgresError) -> &'static str {
    match error {
        PostgresError::Rejected(_) | PostgresError::UnsupportedFormat => "refused",
        _ => "unacknowledged",
    }
}

#[test]
#[ignore = "run only from the offline live-debit Unix wire fixture"]
fn import_live_fixture_start() {
    let mut bytes = Vec::new();
    io::stdin()
        .take(FIXTURE_REQUEST_BYTES + 1)
        .read_to_end(&mut bytes)
        .unwrap();
    assert!(bytes.len() as u64 <= FIXTURE_REQUEST_BYTES);
    let request: FixtureRequest = serde_json::from_slice(&bytes).unwrap();
    let reply = match import(
        request.scope.as_bytes(),
        request.plan.as_bytes(),
        request.cutoff_ns,
    ) {
        Ok(ack) => serde_json::json!({"invocation": ack.invocation, "worker": ack.worker}),
        Err(status) => serde_json::json!({"status": status}),
    };
    println!("DB_HOST_REGISTRATION {reply}");
}

#[test]
#[ignore = "run only from a trusted bounded retained-registration fixture"]
fn import_retained_fixture_start() {
    let limit = FIXTURE_REQUEST_BYTES + 6 * 4096;
    let mut bytes = Vec::new();
    io::stdin().take(limit + 1).read_to_end(&mut bytes).unwrap();
    assert!(bytes.len() as u64 <= limit);
    let request: RetainedFixtureRequest = serde_json::from_slice(&bytes).unwrap();
    let reply = match import_retained(
        request.scope.as_bytes(),
        request.plan.as_bytes(),
        request.prepared.as_bytes(),
        request.cutoff_ns,
    ) {
        Ok(ack) => serde_json::json!({"invocation": ack.invocation, "worker": ack.worker}),
        Err(status) => serde_json::json!({"status": status}),
    };
    println!("DB_HOST_REGISTRATION {reply}");
}

#[test]
#[ignore = "provision a fresh, disposable DB-host registration test database only"]
fn initialize_fixture_database() {
    let directory = std::env::var_os("RF_DB_HOST_FIXTURE_SOCKET_DIR").unwrap();
    let client = postgres::Config::new()
        .host_path(directory)
        .dbname("postgres")
        .user("postgres")
        .ssl_mode(postgres::config::SslMode::Disable)
        .connect_timeout(Duration::from_secs(3))
        .options("-c statement_timeout=3000 -c lock_timeout=2000")
        .connect(postgres::NoTls)
        .unwrap();
    let store = super::PostgresTasks::initialize_local_preview(client).unwrap();
    println!(
        "DB_HOST_REGISTRATION {}",
        serde_json::to_string(store.deployment()).unwrap()
    );
}
