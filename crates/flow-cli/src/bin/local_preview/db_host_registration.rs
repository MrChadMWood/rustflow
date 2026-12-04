//! Test-only importer for the live DB-host assignment callback. No installed
//! entry, persisted grant, or general registration command.

use super::*;
use flow_store_postgres::{
    Error as PostgresError,
    owned_control::{
        RegistrationPins, RegistrationSelection, StartupAllowance, register_db_host_once,
    },
};
use rustix::time::{ClockId, clock_gettime};
use serde::Deserialize;

#[path = "db_host_native_owner.rs"]
mod native_owner;

const MAX_LAUNCH: usize = 128 * 1024;
const MAX_SCOPE: usize = 4096;
const FIXTURE_REQUEST_BYTES: u64 = (6 * (MAX_LAUNCH + MAX_SCOPE) + 128) as u64;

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

/// Safe application-side entry of the proposed synchronous ABI. The caller
/// owns the live debit/epoch guard; none of these data can authorize an import.
fn import(
    scope: &[u8],
    exact_plan: &[u8],
    cutoff_ns: u64,
) -> std::result::Result<RegistrationSelection, &'static str> {
    // Sample Instant first to round conservatively; do not give parsing or
    // startup a fresh timeout. Both clocks are local to the DB host.
    let instant = Instant::now();
    let mono = clock_gettime(ClockId::Monotonic);
    let now_ns = u64::try_from(mono.tv_sec)
        .ok()
        .and_then(|secs| secs.checked_mul(1_000_000_000))
        .and_then(|ns| ns.checked_add(u64::try_from(mono.tv_nsec).ok()?))
        .ok_or("refused")?;
    let until = cutoff_ns
        .checked_sub(now_ns)
        .filter(|&ns| ns > 0)
        .and_then(|ns| instant.checked_add(Duration::from_nanos(ns)))
        .ok_or("refused")?;
    if scope.is_empty()
        || scope.len() > MAX_SCOPE
        || exact_plan.is_empty()
        || exact_plan.len() > MAX_LAUNCH
    {
        return Err("refused");
    }
    let pins: ImportPins = serde_json::from_slice(scope).map_err(|_| "refused")?;
    if blob_digest(exact_plan) != pins.plan_sha256 {
        return Err("refused");
    }
    let plan = Plan::read(exact_plan).map_err(|_| "refused")?;
    let graph = Graph::new(&plan).map_err(|_| "refused")?;
    let objects = graph.objects.as_ref().ok_or("refused")?;
    // The Python handoff has checked the exact live durable debit under
    // its epoch guard. The test driver is trusted to invoke this once
    // synchronously; this JSON is not an authorization format.
    register_db_host_once(
        StartupAllowance::provisioned_once(),
        RegistrationPins {
            socket: &pins.socket_path,
            system_identifier: pins.system_identifier,
            database_oid: pins.database_oid,
            database: &pins.database,
            role: &pins.role,
            deployment: &pins.deployment,
            invocation: &pins.invocation,
            predecessors: pins.predecessors,
            task_cutoff_ms: pins.task_cutoff_ms,
        },
        &graph.submissions(),
        objects,
        until,
    )
    .map_err(|error| match error {
        PostgresError::Rejected(_) | PostgresError::UnsupportedFormat => "refused",
        _ => "unacknowledged",
    })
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
    let store = PostgresTasks::initialize_local_preview(client).unwrap();
    println!(
        "DB_HOST_REGISTRATION {}",
        serde_json::to_string(store.deployment()).unwrap()
    );
}
