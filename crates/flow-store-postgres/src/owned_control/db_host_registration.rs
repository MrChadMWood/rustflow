//! Private fresh-plan provisioning, not a worker admission or installed route.

use super::*;
use flow_model::{ordinary_object::ObjectPlan, preview_submission::PreviewSubmission};
use std::collections::BTreeMap;

pub struct RegistrationPins<'a> {
    pub socket: &'a Path,
    pub system_identifier: u64,
    pub database_oid: u32,
    pub database: &'a str,
    pub role: &'a str,
    pub deployment: &'a Deployment,
    pub invocation: &'a InvocationId,
    pub predecessors: usize,
    pub task_cutoff_ms: i64,
}

#[derive(Debug, PartialEq, Eq)]
pub struct RegistrationSelection {
    pub invocation: InvocationId,
    pub worker: String,
}

/// Only the trusted DB-host callback may import an already debited allowance.
/// Its live epoch/debit guard covers this entire synchronous call. `tasks` and
/// `objects` must be lowered from the checked exact launch bytes by that caller.
/// This is fresh installation only, not registration against a retained plan.
/// No error, including an unacknowledged commit, authorizes a repeat or refund.
pub fn register_db_host_once(
    mut allowance: StartupAllowance,
    pins: RegistrationPins<'_>,
    tasks: &[PreviewSubmission<'_>],
    objects: &ObjectPlan,
    until: Instant,
) -> Result<RegistrationSelection, Error> {
    if allowance.is_spent() {
        return Err(Error::StartupExhausted);
    }
    if Instant::now() >= until {
        return Err(Error::ControlUnacknowledged);
    }
    validate(
        valid_socket(pins.socket)
            && pins.system_identifier != 0
            && pins.database_oid != 0
            && identifier(pins.database)
            && identifier(pins.role)
            && valid_deployment(pins.deployment)
            && pins.invocation.is_valid()
            && pins.task_cutoff_ms > 0
            && pins.predecessors <= 1
            && tasks.iter().any(|task| {
                &task.invocation.id == pins.invocation
                    && task.predecessors.len() == pins.predecessors
            }),
    )?;
    let deadlines = BTreeMap::from([(pins.invocation.task.clone(), pins.task_cutoff_ms)]);
    let plan =
        ordinary_object::NewSharedPlan::validate(pins.deployment, tasks, objects, &deadlines)?;
    let mut config = Config::new();
    config
        .user(pins.role)
        .dbname(pins.database)
        .ssl_mode(SslMode::Disable);
    let mut session = Session::connect_peer(
        PeerStartup::guarded(pins.socket, &config, &mut allowance),
        until,
    )?;
    session.transaction(
        until,
        "START TRANSACTION ISOLATION LEVEL READ COMMITTED",
        WRITE_SETTINGS,
        |tx| {
            verify_identity(tx, &pins)?;
            lock_active_deployment(tx, pins.deployment)?;
            verify_attach_format(tx)?;
            plan.install(tx)?;
            let worker = register_worker_in(tx, pins.deployment, &pins.invocation.task)?;
            if !valid_key(&worker) {
                return Err(Error::Invariant);
            }
            Ok(RegistrationSelection {
                invocation: pins.invocation.clone(),
                worker,
            })
        },
    )
}

fn identifier(value: &str) -> bool {
    // Don't let PostgreSQL truncate or normalize the expected identity.
    value.len() <= 63 && valid_key(value)
}

fn valid_socket(path: &Path) -> bool {
    let Some(s) = path.to_str() else { return false };
    let Some((directory, name)) = s.rsplit_once('/') else {
        return false;
    };
    let Some(port) = name.strip_prefix(".s.PGSQL.") else {
        return false;
    };
    s.starts_with('/')
        && s.len() <= 107
        && s.bytes().all(|b| (b'!'..=b'~').contains(&b))
        && (directory.is_empty()
            || directory[1..]
                .split('/')
                .all(|p| !matches!(p, "" | "." | "..")))
        && port
            .as_bytes()
            .first()
            .is_some_and(|b| matches!(b, b'1'..=b'9'))
        && port.bytes().all(|b| b.is_ascii_digit())
        && port.parse::<u16>().is_ok()
}

fn verify_identity(tx: &mut impl TransactionSql, pins: &RegistrationPins<'_>) -> Result<(), Error> {
    // Check the actual session identity before native writes. Unix endpoint
    // ownership and peer authentication remain operator provisioning duties.
    let row = tx.query_one(
        "SELECT c.system_identifier::text, d.oid, d.datname::text,
                SESSION_USER::text, CURRENT_USER::text
         FROM pg_catalog.pg_control_system() c CROSS JOIN pg_catalog.pg_database d
         WHERE d.datname = pg_catalog.current_database()",
        &[],
    )?;
    if row.try_get::<_, &str>(0)? != pins.system_identifier.to_string()
        || row.try_get::<_, u32>(1)? != pins.database_oid
        || row.try_get::<_, &str>(2)? != pins.database
        || row.try_get::<_, &str>(3)? != pins.role
        || row.try_get::<_, &str>(4)? != pins.role
    {
        return Err(Rejection::Inactive.into());
    }
    Ok(())
}
