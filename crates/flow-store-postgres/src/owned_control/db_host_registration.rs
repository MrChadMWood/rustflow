//! Private DB-host provisioning; registration does not admit an attempt.

use super::*;
use flow_model::{
    ordinary_object::ObjectPlan, preview_submission::PreviewSubmission, result_bundle::ResultBundle,
};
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

/// Independently pinned DB-host inputs. The application service generation is
/// checked by the caller's live debit gate; the database verifies the actual
/// postmaster start in the same transaction as registration.
pub struct RetainedRegistration<'a> {
    pub target: RegistrationPins<'a>,
    pub previous_postmaster_us: i64,
    pub postmaster_us: i64,
    pub role_oid: u32,
    pub worker: &'a str,
    pub original: &'a Completion,
    pub bundle: &'a ResultBundle,
}

/// Only the trusted DB-host callback may import an already debited allowance.
/// Its live epoch/debit guard covers this entire synchronous call. `tasks` and
/// `objects` must be lowered from the checked exact launch bytes by that caller.
/// This is fresh installation only, not registration against a retained plan.
/// No error, including an unacknowledged commit, authorizes a repeat or refund.
#[cfg(feature = "unix-control-test")]
pub fn register_db_host_once(
    mut allowance: StartupAllowance,
    pins: RegistrationPins<'_>,
    tasks: &[PreviewSubmission<'_>],
    objects: &ObjectPlan,
    until: Instant,
) -> Result<RegistrationSelection, Error> {
    check_start(&allowance, &pins, until)?;
    validate(
        pins.predecessors <= 1
            && tasks.iter().any(|task| {
                &task.invocation.id == pins.invocation
                    && task.predecessors.len() == pins.predecessors
            }),
    )?;
    let deadlines = BTreeMap::from([(pins.invocation.task.clone(), pins.task_cutoff_ms)]);
    let plan =
        ordinary_object::ObjectPlanPins::validate(pins.deployment, tasks, objects, &deadlines)?;
    let mut session = connect(&pins, &mut allowance, until)?;
    session.transaction(
        until,
        "START TRANSACTION ISOLATION LEVEL READ COMMITTED",
        WRITE_SETTINGS,
        |tx| {
            verify_target(tx, &pins, None)?;
            plan.install(tx)?;
            select_worker(tx, &pins, &pins.invocation.task)
        },
    )
}

/// One trusted DB-host start for an unclaimed consumer of an already accepted
/// shared result. The caller holds its epoch/debit guard and supplies the
/// original prepared envelope from independent publisher custody.
pub fn register_retained_db_host_once(
    mut allowance: StartupAllowance,
    replacement: RetainedRegistration<'_>,
    tasks: &[PreviewSubmission<'_>],
    objects: &ObjectPlan,
    deadlines: &BTreeMap<String, i64>,
    until: Instant,
) -> Result<RegistrationSelection, Error> {
    let RetainedRegistration {
        target,
        previous_postmaster_us,
        postmaster_us,
        role_oid,
        worker,
        original,
        bundle,
    } = replacement;
    check_start(&allowance, &target, until)?;
    let plan =
        ordinary_object::ObjectPlanPins::validate(target.deployment, tasks, objects, deadlines)?;
    let selected = tasks
        .iter()
        .find(|task| &task.invocation.id == target.invocation)
        .ok_or(Rejection::Invalid)?;
    let id = &original.fence.invocation;
    validate(
        0 < previous_postmaster_us
            && previous_postmaster_us < postmaster_us
            && role_oid != 0
            && valid_key(worker)
            && target.predecessors == 1
            && deadlines
                .get(&selected.invocation.id.task)
                .is_none_or(|cutoff| target.task_cutoff_ms <= *cutoff)
            && objects.outputs.contains_key(&selected.invocation.id.task)
            && &original.fence.deployment == target.deployment
            && id.run == target.invocation.run
            && id.revision == target.invocation.revision
            && selected.predecessors == [id.task.as_str()]
            && objects.outputs.contains_key(&id.task),
    )?;
    let exact = bundle::S3Return::new(target.deployment, original, bundle)?;
    let mut session = connect(&target, &mut allowance, until)?;
    session.transaction(
        until,
        "START TRANSACTION ISOLATION LEVEL READ COMMITTED",
        WRITE_SETTINGS,
        |tx| {
            verify_target(tx, &target, Some((postmaster_us, role_oid)))?;
            local_preview::require_preview(tx, target.deployment)?;
            if placement::lock_head(tx, false)?.is_some() || local_preview::has_link(tx)? {
                return Err(Rejection::Conflict.into());
            }
            plan.verify_retained(tx)?;

            // The DB-host owner reserves this logical slot for this route.
            // Serialize competing imports of that slot without worker UPDATE
            // privileges or a lock on unrelated worker registrations.
            lock_new_worker_slot(tx, worker, target.deployment)?;
            let consumer = lock_invocation(tx, target.invocation)?.ok_or(Rejection::Conflict)?;
            if consumer.epoch != 0 || consumer.state != "ready" {
                return Err(Rejection::Stale.into());
            }
            let evidence = predecessors::successful(tx, target.invocation, selected.predecessors)?
                .ok_or(Rejection::Conflict)?;
            let [evidence] = evidence.as_slice() else {
                return Err(Error::Invariant);
            };
            if evidence.commit != original.commit || evidence.outcome != original.outcome {
                return Err(Rejection::Conflict.into());
            }
            exact.replay(tx, target.deployment)?;
            let selection = select_worker(tx, &target, worker)?;
            if clock_ms(tx)? >= target.task_cutoff_ms {
                return Err(Rejection::Stale.into());
            }
            Ok(selection)
        },
    )
}

fn lock_new_worker_slot(
    tx: &mut impl TransactionSql,
    worker: &str,
    deployment: &Deployment,
) -> Result<(), Error> {
    tx.query_one(
        "SELECT pg_catalog.pg_advisory_xact_lock(
            pg_catalog.hashtextextended($1 || ':' || $2, 719033))",
        &[&deployment.incarnation, &worker],
    )?;
    let row = tx.query_opt(
        "SELECT 1 FROM flow_native_v1.worker WHERE deployment = $1 AND logical_id = $2 LIMIT 1",
        &[&deployment.incarnation, &worker],
    )?;
    if row.is_some() {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

fn check_start(
    allowance: &StartupAllowance,
    pins: &RegistrationPins<'_>,
    until: Instant,
) -> Result<(), Error> {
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
            && pins.task_cutoff_ms > 0,
    )
}

fn connect(
    pins: &RegistrationPins<'_>,
    allowance: &mut StartupAllowance,
    until: Instant,
) -> Result<Session, Error> {
    let mut config = Config::new();
    config
        .user(pins.role)
        .dbname(pins.database)
        .ssl_mode(SslMode::Disable);
    Session::connect_peer(PeerStartup::guarded(pins.socket, &config, allowance), until)
}

fn select_worker(
    tx: &mut impl TransactionSql,
    pins: &RegistrationPins<'_>,
    logical_worker: &str,
) -> Result<RegistrationSelection, Error> {
    let worker = register_worker_in(
        tx,
        pins.deployment,
        logical_worker,
        None,
        &flow_model::native_lifecycle::WorkerHost::detect(),
    )?;
    if !valid_key(&worker) {
        return Err(Error::Invariant);
    }
    Ok(RegistrationSelection {
        invocation: pins.invocation.clone(),
        worker,
    })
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

fn verify_target(
    tx: &mut impl TransactionSql,
    pins: &RegistrationPins<'_>,
    retained_identity: Option<(i64, u32)>,
) -> Result<(), Error> {
    // Check the actual session identity before native writes. Unix endpoint
    // ownership and peer authentication remain operator provisioning duties.
    let row = tx.query_one(
        "SELECT c.system_identifier::text, d.oid, d.datname::text,
                 SESSION_USER::text, CURRENT_USER::text,
                 (extract(epoch FROM pg_catalog.pg_postmaster_start_time()) * 1000000)::bigint,
                 (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = SESSION_USER)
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
    if let Some(expected) = retained_identity
        && expected != (row.try_get(5)?, row.try_get(6)?)
    {
        return Err(Rejection::Inactive.into());
    }
    lock_active_deployment(tx, pins.deployment)?;
    verify_attach_format(tx)
}
