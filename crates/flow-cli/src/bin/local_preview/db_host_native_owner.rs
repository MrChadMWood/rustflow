//! Private one-epoch launch-custody fixture. No importer, IPC request or reopen
//! API grants authority. The fixture's provisioner and sink are trusted code.

use super::super::{Graph, NAMESPACE, Plan};
use super::{MAX_LAUNCH, RegistrationPins, RegistrationSelection, StartupAllowance};
use flow_model::{
    identity::{blob_digest, hex, sha256_bytes},
    native_task::{Deployment, InvocationId, valid_digest, valid_key},
    preview_submission::validate_preview_plan,
};
use flow_store_postgres::{
    Error as SqlError,
    owned_control::{FixtureMode, PeerStartup, fixture_transaction},
};
use rustix::{
    fd::OwnedFd,
    fs::{self, FlockOperation, Mode, OFlags},
    io::Errno,
    net::{self, AddressFamily, SocketFlags, SocketType},
    process::geteuid,
    time::{ClockId, clock_gettime},
};
use serde_json::{Value, json};
use std::{
    fs::File,
    io::{Read, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const MAX_RECORD: usize = 4096;
const ASSIGNMENTS: &str = "assignments-0";
const FORMAT: &str = "rustflow-launch-assignments-v1";
const OWNER: &str = "native-db-host-fixture-v1";
// Disjoint starts: registration + worker readiness + 3 issuer + 3 worker.
// The remaining six are charged but not used by this fixture.
const JOINED_STARTS: u16 = 1 + 1 + 3 + 3;
const OPEN_READ: OFlags = OFlags::RDONLY
    .union(OFlags::CLOEXEC)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::NONBLOCK);

#[derive(Debug, PartialEq, Eq)]
enum Stop {
    Refused,
    Busy,
    Spent,
    Expired,
    Unconfirmed,
    LocalIo,
}
type Result<T> = std::result::Result<T, Stop>;

// Independently provisioned, not obtained from the supplied launch intent or
// any on-disk debit. Exact values are used to generate the expected v1 bytes.
struct Owner {
    root: PathBuf,
    service_instance: String,
    bounds: Bounds,
    approved: Registration,
    readiness_socket: PathBuf,
    decoder_sha256: String,
    cutoff_ns: u64,
}

struct Bounds {
    slots: u16,
    sql_starts_per_slot: u16,
    stage_bytes_per_slot: u64,
    fds_per_slot: u16,
}

#[derive(Clone, PartialEq, Eq)]
struct Registration {
    server_run: String,
    deployment: Deployment,
    slot: u16,
    system_identifier: u64,
    database_oid: u32,
    database: String,
    socket: PathBuf,
    role: String,
    plan_sha256: String,
    invocation: InvocationId,
    task_cutoff_ms: i64,
}

const WORKER_READINESS: &str = "worker-readiness-v1";

// Private fixture operand, not a grant or wire format. The owner compares
// these fields against its own pins before touching the epoch or importing
// either start. The fresh worker incarnation is joined from registration ACK.
#[derive(Clone, Copy)]
struct Downstream<'a> {
    purpose: &'a str,
    service_instance: &'a str,
    target: &'a Registration,
    socket: &'a Path,
    decoder_sha256: &'a str,
    cutoff_ns: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AckPhase {
    Registration,
    Downstream,
}

struct Handoff<'a> {
    exact_plan: &'a [u8],
    // Durable metadata, never usable to recover a launch or an ACK.
    selection: Value,
    ends: WorkerEnds,
}

struct WorkerEnds([OwnedFd; 3]);

fn pairs() -> Result<(WorkerEnds, [OwnedFd; 3])> {
    let pair = |kind| {
        net::socketpair(AddressFamily::UNIX, kind, SocketFlags::CLOEXEC, None)
            .map_err(|_| Stop::LocalIo)
    };
    let (stage, stage_peer) = pair(SocketType::SEQPACKET)?;
    let (publication, publication_peer) = pair(SocketType::SEQPACKET)?;
    let (provider, provider_peer) = pair(SocketType::DGRAM)?;
    Ok((
        WorkerEnds([stage, publication, provider]),
        [stage_peer, publication_peer, provider_peer],
    ))
}

impl Owner {
    fn run(&self) -> Value {
        json!({
            "instance": self.service_instance,
            "cluster": self.approved.system_identifier.to_string(),
            "generation": self.approved.server_run,
        })
    }

    fn policy(&self) -> Value {
        json!({"format": 1, "initial": self.run(), "epochs": 1})
    }

    fn manifest(&self) -> Value {
        let b = &self.bounds;
        json!({
            "format": FORMAT, "epoch_managed": true, "launch_owner": OWNER,
            "namespace": self.approved.deployment.namespace,
            "incarnation": self.approved.deployment.incarnation,
            "server_run": self.approved.server_run,
            "slots": b.slots, "sql_starts_per_slot": b.sql_starts_per_slot,
            "stage_bytes_per_slot": b.stage_bytes_per_slot, "fds_per_slot": b.fds_per_slot,
        })
    }

    fn gate(&self) -> Result<File> {
        let parent = self.root.parent().ok_or(Stop::Refused)?;
        if !self.root.is_absolute() || !parent.canonicalize().is_ok_and(|p| p == parent) {
            return Err(Stop::Refused);
        }
        let root = directory(fs::open(
            &self.root,
            OPEN_READ | OFlags::DIRECTORY,
            Mode::empty(),
        ))?;
        fs::flock(&root, FlockOperation::NonBlockingLockExclusive).map_err(|e| {
            if e == Errno::WOULDBLOCK {
                Stop::Busy
            } else {
                Stop::LocalIo
            }
        })?;
        self.check_epoch(&root)?;
        Ok(root)
    }

    fn check_epoch(&self, root: &File) -> Result<()> {
        exact(root, "plan", &encode(&self.manifest())?, true)?;
        exact(root, "policy", &encode(&self.policy())?, true)?;
        exact(root, "run-0", &encode(&self.run())?, true)?;
        for name in ["closed-0", "run-1"] {
            if !matches!(
                fs::statat(root, name, fs::AtFlags::SYMLINK_NOFOLLOW),
                Err(Errno::NOENT)
            ) {
                return Err(Stop::Refused);
            }
        }
        Ok(())
    }

    fn assignment_dir(&self, root: &File) -> Result<File> {
        let dir = directory(fs::openat(
            root,
            ASSIGNMENTS,
            OPEN_READ | OFlags::DIRECTORY,
            Mode::empty(),
        ))?;
        exact(&dir, "plan", &encode(&self.manifest())?, true)?;
        Ok(dir)
    }

    fn debit(&self, r: &Registration, commit: &str) -> Result<Vec<u8>> {
        // Existing Python flat registration/debit format, including the scope
        // in the debit. Only the *manifest* discriminates launch authority.
        encode(&json!({
            "commit": commit, "cutoff_ns": self.cutoff_ns,
            "registration": {
                "server_run": r.server_run, "namespace": r.deployment.namespace,
                "incarnation": r.deployment.incarnation, "slot": r.slot,
                "system_identifier": r.system_identifier, "database_oid": r.database_oid,
                "database": r.database, "socket_path": r.socket, "role": r.role,
                "plan_sha256": r.plan_sha256, "run": r.invocation.run,
                "revision": r.invocation.revision, "task": r.invocation.task,
                "predecessors": 0, "task_cutoff_ms": r.task_cutoff_ms,
            }
        }))
    }

    fn launch<'a, T>(
        &self,
        intent: &Registration,
        downstream: Downstream<'_>,
        bytes: &'a [u8],
        ends: WorkerEnds,
        // Test fault points only; no injected connector. Can discard a live
        // result before any selection or endpoint is released.
        mut after_ack: impl FnMut(AckPhase, &RegistrationSelection) -> Result<()>,
        sink: impl FnOnce(Handoff<'a>) -> T,
    ) -> Result<T> {
        let r = &self.approved;
        let b = &self.bounds;
        if intent != r
            || downstream.purpose != WORKER_READINESS
            || downstream.service_instance != self.service_instance
            || downstream.target != r
            || downstream.socket != self.readiness_socket
            || downstream.decoder_sha256 != self.decoder_sha256
            || downstream.cutoff_ns != self.cutoff_ns
            || ![
                &self.service_instance,
                &r.server_run,
                &r.deployment.namespace,
                &r.deployment.incarnation,
            ]
            .into_iter()
            .all(|s| valid_key(s))
            || !r.invocation.is_valid()
            || r.deployment.namespace != NAMESPACE
            || r.system_identifier == 0
            || r.database_oid == 0
            || ![&r.role, &r.database]
                .into_iter()
                .all(|s| s.len() <= 63 && valid_key(s))
            || !valid_socket(&r.socket)
            || !valid_socket(downstream.socket)
            || r.task_cutoff_ms <= 0
            || !(1..=1024).contains(&b.slots)
            || r.slot >= b.slots
            || b.sql_starts_per_slot != JOINED_STARTS
            || !(1..=1 << 40).contains(&b.stage_bytes_per_slot)
            || b.fds_per_slot == 0
            || !valid_digest(&self.decoder_sha256)
            || bytes.is_empty()
            || bytes.len() > MAX_LAUNCH
            || blob_digest(bytes) != r.plan_sha256
        {
            return Err(Stop::Refused);
        }
        let until = deadline(self.cutoff_ns)?;
        let plan = Plan::read(bytes).map_err(|_| Stop::Refused)?;
        let graph = Graph::new(&plan).map_err(|_| Stop::Refused)?;
        let submissions = graph.submissions();
        let objects = graph.objects.as_ref().ok_or(Stop::Refused)?;
        // Narrow producer fixture: exactly one independent task. Retained or
        // consume paths are not registered by this owner.
        let [task] = submissions.as_slice() else {
            return Err(Stop::Refused);
        };
        if task.invocation.id != r.invocation
            || !task.predecessors.is_empty()
            || task.retry.is_some()
            || !objects.is_valid()
            || !objects.outputs.contains_key(&r.invocation.task)
            || validate_preview_plan(&submissions).is_err()
        {
            return Err(Stop::Refused);
        }
        let commit = hex(&sha256_bytes(&encode(&json!([
            "rustflow-launch-commit-v1",
            r.deployment.namespace,
            r.deployment.incarnation,
            r.server_run,
            r.slot,
        ]))?));
        let slot = format!("slot-{}", r.slot);
        let debit = self.debit(r, &commit)?;
        let root = self.gate()?;
        let dir = self.assignment_dir(&root)?;
        live(self.cutoff_ns)?;
        write_once(&dir, &slot, &debit)?;
        exact(&dir, &slot, &debit, false)?;
        live(self.cutoff_ns)?;
        let ack = super::register_db_host_once(
            StartupAllowance::provisioned_once(),
            RegistrationPins {
                socket: &r.socket,
                system_identifier: r.system_identifier,
                database_oid: r.database_oid,
                database: &r.database,
                role: &r.role,
                deployment: &r.deployment,
                invocation: &r.invocation,
                predecessors: 0,
                task_cutoff_ms: r.task_cutoff_ms,
            },
            &submissions,
            objects,
            until,
        )
        .map_err(|_| Stop::Unconfirmed)?;
        if ack.invocation != r.invocation || !valid_key(&ack.worker) {
            return Err(Stop::Unconfirmed);
        }
        after_ack(AckPhase::Registration, &ack)?;
        self.check_epoch(&root)?;
        let dir = self.assignment_dir(&root)?;
        exact(&dir, &slot, &debit, false)?;
        live(self.cutoff_ns)?;

        // Only this locked owner may import the distinct readiness start after
        // the same durable debit and the live registration ACK. A registration
        // ACK alone no longer reaches the sink, and there is no alternate dial.
        let ready = worker_ready_once(
            StartupAllowance::provisioned_once(),
            downstream.socket,
            downstream.target,
            &ack,
            &task.invocation.output_contract,
            until,
        )?;
        if ready != ack {
            return Err(Stop::Unconfirmed);
        }
        after_ack(AckPhase::Downstream, &ready)?;
        self.check_epoch(&root)?;
        let dir = self.assignment_dir(&root)?;
        exact(&dir, &slot, &debit, false)?;
        let selection = json!({
            "plan_sha256": r.plan_sha256, "decoder_sha256": self.decoder_sha256,
            "invocation": ack.invocation, "worker": ack.worker,
            "deployment": r.deployment, "commit": commit, "cutoff_ns": self.cutoff_ns,
            "startup_budget": {"renewal": 1, "claim": 1, "discovery": 0, "replay": 0, "acceptance": 1},
            "stage_bytes": b.stage_bytes_per_slot, "fds": b.fds_per_slot,
        });
        let name = format!("{slot}-selection");
        let selected = encode(&selection)?;
        live(self.cutoff_ns)?;
        write_once(&dir, &name, &selected)?;
        exact(&dir, &name, &selected, false)?;
        live(self.cutoff_ns)?;
        // Same locked owner moves the ends directly; no token, serialized
        // worker grant, background callback, or independent release path.
        Ok(sink(Handoff {
            exact_plan: bytes,
            selection,
            ends,
        }))
    }
}

fn worker_ready_once(
    mut start: StartupAllowance,
    socket: &Path,
    target: &Registration,
    registration: &RegistrationSelection,
    output_contract: &str,
    until: Instant,
) -> Result<RegistrationSelection> {
    let mut config = tokio_postgres::Config::new();
    config
        .user(&target.role)
        .dbname(&target.database)
        .ssl_mode(tokio_postgres::config::SslMode::Disable);
    let ack = fixture_transaction(
        PeerStartup::guarded(socket, &config, &mut start).into(),
        FixtureMode::Discover,
        until,
        "SET LOCAL search_path TO pg_catalog",
        |tx| -> std::result::Result<_, SqlError> {
            let id = &target.invocation;
            // Use the existing fixture role's reads. This observes the exact
            // registered worker and ready invocation before admitting the
            // handoff; it does not attach a reusable owner or claim the task.
            let row = tx.query_one(
                "SELECT i.run, i.revision, i.task, w.incarnation
                 FROM pg_catalog.pg_control_system() c
                 JOIN pg_catalog.pg_database p ON p.datname = current_database()
                 CROSS JOIN flow_native_v1.deployment d
                 JOIN flow_native_v1.worker w ON w.deployment = d.incarnation
                 JOIN flow_native_v1.invocation i ON i.task = w.logical_id
                 JOIN flow_native_v1.preview_object_plan op ON op.revision = i.revision
                 WHERE c.system_identifier::text = $1 AND p.oid = $2 AND p.datname::text = $3
                   AND SESSION_USER::text = $4 AND CURRENT_USER::text = $4
                   AND extract(epoch FROM pg_postmaster_start_time())::text = $5
                   AND d.singleton AND d.active AND d.namespace = $6 AND d.incarnation = $7
                   AND i.run = $8 AND i.revision = $9 AND i.task = $10
                   AND i.deadline_at_ms = $11 AND i.deadline_at_ms > extract(epoch FROM clock_timestamp()) * 1000
                   AND i.state = 'ready' AND i.epoch = 0 AND w.incarnation = $12
                   AND op.singleton AND op.digest = $13 AND i.output_contract = $13",
                &[
                    &target.system_identifier.to_string(), &target.database_oid, &target.database,
                    &target.role, &target.server_run, &target.deployment.namespace,
                    &target.deployment.incarnation, &id.run, &id.revision, &id.task,
                    &target.task_cutoff_ms, &registration.worker, &output_contract,
                ],
            )?;
            Ok(RegistrationSelection {
                invocation: InvocationId {
                    run: row.try_get(0)?,
                    revision: row.try_get(1)?,
                    task: row.try_get(2)?,
                },
                worker: row.try_get(3)?,
            })
        },
    )
    .map_err(|_| Stop::Unconfirmed)?;
    if !start.is_spent() {
        return Err(Stop::Unconfirmed);
    }
    Ok(ack)
}

fn valid_socket(path: &Path) -> bool {
    let Some(s) = path.to_str() else { return false };
    let Some((dir, name)) = s.rsplit_once('/') else {
        return false;
    };
    s.starts_with('/')
        && s.len() <= 107
        && s.bytes().all(|b| (b'!'..=b'~').contains(&b))
        && dir
            .strip_prefix('/')
            .unwrap_or(dir)
            .split('/')
            .all(|p| !matches!(p, "" | "." | ".."))
        && name.strip_prefix(".s.PGSQL.").is_some_and(|port| {
            !port.starts_with('0')
                && port.bytes().all(|b| b.is_ascii_digit())
                && port.parse::<u16>().is_ok()
        })
}

fn now_ns() -> u64 {
    let clock = clock_gettime(ClockId::Monotonic);
    u64::try_from(clock.tv_sec).unwrap() * 1_000_000_000 + u64::try_from(clock.tv_nsec).unwrap()
}

fn live(cutoff_ns: u64) -> Result<()> {
    if now_ns() >= cutoff_ns {
        Err(Stop::Expired)
    } else {
        Ok(())
    }
}

fn deadline(cutoff_ns: u64) -> Result<Instant> {
    let start = Instant::now();
    cutoff_ns
        .checked_sub(now_ns())
        .filter(|&n| n != 0)
        .and_then(|n| start.checked_add(Duration::from_nanos(n)))
        .ok_or(Stop::Expired)
}

fn directory(fd: rustix::io::Result<OwnedFd>) -> Result<File> {
    let dir = File::from(fd.map_err(|_| Stop::Refused)?);
    let info = dir.metadata().map_err(|_| Stop::LocalIo)?;
    if info.uid() != geteuid().as_raw() || info.mode() & 0o7777 != 0o700 {
        return Err(Stop::Refused);
    }
    Ok(dir)
}

fn encode(value: &Value) -> Result<Vec<u8>> {
    let mut value = value.clone();
    value.sort_all_objects(); // canonical even under serde_json preserve_order
    let bytes = serde_json::to_vec(&value).map_err(|_| Stop::Refused)?;
    if bytes.len() > MAX_RECORD || !bytes.is_ascii() {
        return Err(Stop::Refused);
    }
    Ok(bytes)
}

fn exact(dir: &File, name: &str, expected: &[u8], durable: bool) -> Result<()> {
    let f = File::from(fs::openat(dir, name, OPEN_READ, Mode::empty()).map_err(|_| Stop::Refused)?);
    let meta = f.metadata().map_err(|_| Stop::LocalIo)?;
    if !meta.is_file()
        || meta.nlink() != 1
        || meta.uid() != geteuid().as_raw()
        || meta.mode() & 0o7777 != 0o400
        || meta.len() != expected.len() as u64
    {
        return Err(Stop::Refused);
    }
    let mut bytes = Vec::new();
    (&f).take(MAX_RECORD as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| Stop::LocalIo)?;
    if bytes != expected {
        return Err(Stop::Refused);
    }
    if durable {
        f.sync_all()
            .and_then(|()| dir.sync_all())
            .map_err(|_| Stop::LocalIo)?;
    }
    Ok(())
}

fn write_once(dir: &File, name: &str, bytes: &[u8]) -> Result<()> {
    let mut f = File::from(
        fs::openat(
            dir,
            name,
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::RUSR,
        )
        .map_err(|e| {
            if e == Errno::EXIST {
                Stop::Spent
            } else {
                Stop::LocalIo
            }
        })?,
    );
    // No unlink or reopen on short write, interrupted fsync or owner loss.
    if f.write(bytes).map_err(|_| Stop::LocalIo)? != bytes.len() {
        return Err(Stop::LocalIo);
    }
    f.sync_all().map_err(|_| Stop::LocalIo)?;
    drop(f);
    dir.sync_all().map_err(|_| Stop::LocalIo)
}

#[path = "db_host_native_owner_fixture.rs"]
mod fixture;
