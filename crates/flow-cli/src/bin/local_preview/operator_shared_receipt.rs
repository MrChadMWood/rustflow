//! One metadata-only read of an independently assigned original operation.

use super::{object_reference, recovery::prepared_ordinary::inventory};
use flow_model::{
    identity::blob_digest,
    native_task::{Deployment, InvocationId, valid_key},
};
use flow_store_postgres::owned_control::{
    Acceptance, FixtureEndpoint, ProvisionedTls, StartupAllowance,
};
use rustix::{
    fs::{FileType, OFlags, fcntl_getfl, fstat},
    process::geteuid,
    time::{ClockId, clock_gettime},
};
use serde::Deserialize;
use std::{
    io::{self, Read, Write},
    net::SocketAddr,
    time::{Duration, Instant},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Login {
    role: String,
    password: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Assignment {
    deployment: Deployment,
    invocation: InvocationId,
    attempt: String,
    commit: String,
    cutoff_ns: u64,
    address: SocketAddr,
    server_name: String,
    database: String,
    ca_der: Vec<u8>,
    discovery: Login,
    replay: Login,
}

impl Assignment {
    fn endpoint<'a>(&'a self, login: &'a Login) -> ProvisionedTls<'a> {
        ProvisionedTls {
            address: self.address,
            server_name: &self.server_name,
            ca_der: &self.ca_der,
            database: &self.database,
            role: &login.role,
            password: login.password.as_bytes(),
        }
    }
}

const MAX_ASSIGNMENT: u64 = 80 * 1024;

fn read_assignment() -> Result<Assignment, ()> {
    let stdin = io::stdin();
    let info = fstat(&stdin).map_err(|_| ())?;
    let flags = fcntl_getfl(&stdin).map_err(|_| ())?;
    let uid = geteuid().as_raw();
    // The deployment launcher gives the dedicated caller one read-only
    // descriptor, after unlinking the private configuration. No path lookup,
    // ambient credentials, or supplied socket can authorize this read.
    if uid == 0
        || info.st_uid != uid
        || info.st_mode & 0o7777 != 0o400
        || info.st_nlink != 0
        || FileType::from_raw_mode(info.st_mode) != FileType::RegularFile
        || flags & OFlags::ACCMODE != OFlags::RDONLY
        || !(1..=MAX_ASSIGNMENT as i64).contains(&info.st_size)
    {
        return Err(());
    }
    let mut bytes = Vec::new();
    stdin
        .lock()
        .take(MAX_ASSIGNMENT + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| ())?;
    if bytes.len() as u64 > MAX_ASSIGNMENT {
        return Err(());
    }
    serde_json::from_slice(&bytes).map_err(|_| ())
}

pub(crate) fn run() -> Result<(), ()> {
    let a = read_assignment()?;
    if !a.invocation.is_valid()
        || ![
            &a.deployment.namespace,
            &a.deployment.incarnation,
            &a.attempt,
            &a.commit,
        ]
        .into_iter()
        .all(|pin| valid_key(pin))
        || a.discovery.role == a.replay.role
    {
        return Err(());
    }
    let started = Instant::now();
    let now = clock_gettime(ClockId::Monotonic);
    let now_ns = u64::try_from(now.tv_sec)
        .map_err(|_| ())?
        .checked_mul(1_000_000_000)
        .ok_or(())?
        .checked_add(u64::try_from(now.tv_nsec).map_err(|_| ())?)
        .ok_or(())?;
    let remaining = a
        .cutoff_ns
        .checked_sub(now_ns)
        .filter(|ns| *ns > 0)
        .ok_or(())?;
    let until = started + Duration::from_nanos(remaining).min(Duration::from_secs(5));

    // The trusted launcher reserves these disjoint starts before executing
    // this command. There is no reconnect, publication, or task authority.
    let mut discovery = StartupAllowance::provisioned_once();
    let prepared = inventory::reopen(
        FixtureEndpoint::Tls(&a.endpoint(&a.discovery), &mut discovery),
        &a.deployment,
        &a.commit,
        until,
    )
    .map_err(|_| ())?
    .ok_or(())?;
    let (completion, bundle) = prepared.envelope();
    if completion.fence.attempt != a.attempt || completion.fence.invocation != a.invocation {
        return Err(());
    }
    let mut replay = StartupAllowance::provisioned_once();
    let mut owner = Acceptance::attach_tls(
        &a.endpoint(&a.replay),
        &mut replay,
        a.deployment.clone(),
        until,
    )
    .map_err(|_| ())?;
    let receipt = prepared
        .replay(&mut owner, until)
        .map_err(|_| ())?
        .ok_or(())?;
    if &receipt.completion != completion || Instant::now() >= until {
        return Err(());
    }
    let artifact = object_reference(bundle).map_err(|_| ())?;
    let output = serde_json::to_vec(&serde_json::json!({
        "receipt": receipt,
        "artifact": artifact.to_value(),
        "bundle_sha256": blob_digest(bundle.canonical_bytes()),
    }))
    .map_err(|_| ())?;
    let mut stdout = io::stdout().lock();
    stdout.write_all(&output).map_err(|_| ())?;
    stdout.write_all(b"\n").map_err(|_| ())
}
