//! Private, one-turn entry for an independently provisioned observation role.
use super::sealed_s3::ProviderSource;
use crate::provider_read::{ProviderReadEndpoint, ProviderReadRoles};
use flow_model::{Error, Limits, identity, json, observation, profile};
use flow_store::Store;
use rustix::{
    fd::AsFd,
    net::{self, AddressFamily, RecvAncillaryBuffer, RecvFlags, ReturnFlags, SocketType, sockopt},
    process::{geteuid, getppid},
    time::{ClockId, clock_gettime},
};
use serde_json::{Value, json as object};
use std::{
    io::{self, IoSliceMut, Write},
    path::Path,
    time::{Duration, Instant},
};

const REFUSED: Error = Error("OBSERVATION_OPERATOR_REFUSED");
const MAX_WAIT: Duration = Duration::from_secs(30);
const LIMITS: Limits = Limits {
    bytes: 64 * 1024,
    depth: 4,
    nodes: 64,
    integer_digits: 20,
};

/// The operator queues a single packet before exec, under a different UID in
/// the same UID/PID namespaces. No task is launched or accepts this format.
pub fn run() -> Result<(), Error> {
    let stdin = io::stdin();
    let caller = geteuid().as_raw();
    let peer = sockopt::socket_peercred(&stdin).map_err(|_| REFUSED)?;
    if caller == 0
        || peer.uid.as_raw() == caller
        || getppid().map(|pid| pid.as_raw_pid()) != Some(peer.pid.as_raw_pid())
        || sockopt::socket_domain(&stdin) != Ok(AddressFamily::UNIX)
        || sockopt::socket_type(&stdin) != Ok(SocketType::SEQPACKET)
    {
        return Err(REFUSED);
    }
    let frame = read_queued(&stdin)?;
    let operator = u64::from(peer.uid.as_raw());
    if ["provider_uid", "task_uid"]
        .iter()
        .any(|role| frame[*role].as_u64() == Some(operator))
    {
        return Err(REFUSED);
    }
    let result = apply(&frame, caller, ProviderReadEndpoint::new)?;
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "{result}").map_err(|_| REFUSED)?;
    stdout.flush().map_err(|_| REFUSED)
}

pub(crate) fn read_queued(socket: &impl AsFd) -> Result<Value, Error> {
    let mut raw = vec![0; LIMITS.bytes];
    let msg = net::recvmsg(
        socket,
        &mut [IoSliceMut::new(&mut raw)],
        &mut RecvAncillaryBuffer::default(),
        RecvFlags::DONTWAIT | RecvFlags::CMSG_CLOEXEC,
    )
    .map_err(|_| REFUSED)?;
    if msg
        .flags
        .intersects(ReturnFlags::TRUNC | ReturnFlags::CTRUNC)
    {
        return Err(REFUSED);
    }
    json::parse(raw.get(..msg.bytes).ok_or(REFUSED)?, LIMITS)
}

pub(crate) fn apply(
    frame: &Value,
    caller: u32,
    endpoint: impl FnOnce(&Path, ProviderReadRoles, &str, &str) -> Result<ProviderReadEndpoint, Error>,
) -> Result<Value, Error> {
    observation::fields(
        frame,
        &[
            "version",
            "workspace_path",
            "workspace_id",
            "profile",
            "catalog_intent",
            "source_intent",
            "turn_intent",
            "provider_path",
            "bucket",
            "provider_uid",
            "task_uid",
            "cutoff_ns",
        ],
    )?;
    if frame["version"] != 1 {
        return Err(REFUSED);
    }
    let path = |key| {
        let path = Path::new(frame[key].as_str().ok_or(REFUSED)?);
        if path.is_absolute() {
            Ok(path)
        } else {
            Err(REFUSED)
        }
    };
    let command = |key| {
        let id = frame[key].as_str().ok_or(REFUSED)?;
        if identity::is_event_id("command", id) {
            Ok(id)
        } else {
            Err(REFUSED)
        }
    };
    let roles = ProviderReadRoles {
        provider_uid: u32::try_from(frame["provider_uid"].as_u64().ok_or(REFUSED)?)
            .map_err(|_| REFUSED)?,
        caller_uid: caller,
        task_uid: u32::try_from(frame["task_uid"].as_u64().ok_or(REFUSED)?).map_err(|_| REFUSED)?,
    };
    let workspace = observation::text(&frame["workspace_id"])?;
    if !identity::is_event_id("workspace", workspace) {
        return Err(REFUSED);
    }
    let deadline = deadline(observation::count(&frame["cutoff_ns"])?)?;
    let profile = profile::parse(frame["profile"].as_str().ok_or(REFUSED)?.as_bytes(), true)?;
    let endpoint = endpoint(
        path("provider_path")?,
        roles,
        workspace,
        observation::text(&frame["bucket"])?,
    )?;
    let source = ProviderSource {
        catalog_intent: command("catalog_intent")?,
        source_intent: command("source_intent")?,
        endpoint: &endpoint,
    };
    let intent = command("turn_intent")?;
    let mut store = Store::open(path("workspace_path")?, &profile)?;
    let result = source.step(&mut store, intent, deadline)?;
    Ok(
        object!({"receipt":result["turn"]["receipt"],"source_access":result["source_access"],"native_authority":false}),
    )
}

fn deadline(cutoff_ns: u64) -> Result<Instant, Error> {
    let anchor = Instant::now();
    let now = clock_gettime(ClockId::Monotonic);
    let now_ns = u64::try_from(now.tv_sec)
        .ok()
        .and_then(|s| s.checked_mul(1_000_000_000))
        .and_then(|s| s.checked_add(now.tv_nsec as u64))
        .ok_or(REFUSED)?;
    let remaining = Duration::from_nanos(cutoff_ns.checked_sub(now_ns).ok_or(REFUSED)?);
    if remaining.is_zero() || remaining > MAX_WAIT {
        return Err(REFUSED);
    }
    anchor.checked_add(remaining).ok_or(REFUSED)
}
