use super::{
    DELIVERY_WON, HELD_RESOLUTION, HELD_RESOLUTION_RECORDED, IO_TIMEOUT, MAX_REQUEST, RECONCILE,
    RELEASE_REFUSED, RELEASED, SEAL, SEAL_REFUSED, SEAL_REFUSED_GATE_AUTHORIZED, SEALED, STOP,
    Selection, remaining,
    replacement::{
        ELIGIBILITY, ELIGIBLE, MAX_REPLACEMENT_REQUEST, REPEAT, REPEAT_RECORDED, ReplacementFrame,
    },
    write_until,
};
use crate::operator_recovery::{
    unix_eligibility::EligibilitySelection, unix_held_resolution::HeldResolutionSelection,
    unix_repeat::RepeatSelection,
};
use flow_model::{
    Error,
    native_task::{Deployment, InvocationId},
    protected_admission::StableKey,
};
use rustix::net::{
    AddressFamily, SocketAddrUnix, SocketFlags, SocketType, connect, socket_with, sockopt,
};
use std::{
    fs,
    io::{self, Read},
    net::Shutdown,
    os::unix::{
        fs::{FileTypeExt, MetadataExt},
        net::UnixStream,
    },
    path::{Component, Path, PathBuf},
    time::{Duration, Instant},
};

const INVALID: Error = Error("INVALID_ARGUMENTS");
const ENDPOINT: Error = Error("RECOVERY_ENDPOINT_UNAVAILABLE");
const UNKNOWN: Error = Error("RECONCILIATION_UNKNOWN_CHECK_HISTORY");
const REPLY_TIMEOUT: Duration = Duration::from_secs(20);

/// An exact hold identity, not authorization or destination proof.
#[derive(Clone, PartialEq, Eq)]
pub struct InboxHoldSelector {
    pub deployment: Deployment,
    pub invocation: InvocationId,
    pub attempt: StableKey,
    pub generation: i64,
}

/// Submit once to a trusted local service. On an ambiguous response, inspect
/// passive reconciliation history. The client never opens the native database.
pub fn submit(path: &Path, uid: u32, selector: InboxHoldSelector) -> Result<(), Error> {
    match request(path, uid, selector, RECONCILE, UNKNOWN)? {
        0 => Ok(()),
        1 => Err(Error("RECONCILIATION_DENIED")),
        2 => Err(INVALID),
        3 => Err(Error("STALE_RECOVERY_SELECTION")),
        4 => Err(Error("UNRESOLVED_DESTINATION")),
        _ => Err(UNKNOWN),
    }
}

/// Submit one assessed stop-and-release request. Consult passive release
/// history after ambiguity; a prior delivery requires separate reconciliation.
pub fn submit_stop(path: &Path, uid: u32, selector: InboxHoldSelector) -> Result<(), Error> {
    let unknown = Error("INBOX_RELEASE_UNKNOWN_CHECK_HISTORY");
    match request(path, uid, selector, STOP, unknown)? {
        RELEASED => Ok(()),
        1 => Err(Error("INBOX_STOP_DENIED")),
        2 => Err(INVALID),
        3 => Err(Error("STALE_RECOVERY_SELECTION")),
        DELIVERY_WON => Err(Error("INBOX_DELIVERY_WON_RECONCILE_SEPARATELY")),
        // Definite: decided before any stop or release was written.
        RELEASE_REFUSED => Err(Error("INBOX_RELEASE_ROUTE_REFUSED")),
        _ => Err(unknown),
    }
}

/// Submit once to the non-start seal endpoint. On ambiguity, inspect seal history.
pub fn submit_seal(path: &Path, uid: u32, selector: InboxHoldSelector) -> Result<(), Error> {
    let unknown = Error("DISPATCH_SEAL_UNKNOWN_CHECK_HISTORY");
    match request(path, uid, selector, SEAL, unknown)? {
        SEALED => Ok(()),
        1 => Err(Error("DISPATCH_SEAL_DENIED")),
        2 => Err(INVALID),
        3 => Err(Error("STALE_RECOVERY_SELECTION")),
        // Definite: the native command refused before writing; no seal exists.
        SEAL_REFUSED => Err(Error("DISPATCH_SEAL_REFUSED")),
        SEAL_REFUSED_GATE_AUTHORIZED => Err(Error("DISPATCH_SEAL_REFUSED_GATE_AUTHORIZED")),
        _ => Err(unknown),
    }
}

/// Submit one exact hold selector, acknowledging either a new or retained
/// audit. On ambiguity, inspect passive held-resolution history; never retry
/// automatically. The selector does not supply the grant or any of its policy.
pub fn submit_held_resolution(
    path: &Path,
    uid: u32,
    selector: HeldResolutionSelection,
) -> Result<(), Error> {
    let unknown = Error("HELD_RESOLUTION_UNKNOWN_CHECK_HISTORY");
    let hold = InboxHoldSelector {
        deployment: selector.deployment,
        invocation: selector.invocation,
        attempt: selector.attempt,
        generation: selector.hold_generation,
    };
    match request(path, uid, hold, HELD_RESOLUTION, unknown)? {
        HELD_RESOLUTION_RECORDED => Ok(()),
        1 => Err(Error("HELD_RESOLUTION_DENIED")),
        2 => Err(INVALID),
        3 => Err(Error("STALE_RECOVERY_SELECTION")),
        _ => Err(unknown),
    }
}

/// Submit once to the eligibility-only endpoint. Success intentionally does
/// not distinguish recording from retention. On ambiguity, inspect passive
/// eligibility history; this client never retries the decision.
pub fn submit_eligibility(
    path: &Path,
    uid: u32,
    selection: EligibilitySelection,
) -> Result<(), Error> {
    let unknown = Error("ELIGIBILITY_UNKNOWN_CHECK_HISTORY");
    let hold = InboxHoldSelector {
        deployment: selection.deployment,
        invocation: selection.original,
        attempt: selection.attempt,
        generation: selection.hold_generation,
    };
    match request_replacement(path, uid, ELIGIBILITY, hold, selection.replacement, unknown)? {
        ELIGIBLE => Ok(()),
        1 => Err(Error("ELIGIBILITY_DENIED")),
        2 => Err(INVALID),
        3 => Err(Error("STALE_RECOVERY_SELECTION")),
        _ => Err(unknown),
    }
}

/// Submit one deliberate-repeat audit selector. A new or retained audit both
/// return success. On ambiguity, inspect passive repeat history; never retry
/// automatically. No request field can supply risk acceptance or other policy.
pub fn submit_repeat(path: &Path, uid: u32, selection: RepeatSelection) -> Result<(), Error> {
    let unknown = Error("DELIBERATE_REPEAT_UNKNOWN_CHECK_HISTORY");
    let hold = InboxHoldSelector {
        deployment: selection.deployment,
        invocation: selection.original,
        attempt: selection.attempt,
        generation: selection.hold_generation,
    };
    match request_replacement(path, uid, REPEAT, hold, selection.replacement, unknown)? {
        REPEAT_RECORDED => Ok(()),
        1 => Err(Error("DELIBERATE_REPEAT_DENIED")),
        2 => Err(INVALID),
        3 => Err(Error("STALE_RECOVERY_SELECTION")),
        _ => Err(unknown),
    }
}

fn request_replacement(
    path: &Path,
    uid: u32,
    version: u8,
    hold: InboxHoldSelector,
    replacement: InvocationId,
    unknown: Error,
) -> Result<u8, Error> {
    let frame = ReplacementFrame::new(version, hold, replacement).ok_or(INVALID)?;
    let bytes = serde_json::to_vec(&frame).map_err(|_| INVALID)?;
    request_frame(path, uid, &bytes, MAX_REPLACEMENT_REQUEST, unknown)
}

fn request(
    path: &Path,
    uid: u32,
    selector: InboxHoldSelector,
    version: u8,
    unknown: Error,
) -> Result<u8, Error> {
    if !selector.is_valid() {
        return Err(INVALID);
    }
    let bytes = serde_json::to_vec(&Selection {
        version,
        namespace: selector.deployment.namespace,
        incarnation: selector.deployment.incarnation,
        run: selector.invocation.run,
        revision: selector.invocation.revision,
        task: selector.invocation.task,
        attempt: selector.attempt.as_str().to_owned(),
        hold_generation: selector.generation,
    })
    .map_err(|_| INVALID)?;
    request_frame(path, uid, &bytes, MAX_REQUEST, unknown)
}

fn request_frame(
    path: &Path,
    uid: u32,
    bytes: &[u8],
    max_request: usize,
    unknown: Error,
) -> Result<u8, Error> {
    if bytes.len() > max_request {
        return Err(INVALID);
    }
    let mode = endpoint_mode(path, uid)?;
    let meta = fs::symlink_metadata(path).map_err(|_| ENDPOINT)?;
    if !meta.file_type().is_socket() || meta.uid() != uid || meta.mode() & 0o7777 != mode {
        return Err(ENDPOINT);
    }
    let address = SocketAddrUnix::new(path).map_err(|_| ENDPOINT)?;
    let fd = socket_with(
        AddressFamily::UNIX,
        SocketType::STREAM,
        SocketFlags::CLOEXEC | SocketFlags::NONBLOCK,
        None,
    )
    .map_err(|_| ENDPOINT)?;
    connect(&fd, &address).map_err(|_| ENDPOINT)?;
    if sockopt::socket_peercred(&fd)
        .map_err(|_| ENDPOINT)?
        .uid
        .as_raw()
        != uid
    {
        return Err(ENDPOINT);
    }
    let mut stream = UnixStream::from(fd);
    stream.set_nonblocking(false).map_err(|_| ENDPOINT)?;
    write_until(&stream, bytes, Instant::now() + IO_TIMEOUT).map_err(|_| unknown)?;
    stream.shutdown(Shutdown::Write).map_err(|_| unknown)?;
    let deadline = Instant::now() + REPLY_TIMEOUT;
    let mut reply = [0];
    loop {
        stream
            .set_read_timeout(Some(remaining(deadline).map_err(|_| unknown)?))
            .map_err(|_| unknown)?;
        match stream.read(&mut reply) {
            Ok(1) => return Ok(reply[0]),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
            _ => return Err(unknown),
        }
    }
}

/// Check prefixes from root. A root-owned sticky ancestor is permitted
/// because the next component must also have a trusted owner.
pub fn trusted_parents(path: &Path, uid: u32) -> Result<(), Error> {
    if !path.is_absolute() || path.file_name().is_none() {
        return Err(ENDPOINT);
    }
    let mut prefix = PathBuf::new();
    for component in path.parent().ok_or(ENDPOINT)?.components() {
        if !matches!(component, Component::RootDir | Component::Normal(_)) {
            return Err(ENDPOINT);
        }
        prefix.push(component);
        let m = fs::symlink_metadata(&prefix).map_err(|_| ENDPOINT)?;
        if !m.is_dir()
            || (m.uid() != uid && m.uid() != 0)
            || (m.mode() & 0o022 != 0 && !(m.uid() == 0 && m.mode() & 0o1000 != 0))
        {
            return Err(ENDPOINT);
        }
    }
    Ok(())
}

/// Expected mode for a socket in a deployment-owned endpoint directory.
pub fn endpoint_mode(path: &Path, uid: u32) -> Result<u32, Error> {
    trusted_parents(path, uid)?;
    let parent = fs::symlink_metadata(path.parent().ok_or(ENDPOINT)?).map_err(|_| ENDPOINT)?;
    if parent.uid() != uid || !parent.is_dir() {
        return Err(ENDPOINT);
    }
    match parent.mode() & 0o7777 {
        0o700 => Ok(0o600),
        0o2710 => Ok(0o660),
        _ => Err(ENDPOINT),
    }
}
