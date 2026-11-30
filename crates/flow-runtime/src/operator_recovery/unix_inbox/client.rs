use super::{IO_TIMEOUT, MAX_REQUEST, Selection};
use flow_model::{
    Error,
    native_task::{Deployment, InvocationId, valid_key},
    protected_admission::StableKey,
};
use rustix::net::{
    AddressFamily, SocketAddrUnix, SocketFlags, SocketType, connect, socket_with, sockopt,
};
use std::{
    fs,
    io::{Read, Write},
    net::Shutdown,
    os::unix::{
        fs::{FileTypeExt, MetadataExt},
        net::UnixStream,
    },
    path::{Component, Path, PathBuf},
    time::Duration,
};

const INVALID: Error = Error("INVALID_ARGUMENTS");
const ENDPOINT: Error = Error("RECOVERY_ENDPOINT_UNAVAILABLE");
const UNKNOWN: Error = Error("RECONCILIATION_UNKNOWN_CHECK_HISTORY");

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
    if !valid_key(&selector.deployment.namespace)
        || !valid_key(&selector.deployment.incarnation)
        || !selector.invocation.is_valid()
        || selector.generation <= 0
    {
        return Err(INVALID);
    }
    let bytes = serde_json::to_vec(&Selection {
        version: 1,
        namespace: selector.deployment.namespace,
        incarnation: selector.deployment.incarnation,
        run: selector.invocation.run,
        revision: selector.invocation.revision,
        task: selector.invocation.task,
        attempt: selector.attempt.as_str().to_owned(),
        hold_generation: selector.generation,
    })
    .map_err(|_| INVALID)?;
    if bytes.len() > MAX_REQUEST {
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
    stream
        .set_write_timeout(Some(IO_TIMEOUT))
        .map_err(|_| ENDPOINT)?;
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .map_err(|_| ENDPOINT)?;
    stream.write_all(&bytes).map_err(|_| UNKNOWN)?;
    stream.shutdown(Shutdown::Write).map_err(|_| UNKNOWN)?;
    let mut reply = [0];
    stream.read_exact(&mut reply).map_err(|_| UNKNOWN)?;
    match reply[0] {
        0 => Ok(()),
        1 => Err(Error("RECONCILIATION_DENIED")),
        2 => Err(INVALID),
        3 => Err(Error("STALE_RECOVERY_SELECTION")),
        4 => Err(Error("UNRESOLVED_DESTINATION")),
        _ => Err(UNKNOWN),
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
