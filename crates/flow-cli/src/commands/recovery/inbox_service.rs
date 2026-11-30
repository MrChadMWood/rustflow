use super::{Error, INVALID, Path, number, stable};
use flow_model::{
    native_consumption::ProtectedConsumptionReconciliation,
    native_task::{Deployment, InvocationId, TaskCommands, valid_digest},
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_runtime::{
    destination_inbox::InboxRecovery,
    operator_recovery::{unix_inbox::serve_once, unix_peer::PeerReconciliationGrant},
};
use flow_store::native_task::SqliteTaskStore;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    fs::{self, Metadata, OpenOptions},
    io::{Read, Write},
    net::Shutdown,
    os::unix::{
        fs::{FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt},
        net::{UnixListener, UnixStream},
    },
    path::{Component, PathBuf},
    time::Duration,
};

const CONFIG: Error = Error("INVALID_RECOVERY_CONFIG");
const ENDPOINT: Error = Error("RECOVERY_ENDPOINT_UNAVAILABLE");
const UNKNOWN: Error = Error("RECONCILIATION_UNKNOWN_CHECK_HISTORY");
const MAX_CONFIG: u64 = 64 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    version: u8,
    socket: PathBuf,
    native_db: PathBuf,
    inbox_db: PathBuf,
    peer_uid: u32,
    actor: String,
    reason: String,
    namespace: String,
    incarnation: String,
    run: String,
    revision: String,
    task: String,
    destination_scope: String,
    writes: Vec<Scope>,
}

#[derive(Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
enum Scope {
    #[serde(rename = "resource")]
    Resource { name: String },
    #[serde(rename = "asset")]
    Asset {
        name: String,
        partition: Option<String>,
    },
}

pub(super) fn execute(action: &str, args: &[OsString]) -> Result<Value, Error> {
    match (action, args) {
        ("serve-inbox-once", [config]) => serve(Path::new(config)),
        (
            "reconcile-inbox",
            [
                socket,
                uid,
                namespace,
                incarnation,
                run,
                revision,
                task,
                attempt,
                generation,
            ],
        ) => {
            let generation: i64 = number(generation)?;
            if generation <= 0 {
                return Err(INVALID);
            }
            let request = json!({"version":1,"namespace":stable(namespace)?,
                "incarnation":stable(incarnation)?,"run":stable(run)?,
                "revision":stable(revision)?,"task":stable(task)?,
                "attempt":stable(attempt)?,"hold_generation":generation});
            submit(Path::new(socket), number(uid)?, &request)
        }
        _ => Err(INVALID),
    }
}

fn serve(config_path: &Path) -> Result<Value, Error> {
    let uid = rustix::process::geteuid().as_raw();
    trusted_parents(config_path, uid).map_err(|_| CONFIG)?;
    private_metadata(&fs::symlink_metadata(config_path).map_err(|_| CONFIG)?, uid)?;
    let flags = (rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits();
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(flags as i32)
        .open(config_path)
        .map_err(|_| CONFIG)?;
    private_metadata(&file.metadata().map_err(|_| CONFIG)?, uid)?;
    let mut raw = Vec::new();
    file.take(MAX_CONFIG + 1)
        .read_to_end(&mut raw)
        .map_err(|_| CONFIG)?;
    if raw.len() as u64 > MAX_CONFIG || raw.iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'{')
    {
        return Err(CONFIG);
    }
    let config: Config = serde_json::from_slice(&raw).map_err(|_| CONFIG)?;
    fn key(value: &str) -> Result<StableKey, Error> {
        StableKey::new(value).map_err(|_| CONFIG)
    }
    let invocation = InvocationId {
        run: config.run,
        revision: config.revision,
        task: config.task,
    };
    if config.version != 1 || !invocation.is_valid() || !valid_digest(&config.destination_scope) {
        return Err(CONFIG);
    }
    let scopes = config
        .writes
        .into_iter()
        .map(|scope| match scope {
            Scope::Resource { name } => Ok(WriteScope::Resource(key(&name)?)),
            Scope::Asset { name, partition } => Ok(WriteScope::Asset {
                asset: key(&name)?,
                partition: partition.as_deref().map(key).transpose()?,
            }),
        })
        .collect::<Result<Vec<_>, Error>>()?;
    let writes = WriteSet::new(key(&config.namespace)?, &scopes).map_err(|_| CONFIG)?;
    if writes.scopes().is_empty() {
        return Err(CONFIG);
    }
    key(&config.incarnation)?;
    let grant = PeerReconciliationGrant {
        uid: config.peer_uid,
        actor: key(&config.actor)?,
        reason: key(&config.reason)?,
        deployment: Deployment {
            namespace: config.namespace,
            incarnation: config.incarnation,
        },
        invocation,
        writes,
        destination_scope: config.destination_scope,
    };
    for path in [&config.native_db, &config.inbox_db] {
        trusted_parents(path, uid).map_err(|_| CONFIG)?;
        // SQLite opens sidecars by name. A shared sticky directory is not
        // sufficient as the immediate database parent.
        let parent = fs::symlink_metadata(path.parent().ok_or(CONFIG)?).map_err(|_| CONFIG)?;
        if parent.uid() != uid || parent.mode() & 0o022 != 0 {
            return Err(CONFIG);
        }
        private_metadata(&fs::symlink_metadata(path).map_err(|_| CONFIG)?, uid)?;
    }
    let mut store = SqliteTaskStore::open(&config.native_db).map_err(|_| CONFIG)?;
    if store.deployment() != &grant.deployment || store.check_reconciliation_authority().is_err() {
        return Err(CONFIG);
    }
    let mut inbox = InboxRecovery::open(
        &config.inbox_db,
        &grant.destination_scope,
        grant.writes.clone(),
    )
    .map_err(|_| CONFIG)?;
    let mode = endpoint_mode(&config.socket, uid)?;
    if grant.uid != uid && mode != 0o660 {
        return Err(CONFIG);
    }
    // bind does not adopt or unlink a pre-existing entry.
    let listener = UnixListener::bind(&config.socket).map_err(|_| ENDPOINT)?;
    let created = fs::symlink_metadata(&config.socket).map_err(|_| ENDPOINT)?;
    let socket = SocketEntry {
        path: config.socket,
        dev: created.dev(),
        ino: created.ino(),
    };
    fs::set_permissions(&socket.path, fs::Permissions::from_mode(mode)).map_err(|_| ENDPOINT)?;
    let (stream, _) = listener.accept().map_err(|_| ENDPOINT)?;
    serve_once(stream, &grant, &mut store, &mut inbox).map_err(|_| UNKNOWN)?;
    Ok(json!({"served":true}))
}

fn private_metadata(meta: &Metadata, uid: u32) -> Result<(), Error> {
    if !meta.is_file() || meta.uid() != uid || meta.mode() & 0o077 != 0 {
        return Err(CONFIG);
    }
    Ok(())
}

// Check path prefixes from root before inspecting descendants. Only the
// service (and root) may replace a component. A root-owned sticky ancestor
// such as /tmp is usable because the next component also has a trusted owner.
fn trusted_parents(path: &Path, uid: u32) -> Result<(), Error> {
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

fn endpoint_mode(path: &Path, uid: u32) -> Result<u32, Error> {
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

struct SocketEntry {
    path: PathBuf,
    dev: u64,
    ino: u64,
}

impl Drop for SocketEntry {
    fn drop(&mut self) {
        if let Ok(meta) = fs::symlink_metadata(&self.path)
            && meta.file_type().is_socket()
            && (meta.dev(), meta.ino()) == (self.dev, self.ino)
        {
            let _ = fs::remove_file(&self.path);
        }
    }
}

fn submit(path: &Path, uid: u32, request: &Value) -> Result<Value, Error> {
    use rustix::net::{
        AddressFamily, SocketAddrUnix, SocketFlags, SocketType, connect, socket_with, sockopt,
    };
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
        .set_write_timeout(Some(Duration::from_secs(2)))
        .map_err(|_| ENDPOINT)?;
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .map_err(|_| ENDPOINT)?;
    let bytes = serde_json::to_vec(request).map_err(|_| INVALID)?;
    stream.write_all(&bytes).map_err(|_| UNKNOWN)?;
    stream.shutdown(Shutdown::Write).map_err(|_| UNKNOWN)?;
    let mut reply = [0];
    stream.read_exact(&mut reply).map_err(|_| UNKNOWN)?;
    match reply[0] {
        0 => Ok(json!({"reconciled":true})),
        1 => Err(Error("RECONCILIATION_DENIED")),
        2 => Err(INVALID),
        3 => Err(Error("STALE_RECOVERY_SELECTION")),
        4 => Err(Error("UNRESOLVED_DESTINATION")),
        _ => Err(UNKNOWN),
    }
}
