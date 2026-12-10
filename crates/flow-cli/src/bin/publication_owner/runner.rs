//! Fixed stdio entry for the provisioned SSH command and its dropped child.

#[cfg(test)]
#[allow(dead_code)]
#[path = "../local_preview/postgres_test_support.rs"]
mod postgres_test_support;
// The operator binary consumes the same envelope and decisions; recovery and
// disposable schema setup are not commands in this binary.
#[allow(dead_code)]
#[path = "../local_preview/recovery/prepared_ordinary.rs"]
mod prepared_ordinary;

use flow_model::native_task::{Admission, Fence, valid_key};
use flow_store_postgres::owned_control::{PeerStartup, StartupAllowance};
use prepared_ordinary::{PreparedOrdinary, inventory};
use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    fs::{OFlags, fcntl_getfl, fcntl_setfl},
    io::{Errno, read, write},
    time::{ClockId, clock_gettime},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    env,
    fs::{File, OpenOptions},
    io::{self, Read, Write},
    os::{
        fd::AsFd,
        unix::{
            fs::{MetadataExt, OpenOptionsExt},
            process::CommandExt,
        },
    },
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::{Duration, Instant},
};
use tokio_postgres::{Config, config::SslMode};

const REQUEST: usize = 8192;
const ACK: &[u8] = b"RFP2:F";
type Result<T> = std::result::Result<T, ()>;

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Scope {
    cluster: String,
    database: String,
    namespace: String,
    incarnation: String,
    attempt: String,
    commit: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Assignment {
    version: u8,
    scope: Scope,
    fence: Fence,
    socket_dir: PathBuf,
    spend_dir: PathBuf,
    port: u16,
    issuer_uid: u32,
    publisher_uid: u32,
    publisher_gid: u32,
    issuer_role: String,
    publisher_role: String,
    retirement_role: String,
    reserved_starts: u8,
    budget_ms: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    scope: Scope,
    admission: Admission,
    confirmed_until_ms: i64,
    record: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ChildGrant {
    database: String,
    role: String,
    port: u16,
    uid: u32,
    gid: u32,
    cutoff_ns: u64,
    record: String,
}

fn disk_open(path: &Path, flags: OFlags) -> Result<File> {
    if !path.is_absolute() {
        return Err(());
    }
    OpenOptions::new()
        .read(true)
        .custom_flags((flags | OFlags::NOFOLLOW | OFlags::NONBLOCK).bits() as i32)
        .open(path)
        .map_err(|_| ())
}

fn role(value: &str) -> bool {
    value.len() <= 63
        && value.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

fn peer(database: &str, user: &str) -> Config {
    let mut config = Config::new();
    config
        .dbname(database)
        .user(user)
        .ssl_mode(SslMode::Disable);
    config
}

fn left(until: Instant) -> Result<Duration> {
    let left = until.saturating_duration_since(Instant::now());
    if left.is_zero() { Err(()) } else { Ok(left) }
}

fn nonblocking(fd: impl AsFd) -> Result<()> {
    let flags = fcntl_getfl(&fd).map_err(|_| ())?;
    fcntl_setfl(fd, flags | OFlags::NONBLOCK).map_err(|_| ())
}

fn bounded<T>(
    fd: impl AsFd,
    flags: PollFlags,
    until: Instant,
    mut op: impl FnMut() -> rustix::io::Result<T>,
) -> Result<T> {
    loop {
        left(until)?;
        match op() {
            Ok(value) => {
                left(until)?;
                return Ok(value);
            }
            Err(Errno::INTR) => continue,
            Err(Errno::AGAIN) => {}
            Err(_) => return Err(()),
        }
        let mut fds = [PollFd::new(&fd, flags)];
        let timeout = Timespec::try_from(left(until)?).map_err(|_| ())?;
        match poll(&mut fds, Some(&timeout)) {
            Ok(1) if fds[0].revents().intersects(flags | PollFlags::HUP) => {}
            Err(Errno::INTR) => {}
            _ => return Err(()),
        }
    }
}

fn read_to_eof(fd: impl AsFd, maximum: usize, until: Instant) -> Result<Vec<u8>> {
    nonblocking(&fd)?;
    let mut bytes = vec![0u8; maximum + 1];
    let mut used = 0;
    loop {
        let count = bounded(&fd, PollFlags::IN, until, || read(&fd, &mut bytes[used..]))?;
        if count == 0 {
            bytes.truncate(used);
            return Ok(bytes);
        }
        used += count;
        if used > maximum {
            return Err(());
        }
    }
}

fn send(fd: impl AsFd, mut bytes: &[u8], until: Instant) -> Result<()> {
    nonblocking(&fd)?;
    while !bytes.is_empty() {
        let count = bounded(&fd, PollFlags::OUT, until, || write(&fd, bytes))?;
        if count == 0 {
            return Err(());
        }
        bytes = &bytes[count..];
    }
    Ok(())
}

fn framed<T: DeserializeOwned>(fd: impl AsFd, until: Instant) -> Result<T> {
    let bytes = read_to_eof(fd, REQUEST + 4, until)?;
    let (size, data) = bytes.split_first_chunk::<4>().ok_or(())?;
    if usize::try_from(u32::from_be_bytes(*size)).map_err(|_| ())? != data.len() {
        return Err(());
    }
    serde_json::from_slice(data).map_err(|_| ())
}

fn frame(data: &impl Serialize) -> Result<Vec<u8>> {
    let data = serde_json::to_vec(data).map_err(|_| ())?;
    if data.len() > REQUEST {
        return Err(());
    }
    let mut out = (data.len() as u32).to_be_bytes().to_vec();
    out.extend(data);
    Ok(out)
}

fn assignment(path: &Path) -> Result<Assignment> {
    let file = disk_open(path, OFlags::empty())?;
    let meta = file.metadata().map_err(|_| ())?;
    let uid = rustix::process::geteuid().as_raw();
    if !meta.is_file()
        || meta.uid() != uid
        || meta.mode() & 0o077 != 0
        || meta.nlink() != 1
        || meta.len() > 8192
    {
        return Err(());
    }
    let mut bytes = Vec::new();
    file.take(8193).read_to_end(&mut bytes).map_err(|_| ())?;
    if bytes.len() > 8192 {
        return Err(());
    }
    let a: Assignment = serde_json::from_slice(&bytes).map_err(|_| ())?;
    if a.version != 1
        || a.issuer_uid != uid
        || a.publisher_uid == uid
        || a.publisher_uid == 0
        || a.publisher_gid == 0
        || a.port == 0
        || a.reserved_starts != 3
        || !(1..=5000).contains(&a.budget_ms)
        || a.issuer_role == a.publisher_role
        || a.retirement_role == a.publisher_role
        || ![
            &a.issuer_role,
            &a.retirement_role,
            &a.publisher_role,
            &a.scope.database,
        ]
        .into_iter()
        .all(|s| role(s))
        || ![
            &a.scope.cluster,
            &a.scope.namespace,
            &a.scope.incarnation,
            &a.scope.attempt,
            &a.scope.commit,
        ]
        .into_iter()
        .all(|s| valid_key(s))
        || a.scope.namespace != a.fence.deployment.namespace
        || a.scope.incarnation != a.fence.deployment.incarnation
        || a.scope.attempt != a.fence.attempt
        || !a.socket_dir.is_absolute()
        || !a.spend_dir.is_absolute()
    {
        return Err(());
    }
    Ok(a)
}

fn spend(a: &Assignment) -> Result<()> {
    let directory = disk_open(&a.spend_dir, OFlags::DIRECTORY)?;
    let meta = directory.metadata().map_err(|_| ())?;
    if meta.mode() & 0o777 != 0o700 || meta.uid() != a.issuer_uid {
        return Err(());
    }
    let mut record = File::from(
        rustix::fs::openat(
            &directory,
            "ssh-spent",
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            rustix::fs::Mode::RUSR,
        )
        .map_err(|_| ())?,
    );
    record
        .write_all(a.scope.commit.as_bytes())
        .map_err(|_| ())?;
    record.sync_all().map_err(|_| ())?;
    directory.sync_all().map_err(|_| ())
}

fn mono_ns() -> u64 {
    let now = clock_gettime(ClockId::Monotonic);
    (now.tv_sec as u64)
        .saturating_mul(1_000_000_000)
        .saturating_add(now.tv_nsec as u64)
}

fn socket(directory: &str, port: u16) -> PathBuf {
    Path::new(directory).join(format!(".s.PGSQL.{port}"))
}

fn private_stdio() -> Result<()> {
    // The dedicated forced command must have no inherited ambient authority
    // that Command could pass to the different UID. The proc read directory
    // itself is closed before checking; this process never spawns threads.
    let descriptors = std::fs::read_dir("/proc/self/fd")
        .map_err(|_| ())?
        .map(|entry| entry.map(|e| e.file_name()))
        .collect::<io::Result<Vec<_>>>()
        .map_err(|_| ())?;
    for fd in descriptors {
        if matches!(fd.to_str(), Some("0" | "1" | "2")) {
            continue;
        }
        let info = match std::fs::read_to_string(Path::new("/proc/self/fdinfo").join(fd)) {
            Ok(info) => info,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(_) => return Err(()),
        };
        let flags = info
            .lines()
            .find_map(|line| line.strip_prefix("flags:"))
            .and_then(|value| u32::from_str_radix(value.trim(), 8).ok())
            .ok_or(())?;
        if flags & OFlags::CLOEXEC.bits() == 0 {
            return Err(());
        }
    }
    Ok(())
}

fn publish_child(
    a: &Assignment,
    directory: &File,
    record: String,
    until: Instant,
    allowance: StartupAllowance,
) -> Result<()> {
    // The one reserved child start is transferred once by this consumed
    // function; the child consumes it immediately before its peer dial.
    if allowance.is_spent() {
        return Err(());
    }
    let cutoff_ns = mono_ns().saturating_add(left(until)?.as_nanos() as u64);
    let request = frame(&ChildGrant {
        database: a.scope.database.clone(),
        role: a.publisher_role.clone(),
        port: a.port,
        uid: a.publisher_uid,
        gid: a.publisher_gid,
        cutoff_ns,
        record,
    })?;
    let mut child = Command::new(env::current_exe().map_err(|_| ())?)
        .arg("--peer-child")
        .env_clear()
        .current_dir("/")
        .uid(a.publisher_uid)
        .gid(a.publisher_gid)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        // Explicit opaque directory capability, no administrative session,
        // SSH private key or config delivered. This child does not log.
        .stderr(Stdio::from(directory.try_clone().map_err(|_| ())?))
        .spawn()
        .map_err(|_| ())?;
    let result = (|| {
        send(child.stdin.take().ok_or(())?, &request, until)?;
        if read_to_eof(child.stdout.take().ok_or(())?, 1, until)? != b"F" {
            return Err(());
        }
        loop {
            let remaining = left(until)?;
            if let Some(exit) = child.try_wait().map_err(|_| ())? {
                return if exit.success() { Ok(()) } else { Err(()) };
            }
            std::thread::sleep(remaining.min(Duration::from_millis(2)));
        }
    })();
    if result.is_err() {
        let _ = child.kill();
        let _ = child.try_wait();
    }
    result
}

fn child() -> Result<()> {
    // stdio is inherited from the trusted issuer (descriptor 2 is a socket
    // directory); no ability to connect as an issuer principal under peer.
    let meta = std::fs::metadata("/proc/self/fd/2").map_err(|_| ())?;
    if !meta.is_dir() || rustix::process::geteuid().is_root() {
        return Err(());
    }
    let status = std::fs::read_to_string("/proc/self/status").map_err(|_| ())?;
    if !status.lines().any(|line| {
        line.strip_prefix("Groups:")
            .is_some_and(|v| v.trim().is_empty())
    }) || ["CapInh:", "CapPrm:", "CapEff:", "CapAmb:"]
        .into_iter()
        .any(|key| {
            !status.lines().any(|line| {
                line.strip_prefix(key)
                    .and_then(|v| u64::from_str_radix(v.trim(), 16).ok())
                    == Some(0)
            })
        })
    {
        return Err(());
    }
    let grant: ChildGrant = framed(io::stdin(), Instant::now() + Duration::from_secs(5))?;
    if grant.uid != rustix::process::geteuid().as_raw()
        || grant.gid != rustix::process::getegid().as_raw()
        || !role(&grant.role)
        || !role(&grant.database)
    {
        return Err(());
    }
    let until = Instant::now()
        + Duration::from_nanos(grant.cutoff_ns.saturating_sub(mono_ns()).min(5_000_000_000));
    let prepared = PreparedOrdinary::decode(grant.record.as_bytes()).map_err(|_| ())?;
    let mut allowance = StartupAllowance::provisioned_once();
    let published = inventory::publish_bound(
        PeerStartup::guarded(
            &socket("/proc/self/fd/2", grant.port),
            &peer(&grant.database, &grant.role),
            &mut allowance,
        ),
        &prepared,
        until,
    )
    .map_err(|_| ())?;
    if published != inventory::Publication::Fresh {
        return Err(());
    }
    send(io::stdout(), b"F", until)
}

fn issue(path: &Path) -> Result<()> {
    let started = Instant::now();
    if env::var_os("SSH_ORIGINAL_COMMAND").is_some_and(|value| !value.is_empty()) {
        return Err(());
    }
    private_stdio()?;
    let a = assignment(path)?;
    let until = started + Duration::from_millis(a.budget_ms);
    left(until)?;
    spend(&a)?;
    let r: Request = framed(io::stdin(), until)?;
    if r.scope != a.scope || r.admission.fence != a.fence || r.confirmed_until_ms <= 0 {
        return Err(());
    }
    let prepared = PreparedOrdinary::decode(r.record.as_bytes()).map_err(|_| ())?;
    if prepared.envelope().0.commit != a.scope.commit || prepared.envelope().0.fence != a.fence {
        return Err(());
    }
    let directory = disk_open(&a.socket_dir, OFlags::DIRECTORY)?;
    let path = socket(
        &format!(
            "/proc/self/fd/{}",
            std::os::fd::AsRawFd::as_raw_fd(&directory)
        ),
        a.port,
    );
    let [mut allocate, publish, mut retire] =
        std::array::from_fn(|_| StartupAllowance::provisioned_once());
    inventory::allocate_cluster_publisher(
        PeerStartup::guarded(
            &path,
            &peer(&a.scope.database, &a.issuer_role),
            &mut allocate,
        ),
        &a.publisher_role,
        &r.admission,
        r.confirmed_until_ms,
        &a.scope.commit,
        &prepared,
        until,
        &a.scope.cluster,
    )
    .map_err(|_| ())?;
    let published = publish_child(&a, &directory, r.record, until, publish);
    // Publication error is not proof of rollback. Try exact retirement only
    // within its original reserved operation/deadline, never reallocate.
    inventory::retire_bound_publisher(
        PeerStartup::guarded(
            &path,
            &peer(&a.scope.database, &a.retirement_role),
            &mut retire,
        ),
        &a.fence.deployment,
        &a.scope.attempt,
        &a.scope.commit,
        until,
    )
    .map_err(|_| ())?;
    published?;
    send(io::stdout(), ACK, until)
}

pub fn run() -> Result<()> {
    let args: Vec<_> = env::args_os().skip(1).take(3).collect();
    match args.as_slice() {
        [flag] if flag == "--peer-child" => child(),
        [flag, path] if flag == "--assigned" => issue(Path::new(path)),
        _ => Err(()),
    }
}
