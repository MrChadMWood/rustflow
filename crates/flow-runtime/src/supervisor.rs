//! Exploratory Linux user/PID-namespace lane. The native gate is namespace init;
//! target code is spawned only after a store-issued permit crosses private FDs.
//! This is ordinary-process containment, not a hostile same-user sandbox.
use flow_model::{Error, Limits, identity, json, profile::OperationalProfile, value::exact_fields};
use flow_store::{CommittedPermit, LaunchIntent, Store};
use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal},
};
use serde_json::{Value, json as object};
use std::{
    fs::{self, File},
    io::{self, Read, Write},
    os::{
        fd::{AsFd, AsRawFd, OwnedFd},
        unix::{fs::MetadataExt, net::UnixStream},
    },
    path::Path,
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

const FRAME_CAP: usize = 16384;
#[path = "redaction.rs"]
mod redaction;
fn limits() -> Limits {
    Limits {
        bytes: FRAME_CAP,
        depth: 16,
        nodes: 2048,
        integer_digits: 20,
    }
}
fn io_error(error: io::Error) -> Error {
    io_error_at("other", error)
}

// Opt-in debug diagnosis of the existing SUPERVISOR_IO failures. Never emit
// paths, requests, worker output or error messages, which may be private.
fn io_error_at(stage: &'static str, error: io::Error) -> Error {
    #[cfg(debug_assertions)]
    if std::env::var_os("RF_SUPERVISOR_IO_DIAGNOSTICS").as_deref()
        == Some(std::ffi::OsStr::new("1"))
    {
        eprintln!(
            "RF_SUPERVISOR_IO stage={stage} kind={:?} errno={:?}",
            error.kind(),
            error.raw_os_error(),
        );
    }
    #[cfg(not(debug_assertions))]
    let _ = (stage, error);
    Error("SUPERVISOR_IO")
}

// The gate's fd 1 is a full-duplex private socket. Reading it directly avoids
// raw-FD ownership conversion/unsafe code; fd 0 pins the executable for unshare.
struct GateInput<'a>(&'a io::Stdout);
impl Read for GateInput<'_> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        rustix::io::read(self.0, bytes).map_err(Into::into)
    }
}
fn bounded_file(path: impl AsRef<Path>, maximum: usize) -> Result<Vec<u8>, Error> {
    let mut bytes = Vec::new();
    File::open(path)
        .map_err(|error| io_error_at("bounded-file-open", error))?
        .take(maximum as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| io_error_at("bounded-file-read", error))?;
    if bytes.len() > maximum {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(bytes)
}
fn proc_stat(pid: &str) -> Result<(u32, String, u32), Error> {
    let bytes = bounded_file(format!("/proc/{pid}/stat"), 4096)?;
    let text = std::str::from_utf8(&bytes).map_err(|_| Error("PROCESS_IDENTITY_LOST"))?;
    let actual = text
        .split_once(' ')
        .and_then(|(pid, _)| pid.parse().ok())
        .ok_or(Error("PROCESS_IDENTITY_LOST"))?;
    let (_, fields) = text
        .rsplit_once(") ")
        .ok_or(Error("PROCESS_IDENTITY_LOST"))?;
    let fields: Vec<_> = fields.split_whitespace().collect();
    let start = fields
        .get(19)
        .ok_or(Error("PROCESS_IDENTITY_LOST"))?
        .to_string();
    let parent = fields
        .get(1)
        .and_then(|pid| pid.parse().ok())
        .ok_or(Error("PROCESS_IDENTITY_LOST"))?;
    Ok((actual, start, parent))
}
fn boot() -> Result<String, Error> {
    String::from_utf8(bounded_file("/proc/sys/kernel/random/boot_id", 128)?)
        .map(|s| s.trim().to_owned())
        .map_err(|_| Error("PROCESS_IDENTITY_LOST"))
}
fn namespace(pid: &str) -> Result<String, Error> {
    fs::read_link(format!("/proc/{pid}/ns/pid"))
        .map_err(|error| io_error_at("namespace-link", error))?
        .into_os_string()
        .into_string()
        .map_err(|_| Error("PROCESS_IDENTITY_LOST"))
}
fn open_pid(pid: u32) -> Result<OwnedFd, Error> {
    let pid = i32::try_from(pid)
        .ok()
        .and_then(Pid::from_raw)
        .ok_or(Error("PROCESS_IDENTITY_LOST"))?;
    pidfd_open(pid, PidfdFlags::empty()).map_err(|_| Error("PROCESS_IDENTITY_LOST"))
}
fn exited(handle: &OwnedFd) -> Result<bool, Error> {
    let mut fds = [PollFd::new(handle, PollFlags::IN)];
    poll(
        &mut fds,
        Some(&Timespec {
            tv_sec: 0,
            tv_nsec: 0,
        }),
    )
    .map_err(|_| Error("PROCESS_OBSERVATION_FAILED"))?;
    if fds[0]
        .revents()
        .intersects(PollFlags::ERR | PollFlags::NVAL)
    {
        return Err(Error("PROCESS_OBSERVATION_FAILED"));
    }
    Ok(fds[0].revents().contains(PollFlags::IN))
}

pub fn validate_request(request: &Value) -> Result<(), Error> {
    let fields = request.as_object().ok_or(Error("INVALID_ARGV_REQUEST"))?;
    if fields.contains_key("bootstrap") {
        let mut names = vec!["argv", "cwd", "environment", "bootstrap"];
        if fields.contains_key("file_size_limit_bytes") {
            names.push("file_size_limit_bytes");
        }
        exact_fields(fields, &names)?;
        crate::python_worker::validate_request(request, limits())?;
    } else {
        if fields.contains_key("file_size_limit_bytes") {
            exact_fields(
                fields,
                &["argv", "cwd", "environment", "file_size_limit_bytes"],
            )?;
        } else {
            exact_fields(fields, &["argv", "cwd", "environment"])?;
        }
    }
    flow_model::process_limits::file_size_limit(request)?;
    identity::canonical(request, limits())?;
    let argv = request["argv"]
        .as_array()
        .filter(|a| !a.is_empty())
        .ok_or(Error("INVALID_ARGV_REQUEST"))?;
    if argv
        .iter()
        .any(|a| a.as_str().is_none_or(|s| s.contains('\0')))
        || !Path::new(argv[0].as_str().ok_or(Error("INVALID_ARGV_REQUEST"))?).is_absolute()
        || request["cwd"]
            .as_str()
            .is_none_or(|s| s.contains('\0') || !Path::new(s).is_absolute())
    {
        return Err(Error("INVALID_ARGV_REQUEST"));
    }
    let env = request["environment"]
        .as_object()
        .ok_or(Error("INVALID_ARGV_REQUEST"))?;
    if env.iter().any(|(k, v)| {
        k.is_empty() || k.contains(['=', '\0']) || v.as_str().is_none_or(|s| s.contains('\0'))
    }) {
        return Err(Error("INVALID_ARGV_REQUEST"));
    }
    Ok(())
}

/// Entry point of the trusted executable, before loading any target/runtime.
/// Its stdout is a private socket, not a target log stream. Its stderr is the
/// separately bounded log pipe; both target output streams are directed there.
pub fn gate_entry() -> Result<i32, Error> {
    if std::process::id() != 1 {
        return Err(Error("CONTAINMENT_REQUIRED"));
    }
    let (pid, _, _) = proc_stat("self")?;
    let mut control_out = io::stdout().lock();
    control_out
        .write_all(&pid.to_be_bytes())
        .map_err(io_error)?;
    control_out.flush().map_err(io_error)?;
    drop(control_out);
    let input = io::stdout();
    let mut control_in = GateInput(&input);
    let mut header = [0; 4];
    control_in
        .read_exact(&mut header)
        .map_err(|_| Error("OWNER_LOST"))?;
    let length = u32::from_be_bytes(header) as usize;
    if length == 0 || length > FRAME_CAP {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut body = vec![0; length];
    control_in
        .read_exact(&mut body)
        .map_err(|_| Error("OWNER_LOST"))?;
    let request = json::parse(&body, limits())?;
    validate_request(&request)?;
    if let Some(limit) = flow_model::process_limits::file_size_limit(&request)? {
        let expected = rustix::process::Rlimit {
            current: Some(limit),
            maximum: Some(limit),
        };
        let applied = rustix::process::setrlimit(rustix::process::Resource::Fsize, expected)
            .is_ok()
            && rustix::process::getrlimit(rustix::process::Resource::Fsize) == expected;
        let mut ack = [0u8; 9];
        ack[0] = u8::from(!applied);
        ack[1..].copy_from_slice(&limit.to_be_bytes());
        let mut output = io::stdout().lock();
        output.write_all(&ack).map_err(io_error)?;
        output.flush().map_err(io_error)?;
        if !applied {
            return Err(Error("FILE_SIZE_LIMIT_UNAVAILABLE"));
        }
    }
    let argv = request["argv"]
        .as_array()
        .ok_or(Error("INVALID_ARGV_REQUEST"))?;
    let log = io::stderr();
    let interpreter_image = if request.get("bootstrap").is_some() {
        Some(crate::python_worker::interpreter_image(&request)?)
    } else {
        None
    };
    let argv0 = argv[0].as_str().ok_or(Error("INVALID_ARGV_REQUEST"))?;
    let mut command = match &interpreter_image {
        Some((image, location)) => location.command(image, argv0),
        None => Command::new(argv0),
    };
    for (index, arg) in argv.iter().enumerate().skip(1) {
        let argument = arg.as_str().ok_or(Error("INVALID_ARGV_REQUEST"))?;
        // The already validated native bootstrap digest selects immutable
        // compiled-in bytes. Do not transport source text inside gate JSON or
        // make maintained-code formatting consume its control-frame budget.
        let argument = if interpreter_image.is_some() && index == 4 {
            match argument {
                "@rustflow:python-worker/1" => crate::python_worker::SOURCE,
                "@rustflow:python-builder/1" => crate::python_builder::SOURCE,
                _ => return Err(Error("INVALID_BOOTSTRAP")),
            }
        } else {
            argument
        };
        command.arg(argument);
    }
    command
        .current_dir(
            request["cwd"]
                .as_str()
                .ok_or(Error("INVALID_ARGV_REQUEST"))?,
        )
        .env_clear();
    for (key, value) in request["environment"]
        .as_object()
        .ok_or(Error("INVALID_ARGV_REQUEST"))?
    {
        command.env(key, value.as_str().ok_or(Error("INVALID_ARGV_REQUEST"))?);
    }
    command
        .stdin(if interpreter_image.is_some() {
            Stdio::from(input.as_fd().try_clone_to_owned().map_err(io_error)?)
        } else {
            Stdio::null()
        })
        .stdout(Stdio::from(
            log.as_fd().try_clone_to_owned().map_err(io_error)?,
        ))
        .stderr(Stdio::from(
            log.as_fd().try_clone_to_owned().map_err(io_error)?,
        ));
    let mut target = command.spawn().map_err(|_| Error("TARGET_SPAWN_FAILED"))?;
    // Owner loss after grant must also end namespace init. Linux then kills all
    // remaining namespace members, including ordinary detached descendants.
    loop {
        let mut fds = [PollFd::new(&input, PollFlags::IN)];
        poll(
            &mut fds,
            Some(&Timespec {
                tv_sec: 0,
                tv_nsec: 10_000_000,
            }),
        )
        .map_err(|_| Error("PROCESS_OBSERVATION_FAILED"))?;
        if fds[0]
            .revents()
            .intersects(PollFlags::HUP | PollFlags::ERR | PollFlags::NVAL)
        {
            return Err(Error("OWNER_LOST"));
        }
        // Readable bytes belong to the Python worker, not namespace init.
        if fds[0].revents().contains(PollFlags::IN) {
            if interpreter_image.is_none() {
                return Err(Error("UNEXPECTED_GATE_INPUT"));
            }
            thread::sleep(Duration::from_millis(2));
        }
        if let Some(status) = target.try_wait().map_err(io_error)? {
            use std::os::unix::process::ExitStatusExt;
            return Ok(status
                .code()
                .unwrap_or_else(|| 128 + status.signal().unwrap_or(0)));
        }
    }
}

/// Physical cleanup observations, never a task-success or cancellation receipt.
#[derive(Debug)]
pub struct ShutdownReport {
    pub gate_exited: bool,
    pub launcher_reaped: bool,
    pub log_eof: bool,
    pub observation_failed: bool,
    pub discarded_log_bytes: u64,
    pub elapsed: Duration,
}
impl ShutdownReport {
    pub fn quiescent(&self) -> bool {
        self.gate_exited && self.launcher_reaped && self.log_eof && !self.observation_failed
    }
    pub fn as_json(&self) -> Value {
        object!({"state":if self.quiescent() {"QUIESCENT"} else {"SHUTDOWN_UNRESOLVED"},
            "gate_exited":self.gate_exited,"launcher_reaped":self.launcher_reaped,"log_eof":self.log_eof,
            "observation_failed":self.observation_failed,"discarded_log_bytes":self.discarded_log_bytes.to_string(),"elapsed_ms":self.elapsed.as_millis().to_string()})
    }
}

pub struct GatedChild {
    child: Child,
    control: UnixStream,
    process: Value,
    handle: Option<OwnedFd>,
    launch_id: String,
    request: Value,
    deadline: Duration,
    reap: Duration,
    log_cap: usize,
    released: bool,
    released_at: Option<Instant>,
    invocation_deadline: Option<Instant>,
    native_invocation_deadline: Option<flow_store::InvocationDeadline>,
    reaped: bool,
    logs: Vec<u8>,
    log_eof: bool,
    stop_attempted: bool,
    suppress_logs: bool,
    suppressed_log_bytes: usize,
    literal_logs: Option<redaction::LiteralLogs>,
    literal_fallback: bool,
}

/// Constructed only after pidfd-observed init death, launcher wait/reap and log
/// EOF. Neither a worker message nor an exit-shaped log can construct this value.
pub struct ObservedExit {
    launch_id: String,
    process: Value,
    exit_code: Option<i32>,
    signal: Option<i32>,
    logs: Vec<u8>,
    suppressed_log_bytes: Option<usize>,
    literal_counts: Option<(usize, usize)>,
    literal_fallback: bool,
}

impl ObservedExit {
    pub(crate) fn successful(&self) -> bool {
        self.exit_code == Some(0) && self.signal.is_none()
    }
    pub(crate) fn exit_code(&self) -> Option<i32> {
        self.exit_code
    }
    pub(crate) fn logs(&self) -> &[u8] {
        &self.logs
    }
    pub fn commit(self, store: &mut Store<'_>, launch: &LaunchIntent) -> Result<Value, Error> {
        self.commit_inner(store, launch, None)
    }

    pub(crate) fn commit_with_proposal(
        self,
        store: &mut Store<'_>,
        launch: &LaunchIntent,
        admitted: &flow_store::AdmittedTask,
        proposal: &Value,
    ) -> Result<Value, Error> {
        self.commit_inner(store, launch, Some((admitted, proposal)))
    }

    fn commit_inner(
        self,
        store: &mut Store<'_>,
        launch: &LaunchIntent,
        proposal: Option<(&flow_store::AdmittedTask, &Value)>,
    ) -> Result<Value, Error> {
        if self.launch_id != launch.id() {
            return Err(Error("PERMIT_BINDING_MISMATCH"));
        }
        let receipt = match proposal {
            Some((admitted, proposal)) => store.record_task_exit_and_proposal(
                admitted,
                launch,
                proposal,
                &self.process,
                self.exit_code,
                self.signal,
            )?["process_receipt"]
                .clone(),
            None => store.record_launch_exit(launch, &self.process, self.exit_code, self.signal)?,
        };
        let mut result = object!({"exit_code":self.exit_code, "signal":self.signal, "quiescent":true,
            "process":self.process, "log_hex":identity::hex(&self.logs), "receipt":receipt, "replayed":false});
        if let Some(count) = self.suppressed_log_bytes {
            result["log_policy"] = "SECRET_TASK_LOGS_DROPPED".into();
            result["discarded_log_bytes"] = count.to_string().into();
        }
        if let Some((raw, masked)) = self.literal_counts {
            result["log_policy"] = "SECRET_TASK_LOGS_LITERAL_REDACTED".into();
            result["raw_log_bytes"] = (raw + self.suppressed_log_bytes.unwrap_or(0))
                .to_string()
                .into();
            result["retained_log_bytes"] = self.logs.len().to_string().into();
            result["redacted_log_bytes"] = masked.to_string().into();
            result["discarded_log_bytes"] =
                self.suppressed_log_bytes.unwrap_or(0).to_string().into();
            result["log_truncated"] = false.into();
        }
        if self.literal_fallback {
            result["log_fallback_reason"] = "REDACTION_STATE_CAPACITY".into();
        }
        Ok(result)
    }
}

impl GatedChild {
    pub fn spawn(
        executable: &Path,
        launch: &LaunchIntent,
        request: &Value,
        profile: &OperationalProfile,
    ) -> Result<Self, Error> {
        Self::spawn_inner(executable, launch, request, profile, None)
    }

    pub fn spawn_with_stop(
        executable: &Path,
        launch: &LaunchIntent,
        request: &Value,
        profile: &OperationalProfile,
        stop: &std::sync::atomic::AtomicBool,
    ) -> Result<Self, Error> {
        Self::spawn_inner(executable, launch, request, profile, Some(stop))
    }

    fn spawn_inner(
        executable: &Path,
        launch: &LaunchIntent,
        request: &Value,
        profile: &OperationalProfile,
        stop: Option<&std::sync::atomic::AtomicBool>,
    ) -> Result<Self, Error> {
        if stop.is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire)) {
            return Err(Error("LOCAL_TASK_STOP_REQUESTED"));
        }
        validate_request(request)?;
        let file_limit = flow_model::process_limits::file_size_limit(request)?;
        if file_limit != launch.file_size_limit_bytes() {
            return Err(Error("PERMIT_BINDING_MISMATCH"));
        }
        let staging_cap = profile.limit("staging_bytes")? as u64;
        if file_limit.is_some_and(|value| value > staging_cap) {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if let Some(bootstrap) = request.get("bootstrap") {
            crate::python_worker::validate_profile(profile)?;
            let expected_generation = launch.owner_stamp().generation.to_string();
            if bootstrap["binding"]["incarnation"] != launch.owner_stamp().incarnation
                || bootstrap["binding"]["owner_generation"].as_str()
                    != Some(expected_generation.as_str())
                || bootstrap["profile_id"] != profile.profile_id
            {
                return Err(Error("CHANNEL_BINDING_MISMATCH"));
            }
        }
        // Pin this running image through fd 0 across the trusted helper exec.
        // The new user namespace cannot dereference /proc/<owner>/exe. Its own
        // inherited /proc/self/fd/0 is accessible and cannot race a pathname swap.
        let image = File::open("/proc/self/exe")
            .map_err(|error| io_error_at("running-executable-open", error))?;
        let running = image
            .metadata()
            .map_err(|error| io_error_at("running-executable-metadata", error))?;
        let selected = fs::metadata(executable)
            .map_err(|error| io_error_at("selected-executable-metadata", error))?;
        if (running.dev(), running.ino()) != (selected.dev(), selected.ino()) {
            return Err(Error("GATE_IDENTITY_MISMATCH"));
        }
        if profile.limit("ipc_frame_bytes")? != FRAME_CAP {
            return Err(Error("UNSUPPORTED_PROFILE"));
        }
        let helper: Value =
            serde_json::from_slice(include_bytes!("../../../contracts/namespace-helper.json"))
                .map_err(|_| Error("INVALID_HELPER_CONTRACT"))?;
        let helper_path = helper["path"]
            .as_str()
            .ok_or(Error("INVALID_HELPER_CONTRACT"))?;
        let mut helper_image =
            File::open(helper_path).map_err(|error| io_error_at("namespace-helper-open", error))?;
        let mut helper_bytes = Vec::new();
        (&mut helper_image)
            .take(4 * 1024 * 1024 + 1)
            .read_to_end(&mut helper_bytes)
            .map_err(|error| io_error_at("namespace-helper-read", error))?;
        if helper_bytes.len() > 4 * 1024 * 1024 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if identity::blob_digest(&helper_bytes)
            != format!(
                "sha256:{}",
                helper["sha256"]
                    .as_str()
                    .ok_or(Error("INVALID_HELPER_CONTRACT"))?
            )
        {
            return Err(Error("HELPER_IDENTITY_MISMATCH"));
        }
        let handshake = Duration::from_millis(profile.limit("handshake_timeout_ms")? as u64);
        let deadline = Duration::from_millis(profile.limit("task_deadline_ms")? as u64);
        let reap = Duration::from_millis(profile.limit("force_reap_ms")? as u64);
        for bound in [handshake, deadline, reap] {
            if bound.is_zero() || Instant::now().checked_add(bound).is_none() {
                return Err(Error("INVALID_PROFILE"));
            }
        }
        let log_cap = profile
            .limit("log_memory_bytes")?
            .min(profile.limit("log_spool_bytes")?);
        let (control, gate) = UnixStream::pair().map_err(io_error)?;
        control
            .set_read_timeout(Some(handshake))
            .map_err(io_error)?;
        control
            .set_write_timeout(Some(handshake))
            .map_err(io_error)?;
        // Execute the same opened helper whose bytes were checked. CLOEXEC may
        // close this fd after ELF loading; only the gate image uses inherited 0.
        let child = Command::new(format!("/proc/self/fd/{}", helper_image.as_raw_fd()))
            .args([
                "--user",
                "--map-root-user",
                "--pid",
                "--fork",
                "--kill-child=KILL",
            ])
            .arg("--")
            .arg("/proc/self/fd/0")
            .arg("__native_gate")
            .env_clear()
            .stdin(Stdio::from(image))
            .stdout(Stdio::from(OwnedFd::from(gate)))
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|_| Error("GATE_SPAWN_FAILED"))?;
        let mut child = Self {
            child,
            control,
            process: Value::Null,
            handle: None,
            launch_id: launch.id().to_owned(),
            request: request.clone(),
            deadline,
            reap,
            log_cap,
            released: false,
            released_at: None,
            invocation_deadline: None,
            native_invocation_deadline: None,
            reaped: false,
            logs: Vec::new(),
            log_eof: false,
            stop_attempted: false,
            suppress_logs: false,
            suppressed_log_bytes: 0,
            literal_logs: None,
            literal_fallback: false,
        };
        let ready = (|| {
            let handshake_deadline = Instant::now()
                .checked_add(handshake)
                .ok_or(Error("INVALID_PROFILE"))?;
            let mut pid_bytes = [0; 4];
            let mut remaining = pid_bytes.as_mut_slice();
            while !remaining.is_empty() {
                if stop.is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire)) {
                    return Err(Error("LOCAL_TASK_STOP_REQUESTED"));
                }
                let left = handshake_deadline
                    .checked_duration_since(Instant::now())
                    .filter(|d| !d.is_zero())
                    .ok_or(Error("GATE_HANDSHAKE_FAILED"))?;
                child
                    .control
                    .set_read_timeout(Some(if stop.is_some() {
                        left.min(Duration::from_millis(10))
                    } else {
                        left
                    }))
                    .map_err(io_error)?;
                match child.control.read(remaining) {
                    Ok(0) => return Err(Error("GATE_HANDSHAKE_FAILED")),
                    Ok(count) => remaining = &mut remaining[count..],
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
                    Err(error)
                        if stop.is_some()
                            && matches!(
                                error.kind(),
                                io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                            ) => {}
                    Err(_) => return Err(Error("GATE_HANDSHAKE_FAILED")),
                }
            }
            let pid = u32::from_be_bytes(pid_bytes);
            child.handle = Some(open_pid(pid)?);
            let (_, start, parent) = proc_stat(&pid.to_string())?;
            let containment = namespace(&pid.to_string())?;
            if parent != child.child.id()
                || containment == namespace("self")?
                || exited(
                    child
                        .handle
                        .as_ref()
                        .ok_or(Error("PROCESS_IDENTITY_LOST"))?,
                )?
            {
                return Err(Error("CONTAINMENT_REQUIRED"));
            }
            let mut nonce = [0; 16];
            File::open("/dev/urandom")
                .map_err(io_error)?
                .read_exact(&mut nonce)
                .map_err(io_error)?;
            let channel_id = if let Some(bootstrap) = request.get("bootstrap") {
                bootstrap["binding"]["channel_id"]
                    .as_str()
                    .ok_or(Error("INVALID_CHANNEL_BINDING"))?
                    .to_owned()
            } else {
                format!("channel:r128:{}", identity::hex(&nonce))
            };
            child.process = object!({"pid":pid.to_string(), "start_ticks":start, "boot_id":boot()?, "containment":containment, "channel_id":channel_id});
            let log = child.child.stderr.as_ref().ok_or(Error("SUPERVISOR_IO"))?;
            let flags = rustix::fs::fcntl_getfl(log).map_err(|_| Error("SUPERVISOR_IO"))?;
            rustix::fs::fcntl_setfl(log, flags | rustix::fs::OFlags::NONBLOCK)
                .map_err(|_| Error("SUPERVISOR_IO"))?;
            Ok(())
        })();
        if let Err(error) = ready {
            return Err(child.abort_error(error));
        }
        if stop.is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire)) {
            return Err(child.abort_error(Error("LOCAL_TASK_STOP_REQUESTED")));
        }
        Ok(child)
    }

    pub fn process(&self) -> &Value {
        &self.process
    }

    pub fn launcher_pid(&self) -> u32 {
        self.child.id()
    }

    pub(crate) fn bootstrap_channel(&self) -> Result<(UnixStream, Value, Instant), Error> {
        let config = self
            .request
            .get("bootstrap")
            .ok_or(Error("INVALID_BOOTSTRAP"))?;
        if !self.released || config["binding"]["channel_id"] != self.process["channel_id"] {
            return Err(Error("INVALID_LAUNCH_TRANSITION"));
        }
        let deadline = self.effective_deadline()?;
        Ok((
            self.control.try_clone().map_err(io_error)?,
            config.clone(),
            deadline,
        ))
    }

    pub(crate) fn python_location(&self) -> Result<Value, Error> {
        crate::python_location::Location::from_request(&self.request)?.hello()
    }

    /// Consumes the nonserializable permit. The request and process identity are
    /// checked against committed state before any release byte reaches the gate.
    pub fn release(&mut self, permit: CommittedPermit<'_, '_>) -> Result<(), Error> {
        self.release_with_optional_stop(permit, None)
    }

    pub fn release_with_stop(
        &mut self,
        permit: CommittedPermit<'_, '_>,
        stop: &std::sync::atomic::AtomicBool,
    ) -> Result<(), Error> {
        self.release_with_optional_stop(permit, Some(stop))
    }

    fn release_with_optional_stop(
        &mut self,
        permit: CommittedPermit<'_, '_>,
        stop: Option<&std::sync::atomic::AtomicBool>,
    ) -> Result<(), Error> {
        match self.release_inner(permit, stop) {
            Ok(()) => Ok(()),
            Err(error) => Err(self.abort_error(error)),
        }
    }

    fn release_inner(
        &mut self,
        permit: CommittedPermit<'_, '_>,
        stop: Option<&std::sync::atomic::AtomicBool>,
    ) -> Result<(), Error> {
        if self.released {
            return Err(Error("INVALID_LAUNCH_TRANSITION"));
        }
        permit.authorizes(&self.launch_id, &self.request, &self.process)?;
        self.invocation_deadline = Some(permit.deadline()?);
        self.native_invocation_deadline = permit.invocation_deadline()?;
        let body = identity::canonical(&self.request, limits())?;
        self.released_at = Some(Instant::now());
        let deadline = self.effective_deadline()?;
        for packet in [&(body.len() as u32).to_be_bytes()[..], body.as_slice()] {
            let mut bytes = packet;
            while !bytes.is_empty() {
                self.check_invocation_deadline()?;
                if stop.is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire)) {
                    return Err(Error("LOCAL_TASK_STOP_REQUESTED"));
                }
                let left = deadline
                    .checked_duration_since(Instant::now())
                    .filter(|d| !d.is_zero())
                    .ok_or(Error("TASK_DEADLINE"))?;
                self.control
                    .set_write_timeout(Some(
                        if stop.is_some() || self.native_invocation_deadline.is_some() {
                            left.min(Duration::from_millis(10))
                        } else {
                            left
                        },
                    ))
                    .map_err(io_error)?;
                match self.control.write(bytes) {
                    Ok(0) => return Err(Error("SUPERVISOR_IO")),
                    Ok(n) => bytes = &bytes[n..],
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
                    Err(error)
                        if (stop.is_some() || self.native_invocation_deadline.is_some())
                            && matches!(
                                error.kind(),
                                io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
                            ) => {}
                    Err(error) => return Err(io_error(error)),
                }
            }
        }
        if let Some(limit) = flow_model::process_limits::file_size_limit(&self.request)? {
            let mut ack = [0u8; 9];
            let mut pending = ack.as_mut_slice();
            while !pending.is_empty() {
                self.check_invocation_deadline()?;
                if stop.is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire)) {
                    return Err(Error("LOCAL_TASK_STOP_REQUESTED"));
                }
                let left = deadline
                    .checked_duration_since(Instant::now())
                    .filter(|value| !value.is_zero())
                    .ok_or(Error("TASK_DEADLINE"))?;
                self.control
                    .set_read_timeout(Some(
                        if stop.is_some() || self.native_invocation_deadline.is_some() {
                            left.min(Duration::from_millis(10))
                        } else {
                            left
                        },
                    ))
                    .map_err(io_error)?;
                match self.control.read(pending) {
                    Ok(0) => return Err(Error("FILE_SIZE_LIMIT_UNAVAILABLE")),
                    Ok(count) => pending = &mut pending[count..],
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
                    Err(error)
                        if (stop.is_some() || self.native_invocation_deadline.is_some())
                            && matches!(
                                error.kind(),
                                io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
                            ) => {}
                    Err(error)
                        if matches!(
                            error.kind(),
                            io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
                        ) =>
                    {
                        return Err(Error("TASK_DEADLINE"));
                    }
                    Err(error) => return Err(io_error(error)),
                }
            }
            if ack[0] != 0
                || u64::from_be_bytes(ack[1..].try_into().map_err(|_| Error("SUPERVISOR_IO"))?)
                    != limit
            {
                return Err(Error("FILE_SIZE_LIMIT_UNAVAILABLE"));
            }
        }
        if stop.is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire)) {
            return Err(Error("LOCAL_TASK_STOP_REQUESTED"));
        }
        self.released = true;
        self.check_invocation_deadline()?;
        Ok(())
    }

    /// Narrow capture to a checked task reservation before releasing the gate.
    /// This never enlarges profile limits or forgets bytes already captured.
    pub fn restrict_log_capture(&mut self, bytes: usize) -> Result<(), Error> {
        if self.released {
            return Err(Error("INVALID_LAUNCH_TRANSITION"));
        }
        if bytes > self.log_cap || self.logs.len().max(self.suppressed_log_bytes) > bytes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        self.log_cap = bytes;
        Ok(())
    }

    /// Drain a bounded chunk while a protocol peer may be backpressured on logs.
    pub(crate) fn suppress_secret_logs(&mut self) {
        self.suppress_logs = true;
        self.suppressed_log_bytes = self.logs.len();
        self.logs.fill(0);
        self.logs.clear();
    }

    pub(crate) fn retain_literal_secret_logs(
        &mut self,
        secrets: crate::secrets::ResolvedSecrets,
        cap: usize,
        trusted: bool,
    ) -> crate::secrets::OrdinarySecrets {
        match redaction::LiteralLogs::prepare(secrets, cap, trusted) {
            Ok(logs) => {
                let owner = crate::secrets::OrdinarySecrets::Shared(logs.owner());
                self.literal_logs = Some(logs);
                owner
            }
            Err(secrets) => {
                self.literal_fallback = true;
                crate::secrets::OrdinarySecrets::Owned(secrets)
            }
        }
    }

    pub(crate) fn pump_logs(&mut self) -> Result<(), Error> {
        if self.log_eof {
            return Ok(());
        }
        let redaction_deadline = if self.literal_logs.is_some() {
            Some(self.effective_deadline()?)
        } else {
            None
        };
        let mut buffer = [0; 4096];
        match self
            .child
            .stderr
            .as_mut()
            .ok_or(Error("SUPERVISOR_IO"))?
            .read(&mut buffer)
        {
            Ok(0) => {
                self.log_eof = true;
                if let Some(redactor) = &mut self.literal_logs {
                    redactor.finish(&mut self.logs);
                }
            }
            Ok(count) => {
                if let Some(redactor) = &mut self.literal_logs {
                    if count
                        > self
                            .log_cap
                            .saturating_sub(redactor.raw.saturating_add(self.suppressed_log_bytes))
                    {
                        buffer.fill(0);
                        return Err(Error("RESOURCE_LIMIT"));
                    }
                    // Fixed reservation precedes retention, including terminal tail.
                    if self.logs.capacity() < self.log_cap
                        && self
                            .logs
                            .try_reserve_exact(self.log_cap - self.logs.len())
                            .is_err()
                    {
                        buffer.fill(0);
                        return Err(Error("RESOURCE_LIMIT"));
                    }
                    let result =
                        redactor.push(&buffer[..count], &mut self.logs, redaction_deadline);
                    buffer.fill(0);
                    return result;
                }
                if self.suppress_logs {
                    buffer.fill(0);
                    self.suppressed_log_bytes = self.suppressed_log_bytes.saturating_add(count);
                    if self.suppressed_log_bytes > self.log_cap {
                        return Err(Error("RESOURCE_LIMIT"));
                    }
                    return Ok(());
                }
                if self.logs.len() + count > self.log_cap {
                    return Err(Error("RESOURCE_LIMIT"));
                }
                self.logs.extend_from_slice(&buffer[..count]);
            }
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) => {}
            Err(error) => return Err(io_error(error)),
        }
        Ok(())
    }

    pub(crate) fn check_invocation_deadline(&self) -> Result<(), Error> {
        if let Some(monitor) = &self.native_invocation_deadline {
            monitor.check()?;
        }
        Ok(())
    }

    pub fn wait(mut self) -> Result<ObservedExit, Error> {
        match self.observe_exit() {
            Ok(exit) => Ok(exit),
            Err(error) => Err(self.abort_error(error)),
        }
    }

    pub(crate) fn observe_exit(&mut self) -> Result<ObservedExit, Error> {
        self.observe_exit_until(self.effective_deadline()?)
    }

    fn effective_deadline(&self) -> Result<Instant, Error> {
        self.check_invocation_deadline()?;
        let task = self
            .released_at
            .ok_or(Error("INVALID_LAUNCH_TRANSITION"))?
            .checked_add(self.deadline)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(self
            .invocation_deadline
            .map_or(task, |owner| owner.min(task)))
    }

    pub(crate) fn observe_exit_until(&mut self, outer: Instant) -> Result<ObservedExit, Error> {
        self.observe_exit_until_or_stop(outer, None)
    }

    pub(crate) fn observe_exit_until_or_stop(
        &mut self,
        outer: Instant,
        stop: Option<&std::sync::atomic::AtomicBool>,
    ) -> Result<ObservedExit, Error> {
        self.observe_exit_until_or_stop_and_check(outer, stop, || Ok(()))
    }

    pub(crate) fn observe_exit_until_or_stop_and_check(
        &mut self,
        outer: Instant,
        stop: Option<&std::sync::atomic::AtomicBool>,
        mut check: impl FnMut() -> Result<(), Error>,
    ) -> Result<ObservedExit, Error> {
        if !self.released {
            return Err(Error("INVALID_LAUNCH_TRANSITION"));
        }
        let deadline = self.effective_deadline()?.min(outer);
        let mut status = None;
        loop {
            self.check_invocation_deadline()?;
            check()?;
            if stop.is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire)) {
                return Err(Error("LOCAL_TASK_STOP_REQUESTED"));
            }
            self.pump_logs()?;
            if status.is_none() {
                status = self.child.try_wait().map_err(io_error)?;
            }
            if let Some(status) = status
                && self.log_eof
                && exited(self.handle.as_ref().ok_or(Error("PROCESS_IDENTITY_LOST"))?)?
            {
                self.reaped = true;
                use std::os::unix::process::ExitStatusExt;
                return Ok(ObservedExit {
                    launch_id: self.launch_id.clone(),
                    process: self.process.clone(),
                    exit_code: status.code(),
                    signal: status.signal(),
                    logs: std::mem::take(&mut self.logs),
                    suppressed_log_bytes: self.suppress_logs.then_some(self.suppressed_log_bytes),
                    literal_counts: self
                        .literal_logs
                        .as_ref()
                        .map(|logs| (logs.raw, logs.masked)),
                    literal_fallback: self.literal_fallback,
                });
            }
            if Instant::now() >= deadline {
                return Err(Error("TASK_DEADLINE"));
            }
            thread::sleep(Duration::from_millis(2));
        }
    }

    /// Force-stop an aborted lane under a finite policy and observe each cleanup
    /// predicate independently. No task completion or reservation is fabricated.
    pub fn stop(&mut self) -> ShutdownReport {
        // No pending raw bytes may escape through abort diagnostics or Drop.
        self.literal_logs = None;
        self.stop_attempted = true;
        let started = Instant::now();
        let mut report = ShutdownReport {
            gate_exited: self.reaped,
            launcher_reaped: self.reaped,
            log_eof: self.log_eof,
            observation_failed: false,
            discarded_log_bytes: 0,
            elapsed: Duration::ZERO,
        };
        if self.reaped {
            return report;
        }
        let _ = self.control.shutdown(std::net::Shutdown::Both);
        if let Some(handle) = &self.handle {
            let _ = pidfd_send_signal(handle, Signal::KILL);
        }
        let _ = self.child.kill();
        let log_nonblocking = self.child.stderr.as_ref().is_some_and(|log| {
            rustix::fs::fcntl_getfl(log)
                .and_then(|flags| {
                    rustix::fs::fcntl_setfl(log, flags | rustix::fs::OFlags::NONBLOCK)
                })
                .is_ok()
        });
        if !log_nonblocking {
            report.observation_failed = true;
        }
        let deadline = started.checked_add(self.reap).unwrap_or(started);
        loop {
            if !report.launcher_reaped {
                match self.child.try_wait() {
                    Ok(Some(_)) => report.launcher_reaped = true,
                    Ok(None) => (),
                    Err(_) => report.observation_failed = true,
                }
            }
            if !report.gate_exited
                && let Some(handle) = &self.handle
            {
                match exited(handle) {
                    Ok(dead) => report.gate_exited = dead,
                    Err(_) => report.observation_failed = true,
                }
            }
            if !report.log_eof && log_nonblocking {
                let mut bytes = [0; 4096];
                match self.child.stderr.as_mut().map(|log| log.read(&mut bytes)) {
                    Some(Ok(0)) => {
                        report.log_eof = true;
                        self.log_eof = true;
                    }
                    Some(Ok(count)) => {
                        report.discarded_log_bytes =
                            report.discarded_log_bytes.saturating_add(count as u64);
                        bytes.fill(0);
                    }
                    Some(Err(error))
                        if matches!(
                            error.kind(),
                            io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                        ) => {}
                    _ => report.observation_failed = true,
                }
            }
            if report.quiescent() {
                self.reaped = true;
                break;
            }
            if Instant::now() >= deadline {
                break;
            }
            thread::sleep(Duration::from_millis(2));
        }
        report.elapsed = started.elapsed();
        report
    }

    pub(crate) fn abort_error(&mut self, error: Error) -> Error {
        if self.stop().quiescent() {
            error
        } else {
            Error("SHUTDOWN_UNRESOLVED")
        }
    }
}

impl Drop for GatedChild {
    fn drop(&mut self) {
        if self.reaped || self.stop_attempted {
            return;
        }
        let _ = self.stop();
        // Drop cannot return observations. Callers needing a disposition use
        // stop/abort_error; every unresolved launch retains its durable barrier.
    }
}

/// Reopen an observed identity for a separate death witness. A changed boot or
/// reused PID is unresolved; no PID-only timeout is accepted as proof of death.
pub fn observe_death(process: &Value, timeout: Duration) -> Result<(), Error> {
    if process["boot_id"] != boot()? {
        return Err(Error("PROCESS_IDENTITY_LOST"));
    }
    let pid: u32 = process["pid"]
        .as_str()
        .and_then(|s| s.parse().ok())
        .ok_or(Error("PROCESS_IDENTITY_LOST"))?;
    match fs::metadata(format!("/proc/{pid}")) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(io_error(error)),
        Ok(_) => {}
    }
    // The process may be reaped after the /proc check, before the handle
    // opens or before its stat is read. A pid can only be reused after the
    // observed process is gone, so a vanished pid or an exited handle whose
    // stat is unreadable is the observed death, not a lost identity.
    let handle =
        match Pid::from_raw(i32::try_from(pid).map_err(|_| Error("PROCESS_IDENTITY_LOST"))?) {
            Some(raw) => match pidfd_open(raw, PidfdFlags::empty()) {
                Err(rustix::io::Errno::SRCH) => return Ok(()),
                opened => opened.map_err(|_| Error("PROCESS_IDENTITY_LOST"))?,
            },
            None => return Err(Error("PROCESS_IDENTITY_LOST")),
        };
    let start = match proc_stat(&pid.to_string()) {
        Ok((_, start, _)) => start,
        Err(_) if exited(&handle)? => return Ok(()),
        Err(error) => return Err(error),
    };
    if process["start_ticks"] != start {
        return Err(Error("PROCESS_IDENTITY_LOST"));
    }
    let end = Instant::now()
        .checked_add(timeout)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    while Instant::now() < end {
        if exited(&handle)? {
            return Ok(());
        }
        thread::sleep(Duration::from_millis(2));
    }
    Err(Error("SHUTDOWN_UNRESOLVED"))
}
