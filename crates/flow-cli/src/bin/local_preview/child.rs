//! One EOF-delimited JSON frame in each direction, with optional owned stages.

use super::{
    Error, Result,
    wire::{
        AttemptReply, MAX_REPLY_BYTES, MAX_REQUEST_BYTES, MAX_RUN_BYTES, Plan, Request, WireValue,
        parse_reply,
    },
};
use rustix::{
    fs::{OFlags, fcntl_getfl, fcntl_setfl},
    net::{SendAncillaryBuffer, SendAncillaryMessage, SendFlags, sendmsg},
    process::{Pid, Signal, WaitId, WaitIdOptions, kill_process_group, waitid},
};
use std::{
    collections::BTreeMap,
    io::{self, IoSlice, PipeWriter, Read, Write},
    mem::MaybeUninit,
    net::Shutdown,
    os::{
        fd::{AsFd, OwnedFd},
        unix::{net::UnixStream, process::CommandExt},
    },
    path::Path,
    process::{Child, ChildStdin, Command, Stdio},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

pub const LEASE_MS: u32 = 35_000;
pub(super) const LEASE_MARGIN_MS: u32 = 5_000;
const TICK: Duration = Duration::from_millis(5);
const WORKER_MODULE: &str = "rflow._local_worker";
const PIPE_LIMIT: Duration = Duration::from_secs(5);
const REAP_GRACE: Duration = Duration::from_millis(100);
pub(super) const MAX_STAGE_INPUTS: usize = 64;
const MAX_STAGE_FDS: usize = MAX_STAGE_INPUTS + 1;
const STAGE_ARG: &str = "--attempt-descriptors";
#[cfg(test)]
const TYPED_CONFIG_MODULE: &str = "rflow._local_config_worker";
#[cfg(test)]
pub(super) const CONFIG_BATCH: &str = "RUSTFLOW_CONFIG_BATCH_SIZE";
#[cfg(test)]
pub(super) const CONFIG_TOKEN: &str = "RUSTFLOW_SECRET_CONFIG_TOKEN";

#[path = "authored_deferral.rs"]
pub(super) mod authored_deferral;
#[cfg(all(test, feature = "sqlite-deferral-worker-test"))]
#[path = "ordinary_deferral_worker.rs"]
mod ordinary_deferral_worker;

#[path = "trusted_launch.rs"]
mod trusted_launch;
pub(super) use trusted_launch::TrustedLaunch;

#[cfg(test)]
#[path = "deployment_exchange_fixture.rs"]
mod deployment_exchange_fixture;
#[cfg(test)]
pub(super) use deployment_exchange_fixture::DeploymentExchange;

#[derive(Clone, Copy)]
pub(super) enum Launch<'a> {
    Direct(&'a Path),
    ObjectCheckpoint {
        python: &'a Path,
        checkpoint: Option<&'a [u8]>,
    },
    #[cfg(test)]
    TypedConfig(&'a ConfigLauncher<'a>),
    AuthoredCheckpoint {
        python: &'a Path,
        package: &'a Path,
    },
    #[allow(dead_code, reason = "internal launch choice; no public selector")]
    Trusted {
        provisioned: &'a TrustedLaunch<'a>,
        task_python: &'a Path,
    },
    #[cfg(test)]
    DeploymentFixture(&'a DeploymentExchange),
}

/// Independently provisioned by the private fixture owner. No generic env
/// overrides or caller-supplied module. The venv and SDK must be owner-trusted.
#[cfg(test)]
pub(super) struct ConfigLauncher<'a> {
    python: &'a Path,
    batch: &'a std::ffi::OsStr,
    token: &'a std::ffi::OsStr,
}

#[cfg(test)]
impl<'a> ConfigLauncher<'a> {
    pub(super) fn new(
        python: &'a Path,
        batch: &'a std::ffi::OsStr,
        token: &'a std::ffi::OsStr,
    ) -> Result<Self> {
        if !python.is_absolute()
            || !python.is_file()
            || [batch, token].into_iter().any(|value| {
                let bytes = value.as_encoded_bytes();
                bytes.len() > 4096 || bytes.contains(&0)
            })
        {
            return Err(Error::Contract);
        }
        Ok(Self {
            python,
            batch,
            token,
        })
    }

    pub(super) fn run(
        &self,
        frame: &[u8],
        started: Instant,
        lease_until_ms: i64,
    ) -> Result<AttemptReply> {
        let deadline = Deadline::for_claim(started, lease_until_ms);
        parse_reply(&exchange(
            Launch::TypedConfig(self),
            TYPED_CONFIG_MODULE,
            frame,
            Vec::new(),
            || deadline.live(),
            Some(PIPE_LIMIT),
        )?)
    }
}

struct Deadline {
    local: Instant,
    unix_ms: i64,
}

impl Deadline {
    fn for_claim(started: Instant, lease_until_ms: i64) -> Self {
        Self {
            local: started + Duration::from_millis(u64::from(LEASE_MS - LEASE_MARGIN_MS)),
            unix_ms: lease_until_ms
                .saturating_sub(i64::from(LEASE_MARGIN_MS))
                .max(0),
        }
    }

    fn live(&self) -> bool {
        Instant::now() < self.local
            && SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .is_ok_and(|elapsed| elapsed.as_millis() < self.unix_ms as u128)
    }
}

enum Ownership {
    Direct,
    Trusted(PipeWriter),
}

struct Process {
    child: Child,
    pid: Pid,
    ownership: Option<Ownership>,
    reaped: bool,
}

impl Process {
    fn observe_reap(&mut self) -> bool {
        let until = Instant::now() + REAP_GRACE;
        loop {
            match self.child.try_wait() {
                Ok(Some(_)) => return true,
                Ok(None) if Instant::now() < until => thread::sleep(TICK),
                _ => return false,
            }
        }
    }

    fn signal_group_if_direct(&self) {
        if matches!(self.ownership, Some(Ownership::Direct)) {
            // Not yet reaped, so the group leader PID cannot be recycled.
            let _ = kill_process_group(self.pid, Signal::KILL);
        }
    }

    fn completed(&mut self) -> Result<Option<bool>> {
        if waitid(
            WaitId::Pid(self.pid),
            WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT,
        )
        .map_err(|_| Error::Child)?
        .is_none()
        {
            return Ok(None);
        }
        // Still unreaped: direct launch can safely signal its process group.
        // Trusted launch instead observes the wrapper waiting for PID 1.
        self.signal_group_if_direct();
        let status = self.child.wait();
        self.reaped = true;
        Ok(Some(status.map_err(|_| Error::Child)?.success()))
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if self.reaped {
            return;
        }
        self.signal_group_if_direct();
        if let Some(Ownership::Trusted(owner)) = self.ownership.take() {
            drop(owner); // ask PID 1 to tear down; never signal a mapped task PID
            if self.observe_reap() {
                return;
            }
            // Fall back only to killing the *owned wrapper*, not to direct exec.
            // unshare --kill-child requests PID 1 termination on wrapper death.
        }
        let _ = self.child.kill();
        self.observe_reap(); // bounded wrapper observation, not a stop receipt
    }
}

fn nonblock(fd: impl AsFd) -> Result<()> {
    let flags = fcntl_getfl(&fd).map_err(|_| Error::Child)?;
    fcntl_setfl(fd, flags | OFlags::NONBLOCK).map_err(|_| Error::Child)
}

#[cfg(test)]
pub fn run(
    python: &Path,
    request: &Request<'_>,
    claim_started: Instant,
    lease_until_ms: i64,
) -> Result<AttemptReply> {
    run_launched(
        Launch::Direct(python),
        request,
        Vec::new(),
        claim_started,
        lease_until_ms,
    )
}

pub(super) fn run_launched(
    launch: Launch<'_>,
    request: &Request<'_>,
    stages: Vec<OwnedFd>,
    claim_started: Instant,
    lease_until_ms: i64,
) -> Result<AttemptReply> {
    let deadline = Deadline::for_claim(claim_started, lease_until_ms);
    run_with(launch, request, stages, || deadline.live(), None)
}

pub(super) fn run_renewed(
    launch: Launch<'_>,
    request: &Request<'_>,
    stages: Vec<OwnedFd>,
    lease: &super::lease::Watch,
) -> Result<AttemptReply> {
    within_task_budget(lease, |live| {
        run_with(launch, request, stages, live, Some(PIPE_LIMIT))
    })
}

/// Bound one renewed child exchange by the plan's task budget, separate from
/// the renewed lease and the per-pipe budget the exchange applies itself.
pub(super) fn within_task_budget<T>(
    lease: &super::lease::Watch,
    exchange: impl FnOnce(&dyn Fn() -> bool) -> Result<T>,
) -> Result<T> {
    let budget = Duration::from_millis(u64::from(lease.budgets().task_ms));
    let supervised_until = Instant::now() + budget;
    match exchange(&|| Instant::now() < supervised_until && lease.check().is_ok()) {
        // The exchange ended because the task budget elapsed while the lease
        // was still held: the process group was killed by the exchange.
        Err(Error::Child) if Instant::now() >= supervised_until && lease.check().is_ok() => {
            Err(Error::TaskBudget)
        }
        result => result,
    }
}

/// Fixed provider work cutoff. Never permits direct task execution under the
/// trusted caller's identity, or substitutes a refreshed transport deadline.
pub(super) fn run_provider(
    launch: Launch<'_>,
    request: &Request<'_>,
    stages: Vec<OwnedFd>,
    live: impl Fn() -> bool,
) -> Result<AttemptReply> {
    if matches!(launch, Launch::Direct(_) | Launch::ObjectCheckpoint { .. }) {
        return Err(Error::Child);
    }
    #[cfg(test)]
    if matches!(launch, Launch::TypedConfig(_)) {
        return Err(Error::Child);
    }
    run_with(launch, request, stages, live, Some(PIPE_LIMIT))
}

fn run_with(
    launch: Launch<'_>,
    request: &Request<'_>,
    stages: Vec<OwnedFd>,
    live: impl Fn() -> bool,
    pipe_limit: Option<Duration>,
) -> Result<AttemptReply> {
    let dense = match &request.object_io {
        None => stages.is_empty(),
        Some(io) => {
            io.inputs.len() <= MAX_STAGE_INPUTS
                && stages.len()
                    == io.inputs.len() + usize::from(io.output.is_some()) + io.outputs.len()
                && (io.outputs.is_empty()
                    || (io.outputs.len() == 2
                        && io.inputs.is_empty()
                        && io.output.is_none()
                        && io
                            .outputs
                            .values()
                            .enumerate()
                            .all(|(slot, file)| file.slot == slot && file.size.is_none())))
                && io.inputs.values().enumerate().all(|(slot, file)| {
                    file.slot == slot && file.size.is_some_and(|size| size <= file.codec.max_bytes)
                })
                && io
                    .output
                    .as_ref()
                    .is_none_or(|file| file.slot == io.inputs.len() && file.size.is_none())
        }
    };
    if !dense {
        return Err(Error::Child);
    }
    let frame = match launch {
        Launch::ObjectCheckpoint { checkpoint, .. } => {
            #[derive(serde::Serialize)]
            struct CheckpointRequest<'a> {
                #[serde(flatten)]
                request: &'a Request<'a>,
                object_checkpoint: String,
            }
            if request.object_io.is_none() {
                return Err(Error::Child);
            }
            serde_json::to_vec(&CheckpointRequest {
                request,
                object_checkpoint: checkpoint
                    .map_or_else(|| "first".into(), flow_model::identity::hex),
            })
        }
        _ => serde_json::to_vec(request),
    }
    .map_err(|_| Error::Child)?;
    let batch = request
        .requested_assets
        .unwrap_or(request.materialization_assets);
    let reply = exchange(
        launch,
        "rflow._local_worker",
        &frame,
        stages,
        live,
        pipe_limit,
    )?;
    if let Some(slots) = request.materialization_slots {
        return super::wire::parse_mapped_slots_reply(&reply, slots);
    }
    let reply = if matches!(
        launch,
        Launch::ObjectCheckpoint {
            checkpoint: None,
            ..
        }
    ) {
        super::wire::parse_checkpoint_reply(&reply)
    } else {
        parse_reply(&reply)
    }?;
    // A recorded-asset request admits only its recorded reply (keys and
    // check names are matched with the pin when the proposal is built) or
    // an ordinary failure; nothing else admits a recorded reply.
    if let Some(recorded) = &request.recorded_assets {
        return match reply {
            AttemptReply::Recorded(outputs, checks)
                if outputs.keys().all(|key| recorded.assets.contains(key))
                    && checks
                        .keys()
                        .all(|name| recorded.checks.contains(&name.as_str())) =>
            {
                Ok(AttemptReply::Recorded(outputs, checks))
            }
            reply @ (AttemptReply::Failed | AttemptReply::ResourceFailed(_)) => Ok(reply),
            reply @ AttemptReply::ObjectFailed(
                flow_model::ordinary_object::ObjectFailure::Decode
                | flow_model::ordinary_object::ObjectFailure::InputRead,
            ) if request
                .object_io
                .as_ref()
                .is_some_and(|io| !io.inputs.is_empty()) =>
            {
                Ok(reply)
            }
            _ => Err(Error::Child),
        };
    }
    if matches!(reply, AttemptReply::Recorded(..)) {
        return Err(Error::Child);
    }
    match reply {
        AttemptReply::NamedObjects(sizes) => {
            let io = request.object_io.as_ref().ok_or(Error::Child)?;
            if !sizes
                .keys()
                .map(String::as_str)
                .eq(io.outputs.keys().copied())
            {
                return Err(Error::Child);
            }
            if sizes
                .iter()
                .any(|(slot, size)| *size > io.outputs[slot.as_str()].codec.max_bytes)
            {
                return Ok(AttemptReply::ObjectFailed(
                    flow_model::ordinary_object::ObjectFailure::SizeLimit,
                ));
            }
            Ok(AttemptReply::NamedObjects(sizes))
        }
        AttemptReply::Object(size) => {
            let output = request
                .object_io
                .as_ref()
                .and_then(|io| io.output.as_ref())
                .ok_or(Error::Child)?;
            Ok(if size > output.codec.max_bytes {
                AttemptReply::ObjectFailed(flow_model::ordinary_object::ObjectFailure::SizeLimit)
            } else {
                AttemptReply::Object(size)
            })
        }
        reply @ AttemptReply::ObjectFailed(stage)
            if request.object_io.as_ref().is_some_and(|io| match stage {
                flow_model::ordinary_object::ObjectFailure::Decode
                | flow_model::ordinary_object::ObjectFailure::InputRead => !io.inputs.is_empty(),
                _ => io.output.is_some() || !io.outputs.is_empty(),
            }) =>
        {
            Ok(reply)
        }
        AttemptReply::ObjectFailed(_) => Err(Error::Child),
        AttemptReply::Succeeded(_)
            if request
                .object_io
                .as_ref()
                .is_some_and(|io| io.output.is_some() || !io.outputs.is_empty()) =>
        {
            Err(Error::Child)
        }
        AttemptReply::Mixed {
            asset,
            empty_asset,
            bytes,
        } if request.artifacts
            && request.empty_asset == Some(empty_asset.as_str())
            && batch.len() == 2
            && batch.contains(&asset)
            && batch.contains(&empty_asset) =>
        {
            Ok(AttemptReply::Mixed {
                asset,
                empty_asset,
                bytes,
            })
        }
        AttemptReply::Mixed { .. } => Err(Error::Child),
        AttemptReply::Failed | AttemptReply::ResourceFailed(_) if request.empty_asset.is_some() => {
            Ok(AttemptReply::Failed)
        }
        _ if request.empty_asset.is_some() => Err(Error::Child),
        AttemptReply::CompletedEmpty if request.completed_empty => Ok(AttemptReply::CompletedEmpty),
        AttemptReply::CompletedEmpty => Err(Error::Child),
        AttemptReply::Failed | AttemptReply::ResourceFailed(_) if request.completed_empty => {
            Ok(AttemptReply::Failed)
        }
        _ if request.completed_empty => Err(Error::Child),
        AttemptReply::Materialized(outputs) if request.artifacts && outputs.keys().eq(batch) => {
            Ok(AttemptReply::Materialized(outputs))
        }
        AttemptReply::Materialized(_) => Err(Error::Child),
        AttemptReply::Succeeded(_) if !batch.is_empty() => Err(Error::Child),
        AttemptReply::Succeeded(WireValue::Scalar(_)) if request.requested_asset.is_some() => {
            Err(Error::Child)
        }
        AttemptReply::Succeeded(WireValue::Bytes(_)) if !request.artifacts => Err(Error::Child),
        reply => Ok(reply),
    }
}

pub fn verify_declarations(python: &Path, plan: &Plan) -> Result<()> {
    // An omitted wire field is not evidence that source omitted it too.
    let mut request = serde_json::json!({
        "version": 1, "original": plan.source, "tasks": plan.tasks,
    });
    if let Some(template) = &plan.keyed_child {
        request["keyed_child"] = serde_json::json!(template);
    }
    if !plan.codec_origins.is_empty() {
        request["codec_origins"] = serde_json::json!(plan.codec_origins);
    }
    if let Some(asset) = &plan.requested_asset {
        request["requested_asset"] = serde_json::Value::String(asset.clone());
    }
    if let Some(assets) = &plan.requested_assets {
        request["requested_assets"] = serde_json::json!(assets);
    }
    if plan.completed_empty {
        request["completed_empty"] = serde_json::Value::Bool(true);
    }
    if let Some(asset) = &plan.empty_asset {
        request["empty_asset"] = serde_json::Value::String(asset.clone());
    }
    // Module-level code the SDK declared (only the execution engine admits
    // it): the source is checked with the same open module grammar.
    if plan.code.as_ref().is_some_and(|code| code.open_scope) {
        request["open_scope"] = serde_json::Value::Bool(true);
    }
    // A frame that names code was lowered for the execution engine, where
    // declaring assets records them: the source is read the same way.
    if plan.code.is_some() {
        request["engine"] = serde_json::Value::Bool(true);
    }
    verify_static(python, request)
}

pub fn verify_repair(
    python: &Path,
    original: &Plan,
    repaired: &str,
    tasks: &[String],
) -> Result<()> {
    repair_verdict(static_reply(
        python,
        serde_json::json!({
            "version": 1, "original": original.source, "tasks": original.tasks,
            "repaired": repaired, "repair_tasks": tasks,
        }),
    ))
}

/// The verifier's fixed replies carry no source text. A declaration or
/// input/output contract change is reported apart from other refused edits.
fn repair_verdict(reply: Result<Vec<u8>>) -> Result<()> {
    match reply.as_deref() {
        Ok(b"OK") => Ok(()),
        Ok(b"CONTRACT") => Err(Error::RepairContract),
        Err(&Error::StaticCheckDeadline(limit)) => Err(Error::StaticCheckDeadline(limit)),
        Err(Error::StaticCheckLimitConfig) => Err(Error::StaticCheckLimitConfig),
        _ => Err(Error::RepairMismatch),
    }
}

fn verify_static(python: &Path, request: serde_json::Value) -> Result<()> {
    match static_reply(python, request) {
        Ok(reply) if reply == b"OK" => Ok(()),
        Err(error @ (Error::StaticCheckDeadline(_) | Error::StaticCheckLimitConfig)) => Err(error),
        _ => Err(Error::Contract),
    }
}

/// Deployment setting for the base deadline of one static declaration check,
/// in milliseconds (`STATIC_CHECK_BASE_MS` when unset). The bound only stops
/// a hung checker; a loaded host may raise it.
pub(super) const STATIC_CHECK_ENV: &str = "RUSTFLOW_STATIC_CHECK_MS";
/// Default base deadline of one static declaration check.
pub(super) const STATIC_CHECK_BASE_MS: u64 = 5_000;
/// Accepted values of `RUSTFLOW_STATIC_CHECK_MS`: one second to one day.
pub(super) const STATIC_CHECK_MS_RANGE: std::ops::RangeInclusive<u64> = 1_000..=86_400_000;
/// Request bytes the static checker is allowed per second beyond the base:
/// it parses the source and rebuilds every declaration, linearly in the
/// request (about 1.6 MB/s unloaded), so this leaves an order of magnitude
/// of headroom for a loaded host while still bounding a stuck checker.
const STATIC_CHECK_BYTES_PER_SECOND: u64 = 128 * 1024;

/// The configured base deadline: `raw` is the value of
/// `RUSTFLOW_STATIC_CHECK_MS`, a decimal number of milliseconds in range.
fn static_check_base(raw: Option<&std::ffi::OsStr>) -> Result<Duration> {
    let Some(raw) = raw else {
        return Ok(Duration::from_millis(STATIC_CHECK_BASE_MS));
    };
    raw.to_str()
        .filter(|text| {
            !text.is_empty() && text.len() <= 8 && text.bytes().all(|b| b.is_ascii_digit())
        })
        .and_then(|text| text.parse::<u64>().ok())
        .filter(|ms| STATIC_CHECK_MS_RANGE.contains(ms))
        .map(Duration::from_millis)
        .ok_or(Error::StaticCheckLimitConfig)
}

/// The deadline of a static check of `bytes` request bytes from `base`.
fn static_check_limit(base: Duration, bytes: usize) -> Duration {
    base + Duration::from_secs(bytes as u64 / STATIC_CHECK_BYTES_PER_SECOND)
}

/// The pre-plan deadline of a static check of `bytes` request bytes. It
/// bounds the whole checker process: no plan, lease or task budget exists yet.
pub(super) struct StaticCheckBound {
    limit: Duration,
    until: Instant,
}

impl StaticCheckBound {
    /// Refuses an invalid `RUSTFLOW_STATIC_CHECK_MS` before any child starts.
    pub(super) fn start(bytes: usize) -> Result<Self> {
        let base = static_check_base(std::env::var_os(STATIC_CHECK_ENV).as_deref())?;
        let limit = static_check_limit(base, bytes);
        Ok(Self {
            limit,
            until: Instant::now() + limit,
        })
    }

    pub(super) fn live(&self) -> bool {
        Instant::now() < self.until
    }

    /// A checker that failed after its bound passed is reported as that
    /// bound (`STATIC_CHECK_DEADLINE`), never as an invalid request.
    pub(super) fn failure(&self, other: Error) -> Error {
        if self.live() {
            other
        } else {
            Error::StaticCheckDeadline(self.limit)
        }
    }
}

fn static_reply(python: &Path, request: serde_json::Value) -> Result<Vec<u8>> {
    let frame = serde_json::to_vec(&request).map_err(|_| Error::Contract)?;
    let bound = StaticCheckBound::start(frame.len())?;
    // A run's declaration check carries the whole plan (its source and every
    // task declaration), so it is bounded by the run frame rather than by one
    // wire message: an engine plan may hold the full task ceiling.
    exchange_inner(
        Launch::Direct(python),
        "rflow._local_repair",
        &frame,
        MAX_RUN_BYTES,
        Vec::new(),
        || bound.live(),
        None,
        None,
    )
    .map_err(|error| bound.failure(error))
}

/// Per task of `tasks`, whether the static `rflow._task_changes` child
/// finds its code and every shared module byte unchanged from `parent` to
/// `source`. Neither source is imported or executed. Any failure, or a
/// request over the frame limit, reports every task changed.
pub(super) fn unchanged_tasks(
    python: &Path,
    parent: &str,
    source: &str,
    tasks: &[&str],
    functions: &BTreeMap<String, String>,
) -> Vec<bool> {
    let changed = vec![false; tasks.len()];
    let mut request = serde_json::json!({
        "version": 1,
        "parent": parent,
        "source": source,
        "tasks": tasks,
    });
    // The tasks that run another name's function, as `_task_changes` reads them.
    let backed: serde_json::Map<String, serde_json::Value> = tasks
        .iter()
        .filter_map(|task| {
            functions
                .get(*task)
                .map(|function| ((*task).to_owned(), function.clone().into()))
        })
        .collect();
    if !backed.is_empty() {
        request["functions"] = backed.into();
    }
    let Ok(frame) = serde_json::to_vec(&request) else {
        return changed;
    };
    if frame.len() > MAX_REQUEST_BYTES {
        return changed;
    }
    let deadline = Deadline {
        local: Instant::now() + Duration::from_secs(5),
        unix_ms: i64::MAX,
    };
    match exchange(
        Launch::Direct(python),
        "rflow._task_changes",
        &frame,
        Vec::new(),
        || deadline.live(),
        None,
    ) {
        Ok(reply)
            if reply.len() == tasks.len() && reply.iter().all(|b| matches!(b, b'0' | b'1')) =>
        {
            reply.iter().map(|b| *b == b'1').collect()
        }
        _ => changed,
    }
}

enum RequestWriter {
    Pipe(ChildStdin),
    Socket(UnixStream),
}

impl RequestWriter {
    fn stream(&mut self) -> &mut dyn Write {
        match self {
            Self::Pipe(pipe) => pipe,
            Self::Socket(socket) => socket,
        }
    }

    fn send_stages(&self, stages: &[OwnedFd]) -> io::Result<usize> {
        let Self::Socket(socket) = self else {
            return Err(io::Error::other("missing stage socket"));
        };
        let fds: Vec<_> = stages.iter().map(AsFd::as_fd).collect();
        let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(MAX_STAGE_FDS))];
        let mut ancillary = SendAncillaryBuffer::new(&mut space);
        if !ancillary.push(SendAncillaryMessage::ScmRights(&fds)) {
            return Err(io::Error::other("stage control capacity"));
        }
        Ok(sendmsg(
            socket,
            &[IoSlice::new(b"S")],
            &mut ancillary,
            SendFlags::NOSIGNAL,
        )?)
    }

    fn finish(&self) -> Result<()> {
        if let Self::Socket(socket) = self {
            socket.shutdown(Shutdown::Write).map_err(|_| Error::Child)?;
        }
        Ok(())
    }
}

pub(super) fn exchange(
    launch: Launch<'_>,
    module: &str,
    frame: &[u8],
    stages: Vec<OwnedFd>,
    live: impl Fn() -> bool,
    pipe_limit: Option<Duration>,
) -> Result<Vec<u8>> {
    let reply = exchange_inner(
        launch,
        module,
        frame,
        MAX_REQUEST_BYTES,
        stages,
        live,
        pipe_limit,
        None,
    )?;
    // Only the plain worker module appends its optional report line.
    Ok(if module == WORKER_MODULE {
        super::wire::split_report(reply)
    } else {
        reply
    })
}

#[cfg(test)]
pub(super) fn admitted_fixture(
    python: &Path,
    frame: &[u8],
    live: impl Fn() -> bool,
) -> Result<Vec<u8>> {
    admitted_fixture_exchange(python, frame, Vec::new(), live)
}

#[cfg(test)]
pub(super) fn admitted_fixture_exchange(
    python: &Path,
    frame: &[u8],
    stages: Vec<OwnedFd>,
    live: impl Fn() -> bool,
) -> Result<Vec<u8>> {
    let until = Instant::now() + PIPE_LIMIT;
    exchange_inner(
        Launch::Direct(python),
        "rflow._local_worker",
        frame,
        MAX_REQUEST_BYTES,
        stages,
        || Instant::now() < until && live(),
        Some(PIPE_LIMIT),
        Some("--admitted-scalar-fixture"),
    )
}

#[allow(clippy::too_many_arguments)]
fn exchange_inner(
    launch: Launch<'_>,
    module: &str,
    frame: &[u8],
    frame_limit: usize,
    stages: Vec<OwnedFd>,
    live: impl Fn() -> bool,
    pipe_limit: Option<Duration>,
    fixture_arg: Option<&str>,
) -> Result<Vec<u8>> {
    if frame.len() > frame_limit || stages.len() > MAX_STAGE_FDS || !live() {
        return Err(Error::Child);
    }
    let write_until = pipe_limit.map(|limit| Instant::now() + limit);
    let socket_mode = !stages.is_empty();
    let (mut command, ownership) = match launch {
        Launch::Direct(python) | Launch::ObjectCheckpoint { python, .. } => {
            let mut command = Command::new(python);
            command
                .args(flow_runtime::exec::python::worker_args(module))
                .args(socket_mode.then_some(STAGE_ARG))
                .args(fixture_arg)
                // The task body inherits the caller's environment, which the
                // interpreter honours (`PYTHONPATH`, `PYTHON*`, user site);
                // only the report request below is RustFlow's own.
                .env_remove(super::wire::WORKER_REPORT_ENV)
                .stderr(Stdio::null());
            if module == WORKER_MODULE {
                // Ask the plain worker for its optional report line.
                command.env(super::wire::WORKER_REPORT_ENV, "1");
            }
            (command, Ownership::Direct)
        }
        #[cfg(test)]
        Launch::TypedConfig(approved) => {
            if module != TYPED_CONFIG_MODULE || socket_mode || fixture_arg.is_some() {
                return Err(Error::Child);
            }
            let mut command = Command::new(approved.python);
            command
                .args(["-I", "-B", "-m", TYPED_CONFIG_MODULE])
                .env_clear()
                .env(CONFIG_BATCH, approved.batch)
                .env(CONFIG_TOKEN, approved.token)
                .stderr(Stdio::null());
            (command, Ownership::Direct)
        }
        Launch::AuthoredCheckpoint { python, package } => {
            if socket_mode || fixture_arg.is_some() {
                return Err(Error::Child);
            }
            let mut command = Command::new(python);
            command
                // The installed package is loaded from its own path; the
                // body otherwise sees the caller's environment unchanged.
                .args([
                    "-PB",
                    "-c",
                    "import importlib.util, runpy, sys\n\
                     sys.pycache_prefix = '/dev/null'\n\
                     spec = importlib.util.spec_from_file_location('rflow', sys.argv.pop(1))\n\
                     package = importlib.util.module_from_spec(spec)\n\
                     sys.modules['rflow'] = package\n\
                     spec.loader.exec_module(package)\n\
                     runpy.run_module(sys.argv.pop(1), run_name='__main__')",
                ])
                .arg(package.join("__init__.py"))
                .arg(module)
                .env_remove(super::wire::WORKER_REPORT_ENV)
                .stderr(Stdio::null());
            (command, Ownership::Direct)
        }
        Launch::Trusted {
            provisioned,
            task_python,
        } => {
            let (command, owner) = provisioned.command(task_python, module, socket_mode)?;
            (command, Ownership::Trusted(owner))
        }
        #[cfg(test)]
        Launch::DeploymentFixture(endpoints) => {
            if !socket_mode || module != "rflow._local_worker" {
                return Err(Error::Child);
            }
            return endpoints.exchange(frame, stages, live, pipe_limit, write_until);
        }
    };
    let socket = if socket_mode {
        let (parent, worker) = UnixStream::pair().map_err(|_| Error::Child)?;
        nonblock(&parent)?;
        command.stdin(Stdio::from(OwnedFd::from(worker)));
        Some(parent)
    } else {
        command.stdin(Stdio::piped());
        None
    };
    exchange_command(
        command,
        ownership,
        socket,
        frame,
        stages,
        live,
        pipe_limit,
        write_until,
    )
}

#[allow(clippy::too_many_arguments)]
fn exchange_command(
    mut command: Command,
    ownership: Ownership,
    socket: Option<UnixStream>,
    frame: &[u8],
    stages: Vec<OwnedFd>,
    live: impl Fn() -> bool,
    pipe_limit: Option<Duration>,
    write_until: Option<Instant>,
) -> Result<Vec<u8>> {
    let child = command
        .stdout(Stdio::piped())
        .process_group(0)
        .spawn()
        .map_err(|_| Error::Child)?;
    let pid = Pid::from_raw(child.id() as i32).expect("positive Linux PID");
    drop(command); // close caller copies of launcher-side endpoints
    let mut child = Process {
        child,
        pid,
        ownership: Some(ownership),
        reaped: false,
    };
    let stdin = if let Some(socket) = socket {
        RequestWriter::Socket(socket)
    } else {
        let pipe = child.child.stdin.take().ok_or(Error::Child)?;
        nonblock(&pipe)?;
        RequestWriter::Pipe(pipe)
    };
    let stdout = child.child.stdout.take().ok_or(Error::Child)?;
    nonblock(&stdout)?;
    exchange_frames(
        stdin,
        stdout,
        frame,
        stages,
        live,
        pipe_limit,
        write_until,
        || child.completed(),
    )
}

#[allow(clippy::too_many_arguments)]
fn exchange_frames(
    stdin: RequestWriter,
    stdout: impl Read,
    frame: &[u8],
    mut stages: Vec<OwnedFd>,
    live: impl Fn() -> bool,
    pipe_limit: Option<Duration>,
    write_until: Option<Instant>,
    mut completed: impl FnMut() -> Result<Option<bool>>,
) -> Result<Vec<u8>> {
    let mut stdin = Some(stdin);
    let mut stdout = Some(stdout);
    let mut todo = frame;
    let mut reply = Vec::new();
    let mut read_until = None;
    let mut chunk = [0; MAX_REPLY_BYTES + 1];
    let transport_live = |writing: bool, read_until: Option<Instant>| {
        let now = Instant::now();
        (!writing || write_until.is_none_or(|until| now < until))
            && read_until.is_none_or(|until| now < until)
    };
    while live() && transport_live(stdin.is_some(), read_until) {
        let mut progressed = false;
        if let Some(write) = stdin.as_mut() {
            if !stages.is_empty() {
                match write.send_stages(&stages) {
                    Ok(1) => {
                        stages.clear(); // never resend the marker after a successful send
                        progressed = true;
                    }
                    Err(err)
                        if matches!(
                            err.kind(),
                            io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                        ) => {}
                    _ => return Err(Error::Child),
                }
            } else if todo.is_empty() {
                write.finish()?;
                stdin = None;
            } else {
                match write.stream().write(todo) {
                    Ok(0) => return Err(Error::Child),
                    Ok(n) => {
                        todo = &todo[n..];
                        if todo.is_empty() {
                            write.finish()?;
                            stdin = None; // EOF ends the request frame
                        }
                        progressed = true;
                    }
                    Err(err)
                        if matches!(
                            err.kind(),
                            io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                        ) => {}
                    Err(_) => return Err(Error::Child),
                }
            }
        }
        if let Some(read) = stdout.as_mut() {
            match read.read(&mut chunk) {
                Ok(0) => {
                    stdout = None;
                    read_until =
                        read_until.or_else(|| pipe_limit.map(|limit| Instant::now() + limit));
                }
                Ok(n) if n <= MAX_REPLY_BYTES - reply.len() => {
                    read_until =
                        read_until.or_else(|| pipe_limit.map(|limit| Instant::now() + limit));
                    reply.extend_from_slice(&chunk[..n]);
                    progressed = true;
                }
                Ok(_) => return Err(Error::Child),
                Err(err)
                    if matches!(
                        err.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                    ) => {}
                Err(_) => return Err(Error::Child),
            }
        }
        if stdin.is_none()
            && stdout.is_none()
            && let Some(success) = completed()?
        {
            return if success && live() && transport_live(false, read_until) {
                Ok(reply)
            } else {
                Err(Error::Child)
            };
        }
        if !progressed {
            thread::sleep(TICK);
        }
    }
    Err(Error::Child)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{collections::BTreeMap, fs};

    #[test]
    fn the_static_check_base_is_a_bounded_deployment_setting() {
        use std::ffi::OsStr;
        let base = |raw: &str| static_check_base(Some(OsStr::new(raw)));
        assert_eq!(static_check_base(None).unwrap(), Duration::from_secs(5));
        assert_eq!(base("1000").unwrap(), Duration::from_secs(1));
        assert_eq!(base("300000").unwrap(), Duration::from_secs(300));
        assert_eq!(base("86400000").unwrap(), Duration::from_secs(86_400));
        for invalid in [
            "",
            "999",
            "86400001",
            "123456789",
            "+5000",
            "5000 ",
            "5e3",
            "-1",
        ] {
            assert!(
                matches!(base(invalid), Err(Error::StaticCheckLimitConfig)),
                "{invalid:?} accepted"
            );
        }
        // The size allowance is unchanged on top of the configured base.
        assert_eq!(
            static_check_limit(Duration::from_secs(60), 3 * 128 * 1024),
            Duration::from_secs(63)
        );
        assert_eq!(
            Error::StaticCheckLimitConfig.message(),
            "STATIC_CHECK_LIMIT_INVALID: RUSTFLOW_STATIC_CHECK_MS must be a decimal number of \
             milliseconds from 1000 to 86400000; nothing was written"
        );
    }

    #[test]
    fn a_static_check_past_its_bound_names_the_bound() {
        let limit = static_check_limit(static_check_base(None).unwrap(), 1);
        let passed = StaticCheckBound {
            limit,
            until: Instant::now(),
        };
        let Error::StaticCheckDeadline(named) = passed.failure(Error::Child) else {
            panic!("a lapsed static check reported as another failure");
        };
        assert_eq!(named, limit);
        assert_eq!(
            Error::StaticCheckDeadline(limit).message(),
            "STATIC_CHECK_DEADLINE: the static declaration check did not finish within its \
             5000 ms bound (RUSTFLOW_STATIC_CHECK_MS plus one second per 128 KiB of request); \
             the request was not judged invalid, and the check can be repeated"
        );
        // Before the bound, a failure keeps its own meaning.
        let live = StaticCheckBound {
            limit,
            until: Instant::now() + Duration::from_secs(100 * 365 * 86_400),
        };
        assert!(matches!(live.failure(Error::Contract), Error::Contract));
        // The repair verifier passes the bound through instead of a refusal.
        assert!(matches!(
            repair_verdict(Err(Error::StaticCheckDeadline(limit))),
            Err(Error::StaticCheckDeadline(_))
        ));
    }

    #[test]
    fn repair_contract_change_is_distinct_from_other_refusals() {
        assert!(repair_verdict(Ok(b"OK".to_vec())).is_ok());
        assert!(matches!(
            repair_verdict(Ok(b"CONTRACT".to_vec())),
            Err(Error::RepairContract)
        ));
        for reply in [
            Ok(Vec::new()),
            Ok(b"OK\n".to_vec()),
            Ok(b"CONTRACT\n".to_vec()),
            Err(Error::Child),
        ] {
            assert!(matches!(repair_verdict(reply), Err(Error::RepairMismatch)));
        }
    }

    #[test]
    #[ignore = "requires already-provisioned Linux roles; use tools/probe_ordinary_trusted_exchange.py"]
    fn provisioned_exchange() {
        let path = |key| std::path::PathBuf::from(std::env::var_os(key).unwrap());
        let var = |key| std::env::var(key).unwrap();
        let mode = var("FLOW_TEST_MODE");
        let task_python = path("FLOW_TEST_TASK");
        let bootstrap = path("FLOW_TEST_BOOTSTRAP");
        let unshare = path("FLOW_TEST_UNSHARE");
        let provisioned = TrustedLaunch::provision(
            &unshare,
            &bootstrap,
            var("FLOW_TEST_UID").parse().unwrap(),
            var("FLOW_TEST_GID").parse().unwrap(),
        )
        .unwrap();
        let launch = if mode == "direct" {
            Launch::Direct(&task_python)
        } else {
            Launch::Trusted {
                provisioned: &provisioned,
                task_python: &task_python,
            }
        };
        let started = Instant::now();
        let release = path("FLOW_TEST_RELEASE");
        let live = || {
            started.elapsed() < Duration::from_secs(8)
                && !(mode.starts_with("cancel") && release.exists())
        };
        if mode == "descriptors" {
            thread::scope(|scope| {
                let a = scope.spawn(|| mapped_stages(launch, &release, 17));
                let b = scope.spawn(|| mapped_stages(launch, &release, 42));
                let reply = exchange(
                    launch,
                    "flow_exchange_fixture",
                    b"fixture request\0\xff\n",
                    Vec::new(),
                    live,
                    Some(PIPE_LIMIT),
                )
                .unwrap();
                assert_eq!(reply, br#"{"version":1,"status":"succeeded","value":42}"#);
                a.join().unwrap();
                b.join().unwrap();
            });
        } else if matches!(mode.as_str(), "worker" | "missing-stages") {
            let codec = flow_model::ordinary_object::ObjectCodec {
                id: flow_model::ordinary_object::CodecId::Json,
                version: 1,
                max_bytes: 64,
                module: None,
            };
            let reply = run_with(
                launch,
                &Request {
                    version: 1,
                    source: "from rflow.local import task\n\n@task\ndef demo():\n    return 42\n",
                    task: "demo",
                    inputs: BTreeMap::new(),
                    object_io: (mode == "missing-stages").then(|| super::super::wire::ObjectIo {
                        inputs: BTreeMap::new(),
                        outputs: BTreeMap::new(),
                        codec_origins: &[],
                        output: Some(super::super::wire::ObjectFile {
                            slot: 0,
                            size: None,
                            codec: &codec,
                        }),
                    }),
                    artifacts: false,
                    materialization_assets: &[],
                    materialization_slots: None,
                    requested_asset: None,
                    requested_assets: None,
                    completed_empty: false,
                    empty_asset: None,
                    recorded_assets: None,
                },
                Vec::new(),
                live,
                Some(PIPE_LIMIT),
            );
            if mode == "missing-stages" {
                assert!(matches!(reply, Err(Error::Child)));
            } else {
                assert!(matches!(
                    reply,
                    Ok(AttemptReply::Succeeded(WireValue::Scalar(
                        super::super::wire::Scalar::Integer(42)
                    )))
                ));
            }
        } else {
            let reply = exchange(
                launch,
                "flow_exchange_fixture",
                b"fixture request\0\xff\n",
                Vec::new(),
                live,
                Some(PIPE_LIMIT),
            );
            match mode.as_str() {
                "direct" | "exit" => assert_eq!(
                    reply.unwrap(),
                    br#"{"version":1,"status":"succeeded","value":42}"#
                ),
                "missing-task" | "missing-bootstrap" | "nonzero" => {
                    assert!(matches!(reply, Err(Error::Child)))
                }
                "cancel" | "cancel-stopped-init" => {
                    assert!(release.exists());
                    assert!(started.elapsed() < Duration::from_secs(5));
                    assert!(matches!(reply, Err(Error::Child)));
                }
                _ => panic!("owner loss fixture must be killed by probe"),
            }
        }
    }

    fn mapped_stages(launch: Launch<'_>, release: &Path, value: u8) {
        use crate::runner::{
            object_io::{InputResolver, StagedObject},
            wire::{ObjectFile, ObjectIo},
        };
        use flow_model::ordinary_object::{CodecId, ObjectCodec};
        use flow_store::native_artifacts::LocalArtifacts;

        let deadline = flow_store::native_artifacts::unbounded_deadline();
        let root = release.with_file_name(format!("cas-{value}"));
        fs::create_dir(&root).unwrap();
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
        let cas =
            LocalArtifacts::initialize(&root, "workspace:r128:0123456789abcdef0123456789abcdef")
                .unwrap();
        let reference = cas.install(&[value][..], 1, deadline).unwrap();
        let input =
            StagedObject::input(InputResolver::Local(&cas), &reference, 8, deadline).unwrap();
        let output = StagedObject::output(8).unwrap();
        let codec = ObjectCodec {
            id: CodecId::Custom,
            version: 7,
            max_bytes: 8,
            module: Some("flow_stage_codec".into()),
        };
        let source = r#"from rflow.local import task

@task(output_codec={'id':'custom','version':7,'module':'flow_stage_codec','max_bytes':8})
def producer():
    raise AssertionError('not this attempt')

@task(inputs={'b':'producer','a':'producer'}, output_codec={'id':'custom','version':7,'module':'flow_stage_codec','max_bytes':8})
def consumer(b, a):
    import os, stat
    assert stat.S_ISCHR(os.fstat(0).st_mode) and not os.read(0, 1)
    assert a == b
    return a
"#;
        let request = Request {
            version: 1,
            source,
            task: "consumer",
            inputs: BTreeMap::new(),
            object_io: Some(ObjectIo {
                outputs: BTreeMap::new(),
                codec_origins: &[],
                inputs: BTreeMap::from([
                    (
                        "a",
                        ObjectFile {
                            slot: 0,
                            size: Some(1),
                            codec: &codec,
                        },
                    ),
                    (
                        "b",
                        ObjectFile {
                            slot: 1,
                            size: Some(1),
                            codec: &codec,
                        },
                    ),
                ]),
                output: Some(ObjectFile {
                    slot: 2,
                    size: None,
                    codec: &codec,
                }),
            }),
            artifacts: false,
            materialization_assets: &[],
            materialization_slots: None,
            requested_asset: None,
            requested_assets: None,
            completed_empty: false,
            empty_asset: None,
            recorded_assets: None,
        };
        let reply = run_with(
            launch,
            &request,
            vec![
                input.reader().unwrap(),
                input.reader().unwrap(),
                output.writer().unwrap(),
            ],
            || Instant::now() < deadline,
            Some(PIPE_LIMIT),
        );
        assert!(matches!(reply, Ok(AttemptReply::Object(6))), "{reply:?}");
        let reference = output
            .freeze(8, 6)
            .unwrap()
            .install(&cas, deadline)
            .unwrap();
        assert_eq!(
            cas.read_verified(&reference, 8, deadline).unwrap(),
            &[value, 0, 0, 0, 0, 255]
        );
    }

    #[test]
    fn completed_exchange_kills_same_group_descendant() {
        let path = std::env::temp_dir().join(format!(
            "flow-local-child-group-test-{}",
            std::process::id()
        ));
        crate::test_executable::write_executable(
            &path,
            b"#!/bin/sh\n/bin/cat >/dev/null\n/bin/sleep 30 </dev/null >/dev/null 2>&1 &\nprintf '%s' \"$!\"\n",
        );
        let reply = exchange(
            Launch::Direct(&path),
            "unused",
            b"request",
            Vec::new(),
            // The script ends by itself; its liveness is not the subject.
            || true,
            None,
        );
        fs::remove_file(path).unwrap();
        let pid: u32 = std::str::from_utf8(&reply.unwrap())
            .unwrap()
            .parse()
            .unwrap();
        assert!(pid > 0);
        eprintln!(
            "waiting with no time limit; a hang here means: worker descendant {pid} still running"
        );
        loop {
            match fs::read_to_string(format!("/proc/{pid}/stat")) {
                Err(error)
                    if error.kind() == io::ErrorKind::NotFound
                        || error.raw_os_error() == Some(rustix::io::Errno::SRCH.raw_os_error()) =>
                {
                    break; // proc entry vanished before open or during read
                }
                Ok(stat)
                    if stat
                        .rsplit_once(") ")
                        .is_some_and(|(_, tail)| tail.starts_with("Z ")) =>
                {
                    break;
                }
                Ok(_) => {}
                Err(error) => panic!("failed to observe child process state: {error}"),
            }
            thread::sleep(TICK);
        }
    }

    #[test]
    fn child_that_never_reads_cannot_keep_exchange_open() {
        let path =
            std::env::temp_dir().join(format!("flow-local-child-test-{}", std::process::id()));
        crate::test_executable::write_executable(&path, b"#!/bin/sh\nexec /bin/sleep 30\n");
        let now = Instant::now();
        let wall = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        // Large enough to fill the pipe; emulate a task with only 150 ms left.
        let source = "x".repeat(64 * 1024);
        let result = run(
            &path,
            &Request {
                version: 1,
                source: &source,
                task: "test",
                inputs: BTreeMap::new(),
                object_io: None,
                artifacts: false,
                materialization_assets: &[],
                materialization_slots: None,
                requested_asset: None,
                requested_assets: None,
                completed_empty: false,
                empty_asset: None,
                recorded_assets: None,
            },
            now - Duration::from_millis(u64::from(LEASE_MS - LEASE_MARGIN_MS) - 150),
            wall + 5_150,
        );
        fs::remove_file(path).unwrap();
        assert!(matches!(result, Err(Error::Child)));
        assert!(now.elapsed() >= Duration::from_millis(100));
        assert!(now.elapsed() < Duration::from_secs(3));
    }
}
