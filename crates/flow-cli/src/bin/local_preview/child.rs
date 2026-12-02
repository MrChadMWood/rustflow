//! One EOF-delimited JSON frame in each direction, on private child pipes.

use super::{
    Error, Result,
    wire::{
        AttemptReply, MAX_REPLY_BYTES, MAX_REQUEST_BYTES, Plan, Request, WireValue, parse_reply,
    },
};
use rustix::{
    fs::{OFlags, fcntl_getfl, fcntl_setfl},
    process::{Pid, Signal, WaitId, WaitIdOptions, kill_process_group, waitid},
};
use std::{
    io::{self, Read, Write},
    os::{fd::AsFd, unix::process::CommandExt},
    path::Path,
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

pub const LEASE_MS: u32 = 35_000;
const LEASE_MARGIN_MS: u32 = 5_000;
const TICK: Duration = Duration::from_millis(5);
const PIPE_LIMIT: Duration = Duration::from_secs(5);
const CHILD_LIMIT: Duration = Duration::from_secs(10 * 60);

struct Deadline {
    local: Instant,
    unix_ms: i64,
}

impl Deadline {
    fn live(&self) -> bool {
        Instant::now() < self.local
            && SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .is_ok_and(|elapsed| elapsed.as_millis() < self.unix_ms as u128)
    }
}

struct Process(Child, Pid, bool);

impl Drop for Process {
    fn drop(&mut self) {
        if self.2 {
            return;
        }
        // The group leader has not been reaped, so its PID cannot be recycled.
        let _ = kill_process_group(self.1, Signal::KILL);
        let _ = self.0.kill();
        let until = Instant::now() + Duration::from_millis(100);
        while let Ok(None) = self.0.try_wait() {
            if Instant::now() >= until {
                break; // even an uninterruptible child cannot delay runner exit
            }
            thread::sleep(TICK);
        }
    }
}

fn nonblock(fd: impl AsFd) -> Result<()> {
    let flags = fcntl_getfl(&fd).map_err(|_| Error::Child)?;
    fcntl_setfl(fd, flags | OFlags::NONBLOCK).map_err(|_| Error::Child)
}

pub fn run(
    python: &Path,
    request: &Request<'_>,
    claim_started: Instant,
    lease_until_ms: i64,
) -> Result<AttemptReply> {
    let deadline = Deadline {
        local: claim_started + Duration::from_millis(u64::from(LEASE_MS - LEASE_MARGIN_MS)),
        unix_ms: lease_until_ms
            .saturating_sub(i64::from(LEASE_MARGIN_MS))
            .max(0),
    };
    run_with(python, request, || deadline.live(), None)
}

pub(super) fn run_renewed(
    python: &Path,
    request: &Request<'_>,
    lease: &super::lease::Watch,
) -> Result<AttemptReply> {
    let supervised_until = Instant::now() + CHILD_LIMIT;
    run_with(
        python,
        request,
        || Instant::now() < supervised_until && lease.check().is_ok(),
        Some(PIPE_LIMIT),
    )
}

fn run_with(
    python: &Path,
    request: &Request<'_>,
    live: impl Fn() -> bool,
    pipe_limit: Option<Duration>,
) -> Result<AttemptReply> {
    let frame = serde_json::to_vec(request).map_err(|_| Error::Child)?;
    let batch = request
        .requested_assets
        .unwrap_or(request.materialization_assets);
    match parse_reply(&exchange(
        python,
        "flow_sdk._local_worker",
        &frame,
        live,
        pipe_limit,
    )?)? {
        reply @ AttemptReply::Object
            if request
                .object_io
                .as_ref()
                .is_some_and(|io| io.output.is_some()) =>
        {
            Ok(reply)
        }
        reply @ AttemptReply::ObjectFailed(stage)
            if request.object_io.as_ref().is_some_and(|io| match stage {
                flow_model::ordinary_object::ObjectFailure::Decode
                | flow_model::ordinary_object::ObjectFailure::InputRead => !io.inputs.is_empty(),
                _ => io.output.is_some(),
            }) =>
        {
            Ok(reply)
        }
        AttemptReply::Object | AttemptReply::ObjectFailed(_) => Err(Error::Child),
        AttemptReply::Succeeded(_)
            if request
                .object_io
                .as_ref()
                .is_some_and(|io| io.output.is_some()) =>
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
        AttemptReply::Failed if request.empty_asset.is_some() => Ok(AttemptReply::Failed),
        _ if request.empty_asset.is_some() => Err(Error::Child),
        AttemptReply::CompletedEmpty if request.completed_empty => Ok(AttemptReply::CompletedEmpty),
        AttemptReply::CompletedEmpty => Err(Error::Child),
        AttemptReply::Failed if request.completed_empty => Ok(AttemptReply::Failed),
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
    verify_static(python, request).map_err(|_| Error::Contract)
}

pub fn verify_repair(
    python: &Path,
    original: &Plan,
    repaired: &str,
    tasks: &[String],
) -> Result<()> {
    verify_static(
        python,
        serde_json::json!({
            "version": 1, "original": original.source, "tasks": original.tasks,
            "repaired": repaired, "repair_tasks": tasks,
        }),
    )
    .map_err(|_| Error::RepairMismatch)
}

fn verify_static(python: &Path, request: serde_json::Value) -> Result<()> {
    let frame = serde_json::to_vec(&request).map_err(|_| Error::Contract)?;
    let deadline = Deadline {
        local: Instant::now() + Duration::from_secs(5),
        unix_ms: i64::MAX,
    };
    match exchange(
        python,
        "flow_sdk._local_repair",
        &frame,
        || deadline.live(),
        None,
    ) {
        Ok(reply) if reply == b"OK" => Ok(()),
        _ => Err(Error::Contract),
    }
}

fn exchange(
    python: &Path,
    module: &str,
    frame: &[u8],
    live: impl Fn() -> bool,
    pipe_limit: Option<Duration>,
) -> Result<Vec<u8>> {
    if frame.len() > MAX_REQUEST_BYTES || !live() {
        return Err(Error::Child);
    }
    let write_until = pipe_limit.map(|limit| Instant::now() + limit);
    let child = Command::new(python)
        .args(["-I", "-m", module])
        .env_clear()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .process_group(0)
        .spawn()
        .map_err(|_| Error::Child)?;
    let pid = Pid::from_raw(child.id() as i32).expect("positive Linux PID");
    let mut child = Process(child, pid, false);
    let mut stdin = child.0.stdin.take();
    let mut stdout = child.0.stdout.take();
    nonblock(stdin.as_ref().ok_or(Error::Child)?)?;
    nonblock(stdout.as_ref().ok_or(Error::Child)?)?;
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
            match write.write(todo) {
                Ok(0) => return Err(Error::Child),
                Ok(n) => {
                    todo = &todo[n..];
                    if todo.is_empty() {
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
            && waitid(
                WaitId::Pid(pid),
                WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT,
            )
            .map_err(|_| Error::Child)?
            .is_some()
        {
            // Do not leave a same-group descendant behind when the frame ends.
            let _ = kill_process_group(pid, Signal::KILL);
            let status = child.0.wait();
            child.2 = true;
            let status = status.map_err(|_| Error::Child)?;
            return if status.success() && live() && transport_live(false, read_until) {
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
    use std::{collections::BTreeMap, fs, os::unix::fs::OpenOptionsExt};

    #[test]
    fn completed_exchange_kills_same_group_descendant() {
        let path = std::env::temp_dir().join(format!(
            "flow-local-child-group-test-{}",
            std::process::id()
        ));
        let mut script = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o700)
            .open(&path)
            .unwrap();
        script
            .write_all(b"#!/bin/sh\n/bin/cat >/dev/null\n/bin/sleep 30 </dev/null >/dev/null 2>&1 &\nprintf '%s' \"$!\"\n")
            .unwrap();
        drop(script);
        let reply = exchange(
            &path,
            "unused",
            b"request",
            {
                let until = Instant::now() + Duration::from_secs(3);
                move || Instant::now() < until
            },
            None,
        );
        fs::remove_file(path).unwrap();
        let pid: u32 = std::str::from_utf8(&reply.unwrap())
            .unwrap()
            .parse()
            .unwrap();
        assert!(pid > 0);
        let until = Instant::now() + Duration::from_secs(2);
        loop {
            match fs::read_to_string(format!("/proc/{pid}/stat")) {
                Err(error) if error.kind() == io::ErrorKind::NotFound => break,
                Ok(stat)
                    if stat
                        .rsplit_once(") ")
                        .is_some_and(|(_, tail)| tail.starts_with("Z ")) =>
                {
                    break;
                }
                Ok(_) => assert!(Instant::now() < until, "worker descendant still running"),
                Err(error) => panic!("failed to observe child process state: {error}"),
            }
            thread::sleep(TICK);
        }
    }

    #[test]
    fn child_that_never_reads_cannot_keep_exchange_open() {
        let path =
            std::env::temp_dir().join(format!("flow-local-child-test-{}", std::process::id()));
        let mut script = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o700)
            .open(&path)
            .unwrap();
        script
            .write_all(b"#!/bin/sh\nexec /bin/sleep 30\n")
            .unwrap();
        drop(script);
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
                requested_asset: None,
                requested_assets: None,
                completed_empty: false,
                empty_asset: None,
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
