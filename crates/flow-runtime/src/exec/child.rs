//! The one child launch: a process in its own process group, one request
//! frame on stdin (ended by EOF), one bounded reply frame on stdout.
//!
//! The exchange never outlives its [`Stop`]: when the stop reason turns
//! `Some` the whole process group is killed. A worker that is itself killed
//! cannot do that; its child then runs on unobserved, which is exactly what
//! the lease and the loss policy account for.

use super::program::{Stop, StopReason};
use rustix::process::{Pid, Signal, WaitId, WaitIdOptions, kill_process_group, waitid};
use std::ffi::OsString;
use std::io::{Read, Write};
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

/// Longest wait between two looks at the stop signal.
const TICK: Duration = Duration::from_millis(20);
/// How long a child that closed its reply pipe may take to exit.
const EXIT_GRACE: Duration = Duration::from_secs(5);

/// How to start the child. The environment is exactly `env`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChildCommand {
    pub program: PathBuf,
    pub args: Vec<OsString>,
    pub env: Vec<(OsString, OsString)>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Exchange {
    /// The child exited successfully after writing this reply.
    Reply(Vec<u8>),
    /// The stop signal fired and the process group was killed.
    Stopped(StopReason),
    /// The stop signal had fired before the process was started: none was.
    StoppedBeforeSpawn(StopReason),
    /// The process could not be started; no task code ran.
    NotStarted(String),
    /// The child started but did not end with a usable reply.
    Broken(String),
}

struct Group {
    child: Child,
    pid: Option<Pid>,
    reaped: bool,
}

impl Group {
    /// Whether the leader has exited, without reaping it.
    fn exited(&self) -> bool {
        let Some(pid) = self.pid else { return true };
        !matches!(
            waitid(
                WaitId::Pid(pid),
                WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT,
            ),
            Ok(None)
        )
    }

    /// Kill what is left of the group and reap the leader. Until the leader
    /// is reaped its pid, and so the group id, cannot be reused.
    fn finish(&mut self) -> Option<bool> {
        if self.reaped {
            return None;
        }
        if let Some(pid) = self.pid {
            let _ = kill_process_group(pid, Signal::KILL);
        }
        let _ = self.child.kill();
        self.reaped = true;
        self.child.wait().ok().map(|status| status.success())
    }
}

impl Drop for Group {
    fn drop(&mut self) {
        self.finish();
    }
}

/// Run one exchange. Blocks until the child ended or `stop` fired.
pub fn exchange(
    command: &ChildCommand,
    request: &[u8],
    reply_limit: usize,
    stop: &Stop,
) -> Exchange {
    if let Some(reason) = stop.reason() {
        return Exchange::StoppedBeforeSpawn(reason);
    }
    let mut spawn = Command::new(&command.program);
    spawn
        .args(&command.args)
        .env_clear()
        .envs(command.env.iter().map(|(key, value)| (key, value)))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .process_group(0);
    let mut child = match spawn.spawn() {
        Ok(child) => child,
        Err(error) => return Exchange::NotStarted(format!("spawn failed: {}", error.kind())),
    };
    let (stdin, stdout) = (child.stdin.take(), child.stdout.take());
    let mut group = Group {
        pid: i32::try_from(child.id()).ok().and_then(Pid::from_raw),
        child,
        reaped: false,
    };
    let (Some(mut stdin), Some(stdout)) = (stdin, stdout) else {
        return Exchange::Broken("child pipes unavailable".into());
    };
    thread::scope(|scope| {
        // Both pipe ends are owned by helper threads, so a child that never
        // reads or never closes its output cannot block the stop check. A
        // killed group closes both pipes and ends both threads.
        scope.spawn(move || {
            let _ = stdin.write_all(request);
        });
        let (done, reply) = mpsc::channel();
        scope.spawn(move || {
            let mut bytes = Vec::new();
            let read = stdout
                .take(reply_limit as u64 + 1)
                .read_to_end(&mut bytes)
                .map(|_| bytes);
            let _ = done.send(read);
        });
        let wait = |limit: Duration| match stop.next_bound() {
            Some(at) => limit.min(at.saturating_duration_since(Instant::now())),
            None => limit,
        };
        let read = loop {
            if let Some(reason) = stop.reason() {
                group.finish();
                return Exchange::Stopped(reason);
            }
            match reply.recv_timeout(wait(TICK).max(Duration::from_millis(1))) {
                Ok(read) => break read,
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    group.finish();
                    return Exchange::Broken("reply reader ended".into());
                }
            }
        };
        // The reply pipe is closed: the child is exiting or has detached it.
        let closed = Instant::now();
        while !group.exited() {
            if let Some(reason) = stop.reason() {
                group.finish();
                return Exchange::Stopped(reason);
            }
            if closed.elapsed() > EXIT_GRACE {
                group.finish();
                return Exchange::Broken("child closed its reply and did not exit".into());
            }
            thread::sleep(Duration::from_millis(1));
        }
        let success = group.finish();
        match (read, success) {
            (Ok(bytes), _) if bytes.len() > reply_limit => {
                Exchange::Broken(format!("reply exceeds {reply_limit} bytes"))
            }
            (Ok(bytes), Some(true)) => Exchange::Reply(bytes),
            (Ok(_), _) => Exchange::Broken("child exited unsuccessfully".into()),
            (Err(error), _) => Exchange::Broken(format!("reply read failed: {}", error.kind())),
        }
    })
}
