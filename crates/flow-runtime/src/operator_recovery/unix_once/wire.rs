//! Private, one-shot Linux transport for write-once audit recording only.
//!
//! The flat v7 object contains `version`, `namespace`, `incarnation`, `run`,
//! `revision`, `task`, `attempt`, `hold_generation`, `replacement_run`,
//! `replacement_revision`, and `replacement_task`. The reply is one byte:
//! 12 recorded, 13 retained, 14 denied (including invalid frames), 15 stale,
//! 16 read rejected, or 17 decision unconfirmed. Neither success authorizes
//! reservation, dispatch, or release of exclusion.
use super::{
    OnceRecoveryError::{self, *},
    OnceRecoveryResult::{self, *},
    OnceRecoverySelection, PeerOnceRecoveryGrant, record_selected,
};
use crate::operator_recovery::unix_inbox::endpoint_mode;
use flow_model::{
    native_task::{Deployment, InvocationId, TRIGGER_RUN_PREFIX, valid_key},
    once_recovery::OnceRecoveryRecording,
    protected_admission::StableKey,
};
use rustix::net::{
    AddressFamily, SocketAddrUnix, SocketFlags, SocketType, connect, socket_with, sockopt,
};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    io::{self, Read, Write},
    net::Shutdown,
    os::unix::{
        fs::{FileTypeExt, MetadataExt},
        net::UnixStream,
    },
    path::Path,
    time::{Duration, Instant},
};

const VERSION: u8 = 7;
// Nine valid keys of up to 128 bytes each, plus the JSON envelope.
const MAX_REQUEST: usize = 2048;
const IO_TIMEOUT: Duration = Duration::from_secs(2);
const REPLY_TIMEOUT: Duration = Duration::from_secs(20);

// No status byte overlaps any other operator recovery mode.
const RECORDED: u8 = 12;
const RETAINED: u8 = 13;
const DENIED: u8 = 14;
const STALE: u8 = 15;
const READ_REJECTED: u8 = 16;
const UNCONFIRMED: u8 = 17;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Frame<T> {
    version: u8,
    namespace: T,
    incarnation: T,
    run: T,
    revision: T,
    task: T,
    attempt: T,
    hold_generation: i64,
    replacement_run: T,
    replacement_revision: T,
    replacement_task: T,
}

impl<'a> Frame<&'a str> {
    fn new(selection: &'a OnceRecoverySelection) -> Self {
        Self {
            version: VERSION,
            namespace: &selection.deployment.namespace,
            incarnation: &selection.deployment.incarnation,
            run: &selection.invocation.run,
            revision: &selection.invocation.revision,
            task: &selection.invocation.task,
            attempt: selection.attempt.as_str(),
            hold_generation: selection.hold_generation,
            replacement_run: &selection.replacement.run,
            replacement_revision: &selection.replacement.revision,
            replacement_task: &selection.replacement.task,
        }
    }
}

impl Frame<String> {
    fn parse(bytes: &[u8]) -> Option<OnceRecoverySelection> {
        // serde's struct visitor can also accept positional arrays.
        if bytes.iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'{') {
            return None;
        }
        let frame: Self = serde_json::from_slice(bytes).ok()?;
        if frame.version != VERSION || !frame.is_valid() {
            return None;
        }
        Some(OnceRecoverySelection {
            deployment: Deployment {
                namespace: frame.namespace,
                incarnation: frame.incarnation,
            },
            invocation: InvocationId {
                run: frame.run,
                revision: frame.revision,
                task: frame.task,
            },
            attempt: StableKey::new(&frame.attempt).ok()?,
            hold_generation: frame.hold_generation,
            replacement: InvocationId {
                run: frame.replacement_run,
                revision: frame.replacement_revision,
                task: frame.replacement_task,
            },
        })
    }
}

impl<T: AsRef<str>> Frame<T> {
    fn is_valid(&self) -> bool {
        self.hold_generation > 0
            && !self
                .replacement_run
                .as_ref()
                .starts_with(TRIGGER_RUN_PREFIX)
            && [
                self.run.as_ref(),
                self.revision.as_ref(),
                self.task.as_ref(),
            ] != [
                self.replacement_run.as_ref(),
                self.replacement_revision.as_ref(),
                self.replacement_task.as_ref(),
            ]
            && [
                &self.namespace,
                &self.incarnation,
                &self.run,
                &self.revision,
                &self.task,
                &self.attempt,
                &self.replacement_run,
                &self.replacement_revision,
                &self.replacement_task,
            ]
            .into_iter()
            .all(|key| valid_key(key.as_ref()))
    }
}

/// Serve one accepted blocking stream from a deployment-owned private listener.
/// Accept only a v7 JSON selector (at most 2048 bytes, then a write half-close).
/// The grant supplies all policy and evidence; only a status byte is returned,
/// followed by a write half-close. Request and reply I/O each have a two-second
/// deadline, separate from the caller's store operation limits.
/// An I/O error does not establish that an audit failed to commit.
pub fn serve_one(
    stream: &mut UnixStream,
    grant: &PeerOnceRecoveryGrant,
    store: &mut impl OnceRecoveryRecording,
) -> io::Result<()> {
    let allowed =
        sockopt::socket_peercred(&*stream).is_ok_and(|peer| peer.uid.as_raw() == grant.uid);
    // Read a bounded frame even on denial so a well-behaved peer receives the
    // refusal without racing a reset. Never parse or act for a denied peer.
    let mut buffer = [0; MAX_REQUEST + 1];
    let frame = read_to_eof(stream, &mut buffer, IO_TIMEOUT)?;
    let result = if allowed {
        frame
            .and_then(Frame::parse)
            .ok_or(Denied)
            .and_then(|selection| record_selected(stream, grant, store, &selection))
    } else {
        Err(Denied)
    };
    let status = match result {
        Ok(Recorded) => RECORDED,
        Ok(Retained) => RETAINED,
        Err(Denied) => DENIED,
        Err(StaleSelection) => STALE,
        Err(ReadRejected) => READ_REJECTED,
        Err(DecisionUnconfirmed) => UNCONFIRMED,
    };
    write_frame(stream, &[status])
}

/// Submit one exact selector to the named private endpoint after checking its
/// owner, mode, and kernel peer UID. Never retry. On `DecisionUnconfirmed`,
/// check passive once-recovery history instead of assuming non-commit.
pub fn request(
    path: &Path,
    server_uid: u32,
    selection: &OnceRecoverySelection,
) -> Result<OnceRecoveryResult, OnceRecoveryError> {
    let frame = Frame::new(selection);
    if !frame.is_valid() {
        return Err(Denied);
    }
    let bytes = serde_json::to_vec(&frame).map_err(|_| Denied)?;
    if bytes.len() > MAX_REQUEST {
        return Err(Denied);
    }

    let mode = endpoint_mode(path, server_uid).map_err(|_| DecisionUnconfirmed)?;
    let metadata = fs::symlink_metadata(path).map_err(|_| DecisionUnconfirmed)?;
    if !metadata.file_type().is_socket()
        || metadata.uid() != server_uid
        || metadata.mode() & 0o7777 != mode
    {
        return Err(DecisionUnconfirmed);
    }
    let address = SocketAddrUnix::new(path).map_err(|_| DecisionUnconfirmed)?;
    // Do not block or retry when the listener backlog is full.
    let fd = socket_with(
        AddressFamily::UNIX,
        SocketType::STREAM,
        SocketFlags::CLOEXEC | SocketFlags::NONBLOCK,
        None,
    )
    .map_err(|_| DecisionUnconfirmed)?;
    connect(&fd, &address).map_err(|_| DecisionUnconfirmed)?;
    let peer = sockopt::socket_peercred(&fd).map_err(|_| DecisionUnconfirmed)?;
    if peer.uid.as_raw() != server_uid {
        return Err(Denied);
    }
    let mut stream = UnixStream::from(fd);
    stream
        .set_nonblocking(false)
        .map_err(|_| DecisionUnconfirmed)?;
    write_frame(&mut stream, &bytes).map_err(|_| DecisionUnconfirmed)?;

    let mut reply = [0; 2];
    match read_to_eof(&mut stream, &mut reply, REPLY_TIMEOUT).map_err(|_| DecisionUnconfirmed)? {
        Some([RECORDED]) => Ok(Recorded),
        Some([RETAINED]) => Ok(Retained),
        Some([DENIED]) => Err(Denied),
        Some([STALE]) => Err(StaleSelection),
        Some([READ_REJECTED]) => Err(ReadRejected),
        _ => Err(DecisionUnconfirmed),
    }
}

fn remaining(deadline: Instant) -> io::Result<Duration> {
    let duration = deadline.saturating_duration_since(Instant::now());
    if duration.is_zero() {
        Err(io::ErrorKind::TimedOut.into())
    } else {
        Ok(duration)
    }
}

// Full buffer means oversize; leave one byte beyond the actual limit.
fn read_to_eof<'a>(
    stream: &mut UnixStream,
    buffer: &'a mut [u8],
    timeout: Duration,
) -> io::Result<Option<&'a [u8]>> {
    let deadline = Instant::now() + timeout;
    let mut used = 0;
    while used < buffer.len() {
        stream.set_read_timeout(Some(remaining(deadline)?))?;
        match stream.read(&mut buffer[used..]) {
            Ok(0) => return Ok(Some(&buffer[..used])),
            Ok(n) => used += n,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
            Err(error) => return Err(error),
        }
    }
    Ok(None)
}

fn write_frame(stream: &mut UnixStream, mut frame: &[u8]) -> io::Result<()> {
    let deadline = Instant::now() + IO_TIMEOUT;
    while !frame.is_empty() {
        stream.set_write_timeout(Some(remaining(deadline)?))?;
        match stream.write(frame) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(n) => frame = &frame[n..],
            Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
            Err(error) => return Err(error),
        }
    }
    stream.shutdown(Shutdown::Write)
}

#[cfg(test)]
mod tests {
    use super::*;
    use flow_model::{
        native_hold::{HoldDetails, HoldReason, HoldSummary},
        native_repeat::RepeatRisk,
        native_task::TaskCommands,
        once_recovery::{OnceRecoveryAction, OnceRecoveryRequest},
        protected_admission::{WriteScope, WriteSet},
    };
    use flow_store::native_task::SqliteTaskStore;
    use std::{
        os::unix::{
            fs::{DirBuilderExt, PermissionsExt},
            net::UnixListener,
        },
        path::PathBuf,
        thread,
    };

    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> Self {
            let preferred = PathBuf::from("/tmp/opencode");
            let parent = if preferred.is_dir() {
                preferred
            } else {
                std::env::temp_dir()
            };
            for index in 0.. {
                let path =
                    parent.join(format!("rustflow-once-wire-{}-{index}", std::process::id()));
                match fs::DirBuilder::new().mode(0o700).create(&path) {
                    Ok(()) => return Self(path),
                    Err(err) if err.kind() == io::ErrorKind::AlreadyExists => (),
                    Err(err) => panic!("create wire fixture: {err}"),
                }
            }
            unreachable!()
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn key(value: &str) -> StableKey {
        StableKey::new(value).unwrap()
    }

    fn selection(deployment: Deployment) -> OnceRecoverySelection {
        let invocation = |c: &str| InvocationId {
            run: c.repeat(128),
            revision: "v".repeat(128),
            task: "t".repeat(128),
        };
        OnceRecoverySelection {
            deployment,
            invocation: invocation("o"),
            attempt: key(&"a".repeat(128)),
            hold_generation: i64::MAX,
            replacement: invocation("r"),
        }
    }

    #[test]
    fn only_bounded_exact_frames_reach_the_store() {
        let scratch = Scratch::new();
        let mut store =
            SqliteTaskStore::initialize(&scratch.0.join("native.sqlite"), &"n".repeat(128))
                .unwrap();
        let selection = selection(store.deployment().clone());
        let uid = rustix::process::geteuid().as_raw();
        let mut grant = PeerOnceRecoveryGrant {
            uid,
            decision: OnceRecoveryRequest {
                authority: selection.deployment.clone(),
                original: HoldDetails {
                    summary: HoldSummary {
                        invocation: selection.invocation.clone(),
                        attempt: selection.attempt.as_str().into(),
                        epoch: 1,
                        generation: selection.hold_generation,
                        reason: HoldReason::CancelledAfterAdmission,
                    },
                    writes: WriteSet::new(
                        key(&selection.deployment.namespace),
                        &[WriteScope::Asset {
                            asset: key("orders"),
                            partition: None,
                        }],
                    )
                    .unwrap(),
                },
                replacement: selection.replacement.clone(),
                actor: key("operator"),
                reason: key("reviewed"),
                action: OnceRecoveryAction::DeliberateRepeat {
                    risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
                },
            },
        };
        let frame = Frame::new(&selection);
        let exact = serde_json::to_vec(&frame).unwrap();
        let send = |bytes: &[u8], grant: &PeerOnceRecoveryGrant, store: &mut SqliteTaskStore| {
            let (mut server, mut client) = UnixStream::pair().unwrap();
            write_frame(&mut client, bytes).unwrap();
            serve_one(&mut server, grant, store).unwrap();
            let mut reply = Vec::new();
            client.read_to_end(&mut reply).unwrap();
            reply
        };
        let mut bytes = exact.clone();
        bytes.resize(MAX_REQUEST, b' ');
        // The grant matches but there is no live hold: the exact frame reaches SQLite.
        assert_eq!(send(&bytes, &grant, &mut store), [STALE]);
        bytes.push(b' ');
        assert_eq!(send(&bytes, &grant, &mut store), [DENIED]);
        grant.uid ^= 1;
        assert_eq!(send(&exact, &grant, &mut store), [DENIED]);
        grant.uid = uid;

        for version in 1..VERSION {
            let bytes = serde_json::to_vec(&Frame {
                version,
                ..Frame::new(&selection)
            })
            .unwrap();
            assert_eq!(send(&bytes, &grant, &mut store), [DENIED]);
        }
        let positional = serde_json::json!([
            frame.version,
            frame.namespace,
            frame.incarnation,
            frame.run,
            frame.revision,
            frame.task,
            frame.attempt,
            frame.hold_generation,
            frame.replacement_run,
            frame.replacement_revision,
            frame.replacement_task,
        ]);
        assert_eq!(
            send(
                &serde_json::to_vec(&positional).unwrap(),
                &grant,
                &mut store
            ),
            [DENIED]
        );
        let mut extra = exact.clone();
        extra.extend_from_slice(b"{}");
        assert!(extra.len() <= MAX_REQUEST);
        assert_eq!(send(&extra, &grant, &mut store), [DENIED]);
        for field in [
            "version", "action", "actor", "reason", "writes", "risk", "seal",
        ] {
            let mut extra = exact.clone();
            extra.pop();
            extra.extend_from_slice(format!(",\"{field}\":7}}").as_bytes());
            assert_eq!(send(&extra, &grant, &mut store), [DENIED]);
        }
    }

    #[test]
    fn client_requires_a_complete_single_status_on_the_private_socket() {
        let scratch = Scratch::new();
        let uid = rustix::process::geteuid().as_raw();
        let path = scratch.0.join("socket");
        let listener = UnixListener::bind(&path).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        listener.set_nonblocking(true).unwrap();
        let selection = selection(Deployment {
            namespace: "n".repeat(128),
            incarnation: "i".repeat(128),
        });
        let expected_frame = serde_json::to_vec(&Frame::new(&selection)).unwrap();
        assert!(request(&path, uid ^ 1, &selection).is_err());
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        let replies: &[(&[u8], _)] = &[
            (&[RECORDED], Ok(Recorded)),
            (&[RETAINED], Ok(Retained)),
            (&[DENIED], Err(Denied)),
            (&[STALE], Err(StaleSelection)),
            (&[UNCONFIRMED], Err(DecisionUnconfirmed)),
            (&[READ_REJECTED], Err(ReadRejected)),
            (&[], Err(DecisionUnconfirmed)),
            (&[RECORDED, RETAINED], Err(DecisionUnconfirmed)),
            (&[10], Err(DecisionUnconfirmed)),
        ];
        thread::scope(|scope| {
            scope.spawn(|| {
                for (reply, _) in replies {
                    let deadline = Instant::now() + IO_TIMEOUT;
                    let mut stream = loop {
                        match listener.accept() {
                            Ok((stream, _)) => break stream,
                            Err(error)
                                if error.kind() == io::ErrorKind::WouldBlock
                                    && Instant::now() < deadline =>
                            {
                                thread::sleep(Duration::from_millis(1));
                            }
                            Err(error) => panic!("accept test connection: {error}"),
                        }
                    };
                    let mut frame = [0; MAX_REQUEST + 1];
                    assert_eq!(
                        read_to_eof(&mut stream, &mut frame, IO_TIMEOUT).unwrap(),
                        Some(expected_frame.as_slice())
                    );
                    write_frame(&mut stream, reply).unwrap();
                }
            });
            for (_, expected) in replies {
                assert_eq!(&request(&path, uid, &selection), expected);
            }
        });
    }

    #[test]
    fn read_deadline_requires_peer_half_close() {
        let (mut server, mut client) = UnixStream::pair().unwrap();
        client.write_all(&[RECORDED]).unwrap();
        let mut frame = [0; 2];
        let error = read_to_eof(&mut server, &mut frame, Duration::from_millis(20)).unwrap_err();
        assert!(matches!(
            error.kind(),
            io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
        ));
    }
}
