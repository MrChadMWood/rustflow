//! Private, one-shot Linux transport for exact SQLite combined reconciliation.
use super::{
    CombinedOperatorError::{self, *},
    CombinedReconciliationSelection, CombinedReconciliationVerifier,
    PeerCombinedReconciliationGrant, reconcile_selected,
};
use crate::operator_recovery::unix_wire::{
    ConnectError, IO_TIMEOUT, REPLY_TIMEOUT, connect_private, read_to_eof, write_frame,
};
use flow_model::{
    native_task::{Deployment, InvocationId, valid_key},
    protected_admission::StableKey,
};
use flow_store::{native_artifacts::LocalArtifacts, native_task::SqliteTaskStore};
use serde::{Deserialize, Serialize};
use std::{io, os::unix::net::UnixStream, path::Path, time::Instant};

const VERSION: u8 = 8;
const MAX_REQUEST: usize = 1024;
// Disjoint from other recovery modes. Confirmed covers a fresh decision or
// exact replay. No status conveys dispatch authority.
const CONFIRMED: u8 = 18;
const DENIED: u8 = 19;
const UNCONFIRMED: u8 = 20;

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
}

impl<T: AsRef<str>> Frame<T> {
    fn is_valid(&self) -> bool {
        self.hold_generation > 0
            && [
                &self.namespace,
                &self.incarnation,
                &self.run,
                &self.revision,
                &self.task,
                &self.attempt,
            ]
            .into_iter()
            .all(|key| valid_key(key.as_ref()))
    }
}

impl<'a> Frame<&'a str> {
    fn new(selection: &'a CombinedReconciliationSelection) -> Self {
        Self {
            version: VERSION,
            namespace: &selection.deployment.namespace,
            incarnation: &selection.deployment.incarnation,
            run: &selection.invocation.run,
            revision: &selection.invocation.revision,
            task: &selection.invocation.task,
            attempt: selection.attempt.as_str(),
            hold_generation: selection.hold_generation,
        }
    }
}

impl Frame<String> {
    fn parse(bytes: &[u8]) -> Option<CombinedReconciliationSelection> {
        if bytes.len() > MAX_REQUEST
            || bytes.iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'{')
        {
            return None;
        }
        let frame: Self = serde_json::from_slice(bytes).ok()?;
        if frame.version != VERSION || !frame.is_valid() {
            return None;
        }
        Some(CombinedReconciliationSelection {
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
        })
    }
}

/// Serve one accepted blocking stream from a deployment-owned private listener.
/// A single flat v8 selector (at most 1024 bytes) must end with a write
/// half-close. The reply is a single status byte and a write half-close. The
/// grant supplies all policy and evidence. I/O failure after arbitration does
/// not establish non-commit; the caller should inspect passive history.
pub fn serve_one(
    stream: &mut UnixStream,
    grant: &PeerCombinedReconciliationGrant,
    store: &mut SqliteTaskStore,
    verifier: &mut impl CombinedReconciliationVerifier,
    artifacts: &LocalArtifacts,
    byte_limit: u64,
    deadline: Instant,
) -> io::Result<()> {
    let allowed = rustix::net::sockopt::socket_peercred(&*stream)
        .is_ok_and(|peer| peer.uid.as_raw() == grant.uid);
    let mut buffer = [0; MAX_REQUEST + 1];
    let frame = read_to_eof(stream, &mut buffer, IO_TIMEOUT)?;
    let result = if allowed {
        frame
            .and_then(Frame::parse)
            .ok_or(Denied)
            .and_then(|selection| {
                reconcile_selected(
                    stream, grant, store, &selection, verifier, artifacts, byte_limit, deadline,
                )
            })
    } else {
        Err(Denied)
    };
    write_frame(
        stream,
        &[match result {
            Ok(_) => CONFIRMED,
            Err(Denied) => DENIED,
            Err(DecisionUnconfirmed) => UNCONFIRMED,
        }],
    )
}

/// Submit one selector to a private socket with the expected owner, mode and
/// kernel peer UID. Never retry; inspect passive combined reconciliation
/// history if the reply is unconfirmed.
pub fn request(
    path: &Path,
    server_uid: u32,
    selection: &CombinedReconciliationSelection,
) -> Result<(), CombinedOperatorError> {
    let frame = Frame::new(selection);
    if !frame.is_valid() {
        return Err(Denied);
    }
    let bytes = serde_json::to_vec(&frame).map_err(|_| Denied)?;
    if bytes.len() > MAX_REQUEST {
        return Err(Denied);
    }
    let mut stream = connect_private(path, server_uid).map_err(|e| match e {
        ConnectError::PeerMismatch => Denied,
        ConnectError::Unconfirmed => DecisionUnconfirmed,
    })?;
    write_frame(&mut stream, &bytes).map_err(|_| DecisionUnconfirmed)?;
    let mut reply = [0; 2];
    match read_to_eof(&mut stream, &mut reply, REPLY_TIMEOUT).map_err(|_| DecisionUnconfirmed)? {
        Some([CONFIRMED]) => Ok(()),
        Some([DENIED]) => Err(Denied),
        _ => Err(DecisionUnconfirmed),
    }
}

#[cfg(test)]
mod tests;
