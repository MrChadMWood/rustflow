//! One-request private Linux transport for recovery decisions.
use super::{
    OperatorRecoveryError, ReconcileHeldSelection, reconcile_selected,
    unix_held_resolution::{
        self, HeldResolutionError, HeldResolutionSelection, PeerHeldResolutionGrant,
    },
    unix_inbox_stop::{InboxStop, InboxStopError, InboxStopGrant, stop_and_release_selected},
    unix_peer::{PeerReconciliationGrant, UnixPeerAccess},
};
use crate::destination_inbox::InboxRecovery;
use flow_model::{
    identity::blob_digest,
    native_consumption::ProtectedConsumptionReconciliation,
    native_hold::HeldResolutionRecording,
    native_task::{Deployment, InvocationId, TaskCommands, valid_key},
    protected_admission::StableKey,
};
use flow_store::native_task::SqliteTaskStore;
use serde::{Deserialize, Serialize};
use std::{
    io::{self, Read, Write},
    os::unix::net::UnixStream,
    time::{Duration, Instant},
};

const MAX_REQUEST: usize = 1024;
const IO_TIMEOUT: Duration = Duration::from_secs(2);

mod client;
mod replacement;
pub use client::{
    InboxHoldSelector, endpoint_mode, submit, submit_eligibility, submit_held_resolution,
    submit_repeat, submit_seal, submit_stop, trusted_parents,
};
pub use replacement::{serve_eligibility_once, serve_repeat_once};

const RECONCILE: u8 = 1;
const STOP: u8 = 2;
const SEAL: u8 = 3;
const HELD_RESOLUTION: u8 = 6;
const HELD_RESOLUTION_RECORDED: u8 = 11;
const SEALED: u8 = 8;
const RELEASED: u8 = 6;
const DELIVERY_WON: u8 = 7;
/// Stop reply: the route refuses assessed release; nothing was written.
const RELEASE_REFUSED: u8 = 9;
/// Seal replies: definitively refused before any write; no seal exists.
const SEAL_REFUSED: u8 = 12;
const SEAL_REFUSED_GATE_AUTHORIZED: u8 = 13;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    version: u8,
    namespace: String,
    incarnation: String,
    run: String,
    revision: String,
    task: String,
    attempt: String,
    hold_generation: i64,
}

/// Serve one accepted blocking stream from a deployment-owned restricted
/// listener. The peer sends a bounded JSON selection and half-closes its
/// write end. Returns one byte (`0` committed, `1` denied, `2` invalid,
/// `3` stale, `4` unresolved, `5` store rejected). An ambiguous reply or a
/// store rejection is not proof that no decision committed; inspect history.
/// The caller provisions the native store, exact grant and read-only inbox.
pub fn serve_once<S>(
    mut stream: UnixStream,
    grant: &PeerReconciliationGrant,
    store: &mut S,
    inbox: &mut InboxRecovery,
) -> io::Result<()>
where
    S: ProtectedConsumptionReconciliation + TaskCommands,
{
    stream.set_write_timeout(Some(IO_TIMEOUT))?;
    let access = UnixPeerAccess::authenticate(&stream, grant);
    // Read a bounded frame even on denial so a well-behaved client's queued
    // request does not race the refusal and get the connection reset instead.
    // Never parse or act on a denied peer's request.
    let mut buffer = [0; MAX_REQUEST + 1];
    let frame = read_frame(&stream, &mut buffer);
    let result = if let Some(mut access) = access {
        match frame.and_then(|bytes| parse_selection(bytes, grant)) {
            Ok(selection) => reconcile_selected(store, &mut access, inbox, selection).map(|_| ()),
            Err(refusal) => Err(refusal),
        }
    } else {
        Err(OperatorRecoveryError::Denied)
    };
    stream.write_all(&[match result {
        Ok(()) => 0,
        Err(OperatorRecoveryError::Denied) => 1,
        Err(OperatorRecoveryError::InvalidSelection) => 2,
        Err(OperatorRecoveryError::StaleSelection) => 3,
        Err(OperatorRecoveryError::UnresolvedDestination) => 4,
        Err(OperatorRecoveryError::StoreRejected) => 5,
    }])
}

fn read_frame<'a>(
    mut stream: &UnixStream,
    buffer: &'a mut [u8],
) -> Result<&'a [u8], OperatorRecoveryError> {
    use OperatorRecoveryError::InvalidSelection;
    let deadline = Instant::now() + IO_TIMEOUT;
    let mut used = 0;
    loop {
        if used == buffer.len() {
            return Err(InvalidSelection);
        }
        stream
            .set_read_timeout(Some(remaining(deadline).map_err(|_| InvalidSelection)?))
            .map_err(|_| InvalidSelection)?;
        match stream.read(&mut buffer[used..]) {
            Ok(0) => break,
            Ok(n) => used += n,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
            Err(_) => return Err(InvalidSelection),
        }
    }
    Ok(&buffer[..used])
}

fn remaining(deadline: Instant) -> io::Result<Duration> {
    let duration = deadline.saturating_duration_since(Instant::now());
    if duration.is_zero() {
        Err(io::ErrorKind::TimedOut.into())
    } else {
        Ok(duration)
    }
}

fn write_until(mut stream: &UnixStream, mut bytes: &[u8], deadline: Instant) -> io::Result<()> {
    while !bytes.is_empty() {
        stream.set_write_timeout(Some(remaining(deadline)?))?;
        match stream.write(bytes) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(n) => bytes = &bytes[n..],
            Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

/// Serve only stop-and-release requests. Reconciliation frames are invalid
/// here, even for the same UID and hold. Never return receipts over this wire.
pub fn serve_stop_once(
    mut stream: UnixStream,
    grant: &InboxStopGrant,
    store: &mut SqliteTaskStore,
    inbox: &mut InboxStop,
) -> io::Result<()> {
    stream.set_write_timeout(Some(IO_TIMEOUT))?;
    let allowed = rustix::net::sockopt::socket_peercred(&stream)
        .is_ok_and(|peer| peer.uid.as_raw() == grant.uid);
    let mut buffer = [0; MAX_REQUEST + 1];
    let frame = read_frame(&stream, &mut buffer);
    let reply = if !allowed {
        1
    } else if let Ok(selector) = frame.and_then(|bytes| parse_frame(bytes, STOP)) {
        match stop_and_release_selected(&stream, grant, store, inbox, &selector) {
            Ok(_) => RELEASED,
            Err(InboxStopError::Denied) => 1,
            Err(InboxStopError::StaleSelection) => 3,
            Err(InboxStopError::DeliveryWon) => DELIVERY_WON,
            Err(InboxStopError::ReleaseRefused) => RELEASE_REFUSED,
            Err(
                InboxStopError::ReadRejected
                | InboxStopError::StopUnconfirmed
                | InboxStopError::ReleaseUnconfirmed,
            ) => 5,
        }
    } else {
        2
    };
    stream.write_all(&[reply])
}

/// Handle only the bounded seal request on an accepted private connection.
/// Reply `8` acknowledges a new or retained seal; `1` denied, `2` invalid,
/// `3` stale, `12` refused and `13` refused because the gate was authorized
/// (both definite: nothing was written), and `5` unconfirmed.
pub fn serve_seal_once(
    mut stream: UnixStream,
    grant: &super::unix_seal::PeerSealGrant,
    store: &mut impl flow_model::native_dispatch_gate::DispatchGateSealing,
) -> io::Result<()> {
    use super::unix_seal::{SealGateError, SealGateSelection, seal_selected};
    stream.set_write_timeout(Some(IO_TIMEOUT))?;
    let allowed = rustix::net::sockopt::socket_peercred(&stream)
        .is_ok_and(|peer| peer.uid.as_raw() == grant.uid);
    let mut buffer = [0; MAX_REQUEST + 1];
    let frame = read_frame(&stream, &mut buffer);
    let reply = if !allowed {
        1
    } else if let Ok(selector) = frame.and_then(|bytes| parse_frame(bytes, SEAL)) {
        let selection = SealGateSelection {
            deployment: selector.deployment,
            invocation: selector.invocation,
            attempt: selector.attempt,
            hold_generation: selector.generation,
        };
        match seal_selected(&stream, grant, store, &selection) {
            Ok(_) => SEALED,
            Err(SealGateError::Denied) => 1,
            Err(SealGateError::StaleSelection) => 3,
            Err(SealGateError::Refused) => SEAL_REFUSED,
            Err(SealGateError::GateAuthorized) => SEAL_REFUSED_GATE_AUTHORIZED,
            Err(SealGateError::ReadRejected | SealGateError::SealUnconfirmed) => 5,
        }
    } else {
        2
    };
    stream.write_all(&[reply])
}

/// Serve one v6 held-resolution request on an accepted private blocking stream.
/// The peer half-closes after at most 1024 bytes. Request and reply I/O each
/// have a two-second deadline; the caller supplies the store and its limits.
/// The flat seal selector fields identify the hold; only the grant supplies
/// policy. Reply `11` acknowledges a new or retained audit; `1` is denied,
/// `2` invalid, `3` stale, and `5` unconfirmed. If in doubt, inspect passive
/// history. An acknowledgment never authorizes dispatch.
pub fn serve_held_resolution_once(
    stream: UnixStream,
    grant: &PeerHeldResolutionGrant,
    store: &mut impl HeldResolutionRecording,
) -> io::Result<()> {
    let allowed = rustix::net::sockopt::socket_peercred(&stream)
        .is_ok_and(|peer| peer.uid.as_raw() == grant.uid);
    let mut buffer = [0; MAX_REQUEST + 1];
    // Read a bounded frame even on denial, but never parse or act on it.
    let frame = read_frame(&stream, &mut buffer);
    let reply = if !allowed {
        1
    } else if let Ok(selector) = frame.and_then(|bytes| parse_frame(bytes, HELD_RESOLUTION)) {
        let selection = HeldResolutionSelection {
            deployment: selector.deployment,
            invocation: selector.invocation,
            attempt: selector.attempt,
            hold_generation: selector.generation,
        };
        match unix_held_resolution::record_selected(&stream, grant, store, &selection) {
            Ok(_) => HELD_RESOLUTION_RECORDED,
            Err(HeldResolutionError::Denied) => 1,
            Err(HeldResolutionError::StaleSelection) => 3,
            Err(HeldResolutionError::DecisionUnconfirmed) => 5,
        }
    } else {
        2
    };
    write_until(&stream, &[reply], Instant::now() + IO_TIMEOUT)
}

fn parse_frame(bytes: &[u8], version: u8) -> Result<InboxHoldSelector, OperatorRecoveryError> {
    parse_object::<Selection>(bytes)?.into_selector(version)
}

fn parse_object<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Result<T, OperatorRecoveryError> {
    use OperatorRecoveryError::InvalidSelection;
    if bytes.iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'{') {
        return Err(InvalidSelection);
    }
    serde_json::from_slice(bytes).map_err(|_| InvalidSelection)
}

impl Selection {
    fn into_selector(self, version: u8) -> Result<InboxHoldSelector, OperatorRecoveryError> {
        use OperatorRecoveryError::InvalidSelection;
        let selector = InboxHoldSelector {
            deployment: Deployment {
                namespace: self.namespace,
                incarnation: self.incarnation,
            },
            invocation: InvocationId {
                run: self.run,
                revision: self.revision,
                task: self.task,
            },
            attempt: StableKey::new(&self.attempt).map_err(|_| InvalidSelection)?,
            generation: self.hold_generation,
        };
        if self.version != version || !selector.is_valid() {
            return Err(InvalidSelection);
        }
        Ok(selector)
    }
}

impl InboxHoldSelector {
    fn is_valid(&self) -> bool {
        self.generation > 0
            && valid_key(&self.deployment.namespace)
            && valid_key(&self.deployment.incarnation)
            && self.invocation.is_valid()
    }
}

fn parse_selection(
    bytes: &[u8],
    grant: &PeerReconciliationGrant,
) -> Result<ReconcileHeldSelection, OperatorRecoveryError> {
    let selection = parse_frame(bytes, RECONCILE)?;
    if selection.deployment != grant.deployment || selection.invocation != grant.invocation {
        return Err(OperatorRecoveryError::Denied);
    }
    let commit = blob_digest(
        &serde_json::to_vec(&(
            "rustflow/inbox-reconciliation-commit/v1",
            &grant.deployment,
            &grant.invocation,
            grant.actor.as_str(),
            grant.reason.as_str(),
            &grant.destination_scope,
            selection.attempt.as_str(),
            selection.generation,
        ))
        .expect("bounded reconciliation selector"),
    );
    Ok(ReconcileHeldSelection {
        deployment: grant.deployment.clone(),
        invocation: grant.invocation.clone(),
        attempt: selection.attempt,
        hold_generation: selection.generation,
        reason: grant.reason.clone(),
        commit: StableKey::new(&commit).expect("valid commit digest"),
    })
}
