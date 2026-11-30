//! One-request private Linux transport for inbox reconciliation.
use super::{
    OperatorRecoveryError, ReconcileHeldSelection, reconcile_selected,
    unix_peer::{PeerReconciliationGrant, UnixPeerAccess},
};
use crate::destination_inbox::InboxRecovery;
use flow_model::{
    identity::blob_digest, native_consumption::ProtectedConsumptionReconciliation,
    native_task::TaskCommands, protected_admission::StableKey,
};
use serde::Deserialize;
use std::{
    io::{self, Read, Write},
    os::unix::net::UnixStream,
    time::{Duration, Instant},
};

const MAX_REQUEST: usize = 1024;
const IO_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Deserialize)]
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
    let result = if let Some(mut access) = UnixPeerAccess::authenticate(&stream, grant) {
        match read_selection(&stream, grant) {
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

fn read_selection(
    mut stream: &UnixStream,
    grant: &PeerReconciliationGrant,
) -> Result<ReconcileHeldSelection, OperatorRecoveryError> {
    use OperatorRecoveryError::{Denied, InvalidSelection};
    let deadline = Instant::now() + IO_TIMEOUT;
    let mut buffer = [0; MAX_REQUEST + 1];
    let mut used = 0;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() || used > MAX_REQUEST {
            return Err(InvalidSelection);
        }
        stream
            .set_read_timeout(Some(remaining))
            .map_err(|_| InvalidSelection)?;
        match stream.read(&mut buffer[used..]) {
            Ok(0) => break,
            Ok(n) => used += n,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
            Err(_) => return Err(InvalidSelection),
        }
    }
    if buffer[..used].iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'{') {
        return Err(InvalidSelection);
    }
    let selection: Selection =
        serde_json::from_slice(&buffer[..used]).map_err(|_| InvalidSelection)?;
    if selection.version != 1 || selection.hold_generation <= 0 {
        return Err(InvalidSelection);
    }
    let attempt = StableKey::new(&selection.attempt).map_err(|_| InvalidSelection)?;
    if selection.namespace != grant.deployment.namespace
        || selection.incarnation != grant.deployment.incarnation
        || selection.run != grant.invocation.run
        || selection.revision != grant.invocation.revision
        || selection.task != grant.invocation.task
    {
        return Err(Denied);
    }
    let commit = blob_digest(
        &serde_json::to_vec(&(
            "rustflow/inbox-reconciliation-commit/v1",
            &grant.deployment,
            &grant.invocation,
            grant.actor.as_str(),
            grant.reason.as_str(),
            &grant.destination_scope,
            attempt.as_str(),
            selection.hold_generation,
        ))
        .expect("bounded reconciliation selector"),
    );
    Ok(ReconcileHeldSelection {
        deployment: grant.deployment.clone(),
        invocation: grant.invocation.clone(),
        attempt,
        hold_generation: selection.hold_generation,
        reason: grant.reason.clone(),
        commit: StableKey::new(&commit).expect("valid commit digest"),
    })
}
