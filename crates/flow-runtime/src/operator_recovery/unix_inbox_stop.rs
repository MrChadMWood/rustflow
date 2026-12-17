//! Trusted assessed exclusion release for the bounded SQLite inbox.
use super::unix_inbox::InboxHoldSelector;
use flow_model::{
    Error,
    native_consumption::{ProtectedConsumptionHistory, ProtectedConsumptionReconciliation},
    native_hold::{HoldReleaseReceipt, StoppedAndAssessed},
    native_task::{TaskCommands, valid_digest},
    protected_admission::{StableKey, WriteSet},
};
use flow_store::{
    destination_inbox::{Inbox, InboxTerminal},
    native_task::SqliteTaskStore,
};
use std::{os::unix::net::UnixStream, path::Path};

/// Deployment-owned authorization, distinct from a reconciliation grant.
/// Only use when the complete declared effects of this operation go through
/// the pinned inbox protocol. A stopped inbox is not evidence of process exit.
pub struct InboxStopGrant {
    pub uid: u32,
    pub actor: StableKey,
    pub reason: StableKey,
    pub hold: InboxHoldSelector,
    pub destination_scope: String,
    pub writes: WriteSet,
}

/// A writer for the stop record and an independent, read-only verifier, both
/// opened against the same deployment-owned inbox. The path (and its inode)
/// must stay bound to the destination incarnation for the life of the service.
pub struct InboxStop {
    writer: Inbox,
    reader: Inbox,
    scope: String,
    writes: WriteSet,
}

impl InboxStop {
    pub fn open(path: &Path, scope: &str, writes: WriteSet) -> Result<Self, Error> {
        let unavailable = Error("DESTINATION_INBOX_UNAVAILABLE");
        Ok(Self {
            writer: Inbox::open_writer(path, scope, &writes).map_err(|_| unavailable)?,
            reader: Inbox::open_reader(path, scope, &writes).map_err(|_| unavailable)?,
            scope: scope.to_owned(),
            writes,
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum InboxStopError {
    Denied,
    StaleSelection,
    ReadRejected,
    /// Delivery is durable. Use a separate reconciliation decision.
    DeliveryWon,
    /// The store definitively refuses an assessed release for this hold's
    /// route (for example a gated original). Decided before any write: no
    /// inbox stop record and no native decision exist. Use reconciliation,
    /// a non-start seal or a held-resolution decision instead.
    ReleaseRefused,
    /// Stop may have committed but was not verified. No native release attempted.
    StopUnconfirmed,
    /// The stop is durable; consult passive release history for the native decision.
    ReleaseUnconfirmed,
}

/// Stop and release one exact outstanding inbox hold. The service must pass the
/// accepted stream it used to read the selector and its own configured grant.
/// This does not expose a wire command. Never infer repeat authority or clear
/// the hold merely because either transaction's acknowledgement was lost.
pub fn stop_and_release_selected(
    stream: &UnixStream,
    grant: &InboxStopGrant,
    store: &mut SqliteTaskStore,
    destination: &mut InboxStop,
    selector: &InboxHoldSelector,
) -> Result<HoldReleaseReceipt, InboxStopError> {
    use InboxStopError::*;
    let uid = rustix::net::sockopt::socket_peercred(stream)
        .map_err(|_| Denied)?
        .uid
        .as_raw();
    if uid != grant.uid
        || selector != &grant.hold
        || grant.destination_scope != destination.scope
        || !valid_digest(&grant.destination_scope)
        || grant.writes != destination.writes
    {
        return Err(Denied);
    }
    if store.deployment() != &selector.deployment {
        return Err(StaleSelection);
    }
    let held = store
        .inspect_held_consumption(&selector.invocation)
        .map_err(|_| ReadRejected)?
        .ok_or(StaleSelection)?;
    if held.hold.summary.invocation != selector.invocation
        || held.hold.summary.attempt != selector.attempt.as_str()
        || held.hold.summary.generation != selector.generation
    {
        return Err(StaleSelection);
    }
    if held.hold.writes != grant.writes || held.intent.scope_digest() != grant.destination_scope {
        return Err(Denied);
    }
    store
        .check_reconciliation_authority()
        .map_err(|_| StaleSelection)?;
    // A definite route refusal must be known before the destination stop is
    // written; otherwise a refused release would strand a stopped operation.
    if store
        .assessed_release_route_refused(&held.hold)
        .map_err(|_| ReadRejected)?
    {
        return Err(ReleaseRefused);
    }

    let stopped = match destination
        .writer
        .stop_if_undelivered(&held.intent, &grant.writes)
    {
        Ok(InboxTerminal::Stopped { assessment_digest }) => assessment_digest,
        Ok(InboxTerminal::Delivered(_)) => return Err(DeliveryWon),
        Err(_) => return Err(StopUnconfirmed),
    };
    // Only the independent verified record supplies the native assessment.
    let evidence = match destination.reader.terminal(&held.intent) {
        Ok(Some(InboxTerminal::Stopped { assessment_digest })) if assessment_digest == stopped => {
            assessment_digest
        }
        _ => return Err(StopUnconfirmed),
    };
    let request = StoppedAndAssessed {
        deployment: selector.deployment.clone(),
        hold: held.hold,
        actor: grant.actor.clone(),
        reason: grant.reason.clone(),
        evidence,
    };
    store
        .release_stopped_and_assessed(&request, |candidate| candidate == &request)
        .map_err(|_| ReleaseUnconfirmed)
}
