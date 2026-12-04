//! Passive projection of one native SQLite invocation, not a recovery selector.
use super::{Error, Success, command};
use flow_model::{
    native_hold::HoldReason,
    native_task::{InvocationId, OutcomeStatus, valid_key},
    protected_admission::WriteScope,
};
use flow_store::native_task::{CatalogRecoveryHold, SqliteTaskStore};
use serde_json::{Value, json};
use std::{ffi::OsString, path::Path};

const INVALID: Error = Error("INVALID_ARGUMENTS");
const SOURCE_FAILED: Error = Error("CATALOG_SOURCE_FAILED");

pub(super) fn execute(args: &[OsString]) -> Result<Success, Error> {
    let [db, run, revision, task] = args else {
        return Err(INVALID);
    };
    let key = |arg: &OsString| {
        arg.to_str()
            .filter(|s| valid_key(s))
            .map(str::to_owned)
            .ok_or(INVALID)
    };
    let invocation = InvocationId {
        run: key(run)?,
        revision: key(revision)?,
        task: key(task)?,
    };
    let store = SqliteTaskStore::open_read_only(Path::new(db)).map_err(|_| SOURCE_FAILED)?;
    let evidence = store
        .read_catalog_invocation(&invocation)
        .map_err(|_| SOURCE_FAILED)?;
    let accepted = evidence
        .as_ref()
        .and_then(|point| point.accepted.as_ref())
        .map(|receipt| {
            let completion = &receipt.completion;
            let status = match completion.status {
                OutcomeStatus::Succeeded => "succeeded",
                OutcomeStatus::Failed => "failed",
            };
            json!({
                "commit": completion.commit,
                "status": status,
                "outcome_digest": completion.outcome,
                "namespace": completion.fence.deployment.namespace,
                "attempt_incarnation": completion.fence.deployment.incarnation,
                "attempt": completion.fence.attempt,
                "epoch": completion.fence.epoch.to_string(),
            })
        });
    let recovery_hold = evidence
        .as_ref()
        .and_then(|point| point.recovery_hold.as_ref())
        .map(hold_detail);
    Ok(Success {
        data: json!({
            "invocation": invocation,
            "found": evidence.is_some(),
            "captured_at": evidence.as_ref().map(|point| point.captured_at),
            "accepted": accepted,
            "recovery_hold": recovery_hold,
        }),
        outcomes: command::no_domain_outcomes(),
    })
}

fn hold_detail(hold: &CatalogRecoveryHold) -> Value {
    let reason = |reason: &HoldReason| match reason {
        HoldReason::PriorDispatchUnresolved => json!({"kind": "prior_dispatch_unresolved"}),
        HoldReason::CancelledAfterAdmission => json!({"kind": "cancelled_after_admission"}),
        HoldReason::AcceptedFailure { commit } => {
            json!({"kind": "accepted_failure", "commit": commit})
        }
    };
    match hold {
        CatalogRecoveryHold::Unscoped {
            attempt,
            epoch,
            reason: why,
        } => json!({
            "kind": "unscoped",
            "attempt": attempt,
            "epoch": epoch.to_string(),
            "reason": reason(why),
        }),
        CatalogRecoveryHold::Scoped(hold) => {
            // These are the declaration tied to this exclusion, not accepted
            // asset evidence. Keep it inside the scoped hold, not the receipt.
            let declared_write_scopes: Vec<_> = hold
                .writes
                .scopes()
                .iter()
                .map(|scope| match scope {
                    WriteScope::Resource(key) => json!({"kind": "resource", "name": key.as_str()}),
                    WriteScope::Asset { asset, partition } => json!({
                        "kind": "asset",
                        "asset": asset.as_str(),
                        "partition": partition.as_ref().map(|key| key.as_str()),
                    }),
                })
                .collect();
            json!({
                "kind": "scoped",
                "attempt": hold.summary.attempt,
                "epoch": hold.summary.epoch.to_string(),
                "reservation_generation": hold.summary.generation.to_string(),
                "reason": reason(&hold.summary.reason),
                "namespace": hold.writes.namespace().as_str(),
                "declared_write_scopes": declared_write_scopes,
            })
        }
    }
}

#[cfg(test)]
mod fixture;
