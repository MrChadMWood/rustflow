//! Passive projection of exact native invocation evidence, not a recovery selector.
use super::Error;
use flow_model::{
    native_hold::HoldReason,
    native_task::{InvocationId, OutcomeStatus, valid_key},
    protected_admission::WriteScope,
};
use flow_store::native_task::{
    CatalogInvocationEvidence, CatalogRecoveryHold, MAX_CATALOG_INVOCATIONS, SqliteTaskStore,
};
use serde_json::{Value, json};
use std::{ffi::OsString, path::Path};

const INVALID: Error = Error("INVALID_ARGUMENTS");
const SOURCE_FAILED: Error = Error("CATALOG_SOURCE_FAILED");

pub(super) fn selection(run: &str, args: &[OsString]) -> Result<Vec<InvocationId>, Error> {
    if args.is_empty() || args.len() > MAX_CATALOG_INVOCATIONS {
        return Err(INVALID);
    }
    let mut ids = args
        .iter()
        .map(|arg| {
            // Slash is not a native key character. A joined pair also keeps
            // a literal key like "--archive" from becoming a command flag.
            let (revision, task) = arg
                .to_str()
                .and_then(|s| s.split_once('/'))
                .ok_or(INVALID)?;
            exact_id(run, revision, task)
        })
        .collect::<Result<Vec<_>, _>>()?;
    ids.sort_unstable();
    if ids.windows(2).any(|ids| ids[0] == ids[1]) {
        return Err(INVALID);
    }
    Ok(ids)
}

fn exact_id(run: &str, revision: &str, task: &str) -> Result<InvocationId, Error> {
    if ![run, revision, task].into_iter().all(valid_key) {
        return Err(INVALID);
    }
    Ok(InvocationId {
        run: run.to_owned(),
        revision: revision.to_owned(),
        task: task.to_owned(),
    })
}

pub(super) fn execute(args: &[OsString]) -> Result<Value, Error> {
    let [db, run, revision, task] = args else {
        return Err(INVALID);
    };
    let invocation = exact_id(
        run.to_str().ok_or(INVALID)?,
        revision.to_str().ok_or(INVALID)?,
        task.to_str().ok_or(INVALID)?,
    )?;
    let store = SqliteTaskStore::open_read_only(Path::new(db)).map_err(|_| SOURCE_FAILED)?;
    let evidence = store
        .read_catalog_invocation(&invocation)
        .map_err(|_| SOURCE_FAILED)?;
    Ok(project_point(&invocation, evidence.as_ref()))
}

pub(super) fn project_selection(
    ids: &[InvocationId],
    evidence: &[Option<CatalogInvocationEvidence>],
) -> Option<Value> {
    if ids.is_empty() {
        return None;
    }
    let points: Vec<_> = ids
        .iter()
        .zip(evidence)
        .map(|(id, point)| project_point(id, point.as_ref()))
        .collect();
    Some(json!({"format":"rustflow.catalog-invocation-evidence/1","points":points}))
}

pub(super) fn project_point(
    invocation: &InvocationId,
    evidence: Option<&CatalogInvocationEvidence>,
) -> Value {
    let accepted = evidence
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
        .and_then(|point| point.recovery_hold.as_ref())
        .map(hold_detail);
    json!({
        "invocation": invocation,
        "found": evidence.is_some(),
        "captured_at": evidence.map(|point| point.captured_at),
        "accepted": accepted,
        "recovery_hold": recovery_hold,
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
