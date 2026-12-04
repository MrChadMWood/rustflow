//! Private callsite experiment; no ordinary CLI selectors.
use super::{
    super::{
        Entry, Publication, check_claim, finish, predecessor_bundle, verify_predecessor,
        wire::{AttemptReply, Object, Plan, Scalar, WireValue, parse_reply},
    },
    Deadline, Error, LEASE_MS, Launch, PIPE_LIMIT, Result, exchange,
};
use flow_model::{identity::hex, native_task::TaskCommands, release::decode_hex};
use flow_store::native_task::SqliteTaskStore;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{collections::BTreeMap, path::Path, time::Instant};

const MODULE: &str = "flow_sdk._local_deferral_worker";
const CHECKPOINT_LIMIT: usize = 2048;

/// Re-parse with the actual child interpreter before creating or matching a
/// plan. The source/opt-in pairing cannot be asserted solely by the client.
fn verify(python: &Path, plan: &Plan) -> Result<()> {
    let frame = json!({
        "version": 1, "phase": "validate", "source": plan.source, "tasks": plan.tasks,
    });
    let raw = send(python, &frame, i64::MAX).map_err(|_| Error::Contract)?;
    if !matches!(
        serde_json::from_slice::<Object<ValidatedReply>>(&raw),
        Ok(Object(ValidatedReply {
            version: 1,
            status: ValidatedStatus::Validated
        })),
    ) {
        return Err(Error::Contract);
    }
    Ok(())
}

fn send(python: &Path, frame: &serde_json::Value, lease_until_ms: i64) -> Result<Vec<u8>> {
    let frame = serde_json::to_vec(frame).map_err(|_| Error::Child)?;
    let deadline = Deadline {
        local: Instant::now() + PIPE_LIMIT,
        unix_ms: lease_until_ms,
    };
    exchange(
        Launch::Direct(python),
        MODULE,
        &frame,
        vec![],
        || deadline.live(),
        Some(PIPE_LIMIT),
    )
}

#[derive(Clone, Copy)]
enum Route {
    OrdinaryReady,
    Continuation,
}

#[derive(Debug, PartialEq, Eq)]
enum Transition {
    NoClaim,
    Deferred,
    RetryWaiting,
    Accepted,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeferredReply<'a> {
    version: u8,
    status: DeferredStatus,
    delay_ms: u32,
    checkpoint_hex: &'a str,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum DeferredStatus {
    Deferred,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ValidatedReply {
    version: u8,
    status: ValidatedStatus,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum ValidatedStatus {
    Validated,
}

/// The pass through scheduler custody for one ready ID. Does not discover
/// work, spin on a wake, cancel by invocation, or retry an uncertain mutation.
fn step(
    store: &mut SqliteTaskStore,
    python: &Path,
    worker: &str,
    entry: &Entry<'_>,
    route: Route,
) -> Result<Transition> {
    let id = &entry.invocation.id;
    let opted_in = entry.task.deferral.is_some();
    let started = Instant::now();
    let (claim, phase, checkpoint) = match route {
        Route::Continuation => {
            if !opted_in {
                return Err(Error::Contract);
            }
            let Some((claim, bytes)) =
                store.claim_deferred_ordinary_preview(id, worker, LEASE_MS)?
            else {
                return Ok(Transition::NoClaim);
            };
            if claim.fence.epoch <= 1 || !(1..=CHECKPOINT_LIMIT).contains(&bytes.len()) {
                return Err(Error::Native);
            }
            (claim, "continuation", Some(bytes))
        }
        Route::OrdinaryReady => {
            let Some(claim) = store.claim(id, worker, LEASE_MS)? else {
                return Ok(Transition::NoClaim);
            };
            let phase = if !opted_in {
                "ordinary"
            } else if claim.fence.epoch == 1 {
                "first"
            } else {
                // Native ordinary claim positively checked a classified retry
                // prefix without deferral. This is not a continuation fallback.
                "classified_retry"
            };
            (claim, phase, None)
        }
    };
    check_claim(entry, &claim)?;
    if entry
        .task
        .deadline_at_ms
        .is_some_and(|cutoff| claim.lease_until_ms > cutoff)
    {
        return Err(Error::Native);
    }
    let mut inputs = BTreeMap::new();
    for predecessor in &claim.predecessors {
        verify_predecessor(store, &claim, predecessor, false)?;
        for (name, upstream) in &entry.task.inputs {
            if upstream == &predecessor.task {
                let bundle = predecessor_bundle(store, predecessor)?;
                inputs.insert(name, Scalar::from_bundle(&bundle)?);
            }
        }
    }
    let mut frame = json!({
        "version": 1, "phase": phase, "source": entry.source,
        "task": entry.task.name, "inputs": inputs,
    });
    if let Some(bytes) = checkpoint {
        frame["checkpoint_hex"] = json!(hex(&bytes));
    }
    let raw = send(python, &frame, claim.lease_until_ms)?;
    if let Ok(Object(DeferredReply {
        version: 1,
        status: DeferredStatus::Deferred,
        delay_ms,
        checkpoint_hex,
    })) = serde_json::from_slice(&raw)
    {
        if phase != "first" || !(2..=2 * CHECKPOINT_LIMIT).contains(&checkpoint_hex.len()) {
            return Err(Error::Child);
        }
        let bytes = decode_hex(checkpoint_hex).map_err(|_| Error::Child)?;
        // EOF plus successful child exit is required by exchange. SQLite owns
        // the canonical bytes check, wake time, absolute cutoff and fence.
        store
            .defer_ordinary_preview(&claim.fence, delay_ms, &bytes)
            .map_err(|_| Error::CompletionUnknown)?;
        return Ok(Transition::Deferred);
    }
    let value = match parse_reply(&raw)? {
        AttemptReply::Succeeded(WireValue::Scalar(scalar)) => Some(scalar.into_return()),
        AttemptReply::Failed => None,
        AttemptReply::Retryable if entry.task.retry.is_some() => {
            if store
                .record_preview_retry(&claim.fence)
                .map_err(|_| Error::CompletionUnknown)?
            {
                return Ok(Transition::RetryWaiting);
            }
            None
        }
        _ => return Err(Error::Child),
    };
    finish(
        store,
        &claim,
        value,
        None,
        None,
        None,
        Publication::Legacy(started),
    )?;
    Ok(Transition::Accepted)
}

/// Proposed CLI status payload, constructible only from a *coherent native
/// projection* of a waiting epoch-one deferral. A historical ack alone is
/// insufficient, and a later classified retry must retain RetryWaiting.
#[derive(Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum WaitStatus {
    Deferred { eligible_at_ms: i64 },
}

#[path = "authored_deferral_tests.rs"]
mod tests;
