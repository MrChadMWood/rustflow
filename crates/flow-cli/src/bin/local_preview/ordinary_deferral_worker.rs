//! Trusted, test-only producer/consumer of the private SQLite continuation.
use super::{
    super::{
        Publication, finish,
        wire::{AttemptReply, Object, Scalar, WireValue, parse_reply},
    },
    Deadline, Error, LEASE_MS, Launch, PIPE_LIMIT, Result, exchange_inner,
};
use flow_model::{
    identity::{blob_digest, hex},
    native_task::{Admission, Invocation, InvocationId, LossPolicy, TaskCommands},
    release::decode_hex,
};
use flow_store::native_task::{
    DeferredOrdinary, SqliteTaskStore,
    local_preview::{RUN, output_contract},
};
use serde::Deserialize;
use serde_json::json;
use std::{path::Path, time::Instant};

const FIXTURE_ARG: &str = "--ordinary-deferral-fixture";
const MAX_CHECKPOINT_BYTES: usize = 2048; // hex fits the unchanged reply bound

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeferredReply<'a> {
    version: u8,
    status: DeferredStatus,
    delay_ms: u32,
    checkpoint_hex: &'a str,
}

#[derive(Deserialize)]
enum DeferredStatus {
    #[serde(rename = "deferred")]
    Deferred,
}

fn deferred_reply(raw: &[u8]) -> Result<(u32, Vec<u8>)> {
    let Object(DeferredReply {
        version: 1,
        status: DeferredStatus::Deferred,
        delay_ms,
        checkpoint_hex,
    }) = serde_json::from_slice(raw).map_err(|_| Error::Child)?
    else {
        return Err(Error::Child);
    };
    Ok((delay_ms, checkpoint_bytes(checkpoint_hex)?))
}

fn checkpoint_bytes(encoded: &str) -> Result<Vec<u8>> {
    if !(2..=2 * MAX_CHECKPOINT_BYTES).contains(&encoded.len()) {
        return Err(Error::Child);
    }
    decode_hex(encoded).map_err(|_| Error::Child)
}

/// The fixture owner supplies the already-reviewed source and interpreter.
/// Neither the request nor a worker reply can select a fence or a new source.
struct Adapter<'a> {
    python: &'a Path,
    source: &'a str,
    worker: &'a str,
}

fn invocation(source: &str, task: &str) -> Invocation {
    let definition = blob_digest(source.as_bytes());
    Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: definition.clone(),
            task: task.into(),
        },
        definition,
        inputs: blob_digest(task.as_bytes()),
        output_contract: output_contract(),
        loss_policy: LossPolicy::Hold,
    }
}

impl Adapter<'_> {
    fn start(
        &self,
        store: &mut SqliteTaskStore,
        lease_ms: u32,
    ) -> Result<Option<(Admission, DeferredOrdinary)>> {
        let target = invocation(self.source, "source");
        let Some(claim) = store.claim(&target.id, self.worker, lease_ms)? else {
            return Ok(None);
        };
        if claim.invocation != target || claim.fence.epoch != 1 {
            return Err(Error::Child);
        }
        let raw = self.exchange(&claim, None)?;
        let (delay, bytes) = deferred_reply(&raw)?;
        // `exchange` only yields data after EOF and clean process exit.
        // The store owns canonical validation, absolute time, and the fence.
        // No failed exchange reaches the mutation, and no uncertain mutation
        // is retried by this adapter.
        let ack = store.defer_ordinary_preview(&claim.fence, delay, &bytes)?;
        Ok(Some((claim, ack)))
    }

    fn resume(&self, store: &mut SqliteTaskStore) -> Result<Option<Admission>> {
        let target = invocation(self.source, "source");
        let Some((claim, bytes)) =
            store.claim_deferred_ordinary_preview(&target.id, self.worker, LEASE_MS)?
        else {
            return Ok(None); // no exchange, no cold-claim fallback
        };
        if claim.invocation != target || claim.fence.epoch != 2 {
            return Err(Error::Child);
        }
        let started = Instant::now();
        let reply = self.exchange(&claim, Some(&bytes))?;
        let value = scalar_success(&reply)?;
        finish(
            store,
            &claim,
            Some(value.into_return()),
            None,
            None,
            None,
            Publication::Legacy(started),
        )?;
        Ok(Some(claim))
    }

    fn exchange(&self, claim: &Admission, checkpoint: Option<&[u8]>) -> Result<Vec<u8>> {
        let mut frame = json!({
            "version": 1,
            "segment": "first",
            "request": {
                "version": 1, "source": self.source, "task": claim.fence.invocation.task, "inputs": {},
            },
        });
        if let Some(bytes) = checkpoint {
            if !(1..=MAX_CHECKPOINT_BYTES).contains(&bytes.len()) {
                return Err(Error::Child);
            }
            frame["segment"] = json!("continuation");
            frame["checkpoint_hex"] = json!(hex(bytes));
        }
        let frame = serde_json::to_vec(&frame).map_err(|_| Error::Child)?;
        // One supervised short segment. The original task cutoff is already
        // reflected in the native lease. The fixture never renews this lease.
        let deadline = Deadline {
            local: Instant::now() + PIPE_LIMIT,
            unix_ms: claim.lease_until_ms,
        };
        exchange_inner(
            Launch::Direct(self.python),
            "flow_sdk._local_worker",
            &frame,
            crate::runner::wire::MAX_REQUEST_BYTES,
            vec![],
            || deadline.live(),
            Some(PIPE_LIMIT),
            Some(FIXTURE_ARG),
        )
    }
}

fn scalar_success(raw: &[u8]) -> Result<Scalar> {
    match parse_reply(raw)? {
        AttemptReply::Succeeded(WireValue::Scalar(value)) => Ok(value),
        _ => Err(Error::Child),
    }
}

#[path = "ordinary_deferral_worker_tests.rs"]
mod tests;
