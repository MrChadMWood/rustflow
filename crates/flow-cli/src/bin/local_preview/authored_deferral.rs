//! Authored checkpoint transport; the ordinary loop owns transitions.
use super::{
    super::{
        AttemptResult, Entry, PredecessorReader, Preparation, check_claim,
        wire::{AttemptReply, Object, Plan, Scalar, WireValue, parse_reply},
    },
    Deadline, Error, LEASE_MS, Launch, PIPE_LIMIT, Result, exchange,
};
use flow_model::{
    identity::hex,
    native_task::{Admission, TaskCommands},
    release::decode_hex,
};
use flow_store::native_task::{
    SqliteTaskStore, local_preview::MAX_AUTHORED_CHECKPOINT_BYTES as CHECKPOINT_LIMIT,
};
use serde::Deserialize;
use serde_json::json;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const MODULE: &str = "flow_sdk._local_deferral_worker";

macro_rules! sdk_source {
    ($name:literal) => {
        (
            $name,
            include_bytes!(concat!("../../../../../python/flow_sdk/", $name)) as &[u8],
        )
    };
}

const PACKAGE_FILES: &[(&str, &[u8])] = &[
    (
        "__init__.py",
        b"\"\"\"RustFlow local preview; see flow_sdk.local for the public API.\"\"\"\n",
    ),
    sdk_source!("local.py"),
    sdk_source!("local_config.py"),
    sdk_source!("_local_cli.py"),
    sdk_source!("_local_worker.py"),
    sdk_source!("_local_deferral_worker.py"),
    sdk_source!("_local_object.py"),
    sdk_source!("_local_repair.py"),
];

/// Installed checkpoint execution verifies the SDK next to the stock engine
/// and bypasses Python site startup. The same interpreter operand used by
/// ordinary execution selects the runtime; its build bytes are not pinned.
fn installed_package() -> Result<Option<PathBuf>> {
    let binary = std::env::current_exe().map_err(|_| Error::Child)?;
    if !binary.ends_with("flow_sdk/_bin/flow-local") {
        // Source builds use the ordinary isolated module launch.
        return Ok(None);
    }
    let package = binary.parent().and_then(Path::parent).ok_or(Error::Child)?;
    for entry in fs::read_dir(package).map_err(|_| Error::Child)? {
        let name = entry.map_err(|_| Error::Child)?.file_name();
        if PACKAGE_FILES.iter().any(|(expected, _)| {
            name != *expected
                && name.to_str().is_some_and(|name| {
                    let module = expected.trim_end_matches(".py");
                    name == module
                        || name
                            .strip_prefix(module)
                            .is_some_and(|tail| tail.starts_with('.'))
                })
        }) {
            return Err(Error::Child);
        }
    }
    for (name, source) in PACKAGE_FILES {
        let path = package.join(name);
        let metadata = fs::symlink_metadata(&path).map_err(|_| Error::Child)?;
        if !metadata.is_file()
            || metadata.len() != source.len() as u64
            || fs::read(&path).map_err(|_| Error::Child)? != *source
        {
            return Err(Error::Child);
        }
    }
    Ok(Some(package.to_owned()))
}

/// Re-parse with the actual child interpreter before creating or matching a
/// plan. The source/opt-in pairing cannot be asserted solely by the client.
pub(in super::super) fn verify(python: &Path, plan: &Plan) -> Result<()> {
    let frame = json!({
        "version": 1, "phase": "validate", "source": plan.source, "tasks": plan.tasks,
    });
    let raw = send(python, &frame, || true).map_err(|_| Error::Contract)?;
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

fn send(python: &Path, frame: &serde_json::Value, live: impl Fn() -> bool) -> Result<Vec<u8>> {
    let until = Instant::now() + PIPE_LIMIT;
    let frame = serde_json::to_vec(frame).map_err(|_| Error::Child)?;
    let package = installed_package()?;
    let launch = package
        .as_deref()
        .map_or(Launch::Direct(python), |package| {
            Launch::AuthoredCheckpoint { python, package }
        });
    exchange(
        launch,
        MODULE,
        &frame,
        vec![],
        || Instant::now() < until && live(),
        Some(PIPE_LIMIT),
    )
}

#[derive(Clone, Copy)]
pub(in super::super) enum Route {
    OrdinaryReady,
    Continuation,
}

#[cfg(test)]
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

/// The claim, not the readiness hint, determines the phase and gives custody
/// of the checkpoint. No ordinary claim may substitute for a lost private one.
pub(in super::super) fn claim(
    store: &mut SqliteTaskStore,
    worker: &str,
    entry: &Entry<'_>,
    route: Route,
) -> Result<Option<(Admission, Phase)>> {
    let id = &entry.invocation.id;
    let opted_in = entry.task.deferral.is_some();
    let claimed = match route {
        Route::Continuation => {
            if !opted_in {
                return Err(Error::Contract);
            }
            let Some((claim, bytes)) =
                store.claim_deferred_ordinary_preview(id, worker, LEASE_MS)?
            else {
                return Ok(None);
            };
            if claim.fence.epoch <= 1 || !(1..=CHECKPOINT_LIMIT).contains(&bytes.len()) {
                return Err(Error::Native);
            }
            (claim, Phase::Continuation(bytes))
        }
        Route::OrdinaryReady => {
            let Some(claim) = store.claim(id, worker, LEASE_MS)? else {
                return Ok(None);
            };
            let phase = if !opted_in {
                Phase::Ordinary
            } else if claim.fence.epoch == 1 {
                Phase::First
            } else {
                // Native ordinary claim positively checked a classified retry
                // prefix without deferral. This is not a continuation fallback.
                Phase::ClassifiedRetry
            };
            (claim, phase)
        }
    };
    Ok(Some(claimed))
}

pub(in super::super) enum Phase {
    Ordinary,
    First,
    ClassifiedRetry,
    Continuation(Vec<u8>),
}

pub(in super::super) fn execute(
    store: &impl PredecessorReader,
    python: &Path,
    entry: &Entry<'_>,
    claim: &Admission,
    phase: &Phase,
    timing: Preparation<'_>,
) -> Result<AttemptResult> {
    check_claim(entry, claim)?;
    if entry
        .task
        .deadline_at_ms
        .is_some_and(|cutoff| claim.lease_until_ms > cutoff)
    {
        return Err(Error::Native);
    }
    let mut inputs = BTreeMap::new();
    for evidence in &claim.predecessors {
        timing.check()?;
        let aliases: Vec<_> = entry
            .task
            .inputs
            .iter()
            .filter_map(|(name, upstream)| (upstream == &evidence.task).then_some(name))
            .collect();
        if let Some(bundle) =
            store.predecessor(claim, evidence, false, !aliases.is_empty(), timing)?
        {
            let value = Scalar::from_bundle(&bundle)?;
            inputs.extend(aliases.into_iter().map(|name| (name, value)));
        }
    }
    let mut frame = json!({
        "version": 1, "phase": match phase {
            Phase::Ordinary => "ordinary",
            Phase::First => "first",
            Phase::ClassifiedRetry => "classified_retry",
            Phase::Continuation(_) => "continuation",
        }, "source": entry.source,
        "task": entry.task.name, "inputs": inputs,
    });
    if let Phase::Continuation(bytes) = phase {
        frame["checkpoint_hex"] = json!(hex(bytes));
    }
    let raw = match timing {
        Preparation::Legacy(started) => {
            // Keep the authored exchange's absolute cutoff, including when
            // the configured cutoff leaves less than the ordinary SQL margin.
            let deadline = Deadline {
                local: started + Duration::from_millis(u64::from(LEASE_MS)),
                unix_ms: claim.lease_until_ms,
            };
            send(python, &frame, || deadline.live())
        }
        Preparation::Renewing(watch) => send(python, &frame, || watch.check().is_ok()),
    }?;
    if let Ok(Object(DeferredReply {
        version: 1,
        status: DeferredStatus::Deferred,
        delay_ms,
        checkpoint_hex,
    })) = serde_json::from_slice(&raw)
    {
        if !matches!(phase, Phase::First)
            || !(2..=2 * CHECKPOINT_LIMIT).contains(&checkpoint_hex.len())
        {
            return Err(Error::Child);
        }
        let bytes = decode_hex(checkpoint_hex).map_err(|_| Error::Child)?;
        // EOF plus successful child exit is required by exchange. Native storage owns
        // the canonical bytes check, wake time, absolute cutoff and fence.
        return Ok(AttemptResult::Deferred { delay_ms, bytes });
    }
    Ok(match parse_reply(&raw)? {
        AttemptReply::Succeeded(WireValue::Scalar(scalar)) => {
            AttemptResult::Finished(scalar.into_return(), None)
        }
        AttemptReply::Failed => AttemptResult::Failed(None),
        AttemptReply::Retryable if entry.task.retry.is_some() => AttemptResult::Retryable,
        _ => return Err(Error::Child),
    })
}

#[cfg(test)]
fn step(
    store: &mut SqliteTaskStore,
    python: &Path,
    worker: &str,
    entry: &Entry<'_>,
    route: Route,
) -> Result<Transition> {
    use super::super::{Publication, finish};
    let started = Instant::now();
    let Some((claim, phase)) = claim(store, worker, entry, route)? else {
        return Ok(Transition::NoClaim);
    };
    let value = match execute(
        store,
        python,
        entry,
        &claim,
        &phase,
        Preparation::Legacy(started),
    )? {
        AttemptResult::Deferred { delay_ms, bytes } => {
            store
                .defer_ordinary_preview(&claim.fence, delay_ms, &bytes)
                .map_err(|_| Error::CompletionUnknown)?;
            return Ok(Transition::Deferred);
        }
        AttemptResult::Finished(value, None) => Some(value),
        AttemptResult::Failed(None) => None,
        AttemptResult::Retryable => {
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
#[cfg(test)]
#[derive(serde::Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum WaitStatus {
    Deferred { eligible_at_ms: i64 },
}

#[cfg(test)]
#[path = "authored_deferral_tests.rs"]
mod tests;
