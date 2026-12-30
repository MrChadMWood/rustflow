//! Authored checkpoint transport; the ordinary loop owns transitions.
use super::{
    super::{
        AttemptResult, Entry, PredecessorReader, Preparation, check_claim,
        wire::{
            AttemptReply, Object, Plan, Scalar, WireValue, parse_checkpoint_reply, parse_reply,
        },
    },
    Deadline, Error, LEASE_MS, Launch, PIPE_LIMIT, Result, exchange,
};
use flow_model::{identity::hex, native_task::Admission};
use flow_store::native_task::local_preview::MAX_AUTHORED_CHECKPOINT_BYTES as CHECKPOINT_LIMIT;
use serde::Deserialize;
use serde_json::json;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    time::Duration,
};
#[cfg(test)]
use {
    flow_model::native_task::TaskCommands, flow_store::native_task::SqliteTaskStore,
    std::time::Instant,
};

const MODULE: &str = "rflow._local_deferral_worker";

const PACKAGE_FILES: &[(&str, &[u8])] = &[
    (
        "__init__.py",
        include_bytes!("../../../../../packaging/local-preview/__init__.py"),
    ),
    (
        "local.py",
        include_bytes!("../../../../../python/rflow/local.py"),
    ),
    (
        "local_config.py",
        include_bytes!("../../../../../python/rflow/local_config.py"),
    ),
    (
        "_local_cli.py",
        include_bytes!("../../../../../python/rflow/_local_cli.py"),
    ),
    (
        "_local_worker.py",
        include_bytes!("../../../../../python/rflow/_local_worker.py"),
    ),
    (
        "_local_deferral_worker.py",
        include_bytes!("../../../../../python/rflow/_local_deferral_worker.py"),
    ),
    (
        "_local_object.py",
        include_bytes!("../../../../../python/rflow/_local_object.py"),
    ),
    (
        "_local_repair.py",
        include_bytes!("../../../../../python/rflow/_local_repair.py"),
    ),
    (
        "_protected_recovery.py",
        include_bytes!("../../../../../python/rflow/_protected_recovery.py"),
    ),
    (
        "_inbox_resolution.py",
        include_bytes!("../../../../../python/rflow/_inbox_resolution.py"),
    ),
    (
        "_dependency.py",
        include_bytes!("../../../../../python/rflow/_dependency.py"),
    ),
    (
        "_structure.py",
        include_bytes!("../../../../../python/rflow/_structure.py"),
    ),
    (
        "_partitions.py",
        include_bytes!("../../../../../python/rflow/_partitions.py"),
    ),
    (
        "_order.py",
        include_bytes!("../../../../../python/rflow/_order.py"),
    ),
];

/// Installed checkpoint execution verifies the SDK next to the stock engine
/// and bypasses Python site startup. The same interpreter operand used by
/// ordinary execution selects the runtime; its build bytes are not pinned.
fn installed_package() -> Result<Option<PathBuf>> {
    let binary = std::env::current_exe().map_err(|_| Error::Child)?;
    if !binary.ends_with("rflow/_bin/flow-local") {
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
    // The validate phase only parses the source, like the ordinary pre-plan
    // declaration check, so it has that check's whole-process bound.
    let frame = serde_json::to_vec(&frame).map_err(|_| Error::Contract)?;
    let bound = super::StaticCheckBound::start(frame.len())?;
    let raw = send(python, &frame, || bound.live()).map_err(|_| bound.failure(Error::Contract))?;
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

/// `live` bounds the whole child. The request pipe and the reply each keep
/// their own pipe budget inside that bound.
fn send(python: &Path, frame: &[u8], live: impl Fn() -> bool) -> Result<Vec<u8>> {
    let package = installed_package()?;
    let launch = package
        .as_deref()
        .map_or(Launch::Direct(python), |package| {
            Launch::AuthoredCheckpoint { python, package }
        });
    exchange(launch, MODULE, frame, vec![], live, Some(PIPE_LIMIT))
}

#[cfg(test)]
#[derive(Clone, Copy)]
enum Route {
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
struct ValidatedReply {
    version: u8,
    status: ValidatedStatus,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum ValidatedStatus {
    Validated,
}

/// Only the admitted fence and native checkpoint bytes determine the phase.
pub(in super::super) fn phase(
    entry: &Entry<'_>,
    admission: &Admission,
    checkpoint: Option<Vec<u8>>,
) -> Result<Phase> {
    let opted_in = entry.task.deferral.is_some();
    match (checkpoint, opted_in, admission.fence.epoch) {
        (Some(bytes), true, epoch)
            if epoch > 1 && (1..=CHECKPOINT_LIMIT).contains(&bytes.len()) =>
        {
            Ok(Phase::Continuation(bytes))
        }
        (None, false, _) => Ok(Phase::Ordinary),
        (None, true, 1) => Ok(Phase::First),
        // SQLite's ordinary claim verified a classified retry prefix.
        (None, true, _) if entry.task.retry.is_some() => Ok(Phase::ClassifiedRetry),
        _ => Err(Error::Native),
    }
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
            store.predecessor(claim, evidence, None, !aliases.is_empty(), timing)?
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
    let frame = serde_json::to_vec(&frame).map_err(|_| Error::Child)?;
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
        // The same task budget and renewed lease as an ordinary attempt.
        Preparation::Renewing(watch) => {
            super::within_task_budget(watch, |live| send(python, &frame, live))
        }
    }?;
    let reply = if matches!(phase, Phase::First) {
        parse_checkpoint_reply(&raw)
    } else {
        parse_reply(&raw)
    }?;
    Ok(match reply {
        AttemptReply::Deferred { delay_ms, bytes } if matches!(phase, Phase::First) => {
            AttemptResult::Deferred { delay_ms, bytes }
        }
        AttemptReply::Succeeded(WireValue::Scalar(scalar)) => {
            AttemptResult::Finished(scalar.into_return(), None)
        }
        AttemptReply::Failed | AttemptReply::ResourceFailed(_) => AttemptResult::Failed(None),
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
    let id = &entry.invocation.id;
    let admitted = match route {
        Route::Continuation => store
            .claim_deferred_ordinary_preview(id, worker, LEASE_MS)?
            .map(|(claim, bytes)| (claim, Some(bytes))),
        Route::OrdinaryReady => store
            .claim(id, worker, LEASE_MS)?
            .map(|claim| (claim, None)),
    };
    let Some((claim, checkpoint)) = admitted else {
        return Ok(Transition::NoClaim);
    };
    let phase = phase(entry, &claim, checkpoint)?;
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
