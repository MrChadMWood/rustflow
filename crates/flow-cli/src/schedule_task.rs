//! Owner-private ordinary roots on the existing schedule and native launch ports.
#[path = "schedule_backfill.rs"]
mod backfill;
use crate::{
    partition_registry,
    private_operator_config::read_private_file,
    runner::trigger_launch::{MAX_RETAINED_BYTES, PreparedRoot, Scalar},
    schedule_operator::{self, Config, RegisteredLanding, read_profile, with_retained_admission},
};
use flow_core::schedule::{DailyCivilSchedule, PendingScheduleOccurrence};
use flow_model::protected_admission::{WriteScope, WriteSet};
use flow_model::{
    Error,
    identity::is_event_id,
    native_task::{InvocationId, OutcomeStatus, Receipt, TaskCommands, valid_key},
};
use flow_store::{
    native_task::{
        CatalogInvocationEvidence, CatalogRecoveryHold, CommandError, RetainedOnceState,
        ScheduledOnceScope, SqliteTaskStore, scheduled_replacement_id,
    },
    schedule_wake::{OccurrenceCommand, RetainedWakeAdmission},
};
use serde_json::{Value, json};
use std::{ffi::OsString, path::Path};

const CONFIG: Error = Error("INVALID_DAILY_TASK_CONFIG");
const BINDING: Error = Error("DAILY_TASK_BINDING_MISMATCH");
const NATIVE: Error = Error("DAILY_TASK_NATIVE_UNCONFIRMED");
const NOT_CLAIMABLE: Error = Error("DAILY_TASK_NOT_CLAIMABLE");
/// An unresolved once-only admission holds an overlapping scope of this
/// occurrence. Only explicit `rflow recovery` resolution may act.
const ONCE_HELD: Error = Error("DAILY_TASK_ONCE_SCOPE_HELD");
/// An overlapping once-only scope was already admitted (accepted, reconciled
/// or released without repeat); it is never executed again automatically.
const ONCE_RETAINED: Error = Error("DAILY_TASK_ONCE_SCOPE_RETAINED");
/// `cancel-task` applies only to a never-claimed root whose resolved once
/// scope another invocation already retains.
const NOT_CANCELLABLE: Error = Error("DAILY_TASK_NOT_CANCELLABLE");

pub(crate) fn execute(args: &[OsString]) -> Result<Value, Error> {
    match args {
        [mode, rest @ ..]
            if matches!(
                mode.to_str(),
                Some(
                    "backfill-select"
                        | "backfill-inspect"
                        | "backfill-launch"
                        | "backfill-skip"
                        | "backfill-cancel"
                )
            ) =>
        {
            backfill::execute(mode, rest)
        }
        [mode, profile, flag, python] if mode == "provision-task" && flag == "--python" => {
            let config = read_profile(Path::new(profile))?;
            let root = read_root(&config)?.ok_or(CONFIG)?;
            root.verify_declarations(Path::new(python))
                .map_err(|error| error.or_unless_static_bound(BINDING))?;
            schedule_operator::provision_root(config, root.catalog_cut().clone())
        }
        [mode, profile, evaluation, request, flag, python]
            if mode == "launch-task" && flag == "--python" =>
        {
            operate(
                profile,
                evaluation,
                request,
                RootAction::Launch(Path::new(python)),
            )
        }
        [mode, profile, evaluation, request] if mode == "resolve-task" => {
            operate(profile, evaluation, request, RootAction::Resolve)
        }
        [mode, profile, evaluation, request] if mode == "cancel-task" => {
            operate(profile, evaluation, request, RootAction::CancelOnceConflict)
        }
        _ => {
            let prepared = std::cell::OnceCell::new();
            // A wake checks the selected occurrence's resolved once scopes
            // before admitting it, as backfill-launch does.
            let guard = |store: &SqliteTaskStore, schedule: &DailyCivilSchedule<'_>, key: &str| {
                let root = prepared.get().ok_or(CONFIG)?;
                if store
                    .lookup_trigger_run(schedule.trigger(), key)
                    .map_err(|_| NATIVE)?
                    .is_some()
                {
                    // Already bound: the admission replay decides.
                    return Ok(());
                }
                refuse_retained_once(root, store, schedule, key)
            };
            schedule_operator::execute_with_cut(
                args,
                |config| {
                    let root = read_root(config)?;
                    let cut = root.as_ref().map(|root| root.catalog_cut().clone());
                    if let Some(root) = root {
                        let _ = prepared.set(root);
                    }
                    Ok(cut)
                },
                Some(verify_registered_landing),
                Some(&guard),
            )
        }
    }
}

#[derive(Clone, Copy)]
enum RootAction<'a> {
    Launch(&'a Path),
    Resolve,
    CancelOnceConflict,
}

fn verify_registered_landing(landing: &RegisteredLanding, day: i64) -> Result<(), Error> {
    const REFUSED: Error = Error("DAILY_OPERATOR_REGISTERED_LANDING_REFUSED");
    let space = partition_registry::read_space(
        &landing.registry,
        &landing.workspace_id,
        &landing.space_revision,
    )
    .map_err(|_| REFUSED)?;
    let member = [("utc_day".into(), RegisteredLanding::day_value(day))].into();
    if space.axes != ["utc_day"]
        || !space.axis_definitions.is_empty()
        || !space.members.contains(&member)
    {
        return Err(REFUSED);
    }
    Ok(())
}

fn read_root(config: &Config) -> Result<Option<PreparedRoot>, Error> {
    let Some(root) = &config.ordinary_root else {
        return Ok(None);
    };
    if !is_event_id("workspace", &config.deployment().namespace) {
        return Err(CONFIG);
    }
    let uid = rustix::process::geteuid().as_raw();
    let plan = read_private_file(&root.plan, uid, 512 * 1024).map_err(|_| CONFIG)?;
    let inputs = read_private_file(&root.retained_inputs, uid, MAX_RETAINED_BYTES as u64)
        .map_err(|_| CONFIG)?;
    PreparedRoot::parse(&plan, &config.task, &inputs)
        .map(Some)
        .map_err(|_| BINDING)
}

fn operate(
    profile: &OsString,
    evaluation: &OsString,
    request: &OsString,
    action: RootAction<'_>,
) -> Result<Value, Error> {
    let evaluation = evaluation
        .to_str()
        .filter(|key| valid_key(key))
        .ok_or(CONFIG)?;
    let request = request
        .to_str()
        .filter(|key| valid_key(key))
        .ok_or(CONFIG)?;
    let config = read_profile(Path::new(profile))?;
    let root = read_root(&config)?.ok_or(CONFIG)?;
    with_retained_admission(
        config,
        Some(root.catalog_cut().clone()),
        Box::new(|db, read, schedule, admitted| {
            let Some(admitted) = admitted else {
                if !matches!(action, RootAction::Resolve) {
                    return Err(NOT_CLAIMABLE);
                }
                return Ok(json!({"status":"inconclusive","invocation":null}));
            };
            if admitted.evaluation_id != evaluation || admitted.request_key != request {
                return Err(BINDING);
            }
            run(&root, db, read, schedule, admitted, action)
        }),
    )
}

fn run(
    root: &PreparedRoot,
    db: &Path,
    read: &SqliteTaskStore,
    schedule: &DailyCivilSchedule<'_>,
    admitted: RetainedWakeAdmission,
    action: RootAction<'_>,
) -> Result<Value, Error> {
    let deployment = read.deployment();
    let trigger_run = read
        .lookup_trigger_run(schedule.trigger(), &admitted.request_key)
        .map_err(|_| NATIVE)?
        .ok_or(BINDING)?;
    let occurrence = OccurrenceCommand::from_retained(
        deployment,
        *schedule.pin(),
        PendingScheduleOccurrence {
            evaluation_id: admitted.evaluation_id,
            request: trigger_run.request,
        },
    );
    let id = &admitted.invocation;
    let resolved = root
        .resolve(read, deployment, schedule, &occurrence, id)
        .map_err(|_| BINDING)?
        .ok_or(BINDING)?;
    let evidence = read_evidence(read, id)?;
    let cancelled = read.scheduled_root_cancelled(id).map_err(|_| NATIVE)?;
    let python = match action {
        RootAction::Launch(python) => python,
        RootAction::Resolve if cancelled => {
            return cancelled_result(read, id, resolved.once_writes());
        }
        RootAction::Resolve => return read_result(read, evidence, resolved.once_writes()),
        RootAction::CancelOnceConflict => {
            let once = resolved.once_writes().ok_or(NOT_CANCELLABLE)?;
            if evidence.accepted.is_some() || evidence.recovery_hold.is_some() {
                return Err(NOT_CANCELLABLE);
            }
            let mut writer = SqliteTaskStore::open(db).map_err(|_| NATIVE)?;
            if writer.deployment() != deployment {
                return Err(BINDING);
            }
            return match resolved.cancel_once_conflict(&mut writer) {
                Ok(blocker) => Ok(cancelled_json(id, &blocker, once)),
                Err(CommandError::Rejected(_)) => Err(NOT_CANCELLABLE),
                Err(_) => Err(NATIVE),
            };
        }
    };
    let once = resolved.once_writes();
    if cancelled
        || evidence.accepted.is_some()
        || (once.is_none() && evidence.recovery_hold.is_some())
    {
        return Err(NOT_CLAIMABLE);
    }
    root.verify_declarations(python)
        .map_err(|error| error.or_unless_static_bound(BINDING))?;
    std::env::set_current_dir(db.parent().ok_or(CONFIG)?).map_err(|_| CONFIG)?;
    let mut writer = SqliteTaskStore::open(db).map_err(|_| NATIVE)?;
    if writer.deployment() != deployment {
        return Err(BINDING);
    }
    let worker = writer
        .register_worker("daily-ordinary-root")
        .map_err(|_| NATIVE)?;
    if let Some(writes) = once {
        // An expired attempt becomes its durable hold before any decision;
        // the hold never expires with the lease.
        writer.recover_expired(id).map_err(|_| NATIVE)?;
        match writer.scheduled_once_scope(writes).map_err(|_| NATIVE)? {
            ScheduledOnceScope::Open => (),
            ScheduledOnceScope::Retained {
                invocation,
                state: RetainedOnceState::Held,
                ..
            } if &invocation == id => {
                // Only the one recorded deliberate repeat of this exact
                // hold may run; nothing else repeats the occurrence.
                let decision = writer
                    .pending_scheduled_once_repeat(id)
                    .map_err(|_| NATIVE)?
                    .ok_or(ONCE_HELD)?;
                let envelope = resolved
                    .prepare_repeat(&mut writer, &worker, python, &decision)
                    .map_err(|_| NATIVE)?
                    .ok_or(NOT_CLAIMABLE)?;
                envelope.accept(&mut writer).map_err(|_| NATIVE)?;
                // The original adopted the replacement's result; the catalog
                // read needs the read-only connection.
                let receipt = read_evidence(read, id)?.accepted.ok_or(ONCE_HELD)?;
                return accepted(read, id, receipt);
            }
            retained => return Err(once_refusal(&retained, Some(id))),
        }
    }
    let Some(envelope) = resolved
        .prepare_attempt(&mut writer, &worker, python)
        .map_err(|_| NATIVE)?
    else {
        // A concurrent claim may have retained the scope after the check.
        return Err(match once {
            Some(writes) => {
                let scope = writer.scheduled_once_scope(writes).map_err(|_| NATIVE)?;
                once_refusal(&scope, Some(id))
            }
            None => NOT_CLAIMABLE,
        });
    };
    let receipt = envelope.accept(&mut writer).map_err(|_| NATIVE)?;
    accepted(&writer, id, receipt)
}

/// The precise refusal for a retained overlapping once admission.
fn once_refusal(scope: &ScheduledOnceScope, own: Option<&InvocationId>) -> Error {
    match scope {
        ScheduledOnceScope::Retained {
            state: RetainedOnceState::Held,
            ..
        } => ONCE_HELD,
        // This occurrence's own attempt is still running under its lease.
        ScheduledOnceScope::Retained {
            invocation,
            state: RetainedOnceState::Running,
            ..
        } if Some(invocation) == own => NOT_CLAIMABLE,
        ScheduledOnceScope::Retained {
            state: RetainedOnceState::Running,
            ..
        } => ONCE_HELD,
        ScheduledOnceScope::Retained { .. } => ONCE_RETAINED,
        ScheduledOnceScope::Open => NOT_CLAIMABLE,
    }
}

/// Refuse a not yet admitted occurrence whose resolved once scope is already
/// retained by another invocation, before admitting it.
pub(crate) fn refuse_retained_once(
    root: &PreparedRoot,
    store: &SqliteTaskStore,
    schedule: &DailyCivilSchedule<'_>,
    request_key: &str,
) -> Result<(), Error> {
    let period = schedule
        .occurrence_period(request_key)
        .map_err(|_| BINDING)?;
    let Some(writes) = root
        .once_writes(&store.deployment().namespace, period)
        .map_err(|_| BINDING)?
    else {
        return Ok(());
    };
    match store.scheduled_once_scope(&writes).map_err(|_| NATIVE)? {
        ScheduledOnceScope::Open => Ok(()),
        // No invocation of this occurrence exists yet, so any retained
        // admission belongs to another invocation.
        retained => Err(once_refusal(&retained, None)),
    }
}

/// The blocker reported for a root cancelled before dispatch because
/// another invocation retains its once scope.
fn cancelled_json(id: &InvocationId, blocker: &ScheduledOnceScope, once: &WriteSet) -> Value {
    let retained_by = match blocker {
        ScheduledOnceScope::Retained {
            invocation,
            attempt,
            state,
        } => json!({"invocation":invocation,"attempt":attempt,"state":match state {
            RetainedOnceState::Running => "running",
            RetainedOnceState::Held => "held",
            RetainedOnceState::Released => "released_without_repeat",
            RetainedOnceState::Accepted => "accepted",
        }}),
        ScheduledOnceScope::Open => Value::Null,
    };
    json!({"status":"cancelled_before_dispatch","invocation":id,"retained_by":retained_by,
        "once":{"scopes":once_scopes(once)}})
}

fn cancelled_result(
    store: &SqliteTaskStore,
    id: &InvocationId,
    once: Option<&WriteSet>,
) -> Result<Value, Error> {
    // Only once roots are cancelled on this route; the retained guard
    // that refused them is never removed.
    let once = once.ok_or(NATIVE)?;
    let blocker = store.scheduled_once_scope(once).map_err(|_| NATIVE)?;
    match &blocker {
        ScheduledOnceScope::Retained { invocation, .. } if invocation != id => {
            Ok(cancelled_json(id, &blocker, once))
        }
        _ => Err(NATIVE),
    }
}

fn once_scopes(writes: &WriteSet) -> Value {
    writes
        .scopes()
        .iter()
        .map(|scope| match scope {
            WriteScope::Asset { asset, partition } => {
                json!({"asset":asset.as_str(),"partition":partition.as_ref().map(|p| p.as_str())})
            }
            WriteScope::Resource(key) => json!({"resource":key.as_str()}),
        })
        .collect()
}

fn read_evidence(
    store: &SqliteTaskStore,
    id: &InvocationId,
) -> Result<CatalogInvocationEvidence, Error> {
    store
        .read_catalog_invocation(id)
        .map_err(|_| NATIVE)?
        .ok_or(NATIVE)
}

fn read_result(
    store: &SqliteTaskStore,
    evidence: CatalogInvocationEvidence,
    once: Option<&WriteSet>,
) -> Result<Value, Error> {
    let id = &evidence.invocation;
    let mut result = match (evidence.accepted, evidence.recovery_hold) {
        (Some(receipt), None) => accepted(store, id, receipt)?,
        (None, None) => {
            // A once root whose exclusion was released without repeat stays
            // unresolved and is never repeated.
            let released = once
                .map(|writes| store.scheduled_once_scope(writes))
                .transpose()
                .map_err(|_| NATIVE)?
                .is_some_and(|scope| {
                    matches!(scope, ScheduledOnceScope::Retained {
                        invocation, state: RetainedOnceState::Released, ..
                    } if &invocation == id)
                });
            if released {
                json!({"status":"released_without_repeat","invocation":id})
            } else {
                json!({"status":"inconclusive","invocation":id})
            }
        }
        (None, Some(CatalogRecoveryHold::Unscoped { attempt, epoch, .. })) => {
            json!({"status":"held","invocation":id,"hold":{"attempt":attempt,"epoch":epoch}})
        }
        (None, Some(CatalogRecoveryHold::Scoped(hold))) => {
            let summary = &hold.summary;
            json!({"status":"held","invocation":id,"hold":{
                "attempt":summary.attempt,"epoch":summary.epoch,"generation":summary.generation
            }})
        }
        _ => return Err(NATIVE),
    };
    if let Some(writes) = once {
        result["once"] = json!({
            "scopes": once_scopes(writes),
            "repeat_replacement": scheduled_replacement_id(id),
        });
    }
    Ok(result)
}

fn accepted(store: &SqliteTaskStore, id: &InvocationId, receipt: Receipt) -> Result<Value, Error> {
    let completion = &receipt.completion;
    let fence = &completion.fence;
    // A once root may instead be settled by its retained reconciliation or
    // by adopting its one deliberate replacement's accepted result.
    let resolution = if completion.commit == format!("local:{}", fence.attempt) {
        None
    } else {
        let record = store
            .lookup_once_reconciliation(id)
            .map_err(|_| NATIVE)?
            .filter(|record| record.receipt == receipt)
            .ok_or(NATIVE)?;
        Some(json!({
            "actor": record.actor.as_str(),
            "reason": record.reason.as_str(),
            "hold_generation": record.original.summary.generation,
            "resolution_generation": record.resolution_generation,
            "replacement": record.replacement,
        }))
    };
    if &fence.invocation != id || &fence.deployment != store.deployment() || fence.epoch != 1 {
        return Err(NATIVE);
    }
    let scalar = if completion.status == OutcomeStatus::Succeeded {
        let bundle = store
            .lookup_bundle(&completion.commit)
            .map_err(|_| NATIVE)?
            .ok_or(NATIVE)?;
        if bundle.outcome_digest() != completion.outcome {
            return Err(NATIVE);
        }
        Some(Scalar::from_bundle(&bundle).map_err(|_| NATIVE)?)
    } else {
        None
    };
    let mut result = json!({"status":"accepted","receipt":receipt,"returned":scalar});
    if let Some(resolution) = resolution {
        result["once_resolution"] = resolution;
    }
    Ok(result)
}
