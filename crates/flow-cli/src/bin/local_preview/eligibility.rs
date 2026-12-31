//! Worker eligibility, task groups and owned domains of a shared deployment.
//! Every answer here comes from the engine's
//! claim guards 5 and 6; nothing is re-derived for display.
//!
//! - `workers inspect INCARNATION [--run RUN]`: the worker's accepted
//!   capability, the policy it is judged by, the domains it owns and, with a
//!   run, which of the run's tasks it can claim and why not;
//! - `tasks explain --run RUN --task TASK`: which workers can claim the task
//!   and what excludes each other worker;
//! - `policy publish [--expect-generation N]` (policy JSON on stdin) and
//!   `policy show`: the deployment's task groups, routes and domains;
//! - `domains list`, `domains assign NAME --owner INCARNATION` and
//!   `domains release NAME`: owned-domain generations.

use super::{Backend, PROFILE_FLAGS, PostgresStore, Profile, store_error};
use super::{Error, Options, Result, engine_error, parse, refused, with_flags, write_response};
use flow_engine::decide::{Refusal, Verdict};
use flow_engine::eligibility::{Eligibility, PolicySpec, TaskPlacement};
use flow_engine::{Engine, TaskExplanation, WorkerInspection};
use flow_model::native_task::{InvocationId, MAX_DISCOVERY_PAGE};
use flow_store_api::{DomainRow, MaintenanceKind, PolicyRow};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::io::Read;

/// Largest policy document `policy publish` reads.
const MAX_POLICY_BYTES: u64 = flow_engine::eligibility::MAX_POLICY_BYTES as u64;

/// Split the SDK's `eligibility` declarations off a submitted plan document.
/// The rest is the ordinary plan, byte-for-byte when there are none.
pub(super) fn split_declarations(
    raw: Vec<u8>,
) -> Result<(Vec<u8>, BTreeMap<String, TaskPlacement>)> {
    let Ok(Value::Object(mut document)) = serde_json::from_slice::<Value>(&raw) else {
        return Ok((raw, BTreeMap::new()));
    };
    let Some(declared) = document.remove("eligibility") else {
        return Ok((raw, BTreeMap::new()));
    };
    let declared: BTreeMap<String, TaskPlacement> =
        serde_json::from_value(declared).map_err(|error| {
            refused(
                "DEPLOY_PLAN_INVALID",
                format!("eligibility declarations: {error}; nothing was written"),
            )
        })?;
    let declared = declared
        .into_iter()
        .filter(|(_, placement)| !placement.is_empty())
        .collect();
    let rest = serde_json::to_vec(&Value::Object(document)).map_err(|_| Error::Contract)?;
    Ok((rest, declared))
}

/// An engine error with the diagnostics of an invalid policy or domain
/// assignment spelled out (stable codes).
fn policy_error(error: flow_engine::Error) -> Error {
    match error {
        flow_engine::Error::Invalid(found) => refused(
            found.first().map_or("POLICY_INVALID", |d| d.code),
            format!(
                "{}; nothing was written",
                found
                    .iter()
                    .map(|d| match &d.task {
                        Some(task) => format!("[{}] {task}: {}", d.code, d.message),
                        None => format!("[{}] {}", d.code, d.message),
                    })
                    .collect::<Vec<_>>()
                    .join(" ")
            ),
        ),
        flow_engine::Error::Rejected(flow_model::native_task::Rejection::Conflict) => refused(
            "POLICY_GENERATION_CONFLICT",
            "the current policy generation is not the expected one; nothing was written",
        ),
        other => engine_error(other),
    }
}

pub(crate) fn refusal_json(refusal: &Refusal) -> Value {
    match refusal {
        Refusal::Ineligible(reasons) => json!({
            "code": "ineligible",
            "reasons": reasons.iter().map(|r| r.json()).collect::<Vec<_>>(),
        }),
        Refusal::NotDomainOwner {
            domain,
            generation,
            owner,
        } => json!({
            "code": "not_domain_owner",
            "domain": domain,
            "generation": generation,
            "owner": owner,
        }),
        Refusal::DeploymentInactive => json!({"code": "deployment_inactive"}),
        Refusal::WorkerNotRegistered => json!({"code": "worker_not_registered"}),
        Refusal::WorkerOfOtherIncarnation => json!({"code": "worker_of_other_incarnation"}),
        Refusal::WorkerDraining => json!({"code": "worker_draining"}),
        Refusal::WorkerExited => json!({"code": "worker_exited"}),
        Refusal::InputUnreachable => json!({"code": "input_unreachable"}),
        Refusal::NotPreferred { fallback_at_ms } => json!({
            "code": "not_preferred",
            "fallback_at_ms": fallback_at_ms,
        }),
    }
}

fn verdict_json(verdict: &Verdict) -> Value {
    match verdict {
        Verdict::Admit => json!({"verdict": "admit"}),
        Verdict::Refuse(refusal) => json!({"verdict": "refuse", "refusal": refusal_json(refusal)}),
        Verdict::Wait(wait) => json!({"verdict": "wait", "wait": super::engine::wait_json(wait)}),
        Verdict::Settle(settlement) => {
            json!({"verdict": "settle", "settlement": super::engine::settlement_name(*settlement)})
        }
    }
}

fn eligibility_json(eligibility: &Eligibility) -> Value {
    json!({
        "eligible": eligibility.reasons.is_empty(),
        "reasons": eligibility.reasons.iter().map(|r| r.json()).collect::<Vec<_>>(),
        "groups": eligibility.groups,
        "domain": eligibility.domain,
    })
}

fn policy_json(row: Option<&PolicyRow>) -> Value {
    row.map_or(Value::Null, |row| {
        json!({
            "generation": row.generation,
            "revision": row.revision,
            "published_at_ms": row.published_at_ms,
        })
    })
}

fn domain_json(row: &DomainRow) -> Value {
    json!({
        "name": row.name,
        "generation": row.generation,
        "owner": row.owner,
        "changed_at_ms": row.changed_at_ms,
    })
}

fn explanation_json(found: &TaskExplanation) -> Value {
    let workers: Vec<Value> = found
        .workers
        .iter()
        .map(|verdict| {
            json!({
                "incarnation": verdict.worker.incarnation,
                "logical_id": verdict.worker.logical_id,
                "host": verdict.worker.host,
                "capability_revision": verdict.worker.capability_revision,
                "draining": verdict.worker.drain_requested_at_ms.is_some(),
                "eligible": verdict.eligible(),
                "admitting": verdict.admitting(),
                "reasons": verdict.eligibility.reasons.iter().map(|r| r.json()).collect::<Vec<_>>(),
                // A soft preference of the task's route, if it has one.
                "preference": verdict.eligibility.preference.map(|p| json!({
                    "preferred": p.preferred,
                    "fallback_after_ms": p.fallback_after_ms,
                })),
                "verdict": verdict_json(verdict.verdict()),
                "guards": verdict
                    .guards
                    .iter()
                    .map(|(name, verdict)| json!({"guard": name, "verdict": verdict_json(verdict)}))
                    .collect::<Vec<_>>(),
            })
        })
        .collect();
    let eligible = found.workers.iter().filter(|w| w.eligible()).count();
    let claimable = found
        .workers
        .iter()
        .filter(|w| w.eligible() && w.admitting())
        .count();
    json!({
        "version": 1,
        "run": found.invocation.id.run,
        "task": found.invocation.id.task,
        "state": found.invocation.state.as_str(),
        "queue": found.invocation.queue,
        "declared": serde_json::from_str::<Value>(&found.invocation.placement).unwrap_or(Value::Null),
        "groups": found.groups,
        "domain": found.domain.as_ref().map(|(name, row)| json!({
            "name": name,
            "generation": row.as_ref().map(|row| row.generation),
            "owner": row.as_ref().and_then(|row| row.owner.clone()),
        })),
        "policy": policy_json(found.policy.as_ref()),
        "eligible_workers": eligible,
        // Eligible and not draining: a task with none waits, explained here.
        "admitting_workers": claimable,
        "workers": workers,
        // Registered on this page but not candidates: exited, or unseen
        // past the liveness window.
        "ignored_workers": found.ignored.iter().map(|(row, why)| json!({
            "incarnation": row.incarnation,
            "logical_id": row.logical_id,
            "host": row.host,
            "reason": why,
            "exited_at_ms": row.exited_at_ms,
            "last_seen_at_ms": row.last_seen_at_ms,
        })).collect::<Vec<_>>(),
        "next": found.next,
    })
}

fn inspection_json(found: &WorkerInspection, taken: &[MaintenanceKind]) -> Value {
    json!({
        "version": 1,
        "incarnation": found.worker.incarnation,
        "logical_id": found.worker.logical_id,
        "host": found.worker.host,
        "deployment_incarnation": found.worker.deployment_incarnation,
        "draining": found.worker.drain_requested_at_ms.is_some(),
        "last_seen_at_ms": found.worker.last_seen_at_ms,
        "named": found.worker.named,
        "exited_at_ms": found.worker.exited_at_ms,
        "live": found.live,
        "capability_revision": found.worker.capability_revision,
        "capability": found
            .capability
            .as_deref()
            .and_then(|doc| serde_json::from_str::<Value>(doc).ok()),
        "profile": match &found.profile {
            Ok(profile) => json!({
                "facts": profile.facts,
                "pools": profile.pools,
                "queues": profile.queues,
                "allow": profile.allow,
                "exclude": profile.exclude,
                "roles": profile.roles.names(),
                "roles_declared": profile.roles.is_declared(),
                "bounds": profile.bounds.json(),
            }),
            Err(error) => json!({"error": error}),
        },
        "policy": policy_json(found.policy.as_ref()),
        "owns": found.owns.iter().map(domain_json).collect::<Vec<_>>(),
        // Which maintenance jobs this worker may claim, and why not.
        "maintenance_kinds": super::maintenance_kinds_json(&found.maintenance, taken),
        "tasks": found.tasks.iter().map(|view| {
            let mut value = eligibility_json(&view.eligibility);
            value["task"] = json!(view.invocation.id.task);
            value["state"] = json!(view.invocation.state.as_str());
            if let Some(refusal) = &view.domain_refusal {
                value["eligible"] = json!(false);
                value["domain_refusal"] = refusal_json(refusal);
            }
            value
        }).collect::<Vec<_>>(),
        "next": found.next,
    })
}

fn read_policy() -> Result<PolicySpec> {
    let mut raw = Vec::new();
    std::io::stdin()
        .lock()
        .take(MAX_POLICY_BYTES + 1)
        .read_to_end(&mut raw)
        .map_err(|_| Error::Contract)?;
    if raw.len() as u64 > MAX_POLICY_BYTES {
        return Err(refused(
            "LIMIT_EXCEEDED",
            "the policy document is too large; nothing was written",
        ));
    }
    PolicySpec::parse(&raw)
        .map_err(|error| refused("INVALID_POLICY", format!("{error}; nothing was written")))
}

fn limit(options: &Options) -> u32 {
    options.limit.unwrap_or(MAX_DISCOVERY_PAGE)
}

/// `workers inspect | tasks explain | policy … | domains …`.
pub(super) fn command(verb: &str, mut args: std::vec::IntoIter<OsString>) -> Result<u8> {
    let operation = args.next().and_then(|op| op.into_string().ok());
    match (verb, operation.as_deref()) {
        ("workers", Some("inspect")) => {
            let mut options = parse(
                args,
                &with_flags(&["--run", "--after", "--limit", "--maintenance-strict"]),
                true,
            )?;
            let incarnation = options.positional.take().ok_or(Error::Usage)?;
            let (run, after, limit) = (options.run.take(), options.after.take(), limit(&options));
            // The applied `maintenance.strict`, or the test option.
            let strict = options.maintenance_strict;
            let profile = options.profile()?;
            let found = with_profile!(profile, |engine| {
                let applied = engine.applied_maintenance().map_err(engine_error)?;
                engine
                    .set_maintenance(flow_engine::MaintenanceSettings {
                        strict: strict || applied.strict,
                        ..flow_engine::MaintenanceSettings::default()
                    })
                    .map_err(engine_error)?;
                let found = engine
                    .inspect_worker(&incarnation, run.as_deref(), after.as_deref(), limit)
                    .map_err(engine_error)?;
                let status = engine.maintenance().map_err(engine_error)?;
                let automatic = engine.applied_automatic().map_err(engine_error)?;
                Ok::<_, Error>(found.map(|found| (found, status, automatic)))
            })?;
            match found {
                Some((found, status, automatic)) => {
                    let declared = found
                        .profile
                        .as_ref()
                        .is_ok_and(|profile| profile.roles.is_declared());
                    let taken =
                        super::automatic_kinds(super::automatic(&profile, automatic).0, declared);
                    let mut value = inspection_json(&found, &taken);
                    // The maintenance jobs this incarnation holds a lease on.
                    value["maintenance"] = status
                        .jobs
                        .iter()
                        .filter(|job| job.owner.as_deref() == Some(incarnation.as_str()))
                        .map(|job| crate::runner::deployment::maintenance_job_json(job, &status))
                        .collect::<Vec<_>>()
                        .into();
                    value["deployment"] = profile.describe();
                    value["run"] = json!(run);
                    write_response(&value)?;
                    Ok(0)
                }
                None => Err(refused(
                    "DEPLOY_WORKER_NOT_FOUND",
                    format!("no worker {incarnation} in this deployment"),
                )),
            }
        }
        ("tasks", Some("explain")) => {
            let mut options = parse(
                args,
                &with_flags(&["--run", "--task", "--after", "--limit"]),
                false,
            )?;
            let run = options.run.take().ok_or(Error::Usage)?;
            let task = options.task.take().ok_or(Error::Usage)?;
            let (after, limit) = (options.after.take(), limit(&options));
            let profile = options.profile()?;
            let found = with_profile!(profile, |engine| {
                let Some(row) = engine.run_page(&run, None, 1).map_err(engine_error)?.run else {
                    return Ok(None);
                };
                let id = InvocationId {
                    run: run.clone(),
                    revision: row.revision,
                    task: task.clone(),
                };
                engine
                    .explain_task(&id, after.as_deref(), limit)
                    .map_err(engine_error)
            })?;
            match found {
                Some(found) => {
                    let mut value = explanation_json(&found);
                    value["deployment"] = profile.describe();
                    write_response(&value)?;
                    Ok(0)
                }
                None => Err(refused(
                    "DEPLOY_TASK_NOT_FOUND",
                    format!("no task {task} in run {run} of this deployment"),
                )),
            }
        }
        ("policy", Some("publish")) => {
            let mut options = parse(
                args,
                &with_flags(&["--expect-generation", "--override-project"]),
                false,
            )?;
            let expect = options.expect_generation.take();
            let overriding = options.override_project;
            let spec = read_policy()?;
            let profile = options.profile()?;
            let published = with_profile!(profile, |engine| if overriding {
                engine.publish_policy_overriding_project(&spec, expect)
            } else {
                engine.publish_policy(&spec, expect)
            }
            .map_err(policy_error))?;
            write_response(&json!({
                "version": 1,
                "deployment": profile.describe(),
                "generation": published.generation,
                "revision": published.revision,
                "replayed": published.replayed,
                "undefined_groups": published.undefined_groups,
            }))?;
            Ok(0)
        }
        ("policy", Some("show")) => {
            let profile = parse(args, &PROFILE_FLAGS, false)?.profile()?;
            let current = with_profile!(profile, |engine| engine.policy().map_err(engine_error))?;
            write_response(&json!({
                "version": 1,
                "deployment": profile.describe(),
                "policy": policy_json(current.as_ref().map(|(row, _)| row)),
                "document": current.as_ref().map(|(_, spec)| spec),
            }))?;
            Ok(0)
        }
        ("domains", Some("list")) => {
            let profile = parse(args, &PROFILE_FLAGS, false)?.profile()?;
            let rows = with_profile!(profile, |engine| engine.domains().map_err(engine_error))?;
            write_response(&json!({
                "version": 1,
                "deployment": profile.describe(),
                "domains": rows.iter().map(domain_json).collect::<Vec<_>>(),
            }))?;
            Ok(0)
        }
        ("domains", Some(op @ ("assign" | "release"))) => {
            let flags = if op == "assign" {
                with_flags(&["--owner"])
            } else {
                PROFILE_FLAGS.to_vec()
            };
            let mut options = parse(args, &flags, true)?;
            let name = options.positional.take().ok_or(Error::Usage)?;
            let owner = match op {
                "assign" => Some(options.owner.take().ok_or(Error::Usage)?),
                _ => None,
            };
            let profile = options.profile()?;
            let row = with_profile!(profile, |engine| engine
                .assign_domain(&name, owner.as_deref())
                .map_err(policy_error))?;
            let mut value = domain_json(&row);
            value["version"] = json!(1);
            value["deployment"] = profile.describe();
            write_response(&value)?;
            Ok(0)
        }
        _ => Err(Error::Usage),
    }
}
