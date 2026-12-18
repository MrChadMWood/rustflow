//! Local profile configuration. A declaration can narrow executable support
//! from the exact graph; it cannot add trusted executable or claim-time facts.

use super::{Error, Graph, Mode, Result};
use flow_core::worker_policy::{
    CoverageProfile, DefinitionRevision, DomainCoverageStatus, GroupError, GroupScope,
    GroupSelector, HardPolicy, Ineligible, Route, Routes, RuntimeMismatch, RuntimeObservation,
    TaskGroup, TaskGroups, TaskRequirements, TaskSelection, WorkerEligibility, WorkerFacts,
    explain_domain_coverage,
    prebound::{CompatibilityReason, PlacementDenial, PolicySnapshot, TaskPlacement},
};
use flow_model::{
    native_task::valid_digest,
    ordinary_object::{CodecId, ObjectCodec},
};
use flow_store::native_task::{
    RetainedPlacementExplanation, RetainedPlacementStatus, RuntimeCompatibility,
};
use flow_store_postgres::DomainSpec;
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
};

#[path = "placement/config.rs"]
mod config;
pub(super) use config::Config;
#[path = "placement/preference.rs"]
mod preference;
pub(super) use preference::{Preference, RankedWorker};
#[path = "placement/domain_operator.rs"]
pub(super) mod domain_operator;
#[path = "placement/runtime_probe.rs"]
mod runtime_probe;
pub(super) use runtime_probe::Probed;

#[path = "placement/runtime_requirement.rs"]
#[allow(
    dead_code,
    reason = "private planner seam; native pin writer not enabled"
)]
pub(super) mod runtime_requirement;

pub(super) struct Prepared {
    pub expected: Option<i64>,
    pub bindings: BTreeMap<String, TaskPlacement>,
    pub snapshot: PolicySnapshot,
    pub eligible: BTreeMap<String, BTreeSet<String>>,
    pub preference: Option<Preference>,
    pub offline_only: BTreeSet<String>,
    pub domains: Option<BTreeMap<String, DomainSpec>>,
    /// The interpreter each online slot's worker launches task code with.
    pub pythons: BTreeMap<String, PathBuf>,
}

#[derive(Clone, Copy)]
pub(super) enum ObjectRoute {
    None,
    Placed,
    SqliteNamed,
}

#[derive(Debug, Serialize)]
pub(super) struct CompatibilityRow {
    pub(super) task: String,
    pub(super) worker: String,
    pub(super) online: bool,
    pub(super) compatible: bool,
    pub(super) reasons: Vec<CompatibilityReason>,
}

/// Placement for one installed standalone materialization producer: one
/// indivisible task invocation, so one binding covers all of its outputs.
pub(super) struct PlacedMaterialization {
    pub binding: TaskPlacement,
    pub snapshot: PolicySnapshot,
    /// Every configured profile, ineligible online slots first, then
    /// eligible online slots (a preferred slot first), then offline ones.
    pub rows: Vec<CompatibilityRow>,
}

pub(super) fn retained_report(
    report: RetainedPlacementExplanation,
    epoch: Option<i64>,
) -> impl Serialize {
    let policy = match report.policy {
        RetainedPlacementStatus::Unconfigured => serde_json::json!({"status": "unconfigured"}),
        RetainedPlacementStatus::Compatible => serde_json::json!({"status": "compatible"}),
        RetainedPlacementStatus::Denied(denial) => match denial {
            PlacementDenial::UnboundInvocation => {
                serde_json::json!({"status": "denied", "code": "unbound_invocation"})
            }
            PlacementDenial::WorkerNotAccepted => {
                serde_json::json!({"status": "denied", "code": "worker_not_accepted"})
            }
            PlacementDenial::Incompatible(reasons) => {
                let reasons: Vec<_> = reasons.into_iter().map(CompatibilityReason::from).collect();
                serde_json::json!({"status": "denied", "code": "incompatible", "reasons": reasons})
            }
        },
    };
    let pins = |required: &flow_core::worker_policy::RuntimeRequirement| {
        serde_json::to_value(required).expect("serializable requirement")
    };
    let runtime = match report.runtime {
        RuntimeCompatibility::NotRequired => serde_json::json!({"status": "not_required"}),
        RuntimeCompatibility::Match(required) => {
            serde_json::json!({"status": "match", "required": pins(&required)})
        }
        RuntimeCompatibility::Mismatch(required, reasons) => {
            let reasons: Vec<_> = reasons
                .into_iter()
                .map(|reason| CompatibilityReason::from(Ineligible::Runtime(reason)))
                .collect();
            serde_json::json!({"status": "mismatch", "required": pins(&required), "reasons": reasons})
        }
    };
    let mut value = serde_json::json!({
        "version": 1,
        "deployment": report.deployment,
        "invocation": report.invocation,
        "definition": report.definition,
        "worker_incarnation": report.worker_incarnation,
        "worker_slot": report.worker_slot,
        "placement_revision": report.placement_revision,
        "policy": policy,
        "runtime": runtime,
        "observed_runtime": report.observed_runtime,
    });
    if let Some(epoch) = epoch {
        value["attempt_epoch"] = serde_json::json!(epoch);
    }
    value
}

#[derive(Debug, Serialize)]
pub(super) struct WorkerTaskRow {
    invocation: flow_model::native_task::InvocationId,
    definition: String,
    /// Present only for a worker accepted by the current policy head.
    #[serde(skip_serializing_if = "Option::is_none")]
    compatible: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reasons: Option<Vec<CompatibilityReason>>,
    /// This worker's admissions of the task, each with its original revision.
    attempts: Vec<WorkerAttempt>,
}

#[derive(Debug, Serialize)]
struct WorkerAttempt {
    attempt: String,
    attempt_epoch: i64,
    placement_revision: i64,
}

#[derive(Debug, Serialize)]
pub(super) struct WorkerDiscovery {
    version: u8,
    deployment: flow_model::native_task::Deployment,
    worker_incarnation: String,
    worker_slot: String,
    placement_revision: i64,
    /// Whether the current head accepts this incarnation for new claims.
    accepted: bool,
    /// The launcher-measured runtime retained with this registration.
    runtime: Option<RuntimeObservation>,
    tasks: Vec<WorkerTaskRow>,
}

/// Which retained tasks can this registered worker incarnation execute under
/// the current policy, and why not the others. All task rows come from one
/// read snapshot. A registered incarnation that the head no longer accepts
/// reports `accepted: false` with its own admitted attempts and no task
/// compatibility. This is advisory: no liveness, readiness or admission.
pub(super) fn worker_discovery(
    backend: &super::store::Backend,
    worker: &str,
) -> Result<WorkerDiscovery> {
    let reports = backend.discover_placements(None)?;
    let first = reports.first().ok_or(Error::PlacementInvocationMissing)?;
    let current = first
        .current_workers
        .iter()
        .find(|selector| selector.worker_incarnation == worker);
    let admitted_slot = reports
        .iter()
        .flat_map(|report| &report.attempts)
        .find(|attempt| attempt.worker.worker_incarnation == worker)
        .map(|attempt| attempt.worker.worker_slot.clone());
    // Registration is append-only and its slot and runtime are immutable: a
    // separate exact read classifies the incarnation as registered (accepted
    // or not) or stale/absent, and supplies its retained runtime.
    let registered = backend.explain_retained_placement(&first.invocation, worker, None)?;
    let worker_slot = match (current, admitted_slot) {
        (Some(selector), _) => selector.worker_slot.clone(),
        (None, Some(slot)) => slot,
        (None, None) => registered.worker_slot.clone(),
    };
    if worker_slot != registered.worker_slot {
        return Err(Error::Native);
    }
    let accepted = current.is_some();
    let tasks = reports
        .iter()
        .map(|report| {
            let explained = report
                .compatibility
                .registered_workers
                .iter()
                .find(|entry| entry.worker_incarnation == worker);
            if accepted != explained.is_some()
                || explained.is_some_and(|entry| entry.runtime != registered.observed_runtime)
            {
                return Err(Error::Native);
            }
            Ok(WorkerTaskRow {
                invocation: report.invocation.clone(),
                definition: report.definition.clone(),
                compatible: explained.map(|entry| entry.compatible),
                reasons: explained.map(|entry| entry.reasons.clone()),
                attempts: report
                    .attempts
                    .iter()
                    .filter(|attempt| attempt.worker.worker_incarnation == worker)
                    .map(|attempt| WorkerAttempt {
                        attempt: attempt.attempt.clone(),
                        attempt_epoch: attempt.attempt_epoch,
                        placement_revision: attempt.placement_revision,
                    })
                    .collect(),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(WorkerDiscovery {
        version: 1,
        deployment: first.deployment.clone(),
        worker_incarnation: worker.to_owned(),
        worker_slot,
        placement_revision: first.placement_revision,
        accepted,
        runtime: registered.observed_runtime,
        tasks,
    })
}

struct Compiled {
    snapshot: PolicySnapshot,
    policy: HardPolicy,
    definitions: BTreeSet<DefinitionRevision>,
    objects: ObjectRequirements,
}

/// Capability namespaces the runner derives from the validated object graph.
/// Authored `requires` and profile `capabilities` cannot declare them.
const DERIVED_PREFIXES: [&str; 3] = ["decoder:", "project:", "artifact:"];
/// Access to the run's managed local artifact root.
const ARTIFACT_ACCESS: &str = "artifact:managed";

fn derived_label(label: &str) -> bool {
    DERIVED_PREFIXES
        .iter()
        .any(|prefix| label.starts_with(prefix))
}

/// Object facts required by each task of the exact graph, and their union:
/// what this local runtime provides after verifying codec origins and the
/// configured artifact root.
#[derive(Default)]
struct ObjectRequirements {
    tasks: BTreeMap<String, BTreeSet<String>>,
    local: BTreeSet<String>,
}

impl ObjectRequirements {
    /// `materialized` names an installed materialization producer, which
    /// writes every output through the managed local artifact store.
    fn derive(graph: &Graph<'_>, materialized: Option<&str>) -> Result<Self> {
        let mut result = Self::default();
        if !graph.artifacts {
            return Ok(result);
        }
        let project = |codec: &ObjectCodec| -> Result<Option<String>> {
            let Some(module) = codec.module.as_deref() else {
                return Ok(None);
            };
            // Placed custom codecs always carry a verified origin pin.
            let [(_, origin)] = graph
                .codec_origins
                .iter()
                .filter(|(name, _)| name == module)
                .collect::<Vec<_>>()[..]
            else {
                return Err(Error::PlacementConfig);
            };
            Ok(Some(format!("project:{origin}")))
        };
        for entry in &graph.entries {
            let task = entry.task;
            let mut required = BTreeSet::new();
            let writes = task.output_codec.iter().chain(task.named_outputs.values());
            let mut reads = Vec::new();
            for (parameter, producer) in &task.inputs {
                let producer = graph
                    .by_name
                    .get(producer.as_str())
                    .map(|&index| graph.entries[index].task)
                    .ok_or(Error::PlacementConfig)?;
                let codec = match task.input_slots.get(parameter) {
                    Some(slot) => producer.named_outputs.get(slot),
                    None => producer.output_codec.as_ref(),
                };
                reads.extend(codec);
            }
            for codec in &reads {
                required.insert(decoder(codec));
            }
            for codec in writes.chain(reads.iter().copied()) {
                required.insert(ARTIFACT_ACCESS.to_owned());
                required.extend(project(codec)?);
            }
            if materialized == Some(task.name.as_str()) {
                required.insert(ARTIFACT_ACCESS.to_owned());
            }
            result.local.extend(required.iter().cloned());
            result.tasks.insert(task.name.clone(), required);
        }
        Ok(result)
    }
}

/// Whether a measured slot provides this derived label. Only a `project:`
/// fact depends on the slot's environment: it is provided when every graph
/// codec module pinned to that origin has exactly that origin in the slot's
/// interpreter. An unmeasured slot (offline, or a test without a probe) keeps
/// the declared facts; its runtime is compared when it registers.
fn measured_project(graph: &Graph<'_>, probed: &Probed, slot: &str, label: &str) -> bool {
    let (Some(origin), Some(measured)) = (
        label.strip_prefix("project:"),
        probed.codec_origins.get(slot),
    ) else {
        return true;
    };
    graph
        .codec_origins
        .iter()
        .filter(|(_, pinned)| pinned == origin)
        .all(|(module, _)| {
            measured
                .get(module)
                .is_some_and(|found| found.as_deref() == Some(origin))
        })
}

fn decoder(codec: &ObjectCodec) -> String {
    match (codec.id, codec.module.as_deref()) {
        (CodecId::Json, _) => format!("decoder:json-v{}", codec.version),
        (CodecId::Pickle, _) => format!("decoder:pickle-v{}", codec.version),
        (CodecId::Custom, module) => format!(
            "decoder:custom.{}-v{}",
            module.unwrap_or_default(),
            codec.version
        ),
    }
}

impl Compiled {
    fn candidates(&self) -> Result<Vec<(&str, WorkerEligibility<'_>)>> {
        self.snapshot
            .workers
            .iter()
            .map(|(slot, facts)| {
                Ok((
                    slot.as_str(),
                    self.policy
                        .for_worker(facts)
                        .map_err(|_| Error::PlacementConfig)?,
                ))
            })
            .collect()
    }
}

/// Hard-policy reason codes in the same order and spelling as the JSON reports.
fn reason_codes(reasons: &[Ineligible]) -> String {
    reasons
        .iter()
        .map(|reason| match reason {
            Ineligible::UnknownTask => "unknown_task".to_owned(),
            Ineligible::UnsupportedRevision => "unsupported_revision".to_owned(),
            Ineligible::OutsideAllowList => "outside_allow_list".to_owned(),
            Ineligible::ExplicitlyExcluded => "explicitly_excluded".to_owned(),
            Ineligible::SlotMismatch => "slot_mismatch".to_owned(),
            Ineligible::PoolMismatch => "pool_mismatch".to_owned(),
            Ineligible::QueueMismatch => "queue_mismatch".to_owned(),
            Ineligible::MissingCapability(label) => format!("missing_capability {label}"),
            Ineligible::Runtime(RuntimeMismatch::Unobserved) => "runtime_unobserved".to_owned(),
            Ineligible::Runtime(RuntimeMismatch::Implementation { required, observed }) => {
                format!("implementation_mismatch {required} {observed}")
            }
            Ineligible::Runtime(RuntimeMismatch::Interpreter { required, observed }) => {
                format!("interpreter_mismatch {required} {observed}")
            }
            Ineligible::Runtime(RuntimeMismatch::Sdk { required, observed }) => {
                format!("sdk_mismatch {required} {observed}")
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn slot_list<'a>(slots: impl IntoIterator<Item = &'a String>) -> String {
    slots
        .into_iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(", ")
}

impl Config {
    pub(super) fn has_owned_domains(&self) -> bool {
        self.domains.is_some()
    }

    /// Select and measure the interpreter of every online slot, in slot order.
    /// A slot without `python` uses the runner's interpreter. Offline profiles
    /// are not launched by this command and are not measured.
    /// The same report pins each custom codec module of `graph` in that
    /// interpreter without importing it.
    pub(super) fn probe(&self, default_python: &Path, graph: &Graph<'_>) -> Result<Probed> {
        let modules: Vec<&str> = graph
            .codec_origins
            .iter()
            .map(|(module, _)| module.as_str())
            .collect();
        let mut probed = Probed::default();
        for (slot, profile) in self.profiles.iter().filter(|(_, profile)| profile.online) {
            let python = profile
                .python
                .as_deref()
                .map_or_else(|| default_python.to_owned(), PathBuf::from);
            let observation = runtime_probe::observe(&python, slot, &modules)?;
            probed.observed.insert(slot.clone(), observation.runtime);
            probed
                .codec_origins
                .insert(slot.clone(), observation.codec_origins);
            probed.pythons.insert(slot.clone(), python);
        }
        Ok(probed)
    }

    /// Hard reasons for one configured slot: declarations, then (for an online
    /// slot) the binding's runtime pins against that slot's measured runtime.
    /// Offline profiles have no measurement here; their runtime is compared
    /// when a worker registers and claims.
    fn pair_reasons(
        &self,
        slot: &str,
        candidate: &WorkerEligibility<'_>,
        required: &TaskRequirements,
        binding: &TaskPlacement,
        probed: &Probed,
    ) -> Vec<Ineligible> {
        let mut reasons = candidate.reasons(required);
        if self.profiles[slot].online {
            reasons.extend(binding.runtime_reasons(probed.observed.get(slot)));
        }
        reasons
    }

    fn compile(
        &self,
        graph: &Graph<'_>,
        materialized: Option<&str>,
        probed: &Probed,
    ) -> Result<Compiled> {
        let online_count = self
            .profiles
            .values()
            .filter(|profile| profile.online)
            .count();
        if online_count > 2
            || (!self.prefer.is_empty() && self.domains.is_some())
            || self.profiles.values().any(|profile| {
                profile.supported.as_ref().is_some_and(|declared| {
                    self.domains.is_some()
                        || declared.iter().any(|(task, revision)| {
                            !graph.by_name.contains_key(task.as_str()) || !valid_digest(revision)
                        })
                })
            })
            || self.prefer.iter().any(|(name, slot)| {
                !graph.by_name.contains_key(name.as_str()) || !self.profiles.contains_key(slot)
            })
            || self
                .requires
                .keys()
                .any(|name| !graph.by_name.contains_key(name.as_str()))
            || self
                .requires
                .values()
                .chain(self.profiles.values().map(|profile| &profile.capabilities))
                .flatten()
                .any(|label| derived_label(label))
            || self
                .group_routes
                .values()
                .chain(self.task_routes.values())
                .flatten()
                .any(|slot| !self.profiles.contains_key(slot))
            || self
                .task_routes
                .keys()
                .any(|name| !graph.by_name.contains_key(name.as_str()))
            || self.runtime.iter().any(|(name, required)| {
                !graph.by_name.contains_key(name.as_str()) || !required.valid()
            })
            || self.profiles.values().any(|profile| {
                profile
                    .python
                    .as_deref()
                    .is_some_and(|python| !Path::new(python).is_absolute())
            })
            || (self.domains.is_some()
                && (!self.runtime.is_empty()
                    || self
                        .profiles
                        .values()
                        .any(|profile| profile.python.is_some())))
        {
            return Err(Error::PlacementConfig);
        }
        let objects = ObjectRequirements::derive(graph, materialized)?;
        if self.profiles.values().any(|profile| {
            profile
                .object_access
                .as_ref()
                .is_some_and(|access| !access.is_subset(&objects.local))
        }) {
            return Err(Error::PlacementConfig);
        }
        let definitions: BTreeSet<_> = graph
            .entries
            .iter()
            .map(|entry| DefinitionRevision {
                task: entry.invocation.id.task.clone(),
                revision: entry.invocation.definition.clone(),
            })
            .collect();
        let catalog: BTreeSet<String> = definitions.iter().map(|item| item.task.clone()).collect();
        self.explain_routes(&catalog)?;
        let snapshot = PolicySnapshot {
            tasks: catalog,
            groups: self
                .groups
                .iter()
                .map(|(name, group)| {
                    (
                        name.clone(),
                        TaskGroup {
                            tasks: group.tasks.clone(),
                            children: group.children.clone(),
                        },
                    )
                })
                .collect(),
            group_routes: self
                .group_routes
                .iter()
                .map(|(name, slots)| {
                    (
                        GroupSelector {
                            name: name.clone(),
                            scope: GroupScope::Recursive,
                        },
                        Route {
                            slots: Some(slots.clone()),
                            ..Route::default()
                        },
                    )
                })
                .collect(),
            task_routes: self
                .task_routes
                .iter()
                .map(|(task, slots)| {
                    (
                        task.clone(),
                        Route {
                            slots: Some(slots.clone()),
                            ..Route::default()
                        },
                    )
                })
                .collect(),
            require_explicit_routes: self.strict_routes,
            workers: self
                .profiles
                .iter()
                .map(|(slot, profile)| {
                    (
                        slot.clone(),
                        WorkerFacts {
                            slot: slot.clone(),
                            supported: definitions
                                .iter()
                                .filter(|definition| {
                                    profile.supported.as_ref().is_none_or(|declared| {
                                        declared.get(&definition.task) == Some(&definition.revision)
                                    })
                                })
                                .cloned()
                                .collect(),
                            // Local slots share the verified artifact
                            // access; a profile can only withhold derived
                            // object facts, and a measured slot provides a
                            // codec project only with its exact origin.
                            capabilities: profile
                                .capabilities
                                .iter()
                                .chain(
                                    profile
                                        .object_access
                                        .as_ref()
                                        .unwrap_or(&objects.local)
                                        .iter()
                                        .filter(|label| {
                                            measured_project(graph, probed, slot, label)
                                        }),
                                )
                                .cloned()
                                .collect(),
                            allow: profile.allow.clone(),
                            exclude: profile.exclude.clone(),
                            ..WorkerFacts::default()
                        },
                    )
                })
                .collect(),
            ..PolicySnapshot::default()
        };
        snapshot
            .encode_for_activation()
            .map_err(|_| Error::PlacementConfig)?;
        let policy = snapshot.compile().map_err(|_| Error::PlacementConfig)?;
        Ok(Compiled {
            snapshot,
            policy,
            definitions,
            objects,
        })
    }

    /// Explain an invalid group graph or route resolution before any policy is
    /// compiled: every task with contradictory inherited routes and, in strict
    /// mode, every task without a route. Routes are never silently unioned.
    fn explain_routes(&self, catalog: &BTreeSet<String>) -> Result<()> {
        let explained = |detail: String| Err(Error::PlacementRoutes(detail));
        let group_error = |error: GroupError| match error {
            GroupError::UnknownTask { task, group } => match group {
                Some(group) => format!("group {group} names unknown task {task}"),
                None => format!("unknown task {task}"),
            },
            GroupError::UnknownGroup { name, parent } => match parent {
                Some(parent) => format!("group {parent} names unknown child group {name}"),
                None => format!("group_routes names unknown group {name}"),
            },
            GroupError::Cycle { group } => format!("group {group} is part of a cycle"),
        };
        let groups = match TaskGroups::new(
            catalog.clone(),
            self.groups
                .iter()
                .map(|(name, group)| {
                    (
                        name.clone(),
                        TaskGroup {
                            tasks: group.tasks.clone(),
                            children: group.children.clone(),
                        },
                    )
                })
                .collect(),
        ) {
            Ok(groups) => groups,
            Err(error) => return explained(group_error(error)),
        };
        let mut inherited = BTreeMap::<String, Vec<(&str, &BTreeSet<String>)>>::new();
        for (group, slots) in &self.group_routes {
            let members = match groups.expand(&TaskSelection {
                groups: BTreeSet::from([GroupSelector {
                    name: group.clone(),
                    scope: GroupScope::Recursive,
                }]),
                ..TaskSelection::default()
            }) {
                Ok(members) => members,
                Err(error) => return explained(group_error(error)),
            };
            for task in members {
                if !self.task_routes.contains_key(&task) {
                    inherited.entry(task).or_default().push((group, slots));
                }
            }
        }
        let conflicts = inherited
            .iter()
            .filter(|(_, routes)| routes.iter().any(|(_, slots)| *slots != routes[0].1))
            .map(|(task, routes)| {
                let routes = routes
                    .iter()
                    .map(|(group, slots)| {
                        format!("group {group} routes it to [{}]", slot_list(*slots))
                    })
                    .collect::<Vec<_>>()
                    .join(" and ");
                format!("task {task}: {routes}")
            })
            .collect::<Vec<_>>();
        if !conflicts.is_empty() {
            return explained(format!(
                "contradictory routes: {}; add a task_routes entry for each such task to resolve the overlap explicitly",
                conflicts.join("; ")
            ));
        }
        if self.strict_routes {
            let missing = catalog
                .iter()
                .filter(|task| {
                    !self.task_routes.contains_key(*task) && !inherited.contains_key(*task)
                })
                .collect::<Vec<_>>();
            if !missing.is_empty() {
                return explained(format!(
                    "missing strict route coverage: no task or group route for {}; add task_routes or group_routes entries, or omit strict_routes for shared mode",
                    slot_list(missing)
                ));
            }
        }
        Ok(())
    }

    /// Explain why a proposed owned domain cannot be assigned to its initial
    /// owner: either no configured profile (online or offline) is hard-eligible
    /// for every member, or the named owner is not one of those that are.
    /// A compatible offline owner is valid; the domain then waits queued.
    fn explain_domains(
        &self,
        compiled: &Compiled,
        requirements: &BTreeMap<String, TaskRequirements>,
    ) -> Result<()> {
        let Some(domains) = &self.domains else {
            return Ok(());
        };
        let profiles = compiled
            .snapshot
            .workers
            .iter()
            .map(|(slot, facts)| {
                (
                    slot.clone(),
                    CoverageProfile {
                        facts,
                        online: self.profiles[slot].online,
                    },
                )
            })
            .collect::<BTreeMap<_, _>>();
        let routes = Routes {
            by_task: compiled.snapshot.task_routes.clone(),
            by_group: compiled.snapshot.group_routes.iter().cloned().collect(),
            require_explicit: compiled.snapshot.require_explicit_routes,
        };
        // Owned mode partitions the graph: every task resolves to exactly one
        // domain. Explain an unassigned or doubly assigned task before the
        // store refuses the same configuration without detail.
        let mut assigned = compiled
            .snapshot
            .tasks
            .iter()
            .map(|task| (task.as_str(), Vec::new()))
            .collect::<BTreeMap<_, Vec<&str>>>();
        for (name, spec) in domains {
            let groups = TaskGroups::new(
                compiled.snapshot.tasks.clone(),
                compiled.snapshot.groups.clone(),
            )
            .map_err(|_| Error::PlacementConfig)?;
            let members = groups
                .expand(&spec.members)
                .map_err(|_| Error::PlacementConfig)?;
            for task in &members {
                assigned
                    .get_mut(task.as_str())
                    .ok_or(Error::PlacementConfig)?
                    .push(name);
            }
        }
        let partition = assigned
            .iter()
            .filter_map(|(task, domains)| match domains.as_slice() {
                [] => Some(format!("task {task} is in no domain")),
                [_] => None,
                _ => Some(format!("task {task} is in domains {}", domains.join(", "))),
            })
            .collect::<Vec<_>>();
        if !partition.is_empty() {
            return Err(Error::PlacementRoutes(format!(
                "owned domains must assign every task to exactly one domain: {}; owned mode has no shared tasks, so add each task to one domain or omit domains for shared mode",
                partition.join("; ")
            )));
        }
        for (name, spec) in domains {
            let groups = TaskGroups::new(
                compiled.snapshot.tasks.clone(),
                compiled.snapshot.groups.clone(),
            )
            .map_err(|_| Error::PlacementConfig)?;
            let Ok(members) = groups.expand(&spec.members) else {
                return Err(Error::PlacementConfig);
            };
            let pins = members
                .iter()
                .map(|task| {
                    requirements
                        .get(task)
                        .cloned()
                        .ok_or(Error::PlacementConfig)
                })
                .collect::<Result<Vec<_>>>()?;
            let coverage =
                explain_domain_coverage(groups, routes.clone(), &spec.members, &pins, &profiles)
                    .map_err(|_| Error::PlacementConfig)?;
            if coverage.common_profiles.contains_key(&spec.owner_slot) {
                continue;
            }
            let describe = |profile: &str| {
                coverage
                    .tasks
                    .iter()
                    .filter_map(|task| {
                        let reasons = task.reasons.get(profile)?;
                        (!reasons.is_empty()).then(|| {
                            format!("{} ({})", task.pin.definition.task, reason_codes(reasons))
                        })
                    })
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            let detail = match coverage.status {
                DomainCoverageStatus::Impossible => format!(
                    "owned domain {name} has no common eligible profile for its members {}: {}; split the domain, use shared mode or configure a profile eligible for every member",
                    slot_list(&members),
                    profiles
                        .keys()
                        .map(|profile| format!(
                            "profile {profile} cannot run {}",
                            describe(profile)
                        ))
                        .collect::<Vec<_>>()
                        .join("; ")
                ),
                _ if !profiles.contains_key(&spec.owner_slot) => {
                    return Err(Error::PlacementConfig);
                }
                _ => format!(
                    "owned domain {name}: owner slot {} cannot run {}; profiles eligible for every member: {}",
                    spec.owner_slot,
                    describe(&spec.owner_slot),
                    slot_list(coverage.common_profiles.keys())
                ),
            };
            return Err(Error::PlacementDomainCoverage(detail));
        }
        Ok(())
    }

    /// Bind the authored requirements and the object facts derived for the task.
    fn task_placement(
        &self,
        definition: &DefinitionRevision,
        derived: Option<&BTreeSet<String>>,
    ) -> Result<(TaskPlacement, TaskRequirements)> {
        let binding = TaskPlacement {
            runtime: self.runtime.get(&definition.task).cloned(),
            task: definition.task.clone(),
            capabilities: self
                .requires
                .get(&definition.task)
                .into_iter()
                .chain(derived)
                .flatten()
                .cloned()
                .collect(),
        };
        binding
            .encode_for_submit()
            .map_err(|_| Error::PlacementConfig)?;
        let required = TaskRequirements {
            definition: definition.clone(),
            capabilities: binding.capabilities.clone(),
        };
        Ok((binding, required))
    }

    /// Explain declared compatibility and, for measured online slots, runtime
    /// pins. This is not claim authority or live capacity.
    #[cfg(test)]
    pub(super) fn explain(
        &self,
        graph: &Graph<'_>,
        task: Option<&str>,
        worker: Option<&str>,
    ) -> Result<Vec<CompatibilityRow>> {
        self.explain_observed(graph, task, worker, &Probed::default())
    }

    pub(super) fn explain_observed(
        &self,
        graph: &Graph<'_>,
        task: Option<&str>,
        worker: Option<&str>,
        probed: &Probed,
    ) -> Result<Vec<CompatibilityRow>> {
        let valid_selector = match (task, worker) {
            (Some(name), None) => graph.by_name.contains_key(name),
            (None, Some(slot)) => self.profiles.contains_key(slot),
            _ => false,
        };
        if self.expected_revision.is_some() || !valid_selector {
            return Err(Error::PlacementConfig);
        }
        let compiled = self.compile(graph, None, probed)?;
        let candidates = compiled.candidates()?;
        let mut rows = Vec::new();
        let mut requirements = BTreeMap::new();
        for definition in &compiled.definitions {
            // Validate even unselected tasks: the query concerns a whole config.
            let (binding, required) =
                self.task_placement(definition, compiled.objects.tasks.get(&definition.task))?;
            requirements.insert(definition.task.clone(), required.clone());
            if task.is_some_and(|name| name != definition.task) {
                continue;
            }
            for (slot, candidate) in &candidates {
                if worker.is_some_and(|name| name != *slot) {
                    continue;
                }
                let reasons = self.pair_reasons(slot, candidate, &required, &binding, probed);
                rows.push(CompatibilityRow {
                    task: definition.task.clone(),
                    worker: (*slot).to_owned(),
                    online: self.profiles[*slot].online,
                    compatible: reasons.is_empty(),
                    reasons: reasons.into_iter().map(Into::into).collect(),
                });
            }
        }
        self.explain_domains(&compiled, &requirements)?;
        Ok(rows)
    }

    /// Bind a fresh installed materialization of the graph's sole producer.
    /// The producer is one task invocation, whatever its output count, so
    /// policy applies to the whole executable unit. Its derived requirement
    /// is managed artifact access. No replacement, retention or domains.
    pub(super) fn prepare_materialization(
        &self,
        graph: &Graph<'_>,
    ) -> Result<PlacedMaterialization> {
        let [entry] = graph.entries.as_slice() else {
            return Err(Error::PlacementUnsupported);
        };
        if self.expected_revision.is_some()
            || self.retain_offline
            || self.domains.is_some()
            || !self.runtime.is_empty()
            || self
                .profiles
                .values()
                .any(|profile| profile.python.is_some())
        {
            return Err(Error::PlacementUnsupported);
        }
        let producer = entry.task.name.as_str();
        // No slot selects another interpreter here (refused above).
        let compiled = self.compile(graph, Some(producer), &Probed::default())?;
        let candidates = compiled.candidates()?;
        let [definition] = compiled.definitions.iter().collect::<Vec<_>>()[..] else {
            return Err(Error::PlacementConfig);
        };
        let (binding, required) =
            self.task_placement(definition, compiled.objects.tasks.get(producer))?;
        let mut rows = candidates
            .iter()
            .map(|(slot, candidate)| {
                let reasons = candidate.reasons(&required);
                CompatibilityRow {
                    task: producer.to_owned(),
                    worker: (*slot).to_owned(),
                    online: self.profiles[*slot].online,
                    compatible: reasons.is_empty(),
                    reasons: reasons.into_iter().map(Into::into).collect(),
                }
            })
            .collect::<Vec<_>>();
        if !rows.iter().any(|row| row.compatible) {
            return Err(Error::PlacementImpossible(producer.to_owned()));
        }
        if !rows.iter().any(|row| row.compatible && row.online) {
            return Err(Error::PlacementOffline(producer.to_owned()));
        }
        let preferred = self.prefer.get(producer);
        rows.sort_by_key(|row| {
            (
                !row.online,
                row.compatible,
                Some(&row.worker) != preferred,
                row.worker.clone(),
            )
        });
        let mut snapshot = compiled.snapshot;
        for (slot, profile) in &self.profiles {
            if !profile.online {
                let facts = snapshot
                    .workers
                    .remove(slot)
                    .ok_or(Error::PlacementConfig)?;
                snapshot.offline_profiles.insert(slot.clone(), facts);
            }
        }
        Ok(PlacedMaterialization {
            binding,
            snapshot,
            rows,
        })
    }

    #[cfg(test)]
    pub(super) fn prepare(
        &self,
        graph: &Graph<'_>,
        mode: Mode,
        objects: ObjectRoute,
    ) -> Result<Prepared> {
        self.prepare_observed(graph, mode, objects, Probed::default())
    }

    /// Prepare a cohort from the measured online slots. Runtime pins narrow
    /// each slot's eligible tasks exactly as its claims will.
    pub(super) fn prepare_observed(
        &self,
        graph: &Graph<'_>,
        mode: Mode,
        objects: ObjectRoute,
        probed: Probed,
    ) -> Result<Prepared> {
        if matches!(mode, Mode::Run) != self.expected_revision.is_none()
            || matches!(mode, Mode::LinkedResume)
        {
            return Err(Error::PlacementConfig);
        }
        if self.retain_offline
            && ((matches!(mode, Mode::Resume)
                && (matches!(objects, ObjectRoute::Placed) || self.domains.is_some()))
                || (matches!(objects, ObjectRoute::None)
                    && (graph.artifacts || graph.objects.is_some()))
                || graph.deferral_root().is_some()
                || graph
                    .entries
                    .iter()
                    .any(|entry| !entry.task.assets.is_empty()))
        {
            return Err(Error::PlacementRetentionUnsupported);
        }
        let compiled = self.compile(graph, None, &probed)?;
        let candidates = compiled.candidates()?;
        let mut bindings = BTreeMap::new();
        let mut eligible = self
            .profiles
            .iter()
            .filter(|(_, p)| p.online)
            .map(|(slot, _)| (slot.clone(), BTreeSet::new()))
            .collect::<BTreeMap<_, _>>();
        let mut offline_only = BTreeSet::new();
        let mut requirements = BTreeMap::new();
        for definition in &compiled.definitions {
            let name = &definition.task;
            let (binding, required) =
                self.task_placement(definition, compiled.objects.tasks.get(&definition.task))?;
            requirements.insert(name.clone(), required.clone());
            let compatible = candidates.iter().filter(|(slot, worker)| {
                self.pair_reasons(slot, worker, &required, &binding, &probed)
                    .is_empty()
            });
            let mut any = false;
            let mut live = false;
            for (slot, _) in compatible {
                any = true;
                if let Some(tasks) = eligible.get_mut(*slot) {
                    tasks.insert(name.clone());
                    live = true;
                }
            }
            if !any {
                return Err(Error::PlacementImpossible(name.clone()));
            }
            if !live {
                offline_only.insert(name.clone());
            }
            bindings.insert(name.clone(), binding);
        }
        self.explain_domains(&compiled, &requirements)?;
        if self.domains.is_none()
            && !self.retain_offline
            && let Some(name) = offline_only.first()
        {
            return Err(Error::PlacementOffline(name.clone()));
        }
        let mut snapshot = compiled.snapshot;
        for (slot, profile) in &self.profiles {
            if !profile.online {
                let facts = snapshot
                    .workers
                    .remove(slot)
                    .ok_or(Error::PlacementConfig)?;
                snapshot.offline_profiles.insert(slot.clone(), facts);
            }
        }
        snapshot.registration_runtimes = probed.observed;
        let preference = Preference::new(&eligible, &self.prefer);
        Ok(Prepared {
            expected: self.expected_revision,
            bindings,
            snapshot,
            eligible,
            preference,
            offline_only,
            domains: self.domains.as_ref().map(|domains| {
                domains
                    .iter()
                    .map(|(name, spec)| {
                        (
                            name.clone(),
                            DomainSpec {
                                members: spec.members.clone(),
                                owner_slot: spec.owner_slot.clone(),
                            },
                        )
                    })
                    .collect()
            }),
            pythons: probed.pythons,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::Plan;
    use serde_json::json;

    fn plan(placement: &str) -> Plan {
        let source = r#"{"version":1,"source":"...","tasks":[{"name":"a","inputs":{}}]"#;
        let request = if placement.is_empty() {
            format!("{source}}}")
        } else {
            format!(r#"{source},"placement":{placement}}}"#)
        };
        Plan::read(request.as_bytes()).unwrap()
    }

    fn prepare(json: &str, mode: Mode) -> Result<Prepared> {
        let plan = plan(json);
        let graph = Graph::new(&plan)?;
        plan.placement
            .as_ref()
            .unwrap()
            .prepare(&graph, mode, ObjectRoute::None)
    }

    fn measured(python: &str) -> RuntimeObservation {
        RuntimeObservation {
            implementation: "CPython".into(),
            python: python.into(),
            system: "Linux".into(),
            machine: "x86_64".into(),
            sdk: "0.1.0".into(),
        }
    }

    fn probed(slots: &[(&str, &str)]) -> Probed {
        Probed {
            pythons: slots
                .iter()
                .map(|(slot, _)| {
                    (
                        (*slot).into(),
                        PathBuf::from(format!("/venv/{slot}/bin/python")),
                    )
                })
                .collect(),
            observed: slots
                .iter()
                .map(|(slot, python)| ((*slot).into(), measured(python)))
                .collect(),
            codec_origins: BTreeMap::new(),
        }
    }

    #[test]
    fn runtime_pins_narrow_eligibility_explain_mismatch_and_bind_immutably() {
        let config = json!({
            "runtime": {"a": {"python": "3.14"}},
            "profiles": {
                "py313": {"python": "/venv/py313/bin/python"},
                "py314": {},
                "standby": {"online": false}
            }
        })
        .to_string();
        let plan = plan(&config);
        let graph = Graph::new(&plan).unwrap();
        let placement = plan.placement.as_ref().unwrap();
        let measured_cohort = probed(&[("py313", "3.13.15"), ("py314", "3.14.7")]);
        let prepared = placement
            .prepare_observed(&graph, Mode::Run, ObjectRoute::None, measured_cohort)
            .unwrap();
        assert!(prepared.eligible["py313"].is_empty());
        assert_eq!(prepared.eligible["py314"], BTreeSet::from(["a".into()]));
        assert_eq!(
            prepared.bindings["a"]
                .runtime
                .as_ref()
                .unwrap()
                .python
                .as_deref(),
            Some("3.14")
        );
        // Measurements go to registration, not into the policy snapshot.
        assert_eq!(prepared.snapshot.registration_runtimes.len(), 2);
        assert_eq!(
            prepared.pythons["py313"],
            PathBuf::from("/venv/py313/bin/python")
        );
        let rows = placement
            .explain_observed(
                &graph,
                Some("a"),
                None,
                &probed(&[("py313", "3.13.15"), ("py314", "3.14.7")]),
            )
            .unwrap();
        assert_eq!(
            serde_json::to_value(rows).unwrap(),
            json!([
                {"task":"a","worker":"py313","online":true,"compatible":false,
                 "reasons":[{"code":"interpreter_mismatch","required":"3.14","observed":"3.13.15"}]},
                {"task":"a","worker":"py314","online":true,"compatible":true,"reasons":[]},
                {"task":"a","worker":"standby","online":false,"compatible":true,"reasons":[]}
            ])
        );
        // No measured online runtime satisfies the pin: impossible here, and
        // an unmeasured cohort is explained as unobserved, never admitted.
        let only_old = probed(&[("py313", "3.13.15"), ("py314", "3.13.15")]);
        assert!(matches!(
            placement.prepare_observed(&graph, Mode::Run, ObjectRoute::None, only_old),
            Err(Error::PlacementOffline(task)) if task == "a"
        ));
        assert_eq!(
            serde_json::to_value(placement.explain(&graph, None, Some("py314")).unwrap()).unwrap(),
            json!([{"task":"a","worker":"py314","online":true,"compatible":false,
                    "reasons":[{"code":"runtime_unobserved"}]}])
        );
        for invalid in [
            json!({"runtime":{"absent":{"python":"3.14"}},"profiles":{"p":{}}}),
            json!({"runtime":{"a":{}},"profiles":{"p":{}}}),
            json!({"runtime":{"a":{"python":"3.x"}},"profiles":{"p":{}}}),
            json!({"profiles":{"p":{"python":"venv/bin/python"}}}),
        ] {
            assert!(
                matches!(
                    explain(&invalid.to_string(), Some("a"), None),
                    Err(Error::PlacementConfig)
                ),
                "{invalid}"
            );
        }
        for invalid in [
            json!({"runtime":{"a":{"python":"3.14","path":"/x"}},"profiles":{"p":{}}}),
            json!({"runtime":{"a":[null,"3.14",null]},"profiles":{"p":{}}}),
        ] {
            let request = format!(
                r#"{{"version":1,"source":"...","tasks":[{{"name":"a","inputs":{{}}}}],"placement":{invalid}}}"#
            );
            assert!(Plan::read(request.as_bytes()).is_err(), "{invalid}");
        }
    }

    #[test]
    fn probe_refuses_an_interpreter_without_a_usable_sdk() {
        // The test host's system interpreter has no RustFlow SDK installed.
        let python = ["/usr/bin/python3", "/bin/python3"]
            .into_iter()
            .map(Path::new)
            .find(|path| path.is_file());
        if let Some(python) = python {
            assert!(matches!(
                runtime_probe::observe(python, "slot", &["pkg.codec"]),
                Err(Error::PlacementRoutes(detail)) if detail.contains("slot slot")
            ));
        }
        assert!(matches!(
            runtime_probe::observe(Path::new("relative/python"), "slot", &[]),
            Err(Error::PlacementRoutes(_))
        ));
    }

    #[test]
    fn exact_scalar_replacement_can_retain_offline_coverage() {
        let json = r#"{
            "expected_revision": 1, "retain_offline": true, "requires": {"a": ["write"]},
            "profiles": {"peer": {}, "writer": {"online": false, "capabilities": ["write"]}}
        }"#;
        let plan = plan(json);
        let graph = Graph::new(&plan).unwrap();
        let config = plan.placement.as_ref().unwrap();
        let prepared = config
            .prepare(&graph, Mode::Resume, ObjectRoute::None)
            .unwrap();
        assert_eq!(prepared.expected, Some(1));
        assert_eq!(prepared.offline_only, BTreeSet::from(["a".into()]));
        assert_eq!(
            prepared.bindings["a"].capabilities,
            BTreeSet::from(["write".into()])
        );
        assert!(prepared.eligible["peer"].is_empty());
        assert!(prepared.snapshot.offline_profiles.contains_key("writer"));
        assert!(!prepared.snapshot.workers.contains_key("writer"));
        assert!(matches!(
            config.prepare(&graph, Mode::Resume, ObjectRoute::Placed),
            Err(Error::PlacementRetentionUnsupported)
        ));
        let mut owned: Config = serde_json::from_str(json).unwrap();
        owned.domains = Some(BTreeMap::new());
        assert!(matches!(
            owned.prepare(&graph, Mode::Resume, ObjectRoute::None),
            Err(Error::PlacementRetentionUnsupported)
        ));
    }

    fn explain(
        placement: &str,
        task: Option<&str>,
        worker: Option<&str>,
    ) -> Result<Vec<CompatibilityRow>> {
        let plan = plan(placement);
        let graph = Graph::new(&plan)?;
        plan.placement
            .as_ref()
            .unwrap()
            .explain(&graph, task, worker)
    }

    #[test]
    fn native_wire_refuses_duplicate_keys_and_nested_positional_structs() {
        for placement in [
            r#"{"profiles":{"local":{},"local":{}}}"#,
            r#"{"profiles":{"local":[[],true]}}"#,
            r#"{"profiles":{"local":{}},"groups":{"all":[["a"],[]]}}"#,
            r#"{"profiles":{"local":{}},"requires":{"a":[],"a":[]}}"#,
            r#"{"profiles":{"local":{}},"group_routes":{"all":[],"all":[]}}"#,
            r#"{"profiles":{"local":{"supported":null}}}"#,
            r#"{"profiles":{"local":{"supported":["a"]}}}"#,
            r#"{"profiles":{"local":{"supported":{"a":"first","a":"second"}}}}"#,
            r#"{"profiles":{"local":{"allow":null}}}"#,
            r#"{"profiles":{"local":{"exclude":[[],[]]}}}"#,
            r#"{"profiles":{"local":{"allow":{"groups":[["all","direct"]]}}}}"#,
            r#"{"profiles":{"local":{"allow":{"groups":[{"name":"all"}]}}}}"#,
            r#"{"profiles":{"local":{"allow":{"groups":[{"name":"all","scope":"Direct"}]}}}}"#,
            r#"{"profiles":{"local":{"allow":{"groups":[{"name":"all","name":"other","scope":"direct"}]}}}}"#,
            r#"{"profiles":{"local":{"exclude":{"groups":[{"name":"all","scope":"recursive","extra":true}]}}}}"#,
        ] {
            let request = format!(
                r#"{{"version":1,"source":"...","tasks":[{{"name":"a","inputs":{{}}}}],"placement":{placement}}}"#
            );
            assert!(Plan::read(request.as_bytes()).is_err(), "{placement}");
        }
    }

    #[test]
    fn exact_support_is_optional_and_cannot_expand_the_graph() {
        let revision = plan("").digest().unwrap();
        let stale = flow_model::identity::blob_digest(b"prior source");
        let config = json!({"retain_offline":true,"profiles":{
            "stale":{"supported":{"a":stale}},
            "empty":{"supported":{}},
            "exact":{"online":false,"supported":{"a":revision}}
        }});
        let prepared = prepare(&config.to_string(), Mode::Run).unwrap();
        assert!(prepared.eligible.values().all(BTreeSet::is_empty));
        assert_eq!(prepared.offline_only, BTreeSet::from(["a".into()]));
        assert!(prepared.snapshot.workers["stale"].supported.is_empty());
        assert!(prepared.snapshot.workers["empty"].supported.is_empty());
        assert_eq!(
            prepared.snapshot.offline_profiles["exact"].supported,
            BTreeSet::from([DefinitionRevision {
                task: "a".into(),
                revision: revision.clone(),
            }])
        );
        for config in [
            json!({"profiles":{"local":{"supported":{"absent":revision}}}}),
            json!({"profiles":{"local":{"supported":{"a":"not a digest"}}}}),
            json!({"profiles":{"local":{"supported":{"a":revision}}},"domains":{}}),
        ] {
            assert!(matches!(
                explain(&config.to_string(), Some("a"), None),
                Err(Error::PlacementConfig)
            ));
        }
    }

    #[test]
    fn routes_and_capabilities_diagnose_profile_vs_live_capacity() {
        let config = |online| {
            format!(
                r#"{{"groups":{{"top":{{"children":["leaf"]}},"leaf":{{"tasks":["a"]}}}},
            "group_routes":{{"top":["special"]}},"requires":{{"a":["exact"]}},
            "profiles":{{"regular":{{"capabilities":["exact"]}},"special":{{{online}}}}}}}"#
            )
        };
        let impossible = config("");
        assert!(
            matches!(prepare(&impossible, Mode::Run), Err(Error::PlacementImpossible(task)) if task == "a")
        );
        assert_eq!(
            serde_json::to_value(explain(&impossible, Some("a"), None).unwrap()).unwrap(),
            json!([
                {"task":"a","worker":"regular","online":true,"compatible":false,
                 "reasons":[{"code":"slot_mismatch"}]},
                {"task":"a","worker":"special","online":true,"compatible":false,
                 "reasons":[{"code":"missing_capability","capability":"exact"}]}
            ])
        );

        let offline = config(r#""capabilities":["exact"],"online":false"#);
        assert!(
            matches!(prepare(&offline, Mode::Run), Err(Error::PlacementOffline(task)) if task == "a")
        );
        assert_eq!(
            serde_json::to_value(explain(&offline, None, Some("special")).unwrap()).unwrap(),
            json!([{"task":"a","worker":"special","online":false,"compatible":true,"reasons":[]}])
        );
        let opt_in = |config: &str| config.replacen('{', r#"{"retain_offline":true,"#, 1);
        let retained = prepare(&opt_in(&offline), Mode::Run).unwrap();
        assert_eq!(retained.offline_only, BTreeSet::from(["a".to_owned()]));
        assert!(retained.eligible["regular"].is_empty());
        assert!(!retained.snapshot.workers.contains_key("special"));
        assert!(
            matches!(prepare(&opt_in(&impossible), Mode::Run), Err(Error::PlacementImpossible(task)) if task == "a")
        );

        let json = config(r#""capabilities":["exact"]"#);
        let prepared = prepare(&json, Mode::Run).unwrap();
        let definition = prepared.snapshot.workers["special"]
            .supported
            .first()
            .unwrap();
        assert_eq!(definition.task, "a");
        assert_eq!(definition.revision, plan("").digest().unwrap());
        assert_eq!(plan(&json).digest().unwrap(), plan("").digest().unwrap());
    }

    #[test]
    fn both_query_directions_match_launch_eligibility_in_name_order() {
        let plan = Plan::read(
            r#"{
            "version":1,"source":"...","tasks":[{"name":"z","inputs":{}},{"name":"a","inputs":{}}],
            "placement":{
                "groups":{"top":{"children":["leaf"]},"leaf":{"tasks":["a"]}},
                "group_routes":{"top":["special"]},"requires":{"a":["z_cap","a_cap"]},
                "profiles":{"special":{"capabilities":["a_cap","z_cap"]},"regular":{}}
            }
        }"#
            .as_bytes(),
        )
        .unwrap();
        let graph = Graph::new(&plan).unwrap();
        let config = plan.placement.as_ref().unwrap();
        let launch = config
            .prepare(&graph, Mode::Run, ObjectRoute::None)
            .unwrap();
        let for_task = config.explain(&graph, Some("a"), None).unwrap();
        let for_worker = config.explain(&graph, None, Some("regular")).unwrap();
        let incompatible = json!({"task":"a","worker":"regular","online":true,"compatible":false,
                                  "reasons":[{"code":"slot_mismatch"},
                                             {"code":"missing_capability","capability":"a_cap"},
                                             {"code":"missing_capability","capability":"z_cap"}]});
        assert_eq!(
            serde_json::to_value(&for_task).unwrap(),
            json!([incompatible,
                   {"task":"a","worker":"special","online":true,"compatible":true,"reasons":[]}])
        );
        assert_eq!(
            serde_json::to_value(&for_worker).unwrap(),
            json!([incompatible,
                   {"task":"z","worker":"regular","online":true,"compatible":true,"reasons":[]}])
        );
        for row in for_task.iter().chain(&for_worker) {
            assert_eq!(
                launch.eligible[&row.worker].contains(&row.task),
                row.compatible
            );
        }
    }

    #[test]
    fn queries_refuse_bad_selectors_and_invalid_fresh_configs() {
        let fresh = r#"{"profiles":{"local":{}}}"#;
        for (task, worker) in [
            (None, None),
            (Some("a"), Some("local")),
            (Some("unknown"), None),
            (None, Some("unknown")),
        ] {
            assert!(matches!(
                explain(fresh, task, worker),
                Err(Error::PlacementConfig)
            ));
        }
        for invalid in [
            r#"{"expected_revision":1,"profiles":{"local":{}}}"#,
            r#"{"groups":{"all":{"tasks":["a"]}},"group_routes":{"all":["unknown"]},"profiles":{"local":{}}}"#,
            r#"{"requires":{"unknown":[]},"profiles":{"local":{}}}"#,
            r#"{"requires":{"a":["invalid label"]},"profiles":{"local":{}}}"#,
            r#"{"profiles":{"invalid slot":{}}}"#,
            r#"{"profiles":{"local":{},"two":{},"three":{}}}"#,
            r#"{"profiles":{"local":{"allow":{"tasks":["absent"]}}}}"#,
            r#"{"profiles":{"local":{},"offline":{"online":false,"exclude":{"groups":[{"name":"absent","scope":"direct"}]}}}}"#,
            r#"{"task_routes":{"unknown":["local"]},"profiles":{"local":{}}}"#,
            r#"{"task_routes":{"a":["unknown"]},"profiles":{"local":{}}}"#,
        ] {
            assert!(
                matches!(prepare(invalid, Mode::Run), Err(Error::PlacementConfig)),
                "{invalid}"
            );
            assert!(
                matches!(
                    explain(invalid, Some("a"), None),
                    Err(Error::PlacementConfig)
                ),
                "{invalid}"
            );
        }
        assert!(
            explain(r#"{"profiles":{}}"#, Some("a"), None)
                .unwrap()
                .is_empty()
        );

        let plan = Plan::read(
            r#"{"version":1,"source":"...","tasks":[{"name":"a","inputs":{}},{"name":"z","inputs":{}}],
                "placement":{"requires":{"z":["invalid label"]},"profiles":{"local":{}}}}"#
                .as_bytes(),
        )
        .unwrap();
        let graph = Graph::new(&plan).unwrap();
        let config = plan.placement.as_ref().unwrap();
        assert!(matches!(
            config.explain(&graph, Some("a"), None),
            Err(Error::PlacementConfig)
        ));
    }

    fn routes_error(placement: &serde_json::Value, tasks: &[&str]) -> String {
        let tasks = tasks
            .iter()
            .map(|name| json!({"name": name, "inputs": {}}))
            .collect::<Vec<_>>();
        let request =
            json!({"version": 1, "source": "...", "tasks": tasks, "placement": placement});
        let plan = Plan::read(&serde_json::to_vec(&request).unwrap()[..]).unwrap();
        let graph = Graph::new(&plan).unwrap();
        let config = plan.placement.as_ref().unwrap();
        let explained = |error: Error| match error {
            Error::PlacementRoutes(detail) | Error::PlacementDomainCoverage(detail) => detail,
            _ => panic!("unexplained placement refusal"),
        };
        let prepared = config.prepare(&graph, Mode::Run, ObjectRoute::None);
        let queried = config.explain(&graph, Some(tasks[0]["name"].as_str().unwrap()), None);
        let detail = explained(prepared.err().expect("refused"));
        assert_eq!(explained(queried.expect_err("query refused")), detail);
        detail
    }

    #[test]
    fn overlapping_group_routes_are_explained_or_resolved_by_a_task_route() {
        let overlap = json!({
            "groups": {"ingest": {"tasks": ["a", "b"]}, "load": {"tasks": ["a", "b", "c"]},
                       "same": {"tasks": ["c"]}},
            "group_routes": {"ingest": ["one"], "load": ["two"], "same": ["two"]},
            "profiles": {"one": {}, "two": {}}
        });
        // Every contradiction is listed with its groups and slots; identical
        // inherited routes (c) coalesce and are not reported.
        assert_eq!(
            routes_error(&overlap, &["a", "b", "c"]),
            "contradictory routes: task a: group ingest routes it to [one] and group load routes it to [two]; \
             task b: group ingest routes it to [one] and group load routes it to [two]; \
             add a task_routes entry for each such task to resolve the overlap explicitly"
        );
        let mut partial = overlap.clone();
        partial["task_routes"] = json!({"a": ["two"]});
        assert!(routes_error(&partial, &["a", "b", "c"]).starts_with(
            "contradictory routes: task b: group ingest routes it to [one] and group load"
        ));

        // Explicit task routes take precedence over both inherited routes.
        let mut resolved = overlap;
        resolved["task_routes"] = json!({"a": ["one"], "b": ["one", "two"]});
        let request = json!({"version": 1, "source": "...", "placement": resolved, "tasks": [
            {"name": "a", "inputs": {}}, {"name": "b", "inputs": {}}, {"name": "c", "inputs": {}}]});
        let plan = Plan::read(&serde_json::to_vec(&request).unwrap()[..]).unwrap();
        let graph = Graph::new(&plan).unwrap();
        let config = plan.placement.as_ref().unwrap();
        let prepared = config
            .prepare(&graph, Mode::Run, ObjectRoute::None)
            .unwrap();
        assert_eq!(
            prepared.eligible,
            BTreeMap::from([
                ("one".into(), BTreeSet::from(["a".into(), "b".into()])),
                ("two".into(), BTreeSet::from(["b".into(), "c".into()])),
            ])
        );
        let routed = |task: &str| prepared.snapshot.task_routes[task].slots.clone().unwrap();
        assert_eq!(routed("a"), BTreeSet::from(["one".into()]));
        assert_eq!(routed("b"), BTreeSet::from(["one".into(), "two".into()]));
        // The native snapshot enforces the same resolution at claim time.
        let policy = prepared.snapshot.compile().unwrap();
        let required = |task: &str| TaskRequirements {
            definition: DefinitionRevision {
                task: task.into(),
                revision: plan.digest().unwrap(),
            },
            capabilities: BTreeSet::new(),
        };
        let two = policy
            .for_worker(&prepared.snapshot.workers["two"])
            .unwrap();
        assert_eq!(two.reasons(&required("a")), vec![Ineligible::SlotMismatch]);
        assert!(two.reasons(&required("b")).is_empty());
        let rows = config.explain(&graph, None, Some("two")).unwrap();
        assert_eq!(
            serde_json::to_value(&rows).unwrap()[0],
            json!({"task":"a","worker":"two","online":true,"compatible":false,
                   "reasons":[{"code":"slot_mismatch"}]})
        );
    }

    #[test]
    fn strict_coverage_and_group_graph_errors_are_explained() {
        let strict = json!({
            "strict_routes": true,
            "groups": {"routed": {"tasks": ["a"]}},
            "group_routes": {"routed": ["one"]},
            "profiles": {"one": {}}
        });
        assert_eq!(
            routes_error(&strict, &["a", "b", "c"]),
            "missing strict route coverage: no task or group route for b, c; \
             add task_routes or group_routes entries, or omit strict_routes for shared mode"
        );
        let mut covered = strict.clone();
        covered["task_routes"] = json!({"b": ["one"], "c": ["one"]});
        let request = json!({"version": 1, "source": "...", "placement": covered, "tasks": [
            {"name": "a", "inputs": {}}, {"name": "b", "inputs": {}}, {"name": "c", "inputs": {}}]});
        let plan = Plan::read(&serde_json::to_vec(&request).unwrap()[..]).unwrap();
        let graph = Graph::new(&plan).unwrap();
        let prepared = plan
            .placement
            .as_ref()
            .unwrap()
            .prepare(&graph, Mode::Run, ObjectRoute::None)
            .unwrap();
        assert!(prepared.snapshot.require_explicit_routes);
        // Without strict mode an unrouted task keeps shared mode.
        let mut shared = strict;
        shared["strict_routes"] = json!(false);
        assert!(
            !routes_error_free(&shared, &["a", "b"])
                .snapshot
                .require_explicit_routes
        );

        for (groups, routes, expected) in [
            (
                json!({"loop": {"children": ["loop"]}}),
                json!({}),
                "group loop is part of a cycle",
            ),
            (
                json!({"g": {"tasks": ["absent"]}}),
                json!({}),
                "group g names unknown task absent",
            ),
            (
                json!({"g": {"children": ["absent"]}}),
                json!({}),
                "group g names unknown child group absent",
            ),
            (
                json!({}),
                json!({"absent": ["one"]}),
                "group_routes names unknown group absent",
            ),
        ] {
            let config = json!({"groups": groups, "group_routes": routes, "profiles": {"one": {}}});
            assert_eq!(routes_error(&config, &["a"]), expected);
        }
    }

    fn routes_error_free(placement: &serde_json::Value, tasks: &[&str]) -> Prepared {
        let tasks = tasks
            .iter()
            .map(|name| json!({"name": name, "inputs": {}}))
            .collect::<Vec<_>>();
        let request =
            json!({"version": 1, "source": "...", "tasks": tasks, "placement": placement});
        let plan = Plan::read(&serde_json::to_vec(&request).unwrap()[..]).unwrap();
        let graph = Graph::new(&plan).unwrap();
        plan.placement
            .as_ref()
            .unwrap()
            .prepare(&graph, Mode::Run, ObjectRoute::None)
            .unwrap()
    }

    #[test]
    fn owned_domain_without_a_common_eligible_owner_is_explained() {
        let domain = |owner: &str, profiles: serde_json::Value| {
            json!({
                "groups": {"pair": {"tasks": ["a", "b"]}},
                "requires": {"a": ["read"], "b": ["write"]},
                "profiles": profiles,
                "domains": {"pair": {"members": {"groups": [{"name": "pair", "scope": "direct"}]},
                                      "owner_slot": owner}}
            })
        };
        // Each member has a compatible profile, but none covers the domain.
        let split =
            json!({"reader": {"capabilities": ["read"]}, "writer": {"capabilities": ["write"]}});
        assert_eq!(
            routes_error(&domain("reader", split), &["a", "b"]),
            "owned domain pair has no common eligible profile for its members a, b: \
             profile reader cannot run b (missing_capability write); \
             profile writer cannot run a (missing_capability read); \
             split the domain, use shared mode or configure a profile eligible for every member"
        );
        let common = json!({"reader": {"capabilities": ["read"]},
                            "both": {"capabilities": ["read", "write"], "online": false}});
        assert_eq!(
            routes_error(&domain("reader", common.clone()), &["a", "b"]),
            "owned domain pair: owner slot reader cannot run b (missing_capability write); \
             profiles eligible for every member: both"
        );
        // A compatible offline owner is valid: the domain waits queued.
        let queued = routes_error_free(&domain("both", common), &["a", "b"]);
        assert_eq!(queued.offline_only, BTreeSet::from(["b".into()]));
        assert!(queued.snapshot.offline_profiles.contains_key("both"));
    }

    #[test]
    fn owned_domains_must_partition_the_graph_and_say_which_task_does_not() {
        let config = |domains: serde_json::Value| {
            json!({
                "groups": {"ingestion": {"tasks": ["extract", "load"]},
                           "loading": {"tasks": ["load"]}},
                "profiles": {"local": {}},
                "domains": domains,
            })
        };
        let owned = |group: &str| {
            json!({"members": {"groups": [{"name": group, "scope": "direct"}]},
                   "owner_slot": "local"})
        };
        // The shared ingestion task of a mixed shared/owned plan is named.
        assert_eq!(
            routes_error(
                &config(json!({"load_tasks": owned("loading")})),
                &["extract", "load", "report"]
            ),
            "owned domains must assign every task to exactly one domain: \
             task extract is in no domain; task report is in no domain; \
             owned mode has no shared tasks, so add each task to one domain \
             or omit domains for shared mode"
        );
        // A task selected by two domains names both instead of either.
        assert_eq!(
            routes_error(
                &config(json!({"ingest": owned("ingestion"), "load_tasks": owned("loading")})),
                &["extract", "load"]
            ),
            "owned domains must assign every task to exactly one domain: \
             task load is in domains ingest, load_tasks; owned mode has no shared \
             tasks, so add each task to one domain or omit domains for shared mode"
        );
        // An exact partition passes this check.
        routes_error_free(
            &config(
                json!({"ingest": {"members": {"tasks": ["extract"]}, "owner_slot": "local"},
                           "load_tasks": owned("loading")}),
            ),
            &["extract", "load"],
        );
    }

    #[test]
    fn object_requirements_derive_from_codecs_origins_and_artifacts() {
        let origin = flow_model::identity::blob_digest(b"codec origin");
        let request = |placement: serde_json::Value, artifacts: bool| {
            let mut plan = json!({
                "version": 1, "source": "...", "artifacts": artifacts,
                "codec_origins": [["pkg.codec", origin]],
                "tasks": [
                    {"name": "custom", "inputs": {}, "output_codec":
                        {"id": "custom", "module": "pkg.codec", "version": 1, "max_bytes": 64}},
                    {"name": "pickled", "inputs": {}, "output_codec":
                        {"id": "pickle", "version": 1, "max_bytes": 64}},
                    {"name": "both", "inputs": {"a": "custom", "b": "pickled"}},
                    {"name": "scalar", "inputs": {}},
                    {"name": "after", "inputs": {"v": "scalar"}}
                ],
                "placement": placement,
            });
            if !artifacts {
                for task in plan["tasks"].as_array_mut().unwrap() {
                    task.as_object_mut().unwrap().remove("output_codec");
                }
                plan.as_object_mut().unwrap().remove("codec_origins");
            }
            Plan::read_ordinary_sqlite(&serde_json::to_vec(&plan).unwrap()[..]).unwrap()
        };
        let limited = json!({"profiles": {
            "full": {}, "limited": {"object_access": ["artifact:managed"]}
        }});
        let plan = request(limited.clone(), true);
        let graph = Graph::new(&plan).unwrap();
        let config = plan.placement.as_ref().unwrap();
        let prepared = config
            .prepare(&graph, Mode::Run, ObjectRoute::Placed)
            .unwrap();
        let labels = |items: &[&str]| items.iter().map(|&item| item.to_owned()).collect();
        let project = format!("project:{origin}");
        let expected: [(&str, BTreeSet<String>); 5] = [
            ("after", labels(&[])),
            (
                "both",
                labels(&[
                    "artifact:managed",
                    "decoder:custom.pkg.codec-v1",
                    "decoder:pickle-v1",
                    &project,
                ]),
            ),
            ("custom", labels(&["artifact:managed", &project])),
            ("pickled", labels(&["artifact:managed"])),
            ("scalar", labels(&[])),
        ];
        for (task, capabilities) in &expected {
            assert_eq!(
                &prepared.bindings[*task].capabilities, capabilities,
                "{task}"
            );
        }
        // Omitted access provides every derived fact of this exact graph.
        assert_eq!(
            prepared.snapshot.workers["full"].capabilities,
            expected[1].1.clone()
        );
        assert_eq!(
            prepared.eligible["full"],
            expected
                .iter()
                .map(|(task, _)| (*task).to_owned())
                .collect()
        );
        // The limited slot still runs its compatible object and scalar work.
        assert_eq!(
            prepared.eligible["limited"],
            labels(&["after", "pickled", "scalar"])
        );
        let rows = config.explain(&graph, None, Some("limited")).unwrap();
        let denied: Vec<_> = rows
            .iter()
            .filter(|row| !row.compatible)
            .map(|row| serde_json::to_value(row).unwrap())
            .collect();
        assert_eq!(
            denied,
            [
                json!({"task":"both","worker":"limited","online":true,"compatible":false,
                       "reasons":[{"code":"missing_capability","capability":"decoder:custom.pkg.codec-v1"},
                                  {"code":"missing_capability","capability":"decoder:pickle-v1"},
                                  {"code":"missing_capability","capability":project}]}),
                json!({"task":"custom","worker":"limited","online":true,"compatible":false,
                       "reasons":[{"code":"missing_capability","capability":project}]}),
            ]
        );

        // A measured slot whose interpreter holds a different (or no) codec
        // package does not provide the project fact: its custom work is
        // explained and excluded before dispatch, and its other work runs.
        let wrong = flow_model::identity::blob_digest(b"other codec version");
        let pair = request(json!({"profiles": {"current": {}, "other": {}}}), true);
        let graph = Graph::new(&pair).unwrap();
        let config = pair.placement.as_ref().unwrap();
        for other in [None, Some(wrong)] {
            let mut cohort = probed(&[("current", "3.14.7"), ("other", "3.14.7")]);
            for (slot, found) in [("current", Some(origin.clone())), ("other", other.clone())] {
                cohort.codec_origins.insert(
                    slot.into(),
                    BTreeMap::from([("pkg.codec".to_owned(), found)]),
                );
            }
            let rows = config
                .explain_observed(&graph, Some("custom"), None, &cohort)
                .unwrap();
            assert_eq!(
                serde_json::to_value(rows).unwrap(),
                json!([
                    {"task":"custom","worker":"current","online":true,"compatible":true,"reasons":[]},
                    {"task":"custom","worker":"other","online":true,"compatible":false,
                     "reasons":[{"code":"missing_capability","capability":project}]},
                ]),
                "{other:?}"
            );
            let prepared = config
                .prepare_observed(&graph, Mode::Run, ObjectRoute::Placed, cohort)
                .unwrap();
            assert_eq!(
                prepared.eligible["current"],
                labels(&["after", "both", "custom", "pickled", "scalar"])
            );
            assert_eq!(
                prepared.eligible["other"],
                labels(&["after", "pickled", "scalar"])
            );
            assert!(
                !prepared.snapshot.workers["other"]
                    .capabilities
                    .contains(&project)
            );
            assert!(
                prepared.snapshot.workers["current"]
                    .capabilities
                    .contains(&project)
            );
        }

        // Without a compatible online peer, the consumer is impossible.
        let alone = request(
            json!({"profiles": {"limited": {"object_access": ["artifact:managed"]}}}),
            true,
        );
        let graph = Graph::new(&alone).unwrap();
        assert!(matches!(
            alone.placement.as_ref().unwrap().prepare(&graph, Mode::Run, ObjectRoute::Placed),
            Err(Error::PlacementImpossible(task)) if task == "both"
        ));

        // Derived facts are neither authored requirements nor declarable
        // capabilities, and access cannot add a fact the graph does not use.
        for invalid in [
            json!({"requires": {"scalar": ["decoder:pickle-v1"]}, "profiles": {"local": {}}}),
            json!({"profiles": {"local": {"capabilities": ["artifact:managed"]}}}),
            json!({"profiles": {"local": {"capabilities": ["project:etl"]}}}),
            json!({"profiles": {"local": {"object_access": ["decoder:json-v1"]}}}),
            json!({"profiles": {"local": {"object_access": ["warehouse"]}}}),
        ] {
            let plan = request(invalid.clone(), true);
            let graph = Graph::new(&plan).unwrap();
            assert!(
                matches!(
                    plan.placement.as_ref().unwrap().prepare(
                        &graph,
                        Mode::Run,
                        ObjectRoute::Placed
                    ),
                    Err(Error::PlacementConfig)
                ),
                "{invalid}"
            );
        }
        let scalar = request(json!({"profiles": {"local": {"object_access": []}}}), false);
        let graph = Graph::new(&scalar).unwrap();
        let prepared = scalar
            .placement
            .as_ref()
            .unwrap()
            .prepare(&graph, Mode::Run, ObjectRoute::None)
            .unwrap();
        assert!(
            prepared
                .bindings
                .values()
                .all(|b| b.capabilities.is_empty())
        );
        let scalar = request(limited, false);
        let graph = Graph::new(&scalar).unwrap();
        assert!(matches!(
            scalar
                .placement
                .as_ref()
                .unwrap()
                .prepare(&graph, Mode::Run, ObjectRoute::None),
            Err(Error::PlacementConfig)
        ));
        for null in [
            r#"{"profiles":{"local":{"object_access":null}}}"#,
            r#"{"profiles":{"local":{"object_access":"artifact:managed"}}}"#,
        ] {
            assert!(serde_json::from_str::<Config>(null).is_err(), "{null}");
        }
    }

    #[test]
    fn explicit_empty_allow_does_not_default_to_all() {
        let unrestricted = r#"{"profiles":{"local":{"exclude":{}}}}"#;
        assert_eq!(
            prepare(unrestricted, Mode::Run).unwrap().eligible["local"],
            BTreeSet::from(["a".to_owned()]),
        );
        let empty_allow = r#"{"profiles":{"local":{"allow":{}}}}"#;
        assert!(matches!(
            prepare(empty_allow, Mode::Run),
            Err(Error::PlacementImpossible(task)) if task == "a"
        ));
        assert_eq!(
            serde_json::to_value(explain(empty_allow, Some("a"), None).unwrap()).unwrap(),
            json!([{"task":"a","worker":"local","online":true,"compatible":false,
                    "reasons":[{"code":"outside_allow_list"}]}]),
        );
    }

    #[test]
    fn mode_requires_exact_revision_presence_and_valid_group_graph() {
        assert!(matches!(
            prepare(r#"{"profiles":{"local":{}}}"#, Mode::Resume),
            Err(Error::PlacementConfig)
        ));
        assert!(matches!(
            prepare(
                r#"{"expected_revision":1,"profiles":{"local":{}}}"#,
                Mode::Run
            ),
            Err(Error::PlacementConfig)
        ));
        assert!(matches!(
            prepare(
                r#"{"groups":{"loop":{"children":["loop"]}},"profiles":{"local":{}}}"#,
                Mode::Run
            ),
            Err(Error::PlacementRoutes(detail)) if detail == "group loop is part of a cycle"
        ));
        assert_eq!(
            prepare(
                r#"{"expected_revision":1,"profiles":{"local":{}}}"#,
                Mode::Resume
            )
            .unwrap()
            .expected,
            Some(1)
        );
    }

    fn materialization(placement: serde_json::Value) -> Plan {
        let request = json!({
            "version": 1, "source": "...", "artifacts": true,
            "tasks": [{"name": "producer", "inputs": {}, "assets": ["ns:a", "ns:b"]}],
            "placement": placement,
        });
        Plan::read_materialization(request.to_string().as_bytes()).unwrap()
    }

    #[test]
    fn materialization_binds_the_whole_producer_with_managed_artifact_access() {
        let config = json!({
            "requires": {"producer": ["write"]},
            "prefer": {"producer": "late"},
            "profiles": {
                "archive": {"capabilities": ["write"], "object_access": []},
                "early": {"capabilities": ["write"], "online": false},
                "late": {"capabilities": ["write"]},
            },
        });
        let plan = materialization(config.clone());
        let graph = Graph::new(&plan).unwrap();
        let placed = plan
            .placement
            .as_ref()
            .unwrap()
            .prepare_materialization(&graph)
            .unwrap();
        assert_eq!(
            placed.binding.capabilities,
            BTreeSet::from(["write".into(), ARTIFACT_ACCESS.into()])
        );
        assert_eq!(placed.snapshot.tasks, BTreeSet::from(["producer".into()]));
        assert!(placed.snapshot.offline_profiles.contains_key("early"));
        assert_eq!(
            serde_json::to_value(&placed.rows).unwrap(),
            json!([
                {"task":"producer","worker":"archive","online":true,"compatible":false,
                 "reasons":[{"code":"missing_capability","capability":ARTIFACT_ACCESS}]},
                {"task":"producer","worker":"late","online":true,"compatible":true,"reasons":[]},
                {"task":"producer","worker":"early","online":false,"compatible":true,"reasons":[]},
            ])
        );
        // An ordinary run of the same declaration derives no object facts.
        let compiled = plan
            .placement
            .as_ref()
            .unwrap()
            .compile(&graph, None, &Probed::default())
            .unwrap();
        assert!(compiled.objects.tasks["producer"].is_empty());

        for (change, expected) in [
            (json!({"late": {"capabilities": []}}), "impossible"),
            (
                json!({"late": {"capabilities": ["write"], "online": false}}),
                "offline",
            ),
        ] {
            let mut changed = config.clone();
            changed["profiles"]["late"] = change["late"].clone();
            changed["profiles"]["early"]["capabilities"] = json!([]);
            let plan = materialization(changed);
            let graph = Graph::new(&plan).unwrap();
            let result = plan
                .placement
                .as_ref()
                .unwrap()
                .prepare_materialization(&graph);
            match expected {
                "impossible" => {
                    assert!(
                        matches!(result, Err(Error::PlacementImpossible(task)) if task == "producer")
                    )
                }
                _ => assert!(
                    matches!(result, Err(Error::PlacementOffline(task)) if task == "producer")
                ),
            }
        }
        for refused in [
            json!({"retain_offline": true}),
            json!({"expected_revision": 1}),
        ] {
            let mut changed = config.clone();
            changed
                .as_object_mut()
                .unwrap()
                .extend(refused.as_object().unwrap().clone());
            let plan = materialization(changed);
            let graph = Graph::new(&plan).unwrap();
            assert!(matches!(
                plan.placement
                    .as_ref()
                    .unwrap()
                    .prepare_materialization(&graph),
                Err(Error::PlacementUnsupported)
            ));
        }
    }
}
