//! Local profile configuration. Executable support is derived from the exact
//! graph; neither user-supplied support digests nor claim-time facts are accepted.

use super::{Error, Graph, Mode, Result, wire::Object};
use flow_core::worker_policy::{
    DefinitionRevision, GroupScope, GroupSelector, HardPolicy, Ineligible, Route, TaskGroup,
    TaskRequirements, TaskSelection, WorkerEligibility, WorkerFacts,
    prebound::{PlacementDenial, PolicySnapshot, TaskPlacement},
};
use flow_store::native_task::{
    RetainedPlacementExplanation, RetainedPlacementStatus, RuntimeCompatibility,
};
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{self, MapAccess, Visitor},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    marker::PhantomData,
};

#[path = "placement/runtime_requirement.rs"]
#[allow(
    dead_code,
    reason = "private planner seam; native pin writer not enabled"
)]
pub(super) mod runtime_requirement;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Config {
    #[serde(default, deserialize_with = "positive_revision")]
    expected_revision: Option<i64>,
    #[serde(default)]
    retain_offline: bool,
    #[serde(default, deserialize_with = "object_map")]
    groups: BTreeMap<String, Group>,
    #[serde(default, deserialize_with = "unique_map")]
    group_routes: BTreeMap<String, BTreeSet<String>>,
    #[serde(default, deserialize_with = "unique_map")]
    requires: BTreeMap<String, BTreeSet<String>>,
    #[serde(deserialize_with = "object_map")]
    profiles: BTreeMap<String, Profile>,
}

fn unique_map<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> std::result::Result<BTreeMap<String, T>, D::Error> {
    struct Unique<T>(PhantomData<T>);
    impl<'de, T: Deserialize<'de>> Visitor<'de> for Unique<T> {
        type Value = BTreeMap<String, T>;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("an object with unique keys")
        }
        fn visit_map<A: MapAccess<'de>>(
            self,
            mut input: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let mut result = BTreeMap::new();
            while let Some((key, value)) = input.next_entry()? {
                if result.insert(key, value).is_some() {
                    return Err(de::Error::custom("duplicate placement key"));
                }
            }
            Ok(result)
        }
    }
    d.deserialize_map(Unique(PhantomData))
}

fn object_map<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> std::result::Result<BTreeMap<String, T>, D::Error> {
    Ok(unique_map::<D, Object<T>>(d)?
        .into_iter()
        .map(|(key, Object(value))| (key, value))
        .collect())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Group {
    #[serde(default)]
    tasks: BTreeSet<String>,
    #[serde(default)]
    children: BTreeSet<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    #[serde(default)]
    capabilities: BTreeSet<String>,
    #[serde(default = "online")]
    online: bool,
    #[serde(default, deserialize_with = "allow_selection")]
    allow: Option<TaskSelection>,
    #[serde(default, deserialize_with = "selection")]
    exclude: TaskSelection,
}

// Authoring uses explicit lower-case scope names. Project only the shape here;
// the native policy validates references and expands the accepted selectors.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    #[serde(default)]
    tasks: BTreeSet<String>,
    #[serde(default)]
    groups: Vec<Object<Selector>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Selector {
    name: String,
    #[serde(with = "Scope")]
    scope: GroupScope,
}

#[derive(Deserialize)]
#[serde(remote = "GroupScope", rename_all = "snake_case")]
enum Scope {
    Direct,
    Recursive,
}

fn selection<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<TaskSelection, D::Error> {
    let Object(input) = Object::<Selection>::deserialize(d)?;
    Ok(TaskSelection {
        tasks: input.tasks,
        groups: input
            .groups
            .into_iter()
            .map(|Object(Selector { name, scope })| GroupSelector { name, scope })
            .collect(),
    })
}

fn allow_selection<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<TaskSelection>, D::Error> {
    selection(d).map(Some)
}

fn online() -> bool {
    true
}

fn positive_revision<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<i64>, D::Error> {
    let revision = i64::deserialize(d)?;
    if revision <= 0 {
        return Err(serde::de::Error::custom("expected positive revision"));
    }
    Ok(Some(revision))
}

pub(super) struct Prepared {
    pub expected: Option<i64>,
    pub bindings: BTreeMap<String, TaskPlacement>,
    pub snapshot: PolicySnapshot,
    pub eligible: BTreeMap<String, BTreeSet<String>>,
    pub offline_only: BTreeSet<String>,
}

#[derive(Debug, Serialize)]
pub(super) struct CompatibilityRow {
    task: String,
    worker: String,
    online: bool,
    compatible: bool,
    reasons: Vec<CompatibilityReason>,
}

#[derive(Debug, Serialize)]
#[serde(tag = "code", rename_all = "snake_case")]
enum CompatibilityReason {
    UnknownTask,
    UnsupportedRevision,
    OutsideAllowList,
    ExplicitlyExcluded,
    SlotMismatch,
    PoolMismatch,
    QueueMismatch,
    MissingCapability { capability: String },
}

impl From<Ineligible> for CompatibilityReason {
    fn from(reason: Ineligible) -> Self {
        match reason {
            Ineligible::UnknownTask => Self::UnknownTask,
            Ineligible::UnsupportedRevision => Self::UnsupportedRevision,
            Ineligible::OutsideAllowList => Self::OutsideAllowList,
            Ineligible::ExplicitlyExcluded => Self::ExplicitlyExcluded,
            Ineligible::SlotMismatch => Self::SlotMismatch,
            Ineligible::PoolMismatch => Self::PoolMismatch,
            Ineligible::QueueMismatch => Self::QueueMismatch,
            Ineligible::MissingCapability(capability) => Self::MissingCapability { capability },
        }
    }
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
    let runtime = match report.runtime {
        RuntimeCompatibility::Unknown => "unknown",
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
    });
    if let Some(epoch) = epoch {
        value["attempt_epoch"] = serde_json::json!(epoch);
    }
    value
}

struct Compiled {
    snapshot: PolicySnapshot,
    policy: HardPolicy,
    definitions: BTreeSet<DefinitionRevision>,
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

impl Config {
    fn compile(&self, graph: &Graph<'_>) -> Result<Compiled> {
        let online_count = self
            .profiles
            .values()
            .filter(|profile| profile.online)
            .count();
        if online_count > 2
            || self
                .requires
                .keys()
                .any(|name| !graph.by_name.contains_key(name.as_str()))
            || self
                .group_routes
                .values()
                .flatten()
                .any(|slot| !self.profiles.contains_key(slot))
        {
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
        let snapshot = PolicySnapshot {
            tasks: definitions.iter().map(|item| item.task.clone()).collect(),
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
            workers: self
                .profiles
                .iter()
                .map(|(slot, profile)| {
                    (
                        slot.clone(),
                        WorkerFacts {
                            slot: slot.clone(),
                            supported: definitions.clone(),
                            capabilities: profile.capabilities.clone(),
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
        })
    }

    fn task_placement(
        &self,
        definition: &DefinitionRevision,
    ) -> Result<(TaskPlacement, TaskRequirements)> {
        let binding = TaskPlacement {
            task: definition.task.clone(),
            capabilities: self
                .requires
                .get(&definition.task)
                .cloned()
                .unwrap_or_default(),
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

    /// Explain only declared compatibility, not claim authority or live capacity.
    pub(super) fn explain(
        &self,
        graph: &Graph<'_>,
        task: Option<&str>,
        worker: Option<&str>,
    ) -> Result<Vec<CompatibilityRow>> {
        let valid_selector = match (task, worker) {
            (Some(name), None) => graph.by_name.contains_key(name),
            (None, Some(slot)) => self.profiles.contains_key(slot),
            _ => false,
        };
        if self.expected_revision.is_some() || !valid_selector {
            return Err(Error::PlacementConfig);
        }
        let compiled = self.compile(graph)?;
        let candidates = compiled.candidates()?;
        let mut rows = Vec::new();
        for definition in &compiled.definitions {
            // Validate even unselected tasks: the query concerns a whole config.
            let (_, required) = self.task_placement(definition)?;
            if task.is_some_and(|name| name != definition.task) {
                continue;
            }
            for (slot, candidate) in &candidates {
                if worker.is_some_and(|name| name != *slot) {
                    continue;
                }
                let reasons = candidate.reasons(&required);
                rows.push(CompatibilityRow {
                    task: definition.task.clone(),
                    worker: (*slot).to_owned(),
                    online: self.profiles[*slot].online,
                    compatible: reasons.is_empty(),
                    reasons: reasons.into_iter().map(Into::into).collect(),
                });
            }
        }
        Ok(rows)
    }

    pub(super) fn prepare(
        &self,
        graph: &Graph<'_>,
        mode: Mode,
        placed_objects: bool,
    ) -> Result<Prepared> {
        if matches!(mode, Mode::Run) != self.expected_revision.is_none()
            || matches!(mode, Mode::LinkedResume)
        {
            return Err(Error::PlacementConfig);
        }
        if self.retain_offline
            && (!matches!(mode, Mode::Run)
                || (!placed_objects && (graph.artifacts || graph.objects.is_some()))
                || graph.deferral_root().is_some()
                || graph
                    .entries
                    .iter()
                    .any(|entry| !entry.task.assets.is_empty()))
        {
            return Err(Error::PlacementRetentionUnsupported);
        }
        let compiled = self.compile(graph)?;
        let candidates = compiled.candidates()?;
        let mut bindings = BTreeMap::new();
        let mut eligible = self
            .profiles
            .iter()
            .filter(|(_, p)| p.online)
            .map(|(slot, _)| (slot.clone(), BTreeSet::new()))
            .collect::<BTreeMap<_, _>>();
        let mut offline_only = BTreeSet::new();
        for definition in &compiled.definitions {
            let name = &definition.task;
            let (binding, required) = self.task_placement(definition)?;
            let compatible = candidates
                .iter()
                .filter(|(_, worker)| worker.reasons(&required).is_empty());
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
        if !self.retain_offline
            && let Some(name) = offline_only.first()
        {
            return Err(Error::PlacementOffline(name.clone()));
        }
        let mut snapshot = compiled.snapshot;
        snapshot
            .workers
            .retain(|slot, _| self.profiles[slot].online);
        Ok(Prepared {
            expected: self.expected_revision,
            bindings,
            snapshot,
            eligible,
            offline_only,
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
            .prepare(&graph, mode, false)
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
        let launch = config.prepare(&graph, Mode::Run, false).unwrap();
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
            r#"{"groups":{"loop":{"children":["loop"]}},"profiles":{"local":{}}}"#,
            r#"{"groups":{"all":{"tasks":["a"]}},"group_routes":{"all":["unknown"]},"profiles":{"local":{}}}"#,
            r#"{"requires":{"unknown":[]},"profiles":{"local":{}}}"#,
            r#"{"requires":{"a":["invalid label"]},"profiles":{"local":{}}}"#,
            r#"{"profiles":{"invalid slot":{}}}"#,
            r#"{"profiles":{"local":{},"two":{},"three":{}}}"#,
            r#"{"profiles":{"local":{"allow":{"tasks":["absent"]}}}}"#,
            r#"{"profiles":{"local":{},"offline":{"online":false,"exclude":{"groups":[{"name":"absent","scope":"direct"}]}}}}"#,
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
            Err(Error::PlacementConfig)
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
}
