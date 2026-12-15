//! Local profile configuration. A declaration can narrow executable support
//! from the exact graph; it cannot add trusted executable or claim-time facts.

use super::{Error, Graph, Mode, Result};
use flow_core::worker_policy::{
    DefinitionRevision, GroupScope, GroupSelector, HardPolicy, Route, TaskGroup, TaskRequirements,
    WorkerEligibility, WorkerFacts,
    prebound::{CompatibilityReason, PlacementDenial, PolicySnapshot, TaskPlacement},
};
use flow_model::native_task::valid_digest;
use flow_store::native_task::{
    RetainedPlacementExplanation, RetainedPlacementStatus, RuntimeCompatibility,
};
use flow_store_postgres::DomainSpec;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

#[path = "placement/config.rs"]
mod config;
pub(super) use config::Config;
#[path = "placement/preference.rs"]
mod preference;
pub(super) use preference::{Preference, RankedWorker};
#[path = "placement/domain_operator.rs"]
pub(super) mod domain_operator;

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
}

#[derive(Clone, Copy)]
pub(super) enum ObjectRoute {
    None,
    Placed,
    SqliteNamed,
}

#[derive(Debug, Serialize)]
pub(super) struct CompatibilityRow {
    task: String,
    worker: String,
    online: bool,
    compatible: bool,
    reasons: Vec<CompatibilityReason>,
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
    pub(super) fn has_owned_domains(&self) -> bool {
        self.domains.is_some()
    }

    fn compile(&self, graph: &Graph<'_>) -> Result<Compiled> {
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
                            supported: definitions
                                .iter()
                                .filter(|definition| {
                                    profile.supported.as_ref().is_none_or(|declared| {
                                        declared.get(&definition.task) == Some(&definition.revision)
                                    })
                                })
                                .cloned()
                                .collect(),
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
        objects: ObjectRoute,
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
