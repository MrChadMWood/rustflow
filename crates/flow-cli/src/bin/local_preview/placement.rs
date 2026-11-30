//! Local profile configuration. Executable support is derived from the exact
//! graph; neither user-supplied support digests nor claim-time facts are accepted.

use super::{Error, Graph, Mode, Result, wire::Object};
use flow_core::worker_policy::{
    DefinitionRevision, GroupScope, GroupSelector, Route, TaskGroup, TaskRequirements, WorkerFacts,
    prebound::{PolicySnapshot, TaskPlacement},
};
use serde::{
    Deserialize, Deserializer,
    de::{self, MapAccess, Visitor},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    marker::PhantomData,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Config {
    #[serde(default, deserialize_with = "positive_revision")]
    expected_revision: Option<i64>,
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
}

impl Config {
    pub(super) fn prepare(&self, graph: &Graph<'_>, mode: Mode) -> Result<Prepared> {
        let online_count = self
            .profiles
            .values()
            .filter(|profile| profile.online)
            .count();
        if (matches!(mode, Mode::Run) != self.expected_revision.is_none())
            || matches!(mode, Mode::LinkedResume)
            || online_count > 2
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
        let supported: BTreeSet<_> = graph
            .entries
            .iter()
            .map(|entry| DefinitionRevision {
                task: entry.invocation.id.task.clone(),
                revision: entry.invocation.definition.clone(),
            })
            .collect();
        let mut snapshot = PolicySnapshot {
            tasks: supported.iter().map(|item| item.task.clone()).collect(),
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
                            supported: supported.clone(),
                            capabilities: profile.capabilities.clone(),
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
        let candidates = snapshot
            .workers
            .iter()
            .map(|(slot, facts)| {
                Ok((
                    slot,
                    policy
                        .for_worker(facts)
                        .map_err(|_| Error::PlacementConfig)?,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        let mut bindings = BTreeMap::new();
        let mut eligible = self
            .profiles
            .iter()
            .filter(|(_, p)| p.online)
            .map(|(slot, _)| (slot.clone(), BTreeSet::new()))
            .collect::<BTreeMap<_, _>>();
        let mut offline = None;
        for definition in supported {
            let name = definition.task.clone();
            let capabilities = self.requires.get(&name).cloned().unwrap_or_default();
            let binding = TaskPlacement {
                task: name.clone(),
                capabilities: capabilities.clone(),
            };
            binding
                .encode_for_submit()
                .map_err(|_| Error::PlacementConfig)?;
            let required = TaskRequirements {
                definition,
                capabilities,
            };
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
                return Err(Error::PlacementImpossible(name));
            }
            if !live {
                offline.get_or_insert_with(|| name.clone());
            }
            bindings.insert(name, binding);
        }
        if let Some(name) = offline {
            return Err(Error::PlacementOffline(name));
        }
        snapshot
            .workers
            .retain(|slot, _| self.profiles[slot].online);
        Ok(Prepared {
            expected: self.expected_revision,
            bindings,
            snapshot,
            eligible,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::Plan;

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
        plan.placement.as_ref().unwrap().prepare(&graph, mode)
    }

    #[test]
    fn native_wire_refuses_duplicate_keys_and_nested_positional_structs() {
        for placement in [
            r#"{"profiles":{"local":{},"local":{}}}"#,
            r#"{"profiles":{"local":[[],true]}}"#,
            r#"{"profiles":{"local":{}},"groups":{"all":[["a"],[]]}}"#,
            r#"{"profiles":{"local":{}},"requires":{"a":[],"a":[]}}"#,
            r#"{"profiles":{"local":{}},"group_routes":{"all":[],"all":[]}}"#,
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
        assert!(
            matches!(prepare(&config(""), Mode::Run), Err(Error::PlacementImpossible(task)) if task == "a")
        );
        assert!(
            matches!(prepare(&config(r#""capabilities":["exact"],"online":false"#), Mode::Run), Err(Error::PlacementOffline(task)) if task == "a")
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
