//! Activate one complete placement revision for the stock ordered destinations.
//!
//! The policy covers the two fixed stock tasks (`orders-inbox` and
//! `orders-merge`). Each profile names a logical worker slot; the command
//! registers a fresh worker incarnation for it unless the profile retains an
//! existing one. A placed `ordered-deliver` claims as one of these
//! incarnations, and its reservation validates the current revision inside the
//! claim transaction. Placement never grants repeat authority over a held
//! delivery.

use super::*;
use flow_core::worker_policy::{
    DefinitionRevision, GroupScope, GroupSelector, Route, TaskGroup, TaskSelection, WorkerFacts,
    prebound::{CompatibilityReason, PlacementDenial},
};
use flow_model::native_task::Rejection;
use flow_store_postgres::{LOCAL_ORDERS_INBOX_TASK, LOCAL_ORDERS_MERGE_TASK, PolicySnapshot};
use serde::{
    Deserialize, Deserializer,
    de::{self, MapAccess, Visitor},
};
use std::{collections::BTreeSet, fmt, marker::PhantomData};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    #[serde(default)]
    expected_revision: Option<i64>,
    #[serde(default, deserialize_with = "unique")]
    groups: BTreeMap<String, Group>,
    #[serde(default, deserialize_with = "unique")]
    group_routes: BTreeMap<String, RouteConfig>,
    #[serde(default, deserialize_with = "unique")]
    task_routes: BTreeMap<String, RouteConfig>,
    #[serde(deserialize_with = "unique")]
    profiles: BTreeMap<String, Profile>,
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
struct RouteConfig {
    slots: Option<BTreeSet<String>>,
    pools: Option<BTreeSet<String>>,
    queues: Option<BTreeSet<String>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    /// Retain this registered incarnation of the slot instead of a fresh one.
    worker_incarnation: Option<String>,
    #[serde(default)]
    pools: BTreeSet<String>,
    #[serde(default)]
    queues: BTreeSet<String>,
    #[serde(default)]
    capabilities: BTreeSet<String>,
    /// Omit to allow every task; an empty selection allows none.
    allow: Option<Selection>,
    #[serde(default)]
    exclude: Selection,
}

/// Task names and group names; a group selects its members recursively.
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    #[serde(default)]
    tasks: BTreeSet<String>,
    #[serde(default)]
    groups: BTreeSet<String>,
}

fn unique<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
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

fn recursive(name: &str) -> GroupSelector {
    GroupSelector {
        name: name.to_owned(),
        scope: GroupScope::Recursive,
    }
}

impl Selection {
    fn compile(&self) -> TaskSelection {
        TaskSelection {
            tasks: self.tasks.clone(),
            groups: self.groups.iter().map(|name| recursive(name)).collect(),
        }
    }
}

impl From<&RouteConfig> for Route {
    fn from(route: &RouteConfig) -> Self {
        Route {
            slots: route.slots.clone(),
            pools: route.pools.clone(),
            queues: route.queues.clone(),
        }
    }
}

impl Config {
    /// Build the complete snapshot, keyed by `incarnation(slot)`.
    fn snapshot(&self, incarnation: impl Fn(&str) -> String) -> PolicySnapshot {
        // Every slot shares the verified stock adapters, so each supports all
        // three exact stock definitions; capabilities stay authored facts.
        let supported = BTreeSet::from([
            DefinitionRevision {
                task: LOCAL_ORDERS_INBOX_TASK.into(),
                revision: target_definition(None),
            },
            DefinitionRevision {
                task: LOCAL_ORDERS_INBOX_TASK.into(),
                revision: target_definition(Some(orders::Target::Audit)),
            },
            DefinitionRevision {
                task: LOCAL_ORDERS_MERGE_TASK.into(),
                revision: target_definition(Some(orders::Target::Merge)),
            },
        ]);
        PolicySnapshot {
            registration_runtimes: Default::default(),
            tasks: [LOCAL_ORDERS_INBOX_TASK, LOCAL_ORDERS_MERGE_TASK]
                .map(str::to_owned)
                .into(),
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
            task_routes: self
                .task_routes
                .iter()
                .map(|(task, route)| (task.clone(), route.into()))
                .collect(),
            group_routes: self
                .group_routes
                .iter()
                .map(|(group, route)| (recursive(group), route.into()))
                .collect(),
            require_explicit_routes: false,
            workers: self
                .profiles
                .iter()
                .map(|(slot, profile)| {
                    (
                        incarnation(slot),
                        WorkerFacts {
                            slot: slot.clone(),
                            pools: profile.pools.clone(),
                            queues: profile.queues.clone(),
                            supported: supported.clone(),
                            capabilities: profile.capabilities.clone(),
                            allow: profile.allow.as_ref().map(Selection::compile),
                            exclude: profile.exclude.compile(),
                        },
                    )
                })
                .collect(),
            offline_profiles: BTreeMap::new(),
        }
    }
}

pub(super) fn activate(
    issued: &Issued,
    path: &Path,
    endpoint: &SocketEndpoint,
    uid: u32,
) -> Result<u8> {
    let config: Config = read_private_json(path, uid)?;
    let retained: BTreeSet<_> = config
        .profiles
        .values()
        .filter_map(|profile| profile.worker_incarnation.as_ref())
        .collect();
    if config
        .expected_revision
        .is_some_and(|revision| revision <= 0)
        || config.profiles.is_empty()
        || retained.len()
            != config
                .profiles
                .values()
                .filter(|profile| profile.worker_incarnation.is_some())
                .count()
    {
        return Err(Error::PlacementConfig);
    }
    // Validate the complete policy before registering any worker.
    let preview = config.snapshot(|slot| format!("slot:{slot}"));
    preview
        .encode_for_activation()
        .map_err(|_| Error::PlacementConfig)?;
    preview.compile().map_err(|_| Error::PlacementConfig)?;

    let deployment = &issued.plan.deployment;
    let mut writer = PostgresTasks::attach(endpoint.connect(false)?, deployment.clone())?;
    let mut workers = BTreeMap::new();
    for (slot, profile) in &config.profiles {
        let incarnation = match &profile.worker_incarnation {
            Some(incarnation) => incarnation.clone(),
            None => writer.register_worker(slot)?,
        };
        workers.insert(slot.clone(), incarnation);
    }
    let snapshot = config.snapshot(|slot| workers[slot].clone());
    let revision = writer
        .activate_placement(config.expected_revision, &snapshot)
        .map_err(|error| match error {
            flow_store_postgres::Error::Rejected(Rejection::Conflict) => Error::PlacementConflict,
            flow_store_postgres::Error::Rejected(Rejection::Stale) => {
                Error::PlacementRegistrationStale
            }
            flow_store_postgres::Error::Rejected(Rejection::Invalid) => Error::PlacementConfig,
            other => other.into(),
        })?;
    write_response(&json!({
        "version": 1, "status": "activated", "placement_revision": revision, "workers": workers,
    }))?;
    Ok(0)
}

/// Every hard reason, in the same codes as `inspect-placement`.
pub(super) fn denial_json(denial: PlacementDenial) -> Value {
    match denial {
        PlacementDenial::UnboundInvocation => json!({"code": "unbound_invocation"}),
        PlacementDenial::WorkerNotAccepted => json!({"code": "worker_not_accepted"}),
        PlacementDenial::Incompatible(reasons) => json!({
            "code": "incompatible",
            "reasons": reasons.into_iter().map(CompatibilityReason::from).collect::<Vec<_>>(),
        }),
    }
}
