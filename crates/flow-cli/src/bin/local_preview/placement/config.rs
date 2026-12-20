//! Wire shapes for placement declarations, without policy execution.

use crate::runner::wire::Object;
use flow_core::worker_policy::{GroupScope, GroupSelector, RuntimeRequirement, TaskSelection};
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
pub(in crate::runner) struct Config {
    #[serde(default, deserialize_with = "positive_revision")]
    pub(super) expected_revision: Option<i64>,
    #[serde(default)]
    pub(super) retain_offline: bool,
    #[serde(default, deserialize_with = "object_map")]
    pub(super) groups: BTreeMap<String, Group>,
    #[serde(default, deserialize_with = "unique_map")]
    pub(super) group_routes: BTreeMap<String, BTreeSet<String>>,
    /// Explicit per-task routes. They take precedence over every inherited
    /// group route, which is how overlapping group routes are resolved.
    #[serde(default, deserialize_with = "unique_map")]
    pub(super) task_routes: BTreeMap<String, BTreeSet<String>>,
    /// Require every executable task to have a task or group route.
    #[serde(default)]
    pub(super) strict_routes: bool,
    #[serde(default, deserialize_with = "unique_map")]
    pub(super) requires: BTreeMap<String, BTreeSet<String>>,
    /// Hard runtime pins per task, retained in the task's immutable binding
    /// and compared with each worker's launcher-measured runtime.
    #[serde(default, deserialize_with = "object_map")]
    pub(super) runtime: BTreeMap<String, RuntimeRequirement>,
    #[serde(default, deserialize_with = "unique_map")]
    pub(super) prefer: BTreeMap<String, String>,
    #[serde(deserialize_with = "object_map")]
    pub(super) profiles: BTreeMap<String, Profile>,
    #[serde(default, deserialize_with = "domains")]
    pub(super) domains: Option<BTreeMap<String, Domain>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Domain {
    #[serde(deserialize_with = "selection")]
    pub(super) members: TaskSelection,
    pub(super) owner_slot: String,
}

fn domains<'de, D: Deserializer<'de>>(d: D) -> Result<Option<BTreeMap<String, Domain>>, D::Error> {
    object_map(d).map(Some)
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
pub(super) struct Group {
    #[serde(default)]
    pub(super) tasks: BTreeSet<String>,
    #[serde(default)]
    pub(super) children: BTreeSet<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Profile {
    #[serde(default, deserialize_with = "supported")]
    pub(super) supported: Option<BTreeMap<String, String>>,
    #[serde(default)]
    pub(super) capabilities: BTreeSet<String>,
    /// Derived object facts this slot provides. Omit for every fact the
    /// validated graph requires; an explicit list can only withhold facts.
    #[serde(default, deserialize_with = "present_labels")]
    pub(super) object_access: Option<BTreeSet<String>>,
    #[serde(default = "online")]
    pub(super) online: bool,
    /// Absolute path of the trusted local interpreter (for example a venv's
    /// `bin/python`) this slot's worker launches task code with. Defaults to
    /// the runner's interpreter.
    #[serde(default)]
    pub(super) python: Option<String>,
    #[serde(default, deserialize_with = "allow_selection")]
    pub(super) allow: Option<TaskSelection>,
    #[serde(default, deserialize_with = "selection")]
    pub(super) exclude: TaskSelection,
}

fn present_labels<'de, D: Deserializer<'de>>(d: D) -> Result<Option<BTreeSet<String>>, D::Error> {
    BTreeSet::deserialize(d).map(Some)
}

fn supported<'de, D: Deserializer<'de>>(
    d: D,
) -> Result<Option<BTreeMap<String, String>>, D::Error> {
    unique_map(d).map(Some)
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

impl Config {
    /// Whether the configuration declares owned placement domains.
    pub(in crate::runner) fn has_owned_domains(&self) -> bool {
        self.domains.is_some()
    }
}
