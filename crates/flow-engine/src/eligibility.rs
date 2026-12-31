//! Worker eligibility and owned domains (guards 5 and 6).
//!
//! Three inputs decide who may run a task, all read inside the claim
//! transaction: the task's declarations fixed at submission
//! ([`TaskPlacement`], stored in `invocation.placement`), the worker's
//! current accepted capability document ([`WorkerProfile`], a `capability`
//! row), and the current published [`PolicySpec`] (`route_policy` plus its
//! `task_group` rows). The pairwise rules are `flow_core::worker_policy`'s:
//! group expansion, route inheritance and ambiguity, allow/exclude and
//! required capabilities. This module only assembles their inputs from rows
//! and adds the owned-domain check. Placement is task-based: there is no
//! worker-to-asset ownership here.
//!
//! Without a published policy every task is in shared mode: a worker is
//! eligible when it serves the task's queue, supports its definition and has
//! every required capability (`WP:11`).

use crate::plan::Diagnostic;
use flow_core::worker_policy::{
    GroupError, GroupScope, GroupSelector, HardPolicy, Ineligible, PolicyError, Route, Routes,
    TaskGroup, TaskGroups, TaskRequirements, TaskSelection, WorkerFacts,
};
use flow_model::identity::blob_digest;
use flow_model::native_task::valid_key;
use flow_store_api::{
    DomainRow, InvocationRow, MaintenanceKind, PlacementContext, PolicyHead, PolicyRow,
    TaskGroupRow, WorkerRow,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

/// Most entries of any one list or map in a declaration or policy.
pub const MAX_ENTRIES: usize = 1024;
/// Largest canonical policy document, groups included.
pub const MAX_POLICY_BYTES: usize = 256 * 1024;

fn empty<T>(set: &BTreeSet<T>) -> bool {
    set.is_empty()
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// What a plan declares about one task's execution requirements.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskPlacement {
    /// Capability facts every eligible worker must have (`gpu`, `os:linux`).
    #[serde(default, skip_serializing_if = "empty")]
    pub requires: BTreeSet<String>,
    /// Task groups this task belongs to, in addition to the policy's own
    /// membership. A worker allowing a group runs its members without a
    /// per-worker task list.
    #[serde(default, skip_serializing_if = "empty")]
    pub groups: BTreeSet<String>,
}

impl TaskPlacement {
    pub fn is_empty(&self) -> bool {
        self.requires.is_empty() && self.groups.is_empty()
    }

    /// The stored `invocation.placement` text.
    pub fn text(&self) -> String {
        serde_json::to_string(self).expect("task placement serializes")
    }

    pub fn parse(text: &str) -> Option<Self> {
        serde_json::from_str(text).ok()
    }

    pub fn diagnostics(&self, task: &str) -> Vec<Diagnostic> {
        let mut found = Vec::new();
        if self.requires.len() > MAX_ENTRIES || self.groups.len() > MAX_ENTRIES {
            found.push(diagnostic(
                "LIMIT_EXCEEDED",
                Some(task),
                format!("more than {MAX_ENTRIES} requirements or groups"),
            ));
        }
        if !self
            .requires
            .iter()
            .chain(&self.groups)
            .all(|name| valid_key(name))
        {
            found.push(diagnostic(
                "INVALID_PLACEMENT",
                Some(task),
                "requirements and group names must be valid keys",
            ));
        }
        found
    }
}

/// A task selection in a policy or worker profile. `groups` select every
/// descendant (recursive); `direct_groups` only a group's own tasks.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Selection {
    #[serde(default, skip_serializing_if = "empty")]
    pub tasks: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "empty")]
    pub groups: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "empty")]
    pub direct_groups: BTreeSet<String>,
}

impl Selection {
    pub fn is_empty(&self) -> bool {
        self.tasks.is_empty() && self.groups.is_empty() && self.direct_groups.is_empty()
    }

    fn names(&self) -> impl Iterator<Item = &String> {
        self.tasks
            .iter()
            .chain(&self.groups)
            .chain(&self.direct_groups)
    }

    fn group_names(&self) -> impl Iterator<Item = &String> {
        self.groups.iter().chain(&self.direct_groups)
    }

    fn core(&self) -> TaskSelection {
        let selector = |scope| {
            move |name: &String| GroupSelector {
                name: name.clone(),
                scope,
            }
        };
        TaskSelection {
            tasks: self.tasks.clone(),
            groups: self
                .groups
                .iter()
                .map(selector(GroupScope::Recursive))
                .chain(self.direct_groups.iter().map(selector(GroupScope::Direct)))
                .collect(),
        }
    }
}

/// Named membership: member tasks and child groups.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GroupSpec {
    #[serde(default, skip_serializing_if = "empty")]
    pub tasks: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "empty")]
    pub children: BTreeSet<String>,
}

/// One route. Within a dimension any listed value matches; across
/// dimensions every listed one must match. `pools` and `workers` are hard;
/// `prefer` only ranks the workers they admit.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteSpec {
    /// Worker pools (`rflow worker --pool`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pools: Option<BTreeSet<String>>,
    /// Logical worker ids (`rflow worker --logical-id`): a hard pin.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workers: Option<BTreeSet<String>>,
    /// Soft preference among the eligible workers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefer: Option<PreferSpec>,
}

/// A soft preference (`WORKER-PLACEMENT.md` section 3): a ready task waits
/// up to `fallback_after_ms` on the database clock for a preferred worker.
/// After that any hard-eligible worker may claim it; the fallback never
/// widens the eligible set. A preferred worker matches either list.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreferSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pools: Option<BTreeSet<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workers: Option<BTreeSet<String>>,
    pub fallback_after_ms: u32,
}

/// The longest fallback delay of a preference: one day.
pub const MAX_FALLBACK_MS: u32 = 86_400_000;

/// What a preference means for one hard-eligible worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Preference {
    pub preferred: bool,
    pub fallback_after_ms: u32,
}

impl RouteSpec {
    fn core(&self) -> Route {
        Route {
            slots: self.workers.clone(),
            pools: self.pools.clone(),
            queues: None,
        }
    }
}

/// An owned scheduling domain: its member tasks are admitted only by the
/// domain's current owner incarnation.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DomainSpec {
    pub members: Selection,
}

fn version_one() -> u8 {
    1
}

/// A deployment's routing policy, published as one revision.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicySpec {
    #[serde(default = "version_one")]
    pub version: u8,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub groups: BTreeMap<String, GroupSpec>,
    /// Routes inherited by every member task of a group (recursively). Two
    /// different inherited routes for one task are ambiguous unless the
    /// task has its own route.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub group_routes: BTreeMap<String, RouteSpec>,
    /// Explicit task routes; they take precedence over inherited ones.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub task_routes: BTreeMap<String, RouteSpec>,
    /// Refuse tasks without an explicit task or group route.
    #[serde(default, skip_serializing_if = "is_false")]
    pub strict_routes: bool,
    /// Capability facts required per task, in addition to the plan's.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub requires: BTreeMap<String, BTreeSet<String>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub domains: BTreeMap<String, DomainSpec>,
}

fn diagnostic(code: &'static str, task: Option<&str>, message: impl Into<String>) -> Diagnostic {
    Diagnostic {
        code,
        task: task.map(str::to_owned),
        message: message.into(),
    }
}

impl PolicySpec {
    pub fn parse(document: &[u8]) -> Result<Self, String> {
        serde_json::from_slice(document).map_err(|error| error.to_string())
    }

    /// Canonical JSON of the whole policy.
    pub fn canonical(&self) -> String {
        serde_json::to_string(self).expect("policy serializes")
    }

    pub fn revision(&self) -> String {
        blob_digest(format!("rustflow/route-policy/v1\0{}", self.canonical()).as_bytes())
    }

    /// The `route_policy.document`: everything except the groups.
    pub fn document(&self) -> String {
        Self {
            groups: BTreeMap::new(),
            ..self.clone()
        }
        .canonical()
    }

    /// The stored rows of one publication.
    pub fn rows(&self, generation: i64, now_ms: i64) -> (PolicyRow, Vec<TaskGroupRow>) {
        let list = |set: &BTreeSet<String>| serde_json::to_string(set).expect("names serialize");
        (
            PolicyRow {
                generation,
                revision: self.revision(),
                document: self.document(),
                published_at_ms: now_ms,
            },
            self.groups
                .iter()
                .map(|(name, group)| TaskGroupRow {
                    policy: generation,
                    name: name.clone(),
                    tasks: list(&group.tasks),
                    children: list(&group.children),
                })
                .collect(),
        )
    }

    /// Rebuild a policy from its stored rows.
    pub fn from_head(head: &PolicyHead) -> Option<Self> {
        let mut spec: Self = serde_json::from_str(&head.policy.document).ok()?;
        for row in &head.groups {
            spec.groups.insert(
                row.name.clone(),
                GroupSpec {
                    tasks: serde_json::from_str(&row.tasks).ok()?,
                    children: serde_json::from_str(&row.children).ok()?,
                },
            );
        }
        (spec.revision() == head.policy.revision).then_some(spec)
    }

    /// Every task name the policy itself mentions.
    fn tasks(&self) -> BTreeSet<String> {
        let mut tasks: BTreeSet<String> = self
            .groups
            .values()
            .flat_map(|group| group.tasks.iter().cloned())
            .collect();
        tasks.extend(self.task_routes.keys().cloned());
        tasks.extend(self.requires.keys().cloned());
        for domain in self.domains.values() {
            tasks.extend(domain.members.tasks.iter().cloned());
        }
        tasks
    }

    /// Group names referenced but not defined by the policy: plans may
    /// declare their membership, so they are not an error.
    pub fn undefined_groups(&self) -> BTreeSet<String> {
        let mut named: BTreeSet<String> = self
            .groups
            .values()
            .flat_map(|group| group.children.iter().cloned())
            .collect();
        named.extend(self.group_routes.keys().cloned());
        for domain in self.domains.values() {
            named.extend(domain.members.group_names().cloned());
        }
        named.retain(|name| !self.groups.contains_key(name));
        named
    }

    /// Publication rules. Empty means admissible.
    pub fn validate(&self) -> Vec<Diagnostic> {
        let mut found = Vec::new();
        if self.version != 1 {
            found.push(diagnostic(
                "INVALID_POLICY",
                None,
                "policy version must be 1",
            ));
        }
        if self.canonical().len() > MAX_POLICY_BYTES {
            found.push(diagnostic(
                "LIMIT_EXCEEDED",
                None,
                format!("policy exceeds {MAX_POLICY_BYTES} bytes"),
            ));
            return found;
        }
        let maps = [
            self.groups.len(),
            self.group_routes.len(),
            self.task_routes.len(),
            self.requires.len(),
            self.domains.len(),
        ];
        if maps.iter().any(|len| *len > MAX_ENTRIES) {
            found.push(diagnostic(
                "LIMIT_EXCEEDED",
                None,
                format!("more than {MAX_ENTRIES} entries in one policy section"),
            ));
            return found;
        }
        let mut names: Vec<&String> = Vec::new();
        names.extend(self.groups.keys());
        for group in self.groups.values() {
            names.extend(group.tasks.iter().chain(&group.children));
        }
        names.extend(self.group_routes.keys().chain(self.task_routes.keys()));
        for route in self.group_routes.values().chain(self.task_routes.values()) {
            names.extend(route.pools.iter().flatten());
            names.extend(route.workers.iter().flatten());
            if let Some(prefer) = &route.prefer {
                names.extend(prefer.pools.iter().flatten());
                names.extend(prefer.workers.iter().flatten());
            }
        }
        for (task, facts) in &self.requires {
            names.push(task);
            names.extend(facts);
        }
        for (name, domain) in &self.domains {
            names.push(name);
            names.extend(domain.members.names());
        }
        if !names.iter().all(|name| valid_key(name)) {
            found.push(diagnostic(
                "INVALID_POLICY",
                None,
                "every task, group, pool, worker, capability and domain name must be a valid key",
            ));
        }
        for (name, route) in self.group_routes.iter().chain(&self.task_routes) {
            let empty_dimension = |set: &Option<BTreeSet<String>>| set.as_ref().is_some_and(empty);
            if (route.pools.is_none() && route.workers.is_none() && route.prefer.is_none())
                || empty_dimension(&route.pools)
                || empty_dimension(&route.workers)
            {
                found.push(diagnostic(
                    "INVALID_POLICY",
                    Some(name),
                    "a route names at least one pool or worker in each dimension it lists",
                ));
            }
            if let Some(prefer) = &route.prefer
                && ((prefer.pools.is_none() && prefer.workers.is_none())
                    || empty_dimension(&prefer.pools)
                    || empty_dimension(&prefer.workers)
                    || !(1..=MAX_FALLBACK_MS).contains(&prefer.fallback_after_ms))
            {
                found.push(diagnostic(
                    "INVALID_POLICY",
                    Some(name),
                    format!(
                        "a preference names at least one pool or worker in each dimension \
                         it lists and a fallback_after_ms from 1 to {MAX_FALLBACK_MS}"
                    ),
                ));
            }
        }
        for (name, domain) in &self.domains {
            if domain.members.is_empty() {
                found.push(diagnostic(
                    "INVALID_POLICY",
                    None,
                    format!("domain {name} selects no tasks"),
                ));
            }
        }
        if !found.is_empty() {
            return found;
        }
        let groups = match self.catalog(&BTreeSet::new(), None) {
            Ok(groups) => groups,
            Err(error) => {
                found.push(diagnostic(
                    "AMBIGUOUS_HARD_ROUTE",
                    None,
                    group_error(&error),
                ));
                return found;
            }
        };
        if let Err(error) = HardPolicy::compile(groups, self.routes()) {
            // Strict coverage is checked per task at claim time; a policy
            // that lacks routes for tasks it names is still explained there.
            if !matches!(error, PolicyError::MissingRoute { .. }) {
                found.push(diagnostic(
                    "AMBIGUOUS_HARD_ROUTE",
                    None,
                    policy_error(&error),
                ));
            }
        }
        // Each task resolves to at most one domain.
        let mut owners: BTreeMap<String, &String> = BTreeMap::new();
        let groups = match self.catalog(&BTreeSet::new(), None) {
            Ok(groups) => groups,
            Err(_) => return found,
        };
        for task in self.tasks() {
            if let Err(disagree) = self.preference(&groups, &task) {
                found.push(diagnostic(
                    "AMBIGUOUS_PREFERENCE",
                    Some(&task),
                    format!(
                        "task {task} inherits different preferences from groups {}; give it a \
                         task route",
                        disagree.join(" and ")
                    ),
                ));
            }
        }
        for (name, domain) in &self.domains {
            match groups.expand(&domain.members.core()) {
                Ok(tasks) => {
                    for task in tasks {
                        if let Some(first) = owners.insert(task.clone(), name) {
                            found.push(diagnostic(
                                "DOMAIN_OVERLAP",
                                Some(&task),
                                format!("task {task} is a member of domains {first} and {name}"),
                            ));
                        }
                    }
                }
                Err(error) => found.push(diagnostic(
                    "AMBIGUOUS_HARD_ROUTE",
                    None,
                    group_error(&error),
                )),
            }
        }
        found
    }

    /// The preference of `task`: its task route's, else the one its group
    /// routes agree on. `Err` names the groups that disagree.
    fn preference(
        &self,
        groups: &TaskGroups,
        task: &str,
    ) -> Result<Option<&PreferSpec>, Vec<String>> {
        if let Some(route) = self.task_routes.get(task) {
            return Ok(route.prefer.as_ref());
        }
        let inherited: Vec<(&String, Option<&PreferSpec>)> = self
            .group_routes
            .iter()
            .filter(|(group, _)| {
                groups
                    .expand(
                        &Selection {
                            groups: BTreeSet::from([(*group).clone()]),
                            ..Selection::default()
                        }
                        .core(),
                    )
                    .is_ok_and(|members| members.contains(task))
            })
            .map(|(group, route)| (group, route.prefer.as_ref()))
            .collect();
        match inherited.split_first() {
            None => Ok(None),
            Some(((_, first), rest)) if rest.iter().all(|(_, other)| other == first) => Ok(*first),
            Some(_) => Err(inherited
                .iter()
                .map(|(group, _)| (*group).clone())
                .collect()),
        }
    }

    fn routes(&self) -> Routes {
        Routes {
            by_task: self
                .task_routes
                .iter()
                .map(|(task, route)| (task.clone(), route.core()))
                .collect(),
            by_group: self
                .group_routes
                .iter()
                .map(|(group, route)| {
                    (
                        GroupSelector {
                            name: group.clone(),
                            scope: GroupScope::Recursive,
                        },
                        route.core(),
                    )
                })
                .collect(),
            require_explicit: false,
        }
    }

    /// The group graph for one task: the policy's groups, the task's
    /// plan-declared memberships, and an empty group for every name that is
    /// referenced but defined nowhere. `extra` adds task names (a worker's
    /// allow and exclude lists).
    fn catalog(
        &self,
        extra: &BTreeSet<String>,
        task: Option<(&str, &TaskPlacement)>,
    ) -> Result<TaskGroups, GroupError> {
        let mut tasks = self.tasks();
        tasks.extend(extra.iter().cloned());
        let mut groups: BTreeMap<String, TaskGroup> = self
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
            .collect();
        if let Some((name, placement)) = task {
            tasks.insert(name.to_owned());
            for group in &placement.groups {
                groups
                    .entry(group.clone())
                    .or_default()
                    .tasks
                    .insert(name.to_owned());
            }
        }
        for name in self.undefined_groups() {
            groups.entry(name).or_default();
        }
        TaskGroups::new(tasks, groups)
    }
}

/// What a worker declared and measured about itself, read from its
/// capability document. Every field is optional; a worker that declares
/// nothing runs every task whose requirements it meets.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkerProfile {
    pub queues: BTreeSet<String>,
    pub pools: BTreeSet<String>,
    /// Declared capabilities plus `os:`, `arch:` and `python:` facts
    /// derived from the measurement.
    pub facts: BTreeSet<String>,
    pub allow: Option<Selection>,
    pub exclude: Selection,
    /// Definition digests the worker can import; `None` is every one.
    pub definitions: Option<BTreeSet<String>>,
    /// The kinds of work it may claim: every role unless it declared some.
    pub roles: Roles,
    /// When it stops claiming and drains.
    pub bounds: Bounds,
    /// The destinations it may write; `None` (undeclared) is every one.
    pub destinations: Option<BTreeSet<String>>,
}

/// Role names a capability document may declare, besides
/// `maintenance:KIND` for one maintenance kind.
pub const ROLE_NAMES: &[&str] = &[
    "tasks",
    "automation",
    "retention",
    "history",
    "lineage",
    "catalog",
    "maintenance",
    "all",
];

/// The maintenance role families. `maintenance` is all of them.
const FAMILIES: &[&str] = &["retention", "history", "lineage", "catalog"];

/// The role family that holds a maintenance kind.
pub fn role_family(kind: MaintenanceKind) -> &'static str {
    match kind {
        MaintenanceKind::RetentionRuns
        | MaintenanceKind::RetentionValues
        | MaintenanceKind::RetentionAutomation
        | MaintenanceKind::ArtifactsSweep
        | MaintenanceKind::WorkersReap => "retention",
        MaintenanceKind::HistoryExport | MaintenanceKind::HistoryCompact => "history",
        MaintenanceKind::LineageEmit | MaintenanceKind::LineageImport => "lineage",
        MaintenanceKind::CatalogExport | MaintenanceKind::ContractsGenerate => "catalog",
    }
}

/// One unit of permission a role name grants.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Grant {
    Tasks,
    Automation,
    Family(&'static str),
    Kind(MaintenanceKind),
}

fn grants(name: &str) -> Option<Vec<Grant>> {
    let family = |name: &str| {
        FAMILIES
            .iter()
            .find(|f| **f == name)
            .map(|f| Grant::Family(f))
    };
    Some(match name {
        "tasks" => vec![Grant::Tasks],
        "automation" => vec![Grant::Automation],
        "maintenance" => FAMILIES.iter().map(|f| Grant::Family(f)).collect(),
        "all" => [Grant::Tasks, Grant::Automation]
            .into_iter()
            .chain(FAMILIES.iter().map(|f| Grant::Family(f)))
            .collect(),
        other => match other.strip_prefix("maintenance:") {
            Some(kind) => vec![Grant::Kind(MaintenanceKind::parse(kind)?)],
            None => vec![family(other)?],
        },
    })
}

/// The roles of a worker: which kinds of work it claims. Roles route work;
/// they are not isolation, since any holder of the deployment's credentials
/// can register with any roles.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Roles {
    /// The declared role names; `None` holds every role by default.
    pub declared: Option<BTreeSet<String>>,
}

impl Roles {
    /// Exactly these roles. Each name is checked by [`Roles::parse`].
    pub fn of<I: IntoIterator<Item = S>, S: Into<String>>(names: I) -> Result<Self, String> {
        let names: BTreeSet<String> = names.into_iter().map(Into::into).collect();
        Self::parse(Some(&Value::from(names.into_iter().collect::<Vec<_>>())))
    }

    /// The `roles` field of a capability document: absent or null holds
    /// every role; otherwise a nonempty list of role names.
    pub fn parse(value: Option<&Value>) -> Result<Self, String> {
        let items = match value {
            None | Some(Value::Null) => return Ok(Self::default()),
            Some(Value::Array(items)) => items,
            Some(_) => return Err("roles must be a list of role names".to_owned()),
        };
        if items.is_empty() {
            return Err("roles must name at least one role".to_owned());
        }
        if items.len() > MAX_ENTRIES {
            return Err("too many roles".to_owned());
        }
        let mut declared = BTreeSet::new();
        for item in items {
            let name = item.as_str().filter(|name| grants(name).is_some());
            let Some(name) = name else {
                return Err(format!(
                    "unknown role {item}; roles are {} or maintenance:KIND",
                    ROLE_NAMES.join(", ")
                ));
            };
            declared.insert(name.to_owned());
        }
        Ok(Self {
            declared: Some(declared),
        })
    }

    fn grants(&self) -> BTreeSet<Grant> {
        match &self.declared {
            None => grants("all").expect("a role").into_iter().collect(),
            Some(names) => names
                .iter()
                .flat_map(|name| grants(name).expect("validated"))
                .collect(),
        }
    }

    fn holds(&self, wanted: &Grant) -> bool {
        let held = self.grants();
        held.contains(wanted)
            || matches!(wanted, Grant::Kind(kind) if held.contains(&Grant::Family(role_family(*kind))))
    }

    /// Whether the roles were declared rather than the default.
    pub fn is_declared(&self) -> bool {
        self.declared.is_some()
    }

    /// The worker claims workflow tasks.
    pub fn tasks(&self) -> bool {
        self.holds(&Grant::Tasks)
    }

    /// The worker evaluates due schedules and sensors.
    pub fn automation(&self) -> bool {
        self.holds(&Grant::Automation)
    }

    /// The worker claims maintenance jobs of `kind`.
    pub fn maintenance(&self, kind: MaintenanceKind) -> bool {
        self.holds(&Grant::Kind(kind))
    }

    /// The role names, `["all"]` for the default.
    pub fn names(&self) -> Vec<String> {
        match &self.declared {
            None => vec!["all".to_owned()],
            Some(names) => names.iter().cloned().collect(),
        }
    }

    /// `requested` when it grants nothing these roles do not: a narrowing.
    /// The error names the first role that would widen them.
    pub fn narrow(&self, requested: &Roles) -> Result<Roles, String> {
        let Some(names) = &requested.declared else {
            return Ok(self.clone());
        };
        for name in names {
            let widening = grants(name)
                .expect("validated")
                .iter()
                .any(|grant| !self.holds(grant));
            if widening {
                return Err(format!(
                    "role {name} is not held by the profile (roles: {})",
                    self.names().join(", ")
                ));
            }
        }
        Ok(requested.clone())
    }
}

/// Largest bound value a capability document may declare.
pub const MAX_BOUND: u64 = 1 << 53;

/// When a worker stops claiming and drains. `None` is unbounded.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Bounds {
    /// Stop claiming this long after the worker started.
    pub max_wall_ms: Option<u64>,
    /// Stop claiming after this many claims (tasks and maintenance jobs);
    /// also the most rows one maintenance step examines.
    pub max_items: Option<u64>,
}

impl Bounds {
    /// The `bounds` field of a capability document.
    pub fn parse(value: Option<&Value>) -> Result<Self, String> {
        let object = match value {
            None | Some(Value::Null) => return Ok(Self::default()),
            Some(Value::Object(object)) => object,
            Some(_) => return Err("bounds must be an object".to_owned()),
        };
        let mut bounds = Self::default();
        for (key, value) in object {
            let slot = match key.as_str() {
                "max_wall_ms" => &mut bounds.max_wall_ms,
                "max_items" => &mut bounds.max_items,
                other => return Err(format!("unknown bound {other}")),
            };
            *slot = match value {
                Value::Null => None,
                value => Some(
                    value
                        .as_u64()
                        .filter(|n| (1..=MAX_BOUND).contains(n))
                        .ok_or_else(|| format!("bound {key} must be a positive integer"))?,
                ),
            };
        }
        Ok(bounds)
    }

    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    /// The canonical `bounds` field, or `None` when unbounded.
    pub fn json(&self) -> Option<Value> {
        (!self.is_empty()).then(|| {
            let mut object = serde_json::Map::new();
            if let Some(items) = self.max_items {
                object.insert("max_items".to_owned(), items.into());
            }
            if let Some(wall) = self.max_wall_ms {
                object.insert("max_wall_ms".to_owned(), wall.into());
            }
            Value::Object(object)
        })
    }

    /// `requested` over these bounds: a value given in both may only be
    /// lower; a value given in one is kept. The error names the widening.
    pub fn narrow(&self, requested: &Bounds) -> Result<Bounds, String> {
        let pick = |name: &str, base: Option<u64>, wanted: Option<u64>| match (base, wanted) {
            (Some(base), Some(wanted)) if wanted > base => {
                Err(format!("{name} {wanted} is above the profile's {base}"))
            }
            (base, wanted) => Ok(wanted.or(base)),
        };
        Ok(Bounds {
            max_wall_ms: pick("max_wall_ms", self.max_wall_ms, requested.max_wall_ms)?,
            max_items: pick("max_items", self.max_items, requested.max_items)?,
        })
    }
}

fn strings(value: Option<&Value>) -> Result<BTreeSet<String>, String> {
    match value {
        None | Some(Value::Null) => Ok(BTreeSet::new()),
        Some(Value::Array(items)) => items
            .iter()
            .map(|item| match item.as_str() {
                Some(text) if valid_key(text) => Ok(text.to_owned()),
                _ => Err("names must be valid keys".to_owned()),
            })
            .collect(),
        Some(_) => Err("expected a list of names".to_owned()),
    }
}

fn selection(value: &Value) -> Result<Selection, String> {
    let selection: Selection =
        serde_json::from_value(value.clone()).map_err(|error| error.to_string())?;
    if selection.names().all(|name| valid_key(name)) {
        Ok(selection)
    } else {
        Err("selection names must be valid keys".to_owned())
    }
}

impl WorkerProfile {
    pub fn parse(document: &str) -> Result<Self, String> {
        let value: Value = serde_json::from_str(document).map_err(|error| error.to_string())?;
        let object = value
            .as_object()
            .ok_or_else(|| "capability document is not an object".to_owned())?;
        let mut facts = strings(object.get("capabilities"))?;
        for key in ["os", "arch"] {
            if let Some(text) = object.get(key).and_then(Value::as_str) {
                let fact = format!("{key}:{text}");
                if valid_key(&fact) {
                    facts.insert(fact);
                }
            }
        }
        if let Some(version) = object.get("python").and_then(Value::as_str) {
            let mut parts = version.split('.');
            if let (Some(major), Some(minor)) = (parts.next(), parts.next()) {
                let fact = format!("python:{major}.{minor}");
                if valid_key(&fact) {
                    facts.insert(fact);
                }
            }
        }
        Ok(Self {
            queues: strings(object.get("queues"))?,
            pools: strings(object.get("pools"))?,
            facts,
            allow: match object.get("allow") {
                None | Some(Value::Null) => None,
                Some(value) => Some(selection(value)?),
            },
            exclude: match object.get("exclude") {
                None | Some(Value::Null) => Selection::default(),
                Some(value) => selection(value)?,
            },
            definitions: match object.get("definitions") {
                None | Some(Value::Null) => None,
                Some(Value::Array(items)) => Some(
                    items
                        .iter()
                        .map(|item| {
                            item.as_str()
                                .filter(|text| flow_model::native_task::valid_digest(text))
                                .map(str::to_owned)
                                .ok_or_else(|| "definitions must be digests".to_owned())
                        })
                        .collect::<Result<_, _>>()?,
                ),
                Some(_) => return Err("definitions must be a list".to_owned()),
            },
            roles: Roles::parse(object.get("roles"))?,
            bounds: Bounds::parse(object.get("bounds"))?,
            destinations: match object.get("destinations") {
                None | Some(Value::Null) => None,
                Some(value) => Some(strings(Some(value))?),
            },
        })
    }

    fn extra_tasks(&self) -> BTreeSet<String> {
        self.allow
            .iter()
            .flat_map(|allow| allow.tasks.iter())
            .chain(&self.exclude.tasks)
            .cloned()
            .collect()
    }

    fn extra_groups(&self) -> impl Iterator<Item = &String> {
        self.allow
            .iter()
            .flat_map(Selection::group_names)
            .chain(self.exclude.group_names())
    }
}

/// Why a worker may not run a task. Stable codes in [`Ineligibility::code`].
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Ineligibility {
    /// The worker's roles do not include `tasks`.
    RoleNotHeld,
    /// The worker cannot import this definition revision.
    UnsupportedDefinition,
    /// The worker serves other queues.
    QueueNotServed(String),
    /// The worker allows a task list or groups that do not include the task.
    OutsideAllowList,
    ExplicitlyExcluded,
    /// The task's route names logical workers; this is not one of them.
    WorkerNotRouted,
    /// The task's route names pools; this worker is in none of them.
    PoolNotRouted,
    MissingCapability(String),
    /// The policy cannot route this task: a missing strict route, an
    /// ambiguous inherited route or a group cycle. No worker is eligible.
    Policy(String),
    /// The worker's capability document is unreadable or missing.
    Capability(String),
}

impl Ineligibility {
    pub fn code(&self) -> &'static str {
        match self {
            Self::RoleNotHeld => "role_not_held",
            Self::UnsupportedDefinition => "unsupported_definition",
            Self::QueueNotServed(_) => "queue_not_served",
            Self::OutsideAllowList => "outside_allow_list",
            Self::ExplicitlyExcluded => "explicitly_excluded",
            Self::WorkerNotRouted => "worker_not_routed",
            Self::PoolNotRouted => "pool_not_routed",
            Self::MissingCapability(_) => "missing_capability",
            Self::Policy(_) => "policy",
            Self::Capability(_) => "capability",
        }
    }

    pub fn detail(&self) -> Option<&str> {
        match self {
            Self::QueueNotServed(text)
            | Self::MissingCapability(text)
            | Self::Policy(text)
            | Self::Capability(text) => Some(text),
            _ => None,
        }
    }

    pub fn json(&self) -> Value {
        match self.detail() {
            Some(detail) => json!({"code": self.code(), "detail": detail}),
            None => json!({"code": self.code()}),
        }
    }
}

impl fmt::Display for Ineligibility {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.detail() {
            Some(detail) => write!(f, "{}: {detail}", self.code()),
            None => f.write_str(self.code()),
        }
    }
}

fn group_error(error: &GroupError) -> String {
    match error {
        GroupError::UnknownTask { task, group } => match group {
            Some(group) => format!("group {group} names unknown task {task}"),
            None => format!("unknown task {task}"),
        },
        GroupError::UnknownGroup { name, parent } => match parent {
            Some(parent) => format!("group {parent} names unknown child group {name}"),
            None => format!("unknown group {name}"),
        },
        GroupError::Cycle { group } => format!("task groups form a cycle through {group}"),
    }
}

fn policy_error(error: &PolicyError) -> String {
    match error {
        PolicyError::Selector(error) => group_error(error),
        PolicyError::AmbiguousRoute {
            task,
            first,
            second,
        } => format!(
            "task {task} inherits different routes from groups {} and {}; give it a task route",
            first.name, second.name
        ),
        PolicyError::MissingRoute { task } => {
            format!("strict routes: task {task} has no task or group route")
        }
    }
}

/// The answer of guards 5 and 6 for one worker and task.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Eligibility {
    /// Empty means hard-eligible (guard 5 admits).
    pub reasons: Vec<Ineligibility>,
    /// The owned domain the task belongs to, if any.
    pub domain: Option<String>,
    /// Task groups the task is a member of under this policy, ascending.
    pub groups: Vec<String>,
    /// The task's soft preference, when its route has one.
    pub preference: Option<Preference>,
}

/// Evaluate a task for a worker under the accepted placement rows.
pub fn evaluate(
    invocation: &InvocationRow,
    worker: &WorkerRow,
    placement: &PlacementContext,
) -> Eligibility {
    // A child of an expansion is placed as its template.
    let task = crate::expansion::member_name(invocation.id.task.as_str());
    let declared = match TaskPlacement::parse(&invocation.placement) {
        Some(declared) => declared,
        None => {
            return Eligibility {
                reasons: vec![Ineligibility::Policy(
                    "stored task placement is unreadable".to_owned(),
                )],
                ..Eligibility::default()
            };
        }
    };
    let profile = match placement.capability.as_deref().map(WorkerProfile::parse) {
        Some(Ok(profile)) => profile,
        Some(Err(error)) => {
            return Eligibility {
                reasons: vec![Ineligibility::Capability(error)],
                ..Eligibility::default()
            };
        }
        None => {
            return Eligibility {
                reasons: vec![Ineligibility::Capability(format!(
                    "capability revision {} is not stored",
                    worker.capability_revision
                ))],
                ..Eligibility::default()
            };
        }
    };
    let policy = match &placement.policy {
        None => PolicySpec::default(),
        Some(head) => match PolicySpec::from_head(head) {
            Some(spec) => spec,
            None => {
                return Eligibility {
                    reasons: vec![Ineligibility::Policy(
                        "stored policy does not match its revision".to_owned(),
                    )],
                    ..Eligibility::default()
                };
            }
        },
    };
    let mut verdict = Eligibility::default();
    // A worker without the `tasks` role is never eligible. The rest is
    // still evaluated, so its groups and domain are explained as for others.
    if !profile.roles.tasks() {
        verdict.reasons.push(Ineligibility::RoleNotHeld);
    }
    let fail = |reason: String| Eligibility {
        reasons: vec![Ineligibility::Policy(reason)],
        ..Eligibility::default()
    };

    // Worker profiles may name groups nobody defines yet: they select nothing.
    let mut policy = policy;
    for name in profile.extra_groups() {
        policy.groups.entry(name.clone()).or_default();
    }
    let groups = match policy.catalog(&profile.extra_tasks(), Some((task, &declared))) {
        Ok(groups) => groups,
        Err(error) => return fail(group_error(&error)),
    };
    verdict.groups = policy
        .groups
        .keys()
        .chain(declared.groups.iter())
        .filter(|name| {
            groups
                .expand(
                    &Selection {
                        groups: BTreeSet::from([(*name).clone()]),
                        ..Selection::default()
                    }
                    .core(),
                )
                .is_ok_and(|members| members.contains(task))
        })
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let mut domains = Vec::new();
    for (name, domain) in &policy.domains {
        match groups.expand(&domain.members.core()) {
            Ok(members) if members.contains(task) => domains.push(name.clone()),
            Ok(_) => {}
            Err(error) => return fail(group_error(&error)),
        }
    }
    if domains.len() > 1 {
        return fail(format!(
            "task {task} is a member of domains {}",
            domains.join(", ")
        ));
    }
    verdict.domain = domains.pop();

    let routes = policy.routes();
    // Only this task's coverage matters to this claim; other tasks' strict
    // coverage is their own claim's question.
    let strict_missing = policy.strict_routes
        && !policy.task_routes.contains_key(task)
        && !policy.group_routes.keys().any(|group| {
            groups
                .expand(
                    &Selection {
                        groups: BTreeSet::from([group.clone()]),
                        ..Selection::default()
                    }
                    .core(),
                )
                .is_ok_and(|members| members.contains(task))
        });
    if strict_missing {
        verdict.reasons.push(Ineligibility::Policy(policy_error(
            &PolicyError::MissingRoute {
                task: task.to_owned(),
            },
        )));
        return verdict;
    }
    // An ambiguous preference (refused at publication; plan-declared
    // memberships can still produce one) ranks nobody: it is only soft.
    let prefer = policy.preference(&groups, task).ok().flatten().cloned();
    let hard = match HardPolicy::compile(groups, routes) {
        Ok(hard) => hard,
        // Publication refuses ambiguity among the policy's own groups, so an
        // ambiguity here comes from this task's plan-declared memberships.
        Err(error) => {
            verdict
                .reasons
                .push(Ineligibility::Policy(policy_error(&error)));
            return verdict;
        }
    };
    let facts = WorkerFacts {
        slot: worker.logical_id.clone(),
        pools: profile.pools.clone(),
        queues: profile.queues.clone(),
        supported: BTreeSet::from([flow_core::worker_policy::DefinitionRevision {
            task: task.to_owned(),
            revision: invocation.definition.clone(),
        }]),
        capabilities: profile.facts.clone(),
        allow: profile.allow.as_ref().map(Selection::core),
        exclude: profile.exclude.core(),
    };
    let eligibility = match hard.for_worker(&facts) {
        Ok(eligibility) => eligibility,
        Err(error) => {
            verdict
                .reasons
                .push(Ineligibility::Capability(group_error(&error)));
            return verdict;
        }
    };
    if let Some(prefer) = prefer {
        verdict.preference = Some(Preference {
            preferred: prefer
                .pools
                .as_ref()
                .is_some_and(|pools| !pools.is_disjoint(&profile.pools))
                || prefer
                    .workers
                    .as_ref()
                    .is_some_and(|workers| workers.contains(&worker.logical_id)),
            fallback_after_ms: prefer.fallback_after_ms,
        });
    }
    let mut required = declared.requires.clone();
    if let Some(more) = policy.requires.get(task) {
        required.extend(more.iter().cloned());
    }
    let requirements = TaskRequirements {
        definition: flow_core::worker_policy::DefinitionRevision {
            task: task.to_owned(),
            revision: invocation.definition.clone(),
        },
        capabilities: required,
    };
    if profile
        .definitions
        .as_ref()
        .is_some_and(|known| !known.contains(&invocation.definition))
    {
        verdict.reasons.push(Ineligibility::UnsupportedDefinition);
    }
    if !profile.queues.is_empty() && !profile.queues.contains(&invocation.queue) {
        verdict
            .reasons
            .push(Ineligibility::QueueNotServed(invocation.queue.clone()));
    }
    for reason in eligibility.reasons(&requirements) {
        verdict.reasons.push(match reason {
            Ineligible::OutsideAllowList => Ineligibility::OutsideAllowList,
            Ineligible::ExplicitlyExcluded => Ineligibility::ExplicitlyExcluded,
            Ineligible::SlotMismatch => Ineligibility::WorkerNotRouted,
            Ineligible::PoolMismatch => Ineligibility::PoolNotRouted,
            Ineligible::MissingCapability(fact) => Ineligibility::MissingCapability(fact),
            Ineligible::UnsupportedRevision => Ineligibility::UnsupportedDefinition,
            // Queues are matched above; the task catalog always holds the task.
            Ineligible::QueueMismatch | Ineligible::UnknownTask => continue,
        });
    }
    verdict.reasons.sort();
    verdict.reasons.dedup();
    verdict
}

/// Guard 6: `None` when `worker` may admit the domain's tasks now.
pub fn domain_owner<'a>(
    domain: &str,
    domains: &'a [DomainRow],
    worker: &WorkerRow,
) -> Option<Option<&'a DomainRow>> {
    let row = domains.iter().find(|row| row.name == domain);
    match row {
        Some(row) if row.owner.as_deref() == Some(worker.incarnation.as_str()) => None,
        other => Some(other),
    }
}

/// The canonical `attempt.placement` record of an admission, with the
/// generation settings the attempt runs under (`generate`).
pub fn admission_record(
    worker: &WorkerRow,
    placement: &PlacementContext,
    domain: Option<&DomainRow>,
    generation: &crate::generation::GenerationSettings,
    limits: &[String],
) -> String {
    let mut record = json!({
        "capability": worker.capability_revision,
        "policy": placement.policy.as_ref().map(|head| json!({
            "generation": head.policy.generation,
            "revision": head.policy.revision,
        })),
        "domain": domain.map(|row| json!({"name": row.name, "generation": row.generation})),
        "generate": generation.record(),
    });
    // The named limits the dispatch holds a slot of; absent for none.
    if !limits.is_empty() {
        record["limits"] = json!(limits);
    }
    record.to_string()
}

/// Every task group `invocation`'s task is a member of: the groups its
/// plan declares for it, the policy groups that list it, and every group
/// either is a descendant of. An unreadable placement or policy
/// contributes nothing (guards 5 and 6 refuse it).
pub(crate) fn memberships(
    invocation: &InvocationRow,
    placement: &PlacementContext,
) -> BTreeSet<String> {
    // A child of an expansion is placed as its template.
    let task = crate::expansion::member_name(invocation.id.task.as_str());
    let mut groups: BTreeSet<String> = TaskPlacement::parse(&invocation.placement)
        .map(|declared| declared.groups.into_iter().collect())
        .unwrap_or_default();
    let policy = placement
        .policy
        .as_ref()
        .and_then(PolicySpec::from_head)
        .unwrap_or_default();
    groups.extend(
        policy
            .groups
            .iter()
            .filter(|(_, group)| group.tasks.contains(task))
            .map(|(name, _)| name.clone()),
    );
    loop {
        let parents: Vec<String> = policy
            .groups
            .iter()
            .filter(|(name, group)| {
                !groups.contains(*name) && group.children.iter().any(|c| groups.contains(c))
            })
            .map(|(name, _)| name.clone())
            .collect();
        if parents.is_empty() {
            return groups;
        }
        groups.extend(parents);
    }
}

/// Policy-level members of a domain, for the common-profile check of an
/// assignment. Plan-declared memberships are checked at claim time.
pub fn domain_members(policy: &PolicySpec, domain: &str) -> Option<BTreeSet<String>> {
    let spec = policy.domains.get(domain)?;
    policy
        .catalog(&BTreeSet::new(), None)
        .ok()?
        .expand(&spec.members.core())
        .ok()
}

#[cfg(test)]
mod role_tests {
    use super::*;

    fn roles(names: &[&str]) -> Roles {
        Roles::of(names.iter().copied()).expect("valid roles")
    }

    #[test]
    fn roles_expand_to_tasks_automation_and_maintenance_kinds() {
        let reap = MaintenanceKind::WorkersReap;
        let default = Roles::default();
        assert!(default.tasks() && default.automation() && default.maintenance(reap));
        assert!(!default.is_declared());
        assert_eq!(default.names(), ["all"]);
        let tasks = roles(&["tasks"]);
        assert!(tasks.tasks() && !tasks.automation() && !tasks.maintenance(reap));
        for holds in [
            &["maintenance"][..],
            &["retention"],
            &["maintenance:workers.reap"],
            &["all"],
        ] {
            let held = roles(holds);
            assert!(held.maintenance(reap) && held.is_declared(), "{holds:?}");
        }
        for misses in [&["history"][..], &["lineage", "catalog"], &["automation"]] {
            assert!(!roles(misses).maintenance(reap), "{misses:?}");
            assert!(!roles(misses).tasks(), "{misses:?}");
        }
        for bad in [
            serde_json::json!([]),
            serde_json::json!(["janitor"]),
            serde_json::json!(["maintenance:nothing"]),
            serde_json::json!("tasks"),
            serde_json::json!([1]),
        ] {
            assert!(Roles::parse(Some(&bad)).is_err(), "{bad}");
        }
    }

    #[test]
    fn flags_may_narrow_a_profile_and_never_widen_it() {
        let all = Roles::default();
        assert_eq!(all.narrow(&roles(&["tasks"])).unwrap(), roles(&["tasks"]));
        assert_eq!(all.narrow(&Roles::default()).unwrap(), all);
        let maintenance = roles(&["maintenance"]);
        assert_eq!(
            maintenance.narrow(&roles(&["retention"])).unwrap(),
            roles(&["retention"])
        );
        assert!(
            maintenance
                .narrow(&roles(&["maintenance:workers.reap"]))
                .is_ok()
        );
        assert!(maintenance.narrow(&roles(&["tasks"])).is_err());
        assert!(
            roles(&["retention"])
                .narrow(&roles(&["maintenance"]))
                .is_err()
        );
        assert!(
            roles(&["maintenance:workers.reap"])
                .narrow(&roles(&["retention"]))
                .is_err()
        );
        assert!(roles(&["tasks"]).narrow(&roles(&["all"])).is_err());
        // No requested roles keeps the profile's.
        assert_eq!(maintenance.narrow(&Roles::default()).unwrap(), maintenance);

        let base = Bounds {
            max_wall_ms: Some(60_000),
            max_items: None,
        };
        let lower = Bounds {
            max_wall_ms: Some(1_000),
            max_items: Some(5),
        };
        assert_eq!(base.narrow(&lower).unwrap(), lower);
        assert_eq!(base.narrow(&Bounds::default()).unwrap(), base);
        let longer = Bounds {
            max_wall_ms: Some(120_000),
            max_items: None,
        };
        assert!(base.narrow(&longer).is_err());
        assert_eq!(Bounds::default().narrow(&longer).unwrap(), longer);
    }

    #[test]
    fn bounds_round_trip_through_the_capability_document() {
        let bounds = Bounds {
            max_wall_ms: Some(840_000),
            max_items: Some(5_000),
        };
        let document = serde_json::json!({"roles": ["tasks"], "bounds": bounds.json()});
        let profile = WorkerProfile::parse(&document.to_string()).unwrap();
        assert_eq!(profile.bounds, bounds);
        assert_eq!(profile.roles, roles(&["tasks"]));
        assert_eq!(Bounds::default().json(), None);
        for bad in [
            serde_json::json!({"max_wall_ms": 0}),
            serde_json::json!({"max_wall_ms": -1}),
            serde_json::json!({"max_items": "5"}),
            serde_json::json!({"max_bytes": 5}),
            serde_json::json!([5]),
        ] {
            assert!(Bounds::parse(Some(&bad)).is_err(), "{bad}");
        }
    }
}
