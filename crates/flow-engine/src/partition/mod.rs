//! Partitions on the engine: the plan's partition facet
//! ([`PlanPartitions`]), domain documents and their registration, a run's
//! pins and each task's port slices. The arithmetic (keys, windows,
//! selections, mappings, the cycle check) is `flow_core::slices`.
//!
//! Submission (`Engine::submit`, first page, before anything is written):
//!
//! 1. reads `context.partitions` ([`selections`]);
//! 2. reads each domain the plan names and each asset binding, without a
//!    lock; a direct submission registers what is absent (owner `direct`),
//!    a project flow's must already be registered;
//! 3. pins every domain the plan uses at its current revision (a linked
//!    run copies its parent's revisions); a selection of every dimension
//!    domain of a multi domain the plan outputs, and none of the multi
//!    domain itself, selects their product at those pins as keys
//!    ([`compose`], refused over the selection limit); it writes one
//!    `run_partition` row per domain;
//! 4. computes each task's port slices ([`ports::task_slices`]), refuses
//!    the plan on any diagnostic, and writes each invocation's partition
//!    document (`invocation.assets`) and one asset write scope per
//!    required output slice (`invocation.writes`).
//!
//! Completion ([`completion`]) recomputes the same slices from the pins,
//! writes one record per reported slice (a value or an accepted empty
//! slice), and makes the new keys of a reported port on a dynamic domain
//! members.

pub mod admit;
pub mod completion;
pub mod document;
pub mod pins;
pub mod ports;
pub mod selection;
pub mod status;

pub use document::{AssetPartitionSpec, Dimension, DomainSpec, ExtentSpec, valid_domain_name};
pub use pins::{Pins, StoreMembership};
pub use ports::{
    InputPort, Missing, OutputPort, PortSlices, TaskPartitions, TaskPorts, TaskSlices,
    merge_scopes, task_slices,
};
pub use selection::{AssetSelection, Resolved, RunSelection, run_selection};

use crate::plan::{Diagnostic, PlanSpec};
use flow_core::slices::{self, AssetEdge, Code, Mapping, Selection, Selections};
use flow_store_api::partitions::{
    AssetPartitionRow, DomainRevisionRow, DomainState, PartitionDomainRow, PartitionMemberRow,
    PartitionMutation, RunPartitionRow,
};
use flow_store_api::{Mutation, StoreError, Tx};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// The owner a direct submission or registration records.
pub const DIRECT: &str = "direct";

/// The run context field that names a run's selection.
pub const CONTEXT_FIELD: &str = "partitions";

/// The run context field that pins a fresh run's domains at earlier
/// revisions, `{DOMAIN: REVISION}`: a backfill member's run reads the
/// membership its campaign pinned at creation, so a key retired or
/// reintroduced since does not change it.
pub const REVISIONS_FIELD: &str = "partition_revisions";

/// A plan whose partition facet is malformed: a port of an unknown task, a
/// binding to an undeclared domain, an output port on an asset the task
/// does not materialize, and the like.
pub const INVALID_PARTITIONS: &str = "INVALID_PARTITIONS";

/// `PlanSpec.partitions`: the domains the plan names (by key-space
/// definition), the binding of every partitioned asset its ports touch, and
/// the ports that declare more than code expresses. Absent when empty, so
/// an unpartitioned plan keeps its revision.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlanPartitions {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub domains: BTreeMap<String, DomainSpec>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub assets: BTreeMap<String, AssetPartitionSpec>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub ports: BTreeMap<String, TaskPorts>,
}

impl PlanPartitions {
    pub fn is_empty(&self) -> bool {
        self.domains.is_empty() && self.assets.is_empty() && self.ports.is_empty()
    }
}

fn found(code: &'static str, task: Option<&str>, message: impl Into<String>) -> Diagnostic {
    Diagnostic {
        code,
        task: task.map(str::to_owned),
        message: message.into(),
    }
}

/// A library diagnostic as a plan diagnostic.
pub fn diagnostic(task: Option<&str>, diagnostic: slices::Diagnostic) -> Diagnostic {
    found(diagnostic.code.as_str(), task, diagnostic.message)
}

/// The output asset keys a task materializes.
pub(crate) fn outputs<'a>(plan: &'a PlanSpec, task: &str) -> Vec<&'a str> {
    plan.assets
        .get(task)
        .map(|assets| assets.outputs.keys().map(String::as_str).collect())
        .unwrap_or_default()
}

/// The pure checks of the facet: everything that needs neither the store
/// nor an offset table. Mappings, keys and extents are checked against the
/// pinned domains at submission.
pub fn validate(plan: &PlanSpec) -> Vec<Diagnostic> {
    let facet = &plan.partitions;
    let mut out = Vec::new();
    for (name, spec) in &facet.domains {
        if !valid_domain_name(name) {
            out.push(found(
                Code::DomainInvalid.as_str(),
                None,
                format!("{name:?} is not a valid domain name"),
            ));
        }
        if let Err(why) = spec.check() {
            out.push(found(
                why.code.as_str(),
                None,
                format!("{name}: {}", why.message),
            ));
        }
        if let DomainSpec::Multi { dimensions } = spec {
            for dimension in dimensions {
                match facet.domains.get(&dimension.domain) {
                    None => out.push(found(
                        Code::DomainUnknown.as_str(),
                        None,
                        format!(
                            "dimension {} of {name} names {}, which the plan does not declare",
                            dimension.name, dimension.domain
                        ),
                    )),
                    Some(DomainSpec::Multi { .. }) => out.push(found(
                        Code::DomainInvalid.as_str(),
                        None,
                        format!("dimension {} of {name} is itself multi", dimension.name),
                    )),
                    Some(_) => (),
                }
            }
        }
    }
    for (asset, binding) in &facet.assets {
        if !crate::structure::valid_asset_key(asset) {
            out.push(found(
                INVALID_PARTITIONS,
                None,
                format!("{asset:?} is not a valid asset key"),
            ));
        }
        let Some(spec) = facet.domains.get(&binding.domain) else {
            out.push(found(
                Code::DomainUnknown.as_str(),
                None,
                format!(
                    "asset {asset} is bound to {}, which the plan does not declare",
                    binding.domain
                ),
            ));
            continue;
        };
        let timed = match spec {
            DomainSpec::Time(_) => true,
            DomainSpec::Multi { dimensions } => dimensions.iter().any(|dimension| {
                matches!(
                    facet.domains.get(&dimension.domain),
                    Some(DomainSpec::Time(_))
                )
            }),
            _ => false,
        };
        let extent = &binding.extent;
        if !timed && (extent.start.is_some() || extent.end.is_some() || extent.include_open) {
            out.push(found(
                INVALID_PARTITIONS,
                None,
                format!(
                    "asset {asset}: start, end and include_open are for time domains; {} is {}",
                    binding.domain,
                    spec.describe()
                ),
            ));
        }
        if extent
            .exclude
            .iter()
            .any(|key| !slices::key::valid_slice(key))
            || extent.exclude.windows(2).any(|pair| pair[0] >= pair[1])
        {
            out.push(found(
                INVALID_PARTITIONS,
                None,
                format!("asset {asset}: exclude lists valid keys, unique and ascending"),
            ));
        }
    }
    let tasks: BTreeMap<&str, &crate::plan::TaskSpec> =
        plan.tasks.iter().map(|t| (t.task.as_str(), t)).collect();
    for (task, ports) in &facet.ports {
        let name = Some(task.as_str());
        let Some(spec) = tasks.get(task.as_str()) else {
            out.push(found(
                INVALID_PARTITIONS,
                name,
                "ports name a task that is not in this plan",
            ));
            continue;
        };
        if ports.is_empty() {
            out.push(found(INVALID_PARTITIONS, name, "an empty port declaration"));
        }
        let produced = outputs(plan, task);
        if ports
            .inputs
            .windows(2)
            .any(|pair| pair[0].parameter >= pair[1].parameter)
        {
            out.push(found(
                INVALID_PARTITIONS,
                name,
                "input ports are unique and ascending by parameter",
            ));
        }
        for input in &ports.inputs {
            if !flow_model::native_task::valid_key(&input.parameter)
                || !crate::structure::valid_asset_key(&input.asset)
            {
                out.push(found(
                    INVALID_PARTITIONS,
                    name,
                    format!(
                        "input {:?} of asset {:?} is not a valid parameter and asset key",
                        input.parameter, input.asset
                    ),
                ));
            }
            if spec
                .after
                .iter()
                .any(|edge| edge.parameter.as_deref() == Some(input.parameter.as_str()))
            {
                out.push(found(
                    INVALID_PARTITIONS,
                    name,
                    format!(
                        "parameter {} receives both a data edge and an asset input",
                        input.parameter
                    ),
                ));
            }
            if let Some(from) = &input.from
                && (!produced.contains(&from.as_str()) || !facet.assets.contains_key(from))
            {
                out.push(found(
                    INVALID_PARTITIONS,
                    name,
                    format!(
                        "input {} maps from {from}, which is not a partitioned output of the task",
                        input.parameter
                    ),
                ));
            }
        }
        out.extend(crate::consumers::validate(spec, ports, &produced));
        for asset in ports.outputs.keys() {
            if !produced.contains(&asset.as_str()) || !facet.assets.contains_key(asset) {
                out.push(found(
                    INVALID_PARTITIONS,
                    name,
                    format!("output port {asset} is not a partitioned asset the task materializes"),
                ));
            }
        }
    }
    out.extend(keyed_slots(plan));
    out
}

/// The keyed-slot rules: only a slot holding a partitioned asset is keyed
/// (submission derives it, so a plan need not say so), and a data edge
/// never binds one, because its value is one instance per slice: a
/// consumer reads the asset through an input port.
fn keyed_slots(plan: &PlanSpec) -> Vec<Diagnostic> {
    let mut out = Vec::new();
    let mut keyed: BTreeMap<&str, BTreeSet<String>> = BTreeMap::new();
    for task in &plan.tasks {
        let stored = plan.stored_slots(task);
        for (declared, stored) in task.outputs.iter().zip(&stored) {
            let bound = plan
                .assets
                .get(&task.task)
                .and_then(|assets| assets.asset_of(&declared.slot))
                .is_some_and(|asset| plan.partitions.assets.contains_key(asset));
            if declared.keyed && !bound {
                out.push(found(
                    INVALID_PARTITIONS,
                    Some(&task.task),
                    format!(
                        "slot {} is keyed but holds no partitioned asset",
                        declared.slot
                    ),
                ));
            }
            if stored.keyed {
                keyed
                    .entry(task.task.as_str())
                    .or_default()
                    .insert(stored.slot.clone());
            }
        }
    }
    for task in &plan.tasks {
        for edge in &task.after {
            if let Some(slot) = &edge.slot
                && keyed
                    .get(edge.predecessor.as_str())
                    .is_some_and(|slots| slots.contains(slot))
            {
                out.push(found(
                    INVALID_PARTITIONS,
                    Some(&task.task),
                    format!(
                        "a data edge binds slot {slot} of {}, which holds a partitioned asset; \
                         read the asset through an input port",
                        edge.predecessor
                    ),
                ));
            }
        }
    }
    out
}

/// A run's selection: `context.partitions`, or none.
pub fn selections(context: Option<&str>) -> Result<Selections, Diagnostic> {
    let Some(context) = context else {
        return Ok(Selections::new());
    };
    let Ok(value) = serde_json::from_str::<serde_json::Value>(context) else {
        return Ok(Selections::new());
    };
    match value.get(CONTEXT_FIELD) {
        None => Ok(Selections::new()),
        Some(selection) => Selections::parse(selection).map_err(|error| match error {
            slices::Error::Diagnostic(why) => diagnostic(None, why),
            slices::Error::Membership(why) => found(Code::SelectionInvalid.as_str(), None, why),
        }),
    }
}

/// A run's pinned domain revisions: `context.partition_revisions`, or
/// none.
pub fn context_revisions(context: Option<&str>) -> Result<BTreeMap<String, i64>, Diagnostic> {
    let Some(value) = context.and_then(|text| serde_json::from_str::<serde_json::Value>(text).ok())
    else {
        return Ok(BTreeMap::new());
    };
    let Some(pinned) = value.get(REVISIONS_FIELD) else {
        return Ok(BTreeMap::new());
    };
    let refused = || {
        found(
            Code::SelectionInvalid.as_str(),
            None,
            "partition_revisions is an object of domain revisions (each at least 1)",
        )
    };
    let object = pinned.as_object().ok_or_else(refused)?;
    let mut out = BTreeMap::new();
    for (domain, revision) in object {
        let revision = revision.as_i64().filter(|n| *n >= 1).ok_or_else(refused)?;
        if !valid_domain_name(domain) {
            return Err(refused());
        }
        out.insert(domain.clone(), revision);
    }
    Ok(out)
}

/// The domains a plan uses: those it declares (multi dimensions are
/// declared too).
fn used(plan: &PlanSpec) -> BTreeSet<&str> {
    plan.partitions.domains.keys().map(String::as_str).collect()
}

/// Whether a task touches partitions: it materializes a bound asset or
/// declares ports.
fn involved(plan: &PlanSpec, task: &str) -> bool {
    plan.partitions.ports.contains_key(task)
        || outputs(plan, task)
            .iter()
            .any(|asset| plan.partitions.assets.contains_key(*asset))
}

/// What submission read before its first page, without a lock: each
/// domain the plan uses, each binding, and a linked run's parent pins.
#[derive(Debug, Clone, Default)]
pub struct Snapshot {
    domains: BTreeMap<String, Option<PartitionDomainRow>>,
    bindings: BTreeMap<String, Option<AssetPartitionRow>>,
    parent: BTreeMap<String, i64>,
    /// A linked run's parent's selection.
    pub parent_selections: Selections,
}

impl Snapshot {
    /// Pin a fresh run's domains at `revisions` (its context's
    /// [`REVISIONS_FIELD`]); a linked run keeps its parent's. A revision
    /// above the domain's current one is refused at [`pin`].
    pub fn pin_revisions(&mut self, revisions: &BTreeMap<String, i64>) {
        for (domain, revision) in revisions {
            self.parent.entry(domain.clone()).or_insert(*revision);
        }
    }

    pub fn read<T: Tx + ?Sized>(
        tx: &mut T,
        plan: &PlanSpec,
        parent: Option<&str>,
    ) -> Result<Self, StoreError> {
        let mut snapshot = Self::default();
        for domain in used(plan) {
            let row = tx.load_partition_domain(domain)?;
            snapshot.domains.insert(domain.to_owned(), row);
        }
        for asset in plan.partitions.assets.keys() {
            let row = tx.load_asset_partition(asset)?;
            snapshot.bindings.insert(asset.clone(), row);
        }
        if let Some(parent) = parent {
            let mut selected = serde_json::Map::new();
            for row in tx.load_run_partitions(parent)? {
                let selection: serde_json::Value =
                    serde_json::from_str(&row.selection).map_err(|_| {
                        StoreError::Corrupt(format!(
                            "run {parent}: selection of {} does not parse",
                            row.domain
                        ))
                    })?;
                if !selection.is_null() {
                    selected.insert(row.domain.clone(), selection);
                }
                snapshot.parent.insert(row.domain, row.revision);
            }
            snapshot.parent_selections = Selections::parse(&serde_json::Value::Object(selected))
                .map_err(|why| StoreError::Corrupt(format!("run {parent}: selection: {why}")))?;
        }
        Ok(snapshot)
    }
}

/// A refusal or a store failure while pinning.
#[derive(Debug)]
pub enum PinError {
    Invalid(Vec<Diagnostic>),
    Store(StoreError),
}

impl From<StoreError> for PinError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

/// The first page's pins of a run of `plan` with `selections`: the
/// registration writes a direct submission (`direct`) needs, and the
/// `run_partition` rows of `run`.
pub struct Pinned {
    pub pins: Pins,
    pub mutations: Vec<Mutation>,
}

/// Pin a new run. `direct` registers absent domains and bindings with
/// owner [`DIRECT`]; otherwise they must be registered. Refuses on any
/// diagnostic, before anything is written.
#[allow(clippy::too_many_arguments)]
pub fn pin<T: Tx + ?Sized>(
    tx: &mut T,
    plan: &PlanSpec,
    snapshot: &Snapshot,
    selections: &Selections,
    run: &str,
    direct: bool,
    now_ms: i64,
    limit: usize,
) -> Result<Pinned, PinError> {
    let facet = &plan.partitions;
    let mut refused = Vec::new();
    let mut mutations = Vec::new();
    let mut revisions = BTreeMap::new();
    let mut documents = BTreeMap::new();
    for (name, spec) in &facet.domains {
        let registered = snapshot.domains.get(name).cloned().flatten();
        match registered {
            Some(row) if row.state == DomainState::Retired => refused.push(found(
                Code::DomainUnknown.as_str(),
                None,
                format!("partition domain {name} is retired"),
            )),
            Some(row)
                if snapshot
                    .parent
                    .get(name)
                    .is_some_and(|pinned| *pinned > row.revision) =>
            {
                refused.push(found(
                    Code::SelectionInvalid.as_str(),
                    None,
                    format!(
                        "the run pins partition domain {name} at revision {}, after its current \
                         revision {}",
                        snapshot.parent[name], row.revision
                    ),
                ))
            }
            Some(row) => {
                let revision = snapshot.parent.get(name).copied().unwrap_or(row.revision);
                let Some(stored) = tx.load_partition_domain_revision(name, revision)? else {
                    return Err(StoreError::Corrupt(format!(
                        "partition domain {name} has no definition at revision {revision}"
                    ))
                    .into());
                };
                let definition = DomainSpec::of_document(&stored.document).ok_or_else(|| {
                    StoreError::Corrupt(format!("partition domain {name} does not parse"))
                })?;
                if definition != *spec {
                    refused.push(found(
                        Code::DomainConflict.as_str(),
                        None,
                        format!(
                            "partition domain {name} is registered as {} by {}; this plan names {}",
                            definition.describe(),
                            row.managed_by,
                            spec.describe()
                        ),
                    ));
                    continue;
                }
                revisions.insert(name.clone(), revision);
                documents.insert(name.clone(), stored.document);
            }
            None if direct => match spec.document() {
                Some(document) => {
                    mutations.extend(register(name, spec, &document, now_ms));
                    revisions.insert(name.clone(), 1);
                    documents.insert(name.clone(), document);
                }
                None => refused.push(found(
                    Code::DomainUnknown.as_str(),
                    None,
                    format!(
                        "time domain {name} is not registered: it needs its pinned calendar, \
                         so run it as a project flow (`rflow project apply` registers it)"
                    ),
                )),
            },
            None => refused.push(found(
                Code::DomainUnknown.as_str(),
                None,
                format!("partition domain {name} is not registered; apply the project"),
            )),
        }
    }
    for (asset, binding) in &facet.assets {
        match snapshot.bindings.get(asset).cloned().flatten() {
            Some(row) if row.domain != binding.domain || row.document != binding.extent.text() => {
                refused.push(found(
                    Code::AssetPartitionConflict.as_str(),
                    None,
                    format!(
                        "asset {asset} is bound to domain {} with extent {} by {}; this plan binds it to domain {} with extent {}",
                        row.domain,
                        row.document,
                        row.managed_by,
                        binding.domain,
                        binding.extent.text()
                    ),
                ));
            }
            Some(_) => (),
            None if direct => {
                mutations.push(Mutation::Partitions(PartitionMutation::PutAssetPartition {
                    expect_generation: None,
                    row: AssetPartitionRow {
                        asset: asset.clone(),
                        domain: binding.domain.clone(),
                        digest: binding.digest(),
                        document: binding.extent.text(),
                        managed_by: DIRECT.to_owned(),
                        changed_generation: 0,
                    },
                }))
            }
            None => refused.push(found(
                Code::AssetPartitionConflict.as_str(),
                None,
                format!("asset {asset} has no registered partition binding; apply the project"),
            )),
        }
    }
    if !refused.is_empty() {
        return Err(PinError::Invalid(refused));
    }
    for (domain, _) in selections.iter() {
        if !facet.domains.contains_key(domain) {
            refused.push(found(
                Code::SelectionInvalid.as_str(),
                None,
                format!("the run selects {domain}, which the plan does not use"),
            ));
        }
    }
    if !refused.is_empty() {
        return Err(PinError::Invalid(refused));
    }
    let mut pins = Pins::new(revisions, documents, selections.clone(), now_ms)
        .map_err(|why| PinError::Invalid(vec![diagnostic(None, why)]))?;
    if let Err(error) = selections.validate(&pins.domains) {
        return Err(library(None, error));
    }
    let composed = {
        let membership = StoreMembership::new(&mut *tx, &pins.revisions);
        let pinned = slices::Pinned {
            cut_s: pins.cut_s,
            membership: &membership,
            selections: &pins.selections,
        };
        let composed = compose(plan, &pins.domains, &pins.selections, &pinned, limit);
        if let Some(error) = membership.finish() {
            return Err(error.into());
        }
        composed.map_err(|error| library(None, error))?
    };
    if let Err(error) = composed.validate(&pins.domains) {
        return Err(library(None, error));
    }
    pins.selections = composed;
    // A key of a dynamic domain must be a member at the run's pin; a domain
    // a direct run registered, or one pinned with its parent's revision (a
    // linked run, a backfill member), is not checked.
    let checked: BTreeSet<&str> = snapshot
        .domains
        .iter()
        .filter(|(name, row)| {
            row.as_ref().is_some_and(|row| row.managed_by != DIRECT)
                && !snapshot.parent.contains_key(name.as_str())
        })
        .map(|(name, _)| name.as_str())
        .collect();
    let refused = {
        let membership = StoreMembership::new(&mut *tx, &pins.revisions);
        let refused = non_members(&pins, &checked, &membership);
        if let Some(error) = membership.finish() {
            return Err(error.into());
        }
        refused.map_err(|error| library(None, error))?
    };
    if let Some((domain, key)) = refused {
        let revision = pins.revisions.get(&domain).copied().unwrap_or(0);
        let why = match tx.load_partition_member(&domain, &key)? {
            Some(_) => {
                format!("it is retired (`rflow partitions add {domain} {key}` reintroduces it)")
            }
            None => format!(
                "it was never added (`rflow partitions add {domain} {key}`, or a sensor or \
                 task that reports it, adds it)"
            ),
        };
        return Err(PinError::Invalid(vec![found(
            Code::KeyInvalid.as_str(),
            None,
            format!(
                "{key:?} is not a member of dynamic partition domain {domain} at revision \
                 {revision}: {why}"
            ),
        )]));
    }
    let counts = {
        let membership = StoreMembership::new(&mut *tx, &pins.revisions);
        let counted = count(&pins, &membership, limit);
        if let Some(error) = membership.finish() {
            return Err(error.into());
        }
        counted.map_err(|error| library(None, error))?
    };
    for (domain, revision) in &pins.revisions {
        let (selection, count) = match pins.selections.get(domain) {
            Some(selection) => (
                selection.to_json().to_string(),
                counts.get(domain).copied().unwrap_or(0),
            ),
            None => ("null".to_owned(), 0),
        };
        mutations.push(Mutation::Partitions(PartitionMutation::InsertRunPartition(
            RunPartitionRow {
                run: run.to_owned(),
                domain: domain.clone(),
                revision: *revision,
                selection,
                count: i64::try_from(count).unwrap_or(i64::MAX),
            },
        )));
    }
    Ok(Pinned { pins, mutations })
}

/// The multi domains a run selects through their dimensions: `selections`
/// with, for each multi domain of `plan` that binds an output the run
/// must select (one not `reported`), is not itself selected, and whose
/// every dimension domain is, the keys of the product of those dimension
/// selections. Naming each dimension is the explicit broadening a product
/// needs; naming only some leaves the multi domain unselected, as before.
/// More than `limit` keys is [`Code::SelectionTooLarge`], an empty product
/// [`Code::SelectionRequired`]. Single domains pass unchanged.
pub(crate) fn compose(
    plan: &PlanSpec,
    domains: &slices::Domains,
    selections: &Selections,
    pinned: &slices::Pinned<'_>,
    limit: usize,
) -> Result<Selections, slices::Error> {
    let mut out = selections.clone();
    for (name, spec) in &plan.partitions.domains {
        let DomainSpec::Multi { dimensions } = spec else {
            continue;
        };
        if crate::automation::slices::outputs(plan, name).is_empty() {
            continue;
        }
        let dimensions: Vec<&str> = dimensions.iter().map(|d| d.domain.as_str()).collect();
        if let Some(selection) = compose_one(domains, name, &dimensions, selections, pinned, limit)?
        {
            out = out.with(name, selection);
        }
    }
    Ok(out)
}

/// The keys multi domain `name` (of dimension domains `dimensions`)
/// selects through `selections`: `None` when it is selected itself or a
/// dimension is not; else the product of the dimension selections, in
/// byte order.
pub(crate) fn compose_one(
    domains: &slices::Domains,
    name: &str,
    dimensions: &[&str],
    selections: &Selections,
    pinned: &slices::Pinned<'_>,
    limit: usize,
) -> Result<Option<Selection>, slices::Error> {
    if selections.get(name).is_some() {
        return Ok(None);
    }
    let chosen: Option<Vec<(&str, &Selection)>> = dimensions
        .iter()
        .map(|d| selections.get(d).map(|s| (*d, s)))
        .collect();
    let Some(chosen) = chosen else {
        return Ok(None);
    };
    let mut axes: Vec<Vec<String>> = Vec::with_capacity(chosen.len());
    let mut total: usize = 1;
    for (domain, selection) in &chosen {
        let page = slices::page(
            domains,
            domain,
            selection,
            &slices::Extent::default(),
            pinned,
            None,
            limit,
        )?;
        let keys: Vec<String> = page.slices.into_iter().map(|slice| slice.key).collect();
        total = total.saturating_mul(keys.len());
        if page.next.is_some() || total > limit {
            return Err(slices::Diagnostic::new(
                Code::SelectionTooLarge,
                format!(
                    "the run's selections of {} select more than {limit} keys of {name}; \
                     split the work with rflow backfills",
                    list_of(&chosen)
                ),
            )
            .into());
        }
        if keys.is_empty() {
            return Err(slices::Diagnostic::new(
                Code::SelectionRequired,
                format!(
                    "the run selects {name} through its dimensions, and its selection of \
                     {domain} names no partition"
                ),
            )
            .into());
        }
        axes.push(keys);
    }
    let mut product: Vec<String> = Vec::with_capacity(total);
    let mut at = vec![0usize; axes.len()];
    'product: loop {
        let parts: Vec<&str> = at
            .iter()
            .zip(&axes)
            .map(|(i, keys)| keys[*i].as_str())
            .collect();
        product.push(slices::key::join(&parts));
        for d in (0..axes.len()).rev() {
            at[d] += 1;
            if at[d] < axes[d].len() {
                continue 'product;
            }
            at[d] = 0;
        }
        break;
    }
    Ok(Some(Selection::keys(product)))
}

fn list_of(chosen: &[(&str, &Selection)]) -> String {
    chosen
        .iter()
        .map(|(domain, _)| *domain)
        .collect::<Vec<_>>()
        .join(", ")
}

/// Refuse a linked run whose own selection (`Rerun.partitions`) names a
/// slice its parent's selection does not: `RERUN_PARTITION_OUTSIDE_PARENT`.
/// The child is pinned at its parent's revisions, so both selections page
/// over the same members.
pub fn check_within<T: Tx + ?Sized>(
    tx: &mut T,
    pins: &Pins,
    snapshot: &Snapshot,
    limit: usize,
) -> Result<(), PinError> {
    let membership = StoreMembership::new(&mut *tx, &pins.revisions);
    let verdict = status::within(pins, &snapshot.parent_selections, &membership, limit);
    if let Some(error) = membership.finish() {
        return Err(error.into());
    }
    match verdict.map_err(|error| library(None, error))? {
        Ok(()) => Ok(()),
        Err(why) => Err(PinError::Invalid(vec![found(
            crate::link::RERUN_PARTITION_OUTSIDE_PARENT,
            None,
            why,
        )])),
    }
}

/// The first selected key of a dynamic domain in `checked` (directly, or
/// as a dimension of a multi key) that is not a member at the pin: its
/// domain and key.
fn non_members(
    pins: &Pins,
    checked: &BTreeSet<&str>,
    membership: &dyn slices::Membership,
) -> Result<Option<(String, String)>, slices::Error> {
    fn first(
        domains: &slices::Domains,
        checked: &BTreeSet<&str>,
        membership: &dyn slices::Membership,
        domain: &str,
        key: &str,
    ) -> Result<Option<(String, String)>, slices::Error> {
        match domains.get(domain)? {
            slices::Domain::Dynamic if checked.contains(domain) => Ok(membership
                .ordinal(domain, key)
                .map_err(slices::Error::Membership)?
                .is_none()
                .then(|| (domain.to_owned(), key.to_owned()))),
            slices::Domain::Multi(multi) => {
                for (part, (_, target)) in slices::key::split(key).iter().zip(&multi.dimensions) {
                    if let Some(found) = first(domains, checked, membership, target, part)? {
                        return Ok(Some(found));
                    }
                }
                Ok(None)
            }
            _ => Ok(None),
        }
    }
    for (domain, selection) in pins.selections.iter() {
        if let Selection::Keys(keys) = selection {
            for key in keys {
                if let Some(found) = first(&pins.domains, checked, membership, domain, key)? {
                    return Ok(Some(found));
                }
            }
        }
    }
    Ok(None)
}

/// The number of keys each selection names, bounded by `limit`.
fn count(
    pins: &Pins,
    membership: &dyn slices::Membership,
    limit: usize,
) -> Result<BTreeMap<String, usize>, slices::Error> {
    let pinned = slices::Pinned {
        cut_s: pins.cut_s,
        membership,
        selections: &pins.selections,
    };
    let mut out = BTreeMap::new();
    for (domain, selection) in pins.selections.iter() {
        let n = match selection {
            Selection::Keys(keys) => keys.len(),
            _ => {
                let page = slices::page(
                    &pins.domains,
                    domain,
                    selection,
                    &slices::Extent::default(),
                    &pinned,
                    None,
                    limit,
                )?;
                if page.next.is_some() {
                    return Err(slices::Diagnostic::new(
                        Code::SelectionTooLarge,
                        format!(
                            "the run selects more than {limit} keys of {domain}; split the work with rflow backfills"
                        ),
                    )
                    .into());
                }
                page.slices.len()
            }
        };
        out.insert(domain.to_owned(), n);
    }
    Ok(out)
}

fn library(task: Option<&str>, error: slices::Error) -> PinError {
    match error {
        slices::Error::Diagnostic(why) => PinError::Invalid(vec![diagnostic(task, why)]),
        slices::Error::Membership(why) => PinError::Store(StoreError::Corrupt(why)),
    }
}

/// The registration writes of a domain a direct submission names and no
/// one registered: the domain at revision 1 (owner [`DIRECT`]), its revision
/// row, and a static domain's keys as members of revision 1 (ordinal =
/// position), as a project apply creates one
/// ([`crate::partition_domains`] defines the document), so a later apply
/// adopts it.
fn register(name: &str, spec: &DomainSpec, document: &str, now_ms: i64) -> Vec<Mutation> {
    let digest = crate::partition_domains::definition_digest(document)
        .expect("a definition document is an object");
    let mut out = vec![
        Mutation::Partitions(PartitionMutation::PutDomain {
            expect_revision: None,
            row: PartitionDomainRow {
                name: name.to_owned(),
                kind: spec.kind(),
                state: DomainState::Active,
                revision: 1,
                digest: digest.clone(),
                document: document.to_owned(),
                managed_by: DIRECT.to_owned(),
                changed_generation: 0,
                changed_at_ms: now_ms,
            },
        }),
        Mutation::Partitions(PartitionMutation::InsertDomainRevision(DomainRevisionRow {
            domain: name.to_owned(),
            revision: 1,
            digest,
            document: document.to_owned(),
            created_at_ms: now_ms,
        })),
    ];
    if let DomainSpec::Static { keys } = spec {
        out.extend(keys.iter().enumerate().map(|(ordinal, key)| {
            Mutation::Partitions(PartitionMutation::InsertMember(PartitionMemberRow {
                domain: name.to_owned(),
                key: key.clone(),
                added_revision: 1,
                ordinal: i64::try_from(ordinal).expect("a static key list is bounded"),
                added_at_ms: now_ms,
                source: DIRECT.to_owned(),
                retired_revision: None,
                retired_at_ms: None,
                retired_reason: None,
            }))
        }));
    }
    out
}

/// One task's partition document and slices.
#[derive(Debug, Clone)]
pub struct Planned {
    pub partitions: TaskPartitions,
    pub slices: TaskSlices,
    /// The tasks of the plan this one gets an `asset` edge from
    /// ([`asset_edges`]), ascending.
    pub producers: Vec<String>,
}

/// The partition document of `task` in `plan` (ports and the bindings they
/// name), without its digest; `None` when the task touches no partition.
pub(crate) fn task_document(plan: &PlanSpec, task: &str) -> Option<TaskPartitions> {
    if !involved(plan, task) {
        return None;
    }
    let facet = &plan.partitions;
    let ports = facet.ports.get(task).cloned().unwrap_or_default();
    let mut bindings = BTreeMap::new();
    let named = outputs(plan, task)
        .into_iter()
        .chain(ports.inputs.iter().map(|input| input.asset.as_str()));
    for asset in named {
        if let Some(binding) = facet.assets.get(asset) {
            bindings.insert(asset.to_owned(), binding.clone());
        }
    }
    Some(TaskPartitions {
        bindings,
        ports,
        digest: String::new(),
    })
}

/// Every partitioned task's document and slices at `pins`, with the
/// partition cycle check over the plan. Refuses on any diagnostic.
///
/// The tasks in `skipped` (a fresh run's `not_selected` tasks, which never
/// run) are not planned: their slices are not computed, so the run needs
/// no selection of a domain only they use, and they derive no `asset`
/// edge (a skipped producer would not hold a consumer back anyway).
pub fn plan_tasks<T: Tx + ?Sized>(
    tx: &mut T,
    plan: &PlanSpec,
    pins: &Pins,
    skipped: &BTreeSet<String>,
    limit: usize,
) -> Result<BTreeMap<String, Planned>, PinError> {
    let membership = StoreMembership::new(tx, &pins.revisions);
    let planned = plan_with(plan, pins, skipped, &membership, limit);
    if let Some(error) = membership.finish() {
        return Err(error.into());
    }
    planned
}

/// The slices of a planned task that produces only `outputs` of its
/// declared assets (a subsettable producer a selection narrows): as the
/// run computes them from the narrowed invocation
/// (`completion::stored`).
pub fn narrowed_slices<T: Tx + ?Sized>(
    tx: &mut T,
    planned: &Planned,
    outputs: &[&str],
    pins: &Pins,
    limit: usize,
) -> Result<TaskSlices, PinError> {
    let membership = StoreMembership::new(tx, &pins.revisions);
    let slices = task_slices(outputs, &planned.partitions, pins, &membership, limit);
    if let Some(error) = membership.finish() {
        return Err(error.into());
    }
    slices.map_err(|why| match why {
        slices::Error::Diagnostic(why) => PinError::Invalid(vec![diagnostic(None, why)]),
        slices::Error::Membership(why) => PinError::Store(StoreError::Corrupt(why)),
    })
}

fn plan_with(
    plan: &PlanSpec,
    pins: &Pins,
    skipped: &BTreeSet<String>,
    membership: &dyn slices::Membership,
    limit: usize,
) -> Result<BTreeMap<String, Planned>, PinError> {
    let mut out = BTreeMap::new();
    let mut refused = Vec::new();
    let mut edges: Vec<(String, String, bool)> = Vec::new();
    for task in &plan.tasks {
        if skipped.contains(&task.task) {
            continue;
        }
        let Some(mut partitions) = task_document(plan, &task.task) else {
            continue;
        };
        let produced = outputs(plan, &task.task);
        match task_slices(&produced, &partitions, pins, membership, limit) {
            Ok(slices) => {
                for input in &partitions.ports.inputs {
                    let up = partitions
                        .bindings
                        .get(&input.asset)
                        .map(|b| b.domain.as_str());
                    for asset in &produced {
                        if input.from.as_deref().is_some_and(|from| from != *asset) {
                            continue;
                        }
                        let down = partitions.bindings.get(*asset).map(|b| b.domain.as_str());
                        let before = match (down, up) {
                            (Some(down), Some(up)) => {
                                let mapping = input.mapping.clone().or_else(|| {
                                    slices::infer(&pins.domains, Some(down), Some(up)).ok()
                                });
                                mapping.is_some_and(|mapping: Mapping| {
                                    slices::lies_before(&pins.domains, &mapping, down, up)
                                })
                            }
                            _ => false,
                        };
                        edges.push((input.asset.clone(), (*asset).to_owned(), before));
                    }
                }
                partitions.digest = slices.digest();
                out.insert(
                    task.task.clone(),
                    Planned {
                        partitions,
                        slices,
                        producers: Vec::new(),
                    },
                );
            }
            Err(slices::Error::Diagnostic(why)) => refused.push(diagnostic(Some(&task.task), why)),
            Err(slices::Error::Membership(why)) => {
                return Err(PinError::Store(StoreError::Corrupt(why)));
            }
        }
    }
    let edges: Vec<AssetEdge<'_>> = edges
        .iter()
        .map(|(upstream, downstream, lies_before)| AssetEdge {
            upstream,
            downstream,
            lies_before: *lies_before,
        })
        .collect();
    if let Err(why) = slices::check_cycles(&edges) {
        refused.push(diagnostic(None, why));
    }
    if refused.is_empty() {
        refused.extend(asset_edges(plan, skipped, &mut out));
    }
    if refused.is_empty() {
        Ok(out)
    } else {
        Err(PinError::Invalid(refused))
    }
}

/// The slices a producer `task` of the plan writes of `asset` at these
/// pins: its output port's required slices; `None` for a reported output,
/// whose slices only its body names; the whole asset when the task has no
/// partition document (the asset is unpartitioned).
fn produced<'a>(
    planned: &'a BTreeMap<String, Planned>,
    task: &str,
    asset: &str,
) -> Option<BTreeSet<&'a str>> {
    match planned.get(task).and_then(|p| p.slices.outputs.get(asset)) {
        Some(port) if port.reported => None,
        Some(port) => Some(port.required().collect()),
        None => Some(BTreeSet::from([""])),
    }
}

/// Derive the `asset` edges (4.2): a task gets one edge of kind
/// `asset` from each other task of the plan that materializes an asset
/// one of its input ports reads, when the producer's output slices (at
/// these pins) meet the port's required slices, and the task declares no
/// edge from that producer already. An `asset` edge orders (the consumer
/// waits until the producer is terminal) but does not count in the
/// trigger rule; whether the input exists is guard 8's decision. A
/// reported output may write any slice, so it always orders. A task never
/// orders after itself (`window(offset=-1)` onto its own asset). Declared
/// and derived edges together must be acyclic (`DEPENDENCY_CYCLE`).
fn asset_edges(
    plan: &PlanSpec,
    skipped: &BTreeSet<String>,
    planned: &mut BTreeMap<String, Planned>,
) -> Vec<Diagnostic> {
    let mut found: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (task, consumer) in planned.iter() {
        let Some(spec) = plan.tasks.iter().find(|spec| &spec.task == task) else {
            continue;
        };
        let mut producers = BTreeSet::new();
        // A consumer port orders after every producer of its asset in the
        // plan: the versions it lands this run are pending when it runs.
        for port in &consumer.partitions.ports.consumes {
            for (producer, assets) in &plan.assets {
                if producer != task
                    && !skipped.contains(producer)
                    && assets.outputs.contains_key(&port.asset)
                    && !spec.after.iter().any(|edge| &edge.predecessor == producer)
                {
                    producers.insert(producer.clone());
                }
            }
        }
        for input in &consumer.partitions.ports.inputs {
            let Some(port) = consumer.slices.inputs.get(&input.parameter) else {
                continue;
            };
            let wanted: BTreeSet<&str> = port
                .slices
                .iter()
                .filter(|slice| slice.state != slices::SliceState::OutOfRange)
                .map(|slice| slice.key.as_str())
                .collect();
            for (producer, assets) in &plan.assets {
                if producer == task
                    || skipped.contains(producer)
                    || !assets.outputs.contains_key(&input.asset)
                    || spec.after.iter().any(|edge| &edge.predecessor == producer)
                {
                    continue;
                }
                let meets = match produced(planned, producer, &input.asset) {
                    None => true,
                    Some(written) => written.iter().any(|key| wanted.contains(key)),
                };
                if meets {
                    producers.insert(producer.clone());
                }
            }
        }
        if !producers.is_empty() {
            found.insert(task.clone(), producers.into_iter().collect());
        }
    }
    // Declared and derived edges together: Kahn's algorithm.
    let mut blocked: BTreeMap<&str, usize> = BTreeMap::new();
    let mut successors: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for spec in &plan.tasks {
        let derived = found.get(&spec.task).into_iter().flatten();
        let predecessors: BTreeSet<&str> = spec
            .after
            .iter()
            .map(|edge| edge.predecessor.as_str())
            .chain(derived.map(String::as_str))
            .collect();
        blocked.insert(&spec.task, predecessors.len());
        for predecessor in predecessors {
            successors.entry(predecessor).or_default().push(&spec.task);
        }
    }
    let mut free: Vec<&str> = blocked
        .iter()
        .filter(|(_, n)| **n == 0)
        .map(|(task, _)| *task)
        .collect();
    let mut ordered = 0;
    while let Some(task) = free.pop() {
        ordered += 1;
        for successor in successors.get(task).into_iter().flatten() {
            let left = blocked.get_mut(successor).expect("a plan task");
            *left -= 1;
            if *left == 0 {
                free.push(successor);
            }
        }
    }
    if ordered < plan.tasks.len() {
        let stuck: Vec<&str> = blocked
            .iter()
            .filter(|(_, n)| **n > 0)
            .map(|(task, _)| *task)
            .collect();
        return vec![found_cycle(&stuck)];
    }
    for (task, producers) in found {
        if let Some(entry) = planned.get_mut(&task) {
            entry.producers = producers;
        }
    }
    Vec::new()
}

fn found_cycle(stuck: &[&str]) -> Diagnostic {
    found(
        "DEPENDENCY_CYCLE",
        None,
        format!(
            "task dependencies with the asset edges of input ports form a cycle among {}",
            stuck.join(", ")
        ),
    )
}
