//! Task ports and their slices: one pure function from a task's ports and
//! the run's pins to the slices of each output and input port.
//!
//! 1. **Output slices** of asset A: the run's selection in A's domain when
//!    the run selects it; otherwise the one selected domain that maps onto
//!    A's domain (by the port's declared mapping or by inference), mapped;
//!    the whole asset (`""`) when A is unpartitioned. A `reported` output
//!    has no requested slices: the body names them.
//! 2. **Input slices** of port P: the union, over the task's partitioned
//!    outputs (`from` names one), of P's mapping applied to that output's
//!    required slices. A task with no partitioned output maps from the run's
//!    selection directly.
//!
//! Every slice carries its [`SliceState`]; only `required` output slices
//! are requested (and reserved as write scopes).

use super::document::AssetPartitionSpec;
use super::pins::Pins;
use crate::plan::{MAX_WRITE_SCOPES, WriteScope};
use flow_core::slices::{
    self, Code, Diagnostic, Domains, Extent, Mapping, Membership, Pinned, Selection, Slice,
    SliceState, infer, map_slices, page,
};
use flow_model::identity::blob_digest;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

fn is_false(value: &bool) -> bool {
    !*value
}

/// What a required input slice with no record does at the invocation's
/// first admission (read by guard 8): fail before the body runs (the
/// default), wait for it, or admit without it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Missing {
    #[default]
    Fail,
    Wait,
    Allow,
}

impl Missing {
    fn is_fail(&self) -> bool {
        *self == Self::Fail
    }
}

/// An asset input port: the task parameter that receives `asset`'s slices.
/// `mapping` is declared only when inference would not give it; `from`
/// names the one output whose slices it maps from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputPort {
    pub parameter: String,
    pub asset: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mapping: Option<Mapping>,
    #[serde(default, skip_serializing_if = "Missing::is_fail")]
    pub missing: Missing,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
}

/// A consumer port ([`crate::consumers`]): the task parameter that
/// receives the versions of `asset` its consumer has not consumed yet,
/// oldest first, at most `limit` per dispatch. Everything but the
/// parameter and the asset has a default, so a port states only what
/// differs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConsumerPort {
    pub parameter: String,
    pub asset: String,
    /// The consumer's name; `FLOW.TASK.PARAMETER` when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consumer: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<i64>,
    /// `latest` (the default) or `all`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub versions: Option<String>,
    /// `arrival` (the default) or `independent`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order: Option<String>,
    /// A UTC date `YYYY-MM-DD` or instant `YYYY-MM-DDTHH:MM:SSZ`: versions
    /// accepted before it are never pending. Absent: from the beginning.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start: Option<String>,
    /// An empty selection runs the task with no versions instead of
    /// skipping it.
    #[serde(default, skip_serializing_if = "is_false")]
    pub allow_empty: bool,
}

/// What an output port declares beyond its asset: a mapping from the
/// run's selection when inference would not give it, or `reported`
/// (sparse landing: the body names its slices).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutputPort {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mapping: Option<Mapping>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub reported: bool,
}

/// One task's declared ports (`PlanSpec.partitions.ports`). The outputs
/// themselves are the task's asset outputs (`PlanSpec.assets`); an entry
/// here only adds what code cannot express.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskPorts {
    /// Ascending by parameter.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inputs: Vec<InputPort>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub outputs: BTreeMap<String, OutputPort>,
    /// Consumer ports, ascending by parameter.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub consumes: Vec<ConsumerPort>,
}

impl TaskPorts {
    pub fn is_empty(&self) -> bool {
        self.inputs.is_empty() && self.outputs.is_empty() && self.consumes.is_empty()
    }
}

/// The partition part of an invocation's `invocation.assets`, written at
/// submission: the task's ports, the binding of every partitioned asset
/// they name, and the digest of its port slices
/// ([`TaskSlices::digest`]). With the run's pins it is all
/// [`task_slices`] needs, so admission and completion read no plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskPartitions {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub bindings: BTreeMap<String, AssetPartitionSpec>,
    #[serde(default, skip_serializing_if = "TaskPorts::is_empty")]
    pub ports: TaskPorts,
    pub digest: String,
}

/// One port's slices.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PortSlices {
    pub asset: String,
    /// `None` for an unpartitioned asset (one slice, key `""`).
    pub domain: Option<String>,
    /// The mapping the slices came through (`None` for a selected domain
    /// or a reported output).
    pub mapping: Option<Mapping>,
    /// A reported output: no requested slices.
    pub reported: bool,
    /// Distinct, in key order.
    pub slices: Vec<Slice>,
}

impl PortSlices {
    /// The keys of `required` slices.
    pub fn required(&self) -> impl Iterator<Item = &str> {
        self.slices
            .iter()
            .filter(|slice| slice.state == SliceState::Required)
            .map(|slice| slice.key.as_str())
    }

    /// Slices per state, in state order.
    pub fn counts(&self) -> BTreeMap<SliceState, usize> {
        let mut out = BTreeMap::new();
        for slice in &self.slices {
            *out.entry(slice.state).or_insert(0) += 1;
        }
        out
    }
}

/// A task's port slices: outputs by asset, inputs by parameter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskSlices {
    pub outputs: BTreeMap<String, PortSlices>,
    pub inputs: BTreeMap<String, PortSlices>,
}

impl TaskSlices {
    /// The digest a linked run compares: equal port slices (keys and
    /// states) give equal digests.
    pub fn digest(&self) -> String {
        let keys = |port: &PortSlices| -> serde_json::Value {
            serde_json::json!({
                "asset": port.asset,
                "reported": port.reported,
                "slices": port
                    .slices
                    .iter()
                    .map(|slice| [slice.key.as_str(), slice.state.as_str()])
                    .collect::<Vec<_>>(),
            })
        };
        let document = serde_json::json!({
            "inputs": self.inputs.iter().map(|(p, port)| (p.clone(), keys(port))).collect::<serde_json::Map<_, _>>(),
            "outputs": self.outputs.iter().map(|(a, port)| (a.clone(), keys(port))).collect::<serde_json::Map<_, _>>(),
        });
        blob_digest(format!("rustflow/port-slices/v1\0{document}").as_bytes())
    }

    /// The write scopes the task's partitioned outputs add: one per
    /// required slice, or the whole asset for a reported output.
    pub fn scopes(&self) -> Vec<WriteScope> {
        let mut out = Vec::new();
        for port in self.outputs.values().filter(|port| port.domain.is_some()) {
            if port.reported {
                out.push(WriteScope::asset(&port.asset, None));
            } else {
                out.extend(
                    port.required()
                        .map(|key| WriteScope::asset(&port.asset, Some(key))),
                );
            }
        }
        out
    }
}

/// Declared and derived write scopes as one stored list: a whole-asset
/// scope absorbs that asset's slices; more than [`MAX_WRITE_SCOPES`] slices
/// of one asset reserve the whole asset, and while the list is still over
/// the bound the asset with the most slices is reserved whole. Ascending.
pub fn merge_scopes(declared: &[WriteScope], derived: Vec<WriteScope>) -> Vec<WriteScope> {
    let mut all: BTreeSet<WriteScope> = declared.iter().cloned().collect();
    all.extend(derived);
    let mut slices: BTreeMap<(flow_store_api::ScopeKind, String), Vec<WriteScope>> =
        BTreeMap::new();
    let mut whole: BTreeSet<WriteScope> = BTreeSet::new();
    for scope in all {
        if scope.slice.is_empty() {
            whole.insert(scope);
        } else {
            slices
                .entry((scope.kind, scope.name.clone()))
                .or_default()
                .push(scope);
        }
    }
    slices.retain(|(kind, name), list| {
        let absorbed = whole.iter().any(|w| w.kind == *kind && w.name == *name);
        if !absorbed && list.len() > MAX_WRITE_SCOPES {
            whole.insert(WriteScope::asset(name, None));
            return false;
        }
        !absorbed
    });
    while whole.len() + slices.values().map(Vec::len).sum::<usize>() > MAX_WRITE_SCOPES {
        let Some(widest) = slices
            .iter()
            .max_by_key(|(_, list)| list.len())
            .map(|(key, _)| key.clone())
        else {
            break;
        };
        slices.remove(&widest);
        whole.insert(WriteScope::asset(&widest.1, None));
    }
    let mut out: Vec<WriteScope> = whole.into_iter().collect();
    out.extend(slices.into_values().flatten());
    out.sort();
    out
}

fn error(code: Code, message: impl Into<String>) -> slices::Error {
    Diagnostic::new(code, message).into()
}

fn too_large(asset: &str, limit: usize) -> slices::Error {
    error(
        Code::SelectionTooLarge,
        format!(
            "more than {limit} slices of {asset} on one invocation; split the work with rflow backfills"
        ),
    )
}

/// The keys the run selects in `domain`, bounded by `limit`.
fn selected_keys(
    pins: &Pins,
    pinned: &Pinned<'_>,
    domain: &str,
    selection: &Selection,
    limit: usize,
) -> Result<Vec<String>, slices::Error> {
    let found = page(
        &pins.domains,
        domain,
        selection,
        &Extent::default(),
        pinned,
        None,
        limit,
    )?;
    if found.next.is_some() {
        return Err(too_large(domain, limit));
    }
    Ok(found.slices.into_iter().map(|slice| slice.key).collect())
}

/// The one selected domain that maps onto `target` (by `declared`, else by
/// inference), with its mapping and selected keys. `what` names the port
/// for the messages.
fn project(
    pins: &Pins,
    pinned: &Pinned<'_>,
    declared: Option<&Mapping>,
    target: &str,
    what: &str,
    limit: usize,
) -> Result<(String, Mapping, Vec<String>), slices::Error> {
    let domains: &Domains = &pins.domains;
    let mut found: Vec<(String, Mapping)> = Vec::new();
    for (selected, _) in pinned.selections.iter() {
        if selected == target {
            continue;
        }
        let mapping = match declared {
            Some(mapping) => slices::validate(domains, mapping, Some(selected), Some(target))
                .ok()
                .map(|()| mapping.clone()),
            None => infer(domains, Some(selected), Some(target)).ok(),
        };
        if let Some(mapping) = mapping {
            found.push((selected.to_owned(), mapping));
        }
    }
    match found.len() {
        0 => Err(error(
            Code::SelectionRequired,
            format!(
                "{what} is partitioned by {target}; the run must select {target} or a domain that maps onto it"
            ),
        )),
        1 => {
            let (selected, mapping) = found.pop().expect("one");
            let selection = pinned.selections.get(&selected).expect("selected");
            let keys = selected_keys(pins, pinned, &selected, selection, limit)?;
            Ok((selected, mapping, keys))
        }
        _ => Err(error(
            Code::MappingUnresolved,
            format!(
                "{what}: selected domains {} all map onto {target}; select {target}",
                found
                    .iter()
                    .map(|(name, _)| name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        )),
    }
}

/// The port slices of a task with output assets `outputs` (its
/// `PlanSpec.assets` outputs) and `partitions`, at `pins`. At most `limit`
/// slices on any port ([`Code::SelectionTooLarge`]).
pub fn task_slices(
    outputs: &[&str],
    partitions: &TaskPartitions,
    pins: &Pins,
    membership: &dyn Membership,
    limit: usize,
) -> Result<TaskSlices, slices::Error> {
    let pinned = Pinned {
        cut_s: pins.cut_s,
        membership,
        selections: &pins.selections,
    };
    let domains = &pins.domains;
    let domain_of = |asset: &str| partitions.bindings.get(asset).map(|b| b.domain.as_str());
    let extent_of = |asset: &str| -> Result<Extent, slices::Error> {
        match partitions.bindings.get(asset) {
            Some(binding) => binding.extent.extent(domains, &binding.domain),
            None => Ok(Extent::default()),
        }
    };
    let whole = |asset: &str| PortSlices {
        asset: asset.to_owned(),
        domain: None,
        mapping: None,
        reported: false,
        slices: vec![Slice {
            key: String::new(),
            state: SliceState::Required,
        }],
    };
    let mut out = TaskSlices {
        outputs: BTreeMap::new(),
        inputs: BTreeMap::new(),
    };
    for asset in outputs {
        let port = partitions
            .ports
            .outputs
            .get(*asset)
            .cloned()
            .unwrap_or_default();
        let Some(domain) = domain_of(asset) else {
            out.outputs.insert((*asset).to_owned(), whole(asset));
            continue;
        };
        let mut slices = PortSlices {
            asset: (*asset).to_owned(),
            domain: Some(domain.to_owned()),
            mapping: None,
            reported: port.reported,
            slices: Vec::new(),
        };
        if !port.reported {
            let extent = extent_of(asset)?;
            match pinned.selections.get(domain) {
                Some(selection) => {
                    let found = page(domains, domain, selection, &extent, &pinned, None, limit)?;
                    if found.next.is_some() {
                        return Err(too_large(asset, limit));
                    }
                    slices.slices = found.slices;
                }
                None => {
                    let what = format!("output {asset}");
                    let (selected, mapping, keys) =
                        project(pins, &pinned, port.mapping.as_ref(), domain, &what, limit)?;
                    slices.slices = map_slices(
                        domains,
                        &mapping,
                        Some(&selected),
                        Some(domain),
                        &extent,
                        &keys,
                        &pinned,
                        limit,
                    )?;
                    slices.mapping = Some(mapping);
                }
            }
        }
        out.outputs.insert((*asset).to_owned(), slices);
    }
    for input in &partitions.ports.inputs {
        let up = domain_of(&input.asset);
        let extent = extent_of(&input.asset)?;
        let sources: Vec<&PortSlices> = out
            .outputs
            .values()
            .filter(|port| port.domain.is_some() && !port.reported)
            .filter(|port| input.from.as_deref().is_none_or(|from| from == port.asset))
            .collect();
        if let Some(from) = &input.from
            && sources.is_empty()
        {
            return Err(error(
                Code::MappingUnresolved,
                format!(
                    "input {} maps from {from}, which is not a partitioned output of the task",
                    input.parameter
                ),
            ));
        }
        let mut found: BTreeMap<String, SliceState> = BTreeMap::new();
        let mut used: Option<Mapping> = None;
        let mut add = |slices: Vec<Slice>| -> Result<(), slices::Error> {
            for slice in slices {
                found.insert(slice.key, slice.state);
            }
            if found.len() > limit {
                return Err(too_large(&input.asset, limit));
            }
            Ok(())
        };
        if !sources.is_empty() {
            for source in sources {
                let down = source.domain.as_deref();
                let mapping = match &input.mapping {
                    Some(mapping) => mapping.clone(),
                    None => infer(domains, down, up)?,
                };
                let keys: Vec<String> = source.required().map(str::to_owned).collect();
                add(map_slices(
                    domains, &mapping, down, up, &extent, &keys, &pinned, limit,
                )?)?;
                used = Some(mapping);
            }
        } else {
            match (up, &input.mapping) {
                (None, _) => add(vec![Slice {
                    key: String::new(),
                    state: SliceState::Required,
                }])?,
                (Some(up), Some(mapping @ (Mapping::All | Mapping::Latest { .. }))) => {
                    add(map_slices(
                        domains,
                        mapping,
                        None,
                        Some(up),
                        &extent,
                        &[],
                        &pinned,
                        limit,
                    )?)?;
                    used = Some(mapping.clone());
                }
                (Some(up), declared) if pinned.selections.get(up).is_some() => {
                    let mapping = declared.clone().unwrap_or(Mapping::Whole);
                    add(map_slices(
                        domains,
                        &mapping,
                        None,
                        Some(up),
                        &extent,
                        &[],
                        &pinned,
                        limit,
                    )?)?;
                }
                (Some(up), declared) => {
                    let what = format!("input {}", input.parameter);
                    let (selected, mapping, keys) =
                        project(pins, &pinned, declared.as_ref(), up, &what, limit)?;
                    add(map_slices(
                        domains,
                        &mapping,
                        Some(&selected),
                        Some(up),
                        &extent,
                        &keys,
                        &pinned,
                        limit,
                    )?)?;
                    used = Some(mapping);
                }
            }
        }
        out.inputs.insert(
            input.parameter.clone(),
            PortSlices {
                asset: input.asset.clone(),
                domain: up.map(str::to_owned),
                mapping: used,
                reported: false,
                slices: found
                    .into_iter()
                    .map(|(key, state)| Slice { key, state })
                    .collect(),
            },
        );
    }
    Ok(out)
}
