//! Project authenticated, allowlisted claim rows without joining native identity.
use super::{Pages, ranges, seal};
use crate::observation_local_profile;
use flow_inspect::catalog::PageKind;
use flow_model::{Error, identity, profile::OperationalProfile, value::exact_fields};
use flow_store::{
    Snapshot,
    native_task::history_scope::{CatalogObservation, CatalogObservationSelection},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, ffi::OsString, fs::File, path::Path};

const INVALID: Error = Error("CATALOG_OBSERVATION_UNAVAILABLE");
const LIMIT: Error = Error("CATALOG_OBSERVATION_LIMIT");

pub(super) fn capture(
    args: &[OsString],
    installed: bool,
    _destination: &Path,
) -> Result<Capture, Error> {
    #[cfg(target_os = "linux")]
    if let [workspace, catalog, source, flag, policy] = args
        && installed
        && flag == "--transform-metadata"
    {
        return transform::capture(workspace, catalog, source, Path::new(policy), _destination);
    }
    let (workspace, profile, catalog, source) = match args {
        [workspace, catalog, source] => (
            workspace,
            observation_local_profile::load(Path::new(workspace))?,
            catalog,
            source,
        ),
        [workspace, profile, catalog, source, candidate]
            if !installed && candidate == "--candidate-profile" =>
        {
            let profile =
                flow_inspect::profile::load(File::open(profile).map_err(|_| INVALID)?, true)?;
            (workspace, profile, catalog, source)
        }
        _ => return Err(Error("INVALID_ARGUMENTS")),
    };
    let snapshot = Snapshot::open(Path::new(workspace), &profile)?;
    let value = snapshot.indexed_lineage_snapshot(
        catalog.to_str().ok_or(Error("INVALID_ARGUMENTS"))?,
        source.to_str().ok_or(Error("INVALID_ARGUMENTS"))?,
    )?;
    project(&value)
}

#[cfg(target_os = "linux")]
mod transform;
#[cfg(target_os = "linux")]
pub(super) use transform::reserve_transform_output;

/// Capture the stock catalog's exact selection in one held observation
/// snapshot, independently of the native run. No producer is opened.
pub(super) fn capture_managed(selection: &CatalogObservation) -> Result<Capture, Error> {
    let first = match selection {
        CatalogObservation::Single(source) | CatalogObservation::Pair([source, _]) => source,
    };
    let profile = observation_local_profile::load(&first.workspace)?;
    let snapshot = Snapshot::open(&first.workspace, &profile)?;
    let first_registration = registration(&snapshot, &profile, first)?;
    let capture = |s: &CatalogObservationSelection| {
        project(&snapshot.indexed_lineage_snapshot(&s.catalog_intent, &s.source_intent)?)
    };
    let CatalogObservation::Pair([_, second]) = selection else {
        return capture(first);
    };
    let catalog = snapshot.observation_intent(&first.catalog_intent)?;
    let payload = &catalog["record"]["payload"];
    if payload["kind"] != "ICATALOG"
        || payload["data"]["sources"] != json!([first.source_intent, second.source_intent])
        || !observation_local_profile::independent_registrations(
            &first_registration["record"]["payload"]["data"],
            &registration(&snapshot, &profile, second)?["record"]["payload"]["data"],
        )
    {
        return Err(INVALID);
    }
    capture(first)?.pair(capture(second)?)
}

fn registration(
    snapshot: &Snapshot<'_>,
    profile: &OperationalProfile,
    selection: &CatalogObservationSelection,
) -> Result<Value, Error> {
    let registration = snapshot.observation_intent(&selection.source_intent)?;
    let record = &registration["record"];
    if record["record_id"] != selection.source_registration_record_id
        || record["payload"]["kind"] != "IGENERATION"
        || !observation_local_profile::supported_registration(
            &record["payload"]["data"]["registration"],
            profile,
        )
    {
        return Err(INVALID);
    }
    Ok(registration)
}

struct Node {
    label: String,
    source_intent: String,
    upstream: Vec<Value>,
    transform: Option<Value>,
}

pub(super) struct Capture {
    cut: Value,
    nodes: BTreeMap<String, Node>,
    edges: usize,
}

const MAX_NODES: usize = 64;
const MAX_EDGES: usize = 128;

fn string(v: &Value) -> Result<&str, Error> {
    v.as_str()
        .filter(|s| !s.trim().is_empty() && s.encode_utf16().count() <= 2048)
        .ok_or(INVALID)
}

fn array(v: &Value) -> Result<&Vec<Value>, Error> {
    v.as_array().ok_or(INVALID)
}

fn closed_shape(v: &Value, keys: &[&str]) -> Result<(), Error> {
    exact_fields(v.as_object().ok_or(INVALID)?, keys).map_err(|_| INVALID)
}

fn receipt(v: &Value) -> Result<(), Error> {
    closed_shape(v, &["intent_id", "record_id", "committed_sequence"])
}

fn progress_fields(applied: &Value, latest: &Value) -> Result<(), Error> {
    if !applied.is_null() {
        closed_shape(applied, &["receipt", "applied_input_cut", "progress"])?;
        receipt(&applied["receipt"])?;
        closed_shape(
            &applied["progress"],
            &[
                "manifest_digest",
                "publication_sequence",
                "next_segment",
                "closed",
            ],
        )?;
    }
    if !latest.is_null() {
        closed_shape(latest, &["receipt", "status"])?;
        receipt(&latest["receipt"])?;
    }
    Ok(())
}

fn endpoint_id(scope: &Value, tuple: &Value) -> Result<String, Error> {
    let exact = serde_json::to_vec(&json!([
        "rustflow.static-observed-endpoint/1",
        scope,
        tuple
    ]))
    .map_err(|_| INVALID)?;
    Ok(format!("ol:{}", identity::blob_digest(&exact)))
}

fn endpoint(
    scope: &Value,
    point: &Value,
    nodes: &mut BTreeMap<String, Node>,
) -> Result<String, Error> {
    let kind = string(&point["kind"])?;
    let namespace = string(&point["namespace"])?;
    let name = string(&point["name"])?;
    let field = &point["field"];
    let run = &point["run_id"];
    for value in [field, run] {
        if !value.is_null() {
            string(value)?;
        }
    }
    let tuple = json!([kind, namespace, name, field, run]);
    let id = endpoint_id(scope, &tuple)?;
    if !nodes.contains_key(&id) {
        if nodes.len() >= MAX_NODES {
            return Err(LIMIT);
        }
        let label = tuple.to_string();
        string(&json!(label)).map_err(|_| LIMIT)?;
        nodes.insert(
            id.clone(),
            Node {
                label,
                source_intent: string(&scope["source_intent"])?.into(),
                upstream: Vec::new(),
                transform: None,
            },
        );
    }
    Ok(id)
}

// The input is the in-process native read adapter, not arbitrary imported
// JSON. Explicitly select public metadata; never serialize its projection or
// turn body, producer locator, raw facets, or credentials into web pages.
fn project(v: &Value) -> Result<Capture, Error> {
    if v["version"] != 1
        || v["native_authority"] != false
        || v["scope"] != "OBSERVATION_WORKSPACE_ONLY"
    {
        return Err(INVALID);
    }
    let mut scope = json!({});
    for name in [
        "workspace_id",
        "incarnation",
        "catalog_intent",
        "source_intent",
        "source_id",
        "source_registration_record_id",
    ] {
        scope[name] = json!(string(&v[name])?);
    }
    let mut nodes = BTreeMap::new();
    let mut count = 0;
    for claim in array(&v["edge_claims"])? {
        let at = string(&claim["observed_event_time"])?;
        let confidence = match claim["logical_conflict"].as_bool() {
            Some(true) => "conflicting",
            Some(false) => "reported",
            None => return Err(INVALID),
        };
        let occurrences = array(&claim["occurrences"])?;
        if occurrences.is_empty() {
            return Err(INVALID);
        }
        for edge in array(&claim["edges"])? {
            let from = endpoint(&scope, &edge["from"], &mut nodes)?;
            let to = endpoint(&scope, &edge["to"], &mut nodes)?;
            let source = format!(
                "OpenLineage {} / {} ({})",
                string(&claim["event_family"])?,
                string(&edge["evidence"])?,
                string(&edge["relation"])?
            );
            let rows = &mut nodes.get_mut(&to).ok_or(INVALID)?.upstream;
            for occurrence in occurrences {
                count += 1;
                if count > MAX_EDGES || rows.len() >= MAX_NODES {
                    return Err(LIMIT);
                }
                rows.push(
                    json!({"kind":"observed","source":source,"evidence_id":string(occurrence)?,
                    "at":at,"confidence":confidence,"mapping":null,"target":from}),
                );
            }
        }
    }
    let applied = v.get("applied_progress").ok_or(INVALID)?;
    let latest = v.get("latest_source_turn").ok_or(INVALID)?;
    progress_fields(applied, latest)?;
    let cut = json!({"scope":scope,"as_of_cut":string(&v["as_of_cut"])?,
        "applied_progress":applied,"latest_source_turn":latest});
    if cut["applied_progress"].is_null() && !nodes.is_empty() {
        return Err(INVALID);
    }
    Ok(Capture {
        cut,
        nodes,
        edges: count,
    })
}

impl Capture {
    fn pair(mut self, mut other: Self) -> Result<Self, Error> {
        let nodes = self.nodes.len() + other.nodes.len();
        let edges = self.edges + other.edges;
        if nodes > MAX_NODES || edges > MAX_EDGES {
            return Err(LIMIT);
        }
        self.nodes.append(&mut other.nodes);
        if self.nodes.len() != nodes {
            return Err(INVALID);
        }
        Ok(Self {
            cut: json!([self.cut, other.cut]),
            nodes: self.nodes,
            edges,
        })
    }

    pub(super) fn seal(
        self,
        pages: &mut Pages,
        generation: &str,
    ) -> Result<(Value, Vec<Value>), Error> {
        let mut rows = Vec::new();
        for (id, node) in self.nodes {
            let mut data = json!({"id":id,"label":node.label,
                "status":"Observed endpoint only; no native binding", "source_url":null,"partitions":null,"lineage":node.upstream});
            if let Some(transform) = node.transform {
                data["transform"] = transform;
            }
            let mut label = node.label;
            if let Some(cuts) = self.cut.as_array() {
                let scope = cuts
                    .iter()
                    .map(|cut| &cut["scope"])
                    .find(|scope| scope["source_intent"] == node.source_intent)
                    .ok_or(INVALID)?;
                data["observation_source"] = json!(node.source_intent);
                label = format!("{label} — {}", string(&scope["source_id"])?);
                string(&json!(label)).map_err(|_| LIMIT)?;
            }
            let detail = seal(pages, generation, PageKind::ObservedDetail, data)?;
            rows.push(json!({"id":id,"label":label,"detail":detail}));
        }
        let index = ranges(pages, generation, PageKind::ObservedIndex, rows)?;
        Ok((self.cut, index))
    }
}
