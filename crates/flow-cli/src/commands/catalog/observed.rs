//! Project authenticated, allowlisted claim rows without joining native identity.
use super::{Pages, ranges, seal};
use crate::observation_local_profile;
use flow_inspect::catalog::PageKind;
use flow_model::{Error, identity, value::exact_fields};
use flow_store::{Snapshot, native_task::history_scope::CatalogObservationSelection};
use serde_json::{Value, json};
use std::{collections::BTreeMap, ffi::OsString, fs::File, path::Path};

const INVALID: Error = Error("CATALOG_OBSERVATION_UNAVAILABLE");
const LIMIT: Error = Error("CATALOG_OBSERVATION_LIMIT");

pub(super) fn capture(args: &[OsString], installed: bool) -> Result<Capture, Error> {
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

/// Both reads use one held observation cut, with no access to the producer.
pub(super) fn capture_managed(selection: &CatalogObservationSelection) -> Result<Capture, Error> {
    let profile = observation_local_profile::load(&selection.workspace)?;
    let snapshot = Snapshot::open(&selection.workspace, &profile)?;
    let value =
        snapshot.indexed_lineage_snapshot(&selection.catalog_intent, &selection.source_intent)?;
    let registration = snapshot.observation_intent(&selection.source_intent)?;
    let record = &registration["record"];
    if record["record_id"] != selection.source_registration_record_id
        || !observation_local_profile::supported_registration(
            &record["payload"]["data"]["registration"],
            &profile,
        )
    {
        return Err(INVALID);
    }
    project(&value)
}

struct Node {
    label: String,
    upstream: Vec<Value>,
}

pub(super) struct Capture {
    cut: Value,
    nodes: BTreeMap<String, Node>,
}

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
    let exact = serde_json::to_vec(&json!([
        "rustflow.static-observed-endpoint/1",
        scope,
        tuple
    ]))
    .map_err(|_| INVALID)?;
    let id = format!("ol:{}", identity::blob_digest(&exact));
    if !nodes.contains_key(&id) {
        if nodes.len() >= 64 {
            return Err(LIMIT);
        }
        let label = tuple.to_string();
        string(&json!(label)).map_err(|_| LIMIT)?;
        nodes.insert(
            id.clone(),
            Node {
                label,
                upstream: Vec::new(),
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
                if count > 128 || rows.len() >= 64 {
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
    Ok(Capture { cut, nodes })
}

impl Capture {
    pub(super) fn seal(
        self,
        pages: &mut Pages,
        generation: &str,
    ) -> Result<(Value, Vec<Value>), Error> {
        let mut rows = Vec::new();
        for (id, node) in self.nodes {
            let detail = seal(
                pages,
                generation,
                PageKind::ObservedDetail,
                json!({"id":id,"label":node.label,
                "status":"Observed endpoint only; no native binding", "source_url":null,"partitions":null,"lineage":node.upstream}),
            )?;
            rows.push(json!({"id":id,"label":node.label,"detail":detail}));
        }
        let index = ranges(pages, generation, PageKind::ObservedIndex, rows)?;
        Ok((self.cut, index))
    }
}
