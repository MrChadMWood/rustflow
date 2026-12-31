//! The `lineage.import` maintenance job and what an imported OpenLineage
//! record means: what the engine decides, with no SQL and no I/O.
//!
//! An applied project's `lineage.imports` names locations (an absolute
//! directory or an `s3://bucket/prefix` location) whose OpenLineage 2-0-2
//! records the deployment reads as observations. The job is due only while
//! one is applied ([`applied`]); only a worker whose roles hold the
//! `lineage` family claims it. The read itself (listing objects, reading
//! past each object's progress, acknowledging raw records, then
//! projecting them) is the worker's, with the importer
//! `rflow lineage imports step` uses ([`flow_store_api::lineage_import`]).
//!
//! What a record is ([`records`], [`classify`], [`project`]) and what the
//! imported occurrences of an import claim ([`claims`]) are decided here:
//!
//! - a record is one line of an object, ended by a newline; an object of a
//!   directory may still be written, so its unterminated tail waits for its
//!   newline, while an S3 object is whole and its tail is a record;
//! - a record is parsed with the pinned OpenLineage 2-0-2 envelope
//!   (`flow_model::observation::event::parse_standard`): a `RunEvent`,
//!   `JobEvent` or `DatasetEvent`, else an invalid record with its reason;
//!   either way its bytes are kept;
//! - an imported event is evidence only. Nothing it says (an imported
//!   `COMPLETE` included) writes an attempt, a materialization or a fact a
//!   condition reads, and no import triggers a run.

use crate::destination::Location;
use crate::project::{SINGLETON, stored_values};
use flow_model::observation::{Budget, event::parse_standard};
use flow_store_api::{ResourceKind, StoreError, StoreResult, Tx};
use serde_json::{Map, Value as Json, json};
use std::collections::BTreeMap;

/// Why an imported record is invalid. Stored with the occurrence.
pub const LINEAGE_IMPORT_INVALID_EVENT: &str = "LINEAGE_IMPORT_INVALID_EVENT";
pub const LINEAGE_IMPORT_UNSUPPORTED_EVENT: &str = "LINEAGE_IMPORT_UNSUPPORTED_EVENT";
pub const LINEAGE_IMPORT_RECORD_TOO_LARGE: &str = "LINEAGE_IMPORT_RECORD_TOO_LARGE";

/// Largest record parsed; a larger one is invalid
/// ([`LINEAGE_IMPORT_RECORD_TOO_LARGE`]).
pub const MAX_PARSED_RECORD: usize = flow_store_api::lineage_import::MAX_RECORD_BYTES;

/// One applied import.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportSource {
    pub name: String,
    pub location: Location,
}

/// What one `lineage.import` step reads, from the applied project.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LineageImports {
    /// In name order; never empty.
    pub imports: Vec<ImportSource>,
    /// The project generation that last changed the `generation` resource.
    pub generation: i64,
}

fn corrupt(what: &str) -> StoreError {
    StoreError::Corrupt(format!("applied lineage import {what}"))
}

/// The applied imports, or `None` when the project declares none.
pub(crate) fn applied<T: Tx + ?Sized>(tx: &mut T) -> StoreResult<Option<LineageImports>> {
    let Some(row) = tx.load_resource(ResourceKind::Generation, SINGLETON)? else {
        return Ok(None);
    };
    let values = stored_values(&row.document).ok_or_else(|| corrupt("document"))?;
    let get = |path: &str| values.iter().find(|value| value.path == path);
    let mut imports = Vec::new();
    for value in &values {
        let Some(name) = value
            .path
            .strip_prefix("imports.")
            .and_then(|rest| rest.strip_suffix(".location"))
        else {
            continue;
        };
        let location = crate::destination::located(
            |path| get(path).map(|value| &value.value),
            &format!("imports.{name}"),
        )
        .map_err(corrupt)?;
        imports.push(ImportSource {
            name: name.to_owned(),
            location,
        });
    }
    if imports.is_empty() {
        return Ok(None);
    }
    imports.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(Some(LineageImports {
        imports,
        generation: row.changed_generation,
    }))
}

/// The records of `bytes` after byte `from`: each `(position, length)`
/// of one line without its newline (a final `\r` kept), skipping lines of
/// only whitespace, and the bytes consumed through the last complete one.
/// With `whole` an unterminated tail is a record too and everything is
/// consumed; otherwise it waits.
pub fn records(bytes: &[u8], from: usize, whole: bool) -> (Vec<(usize, usize)>, usize) {
    let mut out = Vec::new();
    let mut start = from.min(bytes.len());
    let mut consumed = start;
    while start < bytes.len() {
        let end = bytes[start..]
            .iter()
            .position(|b| *b == b'\n')
            .map(|at| start + at);
        let (line_end, next) = match end {
            Some(end) => (end, end + 1),
            None if whole => (bytes.len(), bytes.len()),
            None => break,
        };
        let line = &bytes[start..line_end];
        if line.iter().any(|b| !b.is_ascii_whitespace()) {
            out.push((start, line_end - start));
        }
        consumed = next;
        start = next;
    }
    (out, consumed)
}

/// What one record is, from its bytes alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Classified {
    /// `run`, `job`, `dataset` or `invalid`.
    pub kind: &'static str,
    pub error: Option<String>,
    pub event_type: Option<String>,
    pub event_time: Option<String>,
    pub producer: Option<String>,
    pub run_id: Option<String>,
}

fn invalid(code: &str) -> Classified {
    Classified {
        kind: "invalid",
        error: Some(code.to_owned()),
        event_type: None,
        event_time: None,
        producer: None,
        run_id: None,
    }
}

/// The record's summary under the pinned envelope, or why it is invalid.
fn summary(raw: &[u8]) -> Result<Json, &'static str> {
    if raw.len() > MAX_PARSED_RECORD {
        return Err(LINEAGE_IMPORT_RECORD_TOO_LARGE);
    }
    let mut budget = Budget::for_emitted(MAX_PARSED_RECORD);
    let event = parse_standard(raw, &mut budget).map_err(|error| match error.0 {
        "UNSUPPORTED_OBSERVATION_EVENT" => LINEAGE_IMPORT_UNSUPPORTED_EVENT,
        "RESOURCE_LIMIT" => LINEAGE_IMPORT_RECORD_TOO_LARGE,
        _ => LINEAGE_IMPORT_INVALID_EVENT,
    })?;
    event
        .indexed_summary(&mut budget)
        .map_err(|_| LINEAGE_IMPORT_RECORD_TOO_LARGE)
}

/// Classify one record.
pub fn classify(raw: &[u8]) -> Classified {
    let summary = match summary(raw) {
        Ok(summary) => summary,
        Err(code) => return invalid(code),
    };
    let event = &summary["standard_event"];
    let text = |value: &Json| value.as_str().map(str::to_owned);
    Classified {
        kind: match event["family"].as_str() {
            Some("RunEvent") => "run",
            Some("JobEvent") => "job",
            _ => "dataset",
        },
        error: None,
        event_type: text(&event["event_type"]),
        event_time: text(&event["event_time"]),
        producer: text(&event["producer"]),
        run_id: text(&event["run"]),
    }
}

/// The projection of one valid record: its summary under the pinned
/// envelope, each facet's exact bytes left to the raw record. `None` for
/// an invalid record.
pub fn project(raw: &[u8]) -> Option<String> {
    let mut summary = summary(raw).ok()?;
    if let Some(facets) = summary["facets"].as_array_mut() {
        for facet in facets {
            if let Some(facet) = facet.as_object_mut() {
                facet.remove("raw");
            }
        }
    }
    serde_json::to_string(&summary).ok()
}

/// One projected occurrence, as [`claims`] reads it.
#[derive(Debug, Clone)]
pub struct Projected<'a> {
    /// `IMPORT/OBJECT@POSITION`.
    pub id: String,
    pub ordinal: i64,
    pub projection: &'a str,
}

const TERMINAL: [&str; 3] = ["COMPLETE", "FAIL", "ABORT"];

/// How one event ranks for its run's state: terminal first, then event
/// time, then arrival.
type RunRank = (bool, String, i64);

fn name_of(value: &Json) -> Json {
    match value.as_array().map(Vec::as_slice) {
        Some([namespace, name]) => json!({"namespace": namespace, "name": name}),
        _ => Json::Null,
    }
}

#[derive(Default)]
struct Claim {
    body: Map<String, Json>,
    occurrences: Vec<String>,
}

impl Claim {
    fn cite(&mut self, id: &str) {
        if !self.occurrences.iter().any(|known| known == id) {
            self.occurrences.push(id.to_owned());
        }
    }

    fn json(self) -> Json {
        let mut body = self.body;
        body.insert("occurrences".into(), json!(self.occurrences));
        Json::Object(body)
    }
}

fn claim<'a>(claims: &'a mut BTreeMap<String, Claim>, key: &Json, body: Json) -> &'a mut Claim {
    claims.entry(key.to_string()).or_insert_with(|| Claim {
        body: body.as_object().cloned().unwrap_or_default(),
        occurrences: Vec::new(),
    })
}

/// The edges one event states: the explicit lineage entries when it has
/// any (a job lineage facet's entries, or a dataset lineage facet), else
/// every input to every output.
fn edges(event: &Json) -> (Vec<(Json, Json)>, &'static str) {
    let mut explicit = Vec::new();
    for entry in event["lineage"]["explicit"]
        .as_array()
        .into_iter()
        .flatten()
    {
        if entry["type"] != "DATASET" {
            continue;
        }
        let output = json!({"namespace": entry["namespace"], "name": entry["name"]});
        let mut inputs: Vec<&Json> = entry["inputs"].as_array().into_iter().flatten().collect();
        for field in entry["fields"].as_object().into_iter().flatten() {
            inputs.extend(field.1["inputs"].as_array().into_iter().flatten());
        }
        for input in inputs {
            if input["type"] == "DATASET" {
                let pair = (
                    json!({"namespace": input["namespace"], "name": input["name"]}),
                    output.clone(),
                );
                if !explicit.contains(&pair) {
                    explicit.push(pair);
                }
            }
        }
    }
    if !explicit.is_empty() {
        return (explicit, "explicit");
    }
    let mut pairs = Vec::new();
    for input in event["inputs"].as_array().into_iter().flatten() {
        for output in event["outputs"].as_array().into_iter().flatten() {
            let pair = (name_of(input), name_of(output));
            if !pairs.contains(&pair) {
                pairs.push(pair);
            }
        }
    }
    (pairs, "inputs_outputs")
}

/// What the projected occurrences of one import claim, in arrival order:
/// its runs (each with the state its events reach: a terminal event,
/// `COMPLETE`, `FAIL` or `ABORT`, is never replaced by a non-terminal one
/// whatever its event time or arrival; otherwise the latest event time,
/// then the latest arrival), jobs, datasets, edges and the current facets
/// (the latest arrival of each facet replaces it whole). Every claim names
/// the occurrences it rests on. Names are compared exactly, so producers,
/// namespaces, jobs and datasets differing only by case, separator or
/// whitespace stay distinct. Claims are observations: none is native
/// authority.
pub fn claims(occurrences: &[Projected<'_>]) -> Json {
    let mut ordered: Vec<&Projected<'_>> = occurrences.iter().collect();
    ordered.sort_by_key(|occurrence| occurrence.ordinal);
    let mut runs: BTreeMap<String, (Claim, Option<RunRank>)> = BTreeMap::new();
    let mut jobs = BTreeMap::new();
    let mut datasets = BTreeMap::new();
    let mut edge_claims = BTreeMap::new();
    let mut facets: BTreeMap<String, (Claim, Vec<String>)> = BTreeMap::new();
    for occurrence in ordered {
        let Ok(summary) = serde_json::from_str::<Json>(occurrence.projection) else {
            continue;
        };
        let event = &summary["standard_event"];
        let id = occurrence.id.as_str();
        let producer = &event["producer"];
        let job = name_of(&event["job"]);
        if !job.is_null() {
            claim(
                &mut jobs,
                &json!([producer, job]),
                json!({"producer": producer, "job": job}),
            )
            .cite(id);
        }
        let mut named = |value: &Json| {
            let dataset = name_of(value);
            if !dataset.is_null() {
                claim(
                    &mut datasets,
                    &json!([producer, dataset]),
                    json!({"producer": producer, "dataset": dataset}),
                )
                .cite(id);
            }
        };
        named(&event["dataset"]);
        for side in ["inputs", "outputs"] {
            for dataset in event[side].as_array().into_iter().flatten() {
                named(dataset);
            }
        }
        if let Some(run) = event["run"].as_str() {
            let key = json!([producer, job, run]).to_string();
            let entry = runs.entry(key).or_insert_with(|| {
                (
                    Claim {
                        body: json!({"producer": producer, "job": job, "run": run})
                            .as_object()
                            .cloned()
                            .unwrap_or_default(),
                        occurrences: Vec::new(),
                    },
                    None,
                )
            });
            entry.0.cite(id);
            let state = event["event_type"].as_str().unwrap_or("OTHER");
            let time = event["event_time"].as_str().unwrap_or_default().to_owned();
            let terminal = TERMINAL.contains(&state);
            let candidate = (terminal, time, occurrence.ordinal);
            if entry.1.as_ref().is_none_or(|best| candidate > *best) {
                entry.1 = Some(candidate);
                entry.0.body.insert("state".into(), json!(state));
                entry
                    .0
                    .body
                    .insert("event_time".into(), event["event_time"].clone());
                entry.0.body.insert("state_occurrence".into(), json!(id));
            }
        }
        let (pairs, basis) = edges(event);
        for (input, output) in pairs {
            claim(
                &mut edge_claims,
                &json!([producer, job, input, output, basis]),
                json!({"producer": producer, "job": job, "input": input, "output": output,
                    "basis": basis}),
            )
            .cite(id);
        }
        for facet in summary["facets"].as_array().into_iter().flatten() {
            let key = json!([
                producer,
                facet["context"],
                facet["group"],
                facet["name"],
                facet["position"]
            ])
            .to_string();
            let body = json!({
                "producer": producer,
                "context": facet["context"],
                "group": facet["group"],
                "name": facet["name"],
                "schema_url": facet["schema_url"],
                "support": facet["support"],
                "normalized": facet["normalized"],
            });
            let entry = facets
                .entry(key)
                .or_insert_with(|| (Claim::default(), Vec::new()));
            if let Some(previous) = entry.0.occurrences.pop() {
                entry.1.push(previous);
            }
            entry.0.body = body.as_object().cloned().unwrap_or_default();
            entry.0.occurrences = vec![id.to_owned()];
        }
    }
    json!({
        "runs": runs.into_values().map(|(claim, _)| claim.json()).collect::<Vec<_>>(),
        "jobs": jobs.into_values().map(Claim::json).collect::<Vec<_>>(),
        "datasets": datasets.into_values().map(Claim::json).collect::<Vec<_>>(),
        "edges": edge_claims.into_values().map(Claim::json).collect::<Vec<_>>(),
        "facets": facets
            .into_values()
            .map(|(claim, superseded)| {
                let mut facet = claim.json();
                facet["superseded"] = json!(superseded);
                facet
            })
            .collect::<Vec<_>>(),
        "native_authority": false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const RUN: &str = "00000000-0000-4000-8000-000000000001";

    fn run_event(kind: &str, time: &str, inputs: &str, outputs: &str, job_facets: &str) -> String {
        format!(
            r#"{{"eventType":"{kind}","eventTime":"{time}","run":{{"runId":"{RUN}"}},"job":{{"namespace":"ns","name":"etl"{job_facets}}},"inputs":[{inputs}],"outputs":[{outputs}],"producer":"urn:producer","schemaURL":"https://openlineage.io/spec/2-0-2/OpenLineage.json"}}"#
        )
    }

    fn ds(name: &str) -> String {
        format!(r#"{{"namespace":"db","name":"{name}"}}"#)
    }

    fn projected(raws: &[String]) -> Vec<(String, i64, String)> {
        raws.iter()
            .enumerate()
            .map(|(n, raw)| {
                (
                    format!("i/o@{n}"),
                    n as i64 + 1,
                    project(raw.as_bytes()).expect("a valid event"),
                )
            })
            .collect()
    }

    fn view(rows: &[(String, i64, String)]) -> Json {
        let list: Vec<Projected<'_>> = rows
            .iter()
            .map(|(id, ordinal, projection)| Projected {
                id: id.clone(),
                ordinal: *ordinal,
                projection,
            })
            .collect();
        claims(&list)
    }

    #[test]
    fn records_are_complete_lines_and_a_directory_tail_waits() {
        let bytes = b"{\"a\":1}\n\n  \n{\"b\":2}\n{\"c\"";
        let (found, consumed) = records(bytes, 0, false);
        assert_eq!(found, vec![(0, 7), (12, 7)]);
        assert_eq!(consumed, 20);
        let (found, consumed) = records(bytes, consumed, false);
        assert!(found.is_empty());
        assert_eq!(consumed, 20);
        let (found, consumed) = records(bytes, 20, true);
        assert_eq!(found, vec![(20, 4)]);
        assert_eq!(consumed, bytes.len());
    }

    #[test]
    fn records_are_classified_by_family_and_invalid_ones_keep_their_reason() {
        let run = run_event("COMPLETE", "2026-12-01T00:00:00Z", "", "", "");
        let found = classify(run.as_bytes());
        assert_eq!(found.kind, "run");
        assert_eq!(found.event_type.as_deref(), Some("COMPLETE"));
        assert_eq!(found.run_id.as_deref(), Some(RUN));
        let job = r#"{"eventTime":"2026-12-01T00:00:00Z","job":{"namespace":"ns","name":"etl"},"producer":"urn:p","schemaURL":"https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/JobEvent"}"#;
        assert_eq!(classify(job.as_bytes()).kind, "job");
        let dataset = r#"{"eventTime":"2026-12-01T00:00:00Z","dataset":{"namespace":"db","name":"t"},"producer":"urn:p","schemaURL":"https://openlineage.io/spec/2-0-2/OpenLineage.json"}"#;
        assert_eq!(classify(dataset.as_bytes()).kind, "dataset");
        let partial = &run.as_bytes()[..run.len() - 5];
        assert_eq!(
            classify(partial).error.as_deref(),
            Some(LINEAGE_IMPORT_INVALID_EVENT)
        );
        let other_schema = run.replace("2-0-2/OpenLineage.json", "9-9-9/OpenLineage.json");
        assert_eq!(
            classify(other_schema.as_bytes()).error.as_deref(),
            Some(LINEAGE_IMPORT_UNSUPPORTED_EVENT)
        );
        assert_eq!(project(partial), None);
    }

    #[test]
    fn a_terminal_state_is_kept_against_older_and_later_non_terminal_events() {
        let rows = projected(&[
            run_event("START", "2026-12-01T00:00:00Z", "", "", ""),
            run_event("COMPLETE", "2026-12-01T01:00:00Z", "", "", ""),
            run_event("OTHER", "2026-11-30T00:00:00Z", "", "", ""),
            run_event("RUNNING", "2026-12-02T00:00:00Z", "", "", ""),
            run_event("COMPLETE", "2026-12-01T01:00:00Z", "", "", ""),
        ]);
        let claims = view(&rows);
        let run = &claims["runs"][0];
        assert_eq!(run["state"], "COMPLETE");
        assert_eq!(run["state_occurrence"], "i/o@4");
        assert_eq!(run["occurrences"].as_array().unwrap().len(), 5);
        assert_eq!(claims["native_authority"], false);
    }

    #[test]
    fn explicit_lineage_states_its_paths_instead_of_every_combination() {
        let lineage = r#","facets":{"lineage":{"_producer":"urn:producer","_schemaURL":"https://openlineage.io/spec/facets/1-0-0/LineageFacet.json#/$defs/LineageJobFacet","entries":[{"type":"DATASET","namespace":"db","name":"out_a","inputs":[{"type":"DATASET","namespace":"db","name":"in_a"}]},{"type":"DATASET","namespace":"db","name":"out_b","inputs":[{"type":"DATASET","namespace":"db","name":"in_b"}]}]}}"#;
        let ins = format!("{},{}", ds("in_a"), ds("in_b"));
        let outs = format!("{},{}", ds("out_a"), ds("out_b"));
        let explicit = view(&projected(&[run_event(
            "COMPLETE",
            "2026-12-01T00:00:00Z",
            &ins,
            &outs,
            lineage,
        )]));
        let edges = explicit["edges"].as_array().unwrap();
        assert_eq!(edges.len(), 2, "{edges:?}");
        assert!(edges.iter().all(|edge| edge["basis"] == "explicit"));
        let implied = view(&projected(&[run_event(
            "COMPLETE",
            "2026-12-01T00:00:00Z",
            &ins,
            &outs,
            "",
        )]));
        assert_eq!(implied["edges"].as_array().unwrap().len(), 4);
    }

    #[test]
    fn similar_names_stay_distinct_and_the_latest_arrival_replaces_a_facet() {
        let facet = |n: &str| {
            format!(
                r#","facets":{{"sql":{{"_producer":"urn:producer","_schemaURL":"https://openlineage.io/spec/facets/1-1-0/SQLJobFacet.json#/$defs/SQLJobFacet","query":"select {n}"}}}}"#
            )
        };
        let mut rows = projected(&[
            run_event("COMPLETE", "2026-12-02T00:00:00Z", "", "", &facet("1")),
            run_event("COMPLETE", "2026-12-01T00:00:00Z", "", "", &facet("2")),
        ]);
        let other = run_event("COMPLETE", "2026-12-01T00:00:00Z", "", "", "")
            .replace("\"name\":\"etl\"", "\"name\":\"ETL\"");
        rows.push(("i/o@9".into(), 3, project(other.as_bytes()).unwrap()));
        let claims = view(&rows);
        assert_eq!(claims["jobs"].as_array().unwrap().len(), 2);
        assert_eq!(claims["runs"].as_array().unwrap().len(), 2);
        let facets = claims["facets"].as_array().unwrap();
        assert_eq!(facets.len(), 1);
        assert_eq!(facets[0]["occurrences"], json!(["i/o@1"]));
        assert_eq!(facets[0]["superseded"], json!(["i/o@0"]));
        assert_eq!(facets[0]["normalized"]["body"]["query"], "select 2");
    }
}
