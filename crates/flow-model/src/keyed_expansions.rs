//! Immutable authoring roles for complete keyed-expansion batches/cohorts. A parsed
//! declaration is neither a discovered family nor native execution permission.
use crate::{Error, definition, expansion_template, identity, profile::OperationalProfile, value};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

#[path = "expansion_generations.rs"]
mod generations;
pub use crate::expansion_template::ConstructionDefinitionIdentity;
pub use generations::{GenerationCohort, GenerationPlan, GenerationReadiness};

#[derive(Debug)]
pub struct KeyedExpansion<'a> {
    pub task_path: &'a str,
    pub producer_path: &'a str,
    pub output_name: &'a str,
    pub input_names: Vec<String>,
}

#[derive(Debug)]
pub struct KeyedExpansions<'a> {
    version: KeyedExpansionsVersion,
    templates: Vec<KeyedExpansion<'a>>,
}

/// Portable declaration semantics, not native activation or store support.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyedExpansionsVersion {
    CompleteBatchV1,
    GenerationsV2,
}

impl KeyedExpansionsVersion {
    pub fn format_version(self) -> u64 {
        match self {
            Self::CompleteBatchV1 => 1,
            Self::GenerationsV2 => 2,
        }
    }
}

impl<'a> KeyedExpansions<'a> {
    pub fn parse(
        candidate: &'a Value,
        p: &OperationalProfile,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        Self::parse_with_limits(candidate, p.limits, p.limit("graph_nodes")?, charge)
    }

    /// Passive syntax admission shares the same grammar without inventing an
    /// operational execution profile for a YAML manifest.
    pub fn parse_with_limits(
        candidate: &'a Value,
        limits: crate::Limits,
        maximum_templates: usize,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        crate::collection_input::reserve_encoding(candidate, limits, charge)?;
        value::exact_fields(
            candidate
                .as_object()
                .ok_or(Error("INVALID_KEYED_EXPANSIONS"))?,
            &["format_version", "templates"],
        )?;
        let version = match candidate["format_version"].as_u64() {
            Some(1) => KeyedExpansionsVersion::CompleteBatchV1,
            Some(2) => KeyedExpansionsVersion::GenerationsV2,
            _ => return Err(Error("INVALID_KEYED_EXPANSIONS")),
        };
        let rows = candidate["templates"]
            .as_array()
            .filter(|rows| !rows.is_empty())
            .ok_or(Error("INVALID_KEYED_EXPANSIONS"))?;
        if rows.len() > maximum_templates {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut paths = BTreeSet::new();
        let mut templates = Vec::new();
        for row in rows {
            charge(1)?;
            value::exact_fields(
                row.as_object().ok_or(Error("INVALID_KEYED_EXPANSIONS"))?,
                &["task_path", "producer", "input_names"],
            )?;
            value::exact_fields(
                row["producer"]
                    .as_object()
                    .ok_or(Error("INVALID_KEYED_EXPANSIONS"))?,
                &["task_path", "output_name"],
            )?;
            let task_path = path(&row["task_path"], limits)?;
            let producer_path = path(&row["producer"]["task_path"], limits)?;
            let output_name = row["producer"]["output_name"]
                .as_str()
                .ok_or(Error("INVALID_KEYED_EXPANSIONS"))?;
            if identity::normalized_identifiers(&[output_name.to_owned()], limits)?[0]
                != output_name
            {
                return Err(Error("NONCANONICAL_EXPANSION_INPUT"));
            }
            if task_path == producer_path || !paths.insert(task_path) {
                return Err(Error("INVALID_KEYED_EXPANSIONS"));
            }
            let names = row["input_names"]
                .as_array()
                .filter(|names| !names.is_empty())
                .ok_or(Error("INVALID_KEYED_EXPANSIONS"))?;
            let mut input_names = Vec::new();
            for name in names {
                let name = name.as_str().ok_or(Error("INVALID_KEYED_EXPANSIONS"))?;
                charge(name.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
                input_names.push(name.to_owned());
            }
            let mut normalized = identity::normalized_identifiers(&input_names, limits)?;
            if normalized != input_names {
                return Err(Error("NONCANONICAL_EXPANSION_INPUT"));
            }
            normalized.sort();
            templates.push(KeyedExpansion {
                task_path,
                producer_path,
                output_name,
                input_names: normalized,
            });
        }
        templates.sort_by_key(|template| template.task_path);
        Ok(Self { version, templates })
    }

    pub fn templates(&self) -> &[KeyedExpansion<'a>] {
        &self.templates
    }

    pub fn version(&self) -> KeyedExpansionsVersion {
        self.version
    }

    pub fn to_value(&self) -> Value {
        json!({"format_version":self.version.format_version(),"templates":self.templates.iter().map(|template| {
            json!({"task_path":template.task_path,"producer":{"task_path":template.producer_path,"output_name":template.output_name},"input_names":template.input_names})
        }).collect::<Vec<_>>()})
    }
}

fn path(candidate: &Value, limits: crate::Limits) -> Result<&str, Error> {
    let path = candidate
        .as_str()
        .ok_or(Error("INVALID_KEYED_EXPANSIONS"))?;
    if definition::normalized_task_path(path, limits)? != path {
        return Err(Error("NONCANONICAL_EXPANSION_INPUT"));
    }
    Ok(path)
}

/// Called only after complete structural/cycle validation. Reuse its actual
/// combined task/logical-asset adjacency; DATA and CONTROL both imply ancestry.
pub(crate) fn validate_definition(
    record: &Value,
    p: &OperationalProfile,
    index: &BTreeMap<&str, usize>,
    outgoing: &[Vec<usize>],
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    let Some(candidate) = record["payload"].get("keyed_expansions") else {
        return Ok(());
    };
    let declared = KeyedExpansions::parse(candidate, p, charge)?;
    let tasks = record["payload"]["tasks"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?;
    let edges = record["payload"]["edges"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?;
    let mut template_nodes = BTreeSet::new();
    for template in declared.templates() {
        charge(1)?;
        template_nodes.insert(
            *index
                .get(template.task_path)
                .ok_or(Error("UNKNOWN_TASK_REFERENCE"))?,
        );
    }
    for template in declared.templates() {
        let task_index = *index
            .get(template.task_path)
            .ok_or(Error("UNKNOWN_TASK_REFERENCE"))?;
        let producer_index = *index
            .get(template.producer_path)
            .ok_or(Error("UNKNOWN_TASK_REFERENCE"))?;
        let task = &tasks[task_index];
        if template_nodes.contains(&producer_index) || task["control_rule"] != "all_success" {
            return Err(Error("UNSUPPORTED_KEYED_EXPANSION_TOPOLOGY"));
        }
        for binding in task["bindings"]
            .as_object()
            .ok_or(Error("INVALID_RECORD"))?
            .values()
        {
            charge(1)?;
            if binding["kind"] == "collection" {
                return Err(Error("UNSUPPORTED_EXPANSION_CHILD_JOIN"));
            }
        }
        expansion_template::validate_input_slots(
            record,
            template.task_path,
            &template.input_names,
            p,
            charge,
        )?;
        let mut source_output = None;
        for port in tasks[producer_index]["outputs"]
            .as_array()
            .ok_or(Error("INVALID_RECORD"))?
        {
            charge(1)?;
            if port["name"] == template.output_name {
                source_output = Some(port);
            }
        }
        let port = source_output.ok_or(Error("UNKNOWN_OUTPUT_REFERENCE"))?;
        if port["optional"] != false
            || port["managed"] != true
            || port["codec"] != "file"
            || port["codec_version"] != "1"
        {
            return Err(Error("INVALID_KEYED_EXPANSION_SOURCE"));
        }
        let mut producer_control = false;
        for edge in edges {
            charge(1)?;
            if edge["from_task"] == template.producer_path
                && edge["to_task"] == template.task_path
                && edge["kind"] == "CONTROL"
            {
                producer_control = true;
            }
            if edge["from_task"] != template.task_path || edge["kind"] != "DATA" {
                continue;
            }
            let consumer = *index
                .get(edge["to_task"].as_str().ok_or(Error("INVALID_RECORD"))?)
                .ok_or(Error("UNKNOWN_TASK_REFERENCE"))?;
            let input = edge["input_name"]
                .as_str()
                .ok_or(Error("INVALID_DATA_EDGE"))?;
            if tasks[consumer]["bindings"][input]["kind"] != "collection" {
                return Err(Error("UNSUPPORTED_EXPANSION_CHILD_JOIN"));
            }
            for port in task["outputs"].as_array().ok_or(Error("INVALID_RECORD"))? {
                charge(1)?;
                if port["name"] == edge["output_name"]
                    && (port["codec"] != "json" || port["codec_version"] != "1")
                {
                    return Err(Error("UNSUPPORTED_COLLECTION_OUTPUT"));
                }
            }
        }
        if !producer_control {
            return Err(Error("MISSING_KEYED_EXPANSION_CONTROL_EDGE"));
        }
        if declared.version() == KeyedExpansionsVersion::GenerationsV2 {
            // Only the transitive ordinary-bridge restriction differs. Direct
            // template producers, collection inputs and every source/slot/edge
            // predicate above remain common to both declaration versions.
            continue;
        }
        let mut seen = BTreeSet::new();
        let mut pending = vec![task_index];
        while let Some(node) = pending.pop() {
            charge(1)?;
            if !seen.insert(node) {
                continue;
            }
            for &child in &outgoing[node] {
                charge(1)?;
                if template_nodes.contains(&child) {
                    return Err(Error("UNSUPPORTED_KEYED_EXPANSION_TOPOLOGY"));
                }
                pending.push(child);
            }
        }
    }
    Ok(())
}
