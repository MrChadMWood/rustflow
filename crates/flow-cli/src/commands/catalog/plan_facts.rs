//! The facts an engine deployment already holds beyond its run graph, as a
//! pure function of one reader snapshot ([`facts`]): each accepted value's
//! slot, size, digest, codec and representation (the `output` rows), and,
//! from each stored plan revision, every task's code location, docstring,
//! retry policy and declared inputs and outputs, and each run's job; and
//! the automations with what started each run ([`automation`]); and the
//! ordered streams and each gated invocation's units and decisions
//! ([`order`]); and the partition domains, asset bindings, run selections
//! and pinned input slices ([`partitions`]).
//! [`plans`] and [`module_description`] give the parsed plans and a plan
//! module's docstring to the readers of its declared structure.
//!
//! This is the one place these facts are derived. The workspace catalog
//! projects them; a lineage or contract reader of the same snapshot uses the
//! same function rather than reading the store again.
//!
//! Only names, digests, sizes and line numbers are produced, and each
//! task's source text (which an export carries only with
//! `generate.source-in-exports`): never a value, a parameter value or a
//! local path. A code location is the function's file relative to the
//! source bundle and the line of its `def`, read passively from the bundle
//! the plan carries; nothing is imported.
use flow_engine::PlanSpec;
use flow_runtime::exec::python::{
    BUNDLE_KIND, CodeRef, DEFAULT_CODEC, INSTALLED_KIND, PlanCode, default_codec_contract,
};
use flow_store::native_task::{
    CatalogWorkspaceCode, CatalogWorkspaceFacts, CatalogWorkspaceInput, CatalogWorkspaceOutput,
    CatalogWorkspaceSchema, CatalogWorkspaceTask, CatalogWorkspaceValue,
};
use flow_store_api::read::Snapshot;
use flow_store_api::{EdgeKind, Representation};
use std::collections::BTreeMap;

pub(crate) mod automation;
mod capture;
mod order;
mod partitions;
mod python;

const UNAVAILABLE: flow_model::Error = flow_model::Error("CATALOG_SELECTION_UNAVAILABLE");

/// The format a default-codec inline value without a binary tag has.
const VALUE_FORMAT: &str = "value/1";

/// Every fact of `snapshot` beyond its run graph. A stored plan that does
/// not parse refuses, as the structure reader does; code that does not
/// parse as a code reference only leaves its tasks' `code` unknown.
pub(crate) fn facts(snapshot: &Snapshot) -> Result<CatalogWorkspaceFacts, flow_model::Error> {
    let default_contract = default_codec_contract();
    let plans = plans(snapshot)?;
    // Codec labels by contract, per revision, and across revisions for an
    // output row (which names its contract, not its plan).
    let mut labels = BTreeMap::from([(default_contract.clone(), codec_label(DEFAULT_CODEC))]);
    for plan in plans.values() {
        for (contract, descriptor) in &plan.codecs {
            labels
                .entry(contract.clone())
                .or_insert_with(|| codec_label(descriptor));
        }
    }
    let label = |contract: &str| labels.get(contract).cloned().flatten();

    let mut tasks = Vec::new();
    for (revision, plan) in &plans {
        let code = plan
            .code
            .as_deref()
            .and_then(|text| PlanCode::parse(text).ok());
        for spec in &plan.tasks {
            let (location, description, source) = match &code {
                Some(code) => code_location(code, &spec.task),
                None => (None, None, None),
            };
            tasks.push(CatalogWorkspaceTask {
                revision: (*revision).to_owned(),
                task: spec.task.clone(),
                code: location,
                description,
                source,
                retry_policy: spec
                    .retry
                    .as_ref()
                    .map(|policy| serde_json::to_value(policy).map_err(|_| UNAVAILABLE))
                    .transpose()?,
                inputs: spec
                    .after
                    .iter()
                    .filter(|edge| edge.kind == EdgeKind::Data)
                    .filter_map(|edge| {
                        Some(CatalogWorkspaceInput {
                            parameter: edge.parameter.clone()?,
                            task: edge.predecessor.clone(),
                            slot: edge.slot.clone(),
                            optional: edge.optional,
                        })
                    })
                    .collect(),
                outputs: spec
                    .outputs
                    .iter()
                    .map(|slot| CatalogWorkspaceOutput {
                        slot: slot.slot.clone(),
                        required: slot.required,
                        codec: label(&slot.codec_contract),
                    })
                    .collect(),
            });
        }
    }
    tasks.sort_by(|a, b| (&a.revision, &a.task).cmp(&(&b.revision, &b.task)));

    let mut values = Vec::with_capacity(snapshot.outputs.len());
    for output in &snapshot.outputs {
        let inline = output.representation == Representation::Inline;
        let schema = snapshot
            .output_schema(&output.commit, &output.slot)
            .map(|(link, schema)| observed(link, schema))
            .transpose()?;
        let format = match (&output.format, inline) {
            (Some(format), true) => Some(format.clone()),
            // The observation names the format of bytes that were not read.
            _ if schema.is_some() => schema.as_ref().map(|s| s.format.clone()),
            // A default value without a binary tag is JSON text; another
            // codec names its own encoding, and external bytes are not read.
            (None, true) if output.codec_contract == default_contract => {
                Some(VALUE_FORMAT.to_owned())
            }
            _ => None,
        };
        values.push(CatalogWorkspaceValue {
            commit: output.commit.clone(),
            slot: output.slot.clone(),
            bytes: u64::try_from(output.size).map_err(|_| UNAVAILABLE)?,
            // The published version ID, never the content digest.
            version: snapshot.versions.id(&output.digest),
            codec: label(&output.codec_contract),
            representation: output.representation.as_str(),
            format,
            schema,
        });
    }
    values.sort_by(|a, b| (&a.commit, &a.slot).cmp(&(&b.commit, &b.slot)));

    let mut run_jobs = BTreeMap::new();
    for run in &snapshot.runs {
        let module = plans
            .get(run.revision.as_str())
            .and_then(|plan| plan.code.as_deref())
            .and_then(|text| PlanCode::parse(text).ok())
            .map(|code| code.code.module().to_owned());
        if let Some(job) = run.flow.clone().or(module) {
            run_jobs.insert(run.run.clone(), job);
        }
    }
    Ok(CatalogWorkspaceFacts {
        values_recorded: true,
        values,
        tasks,
        run_jobs,
        automations: automation::automations(snapshot),
        run_started: automation::run_started(snapshot),
        streams: order::streams(snapshot),
        gates: order::gates(snapshot),
        domains: partitions::domains(snapshot),
        asset_domains: partitions::asset_domains(snapshot),
        selections: partitions::selections(snapshot),
        slice_pins: partitions::slice_pins(snapshot),
        capture: capture::capture(snapshot),
    })
}

/// Every stored plan revision of `snapshot`, parsed. A plan that does not
/// parse refuses.
pub(crate) fn plans(snapshot: &Snapshot) -> Result<BTreeMap<&str, PlanSpec>, flow_model::Error> {
    snapshot
        .plans
        .iter()
        .map(|(revision, document)| {
            Ok((
                revision.as_str(),
                PlanSpec::parse(document).ok_or(UNAVAILABLE)?,
            ))
        })
        .collect()
}

/// The docstring of the module a plan's code names, read passively from the
/// bundle it carries; `None` for installed code or a module without one.
pub(crate) fn module_description(plan: &PlanSpec) -> Option<String> {
    let code = PlanCode::parse(plan.code.as_deref()?).ok()?;
    let CodeRef::Bundle { module, files, .. } = &code.code else {
        return None;
    };
    let path = module.replace('.', "/");
    [format!("{path}.py"), format!("{path}/__init__.py")]
        .iter()
        .find_map(|name| files.get(name))
        .and_then(|source| python::module(source))
}

/// `id/version` of a canonical codec descriptor; `None` if it is not one.
fn codec_label(descriptor: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(descriptor).ok()?;
    let id = value["id"].as_str()?;
    let version = value["version"].as_u64().unwrap_or(1);
    Some(format!("{id}/{version}"))
}

/// Where `task`'s function is in the code it runs, and its docstring.
fn code_location(
    code: &PlanCode,
    task: &str,
) -> (Option<CatalogWorkspaceCode>, Option<String>, Option<String>) {
    let function = code.function(task);
    let reference = code.for_task(task);
    match reference {
        CodeRef::Bundle {
            module,
            digest,
            files,
        } => {
            let path = module.replace('.', "/");
            let file = [format!("{path}.py"), format!("{path}/__init__.py")]
                .into_iter()
                .find(|name| files.contains_key(name));
            let found = file
                .as_ref()
                .and_then(|name| python::function(&files[name], function));
            let source = file
                .as_ref()
                .and_then(|name| python::function_source(&files[name], function));
            let (file, line, description) = match found {
                Some((line, description)) => (file, Some(line), description),
                None => (None, None, None),
            };
            (
                Some(CatalogWorkspaceCode {
                    kind: BUNDLE_KIND.to_owned(),
                    module: module.clone(),
                    function: function.to_owned(),
                    file,
                    line,
                    bundle: Some(digest.clone()),
                }),
                description,
                source,
            )
        }
        CodeRef::Installed { module, .. } => (
            Some(CatalogWorkspaceCode {
                kind: INSTALLED_KIND.to_owned(),
                module: module.clone(),
                function: function.to_owned(),
                file: None,
                line: None,
                bundle: None,
            }),
            None,
            None,
        ),
    }
}

/// The catalog form of one stored observation. A stored body that does not
/// parse as the engine writes it refuses, as a corrupt row does.
fn observed(
    link: &flow_store_api::OutputSchemaRow,
    schema: &flow_store_api::ObservedSchemaRow,
) -> Result<CatalogWorkspaceSchema, flow_model::Error> {
    let body: serde_json::Value = serde_json::from_str(&schema.body).map_err(|_| UNAVAILABLE)?;
    if body["format"].as_str() != Some(schema.format.as_str()) {
        return Err(UNAVAILABLE);
    }
    let shape = link
        .shape
        .as_deref()
        .map(serde_json::from_str::<Vec<u64>>)
        .transpose()
        .map_err(|_| UNAVAILABLE)?;
    Ok(CatalogWorkspaceSchema {
        digest: schema.digest.clone(),
        format: schema.format.clone(),
        fields: match body.get("fields") {
            Some(fields @ serde_json::Value::Array(_)) => fields.clone(),
            Some(_) => return Err(UNAVAILABLE),
            None => serde_json::Value::Array(Vec::new()),
        },
        dtype: body["dtype"].as_str().map(str::to_owned),
        rows: link
            .rows
            .map(u64::try_from)
            .transpose()
            .map_err(|_| UNAVAILABLE)?,
        shape,
    })
}
