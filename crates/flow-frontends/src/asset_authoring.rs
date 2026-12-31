//! Passive asset-workflow declarations. Callable code is supplied separately by
//! explicit prepared modules; this parser never imports or authorizes execution.
use crate::{
    document::{Entry, Error, Kind, Node, Writer},
    typed_scalar::{Budget, Scalar},
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) fn fail(node: &Node, code: &'static str) -> Error {
    Error {
        code,
        pointer: node.pointer.clone(),
        at: node.origin.clone().map(Box::new),
        first: None,
        conflicting_values: None,
        admission_phase: None,
    }
}

pub(crate) fn at_key(entry: &crate::document::Entry, code: &'static str) -> Error {
    Error {
        at: Some(Box::new(entry.key_origin.clone())),
        ..fail(&entry.node, code)
    }
}

pub(crate) fn conflicting_keys(first: &Entry, second: &Entry, code: &'static str) -> Error {
    let mut error = at_key(second, code);
    error.first = Some(Box::new(first.key_origin.clone()));
    error
}

pub(crate) fn fields<'a>(
    node: &'a Node,
    allowed: &[&str],
    required: &[&str],
) -> Result<&'a std::collections::BTreeMap<String, crate::document::Entry>, Error> {
    let Kind::Map(entries) = &node.kind else {
        return Err(fail(node, "YAML_EXPECTED_MAPPING"));
    };
    if let Some((_, entry)) = entries
        .iter()
        .find(|(key, _)| !allowed.contains(&key.as_str()))
    {
        return Err(at_key(entry, "YAML_UNKNOWN_FIELD"));
    }
    if required.iter().any(|key| !entries.contains_key(*key)) {
        return Err(fail(node, "YAML_REQUIRED_FIELD"));
    }
    Ok(entries)
}

pub(crate) fn text(node: &Node) -> Result<&str, Error> {
    match &node.kind {
        Kind::Scalar(Scalar::Text(text)) => Ok(text),
        _ => Err(fail(node, "YAML_EXPECTED_TEXT")),
    }
}

fn texts(node: &Node) -> Result<Vec<String>, Error> {
    let Kind::List(items) = &node.kind else {
        return Err(fail(node, "YAML_EXPECTED_SEQUENCE"));
    };
    items
        .iter()
        .map(|item| text(item).map(str::to_owned))
        .collect()
}

fn identifier(node: &Node, value: &str, path: bool) -> Result<(), Error> {
    if value.len() > 1024 {
        return Err(fail(node, "UNSUPPORTED_IDENTIFIER_PROFILE"));
    }
    for part in if path {
        value.split('/').collect::<Vec<_>>()
    } else {
        vec![value]
    } {
        if part.is_empty()
            || part.len() > 1024
            || matches!(part, "." | "..")
            || !part.is_ascii()
            || !part
                .bytes()
                .all(|byte| (32..127).contains(&byte) && !b"/\\".contains(&byte))
        {
            return Err(fail(node, "UNSUPPORTED_IDENTIFIER_PROFILE"));
        }
    }
    Ok(())
}

fn charge_tree(node: &Node, budget: &mut Budget) -> Result<(), Error> {
    budget.charge(1).map_err(|code| fail(node, code))?;
    match &node.kind {
        Kind::Scalar(_) => (),
        Kind::List(items) => {
            for item in items {
                charge_tree(item, budget)?;
            }
        }
        Kind::Map(entries) => {
            for entry in entries.values() {
                budget.charge(1).map_err(|code| fail(node, code))?;
                charge_tree(&entry.node, budget)?;
            }
        }
    }
    Ok(())
}

fn metadata(node: &Node, budget: &mut Budget) -> Result<Value, Error> {
    budget.charge(1).map_err(|code| fail(node, code))?;
    match &node.kind {
        Kind::Scalar(Scalar::Text(value)) => Ok(Value::String(value.clone())),
        Kind::Scalar(Scalar::Null) => Ok(Value::Null),
        Kind::List(items) => items
            .iter()
            .map(|item| metadata(item, budget))
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array),
        Kind::Map(items) => {
            let mut result = serde_json::Map::new();
            for (key, item) in items {
                budget.charge(1).map_err(|code| fail(node, code))?;
                result.insert(key.clone(), metadata(&item.node, budget)?);
            }
            Ok(Value::Object(result))
        }
        _ => Err(fail(node, "YAML_EXPECTED_TEXT")),
    }
}

fn blueprint_data(node: &Node, budget: &mut Budget) -> Result<Value, Error> {
    let mut out = Writer::new(budget.bytes);
    crate::schema::plain(node, &mut out)?;
    budget.bytes = budget
        .bytes
        .checked_sub(out.text.len())
        .ok_or_else(|| fail(node, "RESOURCE_LIMIT"))?;
    serde_json::from_str(&out.text).map_err(|_| fail(node, "INVALID_FRONTEND_REPORT"))
}

fn declaration_profile(
    node: &Node,
    key: &flow_model::asset::AssetKey,
    scope: &flow_model::asset::DeploymentScope,
) -> Result<(), Error> {
    identifier(node, &key.namespace, false)?;
    if key.path.len() > 32 {
        return Err(fail(node, "UNSUPPORTED_IDENTIFIER_PROFILE"));
    }
    for part in &key.path {
        identifier(node, part, false)?;
    }
    for part in &scope.name {
        identifier(node, part, false)?;
    }
    identifier(node, &scope.account_scope, false)?;
    identifier(node, &scope.resource_scope, false)
}

pub fn report(
    root: &Node,
    budget: &mut Budget,
    bytes: usize,
    limits: flow_model::Limits,
) -> Result<String, Error> {
    render(root, budget, bytes, limits, None)
}

pub(crate) fn render(
    root: &Node,
    budget: &mut Budget,
    bytes: usize,
    limits: flow_model::Limits,
    projection: Option<crate::ordinary_yaml::Projection<'_>>,
) -> Result<String, Error> {
    use crate::ordinary_yaml::{MAX_INPUTS, MAX_TASKS, Projection, named_python};

    let ordinary = projection.is_some();
    let named = matches!(projection, Some(Projection::Named));
    // Structural/schema work counts semantic visits. Output bytes retain their
    // independent response cap and remaining-parser-work admission in render.
    charge_tree(root, budget)?;
    let charge = |budget: &mut Budget, count| budget.charge(count).map_err(|code| fail(root, code));
    let root_fields = fields(
        root,
        if matches!(projection, Some(Projection::Ordinary(_))) {
            &[
                "schema_version",
                "dag_id",
                "producers",
                "infer_inputs",
                "assets",
            ]
        } else if named {
            &["schema_version", "dag_id", "producers"]
        } else {
            &[
                "schema_version",
                "dag_id",
                "producers",
                "external",
                "aliases",
                "views",
                "registered",
                "partition_predecessors",
                "keyed_expansions",
                "blueprints",
            ]
        },
        &["schema_version", "dag_id", "producers"],
    )?;
    if !matches!(&root_fields["schema_version"].node.kind, Kind::Scalar(Scalar::Int(value)) if value == "1")
    {
        return Err(fail(
            &root_fields["schema_version"].node,
            "UNSUPPORTED_YAML_SCHEMA_VERSION",
        ));
    }
    let dag = text(&root_fields["dag_id"].node)?;
    identifier(&root_fields["dag_id"].node, dag, false)?;
    let infer_inputs = root_fields
        .get("infer_inputs")
        .map(|entry| crate::ordinary_yaml::infer_inputs(&entry.node))
        .transpose()?;
    let node = &root_fields["producers"].node;
    let Kind::Map(producers) = &node.kind else {
        return Err(fail(node, "YAML_EXPECTED_MAPPING"));
    };
    // Named outputs in an ordinary manifest run on the execution engine,
    // which takes them with every other ordinary producer field, as the
    // Python `@task(outputs=...)` form does. Only such a manifest may
    // select an output other than `result`.
    let stock_named = matches!(projection, Some(Projection::Ordinary(_)))
        && producers.values().any(
            |entry| matches!(&entry.node.kind, Kind::Map(fields) if fields.contains_key("outputs")),
        );
    let max_producers = if named {
        2
    } else if ordinary {
        MAX_TASKS
    } else {
        1024
    };
    if producers.len() > max_producers || (ordinary && producers.is_empty()) {
        return Err(fail(node, "RESOURCE_LIMIT"));
    }
    let mut paths: BTreeSet<_> = producers.keys().map(String::as_str).collect();
    let mut blueprint_instances = Vec::new();
    let mut blueprint_origins = serde_json::Map::new();
    if let Some(entry) = root_fields.get("blueprints") {
        let Kind::Map(instances) = &entry.node.kind else {
            return Err(fail(&entry.node, "YAML_EXPECTED_MAPPING"));
        };
        for (path, entry) in instances {
            identifier(&entry.node, path, true)?;
            if let (Some(start), Some(end)) = (entry.key_origin.start, entry.key_origin.end) {
                budget.bytes = budget
                    .bytes
                    .checked_sub(
                        path.len()
                            .checked_add(256)
                            .ok_or_else(|| fail(&entry.node, "RESOURCE_LIMIT"))?,
                    )
                    .ok_or_else(|| fail(&entry.node, "RESOURCE_LIMIT"))?;
                blueprint_origins.insert(path.clone(), json!({"byte_start":start.to_string(), "byte_end":end.to_string(),
                    "line":entry.key_origin.line.to_string(), "column":entry.key_origin.column.to_string()}));
            }
            if !paths.insert(path) {
                return Err(fail(&entry.node, "YAML_DUPLICATE_KEY"));
            }
            if paths.len() > 1024 {
                return Err(fail(&entry.node, "RESOURCE_LIMIT"));
            }
            let properties = fields(
                &entry.node,
                &["component", "config", "inputs", "construction_inputs"],
                &["component", "config", "inputs", "construction_inputs"],
            )?;
            blueprint_instances.push(json!({"path":path, "component":text(&properties["component"].node)?,
                "config":blueprint_data(&properties["config"].node, budget)?,
                "inputs":blueprint_data(&properties["inputs"].node, budget)?,
                "construction_inputs":blueprint_data(&properties["construction_inputs"].node, budget)?}));
        }
    }
    let mut lowered = Vec::new();
    let mut scalar_all_done = false;
    let mut scalar_deadline = None;
    let mut scalar_loss_policy = None;
    let mut scalar_once = None;
    let mut scalar_deferral = None;
    let mut logical_keys = BTreeMap::new();
    let mut external = Vec::new();
    let mut aliases = Vec::new();
    if let Some(entry) = root_fields.get("external") {
        let Kind::List(items) = &entry.node.kind else {
            return Err(fail(&entry.node, "YAML_EXPECTED_SEQUENCE"));
        };
        for item in items {
            let request =
                flow_model::asset::ExternalAssetRequest::parse(&metadata(item, budget)?, limits)
                    .map_err(|_| fail(item, "INVALID_EXTERNAL_ASSET_REQUEST"))?;
            declaration_profile(item, &request.key, &request.scope)?;
            identifier(item, &request.reference.namespace, false)?;
            if request.partition.is_some() {
                return Err(fail(item, "UNSUPPORTED_ASSET_GRAPH_PARTITION"));
            }
            if logical_keys
                .insert(
                    (request.key.namespace.clone(), request.key.path.clone()),
                    None,
                )
                .is_some()
            {
                return Err(fail(item, "DUPLICATE_ASSET_DECLARATION"));
            }
            external.push(
                serde_json::to_value(request).map_err(|_| fail(item, "INVALID_FRONTEND_REPORT"))?,
            );
        }
    }
    if let Some(entry) = root_fields.get("aliases") {
        let Kind::List(items) = &entry.node.kind else {
            return Err(fail(&entry.node, "YAML_EXPECTED_SEQUENCE"));
        };
        for item in items {
            let alias: flow_model::asset_graph::AliasDeclaration =
                serde_json::from_value(metadata(item, budget)?)
                    .map_err(|_| fail(item, "INVALID_ALIAS_REQUEST"))?;
            flow_model::asset_graph::key_id(&alias.key, limits)
                .map_err(|_| fail(item, "INVALID_ALIAS_REQUEST"))?;
            flow_model::asset_graph::key_id(&alias.target, limits)
                .map_err(|_| fail(item, "INVALID_ALIAS_REQUEST"))?;
            alias
                .scope
                .validate(limits)
                .map_err(|_| fail(item, "INVALID_ALIAS_REQUEST"))?;
            declaration_profile(item, &alias.key, &alias.scope)?;
            declaration_profile(item, &alias.target, &alias.scope)?;
            if logical_keys
                .insert((alias.key.namespace.clone(), alias.key.path.clone()), None)
                .is_some()
            {
                return Err(fail(item, "DUPLICATE_ASSET_DECLARATION"));
            }
            aliases.push(
                serde_json::to_value(alias).map_err(|_| fail(item, "INVALID_FRONTEND_REPORT"))?,
            );
        }
    }
    let mut views = Vec::new();
    if let Some(entry) = root_fields.get("views") {
        let Kind::List(items) = &entry.node.kind else {
            return Err(fail(&entry.node, "YAML_EXPECTED_SEQUENCE"));
        };
        for item in items {
            let mut view: flow_model::asset_graph::ViewDeclaration =
                serde_json::from_value(metadata(item, budget)?)
                    .map_err(|_| fail(item, "INVALID_VIEW_REQUEST"))?;
            declaration_profile(item, &view.key, &view.scope)?;
            view.scope
                .validate(limits)
                .map_err(|_| fail(item, "INVALID_VIEW_REQUEST"))?;
            if view.expression.is_empty() {
                return Err(fail(item, "INVALID_VIEW_REQUEST"));
            }
            let mut keys = BTreeSet::new();
            for key in &view.inputs {
                declaration_profile(item, key, &view.scope)?;
                if !keys.insert((key.namespace.clone(), key.path.clone())) {
                    return Err(fail(item, "DUPLICATE_VIEW_INPUT"));
                }
            }
            view.inputs
                .sort_by(|a, b| (&a.namespace, &a.path).cmp(&(&b.namespace, &b.path)));
            if logical_keys
                .insert((view.key.namespace.clone(), view.key.path.clone()), None)
                .is_some()
            {
                return Err(fail(item, "DUPLICATE_ASSET_DECLARATION"));
            }
            views.push(
                serde_json::to_value(view).map_err(|_| fail(item, "INVALID_FRONTEND_REPORT"))?,
            );
        }
    }
    let mut registered = Vec::new();
    if let Some(entry) = root_fields.get("registered") {
        let Kind::List(items) = &entry.node.kind else {
            return Err(fail(&entry.node, "YAML_EXPECTED_SEQUENCE"));
        };
        for item in items {
            let pin: flow_model::asset_graph::RegisteredDeclaration =
                serde_json::from_value(metadata(item, budget)?)
                    .map_err(|_| fail(item, "INVALID_REGISTERED_ASSET_REQUEST"))?;
            declaration_profile(item, &pin.key, &pin.scope)?;
            declaration_profile(item, &pin.target_key, &pin.scope)?;
            pin.scope
                .validate(limits)
                .map_err(|_| fail(item, "INVALID_REGISTERED_ASSET_REQUEST"))?;
            flow_model::asset::content_ref(&pin.target_binding_id, "asset_binding")
                .map_err(|_| fail(item, "INVALID_REGISTERED_ASSET_REQUEST"))?;
            if logical_keys
                .insert((pin.key.namespace.clone(), pin.key.path.clone()), None)
                .is_some()
            {
                return Err(fail(item, "DUPLICATE_ASSET_DECLARATION"));
            }
            registered.push(
                serde_json::to_value(pin).map_err(|_| fail(item, "INVALID_FRONTEND_REPORT"))?,
            );
        }
    }
    if producers
        .len()
        .checked_add(external.len())
        .and_then(|n| n.checked_add(aliases.len()))
        .and_then(|n| n.checked_add(views.len()))
        .and_then(|n| n.checked_add(registered.len()))
        .and_then(|n| n.checked_add(blueprint_instances.len()))
        .is_none_or(|n| n == 0 || n > 1024)
    {
        return Err(fail(root, "RESOURCE_LIMIT"));
    }
    let mut task_origins = blueprint_origins;
    for (path, entry) in producers {
        charge(budget, 1)?;
        if ordinary && !named_python(path) {
            return Err(at_key(entry, "UNSUPPORTED_IDENTIFIER_PROFILE"));
        }
        identifier(&entry.node, path, true)?;
        // A collection's parser marker is not its complete lexical range. The
        // declaration key is an exact, useful anchor; never invent its map end.
        if let (Some(start), Some(end)) = (entry.key_origin.start, entry.key_origin.end) {
            let retained = path
                .len()
                .checked_add(256)
                .ok_or_else(|| fail(root, "RESOURCE_LIMIT"))?;
            budget.bytes = budget
                .bytes
                .checked_sub(retained)
                .ok_or_else(|| fail(root, "RESOURCE_LIMIT"))?;
            // Schema work counts logical assertions, not serialized bytes. The
            // metadata reservation above and response cap cover those separately.
            charge(budget, 1)?;
            task_origins.insert(
                path.clone(),
                json!({
                    "byte_start":start.to_string(), "byte_end":end.to_string(),
                    "line":entry.key_origin.line.to_string(),
                    "column":entry.key_origin.column.to_string()
                }),
            );
        } else if ordinary {
            return Err(at_key(entry, "SOURCE_COORDINATE_UNQUALIFIED"));
        }
        let properties = fields(
            &entry.node,
            if named {
                &["callable", "inputs", "outputs", "trigger_rule"]
            } else if ordinary {
                &[
                    "callable",
                    "inputs",
                    "outputs",
                    "after",
                    "trigger_rule",
                    "retry",
                    "loss_policy",
                    "deadline_at_ms",
                    "output_codec",
                    "deferral",
                    "infer_inputs",
                    "once",
                    "assets",
                    "subsettable",
                    "checks",
                    "bind",
                    "order",
                    "gate",
                ]
            } else {
                &[
                    "callable",
                    "inputs",
                    "assets",
                    "scope",
                    "after",
                    "input_windows",
                    "trigger_rule",
                    "branch",
                ]
            },
            if named {
                &["callable", "outputs"]
            } else {
                &["callable"]
            },
        )?;
        let callable_node = &properties["callable"].node;
        let callable = text(callable_node)?;
        let callable_error = || {
            fail(
                if ordinary { callable_node } else { &entry.node },
                "YAML_INVALID_CALLABLE",
            )
        };
        let trigger_rule = properties
            .get("trigger_rule")
            .map(|entry| {
                let rule = text(&entry.node)?;
                let hook = matches!(rule, "on_success" | "on_failure");
                if ordinary && !(rule == "all_success" || !named && (rule == "all_done" || hook)) {
                    return Err(fail(&entry.node, "UNSUPPORTED_YAML_IMPLEMENTATION"));
                }
                if !(ordinary && hook)
                    && !matches!(
                        rule,
                        "all_success"
                            | "all_failed"
                            | "all_done"
                            | "all_done_min_one_success"
                            | "one_failed"
                            | "one_success"
                            | "one_done"
                            | "none_failed_min_one_success"
                    )
                {
                    return Err(fail(&entry.node, "INVALID_CONTROL_RULE"));
                }
                Ok(rule)
            })
            .transpose()?;
        let (module, function) = callable.rsplit_once('.').ok_or_else(callable_error)?;
        if !flow_model::prepared_project::python_module(module)
            || !flow_model::prepared_project::python_module(function)
            || function.contains('.')
            // Several ordinary producers may name one callable (structural
            // columns reuse); the named-return form keeps one per function.
            || (ordinary && ((named && function != path) || (!named && module != "tasks")))
        {
            return Err(callable_error());
        }
        let after_entry = properties.get("after");
        let after = after_entry
            .map(|entry| texts(&entry.node))
            .transpose()?
            .unwrap_or_default();
        if ordinary && let Some(rule @ ("all_done" | "on_success" | "on_failure")) = trigger_rule {
            if after.is_empty()
                || properties.contains_key("inputs")
                || properties.contains_key("retry")
            {
                return Err(fail(
                    &properties["trigger_rule"].node,
                    if rule == "all_done" {
                        "YAML_INVALID_ALL_DONE"
                    } else {
                        "YAML_INVALID_HOOK"
                    },
                ));
            }
            scalar_all_done = true;
        }
        let mut dependencies = BTreeSet::new();
        for (index, dependency) in after.iter().enumerate() {
            charge(budget, 1)?;
            let at = if ordinary
                && let Some(after_entry) = after_entry
                && let Kind::List(items) = &after_entry.node.kind
            {
                &items[index]
            } else {
                &entry.node
            };
            if !paths.contains(dependency.as_str()) {
                return Err(fail(at, "YAML_UNKNOWN_DEPENDENCY"));
            }
            if !dependencies.insert(dependency) {
                return Err(fail(at, "YAML_DUPLICATE_DEPENDENCY"));
            }
        }
        let mut bindings = serde_json::Map::new();
        // Ordinary input ports (R32-M4-01): `{asset: KEY, mapping?,
        // missing?, from?}`, the YAML form of `ASSET.data(...)`, or a
        // consumer port (`unconsumed: true`, CAP-02). The mapping,
        // policy and source pass through as written; the Python planner
        // lowers them with the constructors `ASSET.data()` uses.
        let mut ports = serde_json::Map::new();
        // A source (CAP-01): `{source: NAME}`, the YAML form of a
        // `source("NAME")` default; at most one per task.
        let mut captured: Option<Value> = None;
        if let Some(inputs) = properties.get("inputs") {
            let Kind::Map(inputs) = &inputs.node.kind else {
                return Err(fail(&inputs.node, "YAML_EXPECTED_MAPPING"));
            };
            if ordinary && inputs.len() > MAX_INPUTS {
                return Err(fail(&properties["inputs"].node, "RESOURCE_LIMIT"));
            }
            for (name, input) in inputs {
                charge(budget, 1)?;
                if ordinary && !named_python(name) {
                    return Err(at_key(input, "UNSUPPORTED_IDENTIFIER_PROFILE"));
                }
                identifier(&input.node, name, false)?;
                let binding = fields(
                    &input.node,
                    if ordinary {
                        &[
                            "task",
                            "output",
                            "asset",
                            "mapping",
                            "missing",
                            "from",
                            "source",
                            "unconsumed",
                            "limit",
                            "versions",
                            "order",
                            "start",
                            "name",
                            "allow_empty",
                        ]
                    } else {
                        &[
                            "literal",
                            "task",
                            "output",
                            "asset",
                            "mapping_relation_id",
                            "collection",
                        ]
                    },
                    &[],
                )?;
                if ordinary {
                    if let Some(source) = binding.get("source") {
                        if binding.len() != 1 || captured.is_some() {
                            return Err(at_key(source, "YAML_INVALID_SOURCE"));
                        }
                        let source_name = text(&source.node)
                            .ok()
                            .filter(|found| {
                                (1..=128).contains(&found.len())
                                    && found.bytes().all(|byte| {
                                        byte.is_ascii_alphanumeric()
                                            || matches!(byte, b'_' | b'-' | b'.' | b':')
                                    })
                            })
                            .ok_or_else(|| fail(&source.node, "YAML_INVALID_SOURCE"))?;
                        captured = Some(json!({"parameter": name, "name": source_name}));
                        continue;
                    }
                    // A consumer port (CAP-02) is `{asset: KEY, unconsumed:
                    // true, limit?, versions?, order?, start?, name?,
                    // allow_empty?}`, the YAML form of `ASSET.unconsumed()`;
                    // the Python planner checks which fields go together.
                    let port_fields = [
                        "mapping",
                        "missing",
                        "from",
                        "unconsumed",
                        "limit",
                        "versions",
                        "order",
                        "start",
                        "name",
                        "allow_empty",
                    ];
                    if let Some(asset) = binding.get("asset") {
                        if let Some(entry) = binding.get("task").or_else(|| binding.get("output")) {
                            return Err(at_key(entry, "YAML_INVALID_INPUT_PORT"));
                        }
                        let key = text(&asset.node)
                            .ok()
                            .filter(|key| crate::structure_yaml::asset_key(key))
                            .ok_or_else(|| fail(&asset.node, "YAML_INVALID_INPUT_PORT"))?;
                        let mut port = json!({"asset": key});
                        for field in port_fields {
                            if let Some(entry) = binding.get(field) {
                                charge_tree(&entry.node, budget)?;
                                port[field] = crate::structure_yaml::plain(&entry.node);
                            }
                        }
                        ports.insert(name.clone(), port);
                        continue;
                    }
                    if let Some(entry) = port_fields.iter().find_map(|field| binding.get(*field)) {
                        return Err(at_key(entry, "YAML_INVALID_INPUT_PORT"));
                    }
                }
                let value = if let Some(literal) = binding.get("literal") {
                    if binding.len() != 1 {
                        return Err(fail(&input.node, "YAML_UNKNOWN_FIELD"));
                    }
                    let mut out = Writer::new(bytes);
                    crate::document::value(&literal.node, &mut out)?;
                    let value: Value = serde_json::from_str(&out.text)
                        .map_err(|_| fail(&input.node, "INVALID_FRONTEND_REPORT"))?;
                    json!({"kind":"literal","value":value})
                } else if let Some(asset) = binding.get("asset") {
                    if binding.len() != 1 {
                        return Err(fail(&input.node, "YAML_UNKNOWN_FIELD"));
                    }
                    let key: flow_model::asset::AssetKey =
                        serde_json::from_value(metadata(&asset.node, budget)?)
                            .map_err(|_| fail(&asset.node, "INVALID_ASSET_DECLARATION"))?;
                    flow_model::asset_graph::key_id(&key, limits)
                        .map_err(|_| fail(&asset.node, "INVALID_ASSET_DECLARATION"))?;
                    json!({"kind":"asset","key":key})
                } else {
                    let collection = if let Some(selection) = binding.get("collection") {
                        if !matches!(&selection.node.kind, Kind::Scalar(Scalar::Bool(true)))
                            || binding.contains_key("mapping_relation_id")
                        {
                            return Err(fail(&selection.node, "INVALID_COLLECTION_BINDING"));
                        }
                        true
                    } else {
                        false
                    };
                    if binding.len()
                        != 2 + usize::from(binding.contains_key("mapping_relation_id"))
                            + usize::from(collection)
                    {
                        return Err(fail(&input.node, "YAML_REQUIRED_FIELD"));
                    }
                    let producer = text(
                        &binding
                            .get("task")
                            .ok_or_else(|| fail(&input.node, "YAML_REQUIRED_FIELD"))?
                            .node,
                    )?;
                    let output = text(
                        &binding
                            .get("output")
                            .ok_or_else(|| fail(&input.node, "YAML_REQUIRED_FIELD"))?
                            .node,
                    )?;
                    if ordinary && !named && !stock_named && output != "result" {
                        return Err(fail(
                            &binding["output"].node,
                            "UNSUPPORTED_YAML_IMPLEMENTATION",
                        ));
                    }
                    identifier(&input.node, output, false)?;
                    if !paths.contains(producer) {
                        return Err(fail(
                            if ordinary {
                                &binding["task"].node
                            } else {
                                &input.node
                            },
                            "YAML_UNKNOWN_DEPENDENCY",
                        ));
                    }
                    let mut value = json!({"kind":if collection {"collection"} else {"output"},"task_path":producer,"output_name":output});
                    if let Some(mapping) = binding.get("mapping_relation_id") {
                        let id = text(&mapping.node)?;
                        flow_model::asset::content_ref(id, "partition_mapping")
                            .map_err(|_| fail(&mapping.node, "INVALID_MAPPED_DATA_INPUT"))?;
                        value["mapping_relation_id"] = id.into();
                    }
                    value
                };
                bindings.insert(name.clone(), value);
            }
        }
        let scope = if let Some(scope) = properties.get("scope") {
            let properties = fields(
                &scope.node,
                &["name", "account_scope", "resource_scope"],
                &["name", "account_scope", "resource_scope"],
            )?;
            json!({"name":texts(&properties["name"].node)?,"account_scope":text(&properties["account_scope"].node)?,
                "resource_scope":text(&properties["resource_scope"].node)?})
        } else {
            json!({"name":["local"],"account_scope":"local","resource_scope":"local"})
        };
        let checked_scope: flow_model::asset::DeploymentScope =
            serde_json::from_value(scope.clone())
                .map_err(|_| fail(&entry.node, "INVALID_ASSET_DECLARATION"))?;
        checked_scope
            .validate(limits)
            .map_err(|_| fail(&entry.node, "INVALID_ASSET_DECLARATION"))?;
        for name in &checked_scope.name {
            identifier(&entry.node, name, false)?;
        }
        identifier(&entry.node, &checked_scope.account_scope, false)?;
        identifier(&entry.node, &checked_scope.resource_scope, false)?;
        let mut assets = serde_json::Map::new();
        // An ordinary producer's `assets` is its recorded key list (below).
        if let Some(declarations) = properties.get("assets").filter(|_| !ordinary) {
            let Kind::Map(declarations) = &declarations.node.kind else {
                return Err(fail(&declarations.node, "YAML_EXPECTED_MAPPING"));
            };
            for (port, output) in declarations {
                charge(budget, 1)?;
                identifier(&output.node, port, false)?;
                let properties =
                    fields(&output.node, &["namespace", "path"], &["namespace", "path"])?;
                let key = flow_model::asset::AssetKey::new(
                    text(&properties["namespace"].node)?,
                    &texts(&properties["path"].node)?,
                    limits,
                )
                .map_err(|_| fail(&entry.node, "INVALID_ASSET_DECLARATION"))?;
                identifier(&entry.node, &key.namespace, false)?;
                if key.path.len() > 32 {
                    return Err(fail(&entry.node, "UNSUPPORTED_IDENTIFIER_PROFILE"));
                }
                for name in &key.path {
                    identifier(&entry.node, name, false)?;
                }
                if let Some(first) =
                    logical_keys.insert((key.namespace.clone(), key.path.clone()), Some(output))
                {
                    let code = "DUPLICATE_ASSET_DECLARATION";
                    let Some(first) = first else {
                        return Err(at_key(output, code));
                    };
                    let (first, second) = if first.key_origin.start > output.key_origin.start {
                        (output, first)
                    } else {
                        (first, output)
                    };
                    return Err(conflicting_keys(first, second, code));
                }
                assets.insert(
                    port.clone(),
                    serde_json::to_value(key)
                        .map_err(|_| fail(&entry.node, "INVALID_FRONTEND_REPORT"))?,
                );
            }
        }
        let mut producer = json!({"path":path,"module":module,"callable":function,"bindings":bindings,"assets":assets,"scope":scope,"after":after});
        if named {
            let outputs_node = &properties["outputs"].node;
            let Kind::Map(outputs) = &outputs_node.kind else {
                return Err(fail(outputs_node, "YAML_EXPECTED_MAPPING"));
            };
            if !(1..=2).contains(&outputs.len()) {
                return Err(fail(outputs_node, "UNSUPPORTED_YAML_IMPLEMENTATION"));
            }
            let mut declarations = Vec::with_capacity(outputs.len());
            for (name, output) in outputs {
                charge(budget, 1)?;
                if !named_python(name) {
                    return Err(at_key(output, "UNSUPPORTED_IDENTIFIER_PROFILE"));
                }
                let declaration = fields(&output.node, &["codec"], &["codec"])?;
                let codec = &declaration["codec"].node;
                if text(codec)? != "json" {
                    return Err(fail(codec, "UNSUPPORTED_YAML_IMPLEMENTATION"));
                }
                declarations.push(json!({"name":name,"codec":"json","codec_version":"1",
                    "optional":false,"managed":true,"schema_id":null}));
            }
            producer["outputs"] = Value::Array(declarations);
        } else if let Some(outputs) = properties.get("outputs") {
            // One declaration says how the result is encoded: the named
            // slots' codecs, or the single result's `output_codec`.
            if let Some(codec) = properties.get("output_codec") {
                return Err(fail(&codec.node, "YAML_INVALID_OUTPUT_CODEC"));
            }
            producer["named_outputs"] = crate::ordinary_yaml::named_outputs(&outputs.node)?;
        }
        if let Some(rule) = trigger_rule {
            producer["trigger_rule"] = rule.into();
        }
        if let Some(retry) = properties.get("retry") {
            producer["retry"] = crate::ordinary_yaml::retry_policy(&retry.node)?;
        }
        if let Some(loss_policy) = properties.get("loss_policy") {
            let policy = &loss_policy.node;
            // Beside `retry` a lost attempt spends no retry; the plan rules
            // bound a plan another option keeps off the execution engine.
            if text(policy).ok() != Some("retry_safe") || properties.contains_key("deadline_at_ms")
            {
                return Err(fail(policy, "YAML_INVALID_LOSS_POLICY"));
            }
            producer["loss_policy"] = "retry_safe".into();
            scalar_loss_policy.get_or_insert(policy);
        }
        if let Some(once) = properties.get("once") {
            if [
                "loss_policy",
                "deadline_at_ms",
                "trigger_rule",
                "output_codec",
                "deferral",
            ]
            .iter()
            .any(|key| properties.contains_key(*key))
            {
                return Err(fail(&once.node, "YAML_INVALID_ONCE"));
            }
            producer["once"] = crate::ordinary_yaml::once_scopes(&once.node)?;
            scalar_once.get_or_insert(&once.node);
        }
        if let Some(deadline) = properties.get("deadline_at_ms") {
            producer["deadline_at_ms"] =
                crate::ordinary_yaml::deadline_at_ms(&deadline.node)?.into();
            scalar_deadline.get_or_insert(&deadline.node);
        }
        if let Some(codec) = properties.get("output_codec") {
            producer["output_codec"] = crate::ordinary_yaml::output_codec(&codec.node)?;
        }
        if let Some(bind) = properties.get("bind") {
            producer["bind"] = crate::structure_yaml::bind(&bind.node)?;
        }
        if !ports.is_empty() {
            producer["ports"] = Value::Object(ports);
        }
        if let Some(source) = captured {
            producer["source"] = source;
        }
        // Ordered admission and evidence gates pass through as
        // written: the Python planner checks them as it checks
        // `@task(order=..., gate=...)`.
        for field in ["order", "gate"] {
            if let Some(entry) = properties.get(field) {
                producer[field] = crate::structure_yaml::plain(&entry.node);
            }
        }
        // A producer's `assets:` declares the keys it records with its
        // accepted success, as `@task(assets=[...])` does.
        if let Some(recorded) = properties.get("assets").filter(|_| ordinary) {
            let (assets, checks) = crate::ordinary_yaml::recorded_assets(
                &recorded.node,
                properties.get("checks").map(|entry| &entry.node),
            )?;
            producer["record_assets"] = assets;
            if let Some(checks) = checks {
                producer["checks"] = checks;
            }
        } else if let Some(entry) = properties.get("checks") {
            return Err(fail(&entry.node, "YAML_INVALID_RECORDED_ASSETS"));
        }
        if let Some(subset) = properties.get("subsettable") {
            if !properties.contains_key("assets")
                || !matches!(subset.node.kind, Kind::Scalar(Scalar::Bool(true)))
            {
                return Err(fail(&subset.node, "YAML_INVALID_RECORDED_ASSETS"));
            }
            producer["subsettable"] = true.into();
        }
        if let Some(infer) = properties
            .get("infer_inputs")
            .map(|entry| crate::ordinary_yaml::infer_inputs(&entry.node))
            .transpose()?
            .or(infer_inputs)
        {
            producer["infer_inputs"] = infer.into();
        }
        if let Some(deferral) = properties.get("deferral") {
            let declaration = &deferral.node;
            if text(declaration).ok() != Some("checkpoint_v1")
                || scalar_deferral.is_some()
                || !after.is_empty()
                || !bindings.is_empty()
            {
                return Err(fail(declaration, "YAML_INVALID_DEFERRAL"));
            }
            scalar_deferral = Some(declaration);
            producer["deferral"] = "checkpoint_v1".into();
        }
        if let Some(branch) = properties.get("branch") {
            let Kind::Scalar(Scalar::Bool(value)) = &branch.node.kind else {
                return Err(fail(&branch.node, "INVALID_BRANCH_CONTRACT"));
            };
            producer["branch"] = (*value).into();
        }
        if let Some(windows) = properties.get("input_windows") {
            let windows_value = metadata(&windows.node, budget)?;
            // The bounded YAML tree and its metadata conversion already admitted
            // this wire representation. Validate its declaration links directly;
            // do not serialize it again or reparse bindings constructed above.
            let groups = windows_value
                .as_object()
                .filter(|groups| !groups.is_empty())
                .ok_or_else(|| fail(&windows.node, "INVALID_INPUT_WINDOWS"))?;
            for (label, group) in groups {
                charge(budget, 1)?;
                identifier(&windows.node, label, false)?;
                let fields = group
                    .as_object()
                    .ok_or_else(|| fail(&windows.node, "INVALID_INPUT_WINDOW"))?;
                if fields.len() != 2
                    || !fields.contains_key("input_names")
                    || !fields.contains_key("window")
                {
                    return Err(fail(&windows.node, "INVALID_INPUT_WINDOW"));
                }
                let names = group["input_names"]
                    .as_array()
                    .filter(|names| !names.is_empty())
                    .ok_or_else(|| fail(&windows.node, "INVALID_INPUT_WINDOW_NAMES"))?;
                let mut seen = BTreeSet::new();
                for name in names {
                    charge(budget, 1)?;
                    let name = name
                        .as_str()
                        .ok_or_else(|| fail(&windows.node, "INVALID_INPUT_WINDOW_NAMES"))?;
                    identifier(&windows.node, name, false)?;
                    if !seen.insert(name) {
                        return Err(fail(&windows.node, "DUPLICATE_INPUT_WINDOW_NAME"));
                    }
                    let binding = producer["bindings"]
                        .get(name)
                        .ok_or_else(|| fail(&windows.node, "UNKNOWN_INPUT_WINDOW_BINDING"))?;
                    if binding["kind"] != "output" || binding.get("mapping_relation_id").is_none() {
                        return Err(fail(&windows.node, "INVALID_MAPPED_DATA_INPUT"));
                    }
                }
                flow_model::partition::window::TimeWindowQuery::parse(
                    &group["window"],
                    limits,
                    &mut |n| budget.charge(n).map_err(flow_model::Error),
                )
                .map_err(|error| fail(&windows.node, error.0))?;
            }
            producer["input_windows"] = windows_value;
        }
        lowered.push(producer);
    }
    // The ordinary allowlists above checked the original clauses, including
    // empty declarations that the richer manifest may omit when normalized.
    if let Some(Projection::Ordinary(source)) = projection {
        if let Some(declaration) = scalar_deferral
            && (scalar_all_done
                || scalar_loss_policy.is_some()
                || lowered
                    .iter()
                    .any(|producer| producer.get("output_codec").is_some()))
        {
            return Err(fail(declaration, "YAML_INVALID_DEFERRAL"));
        }
        // A managed-object graph may pin joins and cutoffs together; the
        // scalar profile keeps them apart.
        if scalar_all_done
            && let Some(deadline) = scalar_deadline
            && !lowered
                .iter()
                .any(|producer| producer.get("output_codec").is_some())
        {
            return Err(fail(deadline, "YAML_ALL_DONE_WITH_DEADLINE"));
        }
        if let Some(once) = scalar_once
            && (scalar_all_done
                || scalar_loss_policy.is_some()
                || scalar_deadline.is_some()
                || scalar_deferral.is_some()
                || lowered
                    .iter()
                    .any(|producer| producer.get("output_codec").is_some()))
        {
            return Err(fail(once, "YAML_INVALID_ONCE"));
        }
        let assets = root_fields
            .get("assets")
            .map(|entry| crate::structure_yaml::assets(&entry.node))
            .transpose()?;
        return crate::ordinary_yaml::project(
            node,
            dag,
            source,
            lowered,
            crate::ordinary_yaml::Declared {
                task_origins,
                assets,
            },
            budget,
            bytes,
        );
    }
    for producer in &lowered {
        for binding in producer["bindings"]
            .as_object()
            .ok_or_else(|| fail(root, "INVALID_FRONTEND_REPORT"))?
            .values()
        {
            if binding["kind"] == "asset" {
                let key: flow_model::asset::AssetKey =
                    serde_json::from_value(binding["key"].clone())
                        .map_err(|_| fail(root, "INVALID_ASSET_DECLARATION"))?;
                if !logical_keys.contains_key(&(key.namespace, key.path)) {
                    return Err(fail(root, "YAML_UNKNOWN_ASSET_DEPENDENCY"));
                }
            }
        }
    }
    let mut manifest = json!({"dag_id":dag,"producers":lowered});
    if !blueprint_instances.is_empty() {
        manifest["blueprints"] = json!(blueprint_instances);
    }
    if let Some(entry) = root_fields.get("keyed_expansions") {
        let properties = fields(
            &entry.node,
            &["format_version", "templates"],
            &["format_version", "templates"],
        )?;
        let version = match &properties["format_version"].node.kind {
            Kind::Scalar(Scalar::Int(value)) if value == "1" => 1,
            Kind::Scalar(Scalar::Int(value)) if value == "2" => 2,
            _ => {
                return Err(fail(
                    &properties["format_version"].node,
                    "INVALID_KEYED_EXPANSIONS",
                ));
            }
        };
        let raw = json!({"format_version":version,"templates":metadata(&properties["templates"].node, budget)?});
        let declared = flow_model::keyed_expansions::KeyedExpansions::parse_with_limits(
            &raw,
            limits,
            producers.len(),
            &mut |n| budget.charge(n).map_err(flow_model::Error),
        )
        .map_err(|error| fail(&entry.node, error.0))?;
        for template in declared.templates() {
            identifier(&entry.node, template.task_path, true)?;
            identifier(&entry.node, template.producer_path, true)?;
            identifier(&entry.node, template.output_name, false)?;
            for name in &template.input_names {
                identifier(&entry.node, name, false)?;
            }
            if !paths.contains(template.task_path) || !paths.contains(template.producer_path) {
                return Err(fail(&entry.node, "YAML_UNKNOWN_DEPENDENCY"));
            }
            charge(budget, producers.len())?;
            let task = manifest["producers"]
                .as_array_mut()
                .ok_or_else(|| fail(&entry.node, "INVALID_KEYED_EXPANSIONS"))?
                .iter_mut()
                .find(|task| task["path"] == template.task_path)
                .ok_or_else(|| fail(&entry.node, "YAML_UNKNOWN_DEPENDENCY"))?;
            let after = task["after"]
                .as_array_mut()
                .ok_or_else(|| fail(&entry.node, "INVALID_KEYED_EXPANSIONS"))?;
            let mut present = false;
            for path in after.iter() {
                let path = path
                    .as_str()
                    .ok_or_else(|| fail(&entry.node, "INVALID_KEYED_EXPANSIONS"))?;
                charge(
                    budget,
                    path.len()
                        .checked_add(template.producer_path.len())
                        .and_then(|n| n.checked_add(1))
                        .ok_or_else(|| fail(&entry.node, "RESOURCE_LIMIT"))?,
                )?;
                present |= path == template.producer_path;
            }
            if !present {
                charge(
                    budget,
                    template
                        .producer_path
                        .len()
                        .checked_add(1)
                        .ok_or_else(|| fail(&entry.node, "RESOURCE_LIMIT"))?,
                )?;
                after.push(Value::String(template.producer_path.to_owned()));
            }
        }
        manifest["keyed_expansions"] = declared.to_value();
    }
    if let Some(entry) = root_fields.get("partition_predecessors") {
        let mut raw = metadata(&entry.node, budget)?;
        let groups = raw
            .as_object_mut()
            .filter(|groups| !groups.is_empty())
            .ok_or_else(|| fail(&entry.node, "INVALID_PREDECESSOR_GROUPS"))?;
        for (label, group) in groups {
            identifier(&entry.node, label, false)?;
            let names = group
                .get_mut("state_tasks")
                .and_then(Value::as_array_mut)
                .filter(|names| !names.is_empty())
                .ok_or_else(|| fail(&entry.node, "INVALID_PREDECESSOR_TASKS"))?;
            let mut sorted = BTreeSet::new();
            for name in names.iter() {
                let path = name
                    .as_str()
                    .ok_or_else(|| fail(&entry.node, "INVALID_PREDECESSOR_TASKS"))?;
                identifier(&entry.node, path, true)?;
                // Bound comparison/retention before ordered insertion. The
                // complete metadata tree was admitted before this conversion.
                let work = (path.len() + 1)
                    .checked_mul(sorted.len() + 1)
                    .ok_or_else(|| fail(&entry.node, "RESOURCE_LIMIT"))?;
                charge(budget, work)?;
                if !paths.contains(path) {
                    return Err(fail(&entry.node, "UNKNOWN_PREDECESSOR_TASK"));
                }
                if !sorted.insert(path.to_owned()) {
                    return Err(fail(&entry.node, "NONCANONICAL_PREDECESSOR_TASKS"));
                }
            }
            *names = sorted.into_iter().map(Value::String).collect();
            for port in ["state_output_name", "predecessor_input_name"] {
                identifier(
                    &entry.node,
                    group[port]
                        .as_str()
                        .ok_or_else(|| fail(&entry.node, "INVALID_PREDECESSOR_GROUP"))?,
                    false,
                )?;
            }
        }
        // The containing YAML tree has already been admitted. The complete
        // normalized report is encoded/bounded below, including escaping.
        flow_model::workflow::predecessors::PredecessorGroups::validate_admitted_syntax(
            &raw,
            limits,
            &mut |n| budget.charge(n).map_err(flow_model::Error),
        )
        .map_err(|error| fail(&entry.node, error.0))?;
        // Callable outputs and actual input associations do not exist in passive
        // YAML. The prepared SDK and native Definition validation must join them.
        manifest["partition_predecessors"] = raw;
    }
    if root_fields.contains_key("external")
        || root_fields.contains_key("aliases")
        || root_fields.contains_key("views")
        || root_fields.contains_key("registered")
    {
        manifest["asset_graph"] = json!({"external":external,"aliases":aliases,"reads":[]});
        if !views.is_empty() {
            manifest["asset_graph"]["views"] = Value::Array(views);
        }
        if !registered.is_empty() {
            manifest["asset_graph"]["registered"] = Value::Array(registered);
        }
    }
    let status = if named {
        "NAMED_YAML_VALIDATED"
    } else {
        "ASSET_MANIFEST_VALIDATED"
    };
    let report = json!({"status":status,"manifest":manifest,
        "task_origins":{"coverage":"TASK_KEY_ANCHOR","paths":task_origins},
        "execution_authorized":false,"apply_authorized":false});
    let encoded =
        serde_json::to_string(&report).map_err(|_| fail(root, "INVALID_FRONTEND_REPORT"))?;
    if encoded.len() > bytes {
        return Err(fail(root, "RESOURCE_LIMIT"));
    }
    Ok(encoded)
}
