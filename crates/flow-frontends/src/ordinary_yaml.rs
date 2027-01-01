//! Passive projection of the flat ordinary subset of AssetWorkflow.
use crate::{
    Failure, Limits, asset_authoring,
    document::{self, Entry, Error, Kind, Node},
    typed_scalar::{Budget, Scalar},
};
use flow_model::identity::blob_digest;
use flow_model::ordinary_object::{CodecId, DEFAULT_OBJECT_BYTES, MAX_OBJECT_BYTES, ObjectCodec};
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};

// Keep the declaration compatible with the ordinary local plan bounds. The
// caller must still validate the actual Python functions and their signatures.
const SOURCE_BYTES: usize = crate::YAML_SOURCE_BYTES;
pub(crate) const MAX_TASKS: usize = 64;
pub(crate) const MAX_INPUTS: usize = 64;
const DIAGNOSTIC_BYTES: usize = 16 * 1024;
const MAX_FRAGMENTS: usize = 64;

pub(crate) enum Projection<'a> {
    Ordinary(&'a str),
    Named,
}

/// Validate admitted AssetWorkflow YAML and return a version-1 ordinary task
/// graph with raw source identity and task-key anchors. This is static authoring:
/// it does not read any files, import callables or grant execution authority.
///
/// A producer `name` declares `callable: tasks.<function>`, usually
/// `tasks.name`; several producers may name one function. Inputs use
/// `{task: upstream, output: result}`; an input port reads an asset's data
/// instead, `{asset: KEY, mapping?, missing?, from?}`, reported under the
/// task's `ports` with its options as written. Control dependencies wait for success
/// by default; a control-only task may opt into `all_done`.
/// An explicit `output_codec` may select a managed codec for `result`.
/// A bounded stock named pair instead uses `outputs` and a selected slot.
/// Any producer may declare `deferral: checkpoint_v1`.
/// Producer fragments merge before validating the graph, with no overrides.
/// The document cannot declare assets, nested producers or richer bindings.
pub fn validate_ordinary_yaml(source: &str) -> Result<String, Failure> {
    validate(source, Projection::Ordinary(source))
}

/// Parse the finite named-return YAML authoring form into a passive manifest.
/// The manifest preserves explicit output declarations and exact output
/// bindings. Native Definition lowering must still validate their graph join.
/// This is not the scalar installed-run report and grants no execution authority.
pub fn validate_named_yaml(source: &str) -> Result<String, Failure> {
    validate(source, Projection::Named)
}

fn merge_fragments(root: &mut Node) -> Result<(), Error> {
    let Kind::Map(fields) = &mut root.kind else {
        return Ok(());
    };
    let Some(mut fragments) = fields.remove("fragments") else {
        return Ok(());
    };
    let Kind::List(items) = &mut fragments.node.kind else {
        return Err(asset_authoring::at_key(
            &fragments,
            "YAML_EXPECTED_SEQUENCE",
        ));
    };
    if items.is_empty() || items.len() > MAX_FRAGMENTS {
        return Err(asset_authoring::at_key(&fragments, "RESOURCE_LIMIT"));
    }
    let items = std::mem::take(items);
    let producers = fields.entry("producers".into()).or_insert_with(|| Entry {
        key_origin: fragments.key_origin,
        node: Node {
            pointer: fragments.node.pointer,
            origin: None,
            kind: Kind::Map(BTreeMap::new()),
        },
    });
    let Kind::Map(merged) = &mut producers.node.kind else {
        return Err(asset_authoring::at_key(producers, "YAML_EXPECTED_MAPPING"));
    };
    let mut declared = Vec::new();
    for item in items {
        let (fragment, assets) = take_fragment(item)?;
        if let Some(assets) = assets {
            declared.push(assets);
        }
        let Kind::Map(entries) = fragment.node.kind else {
            return Err(asset_authoring::at_key(&fragment, "YAML_EXPECTED_MAPPING"));
        };
        for (name, entry) in entries {
            if let Some(first) = merged.get(&name) {
                let mut error = asset_authoring::at_key(&entry, "YAML_DUPLICATE_KEY");
                error.first = Some(Box::new(first.key_origin.clone()));
                return Err(error);
            }
            merged.insert(name, entry);
        }
    }
    // Asset roles of fragments join the root `assets:`; a key declared twice
    // anywhere is DUPLICATE_ASSET_STRUCTURE naming both places.
    for assets in declared {
        match fields.get_mut("assets") {
            None => {
                fields.insert("assets".into(), assets);
            }
            Some(root) => {
                let Kind::Map(into) = &mut root.node.kind else {
                    return Err(asset_authoring::at_key(root, "YAML_EXPECTED_MAPPING"));
                };
                let mut into = std::mem::take(into);
                crate::structure_yaml::merge(&mut into, assets)?;
                root.node.kind = Kind::Map(into);
            }
        }
    }
    Ok(())
}

fn take_fragment(mut item: Node) -> Result<(Entry, Option<Entry>), Error> {
    asset_authoring::fields(&item, &["producers", "assets"], &["producers"])?;
    let Kind::Map(ref mut fields) = item.kind else {
        unreachable!("fields accepted a non-mapping")
    };
    let assets = fields.remove("assets");
    Ok((
        fields.remove("producers").expect("checked required field"),
        assets,
    ))
}

fn validate(source: &str, projection: Projection<'_>) -> Result<String, Failure> {
    let failure = |error: Error| Failure {
        code: error.code,
        diagnostic: document::error_report(&error, DIAGNOSTIC_BYTES).ok(),
    };
    let parser = Limits {
        bytes: SOURCE_BYTES,
        depth: crate::YAML_NESTING_DEPTH,
        events: 32 * 1024,
        key_bytes: 1024,
        scalar_bytes: SOURCE_BYTES,
        work: 2 * 1024 * 1024,
    };
    let limits = flow_model::Limits {
        bytes: 16 * 1024 * 1024,
        depth: parser.depth,
        nodes: 32 * 1024,
        integer_digits: 4096,
    };
    let (mut root, mut budget, _) = document::construct_admitted(
        source,
        parser,
        limits.integer_digits,
        limits.bytes,
        limits.nodes,
    )
    .map_err(failure)?;
    if matches!(projection, Projection::Ordinary(_)) {
        merge_fragments(&mut root)
            .map_err(|error| failure(document::anchor_error(&root, error, &mut budget)))?;
    }
    let response_bytes = budget.remaining.min(512 * 1024);
    let report =
        asset_authoring::render(&root, &mut budget, response_bytes, limits, Some(projection))
            .map_err(|error| failure(document::anchor_error(&root, error, &mut budget)))?;
    if report.len() > budget.remaining {
        return Err(failure(asset_authoring::fail(&root, "RESOURCE_LIMIT")));
    }
    Ok(report)
}

pub(crate) fn named_python(name: &str) -> bool {
    name.len() <= 64
        && !name.contains('.')
        && flow_model::prepared_project::python_module(name)
        && !python_keyword(name)
}

fn python_keyword(name: &str) -> bool {
    matches!(
        name,
        "False"
            | "None"
            | "True"
            | "and"
            | "as"
            | "assert"
            | "async"
            | "await"
            | "break"
            | "class"
            | "continue"
            | "def"
            | "del"
            | "elif"
            | "else"
            | "except"
            | "finally"
            | "for"
            | "from"
            | "global"
            | "if"
            | "import"
            | "in"
            | "is"
            | "lambda"
            | "nonlocal"
            | "not"
            | "or"
            | "pass"
            | "raise"
            | "return"
            | "try"
            | "while"
            | "with"
            | "yield"
            | "__debug__"
    )
}

/// Longest retry delay and delay cap: the execution engine's 30 days.
pub(crate) const MAX_RETRY_DELAY_MS: u64 = 30 * 24 * 3_600_000;
/// Most retries after the first attempt: the execution engine's budget.
pub(crate) const MAX_RETRIES: u64 = 10_000;

/// Project only the literal retry fields in the ordinary task declaration,
/// in the execution engine's range; each out-of-range key has its own code.
/// Omit defaults just as the Python declaration parser does.
pub(crate) fn retry_policy(node: &Node) -> Result<Value, Error> {
    let fields = asset_authoring::fields(
        node,
        &[
            "delay_ms",
            "max_retries",
            "backoff",
            "max_delay_ms",
            "jitter",
            "on",
        ],
        &["delay_ms"],
    )?;
    let bounded_integer = |value: &Node, max: u64, code: &'static str| {
        if let Kind::Scalar(Scalar::Int(integer)) = &value.kind
            && let Ok(number) = integer.parse::<u64>()
            && (1..=max).contains(&number)
        {
            return Ok(number);
        }
        Err(asset_authoring::fail(value, code))
    };
    let delay = bounded_integer(
        &fields["delay_ms"].node,
        MAX_RETRY_DELAY_MS,
        "RETRY_DELAY_RANGE",
    )?;
    let mut policy = json!({"delay_ms": delay});
    if let Some(count) = fields.get("max_retries") {
        let count = bounded_integer(&count.node, MAX_RETRIES, "RETRY_MAX_RETRIES_RANGE")?;
        if count != 1 {
            policy["max_retries"] = json!(count);
        }
    }
    if let Some(backoff) = fields.get("backoff") {
        match &backoff.node.kind {
            Kind::Scalar(Scalar::Text(value)) if value == "fixed" => (),
            Kind::Scalar(Scalar::Text(value)) if value == "exponential" => {
                policy["backoff"] = json!("exponential");
            }
            _ => {
                return Err(asset_authoring::fail(
                    &backoff.node,
                    "YAML_INVALID_RETRY_POLICY",
                ));
            }
        }
    }
    if let Some(cap) = fields.get("max_delay_ms") {
        let cap = bounded_integer(&cap.node, MAX_RETRY_DELAY_MS, "RETRY_MAX_DELAY_RANGE")?;
        policy["max_delay_ms"] = json!(cap);
    }
    if let Some(jitter) = fields.get("jitter") {
        let fraction = match &jitter.node.kind {
            Kind::Scalar(Scalar::Int(integer)) => integer.parse::<u8>().ok().map(f64::from),
            Kind::Scalar(Scalar::Float(bits)) => Some(f64::from_bits(*bits)),
            _ => None,
        }
        .filter(|fraction| jitter_permille(*fraction).is_some())
        .ok_or_else(|| asset_authoring::fail(&jitter.node, "RETRY_JITTER_RANGE"))?;
        if fraction != 0.0 {
            policy["jitter"] = json!(fraction);
        }
    }
    if let Some(on) = fields.get("on") {
        // Shape only, sorted as the Python declaration parser writes it;
        // the SDK refuses a bare name that is no builtin exception.
        let names = match &on.node.kind {
            Kind::List(items) => items
                .iter()
                .map(|item| match &item.kind {
                    Kind::Scalar(Scalar::Text(name)) if valid_error_name(name) => {
                        Some(name.clone())
                    }
                    _ => None,
                })
                .collect::<Option<std::collections::BTreeSet<_>>>()
                .filter(|names| {
                    (1..=MAX_RETRY_ERRORS).contains(&names.len()) && names.len() == items.len()
                }),
            _ => None,
        }
        .ok_or_else(|| asset_authoring::fail(&on.node, "RETRY_ON_NAME"))?;
        policy["on"] = json!(names);
    }
    Ok(policy)
}

/// Most exception types a retry's `on` list names: the engine's class bound.
pub(crate) const MAX_RETRY_ERRORS: usize = 32;

/// A retry `on` name's shape: dotted ASCII identifiers, at most 128 bytes,
/// not spelled through `builtins` (a builtin is named bare).
fn valid_error_name(name: &str) -> bool {
    name.len() <= 128
        && !name.starts_with("builtins.")
        && name.split('.').all(|part| {
            part.bytes()
                .next()
                .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
                && part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                && !python_keyword(part)
        })
}

/// Thousandths of a jitter fraction from 0 to 1 in steps of 0.001; the
/// Python declaration parser and the plan reader use the same arithmetic.
pub(crate) fn jitter_permille(fraction: f64) -> Option<u16> {
    let scaled = fraction * 1000.0;
    let permille = scaled.round();
    ((0.0..=1000.0).contains(&permille) && (scaled - permille).abs() <= 1e-9)
        .then_some(permille as u16)
}

/// Canonical once-only scopes: one mapping or a list of one to eight
/// distinct, non-overlapping `{asset, partition?}` mappings of native keys.
pub(crate) fn once_scopes(node: &Node) -> Result<Value, Error> {
    let invalid = |node: &Node| asset_authoring::fail(node, "YAML_INVALID_ONCE");
    let items: Vec<&Node> = match &node.kind {
        Kind::List(items) => items.iter().collect(),
        _ => vec![node],
    };
    if !(1..=8).contains(&items.len()) {
        return Err(invalid(node));
    }
    let mut scopes = Vec::new();
    for item in items {
        let fields = asset_authoring::fields(item, &["asset", "partition"], &["asset"])?;
        let key = |entry: &crate::document::Entry| {
            asset_authoring::text(&entry.node)
                .ok()
                .filter(|text| flow_model::native_task::valid_key(text))
                .map(str::to_owned)
                .ok_or_else(|| invalid(&entry.node))
        };
        let asset = key(&fields["asset"])?;
        let partition = fields.get("partition").map(key).transpose()?;
        scopes.push((asset, partition));
    }
    scopes.sort();
    for (index, (asset, partition)) in scopes.iter().enumerate() {
        if scopes[..index].iter().any(|(other, slice)| {
            other == asset && (slice.is_none() || partition.is_none() || slice == partition)
        }) {
            return Err(invalid(node));
        }
    }
    Ok(Value::Array(
        scopes
            .into_iter()
            .map(|(asset, partition)| match partition {
                Some(partition) => json!({"asset": asset, "partition": partition}),
                None => json!({"asset": asset}),
            })
            .collect(),
    ))
}

/// Recorded `rflow run` asset outputs: a list of one to sixteen distinct
/// native asset keys (canonically sorted) and optional named checks mapping
/// an identifier to a declared key or to `{asset, severity}` with severity
/// `error` (the omitted default) or `warn`.
pub(crate) fn recorded_assets(
    node: &Node,
    checks: Option<&Node>,
) -> Result<(Value, Option<Value>), Error> {
    let invalid = |node: &Node| asset_authoring::fail(node, "YAML_INVALID_RECORDED_ASSETS");
    let Kind::List(items) = &node.kind else {
        return Err(invalid(node));
    };
    if !(1..=16).contains(&items.len()) {
        return Err(invalid(node));
    }
    let mut assets = BTreeSet::new();
    for item in items {
        let key = asset_authoring::text(item).map_err(|_| invalid(item))?;
        if flow_model::result_bundle::asset_key_id(key).is_err()
            || !key.contains(':')
            || !assets.insert(key.to_owned())
        {
            return Err(invalid(item));
        }
    }
    let Some(checks) = checks else {
        return Ok((json!(assets), None));
    };
    let Kind::Map(entries) = &checks.kind else {
        return Err(invalid(checks));
    };
    if !(1..=16).contains(&entries.len()) {
        return Err(invalid(checks));
    }
    let mut declared = Map::new();
    for (name, entry) in entries {
        if !named_python(name) {
            return Err(invalid(&entry.node));
        }
        let check = match &entry.node.kind {
            Kind::Map(_) => {
                let fields =
                    asset_authoring::fields(&entry.node, &["asset", "severity"], &["asset"])?;
                let asset = asset_authoring::text(&fields["asset"].node)?;
                match fields
                    .get("severity")
                    .map(|severity| asset_authoring::text(&severity.node))
                    .transpose()?
                {
                    None | Some("error") => json!({"asset": asset}),
                    Some("warn") => json!({"asset": asset, "severity": "warn"}),
                    Some(_) => return Err(invalid(&entry.node)),
                }
            }
            _ => json!({"asset": asset_authoring::text(&entry.node)?}),
        };
        if !check["asset"]
            .as_str()
            .is_some_and(|asset| assets.contains(asset))
            || declared.insert(name.clone(), check).is_some()
        {
            return Err(invalid(&entry.node));
        }
    }
    Ok((json!(assets), Some(Value::Object(declared))))
}

pub(crate) fn deadline_at_ms(node: &Node) -> Result<i64, Error> {
    if let Kind::Scalar(Scalar::Int(integer)) = &node.kind
        && let Ok(timestamp) = integer.parse::<i64>()
        && timestamp > 0
    {
        return Ok(timestamp);
    }
    Err(asset_authoring::fail(node, "YAML_INVALID_DEADLINE"))
}

pub(crate) fn infer_inputs(node: &Node) -> Result<bool, Error> {
    match node.kind {
        Kind::Scalar(Scalar::Bool(value)) => Ok(value),
        _ => Err(asset_authoring::fail(node, "YAML_INVALID_INFER_INPUTS")),
    }
}

pub(crate) fn output_codec(node: &Node) -> Result<Value, Error> {
    let invalid = |node| asset_authoring::fail(node, "YAML_INVALID_OUTPUT_CODEC");
    let fields = match &node.kind {
        Kind::Map(_) => Some(asset_authoring::fields(
            node,
            &["id", "version", "max_bytes", "module"],
            &["id"],
        )?),
        Kind::Scalar(Scalar::Text(_)) => None,
        _ => return Err(invalid(node)),
    };
    let id = fields.as_ref().map_or(node, |fields| &fields["id"].node);
    let codec_id = match &id.kind {
        Kind::Scalar(Scalar::Text(name)) => match name.as_str() {
            "json" => CodecId::Json,
            "pickle" => CodecId::Pickle,
            "custom" if fields.is_some() => CodecId::Custom,
            _ => return Err(invalid(id)),
        },
        _ => return Err(invalid(id)),
    };
    let mut codec = ObjectCodec {
        id: codec_id,
        version: 1,
        max_bytes: DEFAULT_OBJECT_BYTES,
        module: None,
    };
    if let Some(fields) = &fields {
        if let Some(version) = fields.get("version") {
            let Kind::Scalar(Scalar::Int(n)) = &version.node.kind else {
                return Err(invalid(&version.node));
            };
            codec.version = n.parse().map_err(|_| invalid(&version.node))?;
            if codec.version == 0 || (codec.id != CodecId::Custom && codec.version != 1) {
                return Err(invalid(&version.node));
            }
        }
        if let Some(max_bytes) = fields.get("max_bytes") {
            let Kind::Scalar(Scalar::Int(n)) = &max_bytes.node.kind else {
                return Err(invalid(&max_bytes.node));
            };
            codec.max_bytes = n.parse().map_err(|_| invalid(&max_bytes.node))?;
            if !(1..=MAX_OBJECT_BYTES).contains(&codec.max_bytes) {
                return Err(invalid(&max_bytes.node));
            }
        }
        let module = fields.get("module");
        if let Some(module) = module {
            let Kind::Scalar(Scalar::Text(name)) = &module.node.kind else {
                return Err(invalid(&module.node));
            };
            codec.module = Some(name.clone());
        }
        if !codec.is_valid() {
            return Err(invalid(module.map_or(id, |field| &field.node)));
        }
    }
    serde_json::to_value(codec).map_err(|_| asset_authoring::fail(node, "INVALID_FRONTEND_REPORT"))
}

const MAX_NAMED_SLOTS: usize = 64;

pub(crate) fn named_outputs(node: &Node) -> Result<Value, Error> {
    let Kind::Map(outputs) = &node.kind else {
        return Err(asset_authoring::fail(node, "YAML_EXPECTED_MAPPING"));
    };
    // The execution engine's `max_output_slots`: one to 64 named slots,
    // each with its own codec (the Python `@task(outputs=...)` bound).
    if !(1..=MAX_NAMED_SLOTS).contains(&outputs.len()) {
        return Err(asset_authoring::fail(
            node,
            "UNSUPPORTED_YAML_IMPLEMENTATION",
        ));
    }
    let mut slots = Map::new();
    for (name, output) in outputs {
        if !named_python(name) || name == "result" {
            return Err(asset_authoring::at_key(
                output,
                "UNSUPPORTED_IDENTIFIER_PROFILE",
            ));
        }
        let fields = asset_authoring::fields(&output.node, &["codec"], &["codec"])?;
        let descriptor = &fields["codec"].node;
        slots.insert(name.clone(), output_codec(descriptor)?);
    }
    Ok(Value::Object(slots))
}

/// Report members read from the document root beside the producers.
pub(crate) struct Declared {
    pub(crate) task_origins: Map<String, Value>,
    /// The root `assets:` roles, if the document declares any.
    pub(crate) assets: Option<Map<String, Value>>,
}

pub(crate) fn project(
    producers: &Node,
    dag: &str,
    source: &str,
    lowered: Vec<Value>,
    declared: Declared,
    budget: &mut Budget,
    bytes: usize,
) -> Result<String, Error> {
    let Declared {
        task_origins,
        assets,
    } = declared;
    let fail = |code| asset_authoring::fail(producers, code);
    let invalid = || fail("INVALID_FRONTEND_REPORT");
    let mut tasks = Vec::with_capacity(lowered.len());
    let mut pending = BTreeMap::new();
    let mut dependents: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    let mut ready = Vec::new();
    for producer in &lowered {
        let name = producer["path"].as_str().ok_or_else(invalid)?;
        let mut inputs = BTreeMap::new();
        let mut input_slots = BTreeMap::new();
        let mut incoming = BTreeSet::new();
        for (parameter, binding) in producer["bindings"].as_object().ok_or_else(invalid)? {
            let upstream = binding["task_path"].as_str().ok_or_else(invalid)?;
            let slot = binding["output_name"].as_str().ok_or_else(invalid)?;
            inputs.insert(parameter, upstream);
            if slot != "result" {
                input_slots.insert(parameter, slot);
            }
            incoming.insert(upstream);
        }
        let mut task = json!({"name":name,"inputs":inputs});
        // A producer may name another producer's callable: the function
        // then backs several tasks.
        let function = producer["callable"].as_str().ok_or_else(invalid)?;
        if function != name {
            task["function"] = json!(function);
        }
        if let Some(infer) = producer.get("infer_inputs") {
            task["infer_inputs"] = infer.clone();
        }
        if !input_slots.is_empty() {
            task["input_slots"] = json!(input_slots);
        }
        if let Some(outputs) = producer.get("named_outputs") {
            task["named_outputs"] = outputs.clone();
        }
        if let Some(retry) = producer.get("retry") {
            task["retry"] = retry.clone();
        }
        if let Some(loss_policy) = producer.get("loss_policy") {
            task["loss_policy"] = loss_policy.clone();
        }
        if let Some(once) = producer.get("once") {
            task["once"] = once.clone();
        }
        if let Some(deadline) = producer.get("deadline_at_ms") {
            task["deadline_at_ms"] = deadline.clone();
        }
        if let Some(codec) = producer.get("output_codec") {
            task["output_codec"] = codec.clone();
        }
        if let Some(assets) = producer.get("record_assets") {
            task["assets"] = assets.clone();
            task["record_assets"] = true.into();
        }
        if let Some(subset) = producer.get("subsettable") {
            task["subsettable"] = subset.clone();
        }
        if let Some(checks) = producer.get("checks") {
            task["checks"] = checks.clone();
        }
        if let Some(deferral) = producer.get("deferral") {
            task["deferral"] = deferral.clone();
        }
        if let Some(bind) = producer.get("bind") {
            task["bind"] = bind.clone();
        }
        if let Some(ports) = producer.get("ports") {
            task["ports"] = ports.clone();
        }
        if let Some(source) = producer.get("source") {
            task["source"] = source.clone();
        }
        for field in ["order", "gate"] {
            if let Some(value) = producer.get(field) {
                task[field] = value.clone();
            }
        }
        // Omit the established default, including explicit YAML all_success.
        if let Some(rule @ ("all_done" | "on_success" | "on_failure")) =
            producer["trigger_rule"].as_str()
        {
            task["trigger_rule"] = json!(rule);
        }
        let after = producer["after"].as_array().ok_or_else(invalid)?;
        if !after.is_empty() {
            let mut names = BTreeSet::new();
            for item in after {
                let upstream = item.as_str().ok_or_else(invalid)?;
                names.insert(upstream);
                incoming.insert(upstream);
            }
            task["after"] = json!(names);
        }
        if incoming.is_empty() {
            ready.push(name);
        }
        pending.insert(name, incoming.len());
        for upstream in incoming {
            dependents.entry(upstream).or_default().push(name);
        }
        tasks.push(task);
    }
    while let Some(name) = ready.pop() {
        pending.remove(name);
        for dependent in dependents.remove(name).unwrap_or_default() {
            budget.charge(1).map_err(fail)?;
            let degree = pending.get_mut(dependent).ok_or_else(invalid)?;
            *degree -= 1;
            if *degree == 0 {
                ready.push(dependent);
            }
        }
    }
    if let Some((name, _)) = pending.first_key_value() {
        let Kind::Map(entries) = &producers.kind else {
            return Err(invalid());
        };
        return Err(asset_authoring::at_key(
            &entries[*name],
            "YAML_CONTROL_CYCLE",
        ));
    }
    budget.charge(source.len()).map_err(fail)?;
    let mut report = json!({"version":1,"dag_id":dag,"source_sha256":blob_digest(source.as_bytes()),
        "tasks":tasks,"task_origins":{"coverage":"TASK_KEY_ANCHOR","paths":task_origins}});
    // Present only when declared, so a DAG without asset roles reports the
    // same bytes as before.
    if let Some(assets) = assets.filter(|assets| !assets.is_empty()) {
        report["assets"] = Value::Object(assets);
    }
    let encoded = serde_json::to_string(&report).map_err(|_| invalid())?;
    if encoded.len() > bytes {
        return Err(fail("RESOURCE_LIMIT"));
    }
    Ok(encoded)
}
