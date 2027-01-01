//! Structural columns in YAML: the `assets:` block (asset roles) of an
//! ordinary DAG, of its fragments and of a separate `--assets` file, and a
//! producer's `bind:` (parameter to asset).
//!
//! ```yaml
//! assets:
//!   "dw:dim_customer":
//!     roles:
//!       key: customer_id
//!       valid_from: [valid_from]
//!     description: One row per customer version.   # optional, descriptive only
//!     owners: [team:crm, {name: user:jdoe, type: MAINTAINER}]
//!     tags: [pii, {tier: gold}]
//!     dataset: {namespace: "s3://lake", name: dim_customer/}   # optional
//!   "sales:daily":
//!     partitions: {daily: {timezone: America/New_York}}   # optional
//!     start: 2024-01-01
//! producers:
//!   load:
//!     callable: tasks.load
//!     bind:
//!       target: "dw:dim_customer"          # or {asset: ..., uses: {match: key}}
//! ```
//!
//! Passive: this reads declarations only. Which asset a binding names, and
//! whether a used role is declared, is checked when the plan is lowered,
//! where declarations from Python, YAML and an assets file meet. Every key
//! of an asset entry is optional. `description`, `owners`, `tags` and
//! `dataset` are reported as written; the SDK checks their shapes with the same function
//! that checks `asset(...)`, so both name the asset and the key alike.
use crate::{
    Failure, Limits,
    asset_authoring::{at_key, conflicting_keys, fail, fields, text},
    document::{self, Entry, Error, Kind, Node},
};
use flow_model::identity::blob_digest;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

const MAX_ASSETS: usize = 64;
const MAX_ROLES: usize = 32;
const MAX_ROLE_COLUMNS: usize = 16;
const MAX_COLUMN_BYTES: usize = 256;
const MAX_BINDINGS: usize = 64;
const USE_CLAUSES: [&str; 6] = ["filter", "group", "match", "order", "requires", "write"];
const SOURCE_BYTES: usize = crate::YAML_SOURCE_BYTES;
const DIAGNOSTIC_BYTES: usize = 16 * 1024;

fn identifier(name: &str) -> bool {
    let mut bytes = name.bytes();
    name.len() <= 64
        && bytes
            .next()
            .is_some_and(|first| first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

pub(crate) fn asset_key(key: &str) -> bool {
    key.len() <= 128
        && key.split_once(':').is_some_and(|(namespace, path)| {
            identifier(namespace) && path.split('/').all(identifier)
        })
}

fn column(name: &str) -> bool {
    !name.is_empty() && name.len() <= MAX_COLUMN_BYTES && !name.chars().any(char::is_control)
}

/// One text or a nonempty list of texts.
fn names<'a>(node: &'a Node, code: &'static str) -> Result<Vec<&'a str>, Error> {
    match &node.kind {
        Kind::List(items) if !items.is_empty() => items
            .iter()
            .map(|item| text(item).map_err(|_| fail(item, code)))
            .collect(),
        Kind::List(_) => Err(fail(node, code)),
        _ => Ok(vec![text(node).map_err(|_| fail(node, code))?]),
    }
}

/// The descriptive keys of an asset entry, reported as written.
const METADATA: [&str; 4] = ["description", "owners", "tags", "dataset"];

/// The partition keys of an asset entry, reported as written:
/// `partitions` (a domain such as `daily` or `{static: [us, eu]}`) and the
/// asset's extent in it.
const PARTITIONS: [&str; 5] = ["partitions", "start", "end", "exclude", "include-open"];

/// A node as plain JSON: texts, lists and mappings as read, other scalars
/// as their JSON values, so the SDK can say which entry has the wrong shape.
pub(crate) fn plain(node: &Node) -> Value {
    use crate::typed_scalar::Scalar;
    match &node.kind {
        Kind::Scalar(Scalar::Text(text)) => json!(text),
        Kind::Scalar(Scalar::Bool(value)) => json!(value),
        Kind::Scalar(Scalar::Int(digits)) => digits
            .parse::<i64>()
            .map_or_else(|_| json!(digits), |value| json!(value)),
        Kind::Scalar(Scalar::Float(bits)) => json!(f64::from_bits(*bits)),
        Kind::Scalar(Scalar::Null) => Value::Null,
        Kind::List(items) => Value::Array(items.iter().map(plain).collect()),
        Kind::Map(entries) => Value::Object(
            entries
                .iter()
                .map(|(key, entry)| (key.clone(), plain(&entry.node)))
                .collect(),
        ),
    }
}

/// Merge one `assets:` mapping into another. A key declared twice is
/// `DUPLICATE_ASSET_STRUCTURE`, naming both places, even when equal.
pub(crate) fn merge(into: &mut BTreeMap<String, Entry>, from: Entry) -> Result<(), Error> {
    let Kind::Map(entries) = from.node.kind else {
        return Err(fail(&from.node, "YAML_EXPECTED_MAPPING"));
    };
    for (key, entry) in entries {
        if let Some(first) = into.get(&key) {
            return Err(conflicting_keys(first, &entry, "DUPLICATE_ASSET_STRUCTURE"));
        }
        into.insert(key, entry);
    }
    Ok(())
}

/// The declared roles of an `assets:` mapping:
/// `{key: {"roles": {role: [column, ...]}, "line": L, "column": C}}`, with
/// `description`, `owners` and `tags` as written when declared.
pub(crate) fn assets(node: &Node) -> Result<Map<String, Value>, Error> {
    let Kind::Map(entries) = &node.kind else {
        return Err(fail(node, "YAML_EXPECTED_MAPPING"));
    };
    if entries.len() > MAX_ASSETS {
        return Err(fail(node, "RESOURCE_LIMIT"));
    }
    let mut out = Map::new();
    for (key, entry) in entries {
        if !asset_key(key) {
            return Err(at_key(entry, "INVALID_ASSET_STRUCTURE"));
        }
        let declaration = fields(
            &entry.node,
            &[
                "roles",
                "description",
                "owners",
                "tags",
                "dataset",
                "order",
                "partitions",
                "start",
                "end",
                "exclude",
                "include-open",
            ],
            &[],
        )?;
        let empty = BTreeMap::new();
        let roles = match declaration.get("roles").map(|roles| &roles.node) {
            None => &empty,
            Some(Node {
                kind: Kind::Map(roles),
                ..
            }) if roles.len() <= MAX_ROLES => roles,
            Some(roles_node) => return Err(fail(roles_node, "INVALID_ASSET_STRUCTURE")),
        };
        let mut declared = Map::new();
        for (role, columns) in roles {
            if !identifier(role) {
                return Err(at_key(columns, "INVALID_ASSET_STRUCTURE"));
            }
            let listed = names(&columns.node, "INVALID_ASSET_STRUCTURE")?;
            if listed.len() > MAX_ROLE_COLUMNS
                || listed.iter().any(|name| !column(name))
                || (1..listed.len()).any(|at| listed[..at].contains(&listed[at]))
            {
                return Err(fail(&columns.node, "INVALID_ASSET_STRUCTURE"));
            }
            declared.insert(role.clone(), json!(listed));
        }
        let mut reported = json!({
            "roles": declared,
            "line": entry.key_origin.line.to_string(),
            "column": entry.key_origin.column.to_string(),
        });
        // `order` and the partition declaration pass through as written,
        // like the descriptive fields; the Python planner checks them.
        for name in METADATA.iter().chain(&PARTITIONS).chain(&["order"]) {
            if let Some(value) = declaration.get(*name) {
                reported[*name] = plain(&value.node);
            }
        }
        out.insert(key.clone(), reported);
    }
    Ok(out)
}

/// A producer's `bind:`: `{parameter: {"asset": key, "uses"?: {clause: [role, ...]}}}`
/// with each role list sorted and unique.
pub(crate) fn bind(node: &Node) -> Result<Value, Error> {
    let Kind::Map(entries) = &node.kind else {
        return Err(fail(node, "YAML_EXPECTED_MAPPING"));
    };
    if entries.is_empty() || entries.len() > MAX_BINDINGS {
        return Err(fail(node, "INVALID_ASSET_BINDING"));
    }
    let mut out = Map::new();
    for (parameter, entry) in entries {
        if !crate::ordinary_yaml::named_python(parameter) {
            return Err(at_key(entry, "UNSUPPORTED_IDENTIFIER_PROFILE"));
        }
        let (key_node, uses) = match &entry.node.kind {
            Kind::Map(_) => {
                let long = fields(&entry.node, &["asset", "uses"], &["asset"])?;
                (&long["asset"].node, long.get("uses").map(|uses| &uses.node))
            }
            _ => (&entry.node, None),
        };
        let key = text(key_node).map_err(|_| fail(key_node, "INVALID_ASSET_BINDING"))?;
        if !asset_key(key) {
            return Err(fail(key_node, "INVALID_ASSET_BINDING"));
        }
        let mut binding = json!({"asset": key});
        if let Some(uses) = uses {
            let Kind::Map(clauses) = &uses.kind else {
                return Err(fail(uses, "INVALID_ASSET_BINDING"));
            };
            if clauses.is_empty() {
                return Err(fail(uses, "INVALID_ASSET_BINDING"));
            }
            let mut said = Map::new();
            for (clause, roles) in clauses {
                if !USE_CLAUSES.contains(&clause.as_str()) {
                    return Err(at_key(roles, "INVALID_ASSET_BINDING"));
                }
                let mut listed = names(&roles.node, "INVALID_ASSET_BINDING")?;
                if listed.iter().any(|role| !identifier(role)) {
                    return Err(fail(&roles.node, "INVALID_ASSET_BINDING"));
                }
                listed.sort_unstable();
                listed.dedup();
                said.insert(clause.clone(), json!(listed));
            }
            binding["uses"] = Value::Object(said);
        }
        out.insert(parameter.clone(), binding);
    }
    Ok(Value::Object(out))
}

/// Validate an `--assets` file (`schema_version: 1` is optional) and return
/// `{"version":1,"source_sha256":...,"assets":{...}}`. Passive, like the DAG
/// parser: it reads no other file and grants no execution authority.
pub fn validate_assets_yaml(source: &str) -> Result<String, Failure> {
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
    let (root, mut budget, _) =
        document::construct_admitted(source, parser, 4096, 16 * 1024 * 1024, 32 * 1024)
            .map_err(failure)?;
    let anchored =
        |error: Error, budget: &mut _| failure(document::anchor_error(&root, error, budget));
    let report = (|| {
        let root_fields = fields(&root, &["schema_version", "assets"], &["assets"])?;
        if let Some(version) = root_fields.get("schema_version")
            && !matches!(
                &version.node.kind,
                Kind::Scalar(crate::typed_scalar::Scalar::Int(value)) if value == "1"
            )
        {
            return Err(fail(&version.node, "UNSUPPORTED_YAML_SCHEMA_VERSION"));
        }
        let declared = assets(&root_fields["assets"].node)?;
        if declared.is_empty() {
            return Err(fail(&root_fields["assets"].node, "INVALID_ASSET_STRUCTURE"));
        }
        Ok(json!({
            "version": 1,
            "source_sha256": blob_digest(source.as_bytes()),
            "assets": declared,
        })
        .to_string())
    })()
    .map_err(|error| anchored(error, &mut budget))?;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_assets_file_reports_roles_with_their_lines() {
        let report = validate_assets_yaml(
            "schema_version: 1\nassets:\n  \"dw:dim_customer\":\n    roles:\n      key: customer_id\n      valid_from: [valid_from, loaded_at]\n",
        )
        .unwrap();
        let report: Value = serde_json::from_str(&report).unwrap();
        assert_eq!(
            report["assets"]["dw:dim_customer"],
            json!({"roles": {"key": ["customer_id"], "valid_from": ["valid_from", "loaded_at"]},
                   "line": "3", "column": "3"})
        );
    }

    #[test]
    fn descriptive_fields_are_reported_as_written_and_roles_are_optional() {
        let report = validate_assets_yaml(
            "assets:\n  \"dw:orders\":\n    description: |\n      One row per order.\n    owners: [team:sales, {name: user:jdoe, type: MAINTAINER}]\n    tags: [pii, {tier: gold}, 3]\n    dataset: {namespace: \"s3://lake\", name: orders/part-0.json}\n",
        )
        .unwrap();
        let report: Value = serde_json::from_str(&report).unwrap();
        assert_eq!(
            report["assets"]["dw:orders"],
            json!({"roles": {}, "line": "2", "column": "3",
                   "description": "One row per order.\n",
                   "owners": ["team:sales", {"name": "user:jdoe", "type": "MAINTAINER"}],
                   "tags": ["pii", {"tier": "gold"}, 3],
                   "dataset": {"namespace": "s3://lake", "name": "orders/part-0.json"}})
        );
        // Without them, an entry reports what it did before.
        let report = validate_assets_yaml("assets:\n  \"dw:x\":\n    roles: {key: a}\n").unwrap();
        let report: Value = serde_json::from_str(&report).unwrap();
        assert_eq!(
            report["assets"]["dw:x"],
            json!({"roles": {"key": ["a"]}, "line": "2", "column": "3"})
        );
    }

    #[test]
    fn invalid_roles_are_refused_by_code() {
        for (source, code) in [
            (
                "assets:\n  nokey:\n    roles: {key: a}\n",
                "INVALID_ASSET_STRUCTURE",
            ),
            (
                "assets:\n  \"dw:x\":\n    roles: {key: []}\n",
                "INVALID_ASSET_STRUCTURE",
            ),
            (
                "assets:\n  \"dw:x\":\n    roles: {key: [a, a]}\n",
                "INVALID_ASSET_STRUCTURE",
            ),
            (
                "assets:\n  \"dw:x\":\n    roles: {9key: a}\n",
                "INVALID_ASSET_STRUCTURE",
            ),
            (
                "assets:\n  \"dw:x\":\n    columns: {key: a}\n",
                "YAML_UNKNOWN_FIELD",
            ),
            (
                "schema_version: 2\nassets:\n  \"dw:x\":\n    roles: {key: a}\n",
                "UNSUPPORTED_YAML_SCHEMA_VERSION",
            ),
        ] {
            assert_eq!(
                validate_assets_yaml(source).unwrap_err().code,
                code,
                "{source}"
            );
        }
    }
}
