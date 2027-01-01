//! Structural columns: which columns of an asset fill which role, and which
//! task parameters receive a view of that structure.
//!
//! A role names what a column does (`key`, `version`, `valid_from`, ...); the
//! vocabulary is open. An asset's structure maps each declared role to its
//! columns, opaque exact strings. A binding hands one task parameter a view
//! of one asset's structure and may say which roles the task uses for what
//! (`match`, `filter`, `order`, `group`, `write`, `requires`). The kernel
//! stores both with the plan revision and checks them; it never reads data.
//!
//! An asset may also say, optionally, what it is and who owns it: a
//! `description`, `owners` and `tags`, and which physical dataset it is, a
//! `dataset` (an OpenLineage namespace and name, such as a bucket and key,
//! that the task code does not otherwise state). They are descriptive only:
//! nothing is scheduled, checked or recomputed from them, and a task's
//! definition covers its bound assets' roles, not these fields. Each is
//! absent from the stored document unless declared, so a plan without them
//! keeps its revision; declaring or changing one is a new revision.
//!
//! The structure holds every asset some task binds, and every asset some
//! task produces that declares one of these fields.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Most roles one asset declares.
pub const MAX_ROLES: usize = 32;
/// Most columns one role names.
pub const MAX_ROLE_COLUMNS: usize = 16;
/// Longest column name, in bytes.
pub const MAX_COLUMN_BYTES: usize = 256;
/// Longest asset key, in bytes.
pub const MAX_ASSET_KEY_BYTES: usize = 128;
/// Longest role or parameter name, in bytes.
pub const MAX_NAME_BYTES: usize = 64;
/// Most bound parameters one task declares.
pub const MAX_BINDINGS: usize = 64;
/// What a task may say it uses a role for.
pub const USE_CLAUSES: [&str; 6] = ["filter", "group", "match", "order", "requires", "write"];
/// Longest asset description, in bytes.
pub const MAX_DESCRIPTION_BYTES: usize = 4096;
/// Most owners one asset declares.
pub const MAX_OWNERS: usize = 16;
/// Most tags one asset declares.
pub const MAX_TAGS: usize = 32;
/// Longest owner name, tag key or tag value, in bytes.
pub const MAX_LABEL_BYTES: usize = 256;
/// Longest owner type, in bytes.
pub const MAX_OWNER_TYPE_BYTES: usize = 64;
/// Longest physical dataset namespace, in bytes.
pub const MAX_DATASET_NAMESPACE_BYTES: usize = 256;
/// Longest physical dataset name, in bytes (an S3 object key's bound).
pub const MAX_DATASET_NAME_BYTES: usize = 1024;
/// Namespaces the OpenLineage export gives RustFlow's own jobs, values and
/// assets: a declared dataset never names one.
pub const RESERVED_DATASET_NAMESPACES: [&str; 2] = ["rflow://", "rflow-value://"];

/// The roles of one asset: role name to its columns, in declared order;
/// and what the asset is and who owns it, when declared.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssetStructure {
    pub roles: BTreeMap<String, Vec<String>>,
    /// What the asset holds, as its author wrote it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Who owns the asset, in declared order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub owners: Vec<AssetOwner>,
    /// Labels of the asset, in declared order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<AssetTag>,
    /// The physical dataset the asset is, as its author names it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dataset: Option<PhysicalDataset>,
}

impl AssetStructure {
    /// Whether any descriptive field is declared.
    pub fn is_described(&self) -> bool {
        self.description.is_some()
            || !self.owners.is_empty()
            || !self.tags.is_empty()
            || self.dataset.is_some()
    }
}

/// The physical dataset an asset is, as OpenLineage identifies datasets: a
/// namespace (`s3://bucket`, `postgres://host:5432`) and a name within it
/// (`orders/2026/part-0.parquet`, `db.schema.table`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PhysicalDataset {
    pub namespace: String,
    pub name: String,
}

/// One owner of an asset, as in the OpenLineage ownership facet: a name
/// (`team:data`, `user:jdoe`) and, optionally, the kind of ownership.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssetOwner {
    pub name: String,
    #[serde(default, rename = "type", skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
}

/// One tag of an asset: a key alone (`pii`) or a key and its value
/// (`tier: gold`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssetTag {
    pub key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
}

/// Where a binding's `uses` came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum UsesOrigin {
    /// The task's own code: a `Uses(...)` annotation or the decorator.
    Python,
    /// The YAML manifest's `bind` entry.
    Yaml,
    /// Nobody said which roles the task uses.
    None,
}

impl UsesOrigin {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Python => "python",
            Self::Yaml => "yaml",
            Self::None => "none",
        }
    }
}

/// One task parameter that receives a view of one asset's structure.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssetBinding {
    pub parameter: String,
    pub asset: String,
    /// Clause (`match`, `order`, ...) to the roles it uses, each list
    /// strictly ascending. Empty when nobody said.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub uses: BTreeMap<String, Vec<String>>,
    pub uses_origin: UsesOrigin,
}

/// The structure part of a plan revision. Empty for a plan that declares
/// none, and then absent from the stored document, so such a plan keeps the
/// revision it had before structural columns existed.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Structure {
    /// Asset key to its roles. Only assets some task binds.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub assets: BTreeMap<String, AssetStructure>,
    /// Task key to its bindings, strictly ascending by parameter.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub bindings: BTreeMap<String, Vec<AssetBinding>>,
}

impl Structure {
    pub fn is_empty(&self) -> bool {
        self.assets.is_empty() && self.bindings.is_empty()
    }

    /// A task's bindings, if it has any.
    pub fn of(&self, task: &str) -> &[AssetBinding] {
        self.bindings.get(task).map_or(&[], Vec::as_slice)
    }
}

/// `namespace:path[/part...]`, each part an ASCII identifier of at most 64
/// bytes, at most 128 bytes in all.
pub fn valid_asset_key(key: &str) -> bool {
    key.len() <= MAX_ASSET_KEY_BYTES
        && key.split_once(':').is_some_and(|(namespace, path)| {
            identifier(namespace) && path.split('/').all(identifier)
        })
}

/// An ASCII identifier: a letter or `_`, then letters, digits or `_`.
pub fn identifier(name: &str) -> bool {
    let mut bytes = name.bytes();
    name.len() <= MAX_NAME_BYTES
        && bytes
            .next()
            .is_some_and(|first| first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

/// A column name: nonempty, bounded, no control characters.
pub fn valid_column(column: &str) -> bool {
    !column.is_empty() && column.len() <= MAX_COLUMN_BYTES && !column.chars().any(char::is_control)
}

/// One structure refusal: a stable code, the task it applies to, and a
/// sentence that names the asset, role or parameter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    pub code: &'static str,
    pub task: Option<String>,
    pub message: String,
}

fn refusal(code: &'static str, task: Option<&str>, message: String) -> Refusal {
    Refusal {
        code,
        task: task.map(str::to_owned),
        message,
    }
}

/// Why one asset's declared structure is not valid, if it is not.
pub fn asset_problem(key: &str, structure: &AssetStructure) -> Option<String> {
    if !valid_asset_key(key) {
        return Some(format!(
            "asset key {key:?} is not namespace:path of ASCII identifiers (at most 128 bytes)"
        ));
    }
    if structure.roles.len() > MAX_ROLES {
        return Some(format!(
            "asset {key} declares {} roles; at most {MAX_ROLES} are allowed",
            structure.roles.len()
        ));
    }
    for (role, columns) in &structure.roles {
        if !identifier(role) {
            return Some(format!(
                "asset {key}: role {role:?} is not an ASCII identifier of at most 64 bytes"
            ));
        }
        if columns.is_empty() || columns.len() > MAX_ROLE_COLUMNS {
            return Some(format!(
                "asset {key}: role {role} needs one to {MAX_ROLE_COLUMNS} columns"
            ));
        }
        if let Some(column) = columns.iter().find(|column| !valid_column(column)) {
            return Some(format!(
                "asset {key}: role {role} column {column:?} is empty, longer than \
                 {MAX_COLUMN_BYTES} bytes or contains a control character"
            ));
        }
        if columns
            .iter()
            .enumerate()
            .any(|(at, column)| columns[..at].contains(column))
        {
            return Some(format!("asset {key}: role {role} names one column twice"));
        }
    }
    None
}

/// A label: nonempty, not only white space, bounded, no control characters.
fn label(text: &str, bytes: usize) -> bool {
    !text.trim().is_empty() && text.len() <= bytes && !text.chars().any(char::is_control)
}

/// Why one asset's declared description, owners, tags or dataset are not valid, if
/// they are not. The sentence names the asset and the key.
pub fn metadata_problem(key: &str, structure: &AssetStructure) -> Option<String> {
    if let Some(description) = &structure.description
        && (description.trim().is_empty()
            || description.len() > MAX_DESCRIPTION_BYTES
            || description
                .chars()
                .any(|c| c.is_control() && c != '\n' && c != '\t'))
    {
        return Some(format!(
            "asset {key}: description must be nonempty text of at most \
             {MAX_DESCRIPTION_BYTES} bytes, without control characters other than \
             newline and tab"
        ));
    }
    if structure.owners.len() > MAX_OWNERS {
        return Some(format!(
            "asset {key}: owners lists {} owners; at most {MAX_OWNERS} are allowed",
            structure.owners.len()
        ));
    }
    for (at, owner) in structure.owners.iter().enumerate() {
        if !label(&owner.name, MAX_LABEL_BYTES)
            || owner
                .kind
                .as_deref()
                .is_some_and(|kind| !label(kind, MAX_OWNER_TYPE_BYTES))
        {
            return Some(format!(
                "asset {key}: owners entry {} needs a name of 1 to {MAX_LABEL_BYTES} bytes \
                 and an optional type of 1 to {MAX_OWNER_TYPE_BYTES} bytes, without \
                 control characters",
                at + 1
            ));
        }
        if structure.owners[..at].iter().any(|o| o.name == owner.name) {
            return Some(format!("asset {key}: owners names {:?} twice", owner.name));
        }
    }
    if structure.tags.len() > MAX_TAGS {
        return Some(format!(
            "asset {key}: tags lists {} tags; at most {MAX_TAGS} are allowed",
            structure.tags.len()
        ));
    }
    for (at, tag) in structure.tags.iter().enumerate() {
        if !label(&tag.key, MAX_LABEL_BYTES)
            || tag
                .value
                .as_deref()
                .is_some_and(|value| !label(value, MAX_LABEL_BYTES))
        {
            return Some(format!(
                "asset {key}: tags entry {} needs a key and an optional value of 1 to \
                 {MAX_LABEL_BYTES} bytes, without control characters",
                at + 1
            ));
        }
        if structure.tags[..at].iter().any(|t| t.key == tag.key) {
            return Some(format!("asset {key}: tags names {:?} twice", tag.key));
        }
    }
    if let Some(dataset) = &structure.dataset {
        if !label(&dataset.namespace, MAX_DATASET_NAMESPACE_BYTES)
            || !label(&dataset.name, MAX_DATASET_NAME_BYTES)
        {
            return Some(format!(
                "asset {key}: dataset needs a namespace of 1 to {MAX_DATASET_NAMESPACE_BYTES} \
                 bytes and a name of 1 to {MAX_DATASET_NAME_BYTES} bytes, without control \
                 characters"
            ));
        }
        if RESERVED_DATASET_NAMESPACES
            .iter()
            .any(|reserved| dataset.namespace.starts_with(reserved))
        {
            return Some(format!(
                "asset {key}: dataset namespace {:?} is RustFlow's own; name the physical \
                 dataset's namespace",
                dataset.namespace
            ));
        }
    }
    None
}

/// Why two assets of one plan name the same physical dataset, if some do:
/// lineage would merge two assets into one dataset. The sentence names
/// the first pair in key order.
pub fn dataset_conflict<'a>(
    assets: impl IntoIterator<Item = (&'a String, &'a AssetStructure)>,
) -> Option<String> {
    let mut seen: BTreeMap<&PhysicalDataset, &str> = BTreeMap::new();
    for (key, asset) in assets {
        let Some(dataset) = &asset.dataset else {
            continue;
        };
        if let Some(first) = seen.insert(dataset, key) {
            return Some(format!(
                "assets {first} and {key} both name the dataset {:?} in namespace {:?}; \
                 each physical dataset is one asset",
                dataset.name, dataset.namespace
            ));
        }
    }
    None
}

/// Check a plan's structure against its task keys. Empty means admissible.
pub fn validate<'a>(
    structure: &Structure,
    tasks: impl IntoIterator<Item = &'a str>,
) -> Vec<Refusal> {
    let mut found = Vec::new();
    for (key, asset) in &structure.assets {
        if let Some(problem) = asset_problem(key, asset) {
            found.push(refusal("INVALID_ASSET_STRUCTURE", None, problem));
        }
        if let Some(problem) = metadata_problem(key, asset) {
            found.push(refusal("INVALID_ASSET_METADATA", None, problem));
        }
    }
    if let Some(problem) = dataset_conflict(&structure.assets) {
        found.push(refusal("INVALID_ASSET_METADATA", None, problem));
    }
    let tasks: std::collections::BTreeSet<&str> = tasks.into_iter().collect();
    for (task, bindings) in &structure.bindings {
        let name = Some(task.as_str());
        if !tasks.contains(task.as_str()) {
            found.push(refusal(
                "INVALID_ASSET_BINDING",
                None,
                format!("bindings name task {task}, which is not in this plan"),
            ));
            continue;
        }
        if bindings.is_empty() || bindings.len() > MAX_BINDINGS {
            found.push(refusal(
                "INVALID_ASSET_BINDING",
                name,
                format!("a task binds one to {MAX_BINDINGS} parameters"),
            ));
        }
        if bindings
            .windows(2)
            .any(|pair| pair[0].parameter >= pair[1].parameter)
        {
            found.push(refusal(
                "INVALID_ASSET_BINDING",
                name,
                "bound parameters must be unique and ascending".to_owned(),
            ));
        }
        for binding in bindings {
            let parameter = &binding.parameter;
            if !identifier(parameter) {
                found.push(refusal(
                    "INVALID_ASSET_BINDING",
                    name,
                    format!("bound parameter {parameter:?} is not an ASCII identifier"),
                ));
            }
            let Some(asset) = structure.assets.get(&binding.asset) else {
                found.push(refusal(
                    "UNKNOWN_BOUND_ASSET",
                    name,
                    format!(
                        "parameter {parameter} is bound to asset {}, which declares no structure \
                         in this plan",
                        binding.asset
                    ),
                ));
                continue;
            };
            if binding.uses.is_empty() != (binding.uses_origin == UsesOrigin::None) {
                found.push(refusal(
                    "INVALID_ASSET_BINDING",
                    name,
                    format!(
                        "parameter {parameter}: uses_origin none goes with no uses, and only \
                         with none"
                    ),
                ));
            }
            for (clause, roles) in &binding.uses {
                if !USE_CLAUSES.contains(&clause.as_str()) {
                    found.push(refusal(
                        "INVALID_ASSET_BINDING",
                        name,
                        format!(
                            "parameter {parameter}: {clause:?} is not one of {}",
                            USE_CLAUSES.join(", ")
                        ),
                    ));
                    continue;
                }
                if roles.is_empty() || roles.windows(2).any(|pair| pair[0] >= pair[1]) {
                    found.push(refusal(
                        "INVALID_ASSET_BINDING",
                        name,
                        format!(
                            "parameter {parameter}: the roles of {clause} must be a nonempty, \
                             unique, ascending list"
                        ),
                    ));
                    continue;
                }
                for role in roles {
                    if !asset.roles.contains_key(role) {
                        found.push(refusal(
                            "MISSING_STRUCTURAL_ROLE",
                            name,
                            format!(
                                "parameter {parameter} uses role {role} ({clause}) of asset {}, \
                                 which does not declare it; declared roles: {}",
                                binding.asset,
                                declared(asset)
                            ),
                        ));
                    }
                }
            }
        }
    }
    found
}

fn declared(asset: &AssetStructure) -> String {
    if asset.roles.is_empty() {
        "none".to_owned()
    } else {
        asset
            .roles
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join(", ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dim() -> AssetStructure {
        AssetStructure {
            roles: BTreeMap::from([
                ("key".to_owned(), vec!["customer_id".to_owned()]),
                ("valid_from".to_owned(), vec!["valid_from".to_owned()]),
            ]),
            ..AssetStructure::default()
        }
    }

    fn bound(uses: &[(&str, &[&str])], origin: UsesOrigin) -> Structure {
        Structure {
            assets: BTreeMap::from([("dw:dim_customer".to_owned(), dim())]),
            bindings: BTreeMap::from([(
                "load".to_owned(),
                vec![AssetBinding {
                    parameter: "target".to_owned(),
                    asset: "dw:dim_customer".to_owned(),
                    uses: uses
                        .iter()
                        .map(|(clause, roles)| {
                            (
                                (*clause).to_owned(),
                                roles.iter().map(|role| (*role).to_owned()).collect(),
                            )
                        })
                        .collect(),
                    uses_origin: origin,
                }],
            )]),
        }
    }

    fn codes(structure: &Structure) -> Vec<&'static str> {
        validate(structure, ["load"])
            .into_iter()
            .map(|refusal| refusal.code)
            .collect()
    }

    #[test]
    fn declared_roles_are_admitted() {
        assert!(codes(&bound(&[("match", &["key"])], UsesOrigin::Python)).is_empty());
        assert!(codes(&bound(&[], UsesOrigin::None)).is_empty());
    }

    #[test]
    fn a_used_role_the_asset_does_not_declare_is_refused_with_its_name() {
        let structure = bound(&[("order", &["version"])], UsesOrigin::Python);
        let found = validate(&structure, ["load"]);
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].code, "MISSING_STRUCTURAL_ROLE");
        assert_eq!(found[0].task.as_deref(), Some("load"));
        assert!(found[0].message.contains("role version"));
        assert!(found[0].message.contains("dw:dim_customer"));
    }

    #[test]
    fn unknown_asset_and_bad_shapes_are_refused() {
        let mut structure = bound(&[], UsesOrigin::None);
        structure.assets.clear();
        assert_eq!(codes(&structure), ["UNKNOWN_BOUND_ASSET"]);
        assert_eq!(
            codes(&bound(
                &[("match", &["valid_from", "key"])],
                UsesOrigin::Python
            )),
            ["INVALID_ASSET_BINDING"]
        );
        assert_eq!(
            codes(&bound(&[("sort", &["key"])], UsesOrigin::Yaml)),
            ["INVALID_ASSET_BINDING"]
        );
        assert_eq!(
            codes(&bound(&[("match", &["key"])], UsesOrigin::None)),
            ["INVALID_ASSET_BINDING"]
        );
        let mut structure = bound(&[], UsesOrigin::None);
        structure
            .assets
            .get_mut("dw:dim_customer")
            .unwrap()
            .roles
            .insert("key".to_owned(), vec!["a\nb".to_owned()]);
        assert_eq!(codes(&structure), ["INVALID_ASSET_STRUCTURE"]);
        assert!(!valid_asset_key("dim_customer"));
        assert!(valid_asset_key("dw:sales/dim_customer"));
    }

    #[test]
    fn descriptive_fields_are_optional_absent_when_omitted_and_checked() {
        // Omitted: the stored document keeps its earlier bytes.
        let plain = serde_json::to_string(&dim()).unwrap();
        assert_eq!(
            plain,
            r#"{"roles":{"key":["customer_id"],"valid_from":["valid_from"]}}"#
        );
        let described: AssetStructure = serde_json::from_str(
            r#"{"roles":{},"description":"Customers.","owners":[{"name":"team:data","type":"MAINTAINER"},{"name":"user:jdoe"}],"tags":[{"key":"pii"},{"key":"tier","value":"gold"}]}"#,
        )
        .unwrap();
        assert!(described.is_described() && !dim().is_described());
        assert_eq!(metadata_problem("dw:x", &described), None);
        assert_eq!(
            serde_json::to_value(&described).unwrap()["owners"][0]["type"],
            "MAINTAINER"
        );
        let refused = |edit: &dyn Fn(&mut AssetStructure)| {
            let mut asset = described.clone();
            edit(&mut asset);
            metadata_problem("dw:x", &asset).unwrap()
        };
        assert!(refused(&|a| a.description = Some(" ".into())).contains("asset dw:x: description"));
        assert!(refused(&|a| a.owners[1].name = "a\u{7}".into()).contains("owners entry 2"));
        assert!(refused(&|a| a.owners[1].name = "team:data".into()).contains("owners names"));
        assert!(refused(&|a| a.tags[0].value = Some(String::new())).contains("tags entry 1"));
        assert!(refused(&|a| a.tags[1].key = "pii".into()).contains("tags names"));
        let structure = Structure {
            assets: BTreeMap::from([(
                "dw:dim_customer".to_owned(),
                AssetStructure {
                    tags: vec![AssetTag {
                        key: "x".repeat(MAX_LABEL_BYTES + 1),
                        value: None,
                    }],
                    ..dim()
                },
            )]),
            bindings: BTreeMap::new(),
        };
        assert_eq!(codes(&structure), ["INVALID_ASSET_METADATA"]);
        assert!(serde_json::from_str::<AssetStructure>(r#"{"roles":{},"owner":"x"}"#).is_err());
    }

    fn located(namespace: &str, name: &str) -> AssetStructure {
        AssetStructure {
            dataset: Some(PhysicalDataset {
                namespace: namespace.to_owned(),
                name: name.to_owned(),
            }),
            ..AssetStructure::default()
        }
    }

    #[test]
    fn a_declared_dataset_is_stored_as_written_and_checked() {
        let asset = located("s3://lake", "orders/part-0.json");
        assert!(asset.is_described());
        assert_eq!(
            serde_json::to_string(&asset).unwrap(),
            r#"{"roles":{},"dataset":{"namespace":"s3://lake","name":"orders/part-0.json"}}"#
        );
        assert_eq!(metadata_problem("dw:x", &asset), None);
        let long = "k".repeat(MAX_DATASET_NAME_BYTES);
        assert_eq!(metadata_problem("dw:x", &located("s3://lake", &long)), None);
        for (namespace, name) in [
            ("", "a"),
            (" ", "a"),
            ("s3://lake", ""),
            ("s3://lake", "a\nb"),
            ("s3://lake", &format!("{long}k")),
            (&"n".repeat(MAX_DATASET_NAMESPACE_BYTES + 1), "a"),
        ] {
            let problem = metadata_problem("dw:x", &located(namespace, name)).unwrap();
            assert!(
                problem.starts_with("asset dw:x: dataset needs"),
                "{problem}"
            );
        }
        for reserved in ["rflow://0123", "rflow-value://0123"] {
            let problem = metadata_problem("dw:x", &located(reserved, "a")).unwrap();
            assert!(problem.contains("RustFlow's own"), "{problem}");
        }
        assert!(
            serde_json::from_str::<AssetStructure>(
                r#"{"roles":{},"dataset":{"namespace":"s3://a","name":"b","kind":"x"}}"#
            )
            .is_err()
        );
    }

    #[test]
    fn two_assets_naming_one_dataset_are_refused() {
        let structure = Structure {
            assets: BTreeMap::from([
                ("dw:a".to_owned(), located("s3://lake", "orders")),
                ("dw:b".to_owned(), located("s3://lake", "orders")),
                ("dw:c".to_owned(), located("s3://other", "orders")),
            ]),
            bindings: BTreeMap::new(),
        };
        let found = validate(&structure, []);
        assert_eq!(codes(&structure), ["INVALID_ASSET_METADATA"]);
        assert!(
            found[0]
                .message
                .starts_with("assets dw:a and dw:b both name")
        );
        let mut distinct = structure.clone();
        distinct.assets.remove("dw:b");
        assert!(codes(&distinct).is_empty());
    }
}
