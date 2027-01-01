//! A located tree of one project YAML file (`rflow_project.yml`, a
//! `config-paths` fragment, or a YAML DAG read for its source lines).
//!
//! Passive, like the DAG parser: it reads only the supplied bytes, refuses
//! anchors, aliases, tags, merge keys, duplicate keys and multiple
//! documents, and grants no execution authority. Which keys a project file
//! may hold is decided by the caller, which owns the settings table; this
//! returns every key and value with its line so a refusal can name it.
//!
//! ```json
//! {"version": 1, "source_sha256": "sha256:...", "root":
//!   {"tag": "map", "line": 1, "entries": [
//!     {"key": "name", "line": 2, "value": {"tag": "text", "line": 2, "value": "sales"}}]}}
//! ```
//!
//! Map entries keep source order by line. Scalars are `null`, `bool`,
//! `int` (decimal text), `float` (a JSON number) or `text`.
use crate::{
    Failure, Limits,
    document::{self, Kind, Node},
    typed_scalar::Scalar,
};
use flow_model::identity::blob_digest;
use serde_json::{Value, json};

/// Bytes of one project YAML file: the project file, a `config-paths`
/// fragment or a `targets-file`. The SDK and the native reader apply this
/// one bound (`project_yaml_bytes` in the native limits table).
pub const PROJECT_YAML_BYTES: usize = 256 * 1024;
const DIAGNOSTIC_BYTES: usize = 16 * 1024;

fn line_of(node: &Node, fallback: usize) -> usize {
    node.origin.as_ref().map_or(fallback, |at| at.line)
}

fn tree(node: &Node, fallback: usize) -> Value {
    let line = line_of(node, fallback);
    match &node.kind {
        Kind::Scalar(Scalar::Null) => json!({"tag": "null", "line": line}),
        Kind::Scalar(Scalar::Bool(value)) => json!({"tag": "bool", "line": line, "value": value}),
        Kind::Scalar(Scalar::Int(value)) => json!({"tag": "int", "line": line, "value": value}),
        Kind::Scalar(Scalar::Float(bits)) => {
            json!({"tag": "float", "line": line, "value": f64::from_bits(*bits)})
        }
        Kind::Scalar(Scalar::Text(value)) => json!({"tag": "text", "line": line, "value": value}),
        Kind::List(items) => json!({
            "tag": "list",
            "line": line,
            "items": items.iter().map(|item| tree(item, line)).collect::<Vec<_>>(),
        }),
        Kind::Map(entries) => {
            let mut rows: Vec<_> = entries.iter().collect();
            rows.sort_by_key(|(_, entry)| (entry.key_origin.line, entry.key_origin.column));
            json!({
                "tag": "map",
                "line": line,
                "entries": rows
                    .into_iter()
                    .map(|(key, entry)| json!({
                        "key": key,
                        "line": entry.key_origin.line,
                        "value": tree(&entry.node, entry.key_origin.line),
                    }))
                    .collect::<Vec<_>>(),
            })
        }
    }
}

/// Read one project YAML document into a located tree. The root must be a
/// mapping; an empty mapping (`{}`) is allowed.
pub fn read_project_yaml(source: &str) -> Result<String, Failure> {
    let failure = |error: document::Error| Failure {
        code: error.code,
        diagnostic: document::error_report(&error, DIAGNOSTIC_BYTES).ok(),
    };
    let parser = Limits {
        bytes: PROJECT_YAML_BYTES,
        depth: 32,
        // Every event takes at least one source byte, so a file within
        // the byte bound stays within the event bound.
        events: PROJECT_YAML_BYTES,
        key_bytes: 1024,
        scalar_bytes: PROJECT_YAML_BYTES,
        work: 4 * 1024 * 1024,
    };
    // Nodes, like events, are bounded by the source bytes.
    let (root, _, _) =
        document::construct_admitted(source, parser, 4096, 32 * 1024 * 1024, PROJECT_YAML_BYTES)
            .map_err(failure)?;
    Ok(json!({
        "version": 1,
        "source_sha256": blob_digest(source.as_bytes()),
        "root": tree(&root, 1),
    })
    .to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(source: &str) -> Value {
        serde_json::from_str(&read_project_yaml(source).expect("reads")).expect("json")
    }

    #[test]
    fn keys_keep_their_lines_in_source_order() {
        let tree = read("version: 1\nname: sales\ntargets:\n  dev:\n    backend: {sqlite: a.db}\n");
        let entries = tree["root"]["entries"].as_array().expect("entries");
        let keys: Vec<_> = entries
            .iter()
            .map(|e| (e["key"].as_str().unwrap(), e["line"].as_u64().unwrap()))
            .collect();
        assert_eq!(keys, [("version", 1), ("name", 2), ("targets", 3)]);
        assert_eq!(
            entries[0]["value"],
            json!({"tag": "int", "line": 1, "value": "1"})
        );
        let dev = &entries[2]["value"]["entries"][0];
        assert_eq!(dev["key"], "dev");
        assert_eq!(dev["value"]["entries"][0]["line"], 5);
    }

    #[test]
    fn duplicate_keys_aliases_and_tags_are_refused() {
        for source in ["a: 1\na: 2\n", "a: &x 1\nb: *x\n", "a: !!str 1\n", "- 1\n"] {
            assert!(read_project_yaml(source).is_err(), "{source}");
        }
    }

    /// `name: x\nflows: [a, a, ...]` padded with a comment to `size` bytes.
    fn dense(size: usize) -> String {
        let mut source = String::from("name: x\nflows: [a");
        while source.len() + 3 + 2 <= size {
            source.push_str(", a");
        }
        source.push_str("]\n");
        while source.len() < size {
            source.push_str(if size - source.len() >= 3 {
                "#\n"
            } else {
                "\n"
            });
        }
        source.truncate(size);
        source
    }

    #[test]
    fn a_file_of_exactly_the_bound_reads_and_one_byte_more_is_refused() {
        let source = dense(PROJECT_YAML_BYTES);
        assert_eq!(source.len(), PROJECT_YAML_BYTES);
        read(&source);
        let over = format!("{source}\n");
        assert_eq!(
            read_project_yaml(&over).map(|_| ()).map_err(|f| f.code),
            Err("RESOURCE_LIMIT")
        );
    }

    #[test]
    fn an_empty_mapping_and_lists_read() {
        let tree = read("{}\n");
        assert_eq!(tree["root"]["entries"], json!([]));
        let tree = read("paths: [flows, more]\n");
        let items = &tree["root"]["entries"][0]["value"]["items"];
        assert_eq!(items[1], json!({"tag": "text", "line": 1, "value": "more"}));
    }
}
