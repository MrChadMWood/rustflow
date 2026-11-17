//! Passive grammar parity, not native family-input or execution authority.
use flow_frontends::{Admission, Limits, Mode, validate};
use serde_json::{Value, json};

fn admission() -> Admission {
    Admission {
        parser: Limits {
            bytes: 32768,
            depth: 32,
            events: 8192,
            key_bytes: 1024,
            scalar_bytes: 8192,
            work: 100000,
        },
        integer_digits: 4096,
        retained_bytes: 32768,
        nodes: 8192,
        response_bytes: 32768,
        schema_work: 100000,
    }
}

fn source(selection: &str) -> String {
    format!(
        "schema_version: 1\ndag_id: collection\nproducers:\n  template:\n    callable: tasks.template\n  collector:\n    callable: tasks.collector\n    inputs:\n      rows: {{task: template, output: result{selection}}}\n"
    )
}

#[test]
fn yaml_collection_is_explicit_and_keeps_singleton_meaning() {
    for (selection, kind) in [("", "output"), (", collection: true", "collection")] {
        let report: Value = serde_json::from_str(
            &validate(&source(selection), Mode::AssetWorkflow, admission()).unwrap(),
        )
        .unwrap();
        let collector = report["manifest"]["producers"]
            .as_array()
            .unwrap()
            .iter()
            .find(|task| task["path"] == "collector")
            .unwrap();
        assert_eq!(
            collector["bindings"]["rows"],
            json!({"kind":kind,"task_path":"template","output_name":"result"})
        );
    }
}

#[test]
fn yaml_terminal_handler_selection_is_explicit_without_overriding_decorated_defaults() {
    for rule in [
        None,
        Some("all_success"),
        Some("all_failed"),
        Some("all_done"),
        Some("all_done_min_one_success"),
        Some("one_failed"),
        Some("one_success"),
        Some("one_done"),
        Some("none_failed_min_one_success"),
    ] {
        let mut source = source(", collection: true");
        if let Some(rule) = rule {
            source = source.replace(
                "    inputs:",
                &format!("    trigger_rule: {rule}\n    inputs:"),
            );
        }
        let report: Value =
            serde_json::from_str(&validate(&source, Mode::AssetWorkflow, admission()).unwrap())
                .unwrap();
        let collector = report["manifest"]["producers"]
            .as_array()
            .unwrap()
            .iter()
            .find(|task| task["path"] == "collector")
            .unwrap();
        assert_eq!(collector.get("trigger_rule").and_then(Value::as_str), rule);
    }
}

#[test]
fn yaml_terminal_handler_selection_rejects_null_primitives_and_unactivated_names() {
    for rule in [
        "null",
        "false",
        "17",
        "[]",
        "{}",
        "always",
        "all_skipped",
        "none_failed",
        "none_skipped",
    ] {
        let source = source(", collection: true").replace(
            "    inputs:",
            &format!("    trigger_rule: {rule}\n    inputs:"),
        );
        assert!(validate(&source, Mode::AssetWorkflow, admission()).is_err());
    }
}

#[test]
fn yaml_collection_rejects_null_false_containers_and_partition_mapping() {
    for selection in [
        ", collection: null",
        ", collection: false",
        ", collection: []",
        ", collection: {}",
        ", collection: 'true'",
        ", collection: true, mapping_relation_id: 'partition_mapping:sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'",
    ] {
        assert_eq!(
            validate(&source(selection), Mode::AssetWorkflow, admission())
                .unwrap_err()
                .code,
            "INVALID_COLLECTION_BINDING"
        );
    }
    let valid = source(", collection: true");
    assert!(validate(&valid, Mode::AssetWorkflow, admission()).is_ok());
}
