//! Passive manifest grammar only; no discovery, seal or execution authority.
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

fn source(templates: &str) -> String {
    format!(
        "schema_version: 1\ndag_id: keyed\nproducers:\n  rows:\n    callable: tasks.rows\n  work:\n    callable: tasks.work\n    inputs:\n      chunk: {{literal: null}}\nkeyed_expansions:\n  format_version: 1\n  templates: {templates}\n"
    )
}

const TEMPLATE: &str =
    "[{task_path: work, producer: {task_path: rows, output_name: rows}, input_names: [chunk]}]";

#[test]
fn declared_keyed_yaml_keeps_the_common_definition_shape_and_control_dependency() {
    let report: Value = serde_json::from_str(
        &validate(&source(TEMPLATE), Mode::AssetWorkflow, admission()).unwrap(),
    )
    .unwrap();
    assert_eq!(
        report["manifest"]["keyed_expansions"],
        json!({"format_version":1,"templates":[{"task_path":"work","producer":{"task_path":"rows","output_name":"rows"},"input_names":["chunk"]}]})
    );
    let work = report["manifest"]["producers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|task| task["path"] == "work")
        .unwrap();
    assert_eq!(work["after"], json!(["rows"]));
    assert_eq!(
        work["bindings"]["chunk"],
        json!({"kind":"literal","value":{"tag":"null"}})
    );
    assert_eq!(report["execution_authorized"], false);
}

#[test]
fn declared_keyed_yaml_refuses_a_late_unknown_or_duplicate_role_without_partial_report() {
    for templates in [
        "[{task_path: work, producer: {task_path: rows, output_name: rows}, input_names: [chunk]}, {task_path: missing, producer: {task_path: rows, output_name: rows}, input_names: [chunk]}]",
        "[{task_path: work, producer: {task_path: rows, output_name: rows}, input_names: [chunk]}, {task_path: work, producer: {task_path: rows, output_name: rows}, input_names: [chunk]}]",
        "null",
        "[]",
        "{}",
        "[{task_path: work, producer: {task_path: rows, output_name: rows}, input_names: [chunk, chunk]}]",
        "[{task_path: work, producer: {task_path: rows, output_name: rows}, input_names: [chunk], extra: ignored}]",
    ] {
        assert!(
            validate(&source(templates), Mode::AssetWorkflow, admission()).is_err(),
            "{templates}"
        );
    }
    assert!(
        validate(
            &source(TEMPLATE).replace("format_version: 1", "format_version: null"),
            Mode::AssetWorkflow,
            admission()
        )
        .is_err()
    );
    assert!(validate(&source(TEMPLATE), Mode::AssetWorkflow, admission()).is_ok());
}

#[test]
fn key_only_yaml_preserves_static_bindings() {
    let manifest = source(TEMPLATE).replace("input_names: [chunk]", "input_names: []");
    let report: Value =
        serde_json::from_str(&validate(&manifest, Mode::AssetWorkflow, admission()).unwrap())
            .unwrap();
    assert_eq!(
        report["manifest"]["keyed_expansions"]["templates"][0]["input_names"],
        json!([])
    );
    let work = report["manifest"]["producers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|task| task["path"] == "work")
        .unwrap();
    assert_eq!(work["after"], json!(["rows"]));
    assert_eq!(
        work["bindings"]["chunk"],
        json!({"kind":"literal","value":{"tag":"null"}})
    );
}
