//! Author checks for passive YAML proposals, not native execution authority.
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

fn source(version: &str, templates: &str) -> String {
    format!(
        "schema_version: 1\ndag_id: keyed\nproducers:\n  rows:\n    callable: tasks.rows\n  work:\n    callable: tasks.work\n    inputs:\n      chunk: {{literal: null}}\nkeyed_expansions:\n  format_version: {version}\n  templates: {templates}\n"
    )
}

const TEMPLATE: &str =
    "[{task_path: work, producer: {task_path: rows, output_name: result}, input_names: [chunk]}]";

fn report(source: &str) -> Value {
    serde_json::from_str(&validate(source, Mode::AssetWorkflow, admission()).unwrap()).unwrap()
}

#[test]
fn explicit_two_preserves_the_closed_manifest_version_and_dependency() {
    let result = report(&source("2", TEMPLATE));
    assert_eq!(result["execution_authorized"], false);
    assert_eq!(
        result["manifest"]["keyed_expansions"],
        json!({
            "format_version":2,"templates":[{"task_path":"work",
            "producer":{"task_path":"rows","output_name":"result"},"input_names":["chunk"]}]
        })
    );
    let work = result["manifest"]["producers"]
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

#[test]
fn version_one_is_not_automatically_promoted_and_absence_stays_absent() {
    let first = report(&source("1", TEMPLATE));
    assert_eq!(first["manifest"]["keyed_expansions"]["format_version"], 1);
    let text = source("2", TEMPLATE);
    let ordinary = text.split("keyed_expansions:").next().unwrap();
    let result = report(ordinary);
    assert!(result["manifest"].get("keyed_expansions").is_none());
    assert_eq!(result["execution_authorized"], false);
}

#[test]
fn version_requires_an_explicit_supported_yaml_integer() {
    for version in ["true", "false", "null", "\"2\"", "0", "3", "-1", "[]", "{}"] {
        let error =
            validate(&source(version, TEMPLATE), Mode::AssetWorkflow, admission()).unwrap_err();
        assert_eq!(error.code, "INVALID_KEYED_EXPANSIONS", "{version}");
    }
    // Decimal syntax may be refused by the shared YAML scalar admission earlier.
    assert!(validate(&source("2.0", TEMPLATE), Mode::AssetWorkflow, admission()).is_err());
}

#[test]
fn late_invalid_second_template_returns_no_partial_report() {
    // The Model normalizes role order before dependency installation. Keep the
    // invalid path after the valid member in that canonical order too.
    let text = source(
        "2",
        "[{task_path: work, producer: {task_path: rows, output_name: result}, input_names: [chunk]}, {task_path: zmissing, producer: {task_path: rows, output_name: result}, input_names: [chunk]}]",
    );
    let before = text.clone();
    let error = validate(&text, Mode::AssetWorkflow, admission()).unwrap_err();
    assert_eq!(error.code, "YAML_UNKNOWN_DEPENDENCY");
    assert_eq!(text, before);
    assert!(validate(&source("2", TEMPLATE), Mode::AssetWorkflow, admission()).is_ok());
}

#[test]
fn both_versions_keep_closed_nonempty_template_grammar() {
    for version in ["1", "2"] {
        for templates in [
            "null",
            "[]",
            "{}",
            "[{task_path: work, producer: {task_path: rows, output_name: result}, input_names: [chunk], extra: ignored}]",
            "[{task_path: work, producer: {task_path: rows, output_name: result}, input_names: [chunk, chunk]}]",
        ] {
            assert!(
                validate(
                    &source(version, templates),
                    Mode::AssetWorkflow,
                    admission()
                )
                .is_err()
            );
        }
    }
}

#[test]
fn passive_response_reservation_is_exact_or_refuses_without_partial_success() {
    let text = source("2", TEMPLATE);
    let full = validate(&text, Mode::AssetWorkflow, admission()).unwrap();
    let mut exact = admission();
    exact.response_bytes = full.len();
    assert_eq!(validate(&text, Mode::AssetWorkflow, exact).unwrap(), full);
    let mut short = exact;
    short.response_bytes -= 1;
    assert_eq!(
        validate(&text, Mode::AssetWorkflow, short)
            .unwrap_err()
            .code,
        "RESOURCE_LIMIT"
    );
}
