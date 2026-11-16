//! Same-image diagnostic transport, never YAML or native execution permission.
use flow_frontends::{Admission, Limits, Mode, rejection_at, rejection_index, validate};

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

#[test]
fn malformed_keyed_versions_have_an_exact_transport_roundtrip() {
    for version in ["true", "null", "\"2\"", "3", "2.0"] {
        let source = format!(
            "schema_version: 1\ndag_id: keyed\nproducers:\n  rows:\n    callable: tasks.rows\n  work:\n    callable: tasks.work\n    inputs:\n      chunk: {{literal: null}}\nkeyed_expansions:\n  format_version: {version}\n  templates: [{{task_path: work, producer: {{task_path: rows, output_name: result}}, input_names: [chunk]}}]\n"
        );
        let error = validate(&source, Mode::AssetWorkflow, admission()).unwrap_err();
        assert_eq!(error.code, "INVALID_KEYED_EXPANSIONS", "{version}");
        let index = rejection_index(error.code).expect("frontend rejection must reach its caller");
        assert_eq!(rejection_at(index), Some(error.code));
    }
}

#[test]
fn unknown_transport_codes_and_ordinals_remain_refused() {
    assert_eq!(rejection_index("UNKNOWN_KEYED_REJECTION"), None);
    assert_eq!(rejection_at(u32::MAX), None);
}
