use flow_frontends::{
    Admission, Limits, Mode, validate, validate_named_yaml, validate_ordinary_yaml,
};
use flow_model::identity::blob_digest;
use serde_json::{Value, json};

const HEADER: &str = "schema_version: 1\ndag_id: sample\nproducers:\n";

#[test]
fn projects_only_literal_graph_and_task_inference_settings() {
    let source = concat!(
        "schema_version: 1\ndag_id: sample\ninfer_inputs: true\nproducers:\n",
        "  root: {callable: tasks.root}\n",
        "  step: {callable: tasks.step, infer_inputs: false}\n",
    );
    let report: Value = serde_json::from_str(&validate_ordinary_yaml(source).unwrap()).unwrap();
    assert_eq!(
        report["tasks"],
        json!([
            {"name":"root","inputs":{},"infer_inputs":true},
            {"name":"step","inputs":{},"infer_inputs":false},
        ]),
    );
    assert_rejected(
        &source.replace("infer_inputs: true", "infer_inputs: 'true'"),
        "YAML_INVALID_INFER_INPUTS",
        "/infer_inputs",
        "'true'",
    );
    assert_rejected(
        &source.replace("infer_inputs: false", "infer_inputs: 0"),
        "YAML_INVALID_INFER_INPUTS",
        "/producers/step/infer_inputs",
        "0",
    );
}
const SEED: &str = "  seed: {callable: tasks.seed}\n";

#[test]
fn projects_stock_named_slots_with_distinct_limits_and_selected_input() {
    let source = format!(
        "{HEADER}  seed:\n    callable: tasks.seed\n    outputs:\n      left: {{codec: {{id: json, max_bytes: 8}}}}\n      right: {{codec: {{id: pickle, version: 1, max_bytes: 48}}}}\n  next: {{callable: tasks.next, inputs: {{value: {{task: seed, output: right}}}}}}\n"
    );
    let report: Value = serde_json::from_str(&validate_ordinary_yaml(&source).unwrap()).unwrap();
    assert_eq!(report["source_sha256"], blob_digest(source.as_bytes()));
    assert_eq!(
        report["tasks"],
        json!([
            {"name":"next","inputs":{"value":"seed"},"input_slots":{"value":"right"}},
            {"name":"seed","inputs":{},"named_outputs":{
                "left":{"id":"json","version":1,"max_bytes":8},
                "right":{"id":"pickle","version":1,"max_bytes":48}
            }}
        ])
    );
    let custom = source.replace("id: pickle", "id: custom, module: example_codec.runtime");
    let custom_report: Value =
        serde_json::from_str(&validate_ordinary_yaml(&custom).unwrap()).unwrap();
    assert_eq!(
        custom_report["tasks"][1]["named_outputs"]["right"],
        json!({"id":"custom","version":1,"max_bytes":48,"module":"example_codec.runtime"})
    );
    // A manifest with named outputs takes every ordinary producer field and
    // any number of producers and codecs, as the Python form does.
    let several = format!(
        "{source}  third: {{callable: tasks.third, after: [next], retry: {{delay_ms: 10}}}}\n  fourth:\n    callable: tasks.fourth\n    output_codec: json\n    inputs: {{value: {{task: seed, output: left}}}}\n  fifth: {{callable: tasks.fifth, trigger_rule: all_done, after: [fourth, next]}}\n"
    );
    for admitted in [
        custom.replace("id: json", "id: custom, module: example_codec.other"),
        source.replace("tasks.next, inputs:", "tasks.next, after: [], inputs:"),
        // Each slot has its own codec bound (no shared sum).
        source.replace("max_bytes: 48", "max_bytes: 67108864"),
        source.replace(
            "tasks.next, inputs:",
            "tasks.next, output_codec: json, inputs:",
        ),
        source.replace("      right:", "      third: {codec: json}\n      right:"),
        source.replace(
            "    outputs:\n      left: {codec: {id: json, max_bytes: 8}}\n",
            "    outputs:\n",
        ),
        several,
    ] {
        assert!(validate_ordinary_yaml(&admitted).is_ok(), "{admitted}");
    }
    let slots = (0..65)
        .map(|n| format!("      s{n}: {{codec: json}}\n"))
        .collect::<String>();
    for changed in [
        source.replace("id: pickle", "id: custom"),
        source.replace("version: 1, max_bytes", "version: 2, max_bytes"),
        source.replace("max_bytes: 48", "max_bytes: 67108865"),
        source.replace("left:", "result:"),
        source.replace("tasks.next,", "other.next,"),
        source.replace("max_bytes: 8}}", "max_bytes: 8}, optional: true}"),
        // One declaration encodes the result: named slots or output_codec.
        source.replace("    outputs:\n", "    output_codec: json\n    outputs:\n"),
        // The engine's max_output_slots.
        source.replace(
            "    outputs:\n      left: {codec: {id: json, max_bytes: 8}}\n",
            &format!("    outputs:\n{slots}"),
        ),
    ] {
        assert!(validate_ordinary_yaml(&changed).is_err(), "{changed}");
    }
}

#[test]
fn projects_sorted_flat_graph_with_original_source_identity_and_key_anchors() {
    let source = concat!(
        "# é\r\nschema_version: 1\r\ndag_id: sample\r\nproducers:\r\n",
        "  'finish':\r\n    callable: tasks.finish\r\n",
        "    trigger_rule: all_success\r\n",
        "    inputs: {value: {task: seed, output: result}}\r\n",
        "    after: [seed, prepare]\r\n",
        "  seed: {callable: tasks.seed, after: []}\r\n",
        "  prepare: {callable: tasks.prepare}\r\n",
    );
    let encoded = validate_ordinary_yaml(source).unwrap();
    assert_eq!(encoded, validate_ordinary_yaml(source).unwrap());
    let report: Value = serde_json::from_str(&encoded).unwrap();
    let anchors = [
        ("finish", "'finish'", "5"),
        ("seed", "seed", "10"),
        ("prepare", "prepare", "11"),
    ];
    let paths: serde_json::Map<_, _> = anchors
        .into_iter()
        .map(|(name, raw, line)| {
            let start = source.find(&format!("\r\n  {raw}:")).unwrap() + 4;
            (
                name.to_owned(),
                json!({"byte_start":start.to_string(), "byte_end":(start + raw.len()).to_string(),
                    "line":line, "column":"3"}),
            )
        })
        .collect();
    assert_eq!(
        report,
        json!({"version":1, "dag_id":"sample", "source_sha256":blob_digest(source.as_bytes()),
            "tasks":[
                {"name":"finish", "inputs":{"value":"seed"}, "after":["prepare", "seed"]},
                {"name":"prepare", "inputs":{}},
                {"name":"seed", "inputs":{}}
            ],
            "task_origins":{"coverage":"TASK_KEY_ANCHOR", "paths":paths}})
    );
}

fn assert_rejected(source: &str, code: &str, pointer: &str, token: &str) {
    let failure = validate_ordinary_yaml(source).unwrap_err();
    assert_eq!(failure.code, code, "{source}");
    let diagnostic: Value = serde_json::from_str(&failure.diagnostic.unwrap()).unwrap();
    assert_eq!(diagnostic["error"]["pointer"], pointer, "{source}");
    assert_eq!(diagnostic["execution_authorized"], false);
    assert_eq!(diagnostic["apply_authorized"], false);
    let location = &diagnostic["error"]["source"];
    let start = location["start_byte"].as_u64().unwrap() as usize;
    let end = location["end_byte"].as_u64().unwrap() as usize;
    assert_eq!(&source[start..end], token);
}

#[test]
fn generated_fragments_use_one_graph_with_original_anchors() {
    let flat = format!(
        "{HEADER}{SEED}  finish: {{callable: tasks.finish, inputs: {{x: {{task: seed, output: result}}}}}}\n"
    );
    let fragments = concat!(
        "schema_version: 1\ndag_id: sample\nfragments:\n",
        "  - producers:\n",
        "      finish: {callable: tasks.finish, inputs: {x: {task: seed, output: result}}}\n",
        "  - producers:\n",
        "      'seed': {callable: tasks.seed}\n",
    );
    let flat: Value = serde_json::from_str(&validate_ordinary_yaml(&flat).unwrap()).unwrap();
    let report: Value = serde_json::from_str(&validate_ordinary_yaml(fragments).unwrap()).unwrap();
    assert_eq!(report["tasks"], flat["tasks"]);
    assert_eq!(report["source_sha256"], blob_digest(fragments.as_bytes()));
    assert_eq!(report["task_origins"]["paths"]["seed"]["line"], "7");
    assert_rejected(
        &fragments.replace(
            "callable: tasks.seed",
            "callable: tasks.seed, after: [finish]",
        ),
        "YAML_CONTROL_CYCLE",
        "/fragments/0/producers/finish",
        "finish",
    );
    assert!(validate_named_yaml(fragments).is_err());
}

#[test]
fn generated_fragment_keys_refuse_overrides_with_both_original_coordinates() {
    let fragments = concat!(
        "# é\r\nschema_version: 1\r\ndag_id: sample\r\n",
        "fragments:\r\n",
        "  - producers:\r\n      seed: {callable: tasks.seed}\r\n",
        "  - producers:\r\n      \"seed\": {callable: tasks.seed}\r\n",
    );
    let root =
        format!("{HEADER}{SEED}fragments:\n  - producers: {{'seed': {{callable: tasks.seed}}}}\n");
    for (source, pointer, line, column, first_line, first_column) in [
        (fragments, "/fragments/1/producers/seed", 8, 7, 6, 7),
        (root.as_str(), "/fragments/0/producers/seed", 6, 17, 4, 3),
    ] {
        let failure = validate_ordinary_yaml(source).unwrap_err();
        assert_eq!(failure.code, "YAML_DUPLICATE_KEY");
        let report: Value = serde_json::from_str(&failure.diagnostic.unwrap()).unwrap();
        let error = &report["error"];
        assert_eq!(error["pointer"], pointer);
        assert_eq!(error["source"]["line"], line);
        assert_eq!(error["source"]["column"], column);
        assert_eq!(error["first_source"]["line"], first_line);
        assert_eq!(error["first_source"]["column"], first_column);
        assert_eq!(report["execution_authorized"], false);
        assert_eq!(report["apply_authorized"], false);
    }
}

#[test]
fn generated_fragments_apply_combined_limits_and_closed_shape() {
    for body in [
        "fragments: []\n",
        "fragments: {}\n",
        "fragments: [{unknown: {}, producers: {}}]\n",
        "fragments: [{producers: []}]\n",
    ] {
        let source = format!("{HEADER}{SEED}{body}");
        assert!(validate_ordinary_yaml(&source).is_err(), "{source}");
    }
    let mut source = format!("{HEADER}{SEED}fragments:\n");
    source.push_str(&"  - producers: {}\n".repeat(65));
    assert_eq!(
        validate_ordinary_yaml(&source).unwrap_err().code,
        "RESOURCE_LIMIT"
    );
    let tasks: String = (0..64)
        .map(|i| format!("      task_{i}: {{callable: tasks.task_{i}}}\n"))
        .collect();
    let source = format!("{HEADER}{SEED}fragments:\n  - producers:\n{tasks}");
    assert_eq!(
        validate_ordinary_yaml(&source).unwrap_err().code,
        "RESOURCE_LIMIT"
    );
}

#[test]
fn projects_checkpoint_on_any_ordinary_producer() {
    let source = format!("{HEADER}  seed: {{callable: tasks.seed, deferral: checkpoint_v1}}\n");
    let report: Value = serde_json::from_str(&validate_ordinary_yaml(&source).unwrap()).unwrap();
    assert_eq!(
        report["tasks"],
        json!([{"name":"seed","inputs":{},"deferral":"checkpoint_v1"}])
    );
    // A deferring producer may take inputs and `after`, beside another.
    let chain = format!(
        "{HEADER}  seed: {{callable: tasks.seed, deferral: checkpoint_v1}}\n\
         \x20 step: {{callable: tasks.step, deferral: checkpoint_v1, after: [seed], \
         inputs: {{value: {{task: seed, output: result}}}}}}\n"
    );
    let report: Value = serde_json::from_str(&validate_ordinary_yaml(&chain).unwrap()).unwrap();
    let deferring: Vec<_> = report["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|task| task["deferral"] == "checkpoint_v1")
        .map(|task| task["name"].as_str().unwrap())
        .collect();
    assert_eq!(deferring, ["seed", "step"]);
    assert!(validate_named_yaml(&source).is_err());
    assert_rejected(
        &source.replace("checkpoint_v1", "true"),
        "YAML_INVALID_DEFERRAL",
        "/producers/seed/deferral",
        "true",
    );
}

#[test]
fn projects_explicit_managed_codecs_for_the_ordinary_result() {
    use flow_model::ordinary_object::DEFAULT_OBJECT_BYTES;

    let source = format!(
        "{HEADER}{}",
        concat!(
            "  seed: {callable: tasks.seed, output_codec: json}\n",
            "  step: {callable: tasks.step, output_codec: {id: json, version: 1, max_bytes: 4096}, ",
            "inputs: {data: {task: seed, output: result}}}\n",
            "  saved: {callable: tasks.saved, output_codec: pickle}\n",
            "  pack: {callable: tasks.pack, output_codec: {id: custom, version: 2, module: project.codec}}\n",
        )
    );
    let report: Value = serde_json::from_str(&validate_ordinary_yaml(&source).unwrap()).unwrap();
    assert_eq!(
        report["tasks"],
        json!([
            {"name":"pack","inputs":{},"output_codec":{"id":"custom","version":2,"max_bytes":DEFAULT_OBJECT_BYTES,"module":"project.codec"}},
            {"name":"saved","inputs":{},"output_codec":{"id":"pickle","version":1,"max_bytes":DEFAULT_OBJECT_BYTES}},
            {"name":"seed","inputs":{},"output_codec":{"id":"json","version":1,"max_bytes":DEFAULT_OBJECT_BYTES}},
            {"name":"step","inputs":{"data":"seed"},"output_codec":{"id":"json","version":1,"max_bytes":4096}},
        ])
    );
    for (declaration, field, token) in [
        ("custom", "", "custom"),
        ("{id: custom}", "/id", "custom"),
        (
            "{id: custom, version: 0, module: my_codec}",
            "/version",
            "0",
        ),
        (
            "{id: custom, version: 4294967296, module: my_codec}",
            "/version",
            "4294967296",
        ),
        ("{id: custom, module: my-codec}", "/module", "my-codec"),
        ("{id: pickle, module: my_codec}", "/module", "my_codec"),
        ("{id: pickle, version: 2}", "/version", "2"),
        ("{id: json, version: 2}", "/version", "2"),
        ("{id: json, max_bytes: 0}", "/max_bytes", "0"),
        ("{id: json, max_bytes: '4096'}", "/max_bytes", "'4096'"),
    ] {
        assert_rejected(
            &format!("{HEADER}  seed: {{callable: tasks.seed, output_codec: {declaration}}}\n"),
            "YAML_INVALID_OUTPUT_CODEC",
            &format!("/producers/seed/output_codec{field}"),
            token,
        );
    }
}

#[test]
fn projects_retry_only_on_the_ordinary_scalar_profile() {
    let source = format!(
        "{HEADER}{SEED}{}",
        concat!(
            "  fixed: {callable: tasks.fixed, retry: {delay_ms: 1, max_retries: 1, backoff: fixed}}\n",
            "  extended: {callable: tasks.extended, retry: {delay_ms: 60000, max_retries: 3, backoff: exponential}}\n",
        )
    );
    let report: Value = serde_json::from_str(&validate_ordinary_yaml(&source).unwrap()).unwrap();
    assert_eq!(
        report["tasks"],
        json!([
            {"name": "extended", "inputs": {}, "retry": {"delay_ms": 60000, "max_retries": 3, "backoff": "exponential"}},
            {"name": "fixed", "inputs": {}, "retry": {"delay_ms": 1}},
            {"name": "seed", "inputs": {}}
        ])
    );
    let named = format!(
        "{HEADER}  seed: {{callable: tasks.seed, outputs: {{result: {{codec: json}}}}, retry: {{delay_ms: 1}}}}\n"
    );
    assert_eq!(
        validate_named_yaml(&named).unwrap_err().code,
        "YAML_UNKNOWN_FIELD"
    );
}

#[test]
fn projects_only_an_explicit_scalar_loss_policy() {
    let source = format!(
        "{HEADER}{SEED}  finish: {{callable: tasks.finish, after: [seed], loss_policy: retry_safe}}\n"
    );
    let report: Value = serde_json::from_str(&validate_ordinary_yaml(&source).unwrap()).unwrap();
    assert_eq!(
        report["tasks"],
        json!([
            {"name": "finish", "inputs": {}, "after": ["seed"], "loss_policy": "retry_safe"},
            {"name": "seed", "inputs": {}}
        ])
    );
    for (declaration, token) in [
        ("loss_policy: hold", "hold"),
        ("loss_policy: true", "true"),
        ("loss_policy: retry_safe, deadline_at_ms: 250", "retry_safe"),
    ] {
        assert_rejected(
            &format!("{HEADER}  seed: {{callable: tasks.seed, {declaration}}}\n"),
            "YAML_INVALID_LOSS_POLICY",
            "/producers/seed/loss_policy",
            token,
        );
    }
    // Beside retry on the same producer and an all_done join after it, as in
    // Python authoring.
    let combined = format!(
        "{}  report: {{callable: tasks.report, after: [finish], trigger_rule: all_done}}\n",
        source.replace(
            "loss_policy: retry_safe",
            "retry: {delay_ms: 1}, loss_policy: retry_safe"
        )
    );
    let report: Value = serde_json::from_str(&validate_ordinary_yaml(&combined).unwrap()).unwrap();
    assert_eq!(
        report["tasks"],
        json!([
            {"name": "finish", "inputs": {}, "after": ["seed"], "retry": {"delay_ms": 1},
             "loss_policy": "retry_safe"},
            {"name": "report", "inputs": {}, "after": ["finish"], "trigger_rule": "all_done"},
            {"name": "seed", "inputs": {}}
        ])
    );
}

#[test]
fn projects_canonical_once_scopes_and_rejects_unsupported_combinations() {
    let source = format!(
        "{HEADER}{SEED}  finish: {{callable: tasks.finish, after: [seed], retry: {{delay_ms: 5}}, \
         once: [{{partition: d2, asset: 'wh:orders'}}, {{asset: 'wh:audit'}}]}}\n"
    );
    let report: Value = serde_json::from_str(&validate_ordinary_yaml(&source).unwrap()).unwrap();
    assert_eq!(
        report["tasks"],
        json!([
            {"name": "finish", "inputs": {}, "after": ["seed"], "retry": {"delay_ms": 5},
             "once": [{"asset": "wh:audit"}, {"asset": "wh:orders", "partition": "d2"}]},
            {"name": "seed", "inputs": {}}
        ])
    );
    for (declaration, code) in [
        ("once: []", "YAML_INVALID_ONCE"),
        ("once: {asset: 'a b'}", "YAML_INVALID_ONCE"),
        (
            "once: [{asset: a}, {asset: a, partition: p}]",
            "YAML_INVALID_ONCE",
        ),
        (
            "once: {asset: a, loss_policy: retry_safe}",
            "YAML_UNKNOWN_FIELD",
        ),
        (
            "once: {asset: a}, loss_policy: retry_safe",
            "YAML_INVALID_ONCE",
        ),
        ("once: {asset: a}, deadline_at_ms: 250", "YAML_INVALID_ONCE"),
    ] {
        let source = format!("{HEADER}  seed: {{callable: tasks.seed, {declaration}}}\n");
        let error = validate_ordinary_yaml(&source).unwrap_err();
        assert!(
            format!("{error:?}").contains(code),
            "{declaration}: {error:?}"
        );
    }
}

#[test]
fn rejects_malformed_retry_at_the_policy_field() {
    for (policy, code, suffix, token) in [
        ("false", "YAML_EXPECTED_MAPPING", "", "false"),
        ("{backoff: fixed}", "YAML_REQUIRED_FIELD", "", "retry"),
        (
            "{delay_ms: 1, jitter_permille: 250}",
            "YAML_UNKNOWN_FIELD",
            "/jitter_permille",
            "jitter_permille",
        ),
    ] {
        assert_rejected(
            &format!("{HEADER}  seed: {{callable: tasks.seed, retry: {policy}}}\n"),
            code,
            &format!("/producers/seed/retry{suffix}"),
            token,
        );
    }
    // Each key out of the execution engine's range has its own code.
    for (field, code, tokens) in [
        (
            "delay_ms",
            "RETRY_DELAY_RANGE",
            &["0", "-1", "2592000001", "'5'", "5.0", "true"][..],
        ),
        (
            "max_retries",
            "RETRY_MAX_RETRIES_RANGE",
            &["0", "10001", "2.0", "'3'"][..],
        ),
        (
            "max_delay_ms",
            "RETRY_MAX_DELAY_RANGE",
            &["0", "2592000001", "null"][..],
        ),
        (
            "jitter",
            "RETRY_JITTER_RANGE",
            &["-0.1", "1.001", "0.0005", "2", "true", "'25%'"][..],
        ),
        ("backoff", "YAML_INVALID_RETRY_POLICY", &["linear"][..]),
    ] {
        for token in tokens {
            let base = if field == "delay_ms" {
                ""
            } else {
                "delay_ms: 1, "
            };
            assert_rejected(
                &format!(
                    "{HEADER}  seed: {{callable: tasks.seed, retry: {{{base}{field}: {token}}}}}\n"
                ),
                code,
                &format!("/producers/seed/retry/{field}"),
                token,
            );
        }
    }
    assert_eq!(
        validate_ordinary_yaml(&format!(
            "{HEADER}  seed: {{callable: tasks.seed, retry: {{delay_ms: 1, delay_ms: 2}}}}\n"
        ))
        .unwrap_err()
        .code,
        "YAML_DUPLICATE_KEY"
    );
}

/// The execution engine's retry range projects canonically, as the Python
/// declaration parser writes it: defaults omitted, jitter a number.
#[test]
fn projects_the_engine_retry_range_canonically() {
    let source = format!(
        "{HEADER}{SEED}{}",
        concat!(
            "  long: {callable: tasks.long, retry: {jitter: 0.25, max_delay_ms: 10800000, backoff: exponential, max_retries: 10000, delay_ms: 7200000}}\n",
            "  month: {callable: tasks.month, retry: {delay_ms: 2592000000, max_delay_ms: 2592000000}}\n",
            "  whole: {callable: tasks.whole, retry: {delay_ms: 1, jitter: 1}}\n",
            "  none: {callable: tasks.none, retry: {delay_ms: 1, jitter: 0, max_retries: 1, backoff: fixed}}\n",
        )
    );
    let report: Value = serde_json::from_str(&validate_ordinary_yaml(&source).unwrap()).unwrap();
    assert_eq!(
        report["tasks"],
        json!([
            {"name": "long", "inputs": {}, "retry": {"delay_ms": 7_200_000, "max_retries": 10_000,
             "backoff": "exponential", "max_delay_ms": 10_800_000, "jitter": 0.25}},
            {"name": "month", "inputs": {}, "retry": {"delay_ms": 2_592_000_000_u64, "max_delay_ms": 2_592_000_000_u64}},
            {"name": "none", "inputs": {}, "retry": {"delay_ms": 1}},
            {"name": "seed", "inputs": {}},
            {"name": "whole", "inputs": {}, "retry": {"delay_ms": 1, "jitter": 1.0}}
        ])
    );
}

/// `retry: {'on': [...]}` projects its names sorted; a list that is empty,
/// repeats a name or holds a non-name is `RETRY_ON_NAME` at the field. The
/// key is quoted: a bare `on` is a YAML 1.1 boolean.
#[test]
fn projects_retry_on_names_sorted_and_refuses_malformed_lists() {
    let source = format!(
        "{HEADER}  seed: {{callable: tasks.seed, retry: {{delay_ms: 1, 'on': [requests.exceptions.Timeout, ConnectionError]}}}}\n"
    );
    let report: Value = serde_json::from_str(&validate_ordinary_yaml(&source).unwrap()).unwrap();
    assert_eq!(
        report["tasks"][0]["retry"],
        json!({"delay_ms": 1, "on": ["ConnectionError", "requests.exceptions.Timeout"]})
    );
    for token in [
        "[]",
        "TimeoutError",
        "[E, E]",
        "[1]",
        "['a b']",
        "[a..b]",
        "[pkg.class]",
        "[builtins.TimeoutError]",
        "[[E]]",
    ] {
        assert_rejected(
            &format!(
                "{HEADER}  seed: {{callable: tasks.seed, retry: {{delay_ms: 1, 'on': {token}}}}}\n"
            ),
            "RETRY_ON_NAME",
            "/producers/seed/retry/on",
            // A flow sequence is located by its key.
            if token.starts_with('[') {
                "'on'"
            } else {
                token
            },
        );
    }
}

#[test]
fn projects_literal_deadline_with_retry_on_the_scalar_profile_only() {
    let source = format!(
        "{HEADER}{SEED}  timed: {{callable: tasks.timed, after: [seed], retry: {{delay_ms: 5}}, deadline_at_ms: {}}}\n",
        i64::MAX
    );
    let report: Value = serde_json::from_str(&validate_ordinary_yaml(&source).unwrap()).unwrap();
    assert_eq!(
        report["tasks"],
        json!([
            {"name": "seed", "inputs": {}},
            {"name": "timed", "inputs": {}, "after": ["seed"],
             "retry": {"delay_ms": 5}, "deadline_at_ms": i64::MAX}
        ])
    );
    let named = format!(
        "{HEADER}  seed: {{callable: tasks.seed, outputs: {{result: {{codec: json}}}}, deadline_at_ms: 1}}\n"
    );
    assert_eq!(
        validate_named_yaml(&named).unwrap_err().code,
        "YAML_UNKNOWN_FIELD"
    );
    assert_rejected(
        &format!("{HEADER}{SEED}deadline_at_ms: 1\n"),
        "YAML_UNKNOWN_FIELD",
        "/deadline_at_ms",
        "deadline_at_ms",
    );
}

#[test]
fn rejects_malformed_deadlines_at_the_literal() {
    for token in [
        "0",
        "-1",
        "'1'",
        "1.0",
        "true",
        "null",
        "1 + 1",
        "9223372036854775808",
    ] {
        assert_rejected(
            &format!("{HEADER}  seed: {{callable: tasks.seed, deadline_at_ms: {token}}}\n"),
            "YAML_INVALID_DEADLINE",
            "/producers/seed/deadline_at_ms",
            token,
        );
    }
}

#[test]
fn projects_control_only_all_done_on_the_scalar_profile() {
    let source = format!(
        "{HEADER}{SEED}  wait: {{callable: tasks.wait, retry: {{delay_ms: 1}}}}\n  join: {{callable: tasks.join, after: [wait, seed], trigger_rule: 'all_done'}}\n"
    );
    let report: Value = serde_json::from_str(&validate_ordinary_yaml(&source).unwrap()).unwrap();
    assert_eq!(
        report["tasks"],
        json!([
            {"name": "join", "inputs": {}, "after": ["seed", "wait"], "trigger_rule": "all_done"},
            {"name": "seed", "inputs": {}},
            {"name": "wait", "inputs": {}, "retry": {"delay_ms": 1}},
        ])
    );
    let named = format!(
        "{HEADER}  seed: {{callable: tasks.seed, outputs: {{result: {{codec: json}}}}, trigger_rule: all_done}}\n"
    );
    assert_eq!(
        validate_named_yaml(&named).unwrap_err().code,
        "UNSUPPORTED_YAML_IMPLEMENTATION"
    );
}

#[test]
fn projects_grouped_ordinary_hooks_and_requires_a_parent() {
    for rule in ["on_success", "on_failure"] {
        let source = format!(
            "{HEADER}{SEED}  verify: {{callable: tasks.verify}}\n  notify: {{callable: tasks.notify, after: [seed, verify], trigger_rule: {rule}}}\n"
        );
        let report: Value =
            serde_json::from_str(&validate_ordinary_yaml(&source).unwrap()).unwrap();
        assert_eq!(
            report["tasks"][0],
            json!({"name": "notify", "inputs": {}, "after": ["seed", "verify"], "trigger_rule": rule})
        );
        assert_rejected(
            &source.replace("[seed, verify]", "[]"),
            "YAML_INVALID_HOOK",
            "/producers/notify/trigger_rule",
            rule,
        );
    }
}

#[test]
fn refuses_invalid_all_done_at_the_declaration() {
    for clauses in [
        "",
        ", after: []",
        ", after: [seed], inputs: {}",
        ", after: [seed], inputs: {value: {task: seed, output: result}}",
        ", after: [seed], retry: {delay_ms: 1}",
    ] {
        assert_rejected(
            &format!(
                "{HEADER}{SEED}  join: {{callable: tasks.join, trigger_rule: all_done{clauses}}}\n"
            ),
            "YAML_INVALID_ALL_DONE",
            "/producers/join/trigger_rule",
            "all_done",
        );
    }
    for (name, seed, join_deadline) in [
        ("join", SEED, ", deadline_at_ms: 42"),
        (
            "seed",
            "  seed: {callable: tasks.seed, deadline_at_ms: 42}\n",
            "",
        ),
        (
            "a",
            "  a: {callable: tasks.a, deadline_at_ms: 42}\n  seed: {callable: tasks.seed}\n",
            "",
        ),
    ] {
        assert_rejected(
            &format!(
                "{HEADER}{seed}  join: {{callable: tasks.join, after: [seed], trigger_rule: all_done{join_deadline}}}\n"
            ),
            "YAML_ALL_DONE_WITH_DEADLINE",
            &format!("/producers/{name}/deadline_at_ms"),
            "42",
        );
    }
}

#[test]
fn projects_all_done_with_deadlines_only_in_a_managed_object_graph() {
    let source = format!(
        "{HEADER}  seed: {{callable: tasks.seed, output_codec: json, deadline_at_ms: 42}}\n  join: {{callable: tasks.join, after: [seed], trigger_rule: all_done, deadline_at_ms: 43}}\n"
    );
    let report: Value = serde_json::from_str(&validate_ordinary_yaml(&source).unwrap()).unwrap();
    assert_eq!(report["tasks"][0]["trigger_rule"], "all_done");
    assert_eq!(report["tasks"][0]["deadline_at_ms"], 43);
    assert_eq!(report["tasks"][1]["deadline_at_ms"], 42);
    assert_rejected(
        &source.replace(", output_codec: json", ""),
        "YAML_ALL_DONE_WITH_DEADLINE",
        "/producers/join/deadline_at_ms",
        "43",
    );
}

#[test]
fn refuses_richer_clauses_before_normalization_can_erase_them() {
    for field in [
        "aliases",
        "blueprints",
        "external",
        "groups",
        "keyed_expansions",
        "partition_predecessors",
        "registered",
        "steps",
        "views",
    ] {
        assert_rejected(
            &format!("{HEADER}{SEED}{field}: {{}}\n"),
            "YAML_UNKNOWN_FIELD",
            &format!("/{field}"),
            field,
        );
    }
    // A producer's recorded keys are `assets:`; `record_assets` is not a field.
    assert_rejected(
        &format!("{HEADER}  seed: {{callable: tasks.seed, assets: {{}}}}\n"),
        "YAML_INVALID_RECORDED_ASSETS",
        "/producers/seed/assets",
        "assets",
    );
    for (field, value) in [
        ("record_assets", "[]"),
        ("branch", "false"),
        ("input_windows", "{}"),
        (
            "scope",
            "{name: [local], account_scope: local, resource_scope: local}",
        ),
    ] {
        assert_rejected(
            &format!("{HEADER}  seed: {{callable: tasks.seed, {field}: {value}}}\n"),
            "YAML_UNKNOWN_FIELD",
            &format!("/producers/seed/{field}"),
            field,
        );
    }
    assert_rejected(
        &format!("{HEADER}  seed: {{callable: tasks.seed, outputs: {{}}}}\n"),
        "UNSUPPORTED_YAML_IMPLEMENTATION",
        "/producers/seed/outputs",
        "outputs",
    );
    for (field, clause) in [
        ("literal", "literal: null"),
        ("collection", "task: seed, output: result, collection: true"),
        (
            "mapping_relation_id",
            "task: seed, output: result, mapping_relation_id: ignored",
        ),
    ] {
        assert_rejected(
            &format!(
                "{HEADER}{SEED}  next: {{callable: tasks.next, inputs: {{value: {{{clause}}}}}}}\n"
            ),
            "YAML_UNKNOWN_FIELD",
            &format!("/producers/next/inputs/value/{field}"),
            field,
        );
    }
    // An ordinary asset input is an input port of one asset key text.
    assert_rejected(
        &format!(
            "{HEADER}{SEED}  next: {{callable: tasks.next, inputs: {{value: {{asset: {{namespace: sample, path: [raw]}}}}}}}}\n"
        ),
        "YAML_INVALID_INPUT_PORT",
        "/producers/next/inputs/value/asset",
        "asset",
    );
    for (clause, pointer, token) in [
        (
            "inputs: {value: {task: seed, output: other}}",
            "inputs/value/output",
            "other",
        ),
        ("trigger_rule: one_done", "trigger_rule", "one_done"),
    ] {
        assert_rejected(
            &format!("{HEADER}{SEED}  next: {{callable: tasks.next, {clause}}}\n"),
            "UNSUPPORTED_YAML_IMPLEMENTATION",
            &format!("/producers/next/{pointer}"),
            token,
        );
    }
}

#[test]
fn rejects_nonflat_names_foreign_callables_and_bad_graphs_at_source() {
    for (line, code, pointer, token) in [
        (
            "  stage/next: {callable: tasks.next}",
            "UNSUPPORTED_IDENTIFIER_PROFILE",
            "stage~1next",
            "stage/next",
        ),
        (
            "  next: {callable: pkg.next}",
            "YAML_INVALID_CALLABLE",
            "next/callable",
            "pkg.next",
        ),
        (
            "  next: {callable: tasks.next, inputs: {not-a-parameter: {task: seed, output: result}}}",
            "UNSUPPORTED_IDENTIFIER_PROFILE",
            "next/inputs/not-a-parameter",
            "not-a-parameter",
        ),
        (
            "  next: {callable: tasks.next, after: [missing]}",
            "YAML_UNKNOWN_DEPENDENCY",
            "next/after/0",
            "missing",
        ),
        (
            "  next: {callable: tasks.next, after: [seed, seed]}",
            "YAML_DUPLICATE_DEPENDENCY",
            "next/after/1",
            "seed",
        ),
        (
            "  next: {callable: tasks.next, inputs: {value: {task: missing, output: result}}}",
            "YAML_UNKNOWN_DEPENDENCY",
            "next/inputs/value/task",
            "missing",
        ),
        (
            "  next: {callable: tasks.next, after: [next]}",
            "YAML_CONTROL_CYCLE",
            "next",
            "next",
        ),
    ] {
        assert_rejected(
            &format!("{HEADER}{SEED}{line}\n"),
            code,
            &format!("/producers/{pointer}"),
            token,
        );
    }
    assert_rejected(
        &format!(
            "{HEADER}  next: {{callable: tasks.next, after: [seed]}}\n  seed: {{callable: tasks.seed, inputs: {{value: {{task: next, output: result}}}}}}\n"
        ),
        "YAML_CONTROL_CYCLE",
        "/producers/next",
        "next",
    );
}

#[test]
fn admits_at_most_sixty_four_named_tasks() {
    let mut source = HEADER.to_owned();
    for i in 0..64 {
        source.push_str(&format!("  task_{i}: {{callable: tasks.task_{i}}}\n"));
    }
    let report: Value = serde_json::from_str(&validate_ordinary_yaml(&source).unwrap()).unwrap();
    assert_eq!(report["tasks"].as_array().unwrap().len(), 64);
    source.push_str(SEED);
    assert_rejected(&source, "RESOURCE_LIMIT", "/producers", "producers");
}

#[test]
fn retains_existing_admission_and_richer_asset_workflow() {
    let source =
        format!("{HEADER}  stage/seed: {{callable: pkg.seed, assets: {{}}}}\nblueprints: {{}}\n");
    let admission = Admission {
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
    };
    assert!(validate(&source, Mode::AssetWorkflow, admission).is_ok());
    assert_eq!(
        validate_ordinary_yaml(&source).unwrap_err().code,
        "YAML_UNKNOWN_FIELD"
    );
    assert_eq!(
        validate_ordinary_yaml(&format!("{HEADER}{SEED}{SEED}"))
            .unwrap_err()
            .code,
        "YAML_DUPLICATE_KEY"
    );
    assert_eq!(
        validate_ordinary_yaml(&format!("{}\n{HEADER}{SEED}", " ".repeat(64 * 1024)))
            .unwrap_err()
            .code,
        "RESOURCE_LIMIT"
    );
}

/// Structural columns reuse: several producers may name one `tasks`
/// callable; a producer of another name's callable projects `function`, and
/// a producer named like its callable projects nothing new.
#[test]
fn producers_may_share_one_callable() {
    let source = format!(
        "{HEADER}{SEED}  next: {{callable: tasks.seed}}\n  other: {{callable: tasks.shared}}\n"
    );
    let report: Value = serde_json::from_str(&validate_ordinary_yaml(&source).unwrap()).unwrap();
    assert_eq!(
        report["tasks"],
        json!([
            {"name":"next","inputs":{},"function":"seed"},
            {"name":"other","inputs":{},"function":"shared"},
            {"name":"seed","inputs":{}},
        ]),
    );
    assert_rejected(
        &format!("{HEADER}  next: {{callable: other.seed}}\n"),
        "YAML_INVALID_CALLABLE",
        "/producers/next/callable",
        "other.seed",
    );
}

#[test]
fn projects_input_ports_beside_data_inputs_with_options_as_written() {
    let source = format!(
        "{HEADER}{SEED}{}",
        concat!(
            "  total:\n    callable: tasks.total\n    inputs:\n",
            "      up: {task: seed, output: result}\n",
            "      hours: {asset: 'sales:hourly'}\n",
            "      before: {asset: 'sales:daily', mapping: {window: {offset: -1}}, missing: wait, from: 'sales:daily'}\n",
            "      geo: {asset: 'geo:sales', mapping: {dimensions: {region: all}}}\n",
            "      news: {asset: 'raw:orders', unconsumed: true, limit: 8, versions: all, order: independent, start: '2024-01-01', name: loads, allow_empty: true}\n",
        )
    );
    let report: Value = serde_json::from_str(&validate_ordinary_yaml(&source).unwrap()).unwrap();
    assert_eq!(
        report["tasks"][1],
        json!({"name":"total","inputs":{"up":"seed"},"ports":{
            "before":{"asset":"sales:daily","mapping":{"window":{"offset":-1}},"missing":"wait","from":"sales:daily"},
            "geo":{"asset":"geo:sales","mapping":{"dimensions":{"region":"all"}}},
            "hours":{"asset":"sales:hourly"},
            "news":{"asset":"raw:orders","unconsumed":true,"limit":8,"versions":"all",
                "order":"independent","start":"2024-01-01","name":"loads","allow_empty":true},
        }})
    );
    // Without a port the report keeps its bytes.
    let plain = format!("{HEADER}{SEED}");
    let report: Value = serde_json::from_str(&validate_ordinary_yaml(&plain).unwrap()).unwrap();
    assert_eq!(report["tasks"], json!([{"name":"seed","inputs":{}}]));
    let port = |entry: &str| {
        format!("{HEADER}{SEED}  total: {{callable: tasks.total, inputs: {{d: {entry}}}}}\n")
    };
    for (entry, code, pointer, token) in [
        (
            "{asset: 'sales:daily', task: seed}",
            "YAML_INVALID_INPUT_PORT",
            "/producers/total/inputs/d/task",
            "task",
        ),
        (
            "{asset: daily}",
            "YAML_INVALID_INPUT_PORT",
            "/producers/total/inputs/d/asset",
            "daily",
        ),
        (
            "{asset: [a]}",
            "YAML_INVALID_INPUT_PORT",
            "/producers/total/inputs/d/asset",
            "asset",
        ),
        (
            "{task: seed, output: result, mapping: all}",
            "YAML_INVALID_INPUT_PORT",
            "/producers/total/inputs/d/mapping",
            "mapping",
        ),
        (
            "{asset: 'sales:daily', every: all}",
            "YAML_UNKNOWN_FIELD",
            "/producers/total/inputs/d/every",
            "every",
        ),
    ] {
        assert_rejected(&port(entry), code, pointer, token);
    }
    // The named-return form has no input ports.
    assert!(validate_named_yaml(&port("{asset: 'sales:daily'}")).is_err());
}

#[test]
fn a_source_input_names_the_parameter_a_capturing_task_polls() {
    let source = format!(
        "{HEADER}  extract: {{callable: tasks.extract, inputs: {{src: {{source: orders}}}}}}\n"
    );
    let report: Value = serde_json::from_str(&validate_ordinary_yaml(&source).unwrap()).unwrap();
    assert_eq!(
        report["tasks"][0],
        json!({"name":"extract","inputs":{},"source":{"parameter":"src","name":"orders"}})
    );
    let entry = |inputs: &str| {
        format!("{HEADER}{SEED}  extract: {{callable: tasks.extract, inputs: {inputs}}}\n")
    };
    for (inputs, pointer, token) in [
        (
            "{src: {source: orders, asset: 'sales:daily'}}",
            "/producers/extract/inputs/src/source",
            "source",
        ),
        (
            "{a: {source: orders}, b: {source: refunds}}",
            "/producers/extract/inputs/b/source",
            "source",
        ),
        (
            "{src: {source: 'not a name'}}",
            "/producers/extract/inputs/src/source",
            "'not a name'",
        ),
    ] {
        assert_rejected(&entry(inputs), "YAML_INVALID_SOURCE", pointer, token);
    }
    // The named-return form has no sources.
    assert!(validate_named_yaml(&entry("{src: {source: orders}}")).is_err());
}
