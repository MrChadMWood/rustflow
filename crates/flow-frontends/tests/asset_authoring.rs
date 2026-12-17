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

fn manifest(source: &str) -> Value {
    let report = validate(source, Mode::AssetWorkflow, admission()).unwrap();
    serde_json::from_str::<Value>(&report).unwrap()["manifest"].clone()
}

const FRAGMENT_PREFIX: &str = "\
# café
schema_version: 1
dag_id: generated
producers:
  'z/seed':
    callable: tasks.seed
    assets:
      'raw output': {namespace: 'Demo', path: ['Sales Daily', '2026']}
fragments:
  - producers:
      a/final:
        callable: tasks.finish
        inputs:
          payload: {task: z/seed, output: 'raw output'}
        assets:
          \"own output\": {namespace: 'demo', path: ['Sales Daily', '2026']}
";

fn source_slice<'a>(source: &'a str, origin: &Value) -> &'a str {
    let start = origin["start_byte"].as_u64().unwrap() as usize;
    let end = origin["end_byte"].as_u64().unwrap() as usize;
    &source[start..end]
}

fn diagnostic(source: &str, code: &str) -> Value {
    let failure = validate(source, Mode::AssetWorkflow, admission()).unwrap_err();
    assert_eq!(failure.code, code);
    let report: Value = serde_json::from_str(failure.diagnostic.as_deref().unwrap()).unwrap();
    assert!(report.get("manifest").is_none());
    assert_eq!(report["execution_authorized"], false);
    assert_eq!(report["apply_authorized"], false);
    assert_eq!(report["error"]["code"], code);
    report["error"].clone()
}

#[test]
fn asset_producer_fragments_preserve_keys_and_anchor_real_output_definitions() {
    let source = FRAGMENT_PREFIX.replace('\n', "\r\n");
    let manifest = manifest(&source);
    let tasks = manifest["producers"].as_array().unwrap();
    assert_eq!(tasks[0]["path"], "a/final");
    assert_eq!(
        tasks[0]["bindings"]["payload"],
        json!({"kind":"output","task_path":"z/seed","output_name":"raw output"})
    );
    assert_eq!(
        tasks[0]["assets"]["own output"],
        json!({"namespace":"demo","path":["Sales Daily","2026"]})
    );
    assert_eq!(
        tasks[1]["assets"]["raw output"],
        json!({"namespace":"Demo","path":["Sales Daily","2026"]})
    );

    let conflict = source.replace("namespace: 'demo'", r#"namespace: "\u0044emo""#);
    let error = diagnostic(&conflict, "DUPLICATE_ASSET_DECLARATION");
    assert_eq!(
        error["pointer"],
        "/fragments/0/producers/a~1final/assets/own output"
    );
    assert_eq!(
        source_slice(&conflict, &error["first_source"]),
        "'raw output'"
    );
    assert_eq!(source_slice(&conflict, &error["source"]), "\"own output\"");
    assert_eq!(error["first_source"]["line"], 8);
    assert_eq!(error["source"]["line"], 16);
    assert!(error.get("conflicting_values").is_none());

    let duplicate = source.replace("a/final:", "'z/seed':");
    let error = diagnostic(&duplicate, "YAML_DUPLICATE_KEY");
    assert_eq!(source_slice(&duplicate, &error["first_source"]), "'z/seed'");
    assert_eq!(source_slice(&duplicate, &error["source"]), "'z/seed'");
}

#[test]
fn empty_detached_fragment_retains_its_container_key_anchor() {
    let source = "# café\r\nschema_version: 1\r\ndag_id: generated\r\n'fragments':\r\n  - {}\r\n";
    let error = diagnostic(source, "YAML_REQUIRED_FIELD");
    assert_eq!(error["pointer"], "/fragments/0");
    assert_eq!(error["source"]["coverage"], "KEY_ANCHOR");
    assert_eq!(source_slice(source, &error["source"]), "'fragments'");
    assert_eq!(error["source"]["line"], 4);
    assert_eq!(error["source"]["column"], 1);
}

#[test]
fn predecessor_fragments_compare_exact_pins_in_the_same_label() {
    use flow_model::{asset::AssetPayload, partition::MappingDeclaration};
    let limits = flow_model::Limits {
        bytes: 32768,
        depth: 32,
        nodes: 8192,
        integer_digits: 4096,
    };
    let space = format!("partition_space:sha256:{}", "c".repeat(64));
    let mapping = |from| {
        let declaration = MappingDeclaration::parse(
            &json!({"source_space_revision_id":space,"target_space_revision_id":space,"pairs":[[from, 1]]}),
            limits,
        )
        .unwrap();
        AssetPayload::Mapping(declaration).record(limits).unwrap()["record_id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let initial = mapping(0);
    let alternate = mapping(1);
    let axis = format!("partition_time_axis:sha256:{}", "b".repeat(64));
    let group = format!(
        "      balance:\n        axis_binding_id: '{axis}'\n        mapping_relation_id: '{initial}'\n        grain: DAY\n        start_local_seconds: '0'\n        end_local_seconds: '172800'\n        lag_grains: '1'\n        state_tasks: [z/seed, a/final]\n        state_output_name: result\n        predecessor_input_name: previous\n"
    );
    let original = format!("{FRAGMENT_PREFIX}  - partition_predecessors:\n{group}");
    let equal_pin = format!(
        "{original}  - partition_predecessors:\n      'balance':\n        'mapping_relation_id': \"{initial}\"\n"
    );
    let merged = manifest(&equal_pin);
    assert_eq!(merged, manifest(&original));
    assert_eq!(
        merged["partition_predecessors"]["balance"]["mapping_relation_id"],
        initial
    );
    assert_eq!(
        merged["partition_predecessors"]["balance"]["state_tasks"],
        json!(["a/final", "z/seed"])
    );
    let different_label = format!(
        "{original}  - partition_predecessors:\n{}",
        group
            .replace("balance:", "other:")
            .replace(&initial, &alternate)
    );
    assert_eq!(
        manifest(&different_label)["partition_predecessors"]["other"]["mapping_relation_id"],
        alternate
    );

    for conflict in [
        equal_pin.replace(&format!("\"{initial}\""), &format!("\"{alternate}\"")),
        format!(
            "{original}  - partition_predecessors:\n{}",
            group.replace(&initial, &alternate)
        ),
    ] {
        let conflict = conflict.replace('\n', "\r\n");
        let error = diagnostic(&conflict, "CONFLICTING_PREDECESSOR_MAPPING");
        assert_eq!(
            error["pointer"],
            "/fragments/2/partition_predecessors/balance/mapping_relation_id"
        );
        assert_eq!(error["conflicting_values"], json!([initial, alternate]));
        assert_eq!(
            source_slice(&conflict, &error["first_source"]),
            format!("'{initial}'")
        );
        let current = source_slice(&conflict, &error["source"]);
        assert!(current == format!("'{alternate}'") || current == format!("\"{alternate}\""));
    }
    let invalid_pin = equal_pin.replace(&format!("\"{initial}\""), "'LATEST'");
    diagnostic(&invalid_pin, "INVALID_ASSET_REFERENCE");
    let unknown_fragment_section = format!("{original}  - external: []\n");
    diagnostic(&unknown_fragment_section, "YAML_UNKNOWN_FIELD");
}

#[test]
fn task_origins_are_raw_yaml_key_anchors_separate_from_sorted_semantics() {
    let source = "# é\r\nschema_version: 1\r\ndag_id: anchors\r\nproducers:\r\n  'stage/z':\r\n    callable: tasks.finish\r\n    inputs:\r\n      value: {task: stage/a, output: result}\r\n  stage/a: {callable: tasks.seed}\r\n";
    let report: Value =
        serde_json::from_str(&validate(source, Mode::AssetWorkflow, admission()).unwrap()).unwrap();
    assert_eq!(report["task_origins"]["coverage"], "TASK_KEY_ANCHOR");
    assert_eq!(report["manifest"]["producers"][0]["path"], "stage/a");
    for (path, raw, line) in [("stage/z", "'stage/z'", "5"), ("stage/a", "stage/a", "9")] {
        let anchor = &report["task_origins"]["paths"][path];
        let start = anchor["byte_start"]
            .as_str()
            .unwrap()
            .parse::<usize>()
            .unwrap();
        let end = anchor["byte_end"]
            .as_str()
            .unwrap()
            .parse::<usize>()
            .unwrap();
        assert_eq!(&source[start..end], raw);
        assert_eq!(anchor["line"], line);
        assert_eq!(anchor["column"], "3");
    }
    assert!(report["manifest"].get("task_origins").is_none());
}

#[test]
fn predecessor_root_normalizes_paths_without_inventing_callable_ports() {
    let axis = format!("partition_time_axis:sha256:{}", "b".repeat(64));
    let relation = format!("partition_mapping:sha256:{}", "a".repeat(64));
    let source = format!(
        "schema_version: 1\ndag_id: states\nproducers:\n  seed:\n    callable: tasks.seed\n  last:\n    callable: tasks.last\npartition_predecessors:\n  balance: {{axis_binding_id: '{axis}', mapping_relation_id: '{relation}', grain: DAY, start_local_seconds: '0', end_local_seconds: '172800', lag_grains: '1', state_tasks: [seed, last], state_output_name: unknown_until_import, predecessor_input_name: previous}}\n"
    );
    let result = manifest(&source);
    assert_eq!(
        result["partition_predecessors"]["balance"],
        json!({
            "axis_binding_id":axis,"mapping_relation_id":relation,"grain":"DAY",
            "start_local_seconds":"0","end_local_seconds":"172800","lag_grains":"1",
            "state_tasks":["last","seed"],"state_output_name":"unknown_until_import","predecessor_input_name":"previous"
        })
    );
    // This passive manifest intentionally has no output contracts. Syntax-only
    // success does not attest callable association, native roots or execution.
    assert!(result["producers"][0].get("outputs").is_none());
    let overlapping = format!(
        "{source}  overlap: {}",
        source.split_once("  balance: ").unwrap().1
    );
    assert_eq!(
        manifest(&overlapping)["partition_predecessors"]
            .as_object()
            .unwrap()
            .len(),
        2
    );
    // Find this complete unchanged fixture's positive schema allowance; zero is
    // INVALID_LIMITS at admission and cannot exercise predecessor work refusal.
    let (mut low, mut high) = (1, admission().schema_work);
    while low < high {
        let mid = low + (high - low) / 2;
        let mut bounded = admission();
        bounded.schema_work = mid;
        if validate(&overlapping, Mode::AssetWorkflow, bounded).is_ok() {
            high = mid;
        } else {
            low = mid + 1;
        }
    }
    assert!(low > 1);
    eprintln!("predecessor overlapping YAML exact schema_work={low}");
    let mut exact = admission();
    exact.schema_work = low;
    validate(&overlapping, Mode::AssetWorkflow, exact).unwrap();
    let mut short = admission();
    short.schema_work = low - 1;
    assert_eq!(
        validate(&overlapping, Mode::AssetWorkflow, short)
            .unwrap_err()
            .code,
        "RESOURCE_LIMIT"
    );
    assert_eq!(manifest(&source), result);
    let mut small_reply = admission();
    small_reply.response_bytes = 1;
    assert_eq!(
        validate(&source, Mode::AssetWorkflow, small_reply)
            .unwrap_err()
            .code,
        "RESOURCE_LIMIT"
    );
    assert_eq!(manifest(&source), result);
}

#[test]
fn predecessor_root_rejects_primitive_late_duplicate_unknown_and_noncanonical_queries() {
    let axis = format!("partition_time_axis:sha256:{}", "b".repeat(64));
    let relation = format!("partition_mapping:sha256:{}", "a".repeat(64));
    let prefix = "schema_version: 1\ndag_id: states\nproducers:\n  seed:\n    callable: tasks.seed\n  last:\n    callable: tasks.last\n";
    let group = format!(
        "{{axis_binding_id: '{axis}', mapping_relation_id: '{relation}', grain: DAY, start_local_seconds: '0', end_local_seconds: '172800', lag_grains: '1', state_tasks: [seed, last], state_output_name: result, predecessor_input_name: previous}}"
    );
    assert!(manifest(prefix).get("partition_predecessors").is_none());
    for primitive in ["null", "{}", "[]", "7"] {
        assert!(
            validate(
                &format!("{prefix}partition_predecessors: {primitive}\n"),
                Mode::AssetWorkflow,
                admission()
            )
            .is_err()
        );
    }
    for bad in [
        "null".to_owned(),
        "{}".to_owned(),
        group.replace("[seed, last]", "[seed, seed]"),
        group.replace("[seed, last]", "[seed, missing]"),
        group.replace("[seed, last]", "[seed, null]"),
        group.replace("[seed, last]", "[]"),
        group.replace("lag_grains: '1'", "lag_grains: '0'"),
        group.replace("grain: DAY", "grain: WEEK"),
        group.replace("start_local_seconds: '0'", "start_local_seconds: 0"),
        group.replace("end_local_seconds: '172800'", "end_local_seconds: '01'"),
        group.replace(
            "predecessor_input_name: previous",
            "predecessor_input_name: previous, extra: null",
        ),
    ] {
        let source =
            format!("{prefix}partition_predecessors:\n  balance: {group}\n  zz_late: {bad}\n");
        assert!(
            validate(&source, Mode::AssetWorkflow, admission()).is_err(),
            "{bad}"
        );
    }
    assert!(
        manifest(&format!(
            "{prefix}partition_predecessors:\n  balance: {group}\n"
        ))
        .get("partition_predecessors")
        .is_some()
    );
}

#[test]
fn exact_literals_and_explicit_links_share_the_existing_value_contract() {
    let value = manifest(
        "schema_version: 1\ndag_id: assets\nproducers:\n  first:\n    callable: tasks.first\n    inputs:\n      number: {literal: 9223372036854775809}\n      missing: {literal: null}\n      enabled: {literal: false}\n    assets:\n      result: {namespace: demo, path: [raw]}\n  second:\n    callable: tasks.second\n    inputs:\n      value: {task: first, output: result}\n",
    );
    let producers = value["producers"].as_array().unwrap();
    assert_eq!(
        producers[0]["bindings"]["number"],
        json!({"kind":"literal","value":{"tag":"int","decimal":"9223372036854775809"}})
    );
    assert_eq!(
        producers[0]["bindings"]["missing"],
        json!({"kind":"literal","value":{"tag":"null"}})
    );
    assert_eq!(
        producers[0]["bindings"]["enabled"],
        json!({"kind":"literal","value":{"tag":"bool","value":false}})
    );
    assert_eq!(
        producers[1]["bindings"]["value"],
        json!({"kind":"output","task_path":"first","output_name":"result"})
    );
}

#[test]
fn mapped_binding_preserves_the_exact_named_output_and_rejects_other_binding_kinds() {
    let relation = format!("partition_mapping:sha256:{}", "a".repeat(64));
    let prefix = "schema_version: 1\ndag_id: mapped\nproducers:\n  first:\n    callable: tasks.first\n  second:\n    callable: tasks.second\n    inputs:\n";
    let value = manifest(&format!(
        "{prefix}      value: {{task: first, output: result, mapping_relation_id: '{relation}'}}\n"
    ));
    assert_eq!(
        value["producers"][1]["bindings"]["value"],
        json!({"kind":"output","task_path":"first","output_name":"result","mapping_relation_id":relation})
    );
    for binding in [
        "{task: first, output: result, mapping_relation_id: null}".to_owned(),
        "{task: first, output: result, mapping_relation_id: ''}".to_owned(),
        format!("{{literal: 7, mapping_relation_id: '{relation}'}}"),
        format!("{{asset: {{namespace: demo, path: [x]}}, mapping_relation_id: '{relation}'}}"),
    ] {
        assert!(
            validate(
                &format!("{prefix}      value: {binding}\n"),
                Mode::AssetWorkflow,
                admission()
            )
            .is_err()
        );
    }
}

#[test]
fn required_windows_normalize_exactly_and_late_malformed_groups_refuse() {
    let relation = format!("partition_mapping:sha256:{}", "a".repeat(64));
    let binding = format!("partition_time_axis:sha256:{}", "b".repeat(64));
    let prefix = format!(
        "schema_version: 1\ndag_id: windows\nproducers:\n  first:\n    callable: tasks.first\n  second:\n    callable: tasks.second\n    inputs:\n      value: {{task: first, output: result, mapping_relation_id: '{relation}'}}\n"
    );
    let window = format!(
        "{{axis_binding_id: '{binding}', grain: HOUR, anchor_local_seconds: '0', preceding_grains: '0'}}"
    );
    let group = format!("{{input_names: [value], window: {window}}}");
    let valid = format!("{prefix}    input_windows:\n      hours: {group}\n");
    assert!(
        manifest(&prefix)["producers"][1]
            .get("input_windows")
            .is_none()
    );
    assert_eq!(
        manifest(&valid)["producers"][1]["input_windows"],
        json!({"hours":{
        "input_names":["value"],"window":{"axis_binding_id":binding,"grain":"HOUR",
        "anchor_local_seconds":"0","preceding_grains":"0"}}})
    );
    for invalid in ["null".to_owned(), "{}".to_owned(), "7".to_owned()] {
        assert!(
            validate(
                &format!("{prefix}    input_windows: {invalid}\n"),
                Mode::AssetWorkflow,
                admission()
            )
            .is_err()
        );
    }
    for invalid in [
        "null".to_owned(),
        format!("{{input_names: [], window: {window}}}"),
        format!("{{input_names: [value, value], window: {window}}}"),
        format!("{{input_names: [absent], window: {window}}}"),
        format!("{{input_names: [value], window: {window}, extra: null}}"),
        format!(
            "{{input_names: [value], window: {}}}",
            window.replace("grain: HOUR", "grain: WEEK")
        ),
        format!(
            "{{input_names: [value], window: {}}}",
            window.replace("anchor_local_seconds: '0'", "anchor_local_seconds: 0")
        ),
    ] {
        let rejected = format!("{valid}      zz_late: {invalid}\n");
        let error = validate(&rejected, Mode::AssetWorkflow, admission()).unwrap_err();
        let diagnostic: Value = serde_json::from_str(error.diagnostic.as_ref().unwrap()).unwrap();
        let expected_pointer = if invalid.contains("anchor_local_seconds: 0") {
            "/producers/second/input_windows/zz_late/window/anchor_local_seconds"
        } else {
            "/producers/second/input_windows"
        };
        assert_eq!(diagnostic["error"]["pointer"], expected_pointer);
        assert_eq!(
            manifest(&valid)["producers"][1]["input_windows"]["hours"]["input_names"],
            json!(["value"])
        );
    }
    let nonmapped = valid.replace(&format!(", mapping_relation_id: '{relation}'"), "");
    assert_eq!(
        validate(&nonmapped, Mode::AssetWorkflow, admission())
            .unwrap_err()
            .code,
        "INVALID_MAPPED_DATA_INPUT"
    );
    // Both groups consume one schema-work allowance; no fresh per-group budget.
    let doubled = format!("{valid}      overlap: {group}\n");
    let minimum = |source: &str| {
        let (mut low, mut high) = (0, admission().schema_work);
        while low < high {
            let mid = low + (high - low) / 2;
            let mut limits = admission();
            limits.schema_work = mid;
            if validate(source, Mode::AssetWorkflow, limits).is_ok() {
                high = mid;
            } else {
                low = mid + 1;
            }
        }
        low
    };
    let exact = minimum(&doubled);
    assert!(exact > minimum(&valid));
    for work in [exact, exact - 1, 0, exact] {
        let mut limits = admission();
        limits.schema_work = work;
        assert_eq!(
            validate(&doubled, Mode::AssetWorkflow, limits).is_ok(),
            work == exact
        );
    }
}

#[test]
fn manifest_permutation_changes_no_normalized_authoring_meaning() {
    let a =
        "  a:\n    callable: tasks.a\n    assets:\n      result: {namespace: demo, path: [a]}\n";
    let b = "  b:\n    callable: tasks.b\n    inputs:\n      value: {task: a, output: result}\n";
    let prefix = "schema_version: 1\ndag_id: assets\nproducers:\n";
    assert_eq!(
        manifest(&format!("{prefix}{a}{b}")),
        manifest(&format!("{prefix}{b}{a}"))
    );
}

#[test]
fn malformed_or_ambiguous_manifest_never_claims_execution_authority() {
    for (source, code) in [
        (
            "schema_version: 1\ndag_id: assets\nproducers:\n  a:\n    callable: tasks.a\n    inputs:\n      value: {task: absent, output: result}\n",
            "YAML_UNKNOWN_DEPENDENCY",
        ),
        (
            "schema_version: 1\ndag_id: assets\nproducers:\n  a:\n    callable: tasks.a\n    credentials: token\n",
            "YAML_UNKNOWN_FIELD",
        ),
        (
            "schema_version: 1\ndag_id: assets\nproducers:\n  a:\n    callable: tasks.a\n    assets:\n      left: {namespace: demo, path: [same]}\n      right: {namespace: demo, path: [same]}\n",
            "DUPLICATE_ASSET_DECLARATION",
        ),
        (
            "schema_version: 1\ndag_id: assets\nproducers:\n  a:\n    callable: tasks.a\n    inputs:\n      value: {literal: null, task: a, output: result}\n",
            "YAML_UNKNOWN_FIELD",
        ),
    ] {
        assert_eq!(
            validate(source, Mode::AssetWorkflow, admission())
                .unwrap_err()
                .code,
            code
        );
    }
    // Key ranges refer to the original UTF-8/CRLF text, not its decoded value
    // or the containing mapping. Container-valued unknown fields work too.
    let prefix = "# café\r\nschema_version: 1\r\ndag_id: assets\r\nproducers:\r\n  a:\r\n    callable: tasks.a\r\n";
    for (suffix, raw_key, pointer, line, column) in [
        (
            "    credentials: token\r\n",
            "credentials",
            "/producers/a/credentials",
            7,
            5,
        ),
        (
            "    'é/~': {private: token}\r\n",
            "'é/~'",
            "/producers/a/é~1~0",
            7,
            5,
        ),
        (
            "    scope: {name: [local], account_scope: local, resource_scope: local, unknown: 1}\r\n",
            "unknown",
            "/producers/a/scope/unknown",
            7,
            73,
        ),
        ("unexpected: []\r\n", "unexpected", "/unexpected", 7, 1),
    ] {
        let source = format!("{prefix}{suffix}");
        let failure = validate(&source, Mode::AssetWorkflow, admission()).unwrap_err();
        assert_eq!(failure.code, "YAML_UNKNOWN_FIELD");
        let report: Value = serde_json::from_str(&failure.diagnostic.unwrap()).unwrap();
        let start = source.find(raw_key).unwrap();
        assert_eq!(report["error"]["pointer"], pointer);
        assert_eq!(report["error"]["source"]["start_byte"], start);
        assert_eq!(report["error"]["source"]["end_byte"], start + raw_key.len());
        assert_eq!(report["error"]["source"]["line"], line);
        assert_eq!(report["error"]["source"]["column"], column);
        assert_eq!(report["execution_authorized"], false);
        assert_eq!(report["apply_authorized"], false);
        let diagnostic_len = validate(&source, Mode::AssetWorkflow, admission())
            .unwrap_err()
            .diagnostic
            .unwrap()
            .len();
        for cap in [diagnostic_len, diagnostic_len - 1] {
            let mut limits = admission();
            limits.response_bytes = cap;
            let bounded = validate(&source, Mode::AssetWorkflow, limits).unwrap_err();
            assert_eq!(bounded.code, "YAML_UNKNOWN_FIELD");
            assert_eq!(bounded.diagnostic.is_some(), cap == diagnostic_len);
        }
    }
    assert!(validate(prefix, Mode::AssetWorkflow, admission()).is_ok());
}

#[test]
fn manifest_response_and_work_limits_remain_real_boundaries() {
    let source = "schema_version: 1\ndag_id: assets\nproducers:\n  a:\n    callable: tasks.a\n";
    let valid = validate(source, Mode::AssetWorkflow, admission()).unwrap();
    let mut limits = admission();
    limits.response_bytes = valid.len();
    assert_eq!(
        validate(source, Mode::AssetWorkflow, limits).unwrap(),
        valid
    );
    limits.response_bytes -= 1;
    assert_eq!(
        validate(source, Mode::AssetWorkflow, limits)
            .unwrap_err()
            .code,
        "RESOURCE_LIMIT"
    );
    limits = admission();
    limits.schema_work = 1;
    assert_eq!(
        validate(source, Mode::AssetWorkflow, limits)
            .unwrap_err()
            .code,
        "RESOURCE_LIMIT"
    );
    limits = admission();
    limits.parser.work = 1;
    assert_eq!(
        validate(source, Mode::AssetWorkflow, limits)
            .unwrap_err()
            .code,
        "RESOURCE_LIMIT"
    );
    limits = admission();
    limits.retained_bytes = 1;
    assert_eq!(
        validate(source, Mode::AssetWorkflow, limits)
            .unwrap_err()
            .code,
        "RESOURCE_LIMIT"
    );
}

#[test]
fn runnable_identifier_and_scope_profiles_reject_before_preparation() {
    let prefix =
        "schema_version: 1\ndag_id: assets\nproducers:\n  first:\n    callable: tasks.first\n";
    for (suffix, code) in [
        (
            "    scope: {name: [], account_scope: local, resource_scope: local}\n",
            "INVALID_ASSET_DECLARATION",
        ),
        (
            "    scope: {name: [local, bad/path], account_scope: local, resource_scope: local}\n",
            "INVALID_ASSET_DECLARATION",
        ),
        (
            "    scope: {name: [local], account_scope: bad/path, resource_scope: local}\n",
            "INVALID_ASSET_DECLARATION",
        ),
        ("    scope: null\n", "YAML_EXPECTED_MAPPING"),
        (
            "    scope: {name: [local], account_scope: local, resource_scope: local, unknown: 1}\n",
            "YAML_UNKNOWN_FIELD",
        ),
        (
            "    assets:\n      result: {namespace: demo, path: [café]}\n",
            "UNSUPPORTED_IDENTIFIER_PROFILE",
        ),
        (
            "    assets:\n      result: {namespace: demo, path: [cafe\u{301}]}\n",
            "UNSUPPORTED_IDENTIFIER_PROFILE",
        ),
    ] {
        assert_eq!(
            validate(
                &format!("{prefix}{suffix}"),
                Mode::AssetWorkflow,
                admission()
            )
            .unwrap_err()
            .code,
            code
        );
    }
}

#[test]
fn structural_assertions_are_not_confused_with_serialized_reply_bytes() {
    let mut source = "schema_version: 1\ndag_id: assets\nproducers:\n  first:\n    callable: tasks.first\n    inputs:\n".to_owned();
    for index in 0..16 {
        source.push_str(&format!("      value{index}: {{literal: 1}}\n"));
    }
    let mut limits = admission();
    limits.schema_work = 128;
    let report = validate(&source, Mode::AssetWorkflow, limits).unwrap();
    assert!(report.len() > limits.schema_work);
    let parsed: Value = serde_json::from_str(&report).unwrap();
    assert_eq!(
        parsed["manifest"]["producers"][0]["bindings"]
            .as_object()
            .unwrap()
            .len(),
        16
    );
    limits.schema_work = 64;
    assert_eq!(
        validate(&source, Mode::AssetWorkflow, limits)
            .unwrap_err()
            .code,
        "RESOURCE_LIMIT"
    );
}
