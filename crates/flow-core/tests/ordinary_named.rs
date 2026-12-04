use flow_core::{
    normalize,
    ordinary_named::{lower_definition, yaml::lower_reviewed_definition},
};
use flow_model::{
    Error, identity,
    ordinary_object::{CodecId, DEFAULT_OBJECT_BYTES, ObjectCodec},
    profile::{self, OperationalProfile},
    result_bundle::NamedReturnContract,
    workflow::partitions::ports::{TaskOwner, TaskPort},
};
use serde_json::{Value, json};
use std::{path::Path, process::Command};

// Run exactly the SDK source used in the authoring test. Neither task body is
// called: module construction declares the graph and emits its Definition.
const SDK_FIXTURE: &str = r#"
import json
import sys

sys.path[:0] = [sys.argv[1], sys.argv[2]]
from test_named_output_authoring import SOURCE, definition

print(json.dumps([
    definition(SOURCE.replace('producer()["right"]', 'producer()["left"]')),
    definition(SOURCE),
]))
"#;

fn sdk_definitions(profile: &OperationalProfile) -> [Value; 2] {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let output = Command::new("python3")
        .args(["-I", "-S", "-B", "-c", SDK_FIXTURE])
        .arg(root.join("python"))
        .arg(root.join("tools/tests"))
        .output()
        .expect("python3 is required for this SDK fixture");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let definitions: [[Value; 2]; 2] =
        serde_json::from_slice(&output.stdout).expect("SDK Definition and context");
    definitions.map(|[payload, context]| {
        let payload = normalize::definition(
            payload,
            &context["implementation_identity"],
            &context["environment_id"],
            context["policy_id"].as_str().unwrap(),
            &context["resources"],
            profile,
        )
        .unwrap();
        definition_record(payload, profile)
    })
}

fn definition_record(payload: Value, profile: &OperationalProfile) -> Value {
    let id = identity::content_id("definition", &payload, profile.limits).unwrap();
    json!({"schema_version":1,"record_type":"definition","record_id":id,"payload":payload})
}

const YAML_FIXTURE: &str = r"schema_version: 1
dag_id: named_example
producers:
  producer:
    callable: named_example.producer
    outputs:
      right: {codec: json}
      left: {codec: json}
  consumer:
    callable: named_example.consumer
    inputs:
      payload: {task: producer, output: right}
    outputs:
      result: {codec: json}
";

#[test]
#[ignore = "requires local Python to construct the actual SDK Definitions"]
fn reviewed_yaml_lowers_to_the_exact_sdk_definition_and_refuses_substitutions() {
    let profile = profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let [left, right] = sdk_definitions(&profile);
    let lower = |source: &str, sdk: &Value, reviewed: (&TaskPort, &TaskPort)| {
        let task = &sdk["payload"]["tasks"][0];
        lower_reviewed_definition(
            source,
            &task["implementation"]["source_identity"],
            &task["implementation"]["environment_id"],
            sdk["payload"]["operational_policy_id"].as_str().unwrap(),
            &task["resources"],
            reviewed,
            &profile,
        )
    };
    let ports = |definition: &Value, slot: &str| {
        let id = definition["record_id"].as_str().unwrap();
        let limits = profile.limits;
        (
            TaskPort::named_output(
                &TaskOwner::new(id, "producer", limits).unwrap(),
                slot,
                limits,
            )
            .unwrap(),
            TaskPort::input(
                &TaskOwner::new(id, "consumer", limits).unwrap(),
                "payload",
                limits,
            )
            .unwrap(),
        )
    };
    let (selected, input) = ports(&right, "right");
    let report: Value =
        serde_json::from_str(&flow_frontends::validate_named_yaml(YAML_FIXTURE).unwrap()).unwrap();
    assert_eq!(report["execution_authorized"], false);
    assert_eq!(report["apply_authorized"], false);
    let manifest = &report["manifest"]["producers"];
    assert_eq!(manifest[0]["path"], "consumer");
    assert_eq!(
        manifest[0]["bindings"]["payload"],
        json!({"kind":"output","task_path":"producer","output_name":"right"})
    );
    assert_eq!(
        manifest[1]["outputs"],
        right["payload"]["tasks"][1]["outputs"]
    );

    let yaml = lower(YAML_FIXTURE, &right, (&selected, &input)).unwrap();
    assert_eq!(yaml, right);
    assert!(yaml["payload"].get("assets").is_none());
    let plan = lower_definition(&yaml, &profile).unwrap();
    assert_eq!(plan, lower_definition(&right, &profile).unwrap());
    assert_eq!(
        (plan.producer.path, plan.selected_slot),
        ("producer", "right")
    );
    assert_eq!(
        (plan.consumer.path, plan.parameter),
        ("consumer", "payload")
    );
    assert_eq!(
        (plan.slots["right"].id, plan.slots["right"].version),
        (CodecId::Json, 1)
    );
    assert_eq!(plan.consumer_result, plan.slots["right"]);

    let refuse = |source: &str, code: &str| {
        assert_eq!(
            lower(source, &right, (&selected, &input)).unwrap_err().code,
            code
        );
    };
    for (from, to, code) in [
        ("output: right", "output: [right]", "YAML_EXPECTED_TEXT"),
        (", output: right", "", "YAML_REQUIRED_FIELD"),
        (
            "output: right",
            "output: absent",
            "UNKNOWN_OUTPUT_REFERENCE",
        ),
        (
            "output: right",
            "output: result",
            "UNKNOWN_OUTPUT_REFERENCE",
        ),
        (
            "      right: {codec: json}\n",
            "",
            "UNKNOWN_OUTPUT_REFERENCE",
        ),
        ("right: {codec: json}", "right: {}", "YAML_REQUIRED_FIELD"),
        (
            "right: {codec: json}",
            "right: {codec: pickle}",
            "UNSUPPORTED_YAML_IMPLEMENTATION",
        ),
        (
            "left: {codec: json}",
            "left: {codec: pickle}",
            "UNSUPPORTED_YAML_IMPLEMENTATION",
        ),
        (
            "output: right",
            "output: left",
            "NAMED_YAML_REVIEW_MISMATCH",
        ),
        ("payload:", "other:", "NAMED_YAML_REVIEW_MISMATCH"),
        (
            "task: producer, output: right",
            "asset: {namespace: demo, path: [right]}",
            "YAML_UNKNOWN_FIELD",
        ),
        (
            "    outputs:\n      right: {codec: json}\n      left: {codec: json}",
            "    assets:\n      right: {namespace: demo, path: [right]}",
            "YAML_UNKNOWN_FIELD",
        ),
    ] {
        assert!(YAML_FIXTURE.contains(from));
        refuse(&YAML_FIXTURE.replace(from, to), code);
    }
    let asset = TaskPort::asset_output(selected.owner(), "right", profile.limits).unwrap();
    let sibling = TaskPort::named_output(selected.owner(), "left", profile.limits).unwrap();
    for substituted in [&asset, &sibling] {
        assert_eq!(
            lower(YAML_FIXTURE, &right, (substituted, &input))
                .unwrap_err()
                .code,
            "NAMED_YAML_REVIEW_MISMATCH"
        );
    }
    let left_yaml = YAML_FIXTURE.replace("output: right", "output: left");
    let (left_selected, left_input) = ports(&left, "left");
    assert_eq!(
        lower(&left_yaml, &left, (&left_selected, &left_input)).unwrap(),
        left
    );
    assert_ne!(left["record_id"], yaml["record_id"]);

    // Even with installed-compatible callable spelling, the installed scalar
    // front end does not accept the named authoring form (or erase its slot).
    let scalar_callables = YAML_FIXTURE.replace("callable: named_example.", "callable: tasks.");
    assert!(flow_frontends::validate_ordinary_yaml(&scalar_callables).is_err());
    let no_declarations = scalar_callables
        .replace(
            "    outputs:\n      right: {codec: json}\n      left: {codec: json}\n",
            "",
        )
        .replace("    outputs:\n      result: {codec: json}\n", "");
    assert_eq!(
        flow_frontends::validate_ordinary_yaml(&no_declarations)
            .unwrap_err()
            .code,
        "UNSUPPORTED_YAML_IMPLEMENTATION"
    );
    assert!(
        flow_frontends::validate_ordinary_yaml(
            &no_declarations.replace("output: right", "output: result")
        )
        .is_ok()
    );
}

#[test]
#[ignore = "requires local Python to construct the actual SDK Definitions"]
fn sdk_definitions_lower_to_exact_ordinary_named_inputs() {
    let profile = profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let [left, right] = sdk_definitions(&profile);
    let left_plan = lower_definition(&left, &profile).unwrap();
    let right_plan = lower_definition(&right, &profile).unwrap();
    assert_ne!(left_plan.definition_id, right_plan.definition_id);
    assert_eq!(left_plan.slots, right_plan.slots);
    assert_eq!(left_plan.consumer_result, right_plan.consumer_result);
    assert_eq!(left_plan.selected_slot, "left");
    assert_eq!(right_plan.selected_slot, "right");
    assert_eq!(right_plan.parameter, "payload");
    assert_eq!(right_plan.producer.path, "producer");
    assert_eq!(right_plan.consumer.path, "consumer");
    assert_eq!(right_plan.module, "named_example");
    assert_eq!(right_plan.producer.qualname, "producer.__wrapped__");
    assert_eq!(right_plan.consumer.qualname, "consumer.__wrapped__");
    assert_eq!(right_plan.definition_id, right["record_id"]);
    assert_eq!(
        right_plan.source_identity,
        right["payload"]["tasks"][0]["implementation"]["source_identity"]
    );
    assert_eq!(
        right_plan.environment_id,
        right["payload"]["tasks"][0]["implementation"]["environment_id"]
    );
    assert_eq!(
        right_plan.slots.keys().copied().collect::<Vec<_>>(),
        ["left", "right"]
    );
    for codec in right_plan.slots.values() {
        assert_eq!(
            codec,
            &ObjectCodec {
                id: CodecId::Json,
                version: 1,
                max_bytes: DEFAULT_OBJECT_BYTES,
                module: None,
            }
        );
    }
    assert_eq!(right_plan.consumer_result, right_plan.slots["right"]);
    // A future builder supplies a distinct, checked executable revision.
    // Verify the projected slots feed the existing native contract directly.
    let owner = format!("definition:{}", identity::blob_digest(b"test revision"));
    let owner = TaskOwner::new(&owner, right_plan.producer.path, profile.limits).unwrap();
    let contract = NamedReturnContract::new(
        owner,
        right_plan
            .slots
            .iter()
            .map(|(&name, codec)| (name.to_owned(), codec.clone()))
            .collect(),
    )
    .unwrap();
    assert_eq!(contract.slots().len(), 2);
    assert_eq!(
        contract.slots()[right_plan.selected_slot],
        right_plan.slots["right"]
    );

    let payload = &right["payload"];
    let refuse = |candidate, code| {
        let record = definition_record(candidate, &profile);
        assert_eq!(lower_definition(&record, &profile), Err(Error(code)));
    };
    // A fresh content ID over the same reviewed edge cannot make a mixed
    // descriptor authoritative. The workspace output-port validator is the
    // first shared boundary missing this ordinary object contract.
    let mut candidate = payload.clone();
    let right_output = candidate["tasks"][1]["outputs"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|output| output["name"] == "right")
        .unwrap();
    right_output["codec"] = json!("pickle");
    refuse(candidate, "UNSUPPORTED_OUTPUT_CONTRACT");
    for name in ["missing", "result"] {
        let mut candidate = payload.clone();
        candidate["edges"][0]["output_name"] = json!(name);
        candidate["tasks"][0]["bindings"]["payload"]["output_name"] = json!(name);
        refuse(candidate, "UNKNOWN_OUTPUT_REFERENCE");
    }
    let mut candidate = payload.clone();
    candidate["tasks"][0]["bindings"]["payload"]["output_name"] = json!("left");
    refuse(candidate, "INVALID_DATA_EDGE");
    let mut candidate = payload.clone();
    candidate["tasks"][0]["bindings"]["payload"]["mapping_relation_id"] = json!(format!(
        "partition_mapping:{}",
        identity::blob_digest(b"relation")
    ));
    refuse(candidate, "UNSUPPORTED_NAMED_PLAN");
    let mut candidate = payload.clone();
    candidate["tasks"][1]["outputs"]
        .as_array_mut()
        .unwrap()
        .pop();
    refuse(candidate, "UNKNOWN_OUTPUT_REFERENCE");
    let mut candidate = payload.clone();
    candidate["tasks"][1]["outputs"][0]["optional"] = json!(true);
    refuse(candidate, "UNSUPPORTED_NAMED_PLAN");
    let mut candidate = payload.clone();
    candidate["tasks"][1]["outputs"][0]["name"] = json!("result");
    refuse(candidate, "UNSUPPORTED_NAMED_PLAN");
    let mut candidate = payload.clone();
    candidate["edges"] = json!([]);
    refuse(candidate, "UNSUPPORTED_NAMED_PLAN");
    let mut candidate = payload.clone();
    candidate["assets"] = json!([]);
    refuse(candidate, "UNSUPPORTED_NAMED_PLAN");
    let mut stale = right.clone();
    stale["payload"]["dag_id"] = json!("another_dag");
    assert_eq!(
        lower_definition(&stale, &profile),
        Err(Error("NAMED_PLAN_DEFINITION_MISMATCH"))
    );
}
