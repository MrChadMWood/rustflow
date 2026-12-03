use flow_core::{normalize, ordinary_named::lower_definition};
use flow_model::{
    Error, identity,
    ordinary_object::{CodecId, DEFAULT_OBJECT_BYTES, ObjectCodec},
    profile::{self, OperationalProfile},
    result_bundle::NamedReturnContract,
    workflow::partitions::ports::TaskOwner,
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
