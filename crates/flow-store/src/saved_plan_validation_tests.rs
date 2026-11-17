//! Comparator controls only; native construction authority is exercised by the
//! process-bound blueprint journeys, not these synthetic subjects.
use super::*;

fn subject() -> Value {
    object!({"bindings":{"policy_id":"policy:original"},
        "command":{"operation":"trusted_builder","arguments":{"source":"captured","cwd":"bound"}},
        "definition":{"payload":{
            "blueprint_provenance":{"source_id":"source:original","environment_id":"environment:original",
                "approval_id":"approval:old","instances":[{"config":{"seed":1},"inputs":{},"validation_results":[{"status":"PASS"}]}]},
            "component_lock_ids":["lock:original"],"construction_observation_ids":["observation:old"],
            "tasks":[{"path":"task","required_validator_ids":["validator:old"],
                "implementation":{"source_identity":"source-code:original"},
                "dependency_contract":{"code_ids":["code:original"]},"inputs":{"seed":1}}],
            "edges":[],"configuration":{"mode":"exact"}}}})
}

fn compare(a: &Value, b: &Value) -> Result<(), Error> {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let c = Connection::open_in_memory().unwrap();
    let operation = read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
    operation.finish(&c, same_subject(&c, &p, a, b))
}

#[test]
fn only_fresh_approval_derived_evidence_can_differ() {
    let original = subject();
    let mut fresh = original.clone();
    fresh["definition"]["payload"]["blueprint_provenance"]["approval_id"] = "approval:new".into();
    fresh["definition"]["payload"]["construction_observation_ids"] = object!(["observation:new"]);
    fresh["definition"]["payload"]["tasks"][0]["required_validator_ids"] =
        object!(["validator:new"]);
    assert_eq!(compare(&original, &fresh), Ok(()));
    for pointer in [
        "/bindings/policy_id",
        "/command/arguments/source",
        "/command/arguments/cwd",
        "/definition/payload/blueprint_provenance/source_id",
        "/definition/payload/blueprint_provenance/environment_id",
        "/definition/payload/blueprint_provenance/instances/0/config/seed",
        "/definition/payload/blueprint_provenance/instances/0/validation_results/0/status",
        "/definition/payload/component_lock_ids/0",
        "/definition/payload/tasks/0/path",
        "/definition/payload/tasks/0/implementation/source_identity",
        "/definition/payload/tasks/0/dependency_contract/code_ids/0",
        "/definition/payload/tasks/0/inputs/seed",
        "/definition/payload/configuration/mode",
    ] {
        let mut changed = fresh.clone();
        *changed.pointer_mut(pointer).unwrap() = "changed".into();
        assert_eq!(
            compare(&original, &changed),
            Err(Error("STALE_PLAN")),
            "{pointer}"
        );
    }
    assert_eq!(
        original,
        subject(),
        "comparison mutated its original subject"
    );
}

#[test]
fn absence_null_and_extra_fields_are_distinct() {
    let original = subject();
    let mut changed = original.clone();
    changed["definition"]["payload"]["tasks"][0]["inputs"]["seed"] = Value::Null;
    assert_eq!(compare(&original, &changed), Err(Error("STALE_PLAN")));
    changed["definition"]["payload"]["tasks"][0]["inputs"]
        .as_object_mut()
        .unwrap()
        .remove("seed");
    assert_eq!(compare(&original, &changed), Err(Error("STALE_PLAN")));
    let mut changed = original.clone();
    changed["definition"]["payload"]["extra"] = Value::Null;
    assert_eq!(compare(&original, &changed), Err(Error("STALE_PLAN")));
}
