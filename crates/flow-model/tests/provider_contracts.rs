//! Semantic identity must not accidentally include implementation source text.
use flow_model::{Limits, identity, provider_operation};
use serde_json::json;
fn limits() -> Limits {
    Limits {
        bytes: 16384,
        depth: 32,
        nodes: 4096,
        integer_digits: 32,
    }
}
#[test]
fn semantic_contract_artifact_and_implementation_identities_evolve_independently() {
    let semantic = json!({"schema_version":1,"semantic_revision":1,"provider_id":"fixture.provider","operation":"observe","capability":"EXTERNAL_OBSERVATION",
        "input_fields":["account_scope","resource_scope","subject_id"],"credential_inputs":[],"report_outputs":[{"name":"metrics","kind":"METRICS","metric_names":["rows"]}]});
    let artifact = json!({"schema_version":1,"artifact_path":"builtin:fixture.py","artifact_digest":identity::blob_digest(b"original implementation"),
        "artifact_size_bytes":"23","entrypoint":"observe","executor_abi":provider_operation::EXECUTOR_ABI});
    let first =
        provider_operation::seal_descriptor(semantic.clone(), artifact.clone(), limits()).unwrap();
    // Independent Python canonical/struct/hashlib derivation fixes historical v1.
    assert_eq!(
        first["contract"]["contract_id"],
        "contract:sha256:05752ecc47a9a4fefe2a22d64b92f9e8059abd66279f1b72b82582d3b7068902"
    );
    assert_eq!(
        first["implementation"]["implementation_id"],
        "fingerprint:sha256:d34671f628d406b043ee809088dca8063ce81a696e9ccd33aa05bcd85e65a74f"
    );
    let mut changed = artifact.clone();
    changed["artifact_digest"] =
        json!(identity::blob_digest(b"# comment\noriginal implementation"));
    let second = provider_operation::seal_descriptor(semantic.clone(), changed, limits()).unwrap();
    assert_eq!(
        first["contract"]["contract_id"],
        second["contract"]["contract_id"]
    );
    assert_ne!(
        first["implementation"]["implementation_id"],
        second["implementation"]["implementation_id"]
    );
    let mut relocated = artifact;
    relocated["artifact_path"] = json!("builtin:relocated.py");
    let moved = provider_operation::seal_descriptor(semantic.clone(), relocated, limits()).unwrap();
    assert_eq!(
        first["implementation"]["implementation_id"],
        moved["implementation"]["implementation_id"]
    );
    let mut meaning = semantic;
    meaning["capability"] = json!("BOUNDED_INVOKE");
    let mut artifact = first["implementation"].clone();
    artifact
        .as_object_mut()
        .unwrap()
        .remove("implementation_id");
    artifact.as_object_mut().unwrap().remove("contract_id");
    let third = provider_operation::seal_descriptor(meaning, artifact, limits()).unwrap();
    assert_ne!(
        first["contract"]["contract_id"],
        third["contract"]["contract_id"]
    );
}

#[test]
fn selected_executor_v2_changes_implementation_without_reinterpreting_v1_or_contract() {
    let contract = json!({"schema_version":1,"semantic_revision":1,"provider_id":"fixture.provider","operation":"observe","capability":"EXTERNAL_OBSERVATION",
        "input_fields":["account_scope","resource_scope","subject_id"],"credential_inputs":[],"report_outputs":[{"name":"metrics","kind":"METRICS","metric_names":["rows"]}]});
    let artifact = json!({"schema_version":1,"artifact_path":"builtin:fixture.py","artifact_digest":identity::blob_digest(b"fixture"),
        "artifact_size_bytes":"7","entrypoint":"observe","executor_abi":provider_operation::EXECUTOR_ABI});
    let v1 =
        provider_operation::seal_descriptor(contract.clone(), artifact.clone(), limits()).unwrap();
    let mut selected = artifact.clone();
    selected["schema_version"] = 2.into();
    selected["executor_digest"] = identity::blob_digest(b"selected executor").into();
    let v2 =
        provider_operation::seal_descriptor(contract.clone(), selected.clone(), limits()).unwrap();
    assert_eq!(v1["contract"], v2["contract"]);
    assert_ne!(
        v1["implementation"]["implementation_id"],
        v2["implementation"]["implementation_id"]
    );
    let mut changed = selected.clone();
    changed["executor_digest"] = identity::blob_digest(b"changed executor").into();
    let updated = provider_operation::seal_descriptor(contract.clone(), changed, limits()).unwrap();
    for version in [
        json!(null),
        json!("2"),
        json!(-1),
        json!({}),
        json!([]),
        json!(3),
    ] {
        let mut persisted = v2.clone();
        persisted["implementation"]["schema_version"] = version;
        assert_eq!(
            provider_operation::validate_descriptor(&persisted, limits()),
            Err(flow_model::Error("UNSUPPORTED_PROVIDER_IMPLEMENTATION"))
        );
    }
    let mut persisted = v2.clone();
    persisted["implementation"]["schema_version"] = json!(2.0);
    assert_eq!(
        provider_operation::validate_descriptor(&persisted, limits()),
        Err(flow_model::Error("INVALID_STRUCTURAL_NUMBER"))
    );
    let mut missing = v2.clone();
    missing["implementation"]
        .as_object_mut()
        .unwrap()
        .remove("schema_version");
    assert_eq!(
        provider_operation::validate_descriptor(&missing, limits()),
        Err(flow_model::Error("UNSUPPORTED_PROVIDER_IMPLEMENTATION"))
    );
    assert_ne!(
        v2["implementation"]["implementation_id"],
        updated["implementation"]["implementation_id"]
    );
    for invalid in [json!(null), json!("sha256:wrong"), json!(true)] {
        let mut malformed = selected.clone();
        malformed["executor_digest"] = invalid;
        assert!(
            provider_operation::seal_descriptor(contract.clone(), malformed, limits()).is_err()
        );
    }
    for version in [json!(null), json!(true), json!(0), json!(3)] {
        let mut malformed = selected.clone();
        malformed["schema_version"] = version;
        assert!(
            provider_operation::seal_descriptor(contract.clone(), malformed, limits()).is_err()
        );
    }
    selected.as_object_mut().unwrap().remove("executor_digest");
    assert!(provider_operation::seal_descriptor(contract.clone(), selected, limits()).is_err());
    let mut extra_v1 = artifact;
    extra_v1["executor_digest"] = identity::blob_digest(b"executor").into();
    assert!(provider_operation::seal_descriptor(contract, extra_v1, limits()).is_err());
    provider_operation::validate_descriptor(&v1, limits()).unwrap();
}
#[test]
fn forged_ids_and_unimplemented_job_or_publication_capabilities_fail_closed() {
    let semantic = json!({"schema_version":1,"semantic_revision":1,"provider_id":"fixture.provider","operation":"observe","capability":"JOB_SUBMIT",
        "input_fields":[],"credential_inputs":[],"report_outputs":[]});
    assert!(provider_operation::seal_descriptor(semantic, json!({}), limits()).is_err());
}

#[test]
fn public_sealer_rejects_primitives_and_malformed_grammar_without_panicking() {
    let contract = json!({"schema_version":1,"semantic_revision":1,"provider_id":"fixture.provider","operation":"observe","capability":"EXTERNAL_OBSERVATION",
        "input_fields":["account_scope","resource_scope","subject_id"],"credential_inputs":[],"report_outputs":[{"name":"metrics","kind":"METRICS","metric_names":["rows"]}]});
    let artifact = json!({"schema_version":1,"artifact_path":"builtin:fixture.py","artifact_digest":identity::blob_digest(b"fixture"),
        "artifact_size_bytes":"7","entrypoint":"observe","executor_abi":provider_operation::EXECUTOR_ABI});
    for primitive in [
        json!(null),
        json!(1),
        json!("text"),
        json!([]),
        json!(false),
    ] {
        assert!(
            provider_operation::seal_descriptor(primitive.clone(), artifact.clone(), limits())
                .is_err()
        );
        assert!(
            provider_operation::seal_descriptor(contract.clone(), primitive, limits()).is_err()
        );
    }
    for (field, invalid) in [
        ("semantic_revision", json!(0)),
        ("semantic_revision", json!(2)),
        ("input_fields", json!(null)),
        (
            "input_fields",
            json!(["account_scope", "resource_scope", "subject_id", "context"]),
        ),
        (
            "input_fields",
            json!([
                "account_scope",
                "resource_scope",
                "subject_id",
                "account_scope"
            ]),
        ),
        ("input_fields", json!(["account_scope", "subject_id"])),
        ("credential_inputs", json!(["credential", "other"])),
        ("credential_inputs", json!(["account_scope"])),
        ("report_outputs", json!([])),
        ("report_outputs", json!([null])),
        (
            "report_outputs",
            json!([{"name":"metrics","kind":"UNKNOWN","metric_names":[]}]),
        ),
        (
            "report_outputs",
            json!([{"name":"metrics","kind":"METRICS","metric_names":[]}]),
        ),
        (
            "report_outputs",
            json!([{"name":"check","kind":"CHECK","metric_names":["rows"]}]),
        ),
        (
            "report_outputs",
            json!([{"name":"metrics","kind":"METRICS","metric_names":["rows","rows"]}]),
        ),
        (
            "report_outputs",
            json!([{"name":"check","kind":"CHECK","metric_names":[]},{"name":"check","kind":"CHECK","metric_names":[]}]),
        ),
    ] {
        let mut malformed = contract.clone();
        malformed[field] = invalid;
        assert!(
            provider_operation::seal_descriptor(malformed, artifact.clone(), limits()).is_err(),
            "accepted {field}"
        );
    }
    assert!(provider_operation::seal_descriptor(contract, artifact, limits()).is_ok());
}
