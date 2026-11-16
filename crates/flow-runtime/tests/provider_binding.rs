//! Unresolved builder data is hostile data; binding must reject, never panic.
use flow_runtime::provider_registry;
use serde_json::json;
#[test]
fn resealed_selected_artifact_or_executor_is_not_a_native_resource_grant() {
    let definitions = json!({"schema_version":1,"resources":[{"resource_ref":"sample",
        "provider_id":provider_registry::TEXT_ID,"operation":"summarize","account_scope":"local",
        "resource_scope":"sample","subject_id":"sample","configuration":{"text":"one"},"credential_bindings":{}}]});
    let resources = provider_registry::resolve_resources(
        &definitions,
        &["sample".into()],
        provider_registry::limits(),
    )
    .unwrap();
    provider_registry::validate_resources(&resources, provider_registry::limits()).unwrap();
    for field in ["artifact_digest", "executor_digest", "artifact_size_bytes"] {
        let mut changed = resources.clone();
        let mut contract = changed[0]["descriptor"]["contract"].clone();
        contract.as_object_mut().unwrap().remove("contract_id");
        let mut implementation = changed[0]["descriptor"]["implementation"].clone();
        implementation
            .as_object_mut()
            .unwrap()
            .remove("contract_id");
        implementation
            .as_object_mut()
            .unwrap()
            .remove("implementation_id");
        implementation[field] = if field == "artifact_size_bytes" {
            json!("0")
        } else {
            flow_model::identity::blob_digest(b"unauthorized but well-formed substitute").into()
        };
        changed[0]["descriptor"] = flow_model::provider_operation::seal_descriptor(
            contract,
            implementation,
            provider_registry::limits(),
        )
        .unwrap();
        changed[0]["driver_build_digest"] =
            flow_model::credential_driver::build_digest(&changed[0]["descriptor"])
                .unwrap()
                .into();
        flow_model::credential_driver::validate_resources(&changed, provider_registry::limits())
            .unwrap();
        // This is a valid self-hash and grammar, but not the compiled selection.
        assert_eq!(
            provider_registry::validate_resources(&changed, provider_registry::limits()),
            Err(flow_model::Error("DRIVER_BUILD_MISMATCH"))
        );
    }
    let mut task = json!({"tasks":[{"implementation":{"kind":"provider_operation","provider_id":provider_registry::TEXT_ID,
        "operation":"summarize","contract_id":null,"implementation_id":format!("fingerprint:sha256:{}", "f".repeat(64)),
        "environment_id":"environment","resource_ref":"sample"},"bindings":{},"dependency_contract":{},"effect_contract":{}}]});
    let before = task.clone();
    assert_eq!(
        provider_registry::bind(&mut task, &json!("environment"), &resources),
        Err(flow_model::Error("PROVIDER_IMPLEMENTATION_ID_MISMATCH"))
    );
    assert_eq!(task, before);
}
#[test]
fn malformed_provider_candidates_reject_without_panics_or_partial_mutation() {
    let implementation = json!({"kind":"provider_operation","provider_id":provider_registry::HTTP_ID,"operation":"read_version",
        "contract_id":null,"implementation_id":null,"environment_id":"environment","resource_ref":""});
    for candidate in [
        json!(null),
        json!({"tasks":[1]}),
        json!({"tasks":[{"implementation":1}]}),
        json!({"tasks":[{"implementation":implementation,"bindings":{},"dependency_contract":1,"effect_contract":{}}]}),
        json!({"tasks":[{"implementation":implementation,"bindings":{},"dependency_contract":{},"effect_contract":1}]}),
    ] {
        let mut proposed = candidate.clone();
        let result = provider_registry::bind(&mut proposed, &json!("environment"), &json!([]));
        assert!(result.is_err());
        assert_eq!(proposed, candidate);
    }
}

#[test]
fn independently_malformed_members_and_late_batch_are_atomic() {
    let valid = json!({"implementation":{"kind":"provider_operation","provider_id":provider_registry::TEXT_ID,
        "operation":"summarize","contract_id":null,"implementation_id":null,"environment_id":"environment","resource_ref":""},
        "bindings":{},"dependency_contract":{},"effect_contract":{}});
    let mut positive = json!({"tasks":[valid.clone()]});
    provider_registry::bind(&mut positive, &json!("environment"), &json!([])).unwrap();
    assert!(positive["tasks"][0]["implementation"]["contract_id"].is_string());
    for field in [
        "implementation",
        "bindings",
        "dependency_contract",
        "effect_contract",
    ] {
        for primitive in [
            json!(null),
            json!(1),
            json!([]),
            json!("text"),
            json!(false),
        ] {
            let mut malformed = valid.clone();
            malformed[field] = primitive;
            for candidate in [
                json!({"tasks":[malformed.clone()]}),
                json!({"tasks":[valid.clone(), malformed]}),
            ] {
                let mut proposed = candidate.clone();
                assert!(
                    provider_registry::bind(&mut proposed, &json!("environment"), &json!([]))
                        .is_err(),
                    "accepted {field}"
                );
                assert_eq!(proposed, candidate, "mutated {field}");
            }
        }
    }
    for candidate in [
        json!(null),
        json!(1),
        json!("text"),
        json!([]),
        json!({}),
        json!({"tasks":null}),
        json!({"tasks":[valid, 1]}),
    ] {
        let mut proposed = candidate.clone();
        assert!(provider_registry::bind(&mut proposed, &json!("environment"), &json!([])).is_err());
        assert_eq!(proposed, candidate);
    }
}
