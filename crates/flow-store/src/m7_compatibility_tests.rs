//! AUTHOR M7 manifest-only controls; these do not prove execution authority.
use super::*;

fn generation_manifest() -> Value {
    let mut candidate = manifest().unwrap();
    for key in [
        KEYED_DISCOVERY,
        EXPANSION_SEAL,
        EXPANSION_CHILDREN,
        EXPANSION_FAMILIES,
        EXPANSION_CONTROL_JOIN,
        DECLARED_EXPANSIONS,
        EXPANSION_COLLECTION_DATA,
        INVOCATION_BUDGET,
        INVOCATION_CLOCK_DOMAIN,
        INVOCATION_EXECUTION,
        INVOCATION_RECOVERY,
        INVOCATION_MAPPED_RECOVERY,
        DECLARED_EXPANSION_GENERATIONS,
    ] {
        candidate["required_contracts"][key] = serde_json::json!(1);
    }
    candidate
}

#[test]
fn m7_required_generations_and_exact_dependencies_are_unshipped() {
    let shipped = manifest().unwrap();
    assert!(
        shipped["required_contracts"]
            .get(DECLARED_EXPANSION_GENERATIONS)
            .is_none()
    );
    validate_manifest(&shipped).unwrap();
    let candidate = generation_manifest();
    validate_manifest(&candidate).unwrap();
    for key in [
        DECLARED_EXPANSION_GENERATIONS,
        DECLARED_EXPANSIONS,
        EXPANSION_COLLECTION_DATA,
        INVOCATION_MAPPED_RECOVERY,
    ] {
        for unsupported in [Value::Null, serde_json::json!(false), serde_json::json!(2)] {
            let mut invalid = candidate.clone();
            invalid["required_contracts"][key] = unsupported;
            assert_eq!(
                validate_manifest(&invalid),
                Err(Error("UNSUPPORTED_STORE_CONTRACT")),
                "{key}"
            );
        }
    }
    for dependency in [
        DECLARED_EXPANSIONS,
        EXPANSION_COLLECTION_DATA,
        INVOCATION_MAPPED_RECOVERY,
        KEYED_DISCOVERY,
        EXPANSION_SEAL,
        EXPANSION_CHILDREN,
        EXPANSION_FAMILIES,
        EXPANSION_CONTROL_JOIN,
        INVOCATION_BUDGET,
        INVOCATION_CLOCK_DOMAIN,
        INVOCATION_EXECUTION,
        INVOCATION_RECOVERY,
    ] {
        let mut invalid = candidate.clone();
        invalid["required_contracts"]
            .as_object_mut()
            .unwrap()
            .remove(dependency);
        invalid["optional_contracts"][dependency] = serde_json::json!(1);
        assert_eq!(
            validate_manifest(&invalid),
            Err(Error("UNSUPPORTED_STORE_CONTRACT")),
            "{dependency}"
        );
    }
    // GEN has no implicit finalization or closed-route dependency.
    assert!(
        candidate["required_contracts"]
            .get(FINALIZATION_RECOVERY)
            .is_none()
    );
    assert!(
        candidate["required_contracts"]
            .get(CLOSED_FINALIZATION_RECOVERY)
            .is_none()
    );
}

#[test]
fn m7_missing_or_optional_generations_preserves_legacy_decoding_not_permission() {
    let mut candidate = generation_manifest();
    candidate["required_contracts"]
        .as_object_mut()
        .unwrap()
        .remove(DECLARED_EXPANSION_GENERATIONS);
    validate_manifest(&candidate).unwrap();
    candidate["optional_contracts"][DECLARED_EXPANSION_GENERATIONS] = serde_json::json!(1);
    validate_manifest(&candidate).unwrap();
    assert!(
        candidate["required_contracts"]
            .get(DECLARED_EXPANSION_GENERATIONS)
            .is_none()
    );
}
