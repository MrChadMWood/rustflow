//! Native-selected driver facts must precede credential use and report admission.
use flow_model::{
    Error, Limits,
    credential_use::{CredentialUseContract, DriverInvocation},
};
use serde_json::{Value, json};
use std::sync::LazyLock;

fn limits() -> Limits {
    Limits {
        bytes: 16384,
        depth: 16,
        nodes: 512,
        integer_digits: 32,
    }
}
fn contract() -> Value {
    json!({"schema_version":1,"driver_id":"fixture.sql.snapshot","driver_build_digest":format!("sha256:{}","a".repeat(64)),
        "operation":"snapshot","account_scope":"account-a","resource_scope":"warehouse.table",
        "delivery":"SUPERVISED_PRIVATE_FRAME_V1",
        "credential_bindings":{"credential":{"reference_id":"credential","capability_scope":"account-a"}},
        "reporting":{"mode":"DECLARED_DRIVER_METADATA_V1","outputs":[
            {"name":"data","kind":"DATA_VERSION","subject_id":"orders","metric_names":[]},
            {"name":"check","kind":"CHECK","subject_id":"orders","metric_names":[]},
            {"name":"metrics","kind":"METRICS","subject_id":"orders","metric_names":["rows"]}]}})
}
fn selected() -> DriverInvocation<'static> {
    // Independent native facts: never derived from the submitted contract.
    static REFERENCES: LazyLock<Value> = LazyLock::new(
        || json!({"credential":{"reference_id":"credential","capability_scope":"account-a"}}),
    );
    static REPORTING: LazyLock<Value> = LazyLock::new(|| {
        json!({"mode":"DECLARED_DRIVER_METADATA_V1","outputs":[
        {"name":"data","kind":"DATA_VERSION","subject_id":"orders","metric_names":[]},
        {"name":"check","kind":"CHECK","subject_id":"orders","metric_names":[]},
        {"name":"metrics","kind":"METRICS","subject_id":"orders","metric_names":["rows"]}]})
    });
    DriverInvocation {
        driver_id: "fixture.sql.snapshot",
        driver_build_digest: concat!(
            "sha256:",
            "aaaaaaaaaaaaaaaa",
            "aaaaaaaaaaaaaaaa",
            "aaaaaaaaaaaaaaaa",
            "aaaaaaaaaaaaaaaa"
        ),
        operation: "snapshot",
        account_scope: "account-a",
        resource_scope: "warehouse.table",
        delivery: "SUPERVISED_PRIVATE_FRAME_V1",
        credential_bindings: &REFERENCES,
        reporting: &REPORTING,
    }
}
fn report() -> Value {
    json!({"data":{"subject_id":"orders","version_id":"v1","byte_count":"8"},
        "check":{"subject_id":"orders","version_id":"v1","status":"PASS"},
        "metrics":{"subject_id":"orders","values":{"rows":"2"}}})
}

#[test]
fn selected_driver_admits_declared_data_check_and_metrics_without_credential_bytes() {
    let body = contract();
    let parsed = CredentialUseContract::parse(&body, limits()).unwrap();
    let admitted = parsed.authorize(&selected()).unwrap();
    assert_eq!(admitted.validate_report(&report(), limits()), Ok(()));
}

#[test]
fn independently_selected_build_operation_account_resource_and_policy_cannot_be_rebound() {
    let body = contract();
    for field in [
        "driver_id",
        "driver_build_digest",
        "operation",
        "account_scope",
        "resource_scope",
        "delivery",
        "credential_bindings",
        "reporting",
    ] {
        let mut changed = body.clone();
        match field {
            "driver_build_digest" => changed[field] = json!(format!("sha256:{}", "b".repeat(64))),
            "credential_bindings" => {
                changed[field]["credential"]["capability_scope"] = json!("account-b")
            }
            "reporting" => changed[field]["outputs"][0]["subject_id"] = json!("other"),
            "delivery" => changed[field] = json!("ENVIRONMENT"),
            _ => changed[field] = json!("other"),
        }
        let result =
            CredentialUseContract::parse(&changed, limits()).and_then(|c| c.authorize(&selected()));
        assert!(result.is_err(), "unbound {field}");
    }
}

#[test]
fn arbitrary_trust_flags_connection_strings_and_unknown_fields_are_not_contracts() {
    for field in [
        "trusted",
        "credential",
        "connection_string",
        "allow_arbitrary_outputs",
    ] {
        let mut body = contract();
        body[field] = json!("synthetic-sensitive-value");
        assert!(CredentialUseContract::parse(&body, limits()).is_err());
    }
    let mut body = contract();
    body["resource_scope"] = json!("postgres://user:password@host/db");
    assert!(CredentialUseContract::parse(&body, limits()).is_err());
}

#[test]
fn late_forged_subject_or_sensitive_extra_field_refuses_the_complete_report() {
    let body = contract();
    let parsed = CredentialUseContract::parse(&body, limits()).unwrap();
    let admitted = parsed.authorize(&selected()).unwrap();
    for (port, field, value) in [
        ("metrics", "subject_id", json!("other")),
        ("data", "credential", json!("synthetic-sensitive-value")),
        ("check", "message", json!("synthetic-sensitive-value")),
    ] {
        let mut changed = report();
        changed[port][field] = value;
        assert!(admitted.validate_report(&changed, limits()).is_err());
    }
    let mut changed = report();
    changed["metrics"]["values"]["connection_string"] = json!("synthetic-sensitive-value");
    assert!(admitted.validate_report(&changed, limits()).is_err());
}

#[test]
fn missing_unknown_optional_like_reports_and_freeform_metrics_are_not_inferred_success() {
    let body = contract();
    let parsed = CredentialUseContract::parse(&body, limits()).unwrap();
    let admitted = parsed.authorize(&selected()).unwrap();
    let mut missing = report();
    missing.as_object_mut().unwrap().remove("check");
    assert!(admitted.validate_report(&missing, limits()).is_err());
    let mut unknown = report();
    unknown["unknown"] = json!({});
    assert!(admitted.validate_report(&unknown, limits()).is_err());
    for value in [
        json!("-1"),
        json!("01"),
        json!(1),
        json!("18446744073709551616"),
        json!("secret-value"),
    ] {
        let mut changed = report();
        changed["metrics"]["values"]["rows"] = value;
        assert!(admitted.validate_report(&changed, limits()).is_err());
    }
}

#[test]
fn duplicate_ports_metrics_and_unsupported_reporting_modes_refuse_admission() {
    let body = contract();
    for mutation in 0..4 {
        let mut changed = body.clone();
        match mutation {
            0 => {
                let item = changed["reporting"]["outputs"][0].clone();
                changed["reporting"]["outputs"]
                    .as_array_mut()
                    .unwrap()
                    .push(item);
            }
            1 => changed["reporting"]["outputs"][2]["metric_names"] = json!(["rows", "rows"]),
            2 => changed["reporting"]["mode"] = json!("ARBITRARY_PYTHON"),
            _ => changed["schema_version"] = json!(2),
        }
        assert!(CredentialUseContract::parse(&changed, limits()).is_err());
    }
}

#[test]
fn contract_and_report_have_independent_finite_structural_bounds() {
    let body = contract();
    let mut small = limits();
    small.bytes = 32;
    assert_eq!(
        CredentialUseContract::parse(&body, small).unwrap_err(),
        Error("RESOURCE_LIMIT")
    );
    let parsed = CredentialUseContract::parse(&body, limits()).unwrap();
    let admitted = parsed.authorize(&selected()).unwrap();
    assert_eq!(
        admitted.validate_report(&report(), small),
        Err(Error("RESOURCE_LIMIT"))
    );
    for (nodes, depth) in [(2, 16), (512, 1)] {
        let bounds = Limits {
            nodes,
            depth,
            ..limits()
        };
        assert_eq!(
            CredentialUseContract::parse(&body, bounds).unwrap_err(),
            Error("RESOURCE_LIMIT")
        );
        assert_eq!(
            admitted.validate_report(&report(), bounds),
            Err(Error("RESOURCE_LIMIT"))
        );
    }
}

#[test]
fn valid_but_different_reference_names_ids_report_kinds_and_metrics_cannot_gain_authority() {
    for mutation in 0..4 {
        let mut body = contract();
        match mutation {
            0 => {
                body["credential_bindings"]["credential"]["reference_id"] = json!("other-reference")
            }
            1 => {
                let entry = body["credential_bindings"]
                    .as_object_mut()
                    .unwrap()
                    .remove("credential")
                    .unwrap();
                body["credential_bindings"]["other-input"] = entry;
            }
            2 => body["reporting"]["outputs"][0]["kind"] = json!("CHECK"),
            _ => body["reporting"]["outputs"][2]["metric_names"] = json!(["bytes"]),
        }
        let parsed = CredentialUseContract::parse(&body, limits()).unwrap();
        assert_eq!(
            parsed.authorize(&selected()).unwrap_err(),
            Error("CREDENTIAL_USE_BINDING_MISMATCH")
        );
    }
}

#[test]
fn bounded_tokens_and_unsigned_counters_have_inclusive_positive_controls() {
    let body = contract();
    let parsed = CredentialUseContract::parse(&body, limits()).unwrap();
    let admitted = parsed.authorize(&selected()).unwrap();
    let mut value = report();
    value["data"]["version_id"] = json!("v".repeat(256));
    value["data"]["byte_count"] = json!(u64::MAX.to_string());
    value["metrics"]["values"]["rows"] = json!(u64::MAX.to_string());
    assert_eq!(admitted.validate_report(&value, limits()), Ok(()));
    value["data"]["version_id"] = json!("v".repeat(257));
    assert_eq!(
        admitted.validate_report(&value, limits()),
        Err(Error("INVALID_DRIVER_REPORT"))
    );
}
