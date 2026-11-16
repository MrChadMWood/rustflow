//! Operator resource grants and shipped bytes, never task-supplied trust flags.
use flow_model::{Error, Limits, credential_driver};
use flow_runtime::{driver_authority::DriverResourceGrants, secrets::EnvironmentGrants};
use serde_json::{Value, json};

fn limits() -> Limits {
    Limits {
        bytes: 16384,
        depth: 16,
        nodes: 1024,
        integer_digits: 32,
    }
}
fn request() -> Value {
    json!({"driver_id":"rustflow.http-version.v1","operation":"read_version","account_scope":"account-a",
        "resource_scope":"objects.orders","subject_id":"orders","endpoint":"http://127.0.0.1:12345/version"})
}
fn resources() -> Value {
    let descriptor =
        flow_runtime::provider_registry::descriptor("rustflow.http-version.v1", "read_version")
            .unwrap();
    json!([{"driver_id":"rustflow.http-version.v1","driver_build_digest":credential_driver::build_digest(&descriptor).unwrap(),"descriptor":descriptor,"resource_ref":"",
        "operation":"read_version","account_scope":"account-a","resource_scope":"objects.orders","subject_id":"orders",
        "endpoint":"http://127.0.0.1:12345/version","reference_id":"credential","capability_scope":"account-a"}])
}
fn credentials() -> EnvironmentGrants {
    EnvironmentGrants::new(&json!([{"reference_id":"credential","capability_scope":"account-a", "environment_name":"RUSTFLOW_DRIVER_VALUE_NOT_REQUIRED_FOR_REVIEW"}]),limits()).unwrap()
}

#[test]
fn registry_binds_actual_shipped_source_without_resolving_environment_values() {
    let source = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../python/rustflow_worker/http_version.py"
    ))
    .unwrap();
    let description =
        flow_runtime::provider_registry::descriptor("rustflow.http-version.v1", "read_version")
            .unwrap();
    assert_eq!(
        description["implementation"]["artifact_digest"],
        flow_model::identity::blob_digest(&source)
    );
    assert_eq!(
        flow_runtime::provider_registry::HTTP_SOURCE.as_bytes(),
        source
    );
    let grant = DriverResourceGrants::new(&resources(), limits()).unwrap();
    let authorized = credentials()
        .authorize_driver(&request(), &grant, limits())
        .unwrap();
    let metadata = authorized.metadata();
    assert_eq!(
        metadata["credential_use"]["driver_build_digest"],
        credential_driver::build_digest(&description).unwrap()
    );
    assert_eq!(
        metadata["credential_use"]["credential_bindings"],
        json!({"credential":{"reference_id":"credential","capability_scope":"account-a"}})
    );
    assert_eq!(metadata["request"]["endpoint"], request()["endpoint"]);
    assert!(!metadata.to_string().contains("environment_name"));
}

#[test]
fn author_request_cannot_substitute_driver_operation_account_resource_subject_or_endpoint() {
    let grant = DriverResourceGrants::new(&resources(), limits()).unwrap();
    for field in [
        "driver_id",
        "operation",
        "account_scope",
        "resource_scope",
        "subject_id",
        "endpoint",
    ] {
        let mut changed = request();
        changed[field] = if field == "endpoint" {
            json!("http://127.0.0.1:12345/other")
        } else {
            json!("other")
        };
        assert!(
            credentials()
                .authorize_driver(&changed, &grant, limits())
                .is_err(),
            "unbound {field}"
        );
    }
    let mut changed = request();
    changed["trusted"] = json!(true);
    assert!(
        credentials()
            .authorize_driver(&changed, &grant, limits())
            .is_err()
    );
}

#[test]
fn stale_build_and_ambiguous_operator_resources_refuse_before_credential_lookup() {
    let mut changed = resources();
    changed[0]["driver_build_digest"] = json!(format!("sha256:{}", "0".repeat(64)));
    assert!(DriverResourceGrants::new(&changed, limits()).is_err());
    let mut changed = resources();
    let duplicate = changed[0].clone();
    changed.as_array_mut().unwrap().push(duplicate);
    changed[1]["reference_id"] = json!("other-credential");
    assert!(DriverResourceGrants::new(&changed, limits()).is_err());
    let none = DriverResourceGrants::new(&json!([]), limits()).unwrap();
    assert_eq!(
        credentials()
            .authorize_driver(&request(), &none, limits())
            .unwrap_err(),
        Error("DRIVER_RESOURCE_NOT_AUTHORIZED")
    );
}

#[test]
fn resource_authority_does_not_supply_missing_or_wrongly_scoped_credentials() {
    let grant = DriverResourceGrants::new(&resources(), limits()).unwrap();
    assert_eq!(
        EnvironmentGrants::default()
            .authorize_driver(&request(), &grant, limits())
            .unwrap_err(),
        Error("SECRET_NOT_AUTHORIZED")
    );
    let wrong=EnvironmentGrants::new(&json!([{"reference_id":"credential","capability_scope":"account-b","environment_name":"ABSENT"}]),limits()).unwrap();
    assert_eq!(
        wrong
            .authorize_driver(&request(), &grant, limits())
            .unwrap_err(),
        Error("SECRET_NOT_AUTHORIZED")
    );
}

#[test]
fn endpoint_syntax_cannot_smuggle_userinfo_tokens_or_cleartext_remote_credentials() {
    let mut https = resources();
    https[0]["endpoint"] = json!("https://example.com/version");
    assert!(DriverResourceGrants::new(&https, limits()).is_ok());
    for endpoint in [
        "http://example.com/version",
        "https://user:password@example.com/version",
        "https://example.com/version?token=secret",
        "https://example.com/version#secret",
        "https://example.com/../version",
        "https://example.com/%2e%2e/version",
        "http://127.0.0.1:0/version",
        "http://127.0.0.1:00000/version",
        "https://example.com:/version",
        "https://example.com/version\r\nAuthorization: secret",
    ] {
        let mut grant = resources();
        grant[0]["endpoint"] = json!(endpoint);
        assert!(
            DriverResourceGrants::new(&grant, limits()).is_err(),
            "unsafe {endpoint}"
        );
    }
}

#[test]
fn native_authorized_policy_rejects_unknown_reports_and_remains_non_executing() {
    let grant = DriverResourceGrants::new(&resources(), limits()).unwrap();
    let authorized = credentials()
        .authorize_driver(&request(), &grant, limits())
        .unwrap();
    let report = json!({"data":{"subject_id":"orders","version_id":"v1","byte_count":"8"},
        "check":{"subject_id":"orders","version_id":"v1","status":"PASS"},
        "metrics":{"subject_id":"orders","values":{"rows":"2"}}});
    assert_eq!(authorized.validate_report(&report, limits()), Ok(()));
    let mut forged = report;
    forged["metrics"]["subject_id"] = json!("other");
    assert!(authorized.validate_report(&forged, limits()).is_err());
}
