//! SDK metadata/content admission is independent of control-frame budgets.
use flow_model::{
    Error, Limits, identity,
    sdk_bundle::{SdkBundleBudget, SdkBundleManifest},
};
use serde_json::{Value, json};

fn limits() -> Limits {
    Limits {
        bytes: 65536,
        depth: 16,
        nodes: 4096,
        integer_digits: 20,
    }
}
fn budget() -> SdkBundleBudget {
    SdkBundleBudget {
        modules: 8,
        module_bytes: 32768,
        total_bytes: 65536,
        manifest_bytes: 4096,
        path_bytes: 256,
    }
}
fn seal(mut value: Value) -> Value {
    value.as_object_mut().unwrap().remove("bundle_id");
    value["bundle_id"] = identity::content_id("fingerprint", &value, limits())
        .unwrap()
        .into();
    value
}
fn manifest() -> Value {
    seal(json!({"schema_version":1,"protocol_major":1,
        "modules":[{"path":"rflow/__init__.py","sha256":identity::blob_digest(b""),"size_bytes":"0"},
                   {"path":"rflow/authoring.py","sha256":identity::blob_digest(b"pass\n"),"size_bytes":"5"}],
        "entrypoints":{"installed":"rflow","builder":"rflow.authoring","worker":"rflow.authoring"}}))
}

#[test]
fn verified_bundle_binds_exact_module_bytes_before_consumption() {
    let value = manifest();
    // Independently derived with Python json/hashlib/struct, not this decoder.
    assert_eq!(
        value["bundle_id"],
        "fingerprint:sha256:b123899e47169b664999bc68fcebf4ad4abdd97ae20c79f77f0552706dbfc9c6"
    );
    let parsed = SdkBundleManifest::parse(&value, budget(), limits()).unwrap();
    let verified = parsed
        .verify(&[
            ("rflow/__init__.py", b""),
            ("rflow/authoring.py", b"pass\n"),
        ])
        .unwrap();
    assert_eq!(verified.bundle_id(), value["bundle_id"].as_str().unwrap());
    assert_eq!(
        verified.module(1),
        Some(("rflow/authoring.py", b"pass\n".as_slice()))
    );
    assert_eq!(verified.module(2), None);
    assert!(
        parsed
            .verify(&[
                ("rflow/__init__.py", b""),
                ("rflow/authoring.py", b"fail\n")
            ])
            .is_err()
    );
    assert!(parsed.verify(&[("rflow/__init__.py", b"")]).is_err());
    assert!(
        parsed
            .verify(&[
                ("rflow/authoring.py", b"pass\n"),
                ("rflow/__init__.py", b"")
            ])
            .is_err()
    );
}

#[test]
fn complete_sdk_can_exceed_old_whole_source_ceiling_under_separate_explicit_budget() {
    let source = vec![b' '; 20000];
    let mut value = manifest();
    value["modules"][1]["sha256"] = identity::blob_digest(&source).into();
    value["modules"][1]["size_bytes"] = "20000".into();
    let value = seal(value);
    let parsed = SdkBundleManifest::parse(&value, budget(), limits()).unwrap();
    assert_eq!(parsed.total_bytes(), 20000);
    assert!(
        parsed
            .verify(&[("rflow/__init__.py", b""), ("rflow/authoring.py", &source)])
            .is_ok()
    );
    let small = SdkBundleBudget {
        total_bytes: 19999,
        ..budget()
    };
    assert_eq!(
        SdkBundleManifest::parse(&value, small, limits()).unwrap_err(),
        Error("RESOURCE_LIMIT")
    );
}

#[test]
fn version_identity_order_duplicate_and_unknown_fields_cannot_be_resealed_as_valid() {
    for mutation in [
        "version",
        "protocol",
        "identity",
        "order",
        "duplicate",
        "unknown",
        "module_unknown",
        "leading_zero",
        "digest",
    ] {
        let mut value = manifest();
        match mutation {
            "version" => value["schema_version"] = 2.into(),
            "protocol" => value["protocol_major"] = 2.into(),
            "identity" => {
                value["bundle_id"] = format!("fingerprint:sha256:{}", "0".repeat(64)).into()
            }
            "order" => value["modules"].as_array_mut().unwrap().reverse(),
            "duplicate" => {
                let first = value["modules"][0].clone();
                value["modules"].as_array_mut().unwrap().push(first);
            }
            "unknown" => value["authority"] = true.into(),
            "module_unknown" => value["modules"][0]["authority"] = true.into(),
            "leading_zero" => value["modules"][1]["size_bytes"] = "05".into(),
            "digest" => value["modules"][1]["sha256"] = "sha256:wrong".into(),
            _ => unreachable!(),
        }
        if mutation != "identity" {
            value = seal(value);
        }
        assert!(
            SdkBundleManifest::parse(&value, budget(), limits()).is_err(),
            "{mutation}"
        );
    }
}

#[test]
fn path_traversal_module_alias_missing_parent_and_undeclared_entrypoint_refuse() {
    for path in [
        "../authoring.py",
        "/rflow/authoring.py",
        "rflow/../authoring.py",
        "rflow/a\\b.py",
        "rflow/authoring.py/",
        "other/authoring.py",
        "rflow/answer.txt",
        "rflow/sub/answer.py",
        "rflow/é.py",
    ] {
        let mut value = manifest();
        value["modules"][1]["path"] = path.into();
        let value = seal(value);
        assert!(
            SdkBundleManifest::parse(&value, budget(), limits()).is_err(),
            "{path}"
        );
    }
    let mut value = manifest();
    value["entrypoints"]["worker"] = "rflow.ambient".into();
    assert!(SdkBundleManifest::parse(&seal(value), budget(), limits()).is_err());
    let mut value = manifest();
    value["modules"].as_array_mut().unwrap().push(json!({"path":"rflow/authoring/__init__.py", "sha256":identity::blob_digest(b""), "size_bytes":"0"}));
    assert!(SdkBundleManifest::parse(&seal(value), budget(), limits()).is_err());
}

#[test]
fn declared_limits_and_actual_content_are_independent_native_checks() {
    let value = manifest();
    for constrained in [
        SdkBundleBudget {
            modules: 1,
            ..budget()
        },
        SdkBundleBudget {
            module_bytes: 4,
            ..budget()
        },
        SdkBundleBudget {
            total_bytes: 4,
            ..budget()
        },
        SdkBundleBudget {
            manifest_bytes: 16,
            ..budget()
        },
        SdkBundleBudget {
            path_bytes: 8,
            ..budget()
        },
    ] {
        assert!(SdkBundleManifest::parse(&value, constrained, limits()).is_err());
    }
    let parsed = SdkBundleManifest::parse(&value, budget(), limits()).unwrap();
    assert!(
        parsed
            .verify(&[
                ("rflow/__init__.py", b""),
                ("rflow/authoring.py", b"pass\nextra")
            ])
            .is_err()
    );
    assert!(
        parsed
            .verify(&[
                ("rflow/__init__.py", b""),
                ("rflow/authoring.py", &[255; 5])
            ])
            .is_err()
    );
}

#[test]
fn correctly_hashed_non_utf8_module_still_refuses_before_consumption() {
    let source = [255; 5];
    let mut value = manifest();
    value["modules"][1]["sha256"] = identity::blob_digest(&source).into();
    let value = seal(value);
    let parsed = SdkBundleManifest::parse(&value, budget(), limits()).unwrap();
    assert_eq!(
        parsed
            .verify(&[("rflow/__init__.py", b""), ("rflow/authoring.py", &source)])
            .unwrap_err(),
        Error("SDK_BUNDLE_CONTENT_MISMATCH")
    );
}

#[test]
fn nested_packages_are_usable_and_bad_paths_cannot_hide_behind_entrypoints_or_order() {
    for path in [
        "../escape.py",
        "/rflow/escape.py",
        "rflow/../escape.py",
        "rflow/a\\b.py",
        "rflow/answer.txt",
        "rflow/missing/worker.py",
    ] {
        let mut value = manifest();
        value["entrypoints"] = json!({"installed":"rflow","builder":"rflow","worker":"rflow"});
        let entries = value["modules"].as_array_mut().unwrap();
        entries.push(json!({"path":path,"sha256":identity::blob_digest(b""),"size_bytes":"0"}));
        entries.sort_by(|a, b| a["path"].as_str().cmp(&b["path"].as_str()));
        assert!(
            SdkBundleManifest::parse(&seal(value), budget(), limits()).is_err(),
            "{path}"
        );
    }
    let mut value = manifest();
    let entries = value["modules"].as_array_mut().unwrap();
    entries.push(json!({"path":"rflow/util/__init__.py","sha256":identity::blob_digest(b""),"size_bytes":"0"}));
    entries.push(json!({"path":"rflow/util/values.py","sha256":identity::blob_digest(b"pass\n"),"size_bytes":"5"}));
    value["entrypoints"]["worker"] = "rflow.util.values".into();
    let value = seal(value);
    let parsed = SdkBundleManifest::parse(&value, budget(), limits()).unwrap();
    let verified = parsed
        .verify(&[
            ("rflow/__init__.py", b""),
            ("rflow/authoring.py", b"pass\n"),
            ("rflow/util/__init__.py", b""),
            ("rflow/util/values.py", b"pass\n"),
        ])
        .unwrap();
    assert_eq!(
        verified.module(3),
        Some(("rflow/util/values.py", b"pass\n".as_slice()))
    );
}
