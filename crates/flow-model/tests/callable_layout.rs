use flow_model::{Error, Limits, identity, prepared_identity, prepared_project};
use serde_json::{Value, json};

fn limits() -> Limits {
    flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/prepared-python-linux-dx008.json"),
        true,
    )
    .unwrap()
    .limits
}

fn source(module: &str, layout: bool) -> String {
    let manifest = json!({"schema_version":1,
        "python":{"implementation":"cpython","version":[3,13,15],"abi":"cpython-313-x86_64-linux-gnu"},
        "modules":[{"name":"tasks","source":module,"digest":identity::blob_digest(module.as_bytes()),"package":0}],
        "resources":[],"distributions":[],"archive_hex":"616263","archive_digest":identity::blob_digest(b"abc")});
    format!(
        "{}{}\n# rustflow-semantic-module-{}/{}\nfrom flow_sdk import DAG\nfrom tasks import unit\nwith DAG('identity') as graph:\n    unit()\n",
        prepared_project::PREFIX,
        manifest,
        if layout { "layout" } else { "identity" },
        if layout { 2 } else { 1 }
    )
}

#[test]
fn layout_native_identity_preserves_literal_values_and_exact_predecessor() {
    let interpreter = json!(format!("fingerprint:sha256:{}", "1".repeat(64)));
    let module = "\"\"\"documentation\"\"\"\nfrom flow_sdk import task\n@task\ndef unit(value=1):\n    return value + 1\n";
    let base = prepared_identity::derive(&source(module, true), &interpreter, limits())
        .unwrap()
        .unwrap();
    let layout = format!(
        "\n# offset\n{}",
        module
            .replace("value=1", "value = 1")
            .replace("return value", "return  value")
    );
    assert_eq!(
        prepared_identity::derive(&source(&layout, true), &interpreter, limits()).unwrap(),
        Some(base.clone())
    );
    for changed in [
        module.replace("+ 1", "+ 2"),
        module.replace("value=1", "value=2"),
        module.replace("documentation", "different documentation"),
    ] {
        assert_ne!(
            prepared_identity::derive(&source(&changed, true), &interpreter, limits()).unwrap(),
            Some(base.clone())
        );
    }
    let old = prepared_identity::derive(&source(module, false), &interpreter, limits())
        .unwrap()
        .unwrap();
    assert_eq!(old["kind"], prepared_identity::KIND);
    assert_ne!(
        prepared_identity::derive(&source(&layout, false), &interpreter, limits()).unwrap(),
        Some(old)
    );
    let original = source(module, true);
    for version in [Value::Null, json!(true), json!(1), json!(2.0), json!("2")] {
        let mut descriptor = base.clone();
        descriptor["version"] = version;
        let before = descriptor.clone();
        assert_eq!(
            prepared_identity::verify(&original, &descriptor, limits()),
            Err(Error("IMPLEMENTATION_BINDING_MISMATCH"))
        );
        assert_eq!(descriptor, before);
    }
}

#[test]
fn layout_admission_aggregates_modules_and_handles_malformed_sources_without_mutation() {
    let interpreter = json!(format!("fingerprint:sha256:{}", "1".repeat(64)));
    let module = "from flow_sdk import task\n@task\ndef unit():\n    return 1\n";
    let text = source(module, true);
    let (_, rest) = text.split_once('\n').unwrap();
    let (manifest, entry) = rest.split_once('\n').unwrap();
    let mut manifest: Value = serde_json::from_str(&manifest[2..]).unwrap();
    let mut second = manifest["modules"][0].clone();
    second["name"] = "tasks_two".into();
    manifest["modules"].as_array_mut().unwrap().push(second);
    let make = |manifest: &Value| format!("{}{}\n{entry}", prepared_project::PREFIX, manifest);
    let mut tight = limits();
    tight.nodes = prepared_identity::layout_verification_work(&text).unwrap();
    assert!(
        prepared_identity::derive(&text, &interpreter, tight)
            .unwrap()
            .is_some()
    );
    assert_eq!(
        prepared_identity::derive(&make(&manifest), &interpreter, tight),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert!(
        prepared_identity::derive(&make(&manifest), &interpreter, limits())
            .unwrap()
            .is_some()
    );
    for candidate in [
        Value::Null,
        json!(true),
        json!(1),
        json!([]),
        json!({}),
        json!({"modules":null}),
    ] {
        let before = candidate.clone();
        assert!(prepared_identity::derive(&make(&candidate), &interpreter, limits()).is_err());
        assert_eq!(candidate, before);
    }
}

#[test]
fn canonical_operation_meter_preserves_bytes_and_refuses_without_mutating_input() {
    let value = json!({"value":"a\u{0000}b", "items":[true,null,2]});
    let before = value.clone();
    let mut units = 0;
    let encoded = identity::CanonicalValue::new_with_meter(&value, limits(), &mut |n| {
        units += n;
        Ok(())
    })
    .unwrap();
    assert_eq!(
        encoded.as_bytes(),
        identity::canonical(&value, limits()).unwrap()
    );
    assert_eq!(
        encoded.content_id("fingerprint").unwrap(),
        identity::content_id("fingerprint", &value, limits()).unwrap()
    );
    let mut remaining = units - 1;
    let refused = identity::CanonicalValue::new_with_meter(&value, limits(), &mut |n| {
        remaining = remaining.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(())
    });
    assert!(matches!(refused, Err(Error("RESOURCE_LIMIT"))));
    assert_eq!(value, before);
}

#[test]
fn encoding_declarations_exact_bind_before_v2_comment_erasure() {
    let interpreter = json!(format!("fingerprint:sha256:{}", "1".repeat(64)));
    let module = "from flow_sdk import task\n@task\ndef unit():\n    return 'é'\n";
    let baseline = prepared_identity::derive(&source(module, true), &interpreter, limits())
        .unwrap()
        .unwrap();
    for prefix in [
        "# coding: utf-8\n",
        "#coding=latin-1\n",
        "# -*- coding: utf_8 -*-\n",
        "\n# coding: latin-1\n",
        "# note\n# fileencoding=latin_1\n",
        "# note\r# coding: latin-1\r",
        "\n\n# coding: latin-1\n",
        "\u{feff}# coding: utf-8\n",
        "\x0c# coding: utf-8\n",
    ] {
        let candidate = source(&format!("{prefix}{module}"), true);
        let before = candidate.clone();
        assert_eq!(
            prepared_identity::derive(&candidate, &interpreter, limits()),
            Ok(None)
        );
        assert_eq!(
            prepared_identity::verify(&candidate, &baseline, limits()),
            Err(Error("IMPLEMENTATION_BINDING_MISMATCH"))
        );
        assert_eq!(candidate, before);
    }
    for prefix in [
        "\n# ordinary\n",
        "# CODING: latin-1\n",
        "# coding : latin-1\n",
    ] {
        assert_eq!(
            prepared_identity::derive(
                &source(&format!("{prefix}{module}"), true),
                &interpreter,
                limits()
            )
            .unwrap(),
            Some(baseline.clone())
        );
    }
    let utf8 = prepared_identity::derive(
        &source(&format!("# coding: utf-8\n{module}"), false),
        &interpreter,
        limits(),
    )
    .unwrap()
    .unwrap();
    let latin1 = prepared_identity::derive(
        &source(&format!("# coding: latin-1\n{module}"), false),
        &interpreter,
        limits(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(utf8["kind"], prepared_identity::KIND);
    assert_eq!(latin1["kind"], prepared_identity::KIND);
    assert_ne!(utf8, latin1);
}
