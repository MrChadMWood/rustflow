use flow_model::{Error, Limits, identity, prepared_project};
use serde_json::{Value, json};

fn limits() -> Limits {
    Limits {
        bytes: 1048576,
        nodes: 4096,
        depth: 32,
        integer_digits: 20,
    }
}
fn fixture() -> Value {
    json!({"schema_version":2,
        "python":{"implementation":"cpython","version":[3,13,15],"abi":"cpython-313-x86_64-linux-gnu","platform":"linux-x86_64"},
        "modules":[{"name":"pkg","source":"","digest":identity::blob_digest(b""),"package":1}],
        "extensions":[{"name":"pkg.native","path":"pkg/native.cpython-313-x86_64-linux-gnu.so","digest":identity::blob_digest(b"ELF")}],
        "resources":[{"path":"pkg/native.cpython-313-x86_64-linux-gnu.so","hex":"454c46","digest":identity::blob_digest(b"ELF")}],
        "distributions":[],"archive_hex":"61726368697665","archive_digest":identity::blob_digest(b"archive")})
}
fn source(manifest: &Value) -> String {
    format!("{}{}\npass\n", prepared_project::NATIVE_PREFIX, manifest)
}

#[test]
fn archive_and_resource_hex_preserve_identity_across_hash_chunks() {
    // Empty, just below, exactly on, and just above the 4 KiB scratch boundary,
    // then multiple full chunks plus a tail. Vary bytes on both sides of it.
    for len in [0, 4095, 4096, 4097, 8193] {
        let archive: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
        let resource: Vec<u8> = archive.iter().map(|byte| !byte).collect();
        let mut manifest = fixture();
        manifest["archive_hex"] = identity::hex(&archive).into();
        manifest["archive_digest"] = identity::blob_digest(&archive).into();
        manifest["resources"][0]["hex"] = identity::hex(&resource).into();
        manifest["resources"][0]["digest"] = identity::blob_digest(&resource).into();
        manifest["extensions"][0]["digest"] = manifest["resources"][0]["digest"].clone();

        let parsed = prepared_project::parse(&source(&manifest), limits())
            .unwrap()
            .unwrap();
        assert_eq!(parsed, manifest, "length {len}");
        assert_eq!(prepared_project::archive_bytes(&parsed).unwrap(), archive);
    }
}

#[test]
fn archive_and_resource_hex_keep_lexical_and_digest_failure_order() {
    let mut manifest = fixture();
    // Leave the original digests in place: even the valid prefix hashes to
    // something different. A late invalid digit must still beat a mismatch.
    let prefix = "ab".repeat(4096);
    for suffix in ["0F", "g0", "a"] {
        let malformed = format!("{prefix}{suffix}");
        manifest["archive_hex"] = malformed.clone().into();
        assert_eq!(
            prepared_project::parse(&source(&manifest), limits()),
            Err(Error("INVALID_PREPARED_PROJECT"))
        );
        assert_eq!(
            prepared_project::archive_bytes(&manifest),
            Err(Error("INVALID_PREPARED_PROJECT"))
        );

        manifest["archive_hex"] = "61726368697665".into();
        manifest["resources"][0]["hex"] = malformed.into();
        assert_eq!(
            prepared_project::parse(&source(&manifest), limits()),
            Err(Error("INVALID_PREPARED_PROJECT"))
        );

        manifest["archive_hex"] = prefix.clone().into();
        assert_eq!(
            prepared_project::parse(&source(&manifest), limits()),
            Err(Error("PREPARED_ARCHIVE_MISMATCH"))
        );
    }

    manifest["archive_hex"] = "61726368697665".into();
    manifest["resources"][0]["hex"] = prefix.into();
    manifest["modules"] = Value::Null;
    assert_eq!(
        prepared_project::parse(&source(&manifest), limits()),
        Err(Error("PREPARED_RESOURCE_MISMATCH"))
    );
}

#[test]
fn native_manifest_binds_explicit_members_and_dependency_identity_not_elf_execution() {
    // This native model boundary admits structure/digests, not ELF loading.
    // Actual ELF and archive membership admission is separately reached by Python.
    let manifest = fixture();
    let text = source(&manifest);
    assert!(prepared_project::is_prepared(&text));
    assert_eq!(
        prepared_project::parse(&text, limits()).unwrap(),
        Some(manifest.clone())
    );
    let dependencies = prepared_project::dependencies(&manifest).unwrap();
    assert_eq!(
        dependencies[1],
        json!({"path":"prepared:pkg.native","digest":identity::blob_digest(b"ELF"),
        "size_bytes":"3","role":"PREPARED_NATIVE_EXTENSION"})
    );
    let mut changed = manifest.clone();
    changed["resources"][0]["hex"] = "454c47".into();
    assert_eq!(
        prepared_project::parse(&source(&changed), limits()),
        Err(Error("PREPARED_RESOURCE_MISMATCH"))
    );
    let mut incompatible = text.clone();
    incompatible.replace_range(
        ..prepared_project::NATIVE_PREFIX.len(),
        prepared_project::PREFIX,
    );
    assert_eq!(
        prepared_project::parse(&incompatible, limits()),
        Err(Error("INVALID_FIELDS"))
    );
}

#[test]
fn missing_null_collisions_parent_paths_and_aggregate_limits_refuse_unchanged_candidates() {
    for (pointer, value) in [
        ("/extensions", Value::Null),
        ("/extensions/0/name", json!("pkg")),
        ("/extensions/0/name", json!("flow_sdk.native")),
        ("/extensions/0/path", json!("../native.so")),
        (
            "/extensions/0/digest",
            json!(identity::blob_digest(b"different")),
        ),
        ("/python/platform", json!("other")),
        ("/python/implementation", json!("pypy")),
        ("/python/abi", Value::Null),
        ("/modules", json!([])),
    ] {
        let mut manifest = fixture();
        *manifest.pointer_mut(pointer).unwrap() = value;
        let before = manifest.clone();
        assert!(prepared_project::parse(&source(&manifest), limits()).is_err());
        assert_eq!(manifest, before);
    }
    let mut manifest = fixture();
    manifest["modules"][0]["name"] = "other".into();
    assert_eq!(
        prepared_project::parse(&source(&manifest), limits()),
        Err(Error("INVALID_PREPARED_MODULE"))
    );
    let mut manifest = fixture();
    manifest.as_object_mut().unwrap().remove("extensions");
    assert!(prepared_project::parse(&source(&manifest), limits()).is_err());
    let mut manifest = fixture();
    manifest["modules"] = Value::Array(
        (0..128)
            .map(|index| {
                json!({
        "name":format!("m{index}"),"source":"","digest":identity::blob_digest(b""),"package":1})
            })
            .collect(),
    );
    assert_eq!(
        prepared_project::parse(&source(&manifest), limits()),
        Err(Error("RESOURCE_LIMIT"))
    );
    let mut text = source(&fixture());
    text.push_str(&" ".repeat(prepared_project::MAX_BYTES));
    assert_eq!(
        prepared_project::parse(&text, limits()),
        Err(Error("RESOURCE_LIMIT"))
    );
}

#[test]
fn prepared_map_sources_are_root_derived_deduplicated_and_share_one_byte_cap() {
    use flow_model::source::{self, CapturedSource};
    let policy = format!("policy:sha256:{}", "1".repeat(64));
    let module = "é\r\ncall()\r\n";
    let mut manifest = fixture();
    manifest["modules"][0]["source"] = module.into();
    manifest["modules"][0]["digest"] = identity::blob_digest(module.as_bytes()).into();
    let mut alias = manifest["modules"][0].clone();
    alias["name"] = "alias".into();
    manifest["modules"].as_array_mut().unwrap().push(alias);
    let text = source(&manifest);
    let root =
        CapturedSource::capture(text.as_bytes(), "python", &policy, limits(), text.len()).unwrap();
    let child =
        CapturedSource::capture(module.as_bytes(), "python", &policy, limits(), module.len())
            .unwrap();
    let payload = json!({"source_snapshot_ids":[root.record()["record_id"],child.record()["record_id"]],"entries":[
        {"semantic_pointer":"/tasks/0","span":{"source_id":child.record()["record_id"],"byte_start":"0","byte_end":"2","line":"1","column":"1","expansion_sites":[]}}
    ]});
    let seal = |payload: Value| json!({"schema_version":1,"record_type":"source_map","record_id":identity::content_id("source_map",&payload,limits()).unwrap(),"payload":payload});
    let mapping = seal(payload.clone());
    let exact = text.len() + module.len();
    let captures = prepared_project::map_captures(&root, &mapping, limits(), exact).unwrap();
    assert_eq!(captures.len(), 1);
    assert_eq!(captures[0].record(), child.record());
    source::validate_precise_map_refs(&mapping, &[&root, &captures[0]], limits(), exact).unwrap();
    assert_eq!(
        prepared_project::map_captures(&root, &mapping, limits(), exact - 1).err(),
        Some(Error("RESOURCE_LIMIT"))
    );
    let before = mapping.clone();
    for mutate in 0..5 {
        let mut bad = payload.clone();
        match mutate {
            0 => bad["source_snapshot_ids"].as_array_mut().unwrap().reverse(),
            1 => bad["source_snapshot_ids"]
                .as_array_mut()
                .unwrap()
                .push(child.record()["record_id"].clone()),
            2 => {
                bad["source_snapshot_ids"][1] =
                    format!("source_snapshot:sha256:{}", "f".repeat(64)).into();
                bad["entries"][0]["span"]["source_id"] = bad["source_snapshot_ids"][1].clone();
            }
            3 => bad["entries"] = json!([]),
            _ => bad["entries"][0]["span"] = Value::Null,
        }
        assert!(prepared_project::map_captures(&root, &seal(bad), limits(), exact).is_err());
        assert_eq!(mapping, before);
    }
    for primitive in [Value::Null, json!([]), json!(3), json!({})] {
        assert!(prepared_project::map_captures(&root, &primitive, limits(), exact).is_err());
        assert!(prepared_project::source_records(&primitive, &policy, limits()).is_err());
    }
}

#[test]
fn prepared_yaml_is_only_the_explicit_digest_bound_member_and_shares_the_source_cap() {
    use flow_model::source::{self, CapturedSource};
    let policy = format!("policy:sha256:{}", "1".repeat(64));
    let yaml = "# é\r\nproducers:\r\n  value: {callable: ops.value}\r\n";
    let mut manifest = fixture();
    let resource = json!({"path":prepared_project::YAML_SOURCE_PATH,
        "hex":yaml.as_bytes().iter().map(|b|format!("{b:02x}")).collect::<String>(),
        "digest":identity::blob_digest(yaml.as_bytes())});
    manifest["resources"].as_array_mut().unwrap().push(resource);
    let text = source(&manifest);
    let root =
        CapturedSource::capture(text.as_bytes(), "python", &policy, limits(), text.len()).unwrap();
    let child =
        CapturedSource::capture(yaml.as_bytes(), "yaml", &policy, limits(), yaml.len()).unwrap();
    let python =
        CapturedSource::capture(yaml.as_bytes(), "python", &policy, limits(), yaml.len()).unwrap();
    assert_ne!(child.record()["record_id"], python.record()["record_id"]);
    let start = yaml.find("value:").unwrap();
    let payload = json!({"source_snapshot_ids":[root.record()["record_id"],child.record()["record_id"]],"entries":[
        {"semantic_pointer":"/tasks/0","span":{"source_id":child.record()["record_id"],
        "byte_start":start.to_string(),"byte_end":(start+5).to_string(),"line":"3","column":"3","expansion_sites":[]}}
    ]});
    let seal = |payload: Value| json!({"schema_version":1,"record_type":"source_map","record_id":identity::content_id("source_map",&payload,limits()).unwrap(),"payload":payload});
    let mapping = seal(payload.clone());
    let exact = text.len() + yaml.len();
    let captures = prepared_project::map_captures(&root, &mapping, limits(), exact).unwrap();
    assert_eq!(captures.len(), 1);
    assert_eq!(captures[0].bytes(), yaml.as_bytes());
    source::validate_precise_map_refs(&mapping, &[&root, &captures[0]], limits(), exact).unwrap();
    assert_eq!(
        prepared_project::map_captures(&root, &mapping, limits(), exact - 1).err(),
        Some(Error("RESOURCE_LIMIT"))
    );
    for (field, value) in [
        ("byte_start", "3"),
        ("column", "4"),
        ("line", "2"),
        ("byte_end", "9999"),
    ] {
        let mut bad = payload.clone();
        bad["entries"][0]["span"][field] = value.into();
        assert!(
            source::validate_precise_map_refs(&seal(bad), &[&root, &captures[0]], limits(), exact)
                .is_err()
        );
    }
    for mutation in 0..5 {
        let mut bad = manifest.clone();
        match mutation {
            0 => {
                bad["resources"].as_array_mut().unwrap().pop();
            }
            1 => bad["resources"][1]["path"] = "dependency/other.yaml".into(),
            2 => bad["resources"][1]["digest"] = identity::blob_digest(b"wrong").into(),
            3 => {
                bad["resources"][1]["hex"] = "ff".into();
                bad["resources"][1]["digest"] = identity::blob_digest(&[255]).into();
            }
            _ => bad["resources"][1]["path"] = "../workflow.yaml".into(),
        }
        let bad_text = source(&bad);
        let bad_root = CapturedSource::capture(
            bad_text.as_bytes(),
            "python",
            &policy,
            limits(),
            bad_text.len(),
        )
        .unwrap();
        let mut bad_payload = payload.clone();
        bad_payload["source_snapshot_ids"][0] = bad_root.record()["record_id"].clone();
        assert!(
            prepared_project::map_captures(&bad_root, &seal(bad_payload), limits(), exact + 1024)
                .is_err()
        );
    }
}
