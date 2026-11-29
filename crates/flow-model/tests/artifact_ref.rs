use flow_model::{Error, artifact_ref::ArtifactRef, identity::blob_digest};
use serde_json::{Value, json};

const WORKSPACE: &str = "workspace:r128:0123456789abcdef0123456789abcdef";

#[test]
fn canonical_reference_pins_workspace_backend_content_and_version() {
    let digest = blob_digest(b"");
    let name = format!("blob-{}", &digest[7..]);
    let local = ArtifactRef::local(WORKSPACE, &digest, 0).unwrap();
    let s3 = ArtifactRef::s3(WORKSPACE, &digest, 0, "managed-bucket", "Version.1+/=").unwrap();
    let next = ArtifactRef::s3(WORKSPACE, &digest, 0, "managed-bucket", "Version.2+/=").unwrap();
    assert_eq!(local.local_blob_name(), Some(name.clone()));
    assert!(local.s3_object().is_none());
    assert!(s3.local_blob_name().is_none());
    let object = s3.s3_object().unwrap();
    assert_eq!(object.bucket, "managed-bucket");
    assert_eq!(
        object.key,
        format!("rustflow/artifacts/0123456789abcdef0123456789abcdef/{name}")
    );
    assert_eq!(object.version_id, "Version.1+/=");
    assert_ne!(
        s3.canonical_bytes().unwrap(),
        next.canonical_bytes().unwrap()
    );
    assert_ne!(
        s3.canonical_bytes().unwrap(),
        local.canonical_bytes().unwrap()
    );

    let max = ArtifactRef::s3(
        WORKSPACE,
        &digest,
        u64::MAX,
        &"a".repeat(63),
        &"V".repeat(1024),
    )
    .unwrap();
    for reference in [local, s3, next, max] {
        let canonical = reference.canonical_bytes().unwrap();
        assert_eq!(ArtifactRef::parse(&canonical), Ok(reference));
    }
}

#[test]
fn parser_refuses_ambiguous_and_unbounded_wire() {
    let digest = blob_digest(b"abc");
    let good = ArtifactRef::local(WORKSPACE, &digest, 3)
        .unwrap()
        .to_value();
    for (field, invalid) in [
        ("workspace_id", json!("/untrusted/path")),
        ("blob_digest", json!(digest.to_uppercase())),
        ("byte_count", json!(3)),
        ("byte_count", json!("03")),
        ("byte_count", json!("18446744073709551616")),
        ("format", json!("artifact-ref-v2")),
        ("path", json!("../stage.pending")),
        (
            "url",
            json!("https://example.invalid/?X-Amz-Signature=fake"),
        ),
        ("credentials", json!("not part of a reference")),
        ("backend", json!("s3")),
    ] {
        let mut wire = good.clone();
        wire[field] = invalid;
        assert!(
            ArtifactRef::parse(&serde_json::to_vec(&wire).unwrap()).is_err(),
            "accepted {field}"
        );
    }
    let raw = format!("{{\"byte_count\":\"3\",{}", &good.to_string()[1..]);
    assert_eq!(
        ArtifactRef::parse(raw.as_bytes()),
        Err(Error("DUPLICATE_KEY"))
    );
    let raw = format!("{:2048}{good}", " ");
    assert_eq!(
        ArtifactRef::parse(raw.as_bytes()),
        Err(Error("RESOURCE_LIMIT"))
    );
}

#[test]
fn s3_refuses_mutable_or_url_shaped_identity() {
    let digest = blob_digest(b"abc");
    let good = ArtifactRef::s3(WORKSPACE, &digest, 3, "managed-bucket", "Version1")
        .unwrap()
        .to_value();
    let overlong = "V".repeat(1025);
    for version in [
        "",
        "null",
        "https://example.invalid/?X-Amz-Signature=fake",
        "abc%3D",
        "a\n",
        &overlong,
    ] {
        let mut wire = good.clone();
        wire["version_id"] = json!(version);
        assert!(ArtifactRef::parse(&serde_json::to_vec(&wire).unwrap()).is_err());
    }
    for bucket in [
        "managed-bucket/other",
        "another@bucket",
        "192.0.2.2",
        "bucket--x-s3",
        "bucket-s3alias",
    ] {
        assert!(ArtifactRef::s3(WORKSPACE, &digest, 3, bucket, "Version1").is_err());
    }
    for (field, value) in [
        ("version_id", Value::Null),
        ("etag", json!("abc")),
        ("key", json!("a-staging-slot")),
    ] {
        let mut wire = good.clone();
        wire[field] = value;
        assert!(ArtifactRef::parse(&serde_json::to_vec(&wire).unwrap()).is_err());
    }
}
