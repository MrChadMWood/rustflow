use flow_inspect::{header, profile};
use flow_model::{Error, Limits};
use std::io::Cursor;

#[test]
fn future_header_consumes_only_five_bytes() {
    let mut bytes = Cursor::new(b"lf/2\nmalformed deeply nested future body");
    let limits = Limits {
        bytes: 128,
        depth: 16,
        nodes: 128,
        integer_digits: 20,
    };
    assert_eq!(
        header::inspect(&mut bytes, limits),
        Err(Error("UNSUPPORTED_FORMAT"))
    );
    assert_eq!(bytes.position(), 5);
}

#[test]
fn candidate_profile_is_explicit_and_complete() {
    let raw = include_bytes!("../../../profiles/candidates/native-read.json");
    assert!(profile::load(raw.as_slice(), false).is_err());
    let bounds = profile::load(raw.as_slice(), true).unwrap();
    assert_eq!(bounds.limits.bytes, 1_048_576);
    let mut incomplete: serde_json::Value = serde_json::from_slice(raw).unwrap();
    incomplete["limits"]
        .as_object_mut()
        .unwrap()
        .remove("parser_work");
    assert!(profile::load(serde_json::to_vec(&incomplete).unwrap().as_slice(), true).is_err());
    let mut changed: serde_json::Value = serde_json::from_slice(raw).unwrap();
    changed["limits"]["integer_digits"] = "2".into();
    assert_eq!(
        profile::load(serde_json::to_vec(&changed).unwrap().as_slice(), true).unwrap_err(),
        Error("PROFILE_IDENTITY_MISMATCH")
    );
}
