use flow_model::{Error, Limits, effects::EffectRequest};
use serde_json::json;

fn limits() -> Limits {
    Limits {
        bytes: 16384,
        depth: 16,
        nodes: 512,
        integer_digits: 32,
    }
}

fn request() -> serde_json::Value {
    json!({"version":1,"account_scope":"account-a","destination":"resource-a",
        "operation_key":"operation-one","arguments":{"amount":{"tag":"int","decimal":"1"}},
        "contract":"local-fake-v1","dedup_expires_unix_ms":null,"previous_operation":null,
        "observation_output":"result"})
}

#[test]
fn key_namespace_is_account_scoped_but_does_not_hide_changed_meaning() {
    let original = request();
    let first = EffectRequest::parse(&original, limits()).unwrap();
    for field in ["arguments", "destination", "contract"] {
        let mut changed = original.clone();
        changed[field] = if field == "arguments" {
            json!({"amount":{"tag":"int","decimal":"2"}})
        } else {
            json!("changed")
        };
        let parsed = EffectRequest::parse(&changed, limits()).unwrap();
        assert_eq!(first.operation_id(), parsed.operation_id());
        assert_ne!(first.declaration(), parsed.declaration());
    }
    let mut other = original.clone();
    other["account_scope"] = "account-b".into();
    assert_ne!(
        first.operation_id(),
        EffectRequest::parse(&other, limits())
            .unwrap()
            .operation_id()
    );
    other = original;
    other["operation_key"] = "new-operation".into();
    other["previous_operation"] = first.operation_id().into();
    assert_ne!(
        first.operation_id(),
        EffectRequest::parse(&other, limits())
            .unwrap()
            .operation_id()
    );
}

#[test]
fn malformed_and_self_linked_declarations_are_rejected_without_mutation() {
    for raw in [json!(null), json!([]), json!(7)] {
        assert!(EffectRequest::parse(&raw, limits()).is_err());
    }
    let original = request();
    let first = EffectRequest::parse(&original, limits()).unwrap();
    let mut bad = original.clone();
    bad["previous_operation"] = first.operation_id().into();
    assert_eq!(
        EffectRequest::parse(&bad, limits()).unwrap_err(),
        Error("EFFECT_INTENT_COLLISION")
    );
    for field in [
        "arguments",
        "destination",
        "account_scope",
        "observation_output",
    ] {
        let mut bad = original.clone();
        bad[field] = json!(null);
        let before = bad.clone();
        assert!(EffectRequest::parse(&bad, limits()).is_err());
        assert_eq!(bad, before);
    }
    let mut bad = original;
    bad.as_object_mut().unwrap().remove("dedup_expires_unix_ms");
    assert!(EffectRequest::parse(&bad, limits()).is_err());
}
