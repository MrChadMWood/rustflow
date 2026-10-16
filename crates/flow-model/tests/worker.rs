use flow_model::{
    Error, Limits,
    worker::{self, Binding, Sender},
};
use serde_json::{Value, json};
const LIMITS: Limits = Limits {
    bytes: 16384,
    depth: 32,
    nodes: 4096,
    integer_digits: 64,
};
fn binding() -> Binding {
    Binding {
        channel_id: format!("channel:r128:{}", "1".repeat(32)),
        incarnation: format!("incarnation:r128:{}", "2".repeat(32)),
        owner_generation: 1,
        run_id: format!("run:r128:{}", "3".repeat(32)),
        attempt_id: format!("attempt:r128:{}", "4".repeat(32)),
        segment_id: format!("segment:r128:{}", "5".repeat(32)),
        task_path: "group/task".into(),
    }
}
fn vectors() -> Vec<Value> {
    serde_json::from_str::<Value>(include_str!("../../../contracts/worker-vectors.json")).unwrap()["vectors"].as_array().unwrap().clone()
}

#[test]
fn all_twelve_messages_match_independent_identity_and_sender_oracles() {
    let vectors = vectors();
    assert_eq!(vectors.len(), 12);
    for vector in vectors {
        let sender = if vector["sender"] == "WORKER" {
            Sender::Worker
        } else {
            Sender::Parent
        };
        let other = if sender == Sender::Worker {
            Sender::Parent
        } else {
            Sender::Worker
        };
        let envelope = vector["envelope"].clone();
        assert_eq!(
            worker::message_id(&binding().channel_id, sender, 0, LIMITS).unwrap(),
            envelope["message_id"]
        );
        worker::validate(envelope.clone(), &binding(), sender, 0, LIMITS).unwrap();
        assert_eq!(
            worker::validate_payload(
                envelope["type"].as_str().unwrap(),
                other,
                &envelope["payload"],
                LIMITS
            ),
            Err(Error("WRONG_MESSAGE_SENDER"))
        );
    }
}

#[test]
fn missing_extra_and_bad_tags_reject_for_every_payload_field() {
    for vector in vectors() {
        let envelope = &vector["envelope"];
        let sender = if vector["sender"] == "WORKER" {
            Sender::Worker
        } else {
            Sender::Parent
        };
        let kind = envelope["type"].as_str().unwrap();
        for name in envelope["payload"]["entries"].as_object().unwrap().keys() {
            let mut missing = envelope["payload"].clone();
            missing["entries"].as_object_mut().unwrap().remove(name);
            assert!(worker::validate_payload(kind, sender, &missing, LIMITS).is_err());
            let mut bad = envelope["payload"].clone();
            bad["entries"][name] = json!({"tag":"unsupported"});
            assert!(worker::validate_payload(kind, sender, &bad, LIMITS).is_err());
            if vector["field_types"][name] != "value" {
                let mut wrong_tag = envelope["payload"].clone();
                wrong_tag["entries"][name] = json!({"tag":"bool","value":true});
                assert!(worker::validate_payload(kind, sender, &wrong_tag, LIMITS).is_err());
            }
            if vector["field_types"][name]
                .as_str()
                .unwrap()
                .starts_with("list:")
            {
                let mut wrong_item = envelope["payload"].clone();
                wrong_item["entries"][name] =
                    json!({"tag":"list","items":[{"tag":"bool","value":true}]});
                assert!(worker::validate_payload(kind, sender, &wrong_item, LIMITS).is_err());
            }
        }
        let mut extra = envelope["payload"].clone();
        extra["entries"]["extra"] = json!({"tag":"null"});
        assert!(worker::validate_payload(kind, sender, &extra, LIMITS).is_err());
    }
}

#[test]
fn wrong_domain_overflow_sequence_and_version_reject() {
    let mut envelope = vectors()
        .into_iter()
        .find(|v| v["envelope"]["type"] == "ACCEPT")
        .unwrap()["envelope"]
        .clone();
    envelope["payload"]["entries"]["profile_id"]["value"] =
        format!("result:sha256:{}", "0".repeat(64)).into();
    assert!(worker::validate(envelope.clone(), &binding(), Sender::Parent, 0, LIMITS).is_err());
    envelope["payload"]["entries"]["profile_id"]["value"] =
        format!("profile:sha256:{}", "0".repeat(64)).into();
    envelope["payload"]["entries"]["selected_minor"]["decimal"] = "18446744073709551616".into();
    assert!(worker::validate(envelope.clone(), &binding(), Sender::Parent, 0, LIMITS).is_err());
    envelope["payload"]["entries"]["selected_minor"]["decimal"] = "0".into();
    assert_eq!(
        worker::validate(envelope.clone(), &binding(), Sender::Parent, 1, LIMITS).unwrap_err(),
        Error("PROTOCOL_CONFLICT")
    );
    envelope["major"] = 2.into();
    assert_eq!(
        worker::validate(envelope, &binding(), Sender::Parent, 0, LIMITS).unwrap_err(),
        Error("UNSUPPORTED_PROTOCOL")
    );
}

#[test]
fn same_transport_identity_does_not_hide_changed_payload() {
    let vector = vectors()
        .into_iter()
        .find(|v| v["envelope"]["type"] == "HELLO")
        .unwrap();
    let first = worker::validate(
        vector["envelope"].clone(),
        &binding(),
        Sender::Worker,
        0,
        LIMITS,
    )
    .unwrap();
    let mut changed = vector["envelope"].clone();
    changed["payload"]["entries"]["sdk_version"]["value"] = "changed".into();
    let second = worker::validate(changed, &binding(), Sender::Worker, 0, LIMITS).unwrap();
    assert_eq!(first.envelope["message_id"], second.envelope["message_id"]);
    assert_ne!(first.canonical_digest, second.canonical_digest);
}
