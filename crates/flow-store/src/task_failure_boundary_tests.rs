//! Synthetic admission/process boundary witness; actual worker behavior is public integration.
use super::*;

#[test]
fn private_failure_validation_precedes_worker_digest_and_has_a_valid_neighbor() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let source = format!("source_snapshot:sha256:{}", "a".repeat(64));
    let b = Binding {
        channel_id: format!("channel:r128:{}", "1".repeat(32)),
        incarnation: format!("incarnation:r128:{}", "2".repeat(32)),
        owner_generation: 1,
        run_id: format!("run:r128:{}", "3".repeat(32)),
        attempt_id: format!("attempt:r128:{}", "4".repeat(32)),
        segment_id: format!("segment:r128:{}", "5".repeat(32)),
        task_path: "private".into(),
    };
    let admission = object!({"binding":{"channel_id":b.channel_id,"incarnation":b.incarnation,"owner_generation":"1","run_id":b.run_id,
        "attempt_id":b.attempt_id,"segment_id":b.segment_id,"task_path":b.task_path},
        "context":{"source_id":source,"driver_authorization":null,"secret_bindings":{"credential":{}},"result_reporting":"RESTRICTIVE_V1",
            "callable":{"module":"rustflow_captured","qualname":"private.__wrapped__"},
            "declared_outputs":[{"name":"result","optional":false,"codec":"json","codec_version":"1","schema_id":null,"managed":true}]}});
    let mut proposal = object!({"major":1,"minor":0,"type":"COMPLETION_PROPOSED","channel_id":b.channel_id,"incarnation":b.incarnation,
        "owner_generation":"1","run_id":b.run_id,"attempt_id":b.attempt_id,"segment_id":b.segment_id,"task_path":b.task_path,
        "message_id":worker::message_id(&b.channel_id,Sender::Worker,1,p.limits).unwrap(),"sequence":"1",
        "payload":{"tag":"map","entries":{"outcome":{"tag":"text","value":"FAILED"},"output_slots":{"tag":"list","items":[]},
            "effect_intent_ids":{"tag":"list","items":[]},"diagnostic_id":{"tag":"null"},
            "failure":{"tag":"map","entries":{"kind":{"tag":"text","value":"PRIVATE_EXCEPTION_SUPPRESSED"},"exception_type":{"tag":"null"},"captured_source_id":{"tag":"null"},"source_line":{"tag":"null"}}}}}});
    assert!(validate_proposal(&admission, &proposal, &p).is_ok());
    proposal["payload"]["entries"]["failure"]["entries"] = object!({"kind":{"tag":"text","value":"USER_EXCEPTION"},
        "exception_type":{"tag":"text","value":"ValueError"},"captured_source_id":{"tag":"text","value":source},"source_line":{"tag":"int","decimal":"7"}});
    proposal["message_id"] = "wrong".into();
    assert_eq!(
        validate_proposal(&admission, &proposal, &p),
        Err(Error("PRIVATE_TASK_FAILURE_REFUSED"))
    );
    let mut public = admission.clone();
    public["context"]["secret_bindings"] = object!({});
    public["context"]["source_id"] = "wrong".into();
    assert_eq!(
        validate_proposal(&public, &proposal, &p),
        Err(Error("TASK_FAILURE_SOURCE_MISMATCH"))
    );
}
