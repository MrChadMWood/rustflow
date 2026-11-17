use flow_model::{
    Error, identity,
    json::{CanonicalSlice, FieldRead},
    profile, workflow,
};
use serde_json::json;

#[test]
fn complete_raw_frontier_preserves_states_decoded_names_and_error_priority() {
    let p = profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let command = json!({"arguments":{}});
    let graph = json!({"payload":{"tasks":[{"path":"parent"},{"path":"child"}],
        "edges":[{"from_task":"parent","to_task":"child","kind":"DATA","output_name":"line\né"}]}});
    for execution in ["SUCCEEDED", "FAILED", "REUSED", "invalid"] {
        for presence in [json!("PRESENT"), json!("ABSENT"), json!(null), json!({})] {
            let receipt = json!({"execution":execution,"required_outputs":"COMPLETE",
                "outputs":{"line\né":{"presence":presence}},
                "complete_unselected_data":{"owner":"kept","nested":[null,true,"𝄞"]}});
            let bytes = identity::canonical(&receipt, p.limits).unwrap();
            let raw = FieldRead::Canonical(CanonicalSlice::new(&bytes, p.limits).unwrap());
            for budget in [0usize, 30, 200_000] {
                let run = |value| {
                    let mut left = budget;
                    let mut stopped = false;
                    let result = workflow::frontier_for_fields_with_meter(
                        &command,
                        &graph,
                        [("parent", value)],
                        &p,
                        &mut |n| {
                            assert!(!stopped);
                            match left.checked_sub(n) {
                                Some(next) => {
                                    left = next;
                                    Ok(())
                                }
                                None => {
                                    stopped = true;
                                    Err(Error("RESOURCE_LIMIT"))
                                }
                            }
                        },
                    );
                    (result, left, stopped)
                };
                assert_eq!(run(raw), run(FieldRead::Value(&receipt)));
            }
            assert!(raw.equals_value(&receipt).unwrap());
        }
    }
}
