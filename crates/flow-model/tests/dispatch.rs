use flow_model::{
    Error,
    dispatch::{DispatchReferences, InvocationReferences},
    profile,
};
use serde_json::json;

#[test]
fn shared_reference_projection_uses_the_supplied_meter_without_changing_wire_fields() {
    let p = profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let event = |domain: &str, n: u8| format!("{domain}:r128:{}", n.to_string().repeat(32));
    let task = json!({"bindings":{"x":{"kind":"output","task_path":"group/parent","output_name":"result"},"y":{"kind":"output","task_path":"group/parent","output_name":"result"}}});
    let commands = json!({"child":event("command",1),"group/parent":event("command",2)});
    let run = json!(event("run", 3));
    let completed = json!({"group/parent":{"outputs":{"result":{"presence":"PRESENT","result":{"record_id":format!("result:sha256:{}","a".repeat(64))}}}}});
    let original = (task.clone(), commands.clone(), completed.clone());
    let lookup = |path: &str| completed.get(path);
    let mut cost = 0usize;
    let projected = DispatchReferences::parse_with_meter(
        &task,
        InvocationReferences {
            commands: &commands,
            run_id: &run,
        },
        "child",
        &p,
        1,
        lookup,
        &mut |n| {
            cost += n;
            Ok(())
        },
    )
    .unwrap();
    let expected = projected.input_results();
    assert_eq!(expected["x"], expected["y"]);
    for allowance in [0, cost - 1, cost] {
        let mut left = allowance;
        let mut stopped = false;
        let result = DispatchReferences::parse_with_meter(
            &task,
            InvocationReferences {
                commands: &commands,
                run_id: &run,
            },
            "child",
            &p,
            1,
            lookup,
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
        if allowance == cost {
            assert_eq!(result.unwrap().input_results(), expected);
            assert_eq!(left, 0);
        } else {
            assert_eq!(result.err(), Some(Error("RESOURCE_LIMIT")));
        }
    }
    assert_eq!(
        DispatchReferences::parse_with_lookup(
            &task,
            InvocationReferences {
                commands: &commands,
                run_id: &run
            },
            "child",
            &p,
            cost,
            1,
            lookup
        )
        .unwrap()
        .input_results(),
        expected
    );
    assert_eq!((task, commands, completed), original);
}
