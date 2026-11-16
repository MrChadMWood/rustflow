use flow_core::partition::predecessor::{
    PredecessorPlan, PredecessorRange, derive, verify_instantiation,
};
use flow_model::{
    Error, Limits,
    asset::{AssetPayload, PartitionSpace},
    calendar::PinnedCalendar,
    partition::{PartitionSelection, PinnedSpace, window::LocalGrain},
    workflow::{partitions::TaskPartitionAssignments, predecessors::PredecessorGroups},
};
use serde_json::{Value, json};

fn fixture() -> (Value, Vec<Value>, Value, PredecessorPlan, Limits) {
    let limits = Limits {
        bytes: 65536,
        nodes: 4096,
        depth: 32,
        integer_digits: 64,
    };
    let mut members: Vec<_> = [0, 86400, 172800]
        .into_iter()
        .map(|utc| {
            [
                ("day".into(), json!({"tag":"int","decimal":utc.to_string()})),
                ("tenant".into(), json!({"tag":"text","value":"a"})),
            ]
            .into_iter()
            .collect()
        })
        .collect();
    members.sort_by_key(|member| serde_json::to_vec(member).unwrap());
    let record = AssetPayload::Partitions(PartitionSpace {
        axes: vec!["day".into(), "tenant".into()],
        axis_definitions: Default::default(),
        members,
    })
    .record(limits)
    .unwrap();
    let space = PinnedSpace::from_record(&record, limits).unwrap();
    let mut raw = b"TZif\0".to_vec();
    raw.extend_from_slice(&[0; 15]);
    for n in [0u32, 0, 0, 0, 1, 2] {
        raw.extend_from_slice(&n.to_be_bytes());
    }
    raw.extend_from_slice(&0i32.to_be_bytes());
    raw.extend_from_slice(&[0, 0]);
    raw.extend_from_slice(b"X\0");
    let calendar =
        PinnedCalendar::from_tzif(&raw, -86400, 345600, limits, &mut |_| Ok(())).unwrap();
    let plan = derive(
        &space,
        "day",
        &calendar,
        PredecessorRange::new(LocalGrain::Day, 0, 259200, 1).unwrap(),
        limits,
        &mut |_| Ok(()),
    )
    .unwrap();
    let axis = format!("partition_time_axis:sha256:{}", "a".repeat(64));
    let relation = format!("partition_mapping:sha256:{}", "b".repeat(64));
    let groups = json!({"state":{
        "axis_binding_id":axis,"mapping_relation_id":relation,"grain":"DAY",
        "start_local_seconds":"0","end_local_seconds":"259200","lag_grains":"1",
        "state_tasks":["last","middle","seed"],"state_output_name":"result","predecessor_input_name":"previous"
    }});
    let task =
        |name, previous| json!({"path":name,"outputs":[{"name":"result"}],"bindings":previous});
    let input = |path| json!({"previous":{"kind":"output","task_path":path,"output_name":"result","mapping_relation_id":relation}});
    let tasks = vec![
        task("seed", json!({})),
        task("middle", input("seed")),
        task("last", input("middle")),
    ];
    let selection = |utc: &str| {
        let index = space
            .space()
            .members
            .iter()
            .position(|member| member["day"]["decimal"].as_str() == Some(utc))
            .unwrap();
        json!({"space_revision_id":space.id(),"member_index":index,"time_axis_binding_id":axis})
    };
    let assignments =
        json!({"seed":selection("0"),"middle":selection("86400"),"last":selection("172800")});
    (groups, tasks, assignments, plan, limits)
}

fn verify(
    raw: &Value,
    tasks: &[Value],
    assignments: &Value,
    plan: &PredecessorPlan,
    global: Option<&PartitionSelection>,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    let groups = PredecessorGroups::parse(raw, tasks, limits, &mut |_| Ok(()))?;
    let assignments = TaskPartitionAssignments::parse(assignments, tasks, limits, &mut |_| Ok(()))?;
    for (_, group) in groups.groups() {
        verify_instantiation(plan, group, Some(&assignments), global, limits, charge)?;
    }
    Ok(())
}

#[test]
fn complete_named_state_bindings_cover_every_derived_member_and_explicit_seed() {
    let (raw, tasks, assignments, plan, limits) = fixture();
    verify(&raw, &tasks, &assignments, &plan, None, limits, &mut |_| {
        Ok(())
    })
    .unwrap();
    // An inherited global coordinate is allowed, but contributes no extra state.
    let global = PartitionSelection::parse(&assignments["last"], limits).unwrap();
    let mut inherited = assignments.clone();
    inherited.as_object_mut().unwrap().remove("last");
    verify(
        &raw,
        &tasks,
        &inherited,
        &plan,
        Some(&global),
        limits,
        &mut |_| Ok(()),
    )
    .unwrap();
    let mut overlap = raw.clone();
    overlap["overlap"] = raw["state"].clone();
    verify(
        &overlap,
        &tasks,
        &assignments,
        &plan,
        None,
        limits,
        &mut |_| Ok(()),
    )
    .unwrap();
}

#[test]
fn state_membership_time_identity_and_unique_full_coverage_are_independent() {
    let (raw, tasks, assignments, plan, limits) = fixture();
    for (kind, error) in [
        ("duplicate", "DUPLICATE_PREDECESSOR_STATE"),
        ("outside", "PREDECESSOR_STATE_SET_MISMATCH"),
        ("space", "PREDECESSOR_STATE_SPACE_MISMATCH"),
        ("time", "PREDECESSOR_STATE_TIME_MISMATCH"),
        ("missing-time", "PREDECESSOR_STATE_TIME_MISMATCH"),
        ("missing-selection", "PARTITION_MAPPING_REQUIRES_SELECTION"),
    ] {
        let mut candidate = assignments.clone();
        match kind {
            "duplicate" => candidate["middle"] = candidate["seed"].clone(),
            "outside" => candidate["middle"]["member_index"] = json!(3),
            "space" => {
                candidate["middle"]["space_revision_id"] =
                    json!(format!("partition_space:sha256:{}", "f".repeat(64)))
            }
            "time" => {
                candidate["middle"]["time_axis_binding_id"] =
                    json!(format!("partition_time_axis:sha256:{}", "f".repeat(64)))
            }
            "missing-time" => {
                candidate["middle"]
                    .as_object_mut()
                    .unwrap()
                    .remove("time_axis_binding_id");
            }
            _ => {
                candidate.as_object_mut().unwrap().remove("middle");
            }
        }
        let before = candidate.clone();
        assert_eq!(
            verify(&raw, &tasks, &candidate, &plan, None, limits, &mut |_| Ok(
                ()
            )),
            Err(Error(error)),
            "{kind}"
        );
        assert_eq!(candidate, before);
    }
    let mut omitted = raw.clone();
    omitted["state"]["state_tasks"] = json!(["last", "seed"]);
    let mut reduced = tasks.clone();
    reduced[2]["bindings"]["previous"]["task_path"] = json!("seed");
    assert_eq!(
        verify(
            &omitted,
            &reduced,
            &assignments,
            &plan,
            None,
            limits,
            &mut |_| Ok(())
        ),
        Err(Error("PREDECESSOR_STATE_SET_MISMATCH"))
    );
}

#[test]
fn required_previous_input_cannot_be_omitted_replaced_or_added_to_seed() {
    let (raw, tasks, assignments, plan, limits) = fixture();
    for (kind, error) in [
        ("missing", "MISSING_PREDECESSOR_INPUT"),
        ("wrong-producer", "PREDECESSOR_INPUT_MISMATCH"),
        ("seed", "PREDECESSOR_SEED_HAS_INPUT"),
    ] {
        let mut candidate = tasks.clone();
        match kind {
            "missing" => {
                candidate[1]["bindings"]
                    .as_object_mut()
                    .unwrap()
                    .remove("previous");
            }
            "wrong-producer" => candidate[2]["bindings"]["previous"]["task_path"] = json!("seed"),
            _ => candidate[0]["bindings"] = tasks[2]["bindings"].clone(),
        }
        let before = candidate.clone();
        assert_eq!(
            verify(
                &raw,
                &candidate,
                &assignments,
                &plan,
                None,
                limits,
                &mut |_| Ok(())
            ),
            Err(Error(error)),
            "{kind}"
        );
        assert_eq!(candidate, before);
    }
}

#[test]
fn full_instantiation_proof_is_exactly_bounded_and_every_callback_can_cancel() {
    let (raw, tasks, assignments, plan, limits) = fixture();
    let groups = PredecessorGroups::parse(&raw, &tasks, limits, &mut |_| Ok(())).unwrap();
    let group = groups.groups().next().unwrap().1;
    let selected =
        TaskPartitionAssignments::parse(&assignments, &tasks, limits, &mut |_| Ok(())).unwrap();
    let run = |limits, charge: &mut _| {
        verify_instantiation(&plan, group, Some(&selected), None, limits, charge)
    };
    let mut work = 0usize;
    let mut callbacks = 0;
    run(limits, &mut |n| {
        work += n;
        callbacks += 1;
        Ok(())
    })
    .unwrap();
    for allowance in [0, work - 1, work] {
        let mut left = allowance;
        let result = verify_instantiation(&plan, group, Some(&selected), None, limits, &mut |n| {
            left = left.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        });
        if allowance < work {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        } else {
            result.unwrap();
            assert_eq!(left, 0);
        }
    }
    for failed in 0..callbacks {
        let mut call = 0;
        assert_eq!(
            verify_instantiation(&plan, group, Some(&selected), None, limits, &mut |_| {
                let fail = call == failed;
                call += 1;
                if fail { Err(Error("CANCELED")) } else { Ok(()) }
            }),
            Err(Error("CANCELED"))
        );
    }
    verify(&raw, &tasks, &assignments, &plan, None, limits, &mut |_| {
        Ok(())
    })
    .unwrap();
    for small in [Limits { bytes: 1, ..limits }, Limits { nodes: 1, ..limits }] {
        assert_eq!(
            verify_instantiation(&plan, group, Some(&selected), None, small, &mut |_| Ok(())),
            Err(Error("RESOURCE_LIMIT"))
        );
    }
    println!("portable_predecessor_instantiation_work={work} callbacks={callbacks}");
}
