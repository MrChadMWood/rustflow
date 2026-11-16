//! Author-focused pure frontier checks, not independent/native generation proof.
use flow_model::{
    Error, identity,
    keyed_expansions::GenerationPlan,
    profile::{self, OperationalProfile},
    workflow::{self, NonExecutionState},
};
use serde_json::{Value, json};

fn fixture() -> (OperationalProfile, Value) {
    let profile = profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let definition = serde_json::from_str(include_str!(
        "../../../tests/fixtures/generation-frontier-author/definition.json"
    ))
    .unwrap();
    (profile, definition)
}

fn receipt(succeeded: bool) -> Value {
    json!({"execution":if succeeded {"SUCCEEDED"} else {"FAILED"},
        "required_outputs":"COMPLETE","outputs":{"result":{"presence":"PRESENT"}}})
}

fn selected(definition: &Value) -> Vec<&str> {
    definition["payload"]["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|task| task["path"].as_str().unwrap())
        .collect()
}

fn reseal(definition: &mut Value, profile: &OperationalProfile) {
    definition["record_id"] =
        identity::content_id("definition", &definition["payload"], profile.limits)
            .unwrap()
            .into();
}

fn independent_first_sources(definition: &mut Value, profile: &OperationalProfile) {
    let mut source = definition["payload"]["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|task| task["path"] == "rows")
        .unwrap()
        .clone();
    source["path"] = "rows_x".into();
    definition["payload"]["tasks"]
        .as_array_mut()
        .unwrap()
        .push(source);
    for edge in definition["payload"]["edges"].as_array_mut().unwrap() {
        if edge["from_task"] == "rows" && edge["to_task"] == "x" {
            edge["from_task"] = "rows_x".into();
        }
    }
    for template in definition["payload"]["keyed_expansions"]["templates"]
        .as_array_mut()
        .unwrap()
    {
        if template["task_path"] == "x" {
            template["producer"]["task_path"] = "rows_x".into();
        }
    }
    reseal(definition, profile);
}

#[test]
fn later_waiting_cohort_does_not_stall_ready_first_cohort() {
    let (profile, definition) = fixture();
    let plan =
        GenerationPlan::new_with_meter(&definition, &profile, &selected(&definition), &mut |_| {
            Ok(())
        })
        .unwrap();
    let rows = receipt(true);
    let summary = workflow::frontier_summary_for_generation_plan_with_meter(
        &plan,
        [("rows", &rows)],
        &[],
        &mut |_| Ok(()),
    )
    .unwrap();
    assert_eq!(summary.ready(), ["a", "x"]);
    assert!(summary.blocked().is_empty());
}

#[test]
fn same_cohort_still_waits_for_every_source_without_stalling_source() {
    let (profile, mut definition) = fixture();
    independent_first_sources(&mut definition, &profile);
    let plan =
        GenerationPlan::new_with_meter(&definition, &profile, &selected(&definition), &mut |_| {
            Ok(())
        })
        .unwrap();
    let rows = receipt(true);
    let summary = workflow::frontier_summary_for_generation_plan_with_meter(
        &plan,
        [("rows", &rows)],
        &[],
        &mut |_| Ok(()),
    )
    .unwrap();
    assert_eq!(summary.ready(), ["rows_x"]);
    assert!(summary.blocked().is_empty());
    let ready = workflow::frontier_summary_for_generation_plan_with_meter(
        &plan,
        [("rows", &rows), ("rows_x", &rows)],
        &[],
        &mut |_| Ok(()),
    )
    .unwrap();
    assert_eq!(ready.ready(), ["a", "x"]);
}

#[test]
fn failed_first_source_blocks_cohort_and_later_descendants_without_receipts() {
    let (profile, mut definition) = fixture();
    independent_first_sources(&mut definition, &profile);
    let plan =
        GenerationPlan::new_with_meter(&definition, &profile, &selected(&definition), &mut |_| {
            Ok(())
        })
        .unwrap();
    let rows = receipt(true);
    let failed = receipt(false);
    let summary = workflow::frontier_summary_for_generation_plan_with_meter(
        &plan,
        [("rows", &rows), ("rows_x", &failed)],
        &[],
        &mut |_| Ok(()),
    )
    .unwrap();
    assert!(summary.ready().is_empty());
    assert_eq!(summary.blocked(), ["a", "b", "c", "d", "x"]);
    assert!(!summary.all_supplied_completions_succeeded());
    assert_eq!(failed["execution"], "FAILED");
}

#[test]
fn completed_first_family_releases_bridge_not_unready_later_template() {
    let (profile, definition) = fixture();
    let plan =
        GenerationPlan::new_with_meter(&definition, &profile, &selected(&definition), &mut |_| {
            Ok(())
        })
        .unwrap();
    let success = receipt(true);
    let summary = workflow::frontier_summary_for_generation_plan_with_meter(
        &plan,
        [("rows", &success), ("a", &success), ("x", &success)],
        &[],
        &mut |_| Ok(()),
    )
    .unwrap();
    assert_eq!(summary.ready(), ["b"]);
    let next = workflow::frontier_summary_for_generation_plan_with_meter(
        &plan,
        [
            ("rows", &success),
            ("a", &success),
            ("x", &success),
            ("b", &success),
        ],
        &[],
        &mut |_| Ok(()),
    )
    .unwrap();
    assert_eq!(next.ready(), ["c"]);
}

#[test]
fn raw_frontier_cannot_interpret_format2_as_a_legacy_complete_batch() {
    let (_, definition) = fixture();
    let completed = serde_json::Map::from_iter([("rows".into(), receipt(true))]);
    assert_eq!(
        workflow::frontier(&definition, &completed),
        Err(Error("GENERATION_PLAN_REQUIRED"))
    );
}

#[test]
fn classification_scope_conflicts_and_uncertainty_remain_barriers() {
    let (profile, definition) = fixture();
    let plan =
        GenerationPlan::new_with_meter(&definition, &profile, &selected(&definition), &mut |_| {
            Ok(())
        })
        .unwrap();
    let success = receipt(true);
    let error = workflow::frontier_summary_for_generation_plan_with_meter(
        &plan,
        [("rows", &success)],
        &[("rows", NonExecutionState::Canceled)],
        &mut |_| Ok(()),
    )
    .err();
    assert_eq!(error, Some(Error("WORKFLOW_SCOPE_MISMATCH")));
    let uncertain = workflow::frontier_summary_for_generation_plan_with_meter(
        &plan,
        [("rows", &success)],
        &[("a", NonExecutionState::Uncertain)],
        &mut |_| Ok(()),
    )
    .unwrap();
    assert!(uncertain.ready().is_empty());
    assert_eq!(uncertain.blocked(), ["a", "b", "c", "d", "x"]);
}

#[test]
fn inherited_work_is_exact_short_zero_and_errors_do_not_mutate_plan_inputs() {
    let (profile, definition) = fixture();
    let before = definition.clone();
    let plan =
        GenerationPlan::new_with_meter(&definition, &profile, &selected(&definition), &mut |_| {
            Ok(())
        })
        .unwrap();
    let success = receipt(true);
    let mut work = 0usize;
    workflow::frontier_summary_for_generation_plan_with_meter(
        &plan,
        [("rows", &success)],
        &[],
        &mut |units| {
            work += units;
            Ok(())
        },
    )
    .unwrap();
    assert!(work > 0);
    for allowance in [0, work - 1, work] {
        let mut remaining = allowance;
        let result = workflow::frontier_summary_for_generation_plan_with_meter(
            &plan,
            [("rows", &success)],
            &[],
            &mut |units| {
                remaining = remaining
                    .checked_sub(units)
                    .ok_or(Error("RESOURCE_LIMIT"))?;
                Ok(())
            },
        );
        assert_eq!(result.is_ok(), allowance == work);
        if allowance != work {
            assert_eq!(result.err(), Some(Error("RESOURCE_LIMIT")));
        }
    }
    assert_eq!(definition, before);
}
