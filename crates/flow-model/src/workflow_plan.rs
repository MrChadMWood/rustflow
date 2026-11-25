//! Borrowed planning meanings derived only after workflow Definition admission.
use crate::{Error, identity, plan};
use serde_json::{Value, json};

#[derive(Clone, Copy)]
pub(super) struct OutputUnit<'a> {
    pub(super) task_path: &'a str,
    pub(super) output_name: Option<&'a str>,
    pub(super) partition_key: Option<&'a str>,
}
impl OutputUnit<'_> {
    pub(super) fn copy_work(&self) -> Result<usize, Error> {
        [Some(self.task_path), self.output_name, self.partition_key]
            .into_iter()
            .flatten()
            .try_fold(128usize, |sum, text| {
                text.len()
                    .checked_mul(4)
                    .and_then(|n| sum.checked_add(n))
                    .ok_or(Error("RESOURCE_LIMIT"))
            })
    }
    pub(super) fn wire(&self) -> Value {
        json!({"task_path":self.task_path,"output_name":self.output_name,
            "mapped_key":null,"partition_key":self.partition_key})
    }
}

#[derive(Clone, Copy)]
pub(super) enum SelectionReason {
    Workflow,
    Target,
    Footprint,
    Ancestor,
}
impl SelectionReason {
    fn wire(self) -> &'static str {
        match self {
            Self::Workflow => "EXPLICIT_WORKFLOW",
            Self::Target => "EXPLICIT_WORKFLOW_TARGET",
            Self::Footprint => "WHOLE_TASK_OUTPUT_FOOTPRINT",
            Self::Ancestor => "REQUIRED_WORKFLOW_ANCESTOR",
        }
    }
}

/// One admitted native planning unit. No provenance or execution authority.
/// Fields are borrowed from the validated graph and operation-local dependency set.
pub struct PlanUnit<'a> {
    pub(super) unit: OutputUnit<'a>,
    pub(super) dependencies: &'a [OutputUnit<'a>],
    pub(super) reason: SelectionReason,
    pub(super) port_goal: bool,
}
impl PlanUnit<'_> {
    pub fn task_path(&self) -> &str {
        self.unit.task_path
    }
    pub fn output_name(&self) -> Option<&str> {
        self.unit.output_name
    }

    pub(super) fn wire(&self, resolution: UnitResolution<'_>) -> Result<Value, Error> {
        crate::frontier_observer::count!("plan_emitted_dependencies", self.dependencies.len());
        let mut arguments = serde_json::Map::new();
        if self.port_goal {
            arguments.insert(
                "target_requirement".into(),
                json!({"tag":"text","value":"EXPLICIT_PORT_PRESENT"}),
            );
        }
        let (action, reason, expected) = if let Some(reuse) = resolution.reuse {
            if self.unit.output_name.is_none() {
                return Err(Error("INVALID_TASK_ONLY_PLAN_UNIT"));
            }
            arguments.insert(
                "selection_reason".into(),
                json!({"tag":"text","value":self.reason.wire()}),
            );
            arguments.insert(
                "origin_workflow_id".into(),
                json!({"tag":"text","value":reuse.workflow}),
            );
            arguments.insert(
                "origin_command_id".into(),
                json!({"tag":"text","value":reuse.command}),
            );
            ("REUSE", "EXACT_PURE_JSON_GROUP_REUSE", Some(reuse.result))
        } else {
            ("EXECUTE", self.reason.wire(), None)
        };
        Ok(
            json!({"unit":self.unit.wire(),"action":action,"reason_code":reason,
            "reason_arguments":{"tag":"map","entries":arguments},
            "eligibility":if self.dependencies.is_empty(){"READY"}else{"PENDING"},
            "expected_result_id":expected,
            "dependency_units":self.dependencies.iter().map(OutputUnit::wire).collect::<Vec<_>>()}),
        )
    }
}

struct ReuseReferences<'a> {
    workflow: &'a str,
    command: &'a str,
    result: &'a str,
}

/// Logical resolution only. Identifier syntax is admitted here; historical truth,
/// current ownership, exact scope and permission remain the native store's proof.
pub struct UnitResolution<'a> {
    reuse: Option<ReuseReferences<'a>>,
}
impl<'a> UnitResolution<'a> {
    pub fn execute() -> Self {
        Self { reuse: None }
    }
    pub fn reuse(workflow: &'a str, command: &'a str, result: &'a str) -> Result<Self, Error> {
        if !identity::is_event_id("command", workflow)
            || !identity::is_event_id("command", command)
            || !plan::content_reference("result", result)
        {
            return Err(Error("INVALID_PLAN_REFERENCE"));
        }
        Ok(Self {
            reuse: Some(ReuseReferences {
                workflow,
                command,
                result,
            }),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_unit_keeps_null_coordinates_control_dependencies_and_port_goal_reasons() {
        let parent = OutputUnit {
            task_path: "control",
            output_name: None,
            partition_key: None,
        };
        let dependencies = [parent];
        let unit = PlanUnit {
            unit: OutputUnit {
                task_path: "group/child",
                output_name: Some("named"),
                partition_key: Some("coordinate"),
            },
            dependencies: &dependencies,
            reason: SelectionReason::Target,
            port_goal: true,
        };
        let value = unit.wire(UnitResolution::execute()).unwrap();
        assert_eq!(
            value,
            json!({"unit":{"task_path":"group/child","output_name":"named","mapped_key":null,"partition_key":"coordinate"},
            "action":"EXECUTE","reason_code":"EXPLICIT_WORKFLOW_TARGET",
            "reason_arguments":{"tag":"map","entries":{"target_requirement":{"tag":"text","value":"EXPLICIT_PORT_PRESENT"}}},
            "eligibility":"PENDING","expected_result_id":null,
            "dependency_units":[{"task_path":"control","output_name":null,"mapped_key":null,"partition_key":null}]})
        );
        assert_eq!(parent.copy_work().unwrap(), 128 + "control".len() * 4);
    }

    #[test]
    fn reuse_resolution_admits_syntax_not_task_only_success_or_provenance() {
        let workflow = format!("command:r128:{}", "1".repeat(32));
        let command = format!("command:r128:{}", "2".repeat(32));
        let result = format!("result:sha256:{}", "a".repeat(64));
        for (w, c, r) in [
            ("", command.as_str(), result.as_str()),
            (workflow.as_str(), "run:r128:bad", result.as_str()),
            (workflow.as_str(), command.as_str(), "not-a-result"),
        ] {
            assert_eq!(
                UnitResolution::reuse(w, c, r).err().map(|e| e.0),
                Some("INVALID_PLAN_REFERENCE")
            );
        }
        let mut unit = PlanUnit {
            unit: OutputUnit {
                task_path: "leaf",
                output_name: None,
                partition_key: None,
            },
            dependencies: &[],
            reason: SelectionReason::Ancestor,
            port_goal: false,
        };
        assert_eq!(
            unit.wire(UnitResolution::reuse(&workflow, &command, &result).unwrap()),
            Err(Error("INVALID_TASK_ONLY_PLAN_UNIT"))
        );
        unit.unit.output_name = Some("result");
        let value = unit
            .wire(UnitResolution::reuse(&workflow, &command, &result).unwrap())
            .unwrap();
        assert_eq!(value["reason_code"], "EXACT_PURE_JSON_GROUP_REUSE");
        assert_eq!(
            value["reason_arguments"]["entries"]["selection_reason"]["value"],
            "REQUIRED_WORKFLOW_ANCESTOR"
        );
        assert_eq!(value["expected_result_id"], result);
    }
}
