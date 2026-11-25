//! Validated completion projection for pure frontier decisions, not commit proof.
use crate::Error;
use crate::json::FieldRead;
use serde_json::Value;

#[derive(Clone, Copy, PartialEq)]
enum Execution {
    Succeeded,
    Failed,
    Reused,
}
#[derive(Clone, Copy, PartialEq)]
enum Required {
    Complete,
    Missing,
    NotRun,
}
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Presence {
    Present,
    Absent,
}
impl Presence {
    pub(crate) fn parse(slot: &Value) -> Result<Self, Error> {
        match slot["presence"].as_str() {
            Some("PRESENT") => Ok(Self::Present),
            Some("ABSENT") => Ok(Self::Absent),
            _ => Err(Error("INVALID_RECORD")),
        }
    }
    pub(crate) fn is_present(self) -> bool {
        self == Self::Present
    }
}

#[derive(Clone, Copy)]
pub(super) enum Dependency<'a> {
    Data(&'a str),
    Control,
}
impl<'a> Dependency<'a> {
    pub(super) fn parse(edge: &'a Value) -> Result<Self, Error> {
        match edge["kind"].as_str() {
            Some("DATA") => edge["output_name"]
                .as_str()
                .filter(|name| !name.is_empty())
                .map(Self::Data)
                .ok_or(Error("INVALID_RECORD")),
            Some("CONTROL") if edge.get("output_name") == Some(&Value::Null) => Ok(Self::Control),
            _ => Err(Error("INVALID_RECORD")),
        }
    }
}

pub(super) struct Completion<'a> {
    execution: Execution,
    required: Required,
    outputs: FieldRead<'a>,
}
impl<'a> Completion<'a> {
    pub(super) fn parse(
        value: FieldRead<'a>,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        let execution_text = value
            .member("execution")?
            .ok_or(Error("INVALID_RECORD"))?
            .text(Error("INVALID_RECORD"))?;
        let execution = match Some(execution_text.as_ref()) {
            Some("SUCCEEDED") => Execution::Succeeded,
            Some("FAILED") => Execution::Failed,
            Some("REUSED") => Execution::Reused,
            _ => return Err(Error("INVALID_RECORD")),
        };
        let required_text = value
            .member("required_outputs")?
            .ok_or(Error("INVALID_RECORD"))?
            .text(Error("INVALID_RECORD"))?;
        let required = match Some(required_text.as_ref()) {
            Some("COMPLETE") => Required::Complete,
            Some("MISSING") => Required::Missing,
            Some("NOT_RUN") => Required::NotRun,
            _ => return Err(Error("INVALID_RECORD")),
        };
        let outputs = value.member("outputs")?.ok_or(Error("INVALID_RECORD"))?;
        if outputs.object_len()?.is_none() {
            return Err(Error("INVALID_RECORD"));
        }
        outputs.visit_object(&mut |name, output| {
            crate::frontier_observer::count!("output_slots");
            charge(name.len().checked_add(16).ok_or(Error("RESOURCE_LIMIT"))?)?;
            if name.is_empty() {
                return Err(Error("INVALID_RECORD"));
            }
            let presence = output
                .member("presence")?
                .ok_or(Error("INVALID_RECORD"))?
                .text(Error("INVALID_RECORD"))?;
            if !matches!(presence.as_ref(), "PRESENT" | "ABSENT") {
                return Err(Error("INVALID_RECORD"));
            }
            Ok(())
        })?;
        Ok(Self {
            execution,
            required,
            outputs,
        })
    }
    pub(super) fn succeeded(&self) -> bool {
        matches!(self.execution, Execution::Succeeded | Execution::Reused)
            && self.required == Required::Complete
    }

    /// A logical projection, not authentication of a worker assertion. The
    /// store must supply admitted, quiescent terminal receipts. Incomplete
    /// successful production is a prerequisite barrier, never S or invented F.
    pub(super) fn control_state(&self) -> crate::control::ParentState {
        if self.succeeded() {
            crate::control::ParentState::Succeeded
        } else if self.execution == Execution::Failed {
            crate::control::ParentState::Failed
        } else {
            crate::control::ParentState::Blocked
        }
    }

    pub(super) fn permits(&self, dependency: Dependency<'_>) -> Result<bool, Error> {
        // Reuse provenance is verified by the store, not by this projection.
        // It remains a distinct terminal resolution while satisfying verified
        // dependency goals in the same way as a succeeded physical execution.
        if !self.succeeded() {
            return Ok(false);
        }
        match dependency {
            Dependency::Control => Ok(true),
            Dependency::Data(name) => Ok(self
                .outputs
                .member(name)?
                .ok_or(Error("INVALID_RECORD"))?
                .member("presence")?
                .ok_or(Error("INVALID_RECORD"))?
                .text(Error("INVALID_RECORD"))?
                == "PRESENT"),
        }
    }
}
