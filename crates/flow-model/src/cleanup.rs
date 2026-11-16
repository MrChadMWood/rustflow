//! Finite lifecycle declarations and producer observations. These portable
//! values do not establish native ownership, eligibility or permission.
use crate::{Error, Limits, identity, profile::OperationalProfile, task_context, value, workflow};
use serde_json::{Value, json};

pub const OWNERSHIP_CONTRACT: &str = "CREATOR_RUN_ATTEMPT:1";

pub(crate) const RESOURCE_SCOPE_FIELDS: [&str; 9] = [
    "version",
    "setup_task",
    "handle_output",
    "protected_tasks",
    "cleanup_task",
    "handle_input",
    "release_output",
    "cleanup_command_id",
    "ownership_contract",
];

/// One explicit resource scope for the first lifecycle successor. The cleanup
/// slot is stable across invocations, not a fresh attempt on every Store open.
pub struct ResourceScopeDeclaration<'a> {
    value: &'a Value,
}

impl<'a> ResourceScopeDeclaration<'a> {
    pub fn parse(value: &'a Value, limits: Limits) -> Result<Self, Error> {
        identity::canonical(value, limits)?;
        value::exact_fields(
            value.as_object().ok_or(Error("INVALID_RESOURCE_SCOPE"))?,
            &RESOURCE_SCOPE_FIELDS,
        )
        .map_err(|_| Error("INVALID_RESOURCE_SCOPE"))?;
        if value["version"] != 1 || value["ownership_contract"] != OWNERSHIP_CONTRACT {
            return Err(Error("UNSUPPORTED_RESOURCE_SCOPE"));
        }
        for field in [
            "setup_task",
            "handle_output",
            "cleanup_task",
            "handle_input",
            "release_output",
        ] {
            if value[field].as_str().is_none_or(str::is_empty) {
                return Err(Error("INVALID_RESOURCE_SCOPE"));
            }
        }
        if !value["cleanup_command_id"]
            .as_str()
            .is_some_and(|id| identity::is_event_id("command", id))
        {
            return Err(Error("INVALID_RESOURCE_SCOPE"));
        }
        let protected = value["protected_tasks"]
            .as_array()
            .ok_or(Error("INVALID_RESOURCE_SCOPE"))?;
        if protected.is_empty() {
            return Err(Error("INVALID_RESOURCE_SCOPE"));
        }
        let mut previous = None;
        for path in protected {
            let path = path
                .as_str()
                .filter(|path| !path.is_empty())
                .ok_or(Error("INVALID_RESOURCE_SCOPE"))?;
            if previous.is_some_and(|previous| previous >= path)
                || path == value["setup_task"]
                || path == value["cleanup_task"]
            {
                return Err(Error("INVALID_RESOURCE_SCOPE"));
            }
            previous = Some(path);
        }
        if value["setup_task"] == value["cleanup_task"] {
            return Err(Error("INVALID_RESOURCE_SCOPE"));
        }
        Ok(Self { value })
    }

    pub fn declaration(&self) -> &Value {
        self.value
    }
    pub fn setup_task(&self) -> &str {
        self.value["setup_task"]
            .as_str()
            .expect("validated resource scope")
    }
    pub fn cleanup_task(&self) -> &str {
        self.value["cleanup_task"]
            .as_str()
            .expect("validated resource scope")
    }
    pub fn cleanup_command_id(&self) -> &str {
        self.value["cleanup_command_id"]
            .as_str()
            .expect("validated resource scope")
    }
    pub fn handle_output(&self) -> &str {
        self.value["handle_output"]
            .as_str()
            .expect("validated resource scope")
    }
    pub fn handle_input(&self) -> &str {
        self.value["handle_input"]
            .as_str()
            .expect("validated resource scope")
    }
    pub fn release_output(&self) -> &str {
        self.value["release_output"]
            .as_str()
            .expect("validated resource scope")
    }

    /// Selection is the existing native ancestor closure. Scope membership must
    /// not silently add ordering edges or select the teardown as production.
    pub fn validate_invocation(
        &self,
        command: &Value,
        definition: &Value,
        p: &OperationalProfile,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<(), Error> {
        if command["arguments"].get("reuse_eligible").is_some()
            || command["arguments"].get("partition").is_some()
            || command["arguments"].get("task_partitions").is_some()
        {
            return Err(Error("UNSUPPORTED_RESOURCE_SCOPE"));
        }
        let setup = task_context::select_task(definition, self.setup_task(), p.limits)?;
        // select_task authenticated the complete Definition and its identity.
        // Selecting the other role must not revalidate that same whole graph.
        let cleanup = definition["payload"]["tasks"]
            .as_array()
            .ok_or(Error("INVALID_RESOURCE_SCOPE"))?
            .iter()
            .find(|task| task["path"] == self.cleanup_task())
            .ok_or(Error("TASK_NOT_FOUND"))?;
        let selected = workflow::selected_paths_with_meter(command, definition, p, charge)?;
        let protected = self.value["protected_tasks"]
            .as_array()
            .ok_or(Error("INVALID_RESOURCE_SCOPE"))?;
        if !selected.contains(self.setup_task())
            || selected.contains(self.cleanup_task())
            || selected.len()
                != protected
                    .len()
                    .checked_add(1)
                    .ok_or(Error("RESOURCE_LIMIT"))?
        {
            return Err(Error("RESOURCE_SCOPE_SELECTION_MISMATCH"));
        }
        for path in protected {
            let path = path.as_str().ok_or(Error("INVALID_RESOURCE_SCOPE"))?;
            charge(path.len() + 1)?;
            if !selected.contains(path) {
                return Err(Error("RESOURCE_SCOPE_SELECTION_MISMATCH"));
            }
            let request = json!({"arguments":{"targets":[{"task_path":path,"output_name":null}]}});
            let ancestors = workflow::selected_paths_with_meter(&request, definition, p, charge)?;
            if !ancestors.contains(self.setup_task()) {
                return Err(Error("RESOURCE_SCOPE_SETUP_NOT_ORDERED"));
            }
        }
        for (task, name) in [
            (setup, self.handle_output()),
            (cleanup, self.release_output()),
        ] {
            let output = task["outputs"]
                .as_array()
                .ok_or(Error("INVALID_RESOURCE_SCOPE"))?
                .iter()
                .find(|output| output["name"] == name)
                .ok_or(Error("RESOURCE_SCOPE_OUTPUT_MISMATCH"))?;
            if output["optional"] != false
                || output["codec"] != "json"
                || output["codec_version"] != "1"
                || !output["schema_id"].is_null()
            {
                return Err(Error("UNSUPPORTED_RESOURCE_SCOPE"));
            }
        }
        let bindings = cleanup["bindings"]
            .as_object()
            .ok_or(Error("INVALID_RESOURCE_SCOPE"))?;
        let handle = bindings
            .get(self.handle_input())
            .ok_or(Error("RESOURCE_SCOPE_INPUT_MISMATCH"))?;
        if handle["kind"] != "output"
            || handle["task_path"] != self.setup_task()
            || handle["output_name"] != self.handle_output()
            || handle.get("mapping_relation_id").is_some()
            || bindings
                .iter()
                .any(|(name, binding)| name != self.handle_input() && binding["kind"] == "output")
        {
            return Err(Error("RESOURCE_SCOPE_INPUT_MISMATCH"));
        }
        for edge in definition["payload"]["edges"]
            .as_array()
            .ok_or(Error("INVALID_RESOURCE_SCOPE"))?
        {
            charge(1)?;
            if edge["from_task"] == self.cleanup_task()
                || (edge["to_task"] == self.cleanup_task()
                    && (edge["kind"] != "DATA" || edge["from_task"] != self.setup_task()))
            {
                return Err(Error("UNSUPPORTED_RESOURCE_SCOPE"));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResourceObservationState {
    Acquired,
    Released,
}

/// Trusted producer testimony, not independent proof of filesystem/remote state.
/// Missing observation and produced null remain different from observed release.
pub struct ResourceObservation<'a> {
    entries: &'a serde_json::Map<String, Value>,
    state: ResourceObservationState,
}
impl<'a> ResourceObservation<'a> {
    pub fn parse(observation: &'a Value, limits: Limits) -> Result<Self, Error> {
        value::canonical_bytes(observation, limits)?;
        if observation["tag"] != "map" {
            return Err(Error("INVALID_RESOURCE_OBSERVATION"));
        }
        let entries = observation["entries"]
            .as_object()
            .ok_or(Error("INVALID_RESOURCE_OBSERVATION"))?;
        value::exact_fields(
            entries,
            &[
                "state",
                "resource_id",
                "creator_run_id",
                "creator_attempt_id",
                "creator_incarnation",
            ],
        )
        .map_err(|_| Error("INVALID_RESOURCE_OBSERVATION"))?;
        for (name, entry) in entries {
            if entry["tag"] != "text" || entry["value"].as_str().is_none_or(str::is_empty) {
                return Err(Error("INVALID_RESOURCE_OBSERVATION"));
            }
            let domain = match name.as_str() {
                "creator_run_id" => Some("run"),
                "creator_attempt_id" => Some("attempt"),
                "creator_incarnation" => Some("incarnation"),
                _ => None,
            };
            if domain.is_some_and(|domain| {
                !identity::is_event_id(domain, entry["value"].as_str().unwrap_or(""))
            }) {
                return Err(Error("INVALID_RESOURCE_OBSERVATION"));
            }
        }
        let state = match entries["state"]["value"].as_str() {
            Some("ACQUIRED") => ResourceObservationState::Acquired,
            Some("RELEASED") => ResourceObservationState::Released,
            _ => return Err(Error("INVALID_RESOURCE_OBSERVATION")),
        };
        Ok(Self { entries, state })
    }
    pub fn state(&self) -> ResourceObservationState {
        self.state
    }
    pub fn identity_fields(&self) -> impl Iterator<Item = (&str, &Value)> {
        self.entries
            .iter()
            .filter(|(name, _)| name.as_str() != "state")
            .map(|(name, value)| (name.as_str(), value))
    }
    pub fn matches_creator(&self, run: &str, attempt: &str, incarnation: &str) -> bool {
        self.entries["creator_run_id"]["value"] == run
            && self.entries["creator_attempt_id"]["value"] == attempt
            && self.entries["creator_incarnation"]["value"] == incarnation
    }
    pub fn same_resource(&self, other: &Self) -> bool {
        self.identity_fields()
            .all(|(name, value)| other.entries.get(name) == Some(value))
    }
}
