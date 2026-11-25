//! Driver authority is rederived from immutable construction/operator records.
//! Only a process-bound execution lease can seal a credential-bearing report.
use super::*;
use flow_model::{
    credential_driver,
    worker::{self, Binding, Sender},
};

#[path = "credential_reports/raw_context.rs"]
mod raw_context;
#[cfg(test)]
#[path = "credential_reports/raw_context_tests.rs"]
mod raw_context_tests;

#[derive(Clone, Copy)]
enum CommandInput<'a> {
    Value(runtime_admissions::CommandView<'a>),
    Canonical(&'a runtime_admissions::RawCommandEncoding<'a>),
}

impl CommandInput<'_> {
    fn argument_matches(self, name: &str, expected: &Value) -> Result<bool, Error> {
        match self {
            Self::Value(command) => Ok(command.value()["arguments"][name] == *expected),
            Self::Canonical(command) => {
                let raw = command.argument_member(name)?;
                match raw {
                    Some(raw) => {
                        json::canonical_equals_value(raw, expected, command.source_limits())
                            .map_err(|_| Error("CORRUPT_STORE"))
                    }
                    None => Ok(expected.is_null()),
                }
            }
        }
    }
}

enum ContextInput<'a> {
    Value(&'a Value),
    Canonical(&'a raw_context::ContextRead<'a>),
}

impl ContextInput<'_> {
    fn matches(&self, name: &str, expected: &Value) -> Result<bool, Error> {
        match self {
            Self::Value(context) => Ok(context[name] == *expected),
            Self::Canonical(context) => context.matches(name, expected),
        }
    }

    fn matches_argument(
        &self,
        field: &str,
        command: CommandInput<'_>,
        name: &str,
    ) -> Result<bool, Error> {
        match (self, command) {
            (Self::Value(context), command) => command.argument_matches(name, &context[field]),
            (Self::Canonical(context), CommandInput::Value(command)) => {
                context.matches(field, &command.value()["arguments"][name])
            }
            (Self::Canonical(context), CommandInput::Canonical(command)) => {
                let raw = command.argument_member(name)?;
                Ok(match raw {
                    Some(raw) => context.field(field)? == raw,
                    None => context.field(field)? == b"null",
                })
            }
        }
    }

    fn matches_present(&self, name: &str, expected: &Value) -> Result<bool, Error> {
        match self {
            Self::Value(context) => Ok(context.get(name) == Some(expected)),
            // Closure validation already requires this field to be present,
            // including when its actual value is null.
            Self::Canonical(context) => context.matches(name, expected),
        }
    }
}

pub(super) fn for_task(
    task: &Value,
    construction: &Value,
    profile: &OperationalProfile,
) -> Result<Value, Error> {
    let resources = construction["command"]["arguments"]
        .get("driver_resources")
        .cloned()
        .unwrap_or_else(|| object!([]));
    let Some(request) = credential_driver::request_from_task(task, &resources, profile.limits)?
    else {
        return Ok(Value::Null);
    };
    let references = flow_model::binding::secret_references(task, profile.limits)?;
    credential_driver::select_authorization(&request, &references, &resources, profile.limits)
}

pub(super) fn derive(
    connection: &Connection,
    profile: &OperationalProfile,
    command: &Value,
    context: &Value,
) -> Result<Value, Error> {
    derive_with_command_view(
        connection,
        profile,
        runtime_admissions::CommandView::Raw(command),
        context,
    )
}

pub(super) fn derive_with_command_view(
    connection: &Connection,
    profile: &OperationalProfile,
    command_view: runtime_admissions::CommandView<'_>,
    context: &Value,
) -> Result<Value, Error> {
    let command = command_view.value();
    task_context::validate_context_fields(context)?;
    let construction = constructions::read(
        connection,
        profile,
        command["arguments"]["construction_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )?
    .ok_or(Error("CONSTRUCTION_NOT_FOUND"))?;
    derive_with_construction(connection, profile, command_view, context, &construction)
}

/// Immediate immutable dependency sharing inside a native reload. This is the
/// actual construction reader's whole owner, not caller context/ID testimony.
/// Task, reporting, callable, outputs and credential bindings remain compared.
pub(super) fn derive_with_construction(
    connection: &Connection,
    profile: &OperationalProfile,
    command_view: runtime_admissions::CommandView<'_>,
    context: &Value,
    construction: &read_operation::ReadValue,
) -> Result<Value, Error> {
    task_context::validate_context_fields(context)?;
    derive_checked_context(
        connection,
        profile,
        CommandInput::Value(command_view),
        ContextInput::Value(context),
        construction,
    )
}

/// Candidate context stays canonical/raw; native task selection still uses the
/// same independent construction Definition and shared resolver proof path.
pub(super) fn derive_with_raw_construction(
    connection: &Connection,
    profile: &OperationalProfile,
    command: &runtime_admissions::RawCommandEncoding<'_>,
    construction: &read_operation::ReadValue,
) -> Result<Value, Error> {
    let context = raw_context::ContextRead::read(command.context_raw()?, command.source_limits())?;
    derive_checked_context(
        connection,
        profile,
        CommandInput::Canonical(command),
        ContextInput::Canonical(&context),
        construction,
    )
}

fn derive_checked_context(
    connection: &Connection,
    profile: &OperationalProfile,
    command: CommandInput<'_>,
    context: ContextInput<'_>,
    construction: &read_operation::ReadValue,
) -> Result<Value, Error> {
    if !command.argument_matches(
        "construction_request_digest",
        &construction["request_digest"],
    )? || !{
        let matches = context.matches("definition_id", &construction["definition"]["record_id"])?;
        #[cfg(test)]
        {
            let id = match command {
                CommandInput::Value(command) => {
                    command.value()["command_id"].as_str().map(str::to_owned)
                }
                CommandInput::Canonical(command) => command
                    .command_member("command_id")
                    .ok()
                    .flatten()
                    .and_then(|raw| serde_json::from_slice::<String>(raw).ok()),
            };
            read_operation::completed_owner_witness::definition(connection, id.as_deref(), matches);
        }
        matches
    } || !context.matches_argument("construction_id", command, "construction_id")?
        || !context.matches_argument("task_path", command, "task_path")?
        || !context.matches(
            "result_reporting",
            &Value::String(
                flow_model::result_reporting::ResultReporting::parse(
                    construction["command"]["arguments"].get("result_reporting"),
                )?
                .name()
                .to_owned(),
            ),
        )?
    {
        return Err(Error("CREDENTIAL_DRIVER_BINDING_MISMATCH"));
    }
    match command {
        CommandInput::Value(command) => {
            let resolved = expansion_children::task_view_for_command_view(
                connection,
                profile,
                command,
                &construction["definition"],
            )?;
            derive_from_task(profile, &context, construction, resolved.as_ref())
        }
        CommandInput::Canonical(command) => expansion_children::with_task_for_raw_command(
            connection,
            profile,
            command,
            &construction["definition"],
            |task| derive_from_task(profile, &context, construction, task),
        ),
    }
}

fn derive_from_task(
    profile: &OperationalProfile,
    context: &ContextInput<'_>,
    construction: &read_operation::ReadValue,
    task: &Value,
) -> Result<Value, Error> {
    if !context.matches("callable", &flow_model::task_context::callable(task)?)?
        || !{
            let matches = context.matches("declared_outputs", &task["outputs"])?;
            #[cfg(test)]
            read_operation::completed_owner_witness::outputs(matches);
            matches
        }
        || !context.matches(
            "secret_bindings",
            &flow_model::binding::secret_references(task, profile.limits)?,
        )?
    {
        return Err(Error("CREDENTIAL_DRIVER_BINDING_MISMATCH"));
    }
    let expected = for_task(task, construction, profile)?;
    if !expected.is_null()
        && !context.matches(
            "input_bindings",
            &flow_model::task_context::reviewed_bindings(
                task,
                &serde_json::Map::new(),
                &object!({"tag":"map","entries":{}}),
                profile.limits,
            )?,
        )?
    {
        return Err(Error("CREDENTIAL_DRIVER_BINDING_MISMATCH"));
    }
    if !context.matches_present("driver_authorization", &expected)? {
        return Err(Error("CREDENTIAL_DRIVER_BINDING_MISMATCH"));
    }
    Ok(expected)
}

pub struct DriverExecutionLease {
    pub(super) admission: read_operation::ReadValue,
    pub(super) binding: Binding,
    pub(super) limits: flow_model::Limits,
    pub(super) inline_limit: usize,
}

/// Trusted-controller attestation, not proof against hostile native callers.
/// ```compile_fail
/// use flow_store::ControllerAttestedDriverReport;
/// let _ = ControllerAttestedDriverReport {
///     admission: serde_json::json!({}), proposal: serde_json::json!({})
/// };
/// ```
pub struct ControllerAttestedDriverReport {
    pub(super) admission: read_operation::ReadValue,
    pub(super) proposal: Value,
}

impl DriverExecutionLease {
    /// Trusted-controller testimony screens this exact proposal once, before
    /// hashing. Physical delivery and secret ownership remain in runtime.
    pub fn attest_report<F>(
        self,
        proposal: &Value,
        attest_private_screening: F,
    ) -> Result<ControllerAttestedDriverReport, Error>
    where
        F: FnOnce(&Value) -> Result<(), Error>,
    {
        identity::canonical(proposal, self.limits)?;
        credential_driver::validate_completion(
            proposal,
            &self.admission["context"]["driver_authorization"],
            &self.admission["context"]["declared_outputs"],
            self.limits,
            self.inline_limit,
        )?;
        attest_private_screening(proposal)?;
        // All sensitive-data policy checks precede envelope or Result hashing.
        worker::validate(
            proposal.clone(),
            &self.binding,
            Sender::Worker,
            1,
            self.limits,
        )?;
        Ok(ControllerAttestedDriverReport {
            admission: self.admission,
            proposal: proposal.clone(),
        })
    }
}
