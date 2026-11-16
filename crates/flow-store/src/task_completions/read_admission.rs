//! Borrowed completion-consumer DATA. No authority, parsed-tree carrier or memo.
use super::*;
use crate::workspace::json_read::JsonRead;
use std::borrow::Cow;

pub(super) enum DirectAdmission {
    Raw(runtime_admissions::RawAdmissionData),
    Owned(read_operation::ReadValue),
}

impl DirectAdmission {
    pub(super) fn view(&self) -> JsonRead<'_> {
        match self {
            Self::Raw(raw) => raw.view(),
            Self::Owned(owned) => JsonRead::Value(owned),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct CompletionRead<'a> {
    pub(super) root: JsonRead<'a>,
    pub(super) committed_sequence: Option<JsonRead<'a>>,
    pub(super) command: Option<JsonRead<'a>>,
    pub(super) request_digest: Option<JsonRead<'a>>,
    pub(super) incarnation: Option<JsonRead<'a>>,
    pub(super) owner_generation: Option<JsonRead<'a>>,
    pub(super) launch_intent_id: Option<JsonRead<'a>>,
    pub(super) launch_request_digest: Option<JsonRead<'a>>,
    binding: Option<JsonRead<'a>>,
    resources: Option<JsonRead<'a>>,
    source_id: Option<JsonRead<'a>>,
    secret_bindings: Option<JsonRead<'a>>,
    driver_authorization: Option<JsonRead<'a>>,
    declared_outputs: Option<JsonRead<'a>>,
    callable: Option<JsonRead<'a>>,
    result_reporting: Option<JsonRead<'a>>,
}

impl<'a> CompletionRead<'a> {
    pub(super) fn new(root: JsonRead<'a>) -> Result<Self, Error> {
        let (
            _,
            [
                committed_sequence,
                command,
                request_digest,
                incarnation,
                owner_generation,
                launch_intent_id,
                launch_request_digest,
                binding,
                resources,
                context,
            ],
        ) = root.members([
            "committed_sequence",
            "command",
            "request_digest",
            "incarnation",
            "owner_generation",
            "launch_intent_id",
            "launch_request_digest",
            "binding",
            "resources",
            "context",
        ])?;
        let [
            source_id,
            secret_bindings,
            driver_authorization,
            declared_outputs,
            callable,
            result_reporting,
        ] = match context {
            Some(context) => {
                context
                    .members([
                        "source_id",
                        "secret_bindings",
                        "driver_authorization",
                        "declared_outputs",
                        "callable",
                        "result_reporting",
                    ])?
                    .1
            }
            None => [None; 6],
        };
        Ok(Self {
            root,
            committed_sequence,
            command,
            request_digest,
            incarnation,
            owner_generation,
            launch_intent_id,
            launch_request_digest,
            binding,
            resources,
            source_id,
            secret_bindings,
            driver_authorization,
            declared_outputs,
            callable,
            result_reporting,
        })
    }

    pub(super) fn has_secrets(self) -> Result<bool, Error> {
        Ok(match self.secret_bindings {
            Some(value) => value.object_len()?.is_some_and(|count| count != 0),
            None => false,
        })
    }

    pub(super) fn has_driver(self) -> bool {
        // The original uses immutable indexing: absence behaves as null HERE.
        self.driver_authorization
            .is_some_and(|value| !value.is_null())
    }

    pub(super) fn failure_source_id(self) -> Cow<'a, str> {
        self.source_id
            .and_then(|value| value.text(Error("CORRUPT_STORE")).ok())
            .unwrap_or(Cow::Borrowed(""))
    }

    pub(super) fn launch_id(self) -> Result<Cow<'a, str>, Error> {
        self.launch_intent_id
            .ok_or(Error("CORRUPT_STORE"))?
            .text(Error("CORRUPT_STORE"))
    }

    pub(super) fn binding_field(self, name: &str) -> Result<Option<JsonRead<'a>>, Error> {
        // Only the fixed three scalar identity selections above call this.
        match self.binding {
            Some(binding) => binding.member(name),
            None => Ok(None),
        }
    }

    pub(super) fn binding(self) -> Result<Binding, Error> {
        let fields = match self.binding {
            Some(binding) => {
                binding
                    .members([
                        "channel_id",
                        "incarnation",
                        "owner_generation",
                        "run_id",
                        "attempt_id",
                        "segment_id",
                        "task_path",
                    ])?
                    .1
            }
            None => [None; 7],
        };
        let text = |index: usize| -> Result<String, Error> {
            fields[index]
                .ok_or(Error("CORRUPT_STORE"))?
                .text(Error("CORRUPT_STORE"))
                .map(Cow::into_owned)
        };
        // Decode in ORIGINAL order. unsigned errors escape unchanged; no
        // Binding::validate here: worker::validate owns CURRENT validation.
        Ok(Binding {
            channel_id: text(0)?,
            incarnation: text(1)?,
            owner_generation: worker::unsigned(&text(2)?)?,
            run_id: text(3)?,
            attempt_id: text(4)?,
            segment_id: text(5)?,
            task_path: text(6)?,
        })
    }

    pub(super) fn external_resources(self) -> Result<Option<JsonRead<'a>>, Error> {
        match self.resources {
            Some(value) => value.member("external"),
            None => Ok(None),
        }
    }

    // Explicit known-field hydration only at callers requiring these Model
    // Value APIs. SOURCE screening is not a substitute for CURRENT validation.
    pub(super) fn export_driver_authorization(self) -> Result<Cow<'a, Value>, Error> {
        match self.driver_authorization {
            Some(JsonRead::Value(value)) => Ok(Cow::Borrowed(value)),
            Some(JsonRead::Canonical { raw, limits }) => json::parse(raw, limits).map(Cow::Owned),
            None => Err(Error("CORRUPT_STORE")), // has_driver() excludes this call
        }
    }

    pub(super) fn export_declared_outputs(self) -> Result<Option<Cow<'a, Value>>, Error> {
        match self.declared_outputs {
            Some(JsonRead::Value(value)) => Ok(Some(Cow::Borrowed(value))),
            Some(JsonRead::Canonical { raw, limits }) => {
                json::parse(raw, limits).map(|value| Some(Cow::Owned(value)))
            }
            None => Ok(None),
        }
    }

    pub(super) fn decorated(self) -> Result<bool, Error> {
        // Reuse the portable Model predicate; no independent string lexer or
        // copy of SDK classification policy. The full structural parse gate
        // remains at SOURCE limits, but no generic callable tree is needed.
        // No CURRENT encoding gate or native authority is introduced here.
        match self.callable {
            Some(JsonRead::Value(value)) => Ok(flow_model::task_context::uses_sdk(value)),
            Some(JsonRead::Canonical { raw, limits }) => {
                flow_model::task_context::uses_sdk_from_bytes(raw, limits)
            }
            None => Ok(false),
        }
    }

    pub(super) fn result_reporting(
        self,
    ) -> Result<flow_model::result_reporting::ResultReporting, Error> {
        // Preserve get semantics: absent defaults, present null is invalid.
        // Only the selected raw text tag is materialized at the old parser
        // call, with no new CURRENT gate; nontext gets the same Model error.
        let reporting = match self.result_reporting {
            Some(JsonRead::Value(value)) => Some(Cow::Borrowed(value)),
            Some(value @ JsonRead::Canonical { .. }) => Some(Cow::Owned(Value::String(
                value
                    .text(Error("UNSUPPORTED_RESULT_REPORTING"))?
                    .into_owned(),
            ))),
            None => None,
        };
        flow_model::result_reporting::ResultReporting::parse(reporting.as_deref())
    }

    fn outputs_managed(self) -> Result<bool, Error> {
        Ok(self.decorated()? || json_read::indexed_matches(self.declared_outputs, &object!([]))?)
    }

    pub(super) fn output_committed(self, outcome: &str) -> Result<bool, Error> {
        Ok(outcome == "SUCCEEDED" && self.outputs_managed()?)
    }

    pub(super) fn output_status(self, outcome: &str) -> Result<&'static str, Error> {
        Ok(if self.outputs_managed()? {
            if outcome == "SUCCEEDED" {
                "COMPLETE"
            } else {
                "MISSING"
            }
        } else {
            "NOT_RUN"
        })
    }

    pub(super) fn provider_observation(self, sequence: i64) -> Result<Value, Error> {
        let Some(authorization) = self.driver_authorization.filter(|value| !value.is_null()) else {
            // Before even selecting descriptor/callable/binding output fields.
            return Ok(Value::Null);
        };
        let (_, [descriptor, credential_use]) =
            authorization.members(["descriptor", "credential_use"])?;
        let [contract, implementation] = match descriptor {
            Some(value) => value.members(["contract", "implementation"])?.1,
            None => [None; 2],
        };
        let [capability, provider_id, operation, contract_id] = match contract {
            Some(value) => {
                value
                    .members(["capability", "provider_id", "operation", "contract_id"])?
                    .1
            }
            None => [None; 4],
        };
        let implementation_id = match implementation {
            Some(value) => value.member("implementation_id")?,
            None => None,
        };
        let resource_ref = match self.callable {
            Some(value) => value.member("resource_ref")?,
            None => None,
        };
        let [account_scope, resource_scope] = match credential_use {
            Some(value) => value.members(["account_scope", "resource_scope"])?.1,
            None => [None; 2],
        };
        let observation = json_read::indexed_matches(capability, &object!("EXTERNAL_OBSERVATION"))?;
        // The following are precisely the eight intentional owned observation
        // outputs the original copied, NOT a hydrated descriptor or context.
        let fields = [
            provider_id,
            operation,
            contract_id,
            implementation_id,
            resource_ref,
            account_scope,
            resource_scope,
            self.binding,
        ]
        .map(|selected| match selected {
            Some(JsonRead::Value(value)) => Ok(value.clone()),
            Some(JsonRead::Canonical { raw, limits }) => json::parse(raw, limits),
            None => Ok(Value::Null),
        });
        let [
            provider_id,
            operation,
            contract_id,
            implementation_id,
            resource_ref,
            account_scope,
            resource_scope,
            binding,
        ] = fields;
        Ok(super::provider_observation_fields(
            observation,
            [
                provider_id?,
                operation?,
                contract_id?,
                implementation_id?,
                resource_ref?,
                account_scope?,
                resource_scope?,
                binding?,
            ],
            sequence,
        ))
    }
}

#[cfg(test)]
#[path = "read_admission/tests.rs"]
mod tests;
