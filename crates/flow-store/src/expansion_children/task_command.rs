//! Borrowed command representation, never native task or allocation authority.
use super::*;
use std::borrow::Cow;

#[derive(Clone, Copy)]
pub(super) enum TaskCommand<'a> {
    Legacy(runtime_admissions::CommandView<'a>),
    Canonical(&'a runtime_admissions::RawCommandEncoding<'a>),
}

impl<'a> TaskCommand<'a> {
    pub(super) fn member(self, name: &str) -> Result<Option<json_read::JsonRead<'a>>, Error> {
        match self {
            Self::Legacy(command) => Ok(command.value().get(name).map(json_read::JsonRead::Value)),
            Self::Canonical(command) => {
                Ok(command
                    .command_member(name)?
                    .map(|raw| json_read::JsonRead::Canonical {
                        raw,
                        limits: command.source_limits(),
                    }))
            }
        }
    }

    pub(super) fn argument(self, name: &str) -> Result<Option<json_read::JsonRead<'a>>, Error> {
        match self {
            Self::Legacy(command) => Ok(command.value()["arguments"]
                .get(name)
                .map(json_read::JsonRead::Value)),
            Self::Canonical(command) => {
                Ok(command
                    .argument_member(name)?
                    .map(|raw| json_read::JsonRead::Canonical {
                        raw,
                        limits: command.source_limits(),
                    }))
            }
        }
    }

    pub(super) fn id(self) -> Result<Cow<'a, str>, Error> {
        match self {
            Self::Legacy(command) => command.value()["command_id"]
                .as_str()
                .map(Cow::Borrowed)
                .ok_or(Error("INVALID_COMMAND_INTENT")),
            Self::Canonical(command) => scalar_text(
                command_field(command, "command_id")?,
                Error("INVALID_COMMAND_INTENT"),
            ),
        }
    }

    pub(super) fn path(self) -> Result<Cow<'a, str>, Error> {
        match self {
            Self::Legacy(command) => command.value()["arguments"]["task_path"]
                .as_str()
                .map(Cow::Borrowed)
                .ok_or(Error("INVALID_TASK_PATH")),
            Self::Canonical(command) => scalar_text(
                argument_field(command, "task_path")?,
                Error("INVALID_TASK_PATH"),
            ),
        }
    }

    pub(super) fn workflow_matches(self, expected: &Value) -> Result<bool, Error> {
        self.argument_matches("workflow_id", expected)
    }

    // The contextual fast path historically compares Values before typed path
    // selection. Keep that error point, including missing-as-null indexing.
    pub(super) fn path_matches(self, expected: &Value) -> Result<bool, Error> {
        self.argument_matches("task_path", expected)
    }

    pub(super) fn argument_matches(self, name: &str, expected: &Value) -> Result<bool, Error> {
        match self {
            Self::Legacy(command) => Ok(command.value()["arguments"][name] == *expected),
            Self::Canonical(command) => match argument_field(command, name)? {
                Some(raw) => json::canonical_equals_value(raw, expected, command.source_limits()),
                // Preserve immutable Value indexing semantics only for this
                // comparison; absence is not represented by synthetic raw null.
                None => Ok(expected.is_null()),
            },
        }
    }

    pub(super) fn has_encoding(self) -> bool {
        !matches!(self, Self::Legacy(runtime_admissions::CommandView::Raw(_)))
    }

    pub(super) fn digest_for_limits(self, limits: flow_model::Limits) -> Option<&'a str> {
        match self {
            Self::Legacy(runtime_admissions::CommandView::Raw(_)) => None,
            #[cfg(test)]
            Self::Legacy(runtime_admissions::CommandView::Encoded(command)) => {
                command.digest_for_limits(limits)
            }
            Self::Canonical(command) => command.digest_for_limits(limits),
        }
    }

    pub(super) fn canonical_bytes(self, p: &OperationalProfile) -> Result<Cow<'a, [u8]>, Error> {
        match self {
            Self::Legacy(command) => canonical(command.value(), p).map(Cow::Owned),
            Self::Canonical(command) => {
                let raw = command.command_raw()?;
                // A foreign limit tuple cannot reuse the digest. Validate the
                // complete canonical command at current limits, as the legacy
                // fallback encoder does, before the unchanged byte/hash debit.
                json::validate_canonical(raw, p.limits)?;
                Ok(Cow::Borrowed(raw))
            }
        }
    }
}

fn scalar_text<'a>(raw: Option<&[u8]>, error: Error) -> Result<Cow<'a, str>, Error> {
    // Decode only the selected scalar, never a command/arguments Value tree.
    serde_json::from_slice::<String>(raw.ok_or(error)?)
        .map(Cow::Owned)
        .map_err(|_| error)
}

fn command_field<'a>(
    command: &runtime_admissions::RawCommandEncoding<'a>,
    name: &str,
) -> Result<Option<&'a [u8]>, Error> {
    command.command_member(name)
}

fn argument_field<'a>(
    command: &runtime_admissions::RawCommandEncoding<'a>,
    name: &str,
) -> Result<Option<&'a [u8]>, Error> {
    command.argument_member(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn legacy(command: &Value) -> TaskCommand<'_> {
        TaskCommand::Legacy(runtime_admissions::CommandView::Raw(command))
    }

    #[test]
    fn legacy_selectors_keep_scalar_errors_and_borrow_strings() {
        let command = object!({"command_id":"command/λ", "arguments":{"task_path":"path/λ"}});
        assert!(matches!(
            legacy(&command).id(),
            Ok(Cow::Borrowed("command/λ"))
        ));
        assert!(matches!(
            legacy(&command).path(),
            Ok(Cow::Borrowed("path/λ"))
        ));
        for command in [
            object!({}),
            object!({"command_id":null}),
            object!({"command_id":7}),
        ] {
            assert_eq!(legacy(&command).id(), Err(Error("INVALID_COMMAND_INTENT")));
        }
        for arguments in [
            object!({}),
            object!(null),
            object!({"task_path":null}),
            object!({"task_path":7}),
        ] {
            let command = object!({"command_id":"command", "arguments":arguments});
            assert_eq!(legacy(&command).path(), Err(Error("INVALID_TASK_PATH")));
        }
    }

    #[test]
    fn contextual_comparison_does_not_introduce_a_typed_path_gate() {
        for arguments in [object!({}), object!(null), object!({"task_path":null})] {
            let command = object!({"arguments":arguments});
            assert_eq!(legacy(&command).path_matches(&Value::Null), Ok(true));
            assert_eq!(legacy(&command).path_matches(&object!("path")), Ok(false));
            assert_eq!(legacy(&command).path(), Err(Error("INVALID_TASK_PATH")));
        }
        let command = object!({"arguments":{"task_path":[1,2]}});
        assert_eq!(legacy(&command).path_matches(&object!([1, 2])), Ok(true));
        assert_eq!(legacy(&command).path(), Err(Error("INVALID_TASK_PATH")));
    }

    #[test]
    fn legacy_workflow_comparison_never_encodes_expected_values() {
        let float: Value = serde_json::from_str("1.5").unwrap();
        let command = object!({"arguments":{"workflow_id":float}});
        assert_eq!(legacy(&command).workflow_matches(&float), Ok(true));
        assert_eq!(legacy(&command).workflow_matches(&Value::Null), Ok(false));
        for command in [
            object!({}),
            object!({"arguments":null}),
            object!({"arguments":{"workflow_id":null}}),
        ] {
            assert_eq!(legacy(&command).workflow_matches(&Value::Null), Ok(true));
            assert_eq!(legacy(&command).workflow_matches(&float), Ok(false));
        }
    }
}
