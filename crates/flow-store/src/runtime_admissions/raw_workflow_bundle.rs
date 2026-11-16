//! Workflow task-local bundle comparison, after independent native scope/SQL proof.
use super::*;
use json_read::{JsonRead, indexed_equals, indexed_matches, optional_equals};

pub(super) fn verify(
    profile: &OperationalProfile,
    command: &RawCommandEncoding<'_>,
    binding: &Binding,
    attempt: Option<JsonRead<'_>>,
    segment: Option<JsonRead<'_>>,
) -> Result<(), Error> {
    let limits = command.source_limits();
    let scope_raw = command
        .context_member("workflow_scope")?
        .ok_or(Error("CORRUPT_STORE"))?;
    let scope = JsonRead::Canonical {
        raw: scope_raw,
        limits,
    };
    // The original pure policy errors propagate directly here. Do not collapse
    // them to Corrupt or impose current limits before the owner's early branches.
    if !indexed_matches(
        scope.path(&["run", "record_id"])?,
        &Value::String(binding.run_id.clone()),
    )? || !runtime_admission::workflow_owner_matches_canonical(
        scope_raw,
        limits,
        binding.owner_generation,
        profile,
    )? || !indexed_equals(
        scope.path(&["run", "payload", "definition_id"])?,
        command
            .context_member("definition_id")?
            .map(|raw| JsonRead::Canonical { raw, limits }),
    )? || !indexed_equals(
        scope.path(&["run", "payload", "environment_id"])?,
        command
            .context_member("environment_id")?
            .map(|raw| JsonRead::Canonical { raw, limits }),
    )? {
        return Err(Error("CORRUPT_STORE"));
    }
    let [expected_attempt, expected_segment] =
        runtime_admission::task_records_from_canonical_partition(
            command.argument_member("partition")?,
            binding,
            profile,
        )
        .map_err(|_| Error("CORRUPT_STORE"))?;
    // Same attempt/segment iteration order as the old two-field native object.
    // Expected native records are not encoded or independently bounded to compare.
    for (candidate, expected) in [(attempt, &expected_attempt), (segment, &expected_segment)] {
        if !optional_equals(candidate, Some(JsonRead::Value(expected)))? {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    Ok(())
}
