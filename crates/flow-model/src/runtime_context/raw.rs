//! Borrowed metadata selection; partition meaning remains a later native check.

use crate::{Error, Limits, json, value, worker::Binding};

fn fields<'a, const N: usize>(
    raw: &'a [u8],
    limits: Limits,
    names: [&str; N],
) -> Result<[&'a [u8]; N], Error> {
    let (count, ranges) = json::canonical_object_members(raw, limits, names)?;
    if count != N || ranges.iter().any(Option::is_none) {
        return Err(Error("INVALID_RUNTIME_CONTEXT"));
    }
    Ok(ranges.map(|range| &raw[range.expect("all required members checked")]))
}

fn text(raw: &[u8]) -> Result<String, Error> {
    serde_json::from_slice(raw).map_err(|_| Error("INVALID_RUNTIME_CONTEXT"))
}

fn present(raw: &[u8], limits: Limits) -> Result<&[u8], Error> {
    let [presence, value] = fields(raw, limits, ["presence", "value"])?;
    if text(presence)? != "PRESENT" {
        return Err(Error("INVALID_RUNTIME_CONTEXT"));
    }
    Ok(value)
}

fn absent(raw: &[u8], limits: Limits) -> Result<(), Error> {
    let [presence] = fields(raw, limits, ["presence"])?;
    if text(presence)? != "ABSENT" {
        return Err(Error("INVALID_RUNTIME_CONTEXT"));
    }
    Ok(())
}

/// Verify the same canonical metadata admitted by `verify_invocation_metadata`,
/// without materializing configuration or the candidate tree. Binding validation
/// precedes tagged configuration validation, then full candidate canonical/schema
/// validation. Invalid/noncanonical input has no owned-Value error-category parity.
///
/// A PRESENT partition key is returned as untyped canonical structural JSON, even
/// when semantically malformed. It has no native authority: callers must perform
/// native space/time selection and only then partition-key semantic checks. This
/// API implies neither work-budget savings nor an aggregate memory theorem.
pub fn verify_invocation_metadata_canonical<'a>(
    bound: &Binding,
    configuration_raw: &[u8],
    candidate_raw: &'a [u8],
    limits: Limits,
) -> Result<Option<&'a [u8]>, Error> {
    bound.validate(limits)?;
    value::validate_canonical(configuration_raw, limits)?;
    let [
        run_id,
        attempt_id,
        segment_id,
        task_path,
        invocation_kind,
        configuration,
        mapped_key,
        partition_key,
        logical_interval,
    ] = fields(
        candidate_raw,
        limits,
        [
            "run_id",
            "attempt_id",
            "segment_id",
            "task_path",
            "invocation_kind",
            "configuration",
            "mapped_key",
            "partition_key",
            "logical_interval",
        ],
    )?;
    for (raw, expected) in [
        (run_id, bound.run_id.as_str()),
        (attempt_id, bound.attempt_id.as_str()),
        (segment_id, bound.segment_id.as_str()),
        (task_path, bound.task_path.as_str()),
        (invocation_kind, "MANUAL"),
    ] {
        let [tag, actual] = fields(present(raw, limits)?, limits, ["tag", "value"])?;
        if text(tag)? != "text" || text(actual)? != expected {
            return Err(Error("INVALID_RUNTIME_CONTEXT"));
        }
    }
    if present(configuration, limits)? != configuration_raw {
        return Err(Error("INVALID_RUNTIME_CONTEXT"));
    }
    absent(mapped_key, limits)?;
    absent(logical_interval, limits)?;
    let (count, ranges) = json::canonical_object_members(partition_key, limits, ["presence"])?;
    let presence = ranges[0].clone().ok_or(Error("INVALID_RUNTIME_CONTEXT"))?;
    if text(&partition_key[presence])? == "PRESENT" {
        present(partition_key, limits).map(Some)
    } else {
        // `absent` enforces the exact one-field wrapper and ABSENT spelling.
        if count != 1 {
            return Err(Error("INVALID_RUNTIME_CONTEXT"));
        }
        absent(partition_key, limits)?;
        Ok(None)
    }
}
