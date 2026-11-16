//! Candidate views only. Native membership, ancestry and time derivation use
//! the same readers and shared operation as the legacy context verifier.
use super::*;

pub(in crate::workspace) fn verify_context(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    command: &runtime_admissions::RawCommandEncoding<'_>,
    binding: &flow_model::worker::Binding,
) -> Result<(), Error> {
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
    let result = (|| {
        // RawCommandEncoding owns a completely canonical-screened admission.
        // Selecting an immutable subtree preserves all four structural bounds:
        // its bytes/depth/nodes/digits cannot exceed the admitted whole. Only
        // the redundant standalone canonical pass and its byte debit disappear;
        // tagged metadata meanings and native partition derivation stay below.
        let candidate = command
            .context_member("runtime_context")?
            .ok_or(Error("CORRUPT_STORE"))?;
        let source = command.source_limits();
        let same_limits = source.bytes == p.limits.bytes
            && source.depth == p.limits.depth
            && source.nodes == p.limits.nodes
            && source.integer_digits == p.limits.integer_digits;
        #[cfg(test)]
        let same_limits = same_limits && !output_slots::complete_consumer_control::reference();
        if !same_limits {
            json::validate_canonical(candidate, p.limits)?;
            read_operation::step(c, candidate.len())?;
        }
        #[cfg(test)]
        if same_limits {
            output_slots::complete_consumer_control::canonical_range(candidate.len());
        }
        let configuration = command
            .context_member("configuration")?
            .ok_or(Error("CORRUPT_STORE"))?;
        let key = flow_model::runtime_context::verify_invocation_metadata_canonical(
            binding,
            configuration,
            candidate,
            p.limits,
        )?;
        match (command.argument_member("partition")?, key) {
            (None, None) => Ok(()),
            (Some(raw), Some(key)) => {
                let selected = PartitionSelection::parse_canonical(raw, p.limits)?;
                let space = selection_space(c, p, owner, cut, &selected, false)?;
                if let Some(id) = selected.time_axis_binding_id() {
                    let wire = invocation_time_pin_view(c, p, owner, cut, id, &space, false)?;
                    selected.verify_runtime_key_canonical(
                        &space,
                        Some(wire.invocation_pin_fields(c)?),
                        key,
                        p.limits,
                    )
                } else {
                    selected.verify_runtime_key_canonical(&space, None, key, p.limits)
                }
            }
            _ => Err(Error("PARTITION_BINDING_MISMATCH")),
        }
    })();
    operation.finish(c, result)
}
