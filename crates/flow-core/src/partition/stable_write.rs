//! Bind a stable write key without replacing revision-pinned provenance.
use super::{consume, validate_membership_successor};
use flow_model::{
    Error, Limits,
    identity::blob_digest,
    partition::{
        PartitionSelection, PinnedSpace,
        membership::{AxisDefinition, CanonicalAxisSet, PinnedMembership},
    },
    protected_admission::{StableKey, WriteScope},
};

const UNSUPPORTED: Error = Error("UNSUPPORTED_STABLE_WRITE_PARTITION");
const MISMATCH: Error = Error("STABLE_WRITE_MEMBERSHIP_MISMATCH");

/// Resolve a single dynamic typed axis against the trusted membership lineage
/// for this asset. Only the same revision or one validated successor is
/// supported. The caller must authenticate and retain the lineage anchor and
/// preserve the original selection for provenance. The caller must also
/// establish that the output uses this exact space and is not TIME-bound;
/// an absent TIME pin alone is not evidence of that. This function neither
/// activates a revision nor authorizes a write.
pub fn bind_partition_write(
    asset: &StableKey,
    trusted: &PinnedMembership,
    current: &PinnedMembership,
    space: &PinnedSpace,
    selection: &PartitionSelection,
    limits: Limits,
    remaining_work: &mut usize,
) -> Result<WriteScope, Error> {
    limits.validate()?;
    let mut charge = |amount| consume(remaining_work, amount);
    charge(256)?;
    let member = selection.member(space)?;
    let [axis] = space.space().axes.as_slice() else {
        return Err(UNSUPPORTED);
    };
    if selection.time_axis_binding_id().is_some() || space.space().axis_definitions.len() != 1 {
        return Err(UNSUPPORTED);
    }
    let Some(AxisDefinition::Dynamic {
        membership_revision_id,
    }) = space.space().axis_definitions.get(axis)
    else {
        return Err(UNSUPPORTED);
    };
    let revision = current.revision();
    charge(
        axis.len()
            .checked_add(revision.axis.len())
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    if revision.axis != *axis || current.id() != membership_revision_id {
        return Err(MISMATCH);
    }
    if trusted.id() != current.id() {
        validate_membership_successor(revision, Some(trusted), limits, &mut charge)?;
    }
    let value = member.get(axis).ok_or(MISMATCH)?;
    let active = CanonicalAxisSet::prepare(
        revision.value_type,
        &revision.active_values,
        limits,
        &mut charge,
    )?;
    if !active.contains(value, limits, &mut charge)? {
        return Err(Error("STABLE_WRITE_MEMBER_NOT_ACTIVE"));
    }
    // The canonical typed scalar disambiguates equal-looking text, bool and
    // int. Length-prefix the axis; revision IDs and member indices are absent.
    let scalar = flow_model::value::canonical_bytes(value, limits)?;
    charge(
        scalar
            .len()
            .checked_add(axis.len())
            .and_then(|n| n.checked_add(128))
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    let mut bytes = b"rustflow/stable-write-partition/v1\0".to_vec();
    bytes.extend_from_slice(&(axis.len() as u64).to_be_bytes());
    bytes.extend_from_slice(axis.as_bytes());
    bytes.extend_from_slice(&scalar);
    Ok(WriteScope::Asset {
        asset: asset.clone(),
        partition: Some(StableKey::new(&blob_digest(&bytes))?),
    })
}
