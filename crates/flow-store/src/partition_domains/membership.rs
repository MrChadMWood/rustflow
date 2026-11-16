//! Typed membership uses the existing fenced registry and explicit sparse tuples.
use super::*;
use flow_model::partition::membership::{
    AxisDefinition, CanonicalAxisSet, MembershipRevision, PinnedMembership,
};

pub(crate) fn validate_space_at(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    id: &str,
    space: &flow_model::asset::PartitionSpace,
) -> Result<(), Error> {
    if space.axis_definitions.is_empty() {
        return Ok(());
    }
    let key = format!(
        "typed-space:{}:{}:{}:{}:{}",
        p.profile_id, owner.incarnation, owner.generation, cut, id
    );
    read_operation::memo_shared(c, &key, || {
        validate_space(c, p, owner, cut, space)?;
        Ok(Some(Value::Bool(true)))
    })?
    .ok_or(Error("CORRUPT_STORE"))?;
    Ok(())
}

pub(crate) fn validate_revision(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    current: &MembershipRevision,
) -> Result<(), Error> {
    let previous = if let Some(id) = &current.previous_revision_id {
        let record = assets::prepared_record(c, p, owner, cut, id)?;
        Some(PinnedMembership::from_record(&record, p.limits)?)
    } else {
        None
    };
    flow_core::partition::validate_membership_successor(
        current,
        previous.as_ref(),
        p.limits,
        &mut |n| read_operation::step(c, n),
    )
}

pub(crate) fn validate_revision_at(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    id: &str,
    current: &MembershipRevision,
) -> Result<(), Error> {
    // The caller proved this registered root. Every context independently proves
    // its predecessor before sharing an immutable content-derived transition.
    let previous = if let Some(previous) = &current.previous_revision_id {
        Some(assets::registered_view(c, p, owner, cut, previous)?)
    } else {
        None
    };
    let key = format!("membership-transition:{}:{}", p.profile_id, id);
    read_operation::memo_shared(c, &key, || {
        let pinned = if let Some(record) = &previous {
            read_operation::copy_value(c, p, record, 0)?;
            Some(PinnedMembership::from_record(record, p.limits)?)
        } else {
            None
        };
        flow_core::partition::validate_membership_successor(
            current,
            pinned.as_ref(),
            p.limits,
            &mut |n| read_operation::step(c, n),
        )?;
        Ok(Some(Value::Bool(true)))
    })?
    .ok_or(Error("CORRUPT_STORE"))?;
    Ok(())
}

pub(crate) fn validate_space(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    space: &flow_model::asset::PartitionSpace,
) -> Result<(), Error> {
    for (axis, definition) in &space.axis_definitions {
        read_operation::step(c, axis.len() + 1)?;
        let mut charge = |n| read_operation::step(c, n);
        match definition {
            AxisDefinition::Static { value_type, values } => {
                let allowed =
                    CanonicalAxisSet::prepare(*value_type, values, p.limits, &mut charge)?;
                for member in &space.members {
                    charge(axis.len() + 1)?;
                    if !allowed.contains(
                        member
                            .get(axis)
                            .ok_or(Error("INVALID_PARTITION_COORDINATE"))?,
                        p.limits,
                        &mut charge,
                    )? {
                        return Err(Error("PARTITION_AXIS_VALUE_NOT_DECLARED"));
                    }
                }
            }
            AxisDefinition::Dynamic {
                membership_revision_id,
            } => {
                // The wire view already has portable shape/content/birth proof.
                // Borrow its scalar arrays rather than materialize a discarded
                // owned membership snapshot before checking the same closure.
                let record = assets::registered_view(c, p, owner, cut, membership_revision_id)?;
                let revision = &record["payload"];
                if revision["axis"] != *axis {
                    return Err(Error("PARTITION_MEMBERSHIP_AXIS_MISMATCH"));
                }
                assets::validate_registered_closure(c, p, owner, cut, membership_revision_id)?;
                charge(64)?;
                let value_type = serde_json::from_value(revision["value_type"].clone())
                    .map_err(|_| Error("CORRUPT_STORE"))?;
                let allowed = CanonicalAxisSet::prepare(
                    value_type,
                    revision["active_values"]
                        .as_array()
                        .ok_or(Error("CORRUPT_STORE"))?,
                    p.limits,
                    &mut charge,
                )?;
                let retired = CanonicalAxisSet::prepare(
                    value_type,
                    revision["retired_values"]
                        .as_array()
                        .ok_or(Error("CORRUPT_STORE"))?,
                    p.limits,
                    &mut charge,
                )?;
                for member in &space.members {
                    charge(axis.len() + 1)?;
                    let value = member
                        .get(axis)
                        .ok_or(Error("INVALID_PARTITION_COORDINATE"))?;
                    if !allowed.contains(value, p.limits, &mut charge)? {
                        return Err(Error(if retired.contains(value, p.limits, &mut charge)? {
                            "RETIRED_PARTITION_AXIS_VALUE"
                        } else {
                            "PARTITION_AXIS_VALUE_NOT_DECLARED"
                        }));
                    }
                }
            }
        }
    }
    Ok(())
}
