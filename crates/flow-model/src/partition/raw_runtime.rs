//! Canonical wire comparisons, not native registration or membership authority.
//! Candidate data is never promoted into the pinned space or time semantics.
use super::{PartitionSelection, PinnedSpace, asset, structural_index, time};
use crate::{Error, Limits, json};

pub(super) fn fields<'a, const N: usize>(
    raw: &'a [u8],
    limits: Limits,
    names: [&str; N],
    error: Error,
) -> Result<[&'a [u8]; N], Error> {
    let (count, ranges) = json::canonical_object_members(raw, limits, names)?;
    if count != N || ranges.iter().any(Option::is_none) {
        return Err(error);
    }
    Ok(ranges.map(|range| &raw[range.expect("checked member presence")]))
}

pub(super) fn text_equals(raw: &[u8], expected: &str) -> bool {
    serde_json::from_slice::<String>(raw).is_ok_and(|actual| actual == expected)
}

impl PartitionSelection {
    /// Parse only canonical structural JSON at the supplied limits. This checks
    /// portable selection syntax, not native space registration or membership.
    /// Encoding errors can differ from the legacy Value adapter's encoder errors.
    pub fn parse_canonical(raw: &[u8], limits: Limits) -> Result<Self, Error> {
        let (count, [space, member, time]) = json::canonical_object_members(
            raw,
            limits,
            ["space_revision_id", "member_index", "time_axis_binding_id"],
        )?;
        let error = Error("INVALID_PARTITION_SELECTION");
        if count != 2 + usize::from(time.is_some()) || space.is_none() || member.is_none() {
            return Err(error);
        }
        let time_axis_binding_id = time
            .map(|range| -> Result<String, Error> {
                let id = serde_json::from_slice::<String>(&raw[range]).map_err(|_| error)?;
                asset::content_ref(&id, "partition_time_axis")?;
                Ok(id)
            })
            .transpose()?;
        let space_revision_id =
            serde_json::from_slice::<String>(&raw[space.expect("checked member presence")])
                .map_err(|_| error)?;
        asset::content_ref(&space_revision_id, "partition_space")?;
        let member = serde_json::from_slice::<u64>(&raw[member.expect("checked member presence")])
            .map_err(|_| error)?;
        let member_index = usize::try_from(member).map_err(|_| error)?;
        structural_index(member_index)?;
        Ok(Self {
            space_revision_id,
            member_index,
            time_axis_binding_id,
        })
    }

    /// Compare canonical candidate bytes against independently pinned native
    /// meanings without constructing a candidate Value or encoding the expected
    /// member. Native gates deliberately precede every candidate/limit check.
    /// This grants no registration, ancestry, namespace or execution authority.
    pub fn verify_runtime_key_canonical(
        &self,
        space: &PinnedSpace,
        pin: Option<time::InvocationTimePinFields<'_>>,
        raw: &[u8],
        limits: Limits,
    ) -> Result<(), Error> {
        let member = self.member(space)?;
        if self.time_axis_binding_id().is_some() && pin.is_none() {
            return Err(Error("TIME_AXIS_BINDING_REQUIRED"));
        }
        if let Some(pin) = pin {
            pin.validate_selection(self, space)?;
        }
        let error = Error("INVALID_PARTITION_SELECTION");
        // Each fixed-width projection validates its complete input before use;
        // in particular the entire candidate is checked before any callbacks.
        let [tag, entries] = fields(raw, limits, ["tag", "entries"], error)?;
        if !text_equals(tag, "map") {
            return Err(error);
        }
        let (revision, values, time) = if pin.is_some() {
            let [revision, values, time] = fields(
                entries,
                limits,
                ["space_revision_id", "values", "time_axis"],
                error,
            )?;
            (revision, values, Some(time))
        } else {
            let [revision, values] =
                fields(entries, limits, ["space_revision_id", "values"], error)?;
            (revision, values, None)
        };
        let [revision_tag, revision_value] = fields(revision, limits, ["tag", "value"], error)?;
        let [values_tag, actual] = fields(values, limits, ["tag", "entries"], error)?;
        let mismatch = Error("PARTITION_BINDING_MISMATCH");
        let mut count = 0usize;
        let mut equal = true;
        json::visit_canonical_object_members(actual, limits, &mut |axis, range| {
            count += 1;
            // One lookup and one disjoint coordinate comparison per entry;
            // never rescan the whole member for each native axis.
            if let Some(expected) = member.get(axis) {
                equal &= json::canonical_equals_value(&actual[range], expected, limits)?;
            } else {
                equal = false;
            }
            Ok(())
        })?;
        if !text_equals(revision_tag, "text")
            || !text_equals(revision_value, space.id())
            || !text_equals(values_tag, "map")
            || count != member.len()
            || !equal
        {
            return Err(mismatch);
        }
        if let Some(pin) = pin
            && !pin.matches_tagged_canonical(time.expect("pin requires time field"), limits)?
        {
            return Err(Error("TIME_AXIS_SELECTION_MISMATCH"));
        }
        Ok(())
    }
}
