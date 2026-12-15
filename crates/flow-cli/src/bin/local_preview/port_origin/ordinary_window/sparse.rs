//! Join only registered time×region members to a singleton region rename.
use super::{BINDING, LIMITS, Profile, partition_registry};
use flow_core::partition::compose_with_meter;
use flow_model::{
    Error,
    asset::{self, AssetPayload},
    partition::{MappingRelation, PartitionSubset, PinnedSpace, membership::AxisDefinition},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path};

pub(super) struct Projection {
    revision: String,
    source: PinnedSpace,
    pub(super) target: PinnedSpace,
    rename: MappingRelation,
}

fn region(space: &PinnedSpace) -> Result<&Value, Error> {
    if space.space().axes != ["region"]
        || space.len() != 1
        || !space.space().axis_definitions.is_empty()
    {
        return Err(BINDING);
    }
    let value = &space.space().members[0]["region"];
    if value["tag"] != "text" {
        return Err(BINDING);
    }
    Ok(value)
}

pub(super) fn read(
    profile: &Profile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(PinnedSpace, Projection), Error> {
    let registered = profile.registered_source.as_ref().ok_or(BINDING)?;
    let revision = profile.registered_region_mapping.as_ref().ok_or(BINDING)?;
    asset::content_ref(&registered.space_revision, "partition_space")?;
    asset::content_ref(revision, "partition_mapping")?;
    partition_registry::read_registered(
        Path::new(&registered.registry),
        &registered.workspace_id,
        |snapshot, limits| {
            let pinned = |id| {
                let record = snapshot.asset_record(id)?;
                PinnedSpace::from_record(&record["record"], LIMITS)
            };
            let source = pinned(&registered.space_revision)?;
            if source.space().axes != ["region", "utc_seconds"]
                || source.len() != profile.members.len()
            {
                return Err(BINDING);
            }
            // Native validation has checked the sparse space and its membership
            // closure. Every row must describe that exact tuple in native order.
            for (tuple, row) in source.space().members.iter().zip(&profile.members) {
                charge(64 + row.region.as_ref().ok_or(BINDING)?.len())?;
                if tuple["utc_seconds"]
                    != json!({"tag": "int", "decimal": row.utc_seconds.to_string()})
                    || tuple["region"] != json!({"tag": "text", "value": row.region})
                {
                    return Err(BINDING);
                }
            }
            let record = snapshot.asset_record(revision)?;
            let AssetPayload::Mapping(declaration) =
                asset::parse_record(&record["record"], limits)?
            else {
                return Err(BINDING);
            };
            let from = pinned(declaration.source_space_revision_id())?;
            let target = pinned(declaration.target_space_revision_id())?;
            if region(&from)? == region(&target)? || declaration.pairs() != [(0, 0)] {
                return Err(BINDING);
            }
            let rename = declaration.resolve(&from, &target, LIMITS, charge)?;
            Ok((
                source,
                Projection {
                    revision: revision.clone(),
                    source: from,
                    target,
                    rename,
                },
            ))
        },
    )
}

impl Projection {
    pub(super) fn compose(
        &self,
        source: &PinnedSpace,
        selected: &PartitionSubset,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<MappingRelation, Error> {
        let raw_region = region(&self.source)?;
        let mut pairs = Vec::new();
        for &index in selected.member_indices() {
            charge(32)?;
            if &source.space().members[index]["region"] == raw_region {
                pairs.push((index, 0));
            }
        }
        let time = MappingRelation::new(source, &self.source, &pairs, LIMITS)?;
        compose_with_meter(
            &time,
            &self.rename,
            source,
            &self.source,
            &self.target,
            LIMITS,
            charge,
        )
    }

    pub(super) fn report(&self, source: &PinnedSpace, report: &mut Value) {
        let memberships: BTreeMap<_, _> = source
            .space()
            .axis_definitions
            .iter()
            .filter_map(|(axis, definition)| match definition {
                AxisDefinition::Dynamic {
                    membership_revision_id,
                } => Some((axis, membership_revision_id)),
                _ => None,
            })
            .collect();
        report["membership_revisions"] = json!(memberships);
        report["registered_region_mapping"] = json!(self.revision);
        report["source_region"] = self.source.space().members[0]["region"]["value"].clone();
        report["target_region"] = self.target.space().members[0]["region"]["value"].clone();
    }
}
