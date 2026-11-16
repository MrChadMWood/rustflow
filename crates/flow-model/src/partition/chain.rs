//! Ordered exact registered relations; no implicit endpoint or membership rebinding.
use super::*;
use query::{index, resolve_members};

pub struct MappingChainQuery<'a> {
    ids: &'a [Value],
    members: &'a [Value],
    direction: MappingDirection,
}

impl<'a> MappingChainQuery<'a> {
    pub fn parse(
        input: &'a Value,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        charge(1)?;
        limits.validate()?;
        crate::value::exact_fields(
            input
                .as_object()
                .ok_or(Error("INVALID_PARTITION_MAPPING_QUERY"))?,
            &["mapping_relation_ids", "direction", "member_indices"],
        )?;
        let direction = match input["direction"].as_str() {
            Some("FORWARD") => MappingDirection::Forward,
            Some("INVERSE") => MappingDirection::Inverse,
            _ => return Err(Error("INVALID_PARTITION_MAPPING_QUERY")),
        };
        let ids = input["mapping_relation_ids"]
            .as_array()
            .filter(|ids| !ids.is_empty())
            .ok_or(Error("INVALID_PARTITION_MAPPING_QUERY"))?;
        let members = input["member_indices"]
            .as_array()
            .ok_or(Error("INVALID_PARTITION_MAPPING_QUERY"))?;
        let nodes = ids
            .len()
            .checked_add(members.len())
            .and_then(|n| n.checked_add(4))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if nodes > limits.nodes || limits.depth < 2 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut bytes = 256usize;
        for id in ids {
            charge(1)?;
            let id = id
                .as_str()
                .ok_or(Error("INVALID_PARTITION_MAPPING_QUERY"))?;
            charge(id.len())?;
            asset::content_ref(id, "partition_mapping")?;
            bytes = bytes
                .checked_add(id.len() + 4)
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
        let mut prior = None;
        for member in members {
            charge(1)?;
            let current = index(member)?;
            if prior.is_some_and(|previous| previous >= current) {
                return Err(Error("NONCANONICAL_PARTITION_MEMBERS"));
            }
            prior = Some(current);
            bytes = bytes.checked_add(20).ok_or(Error("RESOURCE_LIMIT"))?;
        }
        charge(bytes)?;
        admit(input, nodes, 2, limits)?;
        Ok(Self {
            ids,
            members,
            direction,
        })
    }

    pub fn relation_ids(&self) -> impl Iterator<Item = &str> {
        self.ids
            .iter()
            .map(|id| id.as_str().expect("validated relation ID"))
    }

    pub fn direction(&self) -> MappingDirection {
        self.direction
    }

    pub fn selection(
        &self,
        space: &PinnedSpace,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<PartitionSubset, Error> {
        resolve_members(self.members, space, limits, charge)
    }
}
