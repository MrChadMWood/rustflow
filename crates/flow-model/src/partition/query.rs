//! Borrowed, bounded preview requests. Resolution still requires both exact
//! immutable membership revisions; declaring a relation grants no authority.
use super::*;

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum MappingDirection {
    Forward,
    Inverse,
}

pub struct MappingQuery<'a> {
    direction: MappingDirection,
    source: &'a str,
    target: &'a str,
    pairs: &'a [Value],
    members: &'a [Value],
}

pub(super) fn index(value: &Value) -> Result<usize, Error> {
    let number = value
        .as_u64()
        .and_then(|n| usize::try_from(n).ok())
        .ok_or(Error("INVALID_PARTITION_MAPPING_QUERY"))?;
    structural_index(number)?;
    Ok(number)
}

fn pair(value: &Value) -> Result<(usize, usize), Error> {
    let values = value
        .as_array()
        .filter(|values| values.len() == 2)
        .ok_or(Error("INVALID_PARTITION_MAPPING_QUERY"))?;
    Ok((index(&values[0])?, index(&values[1])?))
}

impl<'a> MappingQuery<'a> {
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
            &[
                "direction",
                "source_space_revision_id",
                "target_space_revision_id",
                "pairs",
                "member_indices",
            ],
        )?;
        Self::from_fields(input, input, limits, charge)
    }

    /// Borrow the relation payload separately from a selection request. Native
    /// registration/birth proofs remain the caller's store responsibility.
    pub fn from_declaration(
        input: &'a Value,
        declaration: &'a Value,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        charge(1)?;
        limits.validate()?;
        crate::value::exact_fields(
            input
                .as_object()
                .ok_or(Error("INVALID_PARTITION_MAPPING_QUERY"))?,
            &["mapping_relation_id", "direction", "member_indices"],
        )?;
        let id = input["mapping_relation_id"]
            .as_str()
            .ok_or(Error("INVALID_PARTITION_MAPPING_QUERY"))?;
        charge(id.len())?;
        asset::content_ref(id, "partition_mapping")?;
        crate::value::exact_fields(
            declaration
                .as_object()
                .ok_or(Error("INVALID_PARTITION_MAPPING"))?,
            &[
                "source_space_revision_id",
                "target_space_revision_id",
                "pairs",
            ],
        )?;
        Self::from_fields(input, declaration, limits, charge)
    }

    fn from_fields(
        input: &'a Value,
        declaration: &'a Value,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        let direction = match input["direction"].as_str() {
            Some("FORWARD") => MappingDirection::Forward,
            Some("INVERSE") => MappingDirection::Inverse,
            _ => return Err(Error("INVALID_PARTITION_MAPPING_QUERY")),
        };
        let members = input["member_indices"]
            .as_array()
            .ok_or(Error("INVALID_PARTITION_MAPPING_QUERY"))?;
        Self::from_parts(direction, declaration, members, limits, charge)
    }

    /// Borrow a registered relation's payload without manufacturing a selection
    /// request. Registration, closure and cut proofs remain store responsibilities.
    pub fn from_relation(
        declaration: &'a Value,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        charge(1)?;
        limits.validate()?;
        crate::value::exact_fields(
            declaration
                .as_object()
                .ok_or(Error("INVALID_PARTITION_MAPPING"))?,
            &[
                "source_space_revision_id",
                "target_space_revision_id",
                "pairs",
            ],
        )?;
        Self::from_parts(MappingDirection::Forward, declaration, &[], limits, charge)
    }

    fn from_parts(
        direction: MappingDirection,
        declaration: &'a Value,
        members: &'a [Value],
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        let source = declaration["source_space_revision_id"]
            .as_str()
            .ok_or(Error("INVALID_PARTITION_MAPPING_QUERY"))?;
        let target = declaration["target_space_revision_id"]
            .as_str()
            .ok_or(Error("INVALID_PARTITION_MAPPING_QUERY"))?;
        charge(
            source
                .len()
                .checked_add(target.len())
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        asset::content_ref(source, "partition_space")?;
        asset::content_ref(target, "partition_space")?;
        let pairs = declaration["pairs"]
            .as_array()
            .ok_or(Error("INVALID_PARTITION_MAPPING_QUERY"))?;
        let nodes = pairs
            .len()
            .checked_mul(3)
            .and_then(|n| n.checked_add(members.len()))
            .and_then(|n| n.checked_add(6))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if nodes > limits.nodes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut prior = None;
        for raw in pairs {
            charge(3)?;
            let current = pair(raw)?;
            if prior.is_some_and(|previous| previous >= current) {
                return Err(Error("NONCANONICAL_PARTITION_MAPPING"));
            }
            prior = Some(current);
        }
        let mut prior = None;
        for raw in members {
            charge(1)?;
            let current = index(raw)?;
            if prior.is_some_and(|previous| previous >= current) {
                return Err(Error("NONCANONICAL_PARTITION_MEMBERS"));
            }
            prior = Some(current);
        }
        // Shapes are now flat integer arrays. Bill their bounded decimal work
        // before borrowed serialization; no candidate-proportional clone/sort.
        let work = pairs
            .len()
            .checked_mul(40)
            .and_then(|n| members.len().checked_mul(20).and_then(|m| n.checked_add(m)))
            .and_then(|n| n.checked_add(source.len() + target.len() + 256))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        charge(work)?;
        let depth = if !pairs.is_empty() {
            3
        } else if !members.is_empty() {
            2
        } else {
            1
        };
        #[derive(Serialize)]
        struct Wire<'a> {
            direction: MappingDirection,
            source_space_revision_id: &'a str,
            target_space_revision_id: &'a str,
            pairs: &'a [Value],
            member_indices: &'a [Value],
        }
        admit(
            &Wire {
                direction,
                source_space_revision_id: source,
                target_space_revision_id: target,
                pairs,
                member_indices: members,
            },
            nodes,
            depth,
            limits,
        )?;
        Ok(Self {
            direction,
            source,
            target,
            pairs,
            members,
        })
    }
    pub fn source_space_revision_id(&self) -> &str {
        self.source
    }
    pub fn target_space_revision_id(&self) -> &str {
        self.target
    }
    pub fn direction(&self) -> MappingDirection {
        self.direction
    }
    pub fn resolve(
        &self,
        source: &PinnedSpace,
        target: &PinnedSpace,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<(MappingRelation, PartitionSubset), Error> {
        let relation = self.resolve_relation(source, target, limits, charge)?;
        let selected_space = match self.direction {
            MappingDirection::Forward => source,
            MappingDirection::Inverse => target,
        };
        let selected = resolve_members(self.members, selected_space, limits, charge)?;
        Ok((relation, selected))
    }

    pub fn resolve_relation(
        &self,
        source: &PinnedSpace,
        target: &PinnedSpace,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<MappingRelation, Error> {
        charge(self.source.len() + self.target.len())?;
        if self.source != source.id() || self.target != target.id() {
            return Err(Error("PARTITION_SPACE_REVISION_MISMATCH"));
        }
        let mut relation = RelationBuilder::new(source, target, limits)?;
        for raw in self.pairs {
            let position = relation.pairs().len();
            charge(
                relation
                    .copy_work(position)?
                    .checked_add(40)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            relation.insert_at(position, pair(raw)?)?;
        }
        charge(relation.encoded_bytes())?;
        Ok(relation.finish())
    }
}

pub(super) fn resolve_members(
    members: &[Value],
    space: &PinnedSpace,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<PartitionSubset, Error> {
    charge(space.id().len() + 3)?;
    let mut selected = SubsetBuilder::new(space, limits)?;
    for raw in members {
        let position = selected.members().len();
        charge(
            selected
                .copy_work(position)?
                .checked_add(20)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        selected.insert_at(position, index(raw)?)?;
    }
    charge(selected.encoded_bytes())?;
    Ok(selected.finish())
}
