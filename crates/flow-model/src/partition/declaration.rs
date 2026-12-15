//! Portable declaration shape; only resolution against pinned native membership
//! constructs a validated MappingRelation. Registration is a store boundary.
use super::*;
use serde::Deserialize;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MappingDeclaration {
    source_space_revision_id: String,
    target_space_revision_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pairs: Option<Vec<(usize, usize)>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    policy: Option<Policy>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Policy {
    #[serde(rename = "ALL")]
    All,
}

impl MappingDeclaration {
    pub fn parse(input: &Value, limits: Limits) -> Result<Self, Error> {
        crate::identity::canonical(input, limits)?;
        crate::value::exact_fields(
            input
                .as_object()
                .ok_or(Error("INVALID_PARTITION_MAPPING"))?,
            &[
                "source_space_revision_id",
                "target_space_revision_id",
                if input.get("policy").is_some() {
                    "policy"
                } else {
                    "pairs"
                },
            ],
        )?;
        let declaration: Self = serde_json::from_value(input.clone())
            .map_err(|_| Error("INVALID_PARTITION_MAPPING"))?;
        declaration.validate(limits)?;
        Ok(declaration)
    }
    pub fn validate(&self, limits: Limits) -> Result<(), Error> {
        asset::content_ref(&self.source_space_revision_id, "partition_space")?;
        asset::content_ref(&self.target_space_revision_id, "partition_space")?;
        let pairs = match (&self.pairs, self.policy) {
            (None, Some(Policy::All)) => return Ok(()),
            (Some(pairs), None) => pairs,
            _ => return Err(Error("INVALID_PARTITION_MAPPING")),
        };
        relation_size(
            &self.source_space_revision_id,
            &self.target_space_revision_id,
            pairs,
            limits,
        )?;
        let mut previous = None;
        for &(from, to) in pairs {
            structural_index(from)?;
            structural_index(to)?;
            if previous.is_some_and(|prior| prior >= (from, to)) {
                return Err(Error("NONCANONICAL_PARTITION_MAPPING"));
            }
            previous = Some((from, to));
        }
        Ok(())
    }
    pub fn source_space_revision_id(&self) -> &str {
        &self.source_space_revision_id
    }
    pub fn target_space_revision_id(&self) -> &str {
        &self.target_space_revision_id
    }
    pub fn is_all(&self) -> bool {
        self.policy == Some(Policy::All)
    }
    pub fn explicit_pairs(&self) -> Result<&[(usize, usize)], Error> {
        self.pairs
            .as_deref()
            .ok_or(Error("PARTITION_MAPPING_REQUIRES_ALL_SELECTION"))
    }
    /// Declaration entries only, not a materialized view of an All mapping.
    pub fn pairs(&self) -> &[(usize, usize)] {
        self.pairs.as_deref().unwrap_or_default()
    }
    pub fn validate_membership(
        &self,
        source: &PinnedSpace,
        target: &PinnedSpace,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let work = self
            .pairs()
            .len()
            .checked_mul(40)
            .and_then(|n| {
                n.checked_add(
                    self.source_space_revision_id.len() + self.target_space_revision_id.len() + 128,
                )
            })
            .ok_or(Error("RESOURCE_LIMIT"))?;
        charge(work)?;
        self.validate(limits)?;
        if source.id() != self.source_space_revision_id
            || target.id() != self.target_space_revision_id
        {
            return Err(Error("PARTITION_SPACE_REVISION_MISMATCH"));
        }
        for &(from, to) in self.pairs() {
            charge(1)?;
            if from >= source.len() || to >= target.len() {
                return Err(Error("PARTITION_NOT_IN_SPACE"));
            }
        }
        Ok(())
    }
    /// Bounded inverse selection. Every valid downstream anchor observes the
    /// same exact upstream snapshot; multiple anchors never widen the result.
    pub fn all_upstream(
        &self,
        source: &PinnedSpace,
        target: &PinnedSpace,
        anchors: &PartitionSubset,
        max_members: usize,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<PartitionSubset, Error> {
        if !self.is_all() {
            return Err(Error("EXPECTED_ALL_PARTITION_MAPPING"));
        }
        self.validate_membership(source, target, limits, charge)?;
        if anchors.space_revision_id() != target.id() {
            return Err(Error("PARTITION_SPACE_REVISION_MISMATCH"));
        }
        let mut output = SubsetBuilder::new(source, limits)?;
        if !anchors.member_indices().is_empty() {
            if source.len() > max_members {
                return Err(Error("RESOURCE_LIMIT"));
            }
            for index in 0..source.len() {
                charge(output.copy_work(index)?)?;
                output.insert_at(index, index)?;
            }
        }
        Ok(output.finish())
    }
    pub fn resolve(
        &self,
        source: &PinnedSpace,
        target: &PinnedSpace,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<MappingRelation, Error> {
        let pairs = self.explicit_pairs()?;
        self.validate_membership(source, target, limits, charge)?;
        let mut relation = RelationBuilder::new(source, target, limits)?;
        for &pair in pairs {
            let position = relation.pairs().len();
            charge(
                relation
                    .copy_work(position)?
                    .checked_add(40)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            relation.insert_at(position, pair)?;
        }
        charge(relation.encoded_bytes())?;
        Ok(relation.finish())
    }
}
