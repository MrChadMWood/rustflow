//! Portable declaration shape; only resolution against pinned native membership
//! constructs a validated MappingRelation. Registration is a store boundary.
use super::*;
use serde::Deserialize;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MappingDeclaration {
    source_space_revision_id: String,
    target_space_revision_id: String,
    pairs: Vec<(usize, usize)>,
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
                "pairs",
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
        relation_size(
            &self.source_space_revision_id,
            &self.target_space_revision_id,
            &self.pairs,
            limits,
        )?;
        let mut previous = None;
        for &(from, to) in &self.pairs {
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
    pub fn pairs(&self) -> &[(usize, usize)] {
        &self.pairs
    }
    pub fn validate_membership(
        &self,
        source: &PinnedSpace,
        target: &PinnedSpace,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let work = self
            .pairs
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
        for &(from, to) in &self.pairs {
            charge(1)?;
            if from >= source.len() || to >= target.len() {
                return Err(Error("PARTITION_NOT_IN_SPACE"));
            }
        }
        Ok(())
    }
    pub fn resolve(
        &self,
        source: &PinnedSpace,
        target: &PinnedSpace,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<MappingRelation, Error> {
        self.validate_membership(source, target, limits, charge)?;
        let mut relation = RelationBuilder::new(source, target, limits)?;
        for &pair in &self.pairs {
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
