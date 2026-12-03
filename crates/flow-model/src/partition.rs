//! Validated selections and explicit sparse relations over immutable native
//! partition-space records. These types grant no execution/publication authority.
use crate::{
    Error, Limits,
    asset::{self, AssetPayload, PartitionSpace},
};
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::io::{self, Write};
mod query;
mod raw_runtime;
pub use query::{MappingDirection, MappingQuery};
mod chain;
pub use chain::MappingChainQuery;
pub mod coverage;
mod declaration;
pub mod membership;
pub mod time;
pub mod window;
pub use declaration::MappingDeclaration;

struct Count(usize, usize);
impl Write for Count {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let next = self
            .0
            .checked_add(bytes.len())
            .filter(|next| *next <= self.1)
            .ok_or(io::ErrorKind::WriteZero)?;
        self.0 = next;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn admit(
    value: &impl Serialize,
    nodes: usize,
    depth: usize,
    limits: Limits,
) -> Result<usize, Error> {
    limits.validate()?;
    if nodes > limits.nodes || depth > limits.depth {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut count = Count(0, limits.bytes);
    serde_json::to_writer(&mut count, value).map_err(|_| Error("RESOURCE_LIMIT"))?;
    Ok(count.0)
}

fn structural_index(index: usize) -> Result<(), Error> {
    if (index as u128) >= (1u128 << 53) {
        return Err(Error("INVALID_STRUCTURAL_NUMBER"));
    }
    Ok(())
}

fn subset_size(id: &str, indices: &[usize], limits: Limits) -> Result<usize, Error> {
    limits.validate()?;
    #[derive(Serialize)]
    struct Wire<'a> {
        space_revision_id: &'a str,
        member_indices: &'a [usize],
    }
    let nodes = indices
        .len()
        .checked_add(3)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if nodes > limits.nodes || (if indices.is_empty() { 1 } else { 2 }) > limits.depth {
        return Err(Error("RESOURCE_LIMIT"));
    }
    for &index in indices {
        structural_index(index)?;
    }
    admit(
        &Wire {
            space_revision_id: id,
            member_indices: indices,
        },
        nodes,
        if indices.is_empty() { 1 } else { 2 },
        limits,
    )
}

fn relation_size(
    source: &str,
    target: &str,
    pairs: &[(usize, usize)],
    limits: Limits,
) -> Result<usize, Error> {
    #[derive(Serialize)]
    struct Wire<'a> {
        source_space_revision_id: &'a str,
        target_space_revision_id: &'a str,
        pairs: &'a [(usize, usize)],
    }
    let nodes = pairs
        .len()
        .checked_mul(3)
        .and_then(|n| n.checked_add(4))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    admit(
        &Wire {
            source_space_revision_id: source,
            target_space_revision_id: target,
            pairs,
        },
        nodes,
        if pairs.is_empty() { 1 } else { 3 },
        limits,
    )
}

#[derive(Clone, Debug)]
pub struct PinnedSpace {
    id: String,
    space: PartitionSpace,
}

impl PinnedSpace {
    pub fn from_record(record: &Value, limits: Limits) -> Result<Self, Error> {
        let AssetPayload::Partitions(space) = asset::parse_record(record, limits)? else {
            return Err(Error("PARTITION_SPACE_REQUIRED"));
        };
        Ok(Self {
            id: record["record_id"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?
                .to_owned(),
            space,
        })
    }

    pub fn id(&self) -> &str {
        &self.id
    }
    pub fn len(&self) -> usize {
        self.space.members.len()
    }
    pub fn is_empty(&self) -> bool {
        self.space.members.is_empty()
    }
    pub fn space(&self) -> &PartitionSpace {
        &self.space
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct PartitionSelection {
    space_revision_id: String,
    member_index: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    time_axis_binding_id: Option<String>,
}

impl PartitionSelection {
    /// Construct an exact selection from already pinned space/TIME records.
    /// The caller authenticates their membership and visibility at its cut.
    pub fn for_member(
        space: &PinnedSpace,
        member_index: usize,
        time: Option<&time::InvocationTimePin>,
    ) -> Result<Self, Error> {
        structural_index(member_index)?;
        let selected =
            Self::retain_fields(space.id(), member_index, time.map(|pin| pin.binding_id()));
        match time {
            Some(pin) => pin.fields().validate_selection(&selected, space)?,
            None => {
                selected.member(space)?;
            }
        }
        Ok(selected)
    }

    pub fn parse(input: &Value, limits: Limits) -> Result<Self, Error> {
        let (space_revision_id, member_index, time_axis_binding_id) = Self::fields(input, limits)?;
        Ok(Self::retain_fields(
            space_revision_id,
            member_index,
            time_axis_binding_id,
        ))
    }

    /// Only for a selection inside a completely wire-admitted assignment map.
    /// Keep field/identifier/numerical checks; do not encode that subtree again.
    pub(crate) fn parse_admitted(input: &Value, limits: Limits) -> Result<Self, Error> {
        let (space, member, time) = Self::fields_admitted(input, limits)?;
        Ok(Self::retain_fields(space, member, time))
    }

    pub(crate) fn validate_admitted(input: &Value, limits: Limits) -> Result<(), Error> {
        Self::fields_admitted(input, limits).map(|_| ())
    }

    fn retain_fields(
        space_revision_id: &str,
        member_index: usize,
        time_axis_binding_id: Option<&str>,
    ) -> Self {
        Self {
            space_revision_id: space_revision_id.to_owned(),
            member_index,
            time_axis_binding_id: time_axis_binding_id.map(str::to_owned),
        }
    }

    /// Check the exact selection without constructing owned endpoint strings.
    pub fn validate(input: &Value, limits: Limits) -> Result<(), Error> {
        Self::fields(input, limits).map(|_| ())
    }

    fn fields(input: &Value, limits: Limits) -> Result<(&str, usize, Option<&str>), Error> {
        crate::identity::canonical(input, limits)?;
        Self::fields_admitted(input, limits)
    }

    fn fields_admitted(
        input: &Value,
        limits: Limits,
    ) -> Result<(&str, usize, Option<&str>), Error> {
        limits.validate()?;
        let member = input.get("member_index").and_then(Value::as_u64);
        // Canonical structural numbers are strictly below 2^53. Preserve that
        // admission before endpoint validation, without encoding another buffer.
        if member.is_some_and(|member| member >= (1u64 << 53)) {
            return Err(Error("INVALID_STRUCTURAL_NUMBER"));
        }
        let time_axis_binding_id = if let Some(value) = input.get("time_axis_binding_id") {
            let id = value.as_str().ok_or(Error("INVALID_PARTITION_SELECTION"))?;
            asset::content_ref(id, "partition_time_axis")?;
            Some(id)
        } else {
            None
        };
        crate::value::exact_fields(
            input
                .as_object()
                .ok_or(Error("INVALID_PARTITION_SELECTION"))?,
            if time_axis_binding_id.is_some() {
                &["space_revision_id", "member_index", "time_axis_binding_id"]
            } else {
                &["space_revision_id", "member_index"]
            },
        )?;
        let space_revision_id = input["space_revision_id"]
            .as_str()
            .ok_or(Error("INVALID_PARTITION_SELECTION"))?;
        asset::content_ref(space_revision_id, "partition_space")?;
        let member = member.ok_or(Error("INVALID_PARTITION_SELECTION"))?;
        let member_index =
            usize::try_from(member).map_err(|_| Error("INVALID_PARTITION_SELECTION"))?;
        structural_index(member_index)?;
        Ok((space_revision_id, member_index, time_axis_binding_id))
    }
    pub fn space_revision_id(&self) -> &str {
        &self.space_revision_id
    }
    pub fn member_index(&self) -> usize {
        self.member_index
    }
    pub fn time_axis_binding_id(&self) -> Option<&str> {
        self.time_axis_binding_id.as_deref()
    }
    pub fn unit_key(&self) -> String {
        if let Some(id) = self.time_axis_binding_id() {
            format!("{}#{}@{}", self.space_revision_id, self.member_index, id)
        } else {
            format!("{}#{}", self.space_revision_id, self.member_index)
        }
    }
    /// Borrow one exact member without constructing a coordinate projection.
    pub fn member<'a>(&self, space: &'a PinnedSpace) -> Result<&'a BTreeMap<String, Value>, Error> {
        if self.space_revision_id != space.id() {
            return Err(Error("PARTITION_SPACE_REVISION_MISMATCH"));
        }
        space
            .space
            .members
            .get(self.member_index)
            .ok_or(Error("PARTITION_NOT_IN_SPACE"))
    }
    pub fn resolve(&self, space: &PinnedSpace) -> Result<BoundPartition, Error> {
        let member = self.member(space)?;
        Ok(BoundPartition {
            selection: self.clone(),
            coordinate: asset::PartitionCoordinate {
                space_revision_id: space.id.clone(),
                values: member.clone(),
            },
            time_axis: None,
        })
    }

    /// Check an existing runtime key using borrowed verified meanings. Native
    /// registration, membership ancestry and TIME derivation remain independent.
    pub fn verify_runtime_key(
        &self,
        space: &PinnedSpace,
        pin: Option<time::InvocationTimePinFields<'_>>,
        candidate: &Value,
        limits: Limits,
    ) -> Result<(), Error> {
        let member = self.member(space)?;
        if self.time_axis_binding_id().is_some() && pin.is_none() {
            return Err(Error("TIME_AXIS_BINDING_REQUIRED"));
        }
        if let Some(pin) = pin {
            pin.validate_selection(self, space)?;
        }
        crate::identity::canonical(candidate, limits)?;
        crate::value::exact_fields(
            candidate
                .as_object()
                .ok_or(Error("INVALID_PARTITION_SELECTION"))?,
            &["tag", "entries"],
        )?;
        if candidate["tag"] != "map" {
            return Err(Error("INVALID_PARTITION_SELECTION"));
        }
        let entries = candidate["entries"]
            .as_object()
            .ok_or(Error("INVALID_PARTITION_SELECTION"))?;
        let expected = if pin.is_some() {
            &["space_revision_id", "values", "time_axis"][..]
        } else {
            &["space_revision_id", "values"][..]
        };
        crate::value::exact_fields(entries, expected)?;
        let revision = &entries["space_revision_id"];
        crate::value::exact_fields(
            revision
                .as_object()
                .ok_or(Error("INVALID_PARTITION_SELECTION"))?,
            &["tag", "value"],
        )?;
        let values = &entries["values"];
        crate::value::exact_fields(
            values
                .as_object()
                .ok_or(Error("INVALID_PARTITION_SELECTION"))?,
            &["tag", "entries"],
        )?;
        let actual_member = values["entries"]
            .as_object()
            .ok_or(Error("INVALID_PARTITION_SELECTION"))?;
        if revision["tag"] != "text"
            || revision["value"].as_str() != Some(space.id())
            || values["tag"] != "map"
            || actual_member.len() != member.len()
            || member
                .iter()
                .any(|(axis, value)| actual_member.get(axis) != Some(value))
        {
            return Err(Error("PARTITION_BINDING_MISMATCH"));
        }
        if let Some(pin) = pin
            && !pin.matches_tagged(&entries["time_axis"])?
        {
            return Err(Error("TIME_AXIS_SELECTION_MISMATCH"));
        }
        Ok(())
    }
}

/// Created only by resolving a validated selection against verified immutable
/// membership. Raw labels/coordinates cannot construct this type directly.
#[derive(Clone, Debug)]
pub struct BoundPartition {
    selection: PartitionSelection,
    coordinate: asset::PartitionCoordinate,
    time_axis: Option<std::sync::Arc<time::InvocationTimePin>>,
}

impl BoundPartition {
    pub fn selection(&self) -> &PartitionSelection {
        &self.selection
    }
    pub fn coordinate(&self) -> &asset::PartitionCoordinate {
        &self.coordinate
    }
    /// Transfer a resolved coordinate into an owned inspection projection.
    pub fn into_coordinate(self) -> asset::PartitionCoordinate {
        self.coordinate
    }
    pub fn with_time_axis(self, pin: time::InvocationTimePin) -> Result<Self, Error> {
        self.with_shared_time_axis(std::sync::Arc::new(pin))
    }
    /// Attach immutable derived semantics without copying their strings. This
    /// still checks the exact selection and member, not native authorization.
    pub fn with_shared_time_axis(
        mut self,
        pin: std::sync::Arc<time::InvocationTimePin>,
    ) -> Result<Self, Error> {
        pin.fields().validate_member(
            &self.selection,
            &self.coordinate.space_revision_id,
            &self.coordinate.values,
        )?;
        self.time_axis = Some(pin);
        Ok(self)
    }
    pub fn time_axis(&self) -> Option<&time::InvocationTimePin> {
        self.time_axis.as_deref()
    }
    pub fn runtime_key(&self, limits: Limits) -> Result<Value, Error> {
        if self.selection.time_axis_binding_id().is_some() && self.time_axis.is_none() {
            return Err(Error("TIME_AXIS_BINDING_REQUIRED"));
        }
        let mut value = serde_json::json!({"tag":"map","entries":{
            "space_revision_id":{"tag":"text","value":self.coordinate.space_revision_id},
            "values":{"tag":"map","entries":self.coordinate.values}
        }});
        if let Some(pin) = self.time_axis() {
            value["entries"]["time_axis"] = pin.tagged_value();
        }
        crate::value::validate(&value, limits)?;
        Ok(value)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct PartitionSubset {
    space_revision_id: String,
    member_indices: Vec<usize>,
}

impl PartitionSubset {
    pub fn new(space: &PinnedSpace, indices: &[usize], limits: Limits) -> Result<Self, Error> {
        // Admission uses borrowed data and a bounded counting sink before any
        // proportional copy/sort. Ordering does not change encoded byte length.
        subset_size(space.id(), indices, limits)?;
        for &index in indices {
            if index >= space.len() {
                return Err(Error("PARTITION_NOT_IN_SPACE"));
            }
        }
        let mut members = indices.to_vec();
        members.sort_unstable();
        if members.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(Error("DUPLICATE_PARTITION_MEMBER"));
        }
        Ok(Self {
            space_revision_id: space.id.clone(),
            member_indices: members,
        })
    }

    pub fn space_revision_id(&self) -> &str {
        &self.space_revision_id
    }
    pub fn member_indices(&self) -> &[usize] {
        &self.member_indices
    }
}

/// Incremental sorted result admission. Each insertion validates membership,
/// exact encoded growth and structural bounds before changing the buffer.
pub struct SubsetBuilder<'a> {
    space: &'a PinnedSpace,
    limits: Limits,
    members: Vec<usize>,
    encoded_bytes: usize,
}

impl<'a> SubsetBuilder<'a> {
    pub fn new(space: &'a PinnedSpace, limits: Limits) -> Result<Self, Error> {
        Ok(Self {
            space,
            limits,
            members: Vec::new(),
            encoded_bytes: subset_size(space.id(), &[], limits)?,
        })
    }
    pub fn members(&self) -> &[usize] {
        &self.members
    }
    pub fn encoded_bytes(&self) -> usize {
        self.encoded_bytes
    }
    pub fn copy_work(&self, position: usize) -> Result<usize, Error> {
        if position > self.members.len() {
            return Err(Error("INVALID_PARTITION_SUBSET"));
        }
        let allocation_copy = if self.members.len() == self.members.capacity() {
            self.members.len()
        } else {
            0
        };
        allocation_copy
            .checked_add(self.members.len() - position)
            .and_then(|n| n.checked_add(1))
            .ok_or(Error("RESOURCE_LIMIT"))
    }
    pub fn insert_at(&mut self, position: usize, index: usize) -> Result<(), Error> {
        structural_index(index)?;
        if index >= self.space.len() {
            return Err(Error("PARTITION_NOT_IN_SPACE"));
        }
        if position > self.members.len()
            || (position > 0 && self.members[position - 1] >= index)
            || self
                .members
                .get(position)
                .is_some_and(|next| *next <= index)
        {
            return Err(Error("NONCANONICAL_PARTITION_MEMBERS"));
        }
        let count = self
            .members
            .len()
            .checked_add(1)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let digits = if index == 0 {
            1
        } else {
            index.ilog10() as usize + 1
        };
        let size = self
            .encoded_bytes
            .checked_add(digits)
            .and_then(|n| n.checked_add(usize::from(!self.members.is_empty())))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if count.checked_add(3).is_none_or(|n| n > self.limits.nodes)
            || self.limits.depth < 2
            || size > self.limits.bytes
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        self.members.insert(position, index);
        self.encoded_bytes = size;
        Ok(())
    }
    pub fn finish(self) -> PartitionSubset {
        PartitionSubset {
            space_revision_id: self.space.id.clone(),
            member_indices: self.members,
        }
    }
}

/// Explicit finite edges, never an implicit product of axis values. Indices are
/// meaningful only under the exact source/target content-addressed revisions.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct MappingRelation {
    source_space_revision_id: String,
    target_space_revision_id: String,
    pairs: Vec<(usize, usize)>,
}

impl MappingRelation {
    pub fn new(
        source: &PinnedSpace,
        target: &PinnedSpace,
        pairs: &[(usize, usize)],
        limits: Limits,
    ) -> Result<Self, Error> {
        relation_size(source.id(), target.id(), pairs, limits)?;
        for &(from, to) in pairs {
            structural_index(from)?;
            structural_index(to)?;
            if from >= source.len() || to >= target.len() {
                return Err(Error("PARTITION_NOT_IN_SPACE"));
            }
        }
        let mut edges = pairs.to_vec();
        edges.sort_unstable();
        if edges.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(Error("DUPLICATE_PARTITION_MAPPING"));
        }
        Ok(Self {
            source_space_revision_id: source.id.clone(),
            target_space_revision_id: target.id.clone(),
            pairs: edges,
        })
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
}

/// Incremental exact-size admission for composed sparse relations. All failed
/// insertions preserve the previously validated prefix; callers meter traversal.
pub struct RelationBuilder<'a> {
    source: &'a PinnedSpace,
    target: &'a PinnedSpace,
    limits: Limits,
    pairs: Vec<(usize, usize)>,
    encoded_bytes: usize,
}

impl<'a> RelationBuilder<'a> {
    pub fn new(
        source: &'a PinnedSpace,
        target: &'a PinnedSpace,
        limits: Limits,
    ) -> Result<Self, Error> {
        Ok(Self {
            source,
            target,
            limits,
            pairs: Vec::new(),
            encoded_bytes: relation_size(source.id(), target.id(), &[], limits)?,
        })
    }
    pub fn pairs(&self) -> &[(usize, usize)] {
        &self.pairs
    }
    pub fn encoded_bytes(&self) -> usize {
        self.encoded_bytes
    }
    pub fn copy_work(&self, position: usize) -> Result<usize, Error> {
        if position > self.pairs.len() {
            return Err(Error("INVALID_PARTITION_MAPPING"));
        }
        let growth = if self.pairs.len() == self.pairs.capacity() {
            self.pairs.len()
        } else {
            0
        };
        growth
            .checked_add(self.pairs.len() - position)
            .and_then(|n| n.checked_add(1))
            .and_then(|n| n.checked_mul(2))
            .ok_or(Error("RESOURCE_LIMIT"))
    }
    pub fn insert_at(&mut self, position: usize, pair: (usize, usize)) -> Result<(), Error> {
        structural_index(pair.0)?;
        structural_index(pair.1)?;
        if pair.0 >= self.source.len() || pair.1 >= self.target.len() {
            return Err(Error("PARTITION_NOT_IN_SPACE"));
        }
        if position > self.pairs.len()
            || (position > 0 && self.pairs[position - 1] >= pair)
            || self.pairs.get(position).is_some_and(|next| *next <= pair)
        {
            return Err(Error("NONCANONICAL_PARTITION_MAPPING"));
        }
        let digits = |index: usize| {
            if index == 0 {
                1
            } else {
                index.ilog10() as usize + 1
            }
        };
        let size = self
            .encoded_bytes
            .checked_add(digits(pair.0) + digits(pair.1) + 3)
            .and_then(|n| n.checked_add(usize::from(!self.pairs.is_empty())))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let nodes = self
            .pairs
            .len()
            .checked_add(1)
            .and_then(|n| n.checked_mul(3))
            .and_then(|n| n.checked_add(4))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if size > self.limits.bytes || nodes > self.limits.nodes || self.limits.depth < 3 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        self.pairs.insert(position, pair);
        self.encoded_bytes = size;
        Ok(())
    }
    pub fn finish(self) -> MappingRelation {
        MappingRelation {
            source_space_revision_id: self.source.id.clone(),
            target_space_revision_id: self.target.id.clone(),
            pairs: self.pairs,
        }
    }
}
