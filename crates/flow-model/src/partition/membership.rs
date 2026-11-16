//! Typed axis domains and immutable dynamic membership snapshots. They describe
//! admissible axis values, never manufacture sparse tuples or a mutable head.
use super::*;
use serde::Deserialize;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AxisValueType {
    Text,
    Int,
    Bool,
}

impl AxisValueType {
    fn check_shape(self, value: &Value) -> Result<(), Error> {
        let expected = match self {
            Self::Text => "text",
            Self::Int => "int",
            Self::Bool => "bool",
        };
        let fields = value
            .as_object()
            .ok_or(Error("PARTITION_AXIS_TYPE_MISMATCH"))?;
        crate::value::exact_fields(
            fields,
            if self == Self::Int {
                &["tag", "decimal"]
            } else {
                &["tag", "value"]
            },
        )?;
        if value["tag"] != expected {
            return Err(Error("PARTITION_AXIS_TYPE_MISMATCH"));
        }
        let scalar = if self == Self::Int {
            &value["decimal"]
        } else {
            &value["value"]
        };
        if if self == Self::Bool {
            !scalar.is_boolean()
        } else {
            !scalar.is_string()
        } {
            return Err(Error("PARTITION_AXIS_TYPE_MISMATCH"));
        }
        Ok(())
    }
    fn encoded(self, value: &Value, limits: Limits) -> Result<Vec<u8>, Error> {
        self.check_shape(value)?;
        crate::value::canonical_bytes(value, limits)
    }
    pub fn validate(self, value: &Value, limits: Limits) -> Result<(), Error> {
        self.encoded(value, limits).map(|_| ())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum AxisDefinition {
    Static {
        value_type: AxisValueType,
        values: Vec<Value>,
    },
    Dynamic {
        membership_revision_id: String,
    },
}

impl AxisDefinition {
    pub fn validate(&self, limits: Limits) -> Result<(), Error> {
        match self {
            Self::Static { value_type, values } => {
                validate_values(*value_type, values, limits).map(|_| ())
            }
            Self::Dynamic {
                membership_revision_id,
            } => asset::content_ref(membership_revision_id, "partition_membership"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MembershipRevision {
    pub axis: String,
    pub value_type: AxisValueType,
    pub previous_revision_id: Option<String>,
    pub active_values: Vec<Value>,
    pub retired_values: Vec<Value>,
}

fn values_shape(count: usize) -> Result<usize, Error> {
    count.checked_mul(3).ok_or(Error("RESOURCE_LIMIT"))
}

fn validate_values(
    kind: AxisValueType,
    values: &[Value],
    limits: Limits,
) -> Result<Vec<Vec<u8>>, Error> {
    limits.validate()?;
    if values_shape(values.len())?
        .checked_add(1)
        .ok_or(Error("RESOURCE_LIMIT"))?
        > limits.nodes
        || (!values.is_empty() && limits.depth < 2)
    {
        return Err(Error("RESOURCE_LIMIT"));
    }
    for value in values {
        kind.check_shape(value)?;
    }
    admit(
        &values,
        values_shape(values.len())?
            .checked_add(1)
            .ok_or(Error("RESOURCE_LIMIT"))?,
        if values.is_empty() { 0 } else { 2 },
        limits,
    )?;
    let mut encoded_values: Vec<Vec<u8>> = Vec::with_capacity(values.len());
    for value in values {
        let encoded = kind.encoded(value, limits)?;
        if encoded_values.last().is_some_and(|p| p >= &encoded) {
            return Err(Error("NONCANONICAL_AXIS_MEMBERS"));
        }
        encoded_values.push(encoded);
    }
    Ok(encoded_values)
}

impl MembershipRevision {
    pub fn validate_with_meter(
        &self,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<(), Error> {
        limits.validate()?;
        let count = self
            .active_values
            .len()
            .checked_add(self.retired_values.len())
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if values_shape(count)?
            .checked_add(6)
            .ok_or(Error("RESOURCE_LIMIT"))?
            > limits.nodes
            || (count > 0 && limits.depth < 3)
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        charge(
            self.axis
                .len()
                .checked_mul(12)
                .and_then(|n| n.checked_add(256))
                .and_then(|n| {
                    n.checked_add(self.previous_revision_id.as_ref().map_or(0, String::len))
                })
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        for value in self.active_values.iter().chain(&self.retired_values) {
            charge(1)?;
            let text = match value["tag"].as_str() {
                Some("text") => value["value"].as_str(),
                Some("int") => value["decimal"].as_str(),
                Some("bool") => Some("false"),
                _ => return Err(Error("PARTITION_AXIS_TYPE_MISMATCH")),
            }
            .ok_or(Error("PARTITION_AXIS_TYPE_MISMATCH"))?;
            charge(
                text.len()
                    // Whole DTO and set admission, retained scalar encoding,
                    // and the disjoint-set comparison are separate work.
                    .checked_mul(24)
                    .and_then(|n| n.checked_add(128))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            self.value_type.check_shape(value)?;
        }
        self.validate(limits)
    }
    pub fn validate(&self, limits: Limits) -> Result<(), Error> {
        let count = self
            .active_values
            .len()
            .checked_add(self.retired_values.len())
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if values_shape(count)?
            .checked_add(6)
            .ok_or(Error("RESOURCE_LIMIT"))?
            > limits.nodes
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        for value in self.active_values.iter().chain(&self.retired_values) {
            self.value_type.check_shape(value)?;
        }
        admit(
            self,
            values_shape(count)?
                .checked_add(6)
                .ok_or(Error("RESOURCE_LIMIT"))?,
            if count == 0 { 1 } else { 3 },
            limits,
        )?;
        asset::identifier(&self.axis, limits)?;
        if let Some(id) = &self.previous_revision_id {
            asset::content_ref(id, "partition_membership")?;
        }
        // Encode each scalar once. Re-encoding a large stationary head for
        // every advance of the other list would multiply work unnecessarily.
        let active = validate_values(self.value_type, &self.active_values, limits)?;
        let retired = validate_values(self.value_type, &self.retired_values, limits)?;
        let (mut a, mut r) = (0, 0);
        while a < active.len() && r < retired.len() {
            match active[a].cmp(&retired[r]) {
                std::cmp::Ordering::Equal => return Err(Error("OVERLAPPING_AXIS_MEMBERSHIP")),
                std::cmp::Ordering::Less => a += 1,
                std::cmp::Ordering::Greater => r += 1,
            }
        }
        Ok(())
    }
}

/// A bounded canonical scalar set prepared only after admitting genuine encoded
/// allocation, growth and comparisons through the caller's operation callback.
pub struct CanonicalAxisSet {
    kind: AxisValueType,
    values: Vec<Vec<u8>>,
}

fn encode_scalar(
    value: &Value,
    kind: AxisValueType,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Vec<u8>, Error> {
    charge(1)?;
    let text = match value["tag"].as_str() {
        Some("text") => value["value"].as_str(),
        Some("int") => value["decimal"].as_str(),
        Some("bool") => Some("false"),
        _ => return Err(Error("PARTITION_AXIS_TYPE_MISMATCH")),
    }
    .ok_or(Error("PARTITION_AXIS_TYPE_MISMATCH"))?;
    charge(
        text.len()
            .checked_mul(6)
            .and_then(|n| n.checked_add(128))
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    kind.encoded(value, limits)
}

impl CanonicalAxisSet {
    pub fn prepare(
        kind: AxisValueType,
        values: &[Value],
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        limits.validate()?;
        if limits.bytes < 2 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if values_shape(values.len())?
            .checked_add(1)
            .ok_or(Error("RESOURCE_LIMIT"))?
            > limits.nodes
            || (!values.is_empty() && limits.depth < 2)
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut result: Vec<Vec<u8>> = Vec::new();
        let mut encoded_bytes = 2usize;
        for value in values {
            let encoded = encode_scalar(value, kind, limits, charge)?;
            encoded_bytes = encoded_bytes
                .checked_add(encoded.len())
                .and_then(|n| n.checked_add(usize::from(!result.is_empty())))
                .filter(|n| *n <= limits.bytes)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            if let Some(previous) = result.last() {
                charge(previous.len() + encoded.len() + 1)?;
                if previous >= &encoded {
                    return Err(Error("NONCANONICAL_AXIS_MEMBERS"));
                }
            }
            charge(
                32 + if result.len() == result.capacity() {
                    result.len() * std::mem::size_of::<Vec<u8>>()
                } else {
                    0
                },
            )?;
            result.push(encoded);
        }
        Ok(Self {
            kind,
            values: result,
        })
    }
    pub fn contains(
        &self,
        value: &Value,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<bool, Error> {
        let encoded = encode_scalar(value, self.kind, limits, charge)?;
        let (mut low, mut high) = (0, self.values.len());
        while low < high {
            let middle = low + (high - low) / 2;
            charge(self.values[middle].len() + encoded.len() + 2)?;
            match self.values[middle].cmp(&encoded) {
                std::cmp::Ordering::Equal => return Ok(true),
                std::cmp::Ordering::Less => low = middle + 1,
                std::cmp::Ordering::Greater => high = middle,
            }
        }
        Ok(false)
    }
}

pub struct PinnedMembership {
    id: String,
    revision: MembershipRevision,
}

impl PinnedMembership {
    pub fn from_record(record: &Value, limits: Limits) -> Result<Self, Error> {
        let AssetPayload::Membership(revision) = asset::parse_record(record, limits)? else {
            return Err(Error("PARTITION_MEMBERSHIP_REQUIRED"));
        };
        Ok(Self {
            id: record["record_id"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?
                .to_owned(),
            revision,
        })
    }
    pub fn id(&self) -> &str {
        &self.id
    }
    pub fn revision(&self) -> &MembershipRevision {
        &self.revision
    }
}
