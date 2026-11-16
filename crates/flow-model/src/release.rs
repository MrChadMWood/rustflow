//! Versioned canonical publication-map records. No acceptance or I/O authority.
use crate::{
    Error, Limits,
    asset::{self, DeploymentScope, PartitionCoordinate},
    identity, value, worker,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub const FORMAT: &str = "ASSET_RADIX_V1";
pub const DOMAINS: &[&str] = &["asset_coordinate", "publication_node", "publication_root"];

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssetCoordinate {
    pub asset_key_id: String,
    pub scope: DeploymentScope,
    pub partition: Option<PartitionCoordinate>,
}
impl AssetCoordinate {
    pub fn validate(&self, limits: Limits) -> Result<(), Error> {
        asset::content_ref(&self.asset_key_id, "asset_key")?;
        self.scope.validate(limits)?;
        asset::partition(&self.partition, limits)?;
        identity::canonical(&serialized(self)?, limits)?;
        Ok(())
    }
    pub fn id(&self, limits: Limits) -> Result<String, Error> {
        self.validate(limits)?;
        identity::content_id("asset_coordinate", &serialized(self)?, limits)
    }
    pub fn key(&self, limits: Limits) -> Result<Vec<u8>, Error> {
        self.validate(limits)?;
        let fields = [
            self.asset_key_id.as_bytes().to_vec(),
            identity::canonical(&serialized(&self.scope)?, limits)?,
            identity::canonical(&serialized(&self.partition)?, limits)?,
        ];
        let size = fields
            .iter()
            .try_fold(1usize, |size, field| {
                size.checked_add(8)?.checked_add(field.len())
            })
            .filter(|size| {
                *size <= limits.bytes
                    && size
                        .checked_mul(8)
                        .is_some_and(|bits| bits <= u32::MAX as usize)
            })
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let mut key = Vec::with_capacity(size);
        key.push(1);
        for field in fields {
            key.extend_from_slice(
                &u64::try_from(field.len())
                    .map_err(|_| Error("RESOURCE_LIMIT"))?
                    .to_be_bytes(),
            );
            key.extend_from_slice(&field);
        }
        Ok(key)
    }
    pub fn record(&self, limits: Limits) -> Result<Value, Error> {
        self.validate(limits)?;
        envelope("asset_coordinate", &serialized(self)?, limits)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublishedBinding {
    pub coordinate: AssetCoordinate,
    pub asset_binding_id: String,
    pub materialization_id: String,
    pub result_id: String,
}
impl PublishedBinding {
    pub fn validate(&self, limits: Limits) -> Result<(), Error> {
        self.coordinate.validate(limits)?;
        for (id, domain) in [
            (&self.asset_binding_id, "asset_binding"),
            (&self.materialization_id, "materialization"),
            (&self.result_id, "result"),
        ] {
            asset::content_ref(id, domain)?;
        }
        identity::canonical(&serialized(self)?, limits)?;
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum PublicationNode {
    #[serde(rename = "LEAF_V1")]
    Leaf { binding: PublishedBinding },
    #[serde(rename = "BRANCH_V1")]
    Branch {
        bit: u32,
        prefix_hex: String,
        zero: String,
        one: String,
        entries: String,
    },
}
impl PublicationNode {
    pub fn validate(&self, limits: Limits) -> Result<(), Error> {
        identity::canonical(&serialized(self)?, limits)?;
        match self {
            Self::Leaf { binding } => binding.validate(limits),
            Self::Branch {
                bit,
                prefix_hex,
                zero,
                one,
                entries,
            } => {
                asset::content_ref(zero, "publication_node")?;
                asset::content_ref(one, "publication_node")?;
                if zero == one || worker::unsigned(entries)? < 2 {
                    return Err(Error("NONCANONICAL_PUBLICATION_NODE"));
                }
                let prefix = decode_hex(prefix_hex)?;
                let bits = usize::try_from(*bit).map_err(|_| Error("RESOURCE_LIMIT"))?;
                if prefix.len() != bits.div_ceil(8) {
                    return Err(Error("INVALID_RADIX_PREFIX"));
                }
                let used = bits % 8;
                if used != 0
                    && prefix
                        .last()
                        .is_none_or(|byte| byte & ((1u8 << (8 - used)) - 1) != 0)
                {
                    return Err(Error("INVALID_RADIX_PREFIX"));
                }
                Ok(())
            }
        }
    }
    pub fn count(&self) -> Result<u64, Error> {
        match self {
            Self::Leaf { .. } => Ok(1),
            Self::Branch { entries, .. } => worker::unsigned(entries),
        }
    }
    pub fn record(&self, limits: Limits) -> Result<Value, Error> {
        self.validate(limits)?;
        envelope("publication_node", &serialized(self)?, limits)
    }
    pub fn id(&self, limits: Limits) -> Result<String, Error> {
        self.validate(limits)?;
        identity::content_id("publication_node", &serialized(self)?, limits)
    }
    pub fn prefix(&self, limits: Limits) -> Result<(Vec<u8>, u32), Error> {
        self.validate(limits)?;
        match self {
            Self::Leaf { binding } => {
                let key = binding.coordinate.key(limits)?;
                let bits = u32::try_from(key.len().checked_mul(8).ok_or(Error("RESOURCE_LIMIT"))?)
                    .map_err(|_| Error("RESOURCE_LIMIT"))?;
                Ok((key, bits))
            }
            Self::Branch {
                bit, prefix_hex, ..
            } => Ok((decode_hex(prefix_hex)?, *bit)),
        }
    }
    pub fn validate_children(
        &self,
        zero_child: &Self,
        one_child: &Self,
        limits: Limits,
    ) -> Result<(), Error> {
        self.validate(limits)?;
        let Self::Branch {
            bit,
            prefix_hex,
            zero,
            one,
            entries,
        } = self
        else {
            return Err(Error("INVALID_PUBLICATION_NODE"));
        };
        let prefix = decode_hex(prefix_hex)?;
        for (child, id, side) in [(zero_child, zero, false), (one_child, one, true)] {
            if child.id(limits)? != *id {
                return Err(Error("PUBLICATION_CHILD_MISMATCH"));
            }
            let (child_prefix, child_bits) = child.prefix(limits)?;
            if child_bits <= *bit
                || !has_prefix(&child_prefix, &prefix, *bit)?
                || bit_at(&child_prefix, *bit)? != side
            {
                return Err(Error("NONCANONICAL_PUBLICATION_NODE"));
            }
        }
        if zero_child
            .count()?
            .checked_add(one_child.count()?)
            .ok_or(Error("RESOURCE_LIMIT"))?
            != worker::unsigned(entries)?
        {
            return Err(Error("PUBLICATION_COUNT_MISMATCH"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublicationRoot {
    pub format: String,
    pub node_id: Option<String>,
    pub entry_count: String,
}
impl PublicationRoot {
    pub fn empty() -> Self {
        Self {
            format: FORMAT.to_owned(),
            node_id: None,
            entry_count: "0".to_owned(),
        }
    }
    pub fn validate(&self, limits: Limits) -> Result<(), Error> {
        if self.format != FORMAT {
            return Err(Error("UNSUPPORTED_PUBLICATION_MAP"));
        }
        let count = worker::unsigned(&self.entry_count)?;
        if self.node_id.is_none() != (count == 0) {
            return Err(Error("PUBLICATION_COUNT_MISMATCH"));
        }
        if let Some(id) = &self.node_id {
            asset::content_ref(id, "publication_node")?;
        }
        identity::canonical(&serialized(self)?, limits)?;
        Ok(())
    }
    pub fn record(&self, limits: Limits) -> Result<Value, Error> {
        self.validate(limits)?;
        envelope("publication_root", &serialized(self)?, limits)
    }
    pub fn id(&self, limits: Limits) -> Result<String, Error> {
        self.validate(limits)?;
        identity::content_id("publication_root", &serialized(self)?, limits)
    }
}

fn serialized(value: &impl Serialize) -> Result<Value, Error> {
    serde_json::to_value(value).map_err(|_| Error("INVALID_PUBLICATION_RECORD"))
}
fn envelope(domain: &str, payload: &Value, limits: Limits) -> Result<Value, Error> {
    let record = json!({"schema_version":1,"record_type":domain,"record_id":identity::content_id(domain,payload,limits)?,"payload":payload});
    identity::canonical(&record, limits)?;
    Ok(record)
}
fn decode<T: serde::de::DeserializeOwned + Serialize>(
    payload: &Value,
    limits: Limits,
) -> Result<T, Error> {
    identity::canonical(payload, limits)?;
    let value: T =
        serde_json::from_value(payload.clone()).map_err(|_| Error("INVALID_PUBLICATION_RECORD"))?;
    if serialized(&value)? != *payload {
        return Err(Error("NONCANONICAL_PUBLICATION_RECORD"));
    }
    Ok(value)
}
pub fn parse_node(record: &Value, limits: Limits) -> Result<PublicationNode, Error> {
    validate_envelope(record, "publication_node", limits)?;
    let node: PublicationNode = decode(&record["payload"], limits)?;
    node.validate(limits)?;
    Ok(node)
}
pub fn parse_root(record: &Value, limits: Limits) -> Result<PublicationRoot, Error> {
    validate_envelope(record, "publication_root", limits)?;
    let root: PublicationRoot = decode(&record["payload"], limits)?;
    root.validate(limits)?;
    Ok(root)
}
pub fn validate_record(record: &Value, limits: Limits) -> Result<(), Error> {
    match record["record_type"].as_str() {
        Some("publication_node") => {
            parse_node(record, limits)?;
        }
        Some("publication_root") => {
            parse_root(record, limits)?;
        }
        Some("asset_coordinate") => {
            validate_envelope(record, "asset_coordinate", limits)?;
            let coordinate: AssetCoordinate = decode(&record["payload"], limits)?;
            coordinate.validate(limits)?;
        }
        _ => return Err(Error("INVALID_PUBLICATION_RECORD")),
    }
    Ok(())
}
fn validate_envelope(record: &Value, domain: &str, limits: Limits) -> Result<(), Error> {
    identity::canonical(record, limits)?;
    value::exact_fields(
        record
            .as_object()
            .ok_or(Error("INVALID_PUBLICATION_RECORD"))?,
        &["schema_version", "record_type", "record_id", "payload"],
    )?;
    if record["schema_version"] != 1 || record["record_type"] != domain {
        return Err(Error("UNSUPPORTED_PUBLICATION_RECORD"));
    }
    if record["record_id"] != identity::content_id(domain, &record["payload"], limits)? {
        return Err(Error("IDENTITY_MISMATCH"));
    }
    Ok(())
}

pub fn decode_hex(text: &str) -> Result<Vec<u8>, Error> {
    if !text.len().is_multiple_of(2) {
        return Err(Error("INVALID_RADIX_PREFIX"));
    }
    fn nibble(byte: u8) -> Result<u8, Error> {
        match byte {
            b'0'..=b'9' => Ok(byte - b'0'),
            b'a'..=b'f' => Ok(byte - b'a' + 10),
            _ => Err(Error("INVALID_RADIX_PREFIX")),
        }
    }
    text.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| Ok((nibble(pair[0])? << 4) | nibble(pair[1])?))
        .collect()
}
pub fn bit_at(key: &[u8], bit: u32) -> Result<bool, Error> {
    let bit = usize::try_from(bit).map_err(|_| Error("RESOURCE_LIMIT"))?;
    let byte = key.get(bit / 8).ok_or(Error("INVALID_RADIX_PREFIX"))?;
    Ok(byte & (1u8 << (7 - bit % 8)) != 0)
}
pub fn prefix(key: &[u8], bits: u32) -> Result<Vec<u8>, Error> {
    let bits = usize::try_from(bits).map_err(|_| Error("RESOURCE_LIMIT"))?;
    let mut result = key
        .get(..bits.div_ceil(8))
        .ok_or(Error("INVALID_RADIX_PREFIX"))?
        .to_vec();
    if bits % 8 != 0
        && let Some(last) = result.last_mut()
    {
        *last &= u8::MAX << (8 - bits % 8);
    }
    Ok(result)
}
pub fn has_prefix(key: &[u8], expected: &[u8], bits: u32) -> Result<bool, Error> {
    if key.len().checked_mul(8).is_none_or(|n| n < bits as usize) {
        return Ok(false);
    }
    Ok(prefix(key, bits)? == expected)
}
pub fn first_difference(left: &[u8], right: &[u8]) -> Result<Option<u32>, Error> {
    for (index, (left, right)) in left.iter().zip(right).enumerate() {
        let difference = left ^ right;
        if difference != 0 {
            let base = u32::try_from(index)
                .ok()
                .and_then(|n| n.checked_mul(8))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            return Ok(Some(
                base.checked_add(difference.leading_zeros())
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            ));
        }
    }
    if left.len() != right.len() {
        return Err(Error("NON_PREFIX_FREE_PUBLICATION_KEY"));
    }
    Ok(None)
}
