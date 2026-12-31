//! Pure keyed-row admission. Prepared rows grant no publication or launch rights.
use crate::{Error, Limits, asset, identity, value};
use serde_json::Value;
use unicode_normalization::UnicodeNormalization;

pub struct KeyedRowContract {
    inputs: Vec<String>,
    key_bytes: usize,
    limits: Limits,
    value_limits: Limits,
}

#[derive(PartialEq, Eq)]
pub struct PreparedKeyedRow {
    key: Vec<u8>,
    row: Vec<u8>,
}

impl std::fmt::Debug for PreparedKeyedRow {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PreparedKeyedRow")
            .field("key_bytes", &self.key.len())
            .field("row_bytes", &self.row.len())
            .finish()
    }
}

impl PreparedKeyedRow {
    pub fn canonical_key(&self) -> &[u8] {
        &self.key
    }
    pub fn canonical_row(&self) -> &[u8] {
        &self.row
    }
}

impl KeyedRowContract {
    pub fn new(inputs: &[String], key_bytes: usize, limits: Limits) -> Result<Self, Error> {
        Self::with_value_limits(inputs, key_bytes, limits, limits)
    }

    /// Row-document and inline-data limits are separate admission boundaries.
    pub fn with_value_limits(
        inputs: &[String],
        key_bytes: usize,
        limits: Limits,
        value_limits: Limits,
    ) -> Result<Self, Error> {
        limits.validate()?;
        value_limits.validate()?;
        if key_bytes == 0 || inputs.len() > limits.nodes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut names = std::collections::BTreeSet::new();
        let mut bytes = 0usize;
        for name in inputs {
            bytes = bytes
                .checked_add(name.len())
                .ok_or(Error("RESOURCE_LIMIT"))?;
            if bytes > limits.bytes {
                return Err(Error("RESOURCE_LIMIT"));
            }
            asset::identifier(name, limits)?;
            if !names.insert(name) {
                return Err(Error("DUPLICATE_INPUT"));
            }
        }
        Ok(Self {
            inputs: inputs.to_vec(),
            key_bytes,
            limits,
            value_limits,
        })
    }

    pub fn prepare(
        &self,
        row: &Value,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<PreparedKeyedRow, Error> {
        self.prepare_with(row, charge, |input| {
            value::canonical_bytes(input, self.value_limits).map(drop)
        })
    }

    /// The stock managed JSON return carries ordinary structural JSON values.
    pub(crate) fn prepare_json(&self, row: &Value) -> Result<PreparedKeyedRow, Error> {
        self.prepare_with(row, &mut |_| Ok(()), |input| {
            identity::canonical(input, self.value_limits).map(drop)
        })
    }

    fn prepare_with(
        &self,
        row: &Value,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
        validate_input: impl Fn(&Value) -> Result<(), Error>,
    ) -> Result<PreparedKeyedRow, Error> {
        // Charge bounded traversal before canonicalization or normalization.
        let mut left = self.limits.nodes;
        visit(row, self.limits, 0, &mut left, charge)?;
        let object = row.as_object().ok_or(Error("INVALID_EXPANSION_ROW"))?;
        value::exact_fields(object, &["key", "inputs"])?;
        let key = object["key"]
            .as_str()
            .ok_or(Error("INVALID_EXPANSION_KEY"))?;
        if key.len() > self.key_bytes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let inputs = object["inputs"]
            .as_object()
            .ok_or(Error("INVALID_EXPANSION_INPUTS"))?;
        if inputs.len() != self.inputs.len() {
            return Err(Error("INVALID_EXPANSION_INPUTS"));
        }
        for name in &self.inputs {
            charge(1)?;
            validate_input(inputs.get(name).ok_or(Error("INVALID_EXPANSION_INPUTS"))?)?;
        }
        let mut normalized = String::new();
        for scalar in key.nfc() {
            charge(scalar.len_utf8())?;
            if normalized
                .len()
                .checked_add(scalar.len_utf8())
                .is_none_or(|n| n > self.key_bytes)
            {
                return Err(Error("RESOURCE_LIMIT"));
            }
            normalized.push(scalar);
        }
        let canonical = identity::canonical(row, self.limits)?;
        Ok(PreparedKeyedRow {
            key: normalized.into_bytes(),
            row: canonical,
        })
    }
}

fn visit(
    value: &Value,
    limits: Limits,
    depth: usize,
    left: &mut usize,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    if depth > limits.depth || *left == 0 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    charge(1)?;
    *left -= 1;
    match value {
        Value::String(text) => charge(text.len())?,
        Value::Array(items) => {
            for item in items {
                visit(item, limits, depth + 1, left, charge)?;
            }
        }
        Value::Object(items) => {
            for (key, item) in items {
                charge(key.len())?;
                visit(item, limits, depth + 1, left, charge)?;
            }
        }
        _ => (),
    }
    Ok(())
}

/// `text` in Unicode normalization form C: the form an expansion key is
/// compared and identified in.
pub fn nfc(text: &str) -> String {
    text.nfc().collect()
}
