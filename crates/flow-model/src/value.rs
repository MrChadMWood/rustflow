//! Strict D03 tagged values. Presence is an outer contract, never a null alias.

use crate::{Error, Limits, identity::canonical, json::FieldRead};
use serde_json::{Map, Value};

pub fn exact_fields(map: &Map<String, Value>, fields: &[&str]) -> Result<(), Error> {
    if map.len() != fields.len() || fields.iter().any(|field| !map.contains_key(*field)) {
        return Err(Error("INVALID_FIELDS"));
    }
    Ok(())
}

fn decimal(text: &str) -> bool {
    if text == "0" {
        return true;
    }
    let digits = text.strip_prefix('-').unwrap_or(text).as_bytes();
    !digits.is_empty()
        && (b'1'..=b'9').contains(&digits[0])
        && digits.iter().all(u8::is_ascii_digit)
}

fn base64url(text: &str) -> bool {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    if text.len() % 4 == 1 {
        return false;
    }
    let mut last = 0;
    for byte in text.bytes() {
        let Some(value) = ALPHABET.iter().position(|candidate| *candidate == byte) else {
            return false;
        };
        last = value;
    }
    match text.len() % 4 {
        2 => last & 15 == 0,
        3 => last & 3 == 0,
        _ => true,
    }
}

fn visit_read(
    value: FieldRead<'_>,
    limits: Limits,
    depth: usize,
    left: &mut usize,
) -> Result<(), Error> {
    visit_read_with_meter(value, limits, depth, left, &mut |_| Ok(()))
}

fn visit_read_with_meter(
    value: FieldRead<'_>,
    limits: Limits,
    depth: usize,
    left: &mut usize,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    if depth > limits.depth || *left == 0 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    *left -= 1;
    charge(1)?;
    if value.object_len()?.is_none() {
        return Err(Error("INVALID_VALUE"));
    }
    let tag = value
        .member("tag")?
        .ok_or(Error("INVALID_VALUE"))?
        .text(Error("INVALID_VALUE"))?;
    let field = match tag.as_ref() {
        "null" => {
            return value.exact_fields(&["tag"]);
        }
        "bool" | "text" => "value",
        "int" => "decimal",
        "f64" => "bits",
        "bytes" => "base64url",
        "list" => "items",
        "map" => "entries",
        _ => return Err(Error("INVALID_VALUE")),
    };
    value.exact_fields(&["tag", field])?;
    let item = value.member(field)?.ok_or(Error("INVALID_FIELDS"))?;
    if let Some(text) = item.as_value().and_then(Value::as_str) {
        charge(text.len())?;
    }
    let valid = match tag.as_ref() {
        "bool" => item.is_boolean(),
        "text" => item.is_string(),
        "int" => item.text(Error("INVALID_VALUE")).is_ok_and(|s| {
            s.strip_prefix('-').unwrap_or(&s).len() <= limits.integer_digits && decimal(&s)
        }),
        "f64" => item.text(Error("INVALID_VALUE")).is_ok_and(|s| {
            s.len() == 16
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                && u64::from_str_radix(&s, 16).is_ok_and(|bits| f64::from_bits(bits).is_finite())
        }),
        "bytes" => item
            .text(Error("INVALID_VALUE"))
            .is_ok_and(|text| base64url(&text)),
        "list" => {
            if item.array_len()?.is_none() {
                return Err(Error("INVALID_VALUE"));
            }
            item.visit_array(&mut |_, value| {
                visit_read_with_meter(value, limits, depth + 1, left, charge)
            })?;
            true
        }
        "map" => {
            if item.object_len()?.is_none() {
                return Err(Error("INVALID_VALUE"));
            }
            // The adapter visits in Value's Rust string order, not UTF16 wire order.
            item.visit_object(&mut |key, value| {
                charge(key.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
                visit_read_with_meter(value, limits, depth + 1, left, charge)
            })?;
            true
        }
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(Error("INVALID_VALUE"))
    }
}

pub fn validate(value: &Value, limits: Limits) -> Result<(), Error> {
    validate_read(FieldRead::Value(value), limits)
}

/// Owned-DATA composition seam; no new allowance is created. Original tagged
/// semantics still precede encoding, and callers supply the shared invocation gate.
pub(crate) fn validate_with_meter(
    value: &Value,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    canonical_bytes_with_meter(value, limits, charge).map(|_| ())
}

pub(crate) fn canonical_bytes_with_meter(
    value: &Value,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Vec<u8>, Error> {
    limits.validate()?;
    let mut remaining_nodes = limits.nodes;
    visit_read_with_meter(
        FieldRead::Value(value),
        limits,
        0,
        &mut remaining_nodes,
        charge,
    )?;
    crate::identity::canonical_with_meter(value, limits, charge)
}

/// Validate either representation with the owned API's semantic-before-encoding order.
/// Source canonicality is not a substitute for the current encoding limits.
pub fn validate_read(value: FieldRead<'_>, limits: Limits) -> Result<(), Error> {
    limits.validate()?;
    let mut left = limits.nodes;
    visit_read(value, limits, 0, &mut left)?;
    value.canonical_bytes(limits).map(|_| ())
}

/// Validate the tagged value and retain its admitted canonical representation,
/// avoiding a second serialization for consumers that actually need the bytes.
pub fn canonical_bytes(value: &Value, limits: Limits) -> Result<Vec<u8>, Error> {
    limits.validate()?;
    let mut left = limits.nodes;
    visit_read(FieldRead::Value(value), limits, 0, &mut left)?;
    canonical(value, limits)
}

/// Validate canonical bytes of the same closed tagged grammar as [`validate`],
/// without constructing candidate containers. Both structural and tagged-semantic
/// limits apply. Invalid/noncanonical bytes are a different input domain: error
/// categories and ordering need not match the owned-Value API (which checks tagged
/// semantics before encoding). Acceptance of canonical bytes at equal bounds does.
/// This establishes no native authority or aggregate memory/work guarantee.
pub fn validate_canonical(raw: &[u8], limits: Limits) -> Result<(), Error> {
    let value = FieldRead::canonical(raw, limits)?;
    let mut left = limits.nodes;
    visit_read(value, limits, 0, &mut left)
}
