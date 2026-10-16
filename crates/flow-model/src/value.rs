//! Strict D03 tagged values. Presence is an outer contract, never a null alias.

use crate::{Error, Limits, identity::canonical};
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

fn visit(value: &Value, limits: Limits, depth: usize, left: &mut usize) -> Result<(), Error> {
    if depth > limits.depth || *left == 0 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    *left -= 1;
    let map = value.as_object().ok_or(Error("INVALID_VALUE"))?;
    let tag = map
        .get("tag")
        .and_then(Value::as_str)
        .ok_or(Error("INVALID_VALUE"))?;
    let field = match tag {
        "null" => {
            return exact_fields(map, &["tag"]);
        }
        "bool" | "text" => "value",
        "int" => "decimal",
        "f64" => "bits",
        "bytes" => "base64url",
        "list" => "items",
        "map" => "entries",
        _ => return Err(Error("INVALID_VALUE")),
    };
    exact_fields(map, &["tag", field])?;
    let item = &map[field];
    let valid = match tag {
        "bool" => item.is_boolean(),
        "text" => item.is_string(),
        "int" => item.as_str().is_some_and(|s| {
            s.strip_prefix('-').unwrap_or(s).len() <= limits.integer_digits && decimal(s)
        }),
        "f64" => item.as_str().is_some_and(|s| {
            s.len() == 16
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                && u64::from_str_radix(s, 16).is_ok_and(|bits| f64::from_bits(bits).is_finite())
        }),
        "bytes" => item.as_str().is_some_and(base64url),
        "list" => {
            let values = item.as_array().ok_or(Error("INVALID_VALUE"))?;
            for value in values {
                visit(value, limits, depth + 1, left)?;
            }
            true
        }
        "map" => {
            let values = item.as_object().ok_or(Error("INVALID_VALUE"))?;
            for value in values.values() {
                visit(value, limits, depth + 1, left)?;
            }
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
    limits.validate()?;
    let mut left = limits.nodes;
    visit(value, limits, 0, &mut left)?;
    canonical(value, limits)?;
    Ok(())
}
