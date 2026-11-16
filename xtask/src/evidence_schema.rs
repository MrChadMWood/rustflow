//! Finite evaluator for the unchanged embedded qualification-record schema.
//! Schemas are compiled local authority, never loaded from receipt-controlled URIs.
use flow_model::Error;
use serde_json::Value;

pub const SCHEMA: &str = include_str!(
    "../../docs/baseline/authority/trs/validation/qualification-record_FINAL.schema.json"
);
pub fn schema_sha256() -> String {
    flow_model::identity::blob_digest(SCHEMA.as_bytes())[7..].to_owned()
}
fn invalid<T>() -> Result<T, Error> {
    Err(Error("INVALID_EVIDENCE"))
}
fn hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
fn identifier(value: &str, prefix: &[u8]) -> bool {
    let b = value.as_bytes();
    b.len() == 10
        && &b[..3] == prefix
        && b[3..6].iter().all(u8::is_ascii_uppercase)
        && b[6] == b'-'
        && b[7..].iter().all(u8::is_ascii_digit)
}
fn pattern(value: &str, pattern: &str) -> Result<bool, Error> {
    Ok(match pattern {
        "\\S" => value
            .chars()
            .any(|c| !c.is_whitespace() && !('\u{1c}'..='\u{1f}').contains(&c)),
        "^[0-9a-f]{64}$" => hex(value),
        "^LF-[A-Z]{3}-[0-9]{3}$" => identifier(value, b"LF-"),
        "^VT-[A-Z]{3}-[0-9]{3}$" => identifier(value, b"VT-"),
        _ => return Err(Error("UNSUPPORTED_EVIDENCE_SCHEMA")),
    })
}
pub fn datetime(text: &str) -> bool {
    let b = text.as_bytes();
    if b.len() < 20
        || !text.is_ascii()
        || b[4] != b'-'
        || b[7] != b'-'
        || !matches!(b[10], b'T' | b't')
        || b[13] != b':'
        || b[16] != b':'
    {
        return false;
    }
    let number = |start: usize, end: usize| -> Option<u32> {
        let s = &text[start..end];
        s.bytes()
            .all(|c| c.is_ascii_digit())
            .then(|| s.parse().ok())
            .flatten()
    };
    let Some(year) = number(0, 4) else {
        return false;
    };
    let Some(month) = number(5, 7) else {
        return false;
    };
    let Some(day) = number(8, 10) else {
        return false;
    };
    let Some(hour) = number(11, 13) else {
        return false;
    };
    let Some(minute) = number(14, 16) else {
        return false;
    };
    let Some(second) = number(17, 19) else {
        return false;
    };
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if leap {
                29
            } else {
                28
            }
        }
        _ => return false,
    };
    if year == 0 || day == 0 || day > days || hour > 23 || minute > 59 || second > 59 {
        return false;
    }
    let mut cursor = 19;
    if b.get(cursor) == Some(&b'.') {
        cursor += 1;
        let start = cursor;
        while b.get(cursor).is_some_and(u8::is_ascii_digit) {
            cursor += 1;
        }
        if cursor == start {
            return false;
        }
    }
    match b.get(cursor) {
        Some(b'Z' | b'z') => cursor + 1 == b.len(),
        Some(b'+' | b'-') if cursor + 6 == b.len() && b[cursor + 3] == b':' => {
            number(cursor + 1, cursor + 3).is_some_and(|n| n <= 23)
                && number(cursor + 4, cursor + 6).is_some_and(|n| n <= 59)
        }
        _ => false,
    }
}

fn check(value: &Value, schema: &Value, left: &mut usize) -> Result<(), Error> {
    *left = left.checked_sub(1).ok_or(Error("RESOURCE_LIMIT"))?;
    if schema == &Value::Bool(true) {
        return Ok(());
    }
    if schema == &Value::Bool(false) {
        return invalid();
    }
    let map = schema
        .as_object()
        .ok_or(Error("UNSUPPORTED_EVIDENCE_SCHEMA"))?;
    if map.keys().any(|key| {
        ![
            "$schema",
            "title",
            "type",
            "additionalProperties",
            "required",
            "properties",
            "minLength",
            "pattern",
            "const",
            "enum",
            "anyOf",
            "format",
            "maxItems",
            "minItems",
            "items",
            "minimum",
            "allOf",
            "if",
            "then",
        ]
        .contains(&key.as_str())
    }) {
        return Err(Error("UNSUPPORTED_EVIDENCE_SCHEMA"));
    }
    if schema
        .get("const")
        .is_some_and(|expected| expected != value)
        || schema
            .get("enum")
            .and_then(Value::as_array)
            .is_some_and(|items| !items.contains(value))
    {
        return invalid();
    }
    if let Some(kind) = schema["type"].as_str() {
        let valid = match kind {
            "object" => value.is_object(),
            "array" => value.is_array(),
            "string" => value.is_string(),
            "boolean" => value.is_boolean(),
            "null" => value.is_null(),
            "integer" => value.as_i64().is_some() || value.as_u64().is_some(),
            _ => return Err(Error("UNSUPPORTED_EVIDENCE_SCHEMA")),
        };
        if !valid {
            return invalid();
        }
    }
    if let Some(branches) = schema["anyOf"].as_array() {
        let mut matched = false;
        for branch in branches {
            match check(value, branch, left) {
                Ok(()) => matched = true,
                Err(Error("INVALID_EVIDENCE")) => (),
                Err(error) => return Err(error),
            }
        }
        if !matched {
            return invalid();
        }
    }
    if let Some(fields) = value.as_object() {
        if let Some(required) = schema["required"].as_array() {
            for key in required {
                if !fields.contains_key(key.as_str().ok_or(Error("UNSUPPORTED_EVIDENCE_SCHEMA"))?) {
                    return invalid();
                }
            }
        }
        for (key, item) in fields {
            if let Some(child) = schema["properties"].get(key) {
                check(item, child, left)?;
            } else if let Some(additional) = schema.get("additionalProperties") {
                check(item, additional, left)?;
            }
        }
    }
    if let Some(items) = value.as_array() {
        if schema["minItems"]
            .as_u64()
            .is_some_and(|n| (items.len() as u64) < n)
            || schema["maxItems"]
                .as_u64()
                .is_some_and(|n| (items.len() as u64) > n)
        {
            return invalid();
        }
        if let Some(child) = schema.get("items") {
            for item in items {
                check(item, child, left)?;
            }
        }
    }
    if let Some(text) = value.as_str() {
        if schema["minLength"]
            .as_u64()
            .is_some_and(|n| (text.chars().count() as u64) < n)
        {
            return invalid();
        }
        if let Some(regex) = schema["pattern"].as_str()
            && !pattern(text, regex)?
        {
            return invalid();
        }
        if let Some(format) = schema["format"].as_str() {
            if format != "date-time" {
                return Err(Error("UNSUPPORTED_EVIDENCE_SCHEMA"));
            }
            if !datetime(text) {
                return invalid();
            }
        }
    }
    if let Some(minimum) = schema["minimum"].as_u64()
        && value.as_u64().is_none_or(|n| n < minimum)
    {
        return invalid();
    }
    if let Some(branches) = schema["allOf"].as_array() {
        for branch in branches {
            check(value, branch, left)?;
        }
    }
    if let Some(condition) = schema.get("if") {
        match check(value, condition, left) {
            Ok(()) => {
                if let Some(then) = schema.get("then") {
                    check(value, then, left)?;
                }
            }
            Err(Error("INVALID_EVIDENCE")) => (),
            Err(error) => return Err(error),
        }
    }
    Ok(())
}
pub fn validate(value: &Value) -> Result<(), Error> {
    let schema: Value =
        serde_json::from_str(SCHEMA).map_err(|_| Error("UNSUPPORTED_EVIDENCE_SCHEMA"))?;
    if schema["properties"]["schema_version"]["const"] != "1.1-final" {
        return Err(Error("UNSUPPORTED_EVIDENCE_SCHEMA"));
    }
    check(value, &schema, &mut 1_000_000)
}
