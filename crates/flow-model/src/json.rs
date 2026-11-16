//! Restricted structural JSON: exact integers, duplicate rejection and bounded
//! recursion/work before growing the corresponding object or array.

use crate::{Error, Limits};
use serde::de::{DeserializeSeed, Error as _, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Number, Value};
use std::fmt;

mod canonical;
mod field_read;
pub use canonical::{
    canonical_equals_value, canonical_object_members, validate_canonical,
    visit_canonical_array_elements, visit_canonical_object_members,
};
pub use field_read::{CanonicalSlice, FieldRead, indexed_equals, indexed_matches, optional_equals};

mod structural;
pub use structural::{
    StructuralField, StructuralStats, inspect, inspect_object_paths, inspect_root_members,
    inspect_with_object_member, validate, validate_with_object_member,
};

struct Seed<'a> {
    remaining: &'a mut usize,
    depth: usize,
    max_depth: usize,
    object_member: Option<&'a str>,
    require_object: bool,
}

#[cfg(test)]
thread_local! {
    pub(crate) static SEED_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl<'de> DeserializeSeed<'de> for Seed<'_> {
    type Value = Value;

    fn deserialize<D: serde::Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        if self.depth > self.max_depth || *self.remaining == 0 {
            return Err(D::Error::custom("RESOURCE_LIMIT"));
        }
        *self.remaining -= 1;
        #[cfg(test)]
        SEED_VISITS.with(|visits| visits.set(visits.get() + 1));
        if self.require_object {
            deserializer.deserialize_map(self)
        } else {
            deserializer.deserialize_any(self)
        }
    }
}

impl Seed<'_> {
    fn child(&mut self) -> Seed<'_> {
        Seed {
            remaining: self.remaining,
            depth: self.depth + 1,
            max_depth: self.max_depth,
            object_member: None,
            require_object: false,
        }
    }
}

impl<'de> Visitor<'de> for Seed<'_> {
    type Value = Value;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("bounded structural JSON with typed data numbers")
    }
    fn visit_unit<E: serde::de::Error>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_bool<E: serde::de::Error>(self, value: bool) -> Result<Value, E> {
        Ok(Value::Bool(value))
    }
    fn visit_i64<E: serde::de::Error>(self, value: i64) -> Result<Value, E> {
        if value.unsigned_abs() > (1 << 53) - 1 {
            return Err(E::custom("STRUCTURAL_NUMBER_RANGE"));
        }
        Ok(Value::Number(Number::from(value)))
    }
    fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<Value, E> {
        if value > (1 << 53) - 1 {
            return Err(E::custom("STRUCTURAL_NUMBER_RANGE"));
        }
        Ok(Value::Number(Number::from(value)))
    }
    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<Value, E> {
        Err(E::custom("STRUCTURAL_FLOAT_FORBIDDEN"))
    }
    fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Value, E> {
        Ok(Value::String(value.to_owned()))
    }
    fn visit_string<E: serde::de::Error>(self, value: String) -> Result<Value, E> {
        Ok(Value::String(value))
    }
    fn visit_seq<A: SeqAccess<'de>>(mut self, mut sequence: A) -> Result<Value, A::Error> {
        let mut values = Vec::new();
        while let Some(value) = sequence.next_element_seed(self.child())? {
            values.push(value);
        }
        Ok(Value::Array(values))
    }
    fn visit_map<A: MapAccess<'de>>(mut self, mut map: A) -> Result<Value, A::Error> {
        let mut values = Map::new();
        let mut required_seen = self.object_member.is_none();
        while let Some(key) = map.next_key::<String>()? {
            if values.contains_key(&key) {
                return Err(A::Error::custom("DUPLICATE_KEY"));
            }
            let required = self.object_member == Some(key.as_str());
            let mut child = self.child();
            child.require_object = required;
            let value = map.next_value_seed(child)?;
            required_seen |= required;
            values.insert(key, value);
        }
        if !required_seen {
            return Err(A::Error::custom("OBJECT_MEMBER_REQUIRED"));
        }
        Ok(Value::Object(values))
    }
}

pub fn parse(raw: &[u8], limits: Limits) -> Result<Value, Error> {
    parse_with_member(raw, limits, None)
}

/// Parse a complete root object whose named member must itself be an object.
/// A wrong member type is rejected before materializing that container. All
/// accepted fields still undergo the ordinary strict JSON grammar and limits.
/// This establishes structural shape only, never a domain's authority.
pub fn parse_with_object_member(raw: &[u8], limits: Limits, member: &str) -> Result<Value, Error> {
    parse_with_member(raw, limits, Some(member))
}

fn parse_with_member(raw: &[u8], limits: Limits, member: Option<&str>) -> Result<Value, Error> {
    limits.validate()?;
    if raw.len() > limits.bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut decoder = serde_json::Deserializer::from_slice(raw);
    let mut remaining = limits.nodes;
    let seed = Seed {
        remaining: &mut remaining,
        depth: 0,
        max_depth: limits.depth,
        object_member: member,
        require_object: member.is_some(),
    };
    let result = seed.deserialize(&mut decoder).map_err(|error| {
        let text = error.to_string();
        if text.contains("RESOURCE_LIMIT") || text.contains("recursion limit") {
            Error("RESOURCE_LIMIT")
        } else if text.contains("DUPLICATE_KEY") {
            Error("DUPLICATE_KEY")
        } else {
            Error("INVALID_JSON")
        }
    })?;
    decoder.end().map_err(|_| Error("INVALID_JSON"))?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits() -> Limits {
        Limits {
            bytes: 1_048_576,
            depth: 64,
            nodes: 200_000,
            integer_digits: 4096,
        }
    }

    #[test]
    fn object_member_keeps_valid_values_limits_and_strict_grammar() {
        for raw in [
            r#"{"child":{}}"#,
            r#"{"z":null,"child":{"items":[null,true,0,"λ"]}}"#,
            r#"{"child":{"child":[]},"x":false}"#,
            r#"{"child":{},"child":{}}"#,
            r#"{"child":{"x":0,"x":1}}"#,
            r#"{"child":{},"x":0,"y":0,"x":1}"#,
            r#"{"child":{"x":1.5}}"#,
            r#"{"child":{"x":9007199254740992}}"#,
            r#"{"child":{}} trailing"#,
        ] {
            for nodes in [1, 2, 3, 4, 32] {
                for depth in [1, 2, 3, 64] {
                    for bytes in [raw.len(), raw.len() - 1] {
                        let limits = Limits {
                            bytes,
                            nodes,
                            depth,
                            ..limits()
                        };
                        assert_eq!(
                            parse_with_object_member(raw.as_bytes(), limits, "child"),
                            parse(raw.as_bytes(), limits),
                            "{raw} {limits:?}"
                        );
                        assert_eq!(
                            validate_with_object_member(raw.as_bytes(), limits, "child"),
                            parse_with_object_member(raw.as_bytes(), limits, "child").map(|_| ()),
                            "non-tree structural parity: {raw} {limits:?}"
                        );
                        assert_eq!(
                            validate(raw.as_bytes(), limits),
                            parse(raw.as_bytes(), limits).map(|_| ()),
                            "non-tree generic parity: {raw} {limits:?}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn object_member_rejects_missing_null_and_wrong_types() {
        for raw in [
            "null",
            "[]",
            "true",
            "0",
            r#""text""#,
            "{}",
            r#"{"child":null}"#,
            r#"{"child":[]}"#,
            r#"{"child":true}"#,
            r#"{"child":0}"#,
            r#"{"child":"text"}"#,
        ] {
            assert_eq!(
                validate(raw.as_bytes(), limits()),
                parse(raw.as_bytes(), limits()).map(|_| ())
            );
            assert_eq!(
                parse_with_object_member(raw.as_bytes(), limits(), "child"),
                Err(Error("INVALID_JSON")),
                "{raw}"
            );
        }
        assert_eq!(
            parse_with_object_member(br#"{"":{}}"#, limits(), "").unwrap(),
            serde_json::json!({"":{}})
        );
    }

    #[test]
    fn wrong_object_member_container_is_not_materialized() {
        let raw = format!("{{\"child\":[{}]}}", vec!["{\"\":0}"; 1000].join(","));
        SEED_VISITS.with(|visits| visits.set(0));
        assert_eq!(
            parse_with_object_member(raw.as_bytes(), limits(), "child"),
            Err(Error("INVALID_JSON"))
        );
        assert_eq!(
            SEED_VISITS.with(|visits| visits.get()),
            2,
            "root and typed child only, never array elements"
        );
        eprintln!(
            "OBJECT_MEMBER_DECODE seed_bytes={} maximum_seed_depth_frames={}",
            std::mem::size_of::<Seed<'_>>(),
            limits().depth + 1
        );
        assert!(
            parse(raw.as_bytes(), limits()).unwrap()["child"].is_array(),
            "ordinary structural JSON grammar is unchanged"
        );
    }
}
