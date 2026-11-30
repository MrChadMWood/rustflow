//! Restricted structural JSON: exact integers, duplicate rejection and bounded
//! recursion/work before growing the corresponding object or array.

use crate::{Error, Limits};
use serde::de::{DeserializeSeed, Error as _, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Number, Value};
use std::fmt;

const MAX_STRUCTURAL_INTEGER: u64 = (1 << 53) - 1;
/// Maximum canonical spelling width, including a negative sign, of an
/// integer accepted by the strict decoder.
pub const MAX_STRUCTURAL_INTEGER_WIDTH: usize = MAX_STRUCTURAL_INTEGER.ilog10() as usize + 2;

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
    retention: Option<Retention<'a>>,
    depth: usize,
    max_depth: usize,
    object_member: Option<&'a str>,
    require_object: bool,
    signed_i64: bool,
}

struct Retention<'a> {
    // None inside the counter means that key-inclusive refusal is inevitable
    // if strict decoding succeeds. It does not stop the strict decoder.
    remaining: &'a mut Option<usize>,
    parent: Option<&'a mut dyn DiscardValues>,
}

impl Retention<'_> {
    fn claim(&mut self) {
        if let Some(remaining) = *self.remaining {
            *self.remaining = remaining.checked_sub(1);
            if self.remaining.is_none()
                && let Some(parent) = &mut self.parent
            {
                parent.discard_values();
            }
        }
    }
}

// Each container lives on its visitor's stack. Children borrow the active
// chain, so the first failed claim can release every retained payload before
// parsing resumes, without a heap side index or a walk on the success path.
struct Frame<'a, T> {
    parent: Option<&'a mut dyn DiscardValues>,
    contents: T,
}

trait DiscardValues {
    fn discard_values(&mut self);
}

impl<T: DiscardValues> DiscardValues for Frame<'_, T> {
    fn discard_values(&mut self) {
        self.contents.discard_values();
        if let Some(parent) = &mut self.parent {
            parent.discard_values();
        }
    }
}

impl DiscardValues for Vec<Value> {
    fn discard_values(&mut self) {
        #[cfg(test)]
        let retained = self.len();
        *self = Vec::new();
        #[cfg(test)]
        PURGED_ARRAYS.with(|counts| {
            let (items, capacity) = counts.get();
            counts.set((items + retained, capacity + self.capacity()));
        });
    }
}

impl DiscardValues for Map<String, Value> {
    fn discard_values(&mut self) {
        // Keep exact keys in place for duplicate checks after abandoning the tree.
        for value in self.values_mut() {
            #[cfg(test)]
            if !value.is_null() {
                PURGED_MEMBERS.with(|count| count.set(count.get() + 1));
            }
            *value = Value::Null;
        }
        #[cfg(test)]
        assert!(self.values().all(Value::is_null));
    }
}

#[cfg(test)]
thread_local! {
    pub(crate) static SEED_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static PURGED_ARRAYS: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
    static PURGED_MEMBERS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl<'de> DeserializeSeed<'de> for Seed<'_> {
    type Value = Value;

    fn deserialize<D: serde::Deserializer<'de>>(
        mut self,
        deserializer: D,
    ) -> Result<Value, D::Error> {
        if self.depth > self.max_depth || *self.remaining == 0 {
            return Err(D::Error::custom("RESOURCE_LIMIT"));
        }
        *self.remaining -= 1;
        self.claim_retention();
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
    fn claim_retention(&mut self) {
        if let Some(retention) = &mut self.retention {
            retention.claim();
        }
    }

    fn retaining(&self) -> bool {
        self.retention
            .as_ref()
            .is_none_or(|retention| retention.remaining.is_some())
    }

    fn child<'a>(&'a mut self, parent: &'a mut dyn DiscardValues) -> Seed<'a> {
        Seed {
            remaining: self.remaining,
            retention: self.retention.as_mut().map(|retention| Retention {
                remaining: retention.remaining,
                parent: Some(parent),
            }),
            depth: self.depth + 1,
            max_depth: self.max_depth,
            object_member: None,
            require_object: false,
            signed_i64: self.signed_i64,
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
        if !self.signed_i64 && value.unsigned_abs() > MAX_STRUCTURAL_INTEGER {
            return Err(E::custom("STRUCTURAL_NUMBER_RANGE"));
        }
        Ok(Value::Number(Number::from(value)))
    }
    fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<Value, E> {
        if value > MAX_STRUCTURAL_INTEGER && !(self.signed_i64 && i64::try_from(value).is_ok()) {
            return Err(E::custom("STRUCTURAL_NUMBER_RANGE"));
        }
        Ok(Value::Number(Number::from(value)))
    }
    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<Value, E> {
        Err(E::custom("STRUCTURAL_FLOAT_FORBIDDEN"))
    }
    fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Value, E> {
        Ok(if self.retaining() {
            Value::String(value.to_owned())
        } else {
            Value::Null
        })
    }
    fn visit_string<E: serde::de::Error>(self, value: String) -> Result<Value, E> {
        Ok(if self.retaining() {
            Value::String(value)
        } else {
            Value::Null
        })
    }
    fn visit_seq<A: SeqAccess<'de>>(mut self, mut sequence: A) -> Result<Value, A::Error> {
        let mut frame = Frame {
            parent: self.retention.as_mut().and_then(|r| r.parent.take()),
            contents: Vec::new(),
        };
        while let Some(value) = sequence.next_element_seed(self.child(&mut frame))? {
            if self.retaining() {
                frame.contents.push(value);
            }
        }
        Ok(if self.retaining() {
            Value::Array(frame.contents)
        } else {
            Value::Null
        })
    }
    fn visit_map<A: MapAccess<'de>>(mut self, mut map: A) -> Result<Value, A::Error> {
        let mut frame = Frame {
            parent: self.retention.as_mut().and_then(|r| r.parent.take()),
            contents: Map::new(),
        };
        let mut required_seen = self.object_member.is_none();
        while let Some(key) = map.next_key::<String>()? {
            if frame.contents.contains_key(&key) {
                return Err(A::Error::custom("DUPLICATE_KEY"));
            }
            let required = self.object_member == Some(key.as_str());
            let mut child = self.child(&mut frame);
            child.require_object = required;
            child.claim_retention(); // The distinct key, not the child value.
            let value = map.next_value_seed(child)?;
            required_seen |= required;
            frame
                .contents
                .insert(key, if self.retaining() { value } else { Value::Null });
        }
        if !required_seen {
            return Err(A::Error::custom("OBJECT_MEMBER_REQUIRED"));
        }
        Ok(if self.retaining() {
            Value::Object(frame.contents)
        } else {
            Value::Null
        })
    }
}

pub fn parse(raw: &[u8], limits: Limits) -> Result<Value, Error> {
    parse_with_member(raw, limits, None, None, false)
}

/// For typed result-bundle data, not for generic structural records.
pub(crate) fn parse_with_signed_i64(raw: &[u8], limits: Limits) -> Result<Value, Error> {
    parse_with_member(raw, limits, None, None, true)
}

/// Parse a complete root object whose named member must itself be an object.
/// A wrong member type is rejected before materializing that container. All
/// accepted fields still undergo the ordinary strict JSON grammar and limits.
/// This establishes structural shape only, never a domain's authority.
pub fn parse_with_object_member(raw: &[u8], limits: Limits, member: &str) -> Result<Value, Error> {
    parse_with_member(raw, limits, Some(member), None, false)
}

/// Run the ordinary strict decode, but only retain a tree while its value and
/// object key count fits `limits.nodes`. `Ok(None)` is a deferred capacity
/// refusal, returned only after successful strict decoding and trailing checks.
pub fn parse_with_key_inclusive_capacity(
    raw: &[u8],
    limits: Limits,
) -> Result<Option<Value>, Error> {
    let mut capacity = Some(limits.nodes);
    let value = parse_with_member(raw, limits, None, Some(&mut capacity), false)?;
    Ok(capacity.map(|_| value))
}

fn parse_with_member(
    raw: &[u8],
    limits: Limits,
    member: Option<&str>,
    capacity: Option<&mut Option<usize>>,
    signed_i64: bool,
) -> Result<Value, Error> {
    limits.validate()?;
    if raw.len() > limits.bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut decoder = serde_json::Deserializer::from_slice(raw);
    let mut remaining = limits.nodes;
    let seed = Seed {
        remaining: &mut remaining,
        retention: capacity.map(|remaining| Retention {
            remaining,
            parent: None,
        }),
        depth: 0,
        max_depth: limits.depth,
        object_member: member,
        require_object: member.is_some(),
        signed_i64,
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
    fn key_inclusive_capacity_keeps_exact_wire_value_through_the_boundary() {
        let raw = br#"{"x":["hello",{"\u006b":-7}],"y":true}"#;
        let mut limits = limits();
        limits.nodes = 9; // Six values and three keys, across three depths.
        let expected = parse(raw, limits).unwrap();
        assert_eq!(
            parse_with_key_inclusive_capacity(raw, limits),
            Ok(Some(expected.clone()))
        );
        limits.nodes -= 1;
        assert_eq!(parse(raw, limits), Ok(expected));
        SEED_VISITS.with(|visits| visits.set(0));
        assert_eq!(parse_with_key_inclusive_capacity(raw, limits), Ok(None));
        SEED_VISITS.with(|visits| assert_eq!(visits.get(), 6));
    }

    #[test]
    fn abandoned_tree_still_checks_strict_suffix_and_exact_keys_in_open_maps() {
        for (raw, error) in [
            // Prefix key, in an ancestor still open at the transition.
            (
                r#"{"a":0,"b":{"c":[0,"suffix"]},"\u0061":0}"#,
                "DUPLICATE_KEY",
            ),
            // Suffix key, in a map opened after the transition.
            (
                r#"{"a":0,"z":0,"b":[0,0,{"d":0,"\u0064":1}]}"#,
                "DUPLICATE_KEY",
            ),
            (r#"{"a":0,"b":{"c":[0,1.5]}}"#, "INVALID_JSON"),
            (r#"{"a":0,"b":{"c":[0,9007199254740992]}}"#, "INVALID_JSON"),
            (r#"{"a":0,"b":{"c":[0,"\uD800"]}}"#, "INVALID_JSON"),
            (r#"{"a":0,"b":{"c":[0,0,]}}"#, "INVALID_JSON"),
            (r#"{"a":0,"b":{"c":[0,0]}}false"#, "INVALID_JSON"),
            (r#"{"a":0,"b":[0,0,0,0,0,0,0,0]}"#, "RESOURCE_LIMIT"),
            (r#"{"a":0,"z":0,"b":[[[[0]]]]}"#, "RESOURCE_LIMIT"),
        ] {
            let limits = Limits {
                nodes: 8,
                depth: 4,
                ..limits()
            };
            assert_eq!(parse(raw.as_bytes(), limits), Err(Error(error)), "{raw}");
            assert_eq!(
                parse_with_key_inclusive_capacity(raw.as_bytes(), limits),
                Err(Error(error)),
                "{raw}"
            );
        }
    }

    #[test]
    fn failed_claim_releases_all_active_payloads_but_not_prefix_keys() {
        let raw = br#"["outer",{"a":[true],"b":["inner",0],"\u0061":false}]"#;
        let limits = Limits {
            nodes: 9,
            ..limits()
        };
        PURGED_ARRAYS.with(|counts| counts.set((0, 0)));
        PURGED_MEMBERS.with(|count| count.set(0));
        assert_eq!(
            parse_with_key_inclusive_capacity(raw, limits),
            Err(Error("DUPLICATE_KEY"))
        );
        PURGED_ARRAYS.with(|counts| assert_eq!(counts.get(), (2, 0)));
        PURGED_MEMBERS.with(|count| assert_eq!(count.get(), 1));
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
