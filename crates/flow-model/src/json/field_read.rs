//! Portable data views, not schema validation or native execution authority.
//!
//! Raw selections retain complete SOURCE admission. Traversals rescan with that
//! witness; CURRENT encoding limits apply only at `canonical_bytes`. Rescans and
//! decoded map-key/range scratch are real work, not an aggregate memory bound.

use super::{
    canonical_equals_value, canonical_object_members, validate_canonical,
    visit_canonical_array_elements, visit_canonical_object_members,
};
use crate::{Error, Limits, identity};
use serde_json::Value;
use std::{borrow::Cow, ops::Range};

/// A complete canonical structural JSON value admitted under SOURCE limits.
/// Private fields prevent unchecked construction, including selected subtrees.
#[derive(Clone, Copy, Debug)]
pub struct CanonicalSlice<'a> {
    raw: &'a [u8],
    source_limits: Limits,
}

impl<'a> CanonicalSlice<'a> {
    pub fn new(raw: &'a [u8], source_limits: Limits) -> Result<Self, Error> {
        validate_canonical(raw, source_limits)?;
        Ok(Self { raw, source_limits })
    }

    /// Admit a complete canonical object and select its root members in that
    /// same traversal. This is the strict-object counterpart of `new`, not an
    /// unchecked selection from syntax alone. All unselected subtrees and the
    /// end of input are validated before any witness or selection escapes.
    ///
    /// Unlike `new(...).read().members(...)`, nonobjects are errors, not a `None`
    /// object count. SOURCE limits and borrowed byte lifetimes are unchanged;
    /// CURRENT/domain/native checks remain the caller's separate responsibility.
    pub fn object_members<const N: usize>(
        raw: &'a [u8],
        source_limits: Limits,
        names: [&str; N],
    ) -> Result<(Self, usize, [Option<FieldRead<'a>>; N]), Error> {
        let (count, ranges) = canonical_object_members(raw, source_limits, names)?;
        let source = Self { raw, source_limits };
        Ok((
            source,
            count,
            ranges.map(|range| range.map(|range| source.select(range))),
        ))
    }

    pub fn read(self) -> FieldRead<'a> {
        FieldRead::Canonical(self)
    }

    pub fn bytes(self) -> &'a [u8] {
        self.raw
    }

    fn select(self, range: Range<usize>) -> FieldRead<'a> {
        Self {
            raw: &self.raw[range],
            source_limits: self.source_limits,
        }
        .read()
    }
}

#[derive(Clone, Copy, Debug)]
pub enum FieldRead<'a> {
    Value(&'a Value),
    Canonical(CanonicalSlice<'a>),
}

impl<'a> From<&'a Value> for FieldRead<'a> {
    fn from(value: &'a Value) -> Self {
        Self::Value(value)
    }
}

impl<'a> FieldRead<'a> {
    pub fn canonical(raw: &'a [u8], source_limits: Limits) -> Result<Self, Error> {
        CanonicalSlice::new(raw, source_limits).map(CanonicalSlice::read)
    }

    pub fn as_value(self) -> Option<&'a Value> {
        match self {
            Self::Value(value) => Some(value),
            Self::Canonical(_) => None,
        }
    }

    /// Own only the selected tagged scalar for a native Result payload. The
    /// output proposal gate has already validated its tagged semantics; the
    /// Result builder must count CURRENT canonical bytes before calling this.
    /// Raw parsing uses the retained SOURCE witness, not a second CURRENT gate.
    /// This intentionally owns valid scalar DATA, not an aggregate memory bound.
    pub(crate) fn selected_scalar_owner(self) -> Result<Value, Error> {
        match self {
            Self::Value(value) => Ok(value.clone()),
            Self::Canonical(slice) => super::parse(slice.raw, slice.source_limits),
        }
    }

    pub fn members<const N: usize>(
        self,
        names: [&str; N],
    ) -> Result<(Option<usize>, [Option<Self>; N]), Error> {
        match self {
            Self::Value(value) => Ok(match value.as_object() {
                Some(map) => (
                    Some(map.len()),
                    names.map(|name| map.get(name).map(Self::Value)),
                ),
                None => (None, [None; N]),
            }),
            Self::Canonical(slice) => {
                if slice.raw.first() != Some(&b'{') {
                    return Ok((None, [None; N]));
                }
                let (count, ranges) =
                    canonical_object_members(slice.raw, slice.source_limits, names)?;
                Ok((
                    Some(count),
                    ranges.map(|range| range.map(|range| slice.select(range))),
                ))
            }
        }
    }

    pub fn member(self, name: &str) -> Result<Option<Self>, Error> {
        Ok(self.members([name])?.1[0])
    }

    pub fn path(self, names: &[&str]) -> Result<Option<Self>, Error> {
        let mut current = self;
        for name in names {
            let Some(next) = current.member(name)? else {
                return Ok(None);
            };
            current = next;
        }
        Ok(Some(current))
    }

    pub fn object_len(self) -> Result<Option<usize>, Error> {
        Ok(self.members([])?.0)
    }

    pub fn array_len(self) -> Result<Option<usize>, Error> {
        match self {
            Self::Value(value) => Ok(value.as_array().map(Vec::len)),
            Self::Canonical(slice) => {
                if slice.raw.first() != Some(&b'[') {
                    return Ok(None);
                }
                let mut count = 0;
                self.visit_array(&mut |_, _| {
                    count += 1;
                    Ok(())
                })?;
                Ok(Some(count))
            }
        }
    }

    pub fn text(self, error: Error) -> Result<Cow<'a, str>, Error> {
        match self {
            Self::Value(value) => value.as_str().map(Cow::Borrowed).ok_or(error),
            Self::Canonical(slice) => {
                if !self.is_string() {
                    return Err(error);
                }
                struct Text;
                impl<'de> serde::de::Visitor<'de> for Text {
                    type Value = Cow<'de, str>;

                    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                        f.write_str("a JSON string")
                    }

                    fn visit_borrowed_str<E: serde::de::Error>(
                        self,
                        value: &'de str,
                    ) -> Result<Self::Value, E> {
                        Ok(Cow::Borrowed(value))
                    }

                    fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                        Ok(Cow::Owned(value.to_owned()))
                    }
                }
                serde::Deserializer::deserialize_str(
                    &mut serde_json::Deserializer::from_slice(slice.raw),
                    Text,
                )
                .map_err(|_| error)
            }
        }
    }

    pub fn is_null(self) -> bool {
        match self {
            Self::Value(value) => value.is_null(),
            Self::Canonical(slice) => slice.raw == b"null",
        }
    }

    pub fn is_boolean(self) -> bool {
        match self {
            Self::Value(value) => value.is_boolean(),
            Self::Canonical(slice) => matches!(slice.raw, b"true" | b"false"),
        }
    }

    pub fn is_string(self) -> bool {
        match self {
            Self::Value(value) => value.is_string(),
            Self::Canonical(slice) => slice.raw.first() == Some(&b'"'),
        }
    }

    /// Match `Value::as_u64` on a SOURCE-validated structural primitive.
    /// Serde supplies the number interpretation; this is not another JSON lexer.
    pub(crate) fn as_u64(self) -> Option<u64> {
        match self {
            Self::Value(value) => value.as_u64(),
            Self::Canonical(slice) => {
                if !matches!(slice.raw.first(), Some(b'0'..=b'9' | b'-')) {
                    return None;
                }
                serde_json::from_slice::<serde_json::Number>(slice.raw)
                    .ok()?
                    .as_u64()
            }
        }
    }

    pub fn equals_value(self, expected: &Value) -> Result<bool, Error> {
        match self {
            Self::Value(value) => Ok(value == expected),
            Self::Canonical(slice) => {
                canonical_equals_value(slice.raw, expected, slice.source_limits)
            }
        }
    }

    pub fn equals(self, other: Self) -> Result<bool, Error> {
        match (self, other) {
            (Self::Value(value), other) | (other, Self::Value(value)) => other.equals_value(value),
            (Self::Canonical(left), Self::Canonical(right)) => Ok(left.raw == right.raw),
        }
    }

    pub fn visit_array(
        self,
        visit: &mut impl FnMut(usize, Self) -> Result<(), Error>,
    ) -> Result<(), Error> {
        match self {
            Self::Value(value) => {
                let values = value.as_array().ok_or(Error("INVALID_VALUE"))?;
                for (index, value) in values.iter().enumerate() {
                    visit(index, Self::Value(value))?;
                }
                Ok(())
            }
            Self::Canonical(slice) => {
                if slice.raw.first() != Some(&b'[') {
                    return Err(Error("INVALID_VALUE"));
                }
                visit_canonical_array_elements(
                    slice.raw,
                    slice.source_limits,
                    &mut |index, range| visit(index, slice.select(range)),
                )
            }
        }
    }

    /// Semantic map order is decoded Rust string order, matching `Value`, not
    /// canonical wire UTF-16 order. Only keys/ranges are retained, never Values.
    pub fn visit_object(
        self,
        visit: &mut impl FnMut(&str, Self) -> Result<(), Error>,
    ) -> Result<(), Error> {
        match self {
            Self::Value(value) => {
                let values = value.as_object().ok_or(Error("INVALID_VALUE"))?;
                for (key, value) in values {
                    visit(key, Self::Value(value))?;
                }
                Ok(())
            }
            Self::Canonical(slice) => {
                if slice.raw.first() != Some(&b'{') {
                    return Err(Error("INVALID_VALUE"));
                }
                let mut entries = Vec::new();
                visit_canonical_object_members(
                    slice.raw,
                    slice.source_limits,
                    &mut |key, range| {
                        entries.push((key.to_owned(), range));
                        Ok(())
                    },
                )?;
                entries.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
                for (key, range) in entries {
                    visit(&key, slice.select(range))?;
                }
                Ok(())
            }
        }
    }

    /// The original encoder gate, to be called at its original semantic position.
    /// SOURCE canonicality ensures structural numbers and unique canonical keys;
    /// CURRENT failures can therefore only be original limit errors. In particular,
    /// `integer_digits` is validated but is not a structural integer digit cap.
    pub fn canonical_bytes(self, limits: Limits) -> Result<Cow<'a, [u8]>, Error> {
        match self {
            Self::Value(value) => identity::canonical(value, limits).map(Cow::Owned),
            Self::Canonical(slice) => {
                limits.validate()?;
                validate_canonical(slice.raw, limits)?;
                Ok(Cow::Borrowed(slice.raw))
            }
        }
    }

    pub fn exact_fields(self, fields: &[&str]) -> Result<(), Error> {
        if self.object_len()? != Some(fields.len()) {
            return Err(Error("INVALID_FIELDS"));
        }
        for field in fields {
            if self.member(field)?.is_none() {
                return Err(Error("INVALID_FIELDS"));
            }
        }
        Ok(())
    }
}

/// `get` equality: absence remains distinct from present null.
pub fn optional_equals(
    left: Option<FieldRead<'_>>,
    right: Option<FieldRead<'_>>,
) -> Result<bool, Error> {
    match (left, right) {
        (Some(left), Some(right)) => left.equals(right),
        (None, None) => Ok(true),
        _ => Ok(false),
    }
}

/// Immutable Value indexing equality, only for consumers that originally indexed.
pub fn indexed_equals(
    left: Option<FieldRead<'_>>,
    right: Option<FieldRead<'_>>,
) -> Result<bool, Error> {
    match (left, right) {
        (Some(left), Some(right)) => left.equals(right),
        (None, None) => Ok(true),
        (Some(value), None) | (None, Some(value)) => Ok(value.is_null()),
    }
}

pub fn indexed_matches(value: Option<FieldRead<'_>>, expected: &Value) -> Result<bool, Error> {
    match value {
        Some(value) => value.equals_value(expected),
        None => Ok(expected.is_null()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn limits() -> Limits {
        Limits {
            bytes: 1_048_576,
            nodes: 200_000,
            depth: 64,
            integer_digits: 4096,
        }
    }

    #[test]
    fn object_admission_selects_in_one_complete_pass_without_owned_parsing() {
        let value = json!({"":null,"a":{"λ":"😀"},"present":null,"z":[1,true]});
        let raw = identity::canonical(&value, limits()).unwrap();
        let names = ["a", "", "missing", "present", "a"];
        super::super::canonical::VALIDATION_PASSES.with(|passes| passes.set(0));
        let old_root = CanonicalSlice::new(&raw, limits()).unwrap();
        let old_fields = old_root.read().members(names).unwrap();
        assert_eq!(
            super::super::canonical::VALIDATION_PASSES.with(|passes| passes.get()),
            2
        );
        super::super::canonical::VALIDATION_PASSES.with(|passes| passes.set(0));
        super::super::SEED_VISITS.with(|visits| visits.set(0));
        let (source, count, fields) =
            CanonicalSlice::object_members(&raw, limits(), names).unwrap();
        assert_eq!(
            super::super::canonical::VALIDATION_PASSES.with(|passes| passes.get()),
            1
        );
        assert_eq!(super::super::SEED_VISITS.with(|visits| visits.get()), 0);
        assert_eq!(source.bytes(), raw);
        assert_eq!(old_fields.0, Some(count));
        for (old, selected) in old_fields.1.into_iter().zip(fields) {
            assert!(optional_equals(old, selected).unwrap());
        }
        assert!(fields[2].is_none());
        assert!(fields[3].unwrap().is_null());
    }

    #[test]
    fn strict_object_admission_preserves_complete_validation_and_source_limits() {
        let cases: &[&[u8]] = &[
            br#"{}"#,
            br#"{"a":null,"z":{"escaped\"":"x"}}"#,
            br#"{"a":null,"z":[1,2]}"#,
            br#"{"a":null,"z":[1,1.5]}"#,
            br#"{"a":null,"z":{"b":0,"b":1}}"#,
            br#"{"a":null} trailing"#,
            br#"{"a":null,"z":9007199254740992}"#,
            br#" {"a":null}"#,
            b"null",
            b"true",
            b"[]",
            b"[[]]",
            b"\"object\"",
        ];
        for raw in cases {
            for current in [
                limits(),
                Limits {
                    nodes: 1,
                    ..limits()
                },
                Limits {
                    depth: 0,
                    ..limits()
                },
                Limits {
                    bytes: raw.len().saturating_sub(1),
                    ..limits()
                },
                Limits {
                    integer_digits: 0,
                    ..limits()
                },
            ] {
                let expected = canonical_object_members(raw, current, ["a", "z"]);
                let actual = CanonicalSlice::object_members(raw, current, ["a", "z"]);
                match (expected, actual) {
                    (Err(expected), Err(actual)) => assert_eq!(actual, expected),
                    (Ok((count, ranges)), Ok((source, actual_count, selected))) => {
                        assert_eq!(actual_count, count);
                        assert_eq!(source.bytes(), *raw);
                        for (range, field) in ranges.into_iter().zip(selected) {
                            match (range, field) {
                                (None, None) => (),
                                (Some(range), Some(FieldRead::Canonical(slice))) => {
                                    assert_eq!(slice.bytes(), &raw[range])
                                }
                                _ => panic!("different selected presence or representation"),
                            }
                        }
                    }
                    _ => panic!("different strict object admission: {raw:?} {current:?}"),
                }
            }
        }
        let bytes = br#"{"a":[1,2,3]}"#;
        let (_, _, [selected]) = CanonicalSlice::object_members(bytes, limits(), ["a"]).unwrap();
        assert_eq!(
            selected.unwrap().canonical_bytes(Limits {
                nodes: 3,
                ..limits()
            }),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert!(CanonicalSlice::object_members(b"null", limits(), []).is_err());
        assert_eq!(
            CanonicalSlice::new(b"null", limits())
                .unwrap()
                .read()
                .object_len(),
            Ok(None)
        );
    }

    #[test]
    fn primitive_shape_text_and_equality_parity() {
        let values = [
            Value::Null,
            json!(true),
            json!(false),
            json!(-123),
            json!(9007199254740991_u64),
            json!("λ😀"),
            json!("\"\\\n\0"),
            json!([]),
            json!({}),
            json!([null, true, {"λ": "😀"}]),
        ];
        for value in &values {
            let raw = identity::canonical(value, limits()).unwrap();
            let owned = FieldRead::Value(value);
            let borrowed = FieldRead::canonical(&raw, limits()).unwrap();
            assert_eq!(owned.is_null(), borrowed.is_null());
            assert_eq!(owned.is_boolean(), borrowed.is_boolean());
            assert_eq!(owned.is_string(), borrowed.is_string());
            assert_eq!(owned.object_len(), borrowed.object_len());
            assert_eq!(owned.array_len(), borrowed.array_len());
            assert_eq!(owned.text(Error("TEXT")), borrowed.text(Error("TEXT")));
            assert_eq!(
                owned.canonical_bytes(limits()),
                borrowed.canonical_bytes(limits())
            );
            assert!(owned.as_value().is_some());
            assert!(borrowed.as_value().is_none());
            assert!(borrowed.equals(owned).unwrap());
            assert!(borrowed.equals(borrowed).unwrap());
            assert!(borrowed.path(&[]).unwrap().unwrap().equals(owned).unwrap());
            for expected in &values {
                assert_eq!(
                    owned.equals_value(expected),
                    borrowed.equals_value(expected)
                );
            }
            for expected in [json!(1.0), json!(u64::MAX), json!("x".repeat(2_000_000))] {
                assert_eq!(borrowed.equals_value(&expected), Ok(value == &expected));
            }
            if !value.is_object() {
                assert_eq!(borrowed.members(["a"]).unwrap().0, None);
                assert!(borrowed.member("a").unwrap().is_none());
                assert_eq!(
                    borrowed.visit_object(&mut |_, _| panic!("wrong shape")),
                    Err(Error("INVALID_VALUE"))
                );
            }
            if !value.is_array() {
                assert_eq!(
                    borrowed.visit_array(&mut |_, _| panic!("wrong shape")),
                    Err(Error("INVALID_VALUE"))
                );
            }
        }
    }

    #[test]
    fn selectors_preserve_duplicate_names_escapes_unicode_and_presence() {
        let value = json!({"": null, "a": {"λ": "😀"}, "escaped\"": true, "present": null});
        let raw = identity::canonical(&value, limits()).unwrap();
        let source = CanonicalSlice::new(&raw, limits()).unwrap();
        assert_eq!(source.bytes(), raw);
        for view in [FieldRead::Value(&value), source.read()] {
            let (count, selected) = view.members(["a", "", "absent", "escaped\"", "a"]).unwrap();
            assert_eq!(count, Some(4));
            assert!(optional_equals(selected[0], selected[4]).unwrap());
            assert!(selected[1].unwrap().is_null());
            assert!(selected[2].is_none());
            assert!(selected[3].unwrap().is_boolean());
            assert_eq!(
                view.path(&["a", "λ"])
                    .unwrap()
                    .unwrap()
                    .text(Error("TEXT"))
                    .unwrap(),
                "😀"
            );
            assert!(view.path(&["a", "absent"]).unwrap().is_none());
            let present = view.member("present").unwrap();
            let absent = view.member("absent").unwrap();
            assert!(!optional_equals(present, absent).unwrap());
            assert!(optional_equals(absent, absent).unwrap());
            assert!(indexed_equals(present, absent).unwrap());
            assert!(indexed_matches(absent, &Value::Null).unwrap());
            assert!(!indexed_matches(absent, &json!(false)).unwrap());
            assert_eq!(
                view.exact_fields(&["", "a", "escaped\"", "present"]),
                Ok(())
            );
            assert_eq!(
                view.exact_fields(&["", "a", "escaped\"", "missing"]),
                Err(Error("INVALID_FIELDS"))
            );
            assert_eq!(view.exact_fields(&[]), Err(Error("INVALID_FIELDS")));
            // Preserve the original helper even for repeated requested fields.
            assert_eq!(view.exact_fields(&["a", "a", "a", "a"]), Ok(()));
        }
    }

    #[test]
    fn semantic_map_order_and_callback_first_errors_match_value() {
        let value = json!({"😀": "second", "\u{e000}": "first"});
        let raw = identity::canonical(&value, limits()).unwrap();
        assert!(std::str::from_utf8(&raw).unwrap().starts_with("{\"😀\""));
        for view in [
            FieldRead::Value(&value),
            FieldRead::canonical(&raw, limits()).unwrap(),
        ] {
            let mut keys = Vec::new();
            view.visit_object(&mut |key, child| {
                keys.push((key.to_owned(), child.text(Error("TEXT"))?.into_owned()));
                Ok(())
            })
            .unwrap();
            assert_eq!(
                keys,
                [
                    ("\u{e000}".to_owned(), "first".to_owned()),
                    ("😀".to_owned(), "second".to_owned())
                ]
            );
            let mut calls = 0;
            assert_eq!(
                view.visit_object(&mut |key, _| {
                    calls += 1;
                    Err(if key == "\u{e000}" {
                        Error("FIRST")
                    } else {
                        Error("SECOND")
                    })
                }),
                Err(Error("FIRST"))
            );
            assert_eq!(calls, 1);
        }
        let array = json!(["zero", "one", "two"]);
        let raw = identity::canonical(&array, limits()).unwrap();
        for view in [
            FieldRead::Value(&array),
            FieldRead::canonical(&raw, limits()).unwrap(),
        ] {
            let mut seen = Vec::new();
            assert_eq!(
                view.visit_array(&mut |index, child| {
                    seen.push((index, child.text(Error("TEXT"))?.into_owned()));
                    if index == 1 {
                        Err(Error("STOP"))
                    } else {
                        Ok(())
                    }
                }),
                Err(Error("STOP"))
            );
            assert_eq!(seen, [(0, "zero".to_owned()), (1, "one".to_owned())]);
        }
    }

    #[test]
    fn current_encoder_gate_matches_original_and_does_not_taint_source_selection() {
        for value in [
            json!(null),
            json!(12345),
            json!([0, [1, 2]]),
            json!({"a": [0, 1], "b": "λ"}),
        ] {
            let raw = identity::canonical(&value, limits()).unwrap();
            let view = FieldRead::canonical(&raw, limits()).unwrap();
            for bytes in [0, 1, raw.len(), raw.len() + 1] {
                for nodes in [0, 1, 2, 4, 32] {
                    for depth in [0, 1, 2, 64, 65] {
                        for integer_digits in [0, 1, 4096] {
                            let current = Limits {
                                bytes,
                                nodes,
                                depth,
                                integer_digits,
                            };
                            let expected = identity::canonical(&value, current);
                            assert_eq!(
                                view.canonical_bytes(current).map(Cow::into_owned),
                                expected,
                                "{value} {current:?}"
                            );
                            assert_eq!(
                                FieldRead::Value(&value)
                                    .canonical_bytes(current)
                                    .map(Cow::into_owned),
                                expected
                            );
                        }
                    }
                }
            }
            assert!(view.equals_value(&value).unwrap());
        }
        let value = json!({"a": [0, 1, 2], "b": "text"});
        let raw = identity::canonical(&value, limits()).unwrap();
        let view = FieldRead::canonical(&raw, limits()).unwrap();
        let tiny = Limits {
            bytes: 1,
            nodes: 1,
            depth: 1,
            integer_digits: 1,
        };
        assert_eq!(view.canonical_bytes(tiny), Err(Error("RESOURCE_LIMIT")));
        let array = view.member("a").unwrap().unwrap();
        assert_eq!(array.array_len(), Ok(Some(3)));
        let mut count = 0;
        array
            .visit_array(&mut |_, _| {
                count += 1;
                Ok(())
            })
            .unwrap();
        assert_eq!(count, 3);
        assert_eq!(
            view.member("b")
                .unwrap()
                .unwrap()
                .text(Error("TEXT"))
                .unwrap(),
            "text"
        );
    }

    #[test]
    fn complete_bad_sources_never_reach_callbacks() {
        for raw in [
            r#"{"a":0,"b":[}"#,
            r#"{"a":0,"b":0,"b":1}"#,
            r#"{"a":0,"b":{"x":0,"x":1}}"#,
            r#"{"a":0} trailing"#,
            r#"[0,{"a":0,"a":1}]"#,
            r#"[0,]"#,
            r#"[0] true"#,
            r#"{"a":0,"b":1.0}"#,
        ] {
            let mut calls = 0;
            let result = CanonicalSlice::new(raw.as_bytes(), limits()).and_then(|source| {
                if raw.starts_with('{') {
                    source.read().visit_object(&mut |_, _| {
                        calls += 1;
                        Ok(())
                    })
                } else {
                    source.read().visit_array(&mut |_, _| {
                        calls += 1;
                        Ok(())
                    })
                }
            });
            assert!(result.is_err(), "{raw}");
            assert_eq!(calls, 0);
        }
        for selected in [
            Limits {
                bytes: 0,
                ..limits()
            },
            Limits {
                nodes: 0,
                ..limits()
            },
            Limits {
                depth: 0,
                ..limits()
            },
            Limits {
                integer_digits: 0,
                ..limits()
            },
            Limits {
                depth: 65,
                ..limits()
            },
        ] {
            assert_eq!(
                CanonicalSlice::new(b"null", selected).unwrap_err(),
                selected.validate().unwrap_err()
            );
        }
    }
}
