//! Canonical-byte screening without constructing a JSON tree or output buffer.
//!
//! serde owns lexical decoding. Each map keeps only its previous decoded key;
//! serialization writes into a comparison cursor over the original input.

use crate::{Error, Limits};
use serde::de::{DeserializeSeed, Error as _, MapAccess, SeqAccess, Visitor};
use std::{fmt, io::Write};

#[cfg(test)]
thread_local! {
    pub(super) static VALIDATION_PASSES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

struct Comparison<'a> {
    source: &'a [u8],
    position: usize,
}

impl Write for Comparison<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let Some(end) = self.position.checked_add(bytes.len()) else {
            return Err(std::io::Error::other("NON_CANONICAL_JSON"));
        };
        if self.source.get(self.position..end) != Some(bytes) {
            return Err(std::io::Error::other("NON_CANONICAL_JSON"));
        }
        self.position = end;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

type MemberVisitor<'callback> = dyn FnMut(&str, std::ops::Range<usize>) + 'callback;
type ElementVisitor<'callback> = dyn FnMut(usize, std::ops::Range<usize>) + 'callback;
type ObjectMembers<const N: usize> = (usize, [Option<std::ops::Range<usize>>; N]);

struct Seed<'a, 'raw, 'names, 'callback> {
    output: &'a mut Comparison<'raw>,
    remaining: &'a mut usize,
    depth: usize,
    max_depth: usize,
    members: &'a mut [(&'names str, Option<std::ops::Range<usize>>)],
    require_object: bool,
    require_array: bool,
    member_count: Option<&'a mut usize>,
    visit_member: Option<&'a mut MemberVisitor<'callback>>,
    visit_element: Option<&'a mut ElementVisitor<'callback>>,
    expected: Option<&'a serde_json::Value>,
    equal: Option<&'a mut bool>,
}

impl<'de> DeserializeSeed<'de> for Seed<'_, '_, '_, '_> {
    type Value = ();

    fn deserialize<D: serde::Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        if self.depth > self.max_depth || *self.remaining == 0 {
            return Err(D::Error::custom("RESOURCE_LIMIT"));
        }
        *self.remaining -= 1;
        if self.require_object {
            deserializer.deserialize_map(self)
        } else if self.require_array {
            deserializer.deserialize_seq(self)
        } else {
            deserializer.deserialize_any(self)
        }
    }
}

impl<'raw, 'names, 'callback> Seed<'_, 'raw, 'names, 'callback> {
    fn child(&mut self) -> Seed<'_, 'raw, 'names, 'callback> {
        Seed {
            output: self.output,
            remaining: self.remaining,
            depth: self.depth + 1,
            max_depth: self.max_depth,
            members: &mut [],
            require_object: false,
            require_array: false,
            member_count: None,
            visit_member: None,
            visit_element: None,
            expected: None,
            equal: self.equal.as_deref_mut(),
        }
    }

    fn punctuation<E: serde::de::Error>(&mut self, bytes: &[u8]) -> Result<(), E> {
        self.output
            .write_all(bytes)
            .map_err(|_| E::custom("NON_CANONICAL_JSON"))
    }

    fn scalar<E: serde::de::Error, T: serde::Serialize + ?Sized>(self, value: &T) -> Result<(), E> {
        serde_json::to_writer(self.output, value).map_err(|_| E::custom("NON_CANONICAL_JSON"))
    }

    fn compare(&mut self, matches: bool) {
        if let Some(equal) = self.equal.as_mut() {
            **equal &= matches;
        }
    }
}

impl<'de> Visitor<'de> for Seed<'_, '_, '_, '_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("bounded canonical structural JSON")
    }

    fn visit_unit<E: serde::de::Error>(mut self) -> Result<(), E> {
        self.compare(self.expected == Some(&serde_json::Value::Null));
        self.scalar(&())
    }

    fn visit_bool<E: serde::de::Error>(mut self, value: bool) -> Result<(), E> {
        self.compare(self.expected == Some(&serde_json::Value::Bool(value)));
        self.scalar(&value)
    }

    fn visit_i64<E: serde::de::Error>(mut self, value: i64) -> Result<(), E> {
        if value.unsigned_abs() >= (1 << 53) {
            return Err(E::custom("STRUCTURAL_NUMBER_RANGE"));
        }
        self.compare(self.expected == Some(&serde_json::Value::Number(value.into())));
        self.scalar(&value)
    }

    fn visit_u64<E: serde::de::Error>(mut self, value: u64) -> Result<(), E> {
        if value >= (1 << 53) {
            return Err(E::custom("STRUCTURAL_NUMBER_RANGE"));
        }
        self.compare(self.expected == Some(&serde_json::Value::Number(value.into())));
        self.scalar(&value)
    }

    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<(), E> {
        Err(E::custom("STRUCTURAL_FLOAT_FORBIDDEN"))
    }

    fn visit_str<E: serde::de::Error>(mut self, value: &str) -> Result<(), E> {
        self.compare(self.expected.and_then(serde_json::Value::as_str) == Some(value));
        self.scalar(value)
    }

    fn visit_seq<A: SeqAccess<'de>>(mut self, mut sequence: A) -> Result<(), A::Error> {
        self.punctuation(b"[")?;
        let expected = self.expected.and_then(serde_json::Value::as_array);
        self.compare(expected.is_some());
        // Write a comma only when a next element actually exists. A seed runs
        // after serde has determined presence, without buffering that element.
        let mut first = true;
        let mut count = 0;
        loop {
            let start = self.output.position + usize::from(!first);
            let mut child = self.child();
            child.expected = expected.and_then(|values| values.get(count));
            if sequence
                .next_element_seed(Element {
                    seed: child,
                    first: &mut first,
                })?
                .is_none()
            {
                break;
            }
            if let Some(visit) = self.visit_element.as_mut() {
                visit(count, start..self.output.position);
            }
            count += 1;
        }
        self.compare(expected.is_some_and(|values| values.len() == count));
        self.punctuation(b"]")
    }

    fn visit_map<A: MapAccess<'de>>(mut self, mut map: A) -> Result<(), A::Error> {
        self.punctuation(b"{")?;
        let expected = self.expected.and_then(serde_json::Value::as_object);
        self.compare(expected.is_some());
        let mut previous: Option<String> = None;
        let mut count = 0;
        while let Some(key) = map.next_key::<String>()? {
            if let Some(previous) = &previous {
                if previous.encode_utf16().cmp(key.encode_utf16()) != std::cmp::Ordering::Less {
                    return Err(A::Error::custom("NON_CANONICAL_JSON"));
                }
                self.punctuation(b",")?;
            }
            serde_json::to_writer(&mut *self.output, &key)
                .map_err(|_| A::Error::custom("NON_CANONICAL_JSON"))?;
            self.punctuation(b":")?;
            // The key must remain live across recursion, for the next comparison.
            // No map entries or values are collected.
            previous = Some(key);
            let start = self.output.position;
            let mut child = self.child();
            child.expected = expected
                .and_then(|values| values.get(previous.as_deref().expect("decoded map key")));
            map.next_value_seed(child)?;
            let end = self.output.position;
            if let Some(visit) = self.visit_member.as_mut() {
                visit(previous.as_deref().expect("decoded map key"), start..end);
            }
            count += 1;
            for (name, range) in self.members.iter_mut() {
                if Some(*name) == previous.as_deref() {
                    *range = Some(start..end);
                }
            }
        }
        if let Some(member_count) = self.member_count.as_mut() {
            **member_count = count;
        }
        self.compare(expected.is_some_and(|values| values.len() == count));
        self.punctuation(b"}")
    }
}

struct Element<'a, 'raw, 'names, 'callback> {
    seed: Seed<'a, 'raw, 'names, 'callback>,
    first: &'a mut bool,
}

impl<'de> DeserializeSeed<'de> for Element<'_, '_, '_, '_> {
    type Value = ();

    fn deserialize<D: serde::Deserializer<'de>>(mut self, deserializer: D) -> Result<(), D::Error> {
        if !*self.first {
            self.seed.punctuation(b",")?;
        }
        *self.first = false;
        self.seed.deserialize(deserializer)
    }
}

/// Check exact canonical structural JSON without materializing its containers.
///
/// Accepts precisely canonical bytes admitted by `json::parse` and
/// `identity::canonical` under these limits. Unlike ordinary parsing, unordered
/// keys, duplicates, alternate escapes and whitespace are all invalid canonical
/// input. This does not establish any record schema or execution authority.
///
/// Separate preceding structural admission is required when caller error categories,
/// callbacks or native checkpoints distinguish phases. Consolidate implied checks
/// only with equivalent accepted bytes/limits and preserved observable errors and
/// operation order; this does not fuse checkpointed `Envelope::read_kind` phases.
/// Scratch includes serde's lexical buffer, previous/current keys per active map,
/// visitor frames and ordinary diagnostics; this is not an aggregate memory proof.
pub fn validate_canonical(raw: &[u8], limits: Limits) -> Result<(), Error> {
    validate(raw, limits, &mut [], false, None, None, None)
}

/// Compare fully validated canonical structural JSON with a borrowed JSON value.
///
/// Only raw input validation can fail: `expected` is neither validated nor encoded,
/// and its size, depth or non-structural numbers introduce no encoder limits or
/// errors. Comparison follows `serde_json::Value` equality without constructing a
/// candidate tree or cloning expected strings. A mismatch never skips remaining
/// raw validation. Equality establishes no record schema or native authority;
/// callers must still distinguish absent members from present null values.
pub fn canonical_equals_value(
    raw: &[u8],
    expected: &serde_json::Value,
    limits: Limits,
) -> Result<bool, Error> {
    let mut equal = true;
    validate(
        raw,
        limits,
        &mut [],
        false,
        None,
        None,
        Some((expected, &mut equal)),
    )?;
    Ok(equal)
}

/// Select top-level member byte ranges only after complete canonical validation.
/// Names do not describe a schema: missing and present-null remain distinct, and
/// all unselected members still undergo the same complete encoding validation.
pub fn canonical_object_members<const N: usize>(
    raw: &[u8],
    limits: Limits,
    names: [&str; N],
) -> Result<ObjectMembers<N>, Error> {
    let mut members = names.map(|name| (name, None));
    let mut count = 0;
    validate(
        raw,
        limits,
        &mut members,
        true,
        Some(&mut count),
        None,
        None,
    )?;
    Ok((count, members.map(|(_, range)| range)))
}

/// Visit dynamic root members without retaining entries. The entire object is
/// canonical/limit-validated before the first callback (a second serde pass).
/// Callback failures are returned unchanged; subsequent callbacks are skipped.
pub fn visit_canonical_object_members(
    raw: &[u8],
    limits: Limits,
    visit: &mut impl FnMut(&str, std::ops::Range<usize>) -> Result<(), Error>,
) -> Result<(), Error> {
    validate(raw, limits, &mut [], true, None, None, None)?;
    let mut failure = None;
    let mut callback = |name: &str, range| {
        if failure.is_none() {
            failure = visit(name, range).err();
        }
    };
    validate(raw, limits, &mut [], true, None, Some(&mut callback), None)?;
    failure.map_or(Ok(()), Err)
}

fn validate<'callback>(
    raw: &[u8],
    limits: Limits,
    members: &mut [(&str, Option<std::ops::Range<usize>>)],
    object: bool,
    member_count: Option<&mut usize>,
    visit_member: Option<&'callback mut MemberVisitor<'callback>>,
    comparison: Option<(&serde_json::Value, &mut bool)>,
) -> Result<(), Error> {
    validate_with_array(
        raw,
        limits,
        members,
        object,
        member_count,
        visit_member,
        comparison,
        false,
        None,
    )
}

/// Visit root array elements without collecting them. Complete canonical and limit
/// validation precedes the first callback. Callback errors are returned unchanged
/// and suppress all later callbacks; no record semantics or authority are implied.
pub fn visit_canonical_array_elements(
    raw: &[u8],
    limits: Limits,
    visit: &mut impl FnMut(usize, std::ops::Range<usize>) -> Result<(), Error>,
) -> Result<(), Error> {
    validate_with_array(raw, limits, &mut [], false, None, None, None, true, None)?;
    let mut failure = None;
    let mut callback = |index, range| {
        if failure.is_none() {
            failure = visit(index, range).err();
        }
    };
    validate_with_array(
        raw,
        limits,
        &mut [],
        false,
        None,
        None,
        None,
        true,
        Some(&mut callback),
    )?;
    failure.map_or(Ok(()), Err)
}

#[allow(clippy::too_many_arguments)]
fn validate_with_array<'callback>(
    raw: &[u8],
    limits: Limits,
    members: &mut [(&str, Option<std::ops::Range<usize>>)],
    object: bool,
    member_count: Option<&mut usize>,
    visit_member: Option<&mut MemberVisitor<'callback>>,
    comparison: Option<(&serde_json::Value, &mut bool)>,
    array: bool,
    visit_element: Option<&mut ElementVisitor<'callback>>,
) -> Result<(), Error> {
    #[cfg(test)]
    VALIDATION_PASSES.with(|passes| passes.set(passes.get() + 1));
    limits.validate()?;
    if raw.len() > limits.bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut output = Comparison {
        source: raw,
        position: 0,
    };
    let mut remaining = limits.nodes;
    let mut decoder = serde_json::Deserializer::from_slice(raw);
    let (expected, equal) = match comparison {
        Some((expected, equal)) => (Some(expected), Some(equal)),
        None => (None, None),
    };
    let seed = Seed {
        output: &mut output,
        remaining: &mut remaining,
        depth: 0,
        max_depth: limits.depth,
        members,
        require_object: object,
        require_array: array,
        member_count,
        visit_member,
        visit_element,
        expected,
        equal,
    };
    let result = seed.deserialize(&mut decoder);
    result.map_err(|error| {
        let text = error.to_string();
        if text.contains("RESOURCE_LIMIT") || text.contains("recursion limit") {
            Error("RESOURCE_LIMIT")
        } else {
            Error("NON_CANONICAL_JSON")
        }
    })?;
    decoder.end().map_err(|_| Error("NON_CANONICAL_JSON"))?;
    if output.position != raw.len() {
        return Err(Error("NON_CANONICAL_JSON"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{identity, json};

    fn limits() -> Limits {
        Limits {
            bytes: 1_048_576,
            depth: 64,
            nodes: 200_000,
            integer_digits: 4096,
        }
    }

    fn oracle(raw: &[u8], limits: Limits) -> bool {
        json::parse(raw, limits)
            .and_then(|value| identity::canonical(&value, limits))
            .is_ok_and(|canonical| canonical == raw)
    }

    fn equality_oracle(
        raw: &[u8],
        expected: &serde_json::Value,
        limits: Limits,
    ) -> Result<bool, Error> {
        validate_canonical(raw, limits).map(|()| json::parse(raw, limits).unwrap() == *expected)
    }

    #[test]
    fn canonical_equality_is_structural_without_expected_admission() {
        let mut deep = serde_json::Value::Null;
        for _ in 0..100 {
            deep = serde_json::json!([deep]);
        }
        let values = vec![
            serde_json::Value::Null,
            serde_json::json!(true),
            serde_json::json!(false),
            serde_json::json!(0),
            serde_json::json!(-1),
            serde_json::json!(9007199254740991_u64),
            serde_json::json!(-9007199254740991_i64),
            serde_json::json!(1.0),
            serde_json::json!(9007199254740992_u64),
            serde_json::json!(u64::MAX),
            serde_json::json!("λ😀\0\n\t\"\\/"),
            serde_json::json!([]),
            serde_json::json!({}),
            serde_json::json!([null, true, -1, {"λ": "😀"}]),
            serde_json::json!({"😀": 0, "\u{e000}": 1}),
            serde_json::json!({"a": null}),
            serde_json::json!({"b": null}),
            serde_json::json!([null]),
            serde_json::json!([null, null]),
            serde_json::json!("λ😀".repeat(1000)),
            serde_json::Value::Array(vec![serde_json::Value::Null; 100]),
            deep,
        ];
        for value in &values {
            let Ok(raw) = identity::canonical(value, limits()) else {
                continue;
            };
            for expected in &values {
                let exact = Limits {
                    bytes: raw.len(),
                    ..limits()
                };
                assert_eq!(
                    json::canonical_equals_value(&raw, expected, exact),
                    equality_oracle(&raw, expected, exact),
                    "raw={raw:?}, expected={expected:?}"
                );
            }
        }
        let tiny = Limits {
            bytes: 4,
            nodes: 1,
            depth: 1,
            ..limits()
        };
        for expected in &values {
            assert_eq!(
                canonical_equals_value(b"null", expected, tiny),
                Ok(expected == &serde_json::Value::Null)
            );
        }
        // Deliberately different from expected-side canonical encoding admission.
        let float = serde_json::json!(1.0);
        assert!(identity::canonical_matches(&float, b"null", tiny).is_err());
        assert_eq!(canonical_equals_value(b"null", &float, tiny), Ok(false));
    }

    #[test]
    fn selected_members_are_exact_complete_canonical_ranges() {
        let raw =
            "{\"\":null,\"child\":{\"row\":[{},0],\"λ\":\"😀\"},\"escaped\\\"\":true}".as_bytes();
        let (count, fields) = canonical_object_members(
            raw,
            limits(),
            ["child", "", "missing", "escaped\"", "child"],
        )
        .unwrap();
        assert_eq!(count, 3);
        assert_eq!(fields[0], fields[4]);
        assert_eq!(
            &raw[fields[0].clone().unwrap()],
            "{\"row\":[{},0],\"λ\":\"😀\"}".as_bytes()
        );
        assert_eq!(&raw[fields[1].clone().unwrap()], b"null");
        assert_eq!(fields[2], None);
        assert_eq!(&raw[fields[3].clone().unwrap()], b"true");
        for raw in [
            b"[]".as_slice(),
            b"{\"a\":0,\"a\":1}",
            b"{\"a\":0,\"b\":[}",
            b"{\"a\":0} ",
        ] {
            assert!(canonical_object_members(raw, limits(), ["a"]).is_err());
        }
        assert_eq!(
            canonical_object_members(
                b"{}",
                Limits {
                    nodes: 1,
                    ..limits()
                },
                ["child"]
            )
            .unwrap(),
            (0, [None])
        );
        assert_eq!(
            canonical_object_members(
                b"{\"a\":0}",
                Limits {
                    nodes: 1,
                    ..limits()
                },
                ["a"]
            ),
            Err(Error("RESOURCE_LIMIT"))
        );
    }

    #[test]
    fn canonical_screen_matches_tree_oracle_and_exact_limits() {
        for raw in [
            "null",
            "true",
            "false",
            "0",
            "-1",
            "9007199254740991",
            "-9007199254740991",
            r#""λ😀""#,
            r#""\u0000\b\t\n\f\r\"\\/""#,
            "[]",
            "{}",
            "[null,true,0,\"λ\",[],{}]",
            r#"{"":0,"a":[{},[1,2]],"z":null}"#,
            // UTF-16 puts the supplementary character BEFORE the BMP private-use key.
            "{\"😀\":0,\"\u{e000}\":1}",
            "{\"\u{e000}\":1,\"😀\":0}",
            r#"{"a":0,"a":1}"#,
            r#"{"a":0,"b":1,"a":2}"#,
            r#"{"z":0,"a":1}"#,
            " null",
            "null ",
            "[0, 1]",
            "{\"a\" :0}",
            r#""\u0061""#,
            r#""\/""#,
            r#""\u000A""#,
            "-0",
            "1.0",
            "1e0",
            "9007199254740992",
            "-9007199254740992",
            "18446744073709551616",
            "[",
            "{",
            "[0,]",
            "{\"a\":}",
            "null true",
            "",
            r#""\ud800""#,
            r#""\udfff""#,
            r#""\ud83d\ude00""#,
        ] {
            for nodes in [1, 2, 3, 4, 32] {
                for depth in [1, 2, 3, 64] {
                    for bytes in [1, raw.len().max(1), raw.len().saturating_sub(1).max(1)] {
                        let limits = Limits {
                            bytes,
                            nodes,
                            depth,
                            ..limits()
                        };
                        assert_eq!(
                            validate_canonical(raw.as_bytes(), limits).is_ok(),
                            oracle(raw.as_bytes(), limits),
                            "{raw:?} {limits:?}"
                        );
                        let parsed = json::parse(
                            raw.as_bytes(),
                            Limits {
                                bytes: 1_048_576,
                                nodes: 200_000,
                                depth: 64,
                                ..limits
                            },
                        )
                        .ok();
                        for expected in [
                            serde_json::Value::Null,
                            serde_json::json!({"mismatch": [1.0]}),
                            parsed.unwrap_or(serde_json::Value::Null),
                        ] {
                            assert_eq!(
                                canonical_equals_value(raw.as_bytes(), &expected, limits),
                                equality_oracle(raw.as_bytes(), &expected, limits),
                                "equality {raw:?} {limits:?} {expected:?}"
                            );
                        }
                    }
                }
            }
        }
        for raw in [&b"\xff"[..], &b"\"\xff\""[..]] {
            assert!(validate_canonical(raw, limits()).is_err());
            assert_eq!(
                canonical_equals_value(raw, &serde_json::Value::Null, limits()),
                equality_oracle(raw, &serde_json::Value::Null, limits())
            );
        }
    }

    #[test]
    fn canonical_equality_preserves_all_limit_fields_and_invalid_limits() {
        for raw in ["null", "[0]", r#"{"a":"λ"}"#] {
            for bytes in [0, 1, raw.len(), raw.len() + 1] {
                for nodes in [0, 1, 2, 4] {
                    for depth in [0, 1, 64, 65] {
                        for integer_digits in [0, 1, 4096] {
                            let selected = Limits {
                                bytes,
                                nodes,
                                depth,
                                integer_digits,
                            };
                            let expected = serde_json::json!([1.0]);
                            assert_eq!(
                                canonical_equals_value(raw.as_bytes(), &expected, selected),
                                equality_oracle(raw.as_bytes(), &expected, selected),
                                "{raw} {selected:?}"
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn canonical_equality_mismatch_keeps_late_raw_errors() {
        for raw in [
            r#"[false,{"a":0,"a":1}]"#,
            r#"[false,{"z":0,"a":1}]"#,
            r#"[false,"\u0061"]"#,
            r#"[false,"\ud800"]"#,
            r#"[false,9007199254740992]"#,
            r#"[false,1.0]"#,
            "[false,]",
            "[false] true",
            "[false,[[[null]]]]",
        ] {
            for nodes in [1, 2, 3, 8] {
                for depth in [1, 2, 3, 64] {
                    for bytes in [1, raw.len() - 1, raw.len()] {
                        let selected = Limits {
                            bytes,
                            nodes,
                            depth,
                            ..limits()
                        };
                        for expected in [serde_json::json!([true]), serde_json::json!({})] {
                            assert_eq!(
                                canonical_equals_value(raw.as_bytes(), &expected, selected),
                                equality_oracle(raw.as_bytes(), &expected, selected),
                                "{raw} {selected:?}"
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn canonical_screen_preserves_large_container_and_depth_admission() {
        // The two native counterexamples use arrays of distinct one-entry maps.
        // Build bytes directly, so this test does not construct their Value tree.
        let raw = format!("[{}]", vec!["{\"\":0}"; 99_999].join(","));
        let exact = Limits {
            nodes: 199_999,
            bytes: raw.len(),
            ..limits()
        };
        assert_eq!(validate_canonical(raw.as_bytes(), exact), Ok(()));
        assert_eq!(
            validate_canonical(
                raw.as_bytes(),
                Limits {
                    nodes: exact.nodes - 1,
                    ..exact
                }
            ),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(
            validate_canonical(
                raw.as_bytes(),
                Limits {
                    bytes: exact.bytes - 1,
                    ..exact
                }
            ),
            Err(Error("RESOURCE_LIMIT"))
        );
        for depth in [1, 2, 32, 64, 65] {
            let raw = format!("{}0{}", "[".repeat(depth), "]".repeat(depth));
            assert_eq!(
                validate_canonical(raw.as_bytes(), limits()).is_ok(),
                oracle(raw.as_bytes(), limits())
            );
        }
    }

    #[test]
    fn canonical_screen_accepts_generated_encodings_and_rejects_byte_mutations() {
        let mut values = vec![
            serde_json::Value::Null,
            serde_json::json!([true, false, -1, 0, 1]),
            serde_json::json!({"": "\0\n\t\\\"/", "λ": "😀"}),
        ];
        for _ in 0..5 {
            let next = serde_json::json!({"a": values, "😀": [], "\u{e000}": {}});
            let raw = identity::canonical(&next, limits()).unwrap();
            assert_eq!(validate_canonical(&raw, limits()), Ok(()));
            for index in 0..raw.len() {
                let mut altered = raw.clone();
                altered[index] = b' ';
                assert_eq!(
                    validate_canonical(&altered, limits()).is_ok(),
                    oracle(&altered, limits()),
                    "byte {index}"
                );
            }
            values = vec![next];
        }
    }

    #[test]
    fn canonical_screen_handles_long_escaped_keys_and_all_control_characters() {
        let controls: String = (0..=31).map(char::from).collect();
        let prefix = format!("{}{}", "λ😀\\\"".repeat(4096), controls);
        let value = serde_json::json!({
            format!("{prefix}a"): controls,
            format!("{prefix}b"): "\u{e000}😀/\u{2028}\u{2029}",
        });
        let raw = identity::canonical(&value, limits()).unwrap();
        assert_eq!(validate_canonical(&raw, limits()), Ok(()));
        for code in 0..=31 {
            let raw = format!(r#""\u{code:04x}""#);
            assert_eq!(
                validate_canonical(raw.as_bytes(), limits()).is_ok(),
                oracle(raw.as_bytes(), limits())
            );
        }
        for terminal in ["{}", "[]", "null"] {
            for depth in [1, 2, 63, 64] {
                let raw = format!("{}{}{}", "[".repeat(depth), terminal, "]".repeat(depth));
                for nodes in [depth, depth + 1] {
                    let exact = Limits {
                        bytes: raw.len(),
                        nodes,
                        ..limits()
                    };
                    assert_eq!(
                        validate_canonical(raw.as_bytes(), exact).is_ok(),
                        oracle(raw.as_bytes(), exact)
                    );
                }
            }
        }
    }
}
