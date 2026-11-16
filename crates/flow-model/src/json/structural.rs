//! Non-materializing counterpart of the strict required-object-member parser.
//! Keep structural admission separate from canonical-byte validation so callers
//! can retain their original parse/canonical error and operation boundaries.

use crate::{Error, Limits};
use serde::de::{DeserializeSeed, Error as _, MapAccess, SeqAccess, Visitor};
use std::{collections::BTreeSet, fmt};

/// Counts from one successful strict structural traversal, without a Value tree.
/// Text counts decoded UTF-8 bytes, not encoded JSON bytes or String capacity.
/// These describe input structure only: they are not an allocation plan, memory
/// bound, domain validation, or permission to omit a caller's existing work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StructuralStats {
    nodes: usize,
    text_bytes: usize,
    objects: usize,
    object_entries: usize,
    max_depth: usize,
}

impl StructuralStats {
    pub fn nodes(&self) -> usize {
        self.nodes
    }
    pub fn text_bytes(&self) -> usize {
        self.text_bytes
    }
    pub fn objects(&self) -> usize {
        self.objects
    }
    pub fn object_entries(&self) -> usize {
        self.object_entries
    }
    pub fn max_depth(&self) -> usize {
        self.max_depth
    }

    /// Sum of node visits and decoded key/string byte lengths. A caller must
    /// explicitly justify the work model and debit this on its shared meter;
    /// collecting the counts neither debits nor renews any operation allowance.
    pub fn work_units(&self) -> Result<usize, Error> {
        self.nodes
            .checked_add(self.text_bytes)
            .ok_or(Error("RESOURCE_LIMIT"))
    }
}

struct RootObservation<'a, const N: usize> {
    names: [&'a str; N],
    present: [bool; N],
    count: Option<usize>,
}

/// Selected structural DATA, not a domain-valid value or native authority.
/// Containers retain only their length; unselected descendants are never owned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StructuralField {
    Missing,
    Null,
    Boolean(bool),
    Integer(i64),
    Text(String),
    Array(usize),
    Object(usize),
}

struct PathObserver<'names, const N: usize> {
    selected: [(&'names [&'names str], StructuralField); N],
    // None blocks descent through arrays or an unselected object prefix.
    path: Vec<Option<String>>,
}

fn matches_path(path: &[Option<String>], expected: &[&str]) -> bool {
    path.len() == expected.len()
        && path
            .iter()
            .zip(expected)
            .all(|(actual, expected)| actual.as_deref() == Some(*expected))
}

impl<const N: usize> PathObserver<'_, N> {
    fn enter_key(&mut self, key: &str) {
        let depth = self.path.len();
        let selected = self.selected.iter().any(|(expected, _)| {
            expected.len() > depth
                && expected[depth] == key
                && matches_path(&self.path, &expected[..depth])
        });
        self.path.push(selected.then(|| key.to_owned()));
    }

    fn enter_element(&mut self) {
        self.path.push(None);
    }

    fn leave(&mut self) {
        self.path.pop();
    }

    fn scalar(&mut self, value: StructuralField) {
        for (expected, observed) in self.selected.iter_mut() {
            if matches_path(&self.path, expected) {
                *observed = value.clone();
            }
        }
    }

    fn text(&mut self, value: &str) {
        for (expected, observed) in self.selected.iter_mut() {
            if matches_path(&self.path, expected) {
                *observed = StructuralField::Text(value.to_owned());
            }
        }
    }
}

struct Seed<'a, 'names, const N: usize, const P: usize> {
    remaining: &'a mut usize,
    stats: &'a mut StructuralStats,
    depth: usize,
    max_depth: usize,
    object_member: Option<&'a str>,
    require_object: bool,
    root: Option<&'a mut RootObservation<'names, N>>,
    observer: Option<&'a mut PathObserver<'names, P>>,
}

impl<'de, const N: usize, const P: usize> DeserializeSeed<'de> for Seed<'_, '_, N, P> {
    type Value = ();

    fn deserialize<D: serde::Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        if self.depth > self.max_depth || *self.remaining == 0 {
            return Err(D::Error::custom("RESOURCE_LIMIT"));
        }
        *self.remaining -= 1;
        self.stats.nodes += 1;
        self.stats.max_depth = self.stats.max_depth.max(self.depth);
        if self.require_object {
            deserializer.deserialize_map(self)
        } else {
            deserializer.deserialize_any(self)
        }
    }
}

impl<'names, const N: usize, const P: usize> Seed<'_, 'names, N, P> {
    fn child(&mut self) -> Seed<'_, 'names, N, P> {
        Seed {
            remaining: self.remaining,
            stats: self.stats,
            depth: self.depth + 1,
            max_depth: self.max_depth,
            object_member: None,
            require_object: false,
            root: None,
            observer: self.observer.as_deref_mut(),
        }
    }
}

impl<'de, const N: usize, const P: usize> Visitor<'de> for Seed<'_, '_, N, P> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("bounded structural JSON with typed data numbers")
    }
    fn visit_unit<E: serde::de::Error>(mut self) -> Result<(), E> {
        if let Some(observer) = self.observer.as_mut() {
            observer.scalar(StructuralField::Null);
        }
        Ok(())
    }
    fn visit_bool<E: serde::de::Error>(mut self, value: bool) -> Result<(), E> {
        if let Some(observer) = self.observer.as_mut() {
            observer.scalar(StructuralField::Boolean(value));
        }
        Ok(())
    }
    fn visit_i64<E: serde::de::Error>(mut self, value: i64) -> Result<(), E> {
        if value.unsigned_abs() > (1 << 53) - 1 {
            return Err(E::custom("STRUCTURAL_NUMBER_RANGE"));
        }
        if let Some(observer) = self.observer.as_mut() {
            observer.scalar(StructuralField::Integer(value));
        }
        Ok(())
    }
    fn visit_u64<E: serde::de::Error>(mut self, value: u64) -> Result<(), E> {
        if value > (1 << 53) - 1 {
            return Err(E::custom("STRUCTURAL_NUMBER_RANGE"));
        }
        if let Some(observer) = self.observer.as_mut() {
            observer.scalar(StructuralField::Integer(value as i64));
        }
        Ok(())
    }
    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<(), E> {
        Err(E::custom("STRUCTURAL_FLOAT_FORBIDDEN"))
    }
    fn visit_str<E: serde::de::Error>(mut self, text: &str) -> Result<(), E> {
        self.stats.text_bytes = self
            .stats
            .text_bytes
            .checked_add(text.len())
            .ok_or_else(|| E::custom("RESOURCE_LIMIT"))?;
        if let Some(observer) = self.observer.as_mut() {
            observer.text(text);
        }
        Ok(())
    }
    fn visit_seq<A: SeqAccess<'de>>(mut self, mut sequence: A) -> Result<(), A::Error> {
        let mut count = 0;
        loop {
            if let Some(observer) = self.observer.as_mut() {
                observer.enter_element();
            }
            let next = sequence.next_element_seed(self.child())?;
            if let Some(observer) = self.observer.as_mut() {
                observer.leave();
            }
            if next.is_none() {
                break;
            }
            count += 1;
        }
        if let Some(observer) = self.observer.as_mut() {
            observer.scalar(StructuralField::Array(count));
        }
        Ok(())
    }
    fn visit_map<A: MapAccess<'de>>(mut self, mut map: A) -> Result<(), A::Error> {
        // Unordered input must still detect nonadjacent duplicates at the parse
        // phase. Only active maps' keys survive, never their decoded values.
        let mut keys = BTreeSet::new();
        self.stats.objects += 1;
        let mut required_seen = self.object_member.is_none();
        while let Some(key) = map.next_key::<String>()? {
            if keys.contains(&key) {
                return Err(A::Error::custom("DUPLICATE_KEY"));
            }
            self.stats.object_entries += 1;
            self.stats.text_bytes = self
                .stats
                .text_bytes
                .checked_add(key.len())
                .ok_or_else(|| A::Error::custom("RESOURCE_LIMIT"))?;
            let required = self.object_member == Some(key.as_str());
            if let Some(observer) = self.observer.as_mut() {
                observer.enter_key(&key);
            }
            let mut child = self.child();
            child.require_object = required;
            map.next_value_seed(child)?;
            if let Some(observer) = self.observer.as_mut() {
                observer.leave();
            }
            required_seen |= required;
            if let Some(root) = self.root.as_mut() {
                for (name, present) in root.names.iter().zip(&mut root.present) {
                    *present |= *name == key;
                }
            }
            keys.insert(key);
        }
        if !required_seen {
            return Err(A::Error::custom("OBJECT_MEMBER_REQUIRED"));
        }
        if let Some(observer) = self.observer.as_mut() {
            observer.scalar(StructuralField::Object(keys.len()));
        }
        if let Some(root) = self.root {
            root.count = Some(keys.len());
        }
        Ok(())
    }
}

/// Strict structural admission equivalent to `parse_with_object_member`, but
/// without collecting values. Active maps retain keys for duplicate detection;
/// this is not a zero-allocation parser or an aggregate memory guarantee.
pub fn validate_with_object_member(raw: &[u8], limits: Limits, member: &str) -> Result<(), Error> {
    inspect_with_object_member(raw, limits, member).map(|_| ())
}

/// Strict structural admission equivalent to `json::parse`, without collecting
/// values. Active-map keys still remain live for duplicate detection.
pub fn validate(raw: &[u8], limits: Limits) -> Result<(), Error> {
    inspect(raw, limits).map(|_| ())
}

/// Admit generic structural JSON and return counts from that same traversal.
/// No partial summary escapes on malformed, duplicate, bounded or trailing input.
pub fn inspect(raw: &[u8], limits: Limits) -> Result<StructuralStats, Error> {
    inspect_with_member(raw, limits, None)
}

/// Inspect all input with the ordinary strict structural grammar and limits,
/// observing only decoded root-object member names. The count is `None` for a
/// non-object root and `Some(0)` for an empty object. Repeated requested names
/// each receive their own presence flag; nested member names are not observed.
/// No summary escapes unless the complete input, including its end, is valid.
///
/// Observation uses fixed arrays, not a Value tree. Duplicate-key sets and serde
/// decoding scratch still allocate: these counts are descriptive, not a memory
/// bound, domain validation, or a debit/permission on a caller's work budget.
pub fn inspect_root_members<const N: usize>(
    raw: &[u8],
    limits: Limits,
    names: [&str; N],
) -> Result<(StructuralStats, Option<usize>, [bool; N]), Error> {
    let mut root = RootObservation {
        names,
        present: [false; N],
        count: None,
    };
    let stats = inspect_observed::<N, 0>(raw, limits, None, Some(&mut root), None)?;
    Ok((stats, root.count, root.present))
}

/// Inspect selected paths through object members during the complete strict
/// structural traversal. An empty path observes the root. Arrays are observed
/// only as containers; string components never index their elements.
///
/// A selected ancestor distinguishes missing, null and non-object shapes. A
/// descendant alone is Missing for all of those cases; select its ancestor too
/// when the distinction matters. Text captures decoded UTF-8; containers capture
/// only their lengths, not child Values. Duplicate
/// requested paths each receive their own observation. No partial result escapes
/// malformed, duplicate, bounded or trailing input. This neither validates domain
/// meaning/canonical bytes nor debits or renews a caller's work allowance.
///
/// Selected text, active path storage, duplicate-key sets and serde scratch still
/// allocate. This is not a zero-allocation or aggregate-memory guarantee.
pub fn inspect_object_paths<const N: usize>(
    raw: &[u8],
    limits: Limits,
    paths: [&[&str]; N],
) -> Result<(StructuralStats, [StructuralField; N]), Error> {
    let mut observer = PathObserver {
        selected: paths.map(|path| (path, StructuralField::Missing)),
        path: Vec::new(),
    };
    let stats = inspect_observed::<0, N>(raw, limits, None, None, Some(&mut observer))?;
    Ok((stats, observer.selected.map(|(_, field)| field)))
}

/// Count strict input requiring the same root/object member as
/// `parse_with_object_member`, without collecting any values.
pub fn inspect_with_object_member(
    raw: &[u8],
    limits: Limits,
    member: &str,
) -> Result<StructuralStats, Error> {
    inspect_with_member(raw, limits, Some(member))
}

fn inspect_with_member(
    raw: &[u8],
    limits: Limits,
    member: Option<&str>,
) -> Result<StructuralStats, Error> {
    inspect_observed::<0, 0>(raw, limits, member, None, None)
}

fn inspect_observed<'names, const N: usize, const P: usize>(
    raw: &[u8],
    limits: Limits,
    member: Option<&str>,
    root: Option<&mut RootObservation<'names, N>>,
    observer: Option<&mut PathObserver<'names, P>>,
) -> Result<StructuralStats, Error> {
    limits.validate()?;
    if raw.len() > limits.bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut decoder = serde_json::Deserializer::from_slice(raw);
    let mut remaining = limits.nodes;
    let mut stats = StructuralStats {
        nodes: 0,
        text_bytes: 0,
        objects: 0,
        object_entries: 0,
        max_depth: 0,
    };
    Seed {
        remaining: &mut remaining,
        stats: &mut stats,
        depth: 0,
        max_depth: limits.depth,
        object_member: member,
        require_object: member.is_some(),
        root,
        observer,
    }
    .deserialize(&mut decoder)
    .map_err(|error| {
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
    Ok(stats)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::json;
    use serde_json::Value;

    fn limits() -> Limits {
        Limits {
            bytes: 1_048_576,
            depth: 64,
            nodes: 200_000,
            integer_digits: 4096,
        }
    }

    fn decoded_stats(value: &Value) -> StructuralStats {
        fn visit(value: &Value, depth: usize, stats: &mut StructuralStats) {
            stats.nodes += 1;
            stats.max_depth = stats.max_depth.max(depth);
            match value {
                Value::String(text) => stats.text_bytes += text.len(),
                Value::Array(values) => {
                    for value in values {
                        visit(value, depth + 1, stats);
                    }
                }
                Value::Object(fields) => {
                    stats.objects += 1;
                    stats.object_entries += fields.len();
                    for (key, value) in fields {
                        stats.text_bytes += key.len();
                        visit(value, depth + 1, stats);
                    }
                }
                _ => (),
            }
        }
        let mut stats = StructuralStats {
            nodes: 0,
            text_bytes: 0,
            objects: 0,
            object_entries: 0,
            max_depth: 0,
        };
        visit(value, 0, &mut stats);
        stats
    }

    fn observed_field(value: Option<&Value>) -> StructuralField {
        match value {
            None => StructuralField::Missing,
            Some(Value::Null) => StructuralField::Null,
            Some(Value::Bool(value)) => StructuralField::Boolean(*value),
            Some(Value::Number(value)) => StructuralField::Integer(value.as_i64().unwrap()),
            Some(Value::String(value)) => StructuralField::Text(value.clone()),
            Some(Value::Array(values)) => StructuralField::Array(values.len()),
            Some(Value::Object(values)) => StructuralField::Object(values.len()),
        }
    }

    #[test]
    fn object_path_observation_matches_full_admission_and_presence() {
        let paths: [&[&str]; 10] = [
            &[],
            &["state"],
            &["bindings"],
            &["bindings", "source_id"],
            &["bindings", "empty"],
            &["array", "0", "source_id"],
            &["", "λ"],
            &["state"],
            &["missing"],
            &["bindings", "missing"],
        ];
        let cases: &[&[u8]] = &[
            br#"{}"#,
            br#"{"state":"COMMITTED","bindings":{"source_id":"a","empty":null}}"#,
            " {\"state\":\"INTENDED\",\"bindings\":{\"source_id\":\"\\u0061\",\"empty\":\"\"},\"array\":[{\"source_id\":\"nested\"}],\"\":{\"λ\":true}} ".as_bytes(),
            br#"{"state":[],"bindings":false}"#,
            br#"{"state":null,"bindings":{"source_id":9007199254740991}}"#,
            br#"{"state":null,"\u0073tate":"COMMITTED"}"#,
            br#"{"state":"COMMITTED","bad":{"a":0,"b":0,"a":1}}"#,
            br#"{"state":"COMMITTED","bad":1.5}"#,
            br#"{"state":"COMMITTED","bad":9007199254740992}"#,
            br#"{"state":"COMMITTED"} trailing"#,
            b"{\"state\":\"\xff\"}",
            br#"[{"state":"COMMITTED"}]"#,
            br#""COMMITTED""#,
            b"null",
            b"true",
            b"-1",
        ];
        for raw in cases {
            for nodes in [0, 1, 2, 8, 64] {
                for depth in [0, 1, 2, 64] {
                    for bytes in [raw.len(), raw.len() - 1] {
                        let limits = Limits {
                            nodes,
                            depth,
                            bytes,
                            ..limits()
                        };
                        assert_eq!(
                            inspect_object_paths(raw, limits, paths),
                            json::parse(raw, limits).map(|value| {
                                let observed = paths.map(|path| {
                                    let mut selected = Some(&value);
                                    for name in path {
                                        selected = selected
                                            .and_then(Value::as_object)
                                            .and_then(|fields| fields.get(*name));
                                    }
                                    observed_field(selected)
                                });
                                (decoded_stats(&value), observed)
                            }),
                            "paths {raw:?} {limits:?}",
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn object_path_observation_skips_large_unselected_trees() {
        let chain = format!("{}0{}", r#"{"":"#.repeat(60), "}".repeat(60));
        let raw = format!(
            r#"{{"payload":[{}],"state":"INVALID"}}"#,
            vec![chain; 1_800].join(",")
        );
        json::SEED_VISITS.with(|visits| visits.set(0));
        let (stats, observed) = inspect_object_paths(
            raw.as_bytes(),
            limits(),
            [
                &[][..],
                &["state"][..],
                &["payload"][..],
                &["payload", "state"][..],
            ],
        )
        .unwrap();
        assert_eq!(json::SEED_VISITS.with(|visits| visits.get()), 0);
        assert_eq!(stats.nodes(), 109_803);
        assert_eq!(stats.max_depth(), 62);
        assert_eq!(
            observed,
            [
                StructuralField::Object(2),
                StructuralField::Text("INVALID".into()),
                StructuralField::Array(1_800),
                StructuralField::Missing,
            ]
        );
        assert_eq!(stats, inspect(raw.as_bytes(), limits()).unwrap());
    }

    fn assert_root_inspection_matches(raw: &[u8], limits: Limits) {
        let names = ["child", "x", "λ", "😀", "", "child", "missing", "\0"];
        let observed = json::inspect_root_members(raw, limits, names);
        assert_eq!(
            observed,
            json::parse(raw, limits).map(|value| {
                (
                    decoded_stats(&value),
                    value.as_object().map(|fields| fields.len()),
                    names.map(|name| value.get(name).is_some()),
                )
            }),
            "root observation {raw:?} {limits:?}"
        );
        assert_eq!(
            observed.map(|(stats, _, _)| stats),
            inspect(raw, limits),
            "unchanged structural result {raw:?} {limits:?}"
        );
        assert_eq!(
            inspect_root_members(raw, limits, []).map(|(stats, count, present)| {
                assert_eq!(present, [false; 0]);
                (stats, count)
            }),
            json::parse(raw, limits).map(|value| {
                (
                    decoded_stats(&value),
                    value.as_object().map(|fields| fields.len()),
                )
            }),
            "zero requested names {raw:?} {limits:?}"
        );
    }

    #[test]
    fn inspection_matches_decoded_structure_and_exact_parser_errors() {
        for raw in [
            "null",
            "true",
            "false",
            "0",
            "-1",
            "9007199254740991",
            "9007199254740992",
            "1.0",
            "1e0",
            "18446744073709551616",
            r#""λ😀""#,
            r#""\u0000\ud83d\ude00""#,
            r#""\ud800""#,
            "[]",
            "{}",
            "[[],{},\"x\",0]",
            r#"{"child":{}}"#,
            r#"{"child":{"items":[true,"λ",null]},"x":0}"#,
            r#"{"z":0,"child":{},"a":1}"#,
            r#"{"child":{},"x":0,"y":0,"x":1}"#,
            r#"{"child":{"x":0,"\u0078":1}}"#,
            r#"{"child":null}"#,
            r#"{"child":[]}"#,
            r#"{"child":{},"x":[0,]}"#,
            r#"{"child":{}} trailing"#,
            r#"{"child":{"x":0,"λ":1,"😀":null,"":false}}"#,
            r#"{"\u0063hild":null,"\u03bb":[],"\ud83d\ude00":{},"":0,"\u0000":true}"#,
            r#"{"z":0,"x":1,"\u0078":2}"#,
            r#"{"\ud800":0}"#,
            r#"{"\udc00":0}"#,
            r#"{"child":0,"late":{"x":0,"x":1}}"#,
        ] {
            for nodes in [1, 2, 3, 4, 32, 200_000] {
                for depth in [1, 2, 3, 64] {
                    for bytes in [raw.len().max(1), raw.len().saturating_sub(1).max(1)] {
                        let limits = Limits {
                            bytes,
                            nodes,
                            depth,
                            ..limits()
                        };
                        assert_eq!(
                            inspect(raw.as_bytes(), limits),
                            json::parse(raw.as_bytes(), limits).map(|value| decoded_stats(&value)),
                            "generic {raw} {limits:?}"
                        );
                        assert_root_inspection_matches(raw.as_bytes(), limits);
                        assert_eq!(
                            inspect_with_object_member(raw.as_bytes(), limits, "child"),
                            json::parse_with_object_member(raw.as_bytes(), limits, "child")
                                .map(|value| decoded_stats(&value)),
                            "typed {raw} {limits:?}"
                        );
                    }
                }
            }
        }
        for depth in [1, 2, 63, 64, 65] {
            let raw = format!("{}0{}", "[".repeat(depth), "]".repeat(depth));
            assert_eq!(
                inspect(raw.as_bytes(), limits()),
                json::parse(raw.as_bytes(), limits()).map(|value| decoded_stats(&value))
            );
            assert_root_inspection_matches(raw.as_bytes(), limits());
        }
    }

    #[test]
    fn root_inspection_observes_only_root_keys_and_decodes_requested_names() {
        for (raw, count, present) in [
            (r#"{}"#, Some(0), [false, false, false, false]),
            (r#"null"#, None, [false, false, false, false]),
            (r#"[ {"x":0,"😀":1} ]"#, None, [false, false, false, false]),
            (
                r#"{"nested":{"x":0,"😀":1}}"#,
                Some(1),
                [false, false, false, false],
            ),
            (
                r#"{"\u0078":null,"\ud83d\ude00":false}"#,
                Some(2),
                [true, true, true, false],
            ),
        ] {
            let (stats, observed_count, observed_present) =
                inspect_root_members(raw.as_bytes(), limits(), ["x", "😀", "x", "absent"]).unwrap();
            assert_eq!(observed_count, count, "{raw}");
            assert_eq!(observed_present, present, "{raw}");
            assert_eq!(Ok(stats), inspect(raw.as_bytes(), limits()));
            assert_root_inspection_matches(raw.as_bytes(), limits());
        }
        // Non-UTF-8 keys/values and incomplete late values must not yield the
        // otherwise already observed root members or count.
        for raw in [
            b"{\"x\":0,\"late\":\"\xff\"}".as_slice(),
            b"{\"x\":0,\"\xff\":null}",
            b"{\"x\":0,\"late\":",
            b"{\"x\":0} null",
            b"{\"x\":0,\"late\":1,\"x\":2}",
        ] {
            assert_root_inspection_matches(raw, limits());
            assert!(inspect_root_members(raw, limits(), ["x"]).is_err());
        }
    }

    #[test]
    fn root_inspection_preserves_structural_number_and_integer_digit_limits() {
        for integer_digits in [1, 2, 4096] {
            for raw in [
                "123",
                "-9007199254740991",
                r#"{"x":9007199254740991}"#,
                r#"{"x":9007199254740992}"#,
                r#"{"x":-9007199254740992}"#,
                r#"{"x":1.0}"#,
                r#"{"x":1e0}"#,
                r#"{"x":18446744073709551616}"#,
            ] {
                assert_root_inspection_matches(
                    raw.as_bytes(),
                    Limits {
                        integer_digits,
                        ..limits()
                    },
                );
            }
        }
    }

    #[test]
    fn inspection_counts_decoded_text_not_escapes_capacity_or_key_order() {
        let raw = br#"{"\u0041":"\u0000\uD83D\uDE00","\uD83D\uDE00":0}"#;
        let stats = inspect(raw, limits()).unwrap();
        assert_eq!(stats.nodes(), 3);
        assert_eq!(stats.text_bytes(), 10);
        assert_eq!(stats.objects(), 1);
        assert_eq!(stats.object_entries(), 2);
        assert_eq!(stats.max_depth(), 1);
        assert_eq!(stats.work_units(), Ok(13));
        let raw = format!(r#"{{"child":{{"row":"{}"}}}}"#, "\\u0000".repeat(10_000));
        let stats = inspect_with_object_member(raw.as_bytes(), limits(), "child").unwrap();
        assert_eq!(stats.nodes(), 3);
        assert_eq!(stats.text_bytes(), 10_008);
        assert_eq!(stats.work_units(), Ok(10_011));
        assert_eq!(
            stats,
            decoded_stats(&json::parse(raw.as_bytes(), limits()).unwrap())
        );
        // Reordering keys does not change the summary. It is not a DFS trace or
        // permission to reorder any caller's semantic validation or debits.
        assert_eq!(
            inspect(br#"{"z":0,"a":1}"#, limits()),
            inspect(br#"{"a":1,"z":0}"#, limits())
        );
    }

    #[test]
    fn inspection_admits_large_container_without_a_decoded_value_graph() {
        let raw = format!("[{}]", vec!["{\"\":0}"; 99_968].join(","));
        let stats = inspect(raw.as_bytes(), limits()).unwrap();
        assert_eq!(stats.nodes(), 199_937);
        assert_eq!(stats.objects(), 99_968);
        assert_eq!(stats.object_entries(), 99_968);
        assert_eq!(stats.text_bytes(), 0);
        assert_eq!(stats.max_depth(), 2);
        assert_eq!(stats.work_units(), Ok(199_937));
        assert_eq!(
            inspect(
                raw.as_bytes(),
                Limits {
                    nodes: 199_936,
                    ..limits()
                }
            ),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(
            inspect(
                raw.as_bytes(),
                Limits {
                    bytes: raw.len() - 1,
                    ..limits()
                }
            ),
            Err(Error("RESOURCE_LIMIT"))
        );
    }

    #[test]
    fn inspection_byte_mutations_preserve_errors_counts_and_encoded_work_bound() {
        let inputs: &[&[u8]] = &[
            br#"{"child":{"x":[0,"a",true,{},[]]},"a":"\u0000"}"#,
            br#"{"child":{},"a":0,"b":1,"a":2}"#,
            br#""\uD83D\uDE00""#,
            b"null",
        ];
        for original in inputs {
            for index in 0..original.len() {
                for byte in 0..=u8::MAX {
                    let mut raw = original.to_vec();
                    raw[index] = byte;
                    let limits = Limits {
                        bytes: raw.len(),
                        nodes: 32,
                        ..limits()
                    };
                    let parsed = json::parse(&raw, limits);
                    let inspected = inspect(&raw, limits);
                    assert_root_inspection_matches(&raw, limits);
                    assert_eq!(
                        inspected,
                        parsed.map(|value| decoded_stats(&value)),
                        "generic byte {index}={byte}"
                    );
                    assert_eq!(
                        inspect_with_object_member(&raw, limits, "child"),
                        json::parse_with_object_member(&raw, limits, "child")
                            .map(|value| decoded_stats(&value)),
                        "typed byte {index}={byte}"
                    );
                    if let Ok(stats) = inspected {
                        // Each admitted value consumes syntax bytes and every
                        // decoded text byte has at least one source byte. This
                        // bounds the summary sum, not heap or caller work.
                        assert!(stats.work_units().unwrap() <= raw.len());
                    }
                }
            }
        }
    }

    #[test]
    fn inspection_keeps_invalid_limit_errors_and_empty_member_semantics() {
        let raw = br#"{"":{}}"#;
        assert_eq!(
            inspect_with_object_member(raw, limits(), ""),
            json::parse_with_object_member(raw, limits(), "").map(|value| decoded_stats(&value))
        );
        for limits in [
            Limits {
                bytes: 0,
                ..limits()
            },
            Limits {
                depth: 0,
                ..limits()
            },
            Limits {
                nodes: 0,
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
            assert_root_inspection_matches(raw, limits);
            assert_eq!(inspect(raw, limits).err(), json::parse(raw, limits).err());
            assert_eq!(
                inspect_with_object_member(raw, limits, "").err(),
                json::parse_with_object_member(raw, limits, "").err()
            );
        }
    }
}
