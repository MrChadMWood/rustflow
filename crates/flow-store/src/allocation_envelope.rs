//! Private raw allocation/slot receipts through their original native joins.
//! Neither canonical bytes nor matching projection data confer native authority.

use super::*;
use std::ops::Range;

// Namespace inspection only, not allocation validation/producer authority.
pub(super) fn projection_workflow(raw: &[u8], p: &OperationalProfile) -> Result<String, Error> {
    // Complete canonical root validation implies structural and canonical acceptance
    // under the same bounds. All errors collapse here, with no intervening callback;
    // valid_intent remains the caller's later check.
    workflow_from_bytes(raw, p)
}

fn workflow_from_bytes(raw: &[u8], p: &OperationalProfile) -> Result<String, Error> {
    let (_, fields) = json::canonical_object_members(raw, p.limits, ["child"])
        .map_err(|_| Error("CORRUPT_STORE"))?;
    let child = &raw[fields[0].clone().ok_or(Error("CORRUPT_STORE"))?];
    let (_, fields) = json::canonical_object_members(child, p.limits, ["workflow_id"])
        .map_err(|_| Error("CORRUPT_STORE"))?;
    let owner = fields[0].clone().ok_or(Error("CORRUPT_STORE"))?;
    serde_json::from_slice(&child[owner]).map_err(|_| Error("CORRUPT_STORE"))
}

pub(super) struct Envelope {
    raw: Vec<u8>,
    stats: json::StructuralStats,
    count: usize,
    fields: [Option<Range<usize>>; 5],
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits() -> flow_model::Limits {
        flow_model::Limits {
            bytes: 1_048_576,
            depth: 64,
            nodes: 200_000,
            integer_digits: 4096,
        }
    }

    fn old_projection_workflow(raw: &[u8], p: &OperationalProfile) -> Result<String, Error> {
        json::validate(raw, p.limits).map_err(|_| Error("CORRUPT_STORE"))?;
        json::validate_canonical(raw, p.limits).map_err(|_| Error("CORRUPT_STORE"))?;
        workflow_from_bytes(raw, p)
    }

    fn projection_matches_old(raw: &[u8], p: &OperationalProfile, expected: Result<String, Error>) {
        let old = old_projection_workflow(raw, p);
        let actual = projection_workflow(raw, p);
        assert_eq!(actual, old, "{raw:?}, limits {:?}", p.limits);
        assert_eq!(actual, expected, "{raw:?}, limits {:?}", p.limits);
    }

    #[test]
    fn projection_owner_matches_old_for_generic_metadata_and_unchecked_intents() {
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        for metadata in [
            Value::Null,
            object!(false),
            object!(true),
            object!(0),
            object!(-9_007_199_254_740_991i64),
            object!(9_007_199_254_740_991u64),
            object!("\"\\\n\t\r\u{8}\u{c}\0λ😀"),
            object!([]),
            object!({}),
            object!({"😀":[null,false,true,-9007199254740991i64,9007199254740991u64],"\u{e000}":{"λ":"😀"}}),
        ] {
            for owner in ["workflow", "foreign-workflow", "", "invalid intent\n\0λ😀"] {
                // Extra fields and metadata have no allocation schema here.
                let body = object!({"a":metadata,"child":{"a":metadata,"workflow_id":owner,"z":metadata},"z":metadata});
                let raw = canonical(&body, &p).unwrap();
                projection_matches_old(&raw, &p, Ok(owner.to_owned()));
            }
        }
    }

    #[test]
    fn projection_owner_matches_old_for_shapes_and_unselected_corruption() {
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        for raw in [
            "null",
            "[]",
            "0",
            "true",
            "\"workflow\"",
            "{}",
            "{\"child\":null}",
            "{\"child\":[]}",
            "{\"child\":0}",
            "{\"child\":{}}",
            "{\"child\":{\"workflow_id\":null}}",
            "{\"child\":{\"workflow_id\":[]}}",
            "{\"child\":{\"workflow_id\":{}}}",
            "{\"child\":{\"workflow_id\":1}}",
            "{\"child\":{\"workflow_id\":false}}",
            // Root and child nonadjacent duplicates must not hide an owner.
            "{\"child\":{\"workflow_id\":\"foreign\"},\"z\":0,\"child\":{}}",
            "{\"child\":{\"workflow_id\":\"foreign\",\"z\":0,\"workflow_id\":\"foreign\"}}",
            "{\"z\":0,\"child\":{\"workflow_id\":\"foreign\"}}",
            "{\"child\":{\"z\":0,\"workflow_id\":\"foreign\"}}",
            // UTF-8 order is not canonical UTF-16 order, at either level.
            "{\"child\":{\"workflow_id\":\"foreign\"},\"\u{e000}\":0,\"😀\":1}",
            "{\"child\":{\"workflow_id\":\"foreign\",\"\u{e000}\":0,\"😀\":1}}",
        ] {
            projection_matches_old(raw.as_bytes(), &p, Err(Error("CORRUPT_STORE")));
        }

        // Every unselected value is screened, both before and after the owner,
        // including corruption in arbitrary nested metadata of a foreign row.
        for malformed in [
            "{\"b\":0,\"a\":1}",
            "{\"a\":0,\"b\":1,\"a\":2}",
            "{\"\u{e000}\":0,\"😀\":1}",
            "[0,]",
            "{\"a\":}",
            "\"\\u0061\"",
            "\"\\/\"",
            "\"\\ud800\"",
            "\"\\udc00\"",
            "1.0",
            "1e0",
            "1e999",
            "9007199254740992",
            "-9007199254740992",
            "18446744073709551616",
            "-0",
            "01",
            "+1",
            "1.",
            "1e",
            "--1",
            "NaN",
        ] {
            for raw in [
                format!("{{\"a\":{malformed},\"child\":{{\"workflow_id\":\"foreign\"}}}}"),
                format!("{{\"child\":{{\"workflow_id\":\"foreign\"}},\"z\":{malformed}}}"),
                format!("{{\"child\":{{\"a\":{malformed},\"workflow_id\":\"foreign\"}}}}"),
                format!("{{\"child\":{{\"workflow_id\":\"foreign\",\"z\":{malformed}}}}}"),
            ] {
                projection_matches_old(raw.as_bytes(), &p, Err(Error("CORRUPT_STORE")));
            }
        }

        let valid: &[u8] = b"{\"child\":{\"workflow_id\":\"foreign\"}}";
        for raw in [
            [b" ".as_slice(), valid].concat(),
            [valid, b"\n"].concat(),
            [b"\xef\xbb\xbf".as_slice(), valid].concat(),
            [valid, b"null"].concat(),
            b"{\"child\": {\"workflow_id\":\"foreign\"}}".to_vec(),
            b"{\"child\":{\"workflow_id\":\"\\u0066oreign\"}}".to_vec(),
            b"{\"a\":\"\xff\",\"child\":{\"workflow_id\":\"foreign\"}}".to_vec(),
            b"{\"child\":{\"workflow_id\":\"foreign\"},\"z\":\"\xff\"}".to_vec(),
            b"{\"child\":{\"workflow_id\":\"\xff\"}}".to_vec(),
        ] {
            projection_matches_old(&raw, &p, Err(Error("CORRUPT_STORE")));
        }
    }

    #[test]
    fn projection_owner_matches_old_at_root_limits_and_invalid_limits() {
        let mut p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        // Root and child extras consume nodes too; child-relative bounds must
        // never loosen the inherited root depth or whole-root node budget.
        for nesting in [0, 1, 61, 62] {
            let nested = format!("{}0{}", "[".repeat(nesting), "]".repeat(nesting));
            let raw = format!(
                "{{\"a\":[null,true],\"child\":{{\"a\":{nested},\"workflow_id\":\"foreign\",\"z\":{{}}}},\"z\":false}}"
            );
            p.limits = limits();
            let stats = json::inspect(raw.as_bytes(), p.limits).unwrap();
            let exact = flow_model::Limits {
                bytes: raw.len(),
                nodes: stats.nodes(),
                depth: stats.max_depth(),
                integer_digits: 1,
            };
            p.limits = exact;
            projection_matches_old(raw.as_bytes(), &p, Ok("foreign".to_owned()));
            for reduced in [
                flow_model::Limits {
                    bytes: exact.bytes - 1,
                    ..exact
                },
                flow_model::Limits {
                    nodes: exact.nodes - 1,
                    ..exact
                },
                flow_model::Limits {
                    depth: exact.depth - 1,
                    ..exact
                },
            ] {
                p.limits = reduced;
                projection_matches_old(raw.as_bytes(), &p, Err(Error("CORRUPT_STORE")));
            }
        }
        p.limits = limits();
        let too_deep = format!(
            "{{\"child\":{{\"a\":{}0{},\"workflow_id\":\"foreign\"}}}}",
            "[".repeat(63),
            "]".repeat(63)
        );
        projection_matches_old(too_deep.as_bytes(), &p, Err(Error("CORRUPT_STORE")));
        let raw = b"{\"child\":{\"workflow_id\":\"foreign\"}}";
        for invalid in [
            flow_model::Limits {
                bytes: 0,
                ..limits()
            },
            flow_model::Limits {
                nodes: 0,
                ..limits()
            },
            flow_model::Limits {
                depth: 0,
                ..limits()
            },
            flow_model::Limits {
                integer_digits: 0,
                ..limits()
            },
            flow_model::Limits {
                depth: 65,
                ..limits()
            },
        ] {
            p.limits = invalid;
            projection_matches_old(raw, &p, Err(Error("CORRUPT_STORE")));
        }
    }

    fn raw_slot(value: &Value, p: &OperationalProfile) -> Envelope {
        let raw = canonical(value, p).unwrap();
        let (count, fields) = json::canonical_object_members(
            &raw,
            p.limits,
            [
                "child",
                "incarnation",
                "owner_generation",
                "committed_sequence",
                "execution_segment",
            ],
        )
        .unwrap();
        // This representation oracle intentionally includes absent/wrong-type
        // children; native Envelope::read still requires the typed member.
        let stats = json::inspect(&raw, p.limits).unwrap();
        Envelope {
            raw,
            stats,
            count,
            fields,
        }
    }

    #[test]
    fn raw_metadata_key_identity_and_invocation_comparison_match_value_oracles() {
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        for metadata in [
            Value::Null,
            object!(true),
            object!(7),
            object!("λ😀"),
            object!([{}, {"λ":"😀"}]),
            object!({"😀":0,"\u{e000}":1}),
        ] {
            for segment in [None, Some(Value::Null), Some(object!({"index":"2"}))] {
                let mut body = object!({"child":{"workflow_id":"workflow","seal_id":metadata,"template_path":metadata,"ordinal":metadata,"row":[],"task":{"path":"task"},"command_id":"command","incarnation":"inc","owner_generation":"1"},"incarnation":"inc","owner_generation":"1","committed_sequence":"9"});
                if let Some(segment) = segment {
                    body["execution_segment"] = segment;
                }
                let raw = raw_slot(&body, &p);
                let child = raw.check_fields_and_sequence(&p, 9).unwrap();
                assert_eq!(
                    raw.slot_key(&child, &p).unwrap(),
                    slot_key(&body["child"], &p).unwrap()
                );
                assert_eq!(raw.workflow(&child).unwrap(), "workflow");
                assert_eq!(raw.task_path(&child, &p).unwrap(), "task");
                for expected_segment in [
                    None,
                    Some(Value::Null),
                    Some(object!({"index":"2"})),
                    Some(object!({})),
                ] {
                    let mut expected = object!({"owner_generation":"1"});
                    if let Some(segment) = expected_segment {
                        expected["execution_segment"] = segment;
                    }
                    assert_eq!(
                        raw.matches_invocation(&expected, &p).unwrap(),
                        body["owner_generation"] == expected["owner_generation"]
                            && body.get("execution_segment") == expected.get("execution_segment")
                    );
                }
            }
        }
    }

    #[test]
    fn selected_member_strings_borrow_ascii_and_preserve_escaped_unicode() {
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        for command in ["native-ascii", "not-an-event\n\0λ😀"] {
            let body = object!({"child":{"workflow_id":"workflow","seal_id":"seal","template_path":"path","ordinal":"0","row":{},"task":{"path":"path"},"command_id":command,"incarnation":"inc","owner_generation":"1"},"incarnation":"inc","owner_generation":"1","committed_sequence":"9"});
            let envelope = raw_slot(&body, &p);
            let child = envelope.check_fields_and_sequence(&p, 9).unwrap();
            let text = envelope.member_string(&child, 6).unwrap();
            assert_eq!(text, command);
            assert_eq!(
                matches!(text, std::borrow::Cow::Borrowed(_)),
                command == "native-ascii"
            );
            assert_eq!(envelope.command(&child).unwrap(), command);
        }
    }

    #[test]
    fn raw_slot_comparison_matches_value_oracle_without_early_shape_enforcement() {
        let mut p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        p.limits = limits();
        for segment in [None, Some(Value::Null), Some(object!({"a":[1,2]}))] {
            let mut body = object!({"child":{"command_id":"command","row":[{}]},"incarnation":"inc","owner_generation":"1","committed_sequence":"9"});
            if let Some(segment) = segment {
                body["execution_segment"] = segment;
            }
            let mut expected = body.clone();
            expected["committed_sequence"] = object!("10");
            let fields = expected
                .as_object()
                .unwrap()
                .keys()
                .cloned()
                .collect::<Vec<_>>();
            let mut candidates = vec![expected.clone()];
            let mut extra = expected.clone();
            extra["extra"] = object!([{}]);
            candidates.push(extra);
            for field in fields {
                let mut absent = expected.clone();
                absent.as_object_mut().unwrap().remove(&field);
                candidates.push(absent);
                for wrong in [
                    Value::Null,
                    object!([]),
                    object!({}),
                    object!(0),
                    object!("wrong"),
                ] {
                    let mut altered = expected.clone();
                    altered[&field] = wrong;
                    candidates.push(altered);
                }
            }
            for candidate in candidates {
                let slot = raw_slot(&candidate, &p);
                let allocation = raw_slot(&body, &p);
                assert_eq!(
                    slot.matches_allocation(&body, 10, &p).unwrap(),
                    slot_matches_allocation(&body, 10, &candidate).unwrap(),
                    "{candidate}"
                );
                assert_eq!(
                    slot.matches_raw_allocation(&allocation, 10).unwrap(),
                    slot_matches_allocation(&body, 10, &candidate).unwrap(),
                    "raw/raw {candidate}"
                );
            }
            // The complete expected slot grows by one byte, beyond this profile.
            // Original inequality must win instead of an encoding ResourceLimit.
            p.limits.bytes = canonical(&body, &p).unwrap().len();
            let mut wrong = body.clone();
            wrong["committed_sequence"] = object!("0");
            let slot = raw_slot(&wrong, &p);
            assert!(!slot.matches_allocation(&body, 10, &p).unwrap());
            p.limits = limits();
        }
    }
}

pub(super) struct Child {
    fields: [Range<usize>; 9],
}

#[cfg(test)]
thread_local! {
    static MATERIALIZATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(super) fn take_materializations() -> usize {
    MATERIALIZATIONS.with(std::cell::Cell::take)
}

impl Envelope {
    pub(super) fn read(
        c: &Connection,
        p: &OperationalProfile,
        sequence: i64,
        command: &str,
    ) -> Result<Self, Error> {
        Self::read_kind(c, p, sequence, KIND, command)
    }

    pub(super) fn read_slot(
        c: &Connection,
        p: &OperationalProfile,
        sequence: i64,
        workflow: &str,
    ) -> Result<Self, Error> {
        // Do not enforce allocation's closed root/child field sets here. Slot
        // command extraction and child authority precede slot equality.
        Self::read_kind(c, p, sequence, SLOT_KIND, workflow)
    }

    fn read_kind(
        c: &Connection,
        p: &OperationalProfile,
        sequence: i64,
        kind: &str,
        id: &str,
    ) -> Result<Self, Error> {
        let (raw, generation, incarnation) =
            file_outputs::read_fact_bytes(c, p, sequence, kind, id)?;
        let stats = read_operation::native_phase(c, || {
            file_outputs::note_fact_parse();
            json::inspect_with_object_member(&raw, p.limits, "child")
                .map_err(|_| Error("CORRUPT_STORE"))
        })?;
        let (count, fields) = read_operation::native_phase(c, || {
            // Structural admission already established node/depth/number limits.
            // Canonical spelling cannot exceed the admitted input byte length:
            // whitespace/alternate escapes only shrink, and ordering preserves
            // length. Thus encoding ResourceLimit is unreachable here; the
            // surrounding native phase retains deadline/failure precedence.
            json::canonical_object_members(
                &raw,
                p.limits,
                [
                    "child",
                    "incarnation",
                    "owner_generation",
                    "committed_sequence",
                    "execution_segment",
                ],
            )
            .map_err(|_| Error("CORRUPT_STORE"))
        })?;
        let envelope = Self {
            raw,
            stats,
            count,
            fields,
        };
        // Optional ownership fields retain their old read_fact comparisons;
        // required-field enforcement still occurs at the caller's old gate.
        for (index, expected) in [(1, incarnation), (2, generation.to_string())] {
            if let Some(range) = &envelope.fields[index] {
                if !envelope.string_matches(range, &expected)? {
                    return Err(Error("CORRUPT_STORE"));
                }
            }
        }
        Ok(envelope)
    }

    pub(super) fn bytes(&self) -> &[u8] {
        &self.raw
    }

    pub(super) fn stats(&self) -> json::StructuralStats {
        self.stats
    }

    pub(super) fn capacity(&self) -> usize {
        self.raw.capacity()
    }

    pub(super) fn member_bytes(&self, child: &Child, index: usize) -> &[u8] {
        &self.raw[child.fields[index].clone()]
    }

    pub(super) fn member_string(
        &self,
        child: &Child,
        index: usize,
    ) -> Result<std::borrow::Cow<'_, str>, Error> {
        // serde's borrowed-string visitor handles unescaped text without a
        // copy, while preserving acceptance of canonically escaped strings.
        struct Text;
        impl<'de> serde::de::Visitor<'de> for Text {
            type Value = std::borrow::Cow<'de, str>;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a string")
            }
            fn visit_borrowed_str<E: serde::de::Error>(
                self,
                s: &'de str,
            ) -> Result<Self::Value, E> {
                Ok(std::borrow::Cow::Borrowed(s))
            }
            fn visit_str<E: serde::de::Error>(self, s: &str) -> Result<Self::Value, E> {
                Ok(std::borrow::Cow::Owned(s.to_owned()))
            }
        }
        use serde::de::Deserializer;
        let mut decoder = serde_json::Deserializer::from_slice(self.member_bytes(child, index));
        decoder
            .deserialize_str(Text)
            .map_err(|_| Error("CORRUPT_STORE"))
    }

    pub(super) fn to_value(&self, p: &OperationalProfile) -> Result<Value, Error> {
        #[cfg(test)]
        MATERIALIZATIONS.with(|count| count.set(count.get() + 1));
        json::parse_with_object_member(&self.raw, p.limits, "child")
            .map_err(|_| Error("CORRUPT_STORE"))
    }

    pub(super) fn into_bytes(self) -> Vec<u8> {
        self.raw
    }

    fn child_bytes(&self) -> Result<&[u8], Error> {
        let child = self.fields[0].as_ref().ok_or(Error("CORRUPT_STORE"))?;
        Ok(&self.raw[child.clone()])
    }

    pub(super) fn slot_command(&self, p: &OperationalProfile) -> Result<String, Error> {
        let child = self.child_bytes()?;
        let (_, fields) = json::canonical_object_members(child, p.limits, ["command_id"])
            .map_err(|_| Error("CORRUPT_STORE"))?;
        let command = fields[0].as_ref().ok_or(Error("CORRUPT_STORE"))?;
        // Decode only this string. A wrong-type container rejects without ever
        // constructing its elements; other child fields remain deferred bytes.
        serde_json::from_slice(&child[command.clone()]).map_err(|_| Error("CORRUPT_STORE"))
    }

    pub(super) fn same_child(&self, other: &Self) -> Result<bool, Error> {
        Ok(self.child_bytes()? == other.child_bytes()?)
    }

    #[cfg(test)]
    pub(super) fn matches_allocation(
        &self,
        body: &Value,
        sequence: i64,
        p: &OperationalProfile,
    ) -> Result<bool, Error> {
        with_slot_fields(body, sequence, |fields| {
            if self.count != fields.len() {
                return Ok(false);
            }
            for (key, expected) in fields {
                let index = match *key {
                    "child" => 0,
                    "incarnation" => 1,
                    "owner_generation" => 2,
                    "committed_sequence" => 3,
                    "execution_segment" => 4,
                    _ => return Err(Error("CORRUPT_STORE")),
                };
                let Some(range) = &self.fields[index] else {
                    return Ok(false);
                };
                // Each expected member is a subset of the already admitted
                // allocation. Compare separately: building a complete expected
                // slot could exceed the byte cap when the sequence gains a digit,
                // incorrectly preempting an original inequality/CORRUPT_STORE.
                if canonical(expected, p)? != self.raw[range.clone()] {
                    return Ok(false);
                }
            }
            Ok(true)
        })
    }

    pub(super) fn check_fields_and_sequence(
        &self,
        p: &OperationalProfile,
        sequence: i64,
    ) -> Result<Child, Error> {
        if self.count != 4 + usize::from(self.fields[4].is_some())
            || self.fields[..4].iter().any(Option::is_none)
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let range = self.fields[0].as_ref().ok_or(Error("CORRUPT_STORE"))?;
        let (count, fields) = json::canonical_object_members(
            &self.raw[range.clone()],
            p.limits,
            [
                "workflow_id",
                "seal_id",
                "template_path",
                "ordinal",
                "row",
                "task",
                "command_id",
                "incarnation",
                "owner_generation",
            ],
        )
        .map_err(|_| Error("CORRUPT_STORE"))?;
        if count != 9 || fields.iter().any(Option::is_none) {
            return Err(Error("CORRUPT_STORE"));
        }
        let committed = self.fields[3].as_ref().ok_or(Error("CORRUPT_STORE"))?;
        if !self.string_matches(committed, &sequence.to_string())? {
            return Err(Error("CORRUPT_STORE"));
        }
        // Every selected field was checked present above. Build absolute ranges
        // without exposing tentative or caller-supplied offsets.
        let mut absolute = std::array::from_fn(|_| 0..0);
        for (target, field) in absolute.iter_mut().zip(fields) {
            let field = field.ok_or(Error("CORRUPT_STORE"))?;
            *target = range.start + field.start..range.start + field.end;
        }
        Ok(Child { fields: absolute })
    }

    fn string_matches(&self, range: &Range<usize>, value: &str) -> Result<bool, Error> {
        let expected = serde_json::to_vec(value).map_err(|_| Error("CORRUPT_STORE"))?;
        Ok(self.raw[range.clone()] == expected)
    }

    pub(super) fn command_matches(&self, child: &Child, command: &str) -> Result<bool, Error> {
        self.string_matches(&child.fields[6], command)
    }

    pub(super) fn command(&self, child: &Child) -> Result<String, Error> {
        serde_json::from_slice(&self.raw[child.fields[6].clone()])
            .map_err(|_| Error("CORRUPT_STORE"))
    }

    pub(super) fn slot_key(&self, child: &Child, p: &OperationalProfile) -> Result<String, Error> {
        // Exactly the old canonical object, in UTF-16 key order. Arbitrary
        // metadata values stay canonical byte slices, not decoded trees.
        let parts: [&[u8]; 7] = [
            b"{\"ordinal\":",
            &self.raw[child.fields[3].clone()],
            b",\"seal_id\":",
            &self.raw[child.fields[1].clone()],
            b",\"template_path\":",
            &self.raw[child.fields[2].clone()],
            b"}",
        ];
        let length = parts.iter().try_fold(0usize, |size, part| {
            size.checked_add(part.len()).ok_or(Error("RESOURCE_LIMIT"))
        })?;
        if length > p.limits.bytes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut bytes = Vec::with_capacity(length);
        for part in parts {
            bytes.extend_from_slice(part);
        }
        identity::CanonicalValue::from_canonical_bytes(bytes, p.limits)?.content_id("contract")
    }

    pub(super) fn workflow(&self, child: &Child) -> Result<String, Error> {
        serde_json::from_slice(&self.raw[child.fields[0].clone()])
            .map_err(|_| Error("CORRUPT_STORE"))
    }

    pub(super) fn namespace_workflow(&self, p: &OperationalProfile) -> Result<String, Error> {
        workflow_from_bytes(&self.raw, p)
    }

    pub(super) fn matches_invocation(
        &self,
        expected: &Value,
        p: &OperationalProfile,
    ) -> Result<bool, Error> {
        for (index, key) in [(2, "owner_generation"), (4, "execution_segment")] {
            match (&self.fields[index], expected.get(key)) {
                (None, None) => (),
                (Some(range), Some(value)) => {
                    if canonical(value, p)? != self.raw[range.clone()] {
                        return Ok(false);
                    }
                }
                _ => return Ok(false),
            }
        }
        Ok(true)
    }

    pub(super) fn matches_raw_allocation(
        &self,
        allocation: &Envelope,
        sequence: i64,
    ) -> Result<bool, Error> {
        if self.count != allocation.count {
            return Ok(false);
        }
        for index in 0..5 {
            match (&self.fields[index], &allocation.fields[index]) {
                (None, None) => (),
                (Some(actual), Some(expected)) => {
                    let matches = if index == 3 {
                        self.string_matches(actual, &sequence.to_string())?
                    } else {
                        self.raw[actual.clone()] == allocation.raw[expected.clone()]
                    };
                    if !matches {
                        return Ok(false);
                    }
                }
                _ => return Ok(false),
            }
        }
        Ok(true)
    }

    pub(super) fn task_path(&self, child: &Child, p: &OperationalProfile) -> Result<String, Error> {
        let task = &self.raw[child.fields[5].clone()];
        let (_, fields) = json::canonical_object_members(task, p.limits, ["path"])
            .map_err(|_| Error("CORRUPT_STORE"))?;
        let path = fields[0].as_ref().ok_or(Error("CORRUPT_STORE"))?;
        serde_json::from_slice(&task[path.clone()]).map_err(|_| Error("CORRUPT_STORE"))
    }

    pub(super) fn into_value(self, p: &OperationalProfile) -> Result<Value, Error> {
        #[cfg(test)]
        MATERIALIZATIONS.with(|count| count.set(count.get() + 1));
        json::parse_with_object_member(&self.raw, p.limits, "child")
            .map_err(|_| Error("CORRUPT_STORE"))
    }
}
