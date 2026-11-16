//! Same-call borrowed JSON selections, never native record or task authority.
//! Canonical variants originate in completely screened candidate bytes; no
//! accessor materializes a candidate container or encodes a native expectation.
use super::*;
use std::borrow::Cow;

#[derive(Clone, Copy)]
pub(super) enum JsonRead<'a> {
    Value(&'a Value),
    Canonical {
        raw: &'a [u8],
        limits: flow_model::Limits,
    },
}

impl<'a> JsonRead<'a> {
    pub(super) fn path(self, names: &[&str]) -> Result<Option<Self>, Error> {
        let mut selected = Some(self);
        for name in names {
            selected = match selected {
                Some(value) => value.member(name)?,
                None => None,
            };
        }
        Ok(selected)
    }

    pub(super) fn member(self, name: &str) -> Result<Option<Self>, Error> {
        Ok(self.members([name])?.1[0])
    }

    /// Fixed-width range projection only, not schema closure or native proof.
    /// All raw members, including unselected data, remain completely validated.
    pub(super) fn members<const N: usize>(
        self,
        names: [&str; N],
    ) -> Result<(Option<usize>, [Option<Self>; N]), Error> {
        match self {
            Self::Value(value) => Ok((
                value.as_object().map(serde_json::Map::len),
                names.map(|name| value.get(name).map(Self::Value)),
            )),
            Self::Canonical { raw, limits } => {
                if raw.first() != Some(&b'{') {
                    return Ok((None, [None; N]));
                }
                #[cfg(test)]
                let measurement = runtime_admissions::scan_controls::begin(1, raw.len());
                let selected = json::canonical_object_members(raw, limits, names);
                #[cfg(test)]
                runtime_admissions::scan_controls::end(measurement);
                let (count, ranges) = selected?;
                Ok((
                    Some(count),
                    ranges.map(|range| {
                        range.map(|range| Self::Canonical {
                            raw: &raw[range],
                            limits,
                        })
                    }),
                ))
            }
        }
    }

    pub(super) fn text(self, error: Error) -> Result<Cow<'a, str>, Error> {
        match self {
            Self::Value(value) => value.as_str().map(Cow::Borrowed).ok_or(error),
            Self::Canonical { raw, .. } => serde_json::from_slice::<String>(raw)
                .map(Cow::Owned)
                .map_err(|_| error),
        }
    }

    pub(super) fn object_len(self) -> Result<Option<usize>, Error> {
        Ok(self.members([])?.0)
    }

    pub(super) fn is_null(self) -> bool {
        match self {
            Self::Value(value) => value.is_null(),
            Self::Canonical { raw, .. } => raw == b"null",
        }
    }

    pub(super) fn equals_value(self, expected: &Value) -> Result<bool, Error> {
        match self {
            Self::Value(value) => Ok(value == expected),
            Self::Canonical { raw, limits } => json::canonical_equals_value(raw, expected, limits),
        }
    }

    pub(super) fn equals(self, other: Self) -> Result<bool, Error> {
        match (self, other) {
            (Self::Value(value), other) | (other, Self::Value(value)) => other.equals_value(value),
            (Self::Canonical { raw, .. }, Self::Canonical { raw: other, .. }) => Ok(raw == other),
        }
    }
}

/// Match `get`, including absence versus present-null.
pub(super) fn optional_equals(
    left: Option<JsonRead<'_>>,
    right: Option<JsonRead<'_>>,
) -> Result<bool, Error> {
    match (left, right) {
        (Some(left), Some(right)) => left.equals(right),
        (None, None) => Ok(true),
        _ => Ok(false),
    }
}

/// Match immutable Value indexing only where the existing consumer used it.
/// There is no fabricated null candidate or loss of actual member presence.
pub(super) fn indexed_equals(
    left: Option<JsonRead<'_>>,
    right: Option<JsonRead<'_>>,
) -> Result<bool, Error> {
    match (left, right) {
        (Some(left), Some(right)) => left.equals(right),
        (None, None) => Ok(true),
        (Some(value), None) | (None, Some(value)) => Ok(value.is_null()),
    }
}

pub(super) fn indexed_matches(
    value: Option<JsonRead<'_>>,
    expected: &Value,
) -> Result<bool, Error> {
    match value {
        Some(value) => value.equals_value(expected),
        None => Ok(expected.is_null()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits() -> flow_model::Limits {
        flow_model::Limits {
            bytes: 1_048_576,
            nodes: 200_000,
            depth: 64,
            integer_digits: 64,
        }
    }

    #[test]
    fn borrowed_selections_keep_get_and_index_absence_distinct() {
        let limits = limits();
        for value in [
            Value::Null,
            object!({}),
            object!({"field":null}),
            object!({"field":[]}),
            object!({"field":{"nested":"escaped\nλ"}}),
        ] {
            let bytes = identity::canonical(&value, limits).unwrap();
            let raw = JsonRead::Canonical {
                raw: &bytes,
                limits,
            };
            let native = JsonRead::Value(&value);
            assert_eq!(raw.object_len(), native.object_len());
            assert_eq!(raw.is_null(), native.is_null());
            let names = ["field", "missing", "field"];
            let (raw_count, raw_fields) = raw.members(names).unwrap();
            let (native_count, native_fields) = native.members(names).unwrap();
            assert_eq!(raw_count, native_count);
            for (raw, native) in raw_fields.into_iter().zip(native_fields) {
                assert_eq!(optional_equals(raw, native), Ok(true));
            }
            for name in ["field", "missing"] {
                let left = raw.member(name).unwrap();
                let right = native.member(name).unwrap();
                assert_eq!(optional_equals(left, right), Ok(true));
                assert_eq!(optional_equals(left, None), Ok(value.get(name).is_none()));
                assert_eq!(
                    indexed_matches(left, &Value::Null),
                    Ok(value[name].is_null())
                );
                assert_eq!(indexed_equals(left, None), Ok(value[name].is_null()));
                if let Some(raw) = left {
                    assert_eq!(
                        raw.text(Error("SCALAR")),
                        right.unwrap().text(Error("SCALAR"))
                    );
                }
            }
            assert_eq!(
                optional_equals(
                    raw.path(&["field", "nested"]).unwrap(),
                    native.path(&["field", "nested"]).unwrap()
                ),
                Ok(true)
            );
        }
    }

    #[test]
    fn raw_equality_never_admits_or_encodes_native_expected_values() {
        let limits = limits();
        let raw = JsonRead::Canonical {
            raw: b"null",
            limits,
        };
        for expected in [
            object!(1.5),
            object!("x".repeat(limits.bytes + 1)),
            object!([null]),
            object!({"late":[{},{}]}),
        ] {
            assert_eq!(raw.equals_value(&expected), Ok(false));
            assert_eq!(raw.equals(JsonRead::Value(&expected)), Ok(false));
            assert_eq!(JsonRead::Value(&expected).equals(raw), Ok(false));
        }
        assert_eq!(optional_equals(None, Some(raw)), Ok(false));
        assert_eq!(indexed_equals(None, Some(raw)), Ok(true));
        let text = JsonRead::Canonical {
            raw: br#""escaped\n\"quote""#,
            limits,
        };
        assert_eq!(text.text(Error("SCALAR")).unwrap(), "escaped\n\"quote");
    }
}
