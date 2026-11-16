//! Construction prefix DATA. Syntax, state, closure, binding and canonical gates
//! remain separate, so no owned generic tree is needed for the prefix checks.
//! This is not native authority or a bound on the later owned continuation.
use super::*;
use flow_model::json::{FieldRead, StructuralField};
use std::{borrow::Cow, collections::BTreeMap};

const CORRUPT: Error = Error("CORRUPT_STORE");
const FIELD_COUNT: usize = FIELDS.len() + 1;
const PATH_COUNT: usize = FIELD_COUNT + 1 + BINDING_FIELDS.len();

fn names() -> [&'static str; FIELD_COUNT] {
    std::array::from_fn(|index| {
        if index < FIELDS.len() {
            FIELDS[index]
        } else {
            "configuration_resolutions"
        }
    })
}

fn text(field: &StructuralField) -> Option<&str> {
    match field {
        StructuralField::Text(value) => Some(value),
        _ => None,
    }
}

pub(super) struct StructuralRoot<'a> {
    bytes: &'a [u8],
    limits: flow_model::Limits,
    fields: [StructuralField; FIELD_COUNT],
    root: StructuralField,
    bindings: [StructuralField; 6],
    shape: read_operation::LogicalShape,
}

impl<'a> StructuralRoot<'a> {
    pub(super) fn inspect(bytes: &'a [u8], limits: flow_model::Limits) -> Result<Self, Error> {
        let top = names().map(|name| [name]);
        let nested = BINDING_FIELDS.map(|name| ["bindings", name]);
        let paths: [&[&str]; PATH_COUNT] = std::array::from_fn(|index| -> &[&str] {
            if index < FIELD_COUNT {
                &top[index]
            } else if index == FIELD_COUNT {
                &[]
            } else {
                &nested[index - FIELD_COUNT - 1]
            }
        });
        let (stats, observations) =
            json::inspect_object_paths(bytes, limits, paths).map_err(|_| CORRUPT)?;
        let fields = std::array::from_fn(|index| observations[index].clone());
        let root = observations[FIELD_COUNT].clone();
        let bindings = std::array::from_fn(|index| observations[FIELD_COUNT + 1 + index].clone());
        Ok(Self {
            bytes,
            limits,
            fields,
            root,
            bindings,
            shape: read_operation::LogicalShape {
                nodes: stats.nodes(),
                depth: stats.max_depth(),
            },
        })
    }

    pub(super) fn shape(&self) -> read_operation::LogicalShape {
        self.shape
    }

    fn field(&self, name: &str) -> Option<&StructuralField> {
        names()
            .iter()
            .position(|candidate| *candidate == name)
            .map(|index| &self.fields[index])
    }

    pub(super) fn committed(&self) -> Result<bool, Error> {
        match self.field("state").and_then(text) {
            Some("COMMITTED") => Ok(true),
            Some("INTENDED") => Ok(false),
            _ => Err(CORRUPT),
        }
    }

    /// Call only after the native projection-version check, as in the original
    /// reader. Closure precedes binding shape/IDs, which precede canonical bytes.
    pub(super) fn close(self, committed: bool) -> Result<ClosedRoot<'a>, Error> {
        let required = if committed { FIELDS } else { INITIAL_FIELDS };
        let configuration =
            committed && self.field("configuration_resolutions") != Some(&StructuralField::Missing);
        if self.root != StructuralField::Object(required.len() + usize::from(configuration))
            || required
                .iter()
                .any(|name| self.field(name) == Some(&StructuralField::Missing))
        {
            return Err(CORRUPT);
        }
        if self.field("bindings") != Some(&StructuralField::Object(BINDING_FIELDS.len()))
            || self.bindings.contains(&StructuralField::Missing)
        {
            return Err(CORRUPT);
        }
        validate_binding_ids(|name| {
            BINDING_FIELDS
                .iter()
                .position(|candidate| *candidate == name)
                .and_then(|index| text(&self.bindings[index]))
        })
        .map_err(|_| CORRUPT)?;
        Ok(ClosedRoot {
            bytes: self.bytes,
            limits: self.limits,
            committed,
        })
    }
}

pub(super) struct ClosedRoot<'a> {
    bytes: &'a [u8],
    limits: flow_model::Limits,
    committed: bool,
}

impl<'a> ClosedRoot<'a> {
    pub(super) fn canonical(self) -> Result<RootCandidate<'a>, Error> {
        // Full structural admission at these same limits already succeeded.
        // The old encoder fits; remaining failure is its byte inequality.
        let (source, _, fields) =
            json::CanonicalSlice::object_members(self.bytes, self.limits, names())
                .map_err(|_| CORRUPT)?;
        Ok(RootCandidate {
            source,
            bytes: self.bytes,
            limits: self.limits,
            committed: self.committed,
            fields,
        })
    }
}

pub(super) struct RootCandidate<'a> {
    source: json::CanonicalSlice<'a>,
    bytes: &'a [u8],
    limits: flow_model::Limits,
    committed: bool,
    fields: [Option<FieldRead<'a>>; FIELD_COUNT],
}

impl<'a> RootCandidate<'a> {
    pub(super) fn read(&self) -> FieldRead<'a> {
        self.source.read()
    }

    pub(super) fn field(&self, name: &str) -> Option<FieldRead<'a>> {
        names()
            .iter()
            .position(|candidate| *candidate == name)
            .and_then(|index| self.fields[index])
    }

    pub(super) fn text(&self, name: &str) -> Result<Option<Cow<'a, str>>, Error> {
        self.field(name)
            .filter(|field| field.is_string())
            .map(|field| field.text(CORRUPT))
            .transpose()
    }

    pub(super) fn matches(&self, name: &str, expected: &Value) -> Result<bool, Error> {
        json::indexed_matches(self.field(name), expected)
    }

    pub(super) fn verify_header(
        &self,
        profile: &OperationalProfile,
        id: &str,
        sequence: i64,
    ) -> Result<(), Error> {
        if !self.matches("intent_id", &Value::from(id))?
            || !self.matches("profile_id", &Value::from(profile.profile_id.as_str()))?
        {
            return Err(CORRUPT);
        }
        let command = self.field("command").ok_or(CORRUPT)?;
        let request_digest = identity::blob_digest(&command.canonical_bytes(self.limits)?);
        if !self.matches("request_digest", &Value::from(request_digest))?
            || self.text("committed_sequence")?.as_deref() != Some(sequence.to_string().as_str())
        {
            return Err(CORRUPT);
        }
        Ok(())
    }

    fn encoded(&self, name: &str) -> Result<Cow<'a, [u8]>, Error> {
        // Every retained member came from this fully canonical SOURCE root.
        // Do not move a separate CURRENT encoder gate before the whole export.
        match self.field(name).ok_or(CORRUPT)? {
            FieldRead::Canonical(slice) => Ok(Cow::Borrowed(slice.bytes())),
            FieldRead::Value(_) => Err(CORRUPT),
        }
    }

    /// The original compact receipt, exported as bytes rather than a second tree.
    /// Definition/source-map IDs are read before the compact encoder gate, just
    /// as compact_outcome did. All retained member bytes remain unchanged.
    pub(super) fn compact_bytes(&self) -> Result<Cow<'a, [u8]>, Error> {
        if !self.committed {
            return Ok(Cow::Borrowed(self.bytes));
        }
        let definition = self
            .field("definition")
            .ok_or(CORRUPT)?
            .member("record_id")?
            .ok_or(CORRUPT)?
            .text(CORRUPT)?;
        let source_map = self
            .field("source_map")
            .ok_or(CORRUPT)?
            .member("record_id")?
            .ok_or(CORRUPT)?
            .text(CORRUPT)?;
        let members =
            object!({"format":1,"definition":definition.as_ref(),"source_map":source_map.as_ref()});
        let mut fields = BTreeMap::new();
        for name in names() {
            if self.field(name).is_some()
                && !matches!(
                    name,
                    "definition" | "source_map" | "implementation_descriptor"
                )
            {
                fields.insert(name, self.encoded(name)?);
            }
        }
        fields.insert(
            "members",
            Cow::Owned(identity::canonical(&members, self.limits)?),
        );
        encode_object(fields, self.limits).map(Cow::Owned)
    }

    pub(super) fn initial_bytes(&self, initial_sequence: i64) -> Result<Vec<u8>, Error> {
        let mut fields = BTreeMap::new();
        for name in INITIAL_FIELDS {
            fields.insert(*name, self.encoded(name)?);
        }
        fields.insert("state", Cow::Borrowed(b"\"INTENDED\""));
        fields.insert(
            "committed_sequence",
            Cow::Owned(identity::canonical(
                &Value::from(initial_sequence.to_string()),
                self.limits,
            )?),
        );
        encode_object(fields, self.limits)
    }
}

fn encode_object(
    fields: BTreeMap<&str, Cow<'_, [u8]>>,
    limits: flow_model::Limits,
) -> Result<Vec<u8>, Error> {
    // These private callers use only fixed ASCII field names, whose Rust and
    // canonical UTF-16 orders agree. No arbitrary map-order shortcut is exposed.
    let mut bytes = Vec::new();
    bytes.push(b'{');
    for (index, (name, value)) in fields.into_iter().enumerate() {
        let key = identity::canonical(&Value::from(name), limits)?;
        let length = bytes
            .len()
            .checked_add(usize::from(index != 0))
            .and_then(|n| n.checked_add(key.len()))
            .and_then(|n| n.checked_add(1))
            .and_then(|n| n.checked_add(value.len()))
            .and_then(|n| n.checked_add(1))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if length > limits.bytes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if index != 0 {
            bytes.push(b',');
        }
        bytes.extend_from_slice(&key);
        bytes.push(b':');
        bytes.extend_from_slice(&value);
    }
    bytes.push(b'}');
    // Aggregate node/depth gates are the original full compact/initial encoding
    // limits, not independent per-member allowances.
    json::validate_canonical(&bytes, limits)?;
    Ok(bytes)
}

#[cfg(test)]
#[path = "read_body_tests.rs"]
mod tests;
