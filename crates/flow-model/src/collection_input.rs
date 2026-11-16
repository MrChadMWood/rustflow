//! Explicit references to ordered family DATA. Parsing establishes only closed
//! syntax; the native store authenticates family membership and every Result.
use crate::{Error, Limits, asset, identity, value, worker};
use serde::ser::{Serialize, SerializeStruct, Serializer};
use serde_json::{Value, json};

// Reserve this bounded representation before canonicalization owns its buffer
// or sorts field references. Field order changes no encoded byte count. Keep
// the caller's meter and first failure rather than opening a fresh allowance.
pub(crate) fn reserve_encoding(
    candidate: &Value,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<usize, Error> {
    use std::io::Write;
    struct Reservation<'a, F> {
        charge: &'a mut F,
        bytes: usize,
        maximum: usize,
        failure: Option<Error>,
    }
    impl<F: FnMut(usize) -> Result<(), Error>> Write for Reservation<'_, F> {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            let result = self
                .bytes
                .checked_add(bytes.len())
                .filter(|n| *n <= self.maximum)
                .ok_or(Error("RESOURCE_LIMIT"))
                .and_then(|total| {
                    (self.charge)(bytes.len())?;
                    Ok(total)
                });
            match result {
                Ok(total) => {
                    self.bytes = total;
                    Ok(bytes.len())
                }
                Err(error) => {
                    self.failure = Some(error);
                    Err(std::io::Error::other("collection reservation failed"))
                }
            }
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    fn visit<F: FnMut(usize) -> Result<(), Error>>(
        candidate: &Value,
        limits: Limits,
        depth: usize,
        left: &mut usize,
        out: &mut Reservation<'_, F>,
    ) -> std::io::Result<()> {
        if depth > limits.depth || *left == 0 {
            out.failure = Some(Error("RESOURCE_LIMIT"));
            return Err(std::io::Error::other("collection representation limit"));
        }
        *left -= 1;
        match candidate {
            Value::Array(items) => {
                out.write_all(b"[")?;
                for (index, item) in items.iter().enumerate() {
                    if index != 0 {
                        out.write_all(b",")?;
                    }
                    visit(item, limits, depth + 1, left, out)?;
                }
                out.write_all(b"]")
            }
            Value::Object(fields) => {
                out.write_all(b"{")?;
                for (index, (name, item)) in fields.iter().enumerate() {
                    if index != 0 {
                        out.write_all(b",")?;
                    }
                    serde_json::to_writer(&mut *out, name).map_err(std::io::Error::other)?;
                    out.write_all(b":")?;
                    visit(item, limits, depth + 1, left, out)?;
                }
                out.write_all(b"}")
            }
            _ => serde_json::to_writer(&mut *out, candidate).map_err(std::io::Error::other),
        }
    }
    limits.validate()?;
    let mut out = Reservation {
        charge,
        bytes: 0,
        maximum: limits.bytes,
        failure: None,
    };
    let mut left = limits.nodes;
    let result = visit(candidate, limits, 0, &mut left, &mut out);
    result.map_err(|_| out.failure.unwrap_or(Error("RESOURCE_LIMIT")))?;
    Ok(out.bytes)
}

/// A bounded borrowed reference, never a proof or a worker execution capability.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CollectionReference<'a> {
    producer_command_id: &'a str,
    output_name: &'a str,
    seal_id: &'a str,
    family_sequence: u64,
    family_digest: &'a str,
    // Exact wire size established by the complete bounded parse. This is
    // representation metadata, not membership proof or durable authority.
    encoded_bytes: usize,
}

impl<'a> CollectionReference<'a> {
    pub fn parse(candidate: &'a Value, limits: Limits) -> Result<Self, Error> {
        Self::parse_with_meter(candidate, limits, &mut |_| Ok(()))
    }

    pub fn parse_with_meter(
        candidate: &'a Value,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        let encoded_bytes = reserve_encoding(candidate, limits, charge)?;
        identity::canonical(candidate, limits)?;
        let fields = candidate
            .as_object()
            .ok_or(Error("INVALID_INPUT_COLLECTION"))?;
        value::exact_fields(
            fields,
            &[
                "kind",
                "producer_command_id",
                "output_name",
                "seal_id",
                "family_sequence",
                "family_digest",
            ],
        )
        .map_err(|_| Error("INVALID_INPUT_COLLECTION"))?;
        if candidate["kind"] != "WORKFLOW_EXPANSION_COLLECTION:1" {
            return Err(Error("INVALID_INPUT_COLLECTION"));
        }
        let text = |name: &str| {
            candidate[name]
                .as_str()
                .ok_or(Error("INVALID_INPUT_COLLECTION"))
        };
        let producer_command_id = text("producer_command_id")?;
        let output_name = text("output_name")?;
        let seal_id = text("seal_id")?;
        let family_digest = text("family_digest")?;
        if !identity::is_event_id("command", producer_command_id)
            || identity::normalized_identifiers(&[output_name.to_owned()], limits)?[0]
                != output_name
            || asset::content_ref(seal_id, "expansion").is_err()
            || !family_digest.strip_prefix("sha256:").is_some_and(|hex| {
                hex.len() == 64
                    && hex
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
        {
            return Err(Error("INVALID_INPUT_COLLECTION"));
        }
        let family_sequence = worker::unsigned(text("family_sequence")?)
            .map_err(|_| Error("INVALID_INPUT_COLLECTION"))?;
        if family_sequence == 0 || i64::try_from(family_sequence).is_err() {
            return Err(Error("INVALID_INPUT_COLLECTION"));
        }
        Ok(Self {
            producer_command_id,
            output_name,
            seal_id,
            family_sequence,
            family_digest,
            encoded_bytes,
        })
    }

    pub(crate) fn encoded_bytes(&self) -> usize {
        self.encoded_bytes
    }

    pub fn producer_command_id(&self) -> &'a str {
        self.producer_command_id
    }
    pub fn output_name(&self) -> &'a str {
        self.output_name
    }
    pub fn seal_id(&self) -> &'a str {
        self.seal_id
    }
    pub fn family_sequence(&self) -> u64 {
        self.family_sequence
    }
    pub fn family_digest(&self) -> &'a str {
        self.family_digest
    }

    pub fn to_value(&self) -> Value {
        json!(self)
    }
}

impl Serialize for CollectionReference<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut fields = serializer.serialize_struct("CollectionReference", 6)?;
        fields.serialize_field("kind", "WORKFLOW_EXPANSION_COLLECTION:1")?;
        fields.serialize_field("producer_command_id", self.producer_command_id)?;
        fields.serialize_field("output_name", self.output_name)?;
        fields.serialize_field("seal_id", self.seal_id)?;
        fields.serialize_field("family_sequence", &self.family_sequence.to_string())?;
        fields.serialize_field("family_digest", self.family_digest)?;
        fields.end()
    }
}
