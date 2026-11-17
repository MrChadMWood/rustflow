//! Pure wire validation. Valid messages are proposals, never execution permits.
use crate::{Error, Limits, identity, json::FieldRead, value};
use serde_json::{Value, json};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sender {
    Worker,
    Parent,
}
impl Sender {
    fn name(self) -> &'static str {
        match self {
            Self::Worker => "WORKER",
            Self::Parent => "PARENT",
        }
    }
    fn direction(self) -> &'static str {
        match self {
            Self::Worker => "WORKER_TO_PARENT",
            Self::Parent => "PARENT_TO_WORKER",
        }
    }
}

#[derive(Debug, Clone)]
pub struct Binding {
    pub channel_id: String,
    pub incarnation: String,
    pub owner_generation: u64,
    pub run_id: String,
    pub attempt_id: String,
    pub segment_id: String,
    pub task_path: String,
}
impl Binding {
    pub fn validate(&self, limits: Limits) -> Result<(), Error> {
        limits.validate()?;
        for (domain, id) in [
            ("channel", &self.channel_id),
            ("incarnation", &self.incarnation),
            ("run", &self.run_id),
            ("attempt", &self.attempt_id),
            ("segment", &self.segment_id),
        ] {
            if !identity::is_event_id(domain, id) {
                return Err(Error("INVALID_CHANNEL_BINDING"));
            }
        }
        if self.owner_generation == 0 || self.task_path.len() > limits.bytes {
            return Err(Error("INVALID_CHANNEL_BINDING"));
        }
        for segment in self.task_path.split('/') {
            let normalized = identity::normalized_identifiers(&[segment.to_owned()], limits)?;
            if normalized[0] != segment {
                return Err(Error("INVALID_CHANNEL_BINDING"));
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
pub struct ValidatedMessage {
    pub envelope: Value,
    /// Canonical digest for the owner's durable duplicate/conflict check.
    pub canonical_digest: String,
}

/// Portable wire facts only; a valid message is not execution authority.
#[derive(Clone, Debug)]
pub struct MessageMetadata {
    pub kind: String,
    pub canonical_digest: String,
}

pub fn unsigned(text: &str) -> Result<u64, Error> {
    if text.is_empty()
        || (text.len() > 1 && text.starts_with('0'))
        || !text.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(Error("INVALID_COUNTER"));
    }
    text.parse().map_err(|_| Error("INVALID_COUNTER"))
}

pub fn message_id(
    channel: &str,
    sender: Sender,
    sequence: u64,
    limits: Limits,
) -> Result<String, Error> {
    if !identity::is_event_id("channel", channel) {
        return Err(Error("INVALID_CHANNEL_BINDING"));
    }
    identity::content_id(
        "message",
        &json!([channel, sender.direction(), sequence.to_string()]),
        limits,
    )
}

fn public_id(text: &str, domain: Option<&str>) -> bool {
    let parts: Vec<_> = text.split(':').collect();
    if parts.len() != 3 || domain.is_some_and(|domain| domain != parts[0]) {
        return false;
    }
    match parts[1] {
        "r128" => identity::is_event_id(parts[0], text),
        "sha256" => {
            identity::CONTENT_DOMAINS.contains(&parts[0])
                && parts[2].len() == 64
                && parts[2]
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        }
        _ => false,
    }
}

fn tag_is(item: FieldRead<'_>, expected: &str) -> Result<bool, Error> {
    Ok(item.member("tag")?.is_some_and(|tag| {
        tag.text(Error("INVALID_MESSAGE_PAYLOAD"))
            .is_ok_and(|tag| tag == expected)
    }))
}

fn matches_type(
    item: FieldRead<'_>,
    kind: &str,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<bool, Error> {
    charge(1)?;
    for field in ["value", "decimal"] {
        if let Some(text) = item.as_value().and_then(|v| v[field].as_str()) {
            charge(text.len())?;
        }
    }
    if let Some(child_kind) = kind.strip_prefix("list:") {
        if !tag_is(item, "list")? {
            return Ok(false);
        }
        let Some(items) = item.member("items")? else {
            return Ok(false);
        };
        if items.array_len()?.is_none() {
            return Ok(false);
        }
        let mut valid = true;
        items.visit_array(&mut |_, item| {
            if valid {
                valid = matches_type(item, child_kind, charge)?;
            }
            Ok(())
        })?;
        return Ok(valid);
    }
    Ok(match kind {
        "value" => true,
        "uint" => {
            tag_is(item, "int")?
                && item.member("decimal")?.is_some_and(|text| {
                    text.text(Error("INVALID_MESSAGE_PAYLOAD"))
                        .is_ok_and(|text| unsigned(&text).is_ok())
                })
        }
        "text" | "bytes" | "map" => tag_is(item, kind)?,
        "nullable_id" if tag_is(item, "null")? => true,
        "id" | "nullable_id" => {
            tag_is(item, "text")?
                && item.member("value")?.is_some_and(|text| {
                    text.text(Error("INVALID_MESSAGE_PAYLOAD"))
                        .is_ok_and(|text| public_id(&text, None))
                })
        }
        _ => {
            let Some(domain) = kind.strip_prefix("id:") else {
                return Ok(false);
            };
            tag_is(item, "text")?
                && item.member("value")?.is_some_and(|text| {
                    text.text(Error("INVALID_MESSAGE_PAYLOAD"))
                        .is_ok_and(|text| public_id(&text, Some(domain)))
                })
        }
    })
}

pub fn validate_payload(
    kind: &str,
    sender: Sender,
    payload: &Value,
    limits: Limits,
) -> Result<(), Error> {
    validate_payload_read(kind, sender, FieldRead::Value(payload), limits)
}

pub fn validate_payload_read(
    kind: &str,
    sender: Sender,
    payload: FieldRead<'_>,
    limits: Limits,
) -> Result<(), Error> {
    validate_payload_read_with_meter(kind, sender, payload, limits, &mut |_| Ok(()))
}

fn validate_payload_read_with_meter(
    kind: &str,
    sender: Sender,
    payload: FieldRead<'_>,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    if let Some(value) = payload.as_value() {
        value::validate_with_meter(value, limits, charge)?;
    } else {
        value::validate_read(payload, limits)?;
    }
    if !tag_is(payload, "map")? {
        return Err(Error("INVALID_MESSAGE_PAYLOAD"));
    }
    // This catalog is a compiled local contract, never a worker-provided schema.
    let catalog: Value = serde_json::from_str(include_str!(
        "../../../schemas/message-payload-contracts.json"
    ))
    .map_err(|_| Error("UNSUPPORTED_PROTOCOL"))?;
    let spec = catalog["messages"]
        .get(kind)
        .ok_or(Error("UNSUPPORTED_MESSAGE"))?;
    if spec["sender"] != sender.name() {
        return Err(Error("WRONG_MESSAGE_SENDER"));
    }
    let fields = spec["field_types"]
        .as_object()
        .ok_or(Error("UNSUPPORTED_PROTOCOL"))?;
    let entries = payload
        .member("entries")?
        .ok_or(Error("INVALID_MESSAGE_PAYLOAD"))?;
    if entries.object_len()?.is_none() {
        return Err(Error("INVALID_MESSAGE_PAYLOAD"));
    }
    let empty = serde_json::Map::new();
    let optional = match spec.get("optional_field_types") {
        Some(value) => value.as_object().ok_or(Error("UNSUPPORTED_PROTOCOL"))?,
        None => &empty,
    };
    entries.visit_object(&mut |name, _| {
        charge(name.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
        if !fields.contains_key(name) && !optional.contains_key(name) {
            return Err(Error("INVALID_MESSAGE_PAYLOAD"));
        }
        Ok(())
    })?;
    if fields.keys().any(|name| optional.contains_key(name)) {
        return Err(Error("INVALID_MESSAGE_PAYLOAD"));
    }
    for (name, kind) in fields {
        let item = entries
            .member(name)?
            .ok_or(Error("INVALID_MESSAGE_PAYLOAD"))?;
        if !matches_type(
            item,
            kind.as_str().ok_or(Error("UNSUPPORTED_PROTOCOL"))?,
            charge,
        )? {
            return Err(Error("INVALID_MESSAGE_PAYLOAD"));
        }
    }
    for (name, kind) in optional {
        if let Some(item) = entries.member(name)?
            && !matches_type(
                item,
                kind.as_str().ok_or(Error("UNSUPPORTED_PROTOCOL"))?,
                charge,
            )?
        {
            return Err(Error("INVALID_MESSAGE_PAYLOAD"));
        }
    }
    Ok(())
}

pub fn validate(
    envelope: Value,
    binding: &Binding,
    sender: Sender,
    expected_sequence: u64,
    limits: Limits,
) -> Result<ValidatedMessage, Error> {
    let metadata = validate_read(
        FieldRead::Value(&envelope),
        binding,
        sender,
        expected_sequence,
        limits,
    )?;
    Ok(ValidatedMessage {
        envelope,
        canonical_digest: metadata.canonical_digest,
    })
}

pub fn validate_read(
    envelope: FieldRead<'_>,
    binding: &Binding,
    sender: Sender,
    expected_sequence: u64,
    limits: Limits,
) -> Result<MessageMetadata, Error> {
    validate_read_with_meter(
        envelope,
        binding,
        sender,
        expected_sequence,
        limits,
        &mut |_| Ok(()),
    )
}

/// Archive composition uses owned fields; native SOURCE callers retain the
/// original public entry and ordering. No budget is renewed here.
pub(crate) fn validate_read_with_meter(
    envelope: FieldRead<'_>,
    binding: &Binding,
    sender: Sender,
    expected_sequence: u64,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<MessageMetadata, Error> {
    charge(
        binding
            .task_path
            .len()
            .checked_mul(12)
            .and_then(|n| n.checked_add(512))
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    binding.validate(limits)?;
    const NAMES: [&str; 13] = [
        "major",
        "minor",
        "type",
        "channel_id",
        "incarnation",
        "owner_generation",
        "run_id",
        "attempt_id",
        "segment_id",
        "task_path",
        "message_id",
        "sequence",
        "payload",
    ];
    let (count, fields) = envelope.members(NAMES)?;
    let count = count.ok_or(Error("INVALID_FRAME"))?;
    if count != NAMES.len() || fields.iter().any(Option::is_none) {
        return Err(Error("INVALID_FIELDS"));
    }
    let field = |name| {
        NAMES
            .iter()
            .position(|candidate| *candidate == name)
            .and_then(|index| fields[index])
            .ok_or(Error("INVALID_FIELDS"))
    };
    if !field("major")?.equals_value(&json!(1))? || !field("minor")?.equals_value(&json!(0))? {
        return Err(Error("UNSUPPORTED_PROTOCOL"));
    }
    for (name, expected) in [
        ("channel_id", &binding.channel_id),
        ("incarnation", &binding.incarnation),
        ("run_id", &binding.run_id),
        ("attempt_id", &binding.attempt_id),
        ("segment_id", &binding.segment_id),
        ("task_path", &binding.task_path),
    ] {
        if field(name)?
            .text(Error("CHANNEL_BINDING_MISMATCH"))?
            .as_ref()
            != expected.as_str()
        {
            return Err(Error("CHANNEL_BINDING_MISMATCH"));
        }
    }
    let generation = unsigned(&field("owner_generation")?.text(Error("INVALID_COUNTER"))?)?;
    if generation != binding.owner_generation {
        return Err(Error("STALE_OWNER"));
    }
    let sequence = unsigned(&field("sequence")?.text(Error("INVALID_COUNTER"))?)?;
    if sequence != expected_sequence {
        return Err(Error("PROTOCOL_CONFLICT"));
    }
    let expected_id = message_id(&binding.channel_id, sender, sequence, limits)?;
    if field("message_id")?
        .text(Error("MESSAGE_IDENTITY_MISMATCH"))?
        .as_ref()
        != expected_id.as_str()
    {
        return Err(Error("MESSAGE_IDENTITY_MISMATCH"));
    }
    let kind = field("type")?.text(Error("INVALID_FRAME"))?;
    validate_payload_read_with_meter(&kind, sender, field("payload")?, limits, charge)?;
    let bytes = if let Some(value) = envelope.as_value() {
        std::borrow::Cow::Owned(identity::canonical_with_meter(value, limits, charge)?)
    } else {
        envelope.canonical_bytes(limits)?
    };
    charge(bytes.len())?;
    let canonical_digest = identity::blob_digest(&bytes);
    Ok(MessageMetadata {
        kind: kind.into_owned(),
        canonical_digest,
    })
}
