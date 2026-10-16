//! Pure wire validation. Valid messages are proposals, never execution permits.
use crate::{Error, Limits, identity, value};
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

fn matches_type(item: &Value, kind: &str) -> bool {
    if let Some(child_kind) = kind.strip_prefix("list:") {
        return item["tag"] == "list"
            && item["items"]
                .as_array()
                .is_some_and(|items| items.iter().all(|item| matches_type(item, child_kind)));
    }
    match kind {
        "value" => true,
        "uint" => {
            item["tag"] == "int"
                && item["decimal"]
                    .as_str()
                    .is_some_and(|text| unsigned(text).is_ok())
        }
        "text" | "bytes" | "map" => item["tag"] == kind,
        "nullable_id" if item["tag"] == "null" => true,
        "id" | "nullable_id" => {
            item["tag"] == "text"
                && item["value"]
                    .as_str()
                    .is_some_and(|text| public_id(text, None))
        }
        _ => kind.strip_prefix("id:").is_some_and(|domain| {
            item["tag"] == "text"
                && item["value"]
                    .as_str()
                    .is_some_and(|text| public_id(text, Some(domain)))
        }),
    }
}

pub fn validate_payload(
    kind: &str,
    sender: Sender,
    payload: &Value,
    limits: Limits,
) -> Result<(), Error> {
    value::validate(payload, limits)?;
    if payload["tag"] != "map" {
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
    let entries = payload["entries"]
        .as_object()
        .ok_or(Error("INVALID_MESSAGE_PAYLOAD"))?;
    if fields.len() != entries.len() {
        return Err(Error("INVALID_MESSAGE_PAYLOAD"));
    }
    for (name, kind) in fields {
        let item = entries.get(name).ok_or(Error("INVALID_MESSAGE_PAYLOAD"))?;
        if !matches_type(item, kind.as_str().ok_or(Error("UNSUPPORTED_PROTOCOL"))?) {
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
    binding.validate(limits)?;
    let fields = envelope.as_object().ok_or(Error("INVALID_FRAME"))?;
    value::exact_fields(
        fields,
        &[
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
        ],
    )?;
    if fields["major"] != 1 || fields["minor"] != 0 {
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
        if fields[name].as_str() != Some(expected.as_str()) {
            return Err(Error("CHANNEL_BINDING_MISMATCH"));
        }
    }
    let generation = unsigned(
        fields["owner_generation"]
            .as_str()
            .ok_or(Error("INVALID_COUNTER"))?,
    )?;
    if generation != binding.owner_generation {
        return Err(Error("STALE_OWNER"));
    }
    let sequence = unsigned(
        fields["sequence"]
            .as_str()
            .ok_or(Error("INVALID_COUNTER"))?,
    )?;
    if sequence != expected_sequence {
        return Err(Error("PROTOCOL_CONFLICT"));
    }
    let expected_id = message_id(&binding.channel_id, sender, sequence, limits)?;
    if fields["message_id"].as_str() != Some(expected_id.as_str()) {
        return Err(Error("MESSAGE_IDENTITY_MISMATCH"));
    }
    validate_payload(
        fields["type"].as_str().ok_or(Error("INVALID_FRAME"))?,
        sender,
        &fields["payload"],
        limits,
    )?;
    let canonical_digest = identity::blob_digest(&identity::canonical(&envelope, limits)?);
    Ok(ValidatedMessage {
        envelope,
        canonical_digest,
    })
}
