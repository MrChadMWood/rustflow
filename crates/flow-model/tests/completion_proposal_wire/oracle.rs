//! Independent pre-proposal owned kernels, retained before the read refactor.
//! Binding, counter, message-id and identity encoders are unchanged dependencies.
use flow_model::{
    Error, Limits, identity,
    worker::{Binding, Sender, message_id, unsigned},
};
use serde_json::{Map, Value};

fn exact_fields(map: &Map<String, Value>, fields: &[&str]) -> Result<(), Error> {
    if map.len() != fields.len() || fields.iter().any(|field| !map.contains_key(*field)) {
        return Err(Error("INVALID_FIELDS"));
    }
    Ok(())
}

fn decimal(text: &str) -> bool {
    if text == "0" {
        return true;
    }
    let digits = text.strip_prefix('-').unwrap_or(text).as_bytes();
    !digits.is_empty()
        && (b'1'..=b'9').contains(&digits[0])
        && digits.iter().all(u8::is_ascii_digit)
}

fn base64url(text: &str) -> bool {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    if text.len() % 4 == 1 {
        return false;
    }
    let mut last = 0;
    for byte in text.bytes() {
        let Some(value) = ALPHABET.iter().position(|candidate| *candidate == byte) else {
            return false;
        };
        last = value;
    }
    match text.len() % 4 {
        2 => last & 15 == 0,
        3 => last & 3 == 0,
        _ => true,
    }
}

fn visit(value: &Value, limits: Limits, depth: usize, left: &mut usize) -> Result<(), Error> {
    if depth > limits.depth || *left == 0 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    *left -= 1;
    let map = value.as_object().ok_or(Error("INVALID_VALUE"))?;
    let tag = map
        .get("tag")
        .and_then(Value::as_str)
        .ok_or(Error("INVALID_VALUE"))?;
    let field = match tag {
        "null" => return exact_fields(map, &["tag"]),
        "bool" | "text" => "value",
        "int" => "decimal",
        "f64" => "bits",
        "bytes" => "base64url",
        "list" => "items",
        "map" => "entries",
        _ => return Err(Error("INVALID_VALUE")),
    };
    exact_fields(map, &["tag", field])?;
    let item = &map[field];
    let valid = match tag {
        "bool" => item.is_boolean(),
        "text" => item.is_string(),
        "int" => item.as_str().is_some_and(|s| {
            s.strip_prefix('-').unwrap_or(s).len() <= limits.integer_digits && decimal(s)
        }),
        "f64" => item.as_str().is_some_and(|s| {
            s.len() == 16
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                && u64::from_str_radix(s, 16).is_ok_and(|bits| f64::from_bits(bits).is_finite())
        }),
        "bytes" => item.as_str().is_some_and(base64url),
        "list" => {
            let values = item.as_array().ok_or(Error("INVALID_VALUE"))?;
            for value in values {
                visit(value, limits, depth + 1, left)?;
            }
            true
        }
        "map" => {
            let values = item.as_object().ok_or(Error("INVALID_VALUE"))?;
            for value in values.values() {
                visit(value, limits, depth + 1, left)?;
            }
            true
        }
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(Error("INVALID_VALUE"))
    }
}

pub fn value(value: &Value, limits: Limits) -> Result<Vec<u8>, Error> {
    limits.validate()?;
    let mut left = limits.nodes;
    visit(value, limits, 0, &mut left)?;
    identity::canonical(value, limits)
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

pub fn payload(kind: &str, sender: Sender, payload: &Value, limits: Limits) -> Result<(), Error> {
    value(payload, limits)?;
    if payload["tag"] != "map" {
        return Err(Error("INVALID_MESSAGE_PAYLOAD"));
    }
    let catalog: Value = serde_json::from_str(include_str!(
        "../../../../schemas/message-payload-contracts.json"
    ))
    .map_err(|_| Error("UNSUPPORTED_PROTOCOL"))?;
    let spec = catalog["messages"]
        .get(kind)
        .ok_or(Error("UNSUPPORTED_MESSAGE"))?;
    if spec["sender"]
        != match sender {
            Sender::Worker => "WORKER",
            Sender::Parent => "PARENT",
        }
    {
        return Err(Error("WRONG_MESSAGE_SENDER"));
    }
    let fields = spec["field_types"]
        .as_object()
        .ok_or(Error("UNSUPPORTED_PROTOCOL"))?;
    let entries = payload["entries"]
        .as_object()
        .ok_or(Error("INVALID_MESSAGE_PAYLOAD"))?;
    let empty = Map::new();
    let optional = match spec.get("optional_field_types") {
        Some(value) => value.as_object().ok_or(Error("UNSUPPORTED_PROTOCOL"))?,
        None => &empty,
    };
    if entries
        .keys()
        .any(|name| !fields.contains_key(name) && !optional.contains_key(name))
        || fields.keys().any(|name| optional.contains_key(name))
    {
        return Err(Error("INVALID_MESSAGE_PAYLOAD"));
    }
    for (name, kind) in fields {
        let item = entries.get(name).ok_or(Error("INVALID_MESSAGE_PAYLOAD"))?;
        if !matches_type(item, kind.as_str().ok_or(Error("UNSUPPORTED_PROTOCOL"))?) {
            return Err(Error("INVALID_MESSAGE_PAYLOAD"));
        }
    }
    for (name, kind) in optional {
        if let Some(item) = entries.get(name)
            && !matches_type(item, kind.as_str().ok_or(Error("UNSUPPORTED_PROTOCOL"))?)
        {
            return Err(Error("INVALID_MESSAGE_PAYLOAD"));
        }
    }
    Ok(())
}

pub fn worker(
    envelope: &Value,
    binding: &Binding,
    sender: Sender,
    expected_sequence: u64,
    limits: Limits,
) -> Result<String, Error> {
    binding.validate(limits)?;
    let fields = envelope.as_object().ok_or(Error("INVALID_FRAME"))?;
    exact_fields(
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
    payload(
        fields["type"].as_str().ok_or(Error("INVALID_FRAME"))?,
        sender,
        &fields["payload"],
        limits,
    )?;
    Ok(identity::blob_digest(&identity::canonical(
        envelope, limits,
    )?))
}
