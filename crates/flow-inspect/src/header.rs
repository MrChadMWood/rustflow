//! Candidate standalone record transport: fixed `lf/1\n` before JSON.
//! This header does not enter the D03 content identity and is not LFAR.

use flow_model::{Error, Limits, identity, json, value};
use serde_json::Value;
use std::io::Read;

pub fn read_bounded(reader: impl Read, limit: usize) -> Result<Vec<u8>, Error> {
    let take = u64::try_from(limit)
        .ok()
        .and_then(|n| n.checked_add(1))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let mut bytes = Vec::new();
    reader
        .take(take)
        .read_to_end(&mut bytes)
        .map_err(|_| Error("READ_FAILED"))?;
    if bytes.len() > limit {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(bytes)
}

pub fn inspect(mut reader: impl Read, limits: Limits) -> Result<Value, Error> {
    limits.validate()?;
    let mut header = [0_u8; 5];
    reader
        .read_exact(&mut header)
        .map_err(|_| Error("INVALID_HEADER"))?;
    if &header != b"lf/1\n" {
        return Err(Error("UNSUPPORTED_FORMAT"));
    }
    let raw = read_bounded(reader, limits.bytes)?;
    let record = json::parse(&raw, limits)?;
    let envelope = record.as_object().ok_or(Error("INVALID_RECORD"))?;
    value::exact_fields(
        envelope,
        &["schema_version", "record_type", "record_id", "payload"],
    )?;
    if envelope["schema_version"] != 1 {
        return Err(Error("UNSUPPORTED_FORMAT"));
    }
    let domain = envelope["record_type"]
        .as_str()
        .ok_or(Error("INVALID_RECORD"))?;
    let payload = &envelope["payload"];
    let expected = identity::content_id(domain, payload, limits)?;
    if envelope["record_id"].as_str() != Some(&expected) {
        return Err(Error("IDENTITY_MISMATCH"));
    }
    match domain {
        "definition" => flow_model::definition::validate(&record, limits)?,
        "policy" if payload["kind"] == flow_model::publication_policy::KIND => {
            flow_model::publication_policy::parse_record(&record, limits)?;
        }
        "contract" | "check" => {
            flow_model::publication_policy::output_schema_check::validate_record(&record, limits)?
        }
        domain if flow_model::asset::DOMAINS.contains(&domain) => {
            flow_model::asset::parse_record(&record, limits)?;
        }
        domain if flow_model::release::DOMAINS.contains(&domain) => {
            flow_model::release::validate_record(&record, limits)?;
        }
        _ => return Err(Error("UNSUPPORTED_RECORD")),
    }
    Ok(record)
}
