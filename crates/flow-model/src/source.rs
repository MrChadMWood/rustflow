//! Exact UTF-8 byte provenance and passive map geometry, not compiler authority.
use crate::{Error, Limits, definition, identity, worker};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

fn content(domain: &str, value: &Value) -> bool {
    value
        .as_str()
        .and_then(|s| s.strip_prefix(&format!("{domain}:sha256:")))
        .is_some_and(|s| {
            s.len() == 64
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
}
fn shape(
    record: &Value,
    kind: &str,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    identity::canonical_with_meter(record, limits, charge)?;
    definition::validate_shape_with_meter(record, kind, limits, charge)?;
    if record["record_id"]
        != identity::content_id_with_meter(kind, &record["payload"], limits, charge)?
    {
        return Err(Error("IDENTITY_MISMATCH"));
    }
    Ok(())
}
pub fn validate_snapshot(record: &Value, limits: Limits) -> Result<(), Error> {
    validate_snapshot_with_meter(record, limits, &mut |_| Ok(()))
}

pub(crate) fn validate_snapshot_with_meter(
    record: &Value,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    shape(record, "source_snapshot", limits, charge)?;
    charge(256)?; // Three fixed-width admitted digest/policy references.
    let p = &record["payload"];
    if !content("policy", &p["capture_policy_id"]) {
        return Err(Error("INVALID_SOURCE_REFERENCE"));
    }
    if !p["source_blob"].is_null() && p["source_blob"] != p["original_digest"] {
        return Err(Error("INVALID_SOURCE_REFERENCE"));
    }
    Ok(())
}

/// Owns the exact bytes that were supplied, not a path to reopen later.
pub struct CapturedSource {
    record: Value,
    bytes: Vec<u8>,
}
impl CapturedSource {
    pub(crate) fn snapshot_record(
        bytes: &[u8],
        language: &str,
        policy: &str,
        limits: Limits,
    ) -> Result<Value, Error> {
        std::str::from_utf8(bytes).map_err(|_| Error("INVALID_SOURCE_ENCODING"))?;
        let digest = identity::blob_digest(bytes);
        let payload = json!({"language":language,"encoding":"UTF-8","original_digest":digest,
            "byte_count":bytes.len().to_string(),"capture_policy_id":policy,"source_blob":digest});
        let record = json!({"schema_version":1,"record_type":"source_snapshot",
            "record_id":identity::content_id("source_snapshot",&payload,limits)?,"payload":payload});
        validate_snapshot(&record, limits)?;
        Ok(record)
    }
    pub fn capture(
        bytes: &[u8],
        language: &str,
        policy: &str,
        limits: Limits,
        maximum: usize,
    ) -> Result<Self, Error> {
        if maximum == 0 {
            return Err(Error("INVALID_LIMITS"));
        }
        if bytes.len() > maximum || language.len() > limits.bytes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        std::str::from_utf8(bytes).map_err(|_| Error("INVALID_SOURCE_ENCODING"))?;
        let record = Self::snapshot_record(bytes, language, policy, limits)?;
        Ok(Self {
            record,
            bytes: bytes.to_vec(),
        })
    }
    pub fn from_retained(
        record: Value,
        bytes: Vec<u8>,
        limits: Limits,
        maximum: usize,
    ) -> Result<Self, Error> {
        validate_snapshot(&record, limits)?;
        if maximum == 0 || bytes.len() > maximum {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if record["payload"]["source_blob"].is_null() {
            return Err(Error("SOURCE_BYTES_UNAVAILABLE"));
        }
        let count = bytes.len().to_string();
        if record["payload"]["byte_count"].as_str() != Some(count.as_str())
            || record["payload"]["original_digest"] != identity::blob_digest(&bytes)
            || std::str::from_utf8(&bytes).is_err()
        {
            return Err(Error("CORRUPT_SOURCE_BYTES"));
        }
        Ok(Self { record, bytes })
    }
    pub fn record(&self) -> &Value {
        &self.record
    }
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
    /// Transfers the exact snapshot and bytes without cloning either owner.
    pub fn into_parts(self) -> (Value, Vec<u8>) {
        (self.record, self.bytes)
    }
}

pub fn validate_map(record: &Value, limits: Limits) -> Result<(), Error> {
    validate_map_with_meter(record, limits, &mut |_| Ok(()))
}

pub(crate) fn validate_map_with_meter(
    record: &Value,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    shape(record, "source_map", limits, charge)?;
    let payload = &record["payload"];
    let mut sources = BTreeSet::new();
    for id in payload["source_snapshot_ids"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?
    {
        charge(
            128usize
                .checked_mul(sources.len() + 2)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        if !content("source_snapshot", id)
            || !sources.insert(id.as_str().ok_or(Error("INVALID_RECORD"))?)
        {
            return Err(Error("INVALID_SOURCE_REFERENCE"));
        }
    }
    for entry in payload["entries"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?
    {
        let pointer = entry["semantic_pointer"]
            .as_str()
            .ok_or(Error("INVALID_SOURCE_POINTER"))?;
        charge(
            pointer
                .len()
                .checked_add(256)
                .and_then(|n| n.checked_add(128 * sources.len()))
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        if !pointer.is_empty() && !pointer.starts_with('/') {
            return Err(Error("INVALID_SOURCE_POINTER"));
        }
        let mut chars = pointer.chars();
        while let Some(c) = chars.next() {
            if c == '~' && !matches!(chars.next(), Some('0' | '1')) {
                return Err(Error("INVALID_SOURCE_POINTER"));
            }
        }
        let span = &entry["span"];
        if !sources.contains(
            span["source_id"]
                .as_str()
                .ok_or(Error("INVALID_SOURCE_REFERENCE"))?,
        ) {
            return Err(Error("INVALID_SOURCE_REFERENCE"));
        }
        let number =
            |key: &str| worker::unsigned(span[key].as_str().ok_or(Error("INVALID_SOURCE_SPAN"))?);
        if number("byte_start")? > number("byte_end")?
            || number("line")? == 0
            || number("column")? == 0
        {
            return Err(Error("INVALID_SOURCE_SPAN"));
        }
    }
    Ok(())
}

pub fn validate_map_bytes(
    record: &Value,
    captures: &[CapturedSource],
    limits: Limits,
    maximum: usize,
) -> Result<(), Error> {
    validate_map_bytes_inner(record, captures, limits, maximum)
}

fn validate_map_bytes_inner<T: std::borrow::Borrow<CapturedSource>>(
    record: &Value,
    captures: &[T],
    limits: Limits,
    maximum: usize,
) -> Result<(), Error> {
    validate_map(record, limits)?;
    if captures.len()
        != record["payload"]["source_snapshot_ids"]
            .as_array()
            .ok_or(Error("INVALID_RECORD"))?
            .len()
    {
        return Err(Error("SOURCE_BINDING_MISMATCH"));
    }
    let mut sources = BTreeMap::new();
    let mut total = 0usize;
    for capture in captures {
        let capture = capture.borrow();
        total = total
            .checked_add(capture.bytes.len())
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if total > maximum {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let id = capture.record["record_id"]
            .as_str()
            .ok_or(Error("INVALID_RECORD"))?;
        if sources.insert(id, capture).is_some() {
            return Err(Error("SOURCE_BINDING_MISMATCH"));
        }
    }
    for id in record["payload"]["source_snapshot_ids"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?
    {
        if !sources.contains_key(id.as_str().ok_or(Error("INVALID_RECORD"))?) {
            return Err(Error("SOURCE_BINDING_MISMATCH"));
        }
    }
    for entry in record["payload"]["entries"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?
    {
        let span = &entry["span"];
        let capture = sources
            .get(
                span["source_id"]
                    .as_str()
                    .ok_or(Error("INVALID_SOURCE_REFERENCE"))?,
            )
            .ok_or(Error("SOURCE_BINDING_MISMATCH"))?;
        let text =
            std::str::from_utf8(capture.bytes()).map_err(|_| Error("CORRUPT_SOURCE_BYTES"))?;
        for key in ["byte_start", "byte_end"] {
            let offset = worker::unsigned(span[key].as_str().ok_or(Error("INVALID_SOURCE_SPAN"))?)?;
            if offset > text.len() as u64 || !text.is_char_boundary(offset as usize) {
                return Err(Error("INVALID_SOURCE_SPAN"));
            }
        }
    }
    Ok(())
}

/// Stronger geometry for newly compiled Python maps. Legacy map coordinates
/// remain hints; this boundary additionally binds 1-based Unicode-scalar columns
/// and universal CR/LF/CRLF line numbers to the exact retained byte start.
pub fn validate_precise_map_bytes(
    record: &Value,
    captures: &[CapturedSource],
    limits: Limits,
    maximum: usize,
) -> Result<(), Error> {
    validate_precise_map_bytes_inner(record, captures, limits, maximum)
}

/// The same geometry boundary without copying an already owned root capture.
pub fn validate_precise_map_refs(
    record: &Value,
    captures: &[&CapturedSource],
    limits: Limits,
    maximum: usize,
) -> Result<(), Error> {
    validate_precise_map_bytes_inner(record, captures, limits, maximum)
}

fn validate_precise_map_bytes_inner<T: std::borrow::Borrow<CapturedSource>>(
    record: &Value,
    captures: &[T],
    limits: Limits,
    maximum: usize,
) -> Result<(), Error> {
    validate_map_bytes_inner(record, captures, limits, maximum)?;
    for entry in record["payload"]["entries"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?
    {
        let span = &entry["span"];
        let capture = captures
            .iter()
            .map(std::borrow::Borrow::borrow)
            .find(|capture| capture.record()["record_id"] == span["source_id"])
            .ok_or(Error("SOURCE_BINDING_MISMATCH"))?;
        let start = worker::unsigned(
            span["byte_start"]
                .as_str()
                .ok_or(Error("INVALID_SOURCE_SPAN"))?,
        )? as usize;
        let prefix = std::str::from_utf8(&capture.bytes()[..start])
            .map_err(|_| Error("INVALID_SOURCE_SPAN"))?;
        let (mut line, mut column) = (1u64, 1u64);
        let mut previous_cr = false;
        for character in prefix.chars() {
            match character {
                '\r' => {
                    line += 1;
                    column = 1;
                }
                '\n' => {
                    if !previous_cr {
                        line += 1;
                    }
                    column = 1;
                }
                _ => column += 1,
            }
            previous_cr = character == '\r';
        }
        if span["line"].as_str() != Some(line.to_string().as_str())
            || span["column"].as_str() != Some(column.to_string().as_str())
        {
            return Err(Error("SOURCE_LOCATION_MISMATCH"));
        }
    }
    Ok(())
}
