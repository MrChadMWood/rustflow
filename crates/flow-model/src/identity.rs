//! D03 identity bytes. Data text is never normalized by canonicalization.

use crate::{Error, Limits};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, io::Write};
use unicode_normalization::UnicodeNormalization;

pub const CONTENT_DOMAINS: &[&str] = &[
    "source_snapshot",
    "source_map",
    "definition",
    "environment",
    "observation",
    "plan",
    "decision_delta",
    "result",
    "check",
    "candidate",
    "acceptance",
    "effect_intent",
    "effect_observation",
    "expansion",
    "run",
    "attempt",
    "segment",
    "continuation",
    "retention_root",
    "tombstone",
    "approval",
    "blueprint_manifest",
    "fingerprint",
    "message",
    "configuration",
    "policy",
    "profile",
    "scope",
    "contract",
];

pub const EVENT_DOMAINS: &[&str] = &[
    "workspace",
    "incarnation",
    "run",
    "attempt",
    "segment",
    "command",
    "acceptance",
    "effect_intent",
    "approval",
    "channel",
];

pub fn is_event_id(domain: &str, text: &str) -> bool {
    EVENT_DOMAINS.contains(&domain)
        && text
            .strip_prefix(&format!("{domain}:r128:"))
            .is_some_and(|id| {
                id.len() == 32
                    && id
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
}

pub fn hex(bytes: &[u8]) -> String {
    const ALPHABET: &[u8] = b"0123456789abcdef";
    let mut text = String::with_capacity(bytes.len().saturating_mul(2));
    for byte in bytes {
        text.push(ALPHABET[(byte >> 4) as usize] as char);
        text.push(ALPHABET[(byte & 15) as usize] as char);
    }
    text
}

pub fn blob_digest(bytes: &[u8]) -> String {
    format!("sha256:{}", hex(&Sha256::digest(bytes)))
}

struct BoundedBytes {
    bytes: Vec<u8>,
    maximum: usize,
}
impl Write for BoundedBytes {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > self.maximum - self.bytes.len() {
            return Err(std::io::Error::other("RESOURCE_LIMIT"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn encode(
    value: &Value,
    out: &mut BoundedBytes,
    limits: Limits,
    depth: usize,
    left: &mut usize,
) -> Result<(), Error> {
    if depth > limits.depth || *left == 0 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    *left -= 1;
    let write = |out: &mut BoundedBytes, bytes: &[u8]| {
        out.write_all(bytes).map_err(|_| Error("RESOURCE_LIMIT"))
    };
    match value {
        Value::Array(items) => {
            write(out, b"[")?;
            for (index, item) in items.iter().enumerate() {
                if index != 0 {
                    write(out, b",")?;
                }
                encode(item, out, limits, depth + 1, left)?;
            }
            write(out, b"]")
        }
        Value::Object(map) => {
            if map.len() > *left {
                return Err(Error("RESOURCE_LIMIT"));
            }
            write(out, b"{")?;
            let mut entries: Vec<_> = map.iter().collect();
            entries.sort_unstable_by(|(a, _), (b, _)| a.encode_utf16().cmp(b.encode_utf16()));
            for (index, (key, item)) in entries.into_iter().enumerate() {
                if index != 0 {
                    write(out, b",")?;
                }
                serde_json::to_writer(&mut *out, key).map_err(|_| Error("RESOURCE_LIMIT"))?;
                write(out, b":")?;
                encode(item, out, limits, depth + 1, left)?;
            }
            write(out, b"}")
        }
        Value::Number(number) => {
            let valid = number
                .as_i64()
                .is_some_and(|n| n.unsigned_abs() < (1 << 53))
                || number.as_u64().is_some_and(|n| n < (1 << 53));
            if !valid {
                return Err(Error("INVALID_STRUCTURAL_NUMBER"));
            }
            serde_json::to_writer(out, number).map_err(|_| Error("RESOURCE_LIMIT"))
        }
        _ => serde_json::to_writer(out, value).map_err(|_| Error("RESOURCE_LIMIT")),
    }
}

pub fn canonical(value: &Value, limits: Limits) -> Result<Vec<u8>, Error> {
    limits.validate()?;
    let mut out = BoundedBytes {
        bytes: Vec::new(),
        maximum: limits.bytes,
    };
    let mut left = limits.nodes;
    encode(value, &mut out, limits, 0, &mut left)?;
    Ok(out.bytes)
}

pub fn content_id(domain: &str, payload: &Value, limits: Limits) -> Result<String, Error> {
    if !CONTENT_DOMAINS.contains(&domain) {
        return Err(Error("UNKNOWN_IDENTITY_DOMAIN"));
    }
    let body = canonical(payload, limits)?;
    let mut digest = Sha256::new();
    digest.update(b"localflow\0");
    digest.update(1_u16.to_be_bytes());
    digest.update(
        u16::try_from(domain.len())
            .map_err(|_| Error("RESOURCE_LIMIT"))?
            .to_be_bytes(),
    );
    digest.update(domain.as_bytes());
    digest.update(
        u64::try_from(body.len())
            .map_err(|_| Error("RESOURCE_LIMIT"))?
            .to_be_bytes(),
    );
    digest.update(body);
    Ok(format!("{domain}:sha256:{}", hex(&digest.finalize())))
}

pub fn normalized_identifiers(values: &[String], limits: Limits) -> Result<Vec<String>, Error> {
    limits.validate()?;
    if values.len() > limits.nodes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut seen = BTreeSet::new();
    let mut result = Vec::new();
    let mut bytes = 0_usize;
    for value in values {
        // NFC can expand some scalars; charge the produced bytes while streaming.
        let mut normalized = String::new();
        for scalar in value.nfc() {
            bytes = bytes
                .checked_add(scalar.len_utf8())
                .ok_or(Error("RESOURCE_LIMIT"))?;
            if bytes > limits.bytes {
                return Err(Error("RESOURCE_LIMIT"));
            }
            if scalar.is_control() || matches!(scalar, '/' | '\\') {
                return Err(Error("INVALID_IDENTIFIER"));
            }
            normalized.push(scalar);
        }
        if normalized.is_empty() || normalized == "." || normalized == ".." {
            return Err(Error("INVALID_IDENTIFIER"));
        }
        if !seen.insert(normalized.clone()) {
            return Err(Error("IDENTIFIER_COLLISION"));
        }
        result.push(normalized);
    }
    Ok(result)
}
