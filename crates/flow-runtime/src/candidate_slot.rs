//! Invocation-owned bulk candidate transport, never metadata or execution authority.
use flow_model::{Error, Limits, identity, json, profile::OperationalProfile, value::exact_fields};
use rustix::fs::{MemfdFlags, SealFlags, fcntl_get_seals, memfd_create};
use rustix::io::{FdFlags, fcntl_getfd};
use serde_json::{Value, json as object};
use std::{fs::File, os::unix::fs::FileExt};

pub(crate) struct CandidateSlot {
    file: File,
    limits: Limits,
}

impl CandidateSlot {
    pub(crate) fn new(
        profile: &OperationalProfile,
        outgoing: usize,
    ) -> Result<Option<Self>, Error> {
        if outgoing.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?
            > profile.limit("live_descriptors")?
        {
            return Ok(None);
        }
        let limits = Limits {
            bytes: profile
                .limits
                .bytes
                .min(profile.limit("memory_reservation_bytes")? / 8),
            depth: profile.limits.depth.min(32),
            nodes: profile.limits.nodes,
            integer_digits: profile.limits.integer_digits.min(20),
        };
        limits.validate()?;
        let fd = memfd_create(
            "rustflow-candidate-v1",
            MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING,
        )
        .map_err(|_| Error("CANDIDATE_SLOT_IO"))?;
        Ok(Some(Self {
            file: File::from(fd),
            limits,
        }))
    }

    pub(crate) fn file(&self) -> &File {
        &self.file
    }

    pub(crate) fn description(&self) -> Value {
        object!({"format":1,"bytes":self.limits.bytes.to_string(),"depth":self.limits.depth.to_string(),
            "nodes":self.limits.nodes.to_string(),"integer_digits":self.limits.integer_digits.to_string()})
    }

    pub(crate) fn read(
        self,
        description: &Value,
        mut tick: impl FnMut() -> Result<(), Error>,
    ) -> Result<Value, Error> {
        exact_fields(
            description
                .as_object()
                .ok_or(Error("INVALID_CANDIDATE_PAYLOAD"))?,
            &["sha256", "size_bytes"],
        )?;
        let size = description["size_bytes"]
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .ok_or(Error("INVALID_CANDIDATE_PAYLOAD"))?;
        let digest = description["sha256"]
            .as_str()
            .ok_or(Error("INVALID_CANDIDATE_PAYLOAD"))?;
        if size == 0 || size > self.limits.bytes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if !digest.strip_prefix("sha256:").is_some_and(|hex| {
            hex.len() == 64
                && hex
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        }) {
            return Err(Error("INVALID_CANDIDATE_PAYLOAD"));
        }
        tick()?;
        let required = SealFlags::SEAL | SealFlags::WRITE | SealFlags::SHRINK | SealFlags::GROW;
        if !fcntl_getfd(&self.file)
            .map_err(|_| Error("CANDIDATE_SLOT_IO"))?
            .contains(FdFlags::CLOEXEC)
            || !fcntl_get_seals(&self.file)
                .map_err(|_| Error("CANDIDATE_SLOT_IO"))?
                .contains(required)
        {
            return Err(Error("INVALID_CANDIDATE_SLOT"));
        }
        // Establish immutability before taking the size snapshot. A producer
        // must not resize between a metadata read and its final sealing.
        let info = self
            .file
            .metadata()
            .map_err(|_| Error("CANDIDATE_SLOT_IO"))?;
        if !info.is_file() || info.len() != size as u64 {
            return Err(Error("INVALID_CANDIDATE_SLOT"));
        }
        let mut raw = Vec::new();
        raw.try_reserve_exact(size)
            .map_err(|_| Error("RESOURCE_LIMIT"))?;
        let mut buffer = [0u8; 65536];
        let mut hasher = identity::BlobHasher::default();
        while raw.len() < size {
            tick()?;
            let count = match self.file.read_at(
                &mut buffer[..(size - raw.len()).min(65536)],
                raw.len() as u64,
            ) {
                Ok(0) => return Err(Error("CANDIDATE_SLOT_IO")),
                Ok(count) => count,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => return Err(Error("CANDIDATE_SLOT_IO")),
            };
            hasher.update(&buffer[..count])?;
            raw.extend_from_slice(&buffer[..count]);
        }
        if hasher.finish() != (digest.to_owned(), size as u64) {
            return Err(Error("CANDIDATE_DIGEST_MISMATCH"));
        }
        // The verified snapshot now owns the input to strict decode. Release
        // our descriptor before growing the decoded tree.
        let limits = self.limits;
        drop(self.file);
        tick()?;
        let value = json::parse_with_key_inclusive_capacity(&raw, limits)?;
        drop(raw);
        // A capacity refusal is still a payload quota, not a strict parse error.
        tick()?;
        let value = value.ok_or(Error("RESOURCE_LIMIT"))?;
        validate_payload(&value, limits)?;
        tick()?;
        Ok(value)
    }
}

fn validate_payload(value: &Value, limits: Limits) -> Result<(), Error> {
    // Decoded key/string bytes never exceed their disjoint wire spans (UTF-8
    // is preserved or represented by a longer escape). Strict decoding also
    // established depth, key-inclusive capacity and the safe integer range.
    fn check_integer_width(value: &Value, limit: usize) -> Result<(), Error> {
        match value {
            Value::Number(number) => {
                let integer = number.as_i64().ok_or(Error("INVALID_JSON"))?;
                let digits = integer.unsigned_abs().checked_ilog10().unwrap_or(0) as usize + 1;
                if digits + usize::from(integer < 0) > limit {
                    return Err(Error("RESOURCE_LIMIT"));
                }
            }
            Value::Array(items) => {
                for item in items {
                    check_integer_width(item, limit)?;
                }
            }
            Value::Object(items) => {
                for item in items.values() {
                    check_integer_width(item, limit)?;
                }
            }
            _ => (),
        }
        Ok(())
    }
    if limits.integer_digits < json::MAX_STRUCTURAL_INTEGER_WIDTH {
        check_integer_width(value, limits.integer_digits)?;
    }
    exact_fields(
        value
            .as_object()
            .ok_or(Error("INVALID_CANDIDATE_PAYLOAD"))?,
        &["definition", "source_map"],
    )?;
    if !value["definition"].is_object() || !value["source_map"].is_object() {
        return Err(Error("INVALID_CANDIDATE_PAYLOAD"));
    }
    Ok(())
}

#[cfg(test)]
#[path = "candidate_slot_tests.rs"]
mod tests;
