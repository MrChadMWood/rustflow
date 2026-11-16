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
        &self,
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
        tick()?;
        let value = json::parse(&raw, self.limits)?;
        drop(raw);
        tick()?;
        validate_payload(&value, self.limits)?;
        tick()?;
        Ok(value)
    }
}

fn validate_payload(value: &Value, limits: Limits) -> Result<(), Error> {
    fn visit(
        value: &Value,
        depth: usize,
        nodes: &mut usize,
        strings: &mut usize,
        limits: Limits,
    ) -> Result<(), Error> {
        *nodes = nodes.checked_sub(1).ok_or(Error("RESOURCE_LIMIT"))?;
        if depth > limits.depth {
            return Err(Error("RESOURCE_LIMIT"));
        }
        match value {
            Value::String(text) => {
                *strings = strings
                    .checked_sub(text.len())
                    .ok_or(Error("RESOURCE_LIMIT"))?;
            }
            Value::Number(number) => {
                if number.to_string().len() > limits.integer_digits {
                    return Err(Error("RESOURCE_LIMIT"));
                }
            }
            Value::Array(items) => {
                for item in items {
                    visit(item, depth + 1, nodes, strings, limits)?;
                }
            }
            Value::Object(items) => {
                for (key, item) in items {
                    *nodes = nodes.checked_sub(1).ok_or(Error("RESOURCE_LIMIT"))?;
                    *strings = strings
                        .checked_sub(key.len())
                        .ok_or(Error("RESOURCE_LIMIT"))?;
                    if depth + 1 > limits.depth {
                        return Err(Error("RESOURCE_LIMIT"));
                    }
                    visit(item, depth + 1, nodes, strings, limits)?;
                }
            }
            _ => (),
        }
        Ok(())
    }
    let mut nodes = limits.nodes;
    let mut strings = limits.bytes;
    visit(value, 0, &mut nodes, &mut strings, limits)?;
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
