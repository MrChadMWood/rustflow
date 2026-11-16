//! Explicit environment-backed grants; secret bytes never enter durable Values.
use flow_model::{Error, Limits, identity, value};
use serde_json::{Value, json};
use std::collections::BTreeSet;
#[path = "driver_screening.rs"]
mod driver_screening;
pub(crate) use driver_screening::{DeliveredDriverSecrets, DriverResolvedSecrets};
pub(crate) const DRIVER_SCREEN_WORKSPACE_BYTES: usize = 512;

#[derive(Default)]
/// Driver delivery state cannot be manufactured from replacement byte slices.
/// ```compile_fail
/// use flow_runtime::secrets::DeliveredDriverSecrets;
/// let _ = std::mem::size_of::<DeliveredDriverSecrets>();
/// ```
pub struct EnvironmentGrants {
    metadata: Vec<Value>,
    driver_resources: Vec<Value>,
    result_reporting: flow_model::result_reporting::ResultReporting,
}
impl EnvironmentGrants {
    pub fn new(metadata: &Value, limits: Limits) -> Result<Self, Error> {
        identity::canonical(metadata, limits)?;
        let entries = metadata.as_array().ok_or(Error("INVALID_SECRET_GRANT"))?;
        let mut seen = BTreeSet::new();
        for entry in entries {
            value::exact_fields(
                entry.as_object().ok_or(Error("INVALID_SECRET_GRANT"))?,
                &["reference_id", "capability_scope", "environment_name"],
            )?;
            for key in ["reference_id", "capability_scope", "environment_name"] {
                if entry[key].as_str().is_none_or(str::is_empty) {
                    return Err(Error("INVALID_SECRET_GRANT"));
                }
            }
            let name = entry["environment_name"]
                .as_str()
                .ok_or(Error("INVALID_SECRET_GRANT"))?;
            if !name
                .bytes()
                .enumerate()
                .all(|(i, b)| b == b'_' || b.is_ascii_alphabetic() || (i > 0 && b.is_ascii_digit()))
            {
                return Err(Error("INVALID_SECRET_GRANT"));
            }
            if !seen.insert((
                entry["reference_id"].as_str(),
                entry["capability_scope"].as_str(),
            )) {
                return Err(Error("INVALID_SECRET_GRANT"));
            }
        }
        let mut entries = entries.clone();
        entries.sort_by(|a, b| {
            (a["reference_id"].as_str(), a["capability_scope"].as_str())
                .cmp(&(b["reference_id"].as_str(), b["capability_scope"].as_str()))
        });
        Ok(Self {
            metadata: entries,
            driver_resources: Vec::new(),
            result_reporting: Default::default(),
        })
    }
    pub fn metadata(&self) -> Value {
        Value::Array(self.metadata.clone())
    }
    pub fn with_result_reporting(
        mut self,
        policy: flow_model::result_reporting::ResultReporting,
    ) -> Self {
        self.result_reporting = policy;
        self
    }
    pub fn result_reporting(&self) -> flow_model::result_reporting::ResultReporting {
        self.result_reporting
    }
    pub fn with_driver_resources(
        mut self,
        resources: &Value,
        limits: Limits,
    ) -> Result<Self, Error> {
        crate::provider_registry::validate_resources(resources, limits)?;
        self.driver_resources = resources
            .as_array()
            .ok_or(Error("INVALID_DRIVER_GRANT"))?
            .clone();
        Ok(self)
    }
    pub fn resource_metadata(&self) -> Value {
        Value::Array(self.driver_resources.clone())
    }
    fn selected(&self, reference: &Value) -> Result<&Value, Error> {
        self.metadata
            .iter()
            .find(|entry| {
                entry["reference_id"] == reference["reference_id"]
                    && entry["capability_scope"] == reference["capability_scope"]
            })
            .ok_or(Error("SECRET_NOT_AUTHORIZED"))
    }
    pub fn check(&self, references: &Value) -> Result<(), Error> {
        for reference in references
            .as_object()
            .ok_or(Error("INVALID_SECRET_REFERENCE"))?
            .values()
        {
            self.selected(reference)?;
        }
        Ok(())
    }
    /// Caller must hold and authorize the native task permission before this read.
    pub(crate) fn resolve(&self, references: &Value, cap: usize) -> Result<ResolvedSecrets, Error> {
        self.check(references)?;
        let mut result = Vec::new();
        let mut total = 0usize;
        for (input, reference) in references
            .as_object()
            .ok_or(Error("INVALID_SECRET_REFERENCE"))?
        {
            let entry = self.selected(reference)?;
            let bytes = SecretBytes(
                std::env::var(
                    entry["environment_name"]
                        .as_str()
                        .ok_or(Error("INVALID_SECRET_GRANT"))?,
                )
                .map_err(|_| Error("SECRET_UNAVAILABLE"))?
                .into_bytes(),
            );
            total = total
                .checked_add(bytes.0.len())
                .filter(|n| *n <= cap)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            if bytes.0.is_empty() {
                return Err(Error("SECRET_UNAVAILABLE"));
            }
            result.push((input.clone(), bytes));
        }
        Ok(ResolvedSecrets(result))
    }
}
pub(crate) struct SecretBytes(pub Vec<u8>);
impl Drop for SecretBytes {
    fn drop(&mut self) {
        // Best-effort lifetime minimization; not a compiler/allocator, swap,
        // crash-dump or operating-system physical-erasure guarantee.
        self.0.fill(0);
    }
}
pub(crate) struct ResolvedSecrets(Vec<(String, SecretBytes)>);
pub(crate) enum OrdinarySecrets {
    Owned(ResolvedSecrets),
    Shared(std::sync::Arc<ResolvedSecrets>),
}
impl std::ops::Deref for OrdinarySecrets {
    type Target = ResolvedSecrets;
    fn deref(&self) -> &ResolvedSecrets {
        match self {
            Self::Owned(value) => value,
            Self::Shared(value) => value,
        }
    }
}
impl ResolvedSecrets {
    #[cfg(test)]
    pub(crate) fn test_literals(patterns: &[&[u8]]) -> Self {
        Self(
            patterns
                .iter()
                .enumerate()
                .map(|(i, raw)| (i.to_string(), SecretBytes(raw.to_vec())))
                .collect(),
        )
    }
    pub(crate) fn literals(&self) -> impl Iterator<Item = &[u8]> {
        self.0.iter().map(|(_, bytes)| bytes.0.as_slice())
    }

    /// Retained requested capacities, not an allocator/RSS bound. Includes the
    /// shared allocation header and names already owned by private resolution.
    pub(crate) fn retained_bytes(&self) -> Option<usize> {
        let mut bytes = std::mem::size_of::<Vec<(String, SecretBytes)>>()
            .checked_add(2 * std::mem::size_of::<usize>())?
            .checked_add(
                self.0
                    .capacity()
                    .checked_mul(std::mem::size_of::<(String, SecretBytes)>())?,
            )?;
        for (name, raw) in self.0.iter() {
            bytes = bytes
                .checked_add(name.capacity())?
                .checked_add(raw.0.capacity())?;
        }
        Some(bytes)
    }
    /// Bounded known-pattern safeguard, not information-flow/non-exfiltration
    /// proof. Values have already passed the native parser's depth/node limits.
    pub(crate) fn screen_value(&self, value: &Value) -> Result<(), Error> {
        fn visit(value: &Value, raw: &[u8], digest: &[u8; 32]) -> bool {
            match value {
                Value::String(text) => driver_screening::sensitive(text, raw, digest),
                Value::Array(values) => values.iter().any(|value| visit(value, raw, digest)),
                Value::Object(values) => values.iter().any(|(key, value)| {
                    driver_screening::sensitive(key, raw, digest) || visit(value, raw, digest)
                }),
                _ => false,
            }
        }
        for (_, raw) in self.0.iter() {
            let mut digest = identity::sha256_bytes(&raw.0);
            let refused = visit(value, &raw.0, &digest);
            digest.fill(0);
            if refused {
                return Err(Error("SECRET_OUTPUT_REFUSED"));
            }
        }
        Ok(())
    }

    /// Scan proposed file bytes only after owned execution is quiescent, before
    /// content-addressed installation. This checks raw literals, not arbitrary
    /// encodings in file content. The ring and read buffer are bounded separately
    /// from the file size; no secret-derived digest is stored.
    pub(crate) fn screen_file(
        &self,
        file: &mut std::fs::File,
        limit: usize,
        deadline: std::time::Instant,
    ) -> Result<(), Error> {
        use std::io::{Read, Seek, SeekFrom};
        for (_, raw) in self.0.iter() {
            file.seek(SeekFrom::Start(0))
                .map_err(|_| Error("READ_FAILED"))?;
            let mut ring = SecretBytes(vec![0; raw.0.len()]);
            let mut buffer = SecretBytes(vec![0; 128]);
            let (mut count, mut total) = (0usize, 0usize);
            loop {
                if std::time::Instant::now() >= deadline {
                    return Err(Error("TASK_DEADLINE"));
                }
                let read = file.read(&mut buffer.0).map_err(|_| Error("READ_FAILED"))?;
                if read == 0 {
                    break;
                }
                total = total
                    .checked_add(read)
                    .filter(|n| *n <= limit)
                    .ok_or(Error("RESOURCE_LIMIT"))?;
                for byte in &buffer.0[..read] {
                    ring.0[count % raw.0.len()] = *byte;
                    count = count.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
                    if count >= raw.0.len()
                        && raw
                            .0
                            .iter()
                            .enumerate()
                            .all(|(i, expected)| ring.0[(count + i) % raw.0.len()] == *expected)
                    {
                        return Err(Error("SECRET_OUTPUT_REFUSED"));
                    }
                }
            }
        }
        Ok(())
    }
    pub fn frame(&self, binding: &Value, permit: &Value, references: &Value) -> EphemeralValue {
        let values: serde_json::Map<String, Value> = self
            .0
            .iter()
            .map(|(name, bytes)| {
                (
                    name.clone(),
                    Value::String(String::from_utf8_lossy(&bytes.0).into_owned()),
                )
            })
            .collect();
        let mut frame = json!({"kind":"SECRET_INPUTS","binding":binding,"permit_id":permit,"references":references,"values":null});
        frame["values"] = Value::Object(values);
        EphemeralValue(frame)
    }
}
pub(crate) struct EphemeralValue(pub Value);
fn scrub(value: &mut Value) {
    match value {
        Value::String(text) => {
            let mut bytes = std::mem::take(text).into_bytes();
            bytes.fill(0);
        }
        Value::Array(values) => {
            for v in values {
                scrub(v);
            }
        }
        Value::Object(values) => {
            for v in values.values_mut() {
                scrub(v);
            }
        }
        _ => {}
    }
}
impl Drop for EphemeralValue {
    fn drop(&mut self) {
        scrub(&mut self.0);
    }
}

/// Before any completion digest: secret-bearing tasks permit only fixed null or
/// failed slots, preventing secret or reversible values from becoming identities.
pub(crate) fn validate_completion(envelope: &Value, outputs: &Value) -> Result<(), Error> {
    flow_model::task_output::validate_restrictive_secret_completion(envelope, outputs)
}
