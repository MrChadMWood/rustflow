//! Opt-in local observation wire. Producer testimony, never task authority.
use crate::{Error, Limits, identity, json, profile::OperationalProfile, value, worker};
use serde_json::{Value, json as object};

pub mod event;
pub mod indexed;
pub const WIRE: &str = "rf-local-files-single-event-dev/1";
pub const CAPABILITY: &str = "observation-files-compat-single-event";
pub const CAPABILITY_VERSION: u64 = 2;
pub const POLICY: &str = "EXACT_NONSECRET_OBSERVATION_V1";
pub const SCHEMA_URL: &str = "urn:rustflow:openlineage:run-event-dev:1";
pub const BUNDLE: &[u8] =
    include_bytes!("../../../schemas/observation-run-event-dev-v1.schema.json");
pub fn bundle_digest() -> String {
    identity::blob_digest(BUNDLE)
}

type SharedMeter<T> = std::sync::Arc<dyn Fn(T) -> Result<(), Error> + Send + Sync>;

/// Source ceilings and monotone owned-memory admission. In a native invocation,
/// every source work unit additionally debits 64 units from the caller's existing
/// SQL/store-proof meter. Thus source work is a sublimit, not a second entitlement.
/// Standalone model tests can use `new`; native consumers use `with_shared_work`.
pub struct Budget {
    remaining: usize,
    shared_work: Option<SharedMeter<usize>>,
    memory: usize,
    staged: usize,
    descriptors: usize,
    shared_resources: Option<SharedMeter<Reservation>>,
    resource_owner: Option<std::sync::Arc<()>>,
    pub object_bytes: usize,
    pub limits: Limits,
}

/// An admission request, not a portable proof or an allocation credit. Native
/// callers attach these requests to their existing operation's authority.
#[derive(Clone, Copy)]
pub enum Reservation {
    SourceWork(usize),
    Memory(usize),
    Staging(usize),
    Descriptors(usize),
}
impl Budget {
    pub fn new(p: &OperationalProfile) -> Result<Self, Error> {
        Ok(Self {
            remaining: p.limit("observation_invocation_work")?,
            shared_work: None,
            memory: p.limit("parser_memory_bytes")?,
            staged: p.limit("observation_staging_bytes")?,
            descriptors: p.limit("live_descriptors")?,
            shared_resources: None,
            resource_owner: None,
            object_bytes: p
                .limit("observation_object_bytes")?
                .min(p.limit("observation_frame_bytes")?),
            limits: p.limits,
        })
    }
    /// A budget for checking one event RustFlow itself emits (not an ingest
    /// budget): one object of at most `object_bytes`, with work, memory and
    /// node limits sized so that the object bound is the only one an event
    /// of that size can reach.
    pub fn for_emitted(object_bytes: usize) -> Self {
        Self {
            remaining: object_bytes.saturating_mul(2),
            shared_work: None,
            memory: object_bytes.saturating_mul(256).saturating_add(1 << 20),
            staged: object_bytes,
            descriptors: 0,
            shared_resources: None,
            resource_owner: None,
            object_bytes,
            limits: Limits {
                bytes: object_bytes,
                depth: 64,
                nodes: object_bytes,
                integer_digits: 64,
            },
        }
    }
    pub fn with_shared_work(
        p: &OperationalProfile,
        meter: SharedMeter<usize>,
    ) -> Result<Self, Error> {
        let mut budget = Self::new(p)?;
        budget.shared_work = Some(meter);
        Ok(budget)
    }
    pub fn with_shared_resources(
        p: &OperationalProfile,
        work: SharedMeter<usize>,
        resources: SharedMeter<Reservation>,
        owner: std::sync::Arc<()>,
    ) -> Result<Self, Error> {
        let mut budget = Self::with_shared_work(p, work)?;
        budget.shared_resources = Some(resources);
        budget.resource_owner = Some(owner);
        Ok(budget)
    }
    pub fn has_resource_owner(&self, owner: &std::sync::Arc<()>) -> bool {
        self.resource_owner
            .as_ref()
            .is_some_and(|actual| std::sync::Arc::ptr_eq(actual, owner))
    }
    pub fn work(&mut self, units: usize) -> Result<(), Error> {
        if let Some(meter) = &self.shared_work {
            meter(units.checked_mul(64).ok_or(Error("RESOURCE_LIMIT"))?)?;
        }
        if let Some(reserve) = &self.shared_resources {
            return reserve(Reservation::SourceWork(units));
        }
        let next = self.remaining.checked_sub(units);
        self.remaining = next.unwrap_or(0);
        next.map(|_| ()).ok_or(Error("RESOURCE_LIMIT"))
    }
    pub fn bytes(&mut self, bytes: usize, passes: usize) -> Result<(), Error> {
        let visits = bytes.checked_mul(passes).ok_or(Error("RESOURCE_LIMIT"))?;
        self.work(visits.div_ceil(64))
    }
    /// Monotone reservation deliberately includes dropped intermediate trees.
    pub fn memory(&mut self, bytes: usize) -> Result<(), Error> {
        if let Some(reserve) = &self.shared_resources {
            return reserve(Reservation::Memory(bytes));
        }
        self.memory = self
            .memory
            .checked_sub(bytes)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(())
    }
    pub fn stage(&mut self, bytes: usize) -> Result<(), Error> {
        if let Some(reserve) = &self.shared_resources {
            return reserve(Reservation::Staging(bytes));
        }
        self.staged = self
            .staged
            .checked_sub(bytes)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(())
    }
    pub fn descriptors(&mut self, count: usize) -> Result<(), Error> {
        if let Some(reserve) = &self.shared_resources {
            return reserve(Reservation::Descriptors(count));
        }
        self.descriptors = self
            .descriptors
            .checked_sub(count)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(())
    }
    pub fn structured(&mut self, bytes: usize) -> Result<(), Error> {
        self.bytes(bytes, 12)?;
        self.memory(
            bytes
                .checked_mul(128)
                .and_then(|n| n.checked_add(4096))
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )
    }
}

pub fn fields(v: &Value, names: &[&str]) -> Result<(), Error> {
    value::exact_fields(v.as_object().ok_or(Error("INVALID_OBSERVATION"))?, names)
}
pub fn text(v: &Value) -> Result<&str, Error> {
    v.as_str()
        .filter(|s| !s.is_empty() && s.len() <= 256 && !s.chars().any(char::is_control))
        .ok_or(Error("INVALID_OBSERVATION"))
}
pub fn digest(v: &Value) -> Result<&str, Error> {
    let s = text(v)?;
    let hex = s
        .strip_prefix("sha256:")
        .ok_or(Error("INVALID_OBSERVATION"))?;
    if hex.len() != 64
        || !hex
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(Error("INVALID_OBSERVATION"));
    }
    Ok(s)
}
pub fn locator(v: &Value) -> Result<&str, Error> {
    let s = text(v)?;
    if s == "." || s == ".." || s.contains(['/', '\\']) || s.len() > 255 {
        return Err(Error("INVALID_OBSERVATION_LOCATOR"));
    }
    Ok(s)
}
pub fn count(v: &Value) -> Result<u64, Error> {
    worker::unsigned(v.as_str().ok_or(Error("INVALID_OBSERVATION"))?)
}

/// Trusted explicit nonsecret source configuration. No executable callbacks or
/// credential material belongs in this configuration.
#[derive(Clone)]
pub struct Registration {
    value: Value,
}
impl Registration {
    pub fn parse(v: &Value, limits: Limits) -> Result<Self, Error> {
        identity::canonical(v, limits)?;
        fields(
            v,
            &[
                "schema_version",
                "source_id",
                "channel_id",
                "scope_revision",
                "producer_registration_id",
                "producer_id",
                "generation_id",
                "wire",
                "event_schema_bundle_digest",
                "capture_policy",
                "event_key_contract",
                "producer_order_contract",
                "required_facets",
                "retry_policy",
            ],
        )?;
        if v["schema_version"] != 1
            || v["wire"] != WIRE
            || v["capture_policy"] != POLICY
            || v["event_schema_bundle_digest"] != bundle_digest()
            || v["retry_policy"] != "immutable-once-per-scan/1"
        {
            return Err(Error("UNSUPPORTED_OBSERVATION_CONTRACT"));
        }
        for key in [
            "source_id",
            "channel_id",
            "scope_revision",
            "producer_registration_id",
            "producer_id",
            "generation_id",
        ] {
            text(&v[key])?;
        }
        if !v["event_key_contract"].is_null() && v["event_key_contract"] != "rf-exact-event-key/1" {
            return Err(Error("UNSUPPORTED_OBSERVATION_CONTRACT"));
        }
        if !v["producer_order_contract"].is_null() || v["required_facets"] != object!([]) {
            return Err(Error("UNSUPPORTED_REQUIRED_OBSERVATION"));
        }
        Ok(Self { value: v.clone() })
    }
    pub fn value(&self) -> &Value {
        &self.value
    }
    pub fn id(&self, limits: Limits) -> Result<String, Error> {
        identity::content_id("scope", &self.value, limits)
    }
}

pub struct CompletedList {
    value: Value,
    registration_id: String,
    encoded_bytes: usize,
}
impl CompletedList {
    pub fn parse(
        bytes: &[u8],
        registration: &Registration,
        budget: &mut Budget,
    ) -> Result<Self, Error> {
        if bytes.len() > budget.object_bytes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        budget.structured(bytes.len())?;
        let v = json::parse(bytes, budget.limits)?;
        Self::validate_stored(&v, registration, budget.limits, budget.object_bytes)?;
        if identity::canonical(&v, budget.limits)? != bytes {
            return Err(Error("INVALID_OBSERVATION_SEAL"));
        }
        Ok(Self {
            value: v,
            registration_id: registration.id(budget.limits)?,
            encoded_bytes: bytes.len(),
        })
    }
    /// Validate an already parsed canonical native record subtree. The enclosing
    /// record reader admits structural validation before loading that record;
    /// this neither reparses nor owns a second AST.
    pub fn validate_stored(
        v: &Value,
        registration: &Registration,
        limits: Limits,
        object_bytes: usize,
    ) -> Result<(), Error> {
        fields(v, &["schema_version", "wire", "document_id", "payload"])?;
        let p = &v["payload"];
        fields(
            p,
            &[
                "kind",
                "profile",
                "source_id",
                "producer_id",
                "generation_id",
                "event_schema_bundle_digest",
                "objects",
                "seal",
            ],
        )?;
        if v["schema_version"] != 1
            || v["wire"] != WIRE
            || p["kind"] != "FILES_COMPAT_COMPLETED_LIST_V1"
            || p["profile"] != "FILES_COMPAT/1"
            || p["seal"] != true
        {
            return Err(Error("INVALID_OBSERVATION_SEAL"));
        }
        for key in [
            "source_id",
            "producer_id",
            "generation_id",
            "event_schema_bundle_digest",
        ] {
            if p[key] != registration.value[key] {
                return Err(Error("OBSERVATION_REGISTRATION_MISMATCH"));
            }
        }
        if v["document_id"] != identity::content_id("contract", p, limits)? {
            return Err(Error("INVALID_OBSERVATION_SEAL"));
        }
        if identity::canonical_size(v, limits)? > object_bytes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let entries = p["objects"]
            .as_array()
            .ok_or(Error("INVALID_OBSERVATION"))?;
        let mut previous: Option<&str> = None;
        let mut versions = std::collections::BTreeSet::new();
        for entry in entries {
            fields(
                entry,
                &[
                    "locator",
                    "immutable_version",
                    "byte_count",
                    "source_digest",
                    "frame_count",
                    "event_id",
                    "producer_order",
                ],
            )?;
            let name = locator(&entry["locator"])?;
            if previous.is_some_and(|old| {
                old.encode_utf16().cmp(name.encode_utf16()) != std::cmp::Ordering::Less
            }) {
                return Err(Error("INVALID_OBSERVATION_ORDER"));
            }
            previous = Some(name);
            let version = text(&entry["immutable_version"])?;
            if version.len() != 32
                || !version
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                || !versions.insert(version)
            {
                return Err(Error("INVALID_OBSERVATION_VERSION"));
            }
            let n = count(&entry["byte_count"])?;
            if n == 0 || n > object_bytes as u64 || entry["frame_count"] != "1" {
                return Err(Error("RESOURCE_LIMIT"));
            }
            digest(&entry["source_digest"])?;
            if !entry["event_id"].is_null() {
                text(&entry["event_id"])?;
            }
            if !entry["producer_order"].is_null() {
                count(&entry["producer_order"])?;
            }
        }
        Ok(())
    }
    pub fn value(&self) -> &Value {
        &self.value
    }
    pub fn registration_id(&self) -> &str {
        &self.registration_id
    }
    pub fn encoded_bytes(&self) -> usize {
        self.encoded_bytes
    }
    pub fn entries(&self) -> &[Value] {
        self.value["payload"]["objects"]
            .as_array()
            .expect("validated list")
    }
}

pub fn logical_key(
    registration: &Registration,
    entry: &Value,
    limits: Limits,
) -> Result<Value, Error> {
    let r = registration.value();
    if r["event_key_contract"].is_null() || entry["event_id"].is_null() {
        return Ok(Value::Null);
    }
    Ok(object!(identity::content_id(
        "observation",
        &object!({"kind":"QUALIFIED_EVENT_KEY_V1","contract":r["event_key_contract"],"source_id":r["source_id"],"authority":r["producer_registration_id"],"producer":r["producer_id"],"generation":r["generation_id"],"event_id":entry["event_id"]}),
        limits
    )?))
}
