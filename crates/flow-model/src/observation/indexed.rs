//! Explicit successor meanings. FILES_COMPAT registrations are never upgraded.
use super::*;

mod sealed_s3;
pub use sealed_s3::SealedS3;
mod lineage_read;
pub use lineage_read::{lineage_claims, lineage_occurrence_id};
mod transform_read;
pub use transform_read::{TransformSelection, transform_metadata};

pub const CAPABILITY: &str = "observation-indexed-projection-development";
pub const CAPABILITY_VERSION: u64 = 7;
pub const WIRE: &str = "rf-local-indexed-observation-dev/1";
pub const PROJECTOR: &str = "rf-facet-maxima/4";
pub const ORDER: &str = "rf-generation-u64-order/1";
pub const FACET_SCHEMA: &str = "urn:rustflow:observation:string-fields:1";
const FRAMED_DEV: &str = "u32be-envelope-event/1";
const FRAMED_STANDARD: &str = "openlineage-2-0-2-envelope/1";
const STANDARD_JSON: &str = "openlineage-2-0-2-json/1";
const STANDARD_JSONL: &str = "openlineage-2-0-2-jsonl/1";
const SEALED_S3: &str = "sealed-managed-s3/1";
pub fn standard_bundle_digest() -> String {
    identity::blob_digest(include_bytes!("event/openlineage-2-0-2-support.json"))
}
pub const FACET_BUNDLE: &[u8] =
    include_bytes!("../../../../schemas/observation-string-fields-dev-v1.schema.json");
pub fn facet_bundle_digest() -> String {
    identity::blob_digest(FACET_BUNDLE)
}

#[derive(Clone)]
pub struct Registration(Value);
impl Registration {
    pub fn is_standard_openlineage(&self) -> bool {
        self.0["framing"] != FRAMED_DEV
    }

    pub fn parse(v: &Value, limits: Limits) -> Result<Self, Error> {
        identity::canonical(v, limits)?;
        fields(
            v,
            &[
                "source",
                "wire",
                "producer_id",
                "generation_id",
                "head_locator",
                "producer_order_contract",
                "event_key_contract",
                "event_schema_bundle_digest",
                "facet_schema_bundle_digest",
                "required_facets",
                "head_policy",
                "framing",
            ],
        )?;
        let s = &v["source"];
        fields(
            s,
            &[
                "schema_version",
                "profile",
                "source_id",
                "locator_scope",
                "source_policy_id",
                "privacy_policy_id",
                "operational_profile_id",
                "producer_registration_id",
            ],
        )?;
        if s["schema_version"] != 1
            || v["wire"] != WIRE
            || !["INDEXED_BATCHES/1", "SEALED_ATTEMPT/1"].contains(&text(&s["profile"])?)
            || s["privacy_policy_id"] != POLICY
            || s["source_policy_id"] != "immutable-generation/1"
            || !(s["locator_scope"] == "direct-local-files"
                && v["head_policy"] == "exclusive-owner-replace/1"
                || s["locator_scope"] == SEALED_S3
                    && s["profile"] == "SEALED_ATTEMPT/1"
                    && v["head_policy"] == SEALED_S3
                    && v["head_locator"] == "sealed-object"
                    && v["framing"] != FRAMED_DEV)
            || if v["framing"] == FRAMED_DEV {
                v["event_schema_bundle_digest"] != bundle_digest()
                    || v["facet_schema_bundle_digest"] != facet_bundle_digest()
            } else {
                let digest = standard_bundle_digest();
                v["event_schema_bundle_digest"] != digest
                    || v["facet_schema_bundle_digest"] != digest
            }
            || ![FRAMED_DEV, FRAMED_STANDARD, STANDARD_JSON, STANDARD_JSONL]
                .contains(&text(&v["framing"])?)
            || v["producer_order_contract"] != ORDER
            || (!v["event_key_contract"].is_null()
                && v["event_key_contract"] != "rf-generation-event-key/1")
        {
            return Err(Error("UNSUPPORTED_OBSERVATION_CONTRACT"));
        }
        for key in [
            "source_id",
            "locator_scope",
            "operational_profile_id",
            "producer_registration_id",
        ] {
            text(&s[key])?;
        }
        for key in ["producer_id", "generation_id"] {
            text(&v[key])?;
        }
        locator(&v["head_locator"])?;
        let required = v["required_facets"]
            .as_array()
            .ok_or(Error("INVALID_OBSERVATION"))?;
        if required.len() > 1 || required.iter().any(|f| f != "rfStringFields") {
            return Err(Error("UNSUPPORTED_REQUIRED_OBSERVATION"));
        }
        if v["framing"] != FRAMED_DEV && !required.is_empty() {
            return Err(Error("UNSUPPORTED_REQUIRED_OBSERVATION"));
        }
        if [STANDARD_JSON, STANDARD_JSONL].contains(&text(&v["framing"])?)
            && !v["event_key_contract"].is_null()
        {
            return Err(Error("UNSUPPORTED_OBSERVATION_CONTRACT"));
        }
        Ok(Self(v.clone()))
    }
    pub fn value(&self) -> &Value {
        &self.0
    }
    pub fn is_sealed_s3(&self) -> bool {
        self.0["source"]["locator_scope"] == SEALED_S3
    }
    pub fn id(&self, limits: Limits) -> Result<String, Error> {
        identity::content_id("scope", &self.0, limits)
    }
    pub fn parse_event<'a>(
        &self,
        bytes: &'a [u8],
        b: &mut Budget,
    ) -> Result<event::ValidatedEvent<'a>, Error> {
        if self.0["framing"] == FRAMED_DEV {
            event::parse(bytes, b)
        } else {
            event::parse_standard(bytes, b)
        }
    }
}

pub fn head(v: &Value, r: &Registration, limits: Limits) -> Result<(), Error> {
    fields(
        v,
        &[
            "registration_id",
            "producer_id",
            "generation_id",
            "publication_sequence",
            "manifest_digest",
        ],
    )?;
    if v["registration_id"] != r.id(limits)?
        || v["producer_id"] != r.0["producer_id"]
        || v["generation_id"] != r.0["generation_id"]
    {
        return Err(Error("OBSERVATION_REGISTRATION_MISMATCH"));
    }
    count(&v["publication_sequence"])?;
    digest(&v["manifest_digest"])?;
    Ok(())
}

/// Adopted Manifest/Segment fields, unchanged for INDEXED_BATCHES/1.
/// SEALED_ATTEMPT is an explicit final manifest: sequence zero, null predecessor,
/// seal=true. It is not a renamed completed event list.
pub fn manifest(v: &Value, r: &Registration, limits: Limits, maximum: usize) -> Result<(), Error> {
    fields(
        v,
        &[
            "profile",
            "source_id",
            "producer_id",
            "generation_id",
            "publication_sequence",
            "previous_manifest_digest",
            "segments",
            "seal",
        ],
    )?;
    if v["profile"] != r.0["source"]["profile"]
        || v["source_id"] != r.0["source"]["source_id"]
        || v["producer_id"] != r.0["producer_id"]
        || v["generation_id"] != r.0["generation_id"]
        || !v["seal"].is_boolean()
    {
        return Err(Error("OBSERVATION_REGISTRATION_MISMATCH"));
    }
    let sequence = count(&v["publication_sequence"])?;
    if (sequence == 0) != v["previous_manifest_digest"].is_null() {
        return Err(Error("OBSERVATION_GAP"));
    }
    if sequence > 0 {
        digest(&v["previous_manifest_digest"])?;
    }
    if v["profile"] == "SEALED_ATTEMPT/1" && (sequence != 0 || v["seal"] != true) {
        return Err(Error("INVALID_OBSERVATION_SEAL"));
    }
    let segments = v["segments"]
        .as_array()
        .ok_or(Error("INVALID_OBSERVATION"))?;
    if segments.is_empty() {
        return Err(Error("INVALID_OBSERVATION_SEAL"));
    }
    let mut versions = std::collections::BTreeSet::new();
    let mut names = std::collections::BTreeSet::new();
    for s in segments {
        fields(
            s,
            &[
                "locator",
                "immutable_version",
                "byte_count",
                "frame_count",
                "source_digest",
            ],
        )?;
        if !names.insert(locator(&s["locator"])?)
            || !versions.insert(text(&s["immutable_version"])?)
        {
            return Err(Error("OBSERVATION_CONFLICT"));
        }
        digest(&s["source_digest"])?;
        if count(&s["byte_count"])? == 0
            || count(&s["byte_count"])? > maximum as u64
            || count(&s["frame_count"])? == 0
            || count(&s["frame_count"])? > limits.nodes as u64
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
    }
    Ok(())
}

pub fn canonical_document(bytes: &[u8], b: &mut Budget) -> Result<Value, Error> {
    if bytes.len() > b.object_bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    b.structured(bytes.len())?;
    let v = json::parse(bytes, b.limits)?;
    if identity::canonical(&v, b.limits)? != bytes {
        return Err(Error("INVALID_OBSERVATION_SEAL"));
    }
    Ok(v)
}

/// Borrowed frames, not an all-events Vec. Callbacks cannot publish provisional
/// events: whole-object size/digest is verified before this visitor.
pub fn frames(
    raw: &[u8],
    segment: &Value,
    b: &mut Budget,
    visit: impl FnMut(u64, usize, &Value, &event::ValidatedEvent<'_>, &mut Budget) -> Result<(), Error>,
) -> Result<(), Error> {
    source_frames(None, raw, segment, b, visit)
}

pub fn source_frames(
    registration: Option<&Registration>,
    raw: &[u8],
    segment: &Value,
    b: &mut Budget,
    mut visit: impl FnMut(
        u64,
        usize,
        &Value,
        &event::ValidatedEvent<'_>,
        &mut Budget,
    ) -> Result<(), Error>,
) -> Result<(), Error> {
    if raw.len() > b.object_bytes || count(&segment["byte_count"])? != raw.len() as u64 {
        return Err(Error("OBSERVATION_SOURCE_CORRUPT"));
    }
    b.bytes(raw.len(), 2)?;
    if identity::blob_digest(raw) != segment["source_digest"] {
        return Err(Error("OBSERVATION_SOURCE_CORRUPT"));
    }
    let expected = count(&segment["frame_count"])?;
    if let Some(r) = registration {
        let framing = text(&r.0["framing"])?;
        if framing == STANDARD_JSON || framing == STANDARD_JSONL {
            let mut at = 0;
            let mut seen = 0;
            if framing == STANDARD_JSONL && !raw.ends_with(b"\n") {
                return Err(Error("OBSERVATION_TRUNCATED_FRAME"));
            }
            let content = if framing == STANDARD_JSONL {
                &raw[..raw.len() - 1]
            } else {
                raw
            };
            for line in content.split(|&c| framing == STANDARD_JSONL && c == b'\n') {
                b.work(1)?;
                if seen == expected {
                    return Err(Error("OBSERVATION_FRAME_COUNT_MISMATCH"));
                }
                if line.is_empty() {
                    return Err(Error("INVALID_OBSERVATION_EVENT"));
                }
                let event = r.parse_event(line, b)?;
                b.memory(1024)?;
                let envelope = object!({"event_id":null,"producer_order":null,"event_byte_count":line.len().to_string()});
                visit(at as u64, at, &envelope, &event, b)?;
                at += line.len() + 1;
                seen += 1;
            }
            return if seen == expected {
                Ok(())
            } else {
                Err(Error("OBSERVATION_FRAME_COUNT_MISMATCH"))
            };
        }
    }
    let mut at = 0usize;
    for ordinal in 0..expected {
        b.work(1)?;
        let header = raw
            .get(at..at.checked_add(4).ok_or(Error("RESOURCE_LIMIT"))?)
            .ok_or(Error("OBSERVATION_TRUNCATED_FRAME"))?;
        let n = u32::from_be_bytes(
            header
                .try_into()
                .map_err(|_| Error("OBSERVATION_TRUNCATED_FRAME"))?,
        ) as usize;
        at += 4;
        let end = at.checked_add(n).ok_or(Error("RESOURCE_LIMIT"))?;
        let envelope = canonical_document(
            raw.get(at..end)
                .ok_or(Error("OBSERVATION_TRUNCATED_FRAME"))?,
            b,
        )?;
        fields(
            &envelope,
            &["event_id", "producer_order", "event_byte_count"],
        )?;
        if !envelope["event_id"].is_null() {
            text(&envelope["event_id"])?;
        }
        if !envelope["producer_order"].is_null() {
            count(&envelope["producer_order"])?;
        }
        at = end;
        let size = usize::try_from(count(&envelope["event_byte_count"])?)
            .map_err(|_| Error("RESOURCE_LIMIT"))?;
        let end = at.checked_add(size).ok_or(Error("RESOURCE_LIMIT"))?;
        let event = raw
            .get(at..end)
            .ok_or(Error("OBSERVATION_TRUNCATED_FRAME"))?;
        let event = if let Some(r) = registration {
            r.parse_event(event, b)?
        } else {
            event::parse(event, b)?
        };
        visit(ordinal, at, &envelope, &event, b)?;
        at = end;
    }
    if at != raw.len() {
        return Err(Error("OBSERVATION_FRAME_COUNT_MISMATCH"));
    }
    Ok(())
}
