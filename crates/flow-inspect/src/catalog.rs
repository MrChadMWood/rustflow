//! Static catalog byte and envelope boundary. No store, filesystem or HTTP access.
use crate::header::read_bounded;
use flow_model::{Error, identity, value::exact_fields};
use flow_model::{
    native_task::Receipt,
    result_bundle::{NativeMaterialization, ProposedCheck},
};
use serde_json::{Value, json};
use std::io::Read;

pub const FORMAT: &str = "rustflow.static-catalog/1";
pub const MAX_PAGE_BYTES: usize = 65_536;
/// Per-file bound of a `rustflow.read/1` file, shared with the static reader
/// (`web/app/src/source/verify.ts` `FILE_LIMIT`). Read-model pages hold
/// hundreds of rows so a 100,000-run export keeps a bounded root.
pub const MAX_READ_FILE_BYTES: usize = 524_288;
const MAX_EXACT_JSON_INTEGER: u64 = (1 << 53) - 1;

/// Project one exact accepted native materialization and one explicitly selected
/// evaluation commit. Neither a retained verdict nor its absence is a gate
/// decision, proof of a read, or an observed lineage claim.
pub fn version_check_detail(
    materialization: &NativeMaterialization,
    evaluation_commit: &str,
    evaluation: Option<(&Receipt, &[ProposedCheck])>,
) -> Result<Value, Error> {
    let subject = materialization.check_subject();
    let (attempt, checks) = match evaluation {
        None => (Value::Null, Value::Null),
        Some((receipt, checks)) => {
            let completion = &receipt.completion;
            if completion.commit != evaluation_commit {
                return Err(Error("CATALOG_EVALUATION_BINDING"));
            }
            let fence = &completion.fence;
            let checks = checks
                .iter()
                .filter(|check| check.subject == subject)
                .map(|check| json!({"contract": check.contract, "verdict": check.verdict}))
                .collect::<Vec<_>>();
            (
                json!({
                    "invocation": fence.invocation,
                    "id": fence.attempt,
                    "epoch": fence.epoch.to_string(),
                    "accepted_status": completion.status,
                }),
                Value::Array(checks),
            )
        }
    };
    Ok(json!({
        "kind": "native-accepted-check-detail",
        "subject_commit": materialization.commit,
        "subject": subject,
        "evaluation_commit": evaluation_commit,
        "evaluation_attempt": attempt,
        "checks": checks,
    }))
}

#[derive(Clone, Copy)]
pub enum MemberKind {
    Page,
    /// A `rustflow.read/1` file; served from `pages/` with its own bound.
    ReadFile,
    ArchiveManifest,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum PageKind {
    AssetIndex,
    RunIndex,
    AssetDetail,
    RunDetail,
    ReceiptLineage,
    ObservedIndex,
    ObservedDetail,
    /// Workspace catalog task entities (R32-M5-02).
    TaskIndex,
    TaskDetail,
    /// A `rustflow.read/1` file (resource, page or derived) of the
    /// versioned read model; its envelope names its own kind.
    Read,
}

impl PageKind {
    fn wire(self) -> (&'static str, &'static str) {
        match self {
            Self::AssetIndex => ("index", "asset"),
            Self::RunIndex => ("index", "run"),
            Self::AssetDetail => ("detail", "asset"),
            Self::RunDetail => ("detail", "run"),
            Self::ReceiptLineage => ("receipt-lineage", "run"),
            Self::ObservedIndex => ("index", "observed"),
            Self::ObservedDetail => ("detail", "observed"),
            Self::TaskIndex => ("index", "task"),
            Self::TaskDetail => ("detail", "task"),
            Self::Read => ("read", "read"),
        }
    }
}

/// Major schema tag of the versioned read model.
pub const READ_SCHEMA: &str = "rustflow.read/1";

/// Seal one read-model file. `body` carries `kind` and its payload; the
/// schema tag and generation binding are added here.
pub fn encode_read_file(generation: &str, mut body: Value) -> Result<(Vec<u8>, Value), Error> {
    let invalid = Error("INVALID_CATALOG_PAGE");
    let fields = body.as_object_mut().ok_or(invalid)?;
    if !matches!(
        fields.get("kind").and_then(Value::as_str),
        Some("resource" | "page" | "derived")
    ) || fields.contains_key("schema")
        || fields.contains_key("generation")
    {
        return Err(invalid);
    }
    fields.insert("schema".into(), json!(READ_SCHEMA));
    fields.insert("generation".into(), json!(generation));
    let bytes = serde_json::to_vec(&body).map_err(|_| invalid)?;
    let reference = member_reference(generation, MemberKind::ReadFile, &bytes)?;
    Ok((bytes, reference))
}

pub fn encode_page(
    generation: &str,
    kind: PageKind,
    data: Value,
) -> Result<(Vec<u8>, Value), Error> {
    let (page_type, entity_kind) = kind.wire();
    let bytes = serde_json::to_vec(&json!({"format": FORMAT, "generation": generation,
        "type": page_type, "kind": entity_kind, "data": data}))
    .map_err(|_| Error("INVALID_CATALOG_PAGE"))?;
    let reference = member_reference(generation, MemberKind::Page, &bytes)?;
    Ok((bytes, reference))
}

fn path_for(generation: &str, kind: MemberKind, sha256: &str, size: u64) -> Result<String, Error> {
    let (dir, cap) = match kind {
        MemberKind::Page => ("pages", MAX_PAGE_BYTES as u64),
        MemberKind::ReadFile => ("pages", MAX_READ_FILE_BYTES as u64),
        MemberKind::ArchiveManifest => ("manifests", MAX_EXACT_JSON_INTEGER),
    };
    if generation.is_empty()
        || generation.len() > 48
        || !generation
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        || sha256.len() != 64
        || !sha256
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        || size == 0
        || size > cap
    {
        return Err(Error("INVALID_CATALOG_REFERENCE"));
    }
    Ok(format!("generations/{generation}/{dir}/{sha256}.json"))
}

/// Construct the wire reference for *exact* published bytes, not a reserialization.
pub fn member_reference(generation: &str, kind: MemberKind, bytes: &[u8]) -> Result<Value, Error> {
    let digest = identity::blob_digest(bytes);
    let sha256 = &digest["sha256:".len()..];
    let size = bytes.len() as u64;
    let path = path_for(generation, kind, sha256, size)?;
    Ok(json!({ "path": path, "sha256": sha256, "size": size }))
}

/// Validate a reference against a pinned generation before resolving its path.
/// This validates archive manifest references without fetching any archive bytes.
pub fn member_path<'a>(
    generation: &str,
    kind: MemberKind,
    reference: &'a Value,
) -> Result<&'a str, Error> {
    let err = Error("INVALID_CATALOG_REFERENCE");
    let fields = reference.as_object().ok_or(err)?;
    exact_fields(fields, &["path", "sha256", "size"])?;
    let sha256 = fields["sha256"].as_str().ok_or(err)?;
    let size = fields["size"].as_u64().ok_or(err)?;
    let path = fields["path"].as_str().ok_or(err)?;
    if path != path_for(generation, kind, sha256, size)? {
        return Err(err);
    }
    Ok(path)
}

/// Verify one materialized page and return the payload; projection/schema and
/// expected entity/range checks belong to the consumer of that payload.
pub fn read_page(
    reader: impl Read,
    generation: &str,
    kind: PageKind,
    reference: &Value,
) -> Result<Value, Error> {
    let member = if kind == PageKind::Read {
        MemberKind::ReadFile
    } else {
        MemberKind::Page
    };
    member_path(generation, member, reference)?;
    let size = reference["size"].as_u64().expect("validated size") as usize;
    let bytes = read_bounded(reader, size)?;
    let digest = identity::blob_digest(&bytes);
    if bytes.len() != size || digest.strip_prefix("sha256:") != reference["sha256"].as_str() {
        return Err(Error("CATALOG_PAGE_INTEGRITY"));
    }
    let mut page: Value =
        serde_json::from_slice(&bytes).map_err(|_| Error("INVALID_CATALOG_PAGE"))?;
    if kind == PageKind::Read {
        // Readers of the read model ignore unknown fields; the binding is strict.
        let fields = page.as_object().ok_or(Error("INVALID_CATALOG_PAGE"))?;
        if fields.get("schema") != Some(&json!(READ_SCHEMA))
            || fields.get("generation") != Some(&json!(generation))
            || !matches!(
                fields.get("kind").and_then(Value::as_str),
                Some("resource" | "page" | "derived")
            )
        {
            return Err(Error("CATALOG_PAGE_BINDING"));
        }
        return Ok(page);
    }
    let fields = page.as_object_mut().ok_or(Error("INVALID_CATALOG_PAGE"))?;
    exact_fields(fields, &["format", "generation", "type", "kind", "data"])?;
    let (page_type, entity_kind) = kind.wire();
    if fields["format"] != FORMAT
        || fields["generation"] != generation
        || fields["type"] != page_type
        || fields["kind"] != entity_kind
    {
        return Err(Error("CATALOG_PAGE_BINDING"));
    }
    fields.remove("data").ok_or(Error("INVALID_CATALOG_PAGE"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn page_integrity_and_view_binding() {
        let bytes = br#"{"format":"rustflow.static-catalog/1","generation":"g1","type":"index","kind":"run","data":[]}"#;
        let r = member_reference("g1", MemberKind::Page, bytes).unwrap();
        assert_eq!(
            read_page(&bytes[..], "g1", PageKind::RunIndex, &r).unwrap(),
            json!([])
        );
        let mut bad = *bytes;
        bad[20] ^= 1;
        assert_eq!(
            read_page(&bad[..], "g1", PageKind::RunIndex, &r)
                .unwrap_err()
                .0,
            "CATALOG_PAGE_INTEGRITY"
        );
        assert!(read_page(&bytes[..bytes.len() - 1], "g1", PageKind::RunIndex, &r).is_err());
        assert!(
            read_page(
                &[bytes.as_slice(), b" "].concat()[..],
                "g1",
                PageKind::RunIndex,
                &r
            )
            .is_err()
        );
        assert_eq!(
            read_page(&bytes[..], "g1", PageKind::AssetIndex, &r)
                .unwrap_err()
                .0,
            "CATALOG_PAGE_BINDING"
        );
        let wrong_gen = member_reference("g2", MemberKind::Page, bytes).unwrap();
        assert_eq!(
            read_page(&bytes[..], "g2", PageKind::RunIndex, &wrong_gen)
                .unwrap_err()
                .0,
            "CATALOG_PAGE_BINDING"
        );
    }

    #[test]
    fn references_do_not_resolve_arbitrary_paths() {
        let r = member_reference("g1", MemberKind::ArchiveManifest, b"{}").unwrap();
        assert!(member_path("g1", MemberKind::ArchiveManifest, &r).is_ok());
        assert!(member_path("g1", MemberKind::Page, &r).is_err());
        assert!(member_path("g2", MemberKind::ArchiveManifest, &r).is_err());
        let mut invalid = r;
        invalid["path"] = "https://elsewhere.invalid/manifest.json".into();
        assert!(member_path("g1", MemberKind::ArchiveManifest, &invalid).is_err());
        assert!(member_reference("../g1", MemberKind::Page, b"{}").is_err());
        assert!(member_reference("g1", MemberKind::Page, &vec![0; MAX_PAGE_BYTES + 1]).is_err());
    }
}
