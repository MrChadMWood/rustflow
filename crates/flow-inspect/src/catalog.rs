//! Static catalog byte and envelope boundary. No store, filesystem or HTTP access.
use crate::header::read_bounded;
use flow_model::{Error, identity, value::exact_fields};
use serde_json::{Value, json};
use std::io::Read;

pub const FORMAT: &str = "rustflow.static-catalog/1";
pub const MAX_PAGE_BYTES: usize = 65_536;
const MAX_EXACT_JSON_INTEGER: u64 = (1 << 53) - 1;

#[derive(Clone, Copy)]
pub enum MemberKind {
    Page,
    ArchiveManifest,
}

#[derive(Clone, Copy)]
pub enum PageKind {
    AssetIndex,
    RunIndex,
    AssetDetail,
    RunDetail,
    ObservedIndex,
    ObservedDetail,
}

impl PageKind {
    fn wire(self) -> (&'static str, &'static str) {
        match self {
            Self::AssetIndex => ("index", "asset"),
            Self::RunIndex => ("index", "run"),
            Self::AssetDetail => ("detail", "asset"),
            Self::RunDetail => ("detail", "run"),
            Self::ObservedIndex => ("index", "observed"),
            Self::ObservedDetail => ("detail", "observed"),
        }
    }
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
    member_path(generation, MemberKind::Page, reference)?;
    let size = reference["size"].as_u64().expect("validated size") as usize;
    let bytes = read_bounded(reader, size)?;
    let digest = identity::blob_digest(&bytes);
    if bytes.len() != size || digest.strip_prefix("sha256:") != reference["sha256"].as_str() {
        return Err(Error("CATALOG_PAGE_INTEGRITY"));
    }
    let mut page: Value =
        serde_json::from_slice(&bytes).map_err(|_| Error("INVALID_CATALOG_PAGE"))?;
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
