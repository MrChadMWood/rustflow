//! Bounded immutable identities for managed bytes. No access or publication authority.
use crate::{Error, Limits, identity, json, worker};
use serde_json::{Value, json};

const FORMAT: &str = "artifact-ref-v1";
const INVALID: Error = Error("INVALID_ARTIFACT_REFERENCE");
const WIRE_LIMITS: Limits = Limits {
    bytes: 2048,
    nodes: 8,
    depth: 1,
    integer_digits: 20,
};

#[derive(Clone, Debug, PartialEq, Eq)]
enum Location {
    Local,
    S3 { bucket: String, version_id: String },
}

/// Contains no paths, endpoints, credentials, or signed URLs. A caller must
/// still establish that the reference was accepted and that its bytes are usable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArtifactRef {
    workspace_id: String,
    blob_digest: String,
    byte_count: u64,
    location: Location,
}

impl ArtifactRef {
    pub fn local(workspace_id: &str, blob_digest: &str, byte_count: u64) -> Result<Self, Error> {
        Self::new(workspace_id, blob_digest, byte_count, Location::Local)
    }

    /// For managed general-purpose, versioned S3 buckets. `version_id` must be
    /// the opaque, non-null provider version, never an ETag or a URL.
    pub fn s3(
        workspace_id: &str,
        blob_digest: &str,
        byte_count: u64,
        bucket: &str,
        version_id: &str,
    ) -> Result<Self, Error> {
        if !valid_bucket(bucket)
            || !(1..=1024).contains(&version_id.len())
            || version_id == "null"
            || !version_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.~+/=".contains(&b))
        {
            return Err(INVALID);
        }
        Self::new(
            workspace_id,
            blob_digest,
            byte_count,
            Location::S3 {
                bucket: bucket.to_owned(),
                version_id: version_id.to_owned(),
            },
        )
    }

    fn new(
        workspace_id: &str,
        blob_digest: &str,
        byte_count: u64,
        location: Location,
    ) -> Result<Self, Error> {
        if !identity::is_event_id("workspace", workspace_id)
            || !blob_digest.strip_prefix("sha256:").is_some_and(|hex| {
                hex.len() == 64
                    && hex
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
        {
            return Err(INVALID);
        }
        Ok(Self {
            workspace_id: workspace_id.to_owned(),
            blob_digest: blob_digest.to_owned(),
            byte_count,
            location,
        })
    }

    /// Bounded raw JSON decoder; refuses duplicate and unknown fields.
    pub fn parse(raw: &[u8]) -> Result<Self, Error> {
        let input = json::parse(raw, WIRE_LIMITS)?;
        Self::parse_value(&input)
    }

    // For bounded enclosing wire decoders. The exact flat shape and constructor
    // limits still apply to embedded references.
    pub(crate) fn parse_value(input: &Value) -> Result<Self, Error> {
        let field = |name: &str| input.get(name).and_then(Value::as_str).ok_or(INVALID);
        let object = input.as_object().ok_or(INVALID)?;
        if field("format")? != FORMAT {
            return Err(INVALID);
        }
        let workspace = field("workspace_id")?;
        let digest = field("blob_digest")?;
        let count = worker::unsigned(field("byte_count")?).map_err(|_| INVALID)?;
        match field("backend")? {
            "local" if object.len() == 5 => Self::local(workspace, digest, count),
            "s3" if object.len() == 7 => Self::s3(
                workspace,
                digest,
                count,
                field("bucket")?,
                field("version_id")?,
            ),
            _ => Err(INVALID),
        }
    }

    /// Stable bytes for a future outcome bundle to bind, not an outcome digest.
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, Error> {
        identity::canonical(&self.to_value(), WIRE_LIMITS)
    }

    pub fn to_value(&self) -> Value {
        let mut wire = json!({
            "format": FORMAT,
            "backend": "local",
            "workspace_id": self.workspace_id,
            "blob_digest": self.blob_digest,
            "byte_count": self.byte_count.to_string(),
        });
        if let Location::S3 { bucket, version_id } = &self.location {
            wire["backend"] = json!("s3");
            wire["bucket"] = json!(bucket);
            wire["version_id"] = json!(version_id);
        }
        wire
    }

    pub fn workspace_id(&self) -> &str {
        &self.workspace_id
    }

    pub fn blob_digest(&self) -> &str {
        &self.blob_digest
    }

    pub fn byte_count(&self) -> u64 {
        self.byte_count
    }

    pub fn local_blob_name(&self) -> Option<String> {
        matches!(self.location, Location::Local).then(|| self.blob_name())
    }

    pub fn s3_object(&self) -> Option<S3Object<'_>> {
        match &self.location {
            Location::Local => None,
            Location::S3 { bucket, version_id } => Some(S3Object {
                bucket,
                key: format!(
                    "rustflow/artifacts/{}/{}",
                    &self.workspace_id["workspace:r128:".len()..],
                    self.blob_name()
                ),
                version_id,
            }),
        }
    }

    fn blob_name(&self) -> String {
        format!("blob-{}", &self.blob_digest["sha256:".len()..])
    }
}

/// Logical object coordinates only. Use provider SDK fields, not URL interpolation.
pub struct S3Object<'a> {
    pub bucket: &'a str,
    pub key: String,
    pub version_id: &'a str,
}

fn valid_bucket(bucket: &str) -> bool {
    // Narrow managed naming subset: no dots, IP literals, or access-point aliases.
    (3..=63).contains(&bucket.len())
        && bucket.as_bytes()[0].is_ascii_alphanumeric()
        && bucket.as_bytes()[bucket.len() - 1].is_ascii_alphanumeric()
        && bucket
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !["xn--", "sthree-", "amzn-s3-demo-"]
            .iter()
            .any(|p| bucket.starts_with(p))
        && !["-s3alias", "--ol-s3", "--x-s3", "--table-s3", "-an"]
            .iter()
            .any(|s| bucket.ends_with(s))
}
