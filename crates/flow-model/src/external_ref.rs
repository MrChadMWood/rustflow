//! External-reference strength is explicit. A locator/time is not a snapshot.
use crate::{Error, Limits, asset, value, worker};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ReadBinding {
    LocationOnly,
    DeclaredVersion,
    NativeResult,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalDataRef {
    pub namespace: String,
    pub account_scope: String,
    pub resource_scope: String,
    pub locator: String,
    pub read_binding: ReadBinding,
    pub version_id: Option<String>,
    pub native_result_id: Option<String>,
    pub schema_id: Option<String>,
    pub observed_at_ms: String,
    pub expires_at_ms: Option<String>,
    pub integrity_digest: Option<String>,
    pub observation_ids: Vec<String>,
    pub read_contract_id: Option<String>,
}

impl ExternalDataRef {
    pub fn parse(input: &Value, limits: Limits) -> Result<Self, Error> {
        crate::identity::canonical(input, limits)?;
        value::exact_fields(
            input
                .as_object()
                .ok_or(Error("INVALID_EXTERNAL_REFERENCE"))?,
            &[
                "namespace",
                "account_scope",
                "resource_scope",
                "locator",
                "read_binding",
                "version_id",
                "native_result_id",
                "schema_id",
                "observed_at_ms",
                "expires_at_ms",
                "integrity_digest",
                "observation_ids",
                "read_contract_id",
            ],
        )?;
        let reference: Self = serde_json::from_value(input.clone())
            .map_err(|_| Error("INVALID_EXTERNAL_REFERENCE"))?;
        reference.validate(limits)?;
        Ok(reference)
    }

    pub fn validate(&self, limits: Limits) -> Result<(), Error> {
        for name in [&self.namespace, &self.account_scope, &self.resource_scope] {
            asset::identifier(name, limits)?;
        }
        if self.locator.is_empty() || self.locator.chars().any(char::is_control) {
            return Err(Error("INVALID_EXTERNAL_REFERENCE"));
        }
        let observed = worker::unsigned(&self.observed_at_ms)?;
        if let Some(expiry) = &self.expires_at_ms
            && worker::unsigned(expiry)? <= observed
        {
            return Err(Error("INVALID_REFERENCE_EXPIRY"));
        }
        if let Some(id) = &self.schema_id {
            asset::content_ref(id, "contract")?;
        }
        if let Some(id) = &self.read_contract_id {
            asset::content_ref(id, "contract")?;
        }
        if self
            .observation_ids
            .windows(2)
            .any(|pair| pair[0] >= pair[1])
        {
            return Err(Error("INVALID_EXTERNAL_REFERENCE"));
        }
        for id in &self.observation_ids {
            asset::content_ref(id, "observation")?;
        }
        if let Some(digest) = &self.integrity_digest {
            let hash = digest
                .strip_prefix("sha256:")
                .ok_or(Error("INVALID_EXTERNAL_REFERENCE"))?;
            if hash.len() != 64
                || !hash
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            {
                return Err(Error("INVALID_EXTERNAL_REFERENCE"));
            }
        }
        match self.read_binding {
            ReadBinding::LocationOnly
                if self.version_id.is_none()
                    && self.native_result_id.is_none()
                    && self.read_contract_id.is_none() => {}
            ReadBinding::DeclaredVersion
                if self.version_id.as_ref().is_some_and(|v| !v.is_empty())
                    && self.native_result_id.is_none()
                    && self.read_contract_id.is_some() => {}
            ReadBinding::NativeResult
                if self.native_result_id.is_some()
                    && self.version_id.is_none()
                    && self.read_contract_id.is_none() =>
            {
                asset::content_ref(
                    self.native_result_id
                        .as_deref()
                        .ok_or(Error("INVALID_EXTERNAL_REFERENCE"))?,
                    "result",
                )?
            }
            _ => return Err(Error("INVALID_READ_BINDING")),
        }
        Ok(())
    }

    /// Even declared version binding is testimony until the actual physical read
    /// is qualified. It must not automatically enable reuse or native acceptance.
    pub fn strength(&self) -> &'static str {
        match self.read_binding {
            ReadBinding::LocationOnly => "MUTABLE_LOCATION_ONLY",
            ReadBinding::DeclaredVersion => "DECLARED_PINNING_UNVERIFIED",
            ReadBinding::NativeResult => "NATIVE_MANAGED_RESULT",
        }
    }
}
