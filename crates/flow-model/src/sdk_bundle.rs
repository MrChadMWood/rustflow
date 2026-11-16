//! SDK bundle v1 metadata and immutable-byte admission. No path is opened and no
//! code is executed here; worker permission and physical handle lifetime remain
//! separate runtime obligations. Limits are explicit package-profile inputs.
use crate::{Error, Limits, identity, value::exact_fields, worker};
use serde_json::Value;
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug)]
pub struct SdkBundleBudget {
    pub modules: usize,
    pub module_bytes: usize,
    pub total_bytes: usize,
    pub manifest_bytes: usize,
    pub path_bytes: usize,
}

#[derive(Debug, Clone)]
struct Module {
    path: String,
    digest: String,
    bytes: usize,
}

/// Constructed only after exact fields, canonical ordering, limits, module
/// namespace and aggregate fingerprint have all been checked.
#[derive(Debug, Clone)]
pub struct SdkBundleManifest {
    id: String,
    modules: Vec<Module>,
    total_bytes: usize,
}

/// A borrow of the exact verified bytes. This does not authorize their execution.
#[derive(Debug)]
pub struct VerifiedSdkBundle<'a> {
    manifest: &'a SdkBundleManifest,
    sources: Vec<&'a [u8]>,
}

fn invalid() -> Error {
    Error("INVALID_SDK_BUNDLE")
}

fn module_name(path: &str, maximum: usize) -> Result<(String, bool), Error> {
    if path.len() > maximum {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let relative = path
        .strip_prefix("flow_sdk/")
        .and_then(|s| s.strip_suffix(".py"))
        .ok_or_else(invalid)?;
    let mut parts: Vec<&str> = relative.split('/').collect();
    for part in &parts {
        if part.is_empty()
            || !part
                .bytes()
                .enumerate()
                .all(|(i, b)| b == b'_' || b.is_ascii_alphabetic() || (i > 0 && b.is_ascii_digit()))
        {
            return Err(invalid());
        }
    }
    let package = parts.last() == Some(&"__init__");
    if package {
        parts.pop();
    }
    if parts.contains(&"__init__") {
        return Err(invalid());
    }
    let name = if parts.is_empty() {
        "flow_sdk".to_owned()
    } else {
        format!("flow_sdk.{}", parts.join("."))
    };
    Ok((name, package))
}

impl SdkBundleManifest {
    pub fn parse(value: &Value, budget: SdkBundleBudget, limits: Limits) -> Result<Self, Error> {
        if [
            budget.modules,
            budget.module_bytes,
            budget.total_bytes,
            budget.manifest_bytes,
            budget.path_bytes,
        ]
        .contains(&0)
        {
            return Err(Error("INVALID_SDK_BUNDLE_BUDGET"));
        }
        let limits = Limits {
            bytes: limits.bytes.min(budget.manifest_bytes),
            ..limits
        };
        identity::canonical(value, limits)?;
        let object = value.as_object().ok_or_else(invalid)?;
        exact_fields(
            object,
            &[
                "schema_version",
                "protocol_major",
                "bundle_id",
                "modules",
                "entrypoints",
            ],
        )?;
        if value["schema_version"] != 1 || value["protocol_major"] != 1 {
            return Err(Error("SDK_BUNDLE_VERSION_UNSUPPORTED"));
        }
        let entries = value["modules"].as_array().ok_or_else(invalid)?;
        if entries.is_empty() || entries.len() > budget.modules {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut modules = Vec::new();
        let mut names = BTreeSet::new();
        let mut packages = BTreeSet::new();
        let mut total_bytes = 0usize;
        let mut previous = "";
        for entry in entries {
            exact_fields(
                entry.as_object().ok_or_else(invalid)?,
                &["path", "sha256", "size_bytes"],
            )?;
            let path = entry["path"].as_str().ok_or_else(invalid)?;
            if path <= previous {
                return Err(invalid());
            }
            previous = path;
            let (name, package) = module_name(path, budget.path_bytes)?;
            if !names.insert(name.clone()) {
                return Err(invalid());
            }
            if package {
                packages.insert(name);
            }
            let digest = entry["sha256"].as_str().ok_or_else(invalid)?;
            if digest.strip_prefix("sha256:").is_none_or(|s| {
                s.len() != 64
                    || !s
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            }) {
                return Err(invalid());
            }
            let bytes = usize::try_from(worker::unsigned(
                entry["size_bytes"].as_str().ok_or_else(invalid)?,
            )?)
            .map_err(|_| Error("RESOURCE_LIMIT"))?;
            if bytes > budget.module_bytes {
                return Err(Error("RESOURCE_LIMIT"));
            }
            total_bytes = total_bytes
                .checked_add(bytes)
                .filter(|n| *n <= budget.total_bytes)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            modules.push(Module {
                path: path.to_owned(),
                digest: digest.to_owned(),
                bytes,
            });
        }
        if !packages.contains("flow_sdk")
            || names.iter().any(|name| {
                name.rsplit_once('.')
                    .is_some_and(|(parent, _)| !packages.contains(parent))
            })
        {
            return Err(invalid());
        }
        let entrypoints = value["entrypoints"].as_object().ok_or_else(invalid)?;
        exact_fields(entrypoints, &["installed", "builder", "worker"])?;
        if value["entrypoints"]["installed"] != "flow_sdk"
            || entrypoints
                .values()
                .any(|entry| entry.as_str().is_none_or(|name| !names.contains(name)))
        {
            return Err(invalid());
        }
        let id = value["bundle_id"].as_str().ok_or_else(invalid)?;
        let mut payload = object.clone();
        payload.remove("bundle_id");
        if identity::content_id("fingerprint", &Value::Object(payload), limits)? != id {
            return Err(Error("SDK_BUNDLE_ID_MISMATCH"));
        }
        Ok(Self {
            id: id.to_owned(),
            modules,
            total_bytes,
        })
    }

    pub fn total_bytes(&self) -> usize {
        self.total_bytes
    }

    /// Validate the entire module set before returning even the first byte view.
    /// Borrowing prevents safe Rust callers from changing admitted bytes in place.
    pub fn verify<'a>(
        &'a self,
        sources: &[(&str, &'a [u8])],
    ) -> Result<VerifiedSdkBundle<'a>, Error> {
        if sources.len() != self.modules.len() {
            return Err(Error("SDK_BUNDLE_CONTENT_MISMATCH"));
        }
        let mut verified = Vec::new();
        for (module, (path, bytes)) in self.modules.iter().zip(sources) {
            if module.path != *path
                || module.bytes != bytes.len()
                || identity::blob_digest(bytes) != module.digest
                || std::str::from_utf8(bytes).is_err()
            {
                return Err(Error("SDK_BUNDLE_CONTENT_MISMATCH"));
            }
            verified.push(*bytes);
        }
        Ok(VerifiedSdkBundle {
            manifest: self,
            sources: verified,
        })
    }
}

impl<'a> VerifiedSdkBundle<'a> {
    pub fn bundle_id(&self) -> &str {
        &self.manifest.id
    }

    pub fn module(&self, index: usize) -> Option<(&str, &'a [u8])> {
        Some((
            self.manifest.modules.get(index)?.path.as_str(),
            *self.sources.get(index)?,
        ))
    }
}
