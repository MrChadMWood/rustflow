//! A finite, self-contained prepared Python source closure, not a resolver.
use crate::{Error, Limits, identity, json, value};
use serde_json::{Value, json as object};
use std::{borrow::Cow, collections::BTreeSet};

pub const PREFIX: &str = "# rustflow-prepared-python/1\n# ";
pub const NATIVE_PREFIX: &str = "# rustflow-prepared-python/2\n# ";
pub const MAX_BYTES: usize = 1024 * 1024;
/// Explicit prepared YAML input, not an arbitrary dependency resource suffix.
pub const YAML_SOURCE_PATH: &str = "rustflow-source/workflow.yaml";

pub fn is_prepared(source: &str) -> bool {
    is_prepared_bytes(source.as_bytes())
}
pub fn is_prepared_bytes(source: &[u8]) -> bool {
    source.starts_with(PREFIX.as_bytes()) || source.starts_with(NATIVE_PREFIX.as_bytes())
}

/// Snapshot meanings derived only from an already validated prepared manifest.
/// Text remains borrowed from that manifest; no source path is consulted.
pub fn source_records<'a>(
    manifest: &'a Value,
    policy: &str,
    limits: Limits,
) -> Result<Vec<(Cow<'a, str>, Value)>, Error> {
    let modules = manifest["modules"]
        .as_array()
        .ok_or(Error("INVALID_PREPARED_PROJECT"))?;
    if modules.is_empty() || modules.len() > 128 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut total = 0usize;
    for module in modules {
        let text = module["source"]
            .as_str()
            .ok_or(Error("INVALID_PREPARED_MODULE"))?;
        total = total
            .checked_add(text.len())
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if total > MAX_BYTES {
            return Err(Error("RESOURCE_LIMIT"));
        }
    }
    let mut records = modules
        .iter()
        .map(|module| {
            let text = module["source"]
                .as_str()
                .ok_or(Error("INVALID_PREPARED_MODULE"))?;
            Ok((
                Cow::Borrowed(text),
                crate::source::CapturedSource::snapshot_record(
                    text.as_bytes(),
                    "python",
                    policy,
                    limits,
                )?,
            ))
        })
        .collect::<Result<Vec<_>, Error>>()?;
    for (path, language) in [
        (YAML_SOURCE_PATH, "yaml"),
        (crate::blueprint::REGISTRY_RESOURCE, "json"),
    ] {
        let Some(resource) = manifest["resources"]
            .as_array()
            .and_then(|resources| resources.iter().find(|resource| resource["path"] == path))
        else {
            continue;
        };
        if records.len() >= 128 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let bytes = decode_hex(
            resource["hex"]
                .as_str()
                .ok_or(Error("INVALID_PREPARED_RESOURCE"))?,
        )?;
        total = total
            .checked_add(bytes.len())
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if total > MAX_BYTES {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if resource["digest"] != identity::blob_digest(&bytes) {
            return Err(Error("PREPARED_RESOURCE_MISMATCH"));
        }
        let record =
            crate::source::CapturedSource::snapshot_record(&bytes, language, policy, limits)?;
        let text = String::from_utf8(bytes).map_err(|_| Error("INVALID_SOURCE_ENCODING"))?;
        records.push((Cow::Owned(text), record));
    }
    Ok(records)
}

/// Additional captures are selected by validated map membership, never worker bytes.
/// Root provenance is mandatory; unused/duplicate/unlisted sources are refused.
pub fn map_captures(
    root: &crate::source::CapturedSource,
    mapping: &Value,
    limits: Limits,
    maximum: usize,
) -> Result<Vec<crate::source::CapturedSource>, Error> {
    let ids = mapping["payload"]["source_snapshot_ids"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?;
    if ids.len() > 129 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    crate::source::validate_map(mapping, limits)?;
    if ids.first() != Some(&root.record()["record_id"]) {
        return Err(Error("SOURCE_BINDING_MISMATCH"));
    }
    let mut remaining = maximum
        .checked_sub(root.bytes().len())
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if ids.len() == 1 {
        return Ok(Vec::new());
    }
    let text = std::str::from_utf8(root.bytes()).map_err(|_| Error("INVALID_SOURCE_ENCODING"))?;
    let manifest = parse(text, limits)?.ok_or(Error("SOURCE_BINDING_MISMATCH"))?;
    let policy = root.record()["payload"]["capture_policy_id"]
        .as_str()
        .ok_or(Error("INVALID_RECORD"))?;
    let records = source_records(&manifest, policy, limits)?;
    let mut captures = Vec::new();
    for id in &ids[1..] {
        if !mapping["payload"]["entries"]
            .as_array()
            .ok_or(Error("INVALID_RECORD"))?
            .iter()
            .any(|entry| entry["span"]["source_id"] == *id)
        {
            return Err(Error("SOURCE_BINDING_MISMATCH"));
        }
        let (text, record) = records
            .iter()
            .find(|(_, record)| record["record_id"] == *id)
            .ok_or(Error("SOURCE_BINDING_MISMATCH"))?;
        if text.len() > remaining {
            return Err(Error("RESOURCE_LIMIT"));
        }
        captures.push(crate::source::CapturedSource::from_retained(
            record.clone(),
            text.as_bytes().to_vec(),
            limits,
            remaining,
        )?);
        remaining -= text.len();
    }
    Ok(captures)
}

pub fn parse(source: &str, limits: Limits) -> Result<Option<Value>, Error> {
    let native = source.starts_with(NATIVE_PREFIX);
    let Some(rest) = source.strip_prefix(if native { NATIVE_PREFIX } else { PREFIX }) else {
        return Ok(None);
    };
    let (manifest, _) = rest
        .split_once('\n')
        .ok_or(Error("INVALID_PREPARED_PROJECT"))?;
    if source.len() > MAX_BYTES {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let manifest = json::parse(
        manifest.as_bytes(),
        Limits {
            bytes: MAX_BYTES,
            ..limits
        },
    )?;
    let mut fields = vec![
        "schema_version",
        "python",
        "modules",
        "distributions",
        "resources",
        "archive_hex",
        "archive_digest",
    ];
    if native {
        fields.push("extensions");
    }
    value::exact_fields(
        manifest
            .as_object()
            .ok_or(Error("INVALID_PREPARED_PROJECT"))?,
        &fields,
    )?;
    if manifest["schema_version"] != if native { 2 } else { 1 } {
        return Err(Error("UNSUPPORTED_PREPARED_PROJECT"));
    }
    let archive_digest = hex_blob_digest(archive_hex(&manifest)?)?;
    if manifest["archive_digest"] != archive_digest {
        return Err(Error("PREPARED_ARCHIVE_MISMATCH"));
    }
    let mut resources = BTreeSet::new();
    let entries = manifest["resources"]
        .as_array()
        .ok_or(Error("INVALID_PREPARED_PROJECT"))?;
    if entries.len() > 128 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    for resource in entries {
        value::exact_fields(
            resource
                .as_object()
                .ok_or(Error("INVALID_PREPARED_PROJECT"))?,
            &["path", "hex", "digest"],
        )?;
        let path = resource["path"]
            .as_str()
            .ok_or(Error("INVALID_PREPARED_PROJECT"))?;
        if path.is_empty()
            || path.starts_with('/')
            || path.contains('\\')
            || path.split('/').any(|part| matches!(part, "" | "." | ".."))
            || !resources.insert(path)
        {
            return Err(Error("INVALID_PREPARED_RESOURCE"));
        }
        let digest = hex_blob_digest(
            resource["hex"]
                .as_str()
                .ok_or(Error("INVALID_PREPARED_PROJECT"))?,
        )?;
        if resource["digest"] != digest {
            return Err(Error("PREPARED_RESOURCE_MISMATCH"));
        }
    }
    let modules = manifest["modules"]
        .as_array()
        .ok_or(Error("INVALID_PREPARED_PROJECT"))?;
    if modules.is_empty() || modules.len() > 128 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut names = BTreeSet::new();
    for module in modules {
        value::exact_fields(
            module
                .as_object()
                .ok_or(Error("INVALID_PREPARED_PROJECT"))?,
            &["name", "source", "digest", "package"],
        )?;
        let name = module["name"]
            .as_str()
            .ok_or(Error("INVALID_PREPARED_PROJECT"))?;
        if !python_module(name)
            || name.split('.').any(|part| part == "__init__")
            || matches!(
                name.split('.').next(),
                Some("flow_sdk" | "rustflow_captured" | "rustflow_worker")
            )
            || !names.insert(name)
        {
            return Err(Error("INVALID_PREPARED_MODULE"));
        }
        let text = module["source"]
            .as_str()
            .ok_or(Error("INVALID_PREPARED_PROJECT"))?;
        if module["digest"] != identity::blob_digest(text.as_bytes())
            || !matches!(module["package"].as_u64(), Some(0 | 1))
        {
            return Err(Error("PREPARED_MODULE_MISMATCH"));
        }
    }
    if native {
        value::exact_fields(
            manifest["python"]
                .as_object()
                .ok_or(Error("INVALID_PREPARED_PROJECT"))?,
            &["implementation", "version", "abi", "platform"],
        )?;
        if manifest["python"]["implementation"] != "cpython"
            || manifest["python"]["platform"] != "linux-x86_64"
            || manifest["python"]["abi"].as_str().is_none_or(str::is_empty)
        {
            return Err(Error("UNSUPPORTED_PREPARED_NATIVE_PLATFORM"));
        }
        let extensions = manifest["extensions"]
            .as_array()
            .ok_or(Error("INVALID_PREPARED_PROJECT"))?;
        if extensions.is_empty()
            || modules
                .len()
                .checked_add(extensions.len())
                .is_none_or(|n| n > 128)
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut paths = BTreeSet::new();
        for extension in extensions {
            value::exact_fields(
                extension
                    .as_object()
                    .ok_or(Error("INVALID_PREPARED_PROJECT"))?,
                &["name", "path", "digest"],
            )?;
            let name = extension["name"]
                .as_str()
                .ok_or(Error("INVALID_PREPARED_MODULE"))?;
            let path = extension["path"]
                .as_str()
                .ok_or(Error("INVALID_PREPARED_MODULE"))?;
            if !python_module(name)
                || name.split('.').any(|part| part == "__init__")
                || matches!(
                    name.split('.').next(),
                    Some("flow_sdk" | "rustflow_worker" | "rustflow_captured")
                )
                || !names.insert(name)
                || !paths.insert(path)
                || path
                    != format!(
                        "{}.{}.so",
                        name.replace('.', "/"),
                        manifest["python"]["abi"]
                            .as_str()
                            .ok_or(Error("INVALID_PREPARED_PROJECT"))?
                    )
            {
                return Err(Error("INVALID_PREPARED_NATIVE_MODULE"));
            }
            let resource = entries
                .iter()
                .find(|item| item["path"] == path)
                .ok_or(Error("PREPARED_NATIVE_IMAGE_MISMATCH"))?;
            if extension["digest"] != resource["digest"] {
                return Err(Error("PREPARED_NATIVE_IMAGE_MISMATCH"));
            }
        }
        if entries.iter().any(|item| {
            item["path"]
                .as_str()
                .is_some_and(|path| path.ends_with(".so") && !paths.contains(path))
        }) {
            return Err(Error("INVALID_PREPARED_RESOURCE"));
        }
    }
    for name in &names {
        if let Some((parent, _)) = name.rsplit_once('.')
            && !modules
                .iter()
                .any(|module| module["name"] == parent && module["package"] == 1)
        {
            return Err(Error("INVALID_PREPARED_MODULE"));
        }
    }
    let mut distributions = BTreeSet::new();
    for distribution in manifest["distributions"]
        .as_array()
        .ok_or(Error("INVALID_PREPARED_PROJECT"))?
    {
        value::exact_fields(
            distribution
                .as_object()
                .ok_or(Error("INVALID_PREPARED_PROJECT"))?,
            &["name", "version", "wheel_digest"],
        )?;
        let name = distribution["name"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or(Error("INVALID_PREPARED_PROJECT"))?;
        let digest = distribution["wheel_digest"]
            .as_str()
            .and_then(|s| s.strip_prefix("sha256:"))
            .ok_or(Error("INVALID_PREPARED_PROJECT"))?;
        if !distributions.insert(name)
            || distribution["version"].as_str().is_none_or(str::is_empty)
            || digest.len() != 64
            || !digest
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        {
            return Err(Error("INVALID_PREPARED_PROJECT"));
        }
    }
    Ok(Some(manifest))
}

fn hex_bytes(text: &str) -> Result<impl Iterator<Item = Result<u8, Error>> + '_, Error> {
    if text.len() > MAX_BYTES * 2 || !text.len().is_multiple_of(2) {
        return Err(Error("INVALID_PREPARED_PROJECT"));
    }
    Ok(text.as_bytes().as_chunks::<2>().0.iter().map(|pair| {
        let digit = |byte: u8| match byte {
            b'0'..=b'9' => Ok(byte - b'0'),
            b'a'..=b'f' => Ok(byte - b'a' + 10),
            _ => Err(Error("INVALID_PREPARED_PROJECT")),
        };
        Ok((digit(pair[0])? << 4) | digit(pair[1])?)
    }))
}

fn hex_blob_digest(text: &str) -> Result<String, Error> {
    let mut hasher = identity::BlobHasher::default();
    let mut buffer = [0u8; 4096];
    let mut used = 0;
    for byte in hex_bytes(text)? {
        buffer[used] = byte?;
        used += 1;
        if used == buffer.len() {
            hasher.update(&buffer)?;
            used = 0;
        }
    }
    // Only return a digest for comparison after all hex has been validated.
    hasher.update(&buffer[..used])?;
    Ok(hasher.finish().0)
}

fn decode_hex(text: &str) -> Result<Vec<u8>, Error> {
    hex_bytes(text)?.collect()
}

fn archive_hex(manifest: &Value) -> Result<&str, Error> {
    manifest["archive_hex"]
        .as_str()
        .ok_or(Error("INVALID_PREPARED_PROJECT"))
}

pub fn archive_bytes(manifest: &Value) -> Result<Vec<u8>, Error> {
    decode_hex(archive_hex(manifest)?)
}

pub fn python_module(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 256
        && name.split('.').all(|part| {
            !part.is_empty()
                && part.bytes().enumerate().all(|(i, b)| {
                    b == b'_' || b.is_ascii_alphabetic() || (i > 0 && b.is_ascii_digit())
                })
        })
}

pub fn dependencies(manifest: &Value) -> Result<Value, Error> {
    let modules = manifest["modules"]
        .as_array()
        .ok_or(Error("INVALID_PREPARED_PROJECT"))?;
    let mut files = Vec::with_capacity(modules.len());
    for module in modules {
        let name = module["name"]
            .as_str()
            .ok_or(Error("INVALID_PREPARED_MODULE"))?;
        let source = module["source"]
            .as_str()
            .ok_or(Error("INVALID_PREPARED_MODULE"))?;
        files.push(object!({
            "path": format!("prepared:{name}"),
            "digest": module["digest"],
            "size_bytes": source.len().to_string(),
            "role": "PREPARED_PYTHON_MODULE",
        }));
    }
    if let Some(extensions) = manifest.get("extensions") {
        for extension in extensions
            .as_array()
            .ok_or(Error("INVALID_PREPARED_PROJECT"))?
        {
            let resource = manifest["resources"]
                .as_array()
                .ok_or(Error("INVALID_PREPARED_PROJECT"))?
                .iter()
                .find(|item| item["path"] == extension["path"])
                .ok_or(Error("INVALID_PREPARED_PROJECT"))?;
            files.push(object!({"path":format!("prepared:{}", extension["name"].as_str().ok_or(Error("INVALID_PREPARED_MODULE"))?),
                "digest":extension["digest"], "size_bytes":(resource["hex"].as_str().ok_or(Error("INVALID_PREPARED_PROJECT"))?.len()/2).to_string(),
                "role":"PREPARED_NATIVE_EXTENSION"}));
        }
    }
    Ok(Value::Array(files))
}
