//! Existing sealed-descriptor transport for large retained prepared source.
use flow_model::{Error, identity};
use serde_json::{Value, json};
use std::fs::File;

pub(crate) fn admit_payloads(
    source: &str,
    handles: usize,
    profile: &flow_model::profile::OperationalProfile,
) -> Result<(), Error> {
    let native_handles = if source.starts_with(flow_model::prepared_project::NATIVE_PREFIX) {
        flow_model::prepared_project::parse(
            source,
            flow_model::Limits {
                bytes: flow_model::prepared_project::MAX_BYTES,
                depth: 64,
                nodes: 4096,
                integer_digits: 32,
            },
        )?
        .ok_or(Error("INVALID_PREPARED_PROJECT"))?["extensions"]
            .as_array()
            .ok_or(Error("INVALID_PREPARED_PROJECT"))?
            .len()
    } else {
        0
    };
    let descriptor_limit = profile.limit("live_descriptors")?;
    if handles
        .checked_add(native_handles)
        .is_none_or(|n| n > descriptor_limit)
        || source
            .len()
            .checked_mul(8)
            .is_none_or(|bytes| bytes > profile.limit("memory_reservation_bytes").unwrap_or(0))
    {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(())
}

pub(crate) fn description(source: &str) -> Result<Value, Error> {
    if source.is_empty() || source.len() > flow_model::prepared_project::MAX_BYTES {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(json!({"sha256":identity::blob_digest(source.as_bytes()),"size_bytes":source.len()}))
}

pub(crate) fn seal(source: &str) -> Result<File, Error> {
    description(source)?;
    crate::sdk_bundle::seal_bytes(source.as_bytes(), &identity::blob_digest(source.as_bytes()))
}

pub(crate) fn detach(inputs: &mut Value) -> Result<Option<File>, Error> {
    let source = inputs["source_utf8"]
        .as_str()
        .ok_or(Error("INVALID_SOURCE_ENCODING"))?;
    if !flow_model::prepared_project::is_prepared(source) {
        return Ok(None);
    }
    let file = seal(source)?;
    inputs["source_handle"] = description(source)?;
    inputs
        .as_object_mut()
        .ok_or(Error("INVALID_RECORD"))?
        .remove("source_utf8");
    Ok(Some(file))
}

pub(crate) fn detach_description(inputs: &mut Value) -> Result<(), Error> {
    let source = inputs["source_utf8"]
        .as_str()
        .ok_or(Error("INVALID_SOURCE_ENCODING"))?;
    if flow_model::prepared_project::is_prepared(source) {
        if inputs.get("driver_authorization").is_none() {
            let archive = project_archive(source)?;
            inputs["prepared_archive"] = byte_description(&archive)?;
        }
        let source = inputs["source_utf8"]
            .as_str()
            .ok_or(Error("INVALID_SOURCE_ENCODING"))?;
        inputs["source_handle"] = description(source)?;
        inputs
            .as_object_mut()
            .ok_or(Error("INVALID_RECORD"))?
            .remove("source_utf8");
    }
    Ok(())
}

pub(crate) fn byte_description(bytes: &[u8]) -> Result<Value, Error> {
    if bytes.is_empty() || bytes.len() > flow_model::prepared_project::MAX_BYTES {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(json!({"sha256":identity::blob_digest(bytes),"size_bytes":bytes.len()}))
}

fn project_archive(source: &str) -> Result<Vec<u8>, Error> {
    let manifest = flow_model::prepared_project::parse(
        source,
        flow_model::Limits {
            bytes: flow_model::prepared_project::MAX_BYTES,
            depth: 64,
            nodes: 4096,
            integer_digits: 32,
        },
    )?
    .ok_or(Error("INVALID_PREPARED_PROJECT"))?;
    flow_model::prepared_project::archive_bytes(&manifest)
}

pub(crate) fn archive_handle(inputs: &mut Value) -> Result<Option<File>, Error> {
    if inputs.get("driver_authorization").is_some() {
        return Ok(None);
    }
    let source = inputs["source_utf8"]
        .as_str()
        .ok_or(Error("INVALID_SOURCE_ENCODING"))?;
    if !flow_model::prepared_project::is_prepared(source) {
        return Ok(None);
    }
    let archive = project_archive(source)?;
    inputs["prepared_archive"] = byte_description(&archive)?;
    Ok(Some(crate::sdk_bundle::seal_bytes(
        &archive,
        &identity::blob_digest(&archive),
    )?))
}
