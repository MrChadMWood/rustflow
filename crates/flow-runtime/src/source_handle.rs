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

/// Prepare the archive first, but return files in wire order (source, archive).
/// The builder can lend prepared text without writing it into the grant.
pub(crate) fn prepare_handles(
    inputs: &mut Value,
    borrowed_source: Option<&str>,
) -> Result<[Option<File>; 2], Error> {
    let archive = archive_handle(inputs, borrowed_source)?;
    let source = detach(inputs, borrowed_source)?;
    Ok([source, archive])
}

fn source_text<'a>(inputs: &'a Value, borrowed_source: Option<&'a str>) -> Result<&'a str, Error> {
    borrowed_source
        .or_else(|| inputs["source_utf8"].as_str())
        .ok_or(Error("INVALID_SOURCE_ENCODING"))
}

fn detach(inputs: &mut Value, borrowed_source: Option<&str>) -> Result<Option<File>, Error> {
    let source = source_text(inputs, borrowed_source)?;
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
            let manifest = project_manifest(source)?;
            // The full parse has authenticated archive_digest against the decoded
            // archive and checked that archive_hex has two ASCII digits per byte.
            let size = manifest["archive_hex"]
                .as_str()
                .ok_or(Error("INVALID_PREPARED_PROJECT"))?
                .len()
                / 2;
            check_byte_description_size(size)?;
            inputs["prepared_archive"] =
                json!({"sha256": manifest["archive_digest"], "size_bytes": size});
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
    check_byte_description_size(bytes.len())?;
    Ok(json!({"sha256":identity::blob_digest(bytes),"size_bytes":bytes.len()}))
}

fn check_byte_description_size(size: usize) -> Result<(), Error> {
    if size == 0 || size > flow_model::prepared_project::MAX_BYTES {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(())
}

fn project_manifest(source: &str) -> Result<Value, Error> {
    flow_model::prepared_project::parse(
        source,
        flow_model::Limits {
            bytes: flow_model::prepared_project::MAX_BYTES,
            depth: 64,
            nodes: 4096,
            integer_digits: 32,
        },
    )?
    .ok_or(Error("INVALID_PREPARED_PROJECT"))
}

fn archive_handle(
    inputs: &mut Value,
    borrowed_source: Option<&str>,
) -> Result<Option<File>, Error> {
    if inputs.get("driver_authorization").is_some() {
        return Ok(None);
    }
    let source = source_text(inputs, borrowed_source)?;
    if !flow_model::prepared_project::is_prepared(source) {
        return Ok(None);
    }
    let archive = flow_model::prepared_project::archive_bytes(&project_manifest(source)?)?;
    inputs["prepared_archive"] = byte_description(&archive)?;
    Ok(Some(crate::sdk_bundle::seal_bytes(
        &archive,
        &identity::blob_digest(&archive),
    )?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use flow_model::prepared_project;

    const SOURCE: &str = include_str!(
        "../../../tests/fixtures/store/native-cycle-diagnostic-v2/source-10c59eedc65ba9db227affc0e4d2eaa93709168ecf59e0d3f6df1df4c8dc7c53.utf8"
    );

    #[cfg(target_os = "linux")]
    #[test]
    fn recheck_matches_sealed_delivery_descriptors() {
        use std::io::Read;

        let mut delivery = json!({"source_utf8": SOURCE});
        let mut recheck = delivery.clone();
        let [source, archive] = prepare_handles(&mut delivery, None).unwrap();
        let read = |file: Option<File>| {
            let mut bytes = Vec::new();
            file.unwrap().read_to_end(&mut bytes).unwrap();
            bytes
        };
        assert_eq!(read(source), SOURCE.as_bytes());
        let archive = read(archive);
        assert_eq!(
            delivery["prepared_archive"],
            json!({"sha256": identity::blob_digest(&archive), "size_bytes": archive.len()})
        );
        detach_description(&mut recheck).unwrap();
        assert_eq!(recheck, delivery);
        assert!(recheck.get("source_utf8").is_none());

        let mut borrowed = json!({});
        let [borrowed_source, borrowed_archive] =
            prepare_handles(&mut borrowed, Some(SOURCE)).unwrap();
        assert_eq!(borrowed, delivery);
        assert_eq!(read(borrowed_source), SOURCE.as_bytes());
        assert_eq!(read(borrowed_archive), archive);
    }

    #[test]
    fn ordinary_source_stays_inline() {
        let mut inputs = json!({"source_utf8": "# ordinary π\n"});
        let before = inputs.clone();
        let [source, archive] = prepare_handles(&mut inputs, None).unwrap();
        assert!(source.is_none() && archive.is_none());
        assert_eq!(inputs, before);
    }

    #[test]
    fn recheck_preserves_archive_and_empty_error_precedence() {
        let (manifest, body) = SOURCE
            .strip_prefix(prepared_project::PREFIX)
            .unwrap()
            .split_once('\n')
            .unwrap();
        let fixture: Value = serde_json::from_str(manifest).unwrap();
        let mut empty = fixture;
        empty["archive_hex"] = json!("");

        let mut invalid_hex = empty.clone();
        invalid_hex["archive_hex"] = json!("gg");
        // The archive check precedes later manifest checks, but the empty
        // descriptor check comes only after all manifest checks succeed.
        invalid_hex["distributions"] = Value::Null;
        let mut bad_digest = empty.clone();
        bad_digest["distributions"] = Value::Null;
        empty["archive_digest"] = json!(identity::blob_digest(b""));
        let mut invalid_manifest = empty.clone();
        invalid_manifest["distributions"] = Value::Null;

        for (manifest, error) in [
            (invalid_hex, Error("INVALID_PREPARED_PROJECT")),
            (bad_digest, Error("PREPARED_ARCHIVE_MISMATCH")),
            (invalid_manifest, Error("INVALID_PREPARED_PROJECT")),
            (empty, Error("RESOURCE_LIMIT")),
        ] {
            let mut inputs = json!({"source_utf8": format!(
                "{}{manifest}\n{body}", prepared_project::PREFIX
            )});
            let before = inputs.clone();
            assert_eq!(prepare_handles(&mut inputs, None).err(), Some(error));
            assert_eq!(inputs, before);
            assert_eq!(detach_description(&mut inputs), Err(error));
            assert_eq!(inputs, before);
            let mut borrowed = json!({});
            assert_eq!(
                prepare_handles(&mut borrowed, before["source_utf8"].as_str()).err(),
                Some(error)
            );
            assert_eq!(borrowed, json!({}));
        }
    }
}
