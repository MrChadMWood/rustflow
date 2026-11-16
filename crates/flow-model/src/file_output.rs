//! Narrow argv-file output requests and ResultRecord content identity. Opaque
//! labels never assert JSON/schema semantics or execute serializers.
use crate::{Error, Limits, identity, value::exact_fields, worker};
use serde_json::{Value, json};

pub fn blob_digest(value: &Value) -> Result<&str, Error> {
    let text = value.as_str().ok_or(Error("INVALID_BLOB_DIGEST"))?;
    let hex = text
        .strip_prefix("sha256:")
        .ok_or(Error("INVALID_BLOB_DIGEST"))?;
    if hex.len() != 64
        || !hex
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(Error("INVALID_BLOB_DIGEST"));
    }
    Ok(text)
}
pub fn validate(request: &Value, limits: Limits) -> Result<(), Error> {
    exact_fields(
        request.as_object().ok_or(Error("INVALID_OUTPUT_INTENT"))?,
        &[
            "intent_id",
            "launch_id",
            "launch_request_digest",
            "output_name",
            "codec",
            "codec_version",
            "schema_id",
            "expected_digest",
            "expected_bytes",
        ],
    )?;
    for name in ["intent_id", "launch_id"] {
        if !request[name]
            .as_str()
            .is_some_and(|id| identity::is_event_id("command", id))
        {
            return Err(Error("INVALID_OUTPUT_INTENT"));
        }
    }
    if request["intent_id"] == request["launch_id"] {
        return Err(Error("INTENT_COLLISION"));
    }
    blob_digest(&request["launch_request_digest"])?;
    blob_digest(&request["expected_digest"])?;
    if request["output_name"] != "result" || !request["schema_id"].is_null() {
        return Err(Error("UNSUPPORTED_OUTPUT_CONTRACT"));
    }
    let codec = request["codec"]
        .as_str()
        .ok_or(Error("INVALID_OUTPUT_CONTRACT"))?;
    if !codec.starts_with("opaque.")
        || !(8..=128).contains(&codec.len())
        || !codec.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"._-".contains(&byte)
        })
    {
        return Err(Error("UNSUPPORTED_OUTPUT_CONTRACT"));
    }
    for name in ["codec_version", "expected_bytes"] {
        worker::unsigned(
            request[name]
                .as_str()
                .ok_or(Error("INVALID_OUTPUT_CONTRACT"))?,
        )?;
    }
    identity::canonical(request, limits)?;
    Ok(())
}
pub fn result(request: &Value, digest: &str, count: u64, limits: Limits) -> Result<Value, Error> {
    validate(request, limits)?;
    if request["expected_digest"] != digest
        || worker::unsigned(
            request["expected_bytes"]
                .as_str()
                .ok_or(Error("INVALID_OUTPUT_CONTRACT"))?,
        )? != count
    {
        return Err(Error("OUTPUT_CONTENT_MISMATCH"));
    }
    let payload = json!({"codec":request["codec"],"codec_version":request["codec_version"],"schema_id":null,
        "value":null,"blob_digest":digest,"byte_count":count.to_string()});
    let id = identity::content_id("result", &payload, limits)?;
    Ok(json!({"schema_version":1,"record_type":"result","record_id":id,"payload":payload}))
}
