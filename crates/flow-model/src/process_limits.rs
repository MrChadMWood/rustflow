//! Optional finite argv producer limits. No syscall, default, or permission.
use crate::{Error, worker};
use serde_json::Value;

pub fn file_size_limit(request: &Value) -> Result<Option<u64>, Error> {
    let Some(value) = request.get("file_size_limit_bytes") else {
        return Ok(None);
    };
    let text = value.as_str().ok_or(Error("INVALID_FILE_SIZE_LIMIT"))?;
    let limit = worker::unsigned(text).map_err(|_| Error("INVALID_FILE_SIZE_LIMIT"))?;
    // Zero means zero writable file bytes, never unlimited. Exclude infinity
    // sentinels and values beyond the selected Linux signed file-offset range.
    if limit > i64::MAX as u64 {
        return Err(Error("INVALID_FILE_SIZE_LIMIT"));
    }
    Ok(Some(limit))
}
