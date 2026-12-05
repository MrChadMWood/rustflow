//! Shared wire for two disposable test endpoints. Nothing here issues authority.
use flow_model::native_task::Fence;
use serde::{Deserialize, Serialize};
use std::time::{SystemTime, UNIX_EPOCH};

pub(crate) const OWNER: u32 = 0;
pub(crate) const WRITER: u32 = 2;
pub(crate) const RECEIPT: u32 = 1;
pub(crate) const LIMIT: usize = 8192;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Hello {
    pub provision: String,
    pub nonce: [u8; 32],
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Spend {
    pub nonce: [u8; 32],
    pub provision: String,
    pub fence: Fence,
    pub expires_at_ms: i64,
    pub payload: Vec<u8>,
}

pub(crate) fn live(expires_at_ms: i64) -> bool {
    // SQLite's native clock rounds to milliseconds. Refuse conservatively
    // within the last millisecond instead of extending the native lease.
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|elapsed| i64::try_from(elapsed.as_millis()).ok())
        .is_some_and(|now| now.saturating_add(1) < expires_at_ms)
}
