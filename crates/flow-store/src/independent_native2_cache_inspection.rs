//! Read-only test observation, deliberately not a proof loader or trusted factory.
use super::*;

pub(crate) fn candidate_keys(c: &Connection) -> Vec<String> {
    let state = active(c).expect("control must hold a real native Operation");
    let cache = state.cache.lock().unwrap();
    cache
        .values
        .keys()
        .filter(|key| key.starts_with("expansion-verified-candidate:"))
        .cloned()
        .collect()
}
