//! Pure structural owner matching, not native workflow/successor authority.
use crate::{Error, Limits, invocation_budget, json, profile::OperationalProfile};

// A non-object at an immutable-index intermediate behaves like a missing member.
// Keep None distinct from a present canonical null; never synthesize a candidate.
fn member<'a>(
    parent: Option<&'a [u8]>,
    name: &str,
    source_limits: Limits,
) -> Result<Option<&'a [u8]>, Error> {
    let Some(raw) = parent.filter(|raw| raw.first() == Some(&b'{')) else {
        return Ok(None);
    };
    let (_, [range]) = json::canonical_object_members(raw, source_limits, [name])?;
    Ok(range.map(|range| &raw[range]))
}

fn text(raw: Option<&[u8]>) -> Result<Option<String>, Error> {
    raw.filter(|raw| raw.first() == Some(&b'"'))
        .map(|raw| serde_json::from_slice(raw).map_err(|_| Error("INVALID_JSON")))
        .transpose()
}

/// Canonical-input counterpart of `workflow_owner_matches`.
///
/// The complete scope is validated at its ORIGINAL source limits; all scope
/// projections use those same limits. Current profile limits apply only when
/// the legacy branch reaches InvocationPolicy parsing. Early true/false never
/// validates that policy or consults the current limits. For source-admitted
/// canonical structural JSON, the ENTIRE Result<bool, Error> matches the Value
/// API, including current-policy encoding/shape/semantic/profile errors. Outside
/// that source-canonical domain encoding error categories need not match.
/// This authenticates no native facts, grants no execution/clock permission, and
/// makes no aggregate-memory or charged-work claim.
pub fn workflow_owner_matches_canonical(
    scope_raw: &[u8],
    source_limits: Limits,
    owner: u64,
    current_profile: &OperationalProfile,
) -> Result<bool, Error> {
    json::validate_canonical(scope_raw, source_limits)?;
    let expiry = member(Some(scope_raw), "expiry_policy", source_limits)?;
    let policy = member(expiry, "payload", source_limits)?;
    let owner = owner.to_string();
    if text(member(policy, "owner_generation", source_limits)?)?.as_deref() == Some(owner.as_str())
    {
        return Ok(true);
    }
    if text(member(policy, "kind", source_limits)?)?.as_deref()
        != Some("WORKFLOW_INVOCATION_SEGMENTS_V1")
        || text(member(policy, "resume", source_limits)?)?.as_deref()
            != Some("EXPLICIT_QUIESCENT_SEGMENT_AUTHORITY:1")
    {
        return Ok(false);
    }
    if !invocation_budget::policy_permits_recovery_canonical(
        member(policy, "invocation_policy", source_limits)?,
        current_profile,
    )? {
        return Ok(false);
    }
    let reference = member(Some(scope_raw), "execution_segment", source_limits)?;
    Ok(text(member(reference, "kind", source_limits)?)?.as_deref()
        == Some("SUCCESSOR_INVOCATION_SEGMENT:1")
        && text(member(reference, "owner_generation", source_limits)?)?.as_deref()
            == Some(owner.as_str()))
}
