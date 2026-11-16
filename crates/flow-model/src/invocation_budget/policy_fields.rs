//! Fixed portable policy input adapters and ONE shared semantic validator.
use super::{BOUND_CLOCK_KIND, CLOCK_KIND};
use crate::{Error, identity, json, profile::OperationalProfile};
use serde_json::Value;
use std::borrow::Cow;

pub(crate) const POLICY_FIELDS: [&str; 6] = [
    "version",
    "clock_kind",
    "maximum_segments",
    "overall_deadline_ms",
    "segment_deadline_ms",
    "recovery",
];

#[derive(Clone, Copy)]
enum Scalar<'a> {
    Value(Option<&'a Value>),
    Canonical(Option<&'a [u8]>),
}

impl<'a> Scalar<'a> {
    fn present(self) -> bool {
        match self {
            Self::Value(raw) => raw.is_some(),
            Self::Canonical(raw) => raw.is_some(),
        }
    }

    fn integer(self) -> Result<Option<u64>, Error> {
        match self {
            Self::Value(raw) => Ok(raw.and_then(Value::as_u64)),
            Self::Canonical(Some(raw)) if matches!(raw.first(), Some(b'-' | b'0'..=b'9')) => {
                let number: serde_json::Number =
                    serde_json::from_slice(raw).map_err(|_| Error("INVALID_JSON"))?;
                Ok(number.as_u64())
            }
            Self::Canonical(_) => Ok(None),
        }
    }

    fn text(self) -> Result<Option<Cow<'a, str>>, Error> {
        // Borrow legacy Value strings; decode only raw scalar text, never a
        // candidate container. This is not a general-purpose JSON view.
        match self {
            Self::Value(raw) => Ok(raw.and_then(Value::as_str).map(Cow::Borrowed)),
            Self::Canonical(Some(raw)) if raw.first() == Some(&b'"') => {
                let text: String =
                    serde_json::from_slice(raw).map_err(|_| Error("INVALID_JSON"))?;
                Ok(Some(Cow::Owned(text)))
            }
            Self::Canonical(_) => Ok(None),
        }
    }

    fn unsigned(self) -> Result<u64, Error> {
        let text = self.text()?.ok_or(Error("INVALID_INVOCATION_BUDGET"))?;
        crate::worker::unsigned(&text).map_err(|_| Error("INVALID_INVOCATION_BUDGET"))
    }
}

pub(super) struct PolicyFields<'a> {
    count: Option<usize>,
    fields: [Scalar<'a>; 6],
}

impl<'a> PolicyFields<'a> {
    pub(super) fn from_value(raw: &'a Value) -> Self {
        let object = raw.as_object();
        Self {
            count: object.map(|object| object.len()),
            fields: POLICY_FIELDS
                .map(|name| Scalar::Value(object.and_then(|object| object.get(name)))),
        }
    }

    // The encoding gate has already run, including for non-object inputs.
    fn from_canonical(raw: &'a [u8], p: &OperationalProfile) -> Result<Self, Error> {
        if raw.first() != Some(&b'{') {
            return Ok(Self {
                count: None,
                fields: [Scalar::Canonical(None); 6],
            });
        }
        let (count, ranges) = json::canonical_object_members(raw, p.limits, POLICY_FIELDS)?;
        Ok(Self {
            count: Some(count),
            fields: ranges.map(|range| Scalar::Canonical(range.map(|range| &raw[range]))),
        })
    }
}

pub(super) struct ValidatedPolicy {
    pub(super) maximum_segments: u64,
    pub(super) overall_ms: u64,
    pub(super) segment_ms: u64,
    recovery: bool,
}

pub(super) fn validate(
    input: PolicyFields<'_>,
    p: &OperationalProfile,
) -> Result<ValidatedPolicy, Error> {
    let [version, clock, maximum, overall, segment, recovery] = input.fields;
    let version = version.integer()?;
    let required = if version == Some(2) { 6 } else { 5 };
    if input.count != Some(required)
        || input.fields[..required]
            .iter()
            .any(|field| !field.present())
    {
        return Err(Error("INVALID_INVOCATION_BUDGET"));
    }
    if !(version == Some(1)
        || (version == Some(2)
            && recovery.text()?.as_deref() == Some("QUIESCENT_NEVER_ADMITTED:1")
            && clock.text()?.as_deref() == Some(BOUND_CLOCK_KIND)))
        || !matches!(
            clock.text()?.as_deref(),
            Some(CLOCK_KIND | BOUND_CLOCK_KIND)
        )
    {
        return Err(Error("UNSUPPORTED_INVOCATION_BUDGET"));
    }
    let maximum_segments = maximum.unsigned()?;
    let overall_ms = overall.unsigned()?;
    let segment_ms = segment.unsigned()?;
    if maximum_segments == 0
        || overall_ms == 0
        || segment_ms == 0
        || segment_ms > overall_ms
        || segment_ms
            > u64::try_from(p.limit("invocation_deadline_ms")?)
                .map_err(|_| Error("RESOURCE_LIMIT"))?
    {
        return Err(Error("INVALID_INVOCATION_BUDGET"));
    }
    Ok(ValidatedPolicy {
        maximum_segments,
        overall_ms,
        segment_ms,
        recovery: version == Some(2),
    })
}

/// Parse only the portable recovery bit, through the SAME policy validator used
/// by InvocationPolicy::parse. No native clock, recovery or execution authority.
/// None is an absent indexed input, not a fabricated null candidate. The legacy
/// immutable-index Null encoding gate still runs at current limits in that case.
/// On source-canonical structural inputs, preserves the entire legacy Result,
/// including current-limit encoder errors. Invalid encoding outside that domain
/// need not have Value-encoder error-category parity. Errors propagate unchanged.
pub fn policy_permits_recovery_canonical(
    raw: Option<&[u8]>,
    current_profile: &OperationalProfile,
) -> Result<bool, Error> {
    let Some(raw) = raw else {
        identity::canonical(&Value::Null, current_profile.limits)?;
        return Err(Error("INVALID_INVOCATION_BUDGET"));
    };
    // Generic encoding validation FIRST: even scalar/null policy inputs must
    // encounter the current encoder limits before INVALID_INVOCATION_BUDGET.
    // Only after that gate may the object projection run. For source-canonical
    // structural inputs all numbers/keys/encoding are already valid; the only
    // encoding refusals left are the same limits.validate()/RESOURCE_LIMIT
    // outcomes as identity::canonical. No semantic/error-category remapping.
    json::validate_canonical(raw, current_profile.limits)?;
    Ok(validate(
        PolicyFields::from_canonical(raw, current_profile)?,
        current_profile,
    )?
    .recovery)
}
