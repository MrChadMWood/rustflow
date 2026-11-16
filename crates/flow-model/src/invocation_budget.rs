//! Explicit invocation-segment policy and conservative cross-process clock values.
//! Parsing these values establishes no native clock observation or permission.
use crate::{Error, identity, profile::OperationalProfile};
use serde_json::{Value, json};

mod clock_fields;
mod policy_fields;
pub(crate) use policy_fields::POLICY_FIELDS;
pub use policy_fields::policy_permits_recovery_canonical;

pub const CLOCK_KIND: &str = "LINUX_BOOTTIME_TIME_NAMESPACE_CS:1";
pub const BOUND_CLOCK_KIND: &str = "LINUX_BOOTTIME_TIME_NAMESPACE_CS:2";

pub struct InvocationPolicy<'a> {
    raw: &'a Value,
    maximum_segments: u64,
    overall_ms: u64,
    segment_ms: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub struct SegmentProposal {
    pub index: u64,
    pub deadline_lower_ms: u64,
    pub remaining_ms: u64,
}

impl<'a> InvocationPolicy<'a> {
    pub fn parse(raw: &'a Value, p: &OperationalProfile) -> Result<Self, Error> {
        identity::canonical(raw, p.limits)?;
        let policy_fields::ValidatedPolicy {
            maximum_segments,
            overall_ms,
            segment_ms,
            ..
        } = policy_fields::validate(policy_fields::PolicyFields::from_value(raw), p)?;
        Ok(Self {
            raw,
            maximum_segments,
            overall_ms,
            segment_ms,
        })
    }

    pub fn declaration(&self) -> &Value {
        self.raw
    }

    pub fn permits_recovery(&self) -> bool {
        self.raw["version"] == 2
    }

    pub fn intend(&self, anchor: &ClockObservation) -> Result<Value, Error> {
        if anchor.raw["kind"] != self.raw["clock_kind"] {
            return Err(Error("INVOCATION_CLOCK_DOMAIN_MISMATCH"));
        }
        let deadline = anchor
            .lower_ms
            .checked_add(self.overall_ms)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if anchor.upper_ms >= deadline {
            return Err(Error("INVOCATION_BUDGET_EXPIRED"));
        }
        let segment_deadline = anchor
            .lower_ms
            .checked_add(self.segment_ms)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if anchor.upper_ms >= segment_deadline {
            return Err(Error("INVOCATION_SEGMENT_EXPIRED"));
        }
        Ok(json!({"version":1,"policy":self.raw,"anchor":anchor.raw,
            "deadline_lower_ms":deadline.to_string(),"segment_deadline_lower_ms":segment_deadline.to_string(),"segments_used":"1"}))
    }

    /// Pure proposal only: native readers must authenticate the persisted anchor,
    /// segment count and all attempt/cancellation/uncertainty evidence separately.
    fn budget_deadline(
        &self,
        anchor: &ClockObservation,
        now: &ClockObservation,
        segments_used: u64,
    ) -> Result<u64, Error> {
        if segments_used == 0 || segments_used > self.maximum_segments {
            return Err(Error("INVOCATION_SEGMENTS_EXHAUSTED"));
        }
        if anchor.raw["kind"] != self.raw["clock_kind"]
            || now.raw["kind"] != self.raw["clock_kind"]
            || anchor.raw["boottime_offset"] != now.raw["boottime_offset"]
            || anchor.raw["boot_id"] != now.raw["boot_id"]
            || anchor.raw["time_namespace"] != now.raw["time_namespace"]
        {
            return Err(Error("INVOCATION_CLOCK_DOMAIN_MISMATCH"));
        }
        if now.lower_ms < anchor.lower_ms {
            return Err(Error("INVOCATION_CLOCK_REGRESSED"));
        }
        let deadline = anchor
            .lower_ms
            .checked_add(self.overall_ms)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        deadline
            .checked_sub(now.upper_ms)
            .filter(|left| *left > 0)
            .ok_or(Error("INVOCATION_BUDGET_EXPIRED"))?;
        Ok(deadline)
    }

    /// Propose a fixed next-segment deadline. This is not an active-lease check;
    /// a native writer must authenticate counters and persist the deadline, and
    /// permission checks must consume that fixed deadline without sliding it.
    pub fn next_segment(
        &self,
        anchor: &ClockObservation,
        previous: &ClockObservation,
        now: &ClockObservation,
        segments_used: u64,
    ) -> Result<SegmentProposal, Error> {
        self.budget_deadline(anchor, previous, segments_used)?;
        if now.lower_ms < previous.lower_ms {
            return Err(Error("INVOCATION_CLOCK_REGRESSED"));
        }
        let next = segments_used
            .checked_add(1)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let overall_deadline = self.budget_deadline(anchor, now, next)?;
        let duration = self.segment_ms.min(
            overall_deadline
                .checked_sub(now.lower_ms)
                .ok_or(Error("INVOCATION_BUDGET_EXPIRED"))?,
        );
        let deadline_lower_ms = now
            .lower_ms
            .checked_add(duration)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let remaining_ms = deadline_lower_ms
            .checked_sub(now.upper_ms)
            .filter(|left| *left > 0)
            .ok_or(Error("INVOCATION_SEGMENT_EXPIRED"))?;
        Ok(SegmentProposal {
            index: next,
            deadline_lower_ms,
            remaining_ms,
        })
    }

    /// Check an already-persisted segment deadline; do not turn a fresh clock
    /// observation into another complete segment allowance.
    pub fn current_segment_remaining_ms(
        &self,
        anchor: &ClockObservation,
        start: &ClockObservation,
        now: &ClockObservation,
        index: u64,
        deadline_lower_ms: u64,
    ) -> Result<u64, Error> {
        let overall = self.budget_deadline(anchor, start, index)?;
        self.budget_deadline(anchor, now, index)?;
        if now.lower_ms < start.lower_ms {
            return Err(Error("INVOCATION_CLOCK_REGRESSED"));
        }
        let duration = self.segment_ms.min(
            overall
                .checked_sub(start.lower_ms)
                .ok_or(Error("INVOCATION_BUDGET_EXPIRED"))?,
        );
        if start.lower_ms.checked_add(duration) != Some(deadline_lower_ms) {
            return Err(Error("INVALID_INVOCATION_BUDGET"));
        }
        deadline_lower_ms
            .checked_sub(now.upper_ms)
            .filter(|left| *left > 0)
            .ok_or(Error("INVOCATION_SEGMENT_EXPIRED"))
    }
}

#[derive(Clone)]
pub struct ClockObservation {
    raw: Value,
    lower_ms: u64,
    upper_ms: u64,
}

fn boot_identity(text: &str) -> bool {
    text.len() == 36
        && text.bytes().enumerate().all(|(i, b)| {
            if matches!(i, 8 | 13 | 18 | 23) {
                b == b'-'
            } else {
                b.is_ascii_digit() || (b'a'..=b'f').contains(&b)
            }
        })
}

fn namespace_identity(text: &str) -> bool {
    text.strip_prefix("time:[")
        .and_then(|s| s.strip_suffix(']'))
        .is_some_and(|s| {
            !s.is_empty()
                && s.len() <= 20
                && !s.starts_with('0')
                && s.bytes().all(|b| b.is_ascii_digit())
                && s.parse::<u64>().is_ok()
        })
}

fn centiseconds(text: &str) -> Result<u64, Error> {
    let (seconds, fraction) = text
        .split_once('.')
        .ok_or(Error("INVALID_INVOCATION_CLOCK"))?;
    if seconds.is_empty()
        || (seconds.len() > 1 && seconds.starts_with('0'))
        || fraction.len() != 2
        || !seconds.bytes().all(|b| b.is_ascii_digit())
        || !fraction.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(Error("INVALID_INVOCATION_CLOCK"));
    }
    seconds
        .parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(1000))
        .and_then(|n| n.checked_add(fraction.parse::<u64>().ok()?.checked_mul(10)?))
        .ok_or(Error("RESOURCE_LIMIT"))
}

fn offset_value(raw: &Value) -> Result<(), Error> {
    clock_fields::validate_offset(crate::json::FieldRead::Value(raw))
}

fn boottime_offset(text: &str) -> Result<Value, Error> {
    let text = text
        .strip_suffix('\n')
        .ok_or(Error("INVALID_INVOCATION_CLOCK"))?;
    let mut lines = text.split('\n');
    let mut result = None;
    for clock in ["monotonic", "boottime"] {
        let line = lines.next().ok_or(Error("INVALID_INVOCATION_CLOCK"))?;
        if line.bytes().any(|byte| !byte.is_ascii() || byte == b'\r') {
            return Err(Error("INVALID_INVOCATION_CLOCK"));
        }
        let mut fields = line.split_ascii_whitespace();
        let name = fields.next().ok_or(Error("INVALID_INVOCATION_CLOCK"))?;
        let seconds = fields.next().ok_or(Error("INVALID_INVOCATION_CLOCK"))?;
        let nanoseconds = fields.next().ok_or(Error("INVALID_INVOCATION_CLOCK"))?;
        if fields.next().is_some() || name != clock {
            return Err(Error("INVALID_INVOCATION_CLOCK"));
        }
        let offset = json!({"seconds":seconds,"nanoseconds":nanoseconds});
        offset_value(&offset)?;
        if clock == "boottime" {
            result = Some(offset);
        }
    }
    if lines.next().is_some() {
        return Err(Error("INVALID_INVOCATION_CLOCK"));
    }
    result.ok_or(Error("INVALID_INVOCATION_CLOCK"))
}

impl ClockObservation {
    /// Version two binds the effective boottime offset as well as namespace ID.
    /// Equal offsets within one kernel boot define equal boottime semantics even
    /// if a destroyed namespace's inode is reused. Caller authenticates all bytes.
    pub fn from_bound_linux_proc(
        boot: &str,
        current_namespace: &str,
        child_namespace: &str,
        offsets: &str,
        uptime: &str,
        p: &OperationalProfile,
    ) -> Result<Self, Error> {
        if current_namespace != child_namespace {
            return Err(Error("INVOCATION_CLOCK_DOMAIN_MISMATCH"));
        }
        let size = boot
            .len()
            .checked_add(current_namespace.len())
            .and_then(|n| n.checked_add(child_namespace.len()))
            .and_then(|n| n.checked_add(offsets.len()))
            .and_then(|n| n.checked_add(uptime.len()))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if size > p.limits.bytes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut raw = Self::from_linux_proc(boot, current_namespace, uptime, p)?.raw;
        raw["kind"] = BOUND_CLOCK_KIND.into();
        raw["boottime_offset"] = boottime_offset(offsets)?;
        Self::parse(&raw, p)
    }
    pub fn from_linux_proc(
        boot: &str,
        time_namespace: &str,
        uptime: &str,
        p: &OperationalProfile,
    ) -> Result<Self, Error> {
        let size = boot
            .len()
            .checked_add(time_namespace.len())
            .and_then(|n| n.checked_add(uptime.len()))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if size > p.limits.bytes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let boot = boot
            .strip_suffix('\n')
            .ok_or(Error("INVALID_INVOCATION_CLOCK"))?;
        let uptime = uptime
            .strip_suffix('\n')
            .ok_or(Error("INVALID_INVOCATION_CLOCK"))?;
        let (elapsed, idle) = uptime
            .split_once(' ')
            .ok_or(Error("INVALID_INVOCATION_CLOCK"))?;
        let lower_ms = centiseconds(elapsed)?;
        centiseconds(idle)?;
        if !boot_identity(boot) || !namespace_identity(time_namespace) {
            return Err(Error("INVALID_INVOCATION_CLOCK"));
        }
        let upper_ms = lower_ms.checked_add(10).ok_or(Error("RESOURCE_LIMIT"))?;
        Self::parse(
            &json!({"kind":CLOCK_KIND,"boot_id":boot,"time_namespace":time_namespace,
            "lower_bound_ms":lower_ms.to_string(),"upper_bound_ms":upper_ms.to_string()}),
            p,
        )
    }

    pub fn parse(raw: &Value, p: &OperationalProfile) -> Result<Self, Error> {
        Self::parse_read(crate::json::FieldRead::Value(raw), p)
    }

    /// Parse a complete clock observation without hydrating an arbitrary raw
    /// candidate. Canonical input retains its SOURCE witness; the original
    /// CURRENT encoder gate still precedes every field/clock predicate.
    /// No live clock observation or native budget authority is established here.
    pub fn parse_read(
        raw: crate::json::FieldRead<'_>,
        p: &OperationalProfile,
    ) -> Result<Self, Error> {
        match raw {
            crate::json::FieldRead::Value(value) => {
                identity::canonical(value, p.limits)?;
            }
            crate::json::FieldRead::Canonical(slice) => {
                crate::json::validate_canonical(slice.bytes(), p.limits)?;
            }
        }
        let (lower_ms, upper_ms) = clock_fields::validate(raw)?;
        let raw = match raw {
            crate::json::FieldRead::Value(value) => value.clone(),
            crate::json::FieldRead::Canonical(slice) => {
                // All fields are now the exact fixed native grammar. The whole
                // CURRENT gate above already proved these same limits fit; this
                // is ownership, not another encoding/permission/refusal gate.
                #[cfg(test)]
                clock_fields::note_owned_parse();
                crate::json::parse(slice.bytes(), p.limits)?
            }
        };
        Ok(Self {
            raw,
            lower_ms,
            upper_ms,
        })
    }

    pub fn observation(&self) -> &Value {
        &self.raw
    }
}
