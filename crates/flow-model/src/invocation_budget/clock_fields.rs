//! Fixed clock DATA adapters with one ordered semantic validator.
use super::{BOUND_CLOCK_KIND, CLOCK_KIND, boot_identity, namespace_identity};
use crate::{Error, json::FieldRead};

const INVALID: Error = Error("INVALID_INVOCATION_CLOCK");
const NAMES: [&str; 6] = [
    "kind",
    "boot_id",
    "time_namespace",
    "lower_bound_ms",
    "upper_bound_ms",
    "boottime_offset",
];

fn required(value: Option<FieldRead<'_>>) -> Result<FieldRead<'_>, Error> {
    value.ok_or(INVALID)
}

fn unsigned(value: Option<FieldRead<'_>>) -> Result<u64, Error> {
    let text = required(value)?.text(INVALID)?;
    crate::worker::unsigned(&text).map_err(|_| INVALID)
}

fn text_satisfies(
    value: Option<FieldRead<'_>>,
    predicate: impl FnOnce(&str) -> bool,
) -> Result<bool, Error> {
    match value {
        Some(value) if value.is_string() => Ok(predicate(&value.text(INVALID)?)),
        _ => Ok(false),
    }
}

pub(super) fn validate(raw: FieldRead<'_>) -> Result<(u64, u64), Error> {
    let (count, fields) = raw.members(NAMES)?;
    let bound = match fields[0] {
        Some(kind) => kind.equals_value(&serde_json::json!(BOUND_CLOCK_KIND))?,
        None => false,
    };
    let required_count = if bound { 6 } else { 5 };
    if count != Some(required_count) || fields[..required_count].iter().any(Option::is_none) {
        return Err(INVALID);
    }
    // Keep unsigned bounds before identity/granularity and offset predicates.
    let lower_ms = unsigned(fields[3])?;
    let upper_ms = unsigned(fields[4])?;
    if !text_satisfies(fields[0], |kind| {
        matches!(kind, CLOCK_KIND | BOUND_CLOCK_KIND)
    })? || !text_satisfies(fields[1], boot_identity)?
        || !text_satisfies(fields[2], namespace_identity)?
        || lower_ms % 10 != 0
        || lower_ms.checked_add(10) != Some(upper_ms)
    {
        return Err(INVALID);
    }
    if bound {
        validate_offset(required(fields[5])?)?;
    }
    Ok((lower_ms, upper_ms))
}

pub(super) fn validate_offset(raw: FieldRead<'_>) -> Result<(), Error> {
    let (count, [seconds, nanoseconds]) = raw.members(["seconds", "nanoseconds"])?;
    if count != Some(2) || seconds.is_none() || nanoseconds.is_none() {
        return Err(INVALID);
    }
    let seconds = required(seconds)?.text(INVALID)?;
    let parsed = seconds.parse::<i64>().map_err(|_| INVALID)?;
    if parsed.to_string() != seconds || unsigned(nanoseconds)? >= 1_000_000_000 {
        return Err(INVALID);
    }
    Ok(())
}

#[cfg(test)]
thread_local! {
    // Only explicit whole-clock Value parsing after validation, not scratch,
    // canonical scans, existing Value inputs or allocator traffic.
    static OWNED_PARSES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(super) fn note_owned_parse() {
    OWNED_PARSES.with(|count| count.set(count.get() + 1));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        identity, invocation_budget::ClockObservation, profile::OperationalProfile, value,
    };
    use serde_json::{Value, json};

    fn profile() -> OperationalProfile {
        crate::profile::parse(
            include_bytes!("../../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap()
    }

    fn clock(bound: bool) -> Value {
        let mut value = json!({"kind":CLOCK_KIND,"boot_id":"12345678-1234-1234-1234-123456789abc",
            "time_namespace":"time:[4026531834]","lower_bound_ms":"100000","upper_bound_ms":"100010"});
        if bound {
            value["kind"] = BOUND_CLOCK_KIND.into();
            value["boottime_offset"] = json!({"seconds":"0","nanoseconds":"0"});
        }
        value
    }

    // Independent original Value predicates, including offset, retained here as
    // the error-order oracle. These tests grant no native clock authority.
    fn original(raw: &Value, p: &OperationalProfile) -> Result<(Value, u64, u64), Error> {
        identity::canonical(raw, p.limits)?;
        let mut fields = vec![
            "kind",
            "boot_id",
            "time_namespace",
            "lower_bound_ms",
            "upper_bound_ms",
        ];
        if raw["kind"] == BOUND_CLOCK_KIND {
            fields.push("boottime_offset");
        }
        value::exact_fields(raw.as_object().ok_or(INVALID)?, &fields).map_err(|_| INVALID)?;
        let unsigned = |raw: &Value| {
            crate::worker::unsigned(raw.as_str().ok_or(INVALID)?).map_err(|_| INVALID)
        };
        let lower_ms = unsigned(&raw["lower_bound_ms"])?;
        let upper_ms = unsigned(&raw["upper_bound_ms"])?;
        if !matches!(raw["kind"].as_str(), Some(CLOCK_KIND | BOUND_CLOCK_KIND))
            || !raw["boot_id"].as_str().is_some_and(boot_identity)
            || !raw["time_namespace"]
                .as_str()
                .is_some_and(namespace_identity)
            || lower_ms % 10 != 0
            || lower_ms.checked_add(10) != Some(upper_ms)
        {
            return Err(INVALID);
        }
        if raw["kind"] == BOUND_CLOCK_KIND {
            let offset = &raw["boottime_offset"];
            value::exact_fields(
                offset.as_object().ok_or(INVALID)?,
                &["seconds", "nanoseconds"],
            )
            .map_err(|_| INVALID)?;
            let seconds = offset["seconds"].as_str().ok_or(INVALID)?;
            let parsed = seconds.parse::<i64>().map_err(|_| INVALID)?;
            if parsed.to_string() != seconds || unsigned(&offset["nanoseconds"])? >= 1_000_000_000 {
                return Err(INVALID);
            }
        }
        Ok((raw.clone(), lower_ms, upper_ms))
    }

    fn parity(raw: &Value, p: &OperationalProfile) {
        let expected = original(raw, p);
        let owned = ClockObservation::parse(raw, p)
            .map(|clock| (clock.raw, clock.lower_ms, clock.upper_ms));
        assert_eq!(owned, expected);
        if let Ok(bytes) = identity::canonical(raw, profile().limits) {
            let read = FieldRead::canonical(&bytes, profile().limits).unwrap();
            let observed = ClockObservation::parse_read(read, p)
                .map(|clock| (clock.raw, clock.lower_ms, clock.upper_ms));
            assert_eq!(observed, expected);
        }
    }

    #[test]
    fn clock_value_and_raw_keep_original_fields_bounds_offsets_and_errors() {
        let p = profile();
        for primitive in [
            Value::Null,
            json!(true),
            json!(1),
            json!([]),
            json!({}),
            json!(1.5),
        ] {
            parity(&primitive, &p);
        }
        for bound in [false, true] {
            let base = clock(bound);
            parity(&base, &p);
            for field in [
                "kind",
                "boot_id",
                "time_namespace",
                "lower_bound_ms",
                "upper_bound_ms",
                "boottime_offset",
            ] {
                let mut missing = base.clone();
                missing.as_object_mut().unwrap().remove(field);
                parity(&missing, &p);
                for value in [
                    Value::Null,
                    json!(1),
                    json!(1.5),
                    json!([]),
                    json!({"nested":[{},{}]}),
                    json!("wrong"),
                ] {
                    let mut candidate = base.clone();
                    candidate[field] = value;
                    parity(&candidate, &p);
                }
            }
            let mut extra = base.clone();
            extra["extra"] = Value::Null;
            parity(&extra, &p);
            for field in ["lower_bound_ms", "upper_bound_ms"] {
                for text in [
                    "",
                    "01",
                    "+10",
                    "-10",
                    "18446744073709551615",
                    "18446744073709551616",
                    "100001",
                ] {
                    let mut candidate = base.clone();
                    candidate[field] = text.into();
                    parity(&candidate, &p);
                }
            }
        }
        for (field, texts) in [
            (
                "seconds",
                vec![
                    "-9223372036854775808",
                    "9223372036854775807",
                    "9223372036854775808",
                    "00",
                    "-0",
                ],
            ),
            (
                "nanoseconds",
                vec![
                    "999999999",
                    "1000000000",
                    "01",
                    "18446744073709551615",
                    "18446744073709551616",
                ],
            ),
        ] {
            for text in texts {
                let mut candidate = clock(true);
                candidate["boottime_offset"][field] = text.into();
                parity(&candidate, &p);
            }
            let mut candidate = clock(true);
            candidate["boottime_offset"]
                .as_object_mut()
                .unwrap()
                .remove(field);
            parity(&candidate, &p);
        }
    }

    #[test]
    fn current_clock_limits_precede_shape_and_raw_ownership_is_late() {
        let p = profile();
        for candidate in [
            clock(false),
            clock(true),
            json!({"unknown":[{},{}]}),
            Value::Null,
        ] {
            let bytes = identity::canonical(&candidate, p.limits).unwrap();
            for limit in [1, bytes.len() - 1, bytes.len(), p.limits.bytes] {
                let mut current = p.clone();
                current.limits.bytes = limit;
                parity(&candidate, &current);
            }
            for limit in [1, 5, 8, 12, p.limits.nodes] {
                let mut current = p.clone();
                current.limits.nodes = limit;
                parity(&candidate, &current);
            }
            for limit in [1, 2, p.limits.depth] {
                let mut current = p.clone();
                current.limits.depth = limit;
                parity(&candidate, &current);
            }
        }
        let mut candidate = clock(true);
        candidate["boottime_offset"]["seconds"] = json!({"forest":vec![json!({"":{}});1000]});
        let bytes = identity::canonical(&candidate, p.limits).unwrap();
        let read = FieldRead::canonical(&bytes, p.limits).unwrap();
        OWNED_PARSES.with(std::cell::Cell::take);
        assert_eq!(ClockObservation::parse_read(read, &p).err(), Some(INVALID));
        assert_eq!(OWNED_PARSES.with(std::cell::Cell::take), 0);
    }
}
