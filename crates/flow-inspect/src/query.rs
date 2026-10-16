//! Bounded logical-fixture read model. Store-backed as-of reads remain LF-T026.
use crate::header::read_bounded;
use flow_model::profile::OperationalProfile;
use flow_model::{Error, command, identity, json, value::exact_fields};
use serde_json::{Value, json as object};
use std::io::Read;

pub fn counter(value: &str) -> Result<u64, Error> {
    if value.is_empty()
        || (value.len() > 1 && value.starts_with('0'))
        || !value.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(Error("INVALID_COUNTER"));
    }
    value.parse().map_err(|_| Error("INVALID_COUNTER"))
}

pub fn history(
    mut reader: impl Read,
    profile: &OperationalProfile,
    after: u64,
    cut: Option<&str>,
    limit: usize,
) -> Result<(Value, Value), Error> {
    if limit == 0 || limit > profile.query_rows {
        return Err(Error("RESOURCE_LIMIT"));
    }
    if after != 0 && cut.is_none() {
        return Err(Error("CURSOR_CUT_REQUIRED"));
    }
    let mut header = [0; 5];
    reader
        .read_exact(&mut header)
        .map_err(|_| Error("INVALID_HEADER"))?;
    if &header != b"lf/1\n" {
        return Err(Error("UNSUPPORTED_FORMAT"));
    }
    let raw = read_bounded(reader, profile.limits.bytes)?;
    let source_cut = identity::blob_digest(&raw);
    if cut.is_some_and(|cut| cut != source_cut) {
        return Err(Error("STALE_CURSOR"));
    }
    let view = json::parse(&raw, profile.limits)?;
    let map = view.as_object().ok_or(Error("INVALID_HISTORY"))?;
    exact_fields(map, &["schema_version", "run_id", "outcomes", "events"])?;
    if map["schema_version"] != 1 {
        return Err(Error("UNSUPPORTED_FORMAT"));
    }
    let run = map["run_id"].as_str().ok_or(Error("INVALID_HISTORY"))?;
    if run.strip_prefix("run:r128:").is_none_or(|id| {
        id.len() != 32
            || !id
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    }) {
        return Err(Error("INVALID_HISTORY"));
    }
    command::validate_outcomes(&map["outcomes"])?;
    let events = map["events"].as_array().ok_or(Error("INVALID_HISTORY"))?;
    let mut previous = 0;
    let mut page = Vec::new();
    let mut has_more = false;
    let mut last = after;
    for event in events {
        let fields = event.as_object().ok_or(Error("INVALID_HISTORY"))?;
        exact_fields(fields, &["sequence", "kind", "entity_id", "message"])?;
        for field in ["kind", "entity_id", "message"] {
            if !fields[field].is_string() {
                return Err(Error("INVALID_HISTORY"));
            }
        }
        let sequence = counter(
            fields["sequence"]
                .as_str()
                .ok_or(Error("INVALID_HISTORY"))?,
        )?;
        if sequence <= previous {
            return Err(Error("INVALID_HISTORY_ORDER"));
        }
        previous = sequence;
        if sequence > after {
            if page.len() < limit {
                page.push(event.clone());
                last = sequence;
            } else {
                has_more = true;
            }
        }
    }
    let cursor = has_more
        .then(|| object!({"cut":source_cut, "after":last.to_string(), "query":"history/1"}));
    let data = object!({"run_id":run, "cut":source_cut, "events":page, "has_more":has_more, "next_cursor":cursor});
    identity::canonical(
        &data,
        flow_model::Limits {
            bytes: profile.query_bytes,
            ..profile.limits
        },
    )?;
    Ok((data, map["outcomes"].clone()))
}
