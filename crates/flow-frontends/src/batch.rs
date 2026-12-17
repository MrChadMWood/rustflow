//! One finite passive invocation: independent YAML documents, shared admission.
use crate::{Admission, Failure, Mode, document, render};

fn error(code: &'static str, phase: &'static str, index: Option<usize>, cap: usize) -> Failure {
    let mut out = document::Writer::new(cap);
    let diagnostic = (|| {
        out.push("{\"execution_authorized\":false,\"apply_authorized\":false,\"batch_index\":")?;
        out.push(&index.map_or_else(|| "null".into(), |n| n.to_string()))?;
        out.push(",\"error\":{\"code\":")?;
        out.quote(code)?;
        out.push(",\"pointer\":null,\"source\":null,\"first_source\":null,\"admission_phase\":")?;
        out.quote(phase)?;
        out.push("}}")?;
        Ok::<_, document::Error>(out.text)
    })()
    .ok();
    Failure { code, diagnostic }
}
fn indexed(mut failure: Failure, index: usize, cap: usize) -> Failure {
    failure.diagnostic = failure.diagnostic.and_then(|text| {
        let tail = text.strip_prefix('{')?;
        let mut out = document::Writer::new(cap);
        out.push(&format!("{{\"batch_index\":{index},")).ok()?;
        out.push(tail).ok()?;
        Some(out.text)
    });
    failure
}
fn word(bytes: &[u8], cursor: &mut usize) -> Option<usize> {
    let end = cursor.checked_add(4)?;
    let raw = bytes.get(*cursor..end)?;
    *cursor = end;
    Some(u32::from_be_bytes(raw.try_into().ok()?) as usize)
}
/// Select exact caller-captured bytes for diagnostic binding; never parses YAML.
pub fn item_at(bytes: &[u8], index: usize) -> Option<&[u8]> {
    let mut cursor = 0;
    let count = word(bytes, &mut cursor)?;
    if index >= count {
        return None;
    }
    for item in 0..count {
        let length = word(bytes, &mut cursor)?;
        let end = cursor.checked_add(length)?;
        let source = bytes.get(cursor..end)?;
        if item == index {
            return Some(source);
        }
        cursor = end;
    }
    None
}

/// u32be count followed by u32be length/body pairs. Private same-image transport,
/// not a durable file format, workflow batching or permission to execute code.
pub fn validate(
    bytes: &[u8],
    mode: Mode,
    admission: Admission,
    max_items: usize,
) -> Result<String, Failure> {
    let cap = admission.response_bytes;
    let fail = |code, phase, index| error(code, phase, index, cap);
    if admission.parser.depth > 64 {
        return Err(fail("UNSUPPORTED_DEPTH", "SETUP", None));
    }
    if bytes.len() > admission.parser.bytes {
        return Err(fail(
            "RESOURCE_LIMIT",
            "AGGREGATE_SOURCE_BEFORE_PARSE",
            None,
        ));
    }
    if [
        max_items,
        admission.schema_work,
        admission.nodes,
        admission.retained_bytes,
        cap,
        admission.integer_digits,
        admission.parser.bytes,
        admission.parser.depth,
        admission.parser.events,
        admission.parser.key_bytes,
        admission.parser.scalar_bytes,
        admission.parser.work,
    ]
    .contains(&0)
    {
        return Err(fail("INVALID_LIMITS", "SETUP", None));
    }
    let mut cursor = 0;
    let count =
        word(bytes, &mut cursor).ok_or_else(|| fail("BATCH_TRUNCATED_INPUT", "COUNT", None))?;
    if count == 0 {
        return Err(fail("BATCH_INVALID_COUNT", "COUNT", None));
    }
    if count > max_items {
        return Err(fail("RESOURCE_LIMIT", "ITEM_COUNT_BEFORE_PARSE", None));
    }
    let mut work = admission
        .parser
        .work
        .checked_sub(4)
        .ok_or_else(|| fail("RESOURCE_LIMIT", "COUNT_WORK", None))?;
    let mut schema_work = admission.schema_work;
    let mut events = admission.parser.events;
    let mut nodes = admission.nodes;
    let mut retained = admission.retained_bytes;
    let mut scalar_bytes = admission.parser.scalar_bytes;
    let mut out = document::Writer::new(cap);
    let prefix = "{\"profile\":\"NATIVE_MULTI_INPUT_VALIDATION_CANDIDATE_1\",\"execution_authorized\":false,\"apply_authorized\":false,\"normalized_definition\":\"NOT_CREATED\",\"results\":[";
    work = work
        .checked_sub(prefix.len())
        .ok_or_else(|| fail("RESOURCE_LIMIT", "RESPONSE_PREFIX", None))?;
    out.push(prefix)
        .map_err(|e| fail(e.code, "RESPONSE_PREFIX", None))?;
    for index in 0..count {
        work = work
            .checked_sub(4)
            .ok_or_else(|| fail("RESOURCE_LIMIT", "HEADER_WORK_BEFORE_ITEM", Some(index)))?;
        let length = word(bytes, &mut cursor)
            .ok_or_else(|| fail("BATCH_TRUNCATED_INPUT", "ITEM_HEADER", Some(index)))?;
        if length == 0 {
            return Err(fail("BATCH_EMPTY_FRAME", "LENGTH_BEFORE_ITEM", Some(index)));
        }
        if length > admission.parser.bytes {
            return Err(fail(
                "RESOURCE_LIMIT",
                "ITEM_LENGTH_BEFORE_PARSE",
                Some(index),
            ));
        }
        let end = cursor
            .checked_add(length)
            .filter(|end| *end <= bytes.len())
            .ok_or_else(|| fail("BATCH_TRUNCATED_INPUT", "LENGTH_BEFORE_ITEM", Some(index)))?;
        if [
            work,
            schema_work,
            events,
            nodes,
            retained,
            scalar_bytes,
            out.remaining(),
        ]
        .contains(&0)
        {
            return Err(fail(
                "RESOURCE_LIMIT",
                "SHARED_BUDGET_BEFORE_ITEM",
                Some(index),
            ));
        }
        let source = std::str::from_utf8(&bytes[cursor..end])
            .map_err(|_| fail("INVALID_UTF8", "ITEM_DECODE", Some(index)))?;
        cursor = end;
        work = work
            .checked_sub(length)
            .ok_or_else(|| fail("RESOURCE_LIMIT", "DIGEST_WORK_BEFORE_ITEM", Some(index)))?;
        let heading = format!(
            "{}{{\"input_index\":{index},\"source_sha256\":\"{}\",\"report\":",
            if index == 0 { "" } else { "," },
            flow_model::identity::blob_digest(source.as_bytes())
        );
        work = work
            .checked_sub(heading.len() + 1)
            .ok_or_else(|| fail("RESOURCE_LIMIT", "ITEM_RESPONSE_METADATA", Some(index)))?;
        out.push(&heading)
            .map_err(|e| fail(e.code, "ITEM_RESPONSE_METADATA", Some(index)))?;
        if out.remaining() <= 1 {
            return Err(fail("RESOURCE_LIMIT", "RESPONSE_BEFORE_ITEM", Some(index)));
        }
        let selected = Admission {
            parser: crate::Limits {
                work,
                events,
                scalar_bytes,
                ..admission.parser
            },
            retained_bytes: retained,
            nodes,
            response_bytes: out.remaining() - 1,
            schema_work,
            ..admission
        };
        let (mut root, mut budget, usage) = document::construct_admitted(
            source,
            selected.parser,
            selected.integer_digits,
            retained,
            nodes,
        )
        .map_err(|e| {
            indexed(
                Failure {
                    code: e.code,
                    diagnostic: document::error_report(&e, cap).ok(),
                },
                index,
                cap,
            )
        })?;
        let parser_remaining = budget.remaining;
        let schema_start = parser_remaining.min(schema_work);
        budget.remaining = schema_start;
        let report = render(&mut root, mode, &mut budget, selected, parser_remaining)
            .map_err(|e| indexed(e, index, cap))?;
        let semantic = schema_start
            .checked_sub(budget.remaining)
            .ok_or_else(|| fail("RESOURCE_LIMIT", "SEMANTIC_ACCOUNTING", Some(index)))?;
        schema_work = schema_work
            .checked_sub(semantic)
            .ok_or_else(|| fail("RESOURCE_LIMIT", "SCHEMA_WORK", Some(index)))?;
        work = parser_remaining
            .checked_sub(semantic)
            .and_then(|n| n.checked_sub(report.len()))
            .ok_or_else(|| fail("RESOURCE_LIMIT", "REPORT_WORK", Some(index)))?;
        events = events
            .checked_sub(usage.events)
            .ok_or_else(|| fail("RESOURCE_LIMIT", "EVENTS", Some(index)))?;
        nodes = nodes
            .checked_sub(usage.planned_nodes)
            .ok_or_else(|| fail("RESOURCE_LIMIT", "NODES", Some(index)))?;
        scalar_bytes = scalar_bytes
            .checked_sub(usage.decoded_scalar_bytes)
            .ok_or_else(|| fail("RESOURCE_LIMIT", "SCALAR_BYTES", Some(index)))?;
        retained = budget.bytes;
        out.push(&report)
            .and_then(|()| out.push("}"))
            .map_err(|e| fail(e.code, "AGGREGATE_RESPONSE", Some(index)))?;
    }
    if cursor != bytes.len() {
        return Err(fail("BATCH_TRAILING_BYTES", "TERMINAL_LENGTH", None));
    }
    let suffix = format!(
        "],\"admission\":{{\"inputs\":{count},\"encoded_source_bytes\":{},\"events_used\":{},\"nodes_used\":{},\"decoded_scalar_bytes_used\":{},\"parser_work_before_footer\":{},\"schema_work_remaining\":{},\"retained_bytes_remaining\":{retained}}}}}",
        bytes.len(),
        admission.parser.events - events,
        admission.nodes - nodes,
        admission.parser.scalar_bytes - scalar_bytes,
        work,
        schema_work
    );
    if suffix.len() > work {
        return Err(fail("RESOURCE_LIMIT", "FINAL_RESPONSE_WORK", None));
    }
    out.push(&suffix)
        .map_err(|e| fail(e.code, "FINAL_RESPONSE", None))?;
    Ok(out.text)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn admission() -> Admission {
        Admission {
            parser: crate::Limits {
                bytes: 4096,
                depth: 64,
                events: 1024,
                key_bytes: 1024,
                scalar_bytes: 1048576,
                work: 100000,
            },
            integer_digits: 4096,
            retained_bytes: 1048576,
            nodes: 1024,
            response_bytes: 16000,
            schema_work: 1024,
        }
    }
    fn encode(items: &[&[u8]]) -> Vec<u8> {
        let mut bytes = (items.len() as u32).to_be_bytes().to_vec();
        for item in items {
            bytes.extend_from_slice(&(item.len() as u32).to_be_bytes());
            bytes.extend_from_slice(item);
        }
        bytes
    }
    #[test]
    fn hostile_count_is_rejected_before_any_item_exists() {
        assert_eq!(
            validate(
                &u32::MAX.to_be_bytes(),
                Mode::PortableSchema,
                admission(),
                128
            )
            .unwrap_err()
            .code,
            "RESOURCE_LIMIT"
        );
    }
    #[test]
    fn huge_inner_length_does_not_parse_or_allocate_announced_source() {
        let mut bytes = 1u32.to_be_bytes().to_vec();
        bytes.extend_from_slice(&u32::MAX.to_be_bytes());
        assert_eq!(
            validate(&bytes, Mode::PortableSchema, admission(), 128)
                .unwrap_err()
                .code,
            "RESOURCE_LIMIT"
        );
    }
    #[test]
    fn truncated_admitted_body_is_not_an_empty_or_successful_document() {
        let mut bytes = 1u32.to_be_bytes().to_vec();
        bytes.extend_from_slice(&4u32.to_be_bytes());
        assert_eq!(
            validate(&bytes, Mode::PortableSchema, admission(), 128)
                .unwrap_err()
                .code,
            "BATCH_TRUNCATED_INPUT"
        );
    }
    #[test]
    fn trailing_bytes_never_release_the_completed_private_results() {
        let mut bytes = encode(&[b"{schema: true, instance: 1}"]);
        bytes.push(0);
        let error = validate(&bytes, Mode::PortableSchema, admission(), 128).unwrap_err();
        assert_eq!(error.code, "BATCH_TRAILING_BYTES");
        assert!(!error.diagnostic.unwrap().contains("\"results\""));
    }
    #[test]
    fn late_invalid_encoding_retains_index_but_no_earlier_success() {
        let bytes = encode(&[b"{schema: true, instance: 1}", b"\xff"]);
        let error = validate(&bytes, Mode::PortableSchema, admission(), 128).unwrap_err();
        assert_eq!(error.code, "INVALID_UTF8");
        let diagnostic = error.diagnostic.unwrap();
        assert!(diagnostic.contains("\"batch_index\":1"));
        assert!(!diagnostic.contains("\"results\""));
    }
}
