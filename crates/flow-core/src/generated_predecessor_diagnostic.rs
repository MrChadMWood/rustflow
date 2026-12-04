//! Geometry of direct, literal-label predecessor declaration statements.
//!
//! Python supplies the observed call, not the native interpretation of the
//! range. Never evaluate author code to recover geometry, even on replay.
use super::INVALID;
use flow_model::{
    Error, identity, prepared_project,
    profile::OperationalProfile,
    source::{self, CapturedSource},
    value::exact_fields,
};
use serde_json::{Value, json};

const DECLARE: &[u8] = b"_contribute_partition_predecessor";
const UNSUPPORTED: Error = Error("UNSUPPORTED_PREDECESSOR_GEOMETRY");

pub(super) fn validate(
    code: Error,
    diagnostic: &Value,
    capture: &CapturedSource,
    profile: &OperationalProfile,
) -> Result<(Option<Value>, Vec<CapturedSource>), Error> {
    exact_fields(
        diagnostic.as_object().ok_or(INVALID)?,
        &["kind", "label", "declarations"],
    )?;
    if code != Error("INVALID_AUTHORING_DEFINITION") {
        return Err(INVALID);
    }
    let label = diagnostic["label"]
        .as_str()
        .filter(|s| !s.is_empty() && s.len() <= 1024 && !matches!(*s, "." | ".."))
        .filter(|s| {
            s.bytes()
                .all(|b| matches!(b, b' '..=b'~') && !matches!(b, b'/' | b'\\'))
        })
        .ok_or(INVALID)?;
    let declarations = diagnostic["declarations"]
        .as_array()
        .filter(|entries| entries.len() == 2)
        .ok_or(INVALID)?;
    if profile.query_rows < 3 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    identity::canonical_size(diagnostic, profile.limits)?;
    let text = std::str::from_utf8(capture.bytes()).map_err(|_| INVALID)?;
    let (_, project) = flow_model::blueprint::registry(text, profile.limits)?;
    let policy = capture.record()["payload"]["capture_policy_id"]
        .as_str()
        .ok_or(INVALID)?;
    let mut ids = vec![capture.record()["record_id"].clone()];
    let mut entries = Vec::new();
    let mut public = Vec::new();
    let mut previous = None;
    let mut work = profile.limit("parser_work")?;
    let depth = profile.limit("source_depth")?;
    let maximum = profile.limit("source_bytes")?;
    let mut unsupported = false;
    for entry in declarations {
        exact_fields(entry.as_object().ok_or(INVALID)?, &["module", "span"])?;
        let module = entry["module"].as_str().ok_or(INVALID)?;
        let member = project["modules"]
            .as_array()
            .ok_or(INVALID)?
            .iter()
            .find(|candidate| candidate["name"] == module)
            .ok_or(INVALID)?;
        let raw = member["source"].as_str().ok_or(INVALID)?.as_bytes();
        work = work.checked_sub(raw.len()).ok_or(Error("RESOURCE_LIMIT"))?;
        let member_capture =
            CapturedSource::capture(raw, "python", policy, profile.limits, maximum)?;
        let record = member_capture.record();
        let span = &entry["span"];
        exact_fields(
            span.as_object().ok_or(INVALID)?,
            &[
                "source_id",
                "byte_start",
                "byte_end",
                "line",
                "column",
                "expansion_sites",
            ],
        )?;
        if span["source_id"] != record["record_id"] || span["expansion_sites"] != json!([]) {
            return Err(INVALID);
        }
        let number = |key: &str| flow_model::worker::unsigned(span[key].as_str().ok_or(INVALID)?);
        let start = usize::try_from(number("byte_start")?).map_err(|_| INVALID)?;
        let end = usize::try_from(number("byte_end")?).map_err(|_| INVALID)?;
        if start >= end || end > raw.len() || previous.is_some_and(|prior| prior >= (module, start))
        {
            return Err(INVALID);
        }
        previous = Some((module, start));
        match verify_call(raw, start, end, label.as_bytes(), depth) {
            Err(UNSUPPORTED) => unsupported = true,
            result => result?,
        }
        if !ids.contains(&record["record_id"]) {
            ids.push(record["record_id"].clone());
        }
        entries.push(json!({"semantic_pointer":"","span":span}));
        let suffix = if member["package"] == 1 {
            "/__init__.py"
        } else {
            ".py"
        };
        public.push(json!({
            "role": if public.is_empty() { "FIRST_DEFINITION" } else { "CONFLICTING_DEFINITION" },
            "source_id": record["record_id"], "source_path": format!("{}{suffix}", module.replace('.', "/")),
            "source_sha256": record["payload"]["original_digest"], "start_byte":start, "end_byte":end,
            "line":number("line")?, "column":number("column")?, "coverage":"CAPTURED_FIELD_OR_CALL_RANGE",
            "pointer":""
        }));
    }
    let payload = json!({"source_snapshot_ids":ids,"entries":entries});
    let mapping = json!({"schema_version":1,"record_type":"source_map",
        "record_id":identity::content_id("source_map", &payload, profile.limits)?,"payload":payload});
    let modules = prepared_project::map_captures(capture, &mapping, profile.limits, maximum)?;
    source::validate_precise_map_refs(
        &mapping,
        &std::iter::once(capture)
            .chain(modules.iter())
            .collect::<Vec<_>>(),
        profile.limits,
        maximum,
    )?;
    if unsupported {
        return Ok((None, Vec::new()));
    }
    let report = json!({"code":code.0,"source_spans":public,"cause_codes":[],"details":{
        "diagnostic_status":"AVAILABLE","source_location_status":"PRESENT","predecessor_label":label,
        "blueprint_diagnostic":diagnostic,"source_path":"","source_id":capture.record()["record_id"],
        "source_sha256":capture.record()["payload"]["original_digest"]
    }});
    if identity::canonical_size(&report, profile.limits)? > profile.query_bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok((Some(report), modules))
}

fn name_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || !b.is_ascii()
}

// A conservative token walk, not a second Python parser. Recognize only direct
// standalone calls; skip strings/comments, and abandon geometry on forms whose
// token boundaries we cannot establish independently (e.g. f/t strings).
fn token(raw: &[u8], at: &mut usize) -> Result<Option<(usize, usize)>, Error> {
    while let Some(&b) = raw.get(*at) {
        let start = *at;
        *at += 1;
        match b {
            b' ' | b'\t' | 12 => continue,
            b'#' => {
                while raw.get(*at).is_some_and(|b| !matches!(b, b'\n' | b'\r')) {
                    *at += 1;
                }
                continue;
            }
            b'\\' => {
                match raw.get(*at..) {
                    Some([b'\r', b'\n', ..]) => *at += 2,
                    Some([b'\r' | b'\n', ..]) => *at += 1,
                    _ => return Err(UNSUPPORTED),
                }
                continue;
            }
            b'\'' | b'"' => {
                let triple = raw.get(*at..).is_some_and(|tail| tail.starts_with(&[b, b]));
                if triple {
                    *at += 2;
                }
                loop {
                    let &next = raw.get(*at).ok_or(UNSUPPORTED)?;
                    *at += 1;
                    if next == b'\\' {
                        *at += if raw.get(*at..).is_some_and(|tail| tail.starts_with(b"\r\n")) {
                            2
                        } else {
                            1
                        };
                    } else if next == b
                        && (!triple || raw.get(*at..).is_some_and(|tail| tail.starts_with(&[b, b])))
                    {
                        if triple {
                            *at += 2;
                        }
                        break;
                    } else if !triple && matches!(next, b'\n' | b'\r') {
                        return Err(UNSUPPORTED);
                    }
                }
            }
            b if name_byte(b) => {
                while raw.get(*at).is_some_and(|&b| name_byte(b)) {
                    *at += 1;
                }
                if matches!(raw.get(*at), Some(b'\'' | b'"'))
                    && [b"f".as_slice(), b"fr", b"rf", b"t", b"tr", b"rt"]
                        .iter()
                        .any(|p| raw[start..*at].eq_ignore_ascii_case(p))
                {
                    return Err(UNSUPPORTED);
                }
            }
            _ => {}
        }
        return Ok(Some((start, *at)));
    }
    Ok(None)
}

fn verify_call(
    raw: &[u8],
    start: usize,
    end: usize,
    label: &[u8],
    depth: usize,
) -> Result<(), Error> {
    // PEP 263 cookies can make CPython instruction columns refer to decoded
    // text other than these retained UTF-8 bytes. Do not infer a conversion.
    if raw.starts_with(b"\xef\xbb\xbf") {
        return Err(UNSUPPORTED);
    }
    let mut header = raw;
    for _ in 0..2 {
        let line_end = header
            .iter()
            .position(|b| matches!(b, b'\r' | b'\n'))
            .unwrap_or(header.len());
        let (line, tail) = header.split_at(line_end);
        if line
            .splitn(2, |&b| b == b'#')
            .nth(1)
            .is_some_and(|comment| comment.windows(6).any(|word| word == b"coding"))
        {
            return Err(UNSUPPORTED);
        }
        header = match tail {
            [b'\r', b'\n', rest @ ..] | [b'\r' | b'\n', rest @ ..] => rest,
            _ => break,
        };
    }
    let mut at = 0;
    let mut stack = Vec::new();
    let mut boundary = true;
    #[derive(Clone, Copy)]
    enum Phase {
        Before,
        Open,
        Label,
        Separator,
        GroupStart,
        Group,
        TrailingComma,
    }
    use Phase::*;
    let mut phase = Before;
    while let Some((a, b)) = token(raw, &mut at)? {
        let item = &raw[a..b];
        let newline = matches!(item, b"\n" | b"\r");
        if a < start {
            if b > start {
                return Err(INVALID);
            }
            delimiters(item, &mut stack, depth)?;
            boundary = stack.is_empty() && (newline || item == b";");
        } else if a == start {
            if item != DECLARE {
                return Err(INVALID);
            }
            if !boundary {
                return Err(UNSUPPORTED);
            }
            phase = Open;
        } else {
            phase = match phase {
                Open if item == b"(" => Label,
                Label | Separator | GroupStart | TrailingComma if newline => continue,
                Label
                    if item.len() == label.len() + 2
                        && matches!(item[0], b'\'' | b'"')
                        && item[0] == item[item.len() - 1]
                        && !label.contains(&item[0])
                        && &item[1..item.len() - 1] == label =>
                {
                    Separator
                }
                Separator if item == b"," => GroupStart,
                GroupStart if !matches!(item, b")" | b"]" | b"}" | b"," | b"*" | b"=") => Group,
                Group if stack.is_empty() && item == b"," => TrailingComma,
                Group | TrailingComma if stack.is_empty() && item == b")" => {
                    if b != end {
                        return Err(INVALID);
                    }
                    let next = token(raw, &mut at)?.map(|(a, b)| &raw[a..b]);
                    return if matches!(next, None | Some(b"\n" | b"\r" | b";")) {
                        Ok(())
                    } else {
                        Err(INVALID)
                    };
                }
                Group if !stack.is_empty() || item != b"=" => Group,
                _ => return Err(INVALID),
            };
            if matches!(phase, Group) {
                delimiters(item, &mut stack, depth)?;
            }
        }
    }
    Err(INVALID)
}

fn delimiters(token: &[u8], stack: &mut Vec<u8>, depth: usize) -> Result<(), Error> {
    match token {
        b"(" | b"[" | b"{" => {
            if stack.len() >= depth {
                return Err(Error("RESOURCE_LIMIT"));
            }
            stack.push(token[0]);
        }
        b")" | b"]" | b"}" => {
            let open = match token[0] {
                b')' => b'(',
                b']' => b'[',
                _ => b'{',
            };
            if stack.pop() != Some(open) {
                return Err(INVALID);
            }
        }
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn geometry_is_not_an_arbitrary_byte_slice() {
        let expression = "_contribute_partition_predecessor('balance', Group(x=(1, 2)),)";
        let program = format!("    é = 'text'; {expression}\r\n");
        let start = program.find(expression).unwrap();
        let end = start + expression.len();
        assert!(verify_call(program.as_bytes(), start, end, b"balance", 64).is_ok());
        for (start, end, label) in [
            (start - 1, end, b"balance".as_slice()),
            (start, end - 1, b"balance"),
            (start, end + 1, b"balance"),
            (start, end, b"wrong"),
        ] {
            assert!(verify_call(program.as_bytes(), start, end, label, 64).is_err());
        }
        for program in [
            format!("    # {expression}\n"),
            format!("    text = \"\"\"\n{expression}\n\"\"\"\n"),
            format!("    text = f\"\"\"\n{expression}\n\"\"\"\n"),
            format!("    {expression}()\n"),
            format!("    preceding.{expression}\n"),
            format!("    {expression}; run_other()\n"),
        ] {
            let start = program.find(expression).unwrap();
            assert_eq!(
                verify_call(
                    program.as_bytes(),
                    start,
                    start + expression.len(),
                    b"balance",
                    64
                )
                .is_ok(),
                program.ends_with("; run_other()\n"),
                "{program:?}",
            );
        }
    }

    fn fixture() -> (OperationalProfile, CapturedSource, Value) {
        let profile = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let policy = format!("policy:sha256:{}", "1".repeat(64));
        let mut members = Vec::new();
        let mut declarations = Vec::new();
        for (module, group) in [("left", "left_group"), ("right", "right_group")] {
            let prefix = "é = 'é'; ";
            let declaration =
                format!("_contribute_partition_predecessor(\r\n    'balance', {group}\r\n)");
            let text = format!("{prefix}{declaration}\r\n");
            let member =
                CapturedSource::capture(text.as_bytes(), "python", &policy, profile.limits, 4096)
                    .unwrap();
            let record = member.record();
            declarations.push(json!({"module":module,"span":{
                "source_id":record["record_id"],"byte_start":prefix.len().to_string(),
                "byte_end":(prefix.len() + declaration.len()).to_string(),
                "line":"1","column":(prefix.chars().count() + 1).to_string(),"expansion_sites":[]
            }}));
            members.push(json!({"name":module, "package":0, "source":text, "digest":identity::blob_digest(text.as_bytes())}));
        }
        let root = format!(
            "{}{}\npass\n",
            prepared_project::PREFIX,
            json!({
                "schema_version":1,"python":{"implementation":"cpython","version":[3,13,15],"abi":"cpython-313-x86_64-linux-gnu"},
                "modules":members,"resources":[{"path":flow_model::blueprint::REGISTRY_RESOURCE,"hex":"5b5d","digest":identity::blob_digest(b"[]")}],
                "distributions":[],"archive_hex":"00","archive_digest":identity::blob_digest(&[0]),
            })
        );
        let capture =
            CapturedSource::capture(root.as_bytes(), "python", &policy, profile.limits, 4096)
                .unwrap();
        (
            profile,
            capture,
            json!({"kind":"GENERATED_PREDECESSOR_CONFLICT_V1","label":"balance","declarations":declarations}),
        )
    }

    #[test]
    fn prepared_conflict_requires_both_precise_bound_originals() {
        let (profile, capture, diagnostic) = fixture();
        let validate = |diagnostic: &Value| {
            crate::authoring_diagnostic::validate_prepared(
                Error("INVALID_AUTHORING_DEFINITION"),
                diagnostic,
                &json!(false),
                &capture,
                &profile,
            )
        };
        let (report, captures) = validate(&diagnostic).unwrap();
        assert_eq!(captures.len(), 2);
        let report = report.unwrap();
        assert_eq!(report["source_spans"][0]["source_path"], "left.py");
        assert_eq!(report["source_spans"][1]["source_path"], "right.py");
        for (pointer, replacement) in [
            ("/declarations/1", Value::Null),
            ("/declarations/1/module", json!("left")),
            ("/declarations/0/module", json!("foreign")),
            (
                "/declarations/1/span/source_id",
                diagnostic["declarations"][0]["span"]["source_id"].clone(),
            ),
            (
                "/declarations/1/span/source_id",
                capture.record()["record_id"].clone(),
            ),
            ("/declarations/1/span/line", json!("2")),
            ("/declarations/1/span/column", json!("12")), // UTF-8 byte column, not scalar
            ("/declarations/1/span/byte_start", json!("0")),
            ("/declarations/1/span/byte_end", json!("999999")),
            ("/declarations/1/span/expansion_sites", json!([null])),
            ("/declarations/1/span", Value::Null),
            ("/declarations", json!([diagnostic["declarations"][0]])),
            (
                "/declarations",
                json!([diagnostic["declarations"][1], diagnostic["declarations"][0]]),
            ),
            (
                "/declarations",
                json!([diagnostic["declarations"][0], diagnostic["declarations"][0]]),
            ),
            ("/label", json!("different")),
        ] {
            let mut forged = diagnostic.clone();
            *forged.pointer_mut(pointer).unwrap() = replacement;
            assert!(validate(&forged).is_err(), "{pointer}: {forged}");
        }
        let (report, captures) = validate(&Value::Null).unwrap();
        assert!(report.is_none() && captures.is_empty());
    }
}
