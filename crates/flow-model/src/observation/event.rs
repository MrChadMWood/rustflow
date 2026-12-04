//! Bounded syntax visitor: opaque numeric tokens are never converted to f64.
use super::*;
use std::collections::BTreeMap;

mod standard;
pub use standard::{STANDARD_SCHEMA, parse_standard};

enum Node {
    Object(BTreeMap<String, Node>, std::ops::Range<usize>),
    Array(Vec<Node>),
    Text(String),
    Bool(bool),
    Atom,
}
impl Node {
    fn object(&self) -> Result<&BTreeMap<String, Node>, Error> {
        if let Self::Object(v, _) = self {
            Ok(v)
        } else {
            Err(Error("INVALID_OBSERVATION_EVENT"))
        }
    }
    fn text(&self) -> Result<&str, Error> {
        if let Self::Text(v) = self
            && !v.is_empty()
        {
            return Ok(v);
        }
        Err(Error("INVALID_OBSERVATION_EVENT"))
    }
}
struct Parser<'a> {
    bytes: &'a [u8],
    at: usize,
    nodes: usize,
    limits: Limits,
}
impl Parser<'_> {
    fn whitespace(&mut self) {
        while self
            .bytes
            .get(self.at)
            .is_some_and(|b| matches!(b, b' ' | b'\r' | b'\n' | b'\t'))
        {
            self.at += 1;
        }
    }
    fn take(&mut self, b: u8) -> Result<(), Error> {
        self.whitespace();
        if self.bytes.get(self.at) != Some(&b) {
            return Err(Error("INVALID_OBSERVATION_EVENT"));
        }
        self.at += 1;
        Ok(())
    }
    fn string(&mut self) -> Result<String, Error> {
        self.whitespace();
        let start = self.at;
        self.take(b'"')?;
        loop {
            match self.bytes.get(self.at) {
                Some(b'"') => {
                    self.at += 1;
                    break;
                }
                Some(b'\\') => {
                    self.at += 2;
                }
                Some(_) => self.at += 1,
                None => return Err(Error("INVALID_OBSERVATION_EVENT")),
            }
        }
        serde_json::from_slice(&self.bytes[start..self.at])
            .map_err(|_| Error("INVALID_OBSERVATION_EVENT"))
    }
    fn node(&mut self, depth: usize) -> Result<Node, Error> {
        self.whitespace();
        self.nodes += 1;
        if depth > self.limits.depth || self.nodes > self.limits.nodes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        Ok(match self.bytes.get(self.at) {
            Some(b'{') => {
                let start = self.at;
                self.at += 1;
                self.whitespace();
                let mut fields = BTreeMap::new();
                if self.bytes.get(self.at) != Some(&b'}') {
                    loop {
                        let key = self.string()?;
                        self.take(b':')?;
                        if fields.contains_key(&key) {
                            return Err(Error("DUPLICATE_JSON_KEY"));
                        }
                        let child = self.node(depth + 1)?;
                        fields.insert(key, child);
                        self.whitespace();
                        if self.bytes.get(self.at) != Some(&b',') {
                            break;
                        }
                        self.at += 1;
                    }
                }
                self.take(b'}')?;
                Node::Object(fields, start..self.at)
            }
            Some(b'[') => {
                self.at += 1;
                self.whitespace();
                let mut items = Vec::new();
                if self.bytes.get(self.at) != Some(&b']') {
                    loop {
                        items.push(self.node(depth + 1)?);
                        self.whitespace();
                        if self.bytes.get(self.at) != Some(&b',') {
                            break;
                        }
                        self.at += 1;
                    }
                }
                self.take(b']')?;
                Node::Array(items)
            }
            Some(b'"') => Node::Text(self.string()?),
            Some(b't' | b'f' | b'n') => {
                let literal: &[u8] = match self.bytes[self.at] {
                    b't' => b"true",
                    b'f' => b"false",
                    _ => b"null",
                };
                if !self.bytes[self.at..].starts_with(literal) {
                    return Err(Error("INVALID_OBSERVATION_EVENT"));
                }
                self.at += literal.len();
                match literal {
                    b"true" => Node::Bool(true),
                    b"false" => Node::Bool(false),
                    _ => Node::Atom,
                }
            }
            Some(b'-' | b'0'..=b'9') => {
                let start = self.at;
                if self.bytes[self.at] == b'-' {
                    self.at += 1;
                }
                match self.bytes.get(self.at) {
                    Some(b'0') => self.at += 1,
                    Some(b'1'..=b'9') => {
                        self.at += 1;
                        while self.bytes.get(self.at).is_some_and(u8::is_ascii_digit) {
                            self.at += 1;
                        }
                    }
                    _ => return Err(Error("INVALID_OBSERVATION_EVENT")),
                }
                if self.bytes.get(self.at) == Some(&b'.') {
                    self.at += 1;
                    self.digits()?;
                }
                if self
                    .bytes
                    .get(self.at)
                    .is_some_and(|b| matches!(b, b'e' | b'E'))
                {
                    self.at += 1;
                    if self
                        .bytes
                        .get(self.at)
                        .is_some_and(|b| matches!(b, b'+' | b'-'))
                    {
                        self.at += 1;
                    }
                    self.digits()?;
                }
                if self.at - start > self.limits.integer_digits {
                    return Err(Error("RESOURCE_LIMIT"));
                }
                Node::Atom
            }
            _ => return Err(Error("INVALID_OBSERVATION_EVENT")),
        })
    }
    fn digits(&mut self) -> Result<(), Error> {
        let start = self.at;
        while self.bytes.get(self.at).is_some_and(u8::is_ascii_digit) {
            self.at += 1;
        }
        if self.at == start {
            Err(Error("INVALID_OBSERVATION_EVENT"))
        } else {
            Ok(())
        }
    }
}
fn field<'a>(m: &'a BTreeMap<String, Node>, key: &str) -> Result<&'a Node, Error> {
    m.get(key).ok_or(Error("INVALID_OBSERVATION_EVENT"))
}
fn shape(m: &BTreeMap<String, Node>, required: &[&str], optional: &[&str]) -> Result<(), Error> {
    if required.iter().any(|k| !m.contains_key(*k))
        || m.keys()
            .any(|k| !required.contains(&k.as_str()) && !optional.contains(&k.as_str()))
    {
        return Err(Error("INVALID_OBSERVATION_EVENT"));
    }
    Ok(())
}

/// Pinned interpretation for the explicit indexed successor only. Unknown
/// optional facets remain exact UTF-8 slices, including RFC JSON number tokens.
/// Callers retain raw captures; this summary is derived data, not native IDs.
pub struct ValidatedEvent<'a> {
    bytes: &'a [u8],
    root: Node,
    family: Option<standard::Family>,
}
impl ValidatedEvent<'_> {
    pub fn bytes(&self) -> &[u8] {
        self.bytes
    }
    pub fn indexed_summary(&self, budget: &mut Budget) -> Result<Value, Error> {
        let bytes = self.bytes;
        // One bounded traversal/copy, not a second syntax tree or schema parse.
        // Admit the summary and facet/context copies before constructing them.
        budget.bytes(bytes.len(), 4)?;
        budget.memory(
            bytes
                .len()
                .checked_mul(128)
                .and_then(|n| n.checked_add(4096))
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        if let Some(family) = self.family {
            return standard::summary(bytes, self.root.object()?, family, budget);
        }
        let m = self.root.object()?;
        let job = field(m, "job")?.object()?;
        let run = field(m, "run")?.object()?;
        let mut result = Vec::new();
        let mut collect = |node: &Node, context: Value, group: &str| -> Result<(), Error> {
            for (name, facet) in node.object()? {
                let Node::Object(map, span) = facet else {
                    return Err(Error("INVALID_OBSERVATION_EVENT"));
                };
                let known = name == "rfStringFields"
                    && field(map, "_schemaURL")?.text()? == indexed::FACET_SCHEMA;
                if known {
                    shape(map, &["_producer", "_schemaURL", "fields"], &[])?;
                    for value in field(map, "fields")?.object()?.values() {
                        value.text()?;
                    }
                }
                result.push(object!({"context":context,"group":group,"name":name,"schema_url":field(map,"_schemaURL")?.text()?,
                "support":if known {"QUALIFIED"} else {"UNKNOWN"},
                "raw":std::str::from_utf8(&bytes[span.clone()]).map_err(|_| Error("INVALID_OBSERVATION_EVENT"))?}));
            }
            Ok(())
        };
        let job_context = object!([
            field(job, "namespace")?.text()?,
            field(job, "name")?.text()?
        ]);
        if let Some(f) = job.get("facets") {
            collect(f, object!(["job", job_context]), "facets")?;
        }
        if let Some(f) = run.get("facets") {
            collect(
                f,
                object!(["run", job_context, field(run, "runId")?.text()?]),
                "facets",
            )?;
        }
        for direction in ["inputs", "outputs"] {
            if let Some(Node::Array(items)) = m.get(direction) {
                for item in items {
                    let d = item.object()?;
                    let context = object!([
                        "dataset",
                        field(d, "namespace")?.text()?,
                        field(d, "name")?.text()?
                    ]);
                    for group in ["facets", "inputFacets", "outputFacets"] {
                        if let Some(f) = d.get(group) {
                            collect(f, context.clone(), group)?;
                        }
                    }
                }
            }
        }
        Ok(
            object!({"job":job_context,"run":field(run,"runId")?.text()?,
        "event_type":field(m,"eventType")?.text()?,"event_time":field(m,"eventTime")?.text()?,"facets":result}),
        )
    }
}
fn facets(value: &Node) -> Result<(), Error> {
    for facet in value.object()?.values() {
        let f = facet.object()?;
        field(f, "_producer")?.text()?;
        field(f, "_schemaURL")?.text()?;
    }
    Ok(())
}
fn named(node: &Node, dataset: bool) -> Result<(), Error> {
    let map = node.object()?;
    shape(
        map,
        &["namespace", "name"],
        if dataset {
            &["facets", "inputFacets", "outputFacets"]
        } else {
            &["facets"]
        },
    )?;
    field(map, "namespace")?.text()?;
    field(map, "name")?.text()?;
    for key in ["facets", "inputFacets", "outputFacets"] {
        if let Some(v) = map.get(key) {
            facets(v)?;
        }
    }
    Ok(())
}
fn timestamp(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() < 20
        || !s.is_ascii()
        || b[4] != b'-'
        || b[7] != b'-'
        || !matches!(b[10], b'T' | b't')
        || b[13] != b':'
        || b[16] != b':'
    {
        return false;
    }
    let number = |a: usize, z: usize| -> Option<u32> {
        let t = &s[a..z];
        if !t.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        t.parse().ok()
    };
    let Some(y) = number(0, 4) else {
        return false;
    };
    let Some(m) = number(5, 7) else {
        return false;
    };
    let Some(d) = number(8, 10) else {
        return false;
    };
    let leap = y % 4 == 0 && (y % 100 != 0 || y % 400 == 0);
    let max = match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if leap {
                29
            } else {
                28
            }
        }
        _ => return false,
    };
    if d == 0
        || d > max
        || number(11, 13).is_none_or(|n| n > 23)
        || number(14, 16).is_none_or(|n| n > 59)
        || number(17, 19).is_none_or(|n| n > 59)
    {
        return false;
    }
    let mut at = 19;
    if b.get(at) == Some(&b'.') {
        at += 1;
        let start = at;
        while b.get(at).is_some_and(u8::is_ascii_digit) {
            at += 1;
        }
        if at == start {
            return false;
        }
    }
    if matches!(b.get(at), Some(b'Z' | b'z')) {
        return at + 1 == b.len();
    }
    if b.len() != at + 6 || !matches!(b[at], b'+' | b'-') || b[at + 3] != b':' {
        return false;
    }
    number(at + 1, at + 3).is_some_and(|n| n <= 23)
        && number(at + 4, at + 6).is_some_and(|n| n <= 59)
}
pub fn validate(bytes: &[u8], budget: &mut Budget) -> Result<(), Error> {
    parse(bytes, budget).map(|_| ())
}

pub fn parse<'a>(bytes: &'a [u8], budget: &mut Budget) -> Result<ValidatedEvent<'a>, Error> {
    let root = syntax(bytes, budget)?;
    let m = root.object()?;
    shape(
        m,
        &[
            "eventType",
            "eventTime",
            "run",
            "job",
            "producer",
            "schemaURL",
        ],
        &["inputs", "outputs"],
    )?;
    if field(m, "schemaURL")?.text()? != SCHEMA_URL {
        return Err(Error("UNSUPPORTED_OBSERVATION_EVENT"));
    }
    base(m)?;
    lifecycle(field(m, "eventType")?)?;
    run(field(m, "run")?, true)?;
    named(field(m, "job")?, false)?;
    for key in ["inputs", "outputs"] {
        if let Some(v) = m.get(key) {
            let Node::Array(items) = v else {
                return Err(Error("INVALID_OBSERVATION_EVENT"));
            };
            for item in items {
                named(item, true)?;
            }
        }
    }
    Ok(ValidatedEvent {
        bytes,
        root,
        family: None,
    })
}

fn syntax(bytes: &[u8], budget: &mut Budget) -> Result<Node, Error> {
    if bytes.len() > budget.object_bytes || bytes.is_empty() {
        return Err(Error("RESOURCE_LIMIT"));
    }
    budget.structured(bytes.len())?;
    std::str::from_utf8(bytes).map_err(|_| Error("INVALID_OBSERVATION_EVENT"))?;
    let mut parser = Parser {
        bytes,
        at: 0,
        nodes: 0,
        limits: budget.limits,
    };
    let root = parser.node(1)?;
    parser.whitespace();
    if parser.at != bytes.len() {
        return Err(Error("INVALID_OBSERVATION_EVENT"));
    }
    Ok(root)
}

fn lifecycle(value: &Node) -> Result<(), Error> {
    if !["START", "RUNNING", "COMPLETE", "ABORT", "FAIL", "OTHER"].contains(&value.text()?) {
        return Err(Error("UNSUPPORTED_OBSERVATION_EVENT"));
    }
    Ok(())
}

fn base(m: &BTreeMap<String, Node>) -> Result<(), Error> {
    if !timestamp(field(m, "eventTime")?.text()?) {
        return Err(Error("UNSUPPORTED_OBSERVATION_EVENT"));
    }
    uri(field(m, "producer")?.text()?)
}

fn uri(producer: &str) -> Result<(), Error> {
    let Some((scheme, _)) = producer.split_once(':') else {
        return Err(Error("INVALID_OBSERVATION_EVENT"));
    };
    if scheme.is_empty()
        || !scheme.as_bytes()[0].is_ascii_alphabetic()
        || !scheme
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
        || producer
            .chars()
            .any(|c| c.is_control() || c.is_whitespace())
    {
        return Err(Error("INVALID_OBSERVATION_EVENT"));
    }
    Ok(())
}

fn run(node: &Node, closed: bool) -> Result<(), Error> {
    let run = node.object()?;
    if closed {
        shape(run, &["runId"], &["facets"])?;
    }
    let uuid = field(run, "runId")?.text()?.as_bytes();
    if uuid.len() != 36
        || uuid.iter().enumerate().any(|(i, b)| {
            if [8, 13, 18, 23].contains(&i) {
                *b != b'-'
            } else {
                !b.is_ascii_hexdigit()
            }
        })
    {
        return Err(Error("INVALID_OBSERVATION_EVENT"));
    }
    if let Some(v) = run.get("facets") {
        facets(v)?;
    }
    Ok(())
}

#[cfg(test)]
#[test]
fn indexed_view_preserves_opaque_numbers_without_reparsing_the_event() {
    let p = crate::profile::parse(
        include_bytes!("../../../../profiles/candidates/prepared-python-linux-dx008.json"),
        true,
    )
    .unwrap();
    let mut b = Budget::new(&p).unwrap();
    let raw=br#"{"eventType":"COMPLETE","eventTime":"2026-11-18T00:00:00Z","run":{"runId":"00000000-0000-0000-0000-000000000001","facets":{"opaque":{"_producer":"urn:p","_schemaURL":"https://passive.invalid/schema","number":1e999}}},"job":{"namespace":"n","name":"j"},"producer":"urn:p","schemaURL":"urn:rustflow:openlineage:run-event-dev:1"}"#;
    let event = parse(raw, &mut b).unwrap();
    assert_eq!(event.bytes(), raw);
    let view = event.indexed_summary(&mut b).unwrap();
    assert_eq!(view["facets"][0]["support"], "UNKNOWN");
    assert!(view["facets"][0]["raw"].as_str().unwrap().contains("1e999"));
    assert_eq!(
        view["facets"][0]["schema_url"],
        "https://passive.invalid/schema"
    );
}
