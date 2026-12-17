//! Owned bounded tree/structural candidate. No import, expansion or execution authority.
use crate::{
    Backend, Limits, scalar_locations,
    typed_scalar::{Budget, Scalar},
};
use saphyr_parser::{Event, Parser};
use std::{
    cell::Cell,
    collections::{BTreeMap, BTreeSet},
};

#[derive(Clone, Debug)]
pub struct Origin {
    pub start: Option<usize>,
    pub end: Option<usize>,
    pub line: usize,
    pub column: usize,
    pub form: &'static str,
}
#[derive(Debug)]
pub struct Error {
    pub code: &'static str,
    pub pointer: String,
    pub at: Option<Box<Origin>>,
    pub first: Option<Box<Origin>>,
    pub conflicting_values: Option<Box<[String; 2]>>,
    pub admission_phase: Option<&'static str>,
}
fn error(code: &'static str, pointer: &str, at: Option<&Origin>) -> Error {
    Error {
        code,
        pointer: pointer.into(),
        at: at.cloned().map(Box::new),
        first: None,
        conflicting_values: None,
        admission_phase: None,
    }
}
#[derive(Debug)]
pub enum Kind {
    Scalar(Scalar),
    List(Vec<Node>),
    Map(BTreeMap<String, Entry>),
}
#[derive(Debug)]
pub struct Node {
    pub pointer: String,
    pub origin: Option<Origin>,
    pub kind: Kind,
}
#[derive(Debug)]
pub struct Entry {
    pub key_origin: Origin,
    pub node: Node,
}
struct Atom {
    value: Scalar,
    origin: Origin,
    is_key: bool,
    decoded: String,
    style: String,
}
enum Token {
    Map,
    List,
    MapEnd,
    ListEnd,
    Scalar(usize),
}
struct Charged<'a> {
    chars: std::str::Chars<'a>,
    work: &'a Cell<usize>,
    exhausted: &'a Cell<bool>,
}
impl Iterator for Charged<'_> {
    type Item = char;
    fn next(&mut self) -> Option<char> {
        if self.work.get() == 0 {
            self.exhausted.set(true);
            return None;
        }
        self.work.set(self.work.get() - 1);
        self.chars.next()
    }
}

fn charge(budget: &mut Budget, amount: usize) -> Result<(), Error> {
    budget.charge(amount).map_err(|code| error(code, "", None))
}
fn pointer(parent: &str, key: &str, budget: &mut Budget) -> Result<String, Error> {
    let cap = parent
        .len()
        .checked_add(
            key.len()
                .checked_mul(2)
                .ok_or_else(|| error("RESOURCE_LIMIT", parent, None))?,
        )
        .and_then(|n| n.checked_add(1))
        .ok_or_else(|| error("RESOURCE_LIMIT", parent, None))?;
    charge(budget, key.len() + 1)?;
    budget.bytes = budget
        .bytes
        .checked_sub(cap)
        .ok_or_else(|| error("RESOURCE_LIMIT", parent, None))?;
    Ok(format!(
        "{parent}/{}",
        key.replace('~', "~0").replace('/', "~1")
    ))
}
fn parse(
    tokens: &[Token],
    cursor: &mut usize,
    atoms: &mut [Option<Atom>],
    path: &str,
    depth: usize,
    limits: Limits,
    budget: &mut Budget,
) -> Result<Node, Error> {
    charge(budget, 1)?;
    let token = tokens
        .get(*cursor)
        .ok_or_else(|| error("YAML_TREE_INCOMPLETE", path, None))?;
    *cursor += 1;
    match token {
        Token::Scalar(index) => {
            let atom = atoms
                .get_mut(*index)
                .and_then(Option::take)
                .ok_or_else(|| error("YAML_EVENT_CORRESPONDENCE", path, None))?;
            if atom.is_key {
                return Err(error("YAML_EVENT_CORRESPONDENCE", path, Some(&atom.origin)));
            }
            Ok(Node {
                pointer: path.into(),
                origin: Some(atom.origin),
                kind: Kind::Scalar(atom.value),
            })
        }
        Token::Map => {
            if depth >= limits.depth {
                return Err(error("RESOURCE_LIMIT", path, None));
            }
            let mut entries = BTreeMap::new();
            while !matches!(tokens.get(*cursor), Some(Token::MapEnd)) {
                charge(budget, 1)?;
                let Some(Token::Scalar(index)) = tokens.get(*cursor) else {
                    return Err(error("YAML_STRING_KEY_REQUIRED", path, None));
                };
                *cursor += 1;
                let atom = atoms
                    .get_mut(*index)
                    .and_then(Option::take)
                    .ok_or_else(|| error("YAML_EVENT_CORRESPONDENCE", path, None))?;
                let Scalar::Text(key) = atom.value else {
                    return Err(error("YAML_STRING_KEY_REQUIRED", path, Some(&atom.origin)));
                };
                if !atom.is_key {
                    return Err(error("YAML_EVENT_CORRESPONDENCE", path, Some(&atom.origin)));
                }
                let child = pointer(path, &key, budget)?;
                if entries.contains_key(&key) {
                    return Err(error("YAML_DUPLICATE_KEY", &child, Some(&atom.origin)));
                }
                let node = parse(tokens, cursor, atoms, &child, depth + 1, limits, budget)?;
                entries.insert(
                    key,
                    Entry {
                        key_origin: atom.origin,
                        node,
                    },
                );
            }
            *cursor += 1;
            Ok(Node {
                pointer: path.into(),
                origin: None,
                kind: Kind::Map(entries),
            })
        }
        Token::List => {
            if depth >= limits.depth {
                return Err(error("RESOURCE_LIMIT", path, None));
            }
            let mut items = Vec::new();
            while !matches!(tokens.get(*cursor), Some(Token::ListEnd)) {
                let child = pointer(path, &items.len().to_string(), budget)?;
                let node = parse(tokens, cursor, atoms, &child, depth + 1, limits, budget)?;
                items
                    .try_reserve(1)
                    .map_err(|_| error("RESOURCE_LIMIT", path, None))?;
                items.push(node);
            }
            *cursor += 1;
            Ok(Node {
                pointer: path.into(),
                origin: None,
                kind: Kind::List(items),
            })
        }
        _ => Err(error("YAML_TREE_INCOMPLETE", path, None)),
    }
}

pub struct Usage {
    pub events: usize,
    pub decoded_scalar_bytes: usize,
    pub planned_nodes: usize,
    pub planned_entries: usize,
    pub fixed_metadata_bytes: usize,
}
fn metadata_admission(
    budget: &mut Budget,
    amount: usize,
    phase: &'static str,
) -> Result<(), Error> {
    budget.bytes = budget.bytes.checked_sub(amount).ok_or_else(|| {
        let mut failure = error("RESOURCE_LIMIT", "", None);
        failure.admission_phase = Some(phase);
        failure
    })?;
    Ok(())
}
pub fn construct_admitted(
    source: &str,
    limits: Limits,
    integer_digits: usize,
    retained_bytes: usize,
    node_limit: usize,
) -> Result<(Node, Budget, Usage), Error> {
    let (rows, remaining) =
        scalar_locations::source_scalars_with_work(Backend::Saphyr, source, limits).map_err(
            |e| {
                let (at, first) = scalar_locations::rejection_origins(source, &e);
                let mut failure = error(e.code, "", at.as_ref());
                failure.first = first.map(Box::new);
                failure
            },
        )?;
    let mut budget = Budget {
        remaining,
        bytes: retained_bytes,
        integer_digits,
    };
    let mut atoms = Vec::new();
    let mut decoded_scalar_bytes = 0usize;
    for row in rows {
        decoded_scalar_bytes = decoded_scalar_bytes
            .checked_add(row.raw.value.len())
            .ok_or_else(|| error("RESOURCE_LIMIT", "", None))?;
        metadata_admission(
            &mut budget,
            std::mem::size_of::<Option<Atom>>(),
            "ATOM_SLOT_BEFORE_RESERVATION",
        )?;
        let origin = Origin {
            start: row.start_byte,
            end: row.end_byte,
            line: row.raw.start.line,
            column: row.raw.start.column,
            form: row.form,
        };
        let value = crate::typed_scalar::normalize(&row.raw.style, &row.raw.value, &mut budget)
            .map_err(|code| error(code, "", Some(&origin)))?;
        if row.raw.is_key && !matches!(&value, Scalar::Text(_)) {
            return Err(error("YAML_STRING_KEY_REQUIRED", "", Some(&origin)));
        }
        atoms
            .try_reserve(1)
            .map_err(|_| error("RESOURCE_LIMIT", "", None))?;
        atoms.push(Some(Atom {
            value,
            origin,
            is_key: row.raw.is_key,
            decoded: row.raw.value,
            style: row.raw.style,
        }));
    }
    // A second read of the same immutable bytes supplies topology only. It gets
    // the remaining allowance, and scalars must correspond to the gated capture.
    let work = Cell::new(budget.remaining);
    let exhausted = Cell::new(false);
    let source = source.strip_prefix('\u{feff}').unwrap_or(source);
    let parser = Parser::new_from_iter(Charged {
        chars: source.chars(),
        work: &work,
        exhausted: &exhausted,
    });
    let mut tokens = Vec::new();
    let mut scalars = 0usize;
    let mut ended = false;
    let mut event_count = 0usize;
    for event in parser {
        if exhausted.get() || work.get() == 0 {
            return Err(error("RESOURCE_LIMIT", "", None));
        }
        work.set(work.get() - 1);
        event_count += 1;
        if event_count > limits.events {
            return Err(error("RESOURCE_LIMIT", "", None));
        }
        let (event, _) = event.map_err(|_| error("YAML_SYNTAX", "", None))?;
        let token = match event {
            Event::StreamEnd => {
                ended = true;
                break;
            }
            Event::MappingStart(0, None) => Some(Token::Map),
            Event::MappingEnd => Some(Token::MapEnd),
            Event::SequenceStart(0, None) => Some(Token::List),
            Event::SequenceEnd => Some(Token::ListEnd),
            Event::Scalar(value, style, 0, None) => {
                let atom = atoms
                    .get(scalars)
                    .and_then(Option::as_ref)
                    .ok_or_else(|| error("YAML_EVENT_CORRESPONDENCE", "", None))?;
                if atom.decoded != value || atom.style != format!("{style:?}") {
                    return Err(error("YAML_EVENT_CORRESPONDENCE", "", None));
                }
                let remaining = work
                    .get()
                    .checked_sub(value.len())
                    .ok_or_else(|| error("RESOURCE_LIMIT", "", None))?;
                work.set(remaining);
                let token = Token::Scalar(scalars);
                scalars += 1;
                Some(token)
            }
            Event::StreamStart | Event::DocumentStart(_) | Event::DocumentEnd => None,
            _ => return Err(error("YAML_EVENT_CORRESPONDENCE", "", None)),
        };
        if let Some(token) = token {
            // Topology storage is private scratch, but still charged before its
            // own vector reservation rather than treated as a free second pass.
            let amount = std::mem::size_of::<Token>();
            let remaining = budget.bytes.checked_sub(amount).ok_or_else(|| {
                let mut failure = error("RESOURCE_LIMIT", "", None);
                failure.admission_phase = Some("TOPOLOGY_SLOT_BEFORE_RESERVATION");
                failure
            })?;
            budget.bytes = remaining;
            tokens
                .try_reserve(1)
                .map_err(|_| error("RESOURCE_LIMIT", "", None))?;
            tokens.push(token);
        }
    }
    if !ended || exhausted.get() || scalars != atoms.len() {
        return Err(error("YAML_EVENT_CORRESPONDENCE", "", None));
    }
    budget.remaining = work.get();
    let mut planned_nodes = 0usize;
    let mut planned_entries = 0usize;
    for token in &tokens {
        charge(&mut budget, 1)?;
        match token {
            Token::Map | Token::List => planned_nodes += 1,
            Token::Scalar(index) => {
                if atoms
                    .get(*index)
                    .and_then(Option::as_ref)
                    .is_some_and(|atom| atom.is_key)
                {
                    planned_entries += 1;
                } else {
                    planned_nodes += 1;
                }
            }
            _ => {}
        }
    }
    if planned_nodes > node_limit {
        let mut failure = error("RESOURCE_LIMIT", "", None);
        failure.admission_phase = Some("OWNED_NODE_COUNT_BEFORE_CONSTRUCTION");
        return Err(failure);
    }
    let fixed_metadata_bytes = planned_nodes
        .checked_mul(std::mem::size_of::<Node>())
        .and_then(|n| {
            planned_entries
                .checked_mul(std::mem::size_of::<Entry>())
                .and_then(|m| n.checked_add(m))
        })
        .ok_or_else(|| error("RESOURCE_LIMIT", "", None))?;
    // This logical fixed-record charge is not a claim about allocator capacity
    // or BTree implementation overhead. Process AS caps cover that separate risk.
    metadata_admission(
        &mut budget,
        fixed_metadata_bytes,
        "OWNED_TREE_METADATA_BEFORE_CONSTRUCTION",
    )?;
    let mut cursor = 0;
    let root = parse(&tokens, &mut cursor, &mut atoms, "", 0, limits, &mut budget)?;
    if cursor != tokens.len() || atoms.iter().any(Option::is_some) {
        return Err(error("YAML_EVENT_CORRESPONDENCE", "", None));
    }
    Ok((
        root,
        budget,
        Usage {
            events: event_count,
            decoded_scalar_bytes,
            planned_nodes,
            planned_entries,
            fixed_metadata_bytes,
        },
    ))
}

fn map(node: &Node) -> Result<&BTreeMap<String, Entry>, Error> {
    if let Kind::Map(entries) = &node.kind {
        Ok(entries)
    } else {
        Err(error(
            "YAML_EXPECTED_MAPPING",
            &node.pointer,
            node.origin.as_ref(),
        ))
    }
}
fn text(node: &Node) -> Result<&str, Error> {
    if let Kind::Scalar(Scalar::Text(text)) = &node.kind {
        Ok(text)
    } else {
        Err(error(
            "YAML_EXPECTED_TEXT",
            &node.pointer,
            node.origin.as_ref(),
        ))
    }
}
fn list(node: &Node) -> Result<&[Node], Error> {
    if let Kind::List(items) = &node.kind {
        Ok(items)
    } else {
        Err(error(
            "YAML_EXPECTED_SEQUENCE",
            &node.pointer,
            node.origin.as_ref(),
        ))
    }
}
fn required<'a>(
    entries: &'a BTreeMap<String, Entry>,
    name: &str,
    parent: &str,
) -> Result<&'a Node, Error> {
    entries
        .get(name)
        .map(|entry| &entry.node)
        .ok_or_else(|| error("YAML_REQUIRED_FIELD", &format!("{parent}/{name}"), None))
}
fn closed(
    entries: &BTreeMap<String, Entry>,
    allowed: &[&str],
    budget: &mut Budget,
) -> Result<(), Error> {
    for (key, entry) in entries {
        charge(budget, 1)?;
        if !allowed.contains(&key.as_str()) {
            return Err(error(
                "YAML_UNKNOWN_FIELD",
                &entry.node.pointer,
                Some(&entry.key_origin),
            ));
        }
    }
    Ok(())
}
fn identifier(text: &str, path: bool) -> bool {
    !text.is_empty()
        && (path || !text.contains('/'))
        && text.split('/').all(|part| {
            let mut bytes = part.bytes();
            bytes
                .next()
                .is_some_and(|b| b == b'_' || b.is_ascii_alphabetic())
                && bytes.all(|b| b == b'_' || b == b'-' || b.is_ascii_alphanumeric())
        })
}
fn callable(text: &str) -> bool {
    let Some((module, function)) = text.split_once(':') else {
        return false;
    };
    [module, function].iter().all(|part| {
        !part.is_empty()
            && part.split('.').all(|segment| {
                let mut bytes = segment.bytes();
                bytes
                    .next()
                    .is_some_and(|b| b == b'_' || b.is_ascii_alphabetic())
                    && bytes.all(|b| b == b'_' || b.is_ascii_alphanumeric())
            })
    })
}
pub fn passive_id(text: &str) -> bool {
    let parts: Vec<_> = text.split(':').collect();
    if parts.len() != 3 {
        return false;
    }
    let mut domain = parts[0].bytes();
    domain.next().is_some_and(|b| b.is_ascii_lowercase())
        && domain.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        && ((parts[1] == "sha256" && parts[2].len() == 64)
            || (parts[1] == "r128" && parts[2].len() == 32))
        && parts[2]
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub struct Structural {
    pub steps: usize,
    pub required_validators: Vec<(String, String)>,
}
pub fn validate(root: &Node, budget: &mut Budget) -> Result<Structural, Error> {
    let entries = map(root)?;
    closed(
        entries,
        &[
            "schema_version",
            "dag_id",
            "steps",
            "schedule",
            "defaults",
            "parameters",
        ],
        budget,
    )?;
    let version = required(entries, "schema_version", "")?;
    if !matches!(&version.kind,Kind::Scalar(Scalar::Int(v)) if v=="1") {
        return Err(error(
            "UNSUPPORTED_YAML_SCHEMA_VERSION",
            &version.pointer,
            version.origin.as_ref(),
        ));
    }
    let dag = required(entries, "dag_id", "")?;
    if !identifier(text(dag)?, false) {
        return Err(error(
            "UNSUPPORTED_IDENTIFIER_PROFILE",
            &dag.pointer,
            dag.origin.as_ref(),
        ));
    }
    if let Some(entry) = entries.get("schedule")
        && !matches!(entry.node.kind, Kind::Scalar(Scalar::Null))
    {
        return Err(error(
            "UNSUPPORTED_YAML_SCHEDULE",
            &entry.node.pointer,
            Some(&entry.key_origin),
        ));
    }
    if let Some(entry) = entries.get("defaults")
        && !map(&entry.node)?.is_empty()
    {
        return Err(error(
            "UNSUPPORTED_YAML_DEFAULTS",
            &entry.node.pointer,
            Some(&entry.key_origin),
        ));
    }
    if let Some(entry) = entries.get("parameters") {
        map(&entry.node)?;
    }
    let steps = map(required(entries, "steps", "")?)?;
    let mut dependencies = BTreeMap::new();
    let mut required_validators = Vec::new();
    for (name, entry) in steps {
        charge(budget, 1)?;
        if !identifier(name, true) {
            return Err(error(
                "UNSUPPORTED_IDENTIFIER_PROFILE",
                &entry.node.pointer,
                Some(&entry.key_origin),
            ));
        }
        let step = map(&entry.node)?;
        if let Some(unsupported) = step.get("blueprint").or_else(|| step.get("command")) {
            return Err(error(
                "UNSUPPORTED_YAML_IMPLEMENTATION",
                &unsupported.node.pointer,
                Some(&unsupported.key_origin),
            ));
        }
        closed(
            step,
            &[
                "python",
                "inputs",
                "config",
                "depends_on",
                "required_validator_ids",
            ],
            budget,
        )?;
        let python = required(step, "python", &entry.node.pointer)?;
        if !callable(text(python)?) {
            return Err(error(
                "YAML_INVALID_CALLABLE",
                &python.pointer,
                python.origin.as_ref(),
            ));
        }
        for field in ["inputs", "config"] {
            if let Some(item) = step.get(field) {
                map(&item.node)?;
            }
        }
        let mut parents = BTreeSet::new();
        if let Some(item) = step.get("depends_on") {
            for parent in list(&item.node)? {
                charge(budget, 1)?;
                let name = text(parent)?;
                if !steps.contains_key(name) {
                    return Err(error(
                        "YAML_UNKNOWN_DEPENDENCY",
                        &parent.pointer,
                        parent.origin.as_ref(),
                    ));
                }
                if !parents.insert(name.to_owned()) {
                    return Err(error(
                        "YAML_DUPLICATE_DEPENDENCY",
                        &parent.pointer,
                        parent.origin.as_ref(),
                    ));
                }
            }
        }
        dependencies.insert(name.clone(), parents);
        if let Some(item) = step.get("required_validator_ids") {
            let mut seen = BTreeSet::new();
            for validator in list(&item.node)? {
                charge(budget, 1)?;
                let id = text(validator)?;
                if !passive_id(id) || !seen.insert(id) {
                    return Err(error(
                        "YAML_INVALID_VALIDATOR_REFERENCE",
                        &validator.pointer,
                        validator.origin.as_ref(),
                    ));
                }
                required_validators
                    .try_reserve(1)
                    .map_err(|_| error("RESOURCE_LIMIT", &validator.pointer, None))?;
                required_validators.push((validator.pointer.clone(), id.to_owned()));
            }
        }
    }
    let mut done = BTreeSet::new();
    while done.len() < dependencies.len() {
        let before = done.len();
        for (name, parents) in &dependencies {
            charge(budget, 1)?;
            if !done.contains(name) && parents.iter().all(|parent| done.contains(parent)) {
                done.insert(name.clone());
            }
        }
        if done.len() == before {
            return Err(error("YAML_CONTROL_CYCLE", "/steps", None));
        }
    }
    Ok(Structural {
        steps: steps.len(),
        required_validators,
    })
}

pub struct Writer {
    pub text: String,
    remaining: usize,
}
impl Writer {
    pub fn remaining(&self) -> usize {
        self.remaining
    }
    pub fn new(bytes: usize) -> Self {
        Self {
            text: String::new(),
            remaining: bytes,
        }
    }
    pub fn push(&mut self, text: &str) -> Result<(), Error> {
        self.remaining = self
            .remaining
            .checked_sub(text.len())
            .ok_or_else(|| error("RESOURCE_LIMIT", "", None))?;
        self.text
            .try_reserve(text.len())
            .map_err(|_| error("RESOURCE_LIMIT", "", None))?;
        self.text.push_str(text);
        Ok(())
    }
    pub fn quote(&mut self, text: &str) -> Result<(), Error> {
        self.push("\"")?;
        for ch in text.chars() {
            match ch {
                '"' => self.push("\\\"")?,
                '\\' => self.push("\\\\")?,
                '\n' => self.push("\\n")?,
                '\r' => self.push("\\r")?,
                '\t' => self.push("\\t")?,
                '\u{8}' => self.push("\\b")?,
                '\u{c}' => self.push("\\f")?,
                c if c < ' ' => self.push(&format!("\\u{:04x}", c as u32))?,
                c => {
                    let mut buffer = [0; 4];
                    self.push(c.encode_utf8(&mut buffer))?;
                }
            }
        }
        self.push("\"")
    }
}
pub fn value(node: &Node, out: &mut Writer) -> Result<(), Error> {
    match &node.kind {
        Kind::Scalar(Scalar::Null) => out.push("{\"tag\":\"null\"}"),
        Kind::Scalar(Scalar::Bool(v)) => out.push(if *v {
            "{\"tag\":\"bool\",\"value\":true}"
        } else {
            "{\"tag\":\"bool\",\"value\":false}"
        }),
        Kind::Scalar(Scalar::Int(v)) => {
            out.push("{\"tag\":\"int\",\"decimal\":")?;
            out.quote(v)?;
            out.push("}")
        }
        Kind::Scalar(Scalar::Float(bits)) => {
            out.push("{\"tag\":\"f64\",\"bits\":")?;
            out.quote(&format!("{bits:016x}"))?;
            out.push("}")
        }
        Kind::Scalar(Scalar::Text(v)) => {
            out.push("{\"tag\":\"text\",\"value\":")?;
            out.quote(v)?;
            out.push("}")
        }
        Kind::List(items) => {
            out.push("{\"tag\":\"list\",\"items\":[")?;
            for (index, item) in items.iter().enumerate() {
                if index != 0 {
                    out.push(",")?;
                }
                value(item, out)?;
            }
            out.push("]}")
        }
        Kind::Map(entries) => {
            out.push("{\"tag\":\"map\",\"entries\":{")?;
            for (index, (key, entry)) in entries.iter().enumerate() {
                if index != 0 {
                    out.push(",")?;
                }
                out.quote(key)?;
                out.push(":")?;
                value(&entry.node, out)?;
            }
            out.push("}}")
        }
    }
}
pub(crate) fn origin(at: &Origin, out: &mut Writer) -> Result<(), Error> {
    out.push("{\"start_byte\":")?;
    out.push(&at.start.map_or_else(|| "null".into(), |n| n.to_string()))?;
    out.push(",\"end_byte\":")?;
    out.push(&at.end.map_or_else(|| "null".into(), |n| n.to_string()))?;
    out.push(&format!(
        ",\"line\":{},\"column\":{},\"coverage\":",
        at.line, at.column
    ))?;
    out.quote(at.form)?;
    out.push("}")
}
fn locations(node: &Node, out: &mut Writer, first: &mut bool) -> Result<(), Error> {
    if let Some(at) = &node.origin {
        if !*first {
            out.push(",")?;
        }
        *first = false;
        out.push("{\"pointer\":")?;
        out.quote(&node.pointer)?;
        out.push(",\"role\":\"VALUE\",\"source\":")?;
        origin(at, out)?;
        out.push("}")?;
    }
    match &node.kind {
        Kind::Map(entries) => {
            for entry in entries.values() {
                if !*first {
                    out.push(",")?;
                }
                *first = false;
                out.push("{\"pointer\":")?;
                out.quote(&entry.node.pointer)?;
                out.push(",\"role\":\"KEY\",\"source\":")?;
                origin(&entry.key_origin, out)?;
                out.push("}")?;
                locations(&entry.node, out, first)?;
            }
        }
        Kind::List(items) => {
            for item in items {
                locations(item, out, first)?;
            }
        }
        Kind::Scalar(_) => {}
    }
    Ok(())
}
pub fn report(root: &Node, checked: Option<&Structural>, bytes: usize) -> Result<String, Error> {
    let mut out = Writer::new(bytes);
    out.push("{\"profile\":\"YAML_STEPS_STRUCTURAL_CANDIDATE_1\",\"execution_authorized\":false,\"apply_authorized\":false,\"normalized_definition\":\"NOT_CREATED\",\"implementation_resolution\":\"NOT_RUN\",\"input_binding_resolution\":\"NOT_RUN\",\"container_byte_ranges\":\"NOT_CLAIMED\",\"value\":")?;
    value(root, &mut out)?;
    out.push(",\"scalar_sources\":[")?;
    locations(root, &mut out, &mut true)?;
    out.push("],\"structure\":")?;
    if let Some(checked) = checked {
        out.push(&format!("{{\"status\":\"PASS_CANDIDATE_PROFILE\",\"steps\":{},\"control_references_and_cycles\":\"CHECKED\",\"required_validators\":[",checked.steps))?;
        for (index, (pointer, id)) in checked.required_validators.iter().enumerate() {
            if index != 0 {
                out.push(",")?;
            }
            out.push("{\"pointer\":")?;
            out.quote(pointer)?;
            out.push(",\"id\":")?;
            out.quote(id)?;
            out.push(",\"status\":\"NOT_RUN\",\"resolution\":\"UNRESOLVED\"}")?;
        }
        out.push("]}")?;
    } else {
        out.push("{\"status\":\"NOT_RUN\"}")?;
    }
    out.push(",\"apply_blockers\":[\"NO_NORMALIZED_DEFINITION_OR_PERMISSION\"")?;
    if checked.is_some_and(|report| !report.required_validators.is_empty()) {
        out.push(",\"REQUIRED_VALIDATORS_NOT_RUN\"")?;
    }
    out.push("]}")?;
    Ok(out.text)
}
pub fn error_report(error: &Error, bytes: usize) -> Result<String, Error> {
    let mut out = Writer::new(bytes);
    out.push("{\"error\":{\"code\":")?;
    out.quote(error.code)?;
    out.push(",\"pointer\":")?;
    if error.pointer.is_empty() {
        out.push("null")?;
    } else {
        out.quote(&error.pointer)?;
    }
    out.push(",\"source\":")?;
    if let Some(at) = &error.at {
        origin(at, &mut out)?;
    } else {
        out.push("null")?;
    }
    out.push(",\"first_source\":")?;
    if let Some(at) = &error.first {
        origin(at, &mut out)?;
    } else {
        out.push("null")?;
    }
    if let Some(values) = &error.conflicting_values {
        out.push(",\"conflicting_values\":[")?;
        out.quote(&values[0])?;
        out.push(",")?;
        out.quote(&values[1])?;
        out.push("]")?;
    }
    out.push(",\"admission_phase\":")?;
    if let Some(phase) = error.admission_phase {
        out.quote(phase)?;
    } else {
        out.push("null")?;
    }
    out.push("},\"execution_authorized\":false,\"apply_authorized\":false}")?;
    Ok(out.text)
}

/// A container has no claimed lexical range here. Its declaration key is still
/// a real original-source location suitable for a structural diagnostic.
pub fn origin_at(node: &Node, path: &str, budget: &mut Budget) -> Option<Origin> {
    budget.charge(1).ok()?;
    if node.pointer == path {
        return node.origin.clone();
    }
    match &node.kind {
        Kind::Map(entries) => {
            for entry in entries.values() {
                if entry.node.pointer == path {
                    return entry.node.origin.clone().or_else(|| {
                        let mut at = entry.key_origin.clone();
                        at.form = "KEY_ANCHOR";
                        Some(at)
                    });
                }
                if let Some(at) = origin_at(&entry.node, path, budget) {
                    return Some(at);
                }
            }
            None
        }
        Kind::List(items) => items.iter().find_map(|item| origin_at(item, path, budget)),
        Kind::Scalar(_) => None,
    }
}
pub fn anchor_error(root: &Node, mut error: Error, budget: &mut Budget) -> Error {
    if error.at.is_none() {
        error.at = origin_at(root, &error.pointer, budget).map(Box::new);
    }
    error
}
