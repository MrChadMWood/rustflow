//! Strict single-backend YAML event policy. No retrieval or code construction.
#![forbid(unsafe_code)]
use std::{cell::Cell, collections::BTreeMap};

#[derive(Clone, Copy, Debug)]
pub enum Backend {
    Saphyr,
}
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub bytes: usize,
    pub depth: usize,
    pub events: usize,
    pub key_bytes: usize,
    pub scalar_bytes: usize,
    pub work: usize,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Location {
    pub index: usize,
    pub line: usize,
    pub column: usize,
}
#[derive(Debug, PartialEq, Eq)]
pub struct Rejection {
    pub code: &'static str,
    pub at: Location,
    pub first: Option<Location>,
    pub end: Option<Location>,
    pub first_end: Option<Box<Location>>,
    pub remaining_work: usize,
}
#[derive(Debug, PartialEq, Eq)]
pub struct Report {
    pub documents: usize,
    pub events: usize,
    pub scalars: usize,
    pub keys: usize,
    pub scalar_bytes: usize,
    pub max_depth: usize,
    pub work_used: usize,
}
pub(crate) fn fail(code: &'static str, at: Location) -> Rejection {
    Rejection {
        code,
        at,
        first: None,
        end: None,
        first_end: None,
        remaining_work: 0,
    }
}
struct Charged<'a> {
    chars: std::str::Chars<'a>,
    remaining: &'a Cell<usize>,
    exhausted: &'a Cell<bool>,
}
impl Iterator for Charged<'_> {
    type Item = char;
    fn next(&mut self) -> Option<char> {
        if self.remaining.get() == 0 {
            self.exhausted.set(true);
            return None;
        }
        self.remaining.set(self.remaining.get() - 1);
        self.chars.next()
    }
}
enum Event<'a> {
    StreamStart,
    StreamEnd,
    DocumentStart,
    DocumentEnd,
    Scalar(&'a str, bool, usize, bool),
    Open(bool, usize, bool),
    Close(bool),
    Alias,
    Nothing,
}
struct Frame {
    mapping: bool,
    wants_key: bool,
    keys: BTreeMap<String, (Location, Location)>,
}
struct Gate<'a> {
    limits: Limits,
    work: &'a Cell<usize>,
    frames: Vec<Frame>,
    roots: usize,
    active: bool,
    ended: bool,
    report: Report,
}
impl Gate<'_> {
    fn node(&mut self, scalar: bool, at: Location) -> Result<bool, Rejection> {
        if !self.active {
            return Err(fail("YAML_SYNTAX", at));
        }
        if let Some(parent) = self.frames.last_mut() {
            if parent.mapping {
                let key = parent.wants_key;
                if key && !scalar {
                    return Err(fail("YAML_STRING_KEY_REQUIRED", at));
                }
                parent.wants_key = !parent.wants_key;
                return Ok(key);
            }
        } else {
            self.roots += 1;
            if self.roots != 1 || scalar {
                return Err(fail("YAML_ROOT_MAPPING_REQUIRED", at));
            }
        }
        Ok(false)
    }
    fn event(&mut self, event: Event<'_>, at: Location, end: Location) -> Result<(), Rejection> {
        if self.work.get() == 0 {
            return Err(fail("RESOURCE_LIMIT", at));
        }
        self.work.set(self.work.get() - 1);
        self.report.events += 1;
        if self.report.events > self.limits.events {
            return Err(fail("RESOURCE_LIMIT", at));
        }
        match event {
            Event::StreamStart => {}
            Event::StreamEnd => {
                if self.active || self.report.documents != 1 || !self.frames.is_empty() {
                    return Err(fail("YAML_EMPTY_OR_INCOMPLETE_DOCUMENT", at));
                }
                self.ended = true;
            }
            Event::DocumentStart => {
                self.report.documents += 1;
                if self.report.documents != 1 {
                    return Err(fail("YAML_MULTIPLE_DOCUMENTS", at));
                }
                self.active = true;
            }
            Event::DocumentEnd => {
                if !self.active || !self.frames.is_empty() || self.roots != 1 {
                    return Err(fail("YAML_SYNTAX", at));
                }
                self.active = false;
            }
            Event::Alias => return Err(fail("YAML_REFERENCE_FORBIDDEN", at)),
            Event::Nothing => return Err(fail("YAML_SYNTAX", at)),
            Event::Open(mapping, anchor, tag) => {
                if anchor != 0 {
                    return Err(fail("YAML_REFERENCE_FORBIDDEN", at));
                }
                if tag {
                    return Err(fail("YAML_TAG_FORBIDDEN", at));
                }
                if self.frames.is_empty() && !mapping {
                    return Err(fail("YAML_ROOT_MAPPING_REQUIRED", at));
                }
                self.node(false, at)?;
                if self.frames.len() >= self.limits.depth {
                    return Err(fail("RESOURCE_LIMIT", at));
                }
                self.frames.push(Frame {
                    mapping,
                    wants_key: mapping,
                    keys: BTreeMap::new(),
                });
                self.report.max_depth = self.report.max_depth.max(self.frames.len());
            }
            Event::Close(mapping) => {
                let frame = self.frames.pop().ok_or_else(|| fail("YAML_SYNTAX", at))?;
                if frame.mapping != mapping || (mapping && !frame.wants_key) {
                    return Err(fail("YAML_SYNTAX", at));
                }
            }
            Event::Scalar(raw, plain, anchor, tag) => {
                if anchor != 0 {
                    return Err(fail("YAML_REFERENCE_FORBIDDEN", at));
                }
                if tag {
                    return Err(fail("YAML_TAG_FORBIDDEN", at));
                }
                self.report.scalar_bytes = self
                    .report
                    .scalar_bytes
                    .checked_add(raw.len())
                    .filter(|n| *n <= self.limits.scalar_bytes)
                    .ok_or_else(|| fail("RESOURCE_LIMIT", at))?;
                self.report.scalars += 1;
                if plain {
                    if ["yes", "no", "on", "off", "y", "n"]
                        .iter()
                        .any(|s| raw.eq_ignore_ascii_case(s))
                    {
                        return Err(fail("YAML_AMBIGUOUS_SCALAR", at));
                    }
                    if [".nan", ".inf", "+.inf", "-.inf"]
                        .iter()
                        .any(|s| raw.eq_ignore_ascii_case(s))
                        || ((raw.contains('.') || raw.contains('e') || raw.contains('E'))
                            && raw.parse::<f64>().is_ok_and(|v| !v.is_finite()))
                    {
                        return Err(fail("YAML_NONFINITE_SCALAR", at));
                    }
                    let b = raw.as_bytes();
                    if b.len() >= 10
                        && b[4] == b'-'
                        && b[7] == b'-'
                        && b[..4].iter().all(u8::is_ascii_digit)
                        && b[5..7].iter().all(u8::is_ascii_digit)
                        && b[8..10].iter().all(u8::is_ascii_digit)
                    {
                        return Err(fail("YAML_AMBIGUOUS_SCALAR", at));
                    }
                }
                if self.node(true, at)? {
                    if raw == "<<" {
                        return Err(fail("YAML_MERGE_FORBIDDEN", at));
                    }
                    if raw.len() > self.limits.key_bytes {
                        return Err(fail("RESOURCE_LIMIT", at));
                    }
                    if plain
                        && (raw.is_empty()
                            || raw == "~"
                            || ["null", "true", "false"]
                                .iter()
                                .any(|s| raw.eq_ignore_ascii_case(s))
                            || raw.parse::<f64>().is_ok())
                    {
                        return Err(fail("YAML_STRING_KEY_REQUIRED", at));
                    }
                    let frame = self
                        .frames
                        .last_mut()
                        .ok_or_else(|| fail("YAML_SYNTAX", at))?;
                    if let Some((first, first_end)) = frame.keys.get(raw) {
                        return Err(Rejection {
                            code: "YAML_DUPLICATE_KEY",
                            at,
                            first: Some(*first),
                            end: Some(end),
                            first_end: Some(Box::new(*first_end)),
                            remaining_work: self.work.get(),
                        });
                    }
                    // Admission precedes owned key/set allocation; upstream scanner
                    // scratch allocations remain within the document/process bound.
                    frame.keys.insert(raw.to_owned(), (at, end));
                    self.report.keys += 1;
                }
            }
        }
        Ok(())
    }
}
fn header(source: &str, work: &Cell<usize>) -> Result<(), Rejection> {
    let mut version = false;
    for (number, line) in source.lines().enumerate() {
        let line = if number == 0 {
            line.strip_prefix('\u{feff}').unwrap_or(line)
        } else {
            line
        };
        if work.get() < line.len() {
            return Err(fail("RESOURCE_LIMIT", Location::default()));
        }
        work.set(work.get() - line.len());
        if line.trim().is_empty() || line.trim_start().starts_with('#') {
            continue;
        }
        if !line.starts_with('%') {
            break;
        }
        let at = Location {
            index: 0,
            line: number + 1,
            column: 1,
        };
        let directive = line
            .split('#')
            .next()
            .unwrap_or("")
            .split_whitespace()
            .collect::<Vec<_>>();
        if directive != ["%YAML", "1.2"] || version {
            return Err(fail("YAML_DIRECTIVE_FORBIDDEN", at));
        }
        version = true;
    }
    Ok(())
}

pub fn inspect(backend: Backend, source: &str, limits: Limits) -> Result<Report, Rejection> {
    inspect_capture(backend, source, limits, None)
}

pub(crate) fn inspect_capture(
    backend: Backend,
    source: &str,
    limits: Limits,
    mut capture: Option<&mut Vec<crate::scalar_locations::RawScalar>>,
) -> Result<Report, Rejection> {
    if [
        limits.bytes,
        limits.depth,
        limits.events,
        limits.key_bytes,
        limits.scalar_bytes,
        limits.work,
    ]
    .contains(&0)
    {
        return Err(fail("INVALID_LIMITS", Location::default()));
    }
    if source.len() > limits.bytes {
        return Err(fail("RESOURCE_LIMIT", Location::default()));
    }
    // A leading UTF-8 BOM is an encoding signature, not a mapping-key prefix.
    // Original bytes stay with the caller; source adapters restore its byte bias.
    let bom = source.starts_with('\u{feff}');
    let source = source.strip_prefix('\u{feff}').unwrap_or(source);
    let work = Cell::new(limits.work);
    if bom {
        work.set(work.get() - 1);
    }
    let exhausted = Cell::new(false);
    for ch in source.chars() {
        if work.get() == 0 {
            return Err(fail("RESOURCE_LIMIT", Location::default()));
        }
        work.set(work.get() - 1);
        if ch.is_control() && !['\t', '\r', '\n', '\u{85}'].contains(&ch) {
            return Err(fail("YAML_CONTROL_CHARACTER", Location::default()));
        }
    }
    header(source, &work).map_err(|mut error| {
        error.remaining_work = work.get();
        error
    })?;
    let mut gate = Gate {
        limits,
        work: &work,
        frames: Vec::new(),
        roots: 0,
        active: false,
        ended: false,
        report: Report {
            documents: 0,
            events: 0,
            scalars: 0,
            keys: 0,
            scalar_bytes: 0,
            max_depth: 0,
            work_used: 0,
        },
    };
    let chars = Charged {
        chars: source.chars(),
        remaining: &work,
        exhausted: &exhausted,
    };
    match backend {
        Backend::Saphyr => {
            use saphyr_parser::{Event as E, Parser, ScalarStyle};
            let mut parser = Parser::new_from_iter(chars);
            loop {
                let next = parser.next();
                if exhausted.get() {
                    return Err(fail("RESOURCE_LIMIT", Location::default()));
                }
                let (event, span) = next
                    .ok_or_else(|| fail("YAML_SYNTAX", Location::default()))?
                    .map_err(|error| {
                        let marker = error.marker();
                        let mut rejection = fail(
                            "YAML_SYNTAX",
                            Location {
                                index: marker.index(),
                                line: marker.line(),
                                column: marker.col() + 1,
                            },
                        );
                        rejection.remaining_work = work.get();
                        rejection
                    })?;
                let at = Location {
                    index: span.start.index(),
                    line: span.start.line(),
                    column: span.start.col() + 1,
                };
                let raw = &event;
                let event = match &event {
                    E::StreamStart => Event::StreamStart,
                    E::StreamEnd => Event::StreamEnd,
                    E::DocumentStart(_) => Event::DocumentStart,
                    E::DocumentEnd => Event::DocumentEnd,
                    E::Scalar(s, style, anchor, tag) => {
                        Event::Scalar(s, *style == ScalarStyle::Plain, *anchor, tag.is_some())
                    }
                    E::MappingStart(a, t) => Event::Open(true, *a, t.is_some()),
                    E::SequenceStart(a, t) => Event::Open(false, *a, t.is_some()),
                    E::MappingEnd => Event::Close(true),
                    E::SequenceEnd => Event::Close(false),
                    E::Alias(_) => Event::Alias,
                    E::Nothing => Event::Nothing,
                };
                let end = Location {
                    index: span.end.index(),
                    line: span.end.line(),
                    column: span.end.col() + 1,
                };
                gate.event(event, at, end).map_err(|mut error| {
                    error.remaining_work = work.get();
                    if matches!(raw, E::Scalar(..)) {
                        error.end = Some(end);
                    }
                    error
                })?;
                if let (Some(rows), E::Scalar(value, style, _, _)) = (capture.as_deref_mut(), raw) {
                    rows.try_reserve(1)
                        .map_err(|_| fail("RESOURCE_LIMIT", at))?;
                    rows.push(crate::scalar_locations::RawScalar {
                        value: value.to_string(),
                        style: format!("{style:?}"),
                        is_key: gate
                            .frames
                            .last()
                            .is_some_and(|frame| frame.mapping && !frame.wants_key),
                        start: at,
                        end: Some(Location {
                            index: span.end.index(),
                            line: span.end.line(),
                            column: span.end.col() + 1,
                        }),
                    });
                }
                if gate.ended {
                    break;
                }
            }
        }
    }
    gate.report.work_used = limits.work - work.get();
    Ok(gate.report)
}
