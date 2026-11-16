//! Raw upstream observations, not yet qualified source byte offsets.
use crate::{Backend, Limits, Location, Rejection, inspect_capture};

#[derive(Debug)]
pub struct RawScalar {
    pub is_key: bool,
    pub value: String,
    pub style: String,
    pub start: Location,
    pub end: Option<Location>,
}
pub fn raw(backend: Backend, source: &str, limits: Limits) -> Result<Vec<RawScalar>, Rejection> {
    let mut rows = Vec::new();
    inspect_capture(backend, source, limits, Some(&mut rows))?;
    Ok(rows)
}

/// Candidate observations bound to original UTF-8 bytes. No end is invented for
/// yaml-rust2 or implicit scalars that have no lexical token.
#[derive(Debug)]
pub struct SourceScalar {
    pub raw: RawScalar,
    pub start_byte: Option<usize>,
    pub end_byte: Option<usize>,
    pub form: &'static str,
}
struct Coordinates {
    lines: Vec<Vec<usize>>,
    remaining: usize,
}
impl Coordinates {
    fn charge(&mut self) -> Result<(), Rejection> {
        self.remaining = self
            .remaining
            .checked_sub(1)
            .ok_or_else(|| crate::fail("RESOURCE_LIMIT", Location::default()))?;
        Ok(())
    }
    fn new_line(&mut self, byte: usize) -> Result<(), Rejection> {
        self.lines
            .try_reserve(1)
            .map_err(|_| crate::fail("RESOURCE_LIMIT", Location::default()))?;
        self.lines.push(vec![byte]);
        Ok(())
    }
    fn build(source: &str, remaining: usize) -> Result<Self, Rejection> {
        let mut result = Self {
            lines: Vec::new(),
            remaining,
        };
        result.new_line(0)?;
        let mut chars = source.char_indices().peekable();
        while let Some((byte, ch)) = chars.next() {
            result.charge()?;
            let mut after = byte + ch.len_utf8();
            if ch == '\r' || ch == '\n' {
                if ch == '\r' && chars.peek().is_some_and(|(_, c)| *c == '\n') {
                    let (byte, _) = chars.next().ok_or_else(|| {
                        crate::fail("SOURCE_COORDINATE_UNQUALIFIED", Location::default())
                    })?;
                    result.charge()?;
                    after = byte + 1;
                }
                result.new_line(after)?;
            } else {
                let line = result.lines.last_mut().ok_or_else(|| {
                    crate::fail("SOURCE_COORDINATE_UNQUALIFIED", Location::default())
                })?;
                line.try_reserve(1)
                    .map_err(|_| crate::fail("RESOURCE_LIMIT", Location::default()))?;
                line.push(after);
            }
        }
        Ok(result)
    }
    fn byte(&mut self, point: Location) -> Result<usize, Rejection> {
        self.charge()?;
        point
            .line
            .checked_sub(1)
            .and_then(|line| self.lines.get(line))
            .and_then(|line| {
                point
                    .column
                    .checked_sub(1)
                    .and_then(|column| line.get(column))
            })
            .copied()
            .ok_or_else(|| crate::fail("SOURCE_COORDINATE_UNQUALIFIED", point))
    }
}
pub fn source_scalars(
    backend: Backend,
    source: &str,
    limits: Limits,
) -> Result<Vec<SourceScalar>, Rejection> {
    source_scalars_with_work(backend, source, limits).map(|(rows, _)| rows)
}

/// Gate failures retain their actual markers. Conversion spends only unconsumed
/// parser work; missing coordinates/budget never become fabricated byte spans.
pub(crate) fn rejection_origins(
    source: &str,
    rejection: &Rejection,
) -> (
    Option<crate::document::Origin>,
    Option<crate::document::Origin>,
) {
    let bias = if source.starts_with('\u{feff}') { 3 } else { 0 };
    let Ok(mut coordinates) = Coordinates::build(&source[bias..], rejection.remaining_work) else {
        return (None, None);
    };
    let mut convert = |start: Location, end: Option<Location>| {
        let start_byte = coordinates.byte(start).ok()?.checked_add(bias)?;
        let end_byte = match end {
            Some(point) => Some(coordinates.byte(point).ok()?.checked_add(bias)?),
            None => None,
        };
        if !source.is_char_boundary(start_byte)
            || end_byte.is_some_and(|end| end < start_byte || !source.is_char_boundary(end))
        {
            return None;
        }
        Some(crate::document::Origin {
            start: Some(start_byte),
            end: end_byte,
            line: start.line,
            column: start.column,
            form: if end_byte.is_some() {
                "CANDIDATE_RANGE"
            } else {
                "POINT_ONLY"
            },
        })
    };
    let at = convert(rejection.at, rejection.end);
    let first = rejection
        .first
        .and_then(|point| convert(point, rejection.first_end.as_deref().copied()));
    (at, first)
}
pub fn source_scalars_with_work(
    backend: Backend,
    source: &str,
    limits: Limits,
) -> Result<(Vec<SourceScalar>, usize), Rejection> {
    let mut rows = Vec::new();
    let report = inspect_capture(backend, source, limits, Some(&mut rows))?;
    let bom_bytes = if source.starts_with('\u{feff}') { 3 } else { 0 };
    let mut coordinates = Coordinates::build(&source[bom_bytes..], limits.work - report.work_used)?;
    let mut output = Vec::new();
    for raw in rows {
        output
            .try_reserve(1)
            .map_err(|_| crate::fail("RESOURCE_LIMIT", raw.start))?;
        if raw.value.is_empty() && raw.style == "Plain" {
            output.push(SourceScalar {
                raw,
                start_byte: None,
                end_byte: None,
                form: "IMPLICIT_NO_TOKEN",
            });
            continue;
        }
        let start_byte = coordinates.byte(raw.start)? + bom_bytes;
        let end_byte = raw
            .end
            .map(|point| coordinates.byte(point).map(|byte| byte + bom_bytes))
            .transpose()?;
        if end_byte.is_some_and(|end| end < start_byte || end > source.len())
            || !source.is_char_boundary(start_byte)
            || end_byte.is_some_and(|end| !source.is_char_boundary(end))
        {
            return Err(crate::fail("SOURCE_COORDINATE_UNQUALIFIED", raw.start));
        }
        if end_byte.is_none() {
            return Err(crate::fail("SOURCE_COORDINATE_UNQUALIFIED", raw.start));
        }
        let form = "CANDIDATE_RANGE";
        output.push(SourceScalar {
            raw,
            start_byte: Some(start_byte),
            end_byte,
            form,
        });
    }
    Ok((output, coordinates.remaining))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn limits() -> Limits {
        Limits {
            bytes: 4096,
            depth: 64,
            events: 1024,
            key_bytes: 1024,
            scalar_bytes: 1048576,
            work: 100000,
        }
    }
    #[test]
    fn rejection_coordinates_cannot_refill_exhausted_parser_work() {
        let source = "key: first\nkey: second\n";
        let mut rejection = crate::inspect(Backend::Saphyr, source, limits()).unwrap_err();
        assert_eq!(rejection.code, "YAML_DUPLICATE_KEY");
        let (at, first) = rejection_origins(source, &rejection);
        assert!(at.is_some() && first.is_some());
        rejection.remaining_work = 0;
        let (at, first) = rejection_origins(source, &rejection);
        assert!(at.is_none() && first.is_none());
    }
    #[test]
    fn coordinate_phase_cannot_receive_a_second_work_allowance() {
        {
            let backend = Backend::Saphyr;
            let mut limit = limits();
            let report = crate::inspect(backend, "key: value\n", limit).unwrap();
            limit.work = report.work_used;
            assert_eq!(
                source_scalars(backend, "key: value\n", limit)
                    .unwrap_err()
                    .code,
                "RESOURCE_LIMIT"
            );
        }
    }
    #[test]
    fn invalid_or_out_of_source_coordinates_never_become_byte_offsets() {
        let mut coordinates = Coordinates::build("é\r\nx\n", 100).unwrap();
        for point in [
            Location {
                index: 0,
                line: 0,
                column: 1,
            },
            Location {
                index: 0,
                line: 1,
                column: 3,
            },
            Location {
                index: 0,
                line: 9,
                column: 1,
            },
        ] {
            assert_eq!(
                coordinates.byte(point).unwrap_err().code,
                "SOURCE_COORDINATE_UNQUALIFIED"
            );
        }
        assert_eq!(
            coordinates
                .byte(Location {
                    index: 999,
                    line: 2,
                    column: 1
                })
                .unwrap(),
            4
        );
    }
}
