//! A passive reading of Python source: where a top-level function is
//! defined, its docstring and its source text, and the module's docstring.
//! Nothing is imported, compiled or run, and no other text of the file is
//! kept.
//!
//! The scanner follows Python's tokenization only as far as it must to find
//! logical lines at column 0: it skips comments, string literals (single,
//! triple, with any prefix) and bracketed continuations, and honors
//! backslash continuations. A source it cannot follow (an unterminated
//! string) yields nothing for that function rather than a guess.

/// Most bytes of a docstring the catalog carries; a longer one is cut at a
/// character boundary and marked.
pub(super) const MAX_DOCSTRING_BYTES: usize = 4096;
const TRUNCATED: &str = " [truncated]";
/// Most bytes of a function's source text an export carries
/// (`generate.source-in-exports`); a longer one is cut at a character
/// boundary and marked.
pub(super) const MAX_SOURCE_BYTES: usize = 32 * 1024;
const SOURCE_TRUNCATED: &str = "\n# [truncated]\n";

/// The last top-level `def NAME` / `async def NAME` of `source`, as Python
/// binds the name: its 1-based line and its docstring.
pub(super) fn function(source: &str, name: &str) -> Option<(u32, Option<String>)> {
    let starts = logical_lines(source.as_bytes());
    let (at, line) = definition(source, &starts, name)?;
    Some((line, docstring(source.as_bytes(), starts[at])))
}

/// The source text of the last top-level `def NAME` / `async def NAME` of
/// `source`: its decorators, header and body, up to the next statement at
/// column 0, without the blank and comment lines that end it; at most
/// [`MAX_SOURCE_BYTES`].
pub(super) fn function_source(source: &str, name: &str) -> Option<String> {
    let starts = logical_lines(source.as_bytes());
    let (at, _) = definition(source, &starts, name)?;
    let mut first = at;
    while first > 0 && source[starts[first - 1]..].starts_with('@') {
        first -= 1;
    }
    let end = starts.get(at + 1).copied().unwrap_or(source.len());
    let mut lines: Vec<&str> = source[starts[first]..end].split_inclusive('\n').collect();
    while lines.last().is_some_and(|line| {
        let text = line.trim_end();
        text.is_empty() || text.starts_with('#')
    }) {
        lines.pop();
    }
    let mut text: String = lines.concat();
    if text.len() > MAX_SOURCE_BYTES {
        let mut cut = MAX_SOURCE_BYTES - SOURCE_TRUNCATED.len();
        while !text.is_char_boundary(cut) {
            cut -= 1;
        }
        text.truncate(cut);
        text.push_str(SOURCE_TRUNCATED);
    }
    Some(text)
}

/// The index in `starts` of the last top-level definition of `name`, and
/// its 1-based line.
fn definition(source: &str, starts: &[usize], name: &str) -> Option<(usize, u32)> {
    let bytes = source.as_bytes();
    let mut found = None;
    for (at, &start) in starts.iter().enumerate() {
        let rest = &source[start..];
        let after = rest
            .strip_prefix("async")
            .filter(|r| r.starts_with([' ', '\t']))
            .map_or(rest, str::trim_start);
        let Some(after) = after
            .strip_prefix("def")
            .filter(|r| r.starts_with([' ', '\t']))
        else {
            continue;
        };
        let after = after.trim_start();
        let ident = after
            .find(|c: char| !(c == '_' || c.is_alphanumeric()))
            .map_or(after, |end| &after[..end]);
        if ident != name {
            continue;
        }
        let line =
            u32::try_from(bytes[..start].iter().filter(|b| **b == b'\n').count() + 1).ok()?;
        found = Some((at, line));
    }
    found
}

/// The docstring of the module `source`: its first statement, when that is
/// a string literal.
pub(super) fn module(source: &str) -> Option<String> {
    statement_string(source.as_bytes(), 0)
}

/// Byte offsets of every logical line that starts at column 0 with code.
fn logical_lines(bytes: &[u8]) -> Vec<usize> {
    let mut starts = Vec::new();
    let mut i = 0;
    let mut depth = 0usize;
    let mut line_start = true;
    while i < bytes.len() {
        if line_start && depth == 0 && !matches!(bytes[i], b' ' | b'\t' | b'\r' | b'\n' | b'#') {
            starts.push(i);
        }
        line_start = false;
        match bytes[i] {
            b'#' => i = skip_comment(bytes, i),
            b'\'' | b'"' => match skip_string(bytes, i) {
                Some(end) => i = end,
                None => return starts,
            },
            b'(' | b'[' | b'{' => {
                depth += 1;
                i += 1;
            }
            b')' | b']' | b'}' => {
                depth = depth.saturating_sub(1);
                i += 1;
            }
            b'\\' => i += 2,
            b'\n' => {
                line_start = true;
                i += 1;
            }
            _ => i += 1,
        }
    }
    starts
}

fn skip_comment(bytes: &[u8], i: usize) -> usize {
    bytes[i..]
        .iter()
        .position(|b| *b == b'\n')
        .map_or(bytes.len(), |n| i + n)
}

/// The end (exclusive) of the string literal whose opening quote is at `i`.
fn skip_string(bytes: &[u8], i: usize) -> Option<usize> {
    let quote = bytes[i];
    let triple = bytes.get(i..i + 3) == Some(&[quote; 3][..]);
    let mut j = if triple { i + 3 } else { i + 1 };
    while j < bytes.len() {
        match bytes[j] {
            b'\\' => j += 2,
            b'\n' if !triple => return None,
            b if b == quote => {
                if !triple {
                    return Some(j + 1);
                }
                if bytes.get(j..j + 3) == Some(&[quote; 3][..]) {
                    return Some(j + 3);
                }
                j += 1;
            }
            _ => j += 1,
        }
    }
    None
}

/// The docstring of the definition whose `def` (or `async`) is at `start`.
fn docstring(bytes: &[u8], start: usize) -> Option<String> {
    // The header ends at the first `:` outside brackets and strings.
    let mut i = start;
    let mut depth = 0usize;
    loop {
        match *bytes.get(i)? {
            b'#' => i = skip_comment(bytes, i),
            b'\'' | b'"' => i = skip_string(bytes, i)?,
            b'(' | b'[' | b'{' => {
                depth += 1;
                i += 1;
            }
            b')' | b']' | b'}' => {
                depth = depth.saturating_sub(1);
                i += 1;
            }
            b'\\' => i += 2,
            b':' if depth == 0 => break,
            _ => i += 1,
        }
    }
    statement_string(bytes, i + 1)
}

/// The docstring the first statement at or after `i` is: on the same line,
/// or the next line with code.
fn statement_string(bytes: &[u8], mut i: usize) -> Option<String> {
    loop {
        match *bytes.get(i)? {
            b' ' | b'\t' | b'\r' | b'\n' | b'\x0c' => i += 1,
            b'#' => i = skip_comment(bytes, i),
            b'\\' if bytes.get(i + 1) == Some(&b'\n') => i += 2,
            _ => break,
        }
    }
    let mut raw = false;
    let mut j = i;
    while let Some(c) = bytes.get(j).filter(|c| c.is_ascii_alphabetic()) {
        match c.to_ascii_lowercase() {
            b'r' => raw = true,
            b'u' => {}
            // Bytes and f-strings are not docstrings.
            _ => return None,
        }
        j += 1;
        if j - i > 2 {
            return None;
        }
    }
    if !matches!(bytes.get(j), Some(b'\'' | b'"')) {
        return None;
    }
    let end = skip_string(bytes, j)?;
    let quote = bytes[j];
    let width = if bytes.get(j..j + 3) == Some(&[quote; 3][..]) {
        3
    } else {
        1
    };
    let body = std::str::from_utf8(&bytes[j + width..end - width]).ok()?;
    let text = if raw { body.to_owned() } else { unescape(body) };
    Some(bounded(cleandoc(&text)))
}

/// The value of a non-raw string literal's body.
fn unescape(body: &str) -> String {
    let mut out = String::with_capacity(body.len());
    let mut chars = body.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        let Some(next) = chars.next() else {
            out.push('\\');
            break;
        };
        let mut hex = |n: usize, out: &mut String, prefix: char| {
            let digits: String = (0..n)
                .filter_map(|_| chars.next_if(char::is_ascii_hexdigit))
                .collect();
            match u32::from_str_radix(&digits, 16)
                .ok()
                .and_then(char::from_u32)
            {
                Some(c) if digits.len() == n => out.push(c),
                _ => {
                    out.push('\\');
                    out.push(prefix);
                    out.push_str(&digits);
                }
            }
        };
        match next {
            '\n' => {}
            '\\' => out.push('\\'),
            '\'' => out.push('\''),
            '"' => out.push('"'),
            'a' => out.push('\x07'),
            'b' => out.push('\x08'),
            'f' => out.push('\x0c'),
            'n' => out.push('\n'),
            'r' => out.push('\r'),
            't' => out.push('\t'),
            'v' => out.push('\x0b'),
            'x' => hex(2, &mut out, 'x'),
            'u' => hex(4, &mut out, 'u'),
            'U' => hex(8, &mut out, 'U'),
            '0'..='7' => {
                let mut value = next.to_digit(8).unwrap_or(0);
                for _ in 0..2 {
                    match chars.next_if(|c| ('0'..='7').contains(c)) {
                        Some(d) => value = value * 8 + d.to_digit(8).unwrap_or(0),
                        None => break,
                    }
                }
                out.extend(char::from_u32(value));
            }
            other => {
                out.push('\\');
                out.push(other);
            }
        }
    }
    out
}

/// `inspect.cleandoc`: tabs expanded, the first line's leading whitespace
/// and the common indentation of the others removed, leading and trailing
/// blank lines dropped.
fn cleandoc(text: &str) -> String {
    let lines: Vec<String> = text.split('\n').map(expand_tabs).collect();
    let margin = lines
        .iter()
        .skip(1)
        .filter(|l| !l.trim().is_empty())
        .map(|l| l.len() - l.trim_start().len())
        .min()
        .unwrap_or(0);
    let mut out: Vec<&str> = Vec::with_capacity(lines.len());
    for (n, line) in lines.iter().enumerate() {
        if n == 0 {
            out.push(line.trim_start());
        } else {
            out.push(line.get(margin..).unwrap_or_else(|| line.trim_start()));
        }
    }
    while out.last().is_some_and(|l| l.trim().is_empty()) {
        out.pop();
    }
    let first = out
        .iter()
        .position(|l| !l.trim().is_empty())
        .unwrap_or(out.len());
    out[first..]
        .iter()
        .map(|l| l.trim_end_matches('\r'))
        .collect::<Vec<_>>()
        .join("\n")
}

fn expand_tabs(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    for c in line.chars() {
        if c == '\t' {
            let pad = 8 - out.chars().count() % 8;
            out.extend(std::iter::repeat_n(' ', pad));
        } else {
            out.push(c);
        }
    }
    out
}

fn bounded(mut text: String) -> String {
    if text.len() > MAX_DOCSTRING_BYTES {
        let mut cut = MAX_DOCSTRING_BYTES - TRUNCATED.len();
        while !text.is_char_boundary(cut) {
            cut -= 1;
        }
        text.truncate(cut);
        text.push_str(TRUNCATED);
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_the_last_top_level_definition_and_its_cleaned_docstring() {
        let source = "\"\"\"Module.\n\ndef extract():\n    not a definition\n\"\"\"\nimport x\n\n\
            @task(retry={\"max_retries\": 2})\ndef extract(\n    a: int = 1,  # ):\n    b=\"):\",\n) -> dict[str, int]:\n    \
            \"\"\"Read the rows.\n\n    Second paragraph,\n      indented.\n    \"\"\"\n    return {}\n\n\
            class C:\n    def extract(self):\n        \"\"\"Method.\"\"\"\n\n\
            async def load(): r'Raw \\n text'\n\n\
            def clean(rows):\n    # a comment\n    'Tab\\there \\x41\\u00e9'\n\n\
            def report():\n    f\"\"\"Not a docstring.\"\"\"\n\n\
            def notify(): pass\n";
        assert_eq!(
            function(source, "extract"),
            Some((
                9,
                Some("Read the rows.\n\nSecond paragraph,\n  indented.".into())
            ))
        );
        assert_eq!(
            function(source, "load"),
            Some((24, Some("Raw \\n text".into())))
        );
        assert_eq!(
            function(source, "clean"),
            Some((26, Some("Tab     here Aé".into())))
        );
        assert_eq!(function(source, "report"), Some((30, None)));
        assert_eq!(function(source, "notify"), Some((33, None)));
        assert_eq!(function(source, "C"), None);
        assert_eq!(function(source, "missing"), None);
        // A later binding of the name is the one Python keeps.
        let twice = "def a():\n    \"\"\"First.\"\"\"\n\ndef a():\n    \"\"\"Second.\"\"\"\n";
        assert_eq!(function(twice, "a"), Some((4, Some("Second.".into()))));
        // An unterminated string stops the scan instead of guessing.
        assert_eq!(function("x = '\ndef a():\n    pass\n", "a"), None);
    }

    #[test]
    fn a_function_source_runs_from_its_decorators_to_the_next_statement() {
        let source = "import x\n\n@task(\n    retry=1,\n)\n@other\ndef load(rows):\n    \"\"\"Load.\"\"\"\n\n\
            # a comment in the body\n    return [\n1]\n\n# before the next one\n\ndef next(): pass\n";
        assert_eq!(
            function_source(source, "load").as_deref(),
            Some(
                "@task(\n    retry=1,\n)\n@other\ndef load(rows):\n    \"\"\"Load.\"\"\"\n\n\
                 # a comment in the body\n    return [\n1]\n"
            )
        );
        assert_eq!(
            function_source(source, "next").as_deref(),
            Some("def next(): pass\n")
        );
        assert_eq!(function_source(source, "missing"), None);
        let long = format!("def a():\n    return '{}'\n", "é".repeat(MAX_SOURCE_BYTES));
        let text = function_source(&long, "a").unwrap();
        assert!(text.len() <= MAX_SOURCE_BYTES && text.ends_with(SOURCE_TRUNCATED));
    }

    #[test]
    fn a_module_docstring_is_its_first_statement() {
        assert_eq!(
            module(
                "#!/usr/bin/env python\n# a comment\n\n\"\"\"Orders.\n\n    Daily.\n\"\"\"\nimport x\n"
            ),
            Some("Orders.\n\nDaily.".into())
        );
        assert_eq!(module("import x\n\"\"\"Not first.\"\"\"\n"), None);
        assert_eq!(module("f'''Not a docstring.'''\n"), None);
        assert_eq!(module(""), None);
    }

    #[test]
    fn a_long_docstring_is_cut_at_a_character_boundary() {
        let doc = "é".repeat(MAX_DOCSTRING_BYTES);
        let source = format!("def a():\n    \"\"\"{doc}\"\"\"\n");
        let (_, text) = function(&source, "a").unwrap();
        let text = text.unwrap();
        assert!(text.len() <= MAX_DOCSTRING_BYTES && text.ends_with(TRUNCATED));
    }
}
