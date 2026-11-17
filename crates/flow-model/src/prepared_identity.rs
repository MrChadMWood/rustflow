//! Native eligibility for a finite prepared-callable subset.
//!
//! This recognizes syntax, not Python equivalence. Unsupported syntax retains
//! the opaque entry-AST contract. No Python callback supplies the decision.
use crate::{Error, Limits, identity, prepared_project};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

pub const KIND: &str = "PYTHON_PREPARED_MODULE_CLOSURE_V1";

#[derive(Debug, PartialEq)]
enum Token<'a> {
    Name(&'a str),
    Integer(&'a str),
    String,
    Punctuation(u8),
}

struct Line<'a> {
    indent: usize,
    tokens: Vec<Token<'a>>,
}

// No continuations, string prefixes, non-ASCII identifiers, tabs or multiline
// literals. Escapes inside ordinary strings are opaque data, never executable.
fn lines(source: &str, limit: usize) -> Option<Vec<Line<'_>>> {
    let mut result = Vec::new();
    let mut remaining = limit;
    for line in source.split('\n') {
        let bytes = line.as_bytes();
        let indent = bytes.iter().take_while(|b| **b == b' ').count();
        let mut i = indent;
        let mut tokens = Vec::new();
        while i < bytes.len() {
            let start = i;
            let byte = bytes[i];
            i += 1;
            let token = match byte {
                b' ' => continue,
                b'#' => break,
                b'a'..=b'z' | b'A'..=b'Z' | b'_' => {
                    while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_')
                    {
                        i += 1;
                    }
                    Token::Name(&line[start..i])
                }
                b'0'..=b'9' => {
                    while i < bytes.len() && bytes[i].is_ascii_digit() {
                        i += 1;
                    }
                    Token::Integer(&line[start..i])
                }
                b'\'' | b'"' => {
                    let triple = bytes.get(i..i + 2) == Some(&[byte, byte]);
                    if triple {
                        i += 2;
                    }
                    loop {
                        let next = *bytes.get(i)?;
                        i += 1;
                        if next == b'\\' {
                            bytes.get(i)?;
                            i += 1;
                        } else if next == byte {
                            if !triple {
                                break;
                            }
                            if bytes.get(i..i + 2) == Some(&[byte, byte]) {
                                i += 2;
                                break;
                            }
                        }
                    }
                    Token::String
                }
                b'(' | b')' | b',' | b':' | b'=' | b'@' | b'+' | b'-' | b'*' | b'.' => {
                    Token::Punctuation(byte)
                }
                _ => return None,
            };
            remaining = remaining.checked_sub(1)?;
            tokens.push(token);
        }
        if !tokens.is_empty() {
            result.push(Line { indent, tokens });
        }
    }
    Some(result)
}

struct Cursor<'a, 'b> {
    tokens: &'b [Token<'a>],
    index: usize,
}

impl<'a, 'b> Cursor<'a, 'b> {
    fn new(tokens: &'b [Token<'a>]) -> Self {
        Self { tokens, index: 0 }
    }

    fn take(&mut self, token: Token<'_>) -> bool {
        if self.tokens.get(self.index) == Some(&token) {
            self.index += 1;
            true
        } else {
            false
        }
    }

    fn name(&mut self) -> Option<&'a str> {
        match self.tokens.get(self.index)? {
            Token::Name(name) if !name.starts_with('_') => {
                self.index += 1;
                Some(name)
            }
            _ => None,
        }
    }

    fn literal(&mut self) -> bool {
        match self.tokens.get(self.index) {
            Some(Token::Integer(_) | Token::String | Token::Name("True" | "False" | "None")) => {
                self.index += 1;
                true
            }
            _ => false,
        }
    }

    fn end(&self) -> bool {
        self.index == self.tokens.len()
    }
}

fn module_functions(source: &str, limit: usize) -> Option<BTreeSet<String>> {
    let lines = lines(source, limit)?;
    let mut index = usize::from(
        lines
            .first()
            .is_some_and(|line| line.indent == 0 && line.tokens == [Token::String]),
    );
    let import = lines.get(index)?;
    if import.indent != 0
        || import.tokens
            != [
                Token::Name("from"),
                Token::Name("flow_sdk"),
                Token::Name("import"),
                Token::Name("task"),
            ]
    {
        return None;
    }
    index += 1;
    let mut functions = BTreeSet::new();
    while index < lines.len() {
        let decorator = lines.get(index)?;
        if decorator.indent != 0
            || decorator.tokens != [Token::Punctuation(b'@'), Token::Name("task")]
        {
            return None;
        }
        let declaration = lines.get(index + 1)?;
        if declaration.indent != 0 {
            return None;
        }
        let mut cursor = Cursor::new(&declaration.tokens);
        if !cursor.take(Token::Name("def")) {
            return None;
        }
        let name = cursor.name()?;
        if name == "task"
            || !functions.insert(name.to_owned())
            || !cursor.take(Token::Punctuation(b'('))
        {
            return None;
        }
        let mut parameters = BTreeSet::new();
        if !cursor.take(Token::Punctuation(b')')) {
            loop {
                let parameter = cursor.name()?;
                if !parameters.insert(parameter) {
                    return None;
                }
                if cursor.take(Token::Punctuation(b'=')) && !cursor.literal() {
                    return None;
                }
                if cursor.take(Token::Punctuation(b')')) {
                    break;
                }
                if !cursor.take(Token::Punctuation(b',')) {
                    return None;
                }
            }
        }
        if !cursor.take(Token::Punctuation(b':')) || !cursor.end() {
            return None;
        }
        let body = lines.get(index + 2)?;
        if body.indent != 4 {
            return None;
        }
        let mut cursor = Cursor::new(&body.tokens);
        if !cursor.take(Token::Name("return")) {
            return None;
        }
        loop {
            if !cursor.literal() && !parameters.contains(cursor.name()?) {
                return None;
            }
            if cursor.end() {
                break;
            }
            if !(cursor.take(Token::Punctuation(b'+'))
                || cursor.take(Token::Punctuation(b'-'))
                || cursor.take(Token::Punctuation(b'*')))
            {
                return None;
            }
        }
        index += 3;
    }
    (!functions.is_empty()).then_some(functions)
}

fn entry_is_declarative(
    source: &str,
    modules: &BTreeMap<String, BTreeSet<String>>,
    limit: usize,
) -> bool {
    let Some(lines) = lines(source, limit) else {
        return false;
    };
    let mut imports = BTreeSet::new();
    let mut locals = BTreeSet::new();
    let mut graph = None;
    let mut dag = false;
    for line in lines {
        let mut cursor = Cursor::new(&line.tokens);
        if graph.is_none() {
            if line.indent != 0 {
                return false;
            }
            if cursor.take(Token::Name("from")) {
                let Some(module) = cursor.name() else {
                    return false;
                };
                if !cursor.take(Token::Name("import")) {
                    return false;
                }
                if module == "flow_sdk" {
                    if dag || !cursor.take(Token::Name("DAG")) || !cursor.end() {
                        return false;
                    }
                    dag = true;
                } else {
                    let Some(functions) = modules.get(module) else {
                        return false;
                    };
                    loop {
                        let Some(name) = cursor.name() else {
                            return false;
                        };
                        if name == "DAG"
                            || !functions.contains(name)
                            || !imports.insert(name.to_owned())
                        {
                            return false;
                        }
                        if cursor.end() {
                            break;
                        }
                        if !cursor.take(Token::Punctuation(b',')) {
                            return false;
                        }
                    }
                }
            } else {
                if !dag
                    || !cursor.take(Token::Name("with"))
                    || !cursor.take(Token::Name("DAG"))
                    || !cursor.take(Token::Punctuation(b'('))
                    || !cursor.take(Token::String)
                    || !cursor.take(Token::Punctuation(b')'))
                    || !cursor.take(Token::Name("as"))
                {
                    return false;
                }
                let Some(name) = cursor.name() else {
                    return false;
                };
                if name == "DAG"
                    || imports.contains(name)
                    || !cursor.take(Token::Punctuation(b':'))
                    || !cursor.end()
                {
                    return false;
                }
                graph = Some(name.to_owned());
            }
        } else {
            if line.indent != 4 {
                return false;
            }
            let Some(mut name) = cursor.name() else {
                return false;
            };
            let assigned = if cursor.take(Token::Punctuation(b'=')) {
                if name == "DAG"
                    || graph.as_deref() == Some(name)
                    || imports.contains(name)
                    || locals.contains(name)
                {
                    return false;
                }
                let assigned = name.to_owned();
                let Some(function) = cursor.name() else {
                    return false;
                };
                name = function;
                Some(assigned)
            } else {
                None
            };
            if !imports.contains(name) || !cursor.take(Token::Punctuation(b'(')) {
                return false;
            }
            if !cursor.take(Token::Punctuation(b')')) {
                loop {
                    if matches!(cursor.tokens.get(cursor.index), Some(Token::Name(_)))
                        && cursor.tokens.get(cursor.index + 1) == Some(&Token::Punctuation(b'='))
                    {
                        if cursor.name().is_none() {
                            return false;
                        }
                        cursor.index += 1;
                    }
                    if !cursor.literal() && !cursor.name().is_some_and(|name| locals.contains(name))
                    {
                        return false;
                    }
                    if cursor.take(Token::Punctuation(b')')) {
                        break;
                    }
                    if !cursor.take(Token::Punctuation(b',')) {
                        return false;
                    }
                }
            }
            if !cursor.end() {
                return false;
            }
            if let Some(name) = assigned {
                locals.insert(name);
            }
        }
    }
    graph.is_some()
}

fn entry_is_yaml_lowering(source: &str, limit: usize) -> bool {
    // Only the SDK's data-only lowering template. Every string is a literal;
    // neither original YAML nor JSON text is evaluated as Python. No registry,
    // distribution, resource, custom builder or validator is eligible below.
    let template = "_RUSTFLOW_YAML_SOURCE = 'data'\nimport json as _json\nfrom flow_sdk import definition_from_manifest as _lower\n_MANIFEST = _json.loads('data')\ndef build_definition(context):\n    return _lower(_MANIFEST, context)\n";
    let (Some(actual), Some(expected)) = (lines(source, limit), lines(template, limit)) else {
        return false;
    };
    actual.len() == expected.len()
        && actual
            .iter()
            .zip(expected)
            .all(|(a, b)| a.indent == b.indent && a.tokens == b.tokens)
}

/// Derive only from native-checked retained bytes. `None` selects the unchanged
/// legacy descriptor rather than rejecting an otherwise supported project.
pub fn derive(source: &str, interpreter: &Value, limits: Limits) -> Result<Option<Value>, Error> {
    if !source
        .splitn(3, '\n')
        .nth(2)
        .is_some_and(|entry| entry.starts_with("# rustflow-semantic-module-identity/1\n"))
    {
        return Ok(None);
    }
    let Some(manifest) = prepared_project::parse(source, limits)? else {
        return Ok(None);
    };
    if manifest["schema_version"] != 1
        || manifest["distributions"]
            .as_array()
            .is_none_or(|items| !items.is_empty())
        || manifest["resources"]
            .as_array()
            .is_none_or(|items| !items.is_empty())
    {
        return Ok(None);
    }
    let mut modules = BTreeMap::new();
    let mut callables = Vec::new();
    for module in manifest["modules"]
        .as_array()
        .ok_or(Error("INVALID_PREPARED_PROJECT"))?
    {
        let name = module["name"]
            .as_str()
            .ok_or(Error("INVALID_PREPARED_MODULE"))?;
        if name.contains('.') || name.starts_with('_') || module["package"] != 0 {
            return Ok(None);
        }
        let Some(functions) = module_functions(
            module["source"]
                .as_str()
                .ok_or(Error("INVALID_PREPARED_MODULE"))?,
            limits.nodes,
        ) else {
            return Ok(None);
        };
        for function in &functions {
            callables.push(json!({"module":name,"qualname":format!("{function}.__wrapped__")}));
        }
        modules.insert(name.to_owned(), functions);
    }
    let entry = source
        .splitn(3, '\n')
        .nth(2)
        .ok_or(Error("INVALID_PREPARED_PROJECT"))?;
    if modules.is_empty()
        || !(entry_is_declarative(entry, &modules, limits.nodes)
            || entry_is_yaml_lowering(entry, limits.nodes))
    {
        return Ok(None);
    }
    Ok(Some(
        json!({"kind":KIND,"version":1,"interpreter_identity":interpreter,"closure_digest":identity::blob_digest(&identity::canonical(&manifest, limits)?),"callables":callables}),
    ))
}

/// Revalidate the exact closure and entry eligibility; an alleged successor can
/// never fall back to legacy. Call before accepting a new descriptor and again
/// against retained captures before worker permission.
pub fn verify(source: &str, descriptor: &Value, limits: Limits) -> Result<(), Error> {
    if descriptor["kind"] != KIND {
        return Ok(());
    }
    let expected = derive(source, &descriptor["interpreter_identity"], limits)?;
    if expected.as_ref() != Some(descriptor) {
        return Err(Error("IMPLEMENTATION_BINDING_MISMATCH"));
    }
    Ok(())
}

pub fn verify_callable(descriptor: &Value, callable: &Value) -> Result<(), Error> {
    if descriptor["kind"] == KIND
        && !descriptor["callables"]
            .as_array()
            .is_some_and(|items| items.contains(callable))
    {
        return Err(Error("IMPLEMENTATION_BINDING_MISMATCH"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const MODULE: &str = include_str!("../../../tests/fixtures/minimal/identity_tasks.py");
    const ENTRY: &str = "from flow_sdk import DAG\nfrom identity_tasks import a_seed, b_extra, c_finish\nwith DAG('identity') as graph:\n    a = a_seed(value=1)\n    b = b_extra()\n    c_finish(a, b)\n";

    #[test]
    fn finite_module_closure_and_declaration_order() {
        let functions = module_functions(MODULE, 1000).unwrap();
        let modules = BTreeMap::from([("identity_tasks".to_owned(), functions)]);
        assert!(entry_is_declarative(ENTRY, &modules, 1000));
        assert!(entry_is_declarative(
            &ENTRY.replace(
                "    a = a_seed(value=1)\n    b = b_extra()",
                "    b = b_extra()\n    a = a_seed(value=1)"
            ),
            &modules,
            1000
        ));
        assert!(!entry_is_declarative(ENTRY, &modules, 1));
        for mutation in [
            "import os\n",
            "a_seed.__wrapped__.__defaults__ = (2,)\n",
            "identity_tasks.shared = 4\n",
            "DAG = a_seed\n",
            "graph = a_seed()\n",
        ] {
            assert!(
                !entry_is_declarative(&format!("{mutation}{ENTRY}"), &modules, 1000),
                "{mutation}"
            );
        }
        for mutation in ["shared = 3\n", "import os\n", "task = lambda x: x\n"] {
            assert!(module_functions(&format!("{mutation}{MODULE}"), 1000).is_none());
        }
        for replacement in [
            "return shared",
            "return value.real",
            "return globals()",
            "return value[0]",
            "return f'{value}'",
        ] {
            assert!(
                module_functions(&MODULE.replace("return value", replacement), 1000).is_none(),
                "{replacement}"
            );
        }
        assert!(module_functions(&MODULE.replace("@task", "@custom"), 1000).is_none());
        assert!(module_functions(&MODULE.replace("value=1", "value=make()"), 1000).is_none());
        assert!(
            module_functions(&MODULE.replace("return value", "return value + 1"), 1000).is_some()
        );
    }

    #[test]
    fn yaml_template_is_data_only_and_complete() {
        let entry = "_RUSTFLOW_YAML_SOURCE = 'yaml\\n'\nimport json as _json\nfrom flow_sdk import definition_from_manifest as _lower\n_MANIFEST = _json.loads('{}')\ndef build_definition(context):\n    return _lower(_MANIFEST, context)\n";
        assert!(entry_is_yaml_lowering(entry, 1000));
        for changed in [
            format!("{entry}import os\n"),
            entry.replace("'{}'", "open('file').read()"),
            entry.replace("'yaml\\n'", "f'{mutate()}'"),
            entry.replace("return _lower", "return mutate"),
        ] {
            assert!(!entry_is_yaml_lowering(&changed, 1000));
        }
    }
}
