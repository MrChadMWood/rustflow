//! The rows of an expansion: what a producer's result must be, and the row
//! a child runs with.
//!
//! A producer returns a JSON array of `{"key": TEXT, "inputs": {NAME:
//! VALUE}}`: one row per child, each with exactly the template's inputs.
//! The worker checks the rows before it reports the expansion, so the
//! engine seals only children that can run; a child receives the values of
//! its own row, byte for byte as the producer encoded them.

use flow_engine::expansion::{self, Expanded};
use serde::Deserialize;
use serde_json::value::RawValue;
use std::collections::BTreeMap;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Row<'a> {
    key: String,
    #[serde(borrow)]
    inputs: BTreeMap<String, &'a RawValue>,
}

fn rows<'a>(value: &'a [u8], inputs: &[String]) -> Result<Vec<Row<'a>>, &'static str> {
    let rows: Vec<Row<'a>> = serde_json::from_slice(value).map_err(|_| {
        "the result is not a JSON list of rows, each {\"key\": TEXT, \"inputs\": {NAME: VALUE}}"
    })?;
    if rows.iter().any(|row| !row.inputs.keys().eq(inputs.iter())) {
        return Err("a row's inputs are not exactly the parameters of the child");
    }
    Ok(rows)
}

/// The expansion `value` (a producer's encoded JSON result) declares for
/// `template`, or why it declares none.
pub fn expanded(template: &str, value: &[u8], inputs: &[String]) -> Result<Expanded, &'static str> {
    let rows = rows(value, inputs)?;
    if rows
        .iter()
        .any(|row| expansion::canonical_key(&row.key).is_none())
    {
        return Err("a row's key is empty or longer than 256 bytes");
    }
    Expanded::of(template, rows.into_iter().map(|row| row.key))
        .ok_or("two rows have the same key after Unicode normalization")
}

/// The encoded inputs of the row of `value` that `child` (a child of
/// `template`) was sealed for.
pub fn row(
    template: &str,
    child: &str,
    value: &[u8],
    inputs: &[String],
) -> Option<BTreeMap<String, Vec<u8>>> {
    let row = rows(value, inputs).ok()?.into_iter().find(|row| {
        expansion::canonical_key(&row.key)
            .is_some_and(|key| expansion::child_task(template, &key) == child)
    })?;
    Some(
        row.inputs
            .into_iter()
            .map(|(name, value)| (name, value.get().as_bytes().to_vec()))
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(inputs: &[&str]) -> Vec<String> {
        inputs.iter().map(|name| (*name).to_owned()).collect()
    }

    #[test]
    fn rows_expand_by_normalized_key_and_a_child_reads_its_own_row() {
        let inputs = names(&["n", "text"]);
        let value = br#"[{"key":"b","inputs":{"text":"x","n":1.50}},{"inputs":{"n":18446744073709551617,"text":"y"},"key":"e\u0301"}]"#;
        let found = expanded("leaf", value, &inputs).unwrap();
        assert_eq!(found.template, "leaf");
        assert_eq!(found.keys, ["b", "\u{e9}"]);
        // Values reach the child as the producer wrote them.
        let child = expansion::child_task("leaf", "\u{e9}");
        let accented = row("leaf", &child, value, &inputs).unwrap();
        assert_eq!(accented["n"], b"18446744073709551617");
        assert_eq!(accented["text"], br#""y""#);
        let other = row_of(value, &inputs, "b");
        assert_eq!(other["n"], b"1.50");
        assert!(row("leaf", &expansion::child_task("leaf", "c"), value, &inputs).is_none());
    }

    fn row_of(value: &[u8], inputs: &[String], key: &str) -> BTreeMap<String, Vec<u8>> {
        row("leaf", &expansion::child_task("leaf", key), value, inputs).unwrap()
    }

    #[test]
    fn results_that_are_not_rows_of_the_template_expand_nothing() {
        let inputs = names(&["text"]);
        for value in [
            &br#"{"key":"a","inputs":{"text":"x"}}"#[..],
            br#"[{"key":"a"}]"#,
            br#"[{"key":1,"inputs":{"text":"x"}}]"#,
            br#"[{"key":"a","inputs":{"text":"x"},"extra":1}]"#,
            br#"[{"key":"a","inputs":{}}]"#,
            br#"[{"key":"a","inputs":{"text":"x","other":1}}]"#,
            br#"[{"key":"","inputs":{"text":"x"}}]"#,
            br#"[{"key":"\u00e9","inputs":{"text":"x"}},{"key":"e\u0301","inputs":{"text":"y"}}]"#,
            b"\x80",
        ] {
            assert!(expanded("leaf", value, &inputs).is_err(), "{value:?}");
        }
        assert_eq!(expanded("leaf", b"[]", &inputs).unwrap().keys.len(), 0);
    }
}
