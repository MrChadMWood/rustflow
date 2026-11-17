//! Fixed canonical context selections, never producer or credential authority.
use super::*;
use std::ops::Range;

const REQUIRED: usize = task_context::CONTEXT_REQUIRED_FIELDS.len();
const COUNT: usize = REQUIRED + 3;

fn names() -> [&'static str; COUNT] {
    std::array::from_fn(|index| {
        if index < REQUIRED {
            task_context::CONTEXT_REQUIRED_FIELDS[index]
        } else if index == REQUIRED {
            "expansion_membership"
        } else if index == REQUIRED + 1 {
            "cleanup_scope"
        } else {
            "blueprint_validation"
        }
    })
}

pub(super) struct ContextRead<'a> {
    raw: &'a [u8],
    fields: [Option<Range<usize>>; COUNT],
    limits: flow_model::Limits,
}

impl<'a> ContextRead<'a> {
    /// Apply closure at the original credential consumer, not at admission's
    /// earlier prefix/binding gates. All unselected metadata is validated too.
    pub(super) fn read(raw: &'a [u8], limits: flow_model::Limits) -> Result<Self, Error> {
        let (count, fields) = json::canonical_object_members(raw, limits, names())
            .map_err(|_| Error("CORRUPT_STORE"))?;
        if fields[..REQUIRED].iter().any(Option::is_none)
            || count != fields.iter().filter(|field| field.is_some()).count()
        {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(Self {
            raw,
            fields,
            limits,
        })
    }

    pub(super) fn field(&self, name: &str) -> Result<&'a [u8], Error> {
        names()
            .iter()
            .position(|field| *field == name)
            .and_then(|index| self.fields[index].clone())
            .map(|range| &self.raw[range])
            .ok_or(Error("CORRUPT_STORE"))
    }

    pub(super) fn matches(&self, name: &str, expected: &Value) -> Result<bool, Error> {
        // Only candidate bytes are validated. Encoding expected native data
        // here would add a refusal gate that the original Value equality lacks.
        json::canonical_equals_value(self.field(name)?, expected, self.limits)
            .map_err(|_| Error("CORRUPT_STORE"))
    }
}
