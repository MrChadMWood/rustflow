//! Raw counterpart of `validate_run_intent`; selections are syntax, not authority.
use crate::{Error, Limits, asset, identity, json, worker};
use std::{collections::BTreeSet, ops::Range};

const INVALID: Error = Error("INVALID_COMMAND_INTENT");

struct Object<'raw, const N: usize> {
    raw: &'raw [u8],
    fields: [Option<Range<usize>>; N],
}

impl<'raw, const N: usize> Object<'raw, N> {
    fn parse(raw: &'raw [u8], limits: Limits, names: [&str; N]) -> Result<Self, Error> {
        let (count, fields) = json::canonical_object_members(raw, limits, names)?;
        if count != fields.iter().filter(|field| field.is_some()).count() {
            return Err(INVALID);
        }
        Ok(Self { raw, fields })
    }

    fn get(&self, index: usize) -> Option<&'raw [u8]> {
        self.fields[index].clone().map(|range| &self.raw[range])
    }

    fn required(&self, index: usize) -> Result<&'raw [u8], Error> {
        self.get(index).ok_or(INVALID)
    }

    fn text(&self, index: usize) -> Result<String, Error> {
        text(self.required(index)?)
    }
}

fn text(raw: &[u8]) -> Result<String, Error> {
    // Only one scalar is decoded. Never deserialize a candidate container.
    serde_json::from_slice::<String>(raw).map_err(|_| INVALID)
}

fn event(id: &str, domain: &str) -> Result<(), Error> {
    if identity::is_event_id(domain, id) {
        Ok(())
    } else {
        Err(INVALID)
    }
}

fn digest(id: &str) -> Result<(), Error> {
    if id.strip_prefix("sha256:").is_some_and(|hex| {
        hex.len() == 64
            && hex
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    }) {
        Ok(())
    } else {
        Err(INVALID)
    }
}

fn identifier(name: &str, exact: bool, limits: Limits) -> Result<(), Error> {
    let normalized = identity::normalized_identifiers(&[name.to_owned()], limits)?;
    if exact && normalized[0] != name {
        Err(INVALID)
    } else {
        Ok(())
    }
}

/// A completely validated run command backed by its original canonical bytes.
///
/// Accepts exactly canonical encodings of values accepted by
/// `task_context::validate_run_intent` at the same limits. Noncanonical encodings
/// are rejected; error categories/order need not match that Value API. No arbitrary
/// subtree is materialized. Only fixed ranges and selected scalar strings survive.
/// This is not native admission, a memory reservation, or a work-budget proof.
pub struct RunIntentRead<'raw> {
    raw: &'raw [u8],
    command_id: String,
}

impl<'raw> RunIntentRead<'raw> {
    pub fn parse(raw: &'raw [u8], limits: Limits) -> Result<Self, Error> {
        let command = Object::parse(
            raw,
            limits,
            [
                "schema_version",
                "command_id",
                "workspace",
                "operation",
                "arguments",
                "profile_id",
                "trust_grants",
                "expected_incarnation",
            ],
        )?;
        if command.required(0)? != b"1" || command.text(3)? != "run" {
            return Err(INVALID);
        }
        let command_id = command.text(1)?;
        event(&command_id, "command")?;
        event(&command.text(2)?, "workspace")?;
        event(&command.text(7)?, "incarnation")?;
        asset::content_ref(&command.text(5)?, "profile")?;
        if command.required(6)? != b"[]" {
            return Err(INVALID);
        }
        let args = Object::parse(
            command.required(4)?,
            limits,
            [
                "construction_id",
                "construction_request_digest",
                "task_path",
                "input_results",
                "input_collections",
                "cleanup_scope_id",
                "workflow_id",
                "partition",
            ],
        )?;
        event(&args.text(0)?, "command")?;
        digest(&args.text(1)?)?;
        for part in args.text(2)?.split('/') {
            identifier(part, true, limits)?;
        }
        if let Some(workflow) = args.get(6) {
            event(&text(workflow)?, "command")?;
        }
        if let Some(scope) = args.get(5) {
            asset::content_ref(&text(scope)?, "contract")?;
            if args.get(6).is_some() || args.get(7).is_some() {
                return Err(INVALID);
            }
        }
        if let Some(partition) = args.get(7) {
            validate_partition(partition, limits)?;
            if args.get(6).is_none() {
                return Err(INVALID);
            }
        }
        // Only the optional cross-map name collision check needs retained keys.
        // Keep no reference values; avoid rescanning all results per collection.
        let mut result_names = BTreeSet::new();
        if let Some(results) = args.get(3) {
            json::visit_canonical_object_members(results, limits, &mut |name, range| {
                // Deliberately normalization-only, as in the original validator.
                identifier(name, false, limits)?;
                let reference = Object::parse(
                    &results[range],
                    limits,
                    ["producer_command_id", "output_name", "result_id"],
                )?;
                event(&reference.text(0)?, "command")?;
                identifier(&reference.text(1)?, false, limits)?;
                asset::content_ref(&reference.text(2)?, "result")?;
                if args.get(4).is_some() {
                    result_names.insert(name.to_owned());
                }
                Ok(())
            })?;
        }
        if let Some(collections) = args.get(4) {
            if args.get(6).is_none() {
                return Err(INVALID);
            }
            json::visit_canonical_object_members(collections, limits, &mut |name, range| {
                identifier(name, true, limits)?;
                if result_names.contains(name) {
                    return Err(INVALID);
                }
                validate_collection(&collections[range], limits)
            })?;
        }
        Ok(Self { raw, command_id })
    }

    pub fn raw(&self) -> &'raw [u8] {
        self.raw
    }
    pub fn command_id(&self) -> &str {
        &self.command_id
    }
}

fn validate_partition(raw: &[u8], limits: Limits) -> Result<(), Error> {
    let fields = Object::parse(
        raw,
        limits,
        ["space_revision_id", "member_index", "time_axis_binding_id"],
    )?;
    asset::content_ref(&fields.text(0)?, "partition_space")?;
    let member: u64 = serde_json::from_slice(fields.required(1)?).map_err(|_| INVALID)?;
    if member >= (1 << 53) || usize::try_from(member).is_err() {
        return Err(INVALID);
    }
    if let Some(time) = fields.get(2) {
        asset::content_ref(&text(time)?, "partition_time_axis")?;
    }
    Ok(())
}

fn validate_collection(raw: &[u8], limits: Limits) -> Result<(), Error> {
    let fields = Object::parse(
        raw,
        limits,
        [
            "kind",
            "producer_command_id",
            "output_name",
            "seal_id",
            "family_sequence",
            "family_digest",
        ],
    )?;
    if fields.text(0)? != "WORKFLOW_EXPANSION_COLLECTION:1" {
        return Err(INVALID);
    }
    event(&fields.text(1)?, "command")?;
    identifier(&fields.text(2)?, true, limits)?;
    asset::content_ref(&fields.text(3)?, "expansion")?;
    let sequence = worker::unsigned(&fields.text(4)?)?;
    if sequence == 0 || i64::try_from(sequence).is_err() {
        return Err(INVALID);
    }
    digest(&fields.text(5)?)
}
