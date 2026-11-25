//! Declared output-set and complete proposal admission. File presence is only a
//! candidate marker: physical verification/acceptance remains parent authority.
use crate::json::{FieldRead, indexed_matches as equals_read};
use crate::{Error, Limits, definition, identity, scalar_output, value};
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[cfg(test)]
#[path = "task_output/completion_body_scalar_result_tests.rs"]
mod completion_body_scalar_result_tests;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Codec {
    Scalar,
    File,
}
impl Codec {
    fn name(self) -> &'static str {
        match self {
            Self::Scalar => "json",
            Self::File => "file",
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct Port {
    codec: Codec,
    optional: bool,
}

/// Parsed once before proposal validation; duplicate port names are invalid.
#[derive(Debug)]
pub struct DeclaredOutputSet<'a> {
    ports: BTreeMap<&'a str, Port>,
}

/// Explicit semantic state, not an artifact capability or a reusable ResultRef.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum OutputSlot<'a> {
    Absent,
    Scalar(&'a Value),
    FilePending,
}

/// Constructible only after every declared slot and aggregate bound is checked.
#[derive(Debug)]
pub struct OutputSlotSet<'a> {
    succeeded: bool,
    slots: BTreeMap<String, OutputSlot<'a>>,
}

#[derive(Clone, Copy, Debug)]
pub enum ReadOutputSlot<'a> {
    Absent,
    Scalar(FieldRead<'a>),
    FilePending,
}

#[derive(Debug)]
pub struct ReadOutputSlotSet<'a> {
    succeeded: bool,
    slots: BTreeMap<String, ReadOutputSlot<'a>>,
}

/// Owned canonical Result DATA, not a producer proof or publication authority.
/// The retained SOURCE envelope bounds deliberately differ from the caller's
/// CURRENT payload/schema bounds: the native whole-record gate still runs later.
#[derive(Debug)]
pub struct EncodedInlineResult {
    bytes: Vec<u8>,
    source_limits: Limits,
}

impl EncodedInlineResult {
    pub fn source_read(&self) -> Result<FieldRead<'_>, Error> {
        FieldRead::canonical(&self.bytes, self.source_limits)
    }

    pub fn into_owned(self) -> Result<Value, Error> {
        crate::json::parse(&self.bytes, self.source_limits)
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }
}

impl<'a> ReadOutputSlotSet<'a> {
    pub fn succeeded(&self) -> bool {
        self.succeeded
    }
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.slots.keys().map(String::as_str)
    }
    pub fn slot(&self, name: &str) -> Option<ReadOutputSlot<'a>> {
        self.slots.get(name).copied()
    }
    /// Construct a native Result from one already validated scalar slot. Only
    /// that selected scalar becomes owned; file candidates still need native
    /// verification and absent slots do not create Results.
    pub fn inline_result(&self, name: &str, limits: Limits) -> Result<Option<Value>, Error> {
        if !self.succeeded {
            return Err(Error("FAILED_TASK_OUTPUT"));
        }
        let value = match self.slot(name).ok_or(Error("UNKNOWN_OUTPUT_REFERENCE"))? {
            ReadOutputSlot::Absent => return Ok(None),
            ReadOutputSlot::FilePending => return Err(Error("FILE_OUTPUT_VERIFICATION_REQUIRED")),
            ReadOutputSlot::Scalar(value) => value,
        };
        result_from_scalar(value, limits)
    }
    /// Keep the selected scalar encoded through native preflight. All portable
    /// CURRENT constructor gates still precede any caller's native slot proof.
    pub fn inline_result_encoding(
        &self,
        name: &str,
        limits: Limits,
    ) -> Result<Option<EncodedInlineResult>, Error> {
        if !self.succeeded {
            return Err(Error("FAILED_TASK_OUTPUT"));
        }
        let value = match self.slot(name).ok_or(Error("UNKNOWN_OUTPUT_REFERENCE"))? {
            ReadOutputSlot::Absent => return Ok(None),
            ReadOutputSlot::FilePending => return Err(Error("FILE_OUTPUT_VERIFICATION_REQUIRED")),
            ReadOutputSlot::Scalar(value) => value,
        };
        encoded_result_from_scalar(value, limits).map(Some)
    }
    pub(crate) fn into_owned_view(self) -> Result<OutputSlotSet<'a>, Error> {
        let mut slots = BTreeMap::new();
        for (name, slot) in self.slots {
            let slot = match slot {
                ReadOutputSlot::Absent => OutputSlot::Absent,
                ReadOutputSlot::FilePending => OutputSlot::FilePending,
                ReadOutputSlot::Scalar(read) => {
                    OutputSlot::Scalar(read.as_value().ok_or(Error("INVALID_OUTPUT_SLOT"))?)
                }
            };
            slots.insert(name, slot);
        }
        Ok(OutputSlotSet {
            succeeded: self.succeeded,
            slots,
        })
    }
}

fn required_read<'a>(
    read: Option<FieldRead<'a>>,
    error: &'static str,
) -> Result<FieldRead<'a>, Error> {
    read.ok_or(Error(error))
}
fn exact_read(read: FieldRead<'_>, fields: &[&str], error: &'static str) -> Result<(), Error> {
    if read.object_len()?.is_none() {
        return Err(Error(error));
    }
    read.exact_fields(fields)
}

fn parse_port(port: &Value) -> Result<(&str, Port), Error> {
    value::exact_fields(
        port.as_object()
            .ok_or(Error("UNSUPPORTED_OUTPUT_CONTRACT"))?,
        &[
            "name",
            "optional",
            "codec",
            "codec_version",
            "schema_id",
            "managed",
        ],
    )?;
    let name = port["name"]
        .as_str()
        .ok_or(Error("UNSUPPORTED_OUTPUT_CONTRACT"))?;
    if name.is_empty()
        || name.len() > 1024
        || !name.is_ascii()
        || matches!(name, "." | "..")
        || name
            .bytes()
            .any(|b| b < 32 || b == 127 || b == b'/' || b == b'\\')
        || port["codec_version"] != "1"
        || !port["schema_id"].is_null()
        || port["managed"] != true
    {
        return Err(Error("UNSUPPORTED_OUTPUT_CONTRACT"));
    }
    let optional = port["optional"]
        .as_bool()
        .ok_or(Error("UNSUPPORTED_OUTPUT_CONTRACT"))?;
    let codec = match port["codec"].as_str() {
        Some("json") => Codec::Scalar,
        Some("file") => Codec::File,
        _ => return Err(Error("UNSUPPORTED_OUTPUT_CONTRACT")),
    };
    Ok((name, Port { codec, optional }))
}

pub(crate) fn single_scalar_contract(outputs: &Value) -> Result<(), Error> {
    let ports = outputs
        .as_array()
        .filter(|ports| ports.len() == 1)
        .ok_or(Error("UNSUPPORTED_OUTPUT_CONTRACT"))?;
    let (_, port) = parse_port(&ports[0]).map_err(|_| Error("UNSUPPORTED_OUTPUT_CONTRACT"))?;
    if port.codec != Codec::Scalar {
        return Err(Error("UNSUPPORTED_OUTPUT_CONTRACT"));
    }
    Ok(())
}

impl<'a> DeclaredOutputSet<'a> {
    pub fn parse(outputs: &'a Value, max_slots: usize, limits: Limits) -> Result<Self, Error> {
        Self::parse_with_meter(outputs, max_slots, limits, &mut |_| Ok(()))
    }

    pub(crate) fn parse_with_meter(
        outputs: &'a Value,
        max_slots: usize,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        identity::canonical_with_meter(outputs, limits, charge)?;
        let entries = outputs
            .as_array()
            .ok_or(Error("UNSUPPORTED_OUTPUT_CONTRACT"))?;
        if entries.len() > max_slots {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut ports = BTreeMap::new();
        for entry in entries {
            charge(32)?;
            if let Some(name) = entry["name"].as_str() {
                charge(name.len())?;
            }
            let (name, port) = parse_port(entry)?;
            charge(
                (name.len() + 1)
                    .checked_mul(ports.len() + 2)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            if ports.insert(name, port).is_some() {
                return Err(Error("DUPLICATE_OUTPUT_PORT"));
            }
        }
        Ok(Self { ports })
    }

    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.ports.keys().copied()
    }
    pub fn codec(&self, name: &str) -> Option<&'static str> {
        self.ports.get(name).map(|port| port.codec.name())
    }

    /// The caller validates the independently bound worker envelope first.
    /// No result identity is created until this whole-set check has succeeded.
    pub fn propose<'p>(
        &self,
        fields: &'p Value,
        limits: Limits,
        inline_bytes: usize,
    ) -> Result<OutputSlotSet<'p>, Error> {
        self.propose_read(FieldRead::Value(fields), limits, inline_bytes)?
            .into_owned_view()
    }

    pub fn propose_read<'p>(
        &self,
        fields: FieldRead<'p>,
        limits: Limits,
        inline_bytes: usize,
    ) -> Result<ReadOutputSlotSet<'p>, Error> {
        self.propose_read_with_meter(fields, limits, inline_bytes, &mut |_| Ok(()))
    }

    pub(crate) fn propose_with_meter<'p>(
        &self,
        fields: &'p Value,
        limits: Limits,
        inline_bytes: usize,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<OutputSlotSet<'p>, Error> {
        let slots =
            self.propose_read_with_meter(FieldRead::Value(fields), limits, inline_bytes, charge)?;
        // The owned-view adapter moves names but builds a second borrowed-slot map.
        for name in slots.names() {
            charge(
                (name.len() + 1)
                    .checked_mul(slots.slots.len() + 1)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
        }
        slots.into_owned_view()
    }

    fn propose_read_with_meter<'p>(
        &self,
        fields: FieldRead<'p>,
        limits: Limits,
        inline_bytes: usize,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<ReadOutputSlotSet<'p>, Error> {
        charge(64)?; // Fixed envelope/field alternatives below.
        let expected = if fields.member("failure")?.is_some() {
            if let Some(value) = fields.as_value().and_then(|v| v.get("failure")) {
                identity::admit_value_copy(value, charge)?;
            }
            crate::task_failure::TaskFailureDiagnostic::parse_read(fields)?;
            &[
                "outcome",
                "output_slots",
                "effect_intent_ids",
                "diagnostic_id",
                "failure",
            ][..]
        } else {
            &[
                "outcome",
                "output_slots",
                "effect_intent_ids",
                "diagnostic_id",
            ][..]
        };
        if let Some(value) = fields.as_value() {
            identity::canonical_with_meter(value, limits, charge)?;
        } else {
            fields.canonical_bytes(limits)?;
        }
        exact_read(fields, expected, "INVALID_TASK_COMPLETION")?;
        if !equals_read(
            fields.member("effect_intent_ids")?,
            &json!({"tag":"list","items":[]}),
        )? || !equals_read(fields.member("diagnostic_id")?, &json!({"tag":"null"}))?
        {
            return Err(Error("UNSUPPORTED_TASK_COMPLETION"));
        }
        let succeeded = if equals_read(
            fields.member("outcome")?,
            &json!({"tag":"text","value":"SUCCEEDED"}),
        )? {
            true
        } else if equals_read(
            fields.member("outcome")?,
            &json!({"tag":"text","value":"FAILED"}),
        )? {
            false
        } else {
            return Err(Error("INVALID_TASK_COMPLETION"));
        };
        let proposed = required_read(fields.member("output_slots")?, "INVALID_OUTPUT_SLOT")?;
        exact_read(proposed, &["tag", "items"], "INVALID_OUTPUT_SLOT")?;
        if !equals_read(proposed.member("tag")?, &json!("list"))? {
            return Err(Error("INVALID_OUTPUT_SLOT"));
        }
        let items = required_read(proposed.member("items")?, "INVALID_OUTPUT_SLOT")?;
        let item_count = items.array_len()?.ok_or(Error("INVALID_OUTPUT_SLOT"))?;
        if !succeeded {
            if item_count != 0 {
                return Err(Error("FAILED_TASK_OUTPUT"));
            }
            return Ok(ReadOutputSlotSet {
                succeeded: false,
                slots: BTreeMap::new(),
            });
        }
        if item_count < self.ports.len() {
            return Err(Error("MISSING_REQUIRED_OUTPUT"));
        }
        if item_count > self.ports.len() {
            return Err(Error("INVALID_OUTPUT_SLOT"));
        }
        let mut slots = BTreeMap::new();
        let mut total_inline = 0usize;
        items.visit_array(&mut |_, item| {
            charge(64)?; // Fixed slot grammar and six scalar field comparisons.
            exact_read(item, &["tag", "entries"], "INVALID_OUTPUT_SLOT")?;
            if !equals_read(item.member("tag")?, &json!("map"))? {
                return Err(Error("INVALID_OUTPUT_SLOT"));
            }
            let entry = required_read(item.member("entries")?, "INVALID_OUTPUT_SLOT")?;
            let name = required_read(
                entry.path(&["output_name", "value"])?,
                "INVALID_OUTPUT_SLOT",
            )?
            .text(Error("INVALID_OUTPUT_SLOT"))?;
            charge(
                (name.len() + 1)
                    .checked_mul(self.ports.len() + item_count + 2)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            let port = self
                .ports
                .get(name.as_ref())
                .ok_or(Error("OUTPUT_SLOT_CONTRACT_MISMATCH"))?;
            if slots.contains_key(name.as_ref()) {
                return Err(Error("DUPLICATE_OUTPUT_SLOT"));
            }
            let absent = equals_read(
                entry.member("presence")?,
                &json!({"tag":"text","value":"ABSENT"}),
            )?;
            let expected: &[&str] = if absent || port.codec == Codec::File {
                &[
                    "output_name",
                    "presence",
                    "codec",
                    "codec_version",
                    "schema_id",
                ]
            } else {
                &[
                    "output_name",
                    "presence",
                    "codec",
                    "codec_version",
                    "schema_id",
                    "value",
                ]
            };
            exact_read(entry, expected, "INVALID_OUTPUT_SLOT")?;
            for (field, text) in [
                ("output_name", name.as_ref()),
                ("presence", if absent { "ABSENT" } else { "PRESENT" }),
                ("codec", port.codec.name()),
                ("codec_version", "1"),
            ] {
                if !equals_read(entry.member(field)?, &json!({"tag":"text","value":text}))? {
                    return Err(Error("OUTPUT_SLOT_CONTRACT_MISMATCH"));
                }
            }
            if !equals_read(entry.member("schema_id")?, &json!({"tag":"null"}))? {
                return Err(Error("OUTPUT_SLOT_CONTRACT_MISMATCH"));
            }
            let slot = if absent {
                if !port.optional {
                    return Err(Error("MISSING_REQUIRED_OUTPUT"));
                }
                ReadOutputSlot::Absent
            } else if port.codec == Codec::File {
                ReadOutputSlot::FilePending
            } else {
                let scalar_limits = Limits {
                    bytes: limits.bytes.min(inline_bytes),
                    ..limits
                };
                let scalar = required_read(entry.member("value")?, "INVALID_OUTPUT_SLOT")?;
                let count = if let Some(value) = scalar.as_value() {
                    value::validate_with_meter(value, scalar_limits, charge)?;
                    identity::canonical_with_meter(value, scalar_limits, charge)?.len()
                } else {
                    value::validate_read(scalar, scalar_limits)?;
                    scalar.canonical_bytes(scalar_limits)?.len()
                };
                total_inline = total_inline
                    .checked_add(count)
                    .filter(|n| *n <= inline_bytes)
                    .ok_or(Error("RESOURCE_LIMIT"))?;
                ReadOutputSlot::Scalar(scalar)
            };
            slots.insert(name.into_owned(), slot);
            Ok(())
        })?;
        if slots.len() != self.ports.len() {
            return Err(Error("MISSING_REQUIRED_OUTPUT"));
        }
        Ok(ReadOutputSlotSet {
            succeeded: true,
            slots,
        })
    }
}

impl<'a> OutputSlotSet<'a> {
    pub fn succeeded(&self) -> bool {
        self.succeeded
    }
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.slots.keys().map(String::as_str)
    }
    pub fn slot(&self, name: &str) -> Option<OutputSlot<'a>> {
        self.slots.get(name).copied()
    }
    pub fn inline_result(&self, name: &str, limits: Limits) -> Result<Option<Value>, Error> {
        if !self.succeeded {
            return Err(Error("FAILED_TASK_OUTPUT"));
        }
        let value = match self.slot(name).ok_or(Error("UNKNOWN_OUTPUT_REFERENCE"))? {
            OutputSlot::Absent => return Ok(None),
            OutputSlot::FilePending => return Err(Error("FILE_OUTPUT_VERIFICATION_REQUIRED")),
            OutputSlot::Scalar(value) => value,
        };
        result_from_scalar(FieldRead::Value(value), limits)
    }

    pub(crate) fn inline_result_with_meter(
        &self,
        name: &str,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Option<Value>, Error> {
        charge(
            (name.len() + 1)
                .checked_mul(self.slots.len() + 1)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        if !self.succeeded {
            return Err(Error("FAILED_TASK_OUTPUT"));
        }
        let value = match self.slot(name).ok_or(Error("UNKNOWN_OUTPUT_REFERENCE"))? {
            OutputSlot::Absent => return Ok(None),
            OutputSlot::FilePending => return Err(Error("FILE_OUTPUT_VERIFICATION_REQUIRED")),
            OutputSlot::Scalar(value) => value,
        };
        result_from_scalar_with_meter(FieldRead::Value(value), limits, charge)
    }
}

fn result_from_scalar(value: FieldRead<'_>, limits: Limits) -> Result<Option<Value>, Error> {
    result_from_scalar_with_meter(value, limits, &mut |_| Ok(()))
}

fn result_from_scalar_with_meter(
    value: FieldRead<'_>,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Option<Value>, Error> {
    let count = if let Some(value) = value.as_value() {
        identity::canonical_with_meter(value, limits, charge)?.len()
    } else {
        value.canonical_bytes(limits)?.len()
    };
    charge(256)?; // Fixed Result payload/envelope keys, counters and identifier.
    if let Some(value) = value.as_value() {
        identity::admit_value_copy(value, charge)?;
    }
    // The only candidate owner created here is the selected validated scalar,
    // at the original payload-copy position after the CURRENT encoder gate.
    let payload = Value::Object(serde_json::Map::from_iter([
        ("codec".into(), json!("json")),
        ("codec_version".into(), json!("1")),
        ("schema_id".into(), Value::Null),
        ("value".into(), value.selected_scalar_owner()?),
        ("blob_digest".into(), Value::Null),
        ("byte_count".into(), json!(count.to_string())),
    ]));
    let record_id = identity::content_id_with_meter("result", &payload, limits, charge)?;
    // Move the native payload rather than serializing a second scalar owner.
    let record = Value::Object(serde_json::Map::from_iter([
        ("schema_version".into(), json!(1)),
        ("record_type".into(), json!("result")),
        ("record_id".into(), Value::String(record_id)),
        ("payload".into(), payload),
    ]));
    definition::validate_shape_with_meter(&record, "result", limits, charge)?;
    Ok(Some(record))
}

fn encoded_result_from_scalar(
    value: FieldRead<'_>,
    limits: Limits,
) -> Result<EncodedInlineResult, Error> {
    // The original scalar encoder/count gate, before constructing the payload.
    let scalar = value.canonical_bytes(limits)?;
    let prefix = format!(
        "{{\"blob_digest\":null,\"byte_count\":\"{}\",\"codec\":\"json\",\"codec_version\":\"1\",\"schema_id\":null,\"value\":",
        scalar.len()
    );
    let payload_len = prefix
        .len()
        .checked_add(scalar.len())
        .and_then(|n| n.checked_add(1))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    // Pre-growth byte admission at the original payload encoder position. The
    // scalar is already structurally canonical; no earlier data error is hidden.
    if payload_len > limits.bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut payload = Vec::with_capacity(payload_len);
    payload.extend_from_slice(prefix.as_bytes());
    payload.extend_from_slice(&scalar);
    payload.push(b'}');
    // This is exactly the original CURRENT payload canonical/content-id gate.
    let payload = identity::CanonicalValue::from_canonical_bytes(payload, limits)?;
    let record_id = payload.content_id("result")?;
    let suffix =
        format!(",\"record_id\":\"{record_id}\",\"record_type\":\"result\",\"schema_version\":1}}");
    let record_len = b"{\"payload\":"
        .len()
        .checked_add(payload.as_bytes().len())
        .and_then(|n| n.checked_add(suffix.len()))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let mut bytes = Vec::with_capacity(record_len);
    bytes.extend_from_slice(b"{\"payload\":");
    bytes.extend_from_slice(payload.as_bytes());
    bytes.extend_from_slice(suffix.as_bytes());
    drop(payload);
    drop(scalar);
    // SOURCE admits the composed envelope, not a new CURRENT record encoder
    // gate. Wrapping adds four value nodes, one depth and the actual header
    // bytes. Saturating the node bound cannot reject a representable input.
    // Valid slots came through propose_read's complete <=64-depth completion;
    // that envelope has more nesting than this Result, so capping SOURCE at 64
    // loses no selected slot even when CURRENT payload depth is already 64.
    let source_limits = Limits {
        bytes: record_len,
        nodes: limits.nodes.saturating_add(4),
        depth: (limits.depth + 1).min(64),
        ..limits
    };
    let result = EncodedInlineResult {
        bytes,
        source_limits,
    };
    definition::validate_result_shape_read(result.source_read()?, limits)?;
    Ok(result)
}

pub fn is_file(outputs: &Value) -> bool {
    outputs
        == &json!([{"name":"result","optional":false,"codec":"file","codec_version":"1","schema_id":null,"managed":true}])
}
pub fn validate_contract(outputs: &Value) -> Result<(), Error> {
    let entries = outputs
        .as_array()
        .ok_or(Error("UNSUPPORTED_OUTPUT_CONTRACT"))?;
    let mut names = std::collections::BTreeSet::new();
    for entry in entries {
        let (name, _) = parse_port(entry).map_err(|_| Error("UNSUPPORTED_OUTPUT_CONTRACT"))?;
        if !names.insert(name) {
            return Err(Error("DUPLICATE_OUTPUT_PORT"));
        }
    }
    Ok(())
}

pub fn validate_runtime_contract(outputs: &Value) -> Result<(), Error> {
    validate_contract(outputs)?;
    Ok(())
}

pub fn file_names(outputs: &Value) -> Result<Vec<&str>, Error> {
    validate_contract(outputs)?;
    let mut names = outputs
        .as_array()
        .ok_or(Error("UNSUPPORTED_OUTPUT_CONTRACT"))?
        .iter()
        .filter(|port| port["codec"] == "file")
        .map(|port| {
            port["name"]
                .as_str()
                .ok_or(Error("UNSUPPORTED_OUTPUT_CONTRACT"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    names.sort_unstable();
    Ok(names)
}
pub fn file_limit(outputs: &Value, resources: &Value) -> Result<Option<u64>, Error> {
    file_limit_for_count(file_names(outputs)?.len(), resources)
}

pub(crate) fn file_names_and_limit<'a>(
    outputs: &'a Value,
    resources: &Value,
) -> Result<(Vec<&'a str>, Option<u64>), Error> {
    let names = file_names(outputs)?;
    let limit = file_limit_for_count(names.len(), resources)?;
    Ok((names, limit))
}

fn file_limit_for_count(count: usize, resources: &Value) -> Result<Option<u64>, Error> {
    if count == 0 {
        return Ok(None);
    }
    let aggregate = crate::worker::unsigned(
        resources["staging_bytes"]
            .as_str()
            .ok_or(Error("INVALID_FILE_SIZE_LIMIT"))?,
    )?;
    let count = u64::try_from(count).map_err(|_| Error("RESOURCE_LIMIT"))?;
    if aggregate == 0 || aggregate % count != 0 || aggregate / count > i64::MAX as u64 {
        return Err(Error("INVALID_FILE_SIZE_LIMIT"));
    }
    Ok(Some(aggregate / count))
}
pub fn validate_proposal(
    fields: &Value,
    outputs: &Value,
    decorated: bool,
    limits: Limits,
    inline: usize,
) -> Result<(), Error> {
    validate_proposal_read(FieldRead::Value(fields), outputs, decorated, limits, inline)
}

pub fn validate_proposal_read(
    fields: FieldRead<'_>,
    outputs: &Value,
    decorated: bool,
    limits: Limits,
    inline: usize,
) -> Result<(), Error> {
    if !decorated {
        scalar_output::proposal_result_read(fields, outputs, decorated, limits, inline)?;
        return Ok(());
    }
    validate_contract(outputs)?;
    let declared = DeclaredOutputSet::parse(outputs, limits.nodes, limits)?;
    declared
        .propose_read(fields, limits, inline)
        .map_err(|error| {
            if !is_file(outputs)
                || error == Error("INVALID_TASK_COMPLETION")
                || error == Error("RESOURCE_LIMIT")
            {
                error
            } else {
                Error("INVALID_OUTPUT_SLOT")
            }
        })?;
    Ok(())
}
/// Restrictive credential compatibility mode, before envelope/result digests.
/// Reporting data needs a separate credential-use contract, never an arity bypass.
pub fn validate_restrictive_secret_completion(
    envelope: &Value,
    outputs: &Value,
) -> Result<(), Error> {
    validate_restrictive_secret_completion_read(FieldRead::Value(envelope), outputs)
}

pub fn validate_restrictive_secret_completion_read(
    envelope: FieldRead<'_>,
    outputs: &Value,
) -> Result<(), Error> {
    single_scalar_contract(outputs).map_err(|_| Error("SECRET_OUTPUT_REFUSED"))?;
    if !equals_read(envelope.member("type")?, &json!("COMPLETION_PROPOSED"))? {
        return Err(Error("SECRET_OUTPUT_REFUSED"));
    }
    let fields = required_read(
        envelope.path(&["payload", "entries"])?,
        "SECRET_OUTPUT_REFUSED",
    )?;
    let succeeded = equals_read(
        fields.member("outcome")?,
        &json!({"tag":"text","value":"SUCCEEDED"}),
    )?;
    let items = if succeeded {
        json!([{"tag":"map","entries":{"output_name":{"tag":"text","value":outputs[0]["name"]},"presence":{"tag":"text","value":"PRESENT"},
            "codec":{"tag":"text","value":"json"},"codec_version":{"tag":"text","value":"1"},"schema_id":{"tag":"null"},"value":{"tag":"null"}}}])
    } else if equals_read(
        fields.member("outcome")?,
        &json!({"tag":"text","value":"FAILED"}),
    )? {
        json!([])
    } else {
        return Err(Error("SECRET_OUTPUT_REFUSED"));
    };
    let has_failure = fields.member("failure")?.is_some();
    if has_failure {
        let failure = crate::task_failure::TaskFailureDiagnostic::parse_read(fields)?
            .ok_or(Error("SECRET_OUTPUT_REFUSED"))?;
        if failure.kind() != "PRIVATE_EXCEPTION_SUPPRESSED" {
            return Err(Error("SECRET_OUTPUT_REFUSED"));
        }
    }
    // Compare the closed shape and fixed literals, leaving the already parsed
    // failure borrowed rather than cloning it into an expected payload.
    let payload = required_read(envelope.member("payload")?, "SECRET_OUTPUT_REFUSED")?;
    let expected_fields: &[&str] = if has_failure {
        &[
            "outcome",
            "output_slots",
            "effect_intent_ids",
            "diagnostic_id",
            "failure",
        ]
    } else {
        &[
            "outcome",
            "output_slots",
            "effect_intent_ids",
            "diagnostic_id",
        ]
    };
    if payload.object_len()? != Some(2)
        || !equals_read(payload.member("tag")?, &json!("map"))?
        || fields.object_len()? != Some(expected_fields.len())
        || !equals_read(
            fields.member("output_slots")?,
            &json!({"tag":"list","items":items}),
        )?
        || !equals_read(
            fields.member("effect_intent_ids")?,
            &json!({"tag":"list","items":[]}),
        )?
        || !equals_read(fields.member("diagnostic_id")?, &json!({"tag":"null"}))?
    {
        return Err(Error("SECRET_OUTPUT_REFUSED"));
    }
    Ok(())
}
pub fn file_result(digest: &str, count: u64, limits: Limits) -> Result<Value, Error> {
    let payload = json!({"codec":"file","codec_version":"1","schema_id":null,"value":null,"blob_digest":digest,"byte_count":count.to_string()});
    let record = json!({"schema_version":1,"record_type":"result","record_id":identity::content_id("result",&payload,limits)?,"payload":payload});
    definition::validate_shape(&record, "result", limits)?;
    Ok(record)
}
