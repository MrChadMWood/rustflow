//! Candidate encoding only. Native copy, owner and dependency proofs stay at
//! their original call sites. No arbitrary candidate subtree becomes a Value.
use super::*;
use std::ops::Range;

/// Complete canonical screening supplies ranges, not record authority. Missing
/// fields remain None; indexed-null compatibility is applied only where the old
/// reader used Value's immutable indexing semantics.
struct Fields<'a, const N: usize> {
    raw: &'a [u8],
    names: [&'static str; N],
    ranges: [Option<Range<usize>>; N],
    count: usize,
}

impl<'a, const N: usize> Fields<'a, N> {
    fn read(
        raw: &'a [u8],
        limits: flow_model::Limits,
        names: [&'static str; N],
    ) -> Result<Self, Error> {
        let (count, ranges) = json::canonical_object_members(raw, limits, names)
            .map_err(|_| Error("CORRUPT_STORE"))?;
        Ok(Self {
            raw,
            names,
            ranges,
            count,
        })
    }

    fn get(&self, name: &str) -> Option<&'a [u8]> {
        self.range(name).map(|range| &self.raw[range])
    }

    fn range(&self, name: &str) -> Option<Range<usize>> {
        self.names
            .iter()
            .position(|field| *field == name)
            .and_then(|index| self.ranges[index].clone())
    }

    fn required(&self, name: &str) -> Result<&'a [u8], Error> {
        self.get(name).ok_or(Error("CORRUPT_STORE"))
    }

    fn closed(&self) -> Result<(), Error> {
        if self.count != N || self.ranges.iter().any(Option::is_none) {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(())
    }
}

fn indexed<'a>(
    raw: Option<&'a [u8]>,
    name: &'static str,
    limits: flow_model::Limits,
) -> Result<Option<&'a [u8]>, Error> {
    match raw {
        Some(raw) if raw.first() == Some(&b'{') => Ok(Fields::read(raw, limits, [name])?.get(name)),
        _ => Ok(None),
    }
}

fn indexed_equal(left: Option<&[u8]>, right: Option<&[u8]>) -> bool {
    // Preserve the old *comparison* of indexed values without turning absence
    // into a stored placeholder or losing presence information in the views.
    match (left, right) {
        (Some(left), Some(right)) => left == right,
        (None, None) => true,
        (Some(raw), None) | (None, Some(raw)) => raw == b"null",
    }
}

fn text(raw: &[u8]) -> Result<String, Error> {
    // Deserialize only a scalar String, never a Value or a candidate container.
    serde_json::from_slice(raw).map_err(|_| Error("CORRUPT_STORE"))
}

/// Call only after the original structural parse window. All candidate bytes
/// are screened, including unselected metadata. The sole callback is the exact
/// old compact_scope debit; no new work allowance or refusal is introduced.
pub(super) fn compact_candidate(
    bytes: &[u8],
    profile: &OperationalProfile,
    id: &str,
    sequence: i64,
    mut charge: impl FnMut(usize) -> Result<(), Error>,
) -> Result<Vec<u8>, Error> {
    let fields = Fields::read(bytes, profile.limits, *FIELDS)?;
    fields.closed()?;
    let command =
        flow_model::task_context::RunIntentRead::parse(fields.required("command")?, profile.limits)
            .map_err(|_| Error("CORRUPT_STORE"))?;
    if text(fields.required("intent_id")?)? != id
        || text(fields.required("command_id")?)? != id
        || command.command_id() != id
        || text(fields.required("request_digest")?)? != identity::blob_digest(command.raw())
        || fields.required("state")? != b"\"ADMITTED\""
        || fields.required("resource_reservation_committed")? != b"true"
        || fields.required("gate_released")? != b"false"
        || fields.required("execution_authorized")? != b"false"
        || text(fields.required("profile_id")?)? != profile.profile_id
        || text(fields.required("committed_sequence")?)? != sequence.to_string()
    {
        return Err(Error("CORRUPT_STORE"));
    }

    let context = fields.required("context")?;
    let scope = indexed(Some(context), "workflow_scope", profile.limits)?;
    let Some(scope) = scope.filter(|scope| *scope != b"null") else {
        return Ok(bytes.to_vec());
    };
    // Match validate_shared_records before selecting compact_scope's IDs. A
    // malformed scope must not be rejected at an earlier invented schema gate.
    for &field in SHARED_WORKFLOW_RECORDS {
        let reference = Fields::read(fields.required(field)?, profile.limits, ["record_id"])?;
        reference.closed()?;
        let record = indexed(Some(scope), field, profile.limits)?;
        let record_id = indexed(record, "record_id", profile.limits)?;
        if !indexed_equal(reference.get("record_id"), record_id) {
            return Err(Error("CORRUPT_STORE"));
        }
    }

    let scope_fields = Fields::read(scope, profile.limits, ["expiry_policy", "plan", "run"])?;
    let mut ids = Vec::with_capacity(SHARED_WORKFLOW_RECORDS.len());
    let mut work = 0usize;
    for &field in SHARED_WORKFLOW_RECORDS {
        let record = scope_fields.required(field)?;
        let id = text(
            indexed(Some(record), "record_id", profile.limits)?.ok_or(Error("CORRUPT_STORE"))?,
        )?;
        work = work
            .checked_add(id.len() + 16)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        ids.push(id);
    }
    charge(work)?;

    let context_range = fields.range("context").ok_or(Error("CORRUPT_STORE"))?;
    let scope_range = Fields::read(context, profile.limits, ["workflow_scope"])?
        .range("workflow_scope")
        .ok_or(Error("CORRUPT_STORE"))?;
    let scope_start = context_range.start + scope_range.start;
    // The canonical order of these three ASCII names is their declared order.
    // Replacing a record by its existing ID member can only shrink encoding.
    let mut compact = Vec::with_capacity(bytes.len());
    let mut cursor = 0;
    for (&field, id) in SHARED_WORKFLOW_RECORDS.iter().zip(ids) {
        let range = scope_fields.range(field).ok_or(Error("CORRUPT_STORE"))?;
        compact.extend_from_slice(&bytes[cursor..scope_start + range.start]);
        compact.extend_from_slice(b"{\"record_id\":");
        serde_json::to_writer(&mut compact, &id).map_err(|_| Error("RESOURCE_LIMIT"))?;
        compact.push(b'}');
        cursor = scope_start + range.end;
    }
    compact.extend_from_slice(&bytes[cursor..]);
    Ok(compact)
}
