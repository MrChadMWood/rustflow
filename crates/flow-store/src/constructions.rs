//! Grouped trusted-construction outcomes. Pending work never implies safe retry.
use super::*;

fn require_layout_descriptor(
    c: &Connection,
    p: &OperationalProfile,
    descriptor: &Value,
) -> Result<(), Error> {
    if descriptor["kind"] == flow_model::prepared_identity::LAYOUT_KIND
        && !expansion_families::capability(c, p, flow_model::prepared_identity::LAYOUT_CAPABILITY)?
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

pub(super) fn require_layout_environment(
    c: &Connection,
    p: &OperationalProfile,
    record: &Value,
) -> Result<(), Error> {
    let semantic = record["payload"]["preparation"]["entries"]
        .get("prepared_module_layout_v2_digest")
        .is_some()
        || record["payload"]["dependency_files"]
            .as_array()
            .is_some_and(|files| {
                files
                    .iter()
                    .any(|file| file["role"] == "PREPARED_PYTHON_SEMANTIC_CLOSURE_V2")
            });
    if semantic
        && !expansion_families::capability(c, p, flow_model::prepared_identity::LAYOUT_CAPABILITY)?
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

/// Reuse only a completed pure proof within the existing read operation. Every
/// caller has just authenticated the captured bytes. The key also hashes the
/// actual descriptor, so a changed alleged fingerprint cannot borrow a proof.
/// Physical source validation, capability checks and permission remain outside
/// this memo and are never skipped. Errors and pending work are never retained.
pub(super) fn verify_prepared_capture(
    connection: &Connection,
    profile: &OperationalProfile,
    capture: &flow_model::source::CapturedSource,
    descriptor: &Value,
) -> Result<(), Error> {
    let source =
        std::str::from_utf8(capture.bytes()).map_err(|_| Error("INVALID_SOURCE_ENCODING"))?;
    if descriptor["kind"] != flow_model::prepared_identity::LAYOUT_KIND {
        return flow_model::prepared_identity::verify(source, descriptor, profile.limits);
    }
    let encoded = read_operation::native_phase(connection, || {
        identity::CanonicalValue::new_with_meter(descriptor, profile.limits, &mut |units| {
            read_operation::step(connection, units)?;
            // Covers escaped output/Vec capacity, scalar envelopes and sorting
            // scratch before growth. This is a conservative owned-byte envelope,
            // not allocator/RSS equality. It uses the existing operation pool.
            read_operation::native_owned_memory(
                connection,
                units.checked_mul(32).ok_or(Error("RESOURCE_LIMIT"))?,
            )
        })
    })?;
    read_operation::step(connection, encoded.as_bytes().len())?;
    let fingerprint = encoded.content_id("fingerprint")?;
    drop(encoded);
    let key = format!(
        "prepared-layout-v2:{}:{fingerprint}",
        capture.record()["record_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?
    );
    let proof = read_operation::memo(connection, &key, || {
        read_operation::step(
            connection,
            flow_model::prepared_identity::layout_verification_work(source)?,
        )?;
        flow_model::prepared_identity::verify(source, descriptor, profile.limits)?;
        Ok(Some(Value::Bool(true)))
    })?;
    if proof != Some(Value::Bool(true)) {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

#[path = "constructions/read_body.rs"]
mod read_body;

#[cfg(test)]
thread_local! {
    static OWNED_BODY_PARSES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(super) const FIELDS: &[&str] = &[
    "intent_id",
    "command",
    "request_digest",
    "bindings",
    "state",
    "profile_id",
    "incarnation",
    "owner_generation",
    "committed_sequence",
    "definition",
    "source_map",
    "implementation_identity",
    "implementation_descriptor",
    "process_receipt",
    "construction_status",
    "validation",
    "execution_authorized",
];
const INITIAL_FIELDS: &[&str] = &[
    "intent_id",
    "command",
    "request_digest",
    "bindings",
    "state",
    "profile_id",
    "incarnation",
    "owner_generation",
    "committed_sequence",
];

/// Facts, metadata projections and intent receipts bind the logical members by
/// immutable identity. The construction row remains the full verified read view.
pub(super) fn compact_outcome(outcome: &Value) -> Result<Value, Error> {
    let object = outcome.as_object().ok_or(Error("CORRUPT_STORE"))?;
    if outcome["state"] != "COMMITTED" {
        return Err(Error("CORRUPT_STORE"));
    }
    let mut compact = serde_json::Map::new();
    for (key, value) in object {
        if !matches!(
            key.as_str(),
            "definition" | "source_map" | "implementation_descriptor"
        ) {
            compact.insert(key.clone(), value.clone());
        }
    }
    compact.insert(
        "members".into(),
        object!({"format":1,
        "definition":outcome["definition"]["record_id"].as_str().ok_or(Error("CORRUPT_STORE"))?,
        "source_map":outcome["source_map"]["record_id"].as_str().ok_or(Error("CORRUPT_STORE"))?}),
    );
    Ok(Value::Object(compact))
}

/// Workflow-specific immutable reference, not a change to construction receipts.
/// The caller supplies an independently authenticated committed construction.
pub(super) fn workflow_reference(
    outcome: &Value,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Value, Error> {
    require_workflow_committed(json::FieldRead::Value(outcome), charge)?;
    let id = outcome["intent_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let digest = outcome["request_digest"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let sequence = outcome["committed_sequence"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let definition = outcome["definition"]["record_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let source_map = outcome["source_map"]["record_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let work = [id, digest, sequence, definition, source_map]
        .iter()
        .try_fold(256usize, |sum, text| {
            text.len()
                .checked_mul(2)
                .and_then(|n| sum.checked_add(n))
                .ok_or(Error("RESOURCE_LIMIT"))
        })?;
    charge(work)?;
    Ok(
        object!({"format":1,"intent_id":id,"request_digest":digest,"committed_sequence":sequence,
        "members":{"format":1,"definition":definition,"source_map":source_map}}),
    )
}

pub(super) fn require_workflow_committed(
    outcome: json::FieldRead<'_>,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    charge(1)?;
    if let Some(state) = outcome.member("state")?
        && state.is_string()
        && state.text(Error("CORRUPT_STORE"))? == "COMMITTED"
    {
        return Ok(());
    }
    Err(Error("CORRUPT_STORE"))
}

pub(super) fn commit_bytes(
    full: usize,
    compact: usize,
    members: usize,
    state: usize,
) -> Result<usize, Error> {
    compact
        .checked_mul(3)
        .and_then(|n| n.checked_add(full))
        .and_then(|n| n.checked_add(members))
        .and_then(|n| n.checked_add(state))
        .and_then(|n| n.checked_add(64))
        .ok_or(Error("RESOURCE_LIMIT"))
}

fn verify_projection(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    sequence: i64,
    end: Option<i64>,
    expected: &[u8],
) -> Result<(), Error> {
    let meta: Option<(i64,bool,String,Option<i64>)> = c.query_row(
        "SELECT length(body),tombstone=0,body_digest,valid_to FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?1 AND valid_from=?2",
        params![id,sequence],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional().map_err(db_error)?;
    let Some((length, live, digest, valid_to)) = meta else {
        return Err(Error("CORRUPT_STORE"));
    };
    if length < 0
        || length as usize != expected.len()
        || !live
        || valid_to != end
        || digest != identity::blob_digest(expected)
    {
        return Err(Error("CORRUPT_STORE"));
    }
    if length as u64 > p.limits.bytes as u64 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let bytes: Vec<u8> = c.query_row("SELECT body FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?1 AND valid_from=?2",params![id,sequence],|r|r.get(0)).map_err(db_error)?;
    if bytes != expected {
        return Err(Error("CORRUPT_STORE"));
    }
    if end.is_none() {
        let active: i64=c.query_row("SELECT count(*) FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?1 AND valid_to IS NULL",[id],|r|r.get(0)).map_err(db_error)?;
        if active != 1 {
            return Err(Error("CORRUPT_STORE"));
        }
        let covering:i64=c.query_row("SELECT count(*) FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?1 AND valid_from<=?2 AND (valid_to IS NULL OR ?2<valid_to)",params![id,sequence],|r|r.get(0)).map_err(db_error)?;
        if covering != 1 {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    Ok(())
}

pub(super) fn check_namespace(
    connection: &Connection,
    id: &str,
    digest: &str,
) -> Result<(), Error> {
    let found: Option<bool> = connection
        .query_row(
            "SELECT request_digest=?2 FROM constructions WHERE intent_id=?1",
            params![id, digest],
            |r| r.get(0),
        )
        .optional()
        .map_err(db_error)?;
    if found == Some(false) {
        return Err(Error("INTENT_COLLISION"));
    }
    Ok(())
}

const BINDING_FIELDS: [&str; 6] = [
    "source_id",
    "environment_id",
    "approval_id",
    "policy_id",
    "launch_id",
    "launch_request_digest",
];

fn validate_bindings(bindings: &Value) -> Result<(), Error> {
    exact_fields(
        bindings
            .as_object()
            .ok_or(Error("INVALID_CONSTRUCTION_BINDING"))?,
        &BINDING_FIELDS,
    )?;
    validate_binding_ids(|field| bindings[field].as_str())
}

fn validate_binding_ids<'a>(text: impl Fn(&str) -> Option<&'a str>) -> Result<(), Error> {
    for (field, domain, hex_length, kind) in [
        ("source_id", "source_snapshot", 64, "sha256"),
        ("environment_id", "environment", 64, "sha256"),
        ("policy_id", "policy", 64, "sha256"),
        ("approval_id", "approval", 32, "r128"),
        ("launch_id", "command", 32, "r128"),
    ] {
        if !text(field)
            .and_then(|id| id.strip_prefix(&format!("{domain}:{kind}:")))
            .is_some_and(|s| {
                s.len() == hex_length
                    && s.bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
        {
            return Err(Error("INVALID_CONSTRUCTION_BINDING"));
        }
    }
    if !text("launch_request_digest")
        .and_then(|s| s.strip_prefix("sha256:"))
        .is_some_and(|s| {
            s.len() == 64
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
    {
        return Err(Error("INVALID_CONSTRUCTION_BINDING"));
    }
    Ok(())
}

fn check_member(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
    domain: &str,
    payload: &Value,
    group_sequence: i64,
) -> Result<(), Error> {
    let bytes = canonical(payload, profile)?;
    let (length,valid): (i64,bool) = connection.query_row(
        "SELECT length(canonical_body),domain=?2 AND format_major=1 AND body_digest=?3 AND created_sequence BETWEEN 1 AND ?4 FROM records WHERE record_id=?1",
        params![id,domain,identity::blob_digest(&bytes),group_sequence],|r|Ok((r.get(0)?,r.get(1)?))).map_err(db_error)?;
    if !valid || length != bytes.len() as i64 {
        return Err(Error("CORRUPT_STORE"));
    }
    let stored: Vec<u8> = connection
        .query_row(
            "SELECT canonical_body FROM records WHERE record_id=?1",
            [id],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    if stored != bytes {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

pub(super) fn read(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
) -> Result<Option<read_operation::ReadValue>, Error> {
    read_with_pending_check(connection, profile, id, None, None)
}

/// Only workflow initial loading uses this finite same-call continuation. All
/// native INTENDED checks and the original post-load operation check complete
/// before its header/state refusal. Other pending consumers retain the ordinary
/// owned read, and COMMITTED results still require full graph/native validation.
#[cfg(test)]
pub(super) fn read_for_workflow_initial(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
    mut check_pending: impl for<'raw> FnMut(json::FieldRead<'raw>) -> Result<(), Error>,
) -> Result<Option<read_operation::ReadValue>, Error> {
    read_with_pending_check(connection, profile, id, Some(&mut check_pending), None)
}

/// The optional identity is populated only by this call's actual cold native
/// construction verification. Memo/contextual hits intentionally return None.
pub(super) fn read_for_workflow_initial_with_identity(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
    mut check_pending: impl for<'raw> FnMut(json::FieldRead<'raw>) -> Result<(), Error>,
    identity: &mut Option<flow_model::keyed_expansions::ConstructionDefinitionIdentity>,
) -> Result<Option<read_operation::ReadValue>, Error> {
    *identity = None;
    let mut captured = None;
    let read = read_with_pending_check(
        connection,
        profile,
        id,
        Some(&mut check_pending),
        Some(&mut captured),
    )?;
    *identity = captured;
    Ok(read)
}

type PendingInitialCheck<'a> = dyn for<'raw> FnMut(json::FieldRead<'raw>) -> Result<(), Error> + 'a;

fn read_with_pending_check(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
    check_pending: Option<&mut PendingInitialCheck<'_>>,
    identity: Option<&mut Option<flow_model::keyed_expansions::ConstructionDefinitionIdentity>>,
) -> Result<Option<read_operation::ReadValue>, Error> {
    valid_intent(id)?;
    if let Some(proof) = expansion_publication::contextual_construction(connection, profile, id)? {
        return Ok(Some(proof));
    }
    read_operation::memo_prepared(connection, &format!("construction:{id}"), || {
        read_uncached(connection, profile, id, check_pending, identity)
    })
}

/// Writer assembly immediately consumes this complete verified tree. Do not keep
/// a second memo owner that would force an otherwise unnecessary deep copy.
pub(super) fn read_for_persistence(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
) -> Result<Option<read_operation::ReadValue>, Error> {
    read_uncached(connection, profile, id, None, None)
}

fn read_uncached(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
    check_pending: Option<&mut PendingInitialCheck<'_>>,
    identity: Option<&mut Option<flow_model::keyed_expansions::ConstructionDefinitionIdentity>>,
) -> Result<Option<read_operation::ReadValue>, Error> {
    valid_intent(id)?;
    let meta: Option<(i64, i64)> = connection
        .query_row(
            "SELECT length(body),last_sequence FROM constructions WHERE intent_id=?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(db_error)?;
    let latest: Option<i64> = connection.query_row("SELECT sequence FROM facts WHERE entity_id=?1 AND kind IN ('CONSTRUCTION_INTENDED','CONSTRUCTION_COMMITTED') ORDER BY sequence DESC LIMIT 1",[id],|r|r.get(0)).optional().map_err(db_error)?;
    let Some((length, sequence)) = meta else {
        if latest.is_some() {
            return Err(Error("CORRUPT_STORE"));
        }
        return Ok(None);
    };
    if latest != Some(sequence) {
        return Err(Error("CORRUPT_STORE"));
    }
    let cap = profile.limits.bytes;
    let (fact_length,valid): (i64,bool) = connection.query_row(
        "SELECT length(f.canonical_body),l.request_digest IS NOT NULL AND f.incarnation=w.incarnation AND f.owner_generation BETWEEN 1 AND w.generation AND l.last_sequence<=w.last_sequence FROM constructions l JOIN facts f ON f.sequence=l.last_sequence JOIN workspace_header w ON w.singleton=1 WHERE l.intent_id=?1",[id],|r|Ok((r.get(0)?,r.get(1)?))).map_err(db_error)?;
    if length < 0
        || length as u64 > cap as u64
        || fact_length < 0
        || fact_length as u64 > cap as u64
    {
        return Err(Error("RESOURCE_LIMIT"));
    }
    if !valid {
        return Err(Error("CORRUPT_STORE"));
    }
    let (bytes,fact_bytes): (Vec<u8>,Vec<u8>) = connection.query_row("SELECT l.body,f.canonical_body FROM constructions l JOIN facts f ON f.sequence=l.last_sequence WHERE l.intent_id=?1",[id],|r|Ok((r.get(0)?,r.get(1)?))).map_err(db_error)?;
    let byte_digest = identity::blob_digest(&bytes);
    let valid: bool = connection
        .query_row(
            "SELECT body_digest=?2 FROM constructions WHERE intent_id=?1",
            params![id, byte_digest],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    if !valid {
        return Err(Error("CORRUPT_STORE"));
    }
    let structural = read_body::StructuralRoot::inspect(&bytes, profile.limits)?;
    // Passive dimensions of this exact raw body; no second traversal. Attach
    // only to the unchanged parsed owner after every remaining native gate.
    let shape = structural.shape();
    let committed = structural.committed()?;
    let versions:i64=connection.query_row("SELECT count(*) FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?1",[id],|r|r.get(0)).map_err(db_error)?;
    if versions != if committed { 2 } else { 1 } {
        return Err(Error("CORRUPT_STORE"));
    }
    let candidate = structural.close(committed)?.canonical()?;
    candidate.verify_header(profile, id, sequence)?;
    let kind = if committed {
        "CONSTRUCTION_COMMITTED"
    } else {
        "CONSTRUCTION_INTENDED"
    };
    let state = candidate.text("state")?;
    let request_digest = candidate.text("request_digest")?;
    let incarnation = candidate.text("incarnation")?;
    let owner_generation = candidate.text("owner_generation")?;
    let valid: bool = connection.query_row("SELECT l.state=?2 AND l.request_digest=?3 AND f.kind=?4 AND f.incarnation=?5 AND CAST(f.owner_generation AS TEXT)=?6 FROM constructions l JOIN facts f ON f.sequence=l.last_sequence WHERE l.intent_id=?1",
        params![id,state.as_deref(),request_digest.as_deref(),kind,incarnation.as_deref(),owner_generation.as_deref()],|r|r.get(0)).map_err(db_error)?;
    if !valid {
        return Err(Error("CORRUPT_STORE"));
    }
    let stored_bytes = candidate.compact_bytes()?;
    let stored_digest = identity::blob_digest(&stored_bytes);
    let fact_valid: bool = connection
        .query_row(
            "SELECT body_digest=?2 AND entity_id=?3 FROM facts WHERE sequence=?1",
            params![sequence, stored_digest, id],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    if !fact_valid || fact_bytes != stored_bytes.as_ref() {
        return Err(Error("CORRUPT_STORE"));
    }
    verify_projection(connection, profile, id, sequence, None, &stored_bytes)?;
    if !committed && let Some(check_pending) = check_pending {
        // The pending native proof is now complete. Originally memo_prepared
        // checked the operation after owned export, before the workflow caller
        // inspected headers/state. Preserve that check here, not after refusal.
        read_operation::check_pending_construction_handoff(connection)?;
        check_pending(candidate.read())?;
    }
    if committed {
        let receipt_valid: bool = connection.query_row("SELECT operation='commit_construction' AND request_digest=?2 AND receipt_body=?3 AND receipt_digest=?4 AND committed_sequence=?5 AND incarnation=?6 FROM intents WHERE intent_id=?1",
            params![id,request_digest.as_deref(),stored_bytes.as_ref(),stored_digest,sequence,incarnation.as_deref()],|r|r.get(0)).map_err(db_error)?;
        if !receipt_valid
            || !candidate.matches("construction_status", &Value::from("OPAQUE_NONCACHEABLE"))?
            || !candidate.matches("validation", &Value::from("SHAPE_AND_BINDINGS_ONLY"))?
            || !candidate.matches("execution_authorized", &Value::Bool(false))?
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let (count,initial_sequence):(i64,Option<i64>)=connection.query_row("SELECT count(*),min(sequence) FROM facts WHERE entity_id=?1 AND kind='CONSTRUCTION_INTENDED'",[id],|r|Ok((r.get(0)?,r.get(1)?))).map_err(db_error)?;
        let initial_sequence = initial_sequence
            .filter(|n| *n >= 1 && *n < sequence)
            .ok_or(Error("CORRUPT_STORE"))?;
        if count != 1 {
            return Err(Error("CORRUPT_STORE"));
        }
        let initial_bytes = candidate.initial_bytes(initial_sequence)?;
        let valid:bool=connection.query_row("SELECT canonical_body=?2 AND body_digest=?3 AND incarnation=?4 AND CAST(owner_generation AS TEXT)=?5 FROM facts WHERE sequence=?1",params![initial_sequence,initial_bytes,identity::blob_digest(&initial_bytes),incarnation.as_deref(),owner_generation.as_deref()],|r|r.get(0)).map_err(db_error)?;
        if !valid {
            return Err(Error("CORRUPT_STORE"));
        }
        verify_projection(
            connection,
            profile,
            id,
            initial_sequence,
            Some(sequence),
            &initial_bytes,
        )?;
        verify_configuration(
            profile,
            candidate.field("definition"),
            candidate.field("configuration_resolutions"),
        )?;
    }
    // Prefix/native facts/projections/CFG are complete. Release their witnesses
    // and receipt buffers before materializing the owned continuation; none is
    // used by the remaining Definition/output checks. In particular COMMITTED
    // does not need both compact receipt copies live beside the full tree.
    drop((
        candidate,
        state,
        request_digest,
        incarnation,
        owner_generation,
        stored_bytes,
        fact_bytes,
        byte_digest,
        stored_digest,
    ));
    let encoded_bytes = bytes.len();
    // The raw body must still coexist with parsing scratch and the new tree.
    // This lifetime reduction is not the composed pre-growth memory bound.
    #[cfg(test)]
    OWNED_BODY_PARSES.with(|count| count.set(count.get() + 1));
    let body = json::parse(&bytes, profile.limits).map_err(|_| Error("CORRUPT_STORE"))?;
    drop(bytes);
    // The same final Arc allocation as the ordinary read, now before output
    // verification so a positive can bind its exact immutable member.
    let body = std::sync::Arc::new(body);
    if committed {
        if let Some(identity) = identity {
            let positive = verify_outputs_with_identity(
                connection,
                profile,
                &body,
                sequence,
                Some(&body),
                None,
            )?;
            // All native member and remaining output checks completed first.
            *identity = positive;
        } else {
            verify_outputs_after_configuration(connection, profile, &body, sequence, None)?;
        }
    }
    Ok(Some(read_operation::ReadValue::with_shared_logical_shape(
        body,
        encoded_bytes,
        shape,
    )))
}

fn verify_outputs(
    connection: &Connection,
    profile: &OperationalProfile,
    receipt: &Value,
    sequence: i64,
    root: &Root,
) -> Result<(), Error> {
    verify_configuration(
        profile,
        receipt.get("definition").map(json::FieldRead::Value),
        receipt
            .get("configuration_resolutions")
            .map(json::FieldRead::Value),
    )?;
    verify_outputs_after_configuration(connection, profile, receipt, sequence, Some(root))
}

fn verify_configuration(
    profile: &OperationalProfile,
    definition: Option<json::FieldRead<'_>>,
    proofs: Option<json::FieldRead<'_>>,
) -> Result<(), Error> {
    if let Some(proofs) = proofs {
        let work = profile.limit("schema_work")?;
        let payload = definition
            .map(|definition| definition.member("payload"))
            .transpose()?
            .flatten();
        flow_core::task_config::verify_read_optional_payload(payload, proofs, profile.limits, work)
            .map_err(|_| Error("CORRUPT_STORE"))?;
    }
    Ok(())
}

fn verify_outputs_after_configuration(
    connection: &Connection,
    profile: &OperationalProfile,
    receipt: &Value,
    sequence: i64,
    root: Option<&Root>,
) -> Result<(), Error> {
    verify_outputs_with_identity(connection, profile, receipt, sequence, None, root).map(|_| ())
}

pub(super) fn validate_map_members(
    captures: &[flow_model::source::CapturedSource],
    root_id: &Value,
    mapping: &Value,
    profile: &OperationalProfile,
) -> Result<(), Error> {
    let root = captures.first().ok_or(Error("SOURCE_BINDING_MISMATCH"))?;
    if root.record()["record_id"] != *root_id {
        return Err(Error("SOURCE_BINDING_MISMATCH"));
    }
    if captures.len() == 1 {
        return Ok(());
    }
    let manifest = flow_model::prepared_project::parse(
        std::str::from_utf8(root.bytes()).map_err(|_| Error("INVALID_SOURCE_ENCODING"))?,
        profile.limits,
    )?
    .ok_or(Error("SOURCE_BINDING_MISMATCH"))?;
    let records = flow_model::prepared_project::source_records(
        &manifest,
        root.record()["payload"]["capture_policy_id"]
            .as_str()
            .ok_or(Error("INVALID_RECORD"))?,
        profile.limits,
    )?;
    for capture in &captures[1..] {
        if !records.iter().any(|(_, record)| record == capture.record())
            || !mapping["payload"]["entries"]
                .as_array()
                .ok_or(Error("INVALID_RECORD"))?
                .iter()
                .any(|entry| entry["span"]["source_id"] == capture.record()["record_id"])
        {
            return Err(Error("SOURCE_BINDING_MISMATCH"));
        }
    }
    Ok(())
}

fn verify_outputs_with_identity(
    connection: &Connection,
    profile: &OperationalProfile,
    receipt: &Value,
    sequence: i64,
    mut owner: Option<&std::sync::Arc<Value>>,
    root: Option<&Root>,
) -> Result<Option<flow_model::keyed_expansions::ConstructionDefinitionIdentity>, Error> {
    let mut positive = None;
    let definition = &receipt["definition"];
    let mapping = &receipt["source_map"];
    definition::validate_graph(definition, profile).map_err(|_| Error("CORRUPT_STORE"))?;
    partition_domains::time_window::check_definition(connection, profile, &definition["payload"])?;
    asset_pins::definition(
        connection,
        profile,
        sequence.checked_sub(1).ok_or(Error("CORRUPT_STORE"))?,
        &definition["payload"],
    )
    .map_err(|error| match error {
        Error(
            "REGISTERED_ASSET_BINDING_NOT_FOUND"
            | "REGISTERED_ASSET_TARGET_MISMATCH"
            | "CONTEXT_NOT_AT_CUT",
        ) => Error("CORRUPT_STORE"),
        _ => error,
    })?;
    flow_model::source::validate_map(mapping, profile.limits)
        .map_err(|_| Error("CORRUPT_STORE"))?;
    for (record, domain) in [(definition, "definition"), (mapping, "source_map")] {
        let id = record["record_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        let matches = if domain == "definition" && owner.is_some() {
            let (matches, witness) =
                flow_model::keyed_expansions::ConstructionDefinitionIdentity::verify(
                    owner.take().expect("checked construction owner"),
                    profile.limits,
                )?;
            positive = witness;
            matches
        } else {
            identity::content_id(domain, &record["payload"], profile.limits)? == id
        };
        if !matches {
            return Err(Error("CORRUPT_STORE"));
        }
        check_member(
            connection,
            profile,
            id,
            domain,
            &record["payload"],
            sequence,
        )?;
    }
    let implementation = receipt["implementation_identity"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let descriptor = &receipt["implementation_descriptor"];
    if flow_model::prepared_identity::is_semantic(descriptor) {
        require_layout_descriptor(connection, profile, descriptor)?;
        if !expansion_families::capability(
            connection,
            profile,
            crate::storage_format::PREPARED_MODULE_IDENTITY,
        )? {
            return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
        }
    } else {
        exact_fields(
            descriptor.as_object().ok_or(Error("CORRUPT_STORE"))?,
            &["kind", "interpreter_identity", "ast_digest"],
        )
        .map_err(|_| Error("CORRUPT_STORE"))?;
        if !matches!(
            descriptor["kind"].as_str(),
            Some("PYTHON_AST_V1" | "PYTHON_PREPARED_AST_V1" | "PYTHON_PREPARED_AST_V2")
        ) || !descriptor["ast_digest"]
            .as_str()
            .and_then(|s| s.strip_prefix("sha256:"))
            .is_some_and(|s| {
                s.len() == 64
                    && s.bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
        {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    if identity::content_id(
        "fingerprint",
        &receipt["implementation_descriptor"],
        profile.limits,
    )? != implementation
    {
        return Err(Error("CORRUPT_STORE"));
    }
    check_member(
        connection,
        profile,
        implementation,
        "fingerprint",
        &receipt["implementation_descriptor"],
        sequence,
    )?;
    let bindings = &receipt["bindings"];
    if mapping["payload"]["source_snapshot_ids"]
        .as_array()
        .and_then(|ids| ids.first())
        != Some(&bindings["source_id"])
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let generation = receipt["owner_generation"]
        .as_str()
        .and_then(|s| s.parse().ok())
        .ok_or(Error("CORRUPT_STORE"))?;
    let owner = OwnerStamp {
        incarnation: receipt["incarnation"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?
            .to_owned(),
        generation,
    };
    let environment = context_records::read(
        connection,
        profile,
        &owner,
        sequence,
        bindings["environment_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
        context_records::Kind::Environment,
    )?;
    context_records::read(
        connection,
        profile,
        &owner,
        sequence,
        bindings["policy_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
        context_records::Kind::ExecutionPolicy,
    )?;
    if receipt["implementation_descriptor"]["interpreter_identity"]
        != environment["payload"]["interpreter_identity"]
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let source_record = context_records::read(
        connection,
        profile,
        &owner,
        sequence,
        bindings["source_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
        context_records::Kind::SourceSnapshot,
    )?;
    if flow_model::prepared_identity::is_semantic(descriptor) {
        let retained_root = if root.is_none() {
            Some(read_operation::operation_root(connection)?)
        } else {
            None
        };
        let root = root
            .or(retained_root.as_deref())
            .ok_or(Error("INVALID_READ_OPERATION"))?;
        let capture = source_capture::read_bytes(
            root,
            source_record.into_owned(connection)?,
            profile,
            source_capture_budget(profile)?,
        )?;
        verify_prepared_capture(connection, profile, &capture, descriptor)?;
    }
    let process = &receipt["process_receipt"];
    launch::verify_terminal(connection, profile, process)?;
    if process["launch_id"] != bindings["launch_id"]
        || process["request_digest"] != bindings["launch_request_digest"]
        || process["incarnation"] != receipt["incarnation"]
        || process["owner_generation"] != receipt["owner_generation"]
        || process["observed_exit"]["exit_code"] != 0
        || !process["observed_exit"]["signal"].is_null()
        || process["profile_id"] != profile.profile_id
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let implementation_value = Value::String(implementation.to_owned());
    for task in definition["payload"]["tasks"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?
    {
        flow_model::prepared_identity::verify_callable(
            descriptor,
            &object!({
                "module":task["implementation"]["module"],"qualname":task["implementation"]["qualname"]
            }),
        )?;
        if (task["implementation"]["kind"] != "provider_operation"
            && task["implementation"]["source_identity"] != implementation_value)
            || task["implementation"]["environment_id"] != bindings["environment_id"]
            || task["dependency_contract"]["environment_id"] != bindings["environment_id"]
            || task["execution_policy_id"] != bindings["policy_id"]
        {
            return Err(Error("CORRUPT_STORE"));
        }
        if task["implementation"]["kind"] == "provider_operation" {
            flow_model::provider_operation::validate_implementation(
                &task["implementation"],
                profile.limits,
            )
            .map_err(|_| Error("CORRUPT_STORE"))?;
        }
    }
    if definition["payload"]["operational_policy_id"] != bindings["policy_id"] {
        return Err(Error("CORRUPT_STORE"));
    }
    for entry in mapping["payload"]["entries"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?
    {
        if definition["payload"]
            .pointer(
                entry["semantic_pointer"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
            )
            .is_none()
        {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    blueprints::verify_receipt(connection, profile, receipt, sequence, root)?;
    Ok(positive)
}

impl Store<'_> {
    fn construction_owner(&self, expected: &OwnerStamp) -> Result<(), Error> {
        self._owner.verify(&self.root)?;
        if expected != &self.stamp || stamp(&self.connection)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        Ok(())
    }
    pub fn construction_outcome(
        &self,
        intent: &str,
        command: &Value,
    ) -> Result<Option<Value>, Error> {
        self.construction_outcome_shared(intent, command, self.profile)?
            .map(|value| value.into_owned(&self.connection))
            .transpose()
    }

    pub(super) fn construction_outcome_shared(
        &self,
        intent: &str,
        command: &Value,
        profile: &OperationalProfile,
    ) -> Result<Option<read_operation::ReadValue>, Error> {
        self.construction_owner(&self.stamp)?;
        let digest = identity::blob_digest(&canonical(command, profile)?);
        let Some(outcome) = read(&self.connection, profile, intent)? else {
            return Ok(None);
        };
        if outcome["request_digest"] != digest {
            return Err(Error("INTENT_COLLISION"));
        }
        builder_rejections::guard_construction(&self.connection, self.profile, intent)?;
        if outcome["state"] != "COMMITTED" {
            return Err(Error("CONSTRUCTION_UNRESOLVED"));
        }
        self.verify_construction_inputs(&outcome)?;
        Ok(Some(outcome))
    }

    fn verify_construction_inputs(&self, outcome: &Value) -> Result<(), Error> {
        verify_construction_inputs(
            &self.connection,
            &self.root,
            self.profile,
            &self.stamp,
            outcome,
        )
        .map(|_| ())
    }
}

pub(super) fn verify_construction_inputs(
    connection: &Connection,
    root: &Root,
    profile: &OperationalProfile,
    stamp: &OwnerStamp,
    outcome: &Value,
) -> Result<Vec<flow_model::source::CapturedSource>, Error> {
    let bindings = &outcome["bindings"];
    let seq: i64 = outcome["committed_sequence"]
        .as_str()
        .and_then(|s| s.parse().ok())
        .ok_or(Error("CORRUPT_STORE"))?;
    let (approval, approval_receipt, _) = compile_approvals::read_compile_approval(
        connection,
        profile,
        stamp,
        bindings["approval_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )?;
    if approval["payload"]["scope_kind"] != "TRUSTED_COMPILE"
        || approval_receipt["subject"]["environment_id"] != bindings["environment_id"]
        || approval_receipt["subject"]["source_snapshot_ids"] != object!([bindings["source_id"]])
        || approval_receipt["owner_generation"] != outcome["owner_generation"]
        || approval_receipt["committed_sequence"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .is_none_or(|approval_seq| !(1..seq).contains(&approval_seq))
    {
        return Err(Error("CONSTRUCTION_BINDING_MISMATCH"));
    }
    let generation = outcome["owner_generation"]
        .as_str()
        .and_then(|s| s.parse().ok())
        .ok_or(Error("CORRUPT_STORE"))?;
    let owner = OwnerStamp {
        incarnation: outcome["incarnation"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?
            .to_owned(),
        generation,
    };
    if outcome["state"] == "COMMITTED" {
        let captures = source_capture::map_sources(
            connection,
            root,
            profile,
            &owner,
            seq,
            &outcome["source_map"],
        )?;
        validate_map_members(
            &captures,
            &outcome["bindings"]["source_id"],
            &outcome["source_map"],
            profile,
        )?;
        return Ok(captures);
    }
    Ok(Vec::new())
}

impl Store<'_> {
    /// Reserve the construction command before launch. A previous pending
    /// outcome is unresolved; a fresh generation never repeats it implicitly.
    pub fn begin_construction(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        command: &Value,
        bindings: &Value,
    ) -> Result<(), Error> {
        self.construction_owner(expected)?;
        valid_intent(intent)?;
        validate_bindings(bindings)?;
        let digest = identity::blob_digest(&canonical(command, self.profile)?);
        if let Some(prior) = read(&self.connection, self.profile, intent)? {
            if prior["request_digest"] != digest {
                return Err(Error("INTENT_COLLISION"));
            }
            builder_rejections::guard_construction(&self.connection, self.profile, intent)?;
            return Err(Error(if prior["state"] == "COMMITTED" {
                "CONSTRUCTION_ALREADY_FINISHED"
            } else {
                "CONSTRUCTION_UNRESOLVED"
            }));
        }
        if lookup(&self.connection, intent, &digest, self.profile)?.is_some() {
            return Err(Error("INTENT_COLLISION"));
        }
        let scope = object!({"source_snapshot_ids":[bindings["source_id"]],"environment_id":bindings["environment_id"]});
        let cut = self
            .connection
            .query_row(
                "SELECT last_sequence FROM workspace_header WHERE singleton=1",
                [],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        context_records::read(
            &self.connection,
            self.profile,
            &self.stamp,
            cut,
            bindings["policy_id"]
                .as_str()
                .ok_or(Error("INVALID_CONSTRUCTION_BINDING"))?,
            context_records::Kind::ExecutionPolicy,
        )?;
        self.compile_authorization(
            bindings["approval_id"]
                .as_str()
                .ok_or(Error("INVALID_CONSTRUCTION_BINDING"))?,
            &scope,
        )?
        .authorize(&scope)?;
        admit_write(&self.root, &self.connection, self.profile)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if stamp(&tx)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let prior: i64 = tx
            .query_row(
                "SELECT last_sequence FROM workspace_header WHERE singleton=1",
                [],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        let next = prior.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        let body = object!({"intent_id":intent,"command":command,"request_digest":digest,"bindings":bindings,"state":"INTENDED",
            "profile_id":self.profile.profile_id,"incarnation":self.stamp.incarnation,"owner_generation":self.stamp.generation.to_string(),"committed_sequence":next.to_string()});
        append(&tx, self.profile, &self.stamp, next, &body, 0)?;
        let bytes = canonical(&body, self.profile)?;
        tx.execute(
            "INSERT INTO constructions VALUES(?1,?2,'INTENDED',?3,?4,?5)",
            params![intent, digest, bytes, identity::blob_digest(&bytes), next],
        )
        .map_err(db_error)?;
        tx.commit().map_err(db_error)
    }

    /// The runtime supplies a validated proposal and separately observed exit.
    /// All immutable output members and the grouped receipt commit atomically.
    pub fn commit_construction(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        proposal: &Value,
    ) -> Result<Value, Error> {
        // Phase 1: owner, exact proposal/replay and retained input/map/graph/ID
        // proofs. The worker has already stopped; no transaction spans execution.
        self.construction_owner(expected)?;
        let mut fields = vec![
            "definition",
            "source_map",
            "implementation_identity",
            "implementation_descriptor",
            "process_receipt",
        ];
        if let Some(proofs) = proposal.get("configuration_resolutions") {
            fields.push("configuration_resolutions");
            flow_core::task_config::verify(
                &proposal["definition"]["payload"],
                proofs,
                self.profile.limits,
                self.profile.limit("schema_work")?,
            )?;
        }
        exact_fields(
            proposal
                .as_object()
                .ok_or(Error("INVALID_CONSTRUCTION_PROPOSAL"))?,
            &fields,
        )?;
        declared_expansions::require_definition(
            &self.connection,
            self.profile,
            &proposal["definition"],
        )?;
        let outcome =
            read(&self.connection, self.profile, intent)?.ok_or(Error("CONSTRUCTION_NOT_FOUND"))?;
        builder_rejections::guard_construction(&self.connection, self.profile, intent)?;
        if outcome["state"] == "COMMITTED" {
            if outcome.get("configuration_resolutions") != proposal.get("configuration_resolutions")
            {
                return Err(Error("CONSTRUCTION_OUTCOME_CONFLICT"));
            }
            for (key, value) in proposal
                .as_object()
                .ok_or(Error("INVALID_CONSTRUCTION_PROPOSAL"))?
            {
                if outcome[key] != *value {
                    return Err(Error("CONSTRUCTION_OUTCOME_CONFLICT"));
                }
            }
            self.verify_construction_inputs(&outcome)?;
            return outcome.into_owned(&self.connection);
        }
        let mut outcome = outcome.into_owned(&self.connection)?;
        let generation_text = self.stamp.generation.to_string();
        if outcome["owner_generation"].as_str() != Some(generation_text.as_str())
            || outcome["incarnation"] != self.stamp.incarnation
        {
            return Err(Error("STALE_OWNER"));
        }
        self.verify_construction_inputs(&outcome)?;
        let captures = source_capture::map_sources(
            &self.connection,
            &self.root,
            self.profile,
            &self.stamp,
            publication::cut(&self.connection)?,
            &proposal["source_map"],
        )?;
        validate_map_members(
            &captures,
            &outcome["bindings"]["source_id"],
            &proposal["source_map"],
            self.profile,
        )?;
        definition::validate_graph(&proposal["definition"], self.profile)?;
        blueprints::require_contract(&self.connection, self.profile, &proposal["definition"])?;
        flow_model::blueprint::validate_definition(
            &proposal["definition"]["payload"],
            self.profile.limits,
        )?;
        if proposal["definition"]["payload"]
            .get("blueprint_provenance")
            .is_some()
        {
            let root = captures
                .iter()
                .find(|capture| capture.record()["record_id"] == outcome["bindings"]["source_id"])
                .ok_or(Error("BLUEPRINT_SUBJECT_MISMATCH"))?;
            blueprints::validate_captured(
                &proposal["definition"],
                &outcome["bindings"],
                root,
                self.profile,
            )?;
        }
        asset_pins::definition(
            &self.connection,
            self.profile,
            publication::cut(&self.connection)?,
            &proposal["definition"]["payload"],
        )?;
        partition_domains::time_window::check_definition(
            &self.connection,
            self.profile,
            &proposal["definition"]["payload"],
        )?;
        if flow_model::prepared_identity::is_semantic(&proposal["implementation_descriptor"]) {
            require_layout_descriptor(
                &self.connection,
                self.profile,
                &proposal["implementation_descriptor"],
            )?;
            if !expansion_families::capability(
                &self.connection,
                self.profile,
                crate::storage_format::PREPARED_MODULE_IDENTITY,
            )? {
                return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
            }
            let root = captures
                .iter()
                .find(|capture| capture.record()["record_id"] == outcome["bindings"]["source_id"])
                .ok_or(Error("IMPLEMENTATION_BINDING_MISMATCH"))?;
            let source =
                std::str::from_utf8(root.bytes()).map_err(|_| Error("INVALID_SOURCE_ENCODING"))?;
            if proposal["implementation_descriptor"]["kind"]
                == flow_model::prepared_identity::LAYOUT_KIND
            {
                read_operation::step(
                    &self.connection,
                    flow_model::prepared_identity::layout_verification_work(source)?,
                )?;
            }
            flow_model::prepared_identity::verify(
                source,
                &proposal["implementation_descriptor"],
                self.profile.limits,
            )?;
        }
        if proposal["definition"]["record_id"]
            != identity::content_id(
                "definition",
                &proposal["definition"]["payload"],
                self.profile.limits,
            )?
            || proposal["implementation_identity"]
                != identity::content_id(
                    "fingerprint",
                    &proposal["implementation_descriptor"],
                    self.profile.limits,
                )?
        {
            return Err(Error("IDENTITY_MISMATCH"));
        }
        flow_model::source::validate_precise_map_bytes(
            &proposal["source_map"],
            &captures,
            self.profile.limits,
            self.profile.limit("source_bytes")?,
        )?;
        for entry in proposal["source_map"]["payload"]["entries"]
            .as_array()
            .ok_or(Error("INVALID_RECORD"))?
        {
            if proposal["definition"]["payload"]
                .pointer(
                    entry["semantic_pointer"]
                        .as_str()
                        .ok_or(Error("INVALID_SOURCE_POINTER"))?,
                )
                .is_none()
            {
                return Err(Error("SOURCE_POINTER_NOT_FOUND"));
            }
        }
        for (key, value) in proposal
            .as_object()
            .ok_or(Error("INVALID_CONSTRUCTION_PROPOSAL"))?
        {
            outcome[key] = value.clone();
        }
        outcome["state"] = "COMMITTED".into();
        outcome["construction_status"] = "OPAQUE_NONCACHEABLE".into();
        outcome["validation"] = "SHAPE_AND_BINDINGS_ONLY".into();
        outcome["execution_authorized"] = false.into();
        admit_write(&self.root, &self.connection, self.profile)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if stamp(&tx)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        builder_rejections::guard_construction(&tx, self.profile, intent)?;
        let prior: i64 = tx
            .query_row(
                "SELECT last_sequence FROM workspace_header WHERE singleton=1",
                [],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        let next = prior.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        outcome["committed_sequence"] = next.to_string().into();
        let mut member_bytes = 0usize;
        // Phase 2: prepare full logical outcome, three compact copies and the
        // complete transaction fee. No member/fact insertion precedes this bound.
        for payload in [
            &outcome["definition"]["payload"],
            &outcome["source_map"]["payload"],
            &outcome["implementation_descriptor"],
        ] {
            member_bytes = member_bytes
                .checked_add(canonical(payload, self.profile)?.len())
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
        let outcome_size = write_canonical(&outcome, self.profile)?.len();
        let stored = compact_outcome(&outcome)?;
        let stored_size = write_canonical(&stored, self.profile)?.len();
        let mut next_state = state(&tx)?;
        next_state["last_sequence"] = next.to_string().into();
        if commit_bytes(
            outcome_size,
            stored_size,
            member_bytes,
            canonical(&next_state, self.profile)?.len(),
        )? > self.profile.limit("transaction_batch_bytes")?
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut added = 0i64;
        // Phase 3: insert/deduplicate members, then perform rollback-protected
        // output/provenance validation and append all receipt/index copies.
        // Fallible validation still occurs here; the transaction owns rollback.
        for (id, domain, payload) in [
            (
                outcome["definition"]["record_id"].as_str(),
                "definition",
                &outcome["definition"]["payload"],
            ),
            (
                outcome["source_map"]["record_id"].as_str(),
                "source_map",
                &outcome["source_map"]["payload"],
            ),
            (
                outcome["implementation_identity"].as_str(),
                "fingerprint",
                &outcome["implementation_descriptor"],
            ),
        ] {
            added += i64::from(insert_record(
                &tx,
                id.ok_or(Error("INVALID_RECORD"))?,
                domain,
                payload,
                next,
                self.profile,
            )?);
        }
        verify_outputs(&tx, self.profile, &outcome, next, &self.root)?;
        append(&tx, self.profile, &self.stamp, next, &stored, added)?;
        let bytes = write_canonical(&outcome, self.profile)?;
        receipt(
            &tx,
            Intent {
                id: intent,
                operation: "commit_construction",
                request_digest: outcome["request_digest"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
            },
            &self.stamp.incarnation,
            next,
            &stored,
            self.profile,
        )?;
        tx.execute("UPDATE constructions SET state='COMMITTED',body=?2,body_digest=?3,last_sequence=?4 WHERE intent_id=?1",params![intent,bytes,identity::blob_digest(&bytes),next]).map_err(db_error)?;
        tx.commit().map_err(db_error)?;
        // Phase 4: post-commit path checks can fail after durable construction commit.
        // Retry must inspect the original intent, never assume an error undid it.
        self.root.validate_database_files()?;
        Ok(outcome)
    }
}

fn append(
    connection: &Connection,
    profile: &OperationalProfile,
    owner: &OwnerStamp,
    sequence: i64,
    body: &Value,
    added: i64,
) -> Result<(), Error> {
    let id = body["intent_id"]
        .as_str()
        .ok_or(Error("INVALID_CONSTRUCTION_PROPOSAL"))?;
    let kind = match body["state"].as_str() {
        Some("INTENDED") => "CONSTRUCTION_INTENDED",
        Some("COMMITTED") => "CONSTRUCTION_COMMITTED",
        _ => return Err(Error("INVALID_CONSTRUCTION_PROPOSAL")),
    };
    let mut workspace = state(connection)?;
    let count = workspace["record_count"]
        .as_str()
        .and_then(|s| s.parse::<i64>().ok())
        .ok_or(Error("CORRUPT_STORE"))?;
    workspace["last_sequence"] = sequence.to_string().into();
    workspace["record_count"] = count
        .checked_add(added)
        .ok_or(Error("RESOURCE_LIMIT"))?
        .to_string()
        .into();
    if canonical(body, profile)?
        .len()
        .checked_mul(3)
        .and_then(|n| n.checked_add(canonical(&workspace, profile).ok()?.len()))
        .ok_or(Error("RESOURCE_LIMIT"))?
        > profile.limit("transaction_batch_bytes")?
    {
        return Err(Error("RESOURCE_LIMIT"));
    }
    fact(connection, sequence, owner, id, kind, body, profile)?;
    connection.execute("UPDATE workspace_header SET last_sequence=?1,record_count=record_count+?2 WHERE singleton=1",params![sequence,added]).map_err(db_error)?;
    projection(connection, id, sequence, body, profile)?;
    projection(connection, "workspace", sequence, &workspace, profile)
}

#[cfg(test)]
#[path = "construction_member_tests.rs"]
pub(super) mod member_tests;
