//! Explicit external observation journal, sharing the fenced native writer.
use super::*;
use flow_model::Limits;
use flow_model::observation::{self as model, Budget, Registration};
const OP: &str = "observation_v1";
const KIND: &str = "OBSERVATION_V1";
const INDEX: &str = "observation-v1";
const LOOKUP: &str = "observation-key-v2";
const KEY_FACT: &str = "OBSERVATION_KEY_V2";
#[path = "observation_receipts/indexed.rs"]
pub(super) mod indexed;

#[cfg(test)]
#[path = "observation_receipts/crash_tests.rs"]
mod crash_tests;

fn require(root: &Root, p: &OperationalProfile) -> Result<(), Error> {
    let h = header(root, p)?.ok_or(Error("CORRUPT_STORE"))?;
    require_contracts(&h)
}
fn require_contracts(h: &Value) -> Result<(), Error> {
    for (name, version) in [
        (model::CAPABILITY, model::CAPABILITY_VERSION),
        (crate::storage_format::RETENTION_DELETION, 1),
    ] {
        if h["record_contracts"]["required_contracts"].get(name) != Some(&object!(version)) {
            return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
        }
    }
    Ok(())
}

/// Physical observation witnesses cannot acquire meaning in a default genesis.
pub(super) fn require_default_absence(c: &Connection, contracts: &Value) -> Result<(), Error> {
    if contracts["required_contracts"].get(model::CAPABILITY)
        == Some(&object!(model::CAPABILITY_VERSION))
    {
        return Ok(());
    }
    let present: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM records WHERE domain='observation') OR EXISTS(SELECT 1 FROM facts WHERE kind GLOB 'OBSERVATION_*') OR EXISTS(SELECT 1 FROM intents WHERE operation='observation_v1') OR EXISTS(SELECT 1 FROM read_projection_versions WHERE projection_name GLOB 'observation*')",
        [], |row| row.get(0),
    ).map_err(db_error)?;
    if present {
        Err(Error("CORRUPT_STORE"))
    } else {
        Ok(())
    }
}

/// Authenticate all native observation history, independently of retention roots.
/// Called after the ordinary native-reader phase; it joins that same operation.
pub(super) fn verify_backup(s: &Snapshot<'_>) -> Result<(), Error> {
    let c = &s.connection;
    let p = s.profile;
    require_default_absence(c, &s.header["record_contracts"])?;
    if s.header["record_contracts"]["required_contracts"]
        .get(model::CAPABILITY)
        .is_none()
    {
        return Ok(());
    }
    require_contracts(&s.header)?;
    let unknown: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM facts WHERE kind GLOB 'OBSERVATION_*' AND kind NOT IN ('OBSERVATION_V1','OBSERVATION_KEY_V2')) OR EXISTS(SELECT 1 FROM read_projection_versions WHERE projection_name GLOB 'observation*' AND projection_name NOT IN ('observation-v1','observation-key-v2'))",
        [], |row| row.get(0),
    ).map_err(db_error)?;
    if unknown {
        return Err(Error("CORRUPT_STORE"));
    }
    let mut budget = read_operation::observation_budget(c, p)?;
    journal_structure(c, p, &mut budget)?;
    let mut query = c
        .prepare("SELECT entity_id FROM facts WHERE kind='OBSERVATION_V1' ORDER BY sequence")
        .map_err(db_error)?;
    let mut rows = query.query([]).map_err(db_error)?;
    while let Some(row) = rows.next().map_err(db_error)? {
        read_operation::step(c, 1)?;
        let intent = row
            .get_ref(0)
            .map_err(db_error)?
            .as_str()
            .map_err(|_| Error("CORRUPT_STORE"))?;
        let record = read_shared(c, p, intent, &mut budget)?.ok_or(Error("CORRUPT_STORE"))?;
        if record["record"]["payload"]["kind"] == "STAGE" {
            let data = observation_data(&record);
            // Current availability is authoritative, never the immutable old
            // installation event. backup_states covers unused AVAILABLE blobs too.
            let digest = model::digest(&data["blob_digest"])?;
            let Some(state) = retention_state::blob(c, p, digest, s.cut)? else {
                // A durable STAGE can precede installation. It is neither a
                // terminal receipt nor AVAILABLE payload authority. Refuse this
                // still-incomplete backup scope without declaring valid progress
                // corrupt. A committed physical receipt without its managed
                // state remains corruption, never an unavailable-copy fallback.
                let receipts = selected(
                    c,
                    p,
                    &[lookup_key(
                        object!(["physical-receipt", data["physical_key"]]),
                        p,
                    )?],
                    0,
                    1,
                    &mut budget,
                )?;
                return Err(Error(if receipts.is_empty() {
                    "UNSUPPORTED_BACKUP_SCOPE"
                } else {
                    "CORRUPT_STORE"
                }));
            };
            match state.availability {
                retention_state::BlobAvailability::AvailableVerified => {
                    let raw = verify_available_raw_bytes(&s._root, data, &state, &mut budget)?;
                    model::event::validate(&raw, &mut budget)?;
                }
                // These captures are still protected native roots, not legal GC.
                retention_state::BlobAvailability::Erased => return Err(Error("CORRUPT_STORE")),
                retention_state::BlobAvailability::Deleting => {
                    return Err(Error("UNSUPPORTED_BACKUP_SCOPE"));
                }
            }
        }
    }
    Ok(())
}
fn validate_payload(payload: &Value, p: &OperationalProfile) -> Result<(), Error> {
    model::fields(payload, &["kind", "intent_id", "data"])?;
    valid_intent(
        payload["intent_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )?;
    validate_data(payload["kind"].as_str(), &payload["data"], p)
}
fn validate_data(kind: Option<&str>, d: &Value, p: &OperationalProfile) -> Result<(), Error> {
    match kind {
        Some("SOURCE") => {
            model::fields(d, &["registration", "scope_id", "root"])?;
            let r = Registration::parse(&d["registration"], p.limits)?;
            if d["scope_id"] != r.id(p.limits)? {
                return Err(Error("CORRUPT_STORE"));
            }
            root_witness(&d["root"])?;
        }
        Some("IGENERATION" | "ICATALOG" | "IDISCOVERY" | "IRAW" | "ITURN") => {
            indexed::validate_data(kind, d, p)?;
        }
        Some("SCAN") => {
            model::fields(
                d,
                &[
                    "source_intent",
                    "epoch",
                    "candidates",
                    "completeness",
                    "directory_version",
                    "next_offset",
                    "previous_scan",
                    "page_limit",
                ],
            )?;
            valid_intent(model::text(&d["source_intent"])?)?;
            valid_intent(model::text(&d["epoch"])?)?;
            model::count(&d["next_offset"])?;
            let page_limit = model::count(&d["page_limit"])?;
            if page_limit == 0
                || page_limit > 128
                || model::count(&d["next_offset"])? > i64::MAX as u64
            {
                return Err(Error("CORRUPT_STORE"));
            }
            model::fields(
                &d["directory_version"],
                &["root", "size", "mtime", "mtime_nsec", "ctime", "ctime_nsec"],
            )?;
            root_witness(&d["directory_version"]["root"])?;
            model::count(&d["directory_version"]["size"])?;
            times(&d["directory_version"])?;
            if !d["previous_scan"].is_null() {
                valid_intent(model::text(&d["previous_scan"])?)?;
            }
            if d["completeness"] != "INCOMPLETE" {
                return Err(Error("CORRUPT_STORE"));
            }
            let candidates = d["candidates"].as_array().ok_or(Error("CORRUPT_STORE"))?;
            if candidates.len() as u64 > page_limit {
                return Err(Error("CORRUPT_STORE"));
            }
            let mut last: Option<&str> = None;
            for candidate in candidates {
                model::fields(candidate, &["locator", "witness"])?;
                let name = model::locator(&candidate["locator"])?;
                if last.is_some_and(|old| {
                    old.encode_utf16().cmp(name.encode_utf16()) != std::cmp::Ordering::Less
                }) {
                    return Err(Error("CORRUPT_STORE"));
                }
                last = Some(name);
                if !candidate["witness"].is_null() {
                    file_witness(&candidate["witness"])?;
                }
            }
        }
        Some("RECEIPT") => {
            model::fields(d, &["stage_intent"])?;
            valid_intent(model::text(&d["stage_intent"])?)?;
        }
        Some("ALIAS") => {
            model::fields(
                d,
                &[
                    "receipt_intent",
                    "scan_intent",
                    "candidate_index",
                    "entry_index",
                    "list_complete",
                    "previous_receipts",
                    "list_capture",
                ],
            )?;
            valid_intent(model::text(&d["receipt_intent"])?)?;
            valid_intent(model::text(&d["scan_intent"])?)?;
            model::count(&d["candidate_index"])?;
            model::count(&d["entry_index"])?;
            if !d["list_complete"].is_boolean() {
                return Err(Error("CORRUPT_STORE"));
            }
            for id in d["previous_receipts"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?
            {
                valid_intent(model::text(id)?)?;
            }
            if !d["list_capture"].is_null() {
                model::fields(&d["list_capture"], &["list", "locator", "witness"])?;
                model::locator(&d["list_capture"]["locator"])?;
                file_witness(&d["list_capture"]["witness"])?;
            }
        }
        Some("STAGE") => {
            model::fields(
                d,
                &[
                    "source_intent",
                    "scan_intent",
                    "list",
                    "list_locator",
                    "list_witness",
                    "entry_index",
                    "root",
                    "file",
                    "physical_key",
                    "logical_key",
                    "blob_digest",
                    "capture_policy",
                    "applied_cut",
                    "previous_receipts",
                    "list_complete",
                    "candidate_index",
                ],
            )?;
            valid_intent(model::text(&d["source_intent"])?)?;
            valid_intent(model::text(&d["scan_intent"])?)?;
            model::locator(&d["list_locator"])?;
            file_witness(&d["list_witness"])?;
            root_witness(&d["root"])?;
            file_witness(&d["file"])?;
            model::count(&d["candidate_index"])?;
            if !d["list_complete"].is_boolean() {
                return Err(Error("CORRUPT_STORE"));
            }
            for id in d["previous_receipts"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?
            {
                valid_intent(model::text(id)?)?;
            }
            model::digest(&d["blob_digest"])?;
            if d["blob_digest"] != entry(d)?["source_digest"]
                || d["capture_policy"] != model::POLICY
                || !d["applied_cut"].is_null()
            {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        Some("OUTCOME") => {
            model::fields(
                d,
                &[
                    "scan_intent",
                    "candidate",
                    "status",
                    "receipt_intents",
                    "candidate_index",
                    "empty_list",
                ],
            )?;
            valid_intent(model::text(&d["scan_intent"])?)?;
            model::locator(&d["candidate"])?;
            model::count(&d["candidate_index"])?;
            for id in d["receipt_intents"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?
            {
                valid_intent(model::text(id)?)?;
            }
            if ![
                "INGESTED_LIST",
                "INCOMPLETE",
                "CORRUPT",
                "CHANGED",
                "RESOURCE_LIMIT",
            ]
            .iter()
            .any(|s| d["status"] == *s)
            {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        _ => return Err(Error("CORRUPT_STORE")),
    }
    Ok(())
}
fn root_witness(v: &Value) -> Result<(), Error> {
    model::fields(v, &["device", "inode", "mode", "uid", "gid"])?;
    for k in ["device", "inode", "mode", "uid", "gid"] {
        model::count(&v[k])?;
    }
    if model::count(&v["mode"])? & 0o170000 != 0o040000 {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}
fn file_witness(v: &Value) -> Result<(), Error> {
    model::fields(
        v,
        &[
            "device",
            "inode",
            "size",
            "mtime",
            "mtime_nsec",
            "ctime",
            "ctime_nsec",
            "mode",
            "uid",
            "gid",
            "links",
        ],
    )?;
    for k in [
        "device",
        "inode",
        "size",
        "mtime_nsec",
        "ctime_nsec",
        "mode",
        "uid",
        "gid",
        "links",
    ] {
        model::count(&v[k])?;
    }
    times(v)?;
    if model::count(&v["mode"])? & 0o170000 != 0o100000 {
        return Err(Error("CORRUPT_STORE"));
    }
    if v["links"] != "1" {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}
fn times(v: &Value) -> Result<(), Error> {
    for k in ["mtime", "ctime"] {
        let text = v[k].as_str().ok_or(Error("CORRUPT_STORE"))?;
        let value = text.parse::<i64>().map_err(|_| Error("CORRUPT_STORE"))?;
        if value.to_string() != text {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    for k in ["mtime_nsec", "ctime_nsec"] {
        if model::count(&v[k])? >= 1_000_000_000 {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    Ok(())
}
fn read(
    c: &Connection,
    p: &OperationalProfile,
    intent: &str,
    b: &mut Budget,
) -> Result<Option<Value>, Error> {
    read_shared(c, p, intent, b)?
        .map(|value| owned_proof(c, value, b))
        .transpose()
}

/// Historical presentation after the caller authenticates the complete journal.
/// Eligibility is bounded before loading a selected record; this does not replace
/// global corruption/absence authority with a cut-filtered inventory.
fn read_at_cut(
    c: &Connection,
    p: &OperationalProfile,
    intent: &str,
    cut: i64,
    b: &mut Budget,
) -> Result<Option<Value>, Error> {
    valid_intent(intent)?;
    let visible: bool = c
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM intents WHERE intent_id=?1 AND committed_sequence<=?2)",
            params![intent, cut],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    if visible {
        read(c, p, intent, b)
    } else {
        Ok(None)
    }
}
fn owned_proof(
    c: &Connection,
    value: read_operation::ReadValue,
    b: &mut Budget,
) -> Result<Value, Error> {
    b.memory(
        value
            .encoded_bytes()?
            .checked_mul(128)
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    value.into_owned(c)
}
fn read_shared(
    c: &Connection,
    p: &OperationalProfile,
    intent: &str,
    b: &mut Budget,
) -> Result<Option<read_operation::ReadValue>, Error> {
    valid_intent(intent)?;
    let name = observation_memo_key(c, intent)?;
    read_operation::observation_memo_sized(c, &name, || {
        let value = read_uncached(c, p, intent, b).map_err(|error| match error.0 {
            "RESOURCE_LIMIT" | "ARTIFACT_DEADLINE" | "STORAGE_IO" | "INTENT_COLLISION"
            | "CORRUPT_STORE" => error,
            _ => Error("CORRUPT_STORE"),
        })?;
        value
            .map(|value| {
                let bound = if indexed::is_kind(&value["record"]["payload"]["kind"]) {
                    let bytes = identity::canonical_size(&value, p.limits)?;
                    native_bytes(c, bytes, 1)?;
                    Some(bytes)
                } else {
                    None
                };
                Ok((value, bound))
            })
            .transpose()
    })
}

fn observation_memo_key(c: &Connection, intent: &str) -> Result<String, Error> {
    Ok(format!(
        "observation:{}:{}:{}",
        publication::cut(c)?,
        c.total_changes(),
        intent
    ))
}
fn read_uncached(
    c: &Connection,
    p: &OperationalProfile,
    intent: &str,
    b: &mut Budget,
) -> Result<Option<Value>, Error> {
    valid_intent(intent)?;
    read_operation::step(c, 8)?;
    let facts: i64 = c
        .query_row(
            "SELECT count(*) FROM facts WHERE entity_id=?1 AND kind=?2",
            params![intent, KIND],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    let indices:i64=c.query_row("SELECT count(*) FROM read_projection_versions WHERE projection_name=?1 AND entity_key=?2",params![INDEX,intent],|r|r.get(0)).map_err(db_error)?;
    let meta: Option<(String, i64)> = c
        .query_row(
            "SELECT operation,committed_sequence FROM intents WHERE intent_id=?1",
            [intent],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(db_error)?;
    let Some((op, sequence)) = meta else {
        return if facts == 0 && indices == 0 {
            Ok(None)
        } else {
            Err(Error("CORRUPT_STORE"))
        };
    };
    if op != OP {
        return Err(Error("INTENT_COLLISION"));
    }
    if facts != 1 || indices != 1 {
        return Err(Error("CORRUPT_STORE"));
    }
    let receipt = file_outputs::read_fact(c, p, sequence, KIND, intent)?;
    let id = receipt["record_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    exact_fields(
        receipt.as_object().ok_or(Error("CORRUPT_STORE"))?,
        &[
            "intent_id",
            "record_id",
            "incarnation",
            "owner_generation",
            "committed_sequence",
            "lookup_keys",
        ],
    )?;
    if receipt["intent_id"] != intent
        || !exact_sequence(receipt.get("committed_sequence"), sequence)
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let request = context_request_digest(OP, id, p)?;
    // Keep ordinary namespace exclusion. The native fact already authenticated
    // canonical receipt bytes and physical fact owner; compare those exact bytes
    // to the independent physical intent instead of loading/parsing a second
    // copy of the same receipt through the generic terminal-response reader.
    constructions::check_namespace(c, intent, &request)?;
    source_capture::check_intent(c, intent, &request, p)?;
    let launch: bool = c
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM launches WHERE intent_id=?1)",
            [intent],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    if launch {
        return Err(Error("INTENT_COLLISION"));
    }
    let bytes = canonical(&receipt, p)?;
    native_bytes(c, bytes.len(), 2)?;
    let receipt_matches: bool = c.query_row(
        "SELECT operation=?2 AND committed_sequence=?3 AND incarnation=?4 AND request_digest=?5 AND receipt_body=?6 AND receipt_digest=?7 FROM intents WHERE intent_id=?1",
        params![intent, OP, sequence, receipt["incarnation"].as_str(), request, bytes, identity::blob_digest(&bytes)],
        |row| row.get(0),
    ).map_err(db_error)?;
    if !receipt_matches {
        return Err(Error("CORRUPT_STORE"));
    }
    let index_ok:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM read_projection_versions WHERE projection_name=?1 AND projection_version='1' AND entity_key=?2 AND valid_from=?3 AND valid_to IS NULL AND tombstone=0 AND body=?4 AND body_digest=?5)",params![INDEX,intent,sequence,bytes,identity::blob_digest(&bytes)],|r|r.get(0)).map_err(db_error)?;
    if !index_ok {
        return Err(Error("CORRUPT_STORE"));
    }
    let length:i64=c.query_row("SELECT length(canonical_body) FROM records WHERE record_id=?1 AND domain='observation' AND format_major=1 AND created_sequence=?2",params![id,sequence],|r|r.get(0)).optional().map_err(db_error)?.ok_or(Error("CORRUPT_STORE"))?;
    if length < 0 || length as u64 > p.limits.bytes as u64 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    // Native record hashing/parsing/copies and SQLite VM instructions share the
    // existing single operation meter. Source parsing retains its distinct
    // observation allowance; owned memory remains on the invocation budget.
    // Reuse one canonical encoding for byte equality and domain identity. The
    // removed second encoder/output copy accounts for two of the former twelve
    // byte-visits; hashing, parsing, validation and owned views remain covered.
    // Nine visits precede materializing the response. Legacy reads reserve the
    // tenth payload copy below; indexed reads move their validated payload.
    native_bytes(c, length as usize, 9)?;
    b.memory(
        (length as usize)
            .checked_mul(128)
            .and_then(|n| n.checked_add(4096))
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    let (raw, digest): (Vec<u8>, String) = c
        .query_row(
            "SELECT canonical_body,body_digest FROM records WHERE record_id=?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(db_error)?;
    if identity::blob_digest(&raw) != digest {
        return Err(Error("CORRUPT_STORE"));
    }
    let payload = json::parse(&raw, p.limits)?;
    let canonical_payload = identity::CanonicalValue::new(&payload, p.limits)?;
    if canonical_payload.as_bytes() != raw
        || canonical_payload.content_id("observation")? != id
        || payload["intent_id"] != intent
    {
        return Err(Error("CORRUPT_STORE"));
    }
    validate_payload(&payload, p)?;
    let indexed_views = if indexed::is_kind(&payload["kind"]) {
        indexed::validate_native(c, p, &payload, sequence, b)?
    } else {
        indexed::NativeViews::default()
    };
    if payload["kind"] == "SCAN" {
        validate_scan_bindings(c, p, intent, &payload["data"], sequence, b)?;
    }
    if payload["kind"] == "STAGE" {
        let d = &payload["data"];
        let source = older(
            c,
            p,
            model::text(&d["source_intent"])?,
            sequence,
            "SOURCE",
            b,
        )?;
        let sd = &source["record"]["payload"]["data"];
        let registration = Registration::parse(&sd["registration"], p.limits)?;
        model::CompletedList::validate_stored(&d["list"], &registration, p.limits, b.object_bytes)?;
        let scan = older(c, p, model::text(&d["scan_intent"])?, sequence, "SCAN", b)?;
        let scan_data = &scan["record"]["payload"]["data"];
        let index = usize::try_from(model::count(&d["candidate_index"])?)
            .map_err(|_| Error("CORRUPT_STORE"))?;
        let candidate = scan_data["candidates"]
            .as_array()
            .and_then(|a| a.get(index))
            .ok_or(Error("CORRUPT_STORE"))?;
        if scan_data["source_intent"] != d["source_intent"]
            || d["root"] != sd["root"]
            || candidate != &object!({"locator":d["list_locator"],"witness":d["list_witness"]})
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let e = entry(d)?;
        if d["physical_key"] != physical_key(&registration, e, &d["root"], &d["file"], p.limits)?
            || d["logical_key"] != model::logical_key(&registration, e, p.limits)?
            || d["file"]["size"] != e["byte_count"]
            || model::count(&d["list_witness"]["size"])?
                != identity::canonical_size(&d["list"], p.limits)? as u64
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let ordinal = usize::try_from(model::count(&d["entry_index"])?)
            .map_err(|_| Error("CORRUPT_STORE"))?;
        let entries = d["list"]["payload"]["objects"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?;
        let previous = d["previous_receipts"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?;
        if previous.len() != ordinal || d["list_complete"] != (ordinal + 1 == entries.len()) {
            return Err(Error("CORRUPT_STORE"));
        }
        for (index, id) in previous.iter().enumerate() {
            let prior = older(c, p, model::text(id)?, sequence, "RECEIPT", b)?;
            let prior = observation_data(&prior);
            if prior["source_intent"] != d["source_intent"] || entry(prior)? != &entries[index] {
                return Err(Error("CORRUPT_STORE"));
            }
        }
    }
    let indexed_record = indexed::is_kind(&payload["kind"]);
    let mut result = if indexed_record {
        // Delay transferring payload/receipt until all independent key proofs
        // complete. json!'s borrowed adapter would deep-clone the capture tree.
        object!({"record":{"schema_version":1,"record_type":"observation","record_id":id}})
    } else {
        native_bytes(c, length as usize, 1)?;
        object!({"record":{"schema_version":1,"record_type":"observation","record_id":id,"payload":payload},"receipt":receipt})
    };
    if let Some(projection) = indexed_views.projection {
        result["projection_view"] = projection;
    }
    if let Some(discovery) = indexed_views.discovery {
        result["discovery_chain"] = discovery;
    }
    if payload["kind"] == "RECEIPT" {
        let stage_intent = model::text(&payload["data"]["stage_intent"])?;
        if stage_intent != derived_intent("stage", intent, p.limits)? {
            return Err(Error("CORRUPT_STORE"));
        }
        let stage = older(c, p, stage_intent, sequence, "STAGE", b)?;
        if stage["record"]["payload"]["kind"] != "STAGE"
            || model::count(&stage["receipt"]["committed_sequence"])? >= sequence as u64
        {
            return Err(Error("CORRUPT_STORE"));
        }
        result["stage"] = owned_proof(c, stage, b)?;
    }
    if payload["kind"] == "ALIAS" {
        let target = older(
            c,
            p,
            model::text(&payload["data"]["receipt_intent"])?,
            sequence,
            "RECEIPT",
            b,
        )?;
        if target["record"]["payload"]["kind"] != "RECEIPT"
            || model::count(&target["receipt"]["committed_sequence"])? >= sequence as u64
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let d = &payload["data"];
        let td = observation_data(&target);
        let source = older(
            c,
            p,
            model::text(&td["source_intent"])?,
            sequence,
            "SOURCE",
            b,
        )?;
        let registration = Registration::parse(
            &source["record"]["payload"]["data"]["registration"],
            p.limits,
        )?;
        let capture = &d["list_capture"];
        let (list, locator, witness) = if capture.is_null() {
            (&td["list"], &td["list_locator"], &td["list_witness"])
        } else {
            (&capture["list"], &capture["locator"], &capture["witness"])
        };
        model::CompletedList::validate_stored(list, &registration, p.limits, b.object_bytes)?;
        let scan = older(c, p, model::text(&d["scan_intent"])?, sequence, "SCAN", b)?;
        let sd = &scan["record"]["payload"]["data"];
        let candidate_index = usize::try_from(model::count(&d["candidate_index"])?)
            .map_err(|_| Error("CORRUPT_STORE"))?;
        let candidate = sd["candidates"]
            .as_array()
            .and_then(|a| a.get(candidate_index))
            .ok_or(Error("CORRUPT_STORE"))?;
        if sd["source_intent"] != td["source_intent"]
            || candidate != &object!({"locator":locator,"witness":witness})
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let entries = list["payload"]["objects"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?;
        let ordinal = usize::try_from(model::count(&d["entry_index"])?)
            .map_err(|_| Error("CORRUPT_STORE"))?;
        let previous = d["previous_receipts"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?;
        if entries.get(ordinal) != Some(entry(td)?)
            || previous.len() != ordinal
            || d["list_complete"] != (ordinal + 1 == entries.len())
        {
            return Err(Error("CORRUPT_STORE"));
        }
        for (index, id) in previous.iter().enumerate() {
            let prior = older(c, p, model::text(id)?, sequence, "RECEIPT", b)?;
            let prior = observation_data(&prior);
            if prior["source_intent"] != td["source_intent"] || entry(prior)? != &entries[index] {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        result["target"] = owned_proof(c, target, b)?;
    }
    if payload["kind"] == "OUTCOME" {
        let d = &payload["data"];
        let scan = older(c, p, model::text(&d["scan_intent"])?, sequence, "SCAN", b)?;
        let sd = &scan["record"]["payload"]["data"];
        let index = usize::try_from(model::count(&d["candidate_index"])?)
            .map_err(|_| Error("CORRUPT_STORE"))?;
        let candidate = sd["candidates"]
            .as_array()
            .and_then(|a| a.get(index))
            .ok_or(Error("CORRUPT_STORE"))?;
        if candidate["locator"] != d["candidate"] {
            return Err(Error("CORRUPT_STORE"));
        }
        if d["status"] == "INGESTED_LIST" {
            let source = older(
                c,
                p,
                model::text(&sd["source_intent"])?,
                sequence,
                "SOURCE",
                b,
            )?;
            let registration = Registration::parse(
                &source["record"]["payload"]["data"]["registration"],
                p.limits,
            )?;
            model::CompletedList::validate_stored(
                &d["empty_list"],
                &registration,
                p.limits,
                b.object_bytes,
            )?;
            if d["empty_list"]["payload"]["objects"] != object!([])
                || d["receipt_intents"] != object!([])
                || model::count(&candidate["witness"]["size"])?
                    != identity::canonical_size(&d["empty_list"], p.limits)? as u64
            {
                return Err(Error("CORRUPT_STORE"));
            }
        } else if !d["empty_list"].is_null() {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    let keys = lookup_keys(&payload, result.get("stage"), p)?;
    if receipt["lookup_keys"] != object!(keys) {
        return Err(Error("CORRUPT_STORE"));
    }
    let count: i64 = c
        .query_row(
            "SELECT count(*) FROM facts WHERE kind=?1 AND causal_sequence=?2",
            params![KEY_FACT, sequence],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    if count != keys.len() as i64 {
        return Err(Error("CORRUPT_STORE"));
    }
    for (ordinal, key) in keys.into_iter().enumerate() {
        let key_sequence = sequence
            .checked_add(ordinal as i64 + 1)
            .ok_or(Error("CORRUPT_STORE"))?;
        let fact_body = file_outputs::read_fact(c, p, key_sequence, KEY_FACT, &key)?;
        let owner_matches: bool = c.query_row(
            "SELECT k.incarnation=f.incarnation AND k.owner_generation=f.owner_generation FROM facts k JOIN facts f ON f.sequence=?2 WHERE k.sequence=?1 AND k.causal_sequence=f.sequence",
            params![key_sequence, sequence], |row| row.get(0),
        ).optional().map_err(db_error)?.unwrap_or(false);
        if !owner_matches {
            return Err(Error("CORRUPT_STORE"));
        }
        if fact_body
            != key_receipt_body(
                indexed::is_kind(&payload["kind"]),
                sequence,
                intent,
                id,
                &key,
            )
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let key_bytes = canonical(&fact_body, p)?;
        let exact:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM read_projection_versions WHERE projection_name=?1 AND projection_version='2' AND entity_key=?2 AND valid_from=?3 AND valid_to IS NULL AND tombstone=0 AND body=?4 AND body_digest=?5)",params![LOOKUP,format!("{key}:{intent}"),key_sequence,key_bytes,identity::blob_digest(&key_bytes)],|r|r.get(0)).map_err(db_error)?;
        if !exact {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    if indexed_record {
        result["record"]["payload"] = payload;
        result["receipt"] = receipt;
    }
    Ok(Some(result))
}
// Keys encode explicit typed native lookup subjects, without hashing arbitrary
// event/facet data. Immutable primary facts and derived projections both carry
// the exact keys. These are candidate indexes, not independent absence proofs:
// journal_structure authenticates every native subject before selection.
fn lookup_key(parts: Value, p: &OperationalProfile) -> Result<String, Error> {
    String::from_utf8(canonical(&parts, p)?).map_err(|_| Error("CORRUPT_STORE"))
}

fn key_receipt_body(indexed: bool, birth: i64, intent: &str, record: &str, key: &str) -> Value {
    if indexed {
        // Capability4: entity_id/causal_sequence/owner in the physical key fact
        // already bind the exact key and primary receipt. Complete H1 traversal
        // derives every expected key from that authenticated primary payload and
        // checks both independent physical lanes. Do not duplicate the primary's
        // intent/record identity and the key string inside this body as well.
        object!({"birth":birth.to_string()})
    } else {
        // FILES_COMPAT v2 retains its original exact field set and interpretation.
        object!({"birth":birth.to_string(),"intent_id":intent,"record_id":record,"key":key})
    }
}
fn lookup_keys(
    payload: &Value,
    stage: Option<&Value>,
    p: &OperationalProfile,
) -> Result<Vec<String>, Error> {
    let d = &payload["data"];
    let values = match payload["kind"].as_str() {
        Some("SOURCE") => vec![object!([
            "source",
            d["registration"]["source_id"],
            d["registration"]["channel_id"],
            d["registration"]["scope_revision"]
        ])],
        Some("STAGE") => vec![
            object!(["physical", d["physical_key"]]),
            object!([
                "version",
                d["source_intent"],
                entry(d)?["immutable_version"]
            ]),
            object!(["locator", d["source_intent"], entry(d)?["locator"]]),
            object!(["list", d["source_intent"], d["list_locator"]]),
        ],
        Some("RECEIPT") => {
            let d = observation_data(stage.ok_or(Error("CORRUPT_STORE"))?);
            let mut keys = vec![
                object!(["receipts"]),
                object!(["physical-receipt", d["physical_key"]]),
            ];
            if !d["logical_key"].is_null() {
                keys.push(object!(["logical", d["logical_key"]]));
            }
            keys
        }
        Some("IGENERATION" | "ICATALOG" | "IDISCOVERY" | "IRAW" | "ITURN") => {
            indexed::keys(payload, p)?
        }
        _ => Vec::new(),
    };
    values.into_iter().map(|v| lookup_key(v, p)).collect()
}
fn journal_structure(c: &Connection, p: &OperationalProfile, b: &mut Budget) -> Result<(), Error> {
    read_operation::check_observation_budget(c, b)?;
    // Reuse only a completed proof in the existing operation-local memo. The
    // key binds the exact cut and connection mutation count; failure never caches
    // an inventory, and eviction merely causes full reauthentication. This stores
    // no subject index or asserted absence and does not renew any allowance.
    read_operation::scratch_meter(c)?(0)?;
    let key = format!(
        "observation-inventory:{}:{}",
        publication::cut(c)?,
        c.total_changes()
    );
    read_operation::observation_memo(c, &key, || {
        authenticate_journal(c, p, b)?;
        Ok(Some(Value::Null))
    })?
    .ok_or(Error("CORRUPT_STORE"))?;
    Ok(())
}
fn authenticate_journal(
    c: &Connection,
    p: &OperationalProfile,
    b: &mut Budget,
) -> Result<(), Error> {
    // Metadata anti-joins discover every physical lane independently. Bodies,
    // digests and payload-derived keys are then authenticated by the complete
    // native primary traversal below. Do not parse asserted lookup_keys in SQL
    // or repeat those same body comparisons in an independent JSON expansion.
    let bad:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM records r LEFT JOIN facts f ON f.sequence=r.created_sequence AND f.kind='OBSERVATION_V1' LEFT JOIN intents i ON i.intent_id=f.entity_id AND i.operation='observation_v1' AND i.committed_sequence=f.sequence WHERE r.domain='observation' AND (f.sequence IS NULL OR i.intent_id IS NULL)) OR EXISTS(SELECT 1 FROM intents i LEFT JOIN facts f ON f.sequence=i.committed_sequence AND f.entity_id=i.intent_id AND f.kind='OBSERVATION_V1' WHERE i.operation='observation_v1' AND f.sequence IS NULL) OR EXISTS(SELECT 1 FROM facts f LEFT JOIN intents i ON i.intent_id=f.entity_id AND i.committed_sequence=f.sequence AND i.operation='observation_v1' LEFT JOIN records r ON r.created_sequence=f.sequence AND r.domain='observation' LEFT JOIN read_projection_versions v ON v.projection_name='observation-v1' AND v.entity_key=f.entity_id AND v.valid_from=f.sequence AND v.projection_version='1' AND v.valid_to IS NULL AND v.tombstone=0 WHERE f.kind='OBSERVATION_V1' AND (i.intent_id IS NULL OR r.record_id IS NULL OR v.entity_key IS NULL))",[],|r|r.get(0)).map_err(db_error)?;
    if bad {
        return Err(Error("CORRUPT_STORE"));
    }
    // Enumerate projections independently too: an extra row must not disappear
    // merely because no intent/fact lookup asks for its forged entity key.
    let orphan: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM read_projection_versions v LEFT JOIN facts f ON f.sequence=v.valid_from AND f.kind='OBSERVATION_V1' AND f.entity_id=v.entity_key WHERE v.projection_name='observation-v1' AND (f.sequence IS NULL OR v.projection_version!='1' OR v.valid_to IS NOT NULL OR v.tombstone!=0))",
        [], |row| row.get(0),
    ).map_err(db_error)?;
    if orphan {
        return Err(Error("CORRUPT_STORE"));
    }
    let bad_keys: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM facts k LEFT JOIN facts f ON f.sequence=k.causal_sequence AND f.kind='OBSERVATION_V1' LEFT JOIN read_projection_versions v ON v.projection_name='observation-key-v2' AND v.projection_version='2' AND v.entity_key=k.entity_id||':'||f.entity_id AND v.valid_from=k.sequence AND v.valid_to IS NULL AND v.tombstone=0 WHERE k.kind='OBSERVATION_KEY_V2' AND (f.sequence IS NULL OR v.entity_key IS NULL)) OR EXISTS(SELECT 1 FROM read_projection_versions v LEFT JOIN facts k ON k.sequence=v.valid_from AND k.kind='OBSERVATION_KEY_V2' LEFT JOIN facts f ON f.sequence=k.causal_sequence AND f.kind='OBSERVATION_V1' WHERE v.projection_name='observation-key-v2' AND (k.sequence IS NULL OR f.sequence IS NULL OR v.entity_key!=k.entity_id||':'||f.entity_id OR v.projection_version!='2' OR v.valid_to IS NOT NULL OR v.tombstone!=0))",
        [], |row| row.get(0),
    ).map_err(db_error)?;
    if bad_keys {
        return Err(Error("CORRUPT_STORE"));
    }
    // read_uncached derives each primary's keys from its authenticated payload,
    // requires the exact key count/ordinals, and reads each physical key fact and
    // projection. Together with reverse anti-joins, that is both directions of
    // the membership proof, including absence; no asserted-key-only shortcut.
    native_subject_inventory(c, p, b)?;
    // A primary traversal cannot discover an extra record at an existing birth.
    // Stream the reverse lane too, binding each physical row to the exact record
    // selected by its owner-authenticated native receipt, not merely its sequence.
    let mut query = c
        .prepare("SELECT r.record_id,length(r.canonical_body),r.created_sequence,f.entity_id,r.format_major FROM records r LEFT JOIN facts f ON f.sequence=r.created_sequence AND f.kind='OBSERVATION_V1' WHERE r.domain='observation' ORDER BY r.record_id")
        .map_err(db_error)?;
    let mut rows = query.query([]).map_err(db_error)?;
    while let Some(row) = rows.next().map_err(db_error)? {
        record_membership(c, p, row, b)?;
    }
    Ok(())
}

fn record_membership(
    c: &Connection,
    p: &OperationalProfile,
    row: &rusqlite::Row<'_>,
    b: &mut Budget,
) -> Result<read_operation::ReadValue, Error> {
    read_operation::step(c, 1)?;
    let length: i64 = row.get(1).map_err(db_error)?;
    if length < 0 || length as u64 > p.limits.bytes as u64 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let id = row.get_ref(0).map_err(db_error)?;
    let id = id.as_str().map_err(|_| Error("CORRUPT_STORE"))?;
    let intent = row.get_ref(3).map_err(db_error)?;
    let intent = intent.as_str().map_err(|_| Error("CORRUPT_STORE"))?;
    let sequence: i64 = row.get(2).map_err(db_error)?;
    let version: i64 = row.get(4).map_err(db_error)?;
    if id.len() > 256 || intent.len() > 256 || sequence < 1 || version != 1 {
        return Err(Error("CORRUPT_STORE"));
    }
    let verified = read_shared(c, p, intent, b)?.ok_or(Error("CORRUPT_STORE"))?;
    if verified["record"]["record_id"] != id
        || model::count(&verified["receipt"]["committed_sequence"])? != sequence as u64
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(verified)
}

fn native_subject_inventory(
    c: &Connection,
    p: &OperationalProfile,
    b: &mut Budget,
) -> Result<(), Error> {
    // Deliberately enumerate primary births, never asserted lookup keys. Borrow
    // authenticated proofs; read_uncached derives keys from native SOURCE/STAGE
    // payloads and their older bindings, then checks all asserted key rows.
    // Streaming bounds inventory memory, while the inherited meter bounds total
    // work. No per-row/per-query entitlement is created and no partial inventory
    // may establish absence. Memo entries are cut + total_changes scoped.
    let mut query = c
        .prepare("SELECT entity_id FROM facts WHERE kind='OBSERVATION_V1' ORDER BY sequence")
        .map_err(db_error)?;
    let mut rows = query.query([]).map_err(db_error)?;
    while let Some(row) = rows.next().map_err(db_error)? {
        let value = row.get_ref(0).map_err(db_error)?;
        let intent = value.as_str().map_err(|_| Error("CORRUPT_STORE"))?;
        valid_intent(intent).map_err(|_| Error("CORRUPT_STORE"))?;
        read_shared(c, p, intent, b)?.ok_or(Error("CORRUPT_STORE"))?;
    }
    Ok(())
}
fn selected(
    c: &Connection,
    p: &OperationalProfile,
    keys: &[String],
    after: i64,
    limit: usize,
    b: &mut Budget,
) -> Result<Vec<Value>, Error> {
    if limit == 0 || limit > p.query_rows {
        return Err(Error("RESOURCE_LIMIT"));
    }
    journal_structure(c, p, b)?;
    // Exact-key native fact index plus independent projection union. The global
    // metadata/primary-key membership proof ran once at invocation entry.
    let encoded = canonical(&object!(keys), p)?;
    // Candidate enumeration uses bounded metadata, never JSON extraction from an
    // unadmitted key/projection body. The global independent reverse checks make
    // missing join partners corruption; read() authenticates each actual body.
    let mut q=c.prepare("WITH hits AS MATERIALIZED (SELECT f.entity_id intent,k.causal_sequence birth,k.sequence row_sequence,k.entity_id key,k.entity_id row_entity,0 projection FROM facts k JOIN facts f ON f.sequence=k.causal_sequence WHERE k.kind='OBSERVATION_KEY_V2' AND k.entity_id IN (SELECT value FROM json_each(?1)) UNION SELECT f.entity_id,k.causal_sequence,v.valid_from,k.entity_id,v.entity_key,1 FROM read_projection_versions v JOIN json_each(?1) requested ON v.entity_key>=requested.value||':' AND v.entity_key<requested.value||';' JOIN facts k ON k.sequence=v.valid_from JOIN facts f ON f.sequence=k.causal_sequence WHERE v.projection_name='observation-key-v2' AND v.projection_version='2'), births AS (SELECT DISTINCT birth FROM hits WHERE birth>?2 ORDER BY birth LIMIT ?3) SELECT intent,birth,row_sequence,key,row_entity,projection FROM hits WHERE birth IN (SELECT birth FROM births) ORDER BY birth,row_sequence,key LIMIT ?4").map_err(db_error)?;
    let mut rows = q
        .query(params![
            encoded,
            after,
            limit as i64,
            p.query_rows as i64 + 1
        ])
        .map_err(db_error)?;
    let mut result = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    let mut visits = 0;
    while let Some(row) = rows.next().map_err(db_error)? {
        visits += 1;
        if visits > p.query_rows {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let intent = row
            .get_ref(0)
            .map_err(db_error)?
            .as_str()
            .map_err(|_| Error("CORRUPT_STORE"))?;
        if intent.len() > 256 {
            return Err(Error("CORRUPT_STORE"));
        }
        let sequence: i64 = row.get(1).map_err(db_error)?;
        let v = read(c, p, intent, b)?.ok_or(Error("CORRUPT_STORE"))?;
        if model::count(&v["receipt"]["committed_sequence"])? != sequence as u64
            || !v["receipt"]["lookup_keys"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?
                .iter()
                .any(|k| keys.iter().any(|s| k == s))
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let row_key = row
            .get_ref(3)
            .map_err(db_error)?
            .as_str()
            .map_err(|_| Error("CORRUPT_STORE"))?;
        let row_entity = row
            .get_ref(4)
            .map_err(db_error)?
            .as_str()
            .map_err(|_| Error("CORRUPT_STORE"))?;
        let projected = row.get::<_, i64>(5).map_err(db_error)? == 1;
        if !keys.iter().any(|key| key == row_key)
            || (projected && row_entity != format!("{row_key}:{intent}"))
            || (!projected && row_entity != row_key)
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let ordinal = v["receipt"]["lookup_keys"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
            .iter()
            .position(|k| k == row_key)
            .ok_or(Error("CORRUPT_STORE"))?;
        if row.get::<_, i64>(2).map_err(db_error)? != sequence + ordinal as i64 + 1 {
            return Err(Error("CORRUPT_STORE"));
        }
        if seen.insert(intent.to_owned()) {
            result.push(v);
        }
    }
    Ok(result)
}
fn native_bytes(c: &Connection, bytes: usize, passes: usize) -> Result<(), Error> {
    read_operation::step(c, bytes.checked_mul(passes).ok_or(Error("RESOURCE_LIMIT"))?)
}

// The same native relationship check gates cold reads and public publication.
fn validate_scan_bindings(
    c: &Connection,
    p: &OperationalProfile,
    intent: &str,
    data: &Value,
    birth: i64,
    b: &mut Budget,
) -> Result<(), Error> {
    let source = older(
        c,
        p,
        model::text(&data["source_intent"])?,
        birth,
        "SOURCE",
        b,
    )?;
    if data["epoch"] != intent
        || data["directory_version"]["root"] != source["record"]["payload"]["data"]["root"]
    {
        return Err(Error("CORRUPT_STORE"));
    }
    if let Some(previous) = data["previous_scan"].as_str() {
        let previous = older(c, p, previous, birth, "SCAN", b)?;
        let previous = &previous["record"]["payload"]["data"];
        if previous["source_intent"] != data["source_intent"]
            || previous["directory_version"] != data["directory_version"]
        {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    Ok(())
}
fn observation_data(record: &Value) -> &Value {
    if record["record"]["payload"]["kind"] == "RECEIPT" {
        &record["stage"]["record"]["payload"]["data"]
    } else {
        &record["record"]["payload"]["data"]
    }
}
fn older(
    c: &Connection,
    p: &OperationalProfile,
    intent: &str,
    birth: i64,
    kind: &str,
    b: &mut Budget,
) -> Result<read_operation::ReadValue, Error> {
    // Check birth before recursion; corrupt forward/cyclic references cannot
    // build a recursive proof or borrow authority from a later cut.
    let sequence:Option<i64>=c.query_row("SELECT committed_sequence FROM intents WHERE intent_id=?1 AND operation='observation_v1'",[intent],|r|r.get(0)).optional().map_err(db_error)?;
    if !sequence.is_some_and(|s| s > 0 && s < birth) {
        return Err(Error("CORRUPT_STORE"));
    }
    let value = read_shared(c, p, intent, b)?.ok_or(Error("CORRUPT_STORE"))?;
    if value["record"]["payload"]["kind"] != kind {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(value)
}
fn entry(data: &Value) -> Result<&Value, Error> {
    let index =
        usize::try_from(model::count(&data["entry_index"])?).map_err(|_| Error("CORRUPT_STORE"))?;
    data["list"]["payload"]["objects"]
        .as_array()
        .and_then(|entries| entries.get(index))
        .ok_or(Error("CORRUPT_STORE"))
}
fn inventory(c: &Connection, p: &OperationalProfile, b: &mut Budget) -> Result<Vec<Value>, Error> {
    // Independent fact/index/intent union; additionally visit every observation
    // record, including records orphaned from all three accelerators.
    let mut ids = std::collections::BTreeSet::new();
    let mut query=c.prepare("SELECT id FROM (SELECT entity_id AS id FROM facts WHERE kind='OBSERVATION_V1' UNION SELECT entity_key AS id FROM read_projection_versions WHERE projection_name='observation-v1' UNION SELECT intent_id AS id FROM intents WHERE operation='observation_v1') ORDER BY id LIMIT ?1").map_err(db_error)?;
    let mut rows = query.query([p.query_rows as i64 + 1]).map_err(db_error)?;
    while let Some(row) = rows.next().map_err(db_error)? {
        let s = row
            .get_ref(0)
            .map_err(db_error)?
            .as_str()
            .map_err(|_| Error("CORRUPT_STORE"))?;
        if s.len() > 256 || ids.len() >= p.query_rows {
            return Err(Error("RESOURCE_LIMIT"));
        }
        b.memory(512)?;
        ids.insert(s.to_owned());
    }
    let mut query=c.prepare("SELECT r.record_id,length(r.canonical_body),r.created_sequence,f.entity_id,r.format_major FROM records r LEFT JOIN facts f ON f.sequence=r.created_sequence AND f.kind='OBSERVATION_V1' WHERE r.domain='observation' ORDER BY r.record_id LIMIT ?1").map_err(db_error)?;
    let mut rows = query.query([p.query_rows as i64 + 1]).map_err(db_error)?;
    let mut seen = 0;
    let mut result = Vec::new();
    let mut records = std::collections::BTreeSet::new();
    while let Some(row) = rows.next().map_err(db_error)? {
        seen += 1;
        if seen > p.query_rows {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let verified = record_membership(c, p, row, b)?;
        let intent = row
            .get_ref(3)
            .map_err(db_error)?
            .as_str()
            .map_err(|_| Error("CORRUPT_STORE"))?;
        if intent.len() > 256 {
            return Err(Error("CORRUPT_STORE"));
        }
        if !ids.contains(intent) {
            return Err(Error("CORRUPT_STORE"));
        }
        if !records.insert(intent.to_owned()) {
            return Err(Error("CORRUPT_STORE"));
        }
        result.push(owned_proof(c, verified, b)?);
    }
    if records != ids {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(result)
}
fn append(
    store: &mut Store<'_>,
    intent: &str,
    kind: &str,
    data: Value,
    b: &mut Budget,
) -> Result<Value, Error> {
    let all = read(&store.connection, store.profile, intent, b)?
        .into_iter()
        .collect::<Vec<_>>();
    append_known(store, intent, kind, data, b, &all)
}
// Only called with the complete inventory authenticated in this same fenced
// invocation. The caller accounts for its own additions; no external SQL or
// callbacks with Store access occur between proof and these immutable appends.
fn append_known(
    store: &mut Store<'_>,
    intent: &str,
    kind: &str,
    data: Value,
    b: &mut Budget,
    all: &[Value],
) -> Result<Value, Error> {
    require(&store.root, store.profile)?;
    store.artifact_owner()?;
    valid_intent(intent)?;
    let data_bytes = identity::canonical_size(&data, store.profile.limits)?;
    native_bytes(&store.connection, data_bytes, 1)?;
    b.memory(
        data_bytes
            .checked_add(8192)
            .and_then(|n| n.checked_mul(128))
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    let payload = object!({"kind":kind,"intent_id":intent,"data":data});
    validate_payload(&payload, store.profile)?;
    let stage = if kind == "RECEIPT" {
        let stage = all
            .iter()
            .find(|r| r["receipt"]["intent_id"] == payload["data"]["stage_intent"])
            .ok_or(Error("CORRUPT_STORE"))?;
        if stage["record"]["payload"]["kind"] != "STAGE"
            || payload["data"]["stage_intent"]
                != derived_intent("stage", intent, store.profile.limits)?
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let stage_bytes = identity::canonical_size(stage, store.profile.limits)?;
        native_bytes(&store.connection, stage_bytes, 1)?;
        b.memory(
            stage_bytes
                .checked_mul(128)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        Some(stage.clone())
    } else {
        None
    };
    let canonical_payload = identity::CanonicalValue::new(&payload, store.profile.limits)?;
    let raw = canonical_payload.as_bytes();
    // One admitted encoding now serves identity and record insertion too.
    // Encoding, both hashes and SQL byte binding retain four byte-visits;
    // neither of the former repeated encodings/output copies is executed.
    native_bytes(&store.connection, raw.len(), 4)?;
    let id = canonical_payload.content_id("observation")?;
    // The original intent is independently checked even when a targeted key
    // query returned no candidates. An orphan cannot become a duplicate insert.
    if let Some(old) = all.iter().find(|v| v["receipt"]["intent_id"] == intent) {
        if old["record"]["payload"] != payload {
            return Err(Error("INTENT_COLLISION"));
        }
        return Ok(old.clone());
    }
    if let Some(old) = read(&store.connection, store.profile, intent, b)? {
        if old["record"]["payload"] != payload {
            return Err(Error("INTENT_COLLISION"));
        }
        return Ok(old);
    }
    let keys = lookup_keys(&payload, stage.as_ref(), store.profile)?;
    admit_write(&store.root, &store.connection, store.profile)?;
    #[cfg(test)]
    if kind == "RECEIPT" || kind == "ITURN" {
        crash_tests::before_receipt(&store.connection);
    }
    let tx = store
        .connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(db_error)?;
    if stamp(&tx)? != store.stamp {
        return Err(Error("STALE_OWNER"));
    }
    let next = publication::cut(&tx)?
        .checked_add(1)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let receipt = object!({"intent_id":intent,"record_id":id,"incarnation":store.stamp.incarnation,"owner_generation":store.stamp.generation.to_string(),"committed_sequence":next.to_string(),"lookup_keys":keys});
    let request = context_request_digest(OP, &id, store.profile)?;
    let prepared = prepare_receipt(
        &tx,
        Intent {
            id: intent,
            operation: OP,
            request_digest: &request,
        },
        &store.stamp.incarnation,
        next,
        &receipt,
        store.profile,
    )?;
    let encoded = canonical(&receipt, store.profile)?;
    let key_bodies = keys
        .iter()
        .map(|key| {
            identity::CanonicalValue::new(
                &key_receipt_body(indexed::is_kind(&payload["kind"]), next, intent, &id, key),
                write_limits(store.profile)?,
            )
        })
        .collect::<Result<Vec<_>, Error>>()?;
    let key_bytes = key_bodies.iter().try_fold(0usize, |sum, body| {
        sum.checked_add(body.as_bytes().len())
            .ok_or(Error("RESOURCE_LIMIT"))
    })?;
    let last = next
        .checked_add(keys.len() as i64)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let mut current = state(&tx)?;
    current["last_sequence"] = object!(last.to_string());
    let count = current["record_count"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?
        .parse::<u64>()
        .map_err(|_| Error("CORRUPT_STORE"))?;
    current["record_count"] = object!(
        count
            .checked_add(1)
            .ok_or(Error("RESOURCE_LIMIT"))?
            .to_string()
    );
    let required = raw
        .len()
        .checked_mul(2)
        .and_then(|n| n.checked_add(encoded.len() * 4))
        .and_then(|n| n.checked_add(key_bytes * 2))
        .and_then(|n| n.checked_add(canonical(&current, store.profile).ok()?.len()))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if required > store.profile.limit("transaction_batch_bytes")? {
        return Err(Error("RESOURCE_LIMIT"));
    }
    // `required` is the aggregate simultaneously retained transaction encoding,
    // not another traversal of every payload. The four writer passes above cover
    // encoding/hash/binding; SQL work remains on the enclosing native meter.
    b.memory(required)?;
    native_bytes(&tx, key_bytes, 2)?;
    insert_record_prepared(
        &tx,
        &id,
        "observation",
        &canonical_payload,
        next,
        store.profile,
    )?;
    fact(
        &tx,
        next,
        &store.stamp,
        intent,
        KIND,
        &receipt,
        store.profile,
    )?;
    prepared.write(&tx)?;
    tx.execute(
        "INSERT INTO read_projection_versions VALUES(?1,'1',?2,?3,NULL,0,?4,?5)",
        params![
            INDEX,
            intent,
            next,
            encoded,
            identity::blob_digest(&encoded)
        ],
    )
    .map_err(db_error)?;
    for (ordinal, key) in keys.iter().enumerate() {
        let key_sequence = next + ordinal as i64 + 1;
        let body = &key_bodies[ordinal];
        fact_prepared(&tx, key_sequence, &store.stamp, key, KEY_FACT, body)?;
        tx.execute(
            "UPDATE facts SET causal_sequence=?1 WHERE sequence=?2",
            params![next, key_sequence],
        )
        .map_err(db_error)?;
        tx.execute(
            "INSERT INTO read_projection_versions VALUES(?1,'2',?2,?3,NULL,0,?4,?5)",
            params![
                LOOKUP,
                format!("{key}:{intent}"),
                key_sequence,
                body.as_bytes(),
                identity::blob_digest(body.as_bytes())
            ],
        )
        .map_err(db_error)?;
    }
    #[cfg(test)]
    if kind == "ITURN" {
        crash_tests::boundary("cursor")?;
    }
    tx.execute("UPDATE workspace_header SET last_sequence=?1,record_count=record_count+1 WHERE singleton=1",[last]).map_err(db_error)?;
    projection(&tx, "workspace", last, &current, store.profile)?;
    #[cfg(test)]
    if kind == "RECEIPT" || kind == "ITURN" {
        crash_tests::boundary("precommit")?;
    }
    tx.commit().map_err(db_error)?;
    #[cfg(test)]
    if kind == "RECEIPT" || kind == "ITURN" {
        crash_tests::boundary("postcommit")?;
    }
    let mut result = object!({"record":{"schema_version":1,"record_type":"observation","record_id":id,"payload":payload},"receipt":receipt});
    if let Some(stage) = stage {
        result["stage"] = stage;
    }
    Ok(result)
}

/// Submitted scan outcome; the store still authenticates the scan and candidate.
pub struct ObservationOutcomeInput<'a> {
    pub scan: &'a str,
    pub candidate: &'a str,
    pub status: &'a str,
    pub receipts: &'a [Value],
    pub index: usize,
    pub empty_list: Option<&'a model::CompletedList>,
}

impl Store<'_> {
    pub fn observation_invocation<T>(
        &mut self,
        f: impl FnOnce(&mut Self, &mut Budget) -> Result<T, Error>,
    ) -> Result<T, Error> {
        require(&self.root, self.profile)?;
        let operation = read_operation::Operation::begin_at_root(
            &self.connection,
            self.profile,
            &self.root,
            std::time::Instant::now(),
        )?;
        let mut b = read_operation::observation_budget(&self.connection, self.profile)?;
        journal_structure(&self.connection, self.profile, &mut b)?;
        let result = f(self, &mut b);
        operation.finish(&self.connection, result)
    }
    pub fn observation_read(&self, intent: &str, b: &mut Budget) -> Result<Option<Value>, Error> {
        require(&self.root, self.profile)?;
        journal_structure(&self.connection, self.profile, b)?;
        read(&self.connection, self.profile, intent, b)
    }
    /// Read only the deterministic replay namespace under one complete journal
    /// proof. Prefix authority is checked before the parent can be interpreted.
    pub fn observation_replay_history(
        &self,
        parent: &str,
        scan: &str,
        index: usize,
        b: &mut Budget,
    ) -> Result<(Option<Value>, Option<Value>), Error> {
        require(&self.root, self.profile)?;
        journal_structure(&self.connection, self.profile, b)?;
        valid_intent(parent)?;
        let first = derived_intent("0", parent, b.limits)?;
        let first_stage = derived_intent("stage", &first, b.limits)?;
        let parent_stage = derived_intent("stage", parent, b.limits)?;
        // Same-cut journal authentication has already excluded orphan facts,
        // projections and typed remnants. Scalar primary absence is sufficient;
        // every present intent still goes through the full native reader.
        read_operation::step(&self.connection, 4)?;
        let present: (bool, bool, bool, bool) = self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM intents WHERE intent_id=?1), EXISTS(SELECT 1 FROM intents WHERE intent_id=?2), EXISTS(SELECT 1 FROM intents WHERE intent_id=?3), EXISTS(SELECT 1 FROM intents WHERE intent_id=?4)",
            params![first, first_stage, parent_stage, parent],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        ).map_err(db_error)?;
        let mut prefix = None;
        for (id, stage, complete, exists) in [
            (first, false, false, present.0),
            (first_stage, true, false, present.1),
            (parent_stage, true, true, present.2),
        ] {
            if !exists {
                continue;
            }
            let record =
                read(&self.connection, self.profile, &id, b)?.ok_or(Error("CORRUPT_STORE"))?;
            let kind = &record["record"]["payload"]["kind"];
            let data = observation_data(&record);
            if (stage && kind != "STAGE")
                || (!stage && kind != "RECEIPT" && kind != "ALIAS")
                || data["scan_intent"] != scan
                || !exact_unsigned_decimal(data.get("candidate_index"), index)
                || data["list_complete"] != complete
                || (!complete && data["entry_index"] != "0")
            {
                return Err(Error("INTENT_COLLISION"));
            }
            prefix = Some(record);
            break;
        }
        let prior = if present.3 {
            Some(read(&self.connection, self.profile, parent, b)?.ok_or(Error("CORRUPT_STORE"))?)
        } else {
            None
        };
        Ok((prefix, prior))
    }
    pub fn observation_register(
        &mut self,
        intent: &str,
        registration: &Registration,
        root: Value,
        b: &mut Budget,
    ) -> Result<Value, Error> {
        read_operation::check_observation_budget(&self.connection, b)?;
        let scope = registration.id(self.profile.limits)?;
        if let Some(prior) = read(&self.connection, self.profile, intent, b)? {
            let payload = &prior["record"]["payload"];
            if payload["kind"] != "SOURCE"
                || payload["data"]["registration"] != *registration.value()
                || payload["data"]["root"] != root
            {
                return Err(Error("INTENT_COLLISION"));
            }
            return Ok(prior);
        }
        let all = selected(
            &self.connection,
            self.profile,
            &[lookup_key(
                object!([
                    "source",
                    registration.value()["source_id"],
                    registration.value()["channel_id"],
                    registration.value()["scope_revision"]
                ]),
                self.profile,
            )?],
            0,
            self.profile.query_rows,
            b,
        )?;
        for prior in &all {
            let p = &prior["record"]["payload"];
            if p["kind"] != "SOURCE" || p["data"]["scope_id"] != scope {
                return Err(Error("OBSERVATION_REGISTRATION_CONFLICT"));
            }
            if p["kind"] == "SOURCE" && p["data"]["scope_id"] == scope {
                if p["data"]["root"] != root {
                    return Err(Error("OBSERVATION_SCOPE_MISMATCH"));
                }
                return Ok(prior.clone());
            }
        }
        append_known(
            self,
            intent,
            "SOURCE",
            object!({"registration":registration.value(),"scope_id":scope,"root":root}),
            b,
            &all,
        )
    }
    pub fn observation_scan(
        &mut self,
        intent: &str,
        source_intent: &str,
        page: Value,
        previous: Option<&str>,
        page_limit: usize,
        b: &mut Budget,
    ) -> Result<Value, Error> {
        read_operation::check_observation_budget(&self.connection, b)?;
        let source = read(&self.connection, self.profile, source_intent, b)?
            .ok_or(Error("OBSERVATION_SOURCE_NOT_REGISTERED"))?;
        if source["record"]["payload"]["kind"] != "SOURCE" {
            return Err(Error("OBSERVATION_SOURCE_NOT_REGISTERED"));
        }
        let data = object!({"source_intent":source_intent,"epoch":intent,"candidates":page["candidates"],"completeness":"INCOMPLETE","directory_version":page["directory_version"],"next_offset":page["next_offset"],"previous_scan":previous,"page_limit":page_limit.to_string()});
        valid_intent(intent)?;
        validate_data(Some("SCAN"), &data, self.profile)?;
        let birth = publication::cut(&self.connection)?
            .checked_add(1)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        validate_scan_bindings(&self.connection, self.profile, intent, &data, birth, b).map_err(
            |error| {
                if error.0 == "CORRUPT_STORE" {
                    Error("INVALID_OBSERVATION_CURSOR")
                } else {
                    error
                }
            },
        )?;
        append(self, intent, "SCAN", data, b)
    }
    pub fn observation_outcome(
        &mut self,
        intent: &str,
        input: ObservationOutcomeInput<'_>,
        b: &mut Budget,
    ) -> Result<Value, Error> {
        let ObservationOutcomeInput {
            scan,
            candidate,
            status,
            receipts,
            index,
            empty_list,
        } = input;
        read_operation::check_observation_budget(&self.connection, b)?;
        let scan_record = read(&self.connection, self.profile, scan, b)?
            .ok_or(Error("INVALID_OBSERVATION_CURSOR"))?;
        let sd = &scan_record["record"]["payload"]["data"];
        let selected = sd["candidates"]
            .as_array()
            .and_then(|a| a.get(index))
            .ok_or(Error("INVALID_OBSERVATION_CURSOR"))?;
        if scan_record["record"]["payload"]["kind"] != "SCAN" || selected["locator"] != candidate {
            return Err(Error("INVALID_OBSERVATION_CURSOR"));
        }
        if status == "INGESTED_LIST" {
            let list = empty_list.ok_or(Error("INVALID_OBSERVATION_PROGRESS"))?;
            let source = read(
                &self.connection,
                self.profile,
                model::text(&sd["source_intent"])?,
                b,
            )?
            .ok_or(Error("CORRUPT_STORE"))?;
            if !list.entries().is_empty()
                || !receipts.is_empty()
                || source["record"]["payload"]["data"]["scope_id"] != list.registration_id()
                || model::count(&selected["witness"]["size"])? != list.encoded_bytes() as u64
            {
                return Err(Error("INVALID_OBSERVATION_PROGRESS"));
            }
        } else if empty_list.is_some() || !receipts.is_empty() {
            return Err(Error("INVALID_OBSERVATION_PROGRESS"));
        }
        let ids: Vec<_> = receipts
            .iter()
            .map(|v| v["receipt"]["intent_id"].clone())
            .collect();
        append(
            self,
            intent,
            "OUTCOME",
            object!({"scan_intent":scan,"candidate":candidate,"status":status,"receipt_intents":ids,"candidate_index":index.to_string(),"empty_list":empty_list.map(|list|list.value())}),
            b,
        )
    }
    /// Native controller supplies a held-descriptor witness; all semantic bytes
    /// and registration are validated again here before managed installation.
    pub fn observation_ingest(
        &mut self,
        intent: &str,
        data: Value,
        raw: &[u8],
        list: &model::CompletedList,
        b: &mut Budget,
        mut recheck: impl FnMut() -> Result<(), Error>,
    ) -> Result<Value, Error> {
        read_operation::check_observation_budget(&self.connection, b)?;
        require(&self.root, self.profile)?;
        self.artifact_owner()?;
        valid_intent(intent)?;
        validate_data(Some("STAGE"), &data, self.profile)?;
        let source_intent = model::text(&data["source_intent"])?;
        let source = read(&self.connection, self.profile, source_intent, b)?
            .ok_or(Error("OBSERVATION_SOURCE_NOT_REGISTERED"))?;
        let sd = &source["record"]["payload"]["data"];
        if source["record"]["payload"]["kind"] != "SOURCE" || sd["root"] != data["root"] {
            return Err(Error("OBSERVATION_SCOPE_MISMATCH"));
        }
        let reg = Registration::parse(&sd["registration"], self.profile.limits)?;
        // CompletedList is constructed only by its bounded sealed-wire parser.
        // Bind that proof to this authenticated registration and exact payload;
        // do not encode and parse the same list for a second time.
        b.bytes(list.encoded_bytes(), 1)?;
        if list.registration_id() != reg.id(self.profile.limits)? || list.value() != &data["list"] {
            return Err(Error("INVALID_OBSERVATION_SEAL"));
        }
        let scan = read(
            &self.connection,
            self.profile,
            model::text(&data["scan_intent"])?,
            b,
        )?
        .ok_or(Error("INVALID_OBSERVATION_CURSOR"))?;
        let scan_data = &scan["record"]["payload"]["data"];
        let candidate = object!({"locator":data["list_locator"],"witness":data["list_witness"]});
        let candidate_index = usize::try_from(model::count(&data["candidate_index"])?)
            .map_err(|_| Error("INVALID_OBSERVATION_CURSOR"))?;
        if scan["record"]["payload"]["kind"] != "SCAN"
            || scan_data["source_intent"] != source_intent
            || scan_data["candidates"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?
                .get(candidate_index)
                != Some(&candidate)
            || model::count(&data["list_witness"]["size"])? != list.encoded_bytes() as u64
        {
            return Err(Error("INVALID_OBSERVATION_CURSOR"));
        }
        let entry = entry(&data)?;
        model::event::validate(raw, b)?;
        let digest = identity::blob_digest(raw);
        if entry["source_digest"] != digest
            || model::count(&entry["byte_count"])? != raw.len() as u64
            || data["blob_digest"] != digest
        {
            return Err(Error("OBSERVATION_SOURCE_CORRUPT"));
        }
        let key = physical_key(
            &reg,
            entry,
            &data["root"],
            &data["file"],
            self.profile.limits,
        )?;
        if data["physical_key"] != key
            || data["logical_key"] != model::logical_key(&reg, entry, self.profile.limits)?
        {
            return Err(Error("INVALID_OBSERVATION_IDENTITY"));
        }
        let mut keys = lookup_keys(&object!({"kind":"STAGE","data":data}), None, self.profile)?;
        keys.push(lookup_key(
            object!(["physical-receipt", data["physical_key"]]),
            self.profile,
        )?);
        let mut all = selected(
            &self.connection,
            self.profile,
            &keys,
            0,
            self.profile.query_rows,
            b,
        )?;
        if all.len() == self.profile.query_rows {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if all
            .iter()
            .filter(|v| v["record"]["payload"]["kind"] == "RECEIPT")
            .count()
            > 1
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let previous = data["previous_receipts"]
            .as_array()
            .ok_or(Error("INVALID_OBSERVATION"))?;
        let ordinal = list
            .entries()
            .iter()
            .position(|e| e == entry)
            .ok_or(Error("INVALID_OBSERVATION"))?;
        if previous.len() != ordinal
            || data["list_complete"] != (ordinal + 1 == list.entries().len())
            || data["file"]["size"] != entry["byte_count"]
        {
            return Err(Error("INVALID_OBSERVATION_PROGRESS"));
        }
        for (index, id) in previous.iter().enumerate() {
            let prior = read(&self.connection, self.profile, model::text(id)?, b)?
                .ok_or(Error("INVALID_OBSERVATION_PROGRESS"))?;
            let payload = &prior["record"]["payload"];
            let prior_data = observation_data(&prior);
            if payload["kind"] != "RECEIPT"
                || self::entry(prior_data)? != &list.entries()[index]
                || prior_data["source_intent"] != data["source_intent"]
            {
                return Err(Error("INVALID_OBSERVATION_PROGRESS"));
            }
        }
        if let Some(old) = read(&self.connection, self.profile, intent, b)? {
            if old["record"]["payload"]["kind"] == "RECEIPT" {
                // This API accepts a submitted request, not a source-free lookup.
                // Every member (including scan/index/progress) binds the retry.
                if observation_data(&old) != &data {
                    return Err(Error("INTENT_COLLISION"));
                }
                if verify_raw_bytes(&self.root, &self.connection, self.profile, &data, b)? != raw {
                    return Err(Error("IDENTITY_COLLISION"));
                }
                return Ok(old);
            }
            if old["record"]["payload"]["kind"] != "ALIAS" {
                return Err(Error("INTENT_COLLISION"));
            }
            // ALIAS equality is checked by append_known against the fully
            // validated request below; original offline retrieval uses read.
        }
        for prior in &all {
            let payload = &prior["record"]["payload"];
            if payload["kind"] != "RECEIPT" && payload["kind"] != "STAGE" {
                continue;
            }
            let old = observation_data(prior);
            if old["source_intent"] == data["source_intent"]
                && old["list_locator"] == data["list_locator"]
                && (old["list_witness"] != data["list_witness"] || old["list"] != data["list"])
            {
                return Err(Error("OBSERVATION_IMMUTABILITY_CONFLICT"));
            }
            let old_entry = self::entry(old)?;
            if old["source_intent"] == data["source_intent"]
                && (old_entry["immutable_version"] == entry["immutable_version"]
                    || old_entry["locator"] == entry["locator"])
            {
                if old["physical_key"] != key || old_entry != entry {
                    return Err(Error("OBSERVATION_IMMUTABILITY_CONFLICT"));
                }
                if payload["kind"] == "RECEIPT" {
                    // Raw input was schema-validated above. Exact byte equality
                    // carries that result to the retained copy without reparsing.
                    if verify_raw_bytes(&self.root, &self.connection, self.profile, old, b)? != raw
                    {
                        return Err(Error("IDENTITY_COLLISION"));
                    }
                    let capture = if old["list"] == data["list"]
                        && old["list_locator"] == data["list_locator"]
                        && old["list_witness"] == data["list_witness"]
                    {
                        Value::Null
                    } else {
                        object!({"list":data["list"],"locator":data["list_locator"],"witness":data["list_witness"]})
                    };
                    let alias = object!({"receipt_intent":prior["receipt"]["intent_id"],"scan_intent":data["scan_intent"],"candidate_index":data["candidate_index"],"entry_index":data["entry_index"],"list_complete":data["list_complete"],"previous_receipts":data["previous_receipts"],"list_capture":capture});
                    recheck()?;
                    let mut result = append_known(self, intent, "ALIAS", alias, b, &all)?;
                    result["target"] = prior.clone();
                    return Ok(result);
                }
            }
        }
        b.stage(raw.len())?;
        b.bytes(raw.len(), 8)?;
        let stage_intent = derived_intent("stage", intent, self.profile.limits)?;
        recheck()?;
        let stage = append_known(self, &stage_intent, "STAGE", data.clone(), b, &all)?;
        #[cfg(test)]
        crash_tests::boundary("stage")?;
        all.push(stage);
        if let Some(state) = retention_state::blob(
            &self.connection,
            self.profile,
            &digest,
            publication::cut(&self.connection)?,
        )? && state.availability != retention_state::BlobAvailability::AvailableVerified
        {
            return Err(Error("ARTIFACT_UNAVAILABLE"));
        }
        let name = artifacts::object_name(&digest)?;
        let pending = format!("observation-{}.pending", &digest[7..]);
        self.root.filesystem(
            raw.len()
                .checked_add(self.profile.limit("transaction_batch_bytes")? * 64)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        self.root.install_capture(&name, &pending, raw)?;
        let file = self
            .root
            .open_file(&name, false, false)?
            .ok_or(Error("ARTIFACT_UNAVAILABLE"))?;
        retention_state::installed(self, &digest, &file, &stage_intent)?;
        if verify_raw_bytes(&self.root, &self.connection, self.profile, &data, b)? != raw {
            return Err(Error("IDENTITY_COLLISION"));
        }
        recheck()?;
        #[cfg(test)]
        crash_tests::boundary("bytes")?;
        append_known(
            self,
            intent,
            "RECEIPT",
            object!({"stage_intent":stage_intent}),
            b,
            &all,
        )
    }
}
pub fn derived_intent(role: &str, id: &str, limits: Limits) -> Result<String, Error> {
    let digest = identity::content_id("contract", &object!({"role":role,"id":id}), limits)?;
    Ok(format!(
        "command:r128:{}",
        &digest[digest.len() - 64..digest.len() - 32]
    ))
}
pub fn physical_key(
    r: &Registration,
    e: &Value,
    root: &Value,
    file: &Value,
    limits: Limits,
) -> Result<String, Error> {
    identity::content_id(
        "observation",
        &object!({"kind":"PHYSICAL_RECEIPT_KEY_V1","wire":model::WIRE,"source":r.id(limits)?,"immutable_version":e["immutable_version"],"locator":e["locator"],"byte_length":e["byte_count"],"source_digest":e["source_digest"],"frame_ordinal":"0","byte_offset":"0","root":root,"file":file}),
        limits,
    )
}
fn verify_bytes(
    root: &Root,
    c: &Connection,
    p: &OperationalProfile,
    data: &Value,
    b: &mut Budget,
) -> Result<Vec<u8>, Error> {
    let bytes = verify_raw_bytes(root, c, p, data, b)?;
    model::event::validate(&bytes, b)?;
    Ok(bytes)
}
fn verify_raw_bytes(
    root: &Root,
    c: &Connection,
    p: &OperationalProfile,
    data: &Value,
    b: &mut Budget,
) -> Result<Vec<u8>, Error> {
    let digest = model::digest(&data["blob_digest"])?;
    let availability = retention_state::blob(c, p, digest, publication::cut(c)?)?
        .ok_or(Error("ARTIFACT_UNREGISTERED"))?;
    verify_available_raw_bytes(root, data, &availability, b)
}

// Same-operation authenticated availability is a typed input, not a caller's
// filename/size assertion. Backup already read it to distinguish loss/deletion;
// avoid a second native state read while retaining every byte/inode/event check.
fn verify_available_raw_bytes(
    root: &Root,
    data: &Value,
    availability: &retention_state::BlobState,
    b: &mut Budget,
) -> Result<Vec<u8>, Error> {
    let digest = model::digest(&data["blob_digest"])?;
    if availability.digest != digest {
        return Err(Error("CORRUPT_STORE"));
    }
    if availability.availability != retention_state::BlobAvailability::AvailableVerified {
        return Err(Error("ARTIFACT_UNAVAILABLE"));
    }
    let count = model::count(&entry(data)?["byte_count"])?;
    if count > b.object_bytes as u64 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    b.bytes(count as usize, 4)?;
    b.memory(count as usize + 512)?;
    b.descriptors(2)?;
    b.work(5)?;
    let name = artifacts::object_name(digest)?;
    let mut file = root
        .open_file(&name, false, false)?
        .ok_or(Error("ARTIFACT_UNAVAILABLE"))?;
    let before = retention_state::FileIdentity::observe(&file)?;
    let copied = root.copied_payload(&name, digest, count)?;
    if (!copied && before != availability.file)
        || before.bytes != count
        || availability.file.bytes != count
    {
        return Err(Error("CORRUPT_ARTIFACT"));
    }
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(count as usize)
        .map_err(|_| Error("RESOURCE_LIMIT"))?;
    bytes.resize(count as usize, 0);
    file.read_exact(&mut bytes)
        .map_err(|_| Error("CORRUPT_ARTIFACT"))?;
    let mut extra = [0];
    if file
        .read(&mut extra)
        .map_err(|_| Error("CORRUPT_ARTIFACT"))?
        != 0
        || retention_state::FileIdentity::observe(&file)? != before
        || retention_state::FileIdentity::observe(
            &root
                .open_file(&name, false, false)?
                .ok_or(Error("ARTIFACT_UNAVAILABLE"))?,
        )? != before
    {
        return Err(Error("CORRUPT_ARTIFACT"));
    }
    if bytes.len() as u64 != count || identity::blob_digest(&bytes) != digest {
        return Err(Error("CORRUPT_ARTIFACT"));
    }
    Ok(bytes)
}
pub(super) fn visit_retained(
    c: &Connection,
    p: &OperationalProfile,
    visit: &mut dyn FnMut(&str) -> Result<(), Error>,
) -> Result<(), Error> {
    let workspace: String = c
        .query_row(
            "SELECT workspace_id FROM workspace_header WHERE singleton=1",
            [],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    let genesis = file_outputs::read_fact(c, p, 1, "WORKSPACE_INITIALIZED", &workspace)?;
    if genesis["record_contracts"]["required_contracts"].get(model::CAPABILITY)
        != Some(&object!(model::CAPABILITY_VERSION))
    {
        return Ok(());
    }
    let mut budget = read_operation::observation_budget(c, p)?;
    // Root absence has the same authority as an ordinary observation miss.
    // Inventory alone cannot discover orphan typed keys with lost primaries.
    journal_structure(c, p, &mut budget)?;
    for record in inventory(c, p, &mut budget)? {
        let payload = &record["record"]["payload"];
        if payload["kind"] == "STAGE" || payload["kind"] == "RECEIPT" {
            visit(model::digest(&observation_data(&record)["blob_digest"])?)?;
        }
    }
    Ok(())
}
impl Snapshot<'_> {
    pub fn observation_intent(&self, intent: &str) -> Result<Value, Error> {
        require_contracts(&self.header)?;
        let operation = self.read_operation()?;
        let result = (|| {
            let mut budget = read_operation::observation_budget(&self.connection, self.profile)?;
            journal_structure(&self.connection, self.profile, &mut budget)?;
            let value = read_at_cut(
                &self.connection,
                self.profile,
                intent,
                self.cut,
                &mut budget,
            )?
            .ok_or(Error("OBSERVATION_INTENT_MISSING"))?;
            read_operation::response(self.profile, &value)?;
            Ok(value)
        })();
        operation.finish(&self.connection, result)
    }
    /// Passive source-free inspection. Raw data is returned as UTF-8 text, never
    /// rounded through structural JSON's numeric representation.
    pub fn observation_inspect(&self, cursor: Option<&str>) -> Result<Value, Error> {
        require_contracts(&self.header)?;
        let operation = self.read_operation()?;
        let result = (|| {
            let mut b = read_operation::observation_budget(&self.connection, self.profile)?;
            journal_structure(&self.connection, self.profile, &mut b)?;
            let cut = publication::cut(&self.connection)?;
            let incarnation = state(&self.connection)?["incarnation"].clone();
            let after = if let Some(cursor) = cursor {
                if cursor.len() > 512 {
                    return Err(Error("INVALID_OBSERVATION_CURSOR"));
                }
                b.structured(cursor.len())?;
                let v = json::parse(cursor.as_bytes(), self.profile.limits)?;
                model::fields(&v, &["incarnation", "cut", "after"])?;
                if v["incarnation"] != incarnation || !exact_sequence(v.get("cut"), cut) {
                    return Err(Error("INVALID_OBSERVATION_CURSOR"));
                }
                let after = i64::try_from(model::count(&v["after"])?)
                    .map_err(|_| Error("INVALID_OBSERVATION_CURSOR"))?;
                if after < 1 || after > cut {
                    return Err(Error("INVALID_OBSERVATION_CURSOR"));
                }
                after
            } else {
                0
            };
            let records = selected(
                &self.connection,
                self.profile,
                &[lookup_key(object!(["receipts"]), self.profile)?],
                after,
                1,
                &mut b,
            )?;
            let mut receipts = Vec::new();
            let mut keys: std::collections::BTreeMap<String, Vec<String>> =
                std::collections::BTreeMap::new();
            for record in &records {
                let p = &record["record"]["payload"];
                if p["kind"] != "RECEIPT" {
                    continue;
                }
                let data = observation_data(record);
                let (availability, raw) =
                    match verify_bytes(&self._root, &self.connection, self.profile, data, &mut b) {
                        Ok(raw) => (
                            "ORIGINAL_RETAINED",
                            Some(String::from_utf8(raw).map_err(|_| Error("CORRUPT_STORE"))?),
                        ),
                        Err(Error("ARTIFACT_UNAVAILABLE")) => ("UNAVAILABLE", None),
                        Err(e) => return Err(e),
                    };
                if let Some(key) = data["logical_key"].as_str() {
                    keys.entry(key.into()).or_default().push(
                        data["blob_digest"]
                            .as_str()
                            .ok_or(Error("CORRUPT_STORE"))?
                            .into(),
                    );
                }
                receipts.push(object!({"native":record,"replay_capability":availability,"raw_event_utf8":raw}));
            }
            let conflicts: Vec<_> = keys
                .into_iter()
                .filter(|(_, v)| v.iter().any(|s| s != &v[0]))
                .map(|(k, _)| k)
                .collect();
            let next_cursor=records.last().map(|v|String::from_utf8(canonical(&object!({"incarnation":incarnation,"cut":cut.to_string(),"after":v["receipt"]["committed_sequence"]}),self.profile)?).map_err(|_|Error("CORRUPT_STORE"))).transpose()?;
            let result = object!({"records":records,"receipts":receipts,"conflicting_logical_keys":conflicts,"logical_conflict_scope":"PAGE_ONLY_USE_COMPARE_FOR_CROSS_PAGE","next_cursor":next_cursor,"complete_at_cut":records.is_empty(),"cut":cut.to_string(),"applied_cut":null,"directory_completeness":"UNKNOWN"});
            read_operation::response(self.profile, &result)?;
            Ok(result)
        })();
        operation.finish(&self.connection, result)
    }
    /// Exact pairwise logical comparison across bounded receipt pages. A digest
    /// is storage addressing only; equality is decided on retained original bytes.
    pub fn observation_compare(&self, left: &str, right: &str) -> Result<Value, Error> {
        require_contracts(&self.header)?;
        let operation = self.read_operation()?;
        let result = (|| {
            let mut b = read_operation::observation_budget(&self.connection, self.profile)?;
            journal_structure(&self.connection, self.profile, &mut b)?;
            let a = read(&self.connection, self.profile, left, &mut b)?
                .ok_or(Error("OBSERVATION_RECEIPT_MISSING"))?;
            let z = read(&self.connection, self.profile, right, &mut b)?
                .ok_or(Error("OBSERVATION_RECEIPT_MISSING"))?;
            if a["record"]["payload"]["kind"] != "RECEIPT"
                || z["record"]["payload"]["kind"] != "RECEIPT"
            {
                return Err(Error("OBSERVATION_RECEIPT_MISSING"));
            }
            let ad = observation_data(&a);
            let zd = observation_data(&z);
            let status = if ad["logical_key"].is_null() || ad["logical_key"] != zd["logical_key"] {
                "INCOMPARABLE"
            } else {
                let aa = verify_bytes(&self._root, &self.connection, self.profile, ad, &mut b)?;
                let zz = verify_bytes(&self._root, &self.connection, self.profile, zd, &mut b)?;
                b.bytes(aa.len().max(zz.len()), 1)?;
                if aa == zz
                    && ad["list"]["payload"]["event_schema_bundle_digest"]
                        == zd["list"]["payload"]["event_schema_bundle_digest"]
                {
                    "SAME_LOGICAL_EVENT"
                } else {
                    "CONFLICT"
                }
            };
            Ok(
                object!({"left":left,"right":right,"status":status,"applied_cut":null,"producer_order":"INCOMPARABLE"}),
            )
        })();
        operation.finish(&self.connection, result)
    }
}
