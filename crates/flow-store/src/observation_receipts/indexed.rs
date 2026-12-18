//! Indexed observations extend the existing observation journal, key witnesses,
//! owner fence and append transaction. No independently authoritative side index.
use super::*;

const PROJECTION_CODEC: &str = "PHYSICAL_WITNESS_GROUPS/2";

/// Runtime submission, not an authenticated continuation or publication grant.
pub struct IndexedTurnInput<'a> {
    pub discovery: Option<&'a Value>,
    pub selection: Option<&'a Value>,
    pub raw: &'a [u8],
    pub file: Value,
    pub status: &'a str,
    pub retry: Value,
}

#[derive(Default)]
pub(super) struct NativeViews {
    pub(super) projection: Option<Value>,
    pub(super) discovery: Option<Value>,
}

/// Immutable native continuation input, minted only after complete journal and
/// parent validation. Its operation identity alone grants no authority: reuse
/// also requires the same connection mutation count, fact cut and fenced owner.
/// A discovery append invalidates it and forces complete reauthentication.
pub struct IndexedContext {
    value: Value,
    operation: read_operation::PureInvocationGuard,
    mutations: u64,
    cut: i64,
    owner: OwnerStamp,
}
impl std::ops::Deref for IndexedContext {
    type Target = Value;
    fn deref(&self) -> &Value {
        &self.value
    }
}
impl IndexedContext {
    fn mint(store: &Store<'_>, value: Value, b: &mut Budget) -> Result<Self, Error> {
        b.memory(2048)?;
        Ok(Self {
            value,
            operation: read_operation::current_invocation_guard(&store.connection)?,
            mutations: store.connection.total_changes(),
            cut: publication::cut(&store.connection)?,
            owner: store.stamp.clone(),
        })
    }
    fn is_current(&self, store: &Store<'_>) -> Result<bool, Error> {
        Ok(self.operation.matches(&store.connection)
            && self.mutations == store.connection.total_changes()
            && self.owner == store.stamp
            && self.cut == publication::cut(&store.connection)?)
    }
}
use flow_model::observation::indexed as wire;

#[cfg(test)]
#[test]
fn byte_scalar_capture_roundtrips_every_byte_and_rejects_nonbyte_scalars() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/prepared-python-linux-dx008.json"),
        true,
    )
    .unwrap();
    let mut b = Budget::new(&p).unwrap();
    let raw = (0u8..=255).collect::<Vec<_>>();
    let encoded = encode_capture(&raw, &mut b).unwrap();
    assert_eq!(decode_capture(&object!(encoded), &mut b).unwrap(), raw);
    assert_eq!(
        decode_capture(&object!("λ"), &mut b).unwrap_err().0,
        "CORRUPT_STORE"
    );
    assert_eq!(
        decode_capture(&object!("x".repeat(1025)), &mut b)
            .unwrap_err()
            .0,
        "RESOURCE_LIMIT"
    );
}

pub(super) fn is_kind(kind: &Value) -> bool {
    matches!(
        kind.as_str(),
        Some("IGENERATION" | "ICATALOG" | "IDISCOVERY" | "IRAW" | "ITURN")
    )
}
fn require_indexed(c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
    let workspace = workspace_id(c)?;
    let genesis = file_outputs::read_fact(c, p, 1, "WORKSPACE_INITIALIZED", &workspace)?;
    if genesis["record_contracts"]["required_contracts"].get(wire::CAPABILITY)
        != Some(&object!(wire::CAPABILITY_VERSION))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

fn workspace_id(c: &Connection) -> Result<String, Error> {
    c.query_row(
        "SELECT workspace_id FROM workspace_header WHERE singleton=1",
        [],
        |r| r.get(0),
    )
    .map_err(db_error)
}

fn source_witness(r: &wire::Registration, root: &Value) -> Result<Option<wire::SealedS3>, Error> {
    if r.is_sealed_s3() {
        return wire::SealedS3::parse(root).map(Some);
    }
    root_witness(root)?;
    if model::count(&root["mode"])? & 0o022 != 0 {
        return Err(Error("UNSAFE_OBSERVATION_SOURCE"));
    }
    Ok(None)
}

fn capture_witness(witness: &Value) -> Result<(), Error> {
    if wire::SealedS3::matches_wire(witness) {
        wire::SealedS3::parse(witness).map(|_| ())
    } else {
        file_witness(witness)
    }
}

fn segment_witness(
    r: &wire::Registration,
    root: &Value,
    file: &Value,
    segment: &Value,
) -> Result<(), Error> {
    if r.is_sealed_s3() {
        if file != root {
            return Err(Error("OBSERVATION_SCOPE_MISMATCH"));
        }
        let sealed = wire::SealedS3::parse(root)?;
        if sealed.reference().byte_count() != model::count(&segment["byte_count"])?
            || sealed.reference().blob_digest() != segment["source_digest"]
        {
            return Err(Error("OBSERVATION_SOURCE_CORRUPT"));
        }
    } else {
        file_witness(file)?;
        if file["size"] != segment["byte_count"] || model::count(&file["mode"])? & 0o022 != 0 {
            return Err(Error("OBSERVATION_SOURCE_CORRUPT"));
        }
    }
    Ok(())
}
pub(super) fn validate_data(
    kind: Option<&str>,
    d: &Value,
    p: &OperationalProfile,
) -> Result<(), Error> {
    match kind {
        Some("IGENERATION") => {
            model::fields(d, &["registration", "root"])?;
            let r = wire::Registration::parse(&d["registration"], p.limits)?;
            source_witness(&r, &d["root"])?;
            if d["registration"]["source"]["operational_profile_id"] != p.profile_id {
                return Err(Error("INVALID_OBSERVATION"));
            }
        }
        Some("ICATALOG") => {
            model::fields(d, &["sources"])?;
            let sources = d["sources"]
                .as_array()
                .ok_or(Error("INVALID_OBSERVATION"))?;
            if sources.is_empty() || sources.len() > p.query_rows {
                return Err(Error("RESOURCE_LIMIT"));
            }
            let mut unique = std::collections::BTreeSet::new();
            for id in sources {
                valid_intent(model::text(id)?)?;
                if !unique.insert(id.as_str()) {
                    return Err(Error("INVALID_OBSERVATION"));
                }
            }
        }
        Some("IDISCOVERY") => {
            model::fields(
                d,
                &[
                    "source_intent",
                    "head",
                    "head_witness",
                    "chain",
                    "chain_ref",
                    "turn_request",
                ],
            )?;
            valid_intent(model::text(&d["source_intent"])?)?;
            capture_witness(&d["head_witness"])?;
            let chain = d["chain"].as_array().ok_or(Error("INVALID_OBSERVATION"))?;
            if chain.len() > p.query_rows || (d["chain_ref"].is_null() && chain.is_empty()) {
                return Err(Error("RESOURCE_LIMIT"));
            }
            if !d["chain_ref"].is_null() {
                valid_intent(model::text(&d["chain_ref"])?)?;
                if !chain.is_empty() {
                    return Err(Error("INVALID_OBSERVATION"));
                }
            }
        }
        Some("IRAW") => {
            model::fields(
                d,
                &[
                    "parent_intent",
                    "discovery_intent",
                    "segment_index",
                    "file_witness",
                    "capture_bytes",
                ],
            )?;
            valid_intent(model::text(&d["parent_intent"])?)?;
            valid_intent(model::text(&d["discovery_intent"])?)?;
            model::count(&d["segment_index"])?;
            capture_witness(&d["file_witness"])?;
            if !d["capture_bytes"].is_string() {
                return Err(Error("INVALID_OBSERVATION"));
            }
        }
        Some("ITURN") => {
            let fields = [
                "catalog_intent",
                "previous_turn",
                "source_intent",
                "previous_source_turn",
                "discovery_intent",
                "segment_index",
                "capture_bytes",
                "capture_codec",
                "file_witness",
                "status",
                "retry_key",
                "progress",
                "projection_delta",
                "projection_codec",
                "input_cut",
                "next_source",
                "occurrences",
                "projector_version",
                "event_schema_bundle_digest",
                "facet_schema_bundle_digest",
                "disposition_intent",
                "cuts",
                "raw_ack",
            ];
            model::fields(
                d,
                &fields[..fields.len() - usize::from(d.get("raw_ack").is_none())],
            )?;
            if let Some(ack) = d.get("raw_ack") {
                valid_intent(model::text(ack)?)?;
                if d["status"] != "APPLIED" {
                    return Err(Error("INVALID_OBSERVATION"));
                }
            }
            for key in ["catalog_intent", "source_intent"] {
                valid_intent(model::text(&d[key])?)?;
            }
            for key in ["previous_turn", "previous_source_turn", "discovery_intent"] {
                if !d[key].is_null() {
                    valid_intent(model::text(&d[key])?)?;
                }
            }
            model::count(&d["segment_index"])?;
            model::count(&d["next_source"])?;
            model::fields(&d["cuts"], &["discovered", "ingested", "applied"])?;
            if !d["cuts"]["discovered"].is_null() {
                valid_intent(model::text(&d["cuts"]["discovered"])?)?;
            }
            for key in ["ingested", "applied"] {
                if !d["cuts"][key].is_null() {
                    model::digest(&d["cuts"][key])?;
                }
            }
            if ![
                "APPLIED",
                "UNCHANGED",
                "CLOSED",
                "POISON",
                "POISON_UNCHANGED",
            ]
            .contains(&model::text(&d["status"])?)
            {
                return Err(Error("INVALID_OBSERVATION"));
            }
            if !d["capture_bytes"].is_string()
                || d["capture_codec"] != "BYTE_SCALARS/1"
                || d["projection_codec"] != PROJECTION_CODEC
                || !d["projection_delta"].is_array()
                || !d["occurrences"].is_array()
            {
                return Err(Error("INVALID_OBSERVATION"));
            }
            if d["projector_version"] != wire::PROJECTOR {
                return Err(Error("UNSUPPORTED_OBSERVATION_CONTRACT"));
            }
            model::digest(&d["event_schema_bundle_digest"])?;
            model::digest(&d["facet_schema_bundle_digest"])?;
            model::fields(
                &d["progress"],
                &[
                    "manifest_digest",
                    "publication_sequence",
                    "next_segment",
                    "closed",
                ],
            )?;
            if !d["progress"]["manifest_digest"].is_null() {
                model::digest(&d["progress"]["manifest_digest"])?;
                model::count(&d["progress"]["publication_sequence"])?;
            }
            model::count(&d["progress"]["next_segment"])?;
            if !d["progress"]["closed"].is_boolean() {
                return Err(Error("INVALID_OBSERVATION"));
            }
            if d["status"] == "APPLIED" {
                capture_witness(&d["file_witness"])?;
                model::digest(&d["input_cut"])?;
            }
        }
        _ => return Err(Error("INVALID_OBSERVATION")),
    }
    Ok(())
}
pub(super) fn keys(payload: &Value, p: &OperationalProfile) -> Result<Vec<Value>, Error> {
    let d = &payload["data"];
    Ok(match payload["kind"].as_str() {
        Some("IGENERATION") => vec![object!([
            "indexed-generation",
            d["registration"]["source"]["source_id"],
            d["registration"]["producer_id"],
            d["registration"]["generation_id"]
        ])],
        Some("ICATALOG") => vec![object!(["indexed-catalog"])],
        Some("IRAW") => vec![object!(["indexed-raw-ack"])],
        Some("ITURN") => {
            let mut result = vec![
                object!(["indexed-turn", d["catalog_intent"]]),
                object!([
                    "indexed-source-turn",
                    d["catalog_intent"],
                    d["source_intent"]
                ]),
            ];
            if d.get("raw_ack").is_some() {
                result.push(object!(["indexed-raw-applied"]));
            }
            for context in d["projection_delta"]
                .as_array()
                .ok_or(Error("INVALID_OBSERVATION"))?
            {
                result.push(object!([
                    "indexed-facet",
                    d["catalog_intent"],
                    context["context"]
                ]));
            }
            for receipt in d["occurrences"]
                .as_array()
                .ok_or(Error("INVALID_OBSERVATION"))?
            {
                result.push(object!(["indexed-physical", receipt["physical"]]));
                if !receipt["logical"].is_null() {
                    result.push(object!(["indexed-logical", receipt["logical"]]));
                }
            }
            if d["status"] == "APPLIED" && d["progress"]["closed"] == true {
                result.push(object!(["indexed-closed", d["source_intent"]]));
            }
            if let Some(first) = d["occurrences"].as_array().and_then(|a| a.first()) {
                result.push(object!([
                    "indexed-locator",
                    d["source_intent"],
                    first["locator"]
                ]));
            }
            if d["status"] == "POISON" {
                result.push(object!([
                    "indexed-poison",
                    d["source_intent"],
                    identity::blob_digest(&canonical(&d["retry_key"]["object"], p)?)
                ]));
            }
            let mut unique = Vec::new();
            for key in result {
                if !unique.contains(&key) {
                    unique.push(key);
                }
            }
            unique
        }
        _ => Vec::new(),
    })
}
fn data(record: &Value) -> &Value {
    &record["record"]["payload"]["data"]
}
fn discovery_chain(record: &Value) -> &Value {
    record
        .get("discovery_chain")
        .unwrap_or(&data(record)["chain"])
}
fn turn_request(context: &Value) -> Value {
    object!({"parent_intent":context["turn_intent"],"catalog_intent":context["catalog_intent"],"source_intent":context["source"]["receipt"]["intent_id"],"previous_turn":context["previous_turn"],"previous_source_turn":context["previous_source_turn"],"next_source":context["next_source"]})
}
fn source(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    birth: i64,
    b: &mut Budget,
) -> Result<read_operation::ReadValue, Error> {
    older(c, p, id, birth, "IGENERATION", b)
}
fn prior(
    c: &Connection,
    p: &OperationalProfile,
    id: &Value,
    birth: i64,
    b: &mut Budget,
) -> Result<Option<read_operation::ReadValue>, Error> {
    if id.is_null() {
        Ok(None)
    } else {
        Ok(Some(older(c, p, model::text(id)?, birth, "ITURN", b)?))
    }
}
fn initial_progress() -> Value {
    object!({"manifest_digest":null,"publication_sequence":null,"next_segment":"0","closed":false})
}
fn encode_capture(raw: &[u8], b: &mut Budget) -> Result<String, Error> {
    let size = raw.len().checked_mul(2).ok_or(Error("RESOURCE_LIMIT"))?;
    b.memory(size)?;
    b.bytes(raw.len(), 2)?;
    let mut out = String::with_capacity(size);
    // One Unicode scalar in U+0000..U+00FF per original byte. This is a
    // reversible binary encoding, not UTF-8 decoding, normalization or lossy text.
    // ASCII-heavy event segments avoid hex's unconditional two-byte expansion.
    for byte in raw {
        out.push(char::from(*byte));
    }
    Ok(out)
}
fn decode_capture(encoded: &Value, b: &mut Budget) -> Result<Vec<u8>, Error> {
    let text = encoded.as_str().ok_or(Error("CORRUPT_STORE"))?;
    let count = text.chars().count();
    if count > b.object_bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    b.memory(count)?;
    b.bytes(text.len(), 3)?;
    text.chars()
        .map(|c| u8::try_from(u32::from(c)).map_err(|_| Error("CORRUPT_STORE")))
        .collect()
}

fn latest(
    c: &Connection,
    p: &OperationalProfile,
    key: Value,
    b: &mut Budget,
) -> Result<Option<Value>, Error> {
    latest_native(c, p, key, b)?
        .map(|value| owned_proof(c, value, b))
        .transpose()
}
fn latest_native(
    c: &Connection,
    p: &OperationalProfile,
    key: Value,
    b: &mut Budget,
) -> Result<Option<read_operation::ReadValue>, Error> {
    let key = lookup_key(key, p)?;
    journal_structure(c, p, b)?;
    // Complete H1 inventory already authenticated both fact and projection lanes,
    // including misses. Metadata selects the latest immutable native owner only.
    let id:Option<String> = c.query_row("SELECT f.entity_id FROM facts k JOIN facts f ON f.sequence=k.causal_sequence WHERE k.kind='OBSERVATION_KEY_V2' AND k.entity_id=?1 ORDER BY k.sequence DESC LIMIT 1",[key],|r|r.get(0)).optional().map_err(db_error)?;
    id.map(|id| read_shared(c, p, &id, b)?.ok_or(Error("CORRUPT_STORE")))
        .transpose()
}

/// Retained Snapshot selection, not a weaker historical membership proof.
/// Current Store callers keep their existing selection and operation accounting.
fn latest_native_at_cut(
    c: &Connection,
    p: &OperationalProfile,
    key: Value,
    cut: i64,
    b: &mut Budget,
) -> Result<Option<read_operation::ReadValue>, Error> {
    let key = lookup_key(key, p)?;
    journal_structure(c, p, b)?;
    let id: Option<String> = c.query_row(
        "SELECT f.entity_id FROM facts k JOIN facts f ON f.sequence=k.causal_sequence WHERE k.kind='OBSERVATION_KEY_V2' AND k.entity_id=?1 AND k.sequence<=?2 AND f.sequence<=?2 ORDER BY k.sequence DESC LIMIT 1",
        params![key, cut], |row| row.get(0),
    ).optional().map_err(db_error)?;
    id.map(|id| read_shared(c, p, &id, b)?.ok_or(Error("CORRUPT_STORE")))
        .transpose()
}
fn latest_before(
    c: &Connection,
    p: &OperationalProfile,
    key: Value,
    birth: i64,
) -> Result<Value, Error> {
    let key = lookup_key(key, p)?;
    let id:Option<String>=c.query_row("SELECT f.entity_id FROM facts k JOIN facts f ON f.sequence=k.causal_sequence WHERE k.kind='OBSERVATION_KEY_V2' AND k.entity_id=?1 AND f.sequence<?2 ORDER BY k.sequence DESC LIMIT 1",params![key,birth],|r|r.get(0)).optional().map_err(db_error)?;
    Ok(object!(id))
}

// Exactly one unprojected raw turn per workspace. A competing turn (even in
// another catalog) must not change the source-global occurrence/locator facts
// against which the acknowledged bytes were admitted.
fn pending_raw_before(
    c: &Connection,
    p: &OperationalProfile,
    birth: i64,
) -> Result<Option<String>, Error> {
    // Key facts are appended with their owner in the same transaction, before
    // any next record can be born. Two bounded backwards index seeks avoid
    // sorting/scanning the whole acknowledgement history at each cut.
    let latest = |label| -> Result<Option<(i64, String)>, Error> {
        let key = lookup_key(object!([label]), p)?;
        c.query_row(
            "SELECT k.sequence,f.entity_id FROM facts k JOIN facts f ON f.sequence=k.causal_sequence
             WHERE k.kind='OBSERVATION_KEY_V2' AND k.entity_id=?1 AND k.sequence<?2
             ORDER BY k.sequence DESC LIMIT 1",
            params![key, birth],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ).optional().map_err(db_error)
    };
    let Some((sequence, id)) = latest("indexed-raw-ack")? else {
        return Ok(None);
    };
    let applied = latest("indexed-raw-applied")?;
    Ok(applied
        .is_none_or(|(applied, _)| applied < sequence)
        .then_some(id))
}

// Runtime continuation needs positions, not another owned copy of the preceding
// capture and facet delta. The full immutable turn is still authenticated by
// latest_native at this operation's exact cut; no proof crosses a mutation.
fn continuation_view(
    c: &Connection,
    turn: &Value,
    positions: bool,
    b: &mut Budget,
) -> Result<Value, Error> {
    let mut bytes = 512usize;
    if positions {
        for value in [&data(turn)["progress"], &data(turn)["cuts"]] {
            bytes = bytes
                .checked_add(identity::canonical_size(value, b.limits)?)
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
    }
    b.memory(bytes.checked_mul(128).ok_or(Error("RESOURCE_LIMIT"))?)?;
    native_bytes(c, bytes, 2)?;
    Ok(if positions {
        object!({"receipt":{"intent_id":turn["receipt"]["intent_id"]},
            "record":{"payload":{"data":{"progress":data(turn)["progress"],"cuts":data(turn)["cuts"]}}}})
    } else {
        object!({"receipt":{"intent_id":turn["receipt"]["intent_id"]}})
    })
}

struct TurnDisposition<'a> {
    source: &'a Value,
    status: &'a str,
    retry: &'a Value,
    disposition: &'a Value,
}

/// Semantic prerequisites shared by authoritative admission and cold reading.
/// Retry values remain opaque stored values: full equality distinguishes absent
/// members from explicit null even when a candidate lookup hashes null. A lookup
/// hit alone never establishes a matching source/disposition.
fn check_turn_disposition(
    c: &Connection,
    p: &OperationalProfile,
    turn: TurnDisposition<'_>,
    birth: i64,
    b: &mut Budget,
) -> Result<(), Error> {
    let TurnDisposition {
        source,
        status,
        retry,
        disposition,
    } = turn;
    let id = disposition.as_str().ok_or(Error("INVALID_OBSERVATION"))?;
    let previous = older(c, p, id, birth, "ITURN", b)?;
    let d = data(&previous);
    let valid = d["source_intent"] == *source
        && match status {
            "CLOSED" => d["status"] == "APPLIED" && d["progress"]["closed"] == true,
            "POISON_UNCHANGED" => {
                ["POISON", "POISON_UNCHANGED"].contains(&model::text(&d["status"])?)
                    && d["retry_key"] == *retry
            }
            _ => false,
        };
    if valid {
        Ok(())
    } else {
        Err(Error("INVALID_OBSERVATION"))
    }
}

pub(super) fn validate_native(
    c: &Connection,
    p: &OperationalProfile,
    payload: &Value,
    birth: i64,
    b: &mut Budget,
) -> Result<NativeViews, Error> {
    require_indexed(c, p)?;
    let d = &payload["data"];
    let mut projection_view = None;
    let mut discovery_view = None;
    match payload["kind"].as_str() {
        Some("IGENERATION") => {
            if wire::SealedS3::matches_wire(&d["root"]) {
                let object = wire::SealedS3::parse(&d["root"])?;
                if object.reference().workspace_id() != workspace_id(c)? {
                    return Err(Error("OBSERVATION_SCOPE_MISMATCH"));
                }
            }
        }
        Some("ICATALOG") => {
            for id in d["sources"].as_array().ok_or(Error("CORRUPT_STORE"))? {
                source(c, p, model::text(id)?, birth, b)?;
            }
        }
        Some("IDISCOVERY") => {
            model::fields(
                &d["turn_request"],
                &[
                    "catalog_intent",
                    "source_intent",
                    "previous_turn",
                    "previous_source_turn",
                    "next_source",
                    "parent_intent",
                ],
            )?;
            if d["turn_request"]["source_intent"] != d["source_intent"] {
                return Err(Error("CORRUPT_STORE"));
            }
            let request = &d["turn_request"];
            if derived_intent(
                "indexed-discovery",
                model::text(&request["parent_intent"])?,
                p.limits,
            )? != payload["intent_id"]
            {
                return Err(Error("CORRUPT_STORE"));
            }
            let parent_exists:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM intents WHERE intent_id=?1 AND committed_sequence<?2)",params![model::text(&request["parent_intent"])?,birth],|row|row.get(0)).map_err(db_error)?;
            if parent_exists {
                return Err(Error("CORRUPT_STORE"));
            }
            let catalog = older(
                c,
                p,
                model::text(&request["catalog_intent"])?,
                birth,
                "ICATALOG",
                b,
            )?;
            let previous = prior(c, p, &request["previous_turn"], birth, b)?;
            let index = previous
                .as_ref()
                .map(|v| model::count(&data(v)["next_source"]))
                .transpose()?
                .unwrap_or(0) as usize;
            let sources = data(&catalog)["sources"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?;
            if sources.get(index) != Some(&request["source_intent"])
                || !exact_unsigned_decimal(request.get("next_source"), (index + 1) % sources.len())
                || latest_before(
                    c,
                    p,
                    object!(["indexed-turn", request["catalog_intent"]]),
                    birth,
                )? != request["previous_turn"]
                || latest_before(
                    c,
                    p,
                    object!([
                        "indexed-source-turn",
                        request["catalog_intent"],
                        request["source_intent"]
                    ]),
                    birth,
                )? != request["previous_source_turn"]
            {
                return Err(Error("CORRUPT_STORE"));
            }
            let s = source(c, p, model::text(&d["source_intent"])?, birth, b)?;
            let r = wire::Registration::parse(&data(&s)["registration"], p.limits)?;
            if r.is_sealed_s3() {
                let root = &data(&s)["root"];
                let object = wire::SealedS3::parse(root)?;
                let (head, manifest) = object.publication(&r, p.limits, b.object_bytes)?;
                if d["head_witness"] != *root
                    || d["head"] != head
                    || d["chain"] != object!([manifest])
                    || !d["chain_ref"].is_null()
                {
                    return Err(Error("OBSERVATION_SCOPE_MISMATCH"));
                }
            } else {
                file_witness(&d["head_witness"])?;
            }
            let expanded = if !d["chain_ref"].is_null() {
                if d["chain"] != object!([]) {
                    return Err(Error("CORRUPT_STORE"));
                }
                let previous = older(c, p, model::text(&d["chain_ref"])?, birth, "IDISCOVERY", b)?;
                if data(&previous)["head"] != d["head"]
                    || data(&previous)["source_intent"] != d["source_intent"]
                {
                    return Err(Error("CORRUPT_STORE"));
                }
                let bytes = identity::canonical_size(discovery_chain(&previous), p.limits)?;
                b.memory(bytes.checked_mul(128).ok_or(Error("RESOURCE_LIMIT"))?)?;
                native_bytes(c, bytes, 2)?;
                Some(discovery_chain(&previous).clone())
            } else {
                None
            };
            wire::head(&d["head"], &r, p.limits)?;
            let chain = expanded
                .as_ref()
                .unwrap_or(&d["chain"])
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?;
            let mut digest = d["head"]["manifest_digest"].clone();
            let mut seq = model::count(&d["head"]["publication_sequence"])?;
            for (position, manifest) in chain
                .iter()
                .enumerate()
                .filter(|_| d["chain_ref"].is_null())
            {
                let bytes = canonical(manifest, p)?;
                native_bytes(c, bytes.len(), 3)?;
                wire::manifest(manifest, &r, p.limits, b.object_bytes)?;
                if position > 0 && manifest["seal"] == true {
                    return Err(Error("CORRUPT_STORE"));
                }
                if identity::blob_digest(&bytes) != digest
                    || model::count(&manifest["publication_sequence"])? != seq
                {
                    return Err(Error("CORRUPT_STORE"));
                }
                digest = manifest["previous_manifest_digest"].clone();
                seq = seq.saturating_sub(1);
            }
            if d["chain_ref"].is_null() && !digest.is_null() {
                return Err(Error("CORRUPT_STORE"));
            }
            discovery_view = expanded;
        }
        Some("IRAW") => {
            let parent = model::text(&d["parent_intent"])?;
            let discovery_id = model::text(&d["discovery_intent"])?;
            if derived_intent("indexed-raw", parent, p.limits)? != payload["intent_id"]
                || derived_intent("indexed-discovery", parent, p.limits)? != discovery_id
                || pending_raw_before(c, p, birth)?.is_some()
            {
                return Err(Error("CORRUPT_STORE"));
            }
            let discovery = older(c, p, discovery_id, birth, "IDISCOVERY", b)?;
            let request = &data(&discovery)["turn_request"];
            let source_id = &request["source_intent"];
            let catalog = &request["catalog_intent"];
            if request["parent_intent"] != parent
                || latest_before(c, p, object!(["indexed-turn", catalog]), birth)?
                    != request["previous_turn"]
                || !latest_before(c, p, object!(["indexed-closed", source_id]), birth)?.is_null()
            {
                return Err(Error("CORRUPT_STORE"));
            }
            let previous = prior(c, p, &request["previous_source_turn"], birth, b)?;
            let progress = previous
                .as_ref()
                .map(|v| data(v)["progress"].clone())
                .unwrap_or_else(initial_progress);
            let manifest = selected_manifest(&discovery, &progress, p)?;
            let expected =
                if progress["manifest_digest"] == identity::blob_digest(&canonical(manifest, p)?) {
                    model::count(&progress["next_segment"])?
                } else {
                    0
                };
            if model::count(&d["segment_index"])? != expected {
                return Err(Error("CORRUPT_STORE"));
            }
            let segment = manifest["segments"]
                .as_array()
                .and_then(|a| a.get(expected as usize))
                .ok_or(Error("CORRUPT_STORE"))?;
            let s = source(c, p, model::text(source_id)?, birth, b)?;
            let r = wire::Registration::parse(&data(&s)["registration"], p.limits)?;
            if !r.is_standard_openlineage() {
                return Err(Error("CORRUPT_STORE"));
            }
            segment_witness(&r, &data(&s)["root"], &d["file_witness"], segment)?;
            let raw = decode_capture(&d["capture_bytes"], b)?;
            b.bytes(raw.len(), 2)?;
            if model::count(&segment["byte_count"])? != raw.len() as u64
                || identity::blob_digest(&raw) != segment["source_digest"]
            {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        Some("ITURN") => {
            let pending = pending_raw_before(c, p, birth)?;
            if pending.as_deref() != d["raw_ack"].as_str() {
                return Err(Error("CORRUPT_STORE"));
            }
            if let Some(id) = pending {
                let ack = older(c, p, &id, birth, "IRAW", b)?;
                if data(&ack)["parent_intent"] != payload["intent_id"]
                    || [
                        "discovery_intent",
                        "segment_index",
                        "file_witness",
                        "capture_bytes",
                    ]
                    .iter()
                    .any(|key| data(&ack)[*key] != d[*key])
                {
                    return Err(Error("CORRUPT_STORE"));
                }
            }
            projection_view = Some(object!([]));
            if latest_before(c, p, object!(["indexed-turn", d["catalog_intent"]]), birth)?
                != d["previous_turn"]
                || latest_before(
                    c,
                    p,
                    object!([
                        "indexed-source-turn",
                        d["catalog_intent"],
                        d["source_intent"]
                    ]),
                    birth,
                )? != d["previous_source_turn"]
            {
                return Err(Error("CORRUPT_STORE"));
            }
            let catalog = older(
                c,
                p,
                model::text(&d["catalog_intent"])?,
                birth,
                "ICATALOG",
                b,
            )?;
            let sources = data(&catalog)["sources"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?;
            let previous = prior(c, p, &d["previous_turn"], birth, b)?;
            let index = if let Some(v) = &previous {
                if data(v)["catalog_intent"] != d["catalog_intent"] {
                    return Err(Error("CORRUPT_STORE"));
                }
                usize::try_from(model::count(&data(v)["next_source"])?)
                    .map_err(|_| Error("CORRUPT_STORE"))?
            } else {
                0
            };
            if sources.get(index) != Some(&d["source_intent"])
                || !exact_unsigned_decimal(d.get("next_source"), (index + 1) % sources.len())
            {
                return Err(Error("CORRUPT_STORE"));
            }
            let s = source(c, p, model::text(&d["source_intent"])?, birth, b)?;
            let registration = &data(&s)["registration"];
            for key in ["event_schema_bundle_digest", "facet_schema_bundle_digest"] {
                if d[key] != registration[key] {
                    return Err(Error("CORRUPT_STORE"));
                }
            }
            let previous_source = prior(c, p, &d["previous_source_turn"], birth, b)?;
            if let Some(v) = &previous_source
                && (data(v)["source_intent"] != d["source_intent"]
                    || data(v)["catalog_intent"] != d["catalog_intent"])
            {
                return Err(Error("CORRUPT_STORE"));
            }
            let progress = previous_source
                .as_ref()
                .map(|v| data(v)["progress"].clone())
                .unwrap_or_else(initial_progress);
            let mut expected_cuts = previous_source
                .as_ref()
                .map(|v| data(v)["cuts"].clone())
                .unwrap_or_else(|| object!({"discovered":null,"ingested":null,"applied":null}));
            let child = derived_intent(
                "indexed-discovery",
                model::text(&payload["intent_id"])?,
                p.limits,
            )?;
            let child_birth: Option<i64> = c
                .query_row(
                    "SELECT committed_sequence FROM intents WHERE intent_id=?1",
                    [&child],
                    |row| row.get(0),
                )
                .optional()
                .map_err(db_error)?;
            if child_birth.is_some_and(|sequence| sequence < birth) {
                let discovered = read_shared(c, p, &child, b)?.ok_or(Error("CORRUPT_STORE"))?;
                if model::count(&discovered["receipt"]["committed_sequence"])? >= birth as u64
                    || discovered["record"]["payload"]["kind"] != "IDISCOVERY"
                {
                    return Err(Error("CORRUPT_STORE"));
                }
                if data(&discovered)["turn_request"]["parent_intent"] != payload["intent_id"] {
                    return Err(Error("CORRUPT_STORE"));
                }
                for key in [
                    "catalog_intent",
                    "source_intent",
                    "previous_turn",
                    "previous_source_turn",
                    "next_source",
                ] {
                    if data(&discovered)["turn_request"][key] != d[key] {
                        return Err(Error("CORRUPT_STORE"));
                    }
                }
                expected_cuts["discovered"] = object!(child);
            }
            if d["status"] == "APPLIED" {
                expected_cuts["ingested"] = d["input_cut"].clone();
                expected_cuts["applied"] = d["input_cut"].clone();
            }
            if d["cuts"] != expected_cuts {
                return Err(Error("CORRUPT_STORE"));
            }
            if d["status"] == "APPLIED" {
                let discovery = older(
                    c,
                    p,
                    model::text(&d["discovery_intent"])?,
                    birth,
                    "IDISCOVERY",
                    b,
                )?;
                if data(&discovery)["source_intent"] != d["source_intent"] {
                    return Err(Error("CORRUPT_STORE"));
                }
                for key in [
                    "catalog_intent",
                    "source_intent",
                    "previous_turn",
                    "previous_source_turn",
                    "next_source",
                ] {
                    if data(&discovery)["turn_request"][key] != d[key] {
                        return Err(Error("CORRUPT_STORE"));
                    }
                }
                let manifest = selected_manifest(&discovery, &progress, p)?;
                let manifest_digest = identity::blob_digest(&canonical(manifest, p)?);
                let expected_index = if progress["manifest_digest"] == manifest_digest {
                    model::count(&progress["next_segment"])?
                } else {
                    0
                };
                if model::count(&d["segment_index"])? != expected_index {
                    return Err(Error("CORRUPT_STORE"));
                }
                let segment = manifest["segments"]
                    .as_array()
                    .and_then(|s| s.get(model::count(&d["segment_index"]).ok()? as usize))
                    .ok_or(Error("CORRUPT_STORE"))?;
                let raw = decode_capture(&d["capture_bytes"], b)?;
                let r = wire::Registration::parse(registration, p.limits)?;
                if r.is_standard_openlineage() != d.get("raw_ack").is_some() {
                    return Err(Error("CORRUPT_STORE"));
                }
                segment_witness(&r, &data(&s)["root"], &d["file_witness"], segment)?;
                let (delta, occurrences) = project(
                    c,
                    p,
                    ProjectionInput {
                        catalog: &d["catalog_intent"],
                        source: &d["source_intent"],
                        registration: &r,
                        segment,
                        raw: &raw,
                        file: &d["file_witness"],
                    },
                    birth,
                    b,
                )?;
                if d["projection_delta"] != projection_witnesses(&delta, b)?
                    || d["occurrences"] != occurrences
                    || d["progress"]
                        != next_progress(manifest, model::count(&d["segment_index"])? as usize, p)?
                    || d["input_cut"]
                        != input_cut(
                            &d["previous_turn"],
                            &d["source_intent"],
                            &d["catalog_intent"],
                            manifest,
                            segment,
                            registration,
                            p,
                        )?
                {
                    return Err(Error("CORRUPT_STORE"));
                }
                projection_view = Some(delta);
            } else if d["progress"] != progress
                || d["capture_bytes"] != ""
                || d["projection_delta"] != object!([])
                || d["occurrences"] != object!([])
            {
                return Err(Error("CORRUPT_STORE"));
            }
            if ["CLOSED", "POISON_UNCHANGED"].contains(&model::text(&d["status"])?) {
                check_turn_disposition(
                    c,
                    p,
                    TurnDisposition {
                        source: &d["source_intent"],
                        status: model::text(&d["status"])?,
                        retry: &d["retry_key"],
                        disposition: &d["disposition_intent"],
                    },
                    birth,
                    b,
                )?;
            }
        }
        _ => return Err(Error("CORRUPT_STORE")),
    }
    Ok(NativeViews {
        projection: projection_view,
        discovery: discovery_view,
    })
}

impl Snapshot<'_> {
    /// Native passive inspection: no Python, producer filesystem or callbacks.
    /// Exact context keys come from a completed H1 inventory, not an asserted
    /// side-index or unbounded raw-facet query language.
    pub fn indexed_inspect(&self, catalog: &str) -> Result<Value, Error> {
        self.indexed_view(catalog, None, None)
    }

    /// Bounded, source-scoped, observation-only handoff. One held Snapshot
    /// pins both the edge claims and their authenticated progress receipt.
    pub fn indexed_lineage_snapshot(&self, catalog: &str, source: &str) -> Result<Value, Error> {
        self.indexed_view(catalog, Some(source), None)
    }

    pub fn indexed_lineage_transform(
        &self,
        catalog: &str,
        source: &str,
        expected_cut: &str,
        selection: &wire::TransformSelection,
    ) -> Result<Value, Error> {
        if self.cut.to_string() != expected_cut {
            return Err(Error("OBSERVATION_TRANSFORM_UNAVAILABLE"));
        }
        self.indexed_view(catalog, Some(source), Some(selection))
    }

    fn indexed_view(
        &self,
        catalog: &str,
        source: Option<&str>,
        selection: Option<&wire::TransformSelection>,
    ) -> Result<Value, Error> {
        require_contracts(&self.header)?;
        let operation = self.read_operation()?;
        let result = (|| {
            require_indexed(&self.connection, self.profile)?;
            let mut b = read_operation::observation_budget(&self.connection, self.profile)?;
            journal_structure(&self.connection, self.profile, &mut b)?;
            let cat = read_at_cut(&self.connection, self.profile, catalog, self.cut, &mut b)?
                .ok_or(Error("INVALID_OBSERVATION_CURSOR"))?;
            if cat["record"]["payload"]["kind"] != "ICATALOG" {
                return Err(Error("INVALID_OBSERVATION_CURSOR"));
            }
            let scoped = source
                .map(|intent| self.lineage_scope(catalog, intent, &cat, selection, &mut b))
                .transpose()?;
            let last = if scoped.is_none() {
                latest_native_at_cut(
                    &self.connection,
                    self.profile,
                    object!(["indexed-turn", catalog]),
                    self.cut,
                    &mut b,
                )?
            } else {
                None
            };
            // Inspection needs a cut/receipt link, not a second full capture and
            // projection copy. Full immutable turns remain available by intent.
            let last_summary = last
                .as_ref()
                .map(|turn| {
                    // Three bounded identity/count fields plus the three cut
                    // links and fixed status: no asserted lookup-key inventory
                    // or capture is copied into this inspection reference.
                    let mut copied = 128usize;
                    for value in [
                        &turn["receipt"]["intent_id"],
                        &turn["record"]["record_id"],
                        &turn["receipt"]["committed_sequence"],
                        &data(turn)["status"],
                        &data(turn)["cuts"],
                    ] {
                        copied = copied
                            .checked_add(identity::canonical_size(value, self.profile.limits)?)
                            .ok_or(Error("RESOURCE_LIMIT"))?;
                    }
                    b.memory(copied.checked_mul(128).ok_or(Error("RESOURCE_LIMIT"))?)?;
                    native_bytes(&self.connection, copied, 2)?;
                    Ok::<Value, Error>(object!({"intent_id":turn["receipt"]["intent_id"],
                        "record_id":turn["record"]["record_id"],
                        "committed_sequence":turn["receipt"]["committed_sequence"],
                    "status":data(turn)["status"],"cuts":data(turn)["cuts"]}))
                })
                .transpose()?;
            let mut prefix = lookup_key(object!(["indexed-facet", catalog]), self.profile)?;
            prefix.pop();
            prefix.push(',');
            let mut keys = Vec::new();
            let mut q=self.connection.prepare("SELECT DISTINCT entity_id FROM facts WHERE kind='OBSERVATION_KEY_V2' AND entity_id>=?1 AND entity_id<?2 AND sequence<=?3 ORDER BY entity_id LIMIT ?4").map_err(db_error)?;
            let upper = format!("{}-", prefix.trim_end_matches(','));
            let mut rows = q
                .query(params![
                    prefix,
                    upper,
                    self.cut,
                    self.profile.query_rows as i64 + 1
                ])
                .map_err(db_error)?;
            while let Some(row) = rows.next().map_err(db_error)? {
                if keys.len() == self.profile.query_rows {
                    return Err(Error("RESOURCE_LIMIT"));
                }
                let key = row
                    .get_ref(0)
                    .map_err(db_error)?
                    .as_str()
                    .map_err(|_| Error("CORRUPT_STORE"))?;
                b.structured(key.len())?;
                keys.push(key.to_owned());
            }
            drop(last);
            let mut owners = std::collections::BTreeMap::<
                String,
                (
                    read_operation::ReadValue,
                    std::collections::BTreeSet<String>,
                ),
            >::new();
            for key in keys {
                let parts = json::parse(key.as_bytes(), self.profile.limits)?;
                let record = latest_native_at_cut(
                    &self.connection,
                    self.profile,
                    parts.clone(),
                    self.cut,
                    &mut b,
                )?
                .ok_or(Error("CORRUPT_STORE"))?;
                record["projection_view"]
                    .as_array()
                    .and_then(|a| a.iter().find(|entry| entry["context"] == parts[2]))
                    .ok_or(Error("CORRUPT_STORE"))?;
                let intent = model::text(&record["receipt"]["intent_id"])?;
                let context = lookup_key(parts[2].clone(), self.profile)?;
                b.memory(
                    (intent.len() + context.len() + 512)
                        .checked_mul(128)
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
                native_bytes(&self.connection, intent.len() + context.len(), 2)?;
                use std::collections::btree_map::Entry;
                match owners.entry(intent.to_owned()) {
                    Entry::Vacant(slot) => {
                        slot.insert((record, [context].into_iter().collect()));
                    }
                    Entry::Occupied(mut slot) => {
                        slot.get_mut().1.insert(context);
                    }
                }
            }
            // All key/native proofs are complete. Transfer each final immutable
            // owner once through the existing exact-cache-release API, then move
            // the selected context trees instead of cloning captures or views.
            // A retained reader forces the API's ordinary charged-copy fallback.
            let mut projection = std::collections::BTreeMap::new();
            for (intent, (record, mut contexts)) in owners {
                let name = observation_memo_key(&self.connection, &intent)?;
                let mut owned = record.into_owned_releasing(&self.connection, &name)?;
                let view = owned["projection_view"].take();
                let Value::Array(entries) = view else {
                    return Err(Error("CORRUPT_STORE"));
                };
                for entry in entries {
                    let key = lookup_key(entry["context"].clone(), self.profile)?;
                    native_bytes(&self.connection, key.len(), 2)?;
                    if contexts.remove(&key) {
                        projection.insert(key, entry);
                    }
                }
                if !contexts.is_empty() {
                    return Err(Error("CORRUPT_STORE"));
                }
            }
            let state = Value::Array(projection.into_values().collect());
            if let Some((mut value, occurrences, registration)) = scoped {
                value["edge_claims"] = wire::lineage_claims(
                    &state,
                    &registration,
                    &occurrences,
                    self.profile.query_rows,
                    &mut b,
                )?;
                if let Some(selection) = selection
                    && !value["edge_claims"]
                        .as_array()
                        .ok_or(Error("CORRUPT_STORE"))?
                        .iter()
                        .any(|claim| {
                            claim["event_family"] == "RunEvent"
                                && claim["logical_conflict"] == false
                                && claim["observed_event_time"]
                                    == value["transform"]["body"]["event_time"]
                                && claim["occurrences"].as_array().is_some_and(|ids| {
                                    ids.iter().any(|id| id == &selection.occurrence)
                                })
                        })
                {
                    return Err(Error("OBSERVATION_TRANSFORM_UNAVAILABLE"));
                }
                read_operation::response(self.profile, &value)?;
                return Ok(value);
            }
            let diagnostics = flow_core::observation::diagnostics(&state, &mut b)?;
            // Move the admitted native trees into the response rather than
            // serializing/cloning them through json!'s borrowed-value adapter.
            b.memory(4096)?;
            let mut value = object!({"catalog":catalog,"as_of_cut":self.cut.to_string(),"projector_version":wire::PROJECTOR,
                "event_schema_bundle_digest":model::bundle_digest(),"standard_support_bundle_digest":wire::standard_bundle_digest(),"native_authority":false});
            let fields = value.as_object_mut().ok_or(Error("CORRUPT_STORE"))?;
            fields.insert(
                "latest_turn".to_owned(),
                last_summary.unwrap_or(Value::Null),
            );
            fields.insert("projection".to_owned(), state);
            fields.insert("diagnostics".to_owned(), diagnostics);
            read_operation::response(self.profile, &value)?;
            Ok(value)
        })();
        operation.finish(&self.connection, result)
    }

    fn lineage_scope(
        &self,
        catalog: &str,
        intent: &str,
        cat: &Value,
        selection: Option<&wire::TransformSelection>,
        b: &mut Budget,
    ) -> Result<
        (
            Value,
            std::collections::BTreeSet<String>,
            wire::Registration,
        ),
        Error,
    > {
        valid_intent(intent)?;
        if !data(cat)["sources"]
            .as_array()
            .is_some_and(|a| a.iter().any(|id| id == intent))
        {
            return Err(Error("OBSERVATION_SCOPE_MISMATCH"));
        }
        let source = older(
            &self.connection,
            self.profile,
            intent,
            self.cut.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?,
            "IGENERATION",
            b,
        )?;
        let r = wire::Registration::parse(&data(&source)["registration"], b.limits)?;
        let latest = latest_native_at_cut(
            &self.connection,
            self.profile,
            object!(["indexed-source-turn", catalog, intent]),
            self.cut,
            b,
        )?;
        let mut applied = Value::Null;
        let mut diagnostic = Value::Null;
        let mut transform = None;
        let mut occurrences = std::collections::BTreeSet::new();
        let mut cursor = latest;
        for walked in 0..=self.profile.query_rows {
            let Some(turn) = cursor else {
                break;
            };
            if walked == self.profile.query_rows {
                return Err(Error("RESOURCE_LIMIT"));
            }
            b.work(1)?;
            let d = data(&turn);
            if turn["record"]["payload"]["kind"] != "ITURN"
                || d["source_intent"] != intent
                || d["catalog_intent"] != catalog
            {
                return Err(Error("CORRUPT_STORE"));
            }
            let receipt = || object!({"intent_id":turn["receipt"]["intent_id"],"record_id":turn["record"]["record_id"],"committed_sequence":turn["receipt"]["committed_sequence"]});
            if walked == 0 {
                b.memory(2048)?;
                diagnostic = object!({"receipt":receipt(),"status":d["status"]});
            }
            if d["status"] == "APPLIED" {
                if applied.is_null() {
                    b.memory(4096)?;
                    applied = object!({"receipt":receipt(),"applied_input_cut":d["input_cut"],"progress":d["progress"]});
                }
                // The catalog's diagnostic projection can revive counterpart
                // conflict witnesses from another catalog. Only occurrences
                // applied in this exact source/catalog chain can leave it.
                for row in d["occurrences"].as_array().ok_or(Error("CORRUPT_STORE"))? {
                    let occurrence = wire::lineage_occurrence_id(&row["physical"], b)?;
                    if let Some(selection) = selection
                        && turn["receipt"]["intent_id"] == selection.turn_intent
                        && occurrence == selection.occurrence
                    {
                        let unavailable = Error("OBSERVATION_TRANSFORM_UNAVAILABLE");
                        if transform.is_some()
                            || turn["record"]["record_id"] != selection.turn_record_id
                            || row["payload_digest"] != selection.payload_digest
                            || row["logical_conflict"] != false
                        {
                            return Err(unavailable);
                        }
                        let raw = decode_capture(&d["capture_bytes"], b)?;
                        let bytes = event_range(&raw, row)?;
                        if bytes.len() > 16 * 1024
                            || identity::blob_digest(bytes) != selection.payload_digest
                        {
                            return Err(unavailable);
                        }
                        let summary = r.parse_event(bytes, b)?.indexed_summary(b)?;
                        transform = Some(
                            object!({"receipt":receipt(),"body":wire::transform_metadata(&summary, selection, b)?}),
                        );
                    }
                    occurrences.insert(occurrence);
                }
            }
            cursor = if d["previous_source_turn"].is_null() {
                None
            } else {
                let birth = i64::try_from(model::count(&turn["receipt"]["committed_sequence"])?)
                    .map_err(|_| Error("CORRUPT_STORE"))?;
                Some(older(
                    &self.connection,
                    self.profile,
                    model::text(&d["previous_source_turn"])?,
                    birth,
                    "ITURN",
                    b,
                )?)
            };
        }
        b.memory(4096)?;
        let mut value = object!({"version":1,"scope":"OBSERVATION_WORKSPACE_ONLY","workspace_id":self.header["workspace_id"],"incarnation":self.header["incarnation"],
            "catalog_intent":catalog,"source_intent":intent,"source_id":r.value()["source"]["source_id"],"source_registration_record_id":source["record"]["record_id"],
            "as_of_cut":self.cut.to_string(),"latest_source_turn":diagnostic,"applied_progress":applied,"native_authority":false});
        if selection.is_some() {
            value["transform"] = transform.ok_or(Error("OBSERVATION_TRANSFORM_UNAVAILABLE"))?;
        }
        Ok((value, occurrences, r))
    }
}

fn selected_manifest<'a>(
    discovery: &'a Value,
    progress: &Value,
    p: &OperationalProfile,
) -> Result<&'a Value, Error> {
    let chain = discovery_chain(discovery)
        .as_array()
        .ok_or(Error("OBSERVATION_GAP"))?;
    if progress["closed"] == true {
        return Err(Error("OBSERVATION_GENERATION_CLOSED"));
    }
    if !progress["manifest_digest"].is_null() {
        let current = chain.iter().find(|m| {
            canonical(m, p)
                .is_ok_and(|raw| identity::blob_digest(&raw) == progress["manifest_digest"])
        });
        let current = current.ok_or(Error("OBSERVATION_GAP"))?;
        if model::count(&progress["next_segment"])?
            < current["segments"]
                .as_array()
                .ok_or(Error("OBSERVATION_GAP"))?
                .len() as u64
        {
            return Ok(current);
        }
        let next = model::count(&progress["publication_sequence"])?
            .checked_add(1)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let selected = chain
            .iter()
            .find(|m| exact_unsigned_decimal(m.get("publication_sequence"), next))
            .ok_or(Error("OBSERVATION_UNCHANGED"))?;
        if selected["previous_manifest_digest"] != progress["manifest_digest"] {
            return Err(Error("OBSERVATION_CONFLICT"));
        }
        Ok(selected)
    } else {
        chain
            .iter()
            .find(|m| m["publication_sequence"] == "0" && m["previous_manifest_digest"].is_null())
            .ok_or(Error("OBSERVATION_GAP"))
    }
}
fn next_progress(manifest: &Value, index: usize, p: &OperationalProfile) -> Result<Value, Error> {
    let length = manifest["segments"]
        .as_array()
        .ok_or(Error("INVALID_OBSERVATION"))?
        .len();
    Ok(
        object!({"manifest_digest":identity::blob_digest(&canonical(manifest,p)?),"publication_sequence":manifest["publication_sequence"],"next_segment":(index+1).to_string(),"closed":index+1==length && manifest["seal"]==true}),
    )
}
fn input_cut(
    previous: &Value,
    source: &Value,
    catalog: &Value,
    manifest: &Value,
    segment: &Value,
    registration: &Value,
    p: &OperationalProfile,
) -> Result<String, Error> {
    Ok(identity::blob_digest(&canonical(
        &object!({"projector":wire::PROJECTOR,"schema":registration["event_schema_bundle_digest"],"facet_schema":registration["facet_schema_bundle_digest"],"previous":previous,"source":source,"catalog":catalog,"manifest_digest":identity::blob_digest(&canonical(manifest,p)?),"segment":segment}),
        p,
    )?))
}

struct ProjectionInput<'a> {
    catalog: &'a Value,
    source: &'a Value,
    registration: &'a wire::Registration,
    segment: &'a Value,
    raw: &'a [u8],
    file: &'a Value,
}

fn event_range<'a>(raw: &'a [u8], receipt: &Value) -> Result<&'a [u8], Error> {
    let start = usize::try_from(model::count(&receipt["event_offset"])?)
        .map_err(|_| Error("CORRUPT_STORE"))?;
    let count = usize::try_from(model::count(&receipt["event_length"])?)
        .map_err(|_| Error("CORRUPT_STORE"))?;
    raw.get(start..start.checked_add(count).ok_or(Error("CORRUPT_STORE"))?)
        .ok_or(Error("CORRUPT_STORE"))
}

/// Persist only a context's physical alternatives and conflict dispositions.
/// Native validation reconstructs all qualifiers/orders/payloads from captures
/// before this encoding is compared or a projection view is exposed.
fn projection_witnesses(projection: &Value, b: &mut Budget) -> Result<Value, Error> {
    let entries = projection.as_array().ok_or(Error("CORRUPT_STORE"))?;
    // Visit only fields that this reference representation copies. Interpreted
    // payloads/qualifiers remain in the already admitted full view; encoding
    // references neither walks nor copies those unrelated subtrees.
    let mut bytes = 2usize;
    for entry in entries {
        b.work(1)?;
        let context_bytes = identity::canonical_size(&entry["context"], b.limits)?;
        bytes = bytes
            .checked_add(64)
            .and_then(|n| n.checked_add(context_bytes))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        for alternative in entry["alternatives"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
        {
            b.work(1)?;
            let physical_bytes =
                identity::canonical_size(&alternative["physical_witnesses"], b.limits)?;
            bytes = bytes
                .checked_add(16)
                .and_then(|n| n.checked_add(physical_bytes))
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
    }
    b.bytes(bytes, 2)?;
    b.memory(
        bytes
            .checked_mul(128)
            .and_then(|n| n.checked_add(4096))
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    let mut result = Vec::new();
    for entry in entries {
        let mut alternatives = Vec::new();
        for alternative in entry["alternatives"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
        {
            alternatives.push(object!([
                alternative["physical_witnesses"],
                alternative["logical_conflict"]
            ]));
        }
        result.push(object!({"context":entry["context"],"alternatives":alternatives}));
    }
    Ok(Value::Array(result))
}

fn represented_witness(
    c: &Connection,
    p: &OperationalProfile,
    projection: &Value,
    context: &Value,
    physical: &Value,
    logical: &Value,
    conflicted: bool,
) -> Result<bool, Error> {
    let context_bytes = identity::canonical_size(context, p.limits)?;
    let physical_bytes = identity::canonical_size(physical, p.limits)?;
    let logical_bytes = identity::canonical_size(logical, p.limits)?;
    native_bytes(c, context_bytes + physical_bytes + logical_bytes, 1)?;
    for entry in projection.as_array().ok_or(Error("CORRUPT_STORE"))? {
        native_bytes(c, context_bytes, 1)?;
        if entry["context"] != *context {
            continue;
        }
        for alternative in entry["alternatives"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
        {
            native_bytes(c, logical_bytes, 1)?;
            if alternative["logical"] != *logical
                || (conflicted && alternative["logical_conflict"] != true)
            {
                continue;
            }
            for witness in alternative["physical_witnesses"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?
            {
                native_bytes(c, physical_bytes, 1)?;
                if *witness == *physical {
                    return Ok(true);
                }
            }
        }
    }
    Ok(false)
}

struct ProjectionState<'a> {
    projection: &'a mut Value,
    loaded: &'a mut std::collections::BTreeSet<String>,
}

fn apply_evidence(
    c: &Connection,
    p: &OperationalProfile,
    catalog: &Value,
    birth: i64,
    evidence: &flow_core::observation::Evidence,
    state: ProjectionState<'_>,
    b: &mut Budget,
) -> Result<(), Error> {
    let ProjectionState { projection, loaded } = state;
    for context in evidence.contexts() {
        let key = lookup_key(object!(["indexed-facet", catalog, context]), p)?;
        if loaded.insert(key.clone()) {
            let mut q=c.prepare("SELECT f.entity_id FROM facts k JOIN facts f ON f.sequence=k.causal_sequence WHERE k.kind='OBSERVATION_KEY_V2' AND k.entity_id=?1 AND f.sequence<?2 ORDER BY f.sequence DESC LIMIT 1").map_err(db_error)?;
            let id: Option<String> = q
                .query_row(params![key, birth], |row| row.get(0))
                .optional()
                .map_err(db_error)?;
            if let Some(id) = id {
                let old = older(c, p, &id, birth, "ITURN", b)?;
                let found = old["projection_view"]
                    .as_array()
                    .and_then(|a| a.iter().find(|f| f["context"] == *context))
                    .ok_or(Error("CORRUPT_STORE"))?;
                // This is a projection of an already authenticated immutable
                // tree. Its native envelope bound covers this one subtree
                // clone; do not walk/decode the strings again to admit it.
                // The reservation remains operation-local and precedes growth.
                old.reserve_owned(c)?;
                projection
                    .as_array_mut()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .push(found.clone());
            }
        }
    }
    let mut represented = evidence.is_logical_conflict();
    for context in evidence
        .contexts()
        .iter()
        .filter(|_| evidence.is_logical_conflict())
    {
        if !represented_witness(
            c,
            p,
            projection,
            context,
            evidence.physical(),
            evidence.logical(),
            true,
        )? {
            represented = false;
            break;
        }
    }
    if represented {
        // This physical witness is already represented as conflicted in every
        // affected context. Revival need not clone/reduce it again. Missing or
        // superseded contexts fail this test and take the ordinary reducer path.
        return Ok(());
    }
    *projection = flow_core::observation::reduce_owned(projection.take(), evidence, b)?;
    Ok(())
}

fn conflicting_evidence(
    r: &wire::Registration,
    raw: &[u8],
    receipt: &Value,
    b: &mut Budget,
) -> Result<flow_core::observation::Evidence, Error> {
    let bytes = event_range(raw, receipt)?;
    let event = r.parse_event(bytes, b)?;
    b.memory(4096)?;
    let envelope = object!({"event_id":receipt["logical"][4],
        "producer_order":receipt["producer_order"],"event_byte_count":bytes.len().to_string()});
    let evidence = flow_core::observation::evidence(
        r,
        &receipt["physical"][1],
        model::count(&receipt["physical"][2])?,
        &envelope,
        &event,
        b,
    )?;
    if evidence.physical() != &receipt["physical"]
        || evidence.logical() != &receipt["logical"]
        || evidence.payload_digest() != model::text(&receipt["payload_digest"])?
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(evidence.with_logical_conflict(true))
}

fn check_locator(
    c: &Connection,
    p: &OperationalProfile,
    input: &ProjectionInput<'_>,
    birth: i64,
    b: &mut Budget,
) -> Result<(), Error> {
    let ProjectionInput {
        source,
        segment,
        raw,
        file,
        ..
    } = input;
    let locator_key = lookup_key(object!(["indexed-locator", source, segment["locator"]]), p)?;
    let prior:Option<String>=c.query_row("SELECT f.entity_id FROM facts k JOIN facts f ON f.sequence=k.causal_sequence WHERE k.kind='OBSERVATION_KEY_V2' AND k.entity_id=?1 AND f.sequence<?2 ORDER BY f.sequence DESC LIMIT 1",params![locator_key,birth],|row|row.get(0)).optional().map_err(db_error)?;
    if let Some(id) = prior {
        let old = older(c, p, &id, birth, "ITURN", b)?;
        let prior = data(&old)["occurrences"]
            .as_array()
            .and_then(|a| a.first())
            .ok_or(Error("CORRUPT_STORE"))?;
        if prior["physical"][1] != segment["immutable_version"]
            || prior["source_digest"] != segment["source_digest"]
            || data(&old)["file_witness"] != **file
            || decode_capture(&data(&old)["capture_bytes"], b)? != *raw
        {
            return Err(Error("OBSERVATION_IMMUTABILITY_CONFLICT"));
        }
    }
    Ok(())
}

fn check_physical(
    c: &Connection,
    p: &OperationalProfile,
    input: &ProjectionInput<'_>,
    evidence: &flow_core::observation::Evidence,
    birth: i64,
    b: &mut Budget,
) -> Result<(), Error> {
    let key = lookup_key(object!(["indexed-physical", evidence.physical()]), p)?;
    let old_id:Option<String>=c.query_row("SELECT f.entity_id FROM facts k JOIN facts f ON f.sequence=k.causal_sequence WHERE k.kind='OBSERVATION_KEY_V2' AND k.entity_id=?1 AND f.sequence<?2 ORDER BY f.sequence DESC LIMIT 1",params![key,birth],|row|row.get(0)).optional().map_err(db_error)?;
    if let Some(id) = old_id {
        let old = older(c, p, &id, birth, "ITURN", b)?;
        let witness = data(&old)["occurrences"]
            .as_array()
            .and_then(|a| a.iter().find(|v| &v["physical"] == evidence.physical()))
            .ok_or(Error("CORRUPT_STORE"))?;
        let bytes = decode_capture(&data(&old)["capture_bytes"], b)?;
        if witness["payload_digest"] != evidence.payload_digest()
            || &witness["logical"] != evidence.logical()
            || witness["source_digest"] != input.segment["source_digest"]
            || data(&old)["file_witness"] != *input.file
            || bytes != input.raw
            || (input.registration.is_sealed_s3() && data(&old)["source_intent"] != *input.source)
        {
            return Err(Error("OBSERVATION_IMMUTABILITY_CONFLICT"));
        }
    }
    Ok(())
}

fn project(
    c: &Connection,
    p: &OperationalProfile,
    input: ProjectionInput<'_>,
    birth: i64,
    b: &mut Budget,
) -> Result<(Value, Value), Error> {
    check_locator(c, p, &input, birth, b)?;
    let ProjectionInput {
        catalog,
        registration: r,
        segment,
        raw,
        ..
    } = input;
    let mut projection = object!([]);
    let mut occurrences = Vec::new();
    let mut loaded = std::collections::BTreeSet::new();
    wire::source_frames(
        Some(r),
        raw,
        segment,
        b,
        |ordinal, offset, envelope, event, b| {
            #[cfg(test)]
            crash_tests::boundary("projection")?;
            let mut evidence = flow_core::observation::evidence(
                r,
                &segment["immutable_version"],
                ordinal,
                envelope,
                event,
                b,
            )?;
            let mut conflict = false;
            let mut exact_republication = None;
            if !evidence.logical().is_null() {
                if let Some(previous) = occurrences
                    .iter()
                    .rev()
                    .find(|v: &&Value| v["logical"] == *evidence.logical())
                {
                    conflict = previous["logical_conflict"] == true
                        || previous["producer_order"] != envelope["producer_order"]
                        || event_range(raw, previous)? != event.bytes();
                    if !conflict {
                        exact_republication = Some(previous["physical"].clone());
                    }
                } else {
                    let key = lookup_key(object!(["indexed-logical", evidence.logical()]), p)?;
                    let id:Option<String>=c.query_row("SELECT f.entity_id FROM facts k JOIN facts f ON f.sequence=k.causal_sequence WHERE k.kind='OBSERVATION_KEY_V2' AND k.entity_id=?1 AND f.sequence<?2 ORDER BY f.sequence DESC LIMIT 1",params![key,birth],|row|row.get(0)).optional().map_err(db_error)?;
                    if let Some(id) = id {
                        let previous = older(c, p, &id, birth, "ITURN", b)?;
                        let prior = data(&previous)["occurrences"]
                            .as_array()
                            .and_then(|a| {
                                a.iter().rev().find(|v| v["logical"] == *evidence.logical())
                            })
                            .ok_or(Error("CORRUPT_STORE"))?;
                        let bytes = decode_capture(&data(&previous)["capture_bytes"], b)?;
                        b.bytes(bytes.len(), 1)?;
                        conflict = prior["logical_conflict"] == true
                            || prior["producer_order"] != envelope["producer_order"]
                            || event_range(&bytes, prior)? != event.bytes();
                        if !conflict {
                            exact_republication = Some(prior["physical"].clone());
                        }
                    }
                }
            }
            evidence = evidence.with_logical_conflict(conflict);
            if let Some(physical) = exact_republication {
                evidence = evidence.with_exact_republication(physical);
            }
            if conflict {
                // Mark existing context witnesses before historical revival, so
                // already represented alternatives do not need a second reduction.
                apply_evidence(
                    c,
                    p,
                    catalog,
                    birth,
                    &evidence,
                    ProjectionState {
                        projection: &mut projection,
                        loaded: &mut loaded,
                    },
                    b,
                )?;
                // Semantic maxima alone cannot remember an event superseded before
                // its logical identity became conflicted. Recover every qualified
                // witness of that identity from authoritative native captures,
                // including contexts absent from the new event. This exceptional
                // path remains finite and uses the same operation budget.
                let key = lookup_key(object!(["indexed-logical", evidence.logical()]), p)?;
                let mut q=c.prepare("SELECT DISTINCT f.entity_id FROM facts k JOIN facts f ON f.sequence=k.causal_sequence WHERE k.kind='OBSERVATION_KEY_V2' AND k.entity_id=?1 AND f.sequence<?2 ORDER BY f.sequence LIMIT ?3").map_err(db_error)?;
                let mut rows = q
                    .query(params![key, birth, p.query_rows as i64 + 1])
                    .map_err(db_error)?;
                let mut count = 0usize;
                while let Some(row) = rows.next().map_err(db_error)? {
                    if count == p.query_rows {
                        return Err(Error("RESOURCE_LIMIT"));
                    }
                    count += 1;
                    let id: String = row.get(0).map_err(db_error)?;
                    b.structured(id.len())?;
                    let old = older(c, p, &id, birth, "ITURN", b)?;
                    let receipts = data(&old)["occurrences"]
                        .as_array()
                        .ok_or(Error("CORRUPT_STORE"))?;
                    let contexts = old["projection_view"]
                        .as_array()
                        .ok_or(Error("CORRUPT_STORE"))?;
                    // For a one-event native turn, a witness present in EVERY
                    // touched context covers that event's full projection. If it
                    // already survives as conflicted in the current accumulator,
                    // no capture reparse/reduction is needed. Multi-event or
                    // superseded/missing-context turns take full recovery below.
                    if receipts.len() == 1 && !contexts.is_empty() {
                        let receipt = &receipts[0];
                        let mut complete = receipt["logical"] == *evidence.logical();
                        for context in contexts {
                            if !complete {
                                break;
                            }
                            complete = represented_witness(
                                c,
                                p,
                                &old["projection_view"],
                                &context["context"],
                                &receipt["physical"],
                                &receipt["logical"],
                                false,
                            )? && represented_witness(
                                c,
                                p,
                                &projection,
                                &context["context"],
                                &receipt["physical"],
                                &receipt["logical"],
                                true,
                            )?;
                        }
                        if complete {
                            continue;
                        }
                    }
                    let old_source =
                        self::source(c, p, model::text(&data(&old)["source_intent"])?, birth, b)?;
                    let registration =
                        wire::Registration::parse(&data(&old_source)["registration"], p.limits)?;
                    let bytes = decode_capture(&data(&old)["capture_bytes"], b)?;
                    for receipt in data(&old)["occurrences"]
                        .as_array()
                        .ok_or(Error("CORRUPT_STORE"))?
                        .iter()
                        .filter(|v| v["logical"] == *evidence.logical())
                    {
                        let previous = conflicting_evidence(&registration, &bytes, receipt, b)?;
                        apply_evidence(
                            c,
                            p,
                            catalog,
                            birth,
                            &previous,
                            ProjectionState {
                                projection: &mut projection,
                                loaded: &mut loaded,
                            },
                            b,
                        )?;
                    }
                }
                for receipt in occurrences
                    .iter()
                    .filter(|v| v["logical"] == *evidence.logical())
                {
                    let previous = conflicting_evidence(r, raw, receipt, b)?;
                    apply_evidence(
                        c,
                        p,
                        catalog,
                        birth,
                        &previous,
                        ProjectionState {
                            projection: &mut projection,
                            loaded: &mut loaded,
                        },
                        b,
                    )?;
                }
            }
            // All identity/locator members are <=256 bytes; 8KiB conservatively
            // covers their escaped receipt encoding and the fixed scalar fields.
            b.memory(8192 * 128)?;
            let receipt = object!({"physical":evidence.physical(),"logical":evidence.logical(),"payload_digest":evidence.payload_digest(),"source_digest":segment["source_digest"],"locator":segment["locator"],"event_offset":offset.to_string(),"event_length":event.bytes().len().to_string(),"producer_order":envelope["producer_order"],"logical_conflict":conflict});
            // This receipt is constructed from validated bounded scalar/identity
            // fields; no JSON source decoder is invoked. The 8KiB pre-growth bound
            // above covers its tree. Charge the field copies and size traversal;
            // native record encoding/hashing and SQL remain separately charged.
            b.bytes(identity::canonical_size(&receipt, p.limits)?, 2)?;
            check_physical(c, p, &input, &evidence, birth, b)?;
            occurrences.push(receipt);
            if !conflict {
                apply_evidence(
                    c,
                    p,
                    catalog,
                    birth,
                    &evidence,
                    ProjectionState {
                        projection: &mut projection,
                        loaded: &mut loaded,
                    },
                    b,
                )?;
            }
            Ok(())
        },
    )?;
    Ok((projection, Value::Array(occurrences)))
}

impl Store<'_> {
    /// The indexed observation workspace's identity, which scopes the managed
    /// key of every sealed S3 object this workspace can register.
    pub fn indexed_workspace_id(&mut self, b: &mut Budget) -> Result<String, Error> {
        read_operation::check_observation_budget(&self.connection, b)?;
        require_indexed(&self.connection, self.profile)?;
        workspace_id(&self.connection)
    }
    pub fn indexed_register(
        &mut self,
        intent: &str,
        r: &wire::Registration,
        root: Value,
        b: &mut Budget,
    ) -> Result<Value, Error> {
        read_operation::check_observation_budget(&self.connection, b)?;
        require_indexed(&self.connection, self.profile)?;
        if r.value()["source"]["operational_profile_id"] != self.profile.profile_id {
            return Err(Error("UNSAFE_OBSERVATION_SOURCE"));
        }
        if let Some(object) = source_witness(r, &root)? {
            if object.reference().workspace_id() != workspace_id(&self.connection)? {
                return Err(Error("OBSERVATION_SCOPE_MISMATCH"));
            }
            object.publication(r, b.limits, b.object_bytes)?;
        }
        let key = object!([
            "indexed-generation",
            r.value()["source"]["source_id"],
            r.value()["producer_id"],
            r.value()["generation_id"]
        ]);
        if let Some(old) = latest(&self.connection, self.profile, key, b)? {
            if data(&old) != &object!({"registration":r.value(),"root":root}) {
                return Err(Error("OBSERVATION_REGISTRATION_CONFLICT"));
            }
            return Ok(old);
        }
        append(
            self,
            intent,
            "IGENERATION",
            object!({"registration":r.value(),"root":root}),
            b,
        )
    }
    pub fn indexed_catalog(
        &mut self,
        intent: &str,
        sources: &[Value],
        b: &mut Budget,
    ) -> Result<Value, Error> {
        read_operation::check_observation_budget(&self.connection, b)?;
        require_indexed(&self.connection, self.profile)?;
        journal_structure(&self.connection, self.profile, b)?;
        if sources.is_empty() || sources.len() > self.profile.query_rows {
            return Err(Error("RESOURCE_LIMIT"));
        }
        for source in sources {
            valid_intent(model::text(source)?)?;
        }
        b.memory(
            sources
                .len()
                .checked_mul(8192)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let payload = object!({"kind":"ICATALOG","data":{"sources":sources}});
        validate_data(Some("ICATALOG"), &payload["data"], self.profile)?;
        validate_native(
            &self.connection,
            self.profile,
            &payload,
            publication::cut(&self.connection)?
                .checked_add(1)
                .ok_or(Error("RESOURCE_LIMIT"))?,
            b,
        )?;
        append(self, intent, "ICATALOG", payload["data"].clone(), b)
    }
    /// Original turn intent is authenticated before choosing a source or opening
    /// its directory. Returned context binds the exact parent catalog and cursor.
    pub fn indexed_context(
        &self,
        intent: &str,
        catalog: &str,
        b: &mut Budget,
    ) -> Result<IndexedContext, Error> {
        read_operation::check_observation_budget(&self.connection, b)?;
        require_indexed(&self.connection, self.profile)?;
        let discovery_id = derived_intent("indexed-discovery", intent, b.limits)?;
        let pending = read(&self.connection, self.profile, &discovery_id, b)?;
        if let Some(prefix) = &pending
            && (prefix["record"]["payload"]["kind"] != "IDISCOVERY"
                || data(prefix)["turn_request"]["catalog_intent"] != catalog)
        {
            return Err(Error("INTENT_COLLISION"));
        }
        if let Some(old) = read(&self.connection, self.profile, intent, b)? {
            if old["record"]["payload"]["kind"] != "ITURN"
                || data(&old)["catalog_intent"] != catalog
            {
                return Err(Error("INTENT_COLLISION"));
            }
            return IndexedContext::mint(self, object!({"original":old}), b);
        }
        let pending_raw = pending_raw_before(
            &self.connection,
            self.profile,
            publication::cut(&self.connection)?
                .checked_add(1)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        if let Some(id) = &pending_raw
            && *id != derived_intent("indexed-raw", intent, b.limits)?
        {
            return Err(Error("OBSERVATION_RAW_PENDING"));
        }
        let cat = read(&self.connection, self.profile, catalog, b)?
            .ok_or(Error("INVALID_OBSERVATION_CURSOR"))?;
        if cat["record"]["payload"]["kind"] != "ICATALOG" {
            return Err(Error("INVALID_OBSERVATION_CURSOR"));
        }
        let previous = latest_native(
            &self.connection,
            self.profile,
            object!(["indexed-turn", catalog]),
            b,
        )?;
        let index = previous
            .as_ref()
            .map(|v| model::count(&data(v)["next_source"]))
            .transpose()?
            .unwrap_or(0) as usize;
        let source_id = data(&cat)["sources"]
            .as_array()
            .and_then(|a| a.get(index))
            .ok_or(Error("CORRUPT_STORE"))?;
        let source = read(&self.connection, self.profile, model::text(source_id)?, b)?
            .ok_or(Error("CORRUPT_STORE"))?;
        let previous_source = latest_native(
            &self.connection,
            self.profile,
            object!(["indexed-source-turn", catalog, source_id]),
            b,
        )?
        .map(|v| continuation_view(&self.connection, &v, true, b))
        .transpose()?;
        let closed = latest_native(
            &self.connection,
            self.profile,
            object!(["indexed-closed", source_id]),
            b,
        )?
        .map(|v| continuation_view(&self.connection, &v, false, b))
        .transpose()?;
        let owned = [
            Some(&source),
            previous_source.as_ref(),
            pending.as_ref(),
            closed.as_ref(),
        ]
        .into_iter()
        .flatten()
        .try_fold(4096usize, |sum, v| {
            sum.checked_add(identity::canonical_size(v, b.limits)?)
                .ok_or(Error("RESOURCE_LIMIT"))
        })?;
        b.memory(owned.checked_mul(128).ok_or(Error("RESOURCE_LIMIT"))?)?;
        let context = object!({"turn_intent":intent,"catalog_intent":catalog,"source":source,"previous_turn":previous.map(|v|v["receipt"]["intent_id"].clone()),"previous_source_turn":previous_source.as_ref().map(|v|v["receipt"]["intent_id"].clone()),"previous_source":previous_source,"next_source":((index+1)%data(&cat)["sources"].as_array().ok_or(Error("CORRUPT_STORE"))?.len()).to_string(),"pending_discovery":pending,"pending_raw":pending_raw,"closed_generation":closed});
        if !context["pending_discovery"].is_null()
            && data(&context["pending_discovery"])["turn_request"] != turn_request(&context)
        {
            return Err(Error("INTENT_COLLISION"));
        }
        IndexedContext::mint(self, context, b)
    }
    /// Reuse only an immutable chain captured under the exact current source and
    /// head. This returns data, not the old discovery's parent/intent authority.
    /// A new discovery still records this invocation's witness and request.
    pub fn indexed_retained_chain(
        &self,
        context: &IndexedContext,
        head: &Value,
        b: &mut Budget,
    ) -> Result<Option<Value>, Error> {
        read_operation::check_observation_budget(&self.connection, b)?;
        if !context.is_current(self)? {
            return Err(Error("INVALID_READ_OPERATION"));
        }
        let previous =
            &context["previous_source"]["record"]["payload"]["data"]["cuts"]["discovered"];
        if previous.is_null() {
            return Ok(None);
        }
        let old = read_shared(&self.connection, self.profile, model::text(previous)?, b)?
            .ok_or(Error("CORRUPT_STORE"))?;
        if old["record"]["payload"]["kind"] != "IDISCOVERY" {
            return Err(Error("CORRUPT_STORE"));
        }
        if data(&old)["head"] != *head
            || data(&old)["source_intent"] != context["source"]["receipt"]["intent_id"]
        {
            return Ok(None);
        }
        let bytes = identity::canonical_size(discovery_chain(&old), self.profile.limits)?;
        b.memory(bytes.checked_mul(128).ok_or(Error("RESOURCE_LIMIT"))?)?;
        native_bytes(&self.connection, bytes, 2)?;
        Ok(Some(discovery_chain(&old).clone()))
    }

    pub fn indexed_discovery(
        &mut self,
        intent: &str,
        context: &IndexedContext,
        head: Value,
        witness: Value,
        mut chain: Value,
        b: &mut Budget,
    ) -> Result<Value, Error> {
        read_operation::check_observation_budget(&self.connection, b)?;
        journal_structure(&self.connection, self.profile, b)?;
        let source = &context["source"]["receipt"]["intent_id"];
        let mut chain_ref = Value::Null;
        let previous =
            &context["previous_source"]["record"]["payload"]["data"]["cuts"]["discovered"];
        if !previous.is_null() {
            if let Some(old) =
                read_shared(&self.connection, self.profile, model::text(previous)?, b)?
            {
                let bytes = identity::canonical_size(&chain, self.profile.limits)?;
                native_bytes(&self.connection, bytes, 1)?;
                if old["record"]["payload"]["kind"] != "IDISCOVERY" {
                    return Err(Error("CORRUPT_STORE"));
                }
                if data(&old)["source_intent"] == *source
                    && data(&old)["head"] == head
                    && *discovery_chain(&old) == chain
                {
                    chain_ref = previous.clone();
                    chain = object!([]);
                }
            } else {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        let d = object!({"source_intent":source,"head":head,"head_witness":witness,"chain":chain,"chain_ref":chain_ref,"turn_request":turn_request(context)});
        let views = validate_native(
            &self.connection,
            self.profile,
            &object!({"kind":"IDISCOVERY","intent_id":intent,"data":d}),
            publication::cut(&self.connection)?
                .checked_add(1)
                .ok_or(Error("RESOURCE_LIMIT"))?,
            b,
        )?;
        let mut result = append(self, intent, "IDISCOVERY", d, b)?;
        if let Some(view) = views.discovery {
            result["discovery_chain"] = view;
        }
        Ok(result)
    }
    pub fn indexed_selection(
        &self,
        context: &IndexedContext,
        discovery: &Value,
    ) -> Result<Value, Error> {
        let progress = context["previous_source"]
            .get("record")
            .map(|_| data(&context["previous_source"])["progress"].clone())
            .unwrap_or_else(initial_progress);
        let manifest = selected_manifest(discovery, &progress, self.profile)?;
        let digest = identity::blob_digest(&canonical(manifest, self.profile)?);
        let index = if progress["manifest_digest"] == digest {
            model::count(&progress["next_segment"])?
        } else {
            0
        };
        Ok(object!({"manifest":manifest,"index":index.to_string()}))
    }

    /// Complete the selected turn using only the durable raw acknowledgement.
    /// Runtime callers must validate their transport/source scope first.
    pub fn indexed_resume_raw(
        &mut self,
        intent: &str,
        context: &IndexedContext,
        b: &mut Budget,
    ) -> Result<Option<Value>, Error> {
        let Some(id) = context["pending_raw"].as_str() else {
            return Ok(None);
        };
        let ack =
            read_shared(&self.connection, self.profile, id, b)?.ok_or(Error("CORRUPT_STORE"))?;
        let d = data(&ack);
        let raw = decode_capture(&d["capture_bytes"], b)?;
        let discovery = &context["pending_discovery"];
        let selection = self.indexed_selection(context, discovery)?;
        self.indexed_turn(
            intent,
            context,
            IndexedTurnInput {
                discovery: Some(discovery),
                selection: Some(&selection),
                raw: &raw,
                file: d["file_witness"].clone(),
                status: "APPLIED",
                retry: Value::Null,
            },
            b,
            || Ok(()),
        )
        .map(Some)
    }

    pub fn indexed_turn(
        &mut self,
        intent: &str,
        context: &IndexedContext,
        input: IndexedTurnInput<'_>,
        b: &mut Budget,
        recheck: impl FnOnce() -> Result<(), Error>,
    ) -> Result<Value, Error> {
        let IndexedTurnInput {
            discovery,
            selection,
            raw,
            file,
            status,
            retry,
        } = input;
        read_operation::check_observation_budget(&self.connection, b)?;
        let context_size = identity::canonical_size(context, b.limits)?;
        b.memory(
            context_size
                .checked_mul(128)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let catalog = model::text(&context["catalog_intent"])?;
        let refreshed = if context["turn_intent"] == intent && context.is_current(self)? {
            None
        } else {
            Some(self.indexed_context(intent, catalog, b)?)
        };
        let current = refreshed.as_ref().unwrap_or(context);
        if turn_request(current) != turn_request(context) {
            return Err(Error("INTENT_COLLISION"));
        }
        let discovery = if let Some(submitted) = discovery {
            let size = identity::canonical_size(submitted, b.limits)?;
            b.bytes(size, 1)?;
            if current["pending_discovery"].is_null() || current["pending_discovery"] != *submitted
            {
                return Err(Error("INTENT_COLLISION"));
            }
            Some(&current["pending_discovery"])
        } else {
            None
        };
        let source_record = &current["source"];
        let source_id = &source_record["receipt"]["intent_id"];
        let registered = &data(source_record)["registration"];
        let mut progress = current["previous_source"]
            .get("record")
            .map(|_| data(&current["previous_source"])["progress"].clone())
            .unwrap_or_else(initial_progress);
        let mut delta = object!([]);
        let mut cut = Value::Null;
        let mut encoded = String::new();
        let mut occurrences = object!([]);
        let mut index = 0usize;
        let mut raw_ack = current["pending_raw"].as_str().map(str::to_owned);
        let mut recheck = Some(recheck);
        if raw_ack.is_some() && status != "APPLIED" {
            return Err(Error("OBSERVATION_RAW_PENDING"));
        }
        if status == "APPLIED" {
            let selected = selection.ok_or(Error("INVALID_OBSERVATION"))?;
            let disc = discovery.ok_or(Error("INVALID_OBSERVATION"))?;
            if self.indexed_selection(current, disc)? != *selected {
                return Err(Error("INVALID_OBSERVATION_CURSOR"));
            }
            index = model::count(&selected["index"])? as usize;
            let segment = selected["manifest"]["segments"]
                .as_array()
                .and_then(|a| a.get(index))
                .ok_or(Error("INVALID_OBSERVATION"))?;
            let registration = wire::Registration::parse(registered, self.profile.limits)?;
            segment_witness(&registration, &data(source_record)["root"], &file, segment)?;
            // Admit grammar, scope and physical identity before acknowledging
            // raw bytes. Logical event-key conflicts are evidence, not poison.
            let projection = ProjectionInput {
                catalog: &object!(catalog),
                source: source_id,
                registration: &registration,
                segment,
                raw,
                file: &file,
            };
            if registration.is_standard_openlineage() {
                encoded = encode_capture(raw, b)?;
                let id = derived_intent("indexed-raw", intent, b.limits)?;
                let d = object!({"parent_intent":intent,"discovery_intent":disc["receipt"]["intent_id"],
                    "segment_index":selected["index"],"file_witness":file,"capture_bytes":encoded});
                if raw_ack.is_some() {
                    let ack = read_shared(&self.connection, self.profile, &id, b)?
                        .ok_or(Error("CORRUPT_STORE"))?;
                    if data(&ack) != &d {
                        return Err(Error("INTENT_COLLISION"));
                    }
                } else {
                    let birth = publication::cut(&self.connection)?
                        .checked_add(1)
                        .ok_or(Error("RESOURCE_LIMIT"))?;
                    check_locator(&self.connection, self.profile, &projection, birth, b)?;
                    wire::source_frames(
                        Some(&registration),
                        raw,
                        segment,
                        b,
                        |pos, _, envelope, event, b| {
                            let evidence = flow_core::observation::evidence(
                                &registration,
                                &segment["immutable_version"],
                                pos,
                                envelope,
                                event,
                                b,
                            )?;
                            check_physical(
                                &self.connection,
                                self.profile,
                                &projection,
                                &evidence,
                                birth,
                                b,
                            )
                        },
                    )?;
                    recheck.take().ok_or(Error("CORRUPT_STORE"))?()?;
                    append(self, &id, "IRAW", d, b)?;
                    #[cfg(test)]
                    crash_tests::boundary("raw_ack")?;
                }
                raw_ack = Some(id);
            }
            (delta, occurrences) = project(
                &self.connection,
                self.profile,
                projection,
                publication::cut(&self.connection)?
                    .checked_add(1)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
                b,
            )?;
            cut = object!(input_cut(
                &context["previous_turn"],
                source_id,
                &context["catalog_intent"],
                &selected["manifest"],
                segment,
                registered,
                self.profile
            )?);
            #[cfg(test)]
            crash_tests::boundary("bytes")?;
            if raw_ack.is_none() {
                encoded = encode_capture(raw, b)?;
            }
            progress = next_progress(&selected["manifest"], index, self.profile)?;
        }
        let disposition = if status == "CLOSED" {
            current["closed_generation"]
                .get("receipt")
                .map(|v| v["intent_id"].clone())
        } else if status == "POISON_UNCHANGED" {
            self.indexed_poison(model::text(source_id)?, &retry["object"], b)?
                .map(|v| v["receipt"]["intent_id"].clone())
        } else {
            None
        };
        if ["CLOSED", "POISON_UNCHANGED"].contains(&status) {
            // Context refresh and complete native authentication have run. Do
            // not turn a missing source-global lookup into a nullable committed
            // claim. This precedes record/key/cursor preparation, recheck and
            // append admission; APPLIED projection is not recomputed here.
            let birth = publication::cut(&self.connection)?
                .checked_add(1)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            check_turn_disposition(
                &self.connection,
                self.profile,
                TurnDisposition {
                    source: source_id,
                    status,
                    retry: &retry,
                    disposition: disposition.as_ref().unwrap_or(&Value::Null),
                },
                birth,
                b,
            )?;
        }
        let owned = [&delta, &occurrences, &progress, &file, &retry]
            .into_iter()
            .try_fold(
                encoded
                    .len()
                    .checked_add(4096)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
                |sum, v| {
                    sum.checked_add(identity::canonical_size(v, b.limits)?)
                        .ok_or(Error("RESOURCE_LIMIT"))
                },
            )?;
        b.memory(owned.checked_mul(128).ok_or(Error("RESOURCE_LIMIT"))?)?;
        let mut cuts = current["previous_source"]
            .get("record")
            .map(|_| data(&current["previous_source"])["cuts"].clone())
            .unwrap_or_else(|| object!({"discovered":null,"ingested":null,"applied":null}));
        if let Some(disc) = discovery.or_else(|| {
            (!current["pending_discovery"].is_null()).then_some(&current["pending_discovery"])
        }) {
            cuts["discovered"] = disc["receipt"]["intent_id"].clone();
        }
        if status == "APPLIED" {
            cuts["ingested"] = cut.clone();
            cuts["applied"] = cut.clone();
        }
        let witnesses = projection_witnesses(&delta, b)?;
        let mut d = object!({"catalog_intent":catalog,"source_intent":source_id,"previous_turn":context["previous_turn"],"previous_source_turn":context["previous_source_turn"],"discovery_intent":discovery.map(|d|d["receipt"]["intent_id"].clone()),"segment_index":index.to_string(),"capture_bytes":encoded,"capture_codec":"BYTE_SCALARS/1","file_witness":file,"status":status,"retry_key":retry,"progress":progress,"projection_delta":witnesses,"projection_codec":PROJECTION_CODEC,"input_cut":cut,"next_source":context["next_source"],"occurrences":occurrences,"projector_version":wire::PROJECTOR,"event_schema_bundle_digest":registered["event_schema_bundle_digest"],"facet_schema_bundle_digest":registered["facet_schema_bundle_digest"],"disposition_intent":disposition,"cuts":cuts});
        if let Some(id) = raw_ack {
            d["raw_ack"] = object!(id);
        }
        if let Some(recheck) = recheck {
            recheck()?;
        }
        let mut result = append(self, intent, "ITURN", d, b)?;
        result["projection_view"] = delta;
        Ok(result)
    }
    pub fn indexed_poison(
        &self,
        source: &str,
        retry: &Value,
        b: &mut Budget,
    ) -> Result<Option<Value>, Error> {
        read_operation::check_observation_budget(&self.connection, b)?;
        let key = object!([
            "indexed-poison",
            source,
            identity::blob_digest(&canonical(retry, self.profile)?)
        ]);
        let result = latest(&self.connection, self.profile, key, b)?;
        if result.as_ref().is_some_and(|v| {
            data(v)["source_intent"] != source || data(v)["retry_key"]["object"] != *retry
        }) {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reconstructed_chain_selection_does_not_mutate_immutable_payload() {
        // Component representation check only; native reference authority is
        // exercised by cold replay and corruption controls, not this JSON value.
        let p = flow_model::profile::parse(
            include_bytes!("../../../../profiles/candidates/prepared-python-linux-dx008.json"),
            true,
        )
        .unwrap();
        let chain = object!([{"publication_sequence":"0","previous_manifest_digest":null,
            "segments":[{"locator":"event.bin"}]}]);
        let inline = object!({"record":{"payload":{"data":{"chain":chain,"chain_ref":null}}}});
        let mut referenced =
            object!({"record":{"payload":{"data":{"chain":[],"chain_ref":"earlier"}}}});
        let before = identity::canonical(&referenced["record"]["payload"], p.limits).unwrap();
        referenced["discovery_chain"] = chain;
        assert_eq!(
            selected_manifest(&inline, &initial_progress(), &p).unwrap(),
            selected_manifest(&referenced, &initial_progress(), &p).unwrap()
        );
        assert_eq!(
            identity::canonical(&referenced["record"]["payload"], p.limits).unwrap(),
            before
        );
        assert_eq!(data(&referenced)["chain"], object!([]));
    }

    #[test]
    fn compact_indexed_key_body_does_not_change_files_compat_fields() {
        let legacy = key_receipt_body(false, 7, "intent", "record", "key");
        assert_eq!(
            legacy,
            object!({"birth":"7","intent_id":"intent","record_id":"record","key":"key"})
        );
        assert_eq!(
            key_receipt_body(true, 7, "intent", "record", "key"),
            object!({"birth":"7"})
        );
    }

    #[test]
    fn projection_reference_encoding_copies_only_context_and_physical_disposition() {
        let p = flow_model::profile::parse(
            include_bytes!("../../../../profiles/candidates/prepared-python-linux-dx008.json"),
            true,
        )
        .unwrap();
        let mut b = Budget::new(&p).unwrap();
        let physical = object!(["source", "version", "0"]);
        let context = object!(["facet", "schema"]);
        let full = object!([{"context":context,"alternatives":[{"physical":physical,
            "logical_conflict":true,"physical_witnesses":[physical],"payload":"retained in authoritative capture/view"}]}]);
        assert_eq!(
            projection_witnesses(&full, &mut b).unwrap(),
            object!([{"context":context,"alternatives":[[[physical],true]]}])
        );
    }

    #[test]
    fn prepared_record_encoding_preserves_duplicate_collision_and_metadata_checks() {
        // Component fixture only, not a native observation qualification store.
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch("CREATE TABLE records(record_id TEXT PRIMARY KEY,domain TEXT,format_major INTEGER,canonical_body BLOB,body_digest TEXT,created_sequence INTEGER)").unwrap();
        let p = flow_model::profile::parse(
            include_bytes!("../../../../profiles/candidates/prepared-python-linux-dx008.json"),
            true,
        )
        .unwrap();
        let value = object!({"nested":[1,2],"value":"exact"});
        let encoded = identity::CanonicalValue::new(&value, p.limits).unwrap();
        let id = encoded.content_id("observation").unwrap();
        assert!(insert_record(&c, &id, "observation", &value, 1, &p).unwrap());
        assert!(!insert_record_prepared(&c, &id, "observation", &encoded, 9, &p).unwrap());
        let (raw, birth): (Vec<u8>, i64) = c
            .query_row(
                "SELECT canonical_body,created_sequence FROM records",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(raw, encoded.as_bytes());
        assert_eq!(birth, 1);
        let changed =
            identity::CanonicalValue::new(&object!({"value":"different"}), p.limits).unwrap();
        assert_eq!(
            insert_record_prepared(&c, &id, "observation", &changed, 9, &p),
            Err(Error("IDENTITY_COLLISION"))
        );
        c.execute("UPDATE records SET domain='result'", []).unwrap();
        assert_eq!(
            insert_record_prepared(&c, &id, "observation", &encoded, 9, &p),
            Err(Error("CORRUPT_STORE"))
        );
    }
}
