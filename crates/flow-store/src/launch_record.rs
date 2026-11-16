//! Bounded joins between launch projections and their authoritative facts.
use super::*;

#[path = "launch_record/read_body.rs"]
mod read_body;

#[cfg(test)]
thread_local! {
    // Count only the explicit Rust-owned body exported by load(), not SQLite
    // buffers, scalar fields, decoded JSON or total allocator traffic.
    static EXPORTED_BODY_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static CANONICAL_BODY_CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(super) struct StoredLaunch {
    pub owner: OwnerStamp,
    pub request_digest: String,
    pub state: String,
    pub sequence: i64,
    pub body: Value,
}

/// Same-read fixed DATA. SOURCE-origin authority remains in the parent wrapper.
pub(super) struct ReadLaunch {
    pub owner: OwnerStamp,
    pub request_digest: String,
    pub state: String,
    pub sequence: i64,
    parts: read_body::Parts,
}

impl ReadLaunch {
    pub(super) fn origin_present(&self) -> bool {
        self.parts.origin_present()
    }
    pub(super) fn origin_matches(&self, expected: &Value) -> bool {
        self.parts.origin_matches(expected)
    }
    pub(super) fn into_stored(self, origin: Option<Value>) -> StoredLaunch {
        StoredLaunch {
            owner: self.owner,
            request_digest: self.request_digest,
            state: self.state,
            sequence: self.sequence,
            body: self.parts.into_body(origin),
        }
    }
}

struct Meta {
    intent: String,
    request: String,
    owner: OwnerStamp,
    state: String,
    sequence: i64,
    digest: String,
    fact_digest: String,
    fact_entity: String,
    fact_kind: String,
    fact_owner: OwnerStamp,
}

pub(super) fn head(
    connection: &Connection,
    authoritative: bool,
) -> Result<Option<(String, i64)>, Error> {
    let (length_query, id_query) = if authoritative {
        (
            "SELECT sequence,length(CAST(entity_id AS BLOB)) FROM facts WHERE kind='LAUNCH_TRANSITION' ORDER BY sequence DESC LIMIT 1",
            "SELECT entity_id FROM facts WHERE sequence=?1",
        )
    } else {
        (
            "SELECT last_sequence,length(CAST(launch_id AS BLOB)) FROM launches ORDER BY last_sequence DESC LIMIT 1",
            "SELECT launch_id FROM launches WHERE last_sequence=?1",
        )
    };
    let found: Option<(i64, i64)> = connection
        .query_row(length_query, [], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()
        .map_err(db_error)?;
    let Some((sequence, length)) = found else {
        return Ok(None);
    };
    if !(1..=256).contains(&length) {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let id = connection
        .query_row(id_query, [sequence], |r| r.get(0))
        .map_err(db_error)?;
    Ok(Some((id, sequence)))
}

pub(super) fn load(
    connection: &Connection,
    id: &str,
    profile: &OperationalProfile,
) -> Result<ReadLaunch, Error> {
    // Admit both bodies and scalar fields before allocating untrusted values.
    // These are document bounds, not proportional cooperative-work charges.
    let (body_size, fact_size, scalar_size): (i64,i64,i64) = connection.query_row(
        "SELECT length(l.body),length(f.canonical_body),max(length(CAST(l.intent_id AS BLOB)),length(CAST(l.request_digest AS BLOB)),length(CAST(l.incarnation AS BLOB)),length(CAST(l.state AS BLOB)),length(CAST(l.body_digest AS BLOB)),length(CAST(f.body_digest AS BLOB)),length(CAST(f.entity_id AS BLOB)),length(CAST(f.kind AS BLOB)),length(CAST(f.incarnation AS BLOB))) FROM launches l JOIN facts f ON f.sequence=l.last_sequence WHERE l.launch_id=?1",
        [id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).map_err(db_error)?;
    let cap = profile.limits.bytes;
    if body_size < 0
        || fact_size < 0
        || body_size as u64 > cap as u64
        || fact_size as u64 > cap as u64
        || scalar_size > 256
    {
        return Err(Error("RESOURCE_LIMIT"));
    }
    if body_size != fact_size {
        return Err(Error("CORRUPT_STORE"));
    }
    let meta = connection.query_row(
        "SELECT l.intent_id,l.request_digest,l.incarnation,l.owner_generation,l.state,l.last_sequence,l.body_digest,f.body_digest,f.entity_id,f.kind,f.incarnation,f.owner_generation FROM launches l JOIN facts f ON f.sequence=l.last_sequence WHERE l.launch_id=?1",
        [id], |r| Ok(Meta {intent:r.get(0)?,request:r.get(1)?,owner:OwnerStamp{incarnation:r.get(2)?,generation:r.get(3)?},state:r.get(4)?,sequence:r.get(5)?,digest:r.get(6)?,fact_digest:r.get(7)?,fact_entity:r.get(8)?,fact_kind:r.get(9)?,fact_owner:OwnerStamp{incarnation:r.get(10)?,generation:r.get(11)?}})).map_err(db_error)?;
    let current = stamp(connection)?;
    let current_sequence: i64 = connection
        .query_row(
            "SELECT last_sequence FROM workspace_header WHERE singleton=1",
            [],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    if meta.intent != id
        || !identity::is_event_id("command", id)
        || meta.fact_entity != id
        || meta.fact_kind != "LAUNCH_TRANSITION"
        || meta.owner != meta.fact_owner
        || meta.owner.incarnation != current.incarnation
        || meta.sequence > current_sequence
        || meta.owner.generation < 1
        || meta.owner.generation > current.generation
        || meta.digest != meta.fact_digest
    {
        return Err(Error("CORRUPT_STORE"));
    }
    // SQLite compares the two bounded BLOBs in the same joined row. Export only
    // the matching body, avoiding a second Rust-owned copy of identical bytes.
    // A matching digest string alone would not authenticate the fact body.
    let bytes: Option<Vec<u8>> = connection.query_row(
        "SELECT l.body,l.body=f.canonical_body FROM launches l JOIN facts f ON f.sequence=l.last_sequence WHERE l.launch_id=?1",
        [id], |row| {
            if row.get::<_, bool>(1)? { Ok(Some(row.get(0)?)) } else { Ok(None) }
        }).map_err(db_error)?;
    let bytes = bytes.ok_or(Error("CORRUPT_STORE"))?;
    #[cfg(test)]
    EXPORTED_BODY_BYTES.with(|bytes_exported| bytes_exported.set(bytes.len()));
    if read_operation::native_phase(connection, || Ok(identity::blob_digest(&bytes)))?
        != meta.digest
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let body = read_operation::native_phase(connection, || {
        read_body::Observed::inspect(&bytes, profile.limits)
    })?;
    if !body.matches_id(id) {
        return Err(Error("CORRUPT_STORE"));
    }
    let parts = read_operation::native_phase(connection, || {
        body.validate(
            &meta.owner,
            &meta.request,
            &meta.state,
            meta.sequence,
            &bytes,
            profile,
        )
    })?;
    Ok(ReadLaunch {
        owner: meta.owner,
        request_digest: meta.request,
        state: meta.state,
        sequence: meta.sequence,
        parts,
    })
}

#[cfg(test)]
#[path = "launch_record_tests.rs"]
mod tests;

pub(super) fn at_cut(
    connection: &Connection,
    id: &str,
    profile: &OperationalProfile,
    cut: i64,
) -> Result<ReadLaunch, Error> {
    let latest = load(connection, id, profile)?;
    if latest.sequence <= cut {
        return Ok(latest);
    }
    let (sequence,length,digest_length,incarnation_length):(i64,i64,i64,i64)=connection.query_row(
        "SELECT sequence,length(canonical_body),length(CAST(body_digest AS BLOB)),length(CAST(incarnation AS BLOB)) FROM facts WHERE entity_id=?1 AND kind='LAUNCH_TRANSITION' AND sequence<=?2 ORDER BY sequence DESC LIMIT 1",
        params![id,cut],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))).map_err(db_error)?;
    let cap = profile.limits.bytes;
    if length < 0 || length as u64 > cap as u64 || incarnation_length > 256 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    if digest_length != 71 {
        return Err(Error("CORRUPT_STORE"));
    }
    let (bytes,digest,incarnation,generation):(Vec<u8>,String,String,i64)=connection.query_row(
        "SELECT canonical_body,body_digest,incarnation,owner_generation FROM facts WHERE sequence=?1",
        [sequence],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))).map_err(db_error)?;
    if read_operation::native_phase(connection, || Ok(identity::blob_digest(&bytes)))? != digest
        || incarnation != latest.owner.incarnation
        || generation != latest.owner.generation
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let body = read_operation::native_phase(connection, || {
        read_body::Observed::inspect(&bytes, profile.limits)
    })?;
    if !body.matches_id(id) {
        return Err(Error("CORRUPT_STORE"));
    }
    let state = body.state()?;
    let parts = read_operation::native_phase(connection, || {
        body.validate(
            &latest.owner,
            &latest.request_digest,
            &state,
            sequence,
            &bytes,
            profile,
        )
    })?;
    Ok(ReadLaunch {
        owner: latest.owner,
        request_digest: latest.request_digest,
        state,
        sequence,
        parts,
    })
}

// Independent pre-parts Value validator retained as a test oracle only.
#[cfg(test)]
fn validate_body(
    stored: &StoredLaunch,
    bytes: &[u8],
    profile: &OperationalProfile,
) -> Result<(), Error> {
    let body = &stored.body;
    let mut fields = vec![
        "launch_id",
        "state",
        "request_digest",
        "profile_id",
        "incarnation",
        "owner_generation",
    ];
    if body.get("source_invocation_origin").is_some() {
        fields.push("source_invocation_origin");
    }
    if let Some(admission) = body.get("admission_command_id") {
        if !admission
            .as_str()
            .is_some_and(|id| identity::is_event_id("command", id))
        {
            return Err(Error("CORRUPT_STORE"));
        }
        fields.push("admission_command_id");
    }
    match stored.state.as_str() {
        "INTENT" => (),
        "REGISTERED" | "PERMITTED" => fields.push("process"),
        "QUIESCENT" => fields.extend(["process", "observed_exit", "committed_sequence"]),
        _ => return Err(Error("CORRUPT_STORE")),
    }
    exact_fields(body.as_object().ok_or(Error("CORRUPT_STORE"))?, &fields)
        .map_err(|_| Error("CORRUPT_STORE"))?;
    let generation = stored.owner.generation.to_string();
    if !body["launch_id"]
        .as_str()
        .is_some_and(|id| identity::is_event_id("command", id))
        || body["state"] != stored.state
        || body["request_digest"] != stored.request_digest
        || body["profile_id"] != profile.profile_id
        || body["incarnation"] != stored.owner.incarnation
        || body["owner_generation"].as_str() != Some(generation.as_str())
        || !stored
            .request_digest
            .strip_prefix("sha256:")
            .is_some_and(|s| {
                s.len() == 64
                    && s.bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
    {
        return Err(Error("CORRUPT_STORE"));
    }
    if stored.state != "INTENT" {
        validate_process(&body["process"]).map_err(|_| Error("CORRUPT_STORE"))?;
    }
    if stored.state == "QUIESCENT" {
        let sequence = stored.sequence.to_string();
        if body["committed_sequence"].as_str() != Some(sequence.as_str()) {
            return Err(Error("CORRUPT_STORE"));
        }
        let exit = &body["observed_exit"];
        exact_fields(
            exit.as_object().ok_or(Error("CORRUPT_STORE"))?,
            &["process", "exit_code", "signal"],
        )
        .map_err(|_| Error("CORRUPT_STORE"))?;
        if exit["process"] != body["process"] {
            return Err(Error("CORRUPT_STORE"));
        }
        let integer = |name: &str| -> Result<Option<i32>, Error> {
            if exit[name].is_null() {
                return Ok(None);
            }
            exit[name]
                .as_i64()
                .and_then(|n| i32::try_from(n).ok())
                .map(Some)
                .ok_or(Error("CORRUPT_STORE"))
        };
        validate_exit(integer("exit_code")?, integer("signal")?)
            .map_err(|_| Error("CORRUPT_STORE"))?;
    }
    // Reject invalid nested process/exit shapes before allocating a canonical
    // encoding of them. Digest and complete canonical equality still apply.
    #[cfg(test)]
    CANONICAL_BODY_CHECKS.with(|checks| checks.set(checks.get() + 1));
    if canonical(body, profile)? != bytes {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}
