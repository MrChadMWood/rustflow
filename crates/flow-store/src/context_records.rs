//! Read immutable registered context at an explicit metadata cut. Never writes.
use super::*;

#[cfg(test)]
#[path = "monthly_definition_tests.rs"]
mod monthly_definition_tests;

#[cfg(test)]
#[path = "callable_layout_tests.rs"]
mod callable_layout_tests;

#[cfg(test)]
thread_local! {
    // Disabled until a control arms it inside an existing operation.
    static COLD_ASSET_ADMISSION: std::cell::Cell<Option<(usize, usize)>> = const { std::cell::Cell::new(None) };
    static EXPORTED_CONTENT_BODIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[derive(Clone, Copy)]
pub(super) enum Kind {
    Definition,
    Environment,
    SourceSnapshot,
    SourceMap,
    ExecutionPolicy,
    CapturePolicy,
    Asset(&'static str),
    CheckContract,
    CheckEvidence,
    PublicationPolicy,
}
impl Kind {
    fn domain(self) -> &'static str {
        match self {
            Self::Definition => "definition",
            Self::Environment => "environment",
            Self::SourceSnapshot => "source_snapshot",
            Self::SourceMap => "source_map",
            Self::ExecutionPolicy => "policy",
            Self::CapturePolicy => "policy",
            Self::Asset(domain) => domain,
            Self::CheckContract => "contract",
            Self::CheckEvidence => "check",
            Self::PublicationPolicy => "policy",
        }
    }
    fn operation(self) -> &'static str {
        match self {
            Self::Definition => "register_definition",
            Self::Environment => "register_environment",
            Self::SourceSnapshot => "register_source_snapshot",
            Self::SourceMap => "register_source_map",
            Self::ExecutionPolicy => "register_task_execution_policy",
            Self::CapturePolicy => "register_source_capture_policy",
            Self::Asset(_) => "register_asset_record",
            Self::CheckContract => "register_native_check_contract",
            Self::CheckEvidence => "register_native_check_evidence",
            Self::PublicationPolicy => "register_publication_policy",
        }
    }
    fn fact(self) -> &'static str {
        match self {
            Self::Definition => "DEFINITION_REGISTERED",
            Self::Environment => "ENVIRONMENT_REGISTERED",
            Self::SourceSnapshot => "SOURCE_SNAPSHOT_REGISTERED",
            Self::SourceMap => "SOURCE_MAP_REGISTERED",
            Self::ExecutionPolicy => "TASK_EXECUTION_POLICY_REGISTERED",
            Self::CapturePolicy => "SOURCE_CAPTURE_POLICY_REGISTERED",
            Self::Asset(_) => "ASSET_RECORD_REGISTERED",
            Self::CheckContract => "NATIVE_CHECK_CONTRACT_REGISTERED",
            Self::CheckEvidence => "NATIVE_CHECK_EVIDENCE_REGISTERED",
            Self::PublicationPolicy => "PUBLICATION_POLICY_REGISTERED",
        }
    }
    fn missing(self) -> Error {
        match self {
            Self::Definition => Error("DEFINITION_NOT_FOUND"),
            Self::Environment => Error("ENVIRONMENT_NOT_FOUND"),
            Self::SourceSnapshot => Error("SOURCE_SNAPSHOT_NOT_FOUND"),
            Self::SourceMap => Error("SOURCE_MAP_NOT_FOUND"),
            Self::ExecutionPolicy => Error("EXECUTION_POLICY_NOT_FOUND"),
            Self::CapturePolicy => Error("CAPTURE_POLICY_NOT_FOUND"),
            Self::Asset(_) => Error("ASSET_RECORD_NOT_FOUND"),
            Self::CheckContract => Error("CHECK_CONTRACT_NOT_FOUND"),
            Self::CheckEvidence => Error("CHECK_EVIDENCE_NOT_FOUND"),
            Self::PublicationPolicy => Error("PUBLICATION_POLICY_NOT_FOUND"),
        }
    }
}

fn owned_content_record(domain: &str, id: &str, payload: Value) -> Value {
    // The decoded payload is already private and owned. Move it into the
    // envelope instead of serializing it through json!, which clones its tree.
    let mut record = serde_json::Map::new();
    record.insert("schema_version".into(), 1.into());
    record.insert("record_type".into(), domain.into());
    record.insert("record_id".into(), id.into());
    record.insert("payload".into(), payload);
    Value::Object(record)
}

/// Inventory registered context from independent fact/receipt roots. Full native
/// readers remain authoritative; unknown registered closure is a refusal.
/// The collector has authenticated all physical row digests in this immutable cut.
pub(super) fn verify_backup_registrations(
    c: &Connection,
    p: &OperationalProfile,
    cut: i64,
) -> Result<(), Error> {
    let owner = stamp(c)?;
    // Select physical identities independently of their purported birth, plus
    // foreign keys at ordinary registration births. Every successor is a native
    // same-key registration fact, fully authenticated by the loop below, never
    // an unvalidated projection. This covers every supported ordinary domain.
    // Construction/publication insert grouped records but do not emit metadata
    // projections for those context keys. A later ordinary registration does;
    // read() retains the grouped record's original native birth proof.
    let mut projections = c.prepare("SELECT v.entity_key,f.kind,v.projection_version,v.valid_from,v.valid_to,v.tombstone,f.entity_id FROM read_projection_versions v JOIN facts f ON f.sequence=v.valid_from WHERE v.projection_name='metadata' AND v.entity_key!='workspace'").map_err(db_error)?;
    let mut versions = projections.query([]).map_err(db_error)?;
    while let Some(version) = versions.next().map_err(db_error)? {
        read_operation::step(c, 1)?;
        let key = version
            .get_ref(0)
            .map_err(db_error)?
            .as_str()
            .map_err(|_| Error("CORRUPT_STORE"))?;
        let birth_kind = version
            .get_ref(1)
            .map_err(db_error)?
            .as_str()
            .map_err(|_| Error("CORRUPT_STORE"))?;
        if key.len() > 256 || birth_kind.len() > 128 {
            return Err(Error("CORRUPT_STORE"));
        }
        let registration = matches!(
            birth_kind,
            "DEFINITION_REGISTERED"
                | "ENVIRONMENT_REGISTERED"
                | "SOURCE_MAP_REGISTERED"
                | "TASK_EXECUTION_POLICY_REGISTERED"
                | "SOURCE_CAPTURE_POLICY_REGISTERED"
                | "ASSET_RECORD_REGISTERED"
                | "NATIVE_CHECK_CONTRACT_REGISTERED"
                | "NATIVE_CHECK_EVIDENCE_REGISTERED"
                | "PUBLICATION_POLICY_REGISTERED"
        );
        let supported_key = matches!(
            key.split_once(':').map(|(domain, _)| domain),
            Some(
                "definition"
                    | "environment"
                    | "source_map"
                    | "policy"
                    | "contract"
                    | "check"
                    | "asset_key"
                    | "asset_definition"
                    | "producer_binding"
                    | "asset_binding"
                    | "materialization"
                    | "external_data_ref"
                    | "virtual_definition"
                    | "partition_space"
                    | "partition_mapping"
                    | "partition_time_axis"
                    | "partition_membership"
            )
        );
        if !registration && !supported_key {
            continue;
        }
        let version_id = version
            .get_ref(2)
            .map_err(db_error)?
            .as_str()
            .map_err(|_| Error("CORRUPT_STORE"))?;
        let birth: i64 = version.get(3).map_err(db_error)?;
        let end: Option<i64> = version.get(4).map_err(db_error)?;
        let tombstone: i64 = version.get(5).map_err(db_error)?;
        let entity = version
            .get_ref(6)
            .map_err(db_error)?
            .as_str()
            .map_err(|_| Error("CORRUPT_STORE"))?;
        if !registration || version_id != "1" || tombstone != 0 || entity != key {
            return Err(Error("CORRUPT_STORE"));
        }
        let successor: Option<i64> = c
            .query_row(
                "SELECT min(sequence) FROM facts WHERE entity_id=?1 AND kind=?2 AND sequence>?3",
                params![key, birth_kind, birth],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        if end != successor {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    let orphan_receipt: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM intents i WHERE i.operation IN ('register_definition','register_environment','register_source_map','register_task_execution_policy','register_source_capture_policy','register_asset_record','register_native_check_contract','register_native_check_evidence','register_publication_policy') AND NOT EXISTS(SELECT 1 FROM facts f WHERE f.sequence=i.committed_sequence AND f.kind IN ('DEFINITION_REGISTERED','ENVIRONMENT_REGISTERED','SOURCE_MAP_REGISTERED','TASK_EXECUTION_POLICY_REGISTERED','SOURCE_CAPTURE_POLICY_REGISTERED','ASSET_RECORD_REGISTERED','NATIVE_CHECK_CONTRACT_REGISTERED','NATIVE_CHECK_EVIDENCE_REGISTERED','PUBLICATION_POLICY_REGISTERED')))", [], |r| r.get(0)).map_err(db_error)?;
    if orphan_receipt {
        return Err(Error("CORRUPT_STORE"));
    }
    // Preserve every actual receipt row, while proving a normal fact/receipt pair
    // once. Missing and wrong-operation receipts still reach native fact proof.
    let mut query = c.prepare("SELECT f.sequence,i.intent_id,i.operation IS NOT NULL,f.entity_id,f.kind,v.body FROM facts f LEFT JOIN intents i ON i.committed_sequence=f.sequence AND i.operation IN ('register_definition','register_environment','register_source_map','register_task_execution_policy','register_source_capture_policy','register_asset_record','register_native_check_contract','register_native_check_evidence','register_publication_policy') LEFT JOIN read_projection_versions v ON v.projection_name='metadata' AND v.projection_version='1' AND v.entity_key=f.entity_id AND v.valid_from=f.sequence WHERE f.kind IN ('DEFINITION_REGISTERED','ENVIRONMENT_REGISTERED','SOURCE_MAP_REGISTERED','TASK_EXECUTION_POLICY_REGISTERED','SOURCE_CAPTURE_POLICY_REGISTERED','ASSET_RECORD_REGISTERED','NATIVE_CHECK_CONTRACT_REGISTERED','NATIVE_CHECK_EVIDENCE_REGISTERED','PUBLICATION_POLICY_REGISTERED') ORDER BY f.sequence").map_err(db_error)?;
    let mut rows = query.query([]).map_err(db_error)?;
    while let Some(row) = rows.next().map_err(db_error)? {
        read_operation::step(c, 1)?;
        let sequence: i64 = row.get(0).map_err(db_error)?;
        let id = row
            .get_ref(3)
            .map_err(db_error)?
            .as_str()
            .map_err(|_| Error("CORRUPT_STORE"))?;
        let name = row
            .get_ref(4)
            .map_err(db_error)?
            .as_str()
            .map_err(|_| Error("CORRUPT_STORE"))?;
        if id.len() > 256 || name.len() > 128 || !(1..=cut).contains(&sequence) {
            return Err(Error("CORRUPT_STORE"));
        }
        let kind = match name {
            "DEFINITION_REGISTERED" => Kind::Definition,
            "ENVIRONMENT_REGISTERED" => Kind::Environment,
            "SOURCE_MAP_REGISTERED" => Kind::SourceMap,
            "TASK_EXECUTION_POLICY_REGISTERED" => Kind::ExecutionPolicy,
            "SOURCE_CAPTURE_POLICY_REGISTERED" => Kind::CapturePolicy,
            "PUBLICATION_POLICY_REGISTERED" => Kind::PublicationPolicy,
            "NATIVE_CHECK_CONTRACT_REGISTERED" => Kind::CheckContract,
            "NATIVE_CHECK_EVIDENCE_REGISTERED" => Kind::CheckEvidence,
            "ASSET_RECORD_REGISTERED" => Kind::Asset(match id.split(':').next().unwrap_or("") {
                "asset_key" => "asset_key",
                "asset_definition" => "asset_definition",
                "producer_binding" => "producer_binding",
                "asset_binding" => "asset_binding",
                "materialization" => "materialization",
                "external_data_ref" => "external_data_ref",
                "virtual_definition" => "virtual_definition",
                "partition_space" => "partition_space",
                "partition_mapping" => "partition_mapping",
                "partition_time_axis" => "partition_time_axis",
                "partition_membership" => "partition_membership",
                // Collection/family closure retains its independent scope hold.
                _ => return Err(Error("UNSUPPORTED_BACKUP_SCOPE")),
            }),
            _ => return Err(Error("CORRUPT_STORE")),
        };
        let fact = file_outputs::read_fact(c, p, sequence, name, id)?;
        let intent = fact["intent_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        if row.get::<_, bool>(2).map_err(db_error)? {
            let actual = row
                .get_ref(1)
                .map_err(db_error)?
                .as_str()
                .map_err(|_| Error("CORRUPT_STORE"))?;
            if actual.len() > 256 || actual != intent {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        let record = read(c, p, &owner, cut, id, kind)?;
        let receipt = lookup_registration_receipt(
            c,
            intent,
            context_request_digest(kind.operation(), id, p),
            kind.operation(),
            sequence,
            p,
        )?;
        if receipt != fact || fact["record_id"] != id {
            return Err(Error("CORRUPT_STORE"));
        }
        let body = row
            .get_ref(5)
            .map_err(db_error)?
            .as_blob()
            .map_err(|_| Error("CORRUPT_STORE"))?;
        if body.len() > p.limits.bytes {
            return Err(Error("CORRUPT_STORE"));
        }
        // Borrow the unique projection body rather than allocate its canonical
        // twin. Encoder limits still bound comparison/sorting scratch.
        // collect_inner has already authenticated every physical body's digest
        // in this immutable copied cut. Equality binds that very body here.
        // The physical-version scan above already proved this row is non-tombstone.
        if !identity::canonical_matches(&record, body, p.limits)? {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    Ok(())
}

pub(super) fn read(
    connection: &Connection,
    profile: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    id: &str,
    kind: Kind,
) -> Result<read_operation::ReadValue, Error> {
    if id.len() > 256 {
        return Err(Error("INVALID_RECORD"));
    }
    let name = format!(
        "context:{}:{}:{}:{}:{}:{}",
        kind.operation(),
        kind.domain(),
        owner.incarnation,
        owner.generation,
        cut,
        id
    );
    read_operation::memo_prepared(connection, &name, || {
        read_uncached(connection, profile, owner, cut, id, kind).map(Some)
    })?
    .ok_or(Error("CORRUPT_STORE"))
}

/// Asset-domain convenience entry point with the same cold admission contract
/// as ordinary `read`. Access order cannot select a cheaper authentication path.
pub(super) fn read_asset_view(
    connection: &Connection,
    profile: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    id: &str,
    domain: &'static str,
) -> Result<read_operation::ReadValue, Error> {
    read(connection, profile, owner, cut, id, Kind::Asset(domain))
}

fn read_uncached(
    connection: &Connection,
    profile: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    id: &str,
    kind: Kind,
) -> Result<read_operation::ReadValue, Error> {
    let domain = kind.domain();
    if !id
        .strip_prefix(&format!("{domain}:sha256:"))
        .is_some_and(|s| {
            s.len() == 64
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
    {
        return Err(Error("INVALID_RECORD"));
    }
    let sizes: Option<(i64,i64,i64,i64)> = connection.query_row(
        "SELECT length(canonical_body),length(CAST(domain AS BLOB)),length(CAST(body_digest AS BLOB)),created_sequence FROM records WHERE record_id=?1",
        [id],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))).optional().map_err(db_error)?;
    let Some((length, domain_length, digest_length, sequence)) = sizes else {
        return Err(kind.missing());
    };
    if sequence < 1 {
        return Err(Error("CORRUPT_STORE"));
    }
    // A live writer may have added this immutable record after a reader's cut.
    // Refuse it before fetching its payload; do not silently move the cut forward.
    if sequence > cut {
        return Err(Error("CONTEXT_NOT_AT_CUT"));
    }
    let cap = profile.limits.bytes;
    if length < 0
        || length as u64 > cap as u64
        || !(1..=256).contains(&domain_length)
        || !(1..=256).contains(&digest_length)
    {
        return Err(Error("RESOURCE_LIMIT"));
    }
    // Only immutable content/shape is shared. Every new caller context still
    // checks size, birth cut, owner, fact and intent/receipt provenance below.
    let content_key = format!(
        "context-content:{}:{}:{}:{}",
        kind.operation(),
        domain,
        profile.profile_id,
        id
    );
    let record = read_operation::memo_prepared(connection, &content_key, || {
        if matches!(kind, Kind::Asset(_)) {
            let work = (length as usize)
                .checked_mul(4)
                .and_then(|n| n.checked_add(256))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            #[cfg(test)]
            COLD_ASSET_ADMISSION.with(|probe| {
                if probe.get().is_some() {
                    probe.set(Some((read_operation::remaining_work(connection), work)));
                }
            });
            read_operation::step(connection, work)?;
        }
        let (stored_domain, major, bytes, digest): (String, i64, Vec<u8>, String) = connection
        .query_row(
            "SELECT domain,format_major,canonical_body,body_digest FROM records WHERE record_id=?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .map_err(db_error)?;
        #[cfg(test)]
        EXPORTED_CONTENT_BODIES.with(|count| count.set(count.get() + 1));
        if major != 1 {
            return Err(Error("UNSUPPORTED_FORMAT"));
        }
        if stored_domain != domain
            || read_operation::native_phase(connection, || Ok(identity::blob_digest(&bytes)))?
                != digest
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let payload = read_operation::native_phase(connection, || {
            json::parse(&bytes, profile.limits).map_err(|_| Error("CORRUPT_STORE"))
        })?;
        let encoded = read_operation::native_phase(connection, || {
            identity::CanonicalValue::new(&payload, profile.limits)
        })?;
        if encoded.as_bytes() != bytes
            || read_operation::native_phase(connection, || encoded.content_id(domain))? != id
        {
            return Err(Error("CORRUPT_STORE"));
        }
        drop(encoded);
        #[cfg(test)]
        owned_payload_tests::observe_payload(&payload);
        let record = owned_content_record(domain, id, payload);
        // Only the small envelope is new. The payload's canonical length was
        // established above, so cache retention need not traverse it again.
        let envelope = canonical(
            &object!({"schema_version":1,"record_type":domain,"record_id":id,"payload":null}),
            profile,
        )?;
        read_operation::step(connection, envelope.len())?;
        let record_bytes = bytes
            .len()
            .checked_add(envelope.len() - 4)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if matches!(kind, Kind::Asset("partition_space")) {
            return read_operation::ReadValue::with_partition_space(
                record,
                record_bytes,
                profile.limits,
            )
            .map(Some)
            .map_err(|_| Error("CORRUPT_STORE"));
        }
        if matches!(kind, Kind::Asset("partition_time_axis")) {
            return read_operation::ReadValue::with_time_axis(record, record_bytes, profile.limits)
                .map(Some)
                .map_err(|_| Error("CORRUPT_STORE"));
        }
        if matches!(kind, Kind::Asset("materialization" | "partition_mapping")) {
            return read_operation::ReadValue::with_asset_payload(
                record,
                record_bytes,
                profile.limits,
            )
            .map(Some)
            .map_err(|_| Error("CORRUPT_STORE"));
        }
        match kind {
            Kind::Definition => {
                definition::validate(&record, profile.limits)?;
                declared_expansions::require_definition(connection, profile, &record)?;
                partition_domains::time_window::check_definition(
                    connection,
                    profile,
                    &record["payload"],
                )
            }
            Kind::Environment => {
                flow_model::environment::validate(&record, profile.limits)?;
                constructions::require_layout_environment(connection, profile, &record)
            }
            Kind::SourceSnapshot => flow_model::source::validate_snapshot(&record, profile.limits),
            Kind::SourceMap => flow_model::source::validate_map(&record, profile.limits),
            Kind::ExecutionPolicy => flow_model::execution_policy::validate(&record, profile),
            Kind::CapturePolicy => flow_model::capture_policy::validate(&record, profile),
            Kind::Asset(_) => flow_model::asset::parse_record(&record, profile.limits).map(|_| ()),
            Kind::CheckContract => checks::validate_contract(connection, profile, &record),
            Kind::CheckEvidence => flow_model::check::validate_record(&record, profile.limits),
            Kind::PublicationPolicy => {
                flow_model::publication_policy::parse_record(&record, profile.limits).map(|_| ())
            }
        }
        .map_err(|_| Error("CORRUPT_STORE"))?;
        Ok(Some(read_operation::ReadValue::with_size_bound(
            record,
            record_bytes,
        )))
    })?
    .ok_or(Error("CORRUPT_STORE"))?;
    // One metadata row supplies classification and pre-fetch bounds. Keep the
    // publication group's existing special admission path; ordinary/grouped
    // facts still pass their original length/scalar checks before body loading.
    let (fact_length, scalar_length, publication_group, grouped): (i64, i64, bool, bool) = connection
        .query_row(
            "SELECT length(canonical_body),max(length(CAST(entity_id AS BLOB)),length(CAST(kind AS BLOB)),length(CAST(incarnation AS BLOB)),length(CAST(body_digest AS BLOB))),kind='PUBLICATION_PREPARED',kind='CONSTRUCTION_COMMITTED' FROM facts WHERE sequence=?1",
            [sequence],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .map_err(db_error)?;
    if publication_group {
        if !matches!(kind, Kind::CheckEvidence) {
            return Err(Error("CORRUPT_STORE"));
        }
        publication::validate_group_birth(connection, profile, id, sequence, cut)?;
        return Ok(record);
    }
    if fact_length < 0 || fact_length as u64 > cap as u64 || scalar_length > 256 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    if grouped {
        let field = match kind {
            Kind::Definition => "definition",
            Kind::SourceMap => "source_map",
            _ => return Err(Error("CORRUPT_STORE")),
        };
        let group_id: String = connection.query_row("SELECT entity_id FROM facts WHERE sequence=?1 AND incarnation=?2 AND owner_generation BETWEEN 1 AND ?3",
            params![sequence,owner.incarnation,owner.generation],|r|r.get(0)).map_err(db_error)?;
        let outcome =
            constructions::read(connection, profile, &group_id)?.ok_or(Error("CORRUPT_STORE"))?;
        let sequence_text = sequence.to_string();
        if outcome["state"] != "COMMITTED"
            || outcome[field] != *record
            || outcome["committed_sequence"].as_str() != Some(sequence_text.as_str())
        {
            return Err(Error("CORRUPT_STORE"));
        }
        return Ok(record);
    }
    let (fact_bytes,fact_digest): (Vec<u8>,String) = connection.query_row(
        "SELECT canonical_body,body_digest FROM facts WHERE sequence=?1 AND entity_id=?2 AND kind=?3 AND incarnation=?4 AND owner_generation BETWEEN 1 AND ?5",
        params![sequence,id,kind.fact(),owner.incarnation,owner.generation],|row|Ok((row.get(0)?,row.get(1)?))).map_err(db_error)?;
    if read_operation::native_phase(connection, || {
        #[cfg(test)]
        birth_fact_tests::mark(birth_fact_tests::Phase::Hash);
        Ok(identity::blob_digest(&fact_bytes))
    })? != fact_digest
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let fact = read_operation::native_phase(connection, || {
        #[cfg(test)]
        birth_fact_tests::mark(birth_fact_tests::Phase::Parse);
        json::parse(&fact_bytes, profile.limits).map_err(|_| Error("CORRUPT_STORE"))
    })?;
    if read_operation::native_phase(connection, || {
        #[cfg(test)]
        birth_fact_tests::mark(birth_fact_tests::Phase::Canonical);
        canonical(&fact, profile)
    })? != fact_bytes
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let intent = fact["intent_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
    valid_intent(intent).map_err(|_| Error("CORRUPT_STORE"))?;
    let request = context_request_digest(kind.operation(), id, profile);
    let receipt = lookup_registration_receipt(
        connection,
        intent,
        request,
        kind.operation(),
        sequence,
        profile,
    )?;
    if receipt != fact || receipt["record_id"] != id {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(record)
}

/// The grouped Definition reader already compares the entire record against
/// its native construction. Preserve that exact predicate for this immediate
/// construction consumer instead of performing the same full comparison twice.
pub(super) fn definition_for_construction(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    id: &str,
    construction: &read_operation::ReadValue,
) -> Result<read_operation::ReadValue, Error> {
    let record = read(c, p, owner, cut, id, Kind::Definition)?;
    let intent = construction["intent_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let grouped: bool = c.query_row(
        "SELECT f.kind='CONSTRUCTION_COMMITTED' AND f.entity_id=?2 FROM records r JOIN facts f ON f.sequence=r.created_sequence WHERE r.record_id=?1",
        params![id, intent], |row| row.get(0),
    ).map_err(db_error)?;
    let current = if grouped {
        constructions::read(c, p, intent)?
    } else {
        None
    };
    if current
        .as_ref()
        .is_some_and(|current| std::ptr::eq(&**current, &**construction))
    {
        read_operation::step(c, 1)?;
    } else {
        read_operation::step(c, record.encoded_bytes()?)?;
        if *record != construction["definition"] {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    if record["record_id"] != construction["definition"]["record_id"] {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(record)
}

#[cfg(test)]
#[path = "context_authentication_diagnostics.rs"]
mod diagnostics;

#[cfg(test)]
#[path = "nonasset_authentication_diagnostics.rs"]
mod nonasset_diagnostics;

#[cfg(test)]
#[path = "nonasset_operation_scope_tests.rs"]
mod operation_scope_tests;

#[cfg(test)]
#[path = "context_admission_tests.rs"]
mod admission_tests;

#[cfg(test)]
#[path = "context_owned_payload_tests.rs"]
mod owned_payload_tests;

#[cfg(test)]
#[path = "context_birth_fact_tests.rs"]
mod birth_fact_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    fn damage_registration(store: &Store<'_>, mode: &str, intent: &str, birth: i64) -> Error {
        let c = &store.connection;
        let large = "x".repeat(512);
        match mode {
            "fact" => {
                c.execute(
                    "UPDATE facts SET body_digest=?1 WHERE sequence=?2",
                    params![format!("sha256:{}", "0".repeat(64)), birth],
                )
                .unwrap();
            }
            "receipt" => {
                c.execute(
                    "UPDATE intents SET receipt_digest=?1 WHERE intent_id=?2",
                    params![format!("sha256:{}", "0".repeat(64)), intent],
                )
                .unwrap();
            }
            "missing" => {
                c.execute("DELETE FROM intents WHERE intent_id=?1", [intent])
                    .unwrap();
            }
            "operation" => {
                c.execute(
                    "UPDATE intents SET operation='register_definition' WHERE intent_id=?1",
                    [intent],
                )
                .unwrap();
            }
            "sequence" => {
                c.execute(
                    "UPDATE intents SET committed_sequence=?2 WHERE intent_id=?1",
                    params![intent, birth + 1],
                )
                .unwrap();
            }
            "request" => {
                c.execute(
                    "UPDATE intents SET request_digest=?2 WHERE intent_id=?1",
                    params![intent, large],
                )
                .unwrap();
                return Error("INTENT_COLLISION");
            }
            "large-digest" => {
                c.execute(
                    "UPDATE intents SET receipt_digest=?2 WHERE intent_id=?1",
                    params![intent, large],
                )
                .unwrap();
            }
            "fields" => {
                let bytes: Vec<u8> = c
                    .query_row(
                        "SELECT receipt_body FROM intents WHERE intent_id=?1",
                        [intent],
                        |row| row.get(0),
                    )
                    .unwrap();
                let mut body: Value = serde_json::from_slice(&bytes).unwrap();
                body["unexpected"] = true.into();
                let bytes = canonical(&body, store.profile).unwrap();
                c.execute(
                    "UPDATE intents SET receipt_body=?2,receipt_digest=?3 WHERE intent_id=?1",
                    params![intent, bytes, identity::blob_digest(&bytes)],
                )
                .unwrap();
            }
            "construction-collision" => {
                c.execute(
                    "INSERT INTO constructions VALUES(?1,?2,'COMMITTED',?3,?4,?5)",
                    params![
                        intent,
                        large,
                        b"{}".as_slice(),
                        identity::blob_digest(b"{}"),
                        birth
                    ],
                )
                .unwrap();
                c.execute(
                    "UPDATE intents SET receipt_digest=?2 WHERE intent_id=?1",
                    params![intent, large],
                )
                .unwrap();
                return Error("INTENT_COLLISION");
            }
            "launch-collision" => {
                c.execute(
                    "INSERT INTO launches VALUES(?1,?2,?3,?4,?5,'QUIESCENT',?6,?7,?8)",
                    params![
                        format!("launch:r128:{}", "9".repeat(32)),
                        intent,
                        large,
                        store.stamp.incarnation,
                        store.stamp.generation,
                        b"{}".as_slice(),
                        identity::blob_digest(b"{}"),
                        birth
                    ],
                )
                .unwrap();
                c.execute(
                    "UPDATE intents SET receipt_digest=?2 WHERE intent_id=?1",
                    params![intent, large],
                )
                .unwrap();
                return Error("INTENT_COLLISION");
            }
            "capture-orphan" => {
                c.execute("INSERT INTO facts SELECT (SELECT max(sequence)+1 FROM facts),incarnation,owner_generation,?2,'SOURCE_CAPTURE_INTENDED',canonical_body,body_digest,causal_sequence,wall_utc FROM facts WHERE sequence=?1", params![birth, intent]).unwrap();
                // Orphan refusal must precede even a mismatched request and an
                // oversized stored digest; the early metadata query reads neither.
                c.execute(
                    "UPDATE intents SET request_digest=?2,receipt_digest=?2 WHERE intent_id=?1",
                    params![intent, large],
                )
                .unwrap();
            }
            _ => unreachable!(),
        }
        Error("CORRUPT_STORE")
    }

    #[test]
    fn registration_receipt_exact_body_bound_is_checked_before_loading() {
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../target")
            .canonicalize()
            .unwrap()
            .join(format!(
                "context-receipt-bound-{}",
                event_id("command").unwrap()
            ));
        initialize(&root, &event_id("command").unwrap(), &p).unwrap();
        let mut store = Store::open(&root, &p).unwrap();
        let record = flow_model::asset::AssetPayload::parse(
            "asset_key",
            &object!({"namespace":"receipt","path":["bound"]}),
            p.limits,
        )
        .unwrap()
        .record(p.limits)
        .unwrap();
        let intent = event_id("command").unwrap();
        let receipt = store
            .register_asset_record(&store.stamp(), &intent, &record)
            .unwrap();
        let sequence = receipt["committed_sequence"]
            .as_str()
            .unwrap()
            .parse::<i64>()
            .unwrap();
        let bytes = canonical(&receipt, &p).unwrap().len();
        let request = context_request_digest(
            "register_asset_record",
            record["record_id"].as_str().unwrap(),
            &p,
        )
        .unwrap();
        let header = state(&store.connection).unwrap();
        let writes = store.connection.total_changes();
        for maximum in [bytes - 1, bytes] {
            let mut bounded = flow_model::profile::parse(
                include_bytes!("../../../profiles/candidates/builder-linux.json"),
                true,
            )
            .unwrap();
            bounded.limits.bytes = maximum;
            let operation =
                read_operation::Operation::begin(&store.connection, &bounded, Instant::now())
                    .unwrap();
            let result = lookup_registration_receipt(
                &store.connection,
                &intent,
                Ok(request.clone()),
                "register_asset_record",
                sequence,
                &bounded,
            );
            let result = operation.finish(&store.connection, result);
            if maximum == bytes {
                assert_eq!(result.unwrap(), receipt);
            } else {
                assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
            }
            assert_eq!(store.connection.total_changes(), writes);
            assert_eq!(state(&store.connection).unwrap(), header);
        }
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn shared_content_keeps_new_cut_owner_birth_fact_and_receipt_checks() {
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        for domain in ["asset_key", "partition_space", "partition_mapping"] {
            for ordinary_first in [false, true] {
                for damage in [
                    "fact",
                    "receipt",
                    "missing",
                    "operation",
                    "sequence",
                    "request",
                    "large-digest",
                    "fields",
                    "construction-collision",
                    "launch-collision",
                    "capture-orphan",
                ] {
                    let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                        .join("../../target")
                        .canonicalize()
                        .unwrap()
                        .join(format!("context-content-{}", event_id("command").unwrap()));
                    let event = |n| format!("command:r128:{n:032x}");
                    initialize(&path, &event(1), &p).unwrap();
                    {
                        let mut store = Store::open(&path, &p).unwrap();
                        let owner = store.stamp();
                        let mapping_space = if domain == "partition_mapping" {
                            let space = flow_model::asset::AssetPayload::parse(
                                "partition_space",
                                &object!({"axes":["day"],"members":[
                                    {"day":{"tag":"int","decimal":"1"}},
                                    {"day":{"tag":"int","decimal":"2"}}
                                ]}),
                                p.limits,
                            )
                            .unwrap()
                            .record(p.limits)
                            .unwrap();
                            store
                                .register_asset_record(&owner, &event(4), &space)
                                .unwrap();
                            Some(space["record_id"].as_str().unwrap().to_owned())
                        } else {
                            None
                        };
                        let payload = |index: usize| match domain {
                            "asset_key" => {
                                object!({"namespace":"cache","path":[if index == 1 {"first"} else {"second"}]})
                            }
                            "partition_space" => {
                                object!({"axes":["day"],"members":[{"day":{"tag":"int","decimal":index.to_string()}}]})
                            }
                            "partition_mapping" => {
                                object!({"source_space_revision_id":mapping_space,"target_space_revision_id":mapping_space,"pairs":[[0,index-1]]})
                            }
                            _ => unreachable!(),
                        };
                        let first =
                            flow_model::asset::AssetPayload::parse(domain, &payload(1), p.limits)
                                .unwrap()
                                .record(p.limits)
                                .unwrap();
                        let receipt = store
                            .register_asset_record(&owner, &event(2), &first)
                            .unwrap();
                        let birth = receipt["committed_sequence"]
                            .as_str()
                            .unwrap()
                            .parse::<i64>()
                            .unwrap();
                        let second =
                            flow_model::asset::AssetPayload::parse(domain, &payload(2), p.limits)
                                .unwrap()
                                .record(p.limits)
                                .unwrap();
                        store
                            .register_asset_record(&owner, &event(3), &second)
                            .unwrap();
                        let cut = state(&store.connection).unwrap()["last_sequence"]
                            .as_str()
                            .unwrap()
                            .parse::<i64>()
                            .unwrap();
                        let header = state(&store.connection).unwrap();
                        assert!(cut > birth);
                        let id = first["record_id"].as_str().unwrap();
                        let operation =
                            read_operation::Operation::begin(&store.connection, &p, Instant::now())
                                .unwrap();
                        let first_read = if ordinary_first {
                            read(
                                &store.connection,
                                &p,
                                &owner,
                                birth,
                                id,
                                Kind::Asset(domain),
                            )
                        } else {
                            read_asset_view(&store.connection, &p, &owner, birth, id, domain)
                        }
                        .unwrap();
                        assert_eq!(first_read, first);
                        let warm =
                            read_asset_view(&store.connection, &p, &owner, birth, id, domain)
                                .unwrap();
                        if domain == "partition_space" {
                            let one = first_read.partition_space().unwrap();
                            let two = warm.partition_space().unwrap();
                            assert!(std::sync::Arc::ptr_eq(&one, &two));
                            assert_eq!(one.id(), id);
                            assert_eq!(one.len(), 1);
                        } else {
                            assert!(warm.partition_space().is_err());
                        }
                        if domain == "partition_mapping" {
                            let one = first_read.asset_payload().unwrap();
                            let two = warm.asset_payload().unwrap();
                            assert!(std::sync::Arc::ptr_eq(&one, &two));
                            let flow_model::asset::AssetPayload::Mapping(mapping) = &*one else {
                                panic!("typed mapping required");
                            };
                            assert_eq!(mapping.pairs(), &[(0, 0)]);
                        }
                        if domain == "asset_key" && !ordinary_first && damage == "fact" {
                            // Isolated request-admission refusal: native receipt
                            // operation/sequence must retain its earlier priority.
                            let writes = store.connection.total_changes();
                            for (operation, sequence, expected) in [
                                ("register_asset_record", birth, Error("RESOURCE_LIMIT")),
                                ("register_definition", birth, Error("CORRUPT_STORE")),
                                ("register_asset_record", birth + 1, Error("CORRUPT_STORE")),
                            ] {
                                assert_eq!(
                                    lookup_registration_receipt(
                                        &store.connection,
                                        &event(2),
                                        Err(Error("RESOURCE_LIMIT")),
                                        operation,
                                        sequence,
                                        &p
                                    )
                                    .err(),
                                    Some(expected)
                                );
                            }
                            assert_eq!(
                                lookup_registration_receipt(
                                    &store.connection,
                                    &event(99),
                                    Err(Error("RESOURCE_LIMIT")),
                                    "register_asset_record",
                                    birth,
                                    &p
                                )
                                .err(),
                                Some(Error("CORRUPT_STORE"))
                            );
                            assert_eq!(store.connection.total_changes(), writes);
                        }
                        assert_eq!(
                            read_asset_view(&store.connection, &p, &owner, birth - 1, id, domain)
                                .err(),
                            Some(Error("CONTEXT_NOT_AT_CUT"))
                        );
                        let wrong = OwnerStamp {
                            incarnation: "incarnation:r128:ffffffffffffffffffffffffffffffff".into(),
                            generation: owner.generation,
                        };
                        assert_eq!(
                            read_asset_view(&store.connection, &p, &wrong, cut, id, domain).err(),
                            Some(Error("CORRUPT_STORE"))
                        );
                        store
                            .connection
                            .execute_batch("SAVEPOINT context_registration_damage")
                            .unwrap();
                        let expected = damage_registration(&store, damage, &event(2), birth);
                        // The immutable body is already warm; the new context still
                        // must independently load and authenticate authority evidence.
                        let writes = store.connection.total_changes();
                        assert_eq!(
                            read_asset_view(&store.connection, &p, &owner, cut, id, domain).err(),
                            Some(expected),
                            "domain={domain} mode={damage} ordinary_first={ordinary_first}"
                        );
                        operation.finish(&store.connection, Ok(())).unwrap();
                        assert_eq!(state(&store.connection).unwrap(), header);
                        // Fresh operations cannot inherit even immutable typed content
                        // as authority over damaged registration evidence.
                        let operation =
                            read_operation::Operation::begin(&store.connection, &p, Instant::now())
                                .unwrap();
                        assert_eq!(
                            read_asset_view(&store.connection, &p, &owner, cut, id, domain).err(),
                            Some(expected),
                            "fresh domain={domain} mode={damage} ordinary_first={ordinary_first}"
                        );
                        let neighbor = read_asset_view(
                            &store.connection,
                            &p,
                            &owner,
                            cut,
                            second["record_id"].as_str().unwrap(),
                            domain,
                        )
                        .unwrap();
                        assert_eq!(neighbor, second);
                        if domain == "partition_space" {
                            assert!(neighbor.partition_space().is_ok());
                        }
                        if domain == "partition_mapping" {
                            let payload = neighbor.asset_payload().unwrap();
                            let flow_model::asset::AssetPayload::Mapping(mapping) = &*payload
                            else {
                                panic!("typed mapping neighbor required");
                            };
                            assert_eq!(mapping.pairs(), &[(0, 1)]);
                        }
                        operation.finish(&store.connection, Ok(())).unwrap();
                        assert_eq!(store.connection.total_changes(), writes);
                        store.connection.execute_batch("ROLLBACK TO context_registration_damage; RELEASE context_registration_damage").unwrap();
                        let operation =
                            read_operation::Operation::begin(&store.connection, &p, Instant::now())
                                .unwrap();
                        assert_eq!(
                            read_asset_view(&store.connection, &p, &owner, cut, id, domain)
                                .unwrap(),
                            first
                        );
                        operation.finish(&store.connection, Ok(())).unwrap();
                    }
                    std::fs::remove_dir_all(path).unwrap();
                }
            }
        }
    }
}
