//! Retained non-executing source data. Policy references remain declarations.
use super::*;
use flow_model::source::{self, CapturedSource};

pub fn source_capture_budget(profile: &OperationalProfile) -> Result<usize, Error> {
    let bytes = profile.limit("source_bytes")?;
    // Input, owned capture and verification buffers need conservative headroom.
    // This is not a claim of OS-enforced RSS limits.
    if bytes == 0
        || bytes > profile.limit("staging_bytes")?
        || bytes > profile.limit("parser_memory_bytes")? / 8
    {
        return Err(Error("UNSUPPORTED_PROFILE"));
    }
    Ok(bytes)
}

fn request(record: &Value, profile: &OperationalProfile) -> Result<String, Error> {
    Ok(identity::blob_digest(&canonical(
        &object!({"operation":"register_source_snapshot","record_id":record["record_id"],"profile_id":profile.profile_id}),
        profile,
    )?))
}
fn filename(record: &Value) -> Result<String, Error> {
    let digest = record["payload"]["source_blob"]
        .as_str()
        .ok_or(Error("SOURCE_BYTES_UNAVAILABLE"))?;
    let hex = digest
        .strip_prefix("sha256:")
        .filter(|s| {
            s.len() == 64
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
        .ok_or(Error("CORRUPT_STORE"))?;
    Ok(format!("source-{hex}.utf8"))
}

/// Checks the immutable pre-install binding even when no terminal receipt exists.
pub(super) fn check_intent(
    connection: &Connection,
    intent: &str,
    expected: &str,
    profile: &OperationalProfile,
) -> Result<Option<Value>, Error> {
    let sizes: Option<(i64,i64,i64)> = connection.query_row("SELECT length(body),length(CAST(body_digest AS BLOB)),committed_sequence FROM source_capture_intents WHERE intent_id=?1",[intent],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional().map_err(db_error)?;
    let Some((length, digest_length, sequence)) = sizes else {
        let orphan: bool = connection.query_row("SELECT EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND kind='SOURCE_CAPTURE_INTENDED')",[intent],|r|r.get(0)).map_err(db_error)?;
        if orphan {
            return Err(Error("CORRUPT_STORE"));
        }
        return Ok(None);
    };
    let cap = profile.limits.bytes;
    if length < 0 || length as u64 > cap as u64 || !(1..=256).contains(&digest_length) {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let (fact_length,scalar_length): (i64,i64) = connection.query_row("SELECT length(canonical_body),max(length(CAST(body_digest AS BLOB)),length(CAST(incarnation AS BLOB))) FROM facts WHERE sequence=?1",[sequence],|r|Ok((r.get(0)?,r.get(1)?))).map_err(db_error)?;
    if fact_length != length || scalar_length > 256 {
        return Err(Error("CORRUPT_STORE"));
    }
    let (bytes, digest): (Vec<u8>, String) = connection
        .query_row(
            "SELECT body,body_digest FROM source_capture_intents WHERE intent_id=?1",
            [intent],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(db_error)?;
    let (fact_bytes,fact_digest,incarnation,generation): (Vec<u8>,String,String,i64) = connection.query_row("SELECT canonical_body,body_digest,incarnation,owner_generation FROM facts WHERE sequence=?1 AND entity_id=?2 AND kind='SOURCE_CAPTURE_INTENDED'",params![sequence,intent],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).map_err(db_error)?;
    if bytes != fact_bytes || digest != fact_digest || digest != identity::blob_digest(&bytes) {
        return Err(Error("CORRUPT_STORE"));
    }
    let body = json::parse(&bytes, profile.limits).map_err(|_| Error("CORRUPT_STORE"))?;
    exact_fields(
        body.as_object().ok_or(Error("CORRUPT_STORE"))?,
        &[
            "intent_id",
            "record",
            "request_digest",
            "profile_id",
            "incarnation",
            "owner_generation",
            "committed_sequence",
        ],
    )
    .map_err(|_| Error("CORRUPT_STORE"))?;
    source::validate_snapshot(&body["record"], profile.limits)
        .map_err(|_| Error("CORRUPT_STORE"))?;
    let current = stamp(connection)?;
    let head: i64 = connection
        .query_row(
            "SELECT last_sequence FROM workspace_header WHERE singleton=1",
            [],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    let seq = sequence.to_string();
    let gen_text = generation.to_string();
    if sequence < 1
        || sequence > head
        || generation < 1
        || canonical(&body, profile)? != bytes
        || body["intent_id"] != intent
        || body["profile_id"] != profile.profile_id
        || body["incarnation"] != incarnation
        || incarnation != current.incarnation
        || generation > current.generation
        || body["owner_generation"].as_str() != Some(gen_text.as_str())
        || body["committed_sequence"].as_str() != Some(seq.as_str())
        || body["request_digest"] != request(&body["record"], profile)?
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let terminal: Option<bool> = connection.query_row("SELECT operation='register_source_snapshot' AND request_digest=?2 AND committed_sequence>?3 FROM intents WHERE intent_id=?1",params![intent,body["request_digest"].as_str(),sequence],|r|r.get(0)).optional().map_err(db_error)?;
    if terminal == Some(false) {
        return Err(Error("CORRUPT_STORE"));
    }
    if body["request_digest"] != expected {
        return Err(Error("INTENT_COLLISION"));
    }
    Ok(Some(body))
}

/// Authenticate committed capture roots independently of the records catalogue.
/// The caller owns the copied-cut read operation; this opens no new allowance.
/// The collector has authenticated all physical row digests in this immutable cut.
pub(super) fn verify_backup_registrations(
    c: &Connection,
    p: &OperationalProfile,
    cut: i64,
) -> Result<(), Error> {
    let owner = stamp(c)?;
    // This anti-join checks EVERY physical version before selecting native
    // facts. The PK (name, version, key, birth) then makes the fact-side exact
    // body comparison below a proof of this row, not some other projection.
    let orphan: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM read_projection_versions v LEFT JOIN facts birth ON birth.sequence=v.valid_from WHERE v.projection_name='metadata' AND (v.entity_key LIKE 'source_snapshot:%' OR (v.entity_key!='workspace' AND birth.kind='SOURCE_SNAPSHOT_REGISTERED')) AND (v.projection_version!='1' OR v.tombstone!=0 OR birth.kind IS NOT 'SOURCE_SNAPSHOT_REGISTERED' OR birth.entity_id IS NOT v.entity_key OR v.valid_to IS NOT (SELECT min(f.sequence) FROM facts f WHERE f.kind='SOURCE_SNAPSHOT_REGISTERED' AND f.entity_id=v.entity_key AND f.sequence>v.valid_from AND f.sequence<=?1)))", [cut], |r| r.get(0)).map_err(db_error)?;
    if orphan {
        return Err(Error("CORRUPT_STORE"));
    }
    let orphan_receipt: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM intents i WHERE i.operation='register_source_snapshot' AND NOT EXISTS(SELECT 1 FROM facts f WHERE f.sequence=i.committed_sequence AND f.kind='SOURCE_SNAPSHOT_REGISTERED'))", [], |r| r.get(0)).map_err(db_error)?;
    if orphan_receipt {
        return Err(Error("CORRUPT_STORE"));
    }
    // Each physical receipt joins its owning fact without DISTINCT or sequence
    // collapse. LEFT JOIN also retains facts with missing/wrong-operation receipts.
    let mut statement = c.prepare("SELECT f.sequence,i.intent_id,i.operation IS NOT NULL FROM facts f LEFT JOIN intents i ON i.committed_sequence=f.sequence AND i.operation='register_source_snapshot' WHERE f.kind='SOURCE_SNAPSHOT_REGISTERED' ORDER BY f.sequence").map_err(db_error)?;
    let mut rows = statement.query([]).map_err(db_error)?;
    while let Some(root) = rows.next().map_err(db_error)? {
        read_operation::step(c, 1)?;
        let sequence: i64 = root.get(0).map_err(db_error)?;
        if !(1..=cut).contains(&sequence) {
            return Err(Error("CORRUPT_STORE"));
        }
        let mut fact_query = c.prepare("SELECT entity_id FROM facts WHERE sequence=?1 AND kind='SOURCE_SNAPSHOT_REGISTERED'").map_err(db_error)?;
        let mut fact_rows = fact_query.query([sequence]).map_err(db_error)?;
        let row = fact_rows
            .next()
            .map_err(db_error)?
            .ok_or(Error("CORRUPT_STORE"))?;
        let id = row
            .get_ref(0)
            .map_err(db_error)?
            .as_str()
            .map_err(|_| Error("CORRUPT_STORE"))?;
        if id.len() > 256 {
            return Err(Error("CORRUPT_STORE"));
        }
        let fact = file_outputs::read_fact(c, p, sequence, "SOURCE_SNAPSHOT_REGISTERED", id)?;
        let intent = fact["intent_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        if root.get::<_, bool>(2).map_err(db_error)? {
            let actual = root
                .get_ref(1)
                .map_err(db_error)?
                .as_str()
                .map_err(|_| Error("CORRUPT_STORE"))?;
            if actual.len() > 256 || actual != intent {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        let record =
            context_records::read(c, p, &owner, cut, id, context_records::Kind::SourceSnapshot)?;
        let receipt = lookup_registration_receipt(
            c,
            intent,
            request(&record, p),
            "register_source_snapshot",
            sequence,
            p,
        )?;
        if receipt != fact || fact["record_id"] != id {
            return Err(Error("CORRUPT_STORE"));
        }
        let mut projection = c.prepare("SELECT body,body_digest FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?1 AND valid_from=?2 AND tombstone=0").map_err(db_error)?;
        let mut versions = projection.query(params![id, sequence]).map_err(db_error)?;
        let version = versions
            .next()
            .map_err(db_error)?
            .ok_or(Error("CORRUPT_STORE"))?;
        let body = version
            .get_ref(0)
            .map_err(db_error)?
            .as_blob()
            .map_err(|_| Error("CORRUPT_STORE"))?;
        let digest = version
            .get_ref(1)
            .map_err(db_error)?
            .as_str()
            .map_err(|_| Error("CORRUPT_STORE"))?;
        if body.len() > p.limits.bytes || digest.len() != 71 {
            return Err(Error("CORRUPT_STORE"));
        }
        // Borrow the exact PK row. Canonical comparison retains no second body;
        // its existing encoder bounds cover traversal/sorting scratch.
        // collect_inner has already authenticated every physical body's digest
        // in this immutable copied cut. Equality binds that very body here.
        if !identity::canonical_matches(&record, body, p.limits)? {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    Ok(())
}

pub struct PreparedSourceCapture<'a, 'p> {
    store: &'a mut Store<'p>,
    expected: OwnerStamp,
    intent: String,
    capture: CapturedSource,
    installed: bool,
}
impl PreparedSourceCapture<'_, '_> {
    pub fn install(&mut self) -> Result<(), Error> {
        // Filesystem phase after durable SOURCE_CAPTURE_INTENDED. Failure keeps
        // the intent/partial bytes; source staging is never silently discarded.
        self.store._owner.verify(&self.store.root)?;
        if stamp(&self.store.connection)? != self.expected {
            return Err(Error("STALE_OWNER"));
        }
        let reserve = self
            .store
            .profile
            .limit("transaction_batch_bytes")?
            .checked_mul(64)
            .and_then(|n| n.checked_add(self.capture.bytes().len()))
            .and_then(|n| n.checked_add(4096))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        self.store.root.filesystem(reserve)?;
        self.store
            .root
            .install_source(&filename(self.capture.record())?, self.capture.bytes())?;
        self.installed = true;
        Ok(())
    }
    pub fn commit(self) -> Result<Value, Error> {
        // Terminal reference phase: shared context registration revalidates the
        // installed bytes and atomically writes record/fact/receipt/projections.
        if !self.installed {
            return Err(Error("SOURCE_NOT_INSTALLED"));
        }
        let receipt = self.store.register_context_record(
            &self.expected,
            &self.intent,
            self.capture.record(),
            "source_snapshot",
        )?;
        Ok(object!({"record":self.capture.record(),"receipt":receipt}))
    }
}

impl<'p> Store<'p> {
    pub fn prepare_source_capture(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        capture: CapturedSource,
    ) -> Result<PreparedSourceCapture<'_, 'p>, Error> {
        // Prevalidate first; successful preparation itself commits an intent.
        // This is deliberately not a side-effect-free constructor or authority
        // to run Python. Install and terminal registration remain separate steps.
        valid_intent(intent)?;
        self._owner.verify(&self.root)?;
        if expected != &self.stamp || stamp(&self.connection)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        if capture.bytes().len() > source_capture_budget(self.profile)? {
            return Err(Error("RESOURCE_LIMIT"));
        }
        source::validate_snapshot(capture.record(), self.profile.limits)?;
        let digest = request(capture.record(), self.profile)?;
        let prior = check_intent(&self.connection, intent, &digest, self.profile)?;
        if prior
            .as_ref()
            .is_some_and(|body| &body["record"] != capture.record())
        {
            return Err(Error("IDENTITY_COLLISION"));
        }
        let terminal = lookup(&self.connection, intent, &digest, self.profile)?;
        self.validate_existing_source(
            capture.record()["record_id"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?,
            context_records::Kind::SourceSnapshot,
        )?;
        if prior.is_none() {
            if terminal.is_some() {
                return Err(Error("CORRUPT_STORE"));
            }
            admit_write(&self.root, &self.connection, self.profile)?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(db_error)?;
            if stamp(&tx)? != self.stamp {
                return Err(Error("STALE_OWNER"));
            }
            let head: i64 = tx
                .query_row(
                    "SELECT last_sequence FROM workspace_header WHERE singleton=1",
                    [],
                    |r| r.get(0),
                )
                .map_err(db_error)?;
            let next = head.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
            let body = object!({"intent_id":intent,"record":capture.record(),"request_digest":digest,"profile_id":self.profile.profile_id,
                "incarnation":self.stamp.incarnation,"owner_generation":self.stamp.generation.to_string(),"committed_sequence":next.to_string()});
            let bytes = write_canonical(&body, self.profile)?;
            let mut next_state = state(&tx)?;
            next_state["last_sequence"] = next.to_string().into();
            if bytes
                .len()
                .checked_mul(3)
                .and_then(|n| n.checked_add(canonical(&next_state, self.profile).ok()?.len()))
                .ok_or(Error("RESOURCE_LIMIT"))?
                > self.profile.limit("transaction_batch_bytes")?
            {
                return Err(Error("RESOURCE_LIMIT"));
            }
            fact(
                &tx,
                next,
                &self.stamp,
                intent,
                "SOURCE_CAPTURE_INTENDED",
                &body,
                self.profile,
            )?;
            tx.execute(
                "INSERT INTO source_capture_intents VALUES(?1,?2,?3,?4)",
                params![intent, bytes, identity::blob_digest(&bytes), next],
            )
            .map_err(db_error)?;
            tx.execute(
                "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1",
                [next],
            )
            .map_err(db_error)?;
            projection(&tx, intent, next, &body, self.profile)?;
            projection(&tx, "workspace", next, &next_state, self.profile)?;
            tx.commit().map_err(db_error)?;
        }
        Ok(PreparedSourceCapture {
            store: self,
            expected: expected.clone(),
            intent: intent.to_owned(),
            capture,
            installed: false,
        })
    }

    pub fn register_source_map(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        record: &Value,
    ) -> Result<Value, Error> {
        self.register_context_record(expected, intent, record, "source_map")
    }
    pub(super) fn validate_existing_source(
        &self,
        id: &str,
        kind: context_records::Kind,
    ) -> Result<(), Error> {
        let exists: bool = self
            .connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM records WHERE record_id=?1)",
                [id],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        if exists {
            let cut = self
                .connection
                .query_row(
                    "SELECT last_sequence FROM workspace_header WHERE singleton=1",
                    [],
                    |r| r.get(0),
                )
                .map_err(db_error)?;
            let record =
                context_records::read(&self.connection, self.profile, &self.stamp, cut, id, kind)?;
            match kind {
                context_records::Kind::SourceSnapshot => {
                    read_bytes(
                        &self.root,
                        record.into_owned(&self.connection)?,
                        self.profile,
                        self.profile.limit("source_bytes")?,
                    )?;
                }
                context_records::Kind::SourceMap => {
                    self.validate_source_map_bindings(&record)?;
                }
                _ => return Err(Error("UNSUPPORTED_RECORD")),
            }
        }
        Ok(())
    }
    pub(super) fn validate_source_snapshot_bytes(&self, record: &Value) -> Result<(), Error> {
        read_bytes(
            &self.root,
            record.clone(),
            self.profile,
            self.profile.limit("source_bytes")?,
        )?;
        Ok(())
    }
    pub(super) fn validate_source_map_bindings(&self, record: &Value) -> Result<(), Error> {
        let cut = self
            .connection
            .query_row(
                "SELECT last_sequence FROM workspace_header WHERE singleton=1",
                [],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        map_sources(
            &self.connection,
            &self.root,
            self.profile,
            &self.stamp,
            cut,
            record,
        )?;
        Ok(())
    }
}

pub(super) fn read_bytes(
    root: &Root,
    record: Value,
    profile: &OperationalProfile,
    maximum: usize,
) -> Result<CapturedSource, Error> {
    source::validate_snapshot(&record, profile.limits).map_err(|_| Error("CORRUPT_STORE"))?;
    let size = flow_model::worker::unsigned(
        record["payload"]["byte_count"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )?;
    if size > maximum as u64 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let bytes = root
        .read(&filename(&record)?, maximum)?
        .ok_or(Error("SOURCE_BYTES_UNAVAILABLE"))?;
    CapturedSource::from_retained(
        record,
        bytes,
        profile.limits,
        profile.limit("source_bytes")?,
    )
}
pub(super) fn map_sources(
    connection: &Connection,
    root: &Root,
    profile: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    record: &Value,
) -> Result<Vec<CapturedSource>, Error> {
    source::validate_map(record, profile.limits)?;
    let mut remaining = source_capture_budget(profile)?;
    let mut metadata_remaining = profile.query_bytes;
    let mut captures = Vec::new();
    if record["payload"]["source_snapshot_ids"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?
        .len()
        > profile.query_rows
    {
        return Err(Error("RESOURCE_LIMIT"));
    }
    for id in record["payload"]["source_snapshot_ids"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?
    {
        let snapshot = context_records::read(
            connection,
            profile,
            owner,
            cut,
            id.as_str().ok_or(Error("INVALID_RECORD"))?,
            context_records::Kind::SourceSnapshot,
        )?;
        let capture = read_bytes(root, snapshot.into_owned(connection)?, profile, remaining)?;
        metadata_remaining = metadata_remaining
            .checked_sub(identity::canonical(capture.record(), profile.limits)?.len())
            .ok_or(Error("RESOURCE_LIMIT"))?;
        remaining = remaining
            .checked_sub(capture.bytes().len())
            .ok_or(Error("RESOURCE_LIMIT"))?;
        captures.push(capture);
    }
    source::validate_map_bytes(
        record,
        &captures,
        profile.limits,
        profile.limit("source_bytes")?,
    )?;
    Ok(captures)
}

impl Snapshot<'_> {
    pub fn inspect_source_map(&self, id: &str, definition_id: &str) -> Result<Value, Error> {
        let operation = self.read_operation()?;
        let result = self
            .context_inspection()
            .inspect_source_map(id, definition_id);
        operation.finish(&self.connection, result)
    }
}

impl ContextInspection<'_> {
    pub(super) fn inspect_source_map(&self, id: &str, definition_id: &str) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.inspect_source_map_inner(id, definition_id);
        operation.finish(self.connection, result)
    }

    fn inspect_source_map_inner(&self, id: &str, definition_id: &str) -> Result<Value, Error> {
        let summary = self.summary_fields()?;
        let owner = OwnerStamp {
            incarnation: summary["incarnation"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?
                .to_owned(),
            generation: summary["generation"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .ok_or(Error("CORRUPT_STORE"))?,
        };
        let record = context_records::read(
            self.connection,
            self.profile,
            &owner,
            self.cut,
            id,
            context_records::Kind::SourceMap,
        )?;
        let captures = map_sources(
            self.connection,
            self._root,
            self.profile,
            &owner,
            self.cut,
            &record,
        )?;
        let definition = context_records::read(
            self.connection,
            self.profile,
            &owner,
            self.cut,
            definition_id,
            context_records::Kind::Definition,
        )?;
        for entry in record["payload"]["entries"]
            .as_array()
            .ok_or(Error("INVALID_RECORD"))?
        {
            if definition["payload"]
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
        let report = object!({"source_map_id":id,"definition_id":definition_id,"read_cut":self.cut.to_string(),
            "source_snapshots":captures.iter().map(|c|c.record()).collect::<Vec<_>>(),"retained_bytes_verified":true,
            "semantic_pointers_resolve":true,"semantic_mapping_verified":false,"line_column_verified":false,
            "capture_policy_authorized":false,"expansion_trace_verified":false});
        read_operation::response(self.profile, &report)?;
        Ok(report)
    }
}

#[cfg(test)]
#[path = "source_capture_phase_tests.rs"]
mod phase_tests;
