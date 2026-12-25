//! Fenced opaque argv output intents and atomic result/availability facts.
use super::*;
use flow_model::{file_output, worker};

#[cfg(test)]
#[path = "file_outputs_fact_read_tests.rs"]
mod fact_read_tests;

pub struct FileOutputIntent {
    request: Value,
    owner: OwnerStamp,
}
struct Bound {
    request: Value,
    initial: Value,
    terminal: Option<Value>,
}
type OutputSizes = (i64, i64, i64, Option<i64>, Option<i64>, Option<i64>);
const INITIAL: &[&str] = &[
    "producer_file_size_limit_bytes",
    "intent_id",
    "request",
    "request_digest",
    "profile_id",
    "incarnation",
    "owner_generation",
    "committed_sequence",
];
const TERMINAL: &[&str] = &[
    "producer_file_size_limit_bytes",
    "intent_id",
    "request_digest",
    "launch_id",
    "output_name",
    "result",
    "availability",
    "availability_sequence",
    "process_receipt",
    "output_commit",
    "checks",
    "publication",
    "workflow_lineage",
    "reuse_eligibility",
    "incarnation",
    "owner_generation",
    "profile_id",
    "committed_sequence",
];

fn cap(profile: &OperationalProfile) -> usize {
    profile.limits.bytes
}
fn bounded(length: i64, maximum: usize) -> Result<(), Error> {
    if length < 0 || length as u64 > maximum as u64 {
        Err(Error("RESOURCE_LIMIT"))
    } else {
        Ok(())
    }
}
#[cfg(test)]
thread_local! {
    static FACT_PARSES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static FACT_FETCHES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static FACT_ADMISSION_PROBE: std::cell::Cell<Option<FactAdmissionProbe>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
#[derive(Clone, Copy)]
pub(super) struct FactAdmissionProbe {
    sequence: i64,
    pub(super) before_fetch: Option<(usize, usize)>,
}

#[cfg(test)]
pub(super) fn observe_fact_admission(sequence: i64) {
    assert!(
        FACT_ADMISSION_PROBE
            .replace(Some(FactAdmissionProbe {
                sequence,
                before_fetch: None,
            }))
            .is_none()
    );
}

#[cfg(test)]
pub(super) fn take_fact_admission() -> FactAdmissionProbe {
    FACT_ADMISSION_PROBE
        .take()
        .expect("fact admission probe armed")
}

#[cfg(test)]
pub(super) fn take_fact_parse_count() -> usize {
    FACT_PARSES.with(std::cell::Cell::take)
}

#[cfg(test)]
pub(super) fn take_fact_fetch_count() -> usize {
    FACT_FETCHES.with(std::cell::Cell::take)
}

pub(super) fn read_fact(
    connection: &Connection,
    profile: &OperationalProfile,
    sequence: i64,
    kind: &str,
    id: &str,
) -> Result<Value, Error> {
    let (raw, generation, incarnation) = read_fact_bytes(connection, profile, sequence, kind, id)?;
    let value = read_operation::native_phase(connection, || {
        note_fact_parse();
        let parsed = match kind {
            "WORKFLOW_EXPANSION_CHILD_ALLOCATED" | "WORKFLOW_EXPANSION_CHILD_SLOT_ALLOCATED" => {
                json::parse_with_object_member(&raw, profile.limits, "child")
            }
            _ => json::parse(&raw, profile.limits),
        };
        parsed.map_err(|_| Error("CORRUPT_STORE"))
    })?;
    if read_operation::native_phase(connection, || canonical(&value, profile))? != raw {
        return Err(Error("CORRUPT_STORE"));
    }
    check_fact_metadata(json::FieldRead::Value(&value), generation, incarnation)?;
    Ok(value)
}

/// Scoped canonical DATA admission, not slot/record/producer authority. The raw
/// owner remains local; consumers must perform their independent native proofs.
pub(super) fn with_fact_read<T>(
    connection: &Connection,
    profile: &OperationalProfile,
    sequence: i64,
    kind: &str,
    id: &str,
    consume: impl FnOnce(flow_model::json::FieldRead<'_>, &[u8]) -> Result<T, Error>,
) -> Result<T, Error> {
    let (raw, generation, incarnation) = read_fact_bytes(connection, profile, sequence, kind, id)?;
    read_operation::native_phase(connection, || {
        note_fact_parse();
        let admitted = match kind {
            "WORKFLOW_EXPANSION_CHILD_ALLOCATED" | "WORKFLOW_EXPANSION_CHILD_SLOT_ALLOCATED" => {
                json::validate_with_object_member(&raw, profile.limits, "child")
            }
            _ => json::validate(&raw, profile.limits),
        };
        admitted.map_err(|_| Error("CORRUPT_STORE"))
    })?;
    let value = read_operation::native_phase(connection, || {
        // At these SAME SOURCE limits, structural admission already checked
        // nodes, depth and structural integers. Canonical encoding cannot expand
        // the admitted input bytes. Thus a canonical limit failure is unreachable
        // here; preserve such errors and the native pre/post checks nevertheless.
        // Only noncanonical bytes replace the old encoded-byte inequality error.
        json::FieldRead::canonical(&raw, profile.limits).map_err(|error| match error {
            Error("NON_CANONICAL_JSON") => Error("CORRUPT_STORE"),
            other => other,
        })
    })?;
    check_fact_metadata(value, generation, incarnation)?;
    // Deliberately outside native_phase: preserve the caller's original SQL,
    // work and deadline boundaries instead of checkpointing the whole consumer.
    consume(value, &raw)
}

fn check_fact_metadata(
    value: json::FieldRead<'_>,
    generation: i64,
    incarnation: String,
) -> Result<(), Error> {
    if let Some(owner) = value.member("owner_generation")?
        && !owner.equals_value(&Value::String(generation.to_string()))?
    {
        return Err(Error("CORRUPT_STORE"));
    }
    if let Some(actual) = value.member("incarnation")?
        && !actual.equals_value(&Value::String(incarnation))?
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

pub(super) fn note_fact_parse() {
    #[cfg(test)]
    FACT_PARSES.with(|count| count.set(count.get() + 1));
}

// Bytes are digest-checked receipt data, not native allocation authority.
pub(super) fn read_fact_bytes(
    connection: &Connection,
    profile: &OperationalProfile,
    sequence: i64,
    kind: &str,
    id: &str,
) -> Result<(Vec<u8>, i64, String), Error> {
    read_fact_bytes_inner(connection, sequence, kind, id, 0..=cap(profile))
}

/// A narrower fact bound must cover the same SQL snapshot as its body fetch.
pub(super) fn read_bounded_fact_bytes(
    connection: &Connection,
    profile: &OperationalProfile,
    sequence: i64,
    kind: &str,
    id: &str,
    maximum: usize,
) -> Result<(Vec<u8>, i64, String), Error> {
    if connection.is_autocommit() {
        return Err(Error("INVALID_READ_OPERATION"));
    }
    read_fact_bytes_inner(
        connection,
        sequence,
        kind,
        id,
        1..=maximum.min(cap(profile)),
    )
}

fn read_fact_bytes_inner(
    connection: &Connection,
    sequence: i64,
    kind: &str,
    id: &str,
    sizes: std::ops::RangeInclusive<usize>,
) -> Result<(Vec<u8>, i64, String), Error> {
    let (length,digest_length):(i64,i64)=connection.query_row("SELECT length(canonical_body),length(CAST(body_digest AS BLOB)) FROM facts WHERE sequence=?1 AND kind=?2 AND entity_id=?3",params![sequence,kind,id],|r|Ok((r.get(0)?,r.get(1)?))).map_err(db_error)?;
    let length = usize::try_from(length).map_err(|_| Error("RESOURCE_LIMIT"))?;
    if !sizes.contains(&length) {
        return Err(Error("RESOURCE_LIMIT"));
    }
    if digest_length != 71 {
        return Err(Error("CORRUPT_STORE"));
    }
    // Raw bytes, parsed/canonical trees and the caller's native fact envelope
    // join any later observation invocation before either can allocate more.
    #[cfg(test)]
    if let Some(mut probe) = FACT_ADMISSION_PROBE.get()
        && sequence == probe.sequence
        && probe.before_fetch.is_none()
    {
        probe.before_fetch = Some((
            read_operation::observation_memory_remaining(connection),
            FACT_FETCHES.get(),
        ));
        FACT_ADMISSION_PROBE.set(Some(probe));
    }
    read_operation::native_owned_memory(
        connection,
        length
            .checked_mul(128)
            .and_then(|n| n.checked_add(4096))
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    #[cfg(test)]
    FACT_FETCHES.with(|count| count.set(count.get() + 1));
    let (raw,digest,generation,incarnation):(Vec<u8>,String,i64,String)=connection.query_row("SELECT f.canonical_body,f.body_digest,f.owner_generation,f.incarnation FROM facts f JOIN workspace_header w ON w.singleton=1 WHERE f.sequence=?1 AND f.incarnation=w.incarnation AND length(CAST(f.incarnation AS BLOB))<=256 AND f.owner_generation BETWEEN 1 AND w.generation",[sequence],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).map_err(db_error)?;
    if read_operation::native_phase(connection, || Ok(identity::blob_digest(&raw)))? != digest {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok((raw, generation, incarnation))
}
fn result_row(
    connection: &Connection,
    profile: &OperationalProfile,
    result: &Value,
    cut: i64,
) -> Result<(), Error> {
    let id = result["record_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
    let (length,digest_length,created):(i64,i64,i64)=connection.query_row("SELECT length(canonical_body),length(CAST(body_digest AS BLOB)),created_sequence FROM records WHERE record_id=?1",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).map_err(db_error)?;
    bounded(length, cap(profile))?;
    if digest_length != 71 {
        return Err(Error("CORRUPT_STORE"));
    }
    let bytes = canonical(result, profile)?;
    let valid:bool=connection.query_row("SELECT domain='result' AND format_major=1 AND canonical_body=?2 AND body_digest=?3 AND created_sequence<=?4 FROM records WHERE record_id=?1",
        params![id,bytes,identity::blob_digest(&bytes),cut],|r|r.get(0)).map_err(db_error)?;
    if !valid {
        return Err(Error("CORRUPT_STORE"));
    }
    let expected = object!({"result_id":id,"blob_digest":result["payload"]["blob_digest"],"byte_count":result["payload"]["byte_count"],"status":"AVAILABLE_VERIFIED"});
    if read_fact(connection, profile, created, "BLOB_AVAILABLE_VERIFIED", id)? != expected {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}
fn load(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
    cut: i64,
) -> Result<Option<Bound>, Error> {
    valid_intent(id)?;
    let fact_sequence:Option<i64>=connection.query_row("SELECT sequence FROM facts WHERE entity_id=?1 AND kind='FILE_OUTPUT_INTENDED' AND sequence<=?2 ORDER BY sequence DESC LIMIT 1",params![id,cut],|r|r.get(0)).optional().map_err(db_error)?;
    let sizes:Option<OutputSizes>=connection.query_row("SELECT length(request),length(CAST(request_digest AS BLOB)),intent_sequence,length(terminal_body),length(CAST(terminal_digest AS BLOB)),terminal_sequence FROM file_outputs WHERE intent_id=?1",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).optional().map_err(db_error)?;
    let Some((
        length,
        digest_length,
        sequence,
        terminal_length,
        terminal_digest_length,
        terminal_sequence,
    )) = sizes
    else {
        if fact_sequence.is_some() {
            return Err(Error("CORRUPT_STORE"));
        }
        return Ok(None);
    };
    if sequence > cut {
        if fact_sequence.is_some() {
            return Err(Error("CORRUPT_STORE"));
        }
        return Ok(None);
    }
    if fact_sequence != Some(sequence) || digest_length != 71 {
        return Err(Error("CORRUPT_STORE"));
    }
    bounded(length, cap(profile))?;
    let (raw, digest): (Vec<u8>, String) = connection
        .query_row(
            "SELECT request,request_digest FROM file_outputs WHERE intent_id=?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(db_error)?;
    let request = json::parse(&raw, profile.limits).map_err(|_| Error("CORRUPT_STORE"))?;
    file_output::validate(&request, profile.limits).map_err(|_| Error("CORRUPT_STORE"))?;
    if canonical(&request, profile)? != raw
        || identity::blob_digest(&raw) != digest
        || request["intent_id"] != id
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let initial = read_fact(connection, profile, sequence, "FILE_OUTPUT_INTENDED", id)?;
    exact_fields(initial.as_object().ok_or(Error("CORRUPT_STORE"))?, INITIAL)
        .map_err(|_| Error("CORRUPT_STORE"))?;
    if initial["request"] != request
        || initial["producer_file_size_limit_bytes"] != request["expected_bytes"]
        || initial["intent_id"] != id
        || initial["request_digest"] != digest
        || initial["profile_id"] != profile.profile_id
        || initial["committed_sequence"].as_str() != Some(sequence.to_string().as_str())
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let encoded = canonical(&initial, profile)?;
    let valid:bool=connection.query_row("SELECT i.operation='prepare_file_output' AND i.request_digest=?2 AND i.receipt_body=?3 AND i.receipt_digest=?4 AND i.committed_sequence=?5 AND i.incarnation=?6 AND o.launch_id=?7 FROM intents i JOIN file_outputs o ON o.intent_id=i.intent_id WHERE i.intent_id=?1",
        params![id,digest,encoded,identity::blob_digest(&encoded),sequence,initial["incarnation"].as_str(),request["launch_id"].as_str()],|r|r.get(0)).map_err(db_error)?;
    if !valid {
        return Err(Error("CORRUPT_STORE"));
    }
    let committed_at_cut:Option<i64>=connection.query_row("SELECT sequence FROM facts WHERE entity_id=?1 AND kind='FILE_OUTPUT_COMMITTED' AND sequence<=?2 ORDER BY sequence DESC LIMIT 1",params![id,cut],|r|r.get(0)).optional().map_err(db_error)?;
    let terminal = if let Some(terminal_sequence) =
        terminal_sequence.filter(|sequence| *sequence <= cut)
    {
        if committed_at_cut != Some(terminal_sequence) || terminal_digest_length != Some(71) {
            return Err(Error("CORRUPT_STORE"));
        }
        bounded(terminal_length.ok_or(Error("CORRUPT_STORE"))?, cap(profile))?;
        let terminal = read_fact(
            connection,
            profile,
            terminal_sequence,
            "FILE_OUTPUT_COMMITTED",
            id,
        )?;
        exact_fields(
            terminal.as_object().ok_or(Error("CORRUPT_STORE"))?,
            TERMINAL,
        )
        .map_err(|_| Error("CORRUPT_STORE"))?;
        let bytes = canonical(&terminal, profile)?;
        let matches:bool=connection.query_row("SELECT terminal_body=?2 AND terminal_digest=?3 FROM file_outputs WHERE intent_id=?1",params![id,bytes,identity::blob_digest(&bytes)],|r|r.get(0)).map_err(db_error)?;
        let count = worker::unsigned(
            request["expected_bytes"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
        )
        .map_err(|_| Error("CORRUPT_STORE"))?;
        let result = file_output::result(
            &request,
            request["expected_digest"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
            count,
            profile.limits,
        )
        .map_err(|_| Error("CORRUPT_STORE"))?;
        let availability = object!({"result_id":result["record_id"],"blob_digest":request["expected_digest"],"byte_count":request["expected_bytes"],"status":"AVAILABLE_VERIFIED"});
        let available_sequence = terminal_sequence
            .checked_sub(1)
            .ok_or(Error("CORRUPT_STORE"))?;
        if !matches
            || terminal["intent_id"] != id
            || terminal["request_digest"] != digest
            || terminal["launch_id"] != request["launch_id"]
            || terminal["output_name"] != request["output_name"]
            || terminal["producer_file_size_limit_bytes"] != request["expected_bytes"]
            || terminal["result"] != result
            || terminal["availability"] != availability
            || terminal["availability_sequence"].as_str()
                != Some(available_sequence.to_string().as_str())
            || terminal["committed_sequence"].as_str()
                != Some(terminal_sequence.to_string().as_str())
            || terminal["profile_id"] != profile.profile_id
            || terminal["incarnation"] != initial["incarnation"]
            || terminal["owner_generation"] != initial["owner_generation"]
            || terminal["output_commit"] != "COMMITTED"
            || terminal["checks"] != "NOT_RUN"
            || terminal["publication"] != "NOT_PUBLISHED"
            || terminal["workflow_lineage"] != "ARGV_LAUNCH_ONLY"
            || terminal["reuse_eligibility"] != "NOT_EVALUATED"
        {
            return Err(Error("CORRUPT_STORE"));
        }
        result_row(connection, profile, &result, available_sequence)?;
        let same_owner:bool=connection.query_row("SELECT a.owner_generation=c.owner_generation AND a.incarnation=c.incarnation FROM facts a JOIN facts c ON c.sequence=?2 WHERE a.sequence=?1",params![available_sequence,terminal_sequence],|r|r.get(0)).map_err(db_error)?;
        if !same_owner {
            return Err(Error("CORRUPT_STORE"));
        }
        if read_fact(
            connection,
            profile,
            available_sequence,
            "BLOB_AVAILABLE_VERIFIED",
            result["record_id"].as_str().ok_or(Error("CORRUPT_STORE"))?,
        )? != availability
        {
            return Err(Error("CORRUPT_STORE"));
        }
        launch::verify_terminal(connection, profile, &terminal["process_receipt"])?;
        if terminal["process_receipt"]["launch_id"] != request["launch_id"]
            || terminal["process_receipt"]["request_digest"] != request["launch_request_digest"]
            || terminal["process_receipt"]["owner_generation"] != initial["owner_generation"]
            || terminal["process_receipt"]["observed_exit"]["exit_code"] != 0
            || !terminal["process_receipt"]["observed_exit"]["signal"].is_null()
        {
            return Err(Error("CORRUPT_STORE"));
        }
        Some(terminal)
    } else {
        if committed_at_cut.is_some() {
            return Err(Error("CORRUPT_STORE"));
        }
        None
    };
    Ok(Some(Bound {
        request,
        initial,
        terminal,
    }))
}

pub(super) fn ensure_free(
    connection: &Connection,
    profile: &OperationalProfile,
) -> Result<(), Error> {
    let pending: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM file_outputs WHERE terminal_sequence IS NULL)",
            [],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    if pending {
        return Err(Error("OUTPUT_RECOVERY_REQUIRED"));
    }
    let head:Option<(i64,i64)>=connection.query_row("SELECT sequence,length(CAST(entity_id AS BLOB)) FROM facts WHERE kind='FILE_OUTPUT_INTENDED' ORDER BY sequence DESC LIMIT 1",[],|r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(db_error)?;
    if let Some((sequence, length)) = head {
        if !(1..=256).contains(&length) {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let id: String = connection
            .query_row(
                "SELECT entity_id FROM facts WHERE sequence=?1",
                [sequence],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        if load(connection, profile, &id, i64::MAX)?
            .and_then(|bound| bound.terminal)
            .is_none()
        {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    Ok(())
}

pub(super) fn quarantine_binding(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
) -> Result<(Value, Value), Error> {
    let bound = load(connection, profile, id, i64::MAX)?.ok_or(Error("OUTPUT_NOT_PENDING"))?;
    if bound.terminal.is_some() {
        return Err(Error("OUTPUT_NOT_PENDING"));
    }
    let launch = launch::read_body(
        connection,
        profile,
        bound.request["launch_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )?;
    if launch["state"] != "QUIESCENT" {
        return Err(Error("ARTIFACT_WRITERS_NOT_QUIESCENT"));
    }
    if bound.request["launch_request_digest"] != launch["request_digest"]
        || bound.initial["owner_generation"] != launch["owner_generation"]
        || bound.initial["incarnation"] != launch["incarnation"]
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let registration = stage_registration::load(connection, profile, &launch, i64::MAX)?
        .ok_or(Error("ARTIFACT_STAGE_UNREGISTERED"))?;
    Ok((registration, launch))
}

impl Store<'_> {
    pub fn file_output_receipt(&self, request: &Value) -> Result<Option<Value>, Error> {
        file_output::validate(request, self.profile.limits)?;
        let id = request["intent_id"]
            .as_str()
            .ok_or(Error("INVALID_OUTPUT_INTENT"))?;
        let Some(bound) = load(&self.connection, self.profile, id, i64::MAX)? else {
            return Ok(None);
        };
        if bound.request != *request {
            return Err(Error("INTENT_COLLISION"));
        }
        Ok(bound.terminal)
    }
    pub fn prepare_file_output(
        &mut self,
        launch: &LaunchIntent,
        request: &Value,
    ) -> Result<FileOutputIntent, Error> {
        self.artifact_owner()?;
        file_output::validate(request, self.profile.limits)?;
        let expected_bytes = worker::unsigned(
            request["expected_bytes"]
                .as_str()
                .ok_or(Error("INVALID_OUTPUT_INTENT"))?,
        )?;
        if launch.file_size_limit_bytes() != Some(expected_bytes) {
            return Err(Error("OUTPUT_FILE_LIMIT_REQUIRED"));
        }
        if worker::unsigned(
            request["expected_bytes"]
                .as_str()
                .ok_or(Error("INVALID_OUTPUT_INTENT"))?,
        )? > self.profile.limit("staging_bytes")? as u64
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let id = request["intent_id"]
            .as_str()
            .ok_or(Error("INVALID_OUTPUT_INTENT"))?;
        if let Some(bound) = load(&self.connection, self.profile, id, i64::MAX)? {
            if bound.request != *request {
                return Err(Error("INTENT_COLLISION"));
            }
            return Err(Error("OUTPUT_RECOVERY_REQUIRED"));
        }
        ensure_free(&self.connection, self.profile)?;
        if launch.owner_stamp() != &self.stamp || request["launch_id"] != launch.id() {
            return Err(Error("OUTPUT_BINDING_MISMATCH"));
        }
        let bytes = write_canonical(request, self.profile)?;
        let digest = identity::blob_digest(&bytes);
        admit_write(&self.root, &self.connection, self.profile)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if stamp(&tx)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let used: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM intents WHERE intent_id=?1)",
                [id],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        if used {
            return Err(Error("INTENT_COLLISION"));
        }
        let process = launch::read_body(&tx, self.profile, launch.id())?;
        if process["state"] != "INTENT"
            || process["request_digest"] != request["launch_request_digest"]
        {
            return Err(Error("OUTPUT_BINDING_MISMATCH"));
        }
        let mut current = state(&tx)?;
        let head = current["last_sequence"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        let next = head.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        let initial = object!({"producer_file_size_limit_bytes":expected_bytes.to_string(),"intent_id":id,"request":request,"request_digest":digest,"profile_id":self.profile.profile_id,
            "incarnation":self.stamp.incarnation,"owner_generation":self.stamp.generation.to_string(),"committed_sequence":next.to_string()});
        current["last_sequence"] = next.to_string().into();
        if bytes
            .len()
            .checked_mul(2)
            .and_then(|size| {
                size.checked_add(
                    write_canonical(&initial, self.profile)
                        .ok()?
                        .len()
                        .checked_mul(4)?,
                )
            })
            .and_then(|size| size.checked_add(canonical(&current, self.profile).ok()?.len()))
            .ok_or(Error("RESOURCE_LIMIT"))?
            > self.profile.limit("transaction_batch_bytes")?
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        fact(
            &tx,
            next,
            &self.stamp,
            id,
            "FILE_OUTPUT_INTENDED",
            &initial,
            self.profile,
        )?;
        receipt(
            &tx,
            Intent {
                id,
                operation: "prepare_file_output",
                request_digest: &digest,
            },
            &self.stamp.incarnation,
            next,
            &initial,
            self.profile,
        )?;
        tx.execute("INSERT INTO file_outputs(intent_id,launch_id,request,request_digest,intent_sequence) VALUES(?1,?2,?3,?4,?5)",params![id,launch.id(),bytes,digest,next]).map_err(db_error)?;
        tx.execute(
            "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1",
            [next],
        )
        .map_err(db_error)?;
        projection(&tx, id, next, &initial, self.profile)?;
        projection(&tx, "workspace", next, &current, self.profile)?;
        tx.commit().map_err(db_error)?;
        Ok(FileOutputIntent {
            request: request.clone(),
            owner: self.stamp.clone(),
        })
    }

    pub fn commit_file_output(
        &mut self,
        intent: FileOutputIntent,
        mut blob: InstalledBlob,
    ) -> Result<Value, Error> {
        self.artifact_owner()?;
        if intent.owner != self.stamp
            || blob.owner != self.stamp
            || intent.request["launch_id"] != blob.launch_id
        {
            return Err(Error("OUTPUT_BINDING_MISMATCH"));
        }
        let id = intent.request["intent_id"]
            .as_str()
            .ok_or(Error("INVALID_OUTPUT_INTENT"))?;
        let bound = load(&self.connection, self.profile, id, i64::MAX)?
            .ok_or(Error("INVALID_OUTPUT_INTENT"))?;
        if bound.request != intent.request {
            return Err(Error("OUTPUT_BINDING_MISMATCH"));
        }
        if bound.initial["owner_generation"].as_str()
            != Some(self.stamp.generation.to_string().as_str())
            || bound.initial["incarnation"] != self.stamp.incarnation
        {
            return Err(Error("OUTPUT_RECOVERY_REQUIRED"));
        }
        if let Some(prior) = bound.terminal {
            return Ok(prior);
        }
        self.verify_installed_blob(&mut blob)?;
        let result = file_output::result(
            &intent.request,
            &blob.digest,
            blob.count,
            self.profile.limits,
        )?;
        let result_id = result["record_id"]
            .as_str()
            .ok_or(Error("INVALID_RECORD"))?;
        let process = launch::read_body(&self.connection, self.profile, &blob.launch_id)?;
        launch::verify_terminal(&self.connection, self.profile, &process)?;
        if process["request_digest"] != intent.request["launch_request_digest"]
            || process["observed_exit"]["exit_code"] != 0
            || !process["observed_exit"]["signal"].is_null()
        {
            return Err(Error("OUTPUT_BINDING_MISMATCH"));
        }
        if self.profile.limit("transaction_batch_events")? < 2 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        admit_write(&self.root, &self.connection, self.profile)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if stamp(&tx)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let current_bound = load(&tx, self.profile, id, i64::MAX)?.ok_or(Error("CORRUPT_STORE"))?;
        if current_bound.request != intent.request || current_bound.terminal.is_some() {
            return Err(Error("CORRUPT_STORE"));
        }
        let mut current = state(&tx)?;
        let head = current["last_sequence"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        let available_sequence = head.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        let next = available_sequence
            .checked_add(1)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let availability = object!({"result_id":result_id,"blob_digest":blob.digest,"byte_count":blob.count.to_string(),"status":"AVAILABLE_VERIFIED"});
        let digest = identity::blob_digest(&canonical(&intent.request, self.profile)?);
        let body = object!({"producer_file_size_limit_bytes":intent.request["expected_bytes"],"intent_id":id,"request_digest":digest,"launch_id":blob.launch_id,"output_name":intent.request["output_name"],
            "result":result,"availability":availability,"availability_sequence":available_sequence.to_string(),"process_receipt":process,
            "output_commit":"COMMITTED","checks":"NOT_RUN","publication":"NOT_PUBLISHED","workflow_lineage":"ARGV_LAUNCH_ONLY","reuse_eligibility":"NOT_EVALUATED",
            "incarnation":self.stamp.incarnation,"owner_generation":self.stamp.generation.to_string(),"profile_id":self.profile.profile_id,"committed_sequence":next.to_string()});
        let encoded = write_canonical(&body, self.profile)?;
        current["last_sequence"] = next.to_string().into();
        let count = current["record_count"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        current["record_count"] = count
            .checked_add(1)
            .ok_or(Error("RESOURCE_LIMIT"))?
            .to_string()
            .into();
        let budget = encoded
            .len()
            .checked_mul(3)
            .and_then(|size| {
                size.checked_add(
                    canonical(&result, self.profile)
                        .ok()?
                        .len()
                        .checked_mul(2)?,
                )
            })
            .and_then(|size| {
                size.checked_add(
                    canonical(&availability, self.profile)
                        .ok()?
                        .len()
                        .checked_mul(2)?,
                )
            })
            .and_then(|size| size.checked_add(canonical(&current, self.profile).ok()?.len()))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if budget > self.profile.limit("transaction_batch_bytes")? {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let existing: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM records WHERE record_id=?1)",
                [result_id],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        if existing {
            result_row(&tx, self.profile, &result, head)?;
        }
        let added = insert_record(
            &tx,
            result_id,
            "result",
            &result,
            available_sequence,
            self.profile,
        )?;
        if !added {
            current["record_count"] = count.to_string().into();
        }
        fact(
            &tx,
            available_sequence,
            &self.stamp,
            result_id,
            "BLOB_AVAILABLE_VERIFIED",
            &availability,
            self.profile,
        )?;
        fact(
            &tx,
            next,
            &self.stamp,
            id,
            "FILE_OUTPUT_COMMITTED",
            &body,
            self.profile,
        )?;
        let changed=tx.execute("UPDATE file_outputs SET terminal_body=?2,terminal_digest=?3,terminal_sequence=?4 WHERE intent_id=?1 AND terminal_sequence IS NULL",
            params![id,encoded,identity::blob_digest(&encoded),next]).map_err(db_error)?;
        if changed != 1 {
            return Err(Error("CORRUPT_STORE"));
        }
        tx.execute(
            "UPDATE workspace_header SET last_sequence=?1,record_count=?2 WHERE singleton=1",
            params![
                next,
                current["record_count"]
                    .as_str()
                    .and_then(|s| s.parse::<i64>().ok())
                    .ok_or(Error("CORRUPT_STORE"))?
            ],
        )
        .map_err(db_error)?;
        projection(&tx, id, next, &body, self.profile)?;
        projection(&tx, "workspace", next, &current, self.profile)?;
        tx.commit().map_err(db_error)?;
        self.root.validate_database_files()?;
        Ok(body)
    }
}

impl Snapshot<'_> {
    /// Metadata is bound to this cut; file handles are current, unverified
    /// observations. Neither the report nor surviving paths grant recovery.
    pub fn pending_file_output(&self, id: &str) -> Result<Option<Value>, Error> {
        let deadline = self
            .opened_at
            .checked_add(std::time::Duration::from_millis(
                u64::try_from(self.profile.limit("reader_lifetime_ms")?)
                    .map_err(|_| Error("RESOURCE_LIMIT"))?,
            ))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if crate::deadline_clock::now() >= deadline {
            return Err(Error("ARTIFACT_DEADLINE"));
        }
        // Close the coherent metadata transaction before opening artifact files.
        let tx = self.connection.unchecked_transaction().map_err(db_error)?;
        let Some(bound) = load(&tx, self.profile, id, self.cut)? else {
            return Ok(None);
        };
        if bound.terminal.is_some() {
            return Ok(None);
        }
        let launch_id = bound.request["launch_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let (launch_body, sequence) = launch::read_body_at(&tx, self.profile, launch_id, self.cut)?;
        if launch_body["request_digest"] != bound.request["launch_request_digest"]
            || bound.initial["owner_generation"] != launch_body["owner_generation"]
            || bound.initial["incarnation"] != launch_body["incarnation"]
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let stage_registration =
            stage_registration::load(&tx, self.profile, &launch_body, self.cut)?;
        let quarantine = stage_quarantine::at_cut(&tx, self.profile, id, self.cut)?;
        tx.commit().map_err(db_error)?;
        let files = artifacts::pending_files(
            &self._root,
            bound.request["expected_digest"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
        )?;
        let stage_identity = match &stage_registration {
            None => "NO_REGISTRATION_AT_CUT",
            Some(binding) if !stage_registration::matches_root(&self._root, binding)? => {
                "ROOT_DIFFERS_FROM_REGISTRATION"
            }
            Some(_) if files["stage"]["state"] == "ABSENT" => "ABSENT",
            Some(binding)
                if files["stage"]["device"] == binding["device"]
                    && files["stage"]["inode"] == binding["inode"] =>
            {
                "MATCHES_REGISTRATION"
            }
            Some(_) => "DIFFERS_FROM_REGISTRATION",
        };
        if crate::deadline_clock::now() >= deadline {
            return Err(Error("ARTIFACT_DEADLINE"));
        }
        let report = object!({"intent_id":id,"launch_id":launch_id,"workspace_id":self.header["workspace_id"],"incarnation":self.header["incarnation"],"read_cut":self.cut.to_string(),
            "intent_sequence":bound.initial["committed_sequence"],"launch_sequence":sequence.to_string(),
            "launch_state":launch_body["state"],"expected_digest":bound.request["expected_digest"],
            "expected_bytes":bound.request["expected_bytes"],"output_commit":"NOT_COMMITTED",
            "metadata_scope":"AS_OF_READ_CUT","filesystem_scope":"CURRENT_NONATOMIC_HANDLE_OBSERVATIONS",
            "files":files,"stage_registration":stage_registration,"stage_identity":stage_identity,"quarantine":quarantine,
            "recovery_authority":"NONE","publication":"NOT_PUBLISHED","reuse_eligibility":"NOT_EVALUATED"});
        if canonical(&report, self.profile)?.len() > self.profile.limit("query_bytes")? {
            return Err(Error("RESOURCE_LIMIT"));
        }
        Ok(Some(report))
    }

    pub fn file_output_receipt(&self, id: &str) -> Result<Option<Value>, Error> {
        let window = u64::try_from(self.profile.limit("reader_lifetime_ms")?)
            .map_err(|_| Error("RESOURCE_LIMIT"))?;
        let deadline = self
            .opened_at
            .checked_add(std::time::Duration::from_millis(window))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if crate::deadline_clock::now() >= deadline {
            return Err(Error("ARTIFACT_DEADLINE"));
        }
        let Some(bound) = load(&self.connection, self.profile, id, self.cut)? else {
            return Ok(None);
        };
        let Some(terminal) = bound.terminal else {
            return Ok(None);
        };
        self.inspect_unreferenced_blob(
            terminal["result"]["payload"]["blob_digest"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
        )?;
        Ok(Some(terminal))
    }
}
