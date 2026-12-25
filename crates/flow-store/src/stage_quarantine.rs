//! Retention-only stage quarantine through the same fenced metadata owner.
use super::*;
use rustix::fs::{self, RenameFlags};
use std::{
    os::unix::fs::MetadataExt,
    time::{Duration, Instant},
};

const SOURCE: &str = "artifact.stage.pending";
const INTENDED: &str = "STAGE_QUARANTINE_INTENDED";
const RETAINED: &str = "STAGE_QUARANTINE_RETAINED";

struct Stored {
    initial: Value,
    terminal: Option<Value>,
}
struct Context<'p> {
    // Rust drops fields in declaration order. SQLite may checkpoint on close;
    // finish that work while both the content guard and owner are still held.
    connection: Connection,
    _guard: ContentGuard,
    owner: Owner,
    root: Root,
    profile: &'p OperationalProfile,
    stamp: OwnerStamp,
    initial: Value,
    file: File,
    moved: bool,
    deadline: Instant,
}
enum Work<'p> {
    Replay(Value),
    Pending(Box<Context<'p>>),
}
pub struct PreparedStageQuarantine<'p>(Work<'p>);
/// Retention completion authority cannot be reconstructed from a JSON receipt.
/// ```compile_fail
/// let _: flow_store::RetainedStageQuarantine<'static> = serde_json::from_str("{}").unwrap();
/// ```
pub struct RetainedStageQuarantine<'p>(Work<'p>);

fn request(value: &Value) -> Result<(), Error> {
    exact_fields(
        value
            .as_object()
            .ok_or(Error("INVALID_QUARANTINE_REQUEST"))?,
        &[
            "intent_id",
            "operation",
            "output_intent_id",
            "workspace_id",
            "incarnation",
            "registration_digest",
        ],
    )
    .map_err(|_| Error("INVALID_QUARANTINE_REQUEST"))?;
    for field in ["intent_id", "output_intent_id"] {
        valid_intent(
            value[field]
                .as_str()
                .ok_or(Error("INVALID_QUARANTINE_REQUEST"))?,
        )?;
    }
    for (field, domain) in [
        ("workspace_id", "workspace"),
        ("incarnation", "incarnation"),
    ] {
        if !value[field]
            .as_str()
            .is_some_and(|id| identity::is_event_id(domain, id))
        {
            return Err(Error("INVALID_QUARANTINE_REQUEST"));
        }
    }
    let digest = value["registration_digest"]
        .as_str()
        .ok_or(Error("INVALID_QUARANTINE_REQUEST"))?;
    if value["operation"] != "retain_pending_stage"
        || !digest.strip_prefix("sha256:").is_some_and(|s| {
            s.len() == 64
                && s.bytes()
                    .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
        })
    {
        return Err(Error("INVALID_QUARANTINE_REQUEST"));
    }
    Ok(())
}
fn destination(value: &Value) -> Result<String, Error> {
    let id = value["intent_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
    valid_intent(id)?;
    Ok(format!(
        "stage-quarantine-{}",
        id.strip_prefix("command:r128:")
            .ok_or(Error("CORRUPT_STORE"))?
    ))
}
fn file_state(file: &File) -> Result<Value, Error> {
    let m = file.metadata().map_err(|_| Error("ARTIFACT_IO"))?;
    if !m.is_file()
        || m.nlink() != 1
        || m.uid() != rustix::process::geteuid().as_raw()
        || m.mode() & 0o777 != 0o600
    {
        return Err(Error("UNSAFE_ARTIFACT"));
    }
    Ok(
        object!({"device":m.dev().to_string(),"inode":m.ino().to_string(),"byte_count":m.len().to_string(),
        "mtime_seconds":m.mtime().to_string(),"mtime_nanoseconds":m.mtime_nsec().to_string()}),
    )
}
fn load(
    connection: &Connection,
    profile: &OperationalProfile,
    value: &Value,
) -> Result<Option<Stored>, Error> {
    request(value)?;
    let id = value["intent_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
    let digest = identity::blob_digest(&canonical(value, profile)?);
    let lengths:Option<(i64,i64,i64,i64)>=connection.query_row(
        "SELECT length(CAST(operation AS BLOB)),length(CAST(request_digest AS BLOB)),length(receipt_body),length(CAST(receipt_digest AS BLOB)) FROM intents WHERE intent_id=?1",
        [id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional().map_err(db_error)?;
    let Some((operation_len, digest_len, body_len, receipt_digest_len)) = lengths else {
        let orphan: bool = connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM stage_quarantines WHERE intent_id=?1)",
                [id],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        if orphan {
            return Err(Error("CORRUPT_STORE"));
        }
        return Ok(None);
    };
    if operation_len > 256 || body_len < 0 || body_len as u64 > profile.limits.bytes as u64 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    if digest_len != 71 || receipt_digest_len != 71 {
        return Err(Error("CORRUPT_STORE"));
    }
    let (operation, prior): (String, String) = connection
        .query_row(
            "SELECT operation,request_digest FROM intents WHERE intent_id=?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(db_error)?;
    if operation != "retain_pending_stage" || prior != digest {
        return Err(Error("INTENT_COLLISION"));
    }
    let (initial_sequence,terminal_sequence):(i64,Option<i64>)=connection.query_row(
        "SELECT intended_sequence,terminal_sequence FROM stage_quarantines WHERE intent_id=?1 AND output_intent_id=?2",
        params![id,value["output_intent_id"].as_str()],|r|Ok((r.get(0)?,r.get(1)?))).map_err(db_error)?;
    let initial = file_outputs::read_fact(connection, profile, initial_sequence, INTENDED, id)?;
    exact_fields(
        initial.as_object().ok_or(Error("CORRUPT_STORE"))?,
        &[
            "request",
            "request_digest",
            "registration",
            "producer_receipt",
            "file",
            "source",
            "destination",
            "profile_id",
            "incarnation",
            "owner_generation",
            "committed_sequence",
        ],
    )
    .map_err(|_| Error("CORRUPT_STORE"))?;
    if initial["request"] != *value
        || initial["request_digest"] != digest
        || initial["source"] != SOURCE
        || initial["destination"] != destination(value)?
        || initial["profile_id"] != profile.profile_id
        || initial["incarnation"] != value["incarnation"]
        || initial["committed_sequence"].as_str() != Some(initial_sequence.to_string().as_str())
        || identity::blob_digest(&canonical(&initial["registration"], profile)?)
            != value["registration_digest"]
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let launch = launch::read_body(
        connection,
        profile,
        initial["registration"]["launch_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )?;
    if initial["producer_receipt"] != launch {
        return Err(Error("CORRUPT_STORE"));
    }
    producer_outcome(&initial["producer_receipt"])?;
    if stage_registration::load(connection, profile, &launch, i64::MAX)?.as_ref()
        != Some(&initial["registration"])
    {
        return Err(Error("CORRUPT_STORE"));
    }
    exact_fields(
        initial["file"].as_object().ok_or(Error("CORRUPT_STORE"))?,
        &[
            "device",
            "inode",
            "byte_count",
            "mtime_seconds",
            "mtime_nanoseconds",
        ],
    )
    .map_err(|_| Error("CORRUPT_STORE"))?;
    for name in ["device", "inode", "byte_count", "mtime_nanoseconds"] {
        flow_model::worker::unsigned(
            initial["file"][name]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
        )
        .map_err(|_| Error("CORRUPT_STORE"))?;
    }
    let seconds = initial["file"]["mtime_seconds"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let number = seconds.parse::<i64>().map_err(|_| Error("CORRUPT_STORE"))?;
    if seconds != number.to_string()
        || initial["file"]["device"] != initial["registration"]["device"]
        || initial["file"]["inode"] != initial["registration"]["inode"]
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let terminal = if let Some(sequence) = terminal_sequence {
        let body = file_outputs::read_fact(connection, profile, sequence, RETAINED, id)?;
        let mut expected = completion(
            &initial,
            profile,
            sequence,
            &OwnerStamp {
                incarnation: body["incarnation"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .to_owned(),
                generation: body["owner_generation"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .ok_or(Error("CORRUPT_STORE"))?,
            },
        )?;
        if body != expected || sequence <= initial_sequence {
            return Err(Error("CORRUPT_STORE"));
        }
        Some(std::mem::take(&mut expected))
    } else {
        None
    };
    let expected = terminal.as_ref().unwrap_or(&initial);
    let bytes = canonical(expected, profile)?;
    let same:bool=connection.query_row("SELECT receipt_body=?2 AND receipt_digest=?3 AND committed_sequence=?4 FROM intents WHERE intent_id=?1",
        params![id,bytes,identity::blob_digest(&bytes),terminal_sequence.unwrap_or(initial_sequence)],|r|r.get(0)).map_err(db_error)?;
    if !same {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(Some(Stored { initial, terminal }))
}
fn producer_outcome(receipt: &Value) -> Result<&'static str, Error> {
    if receipt["state"] != "QUIESCENT" {
        return Err(Error("CORRUPT_STORE"));
    }
    match (
        receipt["observed_exit"]["exit_code"].as_i64(),
        receipt["observed_exit"]["signal"].as_i64(),
    ) {
        (Some(0), None) => Ok("LOCAL_EXIT_ZERO"),
        (Some(_), None) => Ok("LOCAL_EXIT_NONZERO"),
        (None, Some(_)) => Ok("LOCAL_EXIT_SIGNAL"),
        _ => Err(Error("CORRUPT_STORE")),
    }
}

fn completion(
    initial: &Value,
    profile: &OperationalProfile,
    sequence: i64,
    owner: &OwnerStamp,
) -> Result<Value, Error> {
    Ok(
        object!({"intent_id":initial["request"]["intent_id"],"output_intent_id":initial["request"]["output_intent_id"],
        "request_digest":initial["request_digest"],"destination":initial["destination"],"registration_digest":initial["request"]["registration_digest"],
        "intended_sequence":initial["committed_sequence"],"status":"RETAINED_AT_COMMIT","output_commit":"NOT_COMMITTED",
        "publication":"NOT_PUBLISHED","reuse_eligibility":"NOT_EVALUATED","retention_observation":"HISTORICAL_NOT_CURRENT_VERIFICATION",
        "producer_receipt":initial["producer_receipt"],"producer_outcome":producer_outcome(&initial["producer_receipt"])?,
        "incarnation":owner.incarnation,"owner_generation":owner.generation.to_string(),"profile_id":profile.profile_id,"committed_sequence":sequence.to_string()}),
    )
}
fn advance(
    context: &mut Context<'_>,
    body: &Value,
    kind: &str,
    initial: bool,
) -> Result<(), Error> {
    context.check()?;
    admit_write(&context.root, &context.connection, context.profile)?;
    let tx = context
        .connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(db_error)?;
    if stamp(&tx)? != context.stamp {
        return Err(Error("STALE_OWNER"));
    }
    let mut current = state(&tx)?;
    let prior = current["last_sequence"]
        .as_str()
        .and_then(|s| s.parse::<i64>().ok())
        .ok_or(Error("CORRUPT_STORE"))?;
    let sequence = prior.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
    if body["committed_sequence"].as_str() != Some(sequence.to_string().as_str()) {
        return Err(Error("STALE_OWNER"));
    }
    current["last_sequence"] = sequence.to_string().into();
    let budget = write_canonical(body, context.profile)?
        .len()
        .checked_mul(4)
        .and_then(|n| n.checked_add(canonical(&current, context.profile).ok()?.len()))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if budget > context.profile.limit("transaction_batch_bytes")?
        || context.profile.limit("transaction_batch_events")? < 1
    {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let id = context.initial["request"]["intent_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    fact(
        &tx,
        sequence,
        &context.stamp,
        id,
        kind,
        body,
        context.profile,
    )?;
    if initial {
        receipt(
            &tx,
            Intent {
                id,
                operation: "retain_pending_stage",
                request_digest: body["request_digest"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
            },
            &context.stamp.incarnation,
            sequence,
            body,
            context.profile,
        )?;
        tx.execute(
            "INSERT INTO stage_quarantines VALUES(?1,?2,?3,NULL)",
            params![id, body["request"]["output_intent_id"].as_str(), sequence],
        )
        .map_err(db_error)?;
    } else {
        let bytes = canonical(body, context.profile)?;
        tx.execute("UPDATE intents SET receipt_body=?2,receipt_digest=?3,committed_sequence=?4 WHERE intent_id=?1",params![id,bytes,identity::blob_digest(&bytes),sequence]).map_err(db_error)?;
        let changed=tx.execute("UPDATE stage_quarantines SET terminal_sequence=?2 WHERE intent_id=?1 AND terminal_sequence IS NULL",params![id,sequence]).map_err(db_error)?;
        if changed != 1 {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    tx.execute(
        "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1",
        [sequence],
    )
    .map_err(db_error)?;
    projection(&tx, "workspace", sequence, &current, context.profile)?;
    tx.commit().map_err(db_error)?;
    context.root.validate_database_files()?;
    Ok(())
}
impl Context<'_> {
    fn check(&self) -> Result<(), Error> {
        if crate::deadline_clock::now() >= self.deadline {
            return Err(Error("ARTIFACT_DEADLINE"));
        }
        self.owner.verify(&self.root)?;
        self._guard.verify(&self.root)?;
        if stamp(&self.connection)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        if !stage_registration::matches_root(&self.root, &self.initial["registration"])? {
            return Err(Error("ARTIFACT_STAGE_BINDING"));
        }
        let (binding, producer_receipt) = file_outputs::quarantine_binding(
            &self.connection,
            self.profile,
            self.initial["request"]["output_intent_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
        )?;
        if binding != self.initial["registration"]
            || producer_receipt != self.initial["producer_receipt"]
        {
            return Err(Error("QUARANTINE_BINDING"));
        }
        Ok(())
    }
    fn check_file(&self) -> Result<(), Error> {
        if file_state(&self.file)? != self.initial["file"] {
            return Err(Error("QUARANTINE_STAGE_CHANGED"));
        }
        let name = if self.moved {
            self.initial["destination"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?
        } else {
            SOURCE
        };
        let named = self
            .root
            .open_file(name, false, false)?
            .ok_or(Error("QUARANTINE_STAGE_CHANGED"))?;
        if file_state(&named)? != self.initial["file"] {
            return Err(Error("QUARANTINE_STAGE_CHANGED"));
        }
        Ok(())
    }
}

pub fn prepare_stage_quarantine<'p>(
    path: &Path,
    profile: &'p OperationalProfile,
    value: &Value,
) -> Result<PreparedStageQuarantine<'p>, Error> {
    let started = Instant::now();
    admit(profile)?;
    request(value)?;
    let root = Root::open(path, false)?;
    root.filesystem(0)?;
    let owner = Owner::acquire(&root, false)?;
    owner.verify(&root)?;
    let header = header(&root, profile)?.ok_or(Error("INCOMPLETE_WORKSPACE"))?;
    if header["profile_id"] != profile.profile_id {
        return Err(Error("PROFILE_CONFLICT"));
    }
    if header["workspace_id"] != value["workspace_id"]
        || header["incarnation"] != value["incarnation"]
    {
        return Err(Error("QUARANTINE_BINDING"));
    }
    let guard = ContentGuard::exclusive(&root)?;
    guard.verify(&root)?;
    root.validate_database_files()?;
    let mut connection = sqlite::connect(&root.sqlite_path()?, profile, true, false)?;
    sqlite::validate_schema(&connection)?;
    check_header(&connection, &header, profile)?;
    let prior = load(&connection, profile, value)?;
    if let Some(body) = prior.as_ref().and_then(|p| p.terminal.as_ref()) {
        return Ok(PreparedStageQuarantine(Work::Replay(body.clone())));
    }
    launch::reject_unfinished(&connection, profile)?;
    retention_state::reject_pending(&connection, profile)?;
    runtime_admissions::ensure_free(&connection, profile)?;
    let (binding, producer_receipt) = file_outputs::quarantine_binding(
        &connection,
        profile,
        value["output_intent_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )?;
    if identity::blob_digest(&canonical(&binding, profile)?) != value["registration_digest"]
        || !stage_registration::matches_root(&root, &binding)?
    {
        return Err(Error("ARTIFACT_STAGE_BINDING"));
    }
    let target = destination(value)?;
    let source = root.open_file(SOURCE, false, false)?;
    let retained = root.open_file(&target, false, false)?;
    let (file, moved) = match (source, retained) {
        (Some(_), Some(_)) => return Err(Error("QUARANTINE_DESTINATION_EXISTS")),
        (Some(file), None) => (file, false),
        (None, Some(file)) if prior.is_some() => (file, true),
        _ => return Err(Error("ARTIFACT_UNAVAILABLE")),
    };
    let observed = file_state(&file)?;
    if observed["device"] != binding["device"] || observed["inode"] != binding["inode"] {
        return Err(Error("ARTIFACT_STAGE_BINDING"));
    }
    let digest = identity::blob_digest(&canonical(value, profile)?);
    constructions::check_namespace(
        &connection,
        value["intent_id"].as_str().ok_or(Error("CORRUPT_STORE"))?,
        &digest,
    )?;
    source_capture::check_intent(
        &connection,
        value["intent_id"].as_str().ok_or(Error("CORRUPT_STORE"))?,
        &digest,
        profile,
    )?;
    let current = acquire_generation(&root, &owner, &mut connection, profile)?;
    let is_new = prior.is_none();
    let initial = if let Some(prior) = prior {
        prior.initial
    } else {
        let sequence: i64 = connection
            .query_row(
                "SELECT last_sequence+1 FROM workspace_header WHERE singleton=1",
                [],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        object!({"request":value,"request_digest":digest,"registration":binding,"producer_receipt":producer_receipt,"file":observed,"source":SOURCE,"destination":target,
            "profile_id":profile.profile_id,"incarnation":current.incarnation,"owner_generation":current.generation.to_string(),"committed_sequence":sequence.to_string()})
    };
    let millis = u64::try_from(profile.limit("invocation_deadline_ms")?)
        .map_err(|_| Error("RESOURCE_LIMIT"))?;
    let mut context = Box::new(Context {
        root,
        owner,
        _guard: guard,
        connection,
        profile,
        stamp: current,
        initial,
        file,
        moved,
        deadline: started
            .checked_add(Duration::from_millis(millis))
            .ok_or(Error("RESOURCE_LIMIT"))?,
    });
    context.check_file()?;
    if is_new {
        let body = context.initial.clone();
        advance(&mut context, &body, INTENDED, true)?;
    }
    Ok(PreparedStageQuarantine(Work::Pending(context)))
}
impl<'p> PreparedStageQuarantine<'p> {
    pub fn retain(self) -> Result<RetainedStageQuarantine<'p>, Error> {
        match self.0 {
            Work::Replay(value) => Ok(RetainedStageQuarantine(Work::Replay(value))),
            Work::Pending(mut context) => {
                context.check()?;
                context.check_file()?;
                context.file.sync_all().map_err(|_| Error("ARTIFACT_IO"))?;
                if !context.moved {
                    context.check_file()?;
                    fs::renameat_with(
                        &context.root.file,
                        SOURCE,
                        &context.root.file,
                        context.initial["destination"]
                            .as_str()
                            .ok_or(Error("CORRUPT_STORE"))?,
                        RenameFlags::NOREPLACE,
                    )
                    .map_err(|e| {
                        if e == rustix::io::Errno::EXIST {
                            Error("QUARANTINE_DESTINATION_EXISTS")
                        } else if matches!(e, rustix::io::Errno::NOSPC | rustix::io::Errno::DQUOT) {
                            Error("RESOURCE_LIMIT")
                        } else if crate::storage_capability::unsupported_operation(e) {
                            crate::storage_capability::UNSUPPORTED
                        } else {
                            Error("ARTIFACT_IO")
                        }
                    })?;
                    context.moved = true;
                }
                context.root.sync()?;
                context.check_file()?;
                context.check()?;
                Ok(RetainedStageQuarantine(Work::Pending(context)))
            }
        }
    }
}
impl RetainedStageQuarantine<'_> {
    pub fn commit(self) -> Result<Value, Error> {
        match self.0 {
            Work::Replay(value) => Ok(value),
            Work::Pending(mut context) => {
                context.check()?;
                context.check_file()?;
                file_outputs::quarantine_binding(
                    &context.connection,
                    context.profile,
                    context.initial["request"]["output_intent_id"]
                        .as_str()
                        .ok_or(Error("CORRUPT_STORE"))?,
                )?;
                let sequence: i64 = context
                    .connection
                    .query_row(
                        "SELECT last_sequence+1 FROM workspace_header WHERE singleton=1",
                        [],
                        |r| r.get(0),
                    )
                    .map_err(db_error)?;
                let body = completion(&context.initial, context.profile, sequence, &context.stamp)?;
                advance(&mut context, &body, RETAINED, false)?;
                Ok(body)
            }
        }
    }
}
pub(super) fn at_cut(
    connection: &Connection,
    profile: &OperationalProfile,
    output: &str,
    cut: i64,
) -> Result<Option<Value>, Error> {
    let found:Option<(i64,i64)>=connection.query_row("SELECT intended_sequence,length(CAST(intent_id AS BLOB)) FROM stage_quarantines WHERE output_intent_id=?1 AND intended_sequence<=?2",params![output,cut],|r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(db_error)?;
    let Some((sequence, length)) = found else {
        return Ok(None);
    };
    if !(1..=256).contains(&length) {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let id: String = connection
        .query_row(
            "SELECT intent_id FROM stage_quarantines WHERE intended_sequence=?1",
            [sequence],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    let initial = file_outputs::read_fact(connection, profile, sequence, INTENDED, &id)?;
    let stored = load(connection, profile, &initial["request"])?.ok_or(Error("CORRUPT_STORE"))?;
    if let Some(body) = stored.terminal.filter(|b| {
        b["committed_sequence"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .is_some_and(|n| n <= cut)
    }) {
        return Ok(Some(body));
    }
    Ok(Some(
        object!({"intent_id":id,"destination":stored.initial["destination"],"status":"INTENDED","content_verification":"NOT_RUN",
            "producer_receipt":stored.initial["producer_receipt"],"producer_outcome":producer_outcome(&stored.initial["producer_receipt"]) ?}),
    ))
}
