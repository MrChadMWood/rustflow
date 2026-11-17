//! Missing child intention is metadata publication, not execution segment one.
//! Actual publication ownership stays distinct from the original SOURCE producer.
use super::*;
use flow_model::invocation_budget::{ClockObservation, InvocationPolicy};

const KIND: &str = "SOURCE_WORKFLOW_INTENTION_RECOVERED";

fn number(value: &Value) -> Result<i64, Error> {
    i64::try_from(flow_model::worker::unsigned(
        value.as_str().ok_or(Error("CORRUPT_STORE"))?,
    )?)
    .map_err(|_| Error("CORRUPT_STORE"))
}

fn enabled(c: &Connection, p: &OperationalProfile) -> Result<bool, Error> {
    Ok(
        invocation_budgets::contracts(c, p)?["record_contracts"]["required_contracts"]
            .get(crate::storage_format::SOURCE_INTENTION_RECOVERY)
            == Some(&object!(1)),
    )
}

fn require(c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
    if !enabled(c, p)? {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

pub(in crate::workspace) struct SourceBirthAuthority {
    body: Value,
    reference: Value,
    publisher: OwnerStamp,
}

/// Fixed expected DATA shared by the writer and historical verifier. Baseline
/// is deliberately absent here, not replaced with a candidate null placeholder.
struct FixedBirth {
    fields: serde_json::Map<String, Value>,
    publisher: OwnerStamp,
    sequence: i64,
}

impl FixedBirth {
    fn derive(
        p: &OperationalProfile,
        start: &Value,
        child: &Value,
        run: &str,
        commands: json::FieldRead<'_>,
        cut: i64,
    ) -> Result<Self, Error> {
        let producer = number(&start["owner_generation"])?;
        let generation = producer.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        let sequence = cut.checked_add(2).ok_or(Error("RESOURCE_LIMIT"))?;
        let intended = sequence.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        let publisher = OwnerStamp {
            incarnation: start["incarnation"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?
                .to_owned(),
            generation,
        };
        // Preserve the original SOURCE/child/budget/task-map digest order. None
        // of these gates may be moved behind baseline or native-body comparison.
        let fields = object!({"kind":KIND,"mode":"INTENTION_ONLY:1",
            "source_command_id":start["command"]["command_id"],"source_intended_sequence":start["committed_sequence"],
            "source_intended_digest":identity::blob_digest(&canonical(start,p)?),
            "workflow_id":child["command_id"],"workflow_request_digest":identity::blob_digest(&canonical(child,p)?),
            "construction_id":child["arguments"]["construction_id"],
            "construction_request_digest":child["arguments"]["construction_request_digest"],
            "budget_digest":identity::blob_digest(&canonical(&start["invocation_budget"],p)?),
            "run_id":run,"task_commands_digest":identity::blob_digest(&commands.canonical_bytes(p.limits)?),
            "producer_owner_generation":producer.to_string(),"previous_owner_generation":producer.to_string(),
            "owner_generation":generation.to_string(),"incarnation":publisher.incarnation,"profile_id":p.profile_id,
            "evidence_cut":cut.to_string(),"committed_sequence":sequence.to_string(),"workflow_intended_sequence":intended.to_string()});
        let Value::Object(fields) = fields else {
            return Err(Error("CORRUPT_STORE"));
        };
        Ok(Self {
            fields,
            publisher,
            sequence,
        })
    }

    /// Compose this one fixed ASCII-key object using existing canonical fragments.
    /// The reader's baseline remains DATA of arbitrary SOURCE-admitted shape.
    fn canonical_body(
        &self,
        baseline: json::FieldRead<'_>,
        p: &OperationalProfile,
    ) -> Result<Vec<u8>, Error> {
        fn append(out: &mut Vec<u8>, bytes: &[u8], cap: usize) -> Result<(), Error> {
            out.len()
                .checked_add(bytes.len())
                .filter(|n| *n <= cap)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            out.extend_from_slice(bytes);
            Ok(())
        }
        let mut out = Vec::new();
        append(&mut out, b"{", p.limits.bytes)?;
        // All fixed field names sort after baseline in ASCII/UTF-16/Rust order.
        // This is a private fixed-body encoder, not a generic JSON serializer.
        append(&mut out, b"\"baseline\":", p.limits.bytes)?;
        let baseline = baseline.canonical_bytes(p.limits)?;
        append(&mut out, &baseline, p.limits.bytes)?;
        for (name, value) in &self.fields {
            append(&mut out, b",", p.limits.bytes)?;
            append(
                &mut out,
                &canonical(&Value::String(name.clone()), p)?,
                p.limits.bytes,
            )?;
            append(&mut out, b":", p.limits.bytes)?;
            append(&mut out, &canonical(value, p)?, p.limits.bytes)?;
        }
        append(&mut out, b"}", p.limits.bytes)?;
        // Admit WHOLE body nodes/depth/bytes at the old expected-body encoder
        // gate, before digest/reference/native equality. A fragment-only gate
        // would miss the baseline's insertion depth and fixed envelope nodes.
        json::validate_canonical(&out, p.limits)?;
        Ok(out)
    }
}

impl SourceBirthAuthority {
    fn derive(
        p: &OperationalProfile,
        start: &Value,
        child: &Value,
        identities: (&str, &Value),
        baseline: &Value,
        cut: i64,
    ) -> Result<Self, Error> {
        let (run, commands) = identities;
        let fixed =
            FixedBirth::derive(p, start, child, run, json::FieldRead::Value(commands), cut)?;
        let mut fields = fixed.fields;
        // Retain the writer's real Value/serializer path, including arbitrary
        // caller Value errors at its unchanged whole expected-body gate.
        fields.insert("baseline".into(), object!(baseline));
        let body = Value::Object(fields);
        let reference = object!({"kind":"SOURCE_WORKFLOW_INTENTION_RECOVERY:1",
            "committed_sequence":fixed.sequence.to_string(),"digest":identity::blob_digest(&canonical(&body,p)?)});
        Ok(Self {
            body,
            reference,
            publisher: fixed.publisher,
        })
    }

    pub(in crate::workspace) fn publisher(&self) -> &OwnerStamp {
        &self.publisher
    }
    pub(in crate::workspace) fn sequence(&self) -> Result<i64, Error> {
        number(&self.body["workflow_intended_sequence"])
    }
    pub(in crate::workspace) fn reference(&self) -> &Value {
        &self.reference
    }

    pub(in crate::workspace) fn authorize(
        &self,
        p: &OperationalProfile,
        command: &Value,
        owner: &OwnerStamp,
    ) -> Result<(), Error> {
        if owner != &self.publisher
            || self.body["workflow_request_digest"]
                != identity::blob_digest(&canonical(command, p)?)
        {
            return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
        }
        Ok(())
    }

    fn outcome(
        &self,
        p: &OperationalProfile,
        child: &Value,
        commands: &Value,
    ) -> Result<Value, Error> {
        let result = object!({"kind":"SOURCE_WORKFLOW_INTENTION_RECOVERY:1","phase":"INTENTION_RECORDED:1",
            "source_command_id":self.body["source_command_id"],"workflow_command":child,"run_id":self.body["run_id"],
            "task_commands":commands,"owner_generation":self.body["owner_generation"],
            "producer_owner_generation":self.body["producer_owner_generation"],"authority":self.reference});
        read_operation::response(p, &result)?;
        Ok(result)
    }
}

/// The surviving authority count is checked even when provenance was removed.
/// Historical authentication never depends on the current live segment owner.
pub(in crate::workspace) fn verify_recovered_birth(
    c: &Connection,
    p: &OperationalProfile,
    initial: json::FieldRead<'_>,
    child: &Value,
) -> Result<(), Error> {
    // This reader consumes SOURCE-admitted initial DATA. Its only native caller
    // needs verification, not another expected-body tree or read authority.
    let marker = initial.member("source_intention_recovery")?;
    if !enabled(c, p)? {
        return if marker.is_none() {
            Ok(())
        } else {
            Err(Error("CORRUPT_STORE"))
        };
    }
    let workflow = child["command_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
    let sequences = c
        .prepare(
            "SELECT sequence FROM facts WHERE kind=?1 AND entity_id=?2 ORDER BY sequence LIMIT 2",
        )
        .map_err(db_error)?
        .query_map(params![KIND, workflow], |r| r.get::<_, i64>(0))
        .map_err(db_error)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(db_error)?;
    if marker.is_none() && sequences.is_empty() {
        if let Some(origin) = initial.member("invocation_origin")? {
            let source = indexed(origin, &["source_command_id"])?.text(Error("CORRUPT_STORE"))?;
            let start = super::initial(c, p, &source)?.ok_or(Error("CORRUPT_STORE"))?;
            if !json::indexed_matches(
                initial.member("owner_generation")?,
                &start["owner_generation"],
            )? {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        return Ok(());
    }
    let [sequence] = sequences.as_slice() else {
        return Err(Error("CORRUPT_STORE"));
    };
    let body = file_outputs::read_fact(c, p, *sequence, KIND, workflow)?;
    let cut = number(&body["evidence_cut"])?;
    if cut.checked_add(2) != Some(*sequence)
        || number(&body["committed_sequence"])? != *sequence
        || number_read(indexed(initial, &["committed_sequence"])?)?
            != sequence.checked_add(1).ok_or(Error("CORRUPT_STORE"))?
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let source = body["source_command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let start = super::initial(c, p, source)?.ok_or(Error("CORRUPT_STORE"))?;
    // Authenticate the existing candidate against native parent/construction
    // evidence. Historical verification needs no second owned public request,
    // response-size admission or duplicate option-copy charge.
    let construction = checked_construction(c, p, &start).map_err(|error| match error {
        Error("RESOURCE_LIMIT" | "ARTIFACT_DEADLINE") => error,
        _ => Error("CORRUPT_STORE"),
    })?;
    if start["command"]["operation"] != "run_source"
        || child["command_id"] != start["children"]["workflow"]
        || child["arguments"]["construction_id"] != start["children"]["construction"]
        || child["arguments"]["construction_request_digest"] != construction["request_digest"]
        || number(&construction["committed_sequence"])? > cut
    {
        return Err(Error("CORRUPT_STORE"));
    }
    verify_workflow_parent(c, p, child, None).map_err(|error| match error {
        Error("RESOURCE_LIMIT" | "ARTIFACT_DEADLINE") => error,
        _ => Error("CORRUPT_STORE"),
    })?;
    let run = indexed(initial, &["records", "run", "record_id"])?.text(Error("CORRUPT_STORE"))?;
    let fixed = FixedBirth::derive(
        p,
        &start,
        child,
        &run,
        indexed(initial, &["task_commands"])?,
        cut,
    )?;
    let bytes = fixed.canonical_body(indexed(initial, &["baseline"])?, p)?;
    let reference = object!({"kind":"SOURCE_WORKFLOW_INTENTION_RECOVERY:1",
        "committed_sequence":fixed.sequence.to_string(),"digest":identity::blob_digest(&bytes)});
    if !json::canonical_equals_value(&bytes, &body, p.limits)?
        || !json::optional_equals(marker, Some(json::FieldRead::Value(&reference)))?
        || !json::indexed_matches(
            initial.member("owner_generation")?,
            &body["owner_generation"],
        )?
        || !json::indexed_matches(initial.member("incarnation")?, &body["incarnation"])?
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let incarnation = fixed.publisher.incarnation.as_str();
    let acquired = file_outputs::read_fact(c, p, cut + 1, "OWNER_ACQUIRED", incarnation)?;
    if acquired != object!({"generation":fixed.publisher.generation.to_string()}) {
        return Err(Error("CORRUPT_STORE"));
    }
    let valid: bool = c.query_row("SELECT count(*)=3 FROM facts WHERE sequence IN (?1,?2,?3) AND incarnation=?4 AND owner_generation=?5",
        params![cut+1,*sequence,sequence+1,incarnation,fixed.publisher.generation],|r|r.get(0)).map_err(db_error)?;
    let before: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM facts WHERE kind='WORKFLOW_INTENDED' AND entity_id=?1 AND sequence<=?2)",params![workflow,cut],|r|r.get(0)).map_err(db_error)?;
    if !valid || before || number(&start["committed_sequence"])? > cut {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

fn indexed<'a>(value: json::FieldRead<'a>, path: &[&str]) -> Result<json::FieldRead<'a>, Error> {
    // Original immutable Value indexing: missing denotes null DATA, not a
    // partially built candidate or an optional-get presence assertion.
    Ok(value
        .path(path)?
        .unwrap_or(json::FieldRead::Value(&Value::Null)))
}

fn number_read(value: json::FieldRead<'_>) -> Result<i64, Error> {
    let text = value.text(Error("CORRUPT_STORE"))?;
    i64::try_from(flow_model::worker::unsigned(&text)?).map_err(|_| Error("CORRUPT_STORE"))
}

#[cfg(test)]
#[path = "source_birth_encoding_tests.rs"]
mod encoding_tests;

fn preflight_next(c: &Connection, p: &OperationalProfile, start: &Value) -> Result<(), Error> {
    let policy = InvocationPolicy::parse(&start["command"]["arguments"]["invocation_policy"], p)?;
    if !policy.permits_recovery() {
        return Err(Error("INVOCATION_RECOVERY_FORBIDDEN"));
    }
    let anchor = ClockObservation::parse(&start["invocation_budget"]["anchor"], p)?;
    let now = read_operation::native_phase(c, || invocation_budgets::observe(p))?;
    policy.next_segment(&anchor, &anchor, &now, 1)?;
    Ok(())
}

impl Store<'_> {
    /// Record the missing workflow birth only. A durable returned receipt grants
    /// no execution Store: callers must separately acquire an execution segment.
    /// Acquisition failure thereafter retains this explicit, replayable phase.
    pub fn recover_source_workflow_intention(
        path: &Path,
        p: &OperationalProfile,
        command: &Value,
    ) -> Result<Value, Error> {
        admit(p)?;
        let root = Root::open(path, false)?;
        root.filesystem(0)?;
        let owner = Owner::acquire(&root, false)?;
        owner.verify(&root)?;
        let header = header(&root, p)?.ok_or(Error("INCOMPLETE_WORKSPACE"))?;
        if header["profile_id"] != p.profile_id {
            return Err(Error("PROFILE_CONFLICT"));
        }
        let guard = ContentGuard::shared(&root, false)?;
        root.validate_database_files()?;
        let mut c = sqlite::connect(&root.sqlite_path()?, p, true, false)?;
        sqlite::validate_schema(&c)?;
        check_header(&c, &header, p)?;
        let operation =
            read_operation::Operation::begin_at_root(&c, p, &root, std::time::Instant::now())?;
        let result = record_intention(&root, &owner, &guard, &mut c, p, command);
        operation.finish(&c, result)
    }
}

pub(super) fn record_intention(
    root: &Root,
    owner: &Owner,
    guard: &ContentGuard,
    c: &mut Connection,
    p: &OperationalProfile,
    command: &Value,
) -> Result<Value, Error> {
    require(c, p)?;
    validate(command, p)?;
    let id = command["command_id"]
        .as_str()
        .ok_or(Error("INVALID_COMMAND_INTENT"))?;
    let start = super::initial(c, p, id)?.ok_or(Error("SOURCE_COMMAND_NOT_FOUND"))?;
    if start["request_digest"] != identity::blob_digest(&canonical(command, p)?) {
        return Err(Error("INTENT_COLLISION"));
    }
    let child = workflow_request(c, p, command)?;
    let workflow = child["command_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
    if let Some(initial) = workflows::initial(c, p, workflow)? {
        if !initial.recovered_intention() {
            return Err(Error("WORKFLOW_ALREADY_RECORDED"));
        }
        // The native initial view already authenticated the immutable birth.
        // Replay the small receipt without another full construction/history copy.
        read_operation::copy_value(c, p, &initial["task_commands"], 0)?;
        let result = object!({"kind":"SOURCE_WORKFLOW_INTENTION_RECOVERY:1","phase":"INTENTION_RECORDED:1",
            "source_command_id":start["command"]["command_id"],"workflow_command":child,
            "run_id":initial["records"]["run"]["record_id"],"task_commands":initial["task_commands"],
            "owner_generation":initial["owner_generation"],"producer_owner_generation":start["owner_generation"],
            "authority":initial["source_intention_recovery"]});
        read_operation::response(p, &result)?;
        return Ok(result);
    }
    if read_terminal(c, p, id)?.is_some() {
        return Err(Error("SOURCE_ALREADY_COMPLETED"));
    }
    let orphan: bool = c
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM facts WHERE kind=?1 AND entity_id=?2)",
            params![KIND, workflow],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    if orphan {
        return Err(Error("CORRUPT_STORE"));
    }
    let (present,other,latest):(bool,bool,Option<String>) = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM source_commands WHERE command_id=?1 AND terminal_sequence IS NULL),EXISTS(SELECT 1 FROM source_commands WHERE command_id!=?1 AND terminal_sequence IS NULL),(SELECT entity_id FROM facts WHERE kind='SOURCE_COMMAND_INTENDED' ORDER BY sequence DESC LIMIT 1)",
        [id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).map_err(db_error)?;
    if !present || other || latest.as_deref() != Some(id) {
        return Err(Error("SOURCE_RECOVERY_REQUIRED"));
    }
    launch::reject_unfinished(c, p)?;
    retention_state::reject_pending(c, p)?;
    runtime_admissions::ensure_free(c, p)?;
    file_outputs::ensure_free(c, p)?;
    workflows::ensure_free(c, p)?;
    let prior = stamp(c)?;
    if start["incarnation"] != prior.incarnation
        || number(&start["owner_generation"])? != prior.generation
    {
        return Err(Error("STALE_OWNER"));
    }
    let construction = checked_construction(c, p, &start)?;
    let selected = flow_model::workflow::selected_paths_with_meter(
        &child,
        &construction["definition"],
        p,
        &mut |n| read_operation::step(c, n),
    )?;
    preflight_next(c, p, &start)?;
    let before = state(c)?;
    let cut = publication::cut(c)?;
    let run = event_id("run")?;
    let mut commands = serde_json::Map::new();
    for path in selected {
        read_operation::step(c, 128)?;
        read_operation::copy_text_bytes(c, path)?;
        commands.insert(path.to_owned(), event_id("command")?.into());
    }
    let commands = Value::Object(commands);
    let birth = SourceBirthAuthority::derive(
        p,
        &start,
        &child,
        (&run, &commands),
        &before["head_acceptance"],
        cut,
    )?;
    read_operation::copy_value(c, p, &child, 0)?;
    read_operation::copy_value(c, p, &commands, 0)?;
    let result = birth.outcome(p, &child, &commands)?;
    let prepared = workflows::prepare_source_intention(
        root,
        c,
        p,
        workflows::IntentionIdentity {
            command: &child,
            run: &run,
            commands: &commands,
        },
        &birth,
    )?;
    let acquired = object!({"generation":birth.publisher.generation.to_string()});
    let bytes = prepared
        .batch_bytes()
        .checked_add(canonical(&acquired, p)?.len())
        .and_then(|n| n.checked_add(canonical(&birth.body, p).ok()?.len()))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if bytes > p.limit("transaction_batch_bytes")?
        || prepared.events() + 2 > p.limit("transaction_batch_events")?
    {
        return Err(Error("RESOURCE_LIMIT"));
    }
    preflight_next(c, p, &start)?;
    owner.verify(root)?;
    guard.verify(root)?;
    admit_write(root, c, p)?;
    let tx = c
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(db_error)?;
    if stamp(&tx)? != prior || state(&tx)? != before {
        return Err(Error("STALE_OWNER"));
    }
    read_operation::commit_handoff(&tx)?;
    fact(
        &tx,
        cut + 1,
        &birth.publisher,
        &prior.incarnation,
        "OWNER_ACQUIRED",
        &acquired,
        p,
    )?;
    fact(
        &tx,
        cut + 2,
        &birth.publisher,
        workflow,
        KIND,
        &birth.body,
        p,
    )?;
    tx.execute(
        "UPDATE workspace_header SET generation=?1 WHERE singleton=1",
        [birth.publisher.generation],
    )
    .map_err(db_error)?;
    prepared.write(&tx)?;
    tx.commit().map_err(db_error)?;
    Ok(result)
}
