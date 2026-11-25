//! One exact command/port projection behind complete-set task acceptance.
//! Scalar bytes and managed-file availability have different physical proofs;
//! both share these fenced slot facts and the enclosing completion transaction.
use super::*;

#[cfg(test)]
pub(super) mod complete_consumer_control {
    use std::cell::Cell;
    thread_local! {
        static STATE: Cell<(bool, [usize; 3])> = const { Cell::new((false, [0; 3])) };
    }
    pub(in crate::workspace) fn reference() -> bool {
        STATE.get().0
    }
    pub(in crate::workspace) fn canonical_range(bytes: usize) {
        let (reference, mut counts) = STATE.get();
        counts[0] += 1;
        counts[1] += bytes;
        STATE.set((reference, counts));
    }
    pub(in crate::workspace) fn scope_borrow() {
        let (reference, mut counts) = STATE.get();
        counts[2] += 1;
        STATE.set((reference, counts));
    }
    pub(in crate::workspace) fn run<T>(reference: bool, f: impl FnOnce() -> T) -> (T, [usize; 3]) {
        struct Restore((bool, [usize; 3]));
        impl Drop for Restore {
            fn drop(&mut self) {
                STATE.set(self.0);
            }
        }
        let _restore = Restore(STATE.replace((reference, [0; 3])));
        let result = f();
        (result, STATE.get().1)
    }
}

#[cfg(test)]
pub(super) mod borrowed_allocation_control {
    use std::cell::Cell;
    thread_local! {
        static OWNED: Cell<bool> = const { Cell::new(false) };
        static HITS: Cell<usize> = const { Cell::new(0) };
    }
    pub(in crate::workspace) fn owned() -> bool {
        OWNED.get()
    }
    pub(in crate::workspace) fn hit() {
        HITS.set(HITS.get() + 1);
    }
    pub(super) fn run<T>(owned: bool, f: impl FnOnce() -> T) -> (T, usize) {
        struct Restore(bool, usize);
        impl Drop for Restore {
            fn drop(&mut self) {
                OWNED.set(self.0);
                HITS.set(self.1);
            }
        }
        let _restore = Restore(OWNED.replace(owned), HITS.replace(0));
        let result = f();
        (result, HITS.get())
    }
}
use flow_model::json::FieldRead;
use json_read::JsonRead;

const KIND: &str = "TASK_OUTPUT_SLOT_COMMITTED";

pub(super) struct Slot<'a> {
    pub name: &'a str,
    pub codec: &'a str,
    pub result: Option<&'a Value>,
}

#[derive(Clone, Copy)]
pub(super) enum ReadResult<'a> {
    Value(FieldRead<'a>),
    // Original immutable indexing selected a missing member as null. This is
    // not an absent slot, nor a fabricated JSON candidate.
    IndexedMissing,
}

pub(super) struct ReadSlot<'a> {
    pub name: &'a str,
    pub codec: &'a str,
    pub result: Option<ReadResult<'a>>,
}

fn body(
    admission: &Value,
    slot: &Slot<'_>,
    sequence: i64,
    profile: &OperationalProfile,
    authority: Option<&task_publication::Authority>,
) -> Result<Value, Error> {
    body_view(
        JsonRead::Value(admission),
        slot,
        sequence,
        profile,
        authority,
    )
}

// Same-call DATA only. This constructs the original expected slot OUTPUT,
// not a reduced admission candidate. Only the nine formerly copied fields
// below may become owned; never hydrate the admission/context/binding tree.
fn body_view(
    admission: JsonRead<'_>,
    slot: &Slot<'_>,
    sequence: i64,
    profile: &OperationalProfile,
    authority: Option<&task_publication::Authority>,
) -> Result<Value, Error> {
    let mut body = body_header(
        admission,
        slot.name,
        slot.codec,
        slot.result.is_some(),
        sequence,
        profile,
        authority,
    )?;
    body["result"] = slot.result.cloned().unwrap_or(Value::Null);
    Ok(body)
}

// This is the complete fixed OUTPUT header, intentionally excluding result.
// Presence is independent of result's type: Some(Null) is still PRESENT.
fn body_header(
    admission: JsonRead<'_>,
    name: &str,
    codec: &str,
    present: bool,
    sequence: i64,
    profile: &OperationalProfile,
    authority: Option<&task_publication::Authority>,
) -> Result<Value, Error> {
    let (_, [command, binding, context, incarnation, generation]) = admission.members([
        "command_id",
        "binding",
        "context",
        "incarnation",
        "owner_generation",
    ])?;
    let binding_fields = match binding {
        Some(binding) => {
            binding
                .members(["run_id", "attempt_id", "segment_id", "task_path"])?
                .1
        }
        None => [None; 4],
    };
    let context_fields = match context {
        Some(context) => context.members(["definition_id", "environment_id"])?.1,
        None => [None; 2],
    };
    let mut body = object!({"output_name":name,"codec":codec,"presence":if present{"PRESENT"}else{"ABSENT"},
        "availability":if present{"AVAILABLE_VERIFIED"}else{"NOT_APPLICABLE"},
        "storage":if !present{"NO_RESULT"}else if codec=="file"{"MANAGED_FILE"}else{"INLINE_VALUE"},
        "profile_id":profile.profile_id,"committed_sequence":sequence.to_string()});
    // Fixed output assignments, not an arbitrary path-to-Value accessor.
    // Missing => Null is solely the original derived slot-output indexing
    // behavior. No candidate member is inserted or changed.
    for (name, selected) in [
        ("command_id", command),
        ("run_id", binding_fields[0]),
        ("attempt_id", binding_fields[1]),
        ("segment_id", binding_fields[2]),
        ("task_path", binding_fields[3]),
        ("definition_id", context_fields[0]),
        ("environment_id", context_fields[1]),
        ("incarnation", incarnation),
        ("owner_generation", generation),
    ] {
        let value = match selected {
            Some(JsonRead::Value(value)) => value.clone(),
            Some(JsonRead::Canonical { raw, limits }) => {
                json::parse(raw, limits).map_err(|_| Error("CORRUPT_STORE"))?
            }
            None => Value::Null,
        };
        body[name] = value;
    }
    if let Some(authority) = authority {
        authority.decorate(&mut body);
    }
    Ok(body)
}
pub(super) fn view(result: Option<&Value>, sequence: i64) -> Value {
    object!({"presence":if result.is_some(){"PRESENT"}else{"ABSENT"},"result":result,"committed_sequence":sequence.to_string()})
}
pub(super) fn events(codec: &str, result: Option<&Value>) -> i64 {
    events_read(
        codec,
        result.map(|value| ReadResult::Value(FieldRead::Value(value))),
    )
}

pub(super) fn events_read(codec: &str, result: Option<ReadResult<'_>>) -> i64 {
    events_presence(codec, result.is_some())
}

pub(super) fn events_presence(codec: &str, present: bool) -> i64 {
    if codec == "file" && present { 2 } else { 1 }
}

pub(super) fn budget(
    admission: &Value,
    slot: &Slot<'_>,
    sequence: i64,
    profile: &OperationalProfile,
    authority: Option<&task_publication::Authority>,
) -> Result<usize, Error> {
    let Slot { codec, result, .. } = *slot;
    let output = sequence
        .checked_add(events(codec, result) - 1)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let mut count = write_canonical(&body(admission, slot, output, profile, authority)?, profile)?
        .len()
        .checked_mul(3)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if let Some(result) = result {
        count = count
            .checked_add(
                write_canonical(result, profile)?
                    .len()
                    .checked_mul(2)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if codec == "file" {
            count = count
                .checked_add(
                    write_canonical(&task_files::availability(result), profile)?
                        .len()
                        .checked_mul(2)
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
    }
    Ok(count)
}

fn with_projection_body<T>(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
    name: &str,
    consume: impl FnOnce(FieldRead<'_>, i64) -> Result<T, Error>,
) -> Result<T, Error> {
    let (length,digest_length,sequence):(i64,i64,i64)=connection.query_row(
        "SELECT length(body),length(CAST(body_digest AS BLOB)),committed_sequence FROM task_output_slots WHERE command_id=?1 AND output_name=?2",
        params![id,name],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).map_err(db_error)?;
    if length < 0 || length as u64 > profile.limits.bytes as u64 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    if digest_length != 71 {
        return Err(Error("CORRUPT_STORE"));
    }
    file_outputs::with_fact_read(connection, profile, sequence, KIND, id, |value, _| {
        // This is the original SECOND encoding gate, after fact admission.
        // SOURCE canonicality does not authorize omitting CURRENT work/gates.
        let encoded = value.canonical_bytes(profile.limits)?;
        projection_integrity(connection, id, name, value, encoded.as_ref())?;
        consume(value, sequence)
    })
}

fn projection_integrity(
    connection: &Connection,
    id: &str,
    name: &str,
    value: FieldRead<'_>,
    encoded: &[u8],
) -> Result<(), Error> {
    let (_, [codec, presence, result, output_name]) =
        value.members(["codec", "presence", "result", "output_name"])?;
    let result_id = optional_text(match result {
        Some(result) => result.member("record_id")?,
        None => None,
    });
    let codec = optional_text(codec);
    let presence = optional_text(presence);
    // Keep optional as_str()/SQL NULL, including SQL's original three-valued
    // bool conversion. Do not reject a wrong root/result shape before SQL.
    let same: bool = connection.query_row("SELECT codec=?3 AND presence=?4 AND result_id IS ?5 AND body=?6 AND body_digest=?7 FROM task_output_slots WHERE command_id=?1 AND output_name=?2",
        params![id,name,codec.as_deref(),presence.as_deref(),result_id.as_deref(),encoded,identity::blob_digest(encoded)],|r|r.get(0)).map_err(db_error)?;
    if !same || !json::indexed_matches(output_name, &object!(name))? {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

fn optional_text(value: Option<FieldRead<'_>>) -> Option<std::borrow::Cow<'_, str>> {
    value.and_then(|value| value.text(Error("CORRUPT_STORE")).ok())
}

fn verify_inline(
    connection: &Connection,
    profile: &OperationalProfile,
    result: &Value,
    selected: &str,
    cut: i64,
    hint: Option<&workflows::WorkflowInitialView>,
    alternate: Option<&workflows::WorkflowInitialView>,
    loan: &mut Option<expansion_publication::PureCompletionLoan>,
) -> Result<(), Error> {
    verify_inline_read(
        connection,
        profile,
        FieldRead::Value(result),
        selected,
        cut,
        hint,
        alternate,
        loan,
    )
}

fn verify_inline_read(
    connection: &Connection,
    profile: &OperationalProfile,
    result: FieldRead<'_>,
    selected: &str,
    cut: i64,
    hint: Option<&workflows::WorkflowInitialView>,
    alternate: Option<&workflows::WorkflowInitialView>,
    loan: &mut Option<expansion_publication::PureCompletionLoan>,
) -> Result<(), Error> {
    let id = result
        .member("record_id")?
        .ok_or(Error("CORRUPT_STORE"))?
        .text(Error("CORRUPT_STORE"))?;
    let (length,digest_length,birth):(i64,i64,i64)=connection.query_row("SELECT length(canonical_body),length(CAST(body_digest AS BLOB)),created_sequence FROM records WHERE record_id=?1",
        [id.as_ref()],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).map_err(db_error)?;
    if length < 0 || length as u64 > profile.limits.bytes as u64 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    if digest_length != 71 || birth > cut {
        return Err(Error("CORRUPT_STORE"));
    }
    let first:i64=connection.query_row("SELECT min(committed_sequence) FROM task_output_slots WHERE result_id=?1 AND codec='json' AND presence='PRESENT'",[id.as_ref()],|r|r.get(0)).map_err(db_error)?;
    if birth != first {
        return Err(Error("CORRUPT_STORE"));
    }
    let encoded = result.canonical_bytes(profile.limits)?;
    let same:bool=connection.query_row("SELECT domain='result' AND format_major=1 AND canonical_body=?2 AND body_digest=?3 FROM records WHERE record_id=?1",
        params![id.as_ref(),encoded.as_ref(),identity::blob_digest(encoded.as_ref())],|r|r.get(0)).map_err(db_error)?;
    if !same {
        return Err(Error("CORRUPT_STORE"));
    }
    // The synchronous record-row comparison is complete. Do not retain a full
    // result encoding across the original producer's recursive native readers.
    drop(encoded);
    let origin:String=connection.query_row("SELECT entity_id FROM facts WHERE sequence=?1 AND kind=?2 AND length(CAST(entity_id AS BLOB))<=256",params![birth,KIND],|r|r.get(0)).map_err(db_error)?;
    file_outputs::with_fact_read(connection, profile, birth, KIND, &origin, |fact, _| {
        let (_, [name, codec, presence, birth_result]) =
            fact.members(["output_name", "codec", "presence", "result"])?;
        let name = name
            .ok_or(Error("CORRUPT_STORE"))?
            .text(Error("CORRUPT_STORE"))?;
        if !json::indexed_matches(codec, &object!("json"))?
            || !json::indexed_matches(presence, &object!("PRESENT"))?
            || !json::indexed_equals(birth_result, Some(result))?
        {
            return Err(Error("CORRUPT_STORE"));
        }
        // Same-computation equal ports can share an as-yet-uncompleted birth fact
        // inside this transaction; another command must have a valid completion.
        if origin == selected {
            with_projection_body(
                connection,
                profile,
                &origin,
                name.as_ref(),
                |projected, sequence| {
                    if sequence != birth || !projected.equals(fact)? {
                        return Err(Error("CORRUPT_STORE"));
                    }
                    Ok(())
                },
            )?;
        } else {
            // The complete original receipt independently authenticates every exact
            // slot fact/projection, event order, admission, permission and workflow.
            // Consume its exact named birth output instead of verifying that same
            // projection twice. Another equal Result/name/sequence is insufficient.
            let original = task_completions::read_with_pure_inputs(
                connection, profile, &origin, hint, alternate, loan,
            )?
            .ok_or(Error("CORRUPT_STORE"))?;
            let output = original["outputs"]
                .get(name.as_ref())
                .ok_or(Error("CORRUPT_STORE"))?;
            if output["presence"] != "PRESENT"
                || !json::optional_equals(output.get("result").map(FieldRead::Value), Some(result))?
                || output["committed_sequence"].as_str() != Some(birth.to_string().as_str())
            {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        Ok(())
    })
}

pub(super) fn write(
    connection: &Connection,
    profile: &OperationalProfile,
    owner: &OwnerStamp,
    admission: &Value,
    slot: &Slot<'_>,
    sequence: i64,
    authority: Option<&task_publication::Authority>,
    hint: Option<&workflows::WorkflowInitialView>,
    alternate: Option<&workflows::WorkflowInitialView>,
) -> Result<(Value, bool), Error> {
    write_with_pure(
        connection, profile, owner, admission, slot, sequence, authority, hint, alternate,
        &mut None,
    )
}

pub(super) fn write_with_pure(
    connection: &Connection,
    profile: &OperationalProfile,
    owner: &OwnerStamp,
    admission: &Value,
    slot: &Slot<'_>,
    sequence: i64,
    authority: Option<&task_publication::Authority>,
    hint: Option<&workflows::WorkflowInitialView>,
    alternate: Option<&workflows::WorkflowInitialView>,
    loan: &mut Option<expansion_publication::PureCompletionLoan>,
) -> Result<(Value, bool), Error> {
    // The first output owns the only offer. Misses and non-JSON slots release it
    // before the first SQL write; subsequent output calls receive None.
    let mut output_loan = loan.take();
    let Slot {
        name,
        codec,
        result,
    } = *slot;
    let id = admission["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let mut added = false;
    if let Some(result) = result {
        let result_id = result["record_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        let existed: bool = connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM records WHERE record_id=?1)",
                [result_id],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        if existed {
            if codec == "file" {
                task_files::verify_result(connection, profile, result, sequence)?;
            } else {
                verify_inline(
                    connection,
                    profile,
                    result,
                    id,
                    sequence,
                    hint,
                    alternate,
                    &mut output_loan,
                )?;
            }
        }
        drop(output_loan.take());
        added = insert_record(connection, result_id, "result", result, sequence, profile)?;
        if codec == "file" {
            fact(
                connection,
                sequence,
                owner,
                result_id,
                "BLOB_AVAILABLE_VERIFIED",
                &task_files::availability(result),
                profile,
            )?;
        }
    }
    drop(output_loan);
    let output = sequence
        .checked_add(events(codec, result) - 1)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let value = body(admission, slot, output, profile, authority)?;
    let encoded = canonical(&value, profile)?;
    fact(connection, output, owner, id, KIND, &value, profile)?;
    connection
        .execute(
            "INSERT INTO task_output_slots VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
            params![
                id,
                name,
                codec,
                if result.is_some() {
                    "PRESENT"
                } else {
                    "ABSENT"
                },
                result.and_then(|r| r["record_id"].as_str()),
                encoded,
                identity::blob_digest(&encoded),
                output
            ],
        )
        .map_err(db_error)?;
    Ok((view(result, output), added))
}

pub(super) fn read(
    connection: &Connection,
    profile: &OperationalProfile,
    admission: &Value,
    slot: &Slot<'_>,
    completion: i64,
    authority: Option<&task_publication::Authority>,
) -> Result<Value, Error> {
    read_view(
        connection,
        profile,
        JsonRead::Value(admission),
        slot,
        completion,
        authority,
    )
}

/// Borrowed admission DATA; caller still supplies its complete native proof.
/// The same slot/foreign-producer/file kernels serve both representations.
pub(super) fn read_view(
    connection: &Connection,
    profile: &OperationalProfile,
    admission: JsonRead<'_>,
    slot: &Slot<'_>,
    completion: i64,
    authority: Option<&task_publication::Authority>,
) -> Result<Value, Error> {
    read_candidate_view(
        connection,
        profile,
        admission,
        &ReadSlot {
            name: slot.name,
            codec: slot.codec,
            result: slot
                .result
                .map(|value| ReadResult::Value(FieldRead::Value(value))),
        },
        completion,
        authority,
    )
}

// Compare the full expected object without constructing a candidate Result.
// Build every selected admission export and decorate before any equality test,
// even when the candidate result is malformed or the projection header differs.
#[cfg(test)]
fn matches_body(
    value: &Value,
    admission: JsonRead<'_>,
    slot: &ReadSlot<'_>,
    sequence: i64,
    profile: &OperationalProfile,
    authority: Option<&task_publication::Authority>,
) -> Result<bool, Error> {
    matches_body_read(
        FieldRead::Value(value),
        admission,
        slot,
        sequence,
        profile,
        authority,
    )
}

fn matches_body_read(
    value: FieldRead<'_>,
    admission: JsonRead<'_>,
    slot: &ReadSlot<'_>,
    sequence: i64,
    profile: &OperationalProfile,
    authority: Option<&task_publication::Authority>,
) -> Result<bool, Error> {
    let header = body_header(
        admission,
        slot.name,
        slot.codec,
        slot.result.is_some(),
        sequence,
        profile,
        authority,
    )?;
    let header = header.as_object().ok_or(Error("CORRUPT_STORE"))?;
    if value.object_len()? != Some(header.len() + 1) {
        return Ok(false);
    }
    let mut matched = true;
    let mut projected_result = None;
    // One SOURCE traversal for the complete header, not a rescan of a potentially
    // large result for every fixed key. The short-lived root key/range index is
    // DATA scratch; equality does not authorize omitting any native proof.
    value.visit_object(&mut |name, selected| {
        if name == "result" {
            projected_result = Some(selected);
        } else {
            matched &= match header.get(name) {
                Some(expected) => selected.equals_value(expected)?,
                None => false,
            };
        }
        Ok(())
    })?;
    let Some(projected_result) = projected_result else {
        return Ok(false);
    };
    if !matched {
        return Ok(false);
    }
    match slot.result {
        None | Some(ReadResult::IndexedMissing) => Ok(projected_result.is_null()),
        Some(ReadResult::Value(result)) => result.equals(projected_result),
    }
}

/// Borrowed result DATA has no native authority. Authenticate the projection and
/// complete expected body before the unchanged independent native result proofs.
pub(super) fn read_candidate_view(
    connection: &Connection,
    profile: &OperationalProfile,
    admission: JsonRead<'_>,
    slot: &ReadSlot<'_>,
    completion: i64,
    authority: Option<&task_publication::Authority>,
) -> Result<Value, Error> {
    with_candidate_result(
        connection,
        profile,
        admission,
        slot,
        completion,
        authority,
        |result, sequence| match result {
            None => Ok(view(None, sequence)),
            Some(FieldRead::Value(result)) => Ok(view(Some(result), sequence)),
            Some(FieldRead::Canonical(result)) => {
                // Borrowed compatibility callers retain their original owned
                // return boundary, only after native proofs and CURRENT encoding.
                let result = json::parse(result.bytes(), profile.limits)
                    .map_err(|_| Error("CORRUPT_STORE"))?;
                Ok(view(Some(&result), sequence))
            }
        },
    )
}

/// Consume the Model Result only AFTER the same complete native slot proofs.
/// Completion reconstruction already owns this scalar; a second tree is not
/// needed to preserve the final output view's independent ownership.
pub(super) fn read_scalar_candidate_into_view(
    connection: &Connection,
    profile: &OperationalProfile,
    admission: JsonRead<'_>,
    name: &str,
    result: Value,
    completion: i64,
    authority: Option<&task_publication::Authority>,
) -> Result<Value, Error> {
    let slot = ReadSlot {
        name,
        codec: "json",
        result: Some(ReadResult::Value(FieldRead::Value(&result))),
    };
    let sequence = with_candidate_result(
        connection,
        profile,
        admission,
        &slot,
        completion,
        authority,
        |_, sequence| Ok(sequence),
    )?;
    // The scoped fact/projection owners and borrows have ended. Move, rather
    // than serialize a reference (which would clone the complete scalar tree).
    Ok(scalar_view(result, sequence))
}

/// The Model already completed the same Result schema gates without expanding
/// its scalar tree. SOURCE encoding is candidate DATA only: every original slot,
/// producer, CURRENT encoding and physical proof still runs. Return only the
/// committed sequence; the caller retains encoded DATA until final hydration.
pub(super) fn read_encoded_scalar_candidate_sequence(
    connection: &Connection,
    profile: &OperationalProfile,
    admission: JsonRead<'_>,
    name: &str,
    result: &flow_model::task_output::EncodedInlineResult,
    completion: i64,
    authority: Option<&task_publication::Authority>,
) -> Result<i64, Error> {
    let slot = ReadSlot {
        name,
        codec: "json",
        result: Some(ReadResult::Value(result.source_read()?)),
    };
    with_candidate_result(
        connection,
        profile,
        admission,
        &slot,
        completion,
        authority,
        |_, sequence| Ok(sequence),
    )
}

fn scalar_view(result: Value, sequence: i64) -> Value {
    Value::Object(serde_json::Map::from_iter([
        ("presence".to_owned(), object!("PRESENT")),
        ("result".to_owned(), result),
        (
            "committed_sequence".to_owned(),
            Value::String(sequence.to_string()),
        ),
    ]))
}

fn with_candidate_result<T>(
    connection: &Connection,
    profile: &OperationalProfile,
    admission: JsonRead<'_>,
    slot: &ReadSlot<'_>,
    completion: i64,
    authority: Option<&task_publication::Authority>,
    consume: impl FnOnce(Option<FieldRead<'_>>, i64) -> Result<T, Error>,
) -> Result<T, Error> {
    let ReadSlot { name, codec, .. } = *slot;
    let id = admission
        .path(&["command_id"])?
        .ok_or(Error("CORRUPT_STORE"))?
        .text(Error("CORRUPT_STORE"))?;
    with_projection_body(connection, profile, id.as_ref(), name, |value, sequence| {
        if sequence >= completion
            || !matches_body_read(value, admission, slot, sequence, profile, authority)?
        {
            return Err(Error("CORRUPT_STORE"));
        }
        // Equality establishes exact DATA equivalence, not file/record validity.
        // The projected result stays borrowed through all physical/native gates.
        if let Some(candidate) = slot.result {
            let projected_result = value.member("result")?.ok_or(Error("CORRUPT_STORE"))?;
            if codec == "file" {
                task_files::verify_stage_candidate_view(
                    connection,
                    profile,
                    admission,
                    name,
                    projected_result,
                    completion,
                )?;
                let available = sequence.checked_sub(1).ok_or(Error("CORRUPT_STORE"))?;
                task_files::verify_availability_candidate(
                    connection,
                    profile,
                    available,
                    projected_result,
                )?;
                let native_result = task_files::verify_result_candidate(
                    connection,
                    profile,
                    projected_result,
                    available,
                )?;
                return consume(Some(FieldRead::Value(&native_result)), sequence);
            } else {
                let result = match candidate {
                    ReadResult::Value(result) => result,
                    ReadResult::IndexedMissing => projected_result,
                };
                verify_inline_read(
                    connection,
                    profile,
                    result,
                    id.as_ref(),
                    sequence,
                    None,
                    None,
                    &mut None,
                )?;
                return consume(Some(result), sequence);
            }
        }
        consume(None, sequence)
    })
}

pub(super) fn ensure_count(
    connection: &Connection,
    id: &str,
    expected: usize,
) -> Result<(), Error> {
    let rows: i64 = connection
        .query_row(
            "SELECT count(*) FROM task_output_slots WHERE command_id=?1",
            [id],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    let facts: i64 = connection
        .query_row(
            "SELECT count(*) FROM facts WHERE entity_id=?1 AND kind=?2",
            params![id, KIND],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    let expected = i64::try_from(expected).map_err(|_| Error("RESOURCE_LIMIT"))?;
    if rows != expected || facts != expected {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

#[cfg(test)]
mod completion_leaf_read_tests {
    use super::*;

    #[test]
    #[ignore = "fresh private cut107 INDEPENDENT_NATIVE2_FIXTURE; read-only completion-subpath cost diagnostic"]
    fn retained_completion_admission_and_foreign_result_share_one_budget() {
        let ((outcome, work), counts) =
            complete_consumer_control::run(false, || complete_combined_reader("positive", None));
        assert_eq!(outcome, Ok(()));
        assert!(counts[0] > 0 && counts[1] > 0 && counts[2] > 0);
        eprintln!("COMPLETE_CONSUMER work={work} removed_passes_bytes_scope={counts:?}");
    }

    #[test]
    #[ignore = "fresh native-history-1; actual reviewed616 reader with ordinary validation/owned scope handoffs"]
    fn complete_consumer_reviewed616_reference() {
        let ((outcome, work), counts) =
            complete_consumer_control::run(true, || complete_combined_reader("positive", None));
        assert_eq!(outcome, Err(Error("RESOURCE_LIMIT")));
        assert_eq!(counts, [0; 3]);
        eprintln!("COMPLETE_CONSUMER reference work={work}");
    }

    #[test]
    #[ignore = "fresh native-history-1; complete consumer success and typed-table restoration in a savepoint"]
    fn complete_consumer_savepoint_restoration() {
        let ((outcome, _), _) =
            complete_consumer_control::run(false, || complete_combined_reader("savepoint", None));
        assert_eq!(outcome, Ok(()));
    }

    #[test]
    #[ignore = "fresh native-history-1; full shared-operation zero/short/exact/plus-one native budgets"]
    fn complete_consumer_whole_operation_frontiers() {
        let ((outcome, cost), _) =
            complete_consumer_control::run(false, || complete_combined_reader("positive", None));
        assert_eq!(outcome, Ok(()));
        for allowance in [0, cost - 1, cost, cost + 1] {
            let (old, counts) = complete_consumer_control::run(true, || {
                complete_combined_reader("positive", Some(allowance))
            });
            let (new, _) = complete_consumer_control::run(false, || {
                complete_combined_reader("positive", Some(allowance))
            });
            assert_eq!(counts, [0; 3]);
            assert_eq!(old.0, Err(Error("RESOURCE_LIMIT")));
            assert_eq!(
                new.0,
                if allowance < cost {
                    Err(Error("RESOURCE_LIMIT"))
                } else {
                    Ok(())
                }
            );
            eprintln!("COMPLETE_CONSUMER allowance={allowance} old={old:?} new={new:?}");
        }
    }

    #[test]
    #[ignore = "fresh native-history-1; coherent Definition/output/runtime forgeries under the full combined operation"]
    fn complete_consumer_native_error_priority() {
        for mode in ["definition", "outputs", "runtime"] {
            let (old, counts) =
                complete_consumer_control::run(true, || complete_combined_reader(mode, None));
            assert_eq!(counts, [0; 3]);
            let expected = if mode == "runtime" {
                Error("CORRUPT_STORE")
            } else {
                Error("CREDENTIAL_DRIVER_BINDING_MISMATCH")
            };
            assert_eq!(old.0, Err(expected));
            let frontier = old.1;
            for allowance in [0, frontier - 1, frontier, frontier + 1] {
                let (old, _) = complete_consumer_control::run(true, || {
                    complete_combined_reader(mode, Some(allowance))
                });
                let (new, _) = complete_consumer_control::run(false, || {
                    complete_combined_reader(mode, Some(allowance))
                });
                if old.0 == Err(expected) {
                    assert_eq!(
                        new.0, old.0,
                        "no new RESOURCE may precede the old native error"
                    );
                } else {
                    assert_eq!(old.0, Err(Error("RESOURCE_LIMIT")));
                    assert!(new.0 == old.0 || new.0 == Err(expected));
                }
                eprintln!(
                    "COMPLETE_CONSUMER native={mode} frontier={frontier} allowance={allowance} old={old:?} new={new:?}"
                );
            }
        }
    }

    fn replace_admission_copies(
        c: &Connection,
        id: &str,
        sequence: i64,
        full: &[u8],
        compact: &[u8],
    ) {
        let digest = identity::blob_digest(compact);
        assert_eq!(
            c.execute(
                "UPDATE runtime_admissions SET body=?2,body_digest=?3 WHERE command_id=?1",
                params![id, full, identity::blob_digest(full)]
            )
            .unwrap(),
            1
        );
        assert_eq!(
            c.execute(
                "UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE sequence=?1",
                params![sequence, compact, digest]
            )
            .unwrap(),
            1
        );
        assert_eq!(
            c.execute(
                "UPDATE intents SET receipt_body=?2,receipt_digest=?3 WHERE intent_id=?1",
                params![id, compact, digest]
            )
            .unwrap(),
            1
        );
        assert_eq!(c.execute("UPDATE read_projection_versions SET body=?2,body_digest=?3 WHERE entity_key=?1 AND projection_name='metadata' AND valid_from=?4",
            params![id, compact, digest, sequence]).unwrap(), 1);
    }

    fn complete_combined_reader(
        mode: &str,
        allowance: Option<usize>,
    ) -> (Result<(), Error>, usize) {
        // Full writer-shaped read sequence, not worker/publication qualification.
        // All preparation and native consumers share the original finite meter.
        let path = std::path::PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
        let p = flow_model::profile::parse(
            &std::fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
            true,
        )
        .unwrap();
        let root = Root::open(&path, false).unwrap();
        let _owner = Owner::acquire(&root, false).unwrap();
        let _guard = ContentGuard::shared(&root, false).unwrap();
        let descriptor = header(&root, &p).unwrap().unwrap();
        let mut c = sqlite::connect(&root.sqlite_path().unwrap(), &p, true, false).unwrap();
        sqlite::validate_schema(&c).unwrap();
        check_header(&c, &descriptor, &p).unwrap();
        let image = |c: &Connection| {
            let tables = c
                .prepare("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")
                .unwrap()
                .query_map([], |r| r.get::<_, String>(0))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            tables
                .into_iter()
                .map(|name| {
                    let mut statement = c
                        .prepare(&format!("SELECT * FROM \"{}\"", name.replace('"', "\"\"")))
                        .unwrap();
                    let columns = statement.column_count();
                    let rows = statement
                        .query_map([], |row| {
                            (0..columns)
                                .map(|column| row.get::<_, rusqlite::types::Value>(column))
                                .collect::<Result<Vec<_>, _>>()
                        })
                        .unwrap()
                        .collect::<Result<Vec<_>, _>>()
                        .unwrap();
                    (name, rows)
                })
                .collect::<Vec<_>>()
        };
        let original = image(&c);
        let original_admission = if mode != "positive" && mode != "savepoint" {
            let id = read_operation::completed_owner_witness::ID;
            let (sequence, raw, compact): (i64, Vec<u8>, Vec<u8>) = c.query_row(
                "SELECT a.committed_sequence,a.body,f.canonical_body FROM runtime_admissions a JOIN facts f ON f.sequence=a.committed_sequence WHERE a.command_id=?1",
                [id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            ).unwrap();
            let mut full: Value = serde_json::from_slice(&raw).unwrap();
            let mut fact: Value = serde_json::from_slice(&compact).unwrap();
            match mode {
                "definition" => {
                    let mut value = full["context"]["definition_id"]
                        .as_str()
                        .unwrap()
                        .to_owned();
                    let last = value.pop().unwrap();
                    value.push(if last == '0' { '1' } else { '0' });
                    full["context"]["definition_id"] = object!(value);
                    fact["context"]["definition_id"] = full["context"]["definition_id"].clone();
                }
                "outputs" => {
                    let name = full["context"]["declared_outputs"][0]["name"]
                        .as_str()
                        .unwrap()
                        .to_owned();
                    full["context"]["declared_outputs"][0]["name"] =
                        object!(format!("{name}_combined"));
                    fact["context"]["declared_outputs"] =
                        full["context"]["declared_outputs"].clone();
                }
                "runtime" => {
                    full["context"]["runtime_context"]["invocation_kind"]["value"]["value"] =
                        object!("INVALID");
                    if fact["context"].get("runtime_context").is_some() {
                        fact["context"]["runtime_context"] =
                            full["context"]["runtime_context"].clone();
                    }
                }
                _ => panic!("unknown combined native control"),
            }
            replace_admission_copies(
                &c,
                id,
                sequence,
                &canonical(&full, &p).unwrap(),
                &canonical(&fact, &p).unwrap(),
            );
            Some((sequence, raw, compact))
        } else {
            None
        };
        let before_read = image(&c);
        let (selected, workflow): (String, String) = c.query_row(
            "SELECT command_id,json_extract(CAST(body AS TEXT),'$.command.arguments.workflow_id') FROM runtime_admissions ORDER BY committed_sequence DESC LIMIT 1",
            [], |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap();
        let cut: i64 = c
            .query_row("SELECT last_sequence FROM workspace_header", [], |row| {
                row.get(0)
            })
            .unwrap();
        let changes = c.total_changes();
        let operation =
            read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now())
                .unwrap();
        if let Some(allowance) = allowance {
            let available = read_operation::remaining_work(&c);
            read_operation::step(&c, available - allowance).unwrap();
        }
        let start = read_operation::remaining_work(&c);
        let started = std::time::Instant::now();
        let outcome = (|| {
            let offered_profile = operation.created_profile().unwrap_or(&p);
            let initial = workflows::initial(&c, offered_profile, &workflow)?
                .ok_or(Error("WORKFLOW_NOT_FOUND"))?;
            println!(
                "COMPLETION_READ initial remaining={} elapsed_ns={}",
                read_operation::remaining_work(&c),
                started.elapsed().as_nanos()
            );
            expansion_publication::take_membership_gate_probe();
            let (cohort, mut pure_loan) = expansion_publication::enter_initial_dependency_capture(
                &c,
                offered_profile,
                &initial,
            )?;
            println!(
                "COMPLETION_READ prefix_components={:?}",
                expansion_publication::take_membership_gate_probe()
            );
            println!(
                "COMPLETION_READ dependency remaining={} elapsed_ns={}",
                read_operation::remaining_work(&c),
                started.elapsed().as_nanos()
            );
            // Match commit_task_completion_bounded's existing profile forwarding.
            // An equal external profile would introduce extra comparison work that
            // the real writer does not execute after entering this native scope.
            let profile_owner = read_operation::cohort_context(&c)?
                .map(|context| context.profile_owner(&c))
                .transpose()?;
            let profile = profile_owner.as_deref().unwrap_or(&p);
            let admission =
                runtime_admissions::load(&c, profile, &selected)?.ok_or(Error("CORRUPT_STORE"))?;
            println!(
                "COMPLETION_READ admission remaining={} elapsed_ns={}",
                read_operation::remaining_work(&c),
                started.elapsed().as_nanos()
            );
            // Select an existing independent Result for the same native task path.
            // verify_inline below, not this SQL selector, proves original authority.
            let bytes: Vec<u8> = c.query_row(
            "SELECT r.canonical_body FROM records r JOIN task_output_slots s ON s.result_id=r.record_id JOIN runtime_admissions a ON a.command_id=s.command_id WHERE s.codec='json' AND s.presence='PRESENT' AND a.command_id!=?1 AND json_extract(CAST(a.body AS TEXT),'$.command.arguments.task_path')=?2 ORDER BY s.committed_sequence LIMIT 1",
            params![selected, admission["command"]["arguments"]["task_path"].as_str()], |row| row.get(0),
        ).map_err(db_error)?;
            let result = json::parse(&bytes, p.limits)?;
            let foreign = read_operation::cohort_context(&c)?
                .and_then(|context| context.foreign_initial().cloned());
            drop(cohort);
            admit_write(&root, &c, profile)?;
            // Match the real writer's transaction gap. No prefix authority is carried
            // across it, and these ordinary APIs share the original finite meter.
            let tx = c
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(db_error)?;
            if mode == "savepoint" {
                tx.execute_batch("SAVEPOINT complete_consumer_read")
                    .map_err(db_error)?;
            }
            println!(
                "COMPLETION_READ transaction remaining={} elapsed_ns={}",
                read_operation::remaining_work(&tx),
                started.elapsed().as_nanos()
            );
            expansion_publication::take_digest_loan_hits();
            let ((outcome, observed), alignment_hits) =
                runtime_admissions::construction_owner_control::run(false, || {
                    read_operation::completed_owner_witness::with(&tx, || {
                        verify_inline(
                            &tx,
                            profile,
                            &result,
                            &selected,
                            cut + 1,
                            foreign.as_ref(),
                            Some(&initial),
                            &mut pure_loan,
                        )
                    })
                });
            let loan_hits = expansion_publication::take_digest_loan_hits();
            println!(
                "COMPLETE_CONSUMER mode={mode} observation={observed:?} alignment_hits={alignment_hits} loan_hits={loan_hits}"
            );
            if outcome == Ok(()) {
                assert_eq!(observed.headers, [1, 1]);
                assert_eq!(observed.ready, [1, 1]);
                assert_eq!(observed.definitions, [1, 1]);
                assert_eq!(observed.definition_rejections, [0, 0]);
                assert_eq!(observed.output_rejections, [0, 0]);
                assert_eq!((observed.owner_sequence, observed.history_cut), (43, 56));
                assert!(
                    observed.current_prefix && observed.transaction && observed.unchanged_interval
                );
                assert_eq!((alignment_hits, loan_hits), (1, 1));
            } else if outcome == Err(Error("CREDENTIAL_DRIVER_BINDING_MISMATCH")) {
                assert_eq!(
                    loan_hits, 1,
                    "real work30 loan precedes the independent inner FULL gate"
                );
                assert_eq!(observed.qualified, 1);
                assert_eq!(observed.ready, [0, 1]);
                assert_eq!(observed.definitions, [0, 1]);
                if mode == "definition" {
                    assert_eq!(observed.definition_rejections, [0, 1]);
                }
                if mode == "outputs" {
                    assert_eq!(observed.output_rejections, [0, 1]);
                }
            }
            println!(
                "COMPLETION_READ foreign_result outcome={outcome:?} remaining={} elapsed_ns={}",
                read_operation::remaining_work(&tx),
                started.elapsed().as_nanos()
            );
            println!(
                "COMPLETION_READ foreign_prefix_components={:?}",
                expansion_publication::take_membership_gate_probe()
            );
            if mode == "savepoint" && outcome != Err(Error("RESOURCE_LIMIT")) {
                tx.execute_batch(
                    "ROLLBACK TO complete_consumer_read; RELEASE complete_consumer_read",
                )
                .map_err(db_error)?;
            }
            tx.rollback().map_err(db_error)?;
            outcome
        })();
        let work = start - read_operation::remaining_work(&c);
        if outcome == Err(Error("RESOURCE_LIMIT")) {
            assert_eq!(read_operation::step(&c, 0), Err(Error("RESOURCE_LIMIT")));
        }
        let outcome = operation.finish(&c, outcome);
        println!("COMPLETION_READ finish outcome={outcome:?}");
        assert_eq!(
            image(&c),
            before_read,
            "complete reader changes no typed table"
        );
        assert_eq!(c.total_changes(), changes);
        assert_eq!(
            c.query_row("SELECT last_sequence FROM workspace_header", [], |row| row
                .get::<_, i64>(
                0
            ))
            .unwrap(),
            cut
        );
        if let Some((sequence, raw, compact)) = original_admission {
            replace_admission_copies(
                &c,
                read_operation::completed_owner_witness::ID,
                sequence,
                &raw,
                &compact,
            );
        }
        assert_eq!(image(&c), original);
        (outcome, work)
    }

    #[test]
    #[ignore = "fresh private cut107 INDEPENDENT_NATIVE2_FIXTURE; cold original producer completion control"]
    fn cold_earlier_completion_validates_through_later_cohort_history() {
        let path = std::path::PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
        let p = flow_model::profile::parse(
            &std::fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
            true,
        )
        .unwrap();
        let root = Root::open(&path, false).unwrap();
        let _owner = Owner::acquire(&root, false).unwrap();
        let _guard = ContentGuard::shared(&root, false).unwrap();
        let descriptor = header(&root, &p).unwrap().unwrap();
        let c = sqlite::connect(&root.sqlite_path().unwrap(), &p, true, false).unwrap();
        sqlite::validate_schema(&c).unwrap();
        check_header(&c, &descriptor, &p).unwrap();
        // Selection is not authority: the complete native reader below proves
        // the receipt and the later cohort's historical dependency independently.
        let id: String = c.query_row(
            "SELECT t.command_id FROM task_completions t JOIN runtime_admissions a USING(command_id) WHERE json_extract(CAST(a.body AS TEXT),'$.command.arguments.task_path') LIKE 'work.__map_%' ORDER BY t.committed_sequence LIMIT 1",
            [], |row| row.get(0),
        ).unwrap();
        let cut = publication::cut(&c).unwrap();
        let changes = c.total_changes();
        let operation =
            read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now())
                .unwrap();
        let profile = operation.created_profile().unwrap();
        let outcome = task_completions::read(&c, profile, &id);
        println!(
            "COLD_COMPLETION outcome={:?} remaining={}",
            outcome.as_ref().map(|r| r.is_some()),
            read_operation::remaining_work(&c)
        );
        let receipt = operation.finish(&c, outcome).unwrap().unwrap();
        assert_eq!(receipt["command_id"], id);
        assert_eq!(c.total_changes(), changes);
        assert_eq!(publication::cut(&c).unwrap(), cut);
    }

    fn completed_owner_transaction_witness(mode: &str) -> (Result<bool, Error>, usize) {
        completed_owner_transaction_witness_at(mode, None)
    }

    fn completed_owner_transaction_witness_at(
        mode: &str,
        allowance: Option<usize>,
    ) -> (Result<bool, Error>, usize) {
        let with_hint = mode.starts_with("hint-");
        let mode = mode.strip_prefix("hint-").unwrap_or(mode);
        let reference = mode == "reference";
        let mode = if reference { "positive" } else { mode };
        let fallback = with_hint && mode != "positive";
        let with_loan = with_hint || mode.starts_with("loan-");
        let mode = mode.strip_prefix("loan-").unwrap_or(mode);
        use read_operation::completed_owner_witness::{self as witness, ID};
        let path = std::path::PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
        let p = flow_model::profile::parse(
            &std::fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
            true,
        )
        .unwrap();
        assert_eq!(p.limits.nodes, 200_000);
        let root = Root::open(&path, false).unwrap();
        let _owner = Owner::acquire(&root, false).unwrap();
        let _content = ContentGuard::shared(&root, false).unwrap();
        let c = sqlite::connect(&root.sqlite_path().unwrap(), &p, true, false).unwrap();
        sqlite::validate_schema(&c).unwrap();
        check_header(&c, &header(&root, &p).unwrap().unwrap(), &p).unwrap();
        let image = || {
            let tables = c
                .prepare("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")
                .unwrap()
                .query_map([], |r| r.get::<_, String>(0))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            tables
                .into_iter()
                .map(|name| {
                    let mut statement = c
                        .prepare(&format!("SELECT * FROM \"{}\"", name.replace('"', "\"\"")))
                        .unwrap();
                    let columns = statement.column_count();
                    let rows = statement
                        .query_map([], |row| {
                            (0..columns)
                                .map(|column| row.get::<_, rusqlite::types::Value>(column))
                                .collect::<Result<Vec<_>, _>>()
                        })
                        .unwrap()
                        .collect::<Result<Vec<_>, _>>()
                        .unwrap();
                    (name, rows)
                })
                .collect::<Vec<_>>()
        };
        let original = image();
        let cut = publication::cut(&c).unwrap();
        assert_eq!(cut, 107);
        let (sequence, completion): (i64, Vec<u8>) = c
            .query_row(
                "SELECT committed_sequence,body FROM task_completions WHERE command_id=?1",
                [ID],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(sequence, 43);
        let expected: Value = serde_json::from_slice(&completion).unwrap();
        let completion_digest = identity::blob_digest(&completion);
        c.execute_batch("BEGIN IMMEDIATE; SAVEPOINT completed_owner_witness")
            .unwrap();
        assert!(!c.is_autocommit());
        if mode != "positive" && !fallback {
            let (admitted, raw): (i64, Vec<u8>) = c
                .query_row(
                    "SELECT committed_sequence,body FROM runtime_admissions WHERE command_id=?1",
                    [ID],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            let compact: Vec<u8> = c
                .query_row(
                    "SELECT canonical_body FROM facts WHERE sequence=?1",
                    [admitted],
                    |r| r.get(0),
                )
                .unwrap();
            let mut full: Value = serde_json::from_slice(&raw).unwrap();
            let mut fact: Value = serde_json::from_slice(&compact).unwrap();
            assert_eq!(
                full["context"]["definition_id"],
                fact["context"]["definition_id"]
            );
            if mode == "definition" {
                let mut id = full["context"]["definition_id"]
                    .as_str()
                    .unwrap()
                    .to_owned();
                assert!(id.starts_with("definition:sha256:"));
                let last = id.pop().unwrap();
                id.push(if last == '0' { '1' } else { '0' });
                full["context"]["definition_id"] = object!(id);
                fact["context"]["definition_id"] = full["context"]["definition_id"].clone();
            } else {
                assert_eq!(mode, "outputs");
                let outputs = full["context"]["declared_outputs"].as_array_mut().unwrap();
                assert!(!outputs.is_empty());
                let name = outputs[0]["name"].as_str().unwrap().to_owned();
                outputs[0]["name"] = object!(format!("{name}_witness"));
                fact["context"]["declared_outputs"] = full["context"]["declared_outputs"].clone();
            }
            // Coherent negative DATA only. Native construction/Definition,
            // command, completion, outputs, records and all sequences stay exact.
            let raw = canonical(&full, &p).unwrap();
            let compact = canonical(&fact, &p).unwrap();
            let digest = identity::blob_digest(&compact);
            assert_eq!(
                c.execute(
                    "UPDATE runtime_admissions SET body=?2,body_digest=?3 WHERE command_id=?1",
                    params![ID, raw, identity::blob_digest(&raw)]
                )
                .unwrap(),
                1
            );
            assert_eq!(
                c.execute(
                    "UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE sequence=?1",
                    params![admitted, compact, digest]
                )
                .unwrap(),
                1
            );
            assert_eq!(
                c.execute(
                    "UPDATE intents SET receipt_body=?2,receipt_digest=?3 WHERE intent_id=?1",
                    params![ID, compact, digest]
                )
                .unwrap(),
                1
            );
            assert_eq!(c.execute("UPDATE read_projection_versions SET body=?2,body_digest=?3 WHERE entity_key=?1 AND projection_name='metadata' AND valid_from=?4",
                params![ID, compact, digest, admitted]).unwrap(), 1);
        }
        let before_read = image();
        let mut changes = c.total_changes();
        let operation =
            read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now())
                .unwrap();
        let profile = operation.created_profile().unwrap();
        let source = if with_loan {
            let workflow: String = c
                .query_row(
                    "SELECT command_id FROM workflows ORDER BY intended_sequence DESC LIMIT 1",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            Some(workflows::initial(&c, profile, &workflow).unwrap().unwrap())
        } else {
            None
        };
        let (guard, mut loan) = if let Some(source) = &source {
            expansion_publication::enter_initial_dependency_capture(&c, profile, source).unwrap()
        } else {
            (None, None)
        };
        let _profile_owner = if with_loan {
            assert!(
                loan.is_some(),
                "the complete second-workflow source prefix must pass after forging the foreign admission"
            );
            read_operation::cohort_context(&c)
                .unwrap()
                .map(|context| context.profile_owner(&c))
                .transpose()
                .unwrap()
        } else {
            None
        };
        let foreign = if with_loan {
            read_operation::cohort_context(&c)
                .unwrap()
                .and_then(|context| context.foreign_initial().cloned())
        } else {
            None
        };
        drop(guard);
        if fallback {
            match mode {
                "write" => {
                    c.execute(
                        "UPDATE workspace_header SET last_sequence=last_sequence",
                        [],
                    )
                    .unwrap();
                }
                "rollback" => {
                    c.execute_batch("SAVEPOINT alignment_local; UPDATE workspace_header SET last_sequence=last_sequence; ROLLBACK TO alignment_local; RELEASE alignment_local").unwrap();
                }
                "autocommit" => {
                    c.execute_batch("RELEASE completed_owner_witness; COMMIT")
                        .unwrap();
                }
                "construction" => {
                    let intent = foreign.as_ref().unwrap()["construction"]["intent_id"]
                        .as_str()
                        .unwrap();
                    assert_eq!(
                        c.execute(
                            "UPDATE constructions SET body=X'7b7d' WHERE intent_id=?1",
                            [intent]
                        )
                        .unwrap(),
                        1
                    );
                }
                "nohint" | "wrongworkflow" | "crossoperation" => {}
                _ => panic!("unknown alignment fallback"),
            }
            changes = c.total_changes();
        }
        let operation = if mode == "crossoperation" {
            operation.finish(&c, Ok(())).unwrap();
            read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now())
                .unwrap()
        } else {
            operation
        };
        let profile = operation.created_profile().unwrap();
        expansion_publication::take_digest_loan_hits();
        if let Some(allowance) = allowance {
            let remaining = read_operation::remaining_work(&c);
            read_operation::step(&c, remaining - allowance).unwrap();
        }
        let consumer_start = read_operation::remaining_work(&c);
        let (outcome, observed) = witness::with(&c, || {
            if with_loan {
                task_completions::read_with_pure_inputs(
                    &c,
                    profile,
                    ID,
                    match mode {
                        "nohint" => None,
                        "wrongworkflow" => source.as_ref(),
                        _ => foreign.as_ref(),
                    },
                    source.as_ref(),
                    &mut loan,
                )
            } else {
                task_completions::read(&c, profile, ID)
            }
        });
        let borrowed = expansion_publication::take_digest_loan_hits();
        if with_loan && !fallback && allowance.is_none() {
            assert!(
                loan.is_none(),
                "work's pure template is consumed exactly once"
            );
            assert_eq!(
                borrowed, 1,
                "must hit work30's digest loan before reaching the independent qualified inner forgery"
            );
        }
        let remaining = read_operation::remaining_work(&c);
        if outcome == Err(Error("RESOURCE_LIMIT")) {
            assert_eq!(read_operation::step(&c, 0), Err(Error("RESOURCE_LIMIT")));
        }
        let outcome = operation.finish(&c, outcome);
        eprintln!(
            "COMPLETED_OWNER_RESULT mode={mode} loan={with_loan} outcome={:?} work={} observation={observed:?} shell={}",
            outcome.as_ref().map(|value| value.is_some()),
            200_000 - remaining,
            std::mem::size_of::<read_operation::ReadValue>()
        );
        if mode != "construction" {
            assert_eq!(
                image(),
                before_read,
                "native read must change no logical table"
            );
        }
        assert_eq!(c.total_changes(), changes);
        assert_eq!(publication::cut(&c).unwrap(), cut);
        assert_eq!(c.is_autocommit(), mode == "autocommit");
        let (raw, stored_sequence): (Vec<u8>, i64) = c
            .query_row(
                "SELECT body,committed_sequence FROM task_completions WHERE command_id=?1",
                [ID],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(raw, completion);
        assert_eq!(identity::blob_digest(&raw), completion_digest);
        assert_eq!(stored_sequence, 43);
        // Roll back even the deliberate fixture corruption before evaluating the
        // gate assertions. Failed controls retain their complete fixture/log.
        if !c.is_autocommit() {
            c.execute_batch(
                "ROLLBACK TO completed_owner_witness; RELEASE completed_owner_witness; ROLLBACK",
            )
            .unwrap();
        }
        assert_eq!(image(), original);
        let summary = (
            outcome
                .as_ref()
                .map(|value| value.is_some())
                .map_err(|error| *error),
            consumer_start - remaining,
        );
        if allowance.is_some() && summary.0 == Err(Error("RESOURCE_LIMIT")) {
            return summary;
        }
        if fallback {
            if mode == "construction" {
                assert_eq!(summary.0, Err(Error("CORRUPT_STORE")));
            }
            return summary;
        }
        if reference && outcome == Err(Error("RESOURCE_LIMIT")) {
            assert_eq!(observed.ready, [1, 1]);
            assert_eq!(observed.definitions, [1, 1]);
            assert!(observed.current_prefix && observed.unchanged_interval);
            return summary;
        }
        assert!(observed.transaction && observed.unchanged_interval);
        assert_eq!(observed.headers, [1, 1]);
        assert_eq!(
            observed.qualified, 1,
            "must enter the qualified waiting FULL frame"
        );
        assert_eq!(observed.ready[1], 1);
        if mode == "positive" {
            let receipt = outcome.unwrap().unwrap();
            assert_eq!(*receipt, expected);
            assert_eq!(observed.ready, [1, 1]);
            assert_eq!(
                observed.definitions,
                [1, 1],
                "both original full suffixes must execute"
            );
            assert_eq!(observed.definition_rejections, [0, 0]);
            assert_eq!(observed.output_rejections, [0, 0]);
            assert_eq!(observed.history_cut, 56);
            assert_eq!(observed.owner_sequence, 43);
            assert_ne!(observed.owner_pointer, 0);
            assert!(observed.current_prefix);
        } else {
            assert_eq!(
                outcome.err(),
                Some(Error("CREDENTIAL_DRIVER_BINDING_MISMATCH"))
            );
            assert_eq!(
                observed.ready,
                [0, 1],
                "parent must still be waiting, not at credential derivation"
            );
            assert_eq!(observed.definitions, [0, 1]);
            assert_eq!(
                observed.owner_pointer, 0,
                "a rejected inner candidate is not completed data"
            );
            if mode == "definition" {
                assert_eq!(observed.definition_rejections, [0, 1]);
                assert_eq!(observed.output_rejections, [0, 0]);
            } else {
                assert_eq!(observed.definition_rejections, [0, 0]);
                assert_eq!(observed.output_rejections, [0, 1]);
            }
        }
        summary
    }

    #[test]
    #[ignore = "fresh private native-history-1; original completed43 full reader in BEGIN IMMEDIATE"]
    fn completed_owner_witness_transaction_positive() {
        assert_eq!(completed_owner_transaction_witness("positive").0, Ok(true));
    }

    #[test]
    #[ignore = "fresh native-history-1; genuine supplied native hint in held transaction"]
    fn construction_owner_supplied_hint_positive() {
        let ((result, _), hits) =
            runtime_admissions::construction_owner_control::run(false, || {
                completed_owner_transaction_witness("hint-positive")
            });
        assert_eq!(result, Ok(true));
        assert!(hits > 0);
        eprintln!("CONSTRUCTION_OWNER aligned hits={hits}");
    }

    #[test]
    #[ignore = "fresh native-history-1; real fresh-owner comparison reference, no synthetic charge"]
    fn construction_owner_supplied_hint_reference() {
        let ((result, _), hits) = runtime_admissions::construction_owner_control::run(true, || {
            completed_owner_transaction_witness("hint-reference")
        });
        assert!(matches!(result, Ok(true) | Err(Error("RESOURCE_LIMIT"))));
        assert_eq!(hits, 0);
    }

    #[test]
    #[ignore = "fresh native-history-1; actual static misses preserve old errors/work/latch and rollback"]
    fn construction_owner_supplied_hint_fallbacks() {
        for mode in [
            "autocommit",
            "write",
            "rollback",
            "construction",
            "nohint",
            "wrongworkflow",
            "crossoperation",
        ] {
            let (old, old_hits) = runtime_admissions::construction_owner_control::run(true, || {
                completed_owner_transaction_witness(&format!("hint-{mode}"))
            });
            let (new, hits) = runtime_admissions::construction_owner_control::run(false, || {
                completed_owner_transaction_witness(&format!("hint-{mode}"))
            });
            assert_eq!((old_hits, hits), (0, 0), "{mode}");
            assert_eq!(old, new, "no new SQL/debit or earlier refusal on {mode}");
            eprintln!("CONSTRUCTION_OWNER fallback={mode} old={old:?} new={new:?} hits={hits}");
        }
    }

    #[test]
    #[ignore = "fresh native-history-1; unchanged real native suffix at zero/short/exact/plus-one allowances"]
    fn construction_owner_supplied_hint_frontiers() {
        let ((result, cost), hits) =
            runtime_admissions::construction_owner_control::run(false, || {
                completed_owner_transaction_witness("hint-positive")
            });
        assert_eq!(result, Ok(true));
        assert!(hits > 0);
        for allowance in [0, cost - 1, cost, cost + 1] {
            let (old, old_hits) = runtime_admissions::construction_owner_control::run(true, || {
                completed_owner_transaction_witness_at("hint-reference", Some(allowance))
            });
            let (new, _) = runtime_admissions::construction_owner_control::run(false, || {
                completed_owner_transaction_witness_at("hint-positive", Some(allowance))
            });
            assert_eq!(old_hits, 0);
            assert_eq!(old.0, Err(Error("RESOURCE_LIMIT")));
            assert_eq!(
                new.0,
                if allowance < cost {
                    Err(Error("RESOURCE_LIMIT"))
                } else {
                    Ok(true)
                }
            );
            eprintln!("CONSTRUCTION_OWNER allowance={allowance} old={old:?} new={new:?}");
        }
    }

    #[test]
    #[ignore = "fresh native-history-1; actual owned allocation reference, no simulated charges"]
    fn completed_owner_borrowed_allocation_owned_reference() {
        let ((result, _), hits) = borrowed_allocation_control::run(true, || {
            completed_owner_transaction_witness("positive")
        });
        assert_eq!(result, Ok(true));
        assert_eq!(hits, 0);
        eprintln!("BORROWED_ALLOCATION owned=true hits={hits}");
    }

    #[test]
    #[ignore = "fresh native-history-1; borrowed mapped task, both complete native suffixes retained"]
    fn completed_owner_borrowed_allocation_native_positive() {
        let ((result, _), hits) = borrowed_allocation_control::run(false, || {
            completed_owner_transaction_witness("positive")
        });
        assert_eq!(result, Ok(true));
        assert!(hits > 0);
        eprintln!("BORROWED_ALLOCATION owned=false hits={hits}");
    }

    #[test]
    #[ignore = "fresh private native-history-1; coherent admission Definition forgery reaches qualified FULL authority"]
    fn completed_owner_witness_bootstrap_definition_authority() {
        assert_eq!(
            completed_owner_transaction_witness("definition").0,
            Err(Error("CREDENTIAL_DRIVER_BINDING_MISMATCH"))
        );
    }

    #[test]
    #[ignore = "fresh private native-history-1; coherent admission output forgery with unchanged Result bytes"]
    fn completed_owner_witness_bootstrap_output_authority() {
        assert_eq!(
            completed_owner_transaction_witness("outputs").0,
            Err(Error("CREDENTIAL_DRIVER_BINDING_MISMATCH"))
        );
    }

    #[test]
    #[ignore = "fresh native-history-1; loan HIT before qualified inner43 FULL Definition forgery"]
    fn completed_owner_loan_bootstrap_definition_authority() {
        assert_eq!(
            completed_owner_transaction_witness("loan-definition").0,
            Err(Error("CREDENTIAL_DRIVER_BINDING_MISMATCH"))
        );
    }

    #[test]
    #[ignore = "fresh native-history-1; loan HIT before qualified inner43 FULL output contract forgery"]
    fn completed_owner_loan_bootstrap_output_authority() {
        assert_eq!(
            completed_owner_transaction_witness("loan-outputs").0,
            Err(Error("CREDENTIAL_DRIVER_BINDING_MISMATCH"))
        );
    }

    #[test]
    #[ignore = "fresh private cut107 INDEPENDENT_NATIVE2_FIXTURE; native original-error differential"]
    fn cold_completion_bootstrap_preserves_native_error_priority_at_thresholds() {
        cold_completion_priority_control(false);
    }

    #[test]
    #[ignore = "fresh native-history-1; genuine owned/borrowed native error frontiers at unchanged 200k"]
    fn completed_owner_borrowed_allocation_preserves_native_error_frontiers() {
        cold_completion_priority_control(true);
    }

    fn cold_completion_priority_control(allocation_only: bool) {
        let path = std::path::PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
        let p = flow_model::profile::parse(
            &std::fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
            true,
        )
        .unwrap();
        let root = Root::open(&path, false).unwrap();
        let _owner = Owner::acquire(&root, false).unwrap();
        let _guard = ContentGuard::shared(&root, false).unwrap();
        let c = sqlite::connect(&root.sqlite_path().unwrap(), &p, true, false).unwrap();
        let descriptor = header(&root, &p).unwrap().unwrap();
        sqlite::validate_schema(&c).unwrap();
        check_header(&c, &descriptor, &p).unwrap();
        let (id, original): (String, Vec<u8>) = c.query_row(
            "SELECT t.command_id,t.body FROM task_completions t JOIN runtime_admissions a USING(command_id) WHERE json_extract(CAST(a.body AS TEXT),'$.command.arguments.task_path') LIKE 'work.__map_%' ORDER BY t.committed_sequence LIMIT 1",
            [], |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap();
        let cut = publication::cut(&c).unwrap();
        let bad = format!("sha256:{}", "0".repeat(64));
        let mut displaced = Vec::new();
        for mode in [
            "digest",
            "parse",
            "canonical",
            "header",
            "prefix-foreign-projection",
            "native-definition",
            "native-outputs",
            "native-context-closure",
        ] {
            if !allocation_only && mode.starts_with("native-") {
                continue;
            }
            c.execute_batch("SAVEPOINT completion_priority").unwrap();
            if mode == "digest" {
                c.execute(
                    "UPDATE task_completions SET body_digest=?2 WHERE command_id=?1",
                    params![id, bad],
                )
                .unwrap();
            } else if mode == "prefix-foreign-projection" {
                assert_eq!(c.execute("UPDATE read_projection_versions SET body_digest=?1 WHERE valid_from=(SELECT max(sequence) FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED') AND projection_name='workflow-expansion-child'", [&bad]).unwrap(), 1);
            } else if mode.starts_with("native-") {
                let (sequence, raw, compact): (i64, Vec<u8>, Vec<u8>) = c.query_row(
                    "SELECT a.committed_sequence,a.body,f.canonical_body FROM runtime_admissions a JOIN facts f ON f.sequence=a.committed_sequence WHERE a.command_id=?1",
                    [&id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                ).unwrap();
                let mut full: Value = serde_json::from_slice(&raw).unwrap();
                let mut fact: Value = serde_json::from_slice(&compact).unwrap();
                let field = match mode {
                    "native-definition" => "definition_id",
                    "native-outputs" => "declared_outputs",
                    _ => "unexpected_context_field",
                };
                match mode {
                    "native-definition" => {
                        let mut value = full["context"][field].as_str().unwrap().to_owned();
                        let last = value.pop().unwrap();
                        value.push(if last == '0' { '1' } else { '0' });
                        full["context"][field] = object!(value);
                    }
                    "native-outputs" => {
                        let name = full["context"][field][0]["name"]
                            .as_str()
                            .unwrap()
                            .to_owned();
                        full["context"][field][0]["name"] = object!(format!("{name}_frontier"));
                    }
                    _ => full["context"][field] = object!(false),
                }
                fact["context"][field] = full["context"][field].clone();
                let raw = canonical(&full, &p).unwrap();
                let compact = canonical(&fact, &p).unwrap();
                let digest = identity::blob_digest(&compact);
                assert_eq!(
                    c.execute(
                        "UPDATE runtime_admissions SET body=?2,body_digest=?3 WHERE command_id=?1",
                        params![id, raw, identity::blob_digest(&raw)]
                    )
                    .unwrap(),
                    1
                );
                assert_eq!(
                    c.execute(
                        "UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE sequence=?1",
                        params![sequence, compact, digest]
                    )
                    .unwrap(),
                    1
                );
                assert_eq!(
                    c.execute(
                        "UPDATE intents SET receipt_body=?2,receipt_digest=?3 WHERE intent_id=?1",
                        params![id, compact, digest]
                    )
                    .unwrap(),
                    1
                );
                assert_eq!(c.execute("UPDATE read_projection_versions SET body=?2,body_digest=?3 WHERE entity_key=?1 AND projection_name='metadata' AND valid_from=?4",
                    params![id, compact, digest, sequence]).unwrap(), 1);
            } else {
                let raw = match mode {
                    "parse" => b"{".to_vec(),
                    "canonical" => [b" ".as_slice(), &original].concat(),
                    "header" => {
                        let mut body = json::parse(&original, p.limits).unwrap();
                        body["resources_released"] = object!(false);
                        canonical(&body, &p).unwrap()
                    }
                    _ => unreachable!(),
                };
                let digest = identity::blob_digest(&raw);
                assert_eq!(
                    c.execute(
                        "UPDATE task_completions SET body=?2,body_digest=?3 WHERE command_id=?1",
                        params![id, raw, digest]
                    )
                    .unwrap(),
                    1
                );
                assert_eq!(c.execute("UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE entity_id=?1 AND kind='TASK_COMPLETED'", params![id, raw, digest]).unwrap(), 1);
            }
            let changes = c.total_changes();
            let run = |disabled, allowance: Option<usize>| {
                let operation = read_operation::Operation::begin_at_root(
                    &c,
                    &p,
                    &root,
                    std::time::Instant::now(),
                )
                .unwrap();
                let profile = operation.created_profile().unwrap();
                let before = read_operation::remaining_work(&c);
                if let Some(allowance) = allowance {
                    read_operation::step(&c, before - allowance).unwrap();
                }
                let start = read_operation::remaining_work(&c);
                if allocation_only {
                    let miss = expansion_publication::CohortContext::with_contextual_allocation(
                        &c,
                        profile,
                        &id,
                        |_| -> Result<(), Error> {
                            panic!("no cohort may invoke the borrowed consumer");
                        },
                    )
                    .unwrap();
                    assert!(miss.is_none());
                    assert_eq!(read_operation::remaining_work(&c), start);
                }
                let ((result, entries), hits) =
                    borrowed_allocation_control::run(allocation_only && disabled, || {
                        read_operation::with_completion_bootstrap_differential(
                            !allocation_only && disabled,
                            || {
                                task_completions::read(&c, profile, &id)
                                    .map(|receipt| receipt.is_some())
                            },
                        )
                    });
                let work = start - read_operation::remaining_work(&c);
                if result == Err(Error("RESOURCE_LIMIT")) {
                    assert_eq!(read_operation::step(&c, 0), Err(Error("RESOURCE_LIMIT")));
                }
                if allocation_only && disabled {
                    assert_eq!(hits, 0, "reference must execute the real owned lane");
                }
                (operation.finish(&c, result), work, entries)
            };
            let baseline = run(true, None);
            let expected_error = if ["native-definition", "native-outputs"].contains(&mode) {
                Error("CREDENTIAL_DRIVER_BINDING_MISMATCH")
            } else {
                Error("CORRUPT_STORE")
            };
            assert_eq!(baseline.0, Err(expected_error), "{mode}");
            if mode.starts_with("prefix-")
                || ["native-definition", "native-outputs"].contains(&mode)
            {
                assert!(baseline.2 > 0, "must reach prefix bootstrap gate");
            } else if mode != "native-context-closure" {
                assert_eq!(baseline.2, 0, "{mode} must refuse before bootstrap");
            }
            // The optional foreign SQL match chooses its path using remaining
            // work. A full-budget cost is therefore not the exact error frontier
            // (native30 demonstrates the 75-unit difference). Locate that
            // frontier in the ORIGINAL lane only, by a finite bisection of this
            // unchanged profile. The changed lane is never used for calibration.
            let mut low = 0;
            let mut high = p.limits.nodes;
            while high - low > 1 {
                let middle = low + (high - low) / 2;
                match run(true, Some(middle)).0 {
                    Err(Error("RESOURCE_LIMIT")) => low = middle,
                    Err(error) if error == expected_error => high = middle,
                    other => panic!("{mode}: unexpected original frontier outcome {other:?}"),
                }
            }
            for allowance in [0, high - 1, high, high + 1] {
                let old = run(true, Some(allowance));
                let new = run(false, Some(allowance));
                println!(
                    "BOOTSTRAP_PRIORITY allocation_only={allocation_only} mode={mode} allowance={allowance} old={old:?} new={new:?}"
                );
                if old.0 != new.0 && (!allocation_only || old.0 == Err(expected_error)) {
                    displaced.push((mode, allowance, old.0, new.0));
                }
                assert_eq!(
                    old.0,
                    Err(if allowance < high {
                        Error("RESOURCE_LIMIT")
                    } else {
                        expected_error
                    }),
                    "{mode}: original threshold must be exact"
                );
            }
            assert_eq!(c.total_changes(), changes);
            assert_eq!(publication::cut(&c).unwrap(), cut);
            c.execute_batch("ROLLBACK TO completion_priority; RELEASE completion_priority")
                .unwrap();
        }
        assert!(
            displaced.is_empty(),
            "original native errors displaced: {displaced:?}"
        );
    }

    #[test]
    #[ignore = "fresh private cut107 INDEPENDENT_NATIVE2_FIXTURE; genuine discovery size handoff"]
    fn verified_discovery_size_handoff_keeps_distinct_offer_validation_and_latching() {
        let path = std::path::PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
        let p = flow_model::profile::parse(
            &std::fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
            true,
        )
        .unwrap();
        let root = Root::open(&path, false).unwrap();
        let _owner = Owner::acquire(&root, false).unwrap();
        let _guard = ContentGuard::shared(&root, false).unwrap();
        let c = sqlite::connect(&root.sqlite_path().unwrap(), &p, true, false).unwrap();
        let descriptor = header(&root, &p).unwrap().unwrap();
        sqlite::validate_schema(&c).unwrap();
        check_header(&c, &descriptor, &p).unwrap();
        let intent: String = c.query_row(
            "SELECT intent_id FROM intents WHERE operation='publish_keyed_discovery' ORDER BY committed_sequence LIMIT 1", [], |row| row.get(0),
        ).unwrap();
        let changes = c.total_changes();
        let cut = publication::cut(&c).unwrap();
        let operation =
            read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now())
                .unwrap();
        let profile = operation.created_profile().unwrap();
        let discovery = discovery_publication::DiscoveryReader {
            connection: &c,
            profile,
            root: &root,
        }
        .read_prepared(&intent)
        .unwrap()
        .unwrap();
        let before = read_operation::remaining_work(&c);
        assert!(discovery.size_admitted_for(profile));
        expansion_publication::charge_discovery_sizing(&c, profile, &discovery).unwrap();
        assert_eq!(before - read_operation::remaining_work(&c), 1);
        let measurement = identity::canonical_measure(discovery.value(), profile.limits).unwrap();
        let copied = profile.clone();
        assert!(!discovery.size_admitted_for(&copied));
        let before = read_operation::remaining_work(&c);
        expansion_publication::charge_discovery_sizing(&c, &copied, &discovery).unwrap();
        assert_eq!(
            before - read_operation::remaining_work(&c),
            measurement.work_units()
        );
        for field in ["bytes", "nodes", "depth", "integer_digits"] {
            let mut offered = copied.clone();
            match field {
                "bytes" => offered.limits.bytes = 1,
                "nodes" => offered.limits.nodes = 1,
                "depth" => offered.limits.depth = 0,
                "integer_digits" => offered.limits.integer_digits = 0,
                _ => unreachable!(),
            }
            assert_eq!(offered.profile_id, profile.profile_id);
            assert!(!discovery.size_admitted_for(&offered));
            let expected = identity::canonical_measure(discovery.value(), offered.limits)
                .err()
                .unwrap();
            assert_eq!(
                expansion_publication::charge_discovery_sizing(&c, &offered, &discovery),
                Err(expected)
            );
        }
        let remaining = read_operation::remaining_work(&c);
        read_operation::step(&c, remaining - (measurement.work_units() - 1)).unwrap();
        assert_eq!(
            expansion_publication::charge_discovery_sizing(&c, &copied, &discovery),
            Err(Error("RESOURCE_LIMIT"))
        );
        // A later exact-owner handoff cannot clear a failed distinct-offer debit.
        assert_eq!(
            expansion_publication::charge_discovery_sizing(&c, profile, &discovery),
            Err(Error("RESOURCE_LIMIT"))
        );
        drop(discovery);
        assert_eq!(operation.finish(&c, Ok(())), Err(Error("RESOURCE_LIMIT")));
        assert_eq!(c.total_changes(), changes);
        assert_eq!(publication::cut(&c).unwrap(), cut);
    }

    #[test]
    #[ignore = "fresh private cut107 INDEPENDENT_NATIVE2_FIXTURE; owned/borrowed native BLOB differential"]
    fn borrowed_namespace_blobs_preserve_native_errors_and_reduce_work() {
        let path = std::path::PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
        let p = flow_model::profile::parse(
            &std::fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
            true,
        )
        .unwrap();
        let root = Root::open(&path, false).unwrap();
        let _owner = Owner::acquire(&root, false).unwrap();
        let _guard = ContentGuard::shared(&root, false).unwrap();
        let c = sqlite::connect(&root.sqlite_path().unwrap(), &p, true, false).unwrap();
        let descriptor = header(&root, &p).unwrap().unwrap();
        sqlite::validate_schema(&c).unwrap();
        check_header(&c, &descriptor, &p).unwrap();
        let (id, workflow): (String, String) = c.query_row(
            "SELECT t.command_id,w.workflow_id FROM task_completions t JOIN workflow_tasks w USING(command_id) WHERE w.task_path LIKE 'work.__map_%' ORDER BY t.committed_sequence LIMIT 1",
            [], |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap();
        let other: String = c
            .query_row(
                "SELECT command_id FROM workflows WHERE command_id!=?1",
                [&workflow],
                |row| row.get(0),
            )
            .unwrap();
        let cut = publication::cut(&c).unwrap();
        let bad = format!("sha256:{}", "0".repeat(64));
        for mode in [
            "positive",
            "raw-candidate-body",
            "role-digest",
            "role-canonical",
            "role-owner",
            "role-orphan",
            "slot-digest",
            "slot-canonical",
            "slot-owner",
            "slot-orphan",
            "template-receipt-syntax",
            "template-receipt-owner",
        ] {
            let image = || {
                let names = c
                    .prepare("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")
                    .unwrap()
                    .query_map([], |row| row.get::<_, String>(0))
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();
                names
                    .into_iter()
                    .map(|name| {
                        let mut statement = c
                            .prepare(&format!("SELECT * FROM \"{}\"", name.replace('"', "\"\"")))
                            .unwrap();
                        let columns = statement.column_count();
                        let rows = statement
                            .query_map([], |row| {
                                (0..columns)
                                    .map(|index| row.get::<_, rusqlite::types::Value>(index))
                                    .collect::<Result<Vec<_>, _>>()
                            })
                            .unwrap()
                            .collect::<Result<Vec<_>, _>>()
                            .unwrap();
                        (name, rows)
                    })
                    .collect::<Vec<_>>()
            };
            let original_image = (mode == "raw-candidate-body").then(&image);
            c.execute_batch("SAVEPOINT borrowed_namespace").unwrap();
            if mode == "raw-candidate-body" {
                // Rewrite both genuine allocation and slot copies coherently.
                // Keep row, identities, sequence, schema and digests valid; only
                // the task body disagrees with Definition + sealed source row.
                let (sequence, bytes): (i64, Vec<u8>) = c.query_row(
                    "SELECT sequence,canonical_body FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED' AND json_extract(canonical_body,'$.child.workflow_id')=?1 ORDER BY sequence LIMIT 1",
                    [&workflow], |row| Ok((row.get(0)?, row.get(1)?)),
                ).unwrap();
                let mut body = json::parse(&bytes, p.limits).unwrap();
                body["child"]["task"]["configuration"] = object!({"raw_candidate_control":true});
                for (at, projection) in [
                    (sequence, "workflow-expansion-child"),
                    (sequence + 1, "workflow-expansion-child-slot"),
                ] {
                    body["committed_sequence"] = at.to_string().into();
                    let raw = canonical(&body, &p).unwrap();
                    let digest = identity::blob_digest(&raw);
                    assert_eq!(
                        c.execute(
                            "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
                            params![raw, digest, at]
                        )
                        .unwrap(),
                        1
                    );
                    assert_eq!(c.execute("UPDATE read_projection_versions SET body=?1,body_digest=?2 WHERE projection_name=?3 AND valid_from=?4", params![raw,digest,projection,at]).unwrap(), 1);
                }
            } else if mode.starts_with("template-") {
                let (intent, bytes): (String, Vec<u8>) = c.query_row(
                    "SELECT intent_id,receipt_body FROM intents WHERE operation='reserve_workflow_expansion_cohort_template' ORDER BY committed_sequence DESC LIMIT 1",
                    [], |row| Ok((row.get(0)?, row.get(1)?)),
                ).unwrap();
                let raw = if mode.ends_with("syntax") {
                    b"{".to_vec()
                } else {
                    let mut body = json::parse(&bytes, p.limits).unwrap();
                    body["workflow_id"] = object!(workflow);
                    canonical(&body, &p).unwrap()
                };
                assert_eq!(
                    c.execute(
                        "UPDATE intents SET receipt_body=?2,receipt_digest=?3 WHERE intent_id=?1",
                        params![intent, raw, identity::blob_digest(&raw)]
                    )
                    .unwrap(),
                    1
                );
            } else if mode != "positive" {
                let role = mode.starts_with("role-");
                let (name, version, key, from, bytes): (String, String, String, i64, Vec<u8>) =
                    if role {
                        c.query_row("SELECT projection_name,projection_version,entity_key,valid_from,body FROM read_projection_versions WHERE entity_key GLOB 'declared-keyed-role:*' ORDER BY valid_from,entity_key LIMIT 1", [], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?))).unwrap()
                    } else {
                        c.query_row("SELECT projection_name,projection_version,entity_key,valid_from,body FROM read_projection_versions WHERE projection_name='workflow-expansion-child-slot' ORDER BY valid_from DESC LIMIT 1", [], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?))).unwrap()
                    };
                let mut value = json::parse(&bytes, p.limits).unwrap();
                let raw = if mode.ends_with("canonical") {
                    [b" ".as_slice(), &bytes].concat()
                } else if mode.ends_with("owner") {
                    if role {
                        value["workflow_id"] = object!(other);
                    } else {
                        value["child"]["workflow_id"] = object!(workflow);
                    }
                    canonical(&value, &p).unwrap()
                } else {
                    bytes
                };
                let digest = if mode.ends_with("digest") {
                    bad.clone()
                } else {
                    identity::blob_digest(&raw)
                };
                if mode.ends_with("orphan") {
                    let orphan = format!("{key}:orphan");
                    assert_eq!(c.execute("INSERT INTO read_projection_versions(projection_name,projection_version,entity_key,valid_from,valid_to,tombstone,body,body_digest) VALUES(?1,?2,?3,?4,NULL,0,?5,?6)", params![name,version,orphan,from,raw,digest]).unwrap(),1);
                    // A foreign extra slot must be current-owned to reach the
                    // original orphan gate, rather than legitimately be ignored.
                    if !role {
                        value["child"]["workflow_id"] = object!(workflow);
                        let raw = canonical(&value, &p).unwrap();
                        c.execute("UPDATE read_projection_versions SET body=?2,body_digest=?3 WHERE entity_key=?1", params![orphan,raw,identity::blob_digest(&raw)]).unwrap();
                    }
                } else {
                    assert_eq!(c.execute("UPDATE read_projection_versions SET body=?5,body_digest=?6 WHERE projection_name=?1 AND projection_version=?2 AND entity_key=?3 AND valid_from=?4", params![name,version,key,from,raw,digest]).unwrap(),1);
                }
            }
            let changes = c.total_changes();
            let corrupt_image = (mode == "raw-candidate-body").then(&image);
            let run = |owned, allowance: Option<usize>| {
                let operation = read_operation::Operation::begin_at_root(
                    &c,
                    &p,
                    &root,
                    std::time::Instant::now(),
                )
                .unwrap();
                let profile = operation.created_profile().unwrap();
                let remaining = read_operation::remaining_work(&c);
                if let Some(allowance) = allowance {
                    read_operation::step(&c, remaining - allowance).unwrap();
                }
                let start = read_operation::remaining_work(&c);
                expansion_publication::take_raw_candidate_comparisons();
                let read = || task_completions::read(&c, profile, &id);
                let result = if owned {
                    with_owned_namespace_blobs(read)
                } else {
                    read()
                };
                let work = start - read_operation::remaining_work(&c);
                let comparisons = expansion_publication::take_raw_candidate_comparisons();
                if result.as_ref().err() == Some(&Error("RESOURCE_LIMIT")) {
                    assert_eq!(read_operation::step(&c, 0), Err(Error("RESOURCE_LIMIT")));
                }
                (operation.finish(&c, result), work, comparisons)
            };
            let old = run(true, None);
            let new = run(false, None);
            // This lane really invokes the original owned TaskDef clone and
            // aggregate encoder; no synthesized debit or candidate substitute.
            let owned_candidates = |allowance| {
                expansion_publication::with_owned_seal_candidates(|| run(false, allowance))
            };
            let owned_candidate_result = owned_candidates(None);
            // Orthogonal to candidate and namespace representations: this
            // reference really emits canonical member bytes and clones Value.
            let owned_members = |allowance| {
                expansion_publication::with_owned_template_members(|| run(false, allowance))
            };
            let owned_member_result = owned_members(None);
            assert_eq!(
                owned_member_result.0, new.0,
                "{mode}: member representation"
            );
            println!(
                "TEMPLATE_MEMBER mode={mode} owned_work={} view_work={}",
                owned_member_result.1, new.1
            );
            if mode == "positive" {
                assert!(new.1 < owned_member_result.1);
            }
            let mut member_low = 0;
            let mut member_high = p.limits.nodes;
            while member_high - member_low > 1 {
                let middle = member_low + (member_high - member_low) / 2;
                let result = owned_members(Some(middle)).0;
                if result.as_ref().err() == Some(&Error("RESOURCE_LIMIT")) {
                    member_low = middle;
                } else {
                    assert_eq!(result, owned_member_result.0);
                    member_high = middle;
                }
            }
            for allowance in [0, 1, member_high - 1, member_high, member_high + 1] {
                let original = owned_members(Some(allowance)).0;
                let viewed = run(false, Some(allowance)).0;
                if allowance >= member_high {
                    assert_eq!(original, owned_member_result.0);
                    assert_eq!(viewed, original);
                } else {
                    assert_eq!(original.as_ref().err(), Some(&Error("RESOURCE_LIMIT")));
                    assert!(
                        viewed == owned_member_result.0
                            || viewed.as_ref().err() == Some(&Error("RESOURCE_LIMIT"))
                    );
                }
                println!(
                    "TEMPLATE_MEMBER_FRONTIER mode={mode} allowance={allowance} owned={} view={}",
                    original.as_ref().err().map_or("VALID", |error| error.0),
                    viewed.as_ref().err().map_or("VALID", |error| error.0)
                );
            }
            if mode == "raw-candidate-body" {
                assert_eq!(
                    owned_candidate_result.0.as_ref().err(),
                    Some(&Error("CORRUPT_STORE"))
                );
                assert_eq!(new.0.as_ref().err(), Some(&Error("CORRUPT_STORE")));
                assert_eq!(
                    owned_candidate_result.2[0][1], 1,
                    "owned fixture must reach actual unequal comparison"
                );
                assert_eq!(owned_candidate_result.2[1], [0, 0]);
                assert_eq!(
                    new.2[1][1], 1,
                    "view fixture must reach actual unequal comparison"
                );
                assert_eq!(new.2[0], [0, 0]);
                println!(
                    "RAW_CANDIDATE_REACH owned={:?} view={:?}",
                    owned_candidate_result.2, new.2
                );
                for owned in [true, false] {
                    let lane = |allowance| {
                        if owned {
                            owned_candidates(allowance)
                        } else {
                            run(false, allowance)
                        }
                    };
                    let mut low = 0;
                    let mut high = p.limits.nodes;
                    while high - low > 1 {
                        let middle = low + (high - low) / 2;
                        let result = lane(Some(middle));
                        match result.0.as_ref().err() {
                            Some(Error("RESOURCE_LIMIT")) => low = middle,
                            Some(Error("CORRUPT_STORE")) => {
                                assert_eq!(result.2[usize::from(!owned)][1], 1);
                                high = middle;
                            }
                            other => panic!("unexpected RAW frontier {other:?}"),
                        }
                    }
                    for allowance in [0, high - 1, high, high + 1] {
                        let result = lane(Some(allowance));
                        assert_eq!(
                            result.0.as_ref().err(),
                            Some(&Error(if allowance < high {
                                "RESOURCE_LIMIT"
                            } else {
                                "CORRUPT_STORE"
                            }))
                        );
                        assert_eq!(
                            result.2[usize::from(!owned)][1],
                            usize::from(allowance >= high)
                        );
                        assert_eq!(result.2[usize::from(owned)], [0, 0]);
                        println!(
                            "RAW_CANDIDATE_FRONTIER owned={owned} allowance={allowance} result={:?} comparisons={:?}",
                            result.0.as_ref().err(),
                            result.2
                        );
                    }
                }
            }
            assert_eq!(
                owned_candidate_result.0, new.0,
                "{mode}: candidate representation changed native result"
            );
            if mode == "positive" {
                assert!(new.1 < owned_candidate_result.1);
            }
            println!(
                "SEAL_CANDIDATE mode={mode} owned_work={} view_work={}",
                owned_candidate_result.1, new.1
            );
            let mut low = 0;
            let mut high = p.limits.nodes;
            while high - low > 1 {
                let middle = low + (high - low) / 2;
                let result = owned_candidates(Some(middle)).0;
                if result.as_ref().err() == Some(&Error("RESOURCE_LIMIT")) {
                    low = middle;
                } else {
                    assert_eq!(result, owned_candidate_result.0);
                    high = middle;
                }
            }
            for allowance in [0, high - 1, high, high + 1] {
                let original = owned_candidates(Some(allowance)).0;
                let viewed = run(false, Some(allowance)).0;
                if allowance >= high {
                    assert_eq!(original, owned_candidate_result.0);
                    assert_eq!(viewed, original);
                } else {
                    assert_eq!(original.as_ref().err(), Some(&Error("RESOURCE_LIMIT")));
                    assert!(
                        viewed == owned_candidate_result.0
                            || viewed.as_ref().err() == Some(&Error("RESOURCE_LIMIT"))
                    );
                }
                println!(
                    "SEAL_CANDIDATE_FRONTIER mode={mode} allowance={allowance} owned={} view={}",
                    original.as_ref().err().map_or("VALID", |error| error.0),
                    viewed.as_ref().err().map_or("VALID", |error| error.0)
                );
            }
            let recheck_discovery = |allowance| {
                expansion_publication::with_rechecked_discovery_sizing(|| run(false, allowance))
            };
            let rechecked = recheck_discovery(None);
            assert_eq!(
                rechecked.0, new.0,
                "{mode}: discovery sizing handoff changed native outcome"
            );
            if mode == "positive" {
                assert!(new.1 < rechecked.1);
            }
            println!(
                "DISCOVERY_SIZING mode={mode} rechecked_work={} handed_work={}",
                rechecked.1, new.1
            );
            if mode == "positive" {
                let mut low = 0;
                let mut high = p.limits.nodes;
                while high - low > 1 {
                    let middle = low + (high - low) / 2;
                    let result = recheck_discovery(Some(middle)).0;
                    if result.as_ref().err() == Some(&Error("RESOURCE_LIMIT")) {
                        low = middle;
                    } else {
                        assert_eq!(result, rechecked.0);
                        high = middle;
                    }
                }
                for allowance in [0, high - 1, high, high + 1] {
                    let original = recheck_discovery(Some(allowance)).0;
                    let handed = run(false, Some(allowance)).0;
                    if allowance >= high {
                        assert_eq!(original, rechecked.0);
                        assert_eq!(handed, rechecked.0);
                    } else {
                        assert_eq!(original.as_ref().err(), Some(&Error("RESOURCE_LIMIT")));
                        assert!(
                            handed == rechecked.0
                                || handed.as_ref().err() == Some(&Error("RESOURCE_LIMIT"))
                        );
                    }
                    println!(
                        "DISCOVERY_SIZING_FRONTIER allowance={allowance} rechecked={} handed={}",
                        original.as_ref().err().map_or("VALID", |error| error.0),
                        handed.as_ref().err().map_or("VALID", |error| error.0)
                    );
                }
            }
            // Hold BLOB representation fixed while comparing the original
            // inventory-profile serialization with the exact-owner handoff.
            let compare_inventory = |allowance| {
                expansion_publication::with_inventory_profile_comparison(|| run(false, allowance))
            };
            let compared = compare_inventory(None);
            assert_eq!(
                compared.0, new.0,
                "{mode}: inventory profile outcome changed"
            );
            if mode == "positive" {
                assert!(new.1 < compared.1);
            }
            println!(
                "INVENTORY_PROFILE mode={mode} original_work={} shared_work={}",
                compared.1, new.1
            );
            let copy_bindings = |allowance| {
                expansion_publication::with_copied_binding_prefixes(|| run(false, allowance))
            };
            let copied = copy_bindings(None);
            assert_eq!(copied.0, new.0, "{mode}: binding prefix outcome changed");
            if mode == "positive" {
                assert!(new.1 < copied.1);
            }
            println!(
                "BINDING_PREFIX mode={mode} copied_work={} shared_work={}",
                copied.1, new.1
            );
            let encoded = expansion_publication::with_encoded_metadata_sizing(|| run(false, None));
            assert_eq!(
                encoded.0, new.0,
                "{mode}: size-only metadata changed native outcome"
            );
            if mode == "positive" {
                assert!(new.1 < encoded.1);
            }
            println!(
                "METADATA_SIZING mode={mode} encoded_work={} measured_work={}",
                encoded.1, new.1
            );
            if mode == "positive" {
                let encode_metadata = |allowance| {
                    expansion_publication::with_encoded_metadata_sizing(|| run(false, allowance))
                };
                let mut low = 0;
                let mut high = p.limits.nodes;
                while high - low > 1 {
                    let middle = low + (high - low) / 2;
                    let result = encode_metadata(Some(middle)).0;
                    if result.as_ref().err() == Some(&Error("RESOURCE_LIMIT")) {
                        low = middle;
                    } else {
                        assert_eq!(result, encoded.0);
                        high = middle;
                    }
                }
                for allowance in [0, high - 1, high, high + 1] {
                    let original = encode_metadata(Some(allowance)).0;
                    let measured = run(false, Some(allowance)).0;
                    if allowance >= high {
                        assert_eq!(original, encoded.0);
                        assert_eq!(measured, encoded.0);
                    } else {
                        assert_eq!(original.as_ref().err(), Some(&Error("RESOURCE_LIMIT")));
                        assert!(
                            measured == encoded.0
                                || measured.as_ref().err() == Some(&Error("RESOURCE_LIMIT"))
                        );
                    }
                    println!(
                        "METADATA_SIZING_FRONTIER allowance={allowance} encoded={} measured={}",
                        original.as_ref().err().map_or("VALID", |error| error.0),
                        measured.as_ref().err().map_or("VALID", |error| error.0)
                    );
                }
            }
            if mode == "positive" {
                // A real copying lane on the current context layout, not a
                // claim that its fixed header size matches a historical build.
                let mut low = 0;
                let mut high = p.limits.nodes;
                while high - low > 1 {
                    let middle = low + (high - low) / 2;
                    let result = copy_bindings(Some(middle)).0;
                    if result.as_ref().err() == Some(&Error("RESOURCE_LIMIT")) {
                        low = middle;
                    } else {
                        assert_eq!(result, copied.0);
                        high = middle;
                    }
                }
                for allowance in [0, high - 1, high, high + 1] {
                    let original = copy_bindings(Some(allowance)).0;
                    let shared = run(false, Some(allowance)).0;
                    if allowance >= high {
                        assert_eq!(original, copied.0);
                        assert_eq!(shared, copied.0);
                    } else {
                        assert_eq!(original.as_ref().err(), Some(&Error("RESOURCE_LIMIT")));
                        assert!(
                            shared == copied.0
                                || shared.as_ref().err() == Some(&Error("RESOURCE_LIMIT"))
                        );
                    }
                    println!(
                        "BINDING_PREFIX_FRONTIER allowance={allowance} copied={} shared={}",
                        original.as_ref().err().map_or("VALID", |error| error.0),
                        shared.as_ref().err().map_or("VALID", |error| error.0)
                    );
                }
            }
            assert_eq!(old.0, new.0, "{mode}: full native outcome/data changed");
            if mode == "positive" {
                assert!(old.0.as_ref().unwrap().is_some());
                assert!(new.1 < old.1);
            } else {
                assert_eq!(
                    old.0.as_ref().err(),
                    Some(&Error("CORRUPT_STORE")),
                    "{mode}: named native gate not reached"
                );
            }
            println!(
                "BORROWED_BLOB mode={mode} owned_work={} borrowed_work={}",
                old.1, new.1
            );
            // Calibrate only the original owning lane. At its exact error or
            // success frontier the borrowed lane must never displace that native
            // result with RESOURCE_LIMIT. At smaller allowances it may improve.
            let mut low = 0;
            let mut high = p.limits.nodes;
            while high - low > 1 {
                let middle = low + (high - low) / 2;
                let result = run(true, Some(middle)).0;
                if result.as_ref().err() == Some(&Error("RESOURCE_LIMIT")) {
                    low = middle;
                } else {
                    assert_eq!(result, old.0);
                    high = middle;
                }
            }
            for allowance in [0, high - 1, high, high + 1] {
                let original = run(true, Some(allowance)).0;
                let borrowed = run(false, Some(allowance)).0;
                if allowance >= high {
                    assert_eq!(original, old.0);
                    assert_eq!(borrowed, old.0);
                } else {
                    assert_eq!(original.as_ref().err(), Some(&Error("RESOURCE_LIMIT")));
                    assert!(
                        borrowed == old.0
                            || borrowed.as_ref().err() == Some(&Error("RESOURCE_LIMIT"))
                    );
                }
                println!(
                    "BORROWED_BLOB_FRONTIER mode={mode} allowance={allowance} owned={} borrowed={}",
                    original.as_ref().err().map_or("VALID", |error| error.0),
                    borrowed.as_ref().err().map_or("VALID", |error| error.0)
                );
            }
            let mut low = 0;
            let mut high = p.limits.nodes;
            while high - low > 1 {
                let middle = low + (high - low) / 2;
                let result = compare_inventory(Some(middle)).0;
                if result.as_ref().err() == Some(&Error("RESOURCE_LIMIT")) {
                    low = middle;
                } else {
                    assert_eq!(result, compared.0);
                    high = middle;
                }
            }
            for allowance in [0, high - 1, high, high + 1] {
                let original = compare_inventory(Some(allowance)).0;
                let shared = run(false, Some(allowance)).0;
                if allowance >= high {
                    assert_eq!(original, compared.0);
                    assert_eq!(shared, compared.0);
                } else {
                    assert_eq!(original.as_ref().err(), Some(&Error("RESOURCE_LIMIT")));
                    assert!(
                        shared == compared.0
                            || shared.as_ref().err() == Some(&Error("RESOURCE_LIMIT"))
                    );
                }
                println!(
                    "INVENTORY_PROFILE_FRONTIER mode={mode} allowance={allowance} original={} shared={}",
                    original.as_ref().err().map_or("VALID", |error| error.0),
                    shared.as_ref().err().map_or("VALID", |error| error.0)
                );
            }
            assert_eq!(c.total_changes(), changes);
            assert_eq!(publication::cut(&c).unwrap(), cut);
            if let Some(expected) = corrupt_image {
                assert_eq!(
                    image(),
                    expected,
                    "native reads must not mutate the corrupt fixture"
                );
            }
            c.execute_batch("ROLLBACK TO borrowed_namespace; RELEASE borrowed_namespace")
                .unwrap();
            if let Some(expected) = original_image {
                assert_eq!(image(), expected, "rollback must restore every table");
                println!("RAW_CANDIDATE_ROLLBACK all_tables_restored=true reads_nonmutating=true");
            }
        }
    }

    #[test]
    fn scalar_view_moves_model_result_and_preserves_original_wire() {
        // Representation-only test. The consuming reader separately runs the
        // shared native proof kernel; this does not fabricate native authority.
        let profile = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux-dx008.json"),
            true,
        )
        .unwrap();
        let outputs = object!([{"name":"result","optional":false,"codec":"json",
            "codec_version":"1","schema_id":null,"managed":true}]);
        let fields = object!({
            "effect_intent_ids":{"tag":"list","items":[]},
            "diagnostic_id":{"tag":"null"},"outcome":{"tag":"text","value":"SUCCEEDED"},
            "output_slots":{"tag":"list","items":[{"tag":"map","entries":{
                "output_name":{"tag":"text","value":"result"},
                "presence":{"tag":"text","value":"PRESENT"},
                "codec":{"tag":"text","value":"json"},
                "codec_version":{"tag":"text","value":"1"},"schema_id":{"tag":"null"},
                "value":{"tag":"list","items":[{"tag":"null"},{"tag":"text","value":"kept"}]}
            }}]}
        });
        let result = flow_model::scalar_output::proposal_result(
            &fields,
            &outputs,
            true,
            profile.limits,
            profile.limit("inline_value_bytes").unwrap(),
        )
        .unwrap()
        .unwrap();
        let original = object!({"presence":"PRESENT","result":&result,"committed_sequence":"17"});
        let items = result["payload"]["value"]["items"]
            .as_array()
            .unwrap()
            .as_ptr();
        let moved = scalar_view(result, 17);
        assert_eq!(moved, original);
        assert_eq!(
            moved["result"]["payload"]["value"]["items"]
                .as_array()
                .unwrap()
                .as_ptr(),
            items,
        );
        assert_eq!(canonical(&moved, &profile), canonical(&original, &profile));
    }

    #[test]
    fn projection_sql_keeps_original_optional_text_and_null_error_order() {
        // SQL-expression parity only, not a fabricated native slot/producer
        // authority fixture. Native fact admission is separately exercised.
        let profile = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let connection = Connection::open_in_memory().unwrap();
        connection.execute_batch("CREATE TABLE task_output_slots(command_id TEXT,output_name TEXT,codec TEXT,presence TEXT,result_id TEXT,body BLOB,body_digest TEXT);").unwrap();
        let original = |value: &Value, bytes: &[u8]| -> Result<(), Error> {
            let same: bool = connection.query_row("SELECT codec=?3 AND presence=?4 AND result_id IS ?5 AND body=?6 AND body_digest=?7 FROM task_output_slots WHERE command_id=?1 AND output_name=?2",
                params!["command","port",value["codec"].as_str(),value["presence"].as_str(),value["result"]["record_id"].as_str(),bytes,identity::blob_digest(bytes)],|row|row.get(0)).map_err(db_error)?;
            if !same || value["output_name"] != "port" {
                return Err(Error("CORRUPT_STORE"));
            }
            Ok(())
        };
        for value in [
            Value::Null,
            object!(false),
            object!([]),
            object!({}),
            object!({"codec":"json","presence":"ABSENT","result":null,"output_name":"port"}),
            object!({"codec":"json","presence":"PRESENT","result":{"record_id":"result"},"output_name":"port"}),
            object!({"codec":null,"presence":"ABSENT","result":[],"output_name":"port"}),
            object!({"codec":"json","presence":false,"result":{"record_id":0},"output_name":"wrong"}),
            object!({"codec":"json","presence":"PRESENT","result":[{"late":0}],"output_name":"port"}),
        ] {
            let bytes = identity::canonical(&value, profile.limits).unwrap();
            let raw = FieldRead::canonical(&bytes, profile.limits).unwrap();
            for (presence, id) in [("PRESENT", Some("result")), ("ABSENT", None)] {
                connection
                    .execute("DELETE FROM task_output_slots", [])
                    .unwrap();
                connection
                    .execute(
                        "INSERT INTO task_output_slots VALUES('command','port','json',?1,?2,?3,?4)",
                        params![presence, id, bytes, identity::blob_digest(&bytes)],
                    )
                    .unwrap();
                let expected = original(&value, &bytes);
                for selected in [FieldRead::Value(&value), raw] {
                    assert_eq!(
                        projection_integrity(&connection, "command", "port", selected, &bytes),
                        expected
                    );
                }
            }
        }
        connection
            .execute("DELETE FROM task_output_slots", [])
            .unwrap();
        assert_eq!(
            projection_integrity(
                &connection,
                "command",
                "port",
                FieldRead::Value(&Value::Null),
                b"null"
            ),
            original(&Value::Null, b"null")
        );
    }

    // Independent pre-draft builder, not a call through body/body_view.
    fn original_body(
        admission: &Value,
        slot: &Slot<'_>,
        sequence: i64,
        profile: &OperationalProfile,
    ) -> Value {
        let Slot {
            name,
            codec,
            result,
        } = slot;
        object!({"command_id":admission["command_id"],"run_id":admission["binding"]["run_id"],"attempt_id":admission["binding"]["attempt_id"],
            "segment_id":admission["binding"]["segment_id"],"task_path":admission["binding"]["task_path"],"definition_id":admission["context"]["definition_id"],
            "environment_id":admission["context"]["environment_id"],"output_name":name,"codec":codec,"presence":if result.is_some(){"PRESENT"}else{"ABSENT"},
            "result":result,"availability":if result.is_some(){"AVAILABLE_VERIFIED"}else{"NOT_APPLICABLE"},
            "storage":if result.is_none(){"NO_RESULT"}else if *codec=="file"{"MANAGED_FILE"}else{"INLINE_VALUE"},
            "incarnation":admission["incarnation"],"owner_generation":admission["owner_generation"],"profile_id":profile.profile_id,"committed_sequence":sequence.to_string()})
    }

    #[test]
    fn expected_output_matches_independent_builder_without_admitting_expectation() {
        let mut profile = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let source_limits = profile.limits;
        // This helper was a comparison builder, not a CURRENT encoding gate.
        // CURRENT rejection must remain at its actual writer/canonical caller.
        profile.limits.bytes = 1;
        for admission in [
            object!({}),
            object!({"command_id":null,"binding":null,"context":false}),
            object!({"command_id":[],"binding":{"run_id":7,"attempt_id":null},"context":{"definition_id":{"x":"λ"}}}),
            object!({"command_id":"command","binding":{"run_id":"run","attempt_id":"attempt","segment_id":"segment","task_path":"path"},
                "context":{"definition_id":"definition","environment_id":"environment","unused":"wide".repeat(100)},"incarnation":"incarnation","owner_generation":"1"}),
        ] {
            let bytes = identity::canonical(&admission, source_limits).unwrap();
            let raw = JsonRead::Canonical {
                raw: &bytes,
                limits: source_limits,
            };
            let result = object!({"record_id":"result","payload":null});
            for (codec, selected) in [
                ("json", None),
                ("json", Some(&result)),
                ("file", Some(&result)),
            ] {
                let slot = Slot {
                    name: "result",
                    codec,
                    result: selected,
                };
                let expected = original_body(&admission, &slot, 17, &profile);
                assert_eq!(
                    body_view(raw, &slot, 17, &profile, None),
                    Ok(expected.clone())
                );
                assert_eq!(
                    body(&admission, &slot, 17, &profile, None),
                    Ok(expected.clone())
                );
                let result_bytes =
                    selected.map(|value| identity::canonical(value, source_limits).unwrap());
                let read_slot = ReadSlot {
                    name: slot.name,
                    codec,
                    result: result_bytes.as_deref().map(|bytes| {
                        ReadResult::Value(FieldRead::canonical(bytes, source_limits).unwrap())
                    }),
                };
                assert_eq!(
                    matches_body(&expected, raw, &read_slot, 17, &profile, None),
                    Ok(true)
                );
                let expected_bytes = identity::canonical(&expected, source_limits).unwrap();
                assert_eq!(
                    matches_body_read(
                        FieldRead::canonical(&expected_bytes, source_limits).unwrap(),
                        raw,
                        &read_slot,
                        17,
                        &profile,
                        None,
                    ),
                    Ok(true)
                );
                assert!(canonical(&expected, &profile).is_err());
            }
        }
    }

    #[test]
    fn candidate_result_comparison_keeps_complete_original_object_closure() {
        let mut profile = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let source_limits = profile.limits;
        profile.limits.bytes = 1;
        let admission = object!({"command_id":"command","binding":{"run_id":"run","attempt_id":"attempt","segment_id":"segment","task_path":"path"},
            "context":{"definition_id":"definition","environment_id":"environment"},"incarnation":"incarnation","owner_generation":"1"});
        let admission_bytes = identity::canonical(&admission, source_limits).unwrap();
        let raw_admission = JsonRead::Canonical {
            raw: &admission_bytes,
            limits: source_limits,
        };
        let native_result = object!({"record_id":"result","payload":{"kind":"file"}});
        for candidate in [
            Value::Null,
            object!(false),
            object!(7),
            object!("wrong primitive"),
            object!({"record_id":"wrong","error":[null,false]}),
            object!(vec![Value::Null; 4096]),
            native_result.clone(),
        ] {
            let candidate_bytes =
                identity::canonical(&object!({"result":candidate}), source_limits).unwrap();
            let raw_candidate = FieldRead::canonical(&candidate_bytes, source_limits)
                .unwrap()
                .member("result")
                .unwrap()
                .unwrap();
            for codec in ["file", "json"] {
                for present in [false, true] {
                    let slot = Slot {
                        name: "port",
                        codec,
                        result: present.then_some(&candidate),
                    };
                    let expected = original_body(&admission, &slot, 17, &profile);
                    let native_slot = Slot {
                        name: "port",
                        codec,
                        result: present.then_some(&native_result),
                    };
                    let native = original_body(&admission, &native_slot, 17, &profile);
                    let mut projections = vec![expected.clone(), native, Value::Null, object!([])];
                    // Every expected member is required, including present-null result.
                    // Unknown/recovery fields cannot sneak through a subset comparison.
                    for name in expected.as_object().unwrap().keys() {
                        let mut missing = expected.clone();
                        missing.as_object_mut().unwrap().remove(name);
                        projections.push(missing);
                        let mut wrong = expected.clone();
                        wrong[name] = object!({"wrong":true});
                        projections.push(wrong);
                    }
                    for name in ["unknown", "recovery", "producer_owner_generation"] {
                        let mut extra = expected.clone();
                        extra[name] = Value::Null;
                        projections.push(extra);
                    }
                    for result in [
                        present.then_some(ReadResult::Value(FieldRead::Value(&candidate))),
                        present.then_some(ReadResult::Value(raw_candidate)),
                    ] {
                        let read_slot = ReadSlot {
                            name: "port",
                            codec,
                            result,
                        };
                        for admission in [JsonRead::Value(&admission), raw_admission] {
                            for projection in &projections {
                                assert_eq!(
                                    matches_body(
                                        projection, admission, &read_slot, 17, &profile, None
                                    ),
                                    Ok(*projection == expected),
                                    "codec={codec}, present={present}"
                                );
                                let projection_bytes =
                                    identity::canonical(projection, source_limits).unwrap();
                                assert_eq!(
                                    matches_body_read(
                                        FieldRead::canonical(&projection_bytes, source_limits)
                                            .unwrap(),
                                        admission,
                                        &read_slot,
                                        17,
                                        &profile,
                                        None,
                                    ),
                                    Ok(*projection == expected)
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn events_read_counts_presence_not_result_shape() {
        let profile = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        for codec in ["file", "json", "unknown"] {
            assert_eq!(events_read(codec, None), 1);
            for result in [
                Value::Null,
                object!(false),
                object!([]),
                object!({"error":true}),
            ] {
                let bytes = identity::canonical(&result, profile.limits).unwrap();
                for selected in [
                    FieldRead::Value(&result),
                    FieldRead::canonical(&bytes, profile.limits).unwrap(),
                ] {
                    assert_eq!(
                        events_read(codec, Some(ReadResult::Value(selected))),
                        if codec == "file" { 2 } else { 1 }
                    );
                    assert_eq!(
                        events_read(codec, Some(ReadResult::Value(selected))),
                        events(codec, Some(&result))
                    );
                }
            }
        }
    }

    #[test]
    fn indexed_missing_result_is_present_null_not_an_absent_slot() {
        let profile = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let admission = object!({"command_id":"command"});
        let missing = object!({"outputs":{"port":{}}});
        let old_indexed_result = &missing["outputs"]["port"]["result"];
        let null_bytes = b"null";
        for codec in ["file", "json"] {
            let expected = original_body(
                &admission,
                &Slot {
                    name: "port",
                    codec,
                    result: Some(old_indexed_result),
                },
                17,
                &profile,
            );
            let absent = original_body(
                &admission,
                &Slot {
                    name: "port",
                    codec,
                    result: None,
                },
                17,
                &profile,
            );
            let mut missing_result = expected.clone();
            missing_result.as_object_mut().unwrap().remove("result");
            let mut extra_result = expected.clone();
            extra_result["unknown_result"] = Value::Null;
            for result in [
                Some(ReadResult::IndexedMissing),
                Some(ReadResult::Value(FieldRead::Value(old_indexed_result))),
                Some(ReadResult::Value(
                    FieldRead::canonical(null_bytes, profile.limits).unwrap(),
                )),
                None,
            ] {
                let slot = ReadSlot {
                    name: "port",
                    codec,
                    result,
                };
                for projection in [&expected, &absent, &missing_result, &extra_result] {
                    let old_expected = if result.is_some() { &expected } else { &absent };
                    assert_eq!(
                        matches_body(
                            projection,
                            JsonRead::Value(&admission),
                            &slot,
                            17,
                            &profile,
                            None
                        ),
                        Ok(projection == old_expected)
                    );
                }
                assert_eq!(
                    events_read(codec, result),
                    if codec == "file" && result.is_some() {
                        2
                    } else {
                        1
                    }
                );
            }
        }
    }
}
