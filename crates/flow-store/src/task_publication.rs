//! Metadata-only same-attempt completion from retained producer-owned evidence.
use super::*;

const KIND: &str = "TASK_RETAINED_PROPOSAL_PUBLISHED";

#[cfg(test)]
#[path = "task_publication_controls.rs"]
pub(super) mod controls;
#[cfg(test)]
#[path = "task_publication_effect_controls.rs"]
mod effect_controls;

fn number(value: &Value) -> Result<i64, Error> {
    i64::try_from(
        flow_model::worker::unsigned(value.as_str().ok_or(Error("CORRUPT_STORE"))?)
            .map_err(|_| Error("CORRUPT_STORE"))?,
    )
    .map_err(|_| Error("CORRUPT_STORE"))
}

/// The same text/unsigned/i64 gates as `number`, without owning a candidate.
fn number_read(value: Option<json_read::JsonRead<'_>>) -> Result<i64, Error> {
    let text = value
        .ok_or(Error("CORRUPT_STORE"))?
        .text(Error("CORRUPT_STORE"))?;
    i64::try_from(flow_model::worker::unsigned(text.as_ref()).map_err(|_| Error("CORRUPT_STORE"))?)
        .map_err(|_| Error("CORRUPT_STORE"))
}

fn enabled(c: &Connection, p: &OperationalProfile) -> Result<bool, Error> {
    let contracts = invocation_budgets::contracts(c, p)?;
    Ok(contracts["record_contracts"]["required_contracts"]
        .get(crate::storage_format::TASK_RETAINED_PUBLICATION)
        == Some(&object!(1)))
}

fn require(c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
    if !enabled(c, p)? {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

fn initial(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    path: &str,
) -> Result<(WorkflowInitialView, String), Error> {
    flow_model::workflow::validate_request(command, p)?;
    let workflow = command["command_id"]
        .as_str()
        .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?;
    let initial = workflows::initial(c, p, workflow)?.ok_or(Error("WORKFLOW_NOT_FOUND"))?;
    if initial["request_digest"] != identity::blob_digest(&canonical(command, p)?) {
        return Err(Error("INTENT_COLLISION"));
    }
    let id = initial["task_commands"]
        .get(path)
        .and_then(Value::as_str)
        .ok_or(Error("WORKFLOW_TASK_NOT_SELECTED"))?
        .to_owned();
    Ok((initial, id))
}

/// Only native preparation or complete historical authentication constructs this
/// value. It decorates publication ownership, never the producer's admission.
pub(super) struct Authority {
    body: Value,
    reference: Value,
    sequence: i64,
}

impl Authority {
    fn derive(
        c: &Connection,
        p: &OperationalProfile,
        initial: &WorkflowInitialView,
        retained: &Value,
        cut: i64,
    ) -> Result<Self, Error> {
        let id = retained["command_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let admission = runtime_admissions::load(c, p, id)?.ok_or(Error("CORRUPT_STORE"))?;
        let segment = invocation_segments::at_cut(c, p, initial, cut)?;
        let path = admission["binding"]["task_path"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        if initial["task_commands"].get(path) != Some(&retained["command_id"])
            || retained["workflow_id"] != initial["command"]["command_id"]
            || number(&retained["committed_sequence"])? > cut
            || number(&retained["owner_generation"])? != segment.generation
            || retained["execution_segment"] != segment.reference
        {
            return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
        }
        let latest_owner: i64 = c.query_row(
            "SELECT owner_generation FROM facts WHERE kind='OWNER_ACQUIRED' AND sequence<=?1 ORDER BY sequence DESC LIMIT 1",
            [cut], |row| row.get(0),
        ).map_err(db_error)?;
        // Presence is independent of the claimed generation. A forged reset to
        // the producer generation must not select the legacy authority lane.
        let reconciled: bool = c.query_row(
            "SELECT EXISTS(SELECT 1 FROM facts WHERE sequence>?1 AND sequence<=?2 AND (kind IN ('OWNER_ACQUIRED','EXTERNAL_EFFECT_RECONCILIATION_OWNER_V1') OR owner_generation!=?3 OR incarnation!=?4))",
            params![number(&retained["committed_sequence"])?,cut,segment.generation,retained["incarnation"].as_str()],
            |row|row.get(0),
        ).map_err(db_error)?;
        let previous_generation = if reconciled {
            effects::recovery::publication_predecessor(c, p, retained, cut)?
        } else {
            segment.generation
        };
        if previous_generation != latest_owner {
            return Err(Error("CORRUPT_STORE"));
        }
        let sequence = cut.checked_add(2).ok_or(Error("RESOURCE_LIMIT"))?;
        let output_events = task_completions::retained_output_events(&admission, retained, p)?;
        let completion_sequence = sequence
            .checked_add(1)
            .and_then(|n| n.checked_add(output_events))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let body = object!({"kind":KIND,"mode":if reconciled { "FINALIZATION_AFTER_EFFECT_RECONCILIATION:1" } else { "FINALIZATION_ONLY:1" },"workflow_id":retained["workflow_id"],"workflow_request_digest":initial["request_digest"],
            "command_id":id,"run_id":retained["run_id"],"attempt_id":retained["attempt_id"],"segment_id":retained["segment_id"],
            "retained_proposal":{"committed_sequence":retained["committed_sequence"],"digest":identity::blob_digest(&canonical(retained,p)?)},
            "previous_execution_segment":segment.reference,"producer_owner_generation":retained["owner_generation"],"previous_owner_generation":previous_generation.to_string(),
            "owner_generation":previous_generation.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?.to_string(),"incarnation":retained["incarnation"],"profile_id":p.profile_id,
            "evidence_cut":cut.to_string(),"committed_sequence":sequence.to_string(),"completion_sequence":completion_sequence.to_string()});
        let reference = object!({"kind":"RETAINED_TASK_PUBLICATION:1","committed_sequence":sequence.to_string(),"digest":identity::blob_digest(&canonical(&body,p)?)});
        Ok(Self {
            body,
            reference,
            sequence,
        })
    }

    pub(super) fn sequence(&self) -> i64 {
        self.sequence
    }

    pub(super) fn decorate(&self, body: &mut Value) {
        body["owner_generation"] = self.body["owner_generation"].clone();
        body["producer_owner_generation"] = self.body["producer_owner_generation"].clone();
        body["recovery"] = self.reference.clone();
    }

    pub(super) fn check_scope(&self, admission: &Value, owner: &OwnerStamp) -> Result<(), Error> {
        let generation = owner.generation.to_string();
        if self.body["command_id"] != admission["command_id"]
            || self.body["run_id"] != admission["binding"]["run_id"]
            || self.body["attempt_id"] != admission["binding"]["attempt_id"]
            || self.body["segment_id"] != admission["binding"]["segment_id"]
            || self.body["producer_owner_generation"] != admission["owner_generation"]
            || self.body["owner_generation"].as_str() != Some(generation.as_str())
            || self.body["incarnation"] != owner.incarnation
        {
            return Err(Error("TASK_PUBLICATION_SCOPE_MISMATCH"));
        }
        Ok(())
    }

    fn read(
        c: &Connection,
        p: &OperationalProfile,
        initial: &WorkflowInitialView,
        sequence: i64,
    ) -> Result<Self, Error> {
        require(c, p)?;
        let workflow = initial["command"]["command_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let exists: bool = c
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM facts WHERE sequence=?1 AND kind=?2 AND entity_id=?3)",
                params![sequence, KIND, workflow],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        if !exists {
            return Err(Error("CORRUPT_STORE"));
        }
        let body = file_outputs::read_fact(c, p, sequence, KIND, workflow)?;
        if body["mode"] == "FINALIZATION_AFTER_EFFECT_RECONCILIATION:1" {
            effects::recovery::require(c, p)?;
        }
        let id = body["command_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        let retained = task_proposals::load(c, p, id)?.ok_or(Error("CORRUPT_STORE"))?;
        let cut = number(&body["evidence_cut"])?;
        if cut.checked_add(2) != Some(sequence) {
            return Err(Error("CORRUPT_STORE"));
        }
        let authority = Self::derive(c, p, initial, &retained, cut)?;
        if authority.body != body {
            return Err(Error("CORRUPT_STORE"));
        }
        let count: i64 = c
            .query_row(
                "SELECT count(*) FROM (SELECT 1 FROM facts WHERE entity_id=?1 AND kind=?2 LIMIT 2)",
                params![workflow, KIND],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        let acquired = file_outputs::read_fact(
            c,
            p,
            sequence - 1,
            "OWNER_ACQUIRED",
            body["incarnation"].as_str().ok_or(Error("CORRUPT_STORE"))?,
        )?;
        let owner_matches: bool = c
            .query_row(
                "SELECT CAST(owner_generation AS TEXT)=?2 FROM facts WHERE sequence=?1",
                params![sequence - 1, body["owner_generation"].as_str()],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        if count != 1
            || !owner_matches
            || acquired != object!({"generation":body["owner_generation"]})
        {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(authority)
    }

    #[cfg(test)]
    pub(super) fn for_completion(
        c: &Connection,
        p: &OperationalProfile,
        admission: &Value,
        completion: &Value,
        sequence: i64,
    ) -> Result<Option<Self>, Error> {
        Self::for_completion_read(
            c,
            p,
            json_read::JsonRead::Value(admission),
            json_read::JsonRead::Value(completion),
            sequence,
        )
    }

    /// Borrowed admission/completion DATA only. Recovery still reconstructs independent
    /// native publication authority, including its separate memo admission load.
    pub(super) fn for_completion_read(
        c: &Connection,
        p: &OperationalProfile,
        admission: json_read::JsonRead<'_>,
        completion: json_read::JsonRead<'_>,
        sequence: i64,
    ) -> Result<Option<Self>, Error> {
        let Some(reference) = completion.member("recovery")? else {
            return Ok(None);
        };
        let workflow = admission
            .path(&["context", "workflow_scope", "workflow_id"])?
            .ok_or(Error("CORRUPT_STORE"))?
            .text(Error("CORRUPT_STORE"))?;
        let initial = workflows::initial(c, p, workflow.as_ref())?.ok_or(Error("CORRUPT_STORE"))?;
        let authority = Self::read(
            c,
            p,
            &initial,
            number_read(reference.member("committed_sequence")?)?,
        )?;
        if !reference.equals_value(&authority.reference)?
            || !json_read::indexed_matches(
                completion.member("command_id")?,
                &authority.body["command_id"],
            )?
            || !json_read::indexed_matches(
                completion.member("owner_generation")?,
                &authority.body["owner_generation"],
            )?
            || !json_read::indexed_equals(
                admission.member("owner_generation")?,
                completion.member("producer_owner_generation")?,
            )?
            || number(&authority.body["completion_sequence"])? != sequence
        {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(Some(authority))
    }
}

/// Historical metadata predecessor only. This cannot become invocation-segment
/// authority; authenticate the actual complete task receipt before using it.
pub(super) fn predecessor(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    cut: i64,
) -> Result<Option<(i64, Value)>, Error> {
    if !enabled(c, p)? {
        return Ok(None);
    }
    let workflow = initial["command"]["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let sequence:Option<i64>=c.query_row("SELECT sequence FROM facts WHERE entity_id=?1 AND kind=?2 AND sequence<=?3 ORDER BY sequence DESC LIMIT 1",params![workflow,KIND,cut],|row|row.get(0)).optional().map_err(db_error)?;
    let Some(sequence) = sequence else {
        return Ok(None);
    };
    let authority = Authority::read(c, p, initial, sequence)?;
    if number(&authority.body["completion_sequence"])? > cut {
        return Err(Error("CORRUPT_STORE"));
    }
    let receipt = task_completions::read(
        c,
        p,
        authority.body["command_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )?
    .ok_or(Error("CORRUPT_STORE"))?;
    if receipt.get("recovery") != Some(&authority.reference) {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(Some((
        number(&authority.body["owner_generation"])?,
        authority.reference,
    )))
}

impl Store<'_> {
    /// Publish retained evidence without Python, execution authority or another
    /// attempt. Original producer identity and its deadline remain immutable.
    pub fn recover_retained_task_completion(
        path: &Path,
        p: &OperationalProfile,
        command: &Value,
        task_path: &str,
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
        let result = recover(&root, &owner, &guard, &mut c, p, command, task_path);
        operation.finish(&c, result)
    }
}

fn recover(
    root: &Root,
    owner: &Owner,
    guard: &ContentGuard,
    c: &mut Connection,
    p: &OperationalProfile,
    command: &Value,
    path: &str,
) -> Result<Value, Error> {
    require(c, p)?;
    let (initial, id) = initial(c, p, command, path)?;
    let retained = task_proposals::load(c, p, &id)?.ok_or(Error("TASK_PROPOSAL_NOT_RETAINED"))?;
    if let Some(prior) = task_completions::read(c, p, &id)? {
        let prior = prior.into_owned(c)?;
        read_operation::response(p, &prior)?;
        return Ok(prior);
    }
    let workflow = command["command_id"]
        .as_str()
        .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?;
    let orphan: bool = c
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND kind=?2)",
            params![workflow, KIND],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    if orphan {
        return Err(Error("CORRUPT_STORE"));
    }
    launch::reject_unfinished(c, p)?;
    retention_state::reject_pending(c, p)?;
    file_outputs::ensure_free(c, p)?;
    source_commands::ensure_free(c, p)?;
    let unrelated:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM runtime_admissions WHERE state='ADMITTED' AND command_id!=?1) OR EXISTS(SELECT 1 FROM workflows WHERE terminal_sequence IS NULL AND command_id!=?2)",params![id,workflow],|row|row.get(0)).map_err(db_error)?;
    if unrelated {
        return Err(Error("RESOURCE_BUSY"));
    }
    let cut = publication::cut(c)?;
    let authority = Authority::derive(c, p, &initial, &retained, cut)?;
    let prior = stamp(c)?;
    if authority.body["incarnation"] != prior.incarnation
        || number(&authority.body["previous_owner_generation"])? != prior.generation
    {
        return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
    }
    let current = OwnerStamp {
        incarnation: prior.incarnation.clone(),
        generation: number(&authority.body["owner_generation"])?,
    };
    let admission = runtime_admissions::load(c, p, &id)?.ok_or(Error("CORRUPT_STORE"))?;
    let before = state(c)?;
    let mut prepared =
        task_completions::prepare_retained(c, p, &current, &admission, &retained, &authority)?;
    if prepared.body["committed_sequence"] != authority.body["completion_sequence"] {
        return Err(Error("CORRUPT_STORE"));
    }
    let acquired = object!({"generation":current.generation.to_string()});
    let prefix_bytes = write_canonical(&acquired, p)?
        .len()
        .checked_add(write_canonical(&authority.body, p)?.len())
        .ok_or(Error("RESOURCE_LIMIT"))?;
    prepared.admit(p, prefix_bytes, 2)?;
    read_operation::response(p, &prepared.body)?;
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
        &current,
        &current.incarnation,
        "OWNER_ACQUIRED",
        &acquired,
        p,
    )?;
    fact(
        &tx,
        authority.sequence(),
        &current,
        workflow,
        KIND,
        &authority.body,
        p,
    )?;
    tx.execute(
        "UPDATE workspace_header SET generation=?1,last_sequence=?2 WHERE singleton=1",
        params![current.generation, authority.sequence()],
    )
    .map_err(db_error)?;
    prepared.write(&tx, p, &current)?;
    tx.commit().map_err(db_error)?;
    root.validate_database_files()?;
    Ok(prepared.body)
}

#[cfg(test)]
mod borrowed_completion_tests {
    use super::*;
    use json_read::JsonRead;

    fn profile() -> OperationalProfile {
        flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap()
    }

    // Independent pre-prefix Value expression. In particular, initial must run
    // before number, and present-null recovery must not take the absent branch.
    fn original(
        c: &Connection,
        p: &OperationalProfile,
        admission: &Value,
        completion: &Value,
        sequence: i64,
    ) -> Result<Option<Authority>, Error> {
        let Some(reference) = completion.get("recovery") else {
            return Ok(None);
        };
        let workflow = admission["context"]["workflow_scope"]["workflow_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let initial = workflows::initial(c, p, workflow)?.ok_or(Error("CORRUPT_STORE"))?;
        let authority = Authority::read(c, p, &initial, number(&reference["committed_sequence"])?)?;
        if *reference != authority.reference
            || completion["command_id"] != authority.body["command_id"]
            || completion["owner_generation"] != authority.body["owner_generation"]
            || completion["producer_owner_generation"] != admission["owner_generation"]
            || number(&authority.body["completion_sequence"])? != sequence
        {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(Some(authority))
    }

    #[test]
    fn absent_recovery_precedes_unusable_admission_profile_and_sql() {
        let c = Connection::open_in_memory().unwrap();
        let mut p = profile();
        let limits = p.limits;
        p.payload = Value::Null;
        p.limits.bytes = 0;
        let admission = object!({"context":{"workflow_scope":{"workflow_id":[]}}});
        for completion in [
            Value::Null,
            object!([]),
            object!({}),
            object!({"other":true}),
        ] {
            let raw = identity::canonical(&completion, limits).unwrap();
            assert!(
                original(&c, &p, &admission, &completion, 1)
                    .unwrap()
                    .is_none()
            );
            assert!(
                Authority::for_completion(&c, &p, &admission, &completion, 1)
                    .unwrap()
                    .is_none()
            );
            // Even an unusable raw admission cannot be selected on this branch.
            let unusable = JsonRead::Canonical {
                raw: b"null",
                limits,
            };
            assert!(
                Authority::for_completion_read(
                    &c,
                    &p,
                    unusable,
                    JsonRead::Canonical { raw: &raw, limits },
                    1,
                )
                .unwrap()
                .is_none()
            );
        }
    }

    #[test]
    fn present_null_recovery_requires_workflow_before_native_sql() {
        let c = Connection::open_in_memory().unwrap();
        let p = profile();
        let completion = object!({"recovery":null});
        for admission in [
            Value::Null,
            object!({}),
            object!({"context":{"workflow_scope":{"workflow_id":null}}}),
            object!({"context":{"workflow_scope":{"workflow_id":[]}}}),
        ] {
            let admission_raw = identity::canonical(&admission, p.limits).unwrap();
            assert_eq!(
                original(&c, &p, &admission, &completion, 1).err(),
                Some(Error("CORRUPT_STORE"))
            );
            assert_eq!(
                Authority::for_completion_read(
                    &c,
                    &p,
                    JsonRead::Canonical {
                        raw: &admission_raw,
                        limits: p.limits
                    },
                    JsonRead::Canonical {
                        raw: br#"{"recovery":null}"#,
                        limits: p.limits
                    },
                    1,
                )
                .err(),
                Some(Error("CORRUPT_STORE"))
            );
        }
    }

    #[test]
    fn native_initial_sql_precedes_wrong_reference_sequence() {
        let c = Connection::open_in_memory().unwrap();
        let p = profile();
        let workflow = format!("command:r128:{}", "1".repeat(32));
        valid_intent(&workflow).unwrap();
        let admission = object!({"context":{"workflow_scope":{"workflow_id":workflow}}});
        let admission_raw = identity::canonical(&admission, p.limits).unwrap();
        for reference in [
            Value::Null,
            object!([]),
            object!({}),
            object!({"committed_sequence":[]}),
            object!({"committed_sequence":"01"}),
            object!({"committed_sequence":"18446744073709551616"}),
        ] {
            let completion = object!({"recovery":reference});
            let raw = identity::canonical(&completion, p.limits).unwrap();
            let expected = original(&c, &p, &admission, &completion, 1).err();
            assert_eq!(expected, Some(Error("STORAGE_IO")));
            assert_eq!(
                Authority::for_completion_read(
                    &c,
                    &p,
                    JsonRead::Canonical {
                        raw: &admission_raw,
                        limits: p.limits
                    },
                    JsonRead::Canonical {
                        raw: &raw,
                        limits: p.limits
                    },
                    1,
                )
                .err(),
                expected
            );
        }
    }

    #[test]
    fn borrowed_reference_numbers_match_original_unsigned_then_i64_gates() {
        let p = profile();
        for value in [
            Value::Null,
            object!([]),
            object!({}),
            object!(false),
            object!(1),
            object!(""),
            object!("01"),
            object!("-1"),
            object!("+1"),
            object!("1.0"),
            object!("0"),
            object!("9223372036854775807"),
            object!("9223372036854775808"),
            object!("18446744073709551615"),
            object!("18446744073709551616"),
        ] {
            let raw = identity::canonical(&value, p.limits).unwrap();
            assert_eq!(number_read(Some(JsonRead::Value(&value))), number(&value));
            assert_eq!(
                number_read(Some(JsonRead::Canonical {
                    raw: &raw,
                    limits: p.limits
                })),
                number(&value)
            );
        }
        assert_eq!(number_read(None), number(&Value::Null));
    }

    #[test]
    fn full_reference_equality_does_not_encode_native_expectation() {
        let limits = flow_model::Limits {
            bytes: 64,
            nodes: 8,
            depth: 4,
            integer_digits: 20,
        };
        let candidate = JsonRead::Canonical {
            raw: br#"{"committed_sequence":"2","kind":"R"}"#,
            limits,
        };
        let same = object!({"committed_sequence":"2","kind":"R"});
        assert_eq!(candidate.equals_value(&same), Ok(true));
        for expected in [
            Value::Null,
            object!([]),
            object!({"committed_sequence":"2"}),
            object!({"committed_sequence":"2","kind":"R","extra":null}),
            object!({"committed_sequence":"2","kind":"x".repeat(1024)}),
            object!({"committed_sequence":"2","kind":1.5}),
        ] {
            assert_eq!(candidate.equals_value(&expected), Ok(same == expected));
        }
    }
}
