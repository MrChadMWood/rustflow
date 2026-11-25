//! Original-owner scalar proposal retention, atomic with native local exit.
//! Retention is not task completion, reservation release or successor authority.
use super::*;

const KIND: &str = "TASK_COMPLETION_PROPOSAL_RETAINED";

pub(super) fn validate_retention_inventory(
    c: &Connection,
    p: &OperationalProfile,
    cut: i64,
) -> Result<(), Error> {
    retention::visit_ids(
        c,
        p,
        "SELECT id FROM (SELECT entity_id AS id FROM facts WHERE kind='TASK_COMPLETION_PROPOSAL_RETAINED' AND sequence<=?2 UNION SELECT substr(entity_key,15) AS id FROM read_projection_versions WHERE entity_key GLOB 'task-proposal:*' AND valid_from<=?2) WHERE id>=?1 ORDER BY id LIMIT ?3",
        cut,
        |id| {
            valid_intent(id)?;
            let foreign: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM read_projection_versions WHERE entity_key=?1 AND valid_from<=?2 AND (projection_name!='metadata' OR projection_version!='1'))",
                params![key(id),cut],|row|row.get(0)).map_err(db_error)?;
            if foreign {
                return Err(Error("CORRUPT_STORE"));
            }
            load(c, p, id)?.ok_or(Error("CORRUPT_STORE"))?;
            runtime_admissions::load(c, p, id)?.ok_or(Error("CORRUPT_STORE"))?;
            Ok(())
        },
    )
}

#[cfg(test)]
#[path = "task_proposal_controls.rs"]
pub(super) mod controls;

fn number(value: &Value) -> Result<i64, Error> {
    let value = flow_model::worker::unsigned(value.as_str().ok_or(Error("CORRUPT_STORE"))?)
        .map_err(|_| Error("CORRUPT_STORE"))?;
    i64::try_from(value).map_err(|_| Error("CORRUPT_STORE"))
}

fn key(id: &str) -> String {
    format!("task-proposal:{id}")
}

fn require(c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
    let contracts = invocation_budgets::contracts(c, p)?;
    if contracts["record_contracts"]["required_contracts"]
        .get(crate::storage_format::TASK_PROPOSAL_RETENTION)
        != Some(&object!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

/// Admit the lane before serializing or fingerprinting any proposed result.
/// Private/driver/file results need their full runtime-only attestations and
/// filesystem capabilities; this lane must never persist a substitute for them.
fn supported_shape(admission: &Value) -> Result<bool, Error> {
    supported_shape_read(json_read::JsonRead::Value(admission))
}

fn supported_shape_read(admission: json_read::JsonRead<'_>) -> Result<bool, Error> {
    use json_read::JsonRead;

    let Some(context) = admission.member("context")? else {
        return Ok(false);
    };
    let (_, [secrets, driver, membership, outputs]) = context.members([
        "secret_bindings",
        "driver_authorization",
        "expansion_membership",
        "declared_outputs",
    ])?;
    let empty_secrets = match secrets {
        Some(secrets) => secrets.object_len()? == Some(0),
        None => false,
    };
    if !empty_secrets || !json_read::indexed_matches(driver, &Value::Null)? || membership.is_some()
    {
        return Ok(false);
    }

    // The original Model grammar owns this decision. Only this known field is
    // hydrated, at SOURCE limits supplied by the authenticated raw reader.
    // No enclosing context/command tree, candidate placeholders or new meter.
    let owned_outputs;
    let outputs = match outputs {
        Some(JsonRead::Value(outputs)) => outputs,
        Some(JsonRead::Canonical { raw, limits }) => {
            owned_outputs = json::parse(raw, limits)?;
            &owned_outputs
        }
        // The original file_names/validate_contract rejects indexed missing
        // (Null) as a nonarray before any encoding. Preserve that exact error.
        None => return Err(Error("UNSUPPORTED_OUTPUT_CONTRACT")),
    };
    if !flow_model::task_output::file_names(outputs)?.is_empty() {
        return Ok(false);
    }
    let external = admission.path(&["resources", "external"])?;
    Ok(match external {
        Some(external) => external.object_len()? == Some(0),
        None => false,
    })
}

fn eligible(
    c: &Connection,
    p: &OperationalProfile,
    admission: &Value,
    cut: i64,
) -> Result<Value, Error> {
    if !supported_shape(admission)? {
        return Err(Error("UNSUPPORTED_TASK_PROPOSAL_RETENTION"));
    }
    let scope = &admission["context"]["workflow_scope"];
    let workflow = scope["workflow_id"]
        .as_str()
        .ok_or(Error("UNSUPPORTED_TASK_PROPOSAL_RETENTION"))?;
    let initial = workflows::initial(c, p, workflow)?.ok_or(Error("CORRUPT_STORE"))?;
    let policy = initial["command"]["arguments"]
        .get("invocation_policy")
        .ok_or(Error("INVOCATION_RECOVERY_FORBIDDEN"))?;
    if !flow_model::invocation_budget::InvocationPolicy::parse(policy, p)?.permits_recovery() {
        return Err(Error("INVOCATION_RECOVERY_FORBIDDEN"));
    }
    let segment = invocation_segments::at_cut(c, p, &initial, cut)?;
    let path = admission["binding"]["task_path"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    if initial["task_commands"].get(path) != Some(&admission["command_id"])
        || initial["records"]["run"]["record_id"] != admission["binding"]["run_id"]
        || initial["incarnation"] != admission["incarnation"]
        || number(&admission["owner_generation"])? != segment.generation
        || number(&admission["committed_sequence"])? > cut
    {
        return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
    }
    Ok(segment.reference)
}

fn body(
    c: &Connection,
    p: &OperationalProfile,
    admission: &Value,
    proposal: &Value,
    exit: &Value,
) -> Result<Value, Error> {
    let exit_sequence = number(&exit["committed_sequence"])?;
    let execution_segment = eligible(c, p, admission, exit_sequence - 1)?;
    let (outcome, digest) = task_completions::validate_proposal(admission, proposal, p)?;
    let worker = runtime_workers::load(c, p, admission)?;
    if worker["state"] != "PERMITTED"
        || worker["process"] != exit["process"]
        || exit["admission_command_id"] != admission["command_id"]
        || exit["request_digest"] != admission["launch_request_digest"]
        || exit["owner_generation"] != admission["owner_generation"]
        || exit["incarnation"] != admission["incarnation"]
        || exit["state"] != "QUIESCENT"
        || number(&worker["committed_sequence"])? >= exit_sequence
    {
        return Err(Error("PROCESS_IDENTITY_MISMATCH"));
    }
    if outcome == "SUCCEEDED"
        && (exit["observed_exit"]["exit_code"] != 0 || !exit["observed_exit"]["signal"].is_null())
    {
        return Err(Error("TASK_EXIT_CONFLICT"));
    }
    Ok(object!({"kind":KIND,"state":"RETAINED_NOT_COMPLETED:1",
        "command_id":admission["command_id"],"workflow_id":admission["context"]["workflow_scope"]["workflow_id"],
        "request_digest":admission["request_digest"],"admission_sequence":admission["committed_sequence"],
        "run_id":admission["binding"]["run_id"],"attempt_id":admission["binding"]["attempt_id"],"segment_id":admission["binding"]["segment_id"],
        "execution_segment":execution_segment,"completion_proposal":proposal,"completion_digest":digest,
        "process_receipt":exit,"reservation":"HELD","external_effects":"NOT_RECONCILED","execution_authorized":false,
        "profile_id":p.profile_id,"incarnation":admission["incarnation"],"owner_generation":admission["owner_generation"],
        "committed_sequence":exit_sequence.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?.to_string()}))
}

pub(super) fn load(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
) -> Result<Option<Value>, Error> {
    valid_intent(id)?;
    let sequence:Option<i64> = c.query_row("SELECT sequence FROM facts WHERE entity_id=?1 AND kind=?2 ORDER BY sequence DESC LIMIT 1",params![id,KIND],|row|row.get(0)).optional().map_err(db_error)?;
    let projection_key = key(id);
    let Some(sequence) = sequence else {
        let orphan: bool = c
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?1)",
                [projection_key],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        return if orphan {
            Err(Error("CORRUPT_STORE"))
        } else {
            Ok(None)
        };
    };
    require(c, p)?;
    let retained = file_outputs::read_fact(c, p, sequence, KIND, id)?;
    let admission = runtime_admissions::load(c, p, id)?.ok_or(Error("CORRUPT_STORE"))?;
    let exit = launch::read_body(
        c,
        p,
        admission["launch_intent_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )?;
    if number(&exit["committed_sequence"])?.checked_add(1) != Some(sequence)
        || retained != body(c, p, &admission, &retained["completion_proposal"], &exit)?
    {
        return Err(Error("CORRUPT_STORE"));
    }
    task_completions::verify_exit(
        c,
        p,
        &admission,
        &exit,
        retained["completion_proposal"]["payload"]["entries"]["outcome"]["value"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )?;
    let bytes = canonical(&retained, p)?;
    let matches:bool = c.query_row(
        "SELECT (SELECT count(*) FROM (SELECT 1 FROM facts WHERE entity_id=?1 AND kind=?2 LIMIT 2))=1 AND (SELECT count(*) FROM (SELECT 1 FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?3 LIMIT 2))=1 AND EXISTS(SELECT 1 FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?3 AND valid_from=?4 AND valid_to IS NULL AND tombstone=0 AND body=?5 AND body_digest=?6)",
        params![id,KIND,projection_key,sequence,bytes,identity::blob_digest(&bytes)],|row|row.get(0)).map_err(db_error)?;
    if !matches {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(Some(retained))
}

pub(super) fn check_completion(
    c: &Connection,
    p: &OperationalProfile,
    admission: &Value,
    proposal: &Value,
    exit: &Value,
) -> Result<(), Error> {
    check_completion_read(
        c,
        p,
        json_read::JsonRead::Value(admission),
        flow_model::json::FieldRead::Value(proposal),
        flow_model::json::FieldRead::Value(exit),
    )
}

pub(super) fn check_completion_read(
    c: &Connection,
    p: &OperationalProfile,
    admission: json_read::JsonRead<'_>,
    proposal: flow_model::json::FieldRead<'_>,
    exit: flow_model::json::FieldRead<'_>,
) -> Result<(), Error> {
    // Full admission authentication has already established this shape. File,
    // generated and private/driver tasks cannot have native retained evidence
    // in this version; keep their ordinary completion path unchanged.
    if !supported_shape_read(admission)? {
        return Ok(());
    }
    let id = admission
        .member("command_id")?
        .ok_or(Error("CORRUPT_STORE"))?
        .text(Error("CORRUPT_STORE"))?;
    // Without the required capability the original completion grammar/lifecycle
    // remains exact. Do not probe a new optional evidence lane for each legacy
    // receipt while reducing a mapped family. The immutable genesis proof is
    // shared only within this bounded native operation.
    let contracts = invocation_budgets::contracts(c, p)?;
    if contracts["record_contracts"]["required_contracts"]
        .get(crate::storage_format::TASK_PROPOSAL_RETENTION)
        != Some(&object!(1))
    {
        return Ok(());
    }
    if let Some(retained) = load(c, p, id.as_ref())?
        && (!proposal.equals_value(&retained["completion_proposal"])?
            || !exit.equals_value(&retained["process_receipt"])?)
    {
        return Err(Error("COMPLETION_CONFLICT"));
    }
    Ok(())
}

impl Snapshot<'_> {
    pub fn retained_task_proposal(&self, id: &str) -> Result<Option<Value>, Error> {
        valid_intent(id)?;
        let operation = self.read_operation()?;
        let result = (|| {
            let visible:bool=self.connection.query_row("SELECT EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND kind=?2 AND sequence<=?3)",params![id,KIND,self.cut],|row|row.get(0)).map_err(db_error)?;
            if !visible {
                let orphan:bool=self.connection.query_row(
                    "SELECT EXISTS(SELECT 1 FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?1 AND valid_from<=?2)",
                    params![key(id),self.cut],|row|row.get(0)).map_err(db_error)?;
                if orphan {
                    return Err(Error("CORRUPT_STORE"));
                }
                return Ok(None);
            }
            let retained =
                load(&self.connection, self.profile, id)?.ok_or(Error("CORRUPT_STORE"))?;
            read_operation::response(self.profile, &retained)?;
            Ok(Some(retained))
        })();
        operation.finish(&self.connection, result)
    }
}

impl Store<'_> {
    /// Trusted native observation boundary, like record_launch_exit. The runtime
    /// consumes its private pidfd/reap/EOF observation before invoking this API.
    /// Proposal and exit become durable together; neither releases the admission.
    pub fn record_task_exit_and_proposal(
        &mut self,
        admitted: &AdmittedTask,
        launch: &LaunchIntent,
        proposal: &Value,
        process: &Value,
        exit_code: Option<i32>,
        signal: Option<i32>,
    ) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result =
            self.retain_task_exit_inner(admitted, launch, proposal, process, exit_code, signal);
        operation.finish(&self.connection, result)
    }

    fn retain_task_exit_inner(
        &mut self,
        admitted: &AdmittedTask,
        launch: &LaunchIntent,
        proposal: &Value,
        process: &Value,
        exit_code: Option<i32>,
        signal: Option<i32>,
    ) -> Result<Value, Error> {
        read_operation::bind_root(&self.connection, self.profile, &self.root)?;
        self._owner.verify(&self.root)?;
        if stamp(&self.connection)? != self.stamp || launch.owner_stamp() != &self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        require(&self.connection, self.profile)?;
        launch::validate_exit(exit_code, signal)?;
        let id = admitted.receipt()["command_id"]
            .as_str()
            .ok_or(Error("INVALID_ADMISSION"))?;
        let admission = runtime_admissions::load(&self.connection, self.profile, id)?
            .ok_or(Error("INVALID_ADMISSION"))?;
        if !runtime_admissions::matches_hydrated(&admission, admitted.receipt())
            || number(&admission["owner_generation"])? != self.stamp.generation
            || admission["incarnation"] != self.stamp.incarnation
            || admission["launch_intent_id"] != launch.id()
        {
            return Err(Error("ADMISSION_BINDING_MISMATCH"));
        }
        // Reject unsupported private/file/driver paths before touching proposal
        // bytes, including on replay/conflict paths.
        let cut = publication::cut(&self.connection)?;
        eligible(&self.connection, self.profile, &admission, cut)?;
        if let Some(retained) = load(&self.connection, self.profile, id)? {
            if retained["completion_proposal"] != *proposal
                || retained["process_receipt"]["observed_exit"]
                    != object!({"process":process,"exit_code":exit_code,"signal":signal})
            {
                return Err(Error("COMPLETION_CONFLICT"));
            }
            read_operation::response(self.profile, &retained)?;
            return Ok(retained);
        }
        source_commands::ensure_free(&self.connection, self.profile)?;
        file_outputs::ensure_free(&self.connection, self.profile)?;
        let other:bool=self.connection.query_row("SELECT EXISTS(SELECT 1 FROM runtime_admissions WHERE state='ADMITTED' AND command_id!=?1)",[id],|row|row.get(0)).map_err(db_error)?;
        if other {
            return Err(Error("RESOURCE_BUSY"));
        }
        let mut allowed = std::collections::BTreeMap::new();
        allowed.insert(launch.id().to_owned(), id.to_owned());
        launch::reject_unfinished_except(&self.connection, self.profile, &self.stamp, &allowed)?;
        let old = launch::read_body(&self.connection, self.profile, launch.id())?;
        if old["state"] != "PERMITTED" {
            return Err(Error("TASK_PROPOSAL_REQUIRES_ATOMIC_EXIT"));
        }
        if old["process"] != *process {
            return Err(Error("PROCESS_IDENTITY_MISMATCH"));
        }
        let before = state(&self.connection)?;
        let exit_sequence = cut.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        let mut exit = old.clone();
        exit["state"] = "QUIESCENT".into();
        exit["observed_exit"] = object!({"process":process,"exit_code":exit_code,"signal":signal});
        exit["committed_sequence"] = exit_sequence.to_string().into();
        let retained = body(&self.connection, self.profile, &admission, proposal, &exit)?;
        read_operation::response(self.profile, &retained)?;
        let sequence = number(&retained["committed_sequence"])?;
        let exit_bytes = write_canonical(&exit, self.profile)?;
        let retained_bytes = write_canonical(&retained, self.profile)?;
        let mut workspace_exit = before.clone();
        workspace_exit["last_sequence"] = exit_sequence.to_string().into();
        let mut workspace = workspace_exit.clone();
        workspace["last_sequence"] = sequence.to_string().into();
        let batch = exit_bytes
            .len()
            .checked_mul(3)
            .and_then(|n| n.checked_add(retained_bytes.len().checked_mul(2)?))
            .and_then(|n| n.checked_add(canonical(&workspace_exit, self.profile).ok()?.len()))
            .and_then(|n| n.checked_add(canonical(&workspace, self.profile).ok()?.len()))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if batch > self.profile.limit("transaction_batch_bytes")?
            || self.profile.limit("transaction_batch_events")? < 2
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        admit_write(&self.root, &self.connection, self.profile)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if stamp(&tx)? != self.stamp
            || state(&tx)? != before
            || launch::read_body(&tx, self.profile, launch.id())? != old
        {
            return Err(Error("STALE_OWNER"));
        }
        read_operation::commit_handoff(&tx)?;
        launch::record_transition(
            &tx,
            exit_sequence,
            &self.stamp,
            launch.id(),
            &exit,
            self.profile,
        )?;
        tx.execute("UPDATE launches SET state='QUIESCENT',body=?1,body_digest=?2,last_sequence=?3 WHERE launch_id=?4",params![exit_bytes,identity::blob_digest(&exit_bytes),exit_sequence,launch.id()]).map_err(db_error)?;
        fact(
            &tx,
            sequence,
            &self.stamp,
            id,
            KIND,
            &retained,
            self.profile,
        )?;
        tx.execute(
            "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1",
            [sequence],
        )
        .map_err(db_error)?;
        projection(&tx, &key(id), sequence, &retained, self.profile)?;
        projection(&tx, "workspace", sequence, &workspace, self.profile)?;
        tx.commit().map_err(db_error)?;
        self.root.validate_database_files()?;
        Ok(retained)
    }
}

#[cfg(test)]
mod borrowed_shape_tests {
    use super::*;
    use json_read::JsonRead;

    // Retained independent pre-draft expression, not the new Value wrapper.
    fn original_shape(admission: &Value) -> Result<bool, Error> {
        Ok(admission["context"]["secret_bindings"]
            .as_object()
            .is_some_and(|bindings| bindings.is_empty())
            && admission["context"]["driver_authorization"].is_null()
            && admission["context"].get("expansion_membership").is_none()
            && flow_model::task_output::file_names(&admission["context"]["declared_outputs"])?
                .is_empty()
            && admission["resources"]["external"] == object!({}))
    }

    #[test]
    fn borrowed_shape_matches_independent_original_missing_null_and_constraints() {
        let limits = flow_model::Limits {
            bytes: 1_048_576,
            nodes: 200_000,
            depth: 64,
            integer_digits: 64,
        };
        let base = object!({"context":{"secret_bindings":{},"driver_authorization":null,
            "declared_outputs":[]},"resources":{"external":{}}});
        let scalar = object!([{"name":"result","optional":false,"codec":"json",
            "codec_version":"1","schema_id":null,"managed":true}]);
        let file = object!([{"name":"result","optional":false,"codec":"file",
            "codec_version":"1","schema_id":null,"managed":true}]);
        let mut candidates = vec![Value::Null, object!({}), base.clone()];
        for (container, field, values) in [
            (
                "context",
                "secret_bindings",
                vec![Value::Null, object!([]), object!({"s":"x"})],
            ),
            (
                "context",
                "driver_authorization",
                vec![Value::Null, object!({}), object!([])],
            ),
            (
                "context",
                "expansion_membership",
                vec![Value::Null, object!({}), object!(false)],
            ),
            (
                "context",
                "declared_outputs",
                vec![
                    Value::Null,
                    object!({}),
                    scalar,
                    file,
                    object!([{"codec":"file"}]),
                    object!([null]),
                ],
            ),
            (
                "resources",
                "external",
                vec![Value::Null, object!([]), object!({"db":"1"})],
            ),
        ] {
            let mut missing = base.clone();
            missing[container].as_object_mut().unwrap().remove(field);
            candidates.push(missing);
            for value in values {
                let mut candidate = base.clone();
                candidate[container][field] = value;
                candidates.push(candidate);
            }
        }
        // Earlier shape rejection must not validate later malformed contracts.
        for field in [
            "secret_bindings",
            "driver_authorization",
            "expansion_membership",
        ] {
            let mut candidate = base.clone();
            candidate["context"][field] = object!({"unsupported":true});
            candidate["context"]["declared_outputs"] = object!([null]);
            candidates.push(candidate);
        }
        for candidate in candidates {
            let expected = original_shape(&candidate);
            assert_eq!(supported_shape(&candidate), expected);
            let bytes = identity::canonical(&candidate, limits).unwrap();
            assert_eq!(
                supported_shape_read(JsonRead::Canonical {
                    raw: &bytes,
                    limits,
                }),
                expected
            );
        }
    }
}
