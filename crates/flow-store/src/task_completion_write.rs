//! Shared preparation and transactional output/completion/reservation writes.
//! Callers establish original execution or explicit metadata-only authority.
use super::*;

pub(super) struct Input<'a> {
    pub admission: &'a Value,
    pub proposal: &'a Value,
    pub process: &'a Value,
    pub outcome: String,
    pub message_digest: String,
    pub results: OutputResults,
    pub retained_counts: serde_json::Map<String, Value>,
}

pub(in crate::workspace) struct PreparedCompletion<'a> {
    pub body: Value,
    input: Input<'a>,
    authority: Option<&'a task_publication::Authority>,
    workspace: Value,
    bytes: Vec<u8>,
    output_sequence: i64,
    sequence: i64,
    count: i64,
    batch: usize,
}

impl<'a> PreparedCompletion<'a> {
    #[cfg(test)]
    pub(in crate::workspace) fn batch_bytes(&self) -> usize {
        self.batch
    }
    pub(super) fn prepare(
        c: &Connection,
        p: &OperationalProfile,
        owner: &OwnerStamp,
        input: Input<'a>,
        authority: Option<&'a task_publication::Authority>,
    ) -> Result<Self, Error> {
        let Input {
            admission,
            proposal,
            process,
            ref outcome,
            ref message_digest,
            ref results,
            ref retained_counts,
        } = input;
        let id = admission["command_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        if let Some(authority) = authority {
            authority.check_scope(admission, owner)?;
        }
        verify_exit(c, p, admission, process, outcome)?;
        output_slots::ensure_count(c, id, 0)?;
        let active:bool=c.query_row("SELECT state='ADMITTED' AND terminal_sequence IS NULL FROM runtime_admissions WHERE command_id=?1",[id],|row|row.get(0)).map_err(db_error)?;
        if !active {
            return Err(Error("CORRUPT_STORE"));
        }
        let head = match authority {
            Some(authority) => authority.sequence(),
            None => publication::cut(c)?,
        };
        let output_sequence = head.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        let mut next = output_sequence;
        let mut outputs = serde_json::Map::new();
        let mut output_budget = 0usize;
        for (name, (codec, result)) in results {
            let slot = output_slots::Slot {
                name,
                codec,
                result: result.as_ref(),
            };
            output_budget = output_budget
                .checked_add(output_slots::budget(admission, &slot, next, p, authority)?)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            let output = next
                .checked_add(output_slots::events(codec, result.as_ref()) - 1)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            outputs.insert(name.clone(), output_slots::view(result.as_ref(), output));
            next = output.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        }
        let outputs = Value::Object(outputs);
        let file_stages =
            task_files::stage_reports(c, p, admission, &outputs, outcome, retained_counts, next)?;
        let mut body = object!({"command_id":id,"request_digest":admission["request_digest"],"command":admission["command"],"admission_sequence":admission["committed_sequence"],
            "run_id":admission["binding"]["run_id"],"attempt_id":admission["binding"]["attempt_id"],"segment_id":admission["binding"]["segment_id"],
            "completion_proposal":proposal,"completion_message_id":proposal["message_id"],"completion_digest":message_digest,"process_receipt":process,
            "execution":outcome,"required_outputs":output_status(admission,outcome),"output_commit":if output_committed(admission,outcome){"COMMITTED"}else{"NOT_COMMITTED"},"outputs":outputs,"file_stages":file_stages,"provider_observation":provider_observation(admission,next),
            "checks":"NOT_RUN","publication":"NOT_PUBLISHED","shutdown":"QUIESCENT","resources_released":true,"release_scope":"LOCAL_RUNTIME_RESERVATION","external_effects":"NOT_RECONCILED","completion_committed":true,
            "profile_id":p.profile_id,"incarnation":owner.incarnation,"owner_generation":owner.generation.to_string(),"committed_sequence":next.to_string()});
        if let Some(authority) = authority {
            authority.decorate(&mut body);
        }
        let bytes = write_canonical(&body, p)?;
        let mut workspace = state(c)?;
        workspace["generation"] = owner.generation.to_string().into();
        workspace["last_sequence"] = next.to_string().into();
        let count = workspace["record_count"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        let upper_added = i64::try_from(
            results
                .values()
                .filter(|(_, result)| result.is_some())
                .count(),
        )
        .map_err(|_| Error("RESOURCE_LIMIT"))?;
        if upper_added > 0 {
            workspace["record_count"] = count
                .checked_add(upper_added)
                .ok_or(Error("RESOURCE_LIMIT"))?
                .to_string()
                .into();
        }
        let batch = bytes
            .len()
            .checked_mul(3)
            .and_then(|n| n.checked_add(canonical(&workspace, p).ok()?.len()))
            .and_then(|n| n.checked_add(output_budget))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(Self {
            body,
            input,
            authority,
            workspace,
            bytes,
            output_sequence,
            sequence: next,
            count,
            batch,
        })
    }

    pub(in crate::workspace) fn admit(
        &self,
        p: &OperationalProfile,
        prefix_bytes: usize,
        prefix_events: usize,
    ) -> Result<(), Error> {
        if self
            .batch
            .checked_add(prefix_bytes)
            .ok_or(Error("RESOURCE_LIMIT"))?
            > p.limit("transaction_batch_bytes")?
            || usize::try_from(self.sequence - self.output_sequence + 1)
                .map_err(|_| Error("RESOURCE_LIMIT"))?
                .checked_add(prefix_events)
                .ok_or(Error("RESOURCE_LIMIT"))?
                > p.limit("transaction_batch_events")?
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        Ok(())
    }

    pub(in crate::workspace) fn write(
        &mut self,
        c: &Connection,
        p: &OperationalProfile,
        owner: &OwnerStamp,
    ) -> Result<(), Error> {
        self.write_with_initial_inputs(c, p, owner, None, None)
    }

    pub(super) fn write_with_initial_inputs(
        &mut self,
        c: &Connection,
        p: &OperationalProfile,
        owner: &OwnerStamp,
        hint: Option<&workflows::WorkflowInitialView>,
        alternate: Option<&workflows::WorkflowInitialView>,
    ) -> Result<(), Error> {
        self.write_with_pure_inputs(c, p, owner, hint, alternate, &mut None)
    }

    pub(super) fn write_with_pure_inputs(
        &mut self,
        c: &Connection,
        p: &OperationalProfile,
        owner: &OwnerStamp,
        hint: Option<&workflows::WorkflowInitialView>,
        alternate: Option<&workflows::WorkflowInitialView>,
        loan: &mut Option<expansion_publication::PureCompletionLoan>,
    ) -> Result<(), Error> {
        let generation = owner.generation.to_string();
        if self.body["owner_generation"].as_str() != Some(generation.as_str())
            || self.body["incarnation"] != owner.incarnation
        {
            return Err(Error("STALE_OWNER"));
        }
        let id = self.input.admission["command_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let mut cursor = self.output_sequence;
        let mut added_records = 0i64;
        for (name, (codec, result)) in &self.input.results {
            let slot = output_slots::Slot {
                name,
                codec,
                result: result.as_ref(),
            };
            let (actual, added) = output_slots::write_with_pure(
                c,
                p,
                output_slots::SlotPublication {
                    owner,
                    admission: self.input.admission,
                    sequence: cursor,
                    authority: self.authority,
                },
                &slot,
                output_slots::ProducerHints { hint, alternate },
                loan,
            )?;
            if actual != self.body["outputs"][name] {
                return Err(Error("CORRUPT_STORE"));
            }
            added_records = added_records
                .checked_add(i64::from(added))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            cursor = cursor
                .checked_add(output_slots::events(codec, result.as_ref()))
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
        if cursor != self.sequence {
            return Err(Error("CORRUPT_STORE"));
        }
        self.workspace["record_count"] = self
            .count
            .checked_add(added_records)
            .ok_or(Error("RESOURCE_LIMIT"))?
            .to_string()
            .into();
        fact(c, self.sequence, owner, id, "TASK_COMPLETED", &self.body, p)?;
        c.execute(
            "INSERT INTO task_completions VALUES(?1,?2,?3,?4,?5,?6)",
            params![
                id,
                self.input.proposal["message_id"].as_str(),
                self.input.message_digest,
                self.bytes,
                identity::blob_digest(&self.bytes),
                self.sequence
            ],
        )
        .map_err(db_error)?;
        c.execute("UPDATE runtime_admissions SET state='TERMINAL',terminal_sequence=?2 WHERE command_id=?1",params![id,self.sequence]).map_err(db_error)?;
        c.execute(
            "UPDATE workspace_header SET last_sequence=?1,record_count=?2 WHERE singleton=1",
            params![
                self.sequence,
                self.count
                    .checked_add(added_records)
                    .ok_or(Error("RESOURCE_LIMIT"))?
            ],
        )
        .map_err(db_error)?;
        projection(c, id, self.sequence, &self.body, p)?;
        projection(c, "workspace", self.sequence, &self.workspace, p)?;
        Ok(())
    }
}
