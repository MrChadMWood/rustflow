//! Explicit, local-owner trusted-compile approvals. Never publication/profile approval.
use super::*;
use flow_model::approval;
use std::time::{Duration, Instant};

fn operator() -> String {
    format!("local-uid:{}", rustix::process::geteuid().as_raw())
}
fn request_digest(
    subject: &Value,
    operator: &str,
    profile: &OperationalProfile,
) -> Result<String, Error> {
    Ok(identity::blob_digest(&canonical(
        &object!({"operation":"approve_trusted_compile","subject":subject,"operator_identity":operator}),
        profile,
    )?))
}

pub struct CompileAuthorization<'a, 'p> {
    store: &'a Store<'p>,
    approval_id: String,
    subject: Value,
}

/// Owned data, not a permit. Authorization must still be consumed at dispatch.
pub struct CompileInputs {
    sources: Vec<flow_model::source::CapturedSource>,
    environment: Value,
}
impl CompileInputs {
    pub fn sources(&self) -> &[flow_model::source::CapturedSource] {
        &self.sources
    }
    pub fn environment(&self) -> &Value {
        &self.environment
    }
}
impl<'a, 'p> CompileAuthorization<'a, 'p> {
    pub fn approval_id(&self) -> &str {
        &self.approval_id
    }
    pub fn deadline(&self) -> Result<Instant, Error> {
        self.store.check_compile_owner()?;
        self.store.check_compile_time()?;
        let owner = self.store.compile_deadline()?;
        Ok(self
            .invocation_deadline()?
            .map(|monitor| monitor.check())
            .transpose()?
            .map_or(owner, |deadline| deadline.min(owner)))
    }
    pub fn invocation_deadline(
        &self,
    ) -> Result<Option<invocation_budgets::InvocationDeadline>, Error> {
        self.store.check_compile_owner()?;
        let operation = read_operation::Operation::begin(
            &self.store.connection,
            self.store.profile,
            Instant::now(),
        )?;
        let result = source_invocations::compile_monitor(
            &self.store.connection,
            self.store.profile,
            &self.approval_id,
            &self.store.stamp,
        );
        operation.finish(&self.store.connection, result)
    }
    pub fn prepare_inputs(&self, scope: &Value) -> Result<CompileInputs, Error> {
        let subject = self.store.compile_subject(scope)?;
        if subject != self.subject {
            return Err(Error("APPROVAL_SUBJECT_MISMATCH"));
        }
        self.store
            .verify_compile_authorization(&self.approval_id, &subject)?;
        let inputs = self.store.collect_compile_inputs(&subject)?;
        self.store.check_compile_owner()?;
        self.store.check_compile_time()?;
        Ok(inputs)
    }
    /// Consuming trust authorization does not release a gate or launch code.
    pub fn authorize(self, scope: &Value) -> Result<(), Error> {
        self.authorize_registry(scope).map(|_| ())
    }
    /// Consume the same authorization at dispatch and retain only the existing
    /// read-only native Store borrow for post-proposal registry admission.
    pub fn authorize_registry(self, scope: &Value) -> Result<&'a Store<'p>, Error> {
        let subject = self.store.compile_subject(scope)?;
        if subject != self.subject {
            return Err(Error("APPROVAL_SUBJECT_MISMATCH"));
        }
        self.store
            .verify_compile_authorization(&self.approval_id, &subject)?;
        Ok(self.store)
    }
}

impl<'p> Store<'p> {
    fn check_compile_owner(&self) -> Result<(), Error> {
        self._owner.verify(&self.root)?;
        if stamp(&self.connection)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        Ok(())
    }
    fn compile_deadline(&self) -> Result<Instant, Error> {
        let millis = self.profile.limit("invocation_deadline_ms")?;
        if millis == 0 {
            return Err(Error("UNSUPPORTED_PROFILE"));
        }
        self.owner_started
            .checked_add(Duration::from_millis(
                u64::try_from(millis).map_err(|_| Error("RESOURCE_LIMIT"))?,
            ))
            .ok_or(Error("RESOURCE_LIMIT"))
    }
    fn check_compile_time(&self) -> Result<(), Error> {
        if crate::deadline_clock::now() >= self.compile_deadline()? {
            return Err(Error("APPROVAL_EXPIRED"));
        }
        Ok(())
    }
    fn compile_subject(&self, scope: &Value) -> Result<Value, Error> {
        self.check_compile_owner()?;
        compile_subject(&self.connection, self.profile, &self.stamp, scope)
    }
    fn validate_compile_inputs(&self, subject: &Value) -> Result<(), Error> {
        self.collect_compile_inputs(subject)?;
        Ok(())
    }

    fn collect_compile_inputs(&self, subject: &Value) -> Result<CompileInputs, Error> {
        let cut = self
            .connection
            .query_row(
                "SELECT last_sequence FROM workspace_header WHERE singleton=1",
                [],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        let sources = subject["source_snapshot_ids"]
            .as_array()
            .ok_or(Error("INVALID_APPROVAL_SUBJECT"))?;
        if sources.len() > self.profile.query_rows {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut bytes_left = source_capture_budget(self.profile)?;
        let mut metadata_left = self.profile.query_bytes;
        let mut captures = Vec::new();
        for id in sources {
            let record = context_records::read(
                &self.connection,
                self.profile,
                &self.stamp,
                cut,
                id.as_str().ok_or(Error("INVALID_APPROVAL_SUBJECT"))?,
                context_records::Kind::SourceSnapshot,
            )?;
            metadata_left = metadata_left
                .checked_sub(canonical(&record, self.profile)?.len())
                .ok_or(Error("RESOURCE_LIMIT"))?;
            let captured = source_capture::read_bytes(
                &self.root,
                record.into_owned(&self.connection)?,
                self.profile,
                bytes_left,
            )?;
            bytes_left = bytes_left
                .checked_sub(captured.bytes().len())
                .ok_or(Error("RESOURCE_LIMIT"))?;
            captures.push(captured);
        }
        let env = context_records::read(
            &self.connection,
            self.profile,
            &self.stamp,
            cut,
            subject["environment_id"]
                .as_str()
                .ok_or(Error("INVALID_APPROVAL_SUBJECT"))?,
            context_records::Kind::Environment,
        )?;
        if env["payload"]["platform_profile_id"] != self.profile.profile_id {
            return Err(Error("ENVIRONMENT_MISMATCH"));
        }
        if env["payload"]["closure_status"] == "MISSING" {
            return Err(Error("ENVIRONMENT_UNAVAILABLE"));
        }
        metadata_left
            .checked_sub(canonical(&env, self.profile)?.len())
            .ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(CompileInputs {
            sources: captures,
            environment: env.into_owned(&self.connection)?,
        })
    }

    /// Only this explicit mutation path records compile trust. Caller identity
    /// and audit time are observed here, never accepted from an approval payload.
    pub fn approve_trusted_compile(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        scope: &Value,
    ) -> Result<Value, Error> {
        self.check_compile_owner()?;
        if expected != &self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        valid_intent(intent)?;
        let subject = self.compile_subject(scope)?;
        self.validate_compile_inputs(&subject)?;
        let operator_identity = operator();
        let request = request_digest(&subject, &operator_identity, self.profile)?;
        if let Some(receipt) = lookup(&self.connection, intent, &request, self.profile)? {
            let id = receipt["record_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            let (record, stored_receipt, _) = self.load_compile_approval(id)?;
            if stored_receipt != receipt || receipt["subject"] != subject {
                return Err(Error("CORRUPT_STORE"));
            }
            return Ok(object!({"record":record,"receipt":receipt}));
        }
        self.check_compile_time()?;
        let workspace = state(&self.connection)?;
        let policy = approval::compile_policy(
            workspace["workspace_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
            &self.stamp.incarnation,
            self.stamp.generation,
            &self.profile.profile_id,
            self.profile.limit("invocation_deadline_ms")?,
        );
        let policy_id = identity::content_id("policy", &policy, self.profile.limits)?;
        let id = event_id("approval")?;
        admit_write(&self.root, &self.connection, self.profile)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if stamp(&tx)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let wall: String = tx
            .query_row("SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now')", [], |r| {
                r.get(0)
            })
            .map_err(db_error)?;
        let payload = object!({"scope_kind":"TRUSTED_COMPILE","subject_digest":identity::blob_digest(&canonical(&subject,self.profile)?),
            "operator_identity":operator_identity,"recorded_wall_utc":wall,"validity_policy_id":policy_id,"supersedes":null});
        let record =
            object!({"schema_version":1,"record_type":"approval","record_id":id,"payload":payload});
        approval::validate(&record, self.profile.limits)?;
        let prior: i64 = tx
            .query_row(
                "SELECT last_sequence FROM workspace_header WHERE singleton=1",
                [],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        let next = prior.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        let mut result = object!({"intent_id":intent,"record_id":id,"approval_digest":identity::blob_digest(&canonical(&record["payload"],self.profile)?),
            "subject":subject,"validity_policy_id":policy_id,"incarnation":self.stamp.incarnation,
             "owner_generation":self.stamp.generation.to_string(),"committed_sequence":next.to_string()});
        if source_invocations::enabled(&tx, self.profile)? {
            result["source_invocation_origin"] =
                source_invocations::child_origin(&tx, self.profile, intent, "approval")?;
        }
        let mut next_state = state(&tx)?;
        next_state["last_sequence"] = next.to_string().into();
        let old_count = next_state["record_count"]
            .as_str()
            .and_then(|n| n.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        next_state["record_count"] = old_count
            .checked_add(2)
            .ok_or(Error("RESOURCE_LIMIT"))?
            .to_string()
            .into();
        let mut total = 0usize;
        for value in [
            &policy,
            &record["payload"],
            &result,
            &result,
            &record,
            &next_state,
        ] {
            total = total
                .checked_add(write_canonical(value, self.profile)?.len())
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
        if total > self.profile.limit("transaction_batch_bytes")? {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let policy_inserted =
            insert_record(&tx, &policy_id, "policy", &policy, next, self.profile)?;
        if !insert_record(&tx, &id, "approval", &record["payload"], next, self.profile)? {
            return Err(Error("IDENTITY_COLLISION"));
        }
        fact(
            &tx,
            next,
            &self.stamp,
            &id,
            "TRUSTED_COMPILE_APPROVED",
            &result,
            self.profile,
        )?;
        receipt(
            &tx,
            Intent {
                id: intent,
                operation: "approve_trusted_compile",
                request_digest: &request,
            },
            &self.stamp.incarnation,
            next,
            &result,
            self.profile,
        )?;
        let added = 1 + i64::from(policy_inserted);
        next_state["record_count"] = old_count
            .checked_add(added)
            .ok_or(Error("RESOURCE_LIMIT"))?
            .to_string()
            .into();
        tx.execute("UPDATE workspace_header SET last_sequence=?1,record_count=record_count+?2 WHERE singleton=1",params![next,added]).map_err(db_error)?;
        projection(&tx, &id, next, &record, self.profile)?;
        projection(&tx, "workspace", next, &next_state, self.profile)?;
        tx.commit().map_err(db_error)?;
        Ok(object!({"record":record,"receipt":result}))
    }

    pub(super) fn load_compile_approval(&self, id: &str) -> Result<(Value, Value, Value), Error> {
        self.check_compile_owner()?;
        read_compile_approval(&self.connection, self.profile, &self.stamp, id)
    }
}

fn compile_subject(
    connection: &Connection,
    profile: &OperationalProfile,
    owner: &OwnerStamp,
    scope: &Value,
) -> Result<Value, Error> {
    let workspace = state(connection)?;
    approval::compile_subject(
        scope,
        workspace["workspace_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
        &owner.incarnation,
        &profile.profile_id,
        profile.limits,
    )
}

pub(super) fn read_compile_approval(
    connection: &Connection,
    profile: &OperationalProfile,
    stamp: &OwnerStamp,
    id: &str,
) -> Result<(Value, Value, Value), Error> {
    CompileApprovalRead {
        connection,
        profile,
        stamp,
    }
    .load(id)
}

struct CompileApprovalRead<'a> {
    connection: &'a Connection,
    profile: &'a OperationalProfile,
    stamp: &'a OwnerStamp,
}

impl CompileApprovalRead<'_> {
    fn read_approval_record(&self, id: &str, domain: &str) -> Result<(Value, String, i64), Error> {
        let sizes: Option<(i64,i64,i64)> = self.connection.query_row("SELECT length(canonical_body),length(CAST(body_digest AS BLOB)),created_sequence FROM records WHERE record_id=?1 AND domain=?2 AND format_major=1",params![id,domain],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional().map_err(db_error)?;
        let Some((size, digest_size, sequence)) = sizes else {
            return Err(Error("APPROVAL_NOT_FOUND"));
        };
        let cap = self.profile.limits.bytes;
        if size < 0 || size as u64 > cap as u64 || !(1..=256).contains(&digest_size) {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let (bytes, digest): (Vec<u8>, String) = self
            .connection
            .query_row(
                "SELECT canonical_body,body_digest FROM records WHERE record_id=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(db_error)?;
        if identity::blob_digest(&bytes) != digest {
            return Err(Error("CORRUPT_STORE"));
        }
        let body = json::parse(&bytes, self.profile.limits).map_err(|_| Error("CORRUPT_STORE"))?;
        if canonical(&body, self.profile)? != bytes {
            return Err(Error("CORRUPT_STORE"));
        }
        let head: i64 = self
            .connection
            .query_row(
                "SELECT last_sequence FROM workspace_header WHERE singleton=1",
                [],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        if sequence < 1 || sequence > head {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok((body, digest, sequence))
    }

    fn load(&self, id: &str) -> Result<(Value, Value, Value), Error> {
        if !identity::is_event_id("approval", id) {
            return Err(Error("INVALID_APPROVAL"));
        }
        let (payload, digest, sequence) = self.read_approval_record(id, "approval")?;
        let record =
            object!({"schema_version":1,"record_type":"approval","record_id":id,"payload":payload});
        approval::validate(&record, self.profile.limits).map_err(|_| Error("CORRUPT_STORE"))?;
        if record["payload"]["scope_kind"] != "TRUSTED_COMPILE"
            || !record["payload"]["supersedes"].is_null()
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let (size,scalar_size): (i64,i64) = self.connection.query_row("SELECT length(canonical_body),length(CAST(body_digest AS BLOB)) FROM facts WHERE sequence=?1 AND entity_id=?2 AND kind='TRUSTED_COMPILE_APPROVED' AND incarnation=?3 AND owner_generation BETWEEN 1 AND ?4",
            params![sequence,id,self.stamp.incarnation,self.stamp.generation],|r|Ok((r.get(0)?,r.get(1)?))).map_err(db_error)?;
        if size < 0 || size as u64 > self.profile.limits.bytes as u64 || scalar_size > 256 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let (bytes, fact_digest): (Vec<u8>, String) = self
            .connection
            .query_row(
                "SELECT canonical_body,body_digest FROM facts WHERE sequence=?1",
                [sequence],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(db_error)?;
        if identity::blob_digest(&bytes) != fact_digest {
            return Err(Error("CORRUPT_STORE"));
        }
        let fact = json::parse(&bytes, self.profile.limits).map_err(|_| Error("CORRUPT_STORE"))?;
        // Event IDs do not hash their payload. Bind the observed approval bytes
        // to the independent fact/receipt before using any payload-supplied actor.
        if fact["approval_digest"] != digest || fact["record_id"] != id {
            return Err(Error("CORRUPT_STORE"));
        }
        let intent = fact["intent_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        valid_intent(intent).map_err(|_| Error("CORRUPT_STORE"))?;
        let operator_identity = record["payload"]["operator_identity"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let request = request_digest(&fact["subject"], operator_identity, self.profile)?;
        let result = lookup(self.connection, intent, &request, self.profile)?
            .ok_or(Error("CORRUPT_STORE"))?;
        let matches: bool = self.connection.query_row("SELECT operation='approve_trusted_compile' AND committed_sequence=?2 FROM intents WHERE intent_id=?1",params![intent,sequence],|r|r.get(0)).map_err(db_error)?;
        if !matches
            || canonical(&result, self.profile)? != bytes
            || result["record_id"] != id
            || result["approval_digest"] != digest
            || result["validity_policy_id"] != record["payload"]["validity_policy_id"]
            || record["payload"]["subject_digest"]
                != identity::blob_digest(&canonical(&result["subject"], self.profile)?)
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let operation =
            read_operation::Operation::begin(self.connection, self.profile, Instant::now())?;
        let origin_result = source_invocations::verify_child_origin(
            self.connection,
            self.profile,
            intent,
            "approval",
            result.get("source_invocation_origin"),
        );
        operation.finish(self.connection, origin_result)?;
        let scope = object!({"source_snapshot_ids":result["subject"]["source_snapshot_ids"],"environment_id":result["subject"]["environment_id"]});
        if compile_subject(self.connection, self.profile, self.stamp, &scope)? != result["subject"]
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let policy_id = result["validity_policy_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let (policy, _, policy_sequence) = self.read_approval_record(policy_id, "policy")?;
        let generation: i64 = result["owner_generation"]
            .as_str()
            .and_then(|n| n.parse().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        if policy_sequence > sequence
            || identity::content_id("policy", &policy, self.profile.limits)? != policy_id
            || policy
                != approval::compile_policy(
                    result["subject"]["workspace_id"]
                        .as_str()
                        .ok_or(Error("CORRUPT_STORE"))?,
                    &self.stamp.incarnation,
                    generation,
                    &self.profile.profile_id,
                    self.profile.limit("invocation_deadline_ms")?,
                )
        {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok((record, result, policy))
    }
}

impl<'p> Store<'p> {
    fn verify_compile_authorization(&self, id: &str, subject: &Value) -> Result<(), Error> {
        self.check_compile_owner()?;
        self.check_compile_time()?;
        let (record, receipt, policy) = self.load_compile_approval(id)?;
        if record["payload"]["scope_kind"] != "TRUSTED_COMPILE" {
            return Err(Error("WRONG_APPROVAL_SCOPE"));
        }
        if receipt["subject"] != *subject {
            return Err(Error("APPROVAL_SUBJECT_MISMATCH"));
        }
        let generation = self.stamp.generation.to_string();
        if policy["owner_generation"].as_str() != Some(generation.as_str()) {
            return Err(Error("STALE_APPROVAL"));
        }
        if record["payload"]["operator_identity"] != operator() {
            return Err(Error("APPROVAL_OPERATOR_MISMATCH"));
        }
        self.validate_compile_inputs(subject)?;
        self.check_compile_owner()?;
        self.check_compile_time()?;
        source_invocations::compile_monitor(&self.connection, self.profile, id, &self.stamp)?;
        Ok(())
    }

    pub fn compile_authorization(
        &self,
        id: &str,
        scope: &Value,
    ) -> Result<CompileAuthorization<'_, 'p>, Error> {
        let subject = self.compile_subject(scope)?;
        self.verify_compile_authorization(id, &subject)?;
        Ok(CompileAuthorization {
            store: self,
            approval_id: id.to_owned(),
            subject,
        })
    }
}
