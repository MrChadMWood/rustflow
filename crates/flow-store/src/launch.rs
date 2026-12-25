//! Durable launch authority; persistence does not prove process death.
use super::*;
#[path = "launch_record.rs"]
mod record;

// Document admission stays in record::load. Native consumers additionally bind
// the candidate's SOURCE semantics before using or returning launch evidence.
fn load(
    connection: &Connection,
    id: &str,
    profile: &OperationalProfile,
) -> Result<record::StoredLaunch, Error> {
    let stored = record::load(connection, id, profile)?;
    finish_read(connection, profile, id, stored)
}

fn finish_read(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
    stored: record::ReadLaunch,
) -> Result<record::StoredLaunch, Error> {
    let origin = source_invocations::verify_child_origin_by(
        connection,
        profile,
        id,
        "launch",
        stored.origin_present(),
        |expected| stored.origin_matches(expected),
    )?;
    Ok(stored.into_stored(origin))
}

pub(super) fn source_invocation_origin(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
) -> Result<Option<Value>, Error> {
    let mut stored = load(connection, id, profile)?;
    Ok(stored
        .body
        .as_object_mut()
        .ok_or(Error("CORRUPT_STORE"))?
        .remove("source_invocation_origin"))
}

pub(super) fn read_body(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
) -> Result<Value, Error> {
    Ok(load(connection, id, profile)?.body)
}

/// One actual native launch read, carried only through an immediate consumer.
/// This is read evidence, never launch or execution permission.
pub(super) struct CurrentLaunch {
    origin: read_operation::CohortOrigin,
    stored: record::StoredLaunch,
}
impl CurrentLaunch {
    pub(super) fn read(c: &Connection, p: &OperationalProfile, id: &str) -> Result<Self, Error> {
        let root = read_operation::operation_root(c)?;
        let origin = read_operation::CohortOrigin::capture(c, p, &root)?;
        let stored = load(c, id, p)?;
        origin.check_profile(c, p)?;
        Ok(Self { origin, stored })
    }
    pub(super) fn body(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        id: &str,
    ) -> Result<&Value, Error> {
        self.check(c, p)?;
        read_operation::step(c, id.len())?;
        if self.stored.body["launch_id"] != id {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(&self.stored.body)
    }
    pub(super) fn check(&self, c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
        self.origin.check_profile(c, p)
    }
    pub(super) fn admission(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        id: &str,
        digest: &str,
        owner: &OwnerStamp,
    ) -> Result<(), Error> {
        self.body(c, p, id)?;
        if self.stored.owner != *owner || self.stored.request_digest != digest {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(())
    }
}

pub(super) fn read_body_at(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
    cut: i64,
) -> Result<(Value, i64), Error> {
    let stored = load_at_cut(connection, id, profile, cut)?;
    Ok((stored.body, stored.sequence))
}

fn load_at_cut(
    connection: &Connection,
    id: &str,
    profile: &OperationalProfile,
    cut: i64,
) -> Result<record::StoredLaunch, Error> {
    let stored = record::at_cut(connection, id, profile, cut)?;
    finish_read(connection, profile, id, stored)
}

pub(super) fn verify_admission_binding(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
    digest: &str,
    owner: &OwnerStamp,
) -> Result<(), Error> {
    let stored = load(connection, id, profile)?;
    if stored.owner != *owner || stored.request_digest != digest {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

pub(super) fn verify_terminal(
    connection: &Connection,
    profile: &OperationalProfile,
    receipt: &Value,
) -> Result<(), Error> {
    verify_terminal_read(
        connection,
        profile,
        flow_model::json::FieldRead::Value(receipt),
    )
}

pub(super) fn verify_terminal_read(
    connection: &Connection,
    profile: &OperationalProfile,
    body: flow_model::json::FieldRead<'_>,
) -> Result<(), Error> {
    let id = body
        .member("launch_id")?
        .ok_or(Error("CORRUPT_STORE"))?
        .text(Error("CORRUPT_STORE"))?;
    // Keep the independent native read, including SOURCE-origin authority. A
    // CurrentLaunch selected by another consumer cannot replace this proof.
    let stored = load(connection, id.as_ref(), profile)?;
    if stored.state != "QUIESCENT" || !body.equals_value(&stored.body)? {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

/// Opaque reference to an intent committed by this owner generation.
pub struct LaunchIntent {
    id: String,
    owner: OwnerStamp,
    file_size_limit: Option<u64>,
}

impl LaunchIntent {
    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn owner_stamp(&self) -> &OwnerStamp {
        &self.owner
    }
    pub fn file_size_limit_bytes(&self) -> Option<u64> {
        self.file_size_limit
    }
}

/// Authority cannot be deserialized or outlive the store's owner lock. A gate
/// must consume this value, rather than accept an identifier from worker input.
pub struct CommittedPermit<'s, 'p> {
    _store: &'s Store<'p>,
    launch_id: String,
    request_digest: String,
    process: Value,
}

impl CommittedPermit<'_, '_> {
    pub fn launch_id(&self) -> &str {
        &self.launch_id
    }

    /// Original owner-session budget; possession never renews it or a generation.
    pub fn deadline(&self) -> Result<std::time::Instant, Error> {
        self._store._owner.verify(&self._store.root)?;
        if stamp(&self._store.connection)? != self._store.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let millis = self._store.profile.limit("invocation_deadline_ms")?;
        if millis == 0 {
            return Err(Error("UNSUPPORTED_PROFILE"));
        }
        let deadline = self
            ._store
            .owner_started
            .checked_add(std::time::Duration::from_millis(
                u64::try_from(millis).map_err(|_| Error("RESOURCE_LIMIT"))?,
            ))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if crate::deadline_clock::now() >= deadline {
            return Err(Error("INVOCATION_DEADLINE"));
        }
        Ok(self
            .invocation_deadline()?
            .map(|monitor| monitor.check())
            .transpose()?
            .map_or(deadline, |bound| bound.min(deadline)))
    }

    pub fn invocation_deadline(
        &self,
    ) -> Result<Option<invocation_budgets::InvocationDeadline>, Error> {
        self._store._owner.verify(&self._store.root)?;
        if stamp(&self._store.connection)? != self._store.stamp {
            return Err(Error("STALE_OWNER"));
        }
        source_invocations::launch_monitor(
            &self._store.connection,
            self._store.profile,
            &self.launch_id,
            &self._store.stamp,
        )
    }

    /// Check the exact inputs and registered process before consuming the
    /// permit at the native gate. A matching ID alone is insufficient.
    pub fn authorizes(
        &self,
        launch_id: &str,
        request: &Value,
        process: &Value,
    ) -> Result<(), Error> {
        self.deadline()?;
        let stored = load(
            &self._store.connection,
            &self.launch_id,
            self._store.profile,
        )?;
        if stored.owner != self._store.stamp
            || stored.state != "PERMITTED"
            || stored.request_digest != self.request_digest
            || stored.body["process"] != self.process
        {
            return Err(Error("PERMIT_BINDING_MISMATCH"));
        }
        if self.launch_id != launch_id
            || self.request_digest
                != identity::blob_digest(&canonical(request, self._store.profile)?)
            || &self.process != process
        {
            return Err(Error("PERMIT_BINDING_MISMATCH"));
        }
        Ok(())
    }
}

pub(super) fn reject_unfinished(
    connection: &Connection,
    profile: &OperationalProfile,
) -> Result<(), Error> {
    let unfinished: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM launches WHERE state!='QUIESCENT')",
            [],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    if unfinished {
        return Err(Error("UNFINISHED_LAUNCH"));
    }
    // Both heads are indexed: do not scan completed history on every admission.
    // A projected QUIESCENT label alone is never evidence of a committed stop.
    let projected = record::head(connection, false)?;
    let authoritative = record::head(connection, true)?;
    if projected != authoritative {
        return Err(Error("CORRUPT_STORE"));
    }
    if let Some((id, sequence)) = authoritative {
        let record = load(connection, &id, profile)?;
        if record.state != "QUIESCENT" || record.sequence != sequence {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    Ok(())
}

/// The only exception to the strict singleton lane is a fully verified set of
/// sibling task launches in one current-owner workflow. Generic callers retain
/// reject_unfinished; a projected state label never establishes this exception.
pub(super) fn reject_unfinished_except(
    connection: &Connection,
    profile: &OperationalProfile,
    owner: &OwnerStamp,
    allowed: &std::collections::BTreeMap<String, String>,
) -> Result<(), Error> {
    if allowed.is_empty() {
        return reject_unfinished(connection, profile);
    }
    for (id, admission) in allowed {
        let launch = load(connection, id, profile)?;
        if launch.owner != *owner
            || launch.body["admission_command_id"] != *admission
            || !matches!(launch.state.as_str(), "PERMITTED" | "QUIESCENT")
        {
            return Err(Error("UNFINISHED_LAUNCH"));
        }
    }
    let placeholders = vec!["?"; allowed.len()].join(",");
    let unknown: bool = connection.query_row(
        &format!("SELECT EXISTS(SELECT 1 FROM launches WHERE state!='QUIESCENT' AND launch_id NOT IN ({placeholders}))"),
        rusqlite::params_from_iter(allowed.keys()), |row| row.get(0),
    ).map_err(db_error)?;
    if unknown {
        return Err(Error("UNFINISHED_LAUNCH"));
    }
    let projected = record::head(connection, false)?;
    let authoritative = record::head(connection, true)?;
    if projected != authoritative {
        return Err(Error("CORRUPT_STORE"));
    }
    if let Some((id, sequence)) = authoritative {
        let latest = load(connection, &id, profile)?;
        if latest.sequence != sequence
            || (!allowed.contains_key(&id) && latest.state != "QUIESCENT")
        {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    Ok(())
}

pub(super) fn validate_exit(exit_code: Option<i32>, signal: Option<i32>) -> Result<(), Error> {
    if exit_code.is_some() == signal.is_some()
        || exit_code.is_some_and(|code| !(0..=255).contains(&code))
        || signal.is_some_and(|signal| !(1..=64).contains(&signal))
    {
        return Err(Error("INVALID_PROCESS_EXIT"));
    }
    Ok(())
}

fn validate_process(process: &Value) -> Result<(), Error> {
    let fields = process
        .as_object()
        .ok_or(Error("INVALID_PROCESS_IDENTITY"))?;
    exact_fields(
        fields,
        &["pid", "start_ticks", "boot_id", "containment", "channel_id"],
    )?;
    if fields
        .values()
        .any(|value| value.as_str().is_none_or(str::is_empty))
    {
        return Err(Error("INVALID_PROCESS_IDENTITY"));
    }
    for name in ["pid", "start_ticks"] {
        let text = fields[name]
            .as_str()
            .ok_or(Error("INVALID_PROCESS_IDENTITY"))?;
        let number: u64 = text
            .parse()
            .map_err(|_| Error("INVALID_PROCESS_IDENTITY"))?;
        if number == 0 || number.to_string() != text {
            return Err(Error("INVALID_PROCESS_IDENTITY"));
        }
    }
    Ok(())
}

fn next_sequence(connection: &Connection) -> Result<i64, Error> {
    let prior: i64 = connection
        .query_row(
            "SELECT last_sequence FROM workspace_header WHERE singleton=1",
            [],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    prior.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))
}

pub(super) fn record_transition(
    connection: &Connection,
    sequence: i64,
    owner: &OwnerStamp,
    id: &str,
    body: &Value,
    profile: &OperationalProfile,
) -> Result<(), Error> {
    // Account for fact, launch projection, workspace projection and launch body.
    let mut workspace = state(connection)?;
    workspace["last_sequence"] = sequence.to_string().into();
    let total = write_canonical(body, profile)?
        .len()
        .checked_mul(3)
        .and_then(|n| n.checked_add(canonical(&workspace, profile).ok()?.len()))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if total > profile.limit("transaction_batch_bytes")? {
        return Err(Error("RESOURCE_LIMIT"));
    }
    fact(
        connection,
        sequence,
        owner,
        id,
        "LAUNCH_TRANSITION",
        body,
        profile,
    )?;
    connection
        .execute(
            "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1",
            [sequence],
        )
        .map_err(db_error)?;
    projection(connection, id, sequence, body, profile)?;
    projection(connection, "workspace", sequence, &workspace, profile)
}

impl<'p> Store<'p> {
    /// Read the original committed local-exit receipt without recreating a
    /// launch or granting permission. Transient logs are not durable artifacts.
    pub fn launch_receipt(&self, intent: &str, request: &Value) -> Result<Option<Value>, Error> {
        valid_intent(intent)?;
        self._owner.verify(&self.root)?;
        if stamp(&self.connection)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let digest = identity::blob_digest(&canonical(request, self.profile)?);
        workflows::check_namespace(&self.connection, self.profile, intent, None)?;
        source_capture::check_intent(&self.connection, intent, &digest, self.profile)?;
        let matches_id: Option<bool> = self
            .connection
            .query_row(
                "SELECT launch_id=intent_id FROM launches WHERE intent_id=?1",
                [intent],
                |r| r.get(0),
            )
            .optional()
            .map_err(db_error)?;
        let Some(matches_id) = matches_id else {
            return Ok(None);
        };
        if !matches_id {
            return Err(Error("CORRUPT_STORE"));
        }
        let stored = load(&self.connection, intent, self.profile)?;
        if stored.request_digest != digest {
            return Err(Error("INTENT_COLLISION"));
        }
        if stored.state != "QUIESCENT" {
            return Err(Error("UNFINISHED_LAUNCH"));
        }
        Ok(Some(stored.body))
    }

    /// Caller is the trusted admission authority. The request binds captured
    /// execution inputs; it is not interpreted as argv or executed by storage.
    pub fn begin_launch(&mut self, intent: &str, request: &Value) -> Result<LaunchIntent, Error> {
        valid_intent(intent)?;
        let file_size_limit = flow_model::process_limits::file_size_limit(request)?;
        let staging_cap = self.profile.limit("staging_bytes")? as u64;
        if file_size_limit.is_some_and(|value| value > staging_cap) {
            return Err(Error("RESOURCE_LIMIT"));
        }
        self._owner.verify(&self.root)?;
        let digest = identity::blob_digest(&canonical(request, self.profile)?);
        constructions::check_namespace(&self.connection, intent, &digest)?;
        workflows::check_namespace(&self.connection, self.profile, intent, None)?;
        source_capture::check_intent(&self.connection, intent, &digest, self.profile)?;
        admit_write(&self.root, &self.connection, self.profile)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if stamp(&tx)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let prior: Option<bool> = tx
            .query_row(
                "SELECT launch_id=intent_id FROM launches WHERE intent_id=?1",
                [intent],
                |row| row.get(0),
            )
            .optional()
            .map_err(db_error)?;
        if let Some(matches_id) = prior {
            if !matches_id {
                return Err(Error("CORRUPT_STORE"));
            }
            let prior = load(&tx, intent, self.profile)?;
            if digest != prior.request_digest {
                return Err(Error("INTENT_COLLISION"));
            }
            if prior.state == "QUIESCENT" {
                return Err(Error("LAUNCH_ALREADY_FINISHED"));
            }
            if prior.owner != self.stamp {
                return Err(Error("STALE_OWNER"));
            }
            return Ok(LaunchIntent {
                id: intent.to_owned(),
                owner: self.stamp.clone(),
                file_size_limit,
            });
        }
        let used: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM intents WHERE intent_id=?1)",
                [intent],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        if used {
            return Err(Error("INTENT_COLLISION"));
        }
        reject_unfinished(&tx, self.profile)?;
        file_outputs::ensure_free(&tx, self.profile)?;
        let operation = read_operation::Operation::begin_at_root(
            &tx,
            self.profile,
            &self.root,
            std::time::Instant::now(),
        )?;
        let result = workflows::ensure_free(&tx, self.profile);
        operation.finish(&tx, result)?;
        // One launch per command intent in this candidate; do not introduce a
        // new public identity domain before the attempt/segment model lands.
        let id = intent.to_owned();
        let sequence = next_sequence(&tx)?;
        let mut body = object!({"launch_id":id,"state":"INTENT","request_digest":digest,"profile_id":self.profile.profile_id,"incarnation":self.stamp.incarnation,"owner_generation":self.stamp.generation.to_string()});
        if source_invocations::enabled(&tx, self.profile)? {
            body["source_invocation_origin"] =
                source_invocations::child_origin(&tx, self.profile, &id, "launch")?;
        }
        let bytes = write_canonical(&body, self.profile)?;
        record_transition(&tx, sequence, &self.stamp, &id, &body, self.profile)?;
        tx.execute(
            "INSERT INTO launches VALUES(?1,?2,?3,?4,?5,'INTENT',?6,?7,?8)",
            params![
                id,
                intent,
                digest,
                self.stamp.incarnation,
                self.stamp.generation,
                bytes,
                identity::blob_digest(&bytes),
                sequence
            ],
        )
        .map_err(db_error)?;
        tx.commit().map_err(db_error)?;
        Ok(LaunchIntent {
            id,
            owner: self.stamp.clone(),
            file_size_limit,
        })
    }

    /// Persist supervisor observations, never worker assertions. This checks
    /// record shape only; the platform supervisor must retain live kernel handles.
    pub fn register_launch(&mut self, launch: &LaunchIntent, process: &Value) -> Result<(), Error> {
        validate_process(process)?;
        self.transition_launch(launch, "INTENT", "REGISTERED", Some(process))
            .map(|_| ())
    }

    pub fn permit_launch(
        &mut self,
        launch: &LaunchIntent,
    ) -> Result<CommittedPermit<'_, 'p>, Error> {
        let body = self.transition_launch(launch, "REGISTERED", "PERMITTED", None)?;
        Ok(CommittedPermit {
            _store: self,
            launch_id: launch.id.clone(),
            request_digest: body["request_digest"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?
                .to_owned(),
            process: body["process"].clone(),
        })
    }

    /// Trusted supervisor persistence boundary, not a worker-message handler.
    /// Caller must have observed namespace-init death through its retained
    /// kernel handle and reaped the launcher. An exit message is not evidence.
    /// The runtime exposes this only through its privately constructed observed
    /// exit value. External-effect uncertainty is not resolved by this local fact.
    /// An identical replay preserves the original receipt/sequence; a changed
    /// observation is a conflict, never a second terminal fact.
    pub fn record_launch_exit(
        &mut self,
        launch: &LaunchIntent,
        process: &Value,
        exit_code: Option<i32>,
        signal: Option<i32>,
    ) -> Result<Value, Error> {
        validate_exit(exit_code, signal)?;
        self.transition_launch(
            launch,
            "PERMITTED",
            "QUIESCENT",
            Some(&object!({
                "process":process, "exit_code":exit_code, "signal":signal
            })),
        )
    }

    fn transition_launch(
        &mut self,
        launch: &LaunchIntent,
        from: &str,
        to: &str,
        process: Option<&Value>,
    ) -> Result<Value, Error> {
        self._owner.verify(&self.root)?;
        if launch.owner != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        admit_write(&self.root, &self.connection, self.profile)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if stamp(&tx)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let stored = load(&tx, &launch.id, self.profile)?;
        if stored.owner != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        if stored.state == "QUIESCENT" && to == "QUIESCENT" {
            if Some(&stored.body["observed_exit"]) != process {
                return Err(Error("LAUNCH_EXIT_CONFLICT"));
            }
            return Ok(stored.body);
        }
        if stored.state != from {
            return Err(Error("INVALID_LAUNCH_TRANSITION"));
        }
        if to == "PERMITTED" {
            source_invocations::launch_monitor(&tx, self.profile, &launch.id, &self.stamp)?;
            let output: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM file_outputs WHERE launch_id=?1 AND terminal_sequence IS NULL)",
                [&launch.id], |row|row.get(0),
            ).map_err(db_error)?;
            if output {
                stage_registration::require_current(&tx, &self.root, self.profile, &stored.body)?;
            }
        }
        let mut body = stored.body;
        body["state"] = to.into();
        if let Some(process) = process {
            if to == "QUIESCENT" {
                if body["process"] != process["process"] {
                    return Err(Error("PROCESS_IDENTITY_MISMATCH"));
                }
                body["observed_exit"] = process.clone();
            } else {
                body["process"] = process.clone();
            }
        }
        let sequence = next_sequence(&tx)?;
        if to == "QUIESCENT" {
            body["committed_sequence"] = sequence.to_string().into();
        }
        let bytes = write_canonical(&body, self.profile)?;
        record_transition(&tx, sequence, &self.stamp, &launch.id, &body, self.profile)?;
        tx.execute("UPDATE launches SET state=?1,body=?2,body_digest=?3,last_sequence=?4 WHERE launch_id=?5", params![to,bytes,identity::blob_digest(&bytes),sequence,launch.id]).map_err(db_error)?;
        if to == "PERMITTED" {
            let operation = read_operation::Operation::begin_at_root(
                &tx,
                self.profile,
                &self.root,
                std::time::Instant::now(),
            )?;
            let result = runtime_workers::on_permission(&tx, self.profile, &self.stamp, &body);
            operation.finish(&tx, result)?;
        }
        tx.commit().map_err(db_error)?;
        Ok(body)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Independent pre-borrowed oracle: retain indexing, independent load and
    // state-before-whole-body comparison rather than calling either wrapper.
    fn original_verify_terminal(
        connection: &Connection,
        profile: &OperationalProfile,
        receipt: &Value,
    ) -> Result<(), Error> {
        let id = receipt["launch_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let stored = load(connection, id, profile)?;
        if stored.state != "QUIESCENT" || stored.body != *receipt {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(())
    }

    fn terminal_read_matches_original(
        connection: &Connection,
        profile: &OperationalProfile,
        receipt: &Value,
    ) {
        let expected = original_verify_terminal(connection, profile, receipt);
        assert_eq!(verify_terminal(connection, profile, receipt), expected);
        let bytes = identity::canonical(receipt, profile.limits).unwrap();
        let read = flow_model::json::FieldRead::canonical(&bytes, profile.limits).unwrap();
        assert_eq!(verify_terminal_read(connection, profile, read), expected);
    }

    #[test]
    fn terminal_receipt_replays_but_stale_owner_and_conflicting_exit_cannot_commit() {
        let profile = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/storage-linux.json"),
            true,
        )
        .unwrap();
        let path = std::env::current_dir()
            .unwrap()
            .join(format!("launch-test-{}", event_id("command").unwrap()));
        initialize(
            &path,
            "command:r128:00000000000000000000000000000011",
            &profile,
        )
        .unwrap();
        let intent = "command:r128:00000000000000000000000000000012";
        let request = object!({"argv":["/bin/true"]});
        let process = object!({"pid":"123","start_ticks":"456","boot_id":"fixture-boot","containment":"fixture-namespace","channel_id":"fixture-channel"});
        let (launch, receipt) = {
            let mut store = Store::open(&path, &profile).unwrap();
            let launch = store.begin_launch(intent, &request).unwrap();
            store.register_launch(&launch, &process).unwrap();
            let _ = store.permit_launch(&launch).unwrap();
            let receipt = store
                .record_launch_exit(&launch, &process, Some(7), None)
                .unwrap();
            // The positive is the existing writer-created native receipt, not
            // a self-consistent fabricated SQL launch/projection/fact fixture.
            assert_eq!(
                original_verify_terminal(&store.connection, &profile, &receipt),
                Ok(())
            );
            terminal_read_matches_original(&store.connection, &profile, &receipt);
            let mut wrong_owner = receipt.clone();
            wrong_owner["owner_generation"] = "999999".into();
            let mut wrong_kind = receipt.clone();
            wrong_kind["observed_exit"] = object!([[], {}, null]);
            let mut wide_owner = receipt.clone();
            wide_owner["owner_generation"] = Value::Array(vec![Value::Null; 4096]);
            for candidate in [
                Value::Null,
                object!([]),
                object!({}),
                object!({"launch_id":null}),
                object!({"launch_id":[]} ),
                object!({"launch_id":"missing-native-launch","owner_generation":[]}),
                wrong_owner,
                wrong_kind,
                wide_owner,
            ] {
                assert!(original_verify_terminal(&store.connection, &profile, &candidate).is_err());
                terminal_read_matches_original(&store.connection, &profile, &candidate);
            }
            let before = state(&store.connection).unwrap();
            assert_eq!(
                store
                    .record_launch_exit(&launch, &process, Some(7), None)
                    .unwrap(),
                receipt
            );
            assert_eq!(
                store
                    .record_launch_exit(&launch, &process, Some(0), None)
                    .unwrap_err()
                    .0,
                "LAUNCH_EXIT_CONFLICT"
            );
            assert_eq!(state(&store.connection).unwrap(), before);
            assert_eq!(
                store.begin_launch(intent, &request).err().unwrap().0,
                "LAUNCH_ALREADY_FINISHED"
            );
            (launch, receipt)
        };
        {
            let mut store = Store::open(&path, &profile).unwrap();
            assert_eq!(
                store.launch_receipt(intent, &request).unwrap(),
                Some(receipt)
            );
            assert_eq!(
                store
                    .record_launch_exit(&launch, &process, Some(7), None)
                    .unwrap_err()
                    .0,
                "STALE_OWNER"
            );
            store
                .begin_launch("command:r128:00000000000000000000000000000013", &request)
                .unwrap();
        }
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn permission_requires_registration_and_unfinished_launch_blocks_reopen() {
        let profile = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/storage-linux.json"),
            true,
        )
        .unwrap();
        let path = std::env::current_dir()
            .unwrap()
            .join(format!("launch-test-{}", event_id("command").unwrap()));
        initialize(
            &path,
            "command:r128:00000000000000000000000000000001",
            &profile,
        )
        .unwrap();
        {
            let mut store = Store::open(&path, &profile).unwrap();
            let launch = store
                .begin_launch(
                    "command:r128:00000000000000000000000000000002",
                    &object!({"argv":["/bin/true"]}),
                )
                .unwrap();
            let intent_body = read_body(&store.connection, &profile, launch.id()).unwrap();
            assert_eq!(
                original_verify_terminal(&store.connection, &profile, &intent_body),
                Err(Error("CORRUPT_STORE"))
            );
            terminal_read_matches_original(&store.connection, &profile, &intent_body);
            assert_eq!(
                store.permit_launch(&launch).err().unwrap().0,
                "INVALID_LAUNCH_TRANSITION"
            );
            assert_eq!(
                store
                    .begin_launch(
                        "command:r128:00000000000000000000000000000003",
                        &object!({})
                    )
                    .err()
                    .unwrap()
                    .0,
                "UNFINISHED_LAUNCH"
            );
            let replay = store
                .begin_launch(
                    "command:r128:00000000000000000000000000000002",
                    &object!({"argv":["/bin/true"]}),
                )
                .unwrap();
            assert_eq!(launch.id(), replay.id());
            let wrong_owner = LaunchIntent {
                id: launch.id.clone(),
                file_size_limit: launch.file_size_limit,
                owner: OwnerStamp {
                    incarnation: launch.owner.incarnation.clone(),
                    generation: launch.owner.generation + 1,
                },
            };
            assert_eq!(
                store.permit_launch(&wrong_owner).err().unwrap().0,
                "STALE_OWNER"
            );
            assert!(
                store
                    .register_launch(&launch, &object!({"pid":"123"}))
                    .is_err()
            );
            assert_eq!(
                store.permit_launch(&launch).err().unwrap().0,
                "INVALID_LAUNCH_TRANSITION"
            );
            assert_eq!(
                store
                    .begin_launch(
                        "command:r128:00000000000000000000000000000002",
                        &object!({"argv":["/bin/false"]})
                    )
                    .err()
                    .unwrap()
                    .0,
                "INTENT_COLLISION"
            );
            store.register_launch(&launch, &object!({"pid":"123","start_ticks":"456","boot_id":"fixture-boot","containment":"fixture-namespace","channel_id":"fixture-channel"})).unwrap();
            let permit = store.permit_launch(&launch).unwrap();
            assert_eq!(permit.launch_id(), launch.id());
            let process = object!({"pid":"123","start_ticks":"456","boot_id":"fixture-boot","containment":"fixture-namespace","channel_id":"fixture-channel"});
            assert!(
                permit
                    .authorizes(launch.id(), &object!({"argv":["/bin/true"]}), &process)
                    .is_ok()
            );
            assert_eq!(
                permit
                    .authorizes(launch.id(), &object!({"argv":["/bin/false"]}), &process)
                    .unwrap_err()
                    .0,
                "PERMIT_BINDING_MISMATCH"
            );
            assert_eq!(
                permit
                    .authorizes(launch.id(), &object!({"argv":["/bin/true"]}), &object!({}))
                    .unwrap_err()
                    .0,
                "PERMIT_BINDING_MISMATCH"
            );
            assert_eq!(
                store.permit_launch(&launch).err().unwrap().0,
                "INVALID_LAUNCH_TRANSITION"
            );
            assert_eq!(
                store
                    .record_launch_exit(&launch, &object!({}), Some(0), None)
                    .unwrap_err()
                    .0,
                "PROCESS_IDENTITY_MISMATCH"
            );
        }
        assert_eq!(
            Store::open(&path, &profile).err().unwrap().0,
            "UNFINISHED_LAUNCH"
        );
        std::fs::remove_dir_all(path).unwrap();
    }
}
