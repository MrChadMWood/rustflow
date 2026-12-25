//! Segment-bound process registration and nonserializable task permission.
use super::*;
use flow_model::worker::{self, Binding, Sender};
use std::time::{Duration, Instant};

#[path = "runtime_workers/raw_read.rs"]
mod raw_read;
use json_read::JsonRead;

fn owner_current(store: &Store<'_>, admission: &Value) -> Result<(), Error> {
    current_deadline(store, admission, None).map(|_| ())
}

fn current_deadline(
    store: &Store<'_>,
    admission: &Value,
    history: Option<&workflows::ValidatedHistory>,
) -> Result<Instant, Error> {
    let mut deadline = owner_deadline(store, admission)?;
    let profile_owner = read_operation::cohort_context(&store.connection)?
        .map(|context| context.profile_owner(&store.connection))
        .transpose()?;
    let profile = profile_owner.as_deref().unwrap_or(store.profile);
    if let Some(segment) = invocation_budgets::task_deadline_with_history(
        store,
        &admission["command"],
        &admission["context"],
        profile,
        history,
    )? {
        deadline = deadline.min(segment.check()?);
    }
    if crate::deadline_clock::now() >= deadline {
        return Err(Error("INVOCATION_DEADLINE"));
    }
    Ok(deadline)
}

fn owner_deadline(store: &Store<'_>, admission: &Value) -> Result<Instant, Error> {
    store._owner.verify(&store.root)?;
    if stamp(&store.connection)? != store.stamp
        || admission["incarnation"] != store.stamp.incarnation
        || admission["owner_generation"].as_str()
            != Some(store.stamp.generation.to_string().as_str())
    {
        return Err(Error("STALE_OWNER"));
    }
    let budget = store.profile.limit("invocation_deadline_ms")?;
    if budget == 0 {
        return Err(Error("UNSUPPORTED_PROFILE"));
    }
    let deadline = store
        .owner_started
        .checked_add(Duration::from_millis(
            u64::try_from(budget).map_err(|_| Error("RESOURCE_LIMIT"))?,
        ))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if crate::deadline_clock::now() >= deadline {
        return Err(Error("INVOCATION_DEADLINE"));
    }
    Ok(deadline)
}
fn admission(
    store: &Store<'_>,
    token: &AdmittedTask,
) -> Result<(read_operation::ReadValue, Option<String>), Error> {
    let operation = read_operation::Operation::begin_at_root(
        &store.connection,
        store.profile,
        &store.root,
        Instant::now(),
    )?;
    let result = (|| {
        let id = token.receipt()["command_id"]
            .as_str()
            .ok_or(Error("INVALID_ADMISSION"))?;
        let workflow: Option<String> = store
            .connection
            .query_row(
                "SELECT workflow_id FROM workflow_tasks WHERE command_id=?1",
                [id],
                |row| row.get(0),
            )
            .optional()
            .map_err(db_error)?;
        let _cohort = workflow
            .as_deref()
            .map(|workflow| {
                expansion_publication::load_workflow_context(
                    &store.connection,
                    store.profile,
                    &store.root,
                    workflow,
                )
                .map(|(_, guard)| guard)
            })
            .transpose()?;
        let profile_owner = read_operation::cohort_context(&store.connection)?
            .map(|context| context.profile_owner(&store.connection))
            .transpose()?;
        let profile = profile_owner.as_deref().unwrap_or(store.profile);
        let (stored, identity) = if read_operation::cohort_context(&store.connection)?.is_some() {
            let (stored, digest) =
                runtime_admissions::load_with_identity(&store.connection, profile, id)?
                    .ok_or(Error("INVALID_ADMISSION"))?;
            (stored, Some(digest))
        } else {
            (
                runtime_admissions::load(&store.connection, profile, id)?
                    .ok_or(Error("INVALID_ADMISSION"))?,
                None,
            )
        };
        if !runtime_admissions::matches_hydrated(&stored, token.receipt()) {
            return Err(Error("ADMISSION_BINDING_MISMATCH"));
        }
        owner_current(store, &stored)?;
        Ok((stored, identity))
    })();
    operation.finish(&store.connection, result)
}
fn payload(admission: &Value, limits: flow_model::Limits) -> Result<Value, Error> {
    payload_read(JsonRead::Value(admission), limits)
}

fn payload_read(admission: JsonRead<'_>, limits: flow_model::Limits) -> Result<Value, Error> {
    let text = |value: Value| {
        Value::Object(serde_json::Map::from_iter([
            ("tag".to_owned(), Value::from("text")),
            ("value".to_owned(), value),
        ]))
    };
    // Only fields the original permission builder cloned are materialized.
    // Raw fragments use SOURCE limits; the original payload validator below
    // still applies CURRENT limits to the complete permission value.
    let launch = raw_read::export_indexed(admission, &["launch_intent_id"])?;
    let plan = raw_read::export_indexed(admission, &["plan", "record_id"])?;
    let definition = raw_read::export_indexed(admission, &["context", "definition_id"])?;
    let environment = raw_read::export_indexed(admission, &["context", "environment_id"])?;
    let inputs = raw_read::export_indexed(admission, &["context", "input_bindings"])?;
    let entries = Value::Object(serde_json::Map::from_iter([
        ("committed_permit_id".to_owned(), text(launch)),
        ("plan_id".to_owned(), text(plan)),
        ("definition_id".to_owned(), text(definition)),
        ("environment_id".to_owned(), text(environment)),
        ("input_bindings".to_owned(), inputs),
    ]));
    let mut payload = Value::Object(serde_json::Map::from_iter([
        ("tag".to_owned(), Value::from("map")),
        ("entries".to_owned(), entries),
    ]));
    if raw_read::matches(
        admission,
        &["context", "runtime_context", "partition_key", "presence"],
        &Value::from("PRESENT"),
    )? {
        payload["entries"]["partition_key"] = raw_read::export_indexed(
            admission,
            &["context", "runtime_context", "partition_key", "value"],
        )?;
    }
    worker::validate_payload("EXECUTE_PERMISSION", Sender::Parent, &payload, limits)?;
    Ok(payload)
}
fn append(
    connection: &Connection,
    profile: &OperationalProfile,
    owner: &OwnerStamp,
    body: &mut Value,
    kind: &str,
) -> Result<i64, Error> {
    let prior: i64 = connection
        .query_row(
            "SELECT last_sequence FROM workspace_header WHERE singleton=1",
            [],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    let next = prior.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
    body["committed_sequence"] = next.to_string().into();
    let mut workspace = state(connection)?;
    workspace["last_sequence"] = next.to_string().into();
    if write_canonical(body, profile)?
        .len()
        .checked_mul(3)
        .and_then(|n| n.checked_add(canonical(&workspace, profile).ok()?.len()))
        .ok_or(Error("RESOURCE_LIMIT"))?
        > profile.limit("transaction_batch_bytes")?
    {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let segment = body["segment_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
    fact(connection, next, owner, segment, kind, body, profile)?;
    connection
        .execute(
            "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1",
            [next],
        )
        .map_err(db_error)?;
    projection(connection, segment, next, body, profile)?;
    projection(connection, "workspace", next, &workspace, profile)?;
    Ok(next)
}
pub(super) fn load(
    connection: &Connection,
    profile: &OperationalProfile,
    admission: &Value,
) -> Result<Value, Error> {
    load_with_launch(connection, profile, admission, None)
}

pub(super) fn load_with_launch(
    connection: &Connection,
    profile: &OperationalProfile,
    admission: &Value,
    launch: Option<&launch::CurrentLaunch>,
) -> Result<Value, Error> {
    load_with_launch_parts(connection, profile, admission, launch).map(|(worker, _)| worker)
}

/// View sibling for same-call passive readers. DATA only; the same sole native
/// worker kernel below authenticates registration, launch and permission.
pub(super) fn load_with_launch_view(
    connection: &Connection,
    profile: &OperationalProfile,
    admission: JsonRead<'_>,
    launch: Option<&launch::CurrentLaunch>,
) -> Result<Value, Error> {
    load_with_launch_read_parts(connection, profile, admission, launch).map(|(worker, _)| worker)
}

/// Return the exact launch body checked at the original worker-validation
/// boundary. No body is loaded early, copied or exposed as launch permission.
fn load_with_launch_parts<'a>(
    connection: &Connection,
    profile: &OperationalProfile,
    admission: &Value,
    launch: Option<&'a launch::CurrentLaunch>,
) -> Result<(Value, Option<&'a Value>), Error> {
    load_with_launch_read_parts(connection, profile, JsonRead::Value(admission), launch)
}

fn load_with_launch_read_parts<'a>(
    connection: &Connection,
    profile: &OperationalProfile,
    admission: JsonRead<'_>,
    launch: Option<&'a launch::CurrentLaunch>,
) -> Result<(Value, Option<&'a Value>), Error> {
    let segment = raw_read::required_text(admission, &["binding", "segment_id"])?;
    let sizes: Option<(i64, i64)> = connection
        .query_row(
            "SELECT length(body),last_sequence FROM runtime_workers WHERE segment_id=?1",
            [segment.as_ref()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(db_error)?;
    let Some((length, sequence)) = sizes else {
        return Err(Error("TASK_PROCESS_NOT_REGISTERED"));
    };
    let cap = profile.limits.bytes;
    if length < 0 || length as u64 > cap as u64 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let bytes: Vec<u8> = connection
        .query_row(
            "SELECT body FROM runtime_workers WHERE segment_id=?1",
            [segment.as_ref()],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    let digest = identity::blob_digest(&bytes);
    let valid: bool=connection.query_row("SELECT w.admission_id=?2 AND w.launch_id=?3 AND w.body_digest=?4 AND f.canonical_body=w.body AND f.body_digest=?4 AND ((w.state='REGISTERED' AND f.kind='TASK_PROCESS_REGISTERED') OR (w.state='PERMITTED' AND f.kind='TASK_EXECUTION_PERMITTED')) AND f.entity_id=w.segment_id AND f.incarnation=?5 AND CAST(f.owner_generation AS TEXT)=?6 FROM runtime_workers w JOIN facts f ON f.sequence=w.last_sequence WHERE w.segment_id=?1",
        params![segment.as_ref(),raw_read::optional_text(admission, &["command_id"])?,raw_read::optional_text(admission, &["launch_intent_id"])?,digest,raw_read::optional_text(admission, &["incarnation"])?,raw_read::optional_text(admission, &["owner_generation"])?],|r|r.get(0)).map_err(db_error)?;
    if !valid {
        return Err(Error("CORRUPT_STORE"));
    }
    let body = json::parse(&bytes, profile.limits).map_err(|_| Error("CORRUPT_STORE"))?;
    let state_matches: bool = connection
        .query_row(
            "SELECT state=?2 FROM runtime_workers WHERE segment_id=?1",
            params![segment.as_ref(), body["state"].as_str()],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    if !state_matches
        || !raw_read::matches(admission, &["incarnation"], &body["incarnation"])?
        || !raw_read::matches(admission, &["owner_generation"], &body["owner_generation"])?
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let mut fields = vec![
        "admission_id",
        "segment_id",
        "launch_id",
        "process",
        "binding",
        "state",
        "incarnation",
        "owner_generation",
        "committed_sequence",
    ];
    if body["state"] == "PERMITTED" {
        fields.extend([
            "permission_payload",
            "registration_sequence",
            "registration_body_digest",
        ]);
    }
    exact_fields(body.as_object().ok_or(Error("CORRUPT_STORE"))?, &fields)
        .map_err(|_| Error("CORRUPT_STORE"))?;
    if canonical(&body, profile)? != bytes
        || !raw_read::matches(admission, &["binding"], &body["binding"])?
        || body["segment_id"] != segment.as_ref()
        || !raw_read::matches(admission, &["launch_intent_id"], &body["launch_id"])?
        || !raw_read::matches(admission, &["command_id"], &body["admission_id"])?
        || !raw_read::matches(
            admission,
            &["binding", "channel_id"],
            &body["process"]["channel_id"],
        )?
        || body["committed_sequence"].as_str() != Some(sequence.to_string().as_str())
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let loaded;
    let checked_launch = if let Some(launch) = launch {
        Some(launch.body(
            connection,
            profile,
            raw_read::required_text(admission, &["launch_intent_id"])?.as_ref(),
        )?)
    } else {
        None
    };
    let process = if let Some(body) = checked_launch {
        body
    } else {
        loaded = launch::read_body(
            connection,
            profile,
            raw_read::required_text(admission, &["launch_intent_id"])?.as_ref(),
        )?;
        &loaded
    };
    if process["process"] != body["process"] {
        return Err(Error("PROCESS_IDENTITY_MISMATCH"));
    }
    if body["state"] == "PERMITTED" {
        if body["permission_payload"] != payload_read(admission, profile.limits)? {
            return Err(Error("CORRUPT_STORE"));
        }
        let seq = i64::try_from(
            worker::unsigned(
                body["registration_sequence"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
            )
            .map_err(|_| Error("CORRUPT_STORE"))?,
        )
        .map_err(|_| Error("CORRUPT_STORE"))?;
        let matches: bool=connection.query_row("SELECT kind='TASK_PROCESS_REGISTERED' AND entity_id=?2 AND body_digest=?3 FROM facts WHERE sequence=?1",
            params![seq,segment.as_ref(),body["registration_body_digest"].as_str()],|r|r.get(0)).map_err(db_error)?;
        if !matches || seq >= sequence {
            return Err(Error("CORRUPT_STORE"));
        }
        let length: i64 = connection
            .query_row(
                "SELECT length(canonical_body) FROM facts WHERE sequence=?1",
                [seq],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        if length < 0 || length as u64 > cap as u64 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let registration: Vec<u8> = connection
            .query_row(
                "SELECT canonical_body FROM facts WHERE sequence=?1",
                [seq],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        if body["registration_body_digest"] != identity::blob_digest(&registration) {
            return Err(Error("CORRUPT_STORE"));
        }
        let original =
            json::parse(&registration, profile.limits).map_err(|_| Error("CORRUPT_STORE"))?;
        if canonical(&original, profile)? != registration
            || original["process"] != body["process"]
            || original["binding"] != body["binding"]
            || original["segment_id"] != body["segment_id"]
            || original["state"] != "REGISTERED"
        {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    Ok((body, checked_launch))
}

/// Runs inside the same transaction as native gate permission. Missing segment
/// registration rolls native permission back, including generic callers.
pub(super) fn on_permission(
    connection: &Connection,
    profile: &OperationalProfile,
    owner: &OwnerStamp,
    launch: &Value,
) -> Result<(), Error> {
    let Some(id) = launch.get("admission_command_id").and_then(Value::as_str) else {
        return Ok(());
    };
    // The index chooses a dependency scope, not admission authority. The full
    // admission reader below still authenticates command/initial membership.
    // Keep that scope through stage and worker checks in this same transaction.
    let workflow: Option<String> = connection
        .query_row(
            "SELECT workflow_id FROM workflow_tasks WHERE command_id=?1",
            [id],
            |row| row.get(0),
        )
        .optional()
        .map_err(db_error)?;
    let _cohort = workflow
        .as_deref()
        .map(|workflow| {
            let initial =
                workflows::initial(connection, profile, workflow)?.ok_or(Error("CORRUPT_STORE"))?;
            expansion_publication::enter_initial_dependency(connection, profile, &initial)
        })
        .transpose()?;
    // This operation began after the provisional launch transition. Use only
    // its already checked whole immutable profile, never an earlier reload's
    // origin. Native admission/stage/worker authentication still runs below.
    let profile_owner = if _cohort.as_ref().is_some_and(|guard| guard.is_some()) {
        Some(
            read_operation::cohort_context(connection)?
                .ok_or(Error("CORRUPT_STORE"))?
                .profile_owner(connection)?,
        )
    } else {
        None
    };
    let profile = profile_owner.as_deref().unwrap_or(profile);
    let admission =
        runtime_admissions::load(connection, profile, id)?.ok_or(Error("INVALID_ADMISSION"))?;
    if launch["launch_id"] != admission["launch_intent_id"]
        || launch["process"]["channel_id"] != admission["binding"]["channel_id"]
    {
        return Err(Error("CHANNEL_BINDING_MISMATCH"));
    }
    effects::check_permission(connection, profile, &admission)?;
    for name in flow_model::task_output::file_names(&admission["context"]["declared_outputs"])? {
        // Permission needs the durable registration; actual root/entry identity
        // is rechecked by prepare_inputs before the typed execution grant.
        stage_registration::load_slot_from_admission(
            connection,
            profile,
            launch,
            name,
            i64::MAX,
            &admission,
        )?
        .ok_or(Error("ARTIFACT_STAGE_UNREGISTERED"))?;
    }
    let mut body = load(connection, profile, &admission)?;
    if body["state"] != "REGISTERED" {
        return Err(Error("INVALID_LAUNCH_TRANSITION"));
    }
    blueprints::on_permission(connection, profile, owner, &admission)?;
    body["registration_sequence"] = body["committed_sequence"].clone();
    body["registration_body_digest"] = identity::blob_digest(&canonical(
        &body_without_registration_fields(&body),
        profile,
    )?)
    .into();
    body["state"] = "PERMITTED".into();
    body["permission_payload"] = payload(&admission, profile.limits)?;
    let batch = write_canonical(launch, profile)?
        .len()
        .checked_add(write_canonical(&body, profile)?.len())
        .and_then(|n| n.checked_mul(3))
        .and_then(|n| {
            n.checked_add(
                canonical(&state(connection).ok()?, profile)
                    .ok()?
                    .len()
                    .checked_mul(2)?,
            )
        })
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if batch > profile.limit("transaction_batch_bytes")? {
        return Err(Error("RESOURCE_LIMIT"));
    }
    // The permission append changes SQL/cut. No task/prefix origin is consumed
    // across it; the remaining profile reference is immutable encoding policy,
    // not continuing execution authority. finish still checks the original latch.
    drop(_cohort);
    let next = append(
        connection,
        profile,
        owner,
        &mut body,
        "TASK_EXECUTION_PERMITTED",
    )?;
    let bytes = canonical(&body, profile)?;
    connection.execute("UPDATE runtime_workers SET state='PERMITTED',body=?2,body_digest=?3,last_sequence=?4 WHERE segment_id=?1",
        params![body["segment_id"].as_str(),bytes,identity::blob_digest(&bytes),next]).map_err(db_error)?;
    Ok(())
}
fn body_without_registration_fields(body: &Value) -> Value {
    let mut value = body.clone();
    if let Some(map) = value.as_object_mut() {
        map.remove("registration_sequence");
        map.remove("registration_body_digest");
    }
    value
}

impl Store<'_> {
    pub fn admitted_task_launch(
        &mut self,
        token: &AdmittedTask,
        request: &Value,
    ) -> Result<LaunchIntent, Error> {
        let (admitted, _) = admission(self, token)?;
        if admitted["launch_request_digest"]
            != identity::blob_digest(&canonical(request, self.profile)?)
            || request["bootstrap"]["binding"] != admitted["binding"]
        {
            return Err(Error("ADMISSION_SPAWN_MISMATCH"));
        }
        self.begin_launch(
            admitted["launch_intent_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
            request,
        )
    }
    pub fn register_admitted_process(
        &mut self,
        token: &AdmittedTask,
        launch: &LaunchIntent,
        process: &Value,
    ) -> Result<(), Error> {
        let (admitted, _) = admission(self, token)?;
        if admitted["launch_intent_id"] != launch.id()
            || admitted["binding"]["channel_id"] != process["channel_id"]
        {
            return Err(Error("CHANNEL_BINDING_MISMATCH"));
        }
        self.register_launch(launch, process)?;
        admit_write(&self.root, &self.connection, self.profile)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if stamp(&tx)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let mut body = object!({"admission_id":admitted["command_id"],"segment_id":admitted["binding"]["segment_id"],
            "launch_id":launch.id(),"process":process,"binding":admitted["binding"],"state":"REGISTERED", "incarnation":self.stamp.incarnation,
            "owner_generation":self.stamp.generation.to_string(),"committed_sequence":"0"});
        let next = append(
            &tx,
            self.profile,
            &self.stamp,
            &mut body,
            "TASK_PROCESS_REGISTERED",
        )?;
        let bytes = canonical(&body, self.profile)?;
        tx.execute(
            "INSERT INTO runtime_workers VALUES(?1,?2,?3,'REGISTERED',?4,?5,?6)",
            params![
                body["segment_id"].as_str(),
                admitted["command_id"].as_str(),
                launch.id(),
                bytes,
                identity::blob_digest(&bytes),
                next
            ],
        )
        .map_err(db_error)?;
        tx.commit().map_err(db_error)
    }
    pub fn task_execution_permit(
        &self,
        token: &AdmittedTask,
    ) -> Result<TaskExecutionPermit<'_, '_>, Error> {
        let (admitted, admission_identity) = admission(self, token)?;
        let worker = load(&self.connection, self.profile, &admitted)?;
        let launch = launch::read_body(
            &self.connection,
            self.profile,
            admitted["launch_intent_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
        )?;
        if worker["state"] != "PERMITTED" || launch["state"] != "PERMITTED" {
            return Err(Error("TASK_PERMISSION_NOT_COMMITTED"));
        }
        Ok(TaskExecutionPermit {
            store: self,
            admitted,
            admission_identity,
            process: worker["process"].clone(),
            permission: worker["permission_payload"].clone(),
        })
    }
}
pub struct TaskExecutionPermit<'a, 'p> {
    store: &'a Store<'p>,
    admitted: read_operation::ReadValue,
    // Full immutable native body encoding only; never authority for a new read.
    admission_identity: Option<String>,
    process: Value,
    permission: Value,
}
/// Inputs already read by the preparation caller; this bundle grants no permit.
struct PreparationInputs<'a> {
    construction: &'a read_operation::ReadValue,
    task: &'a Value,
    history: Option<&'a workflows::ValidatedHistory>,
    current: Option<&'a runtime_admissions::CurrentAdmission<runtime_admissions::RawAdmissionData>>,
    current_launch: Option<&'a launch::CurrentLaunch>,
}

impl TaskExecutionPermit<'_, '_> {
    pub fn invocation_deadline(&self) -> Result<Option<InvocationDeadline>, Error> {
        owner_current(self.store, &self.admitted)?;
        invocation_budgets::task_deadline(
            self.store,
            &self.admitted["command"],
            &self.admitted["context"],
        )
    }
    pub fn deadline(&self) -> Result<Instant, Error> {
        current_deadline(self.store, &self.admitted, None)
    }
    pub fn prepare_inputs(&self) -> Result<Value, Error> {
        self.with_prepared_inputs(false, |_, prepared, _, _, _, _| Ok(prepared))
    }

    fn with_prepared_inputs<T>(
        &self,
        final_authorization: bool,
        consume: impl FnOnce(
            &OperationalProfile,
            Value,
            Option<workflows::ValidatedHistory>,
            Option<&runtime_admissions::CurrentAdmission<runtime_admissions::RawAdmissionData>>,
            Option<&launch::CurrentLaunch>,
            Option<InvocationDeadline>,
        ) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let operation = read_operation::Operation::begin_at_root(
            &self.store.connection,
            self.store.profile,
            &self.store.root,
            std::time::Instant::now(),
        )?;
        let result = (|| {
            let initial = if expansion_families::capability(
                &self.store.connection,
                self.store.profile,
                crate::storage_format::DECLARED_EXPANSION_GENERATIONS,
            )? {
                self.admitted["command"]["arguments"]["workflow_id"]
                    .as_str()
                    .map(|workflow| {
                        workflows::initial(&self.store.connection, self.store.profile, workflow)?
                            .ok_or(Error("WORKFLOW_NOT_FOUND"))
                    })
                    .transpose()?
            } else {
                None
            };
            let native = initial.as_ref().is_some_and(|initial| initial["construction"]["definition"]["payload"]["keyed_expansions"]["format_version"] == 2);
            let profile_owner = if native {
                // The initial just authenticated the complete offered profile.
                // Consume its existing immutable owner, not a second capture /
                // whole-profile comparison. The origin still checks freshness.
                match initial
                    .as_ref()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .generation_profile_owner(&self.store.connection)?
                {
                    Some(owner) => Some(owner),
                    None => Some(
                        read_operation::generation_source(
                            &self.store.connection,
                            self.store.profile,
                        )?
                        .0,
                    ),
                }
            } else {
                None
            };
            let profile = profile_owner.as_deref().unwrap_or(self.store.profile);
            let construction = if native {
                initial
                    .as_ref()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .construction_proof()?
            } else {
                constructions::read(
                    &self.store.connection,
                    self.store.profile,
                    self.admitted["command"]["arguments"]["construction_id"]
                        .as_str()
                        .ok_or(Error("CORRUPT_STORE"))?,
                )?
                .ok_or(Error("CONSTRUCTION_NOT_FOUND"))?
            };
            expansion_children::with_fresh_task_for_command(
                &self.store.connection,
                profile,
                &self.store.root,
                &self.admitted["command"],
                &construction["definition"],
                initial.as_ref().filter(|_| native),
                |task, profile| {
                    let current_launch = if native && final_authorization {
                        Some(launch::CurrentLaunch::read(
                            &self.store.connection,
                            profile,
                            self.admitted["launch_intent_id"]
                                .as_str()
                                .ok_or(Error("CORRUPT_STORE"))?,
                        )?)
                    } else {
                        None
                    };
                    let current = current_launch
                        .as_ref()
                        .map(|launch| {
                            runtime_admissions::CurrentAdmission::read_raw(
                                &self.store.connection,
                                profile,
                                self.admitted["command_id"]
                                    .as_str()
                                    .ok_or(Error("CORRUPT_STORE"))?,
                                launch,
                            )
                        })
                        .transpose()?;
                    if let Some(current) = &current {
                        let identity = self
                            .admission_identity
                            .as_ref()
                            .ok_or(Error("ADMISSION_BINDING_MISMATCH"))?;
                        current.require_identity(&self.store.connection, profile, identity)?;
                        if !std::ptr::eq(&*current.construction, &*construction) {
                            read_operation::step(
                                &self.store.connection,
                                current.construction.encoded_bytes()?,
                            )?;
                            if *current.construction != *construction {
                                return Err(Error("CONSTRUCTION_BINDING_MISMATCH"));
                            }
                        }
                    }
                    let history = if native {
                        Some(workflows::ValidatedHistory::load(
                            &self.store.connection,
                            profile,
                            initial.as_ref().ok_or(Error("CORRUPT_STORE"))?,
                        )?)
                    } else {
                        None
                    };
                    let (prepared, monitor) = self.prepare_inputs_inner(
                        profile,
                        PreparationInputs {
                            construction: &construction,
                            task: task.as_ref(),
                            history: history.as_ref(),
                            current: current.as_ref(),
                            current_launch: current_launch.as_ref(),
                        },
                        !final_authorization,
                    )?;
                    let result = consume(
                        profile,
                        prepared,
                        history,
                        current.as_ref(),
                        current_launch.as_ref(),
                        monitor,
                    );
                    if let Some(current) = &current {
                        current.check(&self.store.connection, profile)?;
                    }
                    result
                },
            )
        })();
        operation.finish(&self.store.connection, result)
    }

    fn prepare_inputs_inner(
        &self,
        profile: &OperationalProfile,
        inputs: PreparationInputs<'_>,
        export_inputs: bool,
    ) -> Result<(Value, Option<InvocationDeadline>), Error> {
        let PreparationInputs {
            construction,
            task,
            history,
            current,
            current_launch,
        } = inputs;
        if current.is_some() {
            // Current scope/readiness below checks the actual segment clock;
            // final authorization reobserves it before returning permission.
            // Do not construct a third identical monitor before that scope read.
            owner_deadline(self.store, &self.admitted)?;
        } else {
            current_deadline(self.store, &self.admitted, history)?;
        }
        let cleanup_scope =
            cleanup::review_task(&self.store.connection, profile, &self.admitted["command"])?;
        if cleanup_scope.as_ref() != self.admitted["context"].get("cleanup_scope") {
            return Err(Error("PERMIT_BINDING_MISMATCH"));
        }
        let context = &self.admitted["context"];
        if context["construction_id"] != self.admitted["command"]["arguments"]["construction_id"] {
            return Err(Error("PERMIT_BINDING_MISMATCH"));
        }
        let reporting = flow_model::result_reporting::ResultReporting::parse(
            construction["command"]["arguments"].get("result_reporting"),
        )?;
        if context["result_reporting"] != reporting.name() {
            return Err(Error("PERMIT_BINDING_MISMATCH"));
        }
        let driver;
        let monitor;
        let cut = self
            .store
            .connection
            .query_row(
                "SELECT last_sequence FROM workspace_header WHERE singleton=1",
                [],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        // Derive the required joins from the immutable definition/command, not
        // from a possibly missing provenance index that could hide a dependency.
        {
            let loaded;
            let definition = if let Some(current) = current {
                current.check(&self.store.connection, profile)?;
                &current.construction["definition"]
            } else {
                loaded = context_records::definition_for_construction(
                    &self.store.connection,
                    profile,
                    &self.store.stamp,
                    cut,
                    context["definition_id"]
                        .as_str()
                        .ok_or(Error("CORRUPT_STORE"))?,
                    construction,
                )?;
                flow_model::definition::validate_graph(&loaded, profile)
                    .map_err(|_| Error("CORRUPT_STORE"))?;
                &*loaded
            };
            // Complete fresh child authentication precedes its immutable
            // consumers within this same operation. Otherwise credential/scope
            // derivation first reconstructs a cold selected template, only for
            // the mandatory full seal walk above to reconstruct it again.
            // No input or execution capability escapes before all checks below.
            driver = if let Some(current) = current {
                raw_read::export_driver(&self.store.connection, profile, current.admission.view())?
            } else {
                credential_reports::derive_with_construction(
                    &self.store.connection,
                    profile,
                    runtime_admissions::CommandView::Raw(&self.admitted["command"]),
                    context,
                    construction,
                )?
            };
            let (scope, checked_monitor) = workflows::scope_for_task_with_deadline(
                &self.store.connection,
                profile,
                &self.store.stamp,
                &self.admitted["command"],
                cleanup_scope.as_ref(),
                history,
            )?;
            if scope != context["workflow_scope"] {
                return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
            }
            monitor = if current.is_some() {
                checked_monitor
            } else {
                None
            };
            let materialized = data_inputs::verify_materialized_with_history(
                &self.store.connection,
                profile,
                data_inputs::InputSubject {
                    command: &self.admitted["command"],
                    definition,
                    task,
                    cut,
                },
                Some(&self.admitted["binding"]),
                &context["input_provenance"],
                history,
            )?;
            if materialized.bindings != context["input_bindings"]
                || task["configuration"] != context["configuration"]
                || task["outputs"] != context["declared_outputs"]
                || task["resources"] != context["resources"]
            {
                return Err(Error("PERMIT_BINDING_MISMATCH"));
            }
            if Some(&context["runtime_context"]) != materialized.runtime_context.as_ref()
                || context["pending_context_bindings"] != object!({})
            {
                return Err(Error("PERMIT_BINDING_MISMATCH"));
            }
            if context["secret_bindings"]
                != flow_model::binding::secret_references(task, profile.limits)?
            {
                return Err(Error("PERMIT_BINDING_MISMATCH"));
            }
            if self
                .store
                .prepare_file_inputs(&context["input_provenance"])?
                != context["file_input_bindings"]
            {
                return Err(Error("PERMIT_BINDING_MISMATCH"));
            }
        }
        let record = context_records::read(
            &self.store.connection,
            profile,
            &self.store.stamp,
            cut,
            context["source_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
            context_records::Kind::SourceSnapshot,
        )?;
        let capture = source_capture::read_bytes(
            &self.store.root,
            record.into_owned(&self.store.connection)?,
            profile,
            source_capture_budget(profile)?,
        )?;
        if capture.record()["payload"]["original_digest"] != context["source_digest"] {
            return Err(Error("CORRUPT_SOURCE_BYTES"));
        }
        let source_len = std::str::from_utf8(capture.bytes())
            .map_err(|_| Error("CORRUPT_SOURCE_BYTES"))?
            .len();
        constructions::verify_prepared_capture(
            &self.store.connection,
            profile,
            &capture,
            &context["implementation_descriptor"],
        )?;
        flow_model::prepared_identity::verify_callable(
            &context["implementation_descriptor"],
            &context["callable"],
        )?;
        let mut file_outputs = None;
        let file_names = flow_model::task_output::file_names(&context["declared_outputs"])?;
        if !file_names.is_empty() {
            let launch_id = self.admitted["launch_intent_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            // Final native authorization already read this launch in the same
            // operation. Check its origin/ID here, at the original lookup point;
            // it is not permission and does not replace stage/physical proofs.
            // Connect/start and non-native preparation keep their ordinary read.
            #[cfg(test)]
            let current_launch =
                if author_permission_controls::authority_bounds_controls::file_lookup_probe(
                    &self.store.connection,
                    current_launch.is_some(),
                ) {
                    None
                } else {
                    current_launch
                };
            let loaded;
            let launch = if let Some(current) = current_launch {
                current.body(&self.store.connection, profile, launch_id)?
            } else {
                loaded = launch::read_body(&self.store.connection, profile, launch_id)?;
                &loaded
            };
            let paths = self.store.task_stage_paths(context)?;
            let mut files = serde_json::Map::new();
            for name in file_names {
                #[cfg(test)]
                let current = if author_permission_controls::authority_bounds_controls::old_stage_admission_probe() {
                    None
                } else {
                    current
                };
                let registration = if let Some(current) = current {
                    stage_registration::require_current_slot_from_current_admission(
                        &self.store.connection,
                        &self.store.root,
                        profile,
                        launch,
                        name,
                        current,
                    )
                } else {
                    stage_registration::require_current_slot(
                        &self.store.connection,
                        &self.store.root,
                        profile,
                        launch,
                        Some(name),
                    )
                };
                #[cfg(test)]
                author_permission_controls::authority_bounds_controls::file_stage_probe(
                    &self.store.connection,
                    &registration,
                );
                let registration = registration?;
                if export_inputs {
                    files.insert(name.to_owned(),object!({"path":paths[name],"device":registration["device"],"inode":registration["inode"],"byte_limit":registration["byte_limit"]}));
                }
            }
            file_outputs = Some(Value::Object(files));
        }
        // Authorization above was rederived from immutable construction/operator
        // records, not accepted from arbitrary worker context. V2 binds both
        // selected executable digests in its implementation fingerprint. Keeping
        // duplicate provider entries in every Python environment is unnecessary.
        let selected = &driver["descriptor"]["implementation"];
        // Executor and SDK bindings inspect the same immutable native Environment
        // in this immediate preparation interval. Authenticate that whole owner
        // once; neither binding is permission or a physical image proof.
        let environment =
            if selected["schema_version"] != 2 || !context["sdk_bundle_digest"].is_null() {
                Some(context_records::read(
                    &self.store.connection,
                    profile,
                    &self.store.stamp,
                    cut,
                    context["environment_id"]
                        .as_str()
                        .ok_or(Error("CORRUPT_STORE"))?,
                    context_records::Kind::Environment,
                )?)
            } else {
                None
            };
        let executor_digest;
        let mut driver_artifact_digest = None;
        if selected["schema_version"] == 2 {
            executor_digest = &selected["executor_digest"];
            driver_artifact_digest = Some(&selected["artifact_digest"]);
        } else {
            // V1's frozen identity excludes executor bytes, so its original
            // environment-based proof remains mandatory. Never silently rebind it.
            let executor_environment = environment.as_ref().ok_or(Error("CORRUPT_STORE"))?;
            let executor_path = if context["driver_authorization"].is_null() {
                "builtin:rustflow_worker/task.py"
            } else {
                "builtin:rustflow_worker/provider_task.py"
            };
            let mut executors = executor_environment["payload"]["dependency_files"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?
                .iter()
                .filter(|entry| entry["path"] == executor_path);
            let executor = executors.next().ok_or(Error("EXECUTOR_BINDING_MISMATCH"))?;
            if executors.next().is_some() {
                return Err(Error("EXECUTOR_BINDING_MISMATCH"));
            }
            executor_digest = &executor["digest"];
            if !driver.is_null() {
                let implementation =
                    &context["driver_authorization"]["descriptor"]["implementation"];
                let mut drivers = executor_environment["payload"]["dependency_files"]
                    .as_array()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .iter()
                    .filter(|entry| entry["path"] == implementation["artifact_path"]);
                let artifact = drivers.next().ok_or(Error("DRIVER_BUILD_MISMATCH"))?;
                if drivers.next().is_some()
                    || artifact["digest"] != implementation["artifact_digest"]
                    || artifact["size_bytes"] != implementation["artifact_size_bytes"]
                    || artifact["role"] != "TRUSTED_DRIVER_EXECUTOR"
                {
                    return Err(Error("DRIVER_BUILD_MISMATCH"));
                }
                driver_artifact_digest = Some(&artifact["digest"]);
            }
        }
        let mut sdk_bundle_digest = None;
        if !context["sdk_bundle_digest"].is_null() {
            let environment = environment.as_ref().ok_or(Error("CORRUPT_STORE"))?;
            let entries = environment["payload"]["dependency_files"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?;
            let mut selected = entries
                .iter()
                .filter(|entry| entry["path"] == "builtin:flow_sdk/bundle-v1");
            let digest = &selected.next().ok_or(Error("SDK_BINDING_MISMATCH"))?["digest"];
            if selected.next().is_some() || digest != &context["sdk_bundle_digest"] {
                return Err(Error("SDK_BINDING_MISMATCH"));
            }
            sdk_bundle_digest = Some(digest);
        }
        if !export_inputs {
            // Final authorization consumes validation, not another input reply.
            // All physical/source/driver/SDK checks above still ran. Preserve
            // the source-page work, but neither build nor encode a discarded
            // response tree.
            read_operation::step(&self.store.connection, source_len.div_ceil(4096))?;
            return Ok((Value::Null, monitor));
        }
        let (source_record, source_bytes) = capture.into_parts();
        let mut result = object!({"implementation_identity":context["implementation_identity"],"implementation_descriptor":context["implementation_descriptor"],
            "callable":context["callable"],"input_bindings":context["input_bindings"],"configuration":context["configuration"],"permission":self.permission});
        // Direct Value assignment moves the authenticated record; json! would serialize it.
        result["source_record"] = source_record;
        if reporting == flow_model::result_reporting::ResultReporting::TrustedPythonV1 {
            result["result_reporting"] = reporting.name().into();
        }
        if context["secret_bindings"]
            .as_object()
            .is_some_and(|m| !m.is_empty())
        {
            result["secret_bindings"] = context["secret_bindings"].clone();
        }
        if context["file_input_bindings"]
            .as_object()
            .is_some_and(|m| !m.is_empty())
        {
            result["file_inputs"] = context["file_input_bindings"].clone();
        }
        if let Some(files) = file_outputs {
            result["file_outputs"] = files;
        }
        result["executor_digest"] = executor_digest.clone();
        if let Some(digest) = driver_artifact_digest {
            result["driver_artifact_digest"] = digest.clone();
        }
        if let Some(digest) = sdk_bundle_digest {
            result["sdk_bundle_digest"] = digest.clone();
            result["declared_outputs"] = context["declared_outputs"].clone();
            result["runtime_context"] = context["runtime_context"].clone();
        }
        if !driver.is_null() {
            result["driver_authorization"] = driver;
        }
        // Captured source has its own finite byte budget and retained digest.
        // Large prepared closures travel by sealed handle, not control JSON.
        let metadata_len = identity::canonical_size(&result, self.store.profile.limits)?;
        read_operation::step(
            &self.store.connection,
            metadata_len + source_len.div_ceil(4096),
        )?;
        // UTF-8 was already checked above, before the other proofs. The safe
        // conversion reuses the authenticated Vec's allocation.
        result["source_utf8"] = Value::String(
            String::from_utf8(source_bytes).map_err(|_| Error("CORRUPT_SOURCE_BYTES"))?,
        );
        Ok((result, monitor))
    }
    pub fn authorize(mut self, binding: &Binding, process: &Value) -> Result<Value, Error> {
        // Final preparation validates rather than exports another input reply,
        // so it does not use this field. Consume the private permission owner;
        // no public candidate or durable state is mutated before validation.
        let permission = self.permission.take();
        let store = self.store;
        self.with_prepared_inputs(true, |profile, prepared, history, current, selected_launch, checked_monitor| {
            drop(prepared);
            let mut deadline = owner_deadline(self.store, &self.admitted)?;
            let monitor = if let Some(monitor) = checked_monitor {
                // Scope validation compared the exact execution-segment
                // reference. Recheck its SQL/profile interval before dropping
                // history, then keep reobserving the original live clock.
                history.as_ref().ok_or(Error("CORRUPT_STORE"))?.check_current(
                    &store.connection, profile,
                    self.admitted["command"]["arguments"]["workflow_id"].as_str().ok_or(Error("CORRUPT_STORE"))?,
                )?;
                drop(history);
                Some(monitor)
            } else {
                invocation_budgets::task_deadline_consuming_history(
                    self.store, &self.admitted["command"], &self.admitted["context"], profile, history,
                )?
            };
            if let Some(segment) = &monitor { deadline = deadline.min(segment.check()?); }
            if crate::deadline_clock::now() >= deadline { return Err(Error("INVOCATION_DEADLINE")); }
            if self.admitted["binding"]
                != object!({"channel_id":binding.channel_id,"incarnation":binding.incarnation,"owner_generation":binding.owner_generation.to_string(),
            "run_id":binding.run_id,"attempt_id":binding.attempt_id,"segment_id":binding.segment_id,"task_path":binding.task_path})
                || self.process != *process
            {
                return Err(Error("PERMIT_BINDING_MISMATCH"));
            }
            let launch_id = self.admitted["launch_intent_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
            let current_launch = if selected_launch.is_none() && read_operation::cohort_context(&self.store.connection)?.is_some() {
                Some(launch::CurrentLaunch::read(&self.store.connection, profile, launch_id)?)
            } else { None };
            let command_id = self.admitted["command_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
            let selected_launch = selected_launch.or(current_launch.as_ref());
            let loaded;
            let live = if let Some(current) = current {
                current.check(&self.store.connection, profile)?;
                current.admission.view()
            } else {
                loaded = if let Some(launch) = selected_launch {
                runtime_admissions::load_with_launch(&self.store.connection, profile, command_id, launch)?
            } else { runtime_admissions::load(&self.store.connection, profile, command_id)? }
                .ok_or(Error("CORRUPT_STORE"))?;
                JsonRead::Value(&loaded)
            };
            let (worker, checked_launch) = load_with_launch_read_parts(&self.store.connection, profile, live, selected_launch)?;
            if worker["state"] != "PERMITTED" || worker["permission_payload"] != permission {
                return Err(Error("TASK_PERMISSION_NOT_COMMITTED"));
            }
            let loaded;
            let launch = if let Some(body) = checked_launch.filter(|_| current.is_some()) {
                // CurrentAdmission's full immutable digest already bound this
                // exact launch ID. Recheck freshness at the original point,
                // without comparing that same ID for a second time.
                selected_launch.ok_or(Error("CORRUPT_STORE"))?.check(&self.store.connection, profile)?;
                body
            } else if let Some(launch) = selected_launch { launch.body(&self.store.connection, profile, launch_id)? }
                else { loaded = launch::read_body(&self.store.connection, profile, launch_id)?; &loaded };
            if launch["state"] != "PERMITTED" {
                return Err(Error("TASK_PERMISSION_NOT_COMMITTED"));
            }
            let mut deadline = owner_deadline(self.store, &self.admitted)?;
            if let Some(segment) = &monitor { deadline = deadline.min(segment.check()?); }
            if crate::deadline_clock::now() >= deadline { return Err(Error("INVOCATION_DEADLINE")); }
            // load_with_launch_read_parts authenticated the canonical containing
            // worker record under these limits and exact payload equality above.
            // Moving that equal private value needs neither a second encoding
            // nor an owned JSON copy. Outer origin/failure checks still finish
            // before the caller can receive permission.
            Ok(permission)
        })
    }
    pub fn authorize_driver(
        self,
        binding: &Binding,
        process: &Value,
    ) -> Result<(Value, DriverExecutionLease), Error> {
        if self.admitted["context"]["driver_authorization"].is_null() {
            return Err(Error("CREDENTIAL_DRIVER_BINDING_MISMATCH"));
        }
        let lease = DriverExecutionLease {
            admission: self.admitted.clone(),
            binding: binding.clone(),
            limits: self.store.profile.limits,
            inline_limit: self.store.profile.limit("inline_value_bytes")?,
        };
        Ok((self.authorize(binding, process)?, lease))
    }
}
