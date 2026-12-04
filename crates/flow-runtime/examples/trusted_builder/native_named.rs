//! Exercise pending SDK named retention without invoking either task.

use flow_model::{
    Error,
    native_task::{Rejection, TaskCommands},
    profile::OperationalProfile,
};
use flow_runtime::task_worker::sdk_named::{PreparedSdkNamedProducer, ResolveProbe};
use flow_store::ConstructedNamedPlan;
use flow_store::native_task::{CommandError, SdkNamedOrigin, SqliteTaskStore, local_preview};
use rusqlite::Connection;
use serde_json::{Value, json};
use std::path::Path;

#[path = "native_named/producer_attempt.rs"]
pub(crate) mod producer_attempt;

const DATABASE: Error = Error("NAMED_NATIVE_DATABASE");

pub(crate) fn journey(
    proof: &ConstructedNamedPlan,
    profile: &OperationalProfile,
    database: &Path,
    interpreter: &Path,
    root: &Path,
    control: Option<&str>,
) -> Result<Value, Error> {
    use flow_store::native_artifacts::LocalArtifacts;
    use std::time::{Duration, Instant};
    if !matches!(control, None | Some("abort-producer" | "abort-consumer")) {
        return Err(Error("ARGUMENTS"));
    }
    let installed = std::env::var_os("RF_NAMED_INSTALLED_SDK").map(std::path::PathBuf::from);
    let prepare = || match &installed {
        Some(root) => {
            PreparedSdkNamedProducer::prepare_installed(proof, profile, interpreter, root)
        }
        None => PreparedSdkNamedProducer::prepare(proof, profile, interpreter),
    };
    let prepared = prepare()?;
    let origin = SdkNamedOrigin::new(proof, profile).map_err(|_| DATABASE)?;
    let mut native = SqliteTaskStore::open(database).map_err(|_| DATABASE)?;
    let deployment = native.deployment().clone();
    let cas = LocalArtifacts::initialize(root, &deployment.namespace)?;
    let worker = native
        .register_worker("named-journey")
        .map_err(|_| DATABASE)?;
    let attempt = native
        .claim_sdk_named_producer(&deployment, &origin, &worker, 15_000)
        .map_err(|_| DATABASE)?
        .ok_or(Error("NAMED_NATIVE_PREIMPORT_NO_ATTEMPT"))?;
    let bound = prepared.bind(&native, attempt)?;
    let cwd = database.parent().ok_or(Error("ARGUMENTS"))?;
    let deadline = Instant::now() + Duration::from_secs(10);
    let result = bound.run_producer_fixture(&native, interpreter, cwd, profile, &cas, deadline)?;
    if !matches!(
        native.replay_sdk_named_producer(&result),
        Err(CommandError::Rejected(Rejection::Conflict))
    ) {
        return Err(DATABASE);
    }
    if control == Some("abort-producer") {
        abort_acceptance(database, "producer")?;
    }
    let receipt = native.complete_sdk_named_producer(&result, &cas, deadline);
    if control == Some("abort-producer") {
        drop_acceptance_fault(database)?;
        require_acceptance_fault(&receipt)?;
    }
    let receipt = receipt.map_err(|_| Error("NAMED_PRODUCER_ACCEPTANCE"))?;
    let replay = native
        .replay_sdk_named_producer(&result)
        .map_err(|_| DATABASE)?;
    let (retained, bundle) = native
        .lookup_named_bundle(&receipt.completion.commit)
        .map_err(|_| DATABASE)?
        .ok_or(DATABASE)?;
    if retained != receipt || replay != receipt {
        return Err(DATABASE);
    }
    let mut wrong_receipt = receipt.clone();
    wrong_receipt.completion.outcome = local_preview::failed_outcome();
    if !matches!(
        native.claim_sdk_named_consumer(&deployment, &origin, &wrong_receipt, &worker, 15_000),
        Err(CommandError::Rejected(Rejection::Conflict))
    ) || !matches!(
        native.claim(&origin.consumer().0.id, &worker, 15_000),
        Ok(None)
    ) {
        return Err(Error("NAMED_CONSUMER_WRONG_AUTHORITY"));
    }
    let consumer = native
        .claim_sdk_named_consumer(&deployment, &origin, &receipt, &worker, 15_000)
        .map_err(|_| Error("NAMED_CONSUMER_CLAIM"))?
        .ok_or(Error("NAMED_CONSUMER_NOT_READY"))?;
    let consumer = prepare()?.run_consumer_fixture(
        &native,
        consumer,
        interpreter,
        cwd,
        profile,
        &cas,
        deadline,
    )?;
    if !matches!(
        native.replay_sdk_named_consumer(&consumer),
        Err(CommandError::Rejected(Rejection::Conflict))
    ) {
        return Err(DATABASE);
    }
    if control == Some("abort-consumer") {
        abort_acceptance(database, "consumer")?;
    }
    let consumed = native.complete_sdk_named_consumer(&consumer, &cas, deadline);
    if control == Some("abort-consumer") {
        drop_acceptance_fault(database)?;
        require_acceptance_fault(&consumed)?;
    }
    let consumed = consumed.map_err(|_| Error("NAMED_CONSUMER_ACCEPTANCE"))?;
    let mut slots = serde_json::Map::new();
    for (slot, reference) in bundle.proposal().slots() {
        let codec = &origin.producer().1.slots()[slot];
        let bytes = cas.read_verified(reference, codec.max_bytes, deadline)?;
        slots.insert(
            slot.clone(),
            serde_json::from_slice(&bytes).map_err(|_| DATABASE)?,
        );
    }
    let managed = native
        .lookup_bundle(&consumed.completion.commit)
        .map_err(|_| DATABASE)?
        .ok_or(DATABASE)?;
    let flow_model::result_bundle::ProposedOutcome::Succeeded {
        returned: Some(flow_model::result_bundle::ReturnValue::Artifact(reference)),
        ..
    } = managed.proposal()
    else {
        return Err(DATABASE);
    };
    let value: Value = serde_json::from_slice(&cas.read_verified(
        reference,
        flow_model::ordinary_object::MAX_OBJECT_BYTES,
        deadline,
    )?)
    .map_err(|_| DATABASE)?;
    drop(cas);
    let parked = root.with_extension("unavailable");
    use rustix::fs::{CWD, RenameFlags, renameat_with};
    renameat_with(CWD, root, CWD, &parked, RenameFlags::NOREPLACE).map_err(|_| DATABASE)?;
    let replayed = (|| {
        let reader = SqliteTaskStore::open_read_only(database).map_err(|_| DATABASE)?;
        if native
            .replay_sdk_named_consumer(&consumer)
            .map_err(|_| DATABASE)?
            != consumed
            || native
                .replay_sdk_named_producer(&result)
                .map_err(|_| DATABASE)?
                != receipt
            || reader
                .lookup_sdk_named_consumer(&deployment, &origin, &consumed.completion.commit)
                .map_err(|_| DATABASE)?
                != Some((consumed.clone(), managed))
        {
            return Err(DATABASE);
        }
        Ok(())
    })();
    renameat_with(CWD, &parked, CWD, root, RenameFlags::NOREPLACE).map_err(|_| DATABASE)?;
    replayed?;
    Ok(json!({"producer": receipt, "slots": slots, "consumer": consumed, "value": value}))
}

fn abort_acceptance(database: &Path, task: &str) -> Result<(), Error> {
    // The row and outbox trigger have already run when this aborts the update.
    let sql = Connection::open(database).map_err(|_| DATABASE)?;
    sql.execute_batch(&format!(
        "CREATE TRIGGER probe_journey_accept BEFORE UPDATE OF state ON invocation
         WHEN NEW.state = 'accepted' AND NEW.task = '{task}'
         BEGIN SELECT RAISE(ABORT, 'probe journey acceptance'); END;"
    ))
    .map_err(|_| DATABASE)
}

fn drop_acceptance_fault(database: &Path) -> Result<(), Error> {
    Connection::open(database)
        .and_then(|sql| sql.execute_batch("DROP TRIGGER probe_journey_accept"))
        .map_err(|_| DATABASE)
}

fn require_acceptance_fault<T>(result: &Result<T, CommandError>) -> Result<(), Error> {
    match result {
        Err(CommandError::Sqlite(rusqlite::Error::SqliteFailure(_, Some(message))))
            if message == "probe journey acceptance" =>
        {
            Ok(())
        }
        _ => Err(Error("NAMED_ACCEPTANCE_FAULT_NOT_REACHED")),
    }
}

pub(crate) fn resolve(
    proof: &ConstructedNamedPlan,
    profile: &OperationalProfile,
    database: &Path,
    interpreter: &Path,
    control: &str,
) -> Result<Value, Error> {
    let probe = match control {
        "exact" | "expire" | "peer-pin" | "retained-fence" => ResolveProbe::Exact,
        "role" => ResolveProbe::Role,
        "source" => ResolveProbe::Source,
        "sdk" => ResolveProbe::Sdk,
        "abi" => ResolveProbe::Abi,
        "fence" => ResolveProbe::Fence,
        "channel" => ResolveProbe::Channel,
        "expired-frame" => ResolveProbe::ExpiredFrame,
        "action" => ResolveProbe::Action,
        "workspace-payload" => ResolveProbe::WorkspacePayload,
        "lost-response" => ResolveProbe::LostResponse,
        _ => return Err(Error("ARGUMENTS")),
    };
    let prepared = PreparedSdkNamedProducer::prepare(proof, profile, interpreter)?;
    let origin =
        SdkNamedOrigin::new(proof, profile).map_err(|_| Error("NAMED_NATIVE_PROJECTION"))?;
    let mut native = SqliteTaskStore::open(database).map_err(|_| DATABASE)?;
    let deployment = native.deployment().clone();
    let worker = native
        .register_worker("named-resolve-probe")
        .map_err(|_| DATABASE)?;
    let attempt = native
        .claim_sdk_named_producer(&deployment, &origin, &worker, 15_000)
        .map_err(|_| Error("NAMED_NATIVE_PREIMPORT_REFUSED"))?
        .ok_or(Error("NAMED_NATIVE_PREIMPORT_NO_ATTEMPT"))?;
    let bound = prepared.bind(&native, attempt)?;
    let cwd = database.parent().ok_or(Error("ARGUMENTS"))?;
    bound.resolve_fixture(&native, interpreter, cwd, profile, probe, || {
        if matches!(control, "expire" | "peer-pin" | "retained-fence") {
            crate::pause("NAMED_RESOLVE_BEFORE_PERMISSION", &Value::Null, 0)?;
        }
        Ok(())
    })?;
    Ok(json!({"state":"PRODUCER_RESOLVED", "body_called":false, "outputs_exposed":false}))
}

pub(crate) fn preimport(
    proof: &ConstructedNamedPlan,
    profile: &OperationalProfile,
    database: &Path,
    interpreter: &Path,
) -> Result<Value, Error> {
    let prepared = PreparedSdkNamedProducer::prepare(proof, profile, interpreter)?;
    let origin =
        SdkNamedOrigin::new(proof, profile).map_err(|_| Error("NAMED_NATIVE_PROJECTION"))?;
    let mut native = SqliteTaskStore::open(database).map_err(|_| DATABASE)?;
    let deployment = native.deployment().clone();
    let worker = native
        .register_worker("named-preimport-probe")
        .map_err(|_| DATABASE)?;
    let attempt = native
        .claim_sdk_named_producer(&deployment, &origin, &worker, 15_000)
        .map_err(|_| Error("NAMED_NATIVE_PREIMPORT_REFUSED"))?
        .ok_or(Error("NAMED_NATIVE_PREIMPORT_NO_ATTEMPT"))?;
    crate::pause("NAMED_PREIMPORT_BEFORE_BIND", &Value::Null, 0)?;
    let bound = prepared.bind(&native, attempt)?;
    crate::pause("NAMED_PREIMPORT_BEFORE_RELEASE_CHECK", &Value::Null, 0)?;
    let evidence = bound
        .native()
        .verify(&native)
        .map_err(|_| Error("NAMED_NATIVE_PREIMPORT_REFUSED"))?;
    Ok(json!({
        "state": "NAMED_PREIMPORT_BOUND",
        "fence": evidence.fence(),
        "lease_until_ms": evidence.lease_until_ms(),
        "selector": bound.selector(),
        "sdk_digest": bound.loader().package().description()["sha256"],
        "source_digest": bound.loader().task()["source_record"]["payload"]["original_digest"],
        "execution_authorized": false,
    }))
}

pub(crate) fn probe(origin: &SdkNamedOrigin, database: &Path) -> Result<Value, Error> {
    let fresh = !database.try_exists().map_err(|_| DATABASE)?;
    if fresh {
        let mut store = SqliteTaskStore::initialize(database, local_preview::NAMESPACE)
            .map_err(|_| DATABASE)?;
        let deployment = store.deployment().clone();
        check_rollback(database, &mut store, origin)?;
        store
            .submit_sdk_named_origin(&deployment, origin)
            .map_err(|_| Error("NAMED_NATIVE_SUBMISSION"))?;
        check_inert(&mut store, origin)?;
    }
    // This reopen and replay use only the checked metadata in `origin`.
    let mut store = SqliteTaskStore::open(database).map_err(|_| DATABASE)?;
    let deployment = store.deployment().clone();
    store
        .submit_sdk_named_origin(&deployment, origin)
        .map_err(|_| Error("NAMED_NATIVE_REPLAY"))?;
    let reader = SqliteTaskStore::open_read_only(database).map_err(|_| DATABASE)?;
    if !reader
        .verify_sdk_named_origin(&deployment, origin)
        .map_err(|_| Error("NAMED_NATIVE_VERIFICATION"))?
    {
        return Err(Error("NAMED_NATIVE_VERIFICATION"));
    }
    let (producer, contract) = origin.producer();
    let (consumer, input) = origin.consumer();
    Ok(json!({
        "producer_invocation": producer,
        "consumer_invocation": consumer,
        "named_output_contract": contract.digest(),
        "selected_input": input.digest(),
        "submission": if fresh { "retained" } else { "replayed" },
        "execution_authorized": false,
    }))
}

fn check_rollback(
    database: &Path,
    store: &mut SqliteTaskStore,
    origin: &SdkNamedOrigin,
) -> Result<(), Error> {
    let probe = Connection::open(database).map_err(|_| DATABASE)?;
    probe
        .execute_batch(
            "CREATE TRIGGER probe_second_origin BEFORE UPDATE OF executable_origin ON invocation
         WHEN NEW.task = 'consumer' AND NEW.origin_required = 1
           AND (SELECT count(*) FROM invocation) = 2
           AND EXISTS (SELECT 1 FROM invocation WHERE task = 'producer' AND origin_required = 1)
         BEGIN SELECT RAISE(ABORT, 'probe second origin'); END;",
        )
        .map_err(|_| DATABASE)?;
    let deployment = store.deployment().clone();
    let result = store.submit_sdk_named_origin(&deployment, origin);
    if !matches!(
        result,
        Err(CommandError::Sqlite(rusqlite::Error::SqliteFailure(_, Some(message))))
            if message == "probe second origin"
    ) || store
        .verify_sdk_named_origin(&deployment, origin)
        .map_err(|_| DATABASE)?
    {
        return Err(Error("NAMED_NATIVE_ROLLBACK"));
    }
    check_rollback_rows(&probe)?;
    probe
        .execute_batch("DROP TRIGGER probe_second_origin")
        .map_err(|_| DATABASE)
}

fn check_inert(store: &mut SqliteTaskStore, origin: &SdkNamedOrigin) -> Result<(), Error> {
    let (producer, contract) = origin.producer();
    let (consumer, input) = origin.consumer();
    let worker = store
        .register_worker("named-sdk-probe")
        .map_err(|_| DATABASE)?;
    if !store.ready(None, 2).map_err(|_| DATABASE)?.ready.is_empty()
        || !store
            .local_named_ready(&producer.id.revision, 2)
            .map_err(|_| DATABASE)?
            .ready
            .is_empty()
        || !matches!(
            store.claim_local_named_plan(producer, contract, &worker, 1_000),
            Ok(None)
        )
        || !matches!(
            store.claim_local_named_consumer(consumer, input, &worker, 1_000),
            Ok(None)
        )
        || !matches!(
            store.submit_local_named_dependency(producer, contract, consumer, input),
            Err(CommandError::Rejected(Rejection::Invalid))
        )
    {
        return Err(Error("NAMED_NATIVE_UNBOUND_ROUTE"));
    }
    for task in [producer, consumer] {
        if !matches!(store.claim(&task.id, &worker, 1_000), Ok(None))
            || !matches!(
                store.submit(task),
                Err(CommandError::Rejected(Rejection::Conflict))
            )
        {
            return Err(Error("NAMED_NATIVE_UNBOUND_ROUTE"));
        }
    }
    let deployment = store.deployment().clone();
    let other = other_deployment(&deployment);
    if !matches!(
        store.submit_sdk_named_origin(&other, origin),
        Err(CommandError::Rejected(Rejection::Conflict))
    ) {
        return Err(Error("NAMED_NATIVE_DEPLOYMENT"));
    }
    Ok(())
}

fn other_deployment(
    deployment: &flow_model::native_task::Deployment,
) -> flow_model::native_task::Deployment {
    let mut other = deployment.clone();
    let first = if other.incarnation.starts_with('0') {
        "1"
    } else {
        "0"
    };
    other.incarnation.replace_range(..1, first);
    other
}

fn check_rollback_rows(probe: &Connection) -> Result<(), Error> {
    let counts = probe
        .query_row(
            "SELECT (SELECT count(*) FROM invocation), (SELECT count(*) FROM attempt),
                (SELECT count(*) FROM accepted), (SELECT count(*) FROM outcome_outbox)",
            [],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                ))
            },
        )
        .map_err(|_| DATABASE)?;
    if counts != (0, 0, 0, 0) {
        return Err(Error("NAMED_NATIVE_UNEXPECTED_ROWS"));
    }
    Ok(())
}
