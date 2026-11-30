//! Deployment-owned one-shot service for dedicated SQLite inbox recovery.
use super::{
    Error, INVALID,
    inbox_service::{CONFIG, bind_private, read_private_config, validate_private_database},
};
use flow_model::{
    combined_reconciliation::ReconcileCombinedConsumption,
    native_consumption::{
        ConsumptionConfirmation, ProtectedConsumptionIntent, ProtectedConsumptionReconciliation,
    },
    native_task::{Deployment, InvocationId, TaskCommands},
    protected_admission::StableKey,
    result_bundle::ResultBundle,
};
use flow_runtime::{
    destination_inbox::InboxRecovery,
    operator_recovery::{
        inbox_combined::{InboxCombinedVerifier, SqliteOutputProvenance, inbox_finality_digest},
        unix_combined::{PeerCombinedReconciliationGrant, wire},
        unix_inbox::trusted_parents,
    },
};
use flow_store::{native_artifacts::LocalArtifacts, native_task::SqliteTaskStore};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

// Canonical intent and bundle are nested JSON strings and need escaping.
const MAX_CONFIG: u64 = 256 * 1024;
const MAX_BUNDLE: usize = 64 * 1024;
const ENDPOINT: Error = Error("RECOVERY_ENDPOINT_UNAVAILABLE");

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    version: u8,
    socket: PathBuf,
    native_db: PathBuf,
    inbox_db: PathBuf,
    artifact_root: PathBuf,
    peer_uid: u32,
    namespace: String,
    incarnation: String,
    run: String,
    revision: String,
    task: String,
    attempt: String,
    hold_generation: i64,
    contract_digest: String,
    actor: String,
    reason: String,
    commit: String,
    intent: String,
    bundle: String,
    receipt_digest: String,
    changed_rows: u64,
    byte_limit: u64,
}

pub(super) fn execute(args: &[OsString]) -> Result<Value, Error> {
    let [path] = args else { return Err(INVALID) };
    let uid = rustix::process::geteuid().as_raw();
    let config: Config = read_private_config(Path::new(path), uid, MAX_CONFIG)?;
    serve(config, uid)
}

fn serve(config: Config, uid: u32) -> Result<Value, Error> {
    let key = |value: &str| StableKey::new(value).map_err(|_| CONFIG);
    let invocation = InvocationId {
        run: config.run,
        revision: config.revision,
        task: config.task,
    };
    if config.version != 1
        || !invocation.is_valid()
        || config.hold_generation <= 0
        || config.byte_limit == 0
        || config.bundle.len() > MAX_BUNDLE
    {
        return Err(CONFIG);
    }
    key(&config.namespace)?;
    key(&config.incarnation)?;
    key(&config.attempt)?;
    let actor = key(&config.actor)?;
    let reason = key(&config.reason)?;
    let commit = key(&config.commit)?;
    let authority = Deployment {
        namespace: config.namespace,
        incarnation: config.incarnation,
    };
    let intent = ProtectedConsumptionIntent::parse_retained(&config.intent, &authority.namespace)
        .map_err(|_| CONFIG)?;
    let bundle = ResultBundle::parse(config.bundle.as_bytes()).map_err(|_| CONFIG)?;
    if bundle.canonical_bytes() != config.bundle.as_bytes() {
        return Err(CONFIG);
    }
    let confirmation =
        ConsumptionConfirmation::for_intent(&intent, &config.receipt_digest, config.changed_rows)
            .map_err(|_| CONFIG)?;
    let finality_digest = inbox_finality_digest(&intent, &confirmation);

    validate_private_database(&config.native_db, uid)?;
    validate_private_database(&config.inbox_db, uid)?;
    trusted_parents(&config.artifact_root, uid).map_err(|_| CONFIG)?;
    let artifacts =
        LocalArtifacts::open(&config.artifact_root, &authority.namespace).map_err(|_| CONFIG)?;
    let mut store = SqliteTaskStore::open(&config.native_db).map_err(|_| CONFIG)?;
    let reader = SqliteTaskStore::open_read_only(&config.native_db).map_err(|_| CONFIG)?;
    if store.deployment() != &authority
        || reader.deployment() != &authority
        || store.check_reconciliation_authority().is_err()
    {
        return Err(CONFIG);
    }

    // Resolve the hold only from trusted native state. Even on replay, the
    // configuration must name and match the complete exact decision.
    let (hold, live, retained) = if let Some(live) = reader
        .inspect_combined_consumption_hold(&invocation)
        .map_err(|_| CONFIG)?
    {
        if live.contract.intent() != &intent {
            return Err(CONFIG);
        }
        (live.hold.clone(), Some(live), None)
    } else {
        let retained = reader
            .lookup_combined_reconciliation(&invocation)
            .map_err(|_| CONFIG)?
            .ok_or(CONFIG)?
            .request;
        (retained.hold.clone(), None, Some(retained))
    };
    if hold.summary.attempt != config.attempt || hold.summary.generation != config.hold_generation {
        return Err(CONFIG);
    }
    let decision = ReconcileCombinedConsumption {
        authority,
        hold,
        contract_digest: config.contract_digest,
        actor,
        reason,
        commit,
        confirmation,
        bundle,
        finality_digest,
    };
    if let Some(live) = live {
        decision
            .validate(
                &decision.authority,
                &live.hold,
                live.dispatch_gate,
                &live.contract,
            )
            .map_err(|_| CONFIG)?;
    } else if let Some(retained) = retained
        && (decision.authority != retained.authority
            || decision.contract_digest != retained.contract_digest
            || decision.actor != retained.actor
            || decision.reason != retained.reason
            || decision.commit != retained.commit
            || decision.confirmation != retained.confirmation
            || decision.finality_digest != retained.finality_digest
            || decision.bundle.canonical_bytes() != retained.bundle.canonical_bytes())
    {
        return Err(CONFIG);
    }
    let inbox = InboxRecovery::open(
        &config.inbox_db,
        &intent.scope_digest(),
        decision.hold.writes.clone(),
    )
    .map_err(|_| CONFIG)?;
    let mut verifier =
        InboxCombinedVerifier::new(inbox, intent, SqliteOutputProvenance::new(reader));
    let grant = PeerCombinedReconciliationGrant {
        uid: config.peer_uid,
        decision,
    };
    let (listener, _socket) = bind_private(config.socket, uid, config.peer_uid)?;
    listener.set_nonblocking(true).map_err(|_| ENDPOINT)?;
    use rustix::event::{PollFd, PollFlags, Timespec, poll};
    let mut events = [PollFd::new(&listener, PollFlags::IN)];
    if poll(
        &mut events,
        Some(&Timespec {
            tv_sec: 30,
            tv_nsec: 0,
        }),
    )
    .map_err(|_| ENDPOINT)?
        == 0
        || !events[0].revents().contains(PollFlags::IN)
    {
        return Err(ENDPOINT);
    }
    let (mut stream, _) = listener.accept().map_err(|_| ENDPOINT)?;
    stream.set_nonblocking(false).map_err(|_| ENDPOINT)?;
    drop(listener);
    wire::serve_one(
        &mut stream,
        &grant,
        &mut store,
        &mut verifier,
        &artifacts,
        config.byte_limit,
        Instant::now() + Duration::from_secs(15),
    )
    .map_err(|_| Error("DECISION_UNCONFIRMED"))?;
    Ok(json!({"served":true}))
}
