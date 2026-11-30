use super::{Error, INVALID, Path, number, stable};
use flow_model::{
    native_consumption::ProtectedConsumptionReconciliation,
    native_dispatch_gate::{DispatchGateSealRecord, SealDispatchGate},
    native_hold::{
        HeldResolutionAction, HeldResolutionRequest, HoldDetails, HoldReason, HoldSummary,
    },
    native_non_start::NonStartEligibilityRequest,
    native_repeat::{DeliberateRepeatRequest, RepeatRisk},
    native_task::{Deployment, InvocationId, TRIGGER_RUN_PREFIX, TaskCommands, valid_digest},
    once_admission::OnceAdmission,
    once_recovery::{OnceRecoveryAction, OnceRecoveryRequest},
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_runtime::{
    destination_inbox::InboxRecovery,
    operator_recovery::{
        unix_eligibility::{EligibilitySelection, PeerEligibilityGrant},
        unix_held_resolution::{HeldResolutionSelection, PeerHeldResolutionGrant},
        unix_inbox::{
            InboxHoldSelector, endpoint_mode, serve_eligibility_once, serve_held_resolution_once,
            serve_once, serve_repeat_once, serve_seal_once, serve_stop_once, submit,
            submit_eligibility, submit_held_resolution, submit_repeat, submit_seal, submit_stop,
            trusted_parents,
        },
        unix_inbox_stop::{InboxStop, InboxStopGrant},
        unix_once::{
            OnceRecoveryError, OnceRecoveryResult, OnceRecoverySelection, PeerOnceRecoveryGrant,
            wire,
        },
        unix_peer::PeerReconciliationGrant,
        unix_repeat::{PeerRepeatGrant, RepeatSelection},
        unix_seal::PeerSealGrant,
    },
};
use flow_store::native_task::SqliteTaskStore;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    fs::{self, Metadata, OpenOptions},
    io::Read,
    os::unix::{
        fs::{FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt},
        net::UnixListener,
    },
    path::PathBuf,
};

pub(super) const CONFIG: Error = Error("INVALID_RECOVERY_CONFIG");
const ENDPOINT: Error = Error("RECOVERY_ENDPOINT_UNAVAILABLE");
const UNKNOWN: Error = Error("RECONCILIATION_UNKNOWN_CHECK_HISTORY");
const ONCE_UNKNOWN: Error = Error("ONCE_RECOVERY_UNKNOWN_CHECK_HISTORY");
const MAX_CONFIG: u64 = 64 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    version: u8,
    socket: PathBuf,
    native_db: PathBuf,
    inbox_db: Option<PathBuf>,
    peer_uid: u32,
    actor: String,
    reason: String,
    namespace: String,
    incarnation: String,
    run: String,
    revision: String,
    task: String,
    destination_scope: Option<String>,
    writes: Vec<Scope>,
    stop: Option<StopSelection>,
    seal: Option<SealSelection>,
    eligibility: Option<EligibilityConfig>,
    repeat: Option<RepeatConfig>,
    held_resolution: Option<HeldResolutionConfig>,
    once_recovery: Option<OnceRecoveryConfig>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OnceRecoveryConfig {
    attempt: String,
    hold_generation: i64,
    epoch: i64,
    hold_reason: AuditHoldReason,
    failure_commit: Option<String>,
    replacement_run: String,
    replacement_revision: String,
    replacement_task: String,
    action: OnceActionConfig,
}

impl OnceRecoveryConfig {
    fn bind(
        self,
        authority: Deployment,
        invocation: InvocationId,
        writes: WriteSet,
        actor: StableKey,
        reason: StableKey,
    ) -> Result<OnceRecoveryRequest, Error> {
        let replacement = InvocationId {
            run: self.replacement_run,
            revision: self.replacement_revision,
            task: self.replacement_task,
        };
        if !replacement.is_valid()
            || replacement == invocation
            || replacement.run.starts_with(TRIGGER_RUN_PREFIX)
            || self.epoch != 1
            || self.hold_generation <= 0
            || OnceAdmission::for_writes(&writes).is_err()
        {
            return Err(CONFIG);
        }
        let original = HoldDetails {
            summary: HoldSummary {
                invocation,
                attempt: config_key(&self.attempt)?.as_str().into(),
                generation: self.hold_generation,
                epoch: self.epoch,
                reason: self.hold_reason.bind(self.failure_commit)?,
            },
            writes,
        };
        let action = self.action.bind(&authority, &original)?;
        Ok(OnceRecoveryRequest {
            authority,
            original,
            replacement,
            actor,
            reason,
            action,
        })
    }
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum OnceActionConfig {
    NonStart {
        seal_incarnation: String,
        seal_hold_reason: SealHoldReason,
        seal_actor: String,
        seal_reason: String,
    },
    DeliberateRepeat {
        risk: RepeatRiskConfig,
    },
}

impl OnceActionConfig {
    fn bind(
        self,
        authority: &Deployment,
        original: &HoldDetails,
    ) -> Result<OnceRecoveryAction, Error> {
        use flow_model::native_dispatch_gate::{retained_seal_hold_reason, seal_hold_reason_label};

        match self {
            Self::NonStart {
                seal_incarnation,
                seal_hold_reason,
                seal_actor,
                seal_reason,
            } => {
                config_key(&seal_incarnation)?;
                let mut sealed = original.clone();
                sealed.summary.reason = seal_hold_reason.into();
                if seal_hold_reason_label(&sealed.summary.reason)
                    .and_then(|label| retained_seal_hold_reason(label, &original.summary.reason))
                    .is_none()
                {
                    return Err(CONFIG);
                }
                Ok(OnceRecoveryAction::NonStart {
                    seal: Box::new(DispatchGateSealRecord {
                        authority: Deployment {
                            namespace: authority.namespace.clone(),
                            incarnation: seal_incarnation,
                        },
                        original: sealed,
                        actor: config_key(&seal_actor)?,
                        reason: config_key(&seal_reason)?,
                    }),
                })
            }
            Self::DeliberateRepeat {
                risk: RepeatRiskConfig::PossibleOverlapAndDuplicateEffects,
            } => Ok(OnceRecoveryAction::DeliberateRepeat {
                risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
            }),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HeldResolutionConfig {
    attempt: String,
    hold_generation: i64,
    epoch: i64,
    hold_reason: AuditHoldReason,
    failure_commit: Option<String>,
    action: HeldActionConfig,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum HeldActionConfig {
    KeepHeld,
    Abandon,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RepeatConfig {
    attempt: String,
    hold_generation: i64,
    epoch: i64,
    hold_reason: AuditHoldReason,
    failure_commit: Option<String>,
    replacement_run: String,
    replacement_revision: String,
    replacement_task: String,
    risk: RepeatRiskConfig,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum AuditHoldReason {
    PriorDispatchUnresolved,
    CancelledAfterAdmission,
    AcceptedFailure,
}

impl AuditHoldReason {
    fn bind(self, failure: Option<String>) -> Result<HoldReason, Error> {
        match (self, failure) {
            (Self::PriorDispatchUnresolved, None) => Ok(HoldReason::PriorDispatchUnresolved),
            (Self::CancelledAfterAdmission, None) => Ok(HoldReason::CancelledAfterAdmission),
            (Self::AcceptedFailure, Some(commit)) if StableKey::new(&commit).is_ok() => {
                Ok(HoldReason::AcceptedFailure { commit })
            }
            _ => Err(CONFIG),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum RepeatRiskConfig {
    PossibleOverlapAndDuplicateEffects,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EligibilityConfig {
    attempt: String,
    hold_generation: i64,
    epoch: i64,
    hold_reason: SealHoldReason,
    seal_actor: String,
    seal_reason: String,
    replacement_run: String,
    replacement_revision: String,
    replacement_task: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SealSelection {
    attempt: String,
    hold_generation: i64,
    epoch: i64,
    hold_reason: SealHoldReason,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum SealHoldReason {
    PriorDispatchUnresolved,
    CancelledAfterAdmission,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StopSelection {
    attempt: String,
    hold_generation: i64,
}

#[derive(Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
enum Scope {
    #[serde(rename = "resource")]
    Resource { name: String },
    #[serde(rename = "asset")]
    Asset {
        name: String,
        partition: Option<String>,
    },
}

pub(super) fn execute(action: &str, args: &[OsString]) -> Result<Value, Error> {
    match (action, args) {
        (
            "serve-inbox-once"
            | "serve-inbox-stop-once"
            | "serve-seal-once"
            | "serve-eligibility-once"
            | "serve-repeat-once"
            | "serve-held-resolution-once"
            | "serve-once-recovery-once",
            [config],
        ) => serve(Path::new(config), action),
        (
            "record-eligibility" | "record-deliberate-repeat" | "record-once-recovery",
            [
                socket,
                uid,
                namespace,
                incarnation,
                run,
                revision,
                task,
                attempt,
                generation,
                replacement_run,
                replacement_revision,
                replacement_task,
            ],
        ) => {
            let selection = EligibilitySelection {
                deployment: Deployment {
                    namespace: stable(namespace)?.into(),
                    incarnation: stable(incarnation)?.into(),
                },
                original: InvocationId {
                    run: stable(run)?.into(),
                    revision: stable(revision)?.into(),
                    task: stable(task)?.into(),
                },
                attempt: StableKey::new(stable(attempt)?).map_err(|_| INVALID)?,
                hold_generation: number(generation)?,
                replacement: InvocationId {
                    run: stable(replacement_run)?.into(),
                    revision: stable(replacement_revision)?.into(),
                    task: stable(replacement_task)?.into(),
                },
            };
            if action == "record-once-recovery" {
                if selection.hold_generation <= 0
                    || selection.original == selection.replacement
                    || selection.replacement.run.starts_with(TRIGGER_RUN_PREFIX)
                {
                    return Err(INVALID);
                }
                let result = wire::request(
                    Path::new(socket),
                    number(uid)?,
                    &OnceRecoverySelection {
                        deployment: selection.deployment,
                        invocation: selection.original,
                        attempt: selection.attempt,
                        hold_generation: selection.hold_generation,
                        replacement: selection.replacement,
                    },
                )
                .map_err(|error| match error {
                    OnceRecoveryError::Denied => Error("ONCE_RECOVERY_DENIED"),
                    OnceRecoveryError::StaleSelection => Error("ONCE_RECOVERY_STALE_SELECTION"),
                    OnceRecoveryError::ReadRejected => Error("ONCE_RECOVERY_READ_REJECTED"),
                    OnceRecoveryError::DecisionUnconfirmed => ONCE_UNKNOWN,
                })?;
                Ok(
                    json!({"once_recovery_recorded":true,"retained":result == OnceRecoveryResult::Retained}),
                )
            } else if action == "record-deliberate-repeat" {
                let EligibilitySelection {
                    deployment,
                    original,
                    attempt,
                    hold_generation,
                    replacement,
                } = selection;
                submit_repeat(
                    Path::new(socket),
                    number(uid)?,
                    RepeatSelection {
                        deployment,
                        original,
                        attempt,
                        hold_generation,
                        replacement,
                    },
                )?;
                Ok(json!({"deliberate_repeat_recorded":true}))
            } else {
                submit_eligibility(Path::new(socket), number(uid)?, selection)?;
                Ok(json!({"eligibility_recorded":true}))
            }
        }
        (
            "reconcile-inbox"
            | "stop-and-release-inbox"
            | "seal-non-start"
            | "record-held-resolution",
            [
                socket,
                uid,
                namespace,
                incarnation,
                run,
                revision,
                task,
                attempt,
                generation,
            ],
        ) => {
            let selector = InboxHoldSelector {
                deployment: Deployment {
                    namespace: stable(namespace)?.into(),
                    incarnation: stable(incarnation)?.into(),
                },
                invocation: InvocationId {
                    run: stable(run)?.into(),
                    revision: stable(revision)?.into(),
                    task: stable(task)?.into(),
                },
                attempt: StableKey::new(stable(attempt)?).map_err(|_| INVALID)?,
                generation: number(generation)?,
            };
            if action == "record-held-resolution" {
                submit_held_resolution(
                    Path::new(socket),
                    number(uid)?,
                    HeldResolutionSelection {
                        deployment: selector.deployment,
                        invocation: selector.invocation,
                        attempt: selector.attempt,
                        hold_generation: selector.generation,
                    },
                )?;
                Ok(json!({"held_resolution_recorded":true}))
            } else if action == "seal-non-start" {
                submit_seal(Path::new(socket), number(uid)?, selector)?;
                Ok(json!({"sealed_without_authorization":true}))
            } else if action == "stop-and-release-inbox" {
                submit_stop(Path::new(socket), number(uid)?, selector)?;
                Ok(json!({"exclusion_released":true}))
            } else {
                submit(Path::new(socket), number(uid)?, selector)?;
                Ok(json!({"reconciled":true}))
            }
        }
        _ => Err(INVALID),
    }
}

fn config_key(value: &str) -> Result<StableKey, Error> {
    StableKey::new(value).map_err(|_| CONFIG)
}

fn serve(config_path: &Path, mode: &str) -> Result<Value, Error> {
    let uid = rustix::process::geteuid().as_raw();
    let config: Config = read_private_config(config_path, uid, MAX_CONFIG)?;
    serve_config(config, mode, uid)
}

pub(in crate::commands) fn read_private_config<T: serde::de::DeserializeOwned>(
    config_path: &Path,
    uid: u32,
    limit: u64,
) -> Result<T, Error> {
    trusted_parents(config_path, uid).map_err(|_| CONFIG)?;
    private_metadata(&fs::symlink_metadata(config_path).map_err(|_| CONFIG)?, uid)?;
    let flags = (rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits();
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(flags as i32)
        .open(config_path)
        .map_err(|_| CONFIG)?;
    private_metadata(&file.metadata().map_err(|_| CONFIG)?, uid)?;
    let mut raw = Vec::new();
    file.take(limit + 1)
        .read_to_end(&mut raw)
        .map_err(|_| CONFIG)?;
    if raw.len() as u64 > limit || raw.iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'{') {
        return Err(CONFIG);
    }
    serde_json::from_slice(&raw).map_err(|_| CONFIG)
}

fn serve_config(config: Config, mode: &str, uid: u32) -> Result<Value, Error> {
    use config_key as key;
    let seal_mode = mode == "serve-seal-once";
    let eligibility_mode = mode == "serve-eligibility-once";
    let repeat_mode = mode == "serve-repeat-once";
    let held_mode = mode == "serve-held-resolution-once";
    let once_mode = mode == "serve-once-recovery-once";
    let inbox_mode = !seal_mode && !eligibility_mode && !repeat_mode && !held_mode && !once_mode;
    if (mode == "serve-inbox-stop-once") != config.stop.is_some()
        || seal_mode != config.seal.is_some()
        || eligibility_mode != config.eligibility.is_some()
        || repeat_mode != config.repeat.is_some()
        || held_mode != config.held_resolution.is_some()
        || once_mode != config.once_recovery.is_some()
        || inbox_mode != config.inbox_db.is_some()
        || inbox_mode != config.destination_scope.is_some()
    {
        return Err(CONFIG);
    }
    let invocation = InvocationId {
        run: config.run,
        revision: config.revision,
        task: config.task,
    };
    if config.version != 1
        || !invocation.is_valid()
        || config
            .destination_scope
            .as_ref()
            .is_some_and(|scope| !valid_digest(scope))
    {
        return Err(CONFIG);
    }
    let scopes = config
        .writes
        .into_iter()
        .map(|scope| match scope {
            Scope::Resource { name } => Ok(WriteScope::Resource(key(&name)?)),
            Scope::Asset { name, partition } => Ok(WriteScope::Asset {
                asset: key(&name)?,
                partition: partition.as_deref().map(key).transpose()?,
            }),
        })
        .collect::<Result<Vec<_>, Error>>()?;
    let writes = WriteSet::new(key(&config.namespace)?, &scopes).map_err(|_| CONFIG)?;
    if writes.scopes().is_empty() {
        return Err(CONFIG);
    }
    key(&config.incarnation)?;
    let deployment = Deployment {
        namespace: config.namespace,
        incarnation: config.incarnation,
    };
    let actor = key(&config.actor)?;
    let reason = key(&config.reason)?;
    for path in std::iter::once(&config.native_db).chain(config.inbox_db.iter()) {
        validate_private_database(path, uid)?;
    }
    let mut store = SqliteTaskStore::open(&config.native_db).map_err(|_| CONFIG)?;
    if store.deployment() != &deployment || store.check_reconciliation_authority().is_err() {
        return Err(CONFIG);
    }
    let action = if let Some(selection) = config.once_recovery {
        ServeAction::Once(Box::new(PeerOnceRecoveryGrant {
            uid: config.peer_uid,
            decision: selection.bind(deployment, invocation, writes, actor, reason)?,
        }))
    } else if let Some(selection) = config.held_resolution {
        let decision = HeldResolutionRequest {
            authority: deployment,
            hold: HoldDetails {
                summary: HoldSummary {
                    invocation,
                    attempt: key(&selection.attempt)?.as_str().into(),
                    generation: selection.hold_generation,
                    epoch: selection.epoch,
                    reason: selection.hold_reason.bind(selection.failure_commit)?,
                },
                writes,
            },
            action: match selection.action {
                HeldActionConfig::KeepHeld => HeldResolutionAction::KeepHeld,
                HeldActionConfig::Abandon => HeldResolutionAction::Abandon,
            },
            actor,
            reason,
        };
        if !decision.is_valid() {
            return Err(CONFIG);
        }
        ServeAction::Held(Box::new(PeerHeldResolutionGrant {
            uid: config.peer_uid,
            decision,
        }))
    } else if let Some(selection) = config.repeat {
        let replacement = InvocationId {
            run: selection.replacement_run,
            revision: selection.replacement_revision,
            task: selection.replacement_task,
        };
        if !replacement.is_valid()
            || replacement == invocation
            || selection.epoch <= 0
            || selection.hold_generation <= 0
        {
            return Err(CONFIG);
        }
        let hold_reason = selection.hold_reason.bind(selection.failure_commit)?;
        let RepeatRiskConfig::PossibleOverlapAndDuplicateEffects = selection.risk;
        ServeAction::Repeat(Box::new(PeerRepeatGrant {
            uid: config.peer_uid,
            decision: DeliberateRepeatRequest {
                authority: deployment,
                original: HoldDetails {
                    summary: HoldSummary {
                        invocation,
                        attempt: key(&selection.attempt)?.as_str().into(),
                        generation: selection.hold_generation,
                        epoch: selection.epoch,
                        reason: hold_reason,
                    },
                    writes,
                },
                replacement,
                actor,
                reason,
                risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
            },
        }))
    } else if let Some(selection) = config.eligibility {
        let replacement = InvocationId {
            run: selection.replacement_run,
            revision: selection.replacement_revision,
            task: selection.replacement_task,
        };
        if !replacement.is_valid() || replacement == invocation {
            return Err(CONFIG);
        }
        let attempt = key(&selection.attempt)?;
        let sealed = SealDispatchGate {
            authority: deployment.clone(),
            actor: key(&selection.seal_actor)?,
            reason: key(&selection.seal_reason)?,
            hold: HoldDetails {
                summary: HoldSummary {
                    invocation: invocation.clone(),
                    attempt: attempt.as_str().into(),
                    generation: selection.hold_generation,
                    epoch: selection.epoch,
                    reason: selection.hold_reason.into(),
                },
                writes,
            },
        };
        if !sealed.is_valid() {
            return Err(CONFIG);
        }
        ServeAction::Eligibility(Box::new(PeerEligibilityGrant {
            uid: config.peer_uid,
            seal: DispatchGateSealRecord {
                authority: sealed.authority,
                original: sealed.hold,
                actor: sealed.actor,
                reason: sealed.reason,
            },
            decision: NonStartEligibilityRequest {
                authority: deployment,
                original: invocation,
                attempt,
                hold_generation: selection.hold_generation,
                replacement,
                actor,
                reason,
            },
        }))
    } else if let Some(selection) = config.seal {
        let decision = SealDispatchGate {
            authority: deployment,
            actor,
            reason,
            hold: HoldDetails {
                summary: HoldSummary {
                    invocation,
                    attempt: key(&selection.attempt)?.as_str().into(),
                    generation: selection.hold_generation,
                    epoch: selection.epoch,
                    reason: selection.hold_reason.into(),
                },
                writes,
            },
        };
        if !decision.is_valid() {
            return Err(CONFIG);
        }
        ServeAction::Seal(Box::new(PeerSealGrant {
            uid: config.peer_uid,
            decision,
        }))
    } else if let Some(selection) = config.stop {
        if selection.hold_generation <= 0 {
            return Err(CONFIG);
        }
        let hold = InboxHoldSelector {
            deployment,
            invocation,
            attempt: key(&selection.attempt)?,
            generation: selection.hold_generation,
        };
        let destination_scope = config.destination_scope.ok_or(CONFIG)?;
        let inbox = InboxStop::open(
            config.inbox_db.as_deref().ok_or(CONFIG)?,
            &destination_scope,
            writes.clone(),
        )
        .map_err(|_| CONFIG)?;
        ServeAction::Stop(Box::new((
            inbox,
            InboxStopGrant {
                uid: config.peer_uid,
                actor,
                reason,
                hold,
                destination_scope,
                writes,
            },
        )))
    } else {
        let grant = PeerReconciliationGrant {
            uid: config.peer_uid,
            actor,
            reason,
            deployment,
            invocation,
            writes,
            destination_scope: config.destination_scope.ok_or(CONFIG)?,
        };
        let inbox = InboxRecovery::open(
            config.inbox_db.as_deref().ok_or(CONFIG)?,
            &grant.destination_scope,
            grant.writes.clone(),
        )
        .map_err(|_| CONFIG)?;
        ServeAction::Reconcile(Box::new((inbox, grant)))
    };
    let (listener, _socket) = bind_private(config.socket, uid, config.peer_uid)?;
    let (mut stream, _) = listener.accept().map_err(|_| ENDPOINT)?;
    match action {
        ServeAction::Reconcile(mut endpoint) => {
            serve_once(stream, &endpoint.1, &mut store, &mut endpoint.0).map_err(|_| UNKNOWN)?
        }
        ServeAction::Stop(mut endpoint) => {
            serve_stop_once(stream, &endpoint.1, &mut store, &mut endpoint.0)
                .map_err(|_| Error("INBOX_RELEASE_UNKNOWN_CHECK_HISTORY"))?
        }
        ServeAction::Seal(grant) => serve_seal_once(stream, &grant, &mut store)
            .map_err(|_| Error("DISPATCH_SEAL_UNKNOWN_CHECK_HISTORY"))?,
        ServeAction::Eligibility(grant) => serve_eligibility_once(stream, &grant, &mut store)
            .map_err(|_| Error("ELIGIBILITY_UNKNOWN_CHECK_HISTORY"))?,
        ServeAction::Repeat(grant) => serve_repeat_once(stream, &grant, &mut store)
            .map_err(|_| Error("DELIBERATE_REPEAT_UNKNOWN_CHECK_HISTORY"))?,
        ServeAction::Held(grant) => serve_held_resolution_once(stream, &grant, &mut store)
            .map_err(|_| Error("HELD_RESOLUTION_UNKNOWN_CHECK_HISTORY"))?,
        ServeAction::Once(grant) => {
            wire::serve_one(&mut stream, &grant, &mut store).map_err(|_| ONCE_UNKNOWN)?
        }
    }
    Ok(json!({"served":true}))
}

pub(in crate::commands) fn validate_private_database(path: &Path, uid: u32) -> Result<(), Error> {
    trusted_parents(path, uid).map_err(|_| CONFIG)?;
    // SQLite opens sidecars by name. A shared sticky directory is not
    // sufficient as the immediate database parent.
    let parent = fs::symlink_metadata(path.parent().ok_or(CONFIG)?).map_err(|_| CONFIG)?;
    if parent.uid() != uid || parent.mode() & 0o022 != 0 {
        return Err(CONFIG);
    }
    private_metadata(&fs::symlink_metadata(path).map_err(|_| CONFIG)?, uid)
}

pub(super) fn bind_private(
    path: PathBuf,
    uid: u32,
    peer_uid: u32,
) -> Result<(UnixListener, SocketEntry), Error> {
    let mode = endpoint_mode(&path, uid)?;
    if peer_uid != uid && mode != 0o660 {
        return Err(CONFIG);
    }
    // Bind does not adopt or unlink a pre-existing entry.
    let listener = UnixListener::bind(&path).map_err(|_| ENDPOINT)?;
    let created = fs::symlink_metadata(&path).map_err(|_| ENDPOINT)?;
    let socket = SocketEntry {
        path,
        dev: created.dev(),
        ino: created.ino(),
    };
    fs::set_permissions(&socket.path, fs::Permissions::from_mode(mode)).map_err(|_| ENDPOINT)?;
    Ok((listener, socket))
}

enum ServeAction {
    Reconcile(Box<(InboxRecovery, PeerReconciliationGrant)>),
    Stop(Box<(InboxStop, InboxStopGrant)>),
    Seal(Box<PeerSealGrant>),
    Eligibility(Box<PeerEligibilityGrant>),
    Repeat(Box<PeerRepeatGrant>),
    Held(Box<PeerHeldResolutionGrant>),
    Once(Box<PeerOnceRecoveryGrant>),
}

impl From<SealHoldReason> for HoldReason {
    fn from(reason: SealHoldReason) -> Self {
        match reason {
            SealHoldReason::PriorDispatchUnresolved => Self::PriorDispatchUnresolved,
            SealHoldReason::CancelledAfterAdmission => Self::CancelledAfterAdmission,
        }
    }
}

fn private_metadata(meta: &Metadata, uid: u32) -> Result<(), Error> {
    if !meta.is_file() || meta.uid() != uid || meta.mode() & 0o077 != 0 {
        return Err(CONFIG);
    }
    Ok(())
}

pub(super) struct SocketEntry {
    path: PathBuf,
    dev: u64,
    ino: u64,
}

impl Drop for SocketEntry {
    fn drop(&mut self) {
        if let Ok(meta) = fs::symlink_metadata(&self.path)
            && meta.file_type().is_socket()
            && (meta.dev(), meta.ino()) == (self.dev, self.ino)
        {
            let _ = fs::remove_file(&self.path);
        }
    }
}
