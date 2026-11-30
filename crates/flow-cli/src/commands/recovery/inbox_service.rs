use super::{Error, INVALID, Path, number, stable};
use flow_model::{
    native_consumption::ProtectedConsumptionReconciliation,
    native_dispatch_gate::SealDispatchGate,
    native_hold::{HoldDetails, HoldReason, HoldSummary},
    native_task::{Deployment, InvocationId, TaskCommands, valid_digest},
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_runtime::{
    destination_inbox::InboxRecovery,
    operator_recovery::{
        unix_inbox::{
            InboxHoldSelector, endpoint_mode, serve_once, serve_seal_once, serve_stop_once, submit,
            submit_seal, submit_stop, trusted_parents,
        },
        unix_inbox_stop::{InboxStop, InboxStopGrant},
        unix_peer::PeerReconciliationGrant,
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

const CONFIG: Error = Error("INVALID_RECOVERY_CONFIG");
const ENDPOINT: Error = Error("RECOVERY_ENDPOINT_UNAVAILABLE");
const UNKNOWN: Error = Error("RECONCILIATION_UNKNOWN_CHECK_HISTORY");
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
        ("serve-inbox-once" | "serve-inbox-stop-once" | "serve-seal-once", [config]) => {
            serve(Path::new(config), action)
        }
        (
            "reconcile-inbox" | "stop-and-release-inbox" | "seal-non-start",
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
            if action == "seal-non-start" {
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

fn serve(config_path: &Path, mode: &str) -> Result<Value, Error> {
    let uid = rustix::process::geteuid().as_raw();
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
    file.take(MAX_CONFIG + 1)
        .read_to_end(&mut raw)
        .map_err(|_| CONFIG)?;
    if raw.len() as u64 > MAX_CONFIG || raw.iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'{')
    {
        return Err(CONFIG);
    }
    let config: Config = serde_json::from_slice(&raw).map_err(|_| CONFIG)?;
    let seal_mode = mode == "serve-seal-once";
    if (mode == "serve-inbox-stop-once") != config.stop.is_some()
        || seal_mode != config.seal.is_some()
        || seal_mode == config.inbox_db.is_some()
        || seal_mode == config.destination_scope.is_some()
    {
        return Err(CONFIG);
    }
    fn key(value: &str) -> Result<StableKey, Error> {
        StableKey::new(value).map_err(|_| CONFIG)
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
        trusted_parents(path, uid).map_err(|_| CONFIG)?;
        // SQLite opens sidecars by name. A shared sticky directory is not
        // sufficient as the immediate database parent.
        let parent = fs::symlink_metadata(path.parent().ok_or(CONFIG)?).map_err(|_| CONFIG)?;
        if parent.uid() != uid || parent.mode() & 0o022 != 0 {
            return Err(CONFIG);
        }
        private_metadata(&fs::symlink_metadata(path).map_err(|_| CONFIG)?, uid)?;
    }
    let mut store = SqliteTaskStore::open(&config.native_db).map_err(|_| CONFIG)?;
    if store.deployment() != &deployment || store.check_reconciliation_authority().is_err() {
        return Err(CONFIG);
    }
    let action = if let Some(selection) = config.seal {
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
                    reason: match selection.hold_reason {
                        SealHoldReason::PriorDispatchUnresolved => {
                            HoldReason::PriorDispatchUnresolved
                        }
                        SealHoldReason::CancelledAfterAdmission => {
                            HoldReason::CancelledAfterAdmission
                        }
                    },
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
    let mode = endpoint_mode(&config.socket, uid)?;
    if config.peer_uid != uid && mode != 0o660 {
        return Err(CONFIG);
    }
    // bind does not adopt or unlink a pre-existing entry.
    let listener = UnixListener::bind(&config.socket).map_err(|_| ENDPOINT)?;
    let created = fs::symlink_metadata(&config.socket).map_err(|_| ENDPOINT)?;
    let socket = SocketEntry {
        path: config.socket,
        dev: created.dev(),
        ino: created.ino(),
    };
    fs::set_permissions(&socket.path, fs::Permissions::from_mode(mode)).map_err(|_| ENDPOINT)?;
    let (stream, _) = listener.accept().map_err(|_| ENDPOINT)?;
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
    }
    Ok(json!({"served":true}))
}

enum ServeAction {
    Reconcile(Box<(InboxRecovery, PeerReconciliationGrant)>),
    Stop(Box<(InboxStop, InboxStopGrant)>),
    Seal(Box<PeerSealGrant>),
}

fn private_metadata(meta: &Metadata, uid: u32) -> Result<(), Error> {
    if !meta.is_file() || meta.uid() != uid || meta.mode() & 0o077 != 0 {
        return Err(CONFIG);
    }
    Ok(())
}

struct SocketEntry {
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
