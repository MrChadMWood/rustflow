//! Exercise the trusted write-once operator binding against native SQLite.
#![cfg(target_os = "linux")]

use flow_model::{
    identity::blob_digest,
    native_dispatch_gate::SealDispatchGate,
    native_repeat::RepeatRisk,
    native_task::{Cancellation, Deployment, Invocation, InvocationId, LossPolicy, TaskCommands},
    once_recovery::{OnceRecoveryAction, OnceRecoveryRequest},
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_runtime::operator_recovery::unix_once::{
    OnceRecoveryError, OnceRecoveryResult, OnceRecoverySelection, PeerOnceRecoveryGrant,
    record_selected,
};
use flow_store::native_task::SqliteTaskStore;
use std::{
    fs,
    os::unix::{fs::DirBuilderExt, net::UnixStream},
    path::PathBuf,
};

const SPACE: &str = "once-operator";
const LEASE_MS: u32 = 60_000;

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let preferred = PathBuf::from("/tmp/opencode");
        let parent = if preferred.is_dir() {
            preferred
        } else {
            std::env::temp_dir()
        };
        for nonce in 0.. {
            let dir = parent.join(format!("rustflow-{SPACE}-{}-{nonce}", std::process::id()));
            match fs::DirBuilder::new().mode(0o700).create(&dir) {
                Ok(()) => return Self(dir),
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => (),
                Err(err) => panic!("create operator fixture: {err}"),
            }
        }
        unreachable!()
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn key(value: &str) -> StableKey {
    StableKey::new(value).unwrap()
}

fn invocation(run: &str) -> Invocation {
    Invocation {
        id: InvocationId {
            run: run.into(),
            revision: "rev".into(),
            task: "writer".into(),
        },
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"inputs"),
        output_contract: blob_digest(b"ordinary-outcome"),
        loss_policy: LossPolicy::Hold,
    }
}

fn selection_for(decision: &OnceRecoveryRequest) -> OnceRecoverySelection {
    let hold = &decision.original.summary;
    OnceRecoverySelection {
        deployment: decision.authority.clone(),
        invocation: hold.invocation.clone(),
        attempt: key(&hold.attempt),
        hold_generation: hold.generation,
        replacement: decision.replacement.clone(),
    }
}

fn exercise(non_start: bool) {
    let scratch = Scratch::new();
    let db = scratch.0.join("native.sqlite");
    let mut store = SqliteTaskStore::initialize(&db, SPACE).unwrap();
    let worker = store.register_worker("writer").unwrap();
    let original = invocation("original");
    let replacement = invocation("replacement");
    let asset = WriteScope::Asset {
        asset: key("orders"),
        partition: Some(key("today")),
    };
    let resource = WriteScope::Resource(key("export"));
    let writes = WriteSet::new(key(SPACE), &[asset.clone(), resource.clone()]).unwrap();
    store.submit_gated_once(&original, &writes).unwrap();
    store.submit_gated_once(&replacement, &writes).unwrap();
    let fence = store
        .reserve_gated_once(&original.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    if !non_start {
        assert!(store.authorize_gated_dispatch(&fence).unwrap());
    }
    assert_eq!(
        store.cancel(&original.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    let hold = store.inspect_hold(&original.id).unwrap().unwrap();
    assert_eq!(hold.writes, writes);
    let authority = store.deployment().clone();
    let action = if non_start {
        let seal = SealDispatchGate {
            authority: authority.clone(),
            hold: hold.clone(),
            actor: key("sealer"),
            reason: key("never-authorized"),
        };
        assert!(store.seal_dispatch_without_authorization(&seal).unwrap());
        OnceRecoveryAction::NonStart {
            seal: Box::new(
                store
                    .lookup_dispatch_gate_seal(&original.id)
                    .unwrap()
                    .unwrap(),
            ),
        }
    } else {
        OnceRecoveryAction::DeliberateRepeat {
            risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
        }
    };
    let decision = OnceRecoveryRequest {
        authority,
        original: hold.clone(),
        replacement: replacement.id.clone(),
        actor: key("recovery-operator"),
        reason: key("reviewed-replacement"),
        action,
    };
    let exact = || selection_for(&decision);
    let (server, _client) = UnixStream::pair().unwrap();
    let uid = rustix::process::geteuid().as_raw();
    let mut grant = PeerOnceRecoveryGrant {
        uid: uid ^ 1,
        decision: decision.clone(),
    };
    assert_eq!(
        record_selected(&server, &grant, &mut store, &exact()),
        Err(OnceRecoveryError::Denied)
    );
    grant.uid = uid;
    for wrong in [
        OnceRecoverySelection {
            deployment: Deployment {
                incarnation: "other-incarnation".into(),
                ..decision.authority.clone()
            },
            ..exact()
        },
        OnceRecoverySelection {
            invocation: invocation("different-original").id,
            ..exact()
        },
        OnceRecoverySelection {
            attempt: key("different-attempt"),
            ..exact()
        },
        OnceRecoverySelection {
            hold_generation: hold.summary.generation + 1,
            ..exact()
        },
        OnceRecoverySelection {
            replacement: invocation("different-replacement").id,
            ..exact()
        },
    ] {
        assert_eq!(
            record_selected(&server, &grant, &mut store, &wrong),
            Err(OnceRecoveryError::Denied)
        );
    }

    // All selector fields still match; the deployment-owned grant is incomplete.
    grant.decision.original.writes = WriteSet::new(key(SPACE), &[asset]).unwrap();
    assert_eq!(
        record_selected(&server, &grant, &mut store, &exact()),
        Err(OnceRecoveryError::StaleSelection)
    );
    grant.decision = decision.clone();
    if let OnceRecoveryAction::NonStart { seal } = &mut grant.decision.action {
        // Only SQLite can confirm that the evidence matches its retained seal.
        seal.actor = key("different-sealer");
        assert_eq!(
            record_selected(&server, &grant, &mut store, &exact()),
            Err(OnceRecoveryError::DecisionUnconfirmed)
        );
        grant.decision = decision.clone();
    }
    assert_eq!(store.lookup_once_recovery(&original.id).unwrap(), None);
    assert_eq!(
        store.inspect_hold(&original.id).unwrap(),
        Some(hold.clone())
    );

    assert_eq!(
        record_selected(&server, &grant, &mut store, &exact()),
        Ok(OnceRecoveryResult::Recorded)
    );
    // Replay through a new SQLite connection must find the durable audit.
    let mut reopened = SqliteTaskStore::open(&db).unwrap();
    assert_eq!(
        record_selected(&server, &grant, &mut reopened, &exact()),
        Ok(OnceRecoveryResult::Retained)
    );
    grant.decision.actor = key("different-operator");
    assert_eq!(
        record_selected(&server, &grant, &mut reopened, &exact()),
        Err(OnceRecoveryError::DecisionUnconfirmed)
    );
    assert_eq!(
        reopened.lookup_once_recovery(&original.id).unwrap(),
        Some(decision)
    );
    assert_eq!(
        reopened.lookup_once_recovery(&replacement.id).unwrap(),
        None
    );
    assert_eq!(reopened.inspect_hold(&original.id).unwrap(), Some(hold));
    assert!(
        reopened
            .reserve_gated_once(&replacement.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );

    // A resource-only invocation has no write-once guard; its claim is blocked
    // by the original hold, not by the write-once admission history.
    let overlapping = invocation("overlapping-resource");
    let overlap = WriteSet::new(key(SPACE), &[resource]).unwrap();
    reopened.submit_scoped(&overlapping, &overlap).unwrap();
    assert!(
        reopened
            .claim(&overlapping.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
}

#[test]
fn sealed_non_start_operator_grant_records_without_releasing_exclusion() {
    exercise(true);
}

#[test]
fn deliberate_repeat_operator_grant_records_without_releasing_exclusion() {
    exercise(false);
}
