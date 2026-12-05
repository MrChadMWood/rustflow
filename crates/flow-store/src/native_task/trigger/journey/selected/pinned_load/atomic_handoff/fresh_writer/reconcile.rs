//! Bounded reconciliation supervisor for one disposable mapped target.
use super::*;
use flow_model::{
    native_consumption::{
        ConsumptionReconciliationRecord, ReconcileConsumption, ReconciledConsumption,
    },
    native_hold::HoldReason,
};
use protected_consumption::{DestinationReconciliation, reconcile_held};
use rustix::{
    fs::{StatVfsMountFlags, statvfs},
    mount::{MountFlags, UnmountFlags, mount_bind, mount_remount, unmount},
};
use std::time::{Duration, Instant};

const OPERATOR: u32 = 3;
const ACTOR: &str = "checked-sensor-fixture-operator";
const REFUSED: flow_model::Error = flow_model::Error("FIXTURE_FINALITY_UNVERIFIED");

pub(super) struct TerminalTarget<'a> {
    directory: &'a Path,
    target: &'a Path,
    device: u64,
    inode: u64,
    digest: String,
}

impl<'a> TerminalTarget<'a> {
    // Only after the successful one-shot child has exited, its grant has
    // been consumed, and the owner endpoint and writer provision are gone.
    pub(super) fn seal(target: &'a Path, original: &fs::Metadata) -> Self {
        let directory = target.parent().unwrap();
        let sealed = Self {
            directory,
            target,
            device: original.dev(),
            inode: original.ino(),
            digest: blob_digest(&fs::read(target).unwrap()),
        };
        // Keep the genuine reader's UID/metadata binding unchanged. There
        // are no other mounts or opened target handles in the fixture, and
        // the non-owner roles cannot remount or reach a writable alias.
        mount_bind(directory, directory).unwrap();
        mount_remount(directory, MountFlags::BIND | MountFlags::RDONLY, "").unwrap();
        assert!(sealed.is_sealed());
        sealed
    }

    fn is_sealed(&self) -> bool {
        fs::symlink_metadata(self.target)
            .is_ok_and(|m| m.is_file() && m.dev() == self.device && m.ino() == self.inode)
            && statvfs(self.directory).is_ok_and(|s| s.f_flag.contains(StatVfsMountFlags::RDONLY))
            && fs::read(self.target).is_ok_and(|bytes| blob_digest(&bytes) == self.digest)
    }
}

impl Drop for TerminalTarget<'_> {
    fn drop(&mut self) {
        unmount(self.directory, UnmountFlags::empty()).unwrap();
    }
}

pub(super) fn await_held(store: &mut SqliteTaskStore, id: &InvocationId) {
    let limit = Instant::now() + Duration::from_secs(20);
    loop {
        match store.recover_expired(id).unwrap() {
            Recovery::Held => return,
            Recovery::NotExpired if Instant::now() < limit => {
                std::thread::sleep(Duration::from_millis(25));
            }
            other => panic!("original attempt did not become held: {other:?}"),
        }
    }
}

struct Verifier<'a, F> {
    target: Option<&'a TerminalTarget<'a>>,
    peer: &'a ReceiptPeer<'a>,
    original: &'a ConsumptionConfirmation,
    after_verified: Option<F>,
}

impl<F: FnOnce()> DestinationReconciliation for Verifier<'_, F> {
    fn verify_final_outcome(
        &mut self,
        request: &ReconcileConsumption,
    ) -> std::result::Result<(), flow_model::Error> {
        let target = self.target.ok_or(REFUSED)?;
        if &request.confirmation != self.original
            || self.original.changed_rows() != 0
            || !target.is_sealed()
            || self.peer.read().as_ref() != Some(self.original)
            || !target.is_sealed()
        {
            return Err(REFUSED);
        }
        self.after_verified.take().unwrap()();
        Ok(())
    }
}

// A different UID from both destination roles. The authenticated operator
// endorses only a digest, not an actor, path, receipt or mutable native handle.
#[test]
#[ignore = "operator subprocess of the private mapped sensor reconciliation fixture"]
fn operator_process() {
    assert_eq!(
        fs::read_to_string("/merge-fixture").unwrap(),
        "sensor fresh writer\n"
    );
    let socket = std::env::var_os("SENSOR_RECONCILE_SOCKET").unwrap();
    let mut stream = UnixStream::connect(socket).unwrap();
    let peer = socket_peercred(&stream).unwrap();
    assert_eq!(peer.uid.as_raw(), OWNER);
    assert_eq!(Some(peer.pid), rustix::process::getppid());
    stream
        .write_all(
            std::env::var("SENSOR_RECONCILE_DECISION")
                .unwrap()
                .as_bytes(),
        )
        .unwrap();
    stream.shutdown(Shutdown::Write).unwrap();
}

struct Operator<'a> {
    db: &'a Path,
    socket: &'a Path,
    listener: std::os::unix::net::UnixListener,
    pin: &'a SensorHeldPin<'a>,
}

impl Operator<'_> {
    fn settle(
        &self,
        store: &mut SqliteTaskStore,
        destination: &mut impl DestinationReconciliation,
        uid: u32,
        approved: &ReconcileConsumption,
        offered: &ReconcileConsumption,
    ) -> Result<ReconciledConsumption> {
        if !self.authenticate(uid, approved, offered) {
            return Err(Rejection::Invalid.into());
        }
        reconcile_held(store, destination, offered, |candidate| {
            candidate == approved && check_sensor_held_pin(self.db, self.pin).is_ok()
        })
    }

    fn authenticate(
        &self,
        uid: u32,
        approved: &ReconcileConsumption,
        offered: &ReconcileConsumption,
    ) -> bool {
        assert_eq!(approved.actor.as_str(), ACTOR);
        let digest = |decision: &ReconcileConsumption| {
            blob_digest(
                &serde_json::to_vec(&(
                    "rustflow/private-sensor-reconcile-fixture/v1",
                    &self.pin.invocation.definition,
                    self.pin.required_pass,
                    decision.audit_digest(0), // wire commitment, not the persisted audit
                ))
                .unwrap(),
            )
        };
        let (_, module) = module_path!().split_once("::").unwrap();
        let mut process = Command::new(std::env::current_exe().unwrap())
            .uid(uid)
            .gid(GROUP)
            .args([
                "--ignored",
                "--exact",
                &format!("{module}::operator_process"),
            ])
            .env("SENSOR_RECONCILE_SOCKET", self.socket)
            .env("SENSOR_RECONCILE_DECISION", digest(offered))
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let mut stream = accept(&self.listener);
        let creds = socket_peercred(&stream).unwrap();
        let mut raw = Vec::new();
        (&mut stream).take(72).read_to_end(&mut raw).unwrap();
        assert!(process.wait().unwrap().success());
        creds.uid.as_raw() == OPERATOR
            && creds.pid.as_raw_pid() as u32 == process.id()
            && approved == offered
            && raw == digest(approved).as_bytes()
    }
}

fn totals(store: &SqliteTaskStore) -> (i64, i64, i64, i64) {
    store
        .conn
        .query_row(
            "SELECT (SELECT count(*) FROM accepted),
                (SELECT count(*) FROM consumption_reconciliation),
                (SELECT count(*) FROM consumed_input),
                (SELECT count(*) FROM outcome_outbox)",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap()
}

struct NoPeer;

impl DestinationReconciliation for NoPeer {
    fn verify_final_outcome(
        &mut self,
        _: &ReconcileConsumption,
    ) -> std::result::Result<(), flow_model::Error> {
        panic!("request must not contact the destination")
    }
}

pub(super) fn check(
    path: &Path,
    pin: &SensorHeldPin<'_>,
    fence: &Fence,
    terminal: &TerminalTarget<'_>,
    peer: &ReceiptPeer<'_>,
    socket: &Path,
    confirmation: ConsumptionConfirmation,
) -> ConsumptionReconciliationRecord {
    endpoint_dir(socket, OWNER);
    let operator = Operator {
        db: path,
        socket,
        listener: bind(socket),
        pin,
    };
    let id = &pin.invocation.id;
    let key = |s| StableKey::new(s).unwrap();
    let mut store = SqliteTaskStore::open_sensor_fixture(path, false).unwrap();
    let before = totals(&store);
    let source = pin.recipe.as_request().source;
    let checkpoint = store.checkpoint(source).unwrap();
    let mut request = ReconcileConsumption {
        authority: pin.deployment.clone(),
        held: store.inspect_held_consumption(id).unwrap().unwrap(),
        actor: key(ACTOR),
        reason: key("terminal-original-sensor-noop"),
        commit: key("reconciled-original-sensor-noop"),
        confirmation,
    };
    assert_eq!(
        request.held.hold.summary.reason,
        HoldReason::PriorDispatchUnresolved
    );
    let mut wrong_actor = request.clone();
    wrong_actor.actor = key("different-actor");
    let mut wrong_scope = request.clone();
    wrong_scope.held.hold.writes = WriteSet::new(
        pin.writes.namespace().clone(),
        &[WriteScope::Resource(key("different-resource"))],
    )
    .unwrap();
    let mut wrong_operation = request.clone();
    let selected = store
        .plan_protected_inputs(&pin.recipe.as_request())
        .unwrap();
    wrong_operation.held.intent =
        ProtectedConsumptionIntent::for_selection(&selected, "different-operation").unwrap();
    wrong_operation.confirmation = ConsumptionConfirmation::for_intent(
        &wrong_operation.held.intent,
        request.confirmation.receipt_digest(),
        0,
    )
    .unwrap();
    let mut wrong_receipt = request.clone();
    wrong_receipt.confirmation = ConsumptionConfirmation::for_intent(
        pin.intent,
        &blob_digest(b"different receipt, same intent and row count"),
        0,
    )
    .unwrap();
    let mut wrong_attempt = request.clone();
    wrong_attempt.held.hold.summary.attempt = "different-attempt".into();
    let mut wrong_generation = request.clone();
    wrong_generation.held.hold.summary.generation += 1;
    let mut altered = request.clone();
    altered.commit = key("different-commit");
    // Keep these structurally valid: the refusal must be about the exact
    // authority/evidence, not a parser rejecting an ill-formed envelope.
    let changed = [
        wrong_actor,
        wrong_scope,
        wrong_operation,
        wrong_receipt,
        wrong_attempt,
        wrong_generation,
        altered,
    ];
    let refused = |result| {
        assert!(matches!(
            result,
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
    };
    for uid in [WRITER, RECEIPT] {
        refused(operator.settle(&mut store, &mut NoPeer, uid, &request, &request));
    }
    for candidate in &changed {
        assert!(candidate.is_valid());
        refused(operator.settle(&mut store, &mut NoPeer, OPERATOR, &request, candidate));
    }
    // Even a genuine receipt from the exact authorized operator is not
    // enough without the terminal target witness.
    let mut receipt_only = Verifier {
        target: None,
        peer,
        original: &request.confirmation,
        after_verified: Some(|| panic!("receipt alone does not prove finality")),
    };
    refused(operator.settle(&mut store, &mut receipt_only, OPERATOR, &request, &request));
    assert_eq!(totals(&store), before);
    assert_eq!(
        store.inspect_held_consumption(id).unwrap().as_ref(),
        Some(&request.held)
    );

    // Native preflight passes on the exact held snapshot. After external
    // verification a real cancellation on a second handle wins; the
    // transactional comparison must refuse the now-stale in-flight request.
    let mut canceller = SqliteTaskStore::open_sensor_fixture(path, false).unwrap();
    let mut raced = Verifier {
        target: Some(terminal),
        peer,
        original: &request.confirmation,
        after_verified: Some(|| {
            assert_eq!(canceller.cancel(id).unwrap(), Cancellation::HeldForRecovery)
        }),
    };
    assert!(matches!(
        operator.settle(&mut store, &mut raced, OPERATOR, &request, &request),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(
        raced.after_verified.is_none(),
        "must race after genuine verification"
    );
    drop(canceller);
    assert_eq!(totals(&store), before);
    assert!(store.lookup(request.commit.as_str()).unwrap().is_none());
    let stale = request.clone();
    request.held.hold.summary.reason = HoldReason::CancelledAfterAdmission;
    assert_eq!(
        store.inspect_held_consumption(id).unwrap().as_ref(),
        Some(&request.held)
    );
    refused(operator.settle(&mut store, &mut NoPeer, OPERATOR, &request, &stale));

    // The owner checks the original Definition, recipe and PASS again; the
    // only authorized change is the native cancellation reason above.
    let mut verifier = Verifier {
        target: Some(terminal),
        peer,
        original: &request.confirmation,
        after_verified: Some(|| ()),
    };
    let accepted = operator
        .settle(&mut store, &mut verifier, OPERATOR, &request, &request)
        .unwrap();
    assert!(verifier.after_verified.is_none());
    assert!(accepted.resolution_generation > pin.hold_generation);
    let completion = &accepted.receipt.completion;
    assert_eq!(&completion.fence, fence);
    assert_eq!(completion.status, OutcomeStatus::Succeeded);
    assert_eq!(completion.outcome, request.confirmation.outcome_digest());
    assert_eq!(completion.commit, request.commit.as_str());
    drop(store);

    let mut reopened = SqliteTaskStore::open_sensor_fixture(path, false).unwrap();
    // Re-authenticate even though the native fast path skips the callback.
    refused(operator.settle(&mut reopened, &mut NoPeer, WRITER, &request, &request));
    assert_eq!(
        operator
            .settle(&mut reopened, &mut NoPeer, OPERATOR, &request, &request)
            .unwrap(),
        accepted
    );
    for candidate in changed.iter().chain([&stale]) {
        refused(operator.settle(&mut reopened, &mut NoPeer, OPERATOR, &request, candidate));
        // Also check that the native audit itself cannot mistake a changed
        // operand for exact replay, even if called by a trusted entry.
        assert!(matches!(
            reconcile_held(&mut reopened, &mut NoPeer, candidate, |_| panic!(
                "not a live hold"
            )),
            Err(CommandError::Rejected(
                Rejection::Conflict | Rejection::Stale
            ))
        ));
    }
    assert_eq!(reopened.inspect_held_consumption(id).unwrap(), None);
    assert_eq!(reopened.cancel(id).unwrap(), Cancellation::AlreadyAccepted);
    let admission =
        protected_admission(&selected, pin.intent.operation(), pin.writes.clone()).unwrap();
    assert!(
        reopened
            .reserve_gated_consumption(
                id,
                &fence.worker_incarnation,
                LEASE,
                &admission,
                pin.intent,
            )
            .unwrap()
            .is_none()
    );
    assert_eq!(
        reopened.lookup(&completion.commit).unwrap(),
        Some(accepted.receipt.clone())
    );
    let record = ConsumptionReconciliationRecord::from_retained(request.clone(), accepted.clone());
    assert_eq!(
        reopened
            .lookup_consumption_reconciliation(id)
            .unwrap()
            .as_ref(),
        Some(&record)
    );
    assert_eq!(request.confirmation.applied().len(), 1);
    assert_eq!(
        reopened
            .consumed_input(pin.intent.scope(), &pin.intent.inputs()[0])
            .unwrap()
            .as_deref(),
        Some(completion.commit.as_str())
    );
    assert!(
        reopened
            .materializations(&completion.commit)
            .unwrap()
            .is_empty()
    );
    assert_eq!(reopened.checkpoint(source).unwrap(), checkpoint);
    assert_eq!(counts(&reopened, id), (1, 1, 1, 1));
    assert_eq!(
        totals(&reopened),
        (before.0 + 1, before.1 + 1, before.2 + 1, before.3 + 1)
    );
    // Byte-identical to the original post-commit target, whose probe and
    // receipt counts were checked immediately after writer exit.
    assert!(terminal.is_sealed());
    println!(
        "SENSOR_ORIGINAL_RECONCILED actor={ACTOR} operator_uid={OPERATOR} attempt={} hold_generation={} resolution_generation={} commit={} receipt={} exact_replay=true cancellation_race=stale applied=1 destination_writes=1 changed_rows=0 consumed=1 outbox=1 materializations=0",
        fence.attempt,
        pin.hold_generation,
        accepted.resolution_generation,
        completion.commit,
        request.confirmation.receipt_digest(),
    );
    record
}
