//! Installed process-loss probes. GDB stops the unmodified private binary at
//! native symbol entry. No recovery/fault switch in any installed executable.
use super::*;
use flow_model::{
    native_hold::HoldReason,
    native_task::{Invocation, LossPolicy, Recovery},
    native_trigger::TriggerEvaluation,
};
use flow_store::{
    native_task::CatalogRecoveryHold,
    schedule_wake::{BatchOperands, CallerCommandFiles},
};

#[derive(Clone, Copy)]
pub(super) enum Boundary {
    BeforeReserve,
    AfterReserve,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum State {
    Unadmitted,
    Queued,
    Claimed,
    Held,
}

#[test]
#[ignore = "requires exact wheel and typed provisioner, GDB, and Linux user namespaces"]
fn wheel_timer_preserves_original_typed_queued_root_after_process_loss() {
    exercise_installed_batch(Followup::Interrupt(Boundary::BeforeReserve));
}

#[test]
#[ignore = "requires exact wheel and typed provisioner, GDB, and Linux user namespaces"]
fn wheel_timer_refuses_prior_typed_reservation_after_process_loss() {
    exercise_installed_batch(Followup::Interrupt(Boundary::AfterReserve));
}

pub(super) fn kill_at(boundary: Boundary, provisioner: &Path, binding: &Path) {
    let symbol = match boundary {
        // The original typed admission has returned Admitted. This stops
        // before even registering a worker, let alone reserving a scope.
        Boundary::BeforeReserve => {
            "<flow_store::native_task::SqliteTaskStore as flow_model::native_task::TaskCommands>::register_worker"
        }
        // The control's original attempt and scope reservation are already
        // committed. Completion has not entered its native function.
        Boundary::AfterReserve => {
            "<flow_store::native_task::SqliteTaskStore>::complete_local_capture_batch"
        }
    };
    let out = Command::new("timeout")
        .args(["--kill-after=2s", "30s", "gdb", "--batch", "-nx", "-nh"])
        .args(["-iex", "set auto-load off"])
        .args(["-iex", "set debuginfod enabled off"])
        .args(["-ex", "set disable-randomization off"])
        .args(["-ex", "set startup-with-shell off"])
        .args(["-ex", &format!("break *'{symbol}'")])
        .args(["-ex", "run", "-ex", "signal SIGKILL", "--args"])
        .arg(provisioner)
        .arg("accept")
        .arg(binding)
        .current_dir(binding.parent().unwrap())
        .env("LC_ALL", "C")
        .env_remove("RUSTFLOW_SCHEDULED_BATCH_OWNER_UID")
        .output()
        .unwrap();
    let stdout = String::from_utf8(out.stdout).unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success()
            && stdout
                .lines()
                .any(|s| s.starts_with("Breakpoint 1, ") && s.contains(symbol))
            && stdout.contains("Program terminated with signal SIGKILL")
            && !stdout.contains(r#""receipt":"#)
            && !stderr.contains("flow-scheduled-batch-provisioner:"),
        "{}\n{stdout}\n{stderr}",
        out.status
    );
}

pub(super) struct Pins<'a> {
    pub(super) db: &'a Path,
    pub(super) handoff: &'a Path,
    pub(super) schedule: &'a DailyCivilSchedule<'a>,
    pub(super) evaluation: &'a TriggerEvaluation,
    pub(super) expected: &'a Invocation,
    pub(super) deployment: &'a Deployment,
    pub(super) operands: BatchOperands<'a>,
}

impl Pins<'_> {
    pub(super) fn check(&self, state: State) {
        // The only writer process is stopped. Every reopen starts from the
        // harness's independent pins, never from the inferior's stdout/ID.
        let reader = SqliteTaskStore::open_read_only(self.db).unwrap();
        assert_eq!(reader.deployment(), self.deployment);
        let id = &self.expected.id;
        assert_eq!(self.expected.loss_policy, LossPolicy::Hold);
        let mut charge = |_| Ok(());
        let files = CallerCommandFiles::open(self.handoff).unwrap();
        let occurrence = files
            .retained_batch_occurrence(
                &reader,
                self.schedule,
                &self.evaluation.id,
                DAY,
                KEY,
                &mut charge,
            )
            .unwrap();
        let root = occurrence
            .resolve(&reader, self.schedule, &self.operands)
            .unwrap();
        let point = reader.read_catalog_invocation(id).unwrap();
        let ready = reader.ready(None, 2).unwrap().ready;
        let reservations = reader.list_holds(None, 2).unwrap();
        assert!(reservations.next.is_none());
        let run = reader.lookup_trigger_run("daily", KEY).unwrap();
        let pending = reader
            .pending_daily_schedule_occurrences(self.schedule, 0, 2, &mut charge)
            .unwrap();
        assert_eq!(
            reader
                .lookup_trigger_evaluation("daily", &self.evaluation.id)
                .unwrap()
                .as_ref(),
            Some(self.evaluation)
        );
        assert_eq!(reader.trigger_cursor("daily").unwrap().revision, 1);
        assert_eq!(
            reader.checkpoint(STREAM).unwrap(),
            *self.operands.predecessor
        );
        assert!(reader.pending_outcomes(2).unwrap().is_empty());
        assert!(
            reader
                .capture_batches(STREAM, 0, 0, 2)
                .unwrap()
                .batches
                .is_empty()
        );
        if state == State::Unadmitted {
            assert!(root.is_none() && point.is_none() && run.is_none() && ready.is_empty());
            let [pending] = pending.occurrences.as_slice() else {
                panic!("expected only the retained pending tick");
            };
            assert_eq!(pending.evaluation_id, self.evaluation.id);
            assert_eq!(pending.request, self.evaluation.requests[0]);
            assert_eq!(reservations.scanned, 0);
            assert!(reservations.holds.is_empty());
            return;
        }
        assert_eq!(root.as_ref(), Some(id));
        assert_eq!(run.unwrap().id, id.run);
        assert!(pending.occurrences.is_empty());
        let point = point.unwrap();
        assert_eq!(point.invocation, *id);
        assert!(point.accepted.is_none());
        match state {
            State::Queued => {
                // The exact typed root has Hold policy and a declared scope:
                // a prior claim reserves that scope and cannot requeue it.
                assert_eq!(ready.as_slice(), std::slice::from_ref(id));
                assert_eq!(reservations.scanned, 0);
                assert!(reservations.holds.is_empty() && point.recovery_hold.is_none());
            }
            State::Claimed => {
                // Fresh singleton fixture. The catalog reader validates the
                // active reservation/attempt parity; a scanned reservation
                // that is not a hold is NOT the same as an unclaimed task.
                assert!(ready.is_empty());
                assert_eq!(reservations.scanned, 1);
                assert!(reservations.holds.is_empty() && point.recovery_hold.is_none());
            }
            State::Held => {
                assert!(ready.is_empty());
                assert_eq!(reservations.scanned, 1);
                let Some(CatalogRecoveryHold::Scoped(hold)) = point.recovery_hold else {
                    panic!("no native scoped hold on original root");
                };
                assert_eq!(hold.summary.invocation, *id);
                assert_eq!(hold.summary.epoch, 1);
                assert_eq!(hold.summary.reason, HoldReason::PriorDispatchUnresolved);
                assert_eq!(
                    hold.writes,
                    self.operands
                        .outputs
                        .writes(&self.deployment.namespace)
                        .unwrap()
                );
                assert_eq!(
                    reservations.holds.as_slice(),
                    std::slice::from_ref(&hold.summary)
                );
                assert_eq!(reader.inspect_hold(id).unwrap().as_ref(), Some(&hold));
            }
            State::Unadmitted => unreachable!(),
        }
    }

    /// Fixture setup only: after a genuine expired dispatch and known process
    /// death, persist the existing native loss disposition. Never re-claim.
    pub(super) fn settle_expiry_as_hold(&self) {
        let id = &self.expected.id;
        let reader = SqliteTaskStore::open_read_only(self.db).unwrap();
        let deadline = Instant::now() + Duration::from_secs(45);
        loop {
            let expired = reader.expired(2).unwrap();
            if !expired.is_empty() {
                assert_eq!(expired.as_slice(), std::slice::from_ref(id));
                break;
            }
            assert!(Instant::now() < deadline, "original lease did not expire");
            std::thread::sleep(Duration::from_millis(100));
        }
        drop(reader);
        let mut store = SqliteTaskStore::open(self.db).unwrap();
        assert_eq!(store.recover_expired(id).unwrap(), Recovery::Held);
    }
}
