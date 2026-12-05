//! Exercise the native worker command port, not a destination or a receipt
//! emulator. The format-77 store cannot be opened by the split-role operator.

use super::*;
use crate::native_task::dispatch_gate::gate;
use flow_model::{
    native_consumption::{
        GatedConsumptionCommands as Gate, ProtectedConsumptionCommands, ProtectedConsumptionIntent,
    },
    native_dispatch_gate::DispatchGate,
    native_hold::HoldReason,
    native_task::Cancellation,
};

pub(super) fn check(
    path: &Path,
    cas: &LocalArtifacts,
    root: &Invocation,
    load: Load<'_>,
    correction: &CaptureSelectionRequest<'_>,
    wrong_target: &DestinationPin,
    wrong_writes: &WriteSet,
) {
    let id = &root.id;
    let mut store = SqliteTaskStore::open_sensor_fixture(path, false).unwrap();
    assert_eq!(store.deployment(), load.deployment);
    let worker = store.register_worker("reopened-gated-worker").unwrap();
    let other = store.register_worker("other-gated-worker").unwrap();
    let operation = load.intent.operation();
    let writes = load.admission.writes();
    let recipe = store
        .recover_planned_gated_consumption(id, operation, &load.intent.scope_digest(), writes)
        .unwrap()
        .unwrap();
    assert_eq!(&recipe, load.recipe);
    let request = recipe.as_request();
    assert_eq!(request.cut, 2);
    assert_eq!(request.exact_inputs, Some(load.intent.inputs()));
    let selected = store.plan_protected_inputs(&request).unwrap();
    let exact_pin = DestinationPin::for_fixture(&selected);
    assert_eq!(&exact_pin.intent, load.intent);
    assert_eq!(&exact_pin.admission, load.admission);
    let input = &selected.batches()[0].batch.materializations[0];
    assert_eq!(
        cas.read_verified(&input.artifact, BATCH_BYTES.len() as u64, deadline())
            .unwrap(),
        BATCH_BYTES
    );

    // Replan real alternatives, not malformed commands. Even possession of
    // the corrected bytes (identical here) or a valid alternate declaration
    // does not let a worker reserve the original invocation for those pins.
    let changed = store.plan_protected_inputs(correction).unwrap();
    let corrected = DestinationPin::for_fixture(&changed);
    assert_ne!(corrected.intent.inputs(), load.intent.inputs());
    assert_eq!(
        changed.batches()[0].batch.materializations[0].artifact,
        input.artifact
    );
    assert_ne!(
        wrong_target.intent.scope_digest(),
        load.intent.scope_digest()
    );
    assert_eq!(wrong_target.intent.inputs(), load.intent.inputs());
    let wrong_operation = "unapproved-operation";
    let wrong_operation_intent =
        ProtectedConsumptionIntent::for_selection(&selected, wrong_operation).unwrap();
    let wrong_operation_declaration =
        protected_admission(&selected, wrong_operation, writes.clone()).unwrap();
    let wrong_write_declaration =
        protected_admission(&selected, operation, wrong_writes.clone()).unwrap();
    for (declaration, intent) in [
        (&corrected.admission, &corrected.intent),
        (&wrong_target.admission, &wrong_target.intent),
        (&wrong_operation_declaration, &wrong_operation_intent),
        (&wrong_write_declaration, load.intent),
    ] {
        assert!(matches!(
            Gate::reserve_gated_consumption(&mut store, id, &worker, 60_000, declaration, intent),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert_eq!(counts(&store, id), (1, 1, 1, 0));
        assert!(store.inspect_hold(id).unwrap().is_none());
        assert_eq!(store.list_holds(None, 10).unwrap().scanned, 0);
    }
    assert!(store.claim(id, &worker, 60_000).unwrap().is_none());
    assert!(
        store
            .claim_consumption(id, &worker, 60_000, load.admission, load.intent)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store.ready_planned_gated(None, 1).unwrap().ready,
        std::slice::from_ref(id)
    );

    // The same native port used by dispatch_gated returns the real committed
    // fence. Reservation is not authorization; a crossed worker may not
    // advance the gate. Stop at authorization, before any destination call.
    let reserve = |store: &mut SqliteTaskStore, worker: &str| {
        Gate::reserve_gated_consumption(store, id, worker, 60_000, load.admission, load.intent)
            .unwrap()
    };
    let fence = reserve(&mut store, &worker).expect("original gated reservation");
    assert_eq!(&fence.invocation, id);
    assert_eq!(&fence.deployment, load.deployment);
    assert_eq!(fence.worker_incarnation, worker);
    assert_eq!(fence.epoch, 1);
    assert_eq!(
        gate(&store.conn, &fence.attempt).unwrap(),
        Some(DispatchGate::Reserved)
    );
    let crossed = Fence {
        worker_incarnation: other.clone(),
        ..fence.clone()
    };
    assert!(matches!(
        Gate::authorize_gated_dispatch(&mut store, &crossed),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(
        gate(&store.conn, &fence.attempt).unwrap(),
        Some(DispatchGate::Reserved)
    );
    assert!(Gate::authorize_gated_dispatch(&mut store, &fence).unwrap());
    drop(store);

    // Restart cannot regenerate the grant or claim a new attempt. With no
    // authentic destination/receipt handoff, cancellation retains exclusion.
    let mut store = SqliteTaskStore::open_sensor_fixture(path, false).unwrap();
    assert!(!Gate::authorize_gated_dispatch(&mut store, &fence).unwrap());
    assert!(reserve(&mut store, &other).is_none());
    assert_eq!(store.cancel(id).unwrap(), Cancellation::HeldForRecovery);
    drop(store);

    let reader = SqliteTaskStore::open_sensor_fixture(path, true).unwrap();
    assert_eq!(
        gate(&reader.conn, &fence.attempt).unwrap(),
        Some(DispatchGate::Authorized)
    );
    assert_eq!(counts(&reader, id), (1, 1, 1, 1));
    let held = reader.inspect_held_consumption(id).unwrap().unwrap();
    assert_eq!(&held.intent, load.intent);
    assert_eq!(&held.hold.writes, writes);
    assert_eq!(&held.hold.summary.invocation, id);
    assert_eq!(held.hold.summary.attempt, fence.attempt);
    assert_eq!(held.hold.summary.epoch, fence.epoch);
    assert_eq!(
        held.hold.summary.reason,
        HoldReason::CancelledAfterAdmission
    );
    assert_eq!(
        reader.list_holds(None, 10).unwrap().holds,
        std::slice::from_ref(&held.hold.summary)
    );
    assert!(
        reader
            .ready_planned_gated(None, 1)
            .unwrap()
            .ready
            .is_empty()
    );
    assert!(reader.ready(None, 1).unwrap().ready.is_empty());
    assert!(
        reader
            .lookup_consumption_reconciliation(id)
            .unwrap()
            .is_none()
    );
    let accepted: bool = reader
        .conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM accepted WHERE run = ?1)",
            [&id.run],
            |row| row.get(0),
        )
        .unwrap();
    assert!(!accepted);
    assert_eq!(reader.checkpoint(SOURCE).unwrap().revision, 3);
    for intent in [load.intent, &corrected.intent, &wrong_target.intent] {
        for input in intent.inputs() {
            assert_eq!(reader.consumed_input(intent.scope(), input).unwrap(), None);
        }
    }
    drop(reader);

    let mut store = SqliteTaskStore::open_sensor_fixture(path, false).unwrap();
    assert!(reserve(&mut store, &other).is_none());
    assert!(store.claim(id, &other, 60_000).unwrap().is_none());
    assert_eq!(store.inspect_held_consumption(id).unwrap(), Some(held));
    assert_eq!(counts(&store, id), (1, 1, 1, 1));
    println!(
        "SENSOR_GATED_WORKER run={} attempt={} epoch={} gate=authorized roots=1 attempts=1 hold=retained destination_calls=0",
        id.run, fence.attempt, fence.epoch,
    );
}
