//! Join the native typed timer producer and independently issued sensor
//! selection on one fresh store, optionally through mapped reconciliation.

use super::*;
use crate::native_task::{
    CatalogCaptureWindowCheckSelection, CatalogCaptureWindowSelection, CatalogConsumptionEvidence,
    CatalogConsumptionSelection, CatalogExactCheckSelection, FORMAT_VERSION, Fence, InvocationId,
    LossPolicy, read_invocation,
    trigger::{
        journey::selected::pinned_load::atomic_handoff::{exact_version, fresh_writer},
        sensor_fixture::{
            gated_root::Load,
            selection::{ObservationWindow, SelectedEvaluator, SelectionInput, authority},
        },
    },
};
use flow_core::capture_order::InitialBoundary;
use flow_model::{
    check::Verdict,
    native_consumption::{
        ConsumptionReconciliationHistory, ProtectedConsumptionHistory, ProtectedConsumptionIntent,
        protected_admission,
    },
    native_selection::{CaptureSelection, CaptureSelectionRequest, ExactCaptureRequest},
    protected_admission::{StableKey, WriteScope},
};
use std::{collections::BTreeMap, num::NonZeroU64};

const SENSOR: &str = "select-scheduled-orders";
const POLL: &str = "select-orders-original";
const SENSOR_COMMIT: &str = "select-orders-receipt";
const SENSOR_CURSOR: &[u8] = b"selected-original-orders";
const CORRECTION: &str = "corrected-orders";

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(10)
}

fn load_operands(
    selection: &CaptureSelection,
    writes: &WriteSet,
) -> (
    ProtectedConsumptionIntent,
    flow_model::protected_admission::ProtectedAdmission,
) {
    let [batch] = selection.batches() else {
        panic!("expected a bounded single-batch selection");
    };
    let [member] = batch.batch.materializations.as_slice() else {
        panic!("expected a single materialization");
    };
    let operation = selection.scope().application_digest(&member.id).unwrap();
    (
        ProtectedConsumptionIntent::for_selection(selection, &operation).unwrap(),
        protected_admission(selection, &operation, writes.clone()).unwrap(),
    )
}

fn offer(
    cas: &LocalArtifacts,
    fence: &Fence,
    request: &TriggerRequest,
) -> (Completion, ResultBundle) {
    let bytes = serde_json::to_vec(&serde_json::json!({
        "format": "sensor-evaluation-v1",
        "next_cursor": SENSOR_CURSOR,
        "requests": [{"key": request.key, "catalog_cut": request.catalog_cut().unwrap().unwrap()}]
    }))
    .unwrap();
    let reference = cas
        .install(bytes.as_slice(), MAX_BYTES, deadline())
        .unwrap();
    let bundle = ResultBundle::new(
        NS,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(reference)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let completion = Completion {
        fence: fence.clone(),
        commit: SENSOR_COMMIT.into(),
        status: bundle.status(),
        outcome: bundle.outcome_digest(),
    };
    (completion, bundle)
}

#[test]
fn fresh_format77_timer_capture_admits_only_original_sensor_root() {
    exercise(false);
}

#[test]
#[ignore = "run with the mapped orders_merge_split_roles launcher in sensor-timer-reconcile mode"]
fn fresh_format77_timer_capture_reconciles_original_checked_load() {
    assert_eq!(rustix::process::geteuid().as_raw(), 0);
    assert_eq!(
        fs::read_to_string("/merge-fixture").unwrap(),
        "sensor fresh writer\n"
    );
    assert!(std::env::var_os("RUSTFLOW_TEST_SENSOR_RECONCILE").is_some());
    exercise(true);
}

fn exercise(reconcile: bool) {
    assert_eq!(FORMAT_VERSION, 70);
    let scratch = Scratch::new("fresh-capture-sensor");
    let path = scratch.path().join("native.sqlite");
    let mut store = SqliteTaskStore::initialize_sensor_fixture(&path, NS).unwrap();
    assert_eq!(
        store
            .conn
            .pragma_query_value(None, "user_version", |row| row.get::<_, i32>(0))
            .unwrap(),
        77
    );
    let cas = LocalArtifacts::initialize(scratch.path(), NS).unwrap();
    let deployment = store.deployment().clone();
    let predecessor = store.checkpoint(SOURCE).unwrap();
    assert_eq!(predecessor, Checkpoint::default());
    let capture_pin = capture(SAMPLE);
    let output_pin = MaterializedOutputContract::new(vec![slot()]).unwrap();
    let expected_bundle = bundle(ROWS);
    let binding = Binding {
        deployment: &deployment,
        predecessor: &predecessor,
        capture: &capture_pin,
        outputs: &output_pin,
        bundle: &expected_bundle,
    };
    let run = trigger_run_id(NS, TRIGGER, KEY).unwrap();
    let timer_cut = CatalogTaskCut {
        task: TASK.into(),
        definition: blob_digest(PRIVATE_BATCH_DEFINITION),
        inputs: binding.input_pin(&run, TASK).unwrap(),
        output_contract: output_pin.digest(),
    };
    let timer_root = timer_cut.invocation(&run).unwrap();
    let calendar = calendar();
    let schedule = DailyCivilSchedule::new(
        TRIGGER,
        flow_core::schedule::DailyCivilSpec {
            first_day: 1,
            last_day: 1,
            second_of_day: 0,
            max_lateness_seconds: 60,
        },
        &calendar,
        &timer_cut,
        LIMITS,
        &mut |_| Ok(()),
    )
    .unwrap();
    store.publish_catalog_task_cut(&timer_cut).unwrap();
    store.register_daily_schedule(&schedule).unwrap();
    let cursor = store.trigger_cursor(TRIGGER).unwrap();
    let ScheduleWake::Prepared(page) = schedule
        .prepare(&cursor, 86_400, 1, &mut |_| Ok(()))
        .unwrap()
    else {
        panic!("expected one due tick");
    };
    let wake = prepare_wake(
        &deployment,
        &schedule,
        WakeInput {
            original_cursor: &cursor,
            observed_utc: 86_400,
            page_days: 1,
            evaluation_id: Some(&page.evaluation.id),
        },
        &mut |_| Ok(()),
    )
    .unwrap();
    let WakeProgress::Discovery {
        selected: Some(command),
        ..
    } = wake
        .wake(&mut store, &schedule, 0, 2, &mut |_| Ok(()))
        .unwrap()
    else {
        panic!("expected the original retained timer occurrence");
    };
    let occurrence = command.occurrence();
    assert_eq!(occurrence.request.key, KEY);
    let typed = OccurrenceRoot::Batch {
        binding: &binding,
        allow_replay: false,
    };
    assert_eq!(
        store
            .admit_occurrence(
                &schedule,
                &occurrence.evaluation_id,
                KEY,
                typed,
                &mut |_| Ok(())
            )
            .unwrap(),
        ScheduleAdmission::Admitted(timer_root.id.clone())
    );
    let timer_cursor = store.trigger_cursor(TRIGGER).unwrap();
    assert_eq!(timer_cursor.revision, 1);
    assert_eq!(store.checkpoint(SOURCE).unwrap(), predecessor);
    assert_eq!(
        store.trigger_cursor(SENSOR).unwrap(),
        TriggerCursor::default()
    );

    let source = scratch.path().join("sample-orders.json");
    fs::write(&source, SAMPLE).unwrap();
    let (observed_capture, rows) = observe(&source);
    let observed_bundle = bundle(&rows);
    let observed = Binding {
        capture: &observed_capture,
        bundle: &observed_bundle,
        ..binding
    };
    let capture_worker = store.register_worker("timer-capture-fixture").unwrap();
    let claim = store
        .claim(&timer_root.id, &capture_worker, 60_000)
        .unwrap()
        .unwrap();
    let completion =
        checked_completion(&binding, &observed, &timer_root, &capture_worker, &claim).unwrap();
    let artifact = cas.install(rows.as_slice(), MAX_BYTES, deadline()).unwrap();
    assert_eq!(observed_bundle.artifacts().next(), Some(&artifact));
    let receipt = store
        .complete_local_capture_batch(
            &completion,
            &observed_bundle,
            &observed_capture,
            &cas,
            MAX_BYTES,
            deadline(),
        )
        .unwrap();
    let source_head = Checkpoint {
        revision: 1,
        cursor: Some(capture_pin.next_cursor.clone()),
    };
    assert_eq!(store.checkpoint(SOURCE).unwrap(), source_head);
    assert_eq!(store.trigger_cursor(TRIGGER).unwrap(), timer_cursor);
    drop(store);

    let mut store = SqliteTaskStore::open_sensor_fixture(&path, false).unwrap();
    let assert_original = |store: &SqliteTaskStore| {
        assert_eq!(store.deployment(), &deployment);
        assert_eq!(
            store
                .lookup_occurrence_admission(&schedule, occurrence, typed)
                .unwrap(),
            Some(timer_root.id.clone())
        );
        let accepted = store.read_accepted_catalog_run(&run, &[]).unwrap();
        let [task] = accepted.tasks.as_slice() else {
            panic!("expected one timer task")
        };
        assert_eq!(task.attempts.len(), 1);
        assert_eq!(task.receipt, receipt);
        assert_eq!(
            store.lookup(&completion.commit).unwrap(),
            Some(receipt.clone())
        );
        assert_eq!(
            store.lookup_bundle(&completion.commit).unwrap(),
            Some(observed_bundle.clone())
        );
    };
    assert_original(&store);
    assert_eq!(store.checkpoint(SOURCE).unwrap(), source_head);
    let members = store.materializations(&completion.commit).unwrap();
    let [original] = members.as_slice() else {
        panic!("expected one original landing member")
    };
    let corrected_capture = EmptyCapture {
        expected_revision: source_head.revision,
        next_cursor: blob_digest(b"corrected source cursor"),
        schema: blob_digest(b"corrected order schema"),
        ..capture_pin.clone()
    };
    let readers = BTreeMap::from([
        (
            capture_pin.schema.clone(),
            blob_digest(b"reader for original order schema"),
        ),
        (
            corrected_capture.schema.clone(),
            blob_digest(b"reader for corrected order schema"),
        ),
    ]);
    let original_ids = [original.id.clone()];
    let request = CaptureSelectionRequest {
        consumer: "scheduled-orders-loader",
        target: "warehouse",
        target_incarnation: "warehouse-fixture-v1",
        generation: NonZeroU64::MIN,
        policy: &blob_digest(b"fixture orders processing policy"),
        source: SOURCE,
        cut: source_head.revision,
        after: 0,
        limit: 1,
        readers: &readers,
        exact_inputs: Some(&original_ids),
    };
    let recipe = ExactCaptureRequest::from_request(&request).unwrap();
    let selection = store.plan_capture_inputs(&recipe.as_request()).unwrap();
    let [batch] = selection.batches() else {
        panic!("expected one original batch")
    };
    assert_eq!(batch.batch.commit, receipt.completion.commit);
    assert_eq!(batch.batch.capture, capture_pin);
    assert_eq!(batch.batch.materializations, members);
    assert_eq!(batch.reader, readers[&capture_pin.schema]);

    // Owner-provisioned recipe and destination declaration. They are not
    // obtained from the evaluator or inferred from a scheduled-batch grant.
    let writes = WriteSet::new(
        StableKey::new(NS).unwrap(),
        &[WriteScope::Resource(StableKey::new("warehouse").unwrap())],
    )
    .unwrap();
    let (intent, admission) = load_operands(&selection, &writes);
    let required_check = reconcile.then(|| exact_version::required_check(original));
    let pass = reconcile.then_some(exact_version::PASS);
    let load = Load {
        deployment: &deployment,
        trigger: SENSOR,
        occurrence: POLL,
        recipe: &recipe,
        intent: &intent,
        admission: &admission,
        required_check: required_check.as_ref(),
    };
    let cut = CatalogTaskCut {
        task: "load-original-orders".into(),
        definition: blob_digest(b"fixture load definition"),
        inputs: selection.digest().into(),
        output_contract: intent.contract_digest(),
    };
    store.publish_catalog_task_cut(&cut).unwrap();
    let key = load.request_key(&cut.digest().unwrap()).unwrap();
    let allowed = [TriggerRequest::for_catalog_task(&key, &cut).unwrap()];
    let root = cut
        .invocation(&trigger_run_id(NS, SENSOR, &key).unwrap())
        .unwrap();
    let pending_scan = CaptureSelectionRequest {
        exact_inputs: None,
        ..request
    };
    let assert_unconsumed = |store: &SqliteTaskStore| {
        assert_eq!(
            store.consumed_input(intent.scope(), &original.id).unwrap(),
            None
        );
        let pending = store.plan_pending_capture_inputs(&pending_scan).unwrap();
        assert_eq!(pending.scope(), selection.scope());
        assert_eq!(pending.batches(), selection.batches());
    };
    assert_unconsumed(&store);
    assert!(matches!(
        load.admit(&mut store, &key),
        Err(CommandError::Rejected(Rejection::Stale))
    ));

    let sensor_cursor = store.trigger_cursor(SENSOR).unwrap();
    let definition = blob_digest(b"fixture owner-selected evaluator definition");
    let evaluator = InvocationId {
        run: "watch-scheduled-orders".into(),
        revision: definition.clone(),
        task: "evaluate-sensor".into(),
    };
    let evidence = blob_digest(
        &serde_json::to_vec(&(
            "rustflow/test/fresh-timer-capture-sensor/v1",
            &occurrence.evaluation_id,
            &occurrence.request.key,
            &receipt,
            source_head.revision,
            &source_head.cursor,
            selection.digest(),
        ))
        .unwrap(),
    );
    let windows = [ObservationWindow {
        start: 0,
        end: 1,
        evidence: &evidence,
    }];
    let input = SelectionInput {
        deployment: &deployment,
        trigger: SENSOR,
        occurrence: POLL,
        cursor: &sensor_cursor,
        evaluator: SelectedEvaluator {
            id: &evaluator,
            definition: &definition,
        },
        feed: SOURCE,
        windows: &windows,
        max_requests: 1,
        allowed: &allowed,
    };
    let mut owner = authority::Authority::vacant(&deployment, SENSOR, 0);
    let (generation, evaluator) = owner.issue(input).unwrap();
    let sensor_worker = store.register_worker("separate-sensor-evaluator").unwrap();
    store.submit(&evaluator).unwrap();
    let sensor_claim = store
        .claim(&evaluator.id, &sensor_worker, 60_000)
        .unwrap()
        .unwrap();
    let alternate = TriggerRequest::for_catalog_task("unapproved-load", &cut).unwrap();
    let (unapproved, unapproved_bundle) = offer(&cas, &sensor_claim.fence, &alternate);
    assert!(is_conflict(owner.complete(
        &mut store,
        &evaluator,
        &unapproved,
        &unapproved_bundle,
        &cas,
        deadline(),
    )));
    assert_eq!(store.trigger_cursor(SENSOR).unwrap(), sensor_cursor);
    assert!(store.lookup(SENSOR_COMMIT).unwrap().is_none());
    let (sensor_completion, sensor_bundle) = offer(&cas, &sensor_claim.fence, &allowed[0]);
    let sensor_receipt = owner
        .complete(
            &mut store,
            &evaluator,
            &sensor_completion,
            &sensor_bundle,
            &cas,
            deadline(),
        )
        .unwrap();
    let sensor_head = TriggerCursor {
        revision: 1,
        value: SENSOR_CURSOR.to_vec(),
    };
    assert_eq!(store.trigger_cursor(SENSOR).unwrap(), sensor_head);
    assert_ne!(sensor_head.value, timer_cursor.value);
    assert_eq!(store.trigger_cursor(TRIGGER).unwrap(), timer_cursor);
    assert_eq!(store.checkpoint(SOURCE).unwrap(), source_head);
    assert_unconsumed(&store);
    let pending = read_binding(&store.conn, SENSOR, &key).unwrap().unwrap();
    assert!(pending.pending);
    assert_eq!(pending.payload, allowed[0].payload);
    assert!(store.pending_trigger_requests(2).unwrap().is_empty());
    assert!(store.lookup_trigger_run(SENSOR, &key).unwrap().is_none());

    // A genuine later accepted batch, not a tampered row. It has the same CAS
    // member and coordinate, but a different source revision and identity.
    let correction = Invocation {
        id: InvocationId {
            run: CORRECTION.into(),
            revision: "v1".into(),
            task: TASK.into(),
        },
        definition: blob_digest(b"fixture correction definition"),
        inputs: blob_digest(b"fixture correction input"),
        output_contract: output_pin.digest(),
        loss_policy: LossPolicy::Hold,
    };
    store
        .submit_capture_batch(&correction, &output_pin, SOURCE, source_head.revision)
        .unwrap();
    let claim = store
        .claim(&correction.id, &capture_worker, 60_000)
        .unwrap()
        .unwrap();
    store
        .complete_local_capture_batch(
            &Completion {
                fence: claim.fence,
                commit: CORRECTION.into(),
                status: OutcomeStatus::Succeeded,
                outcome: corrected_capture
                    .batch_outcome_digest(&observed_bundle.outcome_digest())
                    .unwrap(),
            },
            &observed_bundle,
            &corrected_capture,
            &cas,
            MAX_BYTES,
            deadline(),
        )
        .unwrap();
    let corrected_head = Checkpoint {
        revision: 2,
        cursor: Some(corrected_capture.next_cursor),
    };
    assert_eq!(store.checkpoint(SOURCE).unwrap(), corrected_head);
    let corrected = store.materializations(CORRECTION).unwrap().remove(0);
    assert_eq!(corrected.artifact, original.artifact);
    assert_eq!(corrected.coordinate, original.coordinate);
    assert_ne!(corrected.id, original.id);
    let corrected_ids = [corrected.id];
    let corrected_recipe = ExactCaptureRequest::from_request(&CaptureSelectionRequest {
        cut: 2,
        after: 1,
        exact_inputs: Some(&corrected_ids),
        ..request
    })
    .unwrap();
    let corrected_selection = store
        .plan_capture_inputs(&corrected_recipe.as_request())
        .unwrap();
    assert_ne!(corrected_selection.digest(), selection.digest());
    let (corrected_intent, corrected_admission) = load_operands(&corrected_selection, &writes);
    let corrected_check = reconcile.then(|| {
        exact_version::required_check(&corrected_selection.batches()[0].batch.materializations[0])
    });
    let substitute = Load {
        recipe: &corrected_recipe,
        intent: &corrected_intent,
        admission: &corrected_admission,
        required_check: corrected_check.as_ref(),
        ..load
    };
    if reconcile {
        exact_version::prepare(
            &mut store,
            &cas,
            &root.id,
            &key,
            load,
            &corrected_recipe.as_request(),
        );
    }
    assert!(is_conflict(
        substitute.admit_with_check(&mut store, &key, pass)
    ));
    assert!(store.lookup_trigger_run(SENSOR, &key).unwrap().is_none());
    assert!(read_invocation(&store.conn, &root.id).unwrap().is_none());
    assert_eq!(
        load.admit_with_check(&mut store, &key, pass).unwrap(),
        root.id
    );
    drop(store);

    if !reconcile {
        assert!(matches!(
            SqliteTaskStore::open_read_only(&path),
            Err(CommandError::Format)
        ));
    }
    let reader = SqliteTaskStore::open_sensor_fixture(&path, true).unwrap();
    assert_original(&reader);
    assert_eq!(
        reader.lookup(SENSOR_COMMIT).unwrap(),
        Some(sensor_receipt.clone())
    );
    assert_eq!(
        reader.lookup_trigger_evaluation(SENSOR, POLL).unwrap(),
        Some(TriggerEvaluation {
            trigger: SENSOR.into(),
            id: POLL.into(),
            expected_revision: sensor_cursor.revision,
            next_cursor: sensor_head.value.clone(),
            requests: allowed.to_vec(),
        })
    );
    let saved_run = reader.lookup_trigger_run(SENSOR, &key).unwrap().unwrap();
    assert_eq!(saved_run.id, root.id.run);
    assert_eq!(saved_run.request, allowed[0]);
    assert!(
        !read_binding(&reader.conn, SENSOR, &key)
            .unwrap()
            .unwrap()
            .pending
    );
    assert_eq!(
        reader.plan_capture_inputs(&recipe.as_request()).unwrap(),
        selection
    );
    assert_eq!(
        reader
            .recover_planned_gated_consumption(
                &root.id,
                intent.operation(),
                &intent.scope_digest(),
                &writes,
            )
            .unwrap(),
        Some(recipe.clone()),
    );
    let stored = read_invocation(&reader.conn, &root.id).unwrap().unwrap();
    assert_eq!(stored.invocation, root);
    assert_eq!(stored.epoch, 0);
    assert!(reader.ready(None, 4).unwrap().ready.is_empty());
    assert_eq!(
        reader.ready_planned_gated(None, 4).unwrap().ready,
        std::slice::from_ref(&root.id)
    );
    assert_eq!(reader.trigger_cursor(TRIGGER).unwrap(), timer_cursor);
    assert_eq!(reader.trigger_cursor(SENSOR).unwrap(), sensor_head);
    assert_eq!(reader.checkpoint(SOURCE).unwrap(), corrected_head);
    assert_unconsumed(&reader);
    drop(reader);

    let mut replay = SqliteTaskStore::open_sensor_fixture(&path, false).unwrap();
    assert_eq!(
        authority::replay(
            &mut replay,
            generation,
            input,
            &sensor_completion,
            &sensor_bundle
        )
        .unwrap(),
        sensor_receipt
    );
    assert!(is_conflict(substitute.admit_with_check(
        &mut replay,
        &key,
        pass
    )));
    assert_eq!(
        load.admit_with_check(&mut replay, &key, pass).unwrap(),
        root.id
    );
    assert_unconsumed(&replay);
    let counts: (i64, i64, i64, i64, i64, i64) = replay
        .conn
        .query_row(
            "SELECT (SELECT count(*) FROM daily_schedule_admission),
                (SELECT count(*) FROM sensor_acceptance),
                (SELECT count(*) FROM trigger_logical_run),
                (SELECT count(*) FROM attempt),
                (SELECT count(*) FROM write_reservation WHERE run = ?1),
                (SELECT count(*) FROM consumed_input)",
            [&root.id.run],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(counts, (1, 1, 2, if reconcile { 8 } else { 3 }, 0, 0));
    println!(
        "FRESH_FORMAT77_CAPTURE_SENSOR occurrence={} commit={} source={} cut={} member={} schema={} reader={} selection={} request={} root={} load_attempts=0",
        occurrence.evaluation_id,
        completion.commit,
        SOURCE,
        request.cut,
        original.id,
        batch.batch.capture.schema,
        batch.reader,
        selection.digest(),
        key,
        root.id.run,
    );
    drop(replay);
    if !reconcile {
        return;
    }

    let record = fresh_writer::check(&path, &root, &key, load, &cas, ROWS).unwrap();
    // All native writers, the destination writer and the independent peers
    // have exited/dropped. Inspect the same file, not a restored or relabelled DB.
    let database_digest = || {
        // A read-only SQLite open can create an empty WAL for coordination.
        // The last writer already checkpointed, so require no WAL frames.
        match fs::metadata(path.with_extension("sqlite-wal")) {
            Ok(wal) => assert_eq!(wal.len(), 0),
            Err(err) => assert_eq!(err.kind(), std::io::ErrorKind::NotFound),
        }
        blob_digest(&fs::read(&path).unwrap())
    };
    let before = database_digest();
    let reader = SqliteTaskStore::open_sensor_fixture(&path, true).unwrap();
    assert_original(&reader);
    assert_eq!(reader.lookup(SENSOR_COMMIT).unwrap(), Some(sensor_receipt));
    assert_eq!(reader.trigger_cursor(TRIGGER).unwrap(), timer_cursor);
    assert_eq!(reader.trigger_cursor(SENSOR).unwrap(), sensor_head);
    assert_eq!(reader.checkpoint(SOURCE).unwrap(), corrected_head);
    assert_eq!(
        reader
            .lookup_consumption_reconciliation(&root.id)
            .unwrap()
            .as_ref(),
        Some(&record)
    );
    assert_eq!(reader.inspect_held_consumption(&root.id).unwrap(), None);
    assert_eq!(record.original.intent, intent);
    assert_eq!(record.original.hold.writes, writes);
    let chosen = CatalogConsumptionSelection {
        deployment: deployment.clone(),
        capture: recipe,
        producer_commit: completion.commit.clone(),
        consumer_invocation: root.id.clone(),
        operation: intent.operation().into(),
    };
    let invocations = std::slice::from_ref(&root.id);
    let check_slot = required_check.as_ref().unwrap();
    let independent_consumer = "independent-orders-loader";
    let inspect = |evaluation| {
        reader.read_reconciled_sensor_cut_fixture(
            &chosen,
            check_slot,
            evaluation,
            &corrected_recipe,
            CORRECTION,
            independent_consumer,
        )
    };
    let cut = inspect(exact_version::PASS).unwrap();
    assert!(is_conflict(inspect("not-the-attached-evaluation")));
    let point = cut.capture;
    let [load_task] = cut.run.tasks.as_slice() else {
        panic!("expected one reconciled load task");
    };
    let load_point = cut.invocation;
    assert_eq!(cut.run.deployment, deployment);
    assert_eq!(load_point.captured_at, cut.run.captured_at);
    assert_eq!(cut.audit, record);
    assert_eq!(load_task.attempts.len(), 1);
    assert_eq!(load_task.receipt, record.result.receipt);
    assert_eq!(load_point.accepted.as_ref(), Some(&record.result.receipt));
    assert!(load_point.recovery_hold.is_none());
    assert_eq!(point.producer_receipt, receipt);
    assert_eq!(point.materialization, *original);
    assert_eq!(point.input_selection_digest, selection.digest());
    let CatalogConsumptionEvidence::Confirmed(confirmed) = point.evidence else {
        panic!("expected confirmed original input");
    };
    assert_eq!(confirmed.consumer_receipt, record.result.receipt);
    assert_eq!(confirmed.confirmation, record.confirmation);
    assert_eq!(record.confirmation.applied(), original_ids);
    assert_eq!(record.confirmation.changed_rows(), 0);

    let (materialization, Some((evaluation, verdicts))) = cut.check else {
        panic!("expected original materialization and attached evaluator");
    };
    assert_eq!(&materialization, original);
    assert_eq!(evaluation.completion.commit, exact_version::PASS);
    let [pass] = verdicts.as_slice() else {
        panic!("expected one original verdict");
    };
    assert_eq!(pass.verdict, Verdict::Pass);
    assert_eq!(pass.subject, original.check_subject());
    assert_eq!(pass.contract, check_slot.contract);
    let (corrected, Some((corrected_evaluation, verdicts))) = cut.correction else {
        panic!("expected later materialization at the original evaluator pin");
    };
    assert_eq!(corrected.id, corrected_ids[0]);
    assert_eq!(corrected.artifact, original.artifact);
    assert_eq!(corrected_evaluation, evaluation);
    assert!(verdicts.is_empty(), "correction check must be Unknown");
    assert_eq!(cut.corrected_capture.materialization, corrected);
    assert_eq!(
        cut.corrected_capture.input_selection_digest,
        corrected_selection.digest()
    );
    assert_eq!(
        cut.corrected_capture.evidence,
        CatalogConsumptionEvidence::Unknown
    );
    assert!(cut.consumed_pending.selection.batches().is_empty());
    let unrelated = cut.independent_pending.selection;
    assert_ne!(unrelated.scope(), intent.scope());
    assert_eq!(unrelated.batches(), selection.batches());
    assert_eq!(
        cut.correction_pending.selection.batches(),
        corrected_selection.batches()
    );

    // The installed capture/check projector has no variant for this real cut.
    // Its v1 exact input cut must equal a later completed-empty revision.
    // Try reusing the actual successful timer receipt: format-valid pins,
    // but that revision is the original nonempty batch, not completion-empty.
    let independent_request = CaptureSelectionRequest {
        consumer: independent_consumer,
        ..pending_scan
    };
    let window = CatalogCaptureWindowSelection {
        deployment: &deployment,
        original: &chosen.capture,
        producer_commit: &completion.commit,
        empty: InitialBoundary {
            revision: request.cut,
            commit: &completion.commit,
        },
        empty_window: &capture_pin.window,
    };
    let check = CatalogExactCheckSelection {
        subject_commit: completion.commit.clone(),
        materialization_id: original.id.clone(),
        evaluation_commit: exact_version::PASS.into(),
    };
    assert!(is_conflict(
        reader.read_catalog_export_with_capture_window_check(
            &run,
            &window,
            &independent_request,
            &CatalogCaptureWindowCheckSelection {
                check: &check,
                result_id: &original.check_subject().result_id,
                original_selection_digest: selection.digest(),
                pending_selection_digest: unrelated.digest(),
            },
        )
    ));

    // Direct exact check is readable but the joined reader also requires its
    // evaluator to be a task of the producer run with the selection as inputs.
    let evaluator = read_invocation(&reader.conn, &evaluation.completion.fence.invocation).unwrap();
    let evaluator = evaluator.unwrap().invocation;
    assert_ne!(evaluator.id.run, run);
    assert_ne!(evaluator.inputs, selection.digest());
    let crossed = CatalogConsumptionSelection {
        consumer_invocation: timer_root.id.clone(),
        ..chosen
    };
    assert!(is_conflict(reader.read_catalog_export_with_consumption(
        &root.id.run,
        &[],
        &[],
        invocations,
        &crossed,
    )));
    drop(reader);
    assert_eq!(database_digest(), before);
    println!(
        "FRESH_FORMAT77_TIMER_SENSOR_RECONCILED producer={} input={} result={} check={} sensor={} selection={} load={} receipt={} passive_exact=true single_snapshot=true correction=unknown independent_consumer=pending capture_window=refused",
        completion.commit,
        original.id,
        original.check_subject().result_id,
        exact_version::PASS,
        SENSOR_COMMIT,
        selection.digest(),
        record.result.receipt.completion.commit,
        record.confirmation.receipt_digest(),
    );
}
