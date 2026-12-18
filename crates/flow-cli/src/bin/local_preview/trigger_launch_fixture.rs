use super::*;
use flow_core::schedule::{DailyCivilSpec, ScheduleAdmission, ScheduleWake};
use flow_model::{Limits, calendar::PinnedCalendar, native_trigger::TriggerCursor};
use flow_store::schedule_wake::{WakeInput, WakeProgress, prepare_wake};
use serde_json::json;
use std::{env, fs, os::unix::fs::DirBuilderExt, path::PathBuf, process::Command};

const DAY: i64 = 86_400;
const LIMITS: Limits = Limits {
    bytes: 16_384,
    depth: 32,
    nodes: 4096,
    integer_digits: 64,
};
const RETAINED: &[u8] = br#"{"prior":-47}"#;

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = env::temp_dir().join(format!("rf-daily-root-{}-{n}", std::process::id()));
        fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn stage_venv(root: &Path) -> PathBuf {
    let venv = root.join("venv");
    assert!(
        Command::new("/usr/bin/python3.14")
            .env_clear()
            .args(["-I", "-B", "-m", "venv", "--without-pip"])
            .arg(&venv)
            .status()
            .unwrap()
            .success()
    );
    let installed = venv.join("lib/python3.14/site-packages/flow_sdk");
    fs::create_dir(&installed).unwrap();
    for entry in
        fs::read_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python/flow_sdk")).unwrap()
    {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|ext| ext == "py") {
            fs::copy(&path, installed.join(path.file_name().unwrap())).unwrap();
        }
    }
    venv.join("bin/python3.14")
}

fn calendar() -> PinnedCalendar {
    let mut tzif = b"TZif\0".to_vec();
    tzif.extend_from_slice(&[0u8; 15]);
    for n in [0u32, 0, 0, 2, 1, 4] {
        tzif.extend_from_slice(&n.to_be_bytes());
    }
    for n in [-2 * DAY, 2 * DAY] {
        tzif.extend_from_slice(&(n as i32).to_be_bytes());
    }
    tzif.extend_from_slice(&[0u8; 8]);
    tzif.extend_from_slice(b"UTC\0");
    PinnedCalendar::from_tzif(&tzif, -DAY, DAY, LIMITS, &mut |_| Ok(())).unwrap()
}

fn schedule<'a>(calendar: &'a PinnedCalendar, cut: &CatalogTaskCut) -> DailyCivilSchedule<'a> {
    DailyCivilSchedule::new(
        "daily",
        DailyCivilSpec {
            first_day: 0,
            last_day: 0,
            second_of_day: 1800,
            max_lateness_seconds: 0,
        },
        calendar,
        cut,
        LIMITS,
        &mut |_| Ok(()),
    )
    .unwrap()
}

fn stage_occurrence(
    store: &mut SqliteTaskStore,
    schedule: &DailyCivilSchedule<'_>,
) -> OccurrenceCommand {
    store.publish_catalog_task_cut(schedule.target()).unwrap();
    store.register_daily_schedule(schedule).unwrap();
    let cursor = TriggerCursor::default();
    let mut charge = |_| Ok(());
    let ScheduleWake::Prepared(page) = schedule.prepare(&cursor, 1800, 1, &mut charge).unwrap()
    else {
        panic!("expected due occurrence");
    };
    let wake = prepare_wake(
        store.deployment(),
        schedule,
        WakeInput {
            original_cursor: &cursor,
            observed_utc: 1800,
            page_days: 1,
            evaluation_id: Some(&page.evaluation.id),
        },
        &mut charge,
    )
    .unwrap();
    let WakeProgress::Discovery {
        selected: Some(command),
        ..
    } = wake.wake(store, schedule, 0, 1, &mut charge).unwrap()
    else {
        panic!("expected exact retained command");
    };
    command
}

#[test]
#[ignore = "offline private fixture: fixed /usr/bin/python3.14 and source SDK"]
fn admitted_daily_root_executes_once_with_pinned_ordinary_input() {
    let scratch = Scratch::new();
    let python = stage_venv(&scratch.0);
    let marker = scratch.0.join("entered");
    let source = format!(
        r#"from flow_sdk.local import task

@task
def prior():
    raise AssertionError("the retained input must not be recomputed")

@task(inputs={{"value": "prior"}})
def work(value):
    from pathlib import Path
    with Path({}).open("x"):
        pass
    assert value == -47
    return False
"#,
        serde_json::to_string(marker.to_str().unwrap()).unwrap(),
    );
    let plan = |source: &str| {
        serde_json::to_vec(&json!({
            "version": 1, "source": source, "tasks": [
                {"name":"prior", "inputs":{}},
                {"name":"work", "inputs":{"value":"prior"}}
            ]
        }))
        .unwrap()
    };
    let plan_bytes = plan(&source);
    let db = scratch.0.join("native.sqlite");
    let namespace = "workspace:r128:921aff948744423cb1710b8034272dee";
    let mut store = SqliteTaskStore::initialize(&db, namespace).unwrap();
    let deployment = store.deployment().clone();
    let calendar = calendar();
    let prepared = PreparedRoot::prepare(&python, &plan_bytes, "work", RETAINED).unwrap();
    let registered = schedule(&calendar, prepared.catalog_cut());
    let command = stage_occurrence(&mut store, &registered);
    let run = trigger_run_id(
        namespace,
        registered.trigger(),
        &command.occurrence().request.key,
    )
    .unwrap();
    let expected = prepared.catalog_cut().invocation(&run).unwrap();
    let mut charge = |_| Ok(());
    assert!(
        prepared
            .resolve(&store, &deployment, &registered, &command, &expected.id)
            .unwrap()
            .is_none()
    );
    assert!(store.ready(None, 8).unwrap().ready.is_empty());
    assert!(!marker.exists());
    assert_eq!(
        command.admit(&mut store, &registered, &mut charge).unwrap(),
        ScheduleAdmission::Admitted(expected.id.clone())
    );

    // Do not reuse the immediate admission result as dispatch evidence.
    // Reopen native state and rebuild from the original provisioned source
    // and values, not from the cut alone.
    let initial_run = store
        .lookup_trigger_run(registered.trigger(), &command.occurrence().request.key)
        .unwrap()
        .unwrap();
    drop(store);
    let mut store = SqliteTaskStore::open(&db).unwrap();
    let reopened = PreparedRoot::prepare(&python, &plan_bytes, "work", RETAINED).unwrap();
    let worker = store.register_worker("fixture-worker").unwrap();
    assert_eq!(reopened.catalog_cut(), prepared.catalog_cut());

    for (code, inputs) in [
        (
            plan(&source.replace("return False", "return True")),
            RETAINED,
        ),
        (plan_bytes.clone(), br#"{"prior":47}"#.as_slice()),
    ] {
        let changed = PreparedRoot::prepare(&python, &code, "work", inputs).unwrap();
        assert_ne!(changed.catalog_cut(), reopened.catalog_cut());
        assert!(
            changed
                .resolve(&store, &deployment, &registered, &command, &expected.id)
                .is_err()
        );
    }
    for bad in [
        br#"{"prior":-47,"prior":-47}"#.as_slice(),
        b"{}",
        br#"{"prior":[]}"#,
    ] {
        assert!(PreparedRoot::prepare(&python, &plan_bytes, "work", bad).is_err());
    }

    let mut wrong_contract = prepared.catalog_cut().clone();
    wrong_contract.output_contract = blob_digest(b"different result contract");
    let wrong_schedule = schedule(&calendar, &wrong_contract);
    assert!(
        reopened
            .resolve(&store, &deployment, &wrong_schedule, &command, &expected.id)
            .is_err()
    );
    // Same callable and pins on an unrelated ordinary invocation are not a
    // trigger root. Leave it queued throughout the test.
    let mut unrelated = expected.clone();
    unrelated.id.run = "independent-ordinary".into();
    store.submit(&unrelated).unwrap();
    assert!(
        reopened
            .resolve(&store, &deployment, &registered, &command, &unrelated.id)
            .is_err()
    );
    let mut wrong_link = command.occurrence().clone();
    wrong_link.evaluation_id = "different-evaluation".into();
    let wrong_link = OccurrenceCommand::from_retained(&deployment, *registered.pin(), wrong_link);
    assert!(
        reopened
            .resolve(&store, &deployment, &registered, &wrong_link, &expected.id)
            .is_err()
    );

    let mut other =
        SqliteTaskStore::initialize(&scratch.0.join("other.sqlite"), namespace).unwrap();
    assert_ne!(other.deployment().incarnation, deployment.incarnation);
    let other_command = stage_occurrence(&mut other, &registered);
    assert_eq!(
        other_command
            .admit(&mut other, &registered, &mut charge)
            .unwrap(),
        ScheduleAdmission::Admitted(expected.id.clone())
    );
    assert!(
        reopened
            .resolve(&other, &deployment, &registered, &command, &expected.id)
            .is_err()
    );

    // Native occurrence admission also supports namespaces that cannot own a
    // ResultBundle. Refuse this otherwise exact root before entering its body.
    let mut no_workspace =
        SqliteTaskStore::initialize(&scratch.0.join("no-workspace.sqlite"), "no-workspace")
            .unwrap();
    let no_workspace_command = stage_occurrence(&mut no_workspace, &registered);
    let ScheduleAdmission::Admitted(no_workspace_id) = no_workspace_command
        .admit(&mut no_workspace, &registered, &mut charge)
        .unwrap()
    else {
        panic!("expected root admission in native namespace");
    };
    assert!(
        reopened
            .resolve(
                &no_workspace,
                no_workspace.deployment(),
                &registered,
                &no_workspace_command,
                &no_workspace_id,
            )
            .is_err()
    );
    assert_eq!(
        no_workspace.ready(None, 8).unwrap().ready,
        [no_workspace_id]
    );

    let bound = reopened
        .resolve(&store, &deployment, &registered, &command, &expected.id)
        .unwrap()
        .unwrap();
    let other_worker = other.register_worker("fixture-worker").unwrap();
    assert!(
        bound
            .prepare_attempt(&mut other, &other_worker, &python)
            .is_err()
    );
    assert_eq!(
        other.ready(None, 8).unwrap().ready.as_slice(),
        std::slice::from_ref(&expected.id)
    );
    assert_eq!(
        store.ready(None, 8).unwrap().ready,
        [unrelated.id.clone(), expected.id.clone()]
    );
    assert!(!marker.exists());

    let envelope = bound
        .prepare_attempt(&mut store, &worker, &python)
        .unwrap()
        .unwrap();
    assert!(marker.exists());
    assert!(envelope.accept(&mut other).is_err());
    assert!(store.lookup(&envelope.completion.commit).unwrap().is_none());
    let accepted = envelope.accept(&mut store).unwrap();
    let completion = &accepted.completion;
    assert_eq!(completion.fence.deployment, deployment);
    assert_eq!(completion.fence.invocation, expected.id);
    assert_eq!(completion.fence.worker_incarnation, worker);
    assert_eq!(completion.fence.epoch, 1);
    assert_eq!(completion.status, OutcomeStatus::Succeeded);
    let bundle = store.lookup_bundle(&completion.commit).unwrap().unwrap();
    assert_eq!(Scalar::from_bundle(&bundle).unwrap(), Scalar::Bool(false));
    assert_eq!(bundle.outcome_digest(), completion.outcome);
    assert!(
        bound
            .prepare_attempt(&mut store, &worker, &python)
            .unwrap()
            .is_none()
    );
    assert_eq!(store.ready(None, 8).unwrap().ready, [unrelated.id]);
    drop(store);

    let read = SqliteTaskStore::open_read_only(&db).unwrap();
    assert_eq!(
        read.lookup(&envelope.completion.commit).unwrap().unwrap(),
        accepted
    );
    assert_eq!(
        read.lookup_trigger_run(registered.trigger(), &command.occurrence().request.key)
            .unwrap()
            .unwrap(),
        initial_run
    );
    assert_eq!(read.pending_outcomes(8).unwrap().len(), 1);
}

fn named_schedule<'a>(
    trigger: &'a str,
    calendar: &'a PinnedCalendar,
    cut: &'a CatalogTaskCut,
) -> DailyCivilSchedule<'a> {
    DailyCivilSchedule::new(
        trigger,
        DailyCivilSpec {
            first_day: 0,
            last_day: 0,
            second_of_day: 1800,
            max_lateness_seconds: 0,
        },
        calendar,
        cut,
        LIMITS,
        &mut |_| Ok(()),
    )
    .unwrap()
}

#[test]
#[ignore = "offline private fixture: fixed /usr/bin/python3.14 and source SDK"]
fn once_scoped_daily_root_holds_a_lost_acknowledgement_until_one_deliberate_repeat() {
    use flow_model::{
        native_repeat::RepeatRisk,
        native_task::Recovery,
        once_recovery::{OnceRecoveryAction, OnceRecoveryRequest},
        protected_admission::StableKey,
    };
    use flow_store::native_task::{
        RetainedOnceState, ScheduledOnceScope, scheduled_replacement_id,
    };
    let scratch = Scratch::new();
    let python = stage_venv(&scratch.0);
    let marker = scratch.0.join("loaded");
    let source = format!(
        r#"from flow_sdk.local import task

@task(once={{"asset": "wh:orders", "partition": "day-occurrence.period"}})
def work():
    from pathlib import Path
    with Path({}).open("a") as log:
        log.write("load\n")
    return 5
"#,
        serde_json::to_string(marker.to_str().unwrap()).unwrap(),
    );
    let plan = serde_json::to_vec(&json!({
        "version": 1, "source": source, "tasks": [{"name":"work", "inputs":{},
            "once":[{"asset":"wh:orders","partition":"day-occurrence.period"}]}]
    }))
    .unwrap();
    // The occurrence token is refused outside a scheduled root.
    assert!(Plan::read_ordinary_sqlite(plan.as_slice()).is_err());
    let undeclared = serde_json::to_vec(&json!({
        "version": 1, "source": source, "tasks": [{"name":"work", "inputs":{}}]
    }))
    .unwrap();
    assert!(PreparedRoot::prepare(&python, &undeclared, "work", b"{}").is_err());
    let db = scratch.0.join("native.sqlite");
    let namespace = "workspace:r128:921aff948744423cb1710b8034272dee";
    let mut store = SqliteTaskStore::initialize(&db, namespace).unwrap();
    let deployment = store.deployment().clone();
    let calendar = calendar();
    let prepared = PreparedRoot::prepare(&python, &plan, "work", b"{}").unwrap();
    assert!(prepared.has_once());
    let writes = prepared.once_writes(namespace, 0).unwrap().unwrap();
    assert_eq!(
        writes.scopes(),
        [flow_model::protected_admission::WriteScope::Asset {
            asset: StableKey::new("wh:orders").unwrap(),
            partition: Some(StableKey::new("day-0").unwrap()),
        }]
    );
    let mut charge = |_| Ok(());
    let mut admit = |store: &mut SqliteTaskStore, trigger: &'static str| {
        let registered = named_schedule(trigger, &calendar, prepared.catalog_cut());
        let command = stage_occurrence(store, &registered);
        let ScheduleAdmission::Admitted(id) =
            command.admit(store, &registered, &mut charge).unwrap()
        else {
            panic!("expected admission");
        };
        (registered, command, id)
    };
    let (registered, command, id) = admit(&mut store, "daily");
    let bound = prepared
        .resolve(&store, &deployment, &registered, &command, &id)
        .unwrap()
        .unwrap();
    assert_eq!(bound.once_writes(), Some(&writes));
    let worker = store.register_worker("fixture-worker").unwrap();
    // The body runs, but its acknowledgement is lost before acceptance.
    let lost = bound
        .prepare_attempt(&mut store, &worker, &python)
        .unwrap()
        .unwrap();
    assert_eq!(fs::read_to_string(&marker).unwrap(), "load\n");
    drop(lost);
    // The store-level suite covers lease expiry; here the owner's
    // cancellation after dispatch leaves the same durable hold.
    assert_eq!(store.recover_expired(&id).unwrap(), Recovery::NotExpired);
    assert_eq!(
        store.cancel(&id).unwrap(),
        flow_model::native_task::Cancellation::HeldForRecovery
    );
    assert!(
        bound
            .prepare_attempt(&mut store, &worker, &python)
            .unwrap()
            .is_none()
    );
    // Another schedule over the same occurrence resolves the same scope.
    let (rerun, rerun_command, rerun_id) = admit(&mut store, "daily-rerun");
    let rerun_bound = prepared
        .resolve(&store, &deployment, &rerun, &rerun_command, &rerun_id)
        .unwrap()
        .unwrap();
    assert!(
        rerun_bound
            .prepare_attempt(&mut store, &worker, &python)
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        store.scheduled_once_scope(&writes).unwrap(),
        ScheduledOnceScope::Retained { invocation, state: RetainedOnceState::Held, .. }
            if invocation == id
    ));
    assert_eq!(fs::read_to_string(&marker).unwrap(), "load\n");
    let decision = OnceRecoveryRequest {
        authority: deployment.clone(),
        original: store.inspect_hold(&id).unwrap().unwrap(),
        replacement: scheduled_replacement_id(&id).unwrap(),
        actor: StableKey::new("operator").unwrap(),
        reason: StableKey::new("destination-has-no-load").unwrap(),
        action: OnceRecoveryAction::DeliberateRepeat {
            risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
        },
    };
    // The rerun schedule's root is not the recorded original.
    assert!(
        rerun_bound
            .prepare_repeat(&mut store, &worker, &python, &decision)
            .is_err()
    );
    assert!(store.record_once_recovery(&decision).unwrap());
    let repeat = bound
        .prepare_repeat(&mut store, &worker, &python, &decision)
        .unwrap()
        .unwrap();
    assert_eq!(fs::read_to_string(&marker).unwrap(), "load\nload\n");
    repeat.accept(&mut store).unwrap();
    assert!(
        bound
            .prepare_repeat(&mut store, &worker, &python, &decision)
            .unwrap()
            .is_none()
    );
    let record = store.lookup_once_reconciliation(&id).unwrap().unwrap();
    let bundle = store
        .lookup_bundle(&record.receipt.completion.commit)
        .unwrap()
        .unwrap();
    assert_eq!(Scalar::from_bundle(&bundle).unwrap(), Scalar::Integer(5));
    assert!(
        rerun_bound
            .prepare_attempt(&mut store, &worker, &python)
            .unwrap()
            .is_none()
    );
    assert_eq!(fs::read_to_string(&marker).unwrap(), "load\nload\n");
}
