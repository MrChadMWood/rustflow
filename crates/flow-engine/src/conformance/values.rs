//! Value retention, the orphan sweep and plan retention on every backend:
//! an expired value keeps its head and reports `expired`, a restore puts
//! the exact bytes back, an object two outputs name lives until both
//! expire, the grace protects young orphans, a completion naming a
//! condemned object is told to store it again, and a plan revision only
//! removed runs used is removed.

use super::protected::{asset, scoped};
use super::*;
use crate::link::{Action, Rerun};
use crate::maintenance::MaintenanceSettings;
use crate::project::{Desired, DesiredResource, Value as Setting};
use crate::values::ListedObject;
use flow_store_api::{ArtifactRef, CondemnedState, InputFault, InputFaultState, Representation};
use serde_json::{Value as Json, json};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "an_expired_value_keeps_its_head_reports_expired_and_restores_exactly",
            expiry_and_restore,
        ),
        (
            "a_restored_copy_keeps_expired_values_and_value_retention_goes_on",
            restored_copy,
        ),
        (
            "value_retention_without_rules_or_for_asset_values_expires_nothing",
            conservative,
        ),
        (
            "an_object_two_outputs_name_survives_until_both_values_expire",
            shared_object,
        ),
        (
            "the_sweep_never_condemns_an_orphan_younger_than_the_grace",
            grace,
        ),
        (
            "a_completion_naming_a_condemned_object_is_told_to_store_it_again",
            condemned_race,
        ),
        (
            "a_plan_revision_only_removed_runs_used_is_removed",
            plan_retention,
        ),
    ]
}

const DAY: i64 = 86_400_000;
const STORE: &str = "store-a";
const VALUES: &[MaintenanceKind] = &[MaintenanceKind::RetentionValues];
const SWEEP: &[MaintenanceKind] = &[MaintenanceKind::ArtifactsSweep];
/// A store time older than the grace once a case has moved its clock past
/// it ([`past_grace`]), and one long after any backend's clock.
const OLD: i64 = 1;
const YOUNG: i64 = 4_000_000_000_000;

pub(super) fn rule(path: &str, value: Json) -> Setting {
    Setting {
        path: path.into(),
        value,
        origin: "explicit".into(),
        source: "rflow.yaml:9".into(),
    }
}

/// Apply these `retention_policy` resources (and nothing else).
pub(super) fn apply<S: Store>(e: &mut Engine<S>, resources: Vec<(&str, Vec<Setting>)>) {
    let desired = Desired {
        project: "values".into(),
        target: "prod".into(),
        namespace: "deployment".into(),
        flows: Vec::new(),
        policy: crate::eligibility::PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: resources
            .into_iter()
            .map(|(name, values)| DesiredResource {
                kind: ResourceKind::RetentionPolicy,
                name: name.into(),
                values,
            })
            .collect(),
        warnings: Vec::new(),
        on_missing: Default::default(),
        take_ownership: false,
        automations: Vec::new(),
        automation_on_missing: crate::project::OnMissing::Retire,
        partitions: Default::default(),
    };
    let plan = e.plan_project(&desired).unwrap();
    e.apply_project(&plan.document, Some("ci"), None).unwrap();
}

fn engine<B: Backend>(h: &mut Harness<B>) -> E<B> {
    let mut e = h.engine();
    e.set_maintenance(MaintenanceSettings {
        batch: 256,
        ..MaintenanceSettings::default()
    })
    .unwrap();
    e
}

fn worker<S: Store>(e: &mut Engine<S>) -> String {
    let capability = json!({ decide::CAPABILITY_ARTIFACT_STORES: [STORE] }).to_string();
    e.register_worker_with("worker", "host", &capability)
        .unwrap()
}

fn data(name: &str, predecessor: &str) -> TaskSpec {
    let mut spec = task(name);
    spec.after = vec![EdgeSpec {
        predecessor: predecessor.into(),
        kind: EdgeKind::Data,
        slot: Some("return".into()),
        parameter: Some("x".into()),
        optional: false,
        binding: 0,
    }];
    spec
}

fn artifact(bytes: &[u8]) -> ArtifactRef {
    ArtifactRef {
        store: STORE.into(),
        digest: blob_digest(bytes),
        size: bytes.len() as i64,
    }
}

/// Complete every runnable task of the deployment, the producers with
/// `output` as their `return` value.
fn finish<S: Store>(e: &mut Engine<S>, worker: &str, output: &dyn Fn() -> Output) {
    loop {
        drain(e);
        let Some(next) = e.claim(worker, &Selector::default(), LEASE).unwrap() else {
            break;
        };
        let commit = format!("{}-{}", next.invocation.id.run, next.invocation.id.task);
        let mut envelope = succeed(&next, &commit);
        envelope.outputs = vec![output()];
        e.complete(&envelope).unwrap();
    }
    drain(e);
}

fn inline_value() -> Output {
    Output::inline("return", &codec(), *b"[1, 2, 3]")
}

/// Make `kinds` due and run steps until the job is not due now; the items.
pub(super) fn run_job<S: Store>(
    e: &mut Engine<S>,
    controls: &Controls,
    worker: &str,
    kind: MaintenanceKind,
) -> Vec<String> {
    controls.advance(e.maintenance_settings().interval_ms(kind));
    let mut items = Vec::new();
    while let Some(claim) = e.claim_maintenance(worker, &[kind], LEASE).unwrap() {
        let step = e.complete_maintenance(&claim.fence).unwrap();
        items.extend(step.items);
        if !step.more {
            break;
        }
    }
    items
}

/// One whole sweep pass over `listed`, deleting what it decides; the page
/// summaries and the digests deleted.
fn sweep<S: Store>(
    e: &mut Engine<S>,
    controls: &Controls,
    worker: &str,
    listed: &[ListedObject],
) -> (crate::values::SweepPage, Vec<String>) {
    controls.advance(
        e.maintenance_settings()
            .interval_ms(MaintenanceKind::ArtifactsSweep),
    );
    let claim = e
        .claim_maintenance(worker, SWEEP, LEASE)
        .unwrap()
        .expect("the sweep is due");
    assert_eq!(claim.cursor, None);
    let page = e.sweep_page(&claim.fence, STORE, listed, None).unwrap();
    e.sweep_deleted(&claim.fence, STORE, &page.delete).unwrap();
    let step = e
        .complete_external_maintenance(&claim.fence, Ok(page.delete.clone()))
        .unwrap();
    assert!(!step.more);
    let deleted = page.delete.clone();
    (page, deleted)
}

/// Move the clock past the cases' one-day grace from the store's time `OLD`.
fn past_grace(controls: &Controls) {
    controls.advance(DAY + SLACK);
}

fn listed(bytes: &[u8], modified_at_ms: i64) -> ListedObject {
    ListedObject {
        digest: blob_digest(bytes),
        size: bytes.len() as i64,
        modified_at_ms,
    }
}

fn condemned_state<S: Store>(e: &mut Engine<S>, bytes: &[u8]) -> Option<CondemnedState> {
    let digest = blob_digest(bytes);
    e.condemned(STORE, None, 100)
        .unwrap()
        .into_iter()
        .find(|row| row.digest == digest)
        .map(|row| row.state)
}

fn expiry_and_restore<B: Backend>(h: &mut Harness<B>) {
    let mut e = engine(h);
    let worker = worker(&mut e);
    let plan = plan_of(vec![data("consumer", "producer"), task("producer")]);
    let run = e.submit(&plan, &request("parent")).unwrap();
    finish(&mut e, &worker, &inline_value);
    let commit = "parent-producer";
    let before = e.outputs(commit).unwrap();
    assert_eq!(before[0].expired_at_ms, None);

    apply(
        &mut e,
        vec![("values", vec![rule("keep-for", json!("1d"))])],
    );
    assert!(e.value_policy().unwrap().active());
    // Kept while younger than keep-for.
    assert!(
        run_job(
            &mut e,
            &h.controls,
            &worker,
            MaintenanceKind::RetentionValues
        )
        .is_empty()
    );
    h.controls.advance(DAY + SLACK);
    let items = run_job(
        &mut e,
        &h.controls,
        &worker,
        MaintenanceKind::RetentionValues,
    );
    assert_eq!(items, ["parent-consumer:return", "parent-producer:return"]);

    // The head stays: the run, its acceptance and the output's contract,
    // size and digest; only the bytes are gone.
    let after = e.outputs(commit).unwrap();
    let output = &after[0];
    assert!(output.expired_at_ms.is_some());
    assert!(output.bytes.is_empty());
    assert_eq!(
        (&output.digest, output.size, output.representation),
        (&before[0].digest, before[0].size, Representation::Inline)
    );
    assert!(e.run_summary("parent").unwrap().is_some());
    let mut store = h.connect();
    let record = {
        let mut tx = store.begin(Intent::Read).unwrap();
        tx.load_inputs(&[commit.to_owned()])
            .unwrap()
            .unavailable
            .into_iter()
            .find(|record| record.slot == "return")
            .expect("an expired record")
    };
    assert_eq!(record.fault, InputFault::Expired);
    assert_eq!(record.state, InputFaultState::Open);
    let generation = record.policy_generation.expect("a policy generation");
    // A second pass expires nothing more.
    assert!(
        run_job(
            &mut e,
            &h.controls,
            &worker,
            MaintenanceKind::RetentionValues
        )
        .is_empty()
    );

    // A rerun that needs the value reports it expired, with the policy
    // generation; asked to include upstream, it runs the producer again.
    let only = Rerun {
        parent: "parent".into(),
        seeds: vec!["consumer".into()],
        downstream: false,
        upstream: false,
        partitions: None,
    };
    match e.preview_rerun(&plan, &only) {
        Err(Error::Invalid(found)) => {
            assert_eq!(found[0].code, "RERUN_INPUT_EXPIRED");
            assert!(
                found[0]
                    .message
                    .contains(&format!("policy generation {generation}")),
                "{}",
                found[0].message
            );
        }
        other => panic!("expected RERUN_INPUT_EXPIRED, got {other:?}"),
    }
    let upstream = Rerun {
        upstream: true,
        ..only.clone()
    };
    let decision = e.preview_rerun(&plan, &upstream).unwrap();
    let producer = decision
        .tasks
        .iter()
        .find(|t| t.task == "producer")
        .unwrap();
    assert_eq!(producer.action, Action::Run);

    // Restore: only the exact bytes are taken; the record is cleared.
    assert!(matches!(
        e.restore_value(commit, "return", b"[1, 2, 4]"),
        Err(Error::Rejected(_))
    ));
    assert!(e.restore_value(commit, "return", b"[1, 2, 3]").unwrap());
    assert!(!e.restore_value(commit, "return", b"[1, 2, 3]").unwrap());
    let restored = e.outputs(commit).unwrap();
    assert_eq!(restored[0].bytes, b"[1, 2, 3]");
    assert_eq!(restored[0].expired_at_ms, None);
    let record = {
        let mut tx = store.begin(Intent::Read).unwrap();
        tx.load_inputs(&[commit.to_owned()])
            .unwrap()
            .unavailable
            .into_iter()
            .find(|record| record.slot == "return")
            .unwrap()
    };
    assert_eq!(record.state, InputFaultState::Cleared);
    let decision = e.preview_rerun(&plan, &only).unwrap();
    let producer = decision
        .tasks
        .iter()
        .find(|t| t.task == "producer")
        .unwrap();
    assert_eq!(producer.action, Action::Bind);
    drop(run);
}

/// A copy of a deployment whose value retention let values go validates
/// and activates with them expired, not damaged, and the applied policy
/// goes on expiring on the activated copy.
fn restored_copy<B: Backend>(h: &mut Harness<B>) {
    let mut e = engine(h);
    let worker = worker(&mut e);
    let plan = plan_of(vec![data("consumer", "producer"), task("producer")]);
    e.submit(&plan, &request("old")).unwrap();
    finish(&mut e, &worker, &inline_value);
    apply(
        &mut e,
        vec![("values", vec![rule("keep-for", json!("1d"))])],
    );
    h.controls.advance(DAY + SLACK);
    let expired = run_job(
        &mut e,
        &h.controls,
        &worker,
        MaintenanceKind::RetentionValues,
    );
    assert_eq!(expired, ["old-consumer:return", "old-producer:return"]);
    e.submit(&plan, &request("new")).unwrap();
    finish(&mut e, &worker, &inline_value);
    let source = e.deployment().incarnation.clone();
    e.deactivate().unwrap();

    let mut copy = h.restore_copy();
    let mut restored = copy.engine();
    let report = restored.validate_restore().unwrap();
    assert!(report.problems.is_empty(), "{:?}", report.problems);
    assert_eq!((report.runs, report.invocations, report.expired), (2, 4, 2));
    let activated = restored.activate_restored().unwrap();
    assert!(activated.active && activated.incarnation != source);
    assert_eq!(activated.expired, 2);
    // Still expired, with the generation that let it go.
    let output = &restored.outputs("old-producer").unwrap()[0];
    assert!(output.expired_at_ms.is_some() && output.bytes.is_empty());
    let only = Rerun {
        parent: "old".into(),
        seeds: vec!["consumer".into()],
        downstream: false,
        upstream: false,
        partitions: None,
    };
    match restored.preview_rerun(&plan, &only) {
        Err(Error::Invalid(found)) => assert_eq!(found[0].code, "RERUN_INPUT_EXPIRED"),
        other => panic!("expected RERUN_INPUT_EXPIRED, got {other:?}"),
    }
    // The applied policy goes on: the newer run's values go in their turn.
    restored
        .set_maintenance(MaintenanceSettings {
            batch: 256,
            ..MaintenanceSettings::default()
        })
        .unwrap();
    let reaper = self::worker(&mut restored);
    copy.controls.advance(2 * DAY + SLACK);
    let expired = run_job(
        &mut restored,
        &copy.controls,
        &reaper,
        MaintenanceKind::RetentionValues,
    );
    assert_eq!(expired, ["new-consumer:return", "new-producer:return"]);
}

fn conservative<B: Backend>(h: &mut Harness<B>) {
    let mut e = engine(h);
    let worker = worker(&mut e);
    let plan = plan_of(vec![
        scoped("loads", vec![asset("table", None)], false),
        task("plain"),
    ]);
    e.submit(&plan, &request("r1")).unwrap();
    finish(&mut e, &worker, &inline_value);
    h.controls.advance(30 * DAY);
    // No explicit rule: nothing is due and nothing expires.
    assert!(!e.value_policy().unwrap().active());
    h.controls.advance(
        e.maintenance_settings()
            .interval_ms(MaintenanceKind::RetentionValues),
    );
    assert_eq!(e.claim_maintenance(&worker, VALUES, LEASE).unwrap(), None);
    // Nor does the sweep run without `orphans.sweep`.
    assert_eq!(e.claim_maintenance(&worker, SWEEP, LEASE).unwrap(), None);
    // With a rule, the value bound to an asset stays (until asset
    // retention says which versions go).
    apply(
        &mut e,
        vec![("values", vec![rule("keep-for", json!("1d"))])],
    );
    let items = run_job(
        &mut e,
        &h.controls,
        &worker,
        MaintenanceKind::RetentionValues,
    );
    assert_eq!(items, ["r1-plain:return"]);
    assert_eq!(e.outputs("r1-loads").unwrap()[0].expired_at_ms, None);
    // A pinned run keeps its values.
    e.submit(&plan, &request("r2")).unwrap();
    finish(&mut e, &worker, &inline_value);
    e.pin_run("r2", None).unwrap();
    h.controls.advance(2 * DAY);
    assert!(
        run_job(
            &mut e,
            &h.controls,
            &worker,
            MaintenanceKind::RetentionValues
        )
        .is_empty()
    );
}

fn shared_object<B: Backend>(h: &mut Harness<B>) {
    let mut e = engine(h);
    let worker = worker(&mut e);
    let plan = plan_of(vec![task("producer")]);
    let bytes = b"one object named twice";
    let external = || Output::external("return", &codec(), artifact(bytes));
    for name in ["r1", "r2"] {
        e.submit(&plan, &request(name)).unwrap();
        finish(&mut e, &worker, &external);
        h.controls.advance(SLACK);
    }
    apply(
        &mut e,
        vec![
            ("values", vec![rule("keep-last", json!(1))]),
            (
                "orphans",
                vec![rule("sweep", json!(true)), rule("grace", json!("1d"))],
            ),
        ],
    );
    past_grace(&h.controls);
    let items = run_job(
        &mut e,
        &h.controls,
        &worker,
        MaintenanceKind::RetentionValues,
    );
    assert_eq!(items, ["r1-producer:return"]);
    // r2 still names the object: never condemned.
    let object = [listed(bytes, OLD)];
    let (page, deleted) = sweep(&mut e, &h.controls, &worker, &object);
    assert!(page.condemned.is_empty() && deleted.is_empty());
    assert_eq!(condemned_state(&mut e, bytes), None);
    // Once both values expired, the object is condemned, then deleted by a
    // later pass.
    apply(
        &mut e,
        vec![
            ("values", vec![rule("keep-last", json!(0))]),
            (
                "orphans",
                vec![rule("sweep", json!(true)), rule("grace", json!("1d"))],
            ),
        ],
    );
    let items = run_job(
        &mut e,
        &h.controls,
        &worker,
        MaintenanceKind::RetentionValues,
    );
    assert_eq!(items, ["r2-producer:return"]);
    let (page, deleted) = sweep(&mut e, &h.controls, &worker, &object);
    assert_eq!(page.condemned, [blob_digest(bytes)]);
    assert!(deleted.is_empty());
    assert_eq!(
        condemned_state(&mut e, bytes),
        Some(CondemnedState::Condemned)
    );
    let (_, deleted) = sweep(&mut e, &h.controls, &worker, &object);
    assert_eq!(deleted, [blob_digest(bytes)]);
    assert_eq!(
        condemned_state(&mut e, bytes),
        Some(CondemnedState::Deleted)
    );
    // The store no longer lists it; after the grace the row goes too.
    h.controls.advance(DAY + SLACK);
    sweep(&mut e, &h.controls, &worker, &[]);
    assert_eq!(condemned_state(&mut e, bytes), None);
}

fn grace<B: Backend>(h: &mut Harness<B>) {
    let mut e = engine(h);
    let worker = worker(&mut e);
    apply(
        &mut e,
        vec![(
            "orphans",
            vec![rule("sweep", json!(true)), rule("grace", json!("1d"))],
        )],
    );
    past_grace(&h.controls);
    let objects = [listed(b"old orphan", OLD), listed(b"young orphan", YOUNG)];
    let (page, _) = sweep(&mut e, &h.controls, &worker, &objects);
    assert_eq!(page.condemned, [blob_digest(b"old orphan")]);
    let (page, deleted) = sweep(&mut e, &h.controls, &worker, &objects);
    assert!(page.condemned.is_empty());
    assert_eq!(deleted, [blob_digest(b"old orphan")]);
    assert_eq!(condemned_state(&mut e, b"young orphan"), None);
    // The sweep follows its setting: off, it is not claimable.
    apply(&mut e, vec![("orphans", vec![rule("sweep", json!(false))])]);
    h.controls.advance(DAY);
    assert_eq!(e.claim_maintenance(&worker, SWEEP, LEASE).unwrap(), None);
}

fn condemned_race<B: Backend>(h: &mut Harness<B>) {
    let mut e = engine(h);
    let worker = worker(&mut e);
    apply(
        &mut e,
        vec![(
            "orphans",
            vec![rule("sweep", json!(true)), rule("grace", json!("1d"))],
        )],
    );
    past_grace(&h.controls);
    let bytes = b"an object condemned while a task makes it again";
    let (page, _) = sweep(&mut e, &h.controls, &worker, &[listed(bytes, OLD)]);
    assert_eq!(page.condemned, [blob_digest(bytes)]);

    let plan = plan_of(vec![task("producer")]);
    let run = e.submit(&plan, &request("racing")).unwrap();
    let admitted = admit(&mut e, &worker, &id(&run, "producer"));
    let mut envelope = succeed(&admitted, "racing-producer");
    envelope.outputs = vec![Output::external("return", &codec(), artifact(bytes))];
    // Told to store it again; nothing was written.
    let rows = match e.complete(&envelope) {
        Err(Error::StoreAgain(rows)) => rows,
        other => panic!("expected StoreAgain, got {other:?}"),
    };
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].state, CondemnedState::Condemned);
    assert!(e.outputs("racing-producer").unwrap().is_empty());
    // The worker confirms the object and records it; the completion then
    // succeeds and the next pass keeps the object.
    assert!(e.stored_again(&rows[0]).unwrap());
    assert_eq!(condemned_state(&mut e, bytes), None);
    e.complete(&envelope).unwrap();
    assert_eq!(e.outputs("racing-producer").unwrap().len(), 1);
    let (page, deleted) = sweep(&mut e, &h.controls, &worker, &[listed(bytes, OLD)]);
    assert!(page.condemned.is_empty() && deleted.is_empty());

    // A row observed before it changed is not taken as stored again.
    let other = b"another orphan";
    sweep(&mut e, &h.controls, &worker, &[listed(other, OLD)]);
    let observed = e
        .condemned(STORE, None, 100)
        .unwrap()
        .into_iter()
        .find(|row| row.digest == blob_digest(other))
        .unwrap();
    let (_, deleted) = sweep(&mut e, &h.controls, &worker, &[listed(other, OLD)]);
    assert_eq!(deleted, [blob_digest(other)]);
    assert!(!e.stored_again(&observed).unwrap());
}

fn plan_retention<B: Backend>(h: &mut Harness<B>) {
    let mut e = engine(h);
    let worker = worker(&mut e);
    let old = plan_of(vec![task("a")]);
    let new = plan_of(vec![task("a"), task("b")]);
    let first = e.submit(&old, &request("first")).unwrap();
    finish(&mut e, &worker, &inline_value);
    h.controls.advance(SLACK);
    let second = e.submit(&new, &request("second")).unwrap();
    finish(&mut e, &worker, &inline_value);
    assert_ne!(first.revision, second.revision);
    // Runs go after a day; a plan revision only removed runs used goes
    // three days after its newest run finished.
    apply(
        &mut e,
        vec![
            ("runs", vec![rule("keep-for", json!("1d"))]),
            ("plans", vec![rule("keep-for", json!("3d"))]),
        ],
    );
    h.controls.advance(DAY + SLACK);
    e.pin_run("second", None).unwrap();
    let removed = run_job(&mut e, &h.controls, &worker, MaintenanceKind::RetentionRuns);
    assert_eq!(removed, ["first"]);
    // Its run finished less than plans.keep-for ago: kept.
    assert!(e.plan_document(&first.revision).unwrap().is_some());
    h.controls.advance(2 * DAY + SLACK);
    let removed = run_job(&mut e, &h.controls, &worker, MaintenanceKind::RetentionRuns);
    assert_eq!(removed, std::slice::from_ref(&first.revision));
    assert!(e.plan_document(&first.revision).unwrap().is_none());
    // The pinned run's revision stays.
    assert!(e.plan_document(&second.revision).unwrap().is_some());
    assert!(e.run_summary("second").unwrap().is_some());
}
