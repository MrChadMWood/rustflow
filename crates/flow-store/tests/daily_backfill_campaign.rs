#![cfg(target_os = "linux")]

use flow_core::partition::backfill_campaign::{
    AdmissionPolicy, ApplyOrdering, DailyCampaign, DailyCampaignSpec, LOCAL_STAGE_DEFINITION,
    LOCAL_STAGE_OUTPUT, Reprocessing, StageProducer,
};
use flow_model::{
    identity::blob_digest,
    native_consumption::{
        ConsumptionConfirmation, ConsumptionScope, ProtectedConsumptionHistory,
        ProtectedConsumptionReconciliation, ReconcileConsumption,
    },
    native_task::{Cancellation, LossPolicy, Recovery, TaskCommands},
    protected_admission::StableKey,
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{
        SqliteTaskStore,
        backfill_campaign::{CampaignApplyTarget, StagedDay},
    },
};
use std::{
    fs,
    num::NonZeroU64,
    os::unix::fs::DirBuilderExt,
    path::PathBuf,
    sync::Barrier,
    thread,
    time::{Duration, Instant},
};

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let dir =
            std::env::temp_dir().join(format!("rf-daily-campaign-{name}-{}", std::process::id()));
        fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn campaign(target: &CampaignApplyTarget) -> DailyCampaign {
    DailyCampaign::prepare(DailyCampaignSpec {
        version: 1,
        campaign: "historical-orders".into(),
        first_day: 20_000,
        last_day: 20_999,
        producer: StageProducer {
            task: "fetch".into(),
            definition: blob_digest(LOCAL_STAGE_DEFINITION),
            output_contract: blob_digest(LOCAL_STAGE_OUTPUT),
            source_snapshot: blob_digest(b"source version"),
        },
        apply_scope: target.pin().unwrap(),
        reprocessing: Reprocessing::AllSelected,
        ordering: ApplyOrdering::PreviousDayFromScopeOrigin,
        admission: AdmissionPolicy {
            request_page_days: 2,
            max_active_fetches: 2,
            max_unsettled_stage_days: 3,
            max_stage_bytes_per_day: 8192,
            max_unsettled_stage_bytes: 3 * 8192,
        },
    })
    .unwrap()
}

#[test]
fn native_campaign_fences_concurrent_stages_and_reopens_original_ordered_apply() {
    let scratch = Scratch::new("handoff");
    let db = scratch.0.join("campaign.sqlite");
    let mut store =
        SqliteTaskStore::initialize(&db, "workspace:r128:f408e4db11eeed42cbbef7db64882fba")
            .unwrap();
    let namespace = store.deployment().namespace.clone();
    let cas_path = scratch.0.join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas_path).unwrap();
    let cas = LocalArtifacts::initialize(&cas_path, &namespace).unwrap();
    let target = CampaignApplyTarget {
        scope: ConsumptionScope::new(
            &namespace,
            "merge",
            "local-target",
            "origin",
            NonZeroU64::MIN,
        )
        .unwrap(),
        definition: blob_digest(b"protected merge adapter"),
        destination_identity: blob_digest(b"exact destination"),
    };
    let campaign = campaign(&target);
    let key = campaign.trigger();
    let original = store.trigger_cursor(key).unwrap();
    let forged = campaign.prepare_page(&original).unwrap().unwrap();
    assert!(store.accept_trigger_evaluation(&forged).is_err());
    store.register_daily_campaign(&campaign, &target).unwrap();
    let (_, status) = store.inspect_daily_campaign(key).unwrap();
    assert_eq!(
        (
            status.requested,
            status.queued_through,
            status.active_fetch_reservations
        ),
        (1_000, 0, 0)
    );
    let first = store
        .queue_daily_campaign_page(key, &original)
        .unwrap()
        .unwrap();
    let second = store
        .queue_daily_campaign_page(key, &first)
        .unwrap()
        .unwrap();
    assert!(store.queue_daily_campaign_page(key, &second).is_err());
    assert_eq!(
        store.queue_daily_campaign_page(key, &original).unwrap(),
        Some(first)
    );
    let request = &forged.requests[0];
    assert!(store.pending_trigger_requests(64).unwrap().is_empty());
    assert!(store.create_or_get_trigger_run(key, request).is_err());
    let simultaneous = Barrier::new(3);
    let admissions = thread::scope(|threads| {
        let workers = [0, 1].map(|index| {
            threads.spawn({
                let db = &db;
                let simultaneous = &simultaneous;
                move || {
                    let mut writer = SqliteTaskStore::open(db).unwrap();
                    let worker = writer.register_worker(&format!("fetch-{index}")).unwrap();
                    let invocation = writer
                        .issue_daily_campaign_stage(key, index)
                        .unwrap()
                        .unwrap();
                    assert!(
                        writer
                            .claim(&invocation.id, &worker, 60_000)
                            .unwrap()
                            .is_none()
                    );
                    let admitted = writer
                        .claim_daily_campaign_stage(&invocation.id, &worker, 60_000)
                        .unwrap()
                        .unwrap();
                    simultaneous.wait();
                    admitted
                }
            })
        });
        simultaneous.wait();
        assert!(store.issue_daily_campaign_stage(key, 2).unwrap().is_none());
        assert_eq!(
            store
                .inspect_daily_campaign(key)
                .unwrap()
                .1
                .active_fetch_reservations,
            2
        );
        workers.map(|worker| worker.join().unwrap())
    });
    let deadline = || Instant::now() + Duration::from_secs(5);
    let stage = |bytes: &'static [u8]| StagedDay::Artifact {
        reference: cas.install(bytes, 8192, deadline()).unwrap(),
    };
    let later = stage(br#"[["B",2],["A",3]]"#);
    let later_receipt = store
        .complete_daily_campaign_stage(&admissions[1].fence, &later, &cas, deadline())
        .unwrap();
    assert!(
        store
            .prepare_daily_campaign_apply(key, 1, &later_receipt.completion.commit)
            .unwrap()
            .is_none()
    );
    let earlier = stage(br#"[["A",1],["C",7]]"#);
    let earlier_receipt = store
        .complete_daily_campaign_stage(&admissions[0].fence, &earlier, &cas, deadline())
        .unwrap();
    assert!(
        store
            .prepare_daily_campaign_apply(key, 0, &later_receipt.completion.commit)
            .is_err()
    );
    let plan = store
        .prepare_daily_campaign_apply(key, 0, &earlier_receipt.completion.commit)
        .unwrap()
        .unwrap();
    let worker = store.register_worker("dest").unwrap();
    assert!(store.submit(&plan.invocation).is_err());
    assert!(
        store
            .claim(&plan.invocation.id, &worker, 60_000)
            .unwrap()
            .is_none()
    );
    let writes = flow_model::protected_admission::WriteSet::new(
        StableKey::new(&namespace).unwrap(),
        &[flow_model::protected_admission::WriteScope::Resource(
            StableKey::new("local-target").unwrap(),
        )],
    )
    .unwrap();
    assert!(
        store
            .reserve_gated_consumption(
                &plan.invocation.id,
                &worker,
                60_000,
                &plan.intent.admission(writes).unwrap(),
                &plan.intent,
            )
            .unwrap()
            .is_none()
    );
    let fence = store
        .reserve_daily_campaign_apply(&plan, &worker, 60_000)
        .unwrap()
        .unwrap();
    let confirmation = ConsumptionConfirmation::for_intent(
        &plan.intent,
        &blob_digest(b"durable original destination receipt"),
        2,
    )
    .unwrap();
    assert!(
        store
            .confirm_daily_campaign_apply(&fence, &confirmation, |_| true)
            .is_err()
    );
    assert!(store.authorize_gated_dispatch(&fence).unwrap());
    assert!(!store.authorize_gated_dispatch(&fence).unwrap());
    assert_eq!(
        store.cancel(&plan.invocation.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    drop(store);

    let mut reopened = SqliteTaskStore::open(&db).unwrap();
    let third = reopened
        .issue_daily_campaign_stage(key, 2)
        .unwrap()
        .unwrap();
    let next = reopened
        .claim_daily_campaign_stage(&third.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    let empty = reopened
        .complete_daily_campaign_stage(&next.fence, &StagedDay::CompletedEmpty, &cas, deadline())
        .unwrap();
    assert!(
        reopened
            .issue_daily_campaign_stage(key, 3)
            .unwrap()
            .is_none()
    );
    assert!(
        !reopened
            .settle_daily_campaign_day(key, 2, &empty.completion.commit)
            .unwrap()
    );
    let replay = reopened
        .prepare_daily_campaign_apply(key, 0, &earlier_receipt.completion.commit)
        .unwrap()
        .unwrap();
    assert_eq!(
        (replay.invocation, replay.stage_receipt, replay.intent),
        (
            plan.invocation.clone(),
            earlier_receipt.clone(),
            plan.intent.clone()
        )
    );
    assert!(
        reopened
            .reserve_daily_campaign_apply(&plan, &worker, 60_000)
            .unwrap()
            .is_none()
    );
    assert!(
        reopened
            .prepare_daily_campaign_apply(key, 1, &later_receipt.completion.commit)
            .unwrap()
            .is_none()
    );
    let held = reopened
        .inspect_held_consumption(&plan.invocation.id)
        .unwrap()
        .unwrap();
    assert_eq!(held.hold.summary.attempt, fence.attempt);
    let recovery = ReconcileConsumption {
        authority: reopened.deployment().clone(),
        held,
        actor: StableKey::new("owner").unwrap(),
        reason: StableKey::new("original-receipt-reopened").unwrap(),
        commit: StableKey::new("original-apply-0").unwrap(),
        confirmation,
    };
    let reconciled = reopened.reconcile_consumption(&recovery, |_| true).unwrap();
    assert_eq!(
        reopened
            .reconcile_consumption(&recovery, |_| panic!("replay never calls destination"))
            .unwrap(),
        reconciled
    );
    assert!(
        reopened
            .settle_daily_campaign_day(key, 0, &earlier_receipt.completion.commit)
            .unwrap()
    );
    let next_apply = reopened
        .prepare_daily_campaign_apply(key, 1, &later_receipt.completion.commit)
        .unwrap()
        .unwrap();
    let next_fence = reopened
        .reserve_daily_campaign_apply(&next_apply, &worker, 60_000)
        .unwrap()
        .unwrap();
    assert!(reopened.authorize_gated_dispatch(&next_fence).unwrap());
    assert!(
        reopened
            .confirm_daily_campaign_apply(&next_fence, &recovery.confirmation, |_| panic!(
                "crossed original"
            ))
            .is_err()
    );
    let no_change = ConsumptionConfirmation::for_intent(
        &next_apply.intent,
        &blob_digest(b"durable no-change confirmation"),
        0,
    )
    .unwrap();
    reopened
        .confirm_daily_campaign_apply(&next_fence, &no_change, |_| true)
        .unwrap();
    assert!(
        reopened
            .settle_daily_campaign_day(key, 1, &later_receipt.completion.commit)
            .unwrap()
    );
    assert!(
        reopened
            .settle_daily_campaign_day(key, 2, &empty.completion.commit)
            .unwrap()
    );
    let (_, status) = reopened.inspect_daily_campaign(key).unwrap();
    assert_eq!((status.settled_through, status.queued_through), (3, 4));
    reopened.cancel_daily_campaign(key, "finish").unwrap();
    assert!(
        reopened
            .issue_daily_campaign_stage(key, 3)
            .unwrap()
            .is_none()
    );
    assert!(reopened.queue_daily_campaign_page(key, &second).is_err());
    assert!(reopened.cancel_daily_campaign(key, "different").is_err());
}

#[test]
fn retry_safe_fetch_reopens_one_reservation_and_rejects_stale_acceptance() {
    let scratch = Scratch::new("stage-restart");
    let db = scratch.0.join("campaign.sqlite");
    let namespace = "workspace:r128:f408e4db11eeed42cbbef7db64882fba";
    let mut original = SqliteTaskStore::initialize(&db, namespace).unwrap();
    let cas_path = scratch.0.join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas_path).unwrap();
    let cas = LocalArtifacts::initialize(&cas_path, namespace).unwrap();
    let target = CampaignApplyTarget {
        scope: ConsumptionScope::new(namespace, "merge", "target", "origin", NonZeroU64::MIN)
            .unwrap(),
        definition: blob_digest(b"protected destination"),
        destination_identity: blob_digest(b"exact destination"),
    };
    let campaign = campaign(&target);
    let key = campaign.trigger();
    original
        .register_daily_campaign(&campaign, &target)
        .unwrap();
    original
        .queue_daily_campaign_page(key, &Default::default())
        .unwrap()
        .unwrap();
    let invocation = original
        .issue_daily_campaign_stage(key, 0)
        .unwrap()
        .unwrap();
    assert_eq!(invocation.loss_policy, LossPolicy::RetrySafe);
    let worker = original.register_worker("fetch-1").unwrap();
    let first = original
        .claim_daily_campaign_stage(&invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    original.abandon_daily_campaign_fetch(&first.fence).unwrap();
    let lost = original
        .claim_daily_campaign_stage(&invocation.id, &worker, 1)
        .unwrap()
        .unwrap();
    assert_eq!(lost.fence.epoch, first.fence.epoch + 1);
    drop(original);

    let mut reopened = SqliteTaskStore::open(&db).unwrap();
    thread::sleep(Duration::from_millis(15));
    assert_eq!(
        reopened.recover_expired(&invocation.id).unwrap(),
        Recovery::Ready
    );
    let (_, position) = reopened.inspect_daily_campaign(key).unwrap();
    assert_eq!(position.active_fetch_reservations, 1);
    assert_eq!(
        reopened.issue_daily_campaign_stage(key, 0).unwrap(),
        Some(invocation.clone())
    );
    let replacement = reopened.register_worker("fetch-2").unwrap();
    assert!(
        reopened
            .claim(&invocation.id, &replacement, 60_000)
            .unwrap()
            .is_none()
    );
    let current = reopened
        .claim_daily_campaign_stage(&invocation.id, &replacement, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(current.fence.epoch, lost.fence.epoch + 1);
    let deadline = || Instant::now() + Duration::from_secs(5);
    let value = StagedDay::Artifact {
        reference: cas
            .install(
                b"[{\"key\":\"one\",\"value\":2}]".as_slice(),
                8192,
                deadline(),
            )
            .unwrap(),
    };
    assert!(reopened.abandon_daily_campaign_fetch(&lost.fence).is_err());
    assert!(
        reopened
            .complete_daily_campaign_stage(&lost.fence, &value, &cas, deadline())
            .is_err()
    );
    assert!(
        reopened
            .daily_campaign_stage_result(key, 0)
            .unwrap()
            .is_none()
    );
    let receipt = reopened
        .complete_daily_campaign_stage(&current.fence, &value, &cas, deadline())
        .unwrap();

    let invalid = reopened
        .issue_daily_campaign_stage(key, 1)
        .unwrap()
        .unwrap();
    let invalid = reopened
        .claim_daily_campaign_stage(&invalid.id, &replacement, 60_000)
        .unwrap()
        .unwrap();
    let failed = reopened
        .reject_daily_campaign_stage_rows(&invalid.fence)
        .unwrap();
    assert_eq!(
        reopened
            .inspect_daily_campaign(key)
            .unwrap()
            .1
            .active_fetch_reservations,
        0
    );
    drop(reopened);
    let mut reopened = SqliteTaskStore::open(&db).unwrap();
    assert_eq!(
        reopened.daily_campaign_stage_result(key, 0).unwrap(),
        Some((receipt.clone(), value))
    );
    assert_eq!(
        reopened.daily_campaign_stage_failure(key, 1).unwrap(),
        Some(failed)
    );
    assert!(
        reopened
            .claim_daily_campaign_stage(&invalid.invocation.id, &replacement, 60_000)
            .unwrap()
            .is_none()
    );
    assert!(
        !reopened
            .settle_daily_campaign_day(key, 1, "no-success")
            .unwrap()
    );
}
