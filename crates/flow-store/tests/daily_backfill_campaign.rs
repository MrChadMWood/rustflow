#![cfg(target_os = "linux")]

use flow_core::partition::backfill_campaign::{
    AdmissionPolicy, ApplyOrdering, DailyCampaign, DailyCampaignSpec, Reprocessing, StageProducer,
};
use flow_model::{
    identity::blob_digest,
    native_consumption::{
        ConsumptionConfirmation, ConsumptionScope, ProtectedConsumptionHistory,
        ProtectedConsumptionReconciliation, ReconcileConsumption,
    },
    native_task::{Cancellation, TaskCommands},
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
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("rf-daily-campaign-{}", std::process::id()));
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
            definition: blob_digest(b"exact stage producer"),
            output_contract: blob_digest(b"exact stage output"),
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
    let scratch = Scratch::new();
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
