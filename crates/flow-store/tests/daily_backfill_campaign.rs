#![cfg(target_os = "linux")]

use flow_core::partition::backfill_campaign::{
    AdmissionPolicy, ApplyOrdering, DailyCampaign, DailyCampaignSpec, LOCAL_APPLY_DEFINITION,
    LOCAL_STAGE_DEFINITION, LOCAL_STAGE_OUTPUT, MAX_DECLARATION_BYTES, RegisteredDaySelection,
    Reprocessing, StageProducer, local_apply_confirmation,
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
        CommandError, SqliteTaskStore,
        backfill_campaign::{CampaignApplyTarget, CampaignStageRepair, StagedDay},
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
        registered_selection: None,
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
fn durable_registered_declaration_exceeds_old_limit_and_refuses_oversized_retained_bytes() {
    let scratch = Scratch::new("sparse-declaration");
    let db = scratch.0.join("campaign.sqlite");
    let workspace = "workspace:r128:f408e4db11eeed42cbbef7db64882fba";
    let mut store = SqliteTaskStore::initialize(&db, workspace).unwrap();
    let target = CampaignApplyTarget {
        scope: ConsumptionScope::new(workspace, "merge", "orders", "origin", NonZeroU64::MIN)
            .unwrap(),
        definition: blob_digest(LOCAL_APPLY_DEFINITION),
        destination_identity: blob_digest(b"local destination"),
    };
    let mut spec = campaign(&target).spec().clone();
    spec.version = 2;
    spec.ordering = ApplyOrdering::PreviousSelectedDayFromScopeOrigin;
    let days: Vec<_> = (20_000..=20_998).step_by(2).collect();
    spec.last_day = *days.last().unwrap();
    spec.registered_selection = Some(
        RegisteredDaySelection::from_days(
            workspace.into(),
            format!(
                "partition_space:{}",
                blob_digest(b"fragmented sparse space")
            ),
            format!(
                "partition_membership:{}",
                blob_digest(b"registered membership")
            ),
            days,
        )
        .unwrap(),
    );
    let campaign = DailyCampaign::prepare(spec).unwrap();
    assert!(campaign.canonical_bytes().len() > 2_048);
    store.register_daily_campaign(&campaign, &target).unwrap();
    let key = campaign.trigger();
    store
        .queue_daily_campaign_page(key, &store.trigger_cursor(key).unwrap())
        .unwrap();
    drop(store);

    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    let (retained, position, members, next) =
        reader.inspect_daily_campaign_members(key, 0).unwrap();
    assert_eq!(retained.canonical_bytes(), campaign.canonical_bytes());
    assert_eq!(position.requested, 500);
    assert_eq!(position.queued_through, 2);
    assert_eq!(members[0].day, 20_000);
    assert_eq!(members[1].day, 20_002);
    assert_eq!(next, Some(2));
    drop(reader);

    let raw = rusqlite::Connection::open(&db).unwrap();
    let too_large = MAX_DECLARATION_BYTES as i64 + 1;
    let replace = "UPDATE daily_campaign SET declaration = zeroblob(?1)";
    assert!(raw.execute(replace, [too_large]).is_err());
    raw.pragma_update(None, "ignore_check_constraints", true)
        .unwrap();
    raw.execute(replace, [too_large]).unwrap();
    drop(raw);
    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    assert!(matches!(
        reader.inspect_daily_campaign(key),
        Err(CommandError::Format)
    ));
}

#[test]
fn campaign_store_refuses_previous_ordinary_sqlite_format() {
    let scratch = Scratch::new("old-format");
    let db = scratch.0.join("campaign.sqlite");
    let store = SqliteTaskStore::initialize(&db, "workspace").unwrap();
    drop(store);
    let raw = rusqlite::Connection::open(&db).unwrap();
    assert_eq!(
        raw.pragma_query_value(None, "user_version", |row| row.get::<_, i32>(0))
            .unwrap(),
        100
    );
    raw.pragma_update(None, "user_version", 99).unwrap();
    drop(raw);
    assert!(matches!(
        SqliteTaskStore::open_read_only(&db),
        Err(CommandError::Format)
    ));
    assert!(matches!(
        SqliteTaskStore::open(&db),
        Err(CommandError::Format)
    ));
}

#[test]
fn passive_campaign_copy_validates_exact_pages_ordered_receipts_and_artifacts() {
    check_passive_campaign_copy("passive-copy", [20_000, 20_001, 20_002], false);
}

#[test]
fn passive_registered_campaign_copy_preserves_selected_days_and_receipts() {
    check_passive_campaign_copy("registered-copy", [20_000, 20_002, 20_005], true);
}

fn check_passive_campaign_copy(name: &str, days: [i64; 3], registered: bool) {
    let scratch = Scratch::new(name);
    let db = scratch.0.join("campaign.sqlite");
    let copy = scratch.0.join("copy.sqlite");
    let mut store =
        SqliteTaskStore::initialize(&db, "workspace:r128:f408e4db11eeed42cbbef7db64882fba")
            .unwrap();
    let original = store.deployment().clone();
    let cas_path = scratch.0.join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas_path).unwrap();
    let cas = LocalArtifacts::initialize(&cas_path, &original.namespace).unwrap();
    let target = CampaignApplyTarget {
        scope: ConsumptionScope::new(
            &original.namespace,
            "merge",
            "orders",
            "origin",
            NonZeroU64::MIN,
        )
        .unwrap(),
        definition: blob_digest(LOCAL_APPLY_DEFINITION),
        destination_identity: blob_digest(b"local destination"),
    };
    let mut spec = campaign(&target).spec().clone();
    spec.last_day = days[2];
    if registered {
        spec.version = 2;
        spec.ordering = ApplyOrdering::PreviousSelectedDayFromScopeOrigin;
        spec.registered_selection = Some(
            RegisteredDaySelection::from_days(
                original.namespace.clone(),
                format!(
                    "partition_space:{}",
                    blob_digest(b"registered sparse space")
                ),
                format!(
                    "partition_membership:{}",
                    blob_digest(b"registered membership")
                ),
                days.into(),
            )
            .unwrap(),
        );
    }
    let campaign = DailyCampaign::prepare(spec).unwrap();
    let key = campaign.trigger();
    store.register_daily_campaign(&campaign, &target).unwrap();
    let cursor = store
        .queue_daily_campaign_page(key, &store.trigger_cursor(key).unwrap())
        .unwrap()
        .unwrap();
    store
        .queue_daily_campaign_page(key, &cursor)
        .unwrap()
        .unwrap();
    let worker = store.register_worker("fetch-and-apply").unwrap();
    let deadline = || Instant::now() + Duration::from_secs(5);
    let mut apply_commits = Vec::new();
    for index in 0..3 {
        let stage = store
            .issue_daily_campaign_stage(key, index)
            .unwrap()
            .unwrap();
        let fence = store
            .claim_daily_campaign_stage(&stage.id, &worker, 60_000)
            .unwrap()
            .unwrap()
            .fence;
        let value = if index == 1 {
            StagedDay::CompletedEmpty
        } else {
            StagedDay::Artifact {
                reference: cas
                    .install(
                        br#"[{"key":"order","value":1}]"#.as_slice(),
                        8192,
                        deadline(),
                    )
                    .unwrap(),
            }
        };
        let receipt = store
            .complete_daily_campaign_stage(&fence, &value, &cas, deadline())
            .unwrap();
        let stage_commit = &receipt.completion.commit;
        if let Some(plan) = store
            .prepare_daily_campaign_apply(key, index, stage_commit)
            .unwrap()
        {
            let apply = store
                .reserve_daily_campaign_apply(&plan, &worker, 60_000)
                .unwrap()
                .unwrap();
            assert!(store.authorize_gated_dispatch(&apply).unwrap());
            if index == 0 {
                assert!(
                    store
                        .deactivate_local_preview(&original.incarnation)
                        .is_err()
                );
            }
            let day = campaign.member(index).unwrap().day;
            let confirmation = local_apply_confirmation(
                &target.destination_identity,
                day,
                &plan.intent,
                u64::from(index == 0),
            )
            .unwrap();
            let receipt = store
                .confirm_daily_campaign_apply(&apply, &confirmation, |_| true)
                .unwrap();
            let forged = local_apply_confirmation(
                &blob_digest(b"other destination"),
                day,
                &plan.intent,
                confirmation.changed_rows(),
            )
            .unwrap();
            apply_commits.push((receipt.completion.commit, forged));
        }
        assert!(
            store
                .settle_daily_campaign_day(key, index, stage_commit)
                .unwrap()
        );
    }
    assert!(
        SqliteTaskStore::copy_local_preview(&db, &copy, &original.incarnation, Some(&cas)).is_err()
    );
    store
        .deactivate_local_preview(&original.incarnation)
        .unwrap();
    drop(store);
    assert!(SqliteTaskStore::restore_inactive(&db, &copy).is_err());
    assert!(SqliteTaskStore::copy_local_preview(&db, &copy, &original.incarnation, None).is_err());
    let empty_cas_path = scratch.0.join("empty-cas");
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&empty_cas_path)
        .unwrap();
    let empty_cas = LocalArtifacts::initialize(&empty_cas_path, &original.namespace).unwrap();
    assert!(
        SqliteTaskStore::copy_local_preview(&db, &copy, &original.incarnation, Some(&empty_cas))
            .is_err()
    );
    assert!(!copy.exists());

    for (label, edit) in [
        ("pin", "UPDATE daily_campaign SET pin = zeroblob(32)"),
        ("cursor", "UPDATE trigger_evaluation SET cursor = X'00' WHERE revision = 2"),
        ("ordinal", "UPDATE trigger_evaluation_request SET ordinal = 2 WHERE ordinal = 1"),
        ("payload", "UPDATE trigger_request_intent SET payload = X'00' WHERE position = 2"),
        ("delivery", "UPDATE trigger_request_intent SET pending = 1 WHERE position = 2"),
        ("empty", "UPDATE daily_campaign_stage SET stage_commit = NULL WHERE member_index = 1"),
        ("bundle", "UPDATE accepted SET (bundle,digest) = (SELECT bundle,digest FROM accepted
                    JOIN daily_campaign_stage ON commit_id = stage_commit WHERE member_index = 0)
                    WHERE commit_id = (SELECT stage_commit FROM daily_campaign_stage WHERE member_index = 1)"),
        ("frontier", "UPDATE daily_campaign SET settled_prefix = 2"),
        ("consumption", "DELETE FROM consumed_input WHERE commit_id IN
                         (SELECT commit_id FROM accepted JOIN daily_campaign_apply USING (run,revision,task)
                          WHERE member_index = 2)"),
        ("order", "UPDATE write_reservation SET generation = 3 WHERE generation = 1;
                   UPDATE write_reservation SET generation = 1 WHERE generation = 2;
                   UPDATE write_reservation SET generation = 2 WHERE generation = 3"),
    ] {
        let damaged = scratch.0.join(format!("{label}.sqlite"));
        fs::copy(&db, &damaged).unwrap();
        rusqlite::Connection::open(&damaged).unwrap().execute_batch(edit).unwrap();
        assert!(SqliteTaskStore::copy_local_preview(&damaged, &copy, &original.incarnation, Some(&cas)).is_err(), "{label}");
        assert!(!copy.exists(), "{label}");
    }
    let damaged = scratch.0.join("destination-receipt.sqlite");
    fs::copy(&db, &damaged).unwrap();
    let (commit, forged) = &apply_commits[1];
    rusqlite::Connection::open(&damaged)
        .unwrap()
        .execute(
            "UPDATE accepted SET consumption = ?2, digest = ?3 WHERE commit_id = ?1",
            rusqlite::params![commit, forged.canonical_json(), forged.outcome_digest()],
        )
        .unwrap();
    assert!(
        SqliteTaskStore::copy_local_preview(&damaged, &copy, &original.incarnation, Some(&cas))
            .is_err()
    );
    assert!(!copy.exists());

    let restored =
        SqliteTaskStore::copy_local_preview(&db, &copy, &original.incarnation, Some(&cas)).unwrap();
    assert_ne!(restored.incarnation, original.incarnation);
    let mut reader = SqliteTaskStore::open(&copy).unwrap();
    assert_eq!(
        reader
            .validate_local_preview_restore(&restored.incarnation, Some(&cas))
            .unwrap(),
        restored
    );
    let (retained, position, members, next) =
        reader.inspect_daily_campaign_members(key, 1).unwrap();
    assert_eq!(retained.canonical_bytes(), campaign.canonical_bytes());
    assert_eq!(position.settled_through, 3);
    assert_eq!(next, None);
    assert_eq!(
        members.iter().map(|member| member.day).collect::<Vec<_>>(),
        days[1..]
    );
    let empty = members[0].settled_evidence.as_ref().unwrap();
    assert_eq!(empty.stage, StagedDay::CompletedEmpty);
    assert!(empty.destination_receipt.is_none() && empty.confirmation.is_none());
    let no_change = members[1].settled_evidence.as_ref().unwrap();
    let receipt = no_change.destination_receipt.as_ref().unwrap();
    assert_eq!(receipt.completion.fence.deployment, original);
    assert_eq!(receipt.completion.commit, apply_commits[1].0);
    assert_eq!(no_change.confirmation.as_ref().unwrap().changed_rows(), 0);
    assert!(reader.register_worker("restored-worker").is_err());
    assert!(
        reader
            .authorize_gated_dispatch(&receipt.completion.fence)
            .is_err()
    );
    assert!(reader.activate_restored().is_err());
    assert!(
        reader
            .activate_local_preview_restore(&restored.incarnation, Some(&cas))
            .is_err()
    );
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

/// R32-W24: a later selected day cannot bypass a definitively failed day; an
/// explicit owner repair of exactly that failure re-enables the ordered apply
/// without rewriting the failed receipt or refetching unaffected days.
#[test]
fn authorized_stage_repair_keeps_failure_and_reopens_only_the_failed_day() {
    let scratch = Scratch::new("stage-repair");
    let db = scratch.0.join("campaign.sqlite");
    let namespace = "workspace:r128:f408e4db11eeed42cbbef7db64882fba";
    let mut store = SqliteTaskStore::initialize(&db, namespace).unwrap();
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
    store.register_daily_campaign(&campaign, &target).unwrap();
    let first = store
        .queue_daily_campaign_page(key, &Default::default())
        .unwrap()
        .unwrap();
    store
        .queue_daily_campaign_page(key, &first)
        .unwrap()
        .unwrap();
    let worker = store.register_worker("fetch").unwrap();
    let deadline = || Instant::now() + Duration::from_secs(5);
    let stage = |bytes: &'static [u8]| StagedDay::Artifact {
        reference: cas.install(bytes, 8192, deadline()).unwrap(),
    };
    let fetch = |store: &mut SqliteTaskStore, index| {
        let invocation = store
            .issue_daily_campaign_stage(key, index)
            .unwrap()
            .unwrap();
        store
            .claim_daily_campaign_stage(&invocation.id, &worker, 60_000)
            .unwrap()
            .unwrap()
    };
    let day0 = fetch(&mut store, 0);
    let day0_value = stage(br#"[{"key":"a","value":1}]"#);
    let day0_receipt = store
        .complete_daily_campaign_stage(&day0.fence, &day0_value, &cas, deadline())
        .unwrap();
    let day1 = fetch(&mut store, 1);
    let failed = store.reject_daily_campaign_stage_rows(&day1.fence).unwrap();
    let day2 = fetch(&mut store, 2);
    let day2_value = stage(br#"[{"key":"a","value":3}]"#);
    let day2_receipt = store
        .complete_daily_campaign_stage(&day2.fence, &day2_value, &cas, deadline())
        .unwrap();
    let apply_day = |store: &mut SqliteTaskStore, index: i64, commit: &str| {
        let plan = store
            .prepare_daily_campaign_apply(key, index, commit)
            .unwrap()
            .unwrap();
        let worker = store.register_worker("dest").unwrap();
        let fence = store
            .reserve_daily_campaign_apply(&plan, &worker, 60_000)
            .unwrap()
            .unwrap();
        assert!(store.authorize_gated_dispatch(&fence).unwrap());
        let confirmation = ConsumptionConfirmation::for_intent(
            &plan.intent,
            &blob_digest(format!("destination receipt {index}").as_bytes()),
            1,
        )
        .unwrap();
        store
            .confirm_daily_campaign_apply(&fence, &confirmation, |_| true)
            .unwrap();
        assert!(store.settle_daily_campaign_day(key, index, commit).unwrap());
        plan
    };
    let day0_plan = apply_day(&mut store, 0, &day0_receipt.completion.commit);

    // The failed day blocks itself and every later selected day.
    let blocked = |store: &mut SqliteTaskStore| {
        assert!(store.daily_campaign_stage_result(key, 1).unwrap().is_none());
        for (index, commit) in [
            (1, &failed.completion.commit),
            (2, &day2_receipt.completion.commit),
        ] {
            assert!(
                store
                    .prepare_daily_campaign_apply(key, index, commit)
                    .unwrap()
                    .is_none()
            );
            assert!(!store.settle_daily_campaign_day(key, index, commit).unwrap());
        }
        assert_eq!(
            store.inspect_daily_campaign(key).unwrap().1.settled_through,
            1
        );
    };
    blocked(&mut store);
    let replacement = br#"[{"key":"a","value":2},{"key":"b","value":5}]"#;
    let authorization = CampaignStageRepair {
        failed_stage_commit: failed.completion.commit.clone(),
        replacement: blob_digest(replacement),
        actor: "owner".into(),
        reason: "corrected-export".into(),
    };
    // Only the exact failed commit of the same day can be repaired.
    for (index, commit) in [
        (1, day0_receipt.completion.commit.clone()),
        (1, day2_receipt.completion.commit.clone()),
        (2, day2_receipt.completion.commit.clone()),
        (2, failed.completion.commit.clone()),
        (0, failed.completion.commit.clone()),
        (3, failed.completion.commit.clone()),
    ] {
        let crossed = CampaignStageRepair {
            failed_stage_commit: commit,
            ..authorization.clone()
        };
        assert!(
            store
                .issue_daily_campaign_stage_repair(key, index, &crossed)
                .is_err(),
            "{index}"
        );
    }
    let malformed = CampaignStageRepair {
        replacement: "not-a-digest".into(),
        ..authorization.clone()
    };
    assert!(
        store
            .issue_daily_campaign_stage_repair(key, 1, &malformed)
            .is_err()
    );
    blocked(&mut store);

    let repair = store
        .issue_daily_campaign_stage_repair(key, 1, &authorization)
        .unwrap()
        .unwrap();
    assert_eq!(
        store
            .issue_daily_campaign_stage_repair(key, 1, &authorization)
            .unwrap()
            .as_ref(),
        Some(&repair)
    );
    let different = CampaignStageRepair {
        reason: "other-export".into(),
        ..authorization.clone()
    };
    assert!(
        store
            .issue_daily_campaign_stage_repair(key, 1, &different)
            .is_err()
    );
    assert_eq!(repair.loss_policy, LossPolicy::RetrySafe);
    assert_ne!(repair.id, day1.fence.invocation);
    assert!(store.claim(&repair.id, &worker, 60_000).unwrap().is_none());
    let admitted = store
        .claim_daily_campaign_stage(&repair.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(
        store
            .inspect_daily_campaign(key)
            .unwrap()
            .1
            .active_fetch_reservations,
        1
    );
    blocked(&mut store);
    // A repair cannot record another failure or any value but the authorized bytes.
    assert!(
        store
            .reject_daily_campaign_stage_rows(&admitted.fence)
            .is_err()
    );
    for wrong in [
        stage(br#"[{"key":"a","value":9}]"#),
        StagedDay::CompletedEmpty,
    ] {
        assert!(
            store
                .complete_daily_campaign_stage(&admitted.fence, &wrong, &cas, deadline())
                .is_err()
        );
    }
    blocked(&mut store);
    let repaired_value = stage(replacement);
    let repaired = store
        .complete_daily_campaign_stage(&admitted.fence, &repaired_value, &cas, deadline())
        .unwrap();
    assert_eq!(repaired.completion.fence.invocation, repair.id);
    assert_ne!(repaired.completion.commit, failed.completion.commit);
    drop(store);

    // Resume from a fresh process view: the repaired day is now the first
    // unsettled day; the later day still waits until it settles.
    let mut store = SqliteTaskStore::open(&db).unwrap();
    assert_eq!(
        store.daily_campaign_stage_result(key, 1).unwrap(),
        Some((repaired.clone(), repaired_value.clone()))
    );
    assert_eq!(
        store.daily_campaign_stage_repair(key, 1).unwrap(),
        Some((
            failed.clone(),
            authorization.clone(),
            Some(repaired.clone())
        ))
    );
    assert!(
        store
            .daily_campaign_stage_failure(key, 1)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .prepare_daily_campaign_apply(key, 1, &failed.completion.commit)
            .is_err()
    );
    assert!(
        store
            .prepare_daily_campaign_apply(key, 2, &day2_receipt.completion.commit)
            .unwrap()
            .is_none()
    );
    let (_, position, members, _) = store.inspect_daily_campaign_members(key, 0).unwrap();
    assert_eq!(position.active_fetch_reservations, 0);
    let member = &members[1];
    assert_eq!(
        (member.stage_commit.as_deref(), member.stage_succeeded),
        (Some(failed.completion.commit.as_str()), Some(false))
    );
    let progress = member.repair.as_ref().unwrap();
    assert_eq!(
        (
            &progress.authorization,
            progress.state.as_str(),
            progress.stage_commit.as_deref()
        ),
        (
            &authorization,
            "accepted",
            Some(repaired.completion.commit.as_str())
        )
    );
    assert!(members[0].repair.is_none());
    let (_, _, later, _) = store.inspect_daily_campaign_members(key, 2).unwrap();
    assert!(later[0].repair.is_none() && later[0].stage_succeeded == Some(true));
    let repaired_plan = apply_day(&mut store, 1, &repaired.completion.commit);
    assert_eq!(repaired_plan.stage_receipt, repaired);
    apply_day(&mut store, 2, &day2_receipt.completion.commit);
    // Unaffected accepted days keep their original receipts and apply.
    assert_eq!(
        store.daily_campaign_stage_result(key, 0).unwrap(),
        Some((day0_receipt, day0_value))
    );
    assert_eq!(
        store.daily_campaign_stage_result(key, 2).unwrap(),
        Some((day2_receipt, day2_value))
    );
    assert_eq!(
        store
            .reopen_daily_campaign_apply(key, 0, &day0_plan.stage_receipt.completion.commit)
            .unwrap()
            .unwrap()
            .invocation,
        day0_plan.invocation
    );
    assert_eq!(
        store.inspect_daily_campaign(key).unwrap().1.settled_through,
        3
    );
    // Exact replay after acceptance; no fresh fetch, no second repair.
    assert_eq!(
        store
            .issue_daily_campaign_stage_repair(key, 1, &authorization)
            .unwrap(),
        Some(repair.clone())
    );
    assert!(
        store
            .claim_daily_campaign_stage(&repair.id, &worker, 60_000)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .issue_daily_campaign_stage_repair(key, 1, &different)
            .is_err()
    );
}
