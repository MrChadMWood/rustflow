use super::*;

fn spec() -> DailyCampaignSpec {
    DailyCampaignSpec {
        version: 1,
        campaign: "orders-history".into(),
        first_day: 20_000,
        last_day: 20_999,
        producer: StageProducer {
            task: "stage-orders".into(),
            definition: blob_digest(b"exact stage producer"),
            output_contract: blob_digest(b"immutable staged orders"),
            source_snapshot: blob_digest(b"source snapshot revision"),
        },
        apply_scope: blob_digest(b"protected ordered consumption scope"),
        reprocessing: Reprocessing::AllSelected,
        ordering: ApplyOrdering::PreviousDayFromScopeOrigin,
        admission: AdmissionPolicy {
            request_page_days: 31,
            max_active_fetches: 2,
            max_unsettled_stage_days: 8,
            max_stage_bytes_per_day: 1_000,
            max_unsettled_stage_bytes: 4_999,
        },
    }
}

#[test]
fn one_thousand_days_use_compact_membership_and_replay_bounded_pages() {
    let campaign = DailyCampaign::prepare(spec()).unwrap();
    assert_eq!(campaign.requested_days(), 1_000);
    assert_eq!(campaign.stage_capacity(), 4);
    assert!(campaign.canonical_bytes().len() < 1_000);
    assert_eq!(
        campaign.member(999),
        Some(Member {
            index: 999,
            day: 20_999
        })
    );
    assert!(campaign.member(1_000).is_none());
    assert!(campaign.member(-1).is_none());

    let original = TriggerCursor::default();
    let first = campaign.prepare_page(&original).unwrap().unwrap();
    let mut cursor = original.clone();
    let mut index = 0;
    while let Some(page) = campaign.prepare_page(&cursor).unwrap() {
        let size = (1_000 - index).min(31);
        assert_eq!(page.requests.len(), size as usize);
        let revision = page.validated_next_revision().unwrap();
        for request in page.requests {
            assert_eq!(request, campaign.stage_request(index).unwrap());
            assert_eq!(request.key, format!("stage-day-v1:{}", 20_000 + index));
            index += 1;
        }
        cursor = TriggerCursor {
            revision,
            value: page.next_cursor,
        };
    }
    assert_eq!(index, 1_000);
    assert_eq!(cursor.revision, 33);
    let reopened: DailyCampaignSpec = serde_json::from_slice(campaign.canonical_bytes()).unwrap();
    let reopened = DailyCampaign::prepare(reopened).unwrap();
    assert_eq!(reopened.pin(), campaign.pin());
    assert_eq!(reopened.prepare_page(&original).unwrap(), Some(first));
    assert_eq!(reopened.prepare_page(&cursor).unwrap(), None);
}

#[test]
fn changed_pin_and_invalid_caps_refuse_before_page_preparation() {
    let campaign = DailyCampaign::prepare(spec()).unwrap();
    let first = campaign
        .prepare_page(&TriggerCursor::default())
        .unwrap()
        .unwrap();
    let original = TriggerCursor {
        revision: 1,
        value: first.next_cursor,
    };
    let mut proposed = spec();
    proposed.producer.source_snapshot = blob_digest(b"different snapshot");
    let changed = DailyCampaign::prepare(proposed).unwrap();
    assert_eq!(changed.trigger(), campaign.trigger());
    assert_ne!(changed.pin(), campaign.pin());
    assert_eq!(changed.prepare_page(&original), Err(INVALID));
    let mut crossed_revision = original.clone();
    crossed_revision.revision += 1;
    assert_eq!(campaign.prepare_page(&crossed_revision), Err(INVALID));
    let mut crossed_cursor = original;
    *crossed_cursor.value.last_mut().unwrap() ^= 1;
    assert_eq!(campaign.prepare_page(&crossed_cursor), Err(INVALID));

    for policy in [
        AdmissionPolicy {
            max_stage_bytes_per_day: 0,
            ..spec().admission
        },
        AdmissionPolicy {
            max_active_fetches: 5,
            ..spec().admission
        },
        AdmissionPolicy {
            max_unsettled_stage_bytes: 999,
            ..spec().admission
        },
        AdmissionPolicy {
            request_page_days: 65,
            ..spec().admission
        },
    ] {
        let mut proposed = spec();
        proposed.admission = policy;
        assert_eq!(DailyCampaign::prepare(proposed).unwrap_err(), INVALID);
    }
}

#[test]
fn range_checks_utc_boundaries_and_supports_negative_epoch_days() {
    let mut proposed = spec();
    proposed.first_day = -2;
    proposed.last_day = 1;
    let campaign = DailyCampaign::prepare(proposed).unwrap();
    assert_eq!(campaign.requested_days(), 4);
    assert_eq!(campaign.member(0).unwrap().day, -2);
    assert_eq!(campaign.member(3).unwrap().day, 1);

    let mut proposed = spec();
    proposed.last_day = i64::MAX / 86_400;
    assert_eq!(DailyCampaign::prepare(proposed).unwrap_err(), INVALID);
    let mut proposed = spec();
    proposed.first_day = i64::MIN;
    assert_eq!(DailyCampaign::prepare(proposed).unwrap_err(), INVALID);
}

#[test]
fn a_live_work_budget_is_not_a_native_request_page_limit() {
    let mut proposed = spec();
    proposed.admission = AdmissionPolicy {
        request_page_days: 7,
        max_active_fetches: 2,
        max_unsettled_stage_days: 80,
        max_stage_bytes_per_day: 1_000,
        max_unsettled_stage_bytes: 100_000,
    };
    let campaign = DailyCampaign::prepare(proposed).unwrap();
    assert_eq!(campaign.stage_capacity(), 80);
    let first = campaign
        .prepare_page(&TriggerCursor::default())
        .unwrap()
        .unwrap();
    assert_eq!(first.requests.len(), 7);
    assert_eq!(campaign.requested_days(), 1_000);
}

#[test]
fn staging_window_reserves_predecessor_room_and_never_includes_unrequested_days() {
    let campaign = DailyCampaign::prepare(spec()).unwrap();
    let initial = TriggerCursor::default();
    assert_eq!(campaign.stage_window(0, &initial), Ok(0..0));
    let page = campaign.prepare_page(&initial).unwrap().unwrap();
    let accepted = TriggerCursor {
        revision: 1,
        value: page.next_cursor,
    };
    assert_eq!(campaign.stage_window(0, &accepted), Ok(0..4));
    assert_eq!(campaign.stage_window(1, &accepted), Ok(1..5));
    assert_eq!(campaign.stage_window(30, &accepted), Ok(30..31));
    assert_eq!(campaign.stage_window(31, &accepted), Ok(31..31));
    assert_eq!(campaign.stage_window(32, &accepted), Err(INVALID));
}
