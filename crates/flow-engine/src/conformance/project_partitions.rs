//! Partition domains as project resources and their membership (PT-05,
//! R32-M4-01), on every backend: a plan creates domains with a time
//! domain's pinned calendar, a static definition change is a new revision
//! whose members change while the earlier revision's stay, membership is
//! operational state that never drifts or stales a plan, a removed domain
//! is warned about or retired and declaring it again reactivates it,
//! kinds, owners and definitions are checked at plan, and a dynamic key
//! retired and reintroduced leaves every pinned revision as it was (S10).

use super::automation::write;
use super::project_schedules::{HORIZON, NOW, document, value};
use super::*;
use crate::eligibility::PolicySpec;
use crate::partition_domains::{DomainKeys, MembershipChanged};
use crate::project::{CalendarSource, Desired, DesiredDomain, OnMissing};
use flow_store_api::partitions::{
    DomainKind, DomainRevisionRow, DomainState, PartitionDomainRow, PartitionMutation,
};
use serde_json::{Value as Json, json};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "partition_domains_are_planned_with_a_pinned_calendar_and_applied_once",
            create,
        ),
        (
            "a_static_definition_change_is_a_new_revision_and_membership_never_stales_a_plan",
            static_change,
        ),
        (
            "a_removed_domain_is_warned_about_or_retired_and_declaring_it_reactivates_it",
            retire_and_reactivate,
        ),
        (
            "domain_kinds_owners_and_definitions_are_checked_at_plan",
            refusals,
        ),
        (
            "a_retired_dynamic_key_reintroduced_leaves_pinned_revisions_as_they_were",
            reintroduce,
        ),
        (
            "membership_changes_are_checked_and_a_repeated_change_writes_nothing",
            membership_refusals,
        ),
        (
            "a_time_domain_keeps_its_pinned_calendar_until_the_zone_data_changes_it",
            calendar_changes,
        ),
    ]
}

const NEW_YORK: &[u8] =
    include_bytes!("../../../../tests/fixtures/calendar/monthly/America_New_York.tzif");

fn dynamic(name: &str) -> DesiredDomain {
    DesiredDomain {
        name: name.into(),
        values: vec![value("kind", json!("dynamic"))],
        calendar: None,
    }
}

fn fixed(name: &str, keys: &[&str]) -> DesiredDomain {
    DesiredDomain {
        name: name.into(),
        values: vec![value("kind", json!("static")), value("keys", json!(keys))],
        calendar: None,
    }
}

fn time(name: &str, grain: &str, zone: &str, horizon: (i64, i64)) -> DesiredDomain {
    DesiredDomain {
        name: name.into(),
        values: vec![
            value("kind", json!("time")),
            value("grain", json!(grain)),
            value("timezone", json!(zone)),
        ],
        calendar: Some(CalendarSource {
            zone: zone.into(),
            tzif: (zone == "America/New_York").then(|| NEW_YORK.to_vec()),
            start_utc: horizon.0,
            end_utc: horizon.1,
        }),
    }
}

fn desired(project: &str, domains: Vec<DesiredDomain>) -> Desired {
    let mut want = Desired {
        project: project.into(),
        target: "prod".into(),
        namespace: "deployment".into(),
        flows: Vec::new(),
        policy: PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: Vec::new(),
        warnings: Vec::new(),
        on_missing: OnMissing::Warn,
        take_ownership: false,
        automations: Vec::new(),
        automation_on_missing: OnMissing::Retire,
        partitions: Default::default(),
    };
    want.partitions.domains = domains;
    want
}

fn code<T: std::fmt::Debug>(result: Result<T>) -> &'static str {
    match result {
        Err(Error::Invalid(found)) => found[0].code,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

fn domain_action<'a>(plan: &'a Json, name: &str) -> &'a Json {
    plan["actions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["kind"] == "partition_domain" && a["name"] == name)
        .unwrap_or_else(|| panic!("no action for partition domain {name}: {plan}"))
}

fn apply<S: Store>(e: &mut Engine<S>, want: &Desired) -> Json {
    let plan = e.plan_project(want).unwrap();
    e.apply_project(&plan.document, None, None).unwrap();
    document(&plan.document)
}

fn row<S: Store>(e: &mut Engine<S>, name: &str) -> PartitionDomainRow {
    e.show_partition_domain(Some(name), None, None, None, 100)
        .unwrap()
        .unwrap()
        .row
}

/// The member keys at `revision`, by ordinal, with their ordinals.
fn members<S: Store>(e: &mut Engine<S>, name: &str, revision: i64) -> Vec<(String, i64)> {
    match e
        .show_partition_domain(Some(name), None, Some(revision), None, 100)
        .unwrap()
        .unwrap()
        .keys
    {
        DomainKeys::Members(rows) => rows.into_iter().map(|m| (m.key, m.ordinal)).collect(),
        other => panic!("not members: {other:?}"),
    }
}

fn keys(list: &[(String, i64)]) -> Vec<&str> {
    list.iter().map(|(key, _)| key.as_str()).collect()
}

fn change<S: Store>(
    e: &mut Engine<S>,
    name: &str,
    add: &[&str],
    retire: &[&str],
) -> Result<MembershipChanged> {
    let owned = |list: &[&str]| list.iter().map(|key| (*key).to_owned()).collect::<Vec<_>>();
    e.change_membership(name, &owned(add), &owned(retire), "operator", None)
}

fn create<B: Backend>(h: &mut Harness<B>) {
    h.controls.freeze_clock(NOW);
    let mut e = h.engine();
    let want = desired(
        "sales",
        vec![
            dynamic("customers"),
            fixed("regions", &["eu", "us"]),
            time("daily", "day", "UTC", HORIZON),
            time("ny_daily", "day", "America/New_York", HORIZON),
        ],
    );
    let planned = e.plan_project(&want).unwrap();
    let plan = document(&planned.document);
    assert_eq!(planned.changes, 5, "four domains and the routing policy");
    for name in ["customers", "regions", "daily", "ny_daily"] {
        assert_eq!(domain_action(&plan, name)["action"], "create");
    }
    let calendar = |name: &str| {
        domain_action(&plan, name)["values"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["path"] == "calendar")
            .cloned()
            .unwrap()
    };
    assert_eq!(calendar("daily")["source"], "builtin");
    assert_eq!(
        calendar("daily")["value"]["intervals"],
        json!([[HORIZON.0, HORIZON.1, 0]])
    );
    let ny = calendar("ny_daily");
    assert_eq!(ny["origin"], "derived");
    assert!(ny["source"].as_str().unwrap().starts_with("tzif:sha256:"));
    assert_eq!(ny["value"]["zone"], "America/New_York");

    e.apply_project(&planned.document, None, None).unwrap();
    for (name, kind) in [
        ("customers", DomainKind::Dynamic),
        ("regions", DomainKind::Static),
        ("daily", DomainKind::Time),
        ("ny_daily", DomainKind::Time),
    ] {
        let stored = row(&mut e, name);
        assert_eq!(
            (
                stored.kind,
                stored.state,
                stored.revision,
                stored.managed_by.as_str()
            ),
            (kind, DomainState::Active, 1, "project:sales"),
            "{name}"
        );
    }
    let regions = members(&mut e, "regions", 1);
    assert_eq!(regions, vec![("eu".into(), 0), ("us".into(), 1)]);
    assert!(members(&mut e, "customers", 1).is_empty());
    // A time domain lists the partitions closed at the read's time.
    let view = e
        .show_partition_domain(Some("ny_daily"), None, None, None, 3)
        .unwrap()
        .unwrap();
    let DomainKeys::Windows(windows) = &view.keys else {
        panic!("a time domain lists windows: {:?}", view.keys);
    };
    assert_eq!(windows.len(), 3);
    assert!(windows.iter().all(|(_, w)| w.end_s * 1000 <= NOW));
    assert!(
        windows
            .windows(2)
            .all(|pair| pair[0].1.end_s == pair[1].1.start_s)
    );
    assert!(windows[2].1.end_s * 1000 > NOW - 86_400_000, "{windows:?}");
    // Paging after a key continues forward.
    let earlier = e
        .show_partition_domain(Some("ny_daily"), None, None, Some(&windows[0].0), 1)
        .unwrap()
        .unwrap();
    let DomainKeys::Windows(next) = earlier.keys else {
        panic!("windows");
    };
    assert_eq!(next[0].0, windows[1].0);

    // Unchanged: no action; the applied plan replays.
    let again = e.plan_project(&want).unwrap();
    assert_eq!(again.changes, 0);
    let replay = e.apply_project(&planned.document, None, None).unwrap();
    assert!(replay.replayed);
    assert_eq!(row(&mut e, "regions").revision, 1);
}

fn static_change<B: Backend>(h: &mut Harness<B>) {
    h.controls.freeze_clock(NOW);
    let mut e = h.engine();
    apply(
        &mut e,
        &desired(
            "sales",
            vec![dynamic("customers"), fixed("regions", &["eu", "us"])],
        ),
    );
    let first = row(&mut e, "regions");
    // The plan is computed, then membership changes: the plan still applies.
    let want = desired(
        "sales",
        vec![dynamic("customers"), fixed("regions", &["eu", "apac"])],
    );
    let planned = e.plan_project(&want).unwrap();
    let plan = document(&planned.document);
    let action = domain_action(&plan, "regions");
    assert_eq!(action["action"], "update");
    assert_eq!(
        action["keys"],
        json!({"added": ["apac"], "retired": ["us"]})
    );
    assert_eq!(domain_action(&plan, "customers")["action"], "none");
    let changed = change(&mut e, "customers", &["acme"], &[]).unwrap();
    assert_eq!(changed.domain.revision, 2);
    assert_eq!(
        e.plan_project(&want).unwrap().plan_digest,
        planned.plan_digest,
        "membership is not drift and not in the plan base"
    );
    e.apply_project(&planned.document, None, None).unwrap();

    let after = row(&mut e, "regions");
    assert_eq!(after.revision, 2);
    assert_ne!(after.digest, first.digest);
    assert_eq!(
        members(&mut e, "regions", 2),
        vec![("eu".into(), 0), ("apac".into(), 1)]
    );
    assert_eq!(
        members(&mut e, "regions", 1),
        vec![("eu".into(), 0), ("us".into(), 1)],
        "revision 1 keeps its members"
    );
    let view = e
        .show_partition_domain(Some("regions"), None, Some(1), None, 10)
        .unwrap()
        .unwrap();
    assert_eq!(view.definition.digest, first.digest);
    // Membership changes leave the definition alone: customers has no new
    // definition revision, and a plan sees nothing to do.
    let customers = e
        .show_partition_domain(Some("customers"), None, None, None, 10)
        .unwrap()
        .unwrap();
    assert_eq!((customers.revision, customers.definition.revision), (2, 1));
    assert_eq!(e.plan_project(&want).unwrap().changes, 0);
    // Reordering keys moves members: the moved key is retired and added.
    apply(
        &mut e,
        &desired(
            "sales",
            vec![dynamic("customers"), fixed("regions", &["apac", "eu"])],
        ),
    );
    assert_eq!(
        members(&mut e, "regions", 3),
        vec![("apac".into(), 0), ("eu".into(), 1)]
    );
}

fn retire_and_reactivate<B: Backend>(h: &mut Harness<B>) {
    h.controls.freeze_clock(NOW);
    let mut e = h.engine();
    apply(
        &mut e,
        &desired("sales", vec![dynamic("customers"), dynamic("vendors")]),
    );
    change(&mut e, "customers", &["acme"], &[]).unwrap();
    // Warn (the default): a warning, no action.
    let want = desired("sales", vec![dynamic("vendors")]);
    let planned = e.plan_project(&want).unwrap();
    let plan = document(&planned.document);
    assert_eq!(planned.changes, 0);
    assert!(
        plan["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["code"] == "PARTITION_DOMAIN_MISSING" && w["name"] == "customers"),
        "{plan}"
    );
    // Retire: the domain keeps its revision and members.
    let mut retire = want.clone();
    retire.partitions.on_missing = OnMissing::Retire;
    let plan = apply(&mut e, &retire);
    let action = domain_action(&plan, "customers");
    assert_eq!(action["action"], "retire");
    assert_eq!(action["open_runs"], 0);
    let retired = row(&mut e, "customers");
    assert_eq!((retired.state, retired.revision), (DomainState::Retired, 2));
    assert_eq!(keys(&members(&mut e, "customers", 2)), ["acme"]);
    assert_eq!(
        code(change(&mut e, "customers", &["beta"], &[])),
        "PARTITION_DOMAIN_RETIRED"
    );
    assert_eq!(e.plan_project(&retire).unwrap().changes, 0);
    // Declaring it again reactivates it as it was.
    let plan = apply(
        &mut e,
        &desired("sales", vec![dynamic("customers"), dynamic("vendors")]),
    );
    assert_eq!(domain_action(&plan, "customers")["action"], "reactivate");
    let back = row(&mut e, "customers");
    assert_eq!((back.state, back.revision), (DomainState::Active, 2));
    change(&mut e, "customers", &["beta"], &[]).unwrap();
}

fn refusals<B: Backend>(h: &mut Harness<B>) {
    h.controls.freeze_clock(NOW);
    let mut e = h.engine();
    apply(&mut e, &desired("sales", vec![dynamic("customers")]));
    assert_eq!(
        code(e.plan_project(&desired("sales", vec![fixed("customers", &["a"])]))),
        "PARTITION_DOMAIN_CONFLICT"
    );
    let billing = desired("billing", vec![dynamic("customers")]);
    assert_eq!(code(e.plan_project(&billing)), "RESOURCE_OWNED_ELSEWHERE");
    let mut taking = billing.clone();
    taking.take_ownership = true;
    let plan = document(&e.plan_project(&taking).unwrap().document);
    assert_eq!(domain_action(&plan, "customers")["action"], "adopt");
    // A direct domain (registered by a submission) is adopted.
    let mut store = h.connect();
    let values = vec![value("kind", json!("dynamic"))];
    let digest = crate::project::values_digest(&values);
    let text = crate::partition_domains::definition_document(&values);
    write(
        &mut store,
        vec![
            Mutation::Partitions(PartitionMutation::PutDomain {
                expect_revision: None,
                row: PartitionDomainRow {
                    name: "accounts".into(),
                    kind: DomainKind::Dynamic,
                    state: DomainState::Active,
                    revision: 1,
                    digest: digest.clone(),
                    document: text.clone(),
                    managed_by: "direct".into(),
                    changed_generation: 0,
                    changed_at_ms: NOW,
                },
            }),
            Mutation::Partitions(PartitionMutation::InsertDomainRevision(DomainRevisionRow {
                domain: "accounts".into(),
                revision: 1,
                digest,
                document: text,
                created_at_ms: NOW,
            })),
        ],
    )
    .unwrap();
    let plan = apply(
        &mut e,
        &desired("sales", vec![dynamic("customers"), dynamic("accounts")]),
    );
    let adopted = domain_action(&plan, "accounts");
    assert_eq!(
        (&adopted["action"], &adopted["managed_by"]),
        (&json!("adopt"), &json!("direct"))
    );
    assert_eq!(row(&mut e, "accounts").managed_by, "project:sales");
    // Definitions are checked.
    let weekly = time("weekly", "week", "UTC", HORIZON);
    assert_eq!(
        code(e.plan_project(&desired("sales", vec![weekly]))),
        "PARTITION_DOMAIN_INVALID"
    );
    assert_eq!(
        code(e.plan_project(&desired("sales", vec![fixed("empty", &[])]))),
        "PARTITION_DOMAIN_INVALID"
    );
    assert_eq!(
        code(e.plan_project(&desired(
            "sales",
            vec![time("mars", "day", "Mars/Olympus", HORIZON)]
        ))),
        "PARTITION_DOMAIN_TIMEZONE"
    );
    let multi = DesiredDomain {
        name: "grid".into(),
        values: vec![
            value("kind", json!("multi")),
            value(
                "dimensions",
                json!([["region", "regions"], ["customer", "customers"]]),
            ),
        ],
        calendar: None,
    };
    assert_eq!(
        code(e.plan_project(&desired("sales", vec![dynamic("customers"), multi.clone()]))),
        "PARTITION_DOMAIN_UNKNOWN"
    );
    let plan = apply(
        &mut e,
        &desired(
            "sales",
            vec![
                dynamic("customers"),
                dynamic("accounts"),
                fixed("regions", &["eu"]),
                multi,
            ],
        ),
    );
    assert_eq!(domain_action(&plan, "grid")["action"], "create");
    assert_eq!(row(&mut e, "grid").kind, DomainKind::Multi);
}

fn reintroduce<B: Backend>(h: &mut Harness<B>) {
    h.controls.freeze_clock(NOW);
    let mut e = h.engine();
    apply(&mut e, &desired("sales", vec![dynamic("customers")]));
    let added = change(&mut e, "customers", &["acme", "beta", "gamma"], &[]).unwrap();
    assert_eq!(added.added, ["acme", "beta", "gamma"]);
    assert_eq!(added.domain.revision, 2);
    let retired = e
        .change_membership(
            "customers",
            &[],
            &["beta".to_owned()],
            "operator",
            Some("contract ended"),
        )
        .unwrap();
    assert_eq!(
        (retired.retired.as_slice(), retired.domain.revision),
        (&["beta".to_owned()][..], 3)
    );
    let back = change(&mut e, "customers", &["beta", "delta"], &[]).unwrap();
    assert_eq!(back.reintroduced, ["beta"]);
    assert_eq!(back.added, ["delta"]);
    assert_eq!(back.domain.revision, 4);
    // Each pinned revision reads as it was; the reintroduced key keeps its
    // first ordinal and a new key takes the next one.
    let at = |e: &mut Engine<_>, revision| members(e, "customers", revision);
    assert_eq!(
        at(&mut e, 2),
        vec![("acme".into(), 0), ("beta".into(), 1), ("gamma".into(), 2)]
    );
    assert_eq!(at(&mut e, 3), vec![("acme".into(), 0), ("gamma".into(), 2)]);
    assert_eq!(
        at(&mut e, 4),
        vec![
            ("acme".into(), 0),
            ("beta".into(), 1),
            ("gamma".into(), 2),
            ("delta".into(), 3)
        ]
    );
    assert!(at(&mut e, 1).is_empty());
    let mut store = h.connect();
    let newest = super::automation::read(&mut store, |tx| {
        tx.load_partition_member("customers", "beta")
    })
    .unwrap();
    assert_eq!((newest.added_revision, newest.retired_revision), (4, None));
    let first = super::automation::read(&mut store, |tx| {
        tx.load_partition_members("customers", 2, Some(0), 1)
    });
    assert_eq!(
        (
            first[0].key.as_str(),
            first[0].added_revision,
            first[0].retired_revision,
            first[0].retired_reason.as_deref(),
        ),
        ("beta", 2, Some(3), Some("contract ended")),
        "the first row is kept with the operator's reason"
    );
    assert_eq!(newest.retired_reason, None);
    // Paging after a key goes by ordinal.
    let page = e
        .show_partition_domain(Some("customers"), None, None, Some("beta"), 1)
        .unwrap()
        .unwrap();
    let DomainKeys::Members(rows) = &page.keys else {
        panic!("members");
    };
    assert_eq!(rows[0].key, "gamma");
    assert_eq!(page.next_after.as_deref(), Some("gamma"));
}

fn membership_refusals<B: Backend>(h: &mut Harness<B>) {
    h.controls.freeze_clock(NOW);
    let mut e = h.engine();
    apply(
        &mut e,
        &desired(
            "sales",
            vec![
                dynamic("customers"),
                fixed("regions", &["eu"]),
                time("daily", "day", "UTC", HORIZON),
            ],
        ),
    );
    for name in ["regions", "daily"] {
        assert_eq!(
            code(change(&mut e, name, &["x"], &[])),
            "PARTITION_MEMBERSHIP_FIXED"
        );
    }
    assert_eq!(
        code(change(&mut e, "nowhere", &["x"], &[])),
        "PARTITION_DOMAIN_UNKNOWN"
    );
    assert_eq!(
        code(change(&mut e, "customers", &["a b"], &[])),
        "PARTITION_KEY_INVALID"
    );
    assert_eq!(
        code(change(&mut e, "customers", &["a"], &["a"])),
        "PARTITION_KEY_INVALID"
    );
    assert_eq!(
        code(change(&mut e, "customers", &["a"], &["never"])),
        "PARTITION_KEY_UNKNOWN"
    );
    assert_eq!(
        row(&mut e, "customers").revision,
        1,
        "a refusal writes nothing"
    );
    change(&mut e, "customers", &["a"], &[]).unwrap();
    let repeated = change(&mut e, "customers", &["a"], &[]).unwrap();
    assert!(!repeated.changed());
    assert_eq!(repeated.unchanged, ["a"]);
    assert_eq!(repeated.domain.revision, 2);
    change(&mut e, "customers", &[], &["a"]).unwrap();
    let again = change(&mut e, "customers", &[], &["a"]).unwrap();
    assert!(!again.changed());
    assert_eq!(row(&mut e, "customers").revision, 3);
    // A key reads through an asset binding only when one exists.
    assert_eq!(
        code(e.show_partition_domain(None, Some("orders"), None, None, 10)),
        "ASSET_NOT_PARTITIONED"
    );
    assert!(
        e.show_partition_domain(Some("nowhere"), None, None, None, 10)
            .unwrap()
            .is_none()
    );
}

fn calendar_changes<B: Backend>(h: &mut Harness<B>) {
    h.controls.freeze_clock(NOW);
    let mut e = h.engine();
    let ny = time("ny_daily", "day", "America/New_York", HORIZON);
    apply(&mut e, &desired("sales", vec![ny.clone()]));
    let first = row(&mut e, "ny_daily");
    // A host without the zone's data keeps the stored pin for the same
    // zone and horizon.
    let mut bare = ny.clone();
    bare.calendar.as_mut().unwrap().tzif = None;
    assert_eq!(
        e.plan_project(&desired("sales", vec![bare.clone()]))
            .unwrap()
            .changes,
        0
    );
    // ...but cannot pin a new horizon.
    let later = (HORIZON.0, HORIZON.1 + 86_400 * 366);
    bare.calendar.as_mut().unwrap().end_utc = later.1;
    assert_eq!(
        code(e.plan_project(&desired("sales", vec![bare]))),
        "PARTITION_DOMAIN_TIMEZONE"
    );
    // New zone data (here, a longer horizon) is a definition change: a new
    // revision, with the first one still readable.
    let plan = apply(
        &mut e,
        &desired(
            "sales",
            vec![time("ny_daily", "day", "America/New_York", later)],
        ),
    );
    assert_eq!(domain_action(&plan, "ny_daily")["action"], "update");
    let second = row(&mut e, "ny_daily");
    assert_eq!(second.revision, 2);
    assert_ne!(second.digest, first.digest);
    let view = e
        .show_partition_domain(Some("ny_daily"), None, Some(1), None, 1)
        .unwrap()
        .unwrap();
    assert_eq!(view.definition.digest, first.digest);
}
