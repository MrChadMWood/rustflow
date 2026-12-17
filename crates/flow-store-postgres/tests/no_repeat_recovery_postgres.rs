//! R32-WP11 (no-repeat recovery) on native PostgreSQL.
//!
//! A gated once-only write and an operation-keyed protected admission each
//! lose their lease after dispatch and are held. Worker changes (a fresh
//! incarnation and a different worker), placement pool/route edits, and
//! regrouping the admitted input into a new operation must not clear either
//! protected admission or hold, and must not create repeat permission.
//! Unrelated work continues under the edited routes. A second test places
//! the protected and write-once work itself: claims obey the active revision
//! (capability, route, pool, group membership) in the claim transaction, and
//! a worker replacement, route/pool change and regrouping never re-admit the
//! held originals.
//!
//! Run on a fresh disposable database:
//! `RUSTFLOW_TEST_POSTGRES=<disposable URL> cargo test -p flow-store-postgres
//! --test no_repeat_recovery_postgres -- --ignored --exact
//! worker_route_and_regroup_changes_keep_protected_admission_and_holds`

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
    thread,
    time::Duration,
};

use flow_core::worker_policy::{
    DefinitionRevision, GroupScope, GroupSelector, Route, TaskGroup, TaskSelection, WorkerFacts,
};
use flow_model::{
    identity::blob_digest,
    native_hold::{HoldDetails, HoldReason},
    native_task::{
        Completion, Deployment, Fence, Invocation, InvocationId, LossPolicy, OutcomeStatus,
        Recovery, Rejection, TaskCommands,
    },
    protected_admission::{
        ApplicationBinding, ExactInputVersion, InputVersionKind, OperationBinding,
        ProtectedAdmission, StableKey, WriteScope, WriteSet,
    },
};
use flow_store_postgres::{Error, PolicySnapshot, PostgresTasks, TaskPlacement};
use postgres::{Client, Config, NoTls};

const NAMESPACE: &str = "wp11-no-repeat";
const LEASE_MS: u32 = 60_000;
/// Long enough to authorize dispatch, short enough to lapse in `expire()`.
const LOST_LEASE_MS: u32 = 250;
const TASK: &str = "pipeline.observe";

fn client() -> Client {
    std::env::var("RUSTFLOW_TEST_POSTGRES")
        .expect("disposable PostgreSQL fixture only")
        .parse::<Config>()
        .unwrap()
        .connect_timeout(Duration::from_secs(5))
        .options("-c statement_timeout=12000")
        .connect(NoTls)
        .unwrap()
}

fn deployment() -> Deployment {
    Deployment {
        namespace: NAMESPACE.into(),
        incarnation: "wp11-source".into(),
    }
}

fn key(value: &str) -> StableKey {
    StableKey::new(value).unwrap()
}

fn labels<const N: usize>(values: [&str; N]) -> BTreeSet<String> {
    values.map(str::to_owned).into()
}

fn writes(scopes: &[WriteScope]) -> WriteSet {
    WriteSet::new(key(NAMESPACE), scopes).unwrap()
}

fn partition(day: &str) -> WriteScope {
    WriteScope::Asset {
        asset: key("orders"),
        partition: Some(key(day)),
    }
}

fn resource(name: &str) -> WriteScope {
    WriteScope::Resource(key(name))
}

fn protected(operation: &str, batches: &[&str], scopes: &[WriteScope]) -> ProtectedAdmission {
    let apps: Vec<_> = batches
        .iter()
        .map(|id| ApplicationBinding {
            namespace: key(NAMESPACE),
            consumer: key("loader"),
            processing_generation: NonZeroU64::MIN,
            input: ExactInputVersion::new(InputVersionKind::AcceptedBatch, id).unwrap(),
        })
        .collect();
    ProtectedAdmission::new(
        OperationBinding {
            namespace: key(NAMESPACE),
            operation: key(operation),
        },
        &apps,
        writes(scopes),
    )
    .unwrap()
}

fn invocation(run: &str, task: &str) -> Invocation {
    Invocation {
        id: InvocationId {
            run: run.into(),
            revision: "rev".into(),
            task: task.into(),
        },
        definition: blob_digest(b"pipeline.load executable"),
        inputs: blob_digest(task.as_bytes()),
        output_contract: blob_digest(b"output"),
        loss_policy: LossPolicy::Hold,
    }
}

fn ordinary(run: &str) -> Invocation {
    Invocation {
        definition: blob_digest(b"pipeline.observe executable"),
        loss_policy: LossPolicy::RetrySafe,
        ..invocation(run, "observe")
    }
}

fn succeed(store: &mut PostgresTasks, fence: Fence, commit: &str) {
    let request = Completion {
        fence,
        commit: commit.into(),
        status: OutcomeStatus::Succeeded,
        outcome: blob_digest(commit.as_bytes()),
    };
    assert_eq!(store.complete(&request).unwrap().completion, request);
}

fn worker_facts(slot: &str, pool: &str, group: &GroupSelector) -> WorkerFacts {
    WorkerFacts {
        slot: slot.into(),
        supported: BTreeSet::from([DefinitionRevision {
            task: TASK.into(),
            revision: blob_digest(b"pipeline.observe executable"),
        }]),
        pools: labels([pool]),
        capabilities: labels(["executor:python"]),
        allow: Some(TaskSelection {
            groups: BTreeSet::from([group.clone()]),
            ..TaskSelection::default()
        }),
        ..WorkerFacts::default()
    }
}

/// One routed group; every listed worker is admitted only from `pool`.
fn policy(group: &str, pool: &str, workers: &[(&str, &str, &str)]) -> PolicySnapshot {
    let selector = GroupSelector {
        name: group.into(),
        scope: GroupScope::Direct,
    };
    PolicySnapshot {
        tasks: labels([TASK]),
        groups: BTreeMap::from([(
            selector.name.clone(),
            TaskGroup {
                tasks: labels([TASK]),
                ..TaskGroup::default()
            },
        )]),
        group_routes: vec![(
            selector.clone(),
            Route {
                pools: Some(labels([pool])),
                ..Route::default()
            },
        )],
        workers: workers
            .iter()
            .map(|(incarnation, slot, worker_pool)| {
                (
                    (*incarnation).to_owned(),
                    worker_facts(slot, worker_pool, &selector),
                )
            })
            .collect(),
        ..PolicySnapshot::default()
    }
}

fn placed() -> TaskPlacement {
    TaskPlacement {
        runtime: None,
        task: TASK.into(),
        capabilities: labels(["executor:python"]),
    }
}

struct Held {
    gated: Invocation,
    gated_writes: WriteSet,
    gated_hold: HoldDetails,
    keyed: Invocation,
    keyed_pin: ProtectedAdmission,
    keyed_hold: HoldDetails,
}

/// Retained protected rows and holds, compared in full after each change.
fn retained(admin: &mut Client) -> String {
    admin
        .query_one(
            "SELECT jsonb_build_array(
                (SELECT jsonb_agg(a ORDER BY id) FROM flow_native_v1.attempt a
                 WHERE task IN ('gated-write', 'keyed-write')),
                (SELECT jsonb_agg(r ORDER BY generation) FROM flow_native_v1.write_reservation r
                 WHERE task IN ('gated-write', 'keyed-write')),
                (SELECT count(*) FROM flow_native_v1.acceptance
                 WHERE task IN ('gated-write', 'keyed-write'))
            )::text",
            &[],
        )
        .unwrap()
        .get(0)
}

impl Held {
    /// Neither original nor a regrouped/new operation over its retained
    /// admission can be claimed, and both holds are unchanged.
    fn assert_blocked(&self, store: &mut PostgresTasks, worker: &str, regroup: &[&Invocation]) {
        for id in [&self.gated.id, &self.keyed.id] {
            assert!(store.claim(id, worker, LEASE_MS).unwrap().is_none());
            assert!(store.claim_once(id, worker, LEASE_MS).unwrap().is_none());
            assert!(
                store
                    .reserve_gated_once(id, worker, LEASE_MS)
                    .unwrap()
                    .is_none()
            );
        }
        assert!(
            store
                .claim_protected(&self.keyed.id, worker, LEASE_MS, &self.keyed_pin)
                .unwrap()
                .is_none()
        );
        for task in regroup {
            assert!(store.claim(&task.id, worker, LEASE_MS).unwrap().is_none());
            assert!(
                store
                    .reserve_gated_once(&task.id, worker, LEASE_MS)
                    .unwrap()
                    .is_none()
            );
        }
        assert_eq!(
            store.inspect_hold(&self.gated.id).unwrap().as_ref(),
            Some(&self.gated_hold)
        );
        assert_eq!(
            store.inspect_hold(&self.keyed.id).unwrap().as_ref(),
            Some(&self.keyed_hold)
        );
        let listed = store.list_holds(None, 100).unwrap().holds;
        assert_eq!(
            listed,
            vec![
                self.gated_hold.summary.clone(),
                self.keyed_hold.summary.clone()
            ]
        );
        assert_eq!(&self.gated_hold.writes, &self.gated_writes);
        assert_eq!(&self.keyed_hold.writes, self.keyed_pin.writes());
    }
}

fn admit_and_lose(store: &mut PostgresTasks, worker: &str) -> Held {
    let gated = invocation("original", "gated-write");
    let gated_writes = writes(&[partition("2026-12-01")]);
    store.submit_gated_once(&gated, &gated_writes).unwrap();
    let keyed = invocation("original", "keyed-write");
    let keyed_pin = protected("load-b1", &["B1"], &[resource("warehouse")]);
    store.submit_protected(&keyed, &keyed_pin).unwrap();

    let gated_fence = store
        .reserve_gated_once(&gated.id, worker, LOST_LEASE_MS)
        .unwrap()
        .unwrap();
    assert!(store.authorize_gated_dispatch(&gated_fence).unwrap());
    let keyed_fence = store
        .claim_protected(&keyed.id, worker, LOST_LEASE_MS, &keyed_pin)
        .unwrap()
        .unwrap()
        .fence;
    thread::sleep(Duration::from_millis(u64::from(LOST_LEASE_MS) + 150));
    let mut holds = Vec::new();
    for (id, fence) in [(&gated.id, &gated_fence), (&keyed.id, &keyed_fence)] {
        assert_eq!(store.recover_expired(id).unwrap(), Recovery::Held);
        let hold = store.inspect_hold(id).unwrap().unwrap();
        assert_eq!(hold.summary.attempt, fence.attempt);
        assert_eq!(hold.summary.epoch, 1);
        assert_eq!(hold.summary.reason, HoldReason::PriorDispatchUnresolved);
        assert!(store.renew(fence, LEASE_MS).is_err());
        holds.push(hold);
    }
    // The original fences cannot be revived through completion either.
    for (fence, commit) in [(gated_fence, "late-gated"), (keyed_fence, "late-keyed")] {
        assert!(matches!(
            store.complete(&Completion {
                fence,
                commit: commit.into(),
                status: OutcomeStatus::Succeeded,
                outcome: blob_digest(commit.as_bytes()),
            }),
            Err(Error::Rejected(Rejection::Stale))
        ));
    }
    let keyed_hold = holds.pop().unwrap();
    let gated_hold = holds.pop().unwrap();
    Held {
        gated,
        gated_writes,
        gated_hold,
        keyed,
        keyed_pin,
        keyed_hold,
    }
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL 16 database"]
fn worker_route_and_regroup_changes_keep_protected_admission_and_holds() {
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &deployment()).unwrap();
    let mut store = PostgresTasks::attach(client(), deployment()).unwrap();
    let original = store.register_worker("loader").unwrap();
    let held = admit_and_lose(&mut store, &original);
    let baseline = retained(&mut admin);

    // Worker change: newly registered workers (a recovery worker and a
    // stand-in for a restarted loader) cannot take over either hold.
    let replacement = store.register_worker("recovery-loader").unwrap();
    let restarted = store.register_worker("loader-restarted").unwrap();
    assert_ne!(restarted, original);
    for worker in [&original, &replacement, &restarted] {
        held.assert_blocked(&mut store, worker, &[]);
    }
    assert_eq!(retained(&mut admin), baseline);

    // Regrouping (before any placement policy, which leaves no route for
    // unplaced protected work): a new run and operation that includes the
    // admitted B1, or the held partition, has no repeat permission. Only
    // disjoint work runs.
    let regrouped = invocation("regrouped", "regrouped-load");
    let regrouped_pin = protected("load-b2-b1", &["B2", "B1"], &[resource("spread")]);
    store.submit_protected(&regrouped, &regrouped_pin).unwrap();
    let backfill = invocation("backfill", "backfill-day");
    store
        .submit_gated_once(&backfill, &writes(&[partition("2026-12-01")]))
        .unwrap();
    let disjoint = invocation("regrouped", "b2-only");
    let disjoint_pin = protected("load-b2", &["B2"], &[resource("spread-b2")]);
    store.submit_protected(&disjoint, &disjoint_pin).unwrap();
    for worker in [&original, &replacement, &restarted] {
        assert!(
            store
                .claim_protected(&regrouped.id, worker, LEASE_MS, &regrouped_pin)
                .unwrap()
                .is_none()
        );
        held.assert_blocked(&mut store, worker, &[&backfill]);
    }
    assert_eq!(retained(&mut admin), baseline);
    let grant = store
        .claim_protected(&disjoint.id, &replacement, LEASE_MS, &disjoint_pin)
        .unwrap()
        .unwrap();
    succeed(&mut store, grant.fence, "disjoint-b2");
    // B2 is now admitted too; the regrouped operation remains blocked.
    assert!(
        store
            .claim_protected(&regrouped.id, &replacement, LEASE_MS, &regrouped_pin)
            .unwrap()
            .is_none()
    );

    // Pool and route edits: v1 routes ordinary work to the original's pool;
    // v2 moves the group and the other workers to a recovery pool. The held
    // originals still refuse every worker before any route is evaluated;
    // unplaced new work has no route at all under an active policy.
    let first = ordinary("before-route-edit");
    let second = ordinary("after-route-edit");
    for task in [&first, &second] {
        store.submit_placed(task, &placed()).unwrap();
    }
    let v1 = store
        .activate_placement(
            None,
            &policy(
                "loading",
                "loaders",
                &[
                    (&original, "loader", "loaders"),
                    (&replacement, "recovery-loader", "loaders"),
                    (&restarted, "loader-restarted", "loaders"),
                ],
            ),
        )
        .unwrap();
    let grant = store
        .claim(&first.id, &original, LEASE_MS)
        .unwrap()
        .unwrap();
    succeed(&mut store, grant.fence, "ordinary-under-v1");
    for worker in [&original, &replacement, &restarted] {
        held.assert_blocked(&mut store, worker, &[]);
    }
    let v2 = store
        .activate_placement(
            Some(v1),
            &policy(
                "recovery-loading",
                "recovery-loaders",
                &[
                    (&original, "loader", "loaders"),
                    (&replacement, "recovery-loader", "recovery-loaders"),
                    (&restarted, "loader-restarted", "recovery-loaders"),
                ],
            ),
        )
        .unwrap();
    assert!(v2 > v1);
    assert!(store.claim(&second.id, &original, LEASE_MS).is_err());
    let grant = store
        .claim(&second.id, &replacement, LEASE_MS)
        .unwrap()
        .unwrap();
    succeed(&mut store, grant.fence, "ordinary-under-v2");
    for worker in [&original, &replacement, &restarted] {
        held.assert_blocked(&mut store, worker, &[]);
    }
    assert_eq!(retained(&mut admin), baseline);

    // A reopened session sees the same holds; nothing above authorized a repeat.
    drop(store);
    let mut reopened = PostgresTasks::attach(client(), deployment()).unwrap();
    held.assert_blocked(&mut reopened, &replacement, &[]);
    assert!(matches!(
        reopened.claim_protected(&regrouped.id, &replacement, LEASE_MS, &regrouped_pin),
        Err(Error::PlacementDenied(_))
    ));
    assert_eq!(retained(&mut admin), baseline);
}

// ---------------------------------------------------------------------------
// Placed protected and write-once work (R32-WP11 with configured placement).
// ---------------------------------------------------------------------------

const LOAD: &str = "pipeline.load";
const OBSERVE: &str = "pipeline.observe";

fn load_definition() -> DefinitionRevision {
    DefinitionRevision {
        task: LOAD.into(),
        revision: blob_digest(b"pipeline.load executable"),
    }
}

fn observe_definition() -> DefinitionRevision {
    DefinitionRevision {
        task: OBSERVE.into(),
        revision: blob_digest(b"pipeline.observe executable"),
    }
}

fn load_placement() -> TaskPlacement {
    TaskPlacement {
        runtime: None,
        task: LOAD.into(),
        capabilities: labels(["warehouse"]),
    }
}

fn observe_placement() -> TaskPlacement {
    TaskPlacement {
        runtime: None,
        task: OBSERVE.into(),
        capabilities: BTreeSet::new(),
    }
}

fn recursive(name: &str) -> GroupSelector {
    GroupSelector {
        name: name.into(),
        scope: GroupScope::Recursive,
    }
}

/// One approved worker: its slot, pools, capabilities and allowed groups.
struct Profile<'a> {
    incarnation: &'a str,
    slot: &'a str,
    pools: &'a [&'a str],
    capabilities: &'a [&'a str],
    groups: &'a [&'a str],
}

/// `load_group` contains the protected task and is routed to `load_pool`;
/// `observing` contains the ordinary task and is routed to `observers`.
fn placed_policy(load_group: &str, load_pool: &str, profiles: &[Profile<'_>]) -> PolicySnapshot {
    PolicySnapshot {
        tasks: labels([LOAD, OBSERVE]),
        groups: BTreeMap::from([
            (
                load_group.to_owned(),
                TaskGroup {
                    tasks: labels([LOAD]),
                    ..TaskGroup::default()
                },
            ),
            (
                "observing".to_owned(),
                TaskGroup {
                    tasks: labels([OBSERVE]),
                    ..TaskGroup::default()
                },
            ),
        ]),
        group_routes: vec![
            (
                recursive(load_group),
                Route {
                    pools: Some(labels([load_pool])),
                    ..Route::default()
                },
            ),
            (
                recursive("observing"),
                Route {
                    pools: Some(labels(["observers"])),
                    ..Route::default()
                },
            ),
        ],
        workers: profiles
            .iter()
            .map(|profile| {
                (
                    profile.incarnation.to_owned(),
                    WorkerFacts {
                        slot: profile.slot.into(),
                        supported: BTreeSet::from([load_definition(), observe_definition()]),
                        pools: profile.pools.iter().map(|v| (*v).to_owned()).collect(),
                        capabilities: profile
                            .capabilities
                            .iter()
                            .map(|v| (*v).to_owned())
                            .collect(),
                        allow: Some(TaskSelection {
                            groups: profile.groups.iter().map(|g| recursive(g)).collect(),
                            ..TaskSelection::default()
                        }),
                        ..WorkerFacts::default()
                    },
                )
            })
            .collect(),
        ..PolicySnapshot::default()
    }
}

fn load(run: &str, task: &str) -> Invocation {
    invocation(run, task)
}

/// Every protected/once row for the named tasks, plus their invocation state.
fn placed_retained(admin: &mut Client, tasks: &[&str]) -> String {
    let tasks: Vec<String> = tasks.iter().map(|t| (*t).to_owned()).collect();
    admin
        .query_one(
            "SELECT jsonb_build_array(
                (SELECT jsonb_agg(jsonb_build_array(run, task, state, epoch) ORDER BY run, task)
                 FROM flow_native_v1.invocation WHERE task = ANY($1)),
                (SELECT jsonb_agg(a ORDER BY id) FROM flow_native_v1.attempt a WHERE task = ANY($1)),
                (SELECT jsonb_agg(r ORDER BY generation) FROM flow_native_v1.write_reservation r
                 WHERE task = ANY($1)),
                (SELECT jsonb_agg(k ORDER BY kind, key) FROM flow_native_v1.protected_key k
                 WHERE task = ANY($1)),
                (SELECT jsonb_agg(g ORDER BY g.asset, g.slice) FROM flow_native_v1.once_guard g
                 JOIN flow_native_v1.attempt a ON a.id = g.attempt WHERE a.task = ANY($1)),
                (SELECT count(*) FROM flow_native_v1.acceptance WHERE task = ANY($1))
            )::text",
            &[&tasks],
        )
        .unwrap()
        .get(0)
}

fn denied(
    result: Result<Option<impl std::fmt::Debug>, Error>,
) -> flow_store_postgres::PlacementDenial {
    match result {
        Err(Error::PlacementDenied(denial)) => denial,
        other => panic!("expected a placement denial, got {other:?}"),
    }
}

fn incompatible(
    reasons: &[flow_core::worker_policy::Ineligible],
) -> flow_store_postgres::PlacementDenial {
    flow_store_postgres::PlacementDenial::Incompatible(reasons.to_vec())
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL 16 database"]
fn placed_protected_claims_obey_placement_and_keep_holds_across_policy_changes() {
    use flow_core::worker_policy::Ineligible::{MissingCapability, OutsideAllowList, PoolMismatch};
    use flow_store_postgres::PlacementDenial::{UnboundInvocation, WorkerNotAccepted};

    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &deployment()).unwrap();
    let mut store = PostgresTasks::attach(client(), deployment()).unwrap();
    let original = store.register_worker("loader").unwrap();
    let no_cap = store.register_worker("plain-loader").unwrap();
    let observer = store.register_worker("observer").unwrap();
    let unlisted = store.register_worker("unlisted").unwrap();

    // v1: the protected task is in group `loading`, routed to pool `loaders`
    // and requires `warehouse`; ordinary observation goes to `observers`.
    let v1 = store
        .activate_placement(
            None,
            &placed_policy(
                "loading",
                "loaders",
                &[
                    Profile {
                        incarnation: &original,
                        slot: "loader",
                        pools: &["loaders"],
                        capabilities: &["warehouse"],
                        groups: &["loading"],
                    },
                    Profile {
                        incarnation: &no_cap,
                        slot: "plain-loader",
                        pools: &["loaders"],
                        capabilities: &[],
                        groups: &["loading"],
                    },
                    Profile {
                        incarnation: &observer,
                        slot: "observer",
                        pools: &["observers"],
                        capabilities: &["warehouse"],
                        groups: &["observing"],
                    },
                ],
            ),
        )
        .unwrap();

    let gated = load("placed", "gated-write");
    let gated_writes = writes(&[partition("2026-12-01")]);
    store
        .submit_planned_gated_once_placed(&gated, &[], &gated_writes, &load_placement())
        .unwrap();
    // Exact replay is idempotent; changing only the placement binding conflicts.
    store
        .submit_planned_gated_once_placed(&gated, &[], &gated_writes, &load_placement())
        .unwrap();
    assert!(matches!(
        store.submit_planned_gated_once(&gated, &[], &gated_writes),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let keyed = load("placed", "keyed-write");
    let keyed_pin = protected("load-b1", &["B1"], &[resource("warehouse")]);
    store
        .submit_protected_placed(&keyed, &keyed_pin, &load_placement())
        .unwrap();
    assert!(matches!(
        store.submit_protected(&keyed, &keyed_pin),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let unplaced = load("unplaced", "keyed-write");
    let unplaced_pin = protected("load-b9", &["B9"], &[resource("unplaced")]);
    store.submit_protected(&unplaced, &unplaced_pin).unwrap();
    let tracked = ["gated-write", "keyed-write"];
    let fresh = placed_retained(&mut admin, &tracked);

    // Hard placement is checked in the claim transaction for protected and
    // write-once claims, exactly as for ordinary placed work. A denial
    // consumes no attempt, epoch, operation key, once guard or reservation.
    for _ in 0..2 {
        assert_eq!(
            denied(store.reserve_gated_once(&gated.id, &no_cap, LEASE_MS)),
            incompatible(&[MissingCapability("warehouse".into())])
        );
        assert_eq!(
            denied(store.claim_protected(&keyed.id, &no_cap, LEASE_MS, &keyed_pin)),
            incompatible(&[MissingCapability("warehouse".into())])
        );
        assert_eq!(
            denied(store.reserve_gated_once(&gated.id, &observer, LEASE_MS)),
            incompatible(&[OutsideAllowList, PoolMismatch])
        );
        assert_eq!(
            denied(store.claim_protected(&keyed.id, &observer, LEASE_MS, &keyed_pin)),
            incompatible(&[OutsideAllowList, PoolMismatch])
        );
        assert_eq!(
            denied(store.claim_protected(&keyed.id, &unlisted, LEASE_MS, &keyed_pin)),
            WorkerNotAccepted
        );
        assert_eq!(
            denied(store.claim_protected(&unplaced.id, &original, LEASE_MS, &unplaced_pin)),
            UnboundInvocation
        );
    }
    assert_eq!(placed_retained(&mut admin, &tracked), fresh);

    // The compatible worker is admitted; each attempt records revision v1.
    let gated_fence = store
        .reserve_gated_once(&gated.id, &original, LOST_LEASE_MS)
        .unwrap()
        .unwrap();
    assert!(store.authorize_gated_dispatch(&gated_fence).unwrap());
    let keyed_fence = store
        .claim_protected(&keyed.id, &original, LOST_LEASE_MS, &keyed_pin)
        .unwrap()
        .unwrap()
        .fence;
    let revisions: Vec<Option<i64>> = admin
        .query(
            "SELECT placement_revision FROM flow_native_v1.attempt
             WHERE run = 'placed' ORDER BY task",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(revisions, vec![Some(v1), Some(v1)]);
    thread::sleep(Duration::from_millis(u64::from(LOST_LEASE_MS) + 150));
    let mut holds = Vec::new();
    for (id, fence) in [(&gated.id, &gated_fence), (&keyed.id, &keyed_fence)] {
        assert_eq!(store.recover_expired(id).unwrap(), Recovery::Held);
        let hold = store.inspect_hold(id).unwrap().unwrap();
        assert_eq!(hold.summary.attempt, fence.attempt);
        assert_eq!(hold.summary.reason, HoldReason::PriorDispatchUnresolved);
        assert!(store.renew(fence, LEASE_MS).is_err());
        holds.push(hold);
    }
    let keyed_hold = holds.pop().unwrap();
    let gated_hold = holds.pop().unwrap();
    let held = Held {
        gated,
        gated_writes,
        gated_hold,
        keyed,
        keyed_pin,
        keyed_hold,
    };
    let baseline = placed_retained(&mut admin, &tracked);
    for worker in [&original, &no_cap, &observer, &unlisted] {
        held.assert_blocked(&mut store, worker, &[]);
    }
    assert_eq!(placed_retained(&mut admin, &tracked), baseline);

    // v2: worker replacement, a route/pool change and regrouping. The
    // protected task moves to group `recovery-loading`, routed to pool
    // `recovery`; a newly registered replacement is the only worker there.
    // The original is still approved but is now outside the route and group.
    let replacement = store.register_worker("recovery-loader").unwrap();
    let v2 = store
        .activate_placement(
            Some(v1),
            &placed_policy(
                "recovery-loading",
                "recovery",
                &[
                    Profile {
                        incarnation: &original,
                        slot: "loader",
                        pools: &["loaders"],
                        capabilities: &["warehouse"],
                        groups: &["observing"],
                    },
                    Profile {
                        incarnation: &replacement,
                        slot: "recovery-loader",
                        pools: &["recovery", "observers"],
                        capabilities: &["warehouse"],
                        groups: &["recovery-loading", "observing"],
                    },
                ],
            ),
        )
        .unwrap();
    assert!(v2 > v1);
    // The replacement is compatible with the protected task under v2, yet
    // neither held original, nor a regrouped operation over the admitted B1,
    // nor a backfill of the held partition is admitted to anyone.
    let regrouped = load("regrouped", "regrouped-load");
    let regrouped_pin = protected("load-b2-b1", &["B2", "B1"], &[resource("spread")]);
    store
        .submit_protected_placed(&regrouped, &regrouped_pin, &load_placement())
        .unwrap();
    let backfill = load("backfill", "backfill-day");
    store
        .submit_planned_gated_once_placed(
            &backfill,
            &[],
            &writes(&[partition("2026-12-01")]),
            &load_placement(),
        )
        .unwrap();
    for worker in [&original, &replacement, &no_cap, &observer] {
        held.assert_blocked(&mut store, worker, &[]);
    }
    assert!(
        store
            .claim_protected(&regrouped.id, &replacement, LEASE_MS, &regrouped_pin)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .reserve_gated_once(&backfill.id, &replacement, LEASE_MS)
            .unwrap()
            .is_none()
    );
    // The original fails the new route and group, before any key arbitration.
    assert_eq!(
        denied(store.claim_protected(&regrouped.id, &original, LEASE_MS, &regrouped_pin)),
        incompatible(&[OutsideAllowList, PoolMismatch])
    );
    // A worker approved only under v1 is no longer accepted.
    assert_eq!(
        denied(store.reserve_gated_once(&backfill.id, &no_cap, LEASE_MS)),
        WorkerNotAccepted
    );
    assert_eq!(placed_retained(&mut admin, &tracked), baseline);

    // Independent eligible work continues under v2: a disjoint placed
    // protected B2 load and a placed write-once of another partition run on
    // the replacement; ordinary observation runs on its own route.
    let disjoint = load("independent", "b2-only");
    let disjoint_pin = protected("load-b2", &["B2"], &[resource("spread-b2")]);
    store
        .submit_protected_placed(&disjoint, &disjoint_pin, &load_placement())
        .unwrap();
    assert_eq!(
        denied(store.claim_protected(&disjoint.id, &original, LEASE_MS, &disjoint_pin)),
        incompatible(&[OutsideAllowList, PoolMismatch])
    );
    let grant = store
        .claim_protected(&disjoint.id, &replacement, LEASE_MS, &disjoint_pin)
        .unwrap()
        .unwrap();
    succeed(&mut store, grant.fence, "placed-disjoint-b2");
    let next_day = load("independent", "next-day");
    store
        .submit_planned_gated_once_placed(
            &next_day,
            &[],
            &writes(&[partition("2026-12-02")]),
            &load_placement(),
        )
        .unwrap();
    let fence = store
        .reserve_gated_once(&next_day.id, &replacement, LEASE_MS)
        .unwrap()
        .unwrap();
    assert!(store.authorize_gated_dispatch(&fence).unwrap());
    succeed(&mut store, fence, "placed-next-day");
    let observe = ordinary("independent");
    store.submit_placed(&observe, &observe_placement()).unwrap();
    assert_eq!(
        denied(store.claim(&observe.id, &original, LEASE_MS)),
        incompatible(&[PoolMismatch])
    );
    let grant = store
        .claim(&observe.id, &replacement, LEASE_MS)
        .unwrap()
        .unwrap();
    succeed(&mut store, grant.fence, "placed-observe");
    // B2 is now admitted too; the regrouped operation stays blocked.
    assert!(
        store
            .claim_protected(&regrouped.id, &replacement, LEASE_MS, &regrouped_pin)
            .unwrap()
            .is_none()
    );
    assert_eq!(placed_retained(&mut admin, &tracked), baseline);

    // A reopened session sees the same holds; no change above authorized a repeat.
    drop(store);
    let mut reopened = PostgresTasks::attach(client(), deployment()).unwrap();
    held.assert_blocked(&mut reopened, &original, &[]);
    held.assert_blocked(&mut reopened, &replacement, &[&backfill]);
    assert_eq!(placed_retained(&mut admin, &tracked), baseline);
}
