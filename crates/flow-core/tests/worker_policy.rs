use std::collections::{BTreeMap, BTreeSet};

use flow_core::worker_policy::*;

fn names<const N: usize>(values: [&str; N]) -> BTreeSet<String> {
    values.into_iter().map(str::to_owned).collect()
}

fn group<const N: usize, const M: usize>(tasks: [&str; N], children: [&str; M]) -> TaskGroup {
    TaskGroup {
        tasks: names(tasks),
        children: names(children),
    }
}

fn select(name: &str, scope: GroupScope) -> GroupSelector {
    GroupSelector {
        name: name.into(),
        scope,
    }
}

fn graph() -> TaskGroups {
    TaskGroups::new(
        names([
            "pipeline.extract",
            "pipeline.load",
            "pipeline.audit",
            "ops.recover",
        ]),
        BTreeMap::from([
            (
                "pipeline".into(),
                group(["pipeline.extract"], ["loading", "audit"]),
            ),
            ("loading".into(), group(["pipeline.load"], ["audit"])),
            ("audit".into(), group(["pipeline.audit"], [])),
            ("ops".into(), group(["ops.recover"], [])),
        ]),
    )
    .unwrap()
}

fn revision(task: &str, revision: &str) -> DefinitionRevision {
    DefinitionRevision {
        task: task.into(),
        revision: revision.into(),
    }
}

fn task(name: &str) -> TaskRequirements {
    TaskRequirements {
        definition: revision(name, "r1"),
        capabilities: BTreeSet::new(),
    }
}

#[test]
fn direct_and_recursive_expansion_unions_and_deduplicates_a_diamond() {
    let groups = graph();
    let mut selection = TaskSelection {
        groups: BTreeSet::from([select("pipeline", GroupScope::Direct)]),
        ..TaskSelection::default()
    };
    assert_eq!(
        groups.expand(&selection).unwrap(),
        names(["pipeline.extract"])
    );

    selection.groups = BTreeSet::from([
        select("pipeline", GroupScope::Recursive),
        select("loading", GroupScope::Direct),
        select("ops", GroupScope::Direct),
    ]);
    selection.tasks = names(["pipeline.load"]);
    assert_eq!(groups.expand(&selection).unwrap(), *groups.task_names());
}

#[test]
fn malformed_graphs_and_unknown_selectors_are_errors_not_empty_sets() {
    assert_eq!(
        TaskGroups::new(
            names([]),
            BTreeMap::from([
                ("a".into(), group([], ["b"])),
                ("b".into(), group([], ["a"])),
            ])
        )
        .unwrap_err(),
        GroupError::Cycle { group: "a".into() },
    );
    assert_eq!(
        TaskGroups::new(names([]), BTreeMap::from([("a".into(), group([], ["b"]))])).unwrap_err(),
        GroupError::UnknownGroup {
            name: "b".into(),
            parent: Some("a".into())
        },
    );
    assert_eq!(
        TaskGroups::new(
            names([]),
            BTreeMap::from([("a".into(), group(["pipeline.load"], []))])
        )
        .unwrap_err(),
        GroupError::UnknownTask {
            task: "pipeline.load".into(),
            group: Some("a".into())
        },
    );
    assert_eq!(
        HardPolicy::compile(
            graph(),
            Routes {
                by_group: BTreeMap::from([(
                    select("missing", GroupScope::Direct),
                    Route::default()
                )]),
                ..Routes::default()
            }
        )
        .unwrap_err(),
        PolicyError::Selector(GroupError::UnknownGroup {
            name: "missing".into(),
            parent: None
        }),
    );
    let policy = HardPolicy::compile(graph(), Routes::default()).unwrap();
    assert_eq!(
        policy
            .for_worker(&WorkerFacts {
                exclude: TaskSelection {
                    tasks: names(["typo"]),
                    ..TaskSelection::default()
                },
                ..WorkerFacts::default()
            })
            .unwrap_err(),
        GroupError::UnknownTask {
            task: "typo".into(),
            group: None
        }
    );
}

#[test]
fn default_shared_requires_exact_supported_revision_and_all_capabilities() {
    let policy = HardPolicy::compile(graph(), Routes::default()).unwrap();
    let mut extract = task("pipeline.extract");
    extract.capabilities = names(["executor:python", "runtime:python3.13"]);
    let mut worker = WorkerFacts {
        supported: BTreeSet::from([extract.definition.clone(), revision("pipeline.load", "r0")]),
        capabilities: names(["executor:python", "runtime:python3.13"]),
        ..WorkerFacts::default()
    };
    let view = policy.for_worker(&worker).unwrap();
    assert_eq!(view.reasons(&extract), []);
    assert_eq!(
        view.reasons(&task("pipeline.load")),
        [Ineligible::UnsupportedRevision]
    );
    assert_eq!(
        view.reasons(&task("unregistered")),
        [Ineligible::UnknownTask]
    );

    worker.capabilities.remove("runtime:python3.13");
    assert_eq!(
        policy.for_worker(&worker).unwrap().reasons(&extract),
        [Ineligible::MissingCapability("runtime:python3.13".into()),]
    );
    worker.capabilities.insert("runtime:python3.13".into());
    worker.allow = Some(TaskSelection::default());
    assert_eq!(
        policy.for_worker(&worker).unwrap().reasons(&extract),
        [Ineligible::OutsideAllowList]
    );
}

#[test]
fn group_allow_union_is_narrowed_by_exclusion_routes_and_installed_support() {
    let policy = HardPolicy::compile(
        graph(),
        Routes {
            by_group: BTreeMap::from([(
                select("loading", GroupScope::Direct),
                Route {
                    slots: Some(names(["etl-1", "etl-2"])),
                    pools: Some(names(["loaders", "batch"])),
                    queues: Some(names(["write"])),
                },
            )]),
            ..Routes::default()
        },
    )
    .unwrap();
    let mut worker = WorkerFacts {
        slot: "etl-2".into(),
        pools: names(["extractors"]),
        queues: names(["read"]),
        supported: BTreeSet::from([
            revision("pipeline.extract", "r1"),
            revision("pipeline.load", "r1"),
            revision("pipeline.audit", "r1"),
        ]),
        allow: Some(TaskSelection {
            groups: BTreeSet::from([
                select("pipeline", GroupScope::Recursive),
                select("ops", GroupScope::Direct),
            ]),
            ..TaskSelection::default()
        }),
        exclude: TaskSelection {
            groups: BTreeSet::from([select("audit", GroupScope::Direct)]),
            ..TaskSelection::default()
        },
        ..WorkerFacts::default()
    };
    let view = policy.for_worker(&worker).unwrap();
    assert_eq!(view.reasons(&task("pipeline.extract")), []);
    assert_eq!(
        view.reasons(&task("pipeline.load")),
        [Ineligible::PoolMismatch, Ineligible::QueueMismatch]
    );
    assert_eq!(
        view.reasons(&task("pipeline.audit")),
        [Ineligible::ExplicitlyExcluded]
    );
    // Included by the second group, but not installed: no OutsideAllowList reason.
    assert_eq!(
        view.reasons(&task("ops.recover")),
        [Ineligible::UnsupportedRevision]
    );

    worker.pools.insert("batch".into());
    worker.queues.insert("write".into());
    assert_eq!(
        policy
            .for_worker(&worker)
            .unwrap()
            .reasons(&task("pipeline.load")),
        []
    );
    worker.slot = "etl-other".into();
    assert_eq!(
        policy
            .for_worker(&worker)
            .unwrap()
            .reasons(&task("pipeline.load")),
        [Ineligible::SlotMismatch]
    );
}

#[test]
fn conflicting_group_routes_require_a_task_override_not_implicit_union() {
    let first = select("loading", GroupScope::Direct);
    let second = select("pipeline", GroupScope::Recursive);
    let extractors = Route {
        pools: Some(names(["extractors"])),
        ..Route::default()
    };
    let loaders = Route {
        pools: Some(names(["loaders"])),
        ..Route::default()
    };
    let mut routes = Routes {
        by_group: BTreeMap::from([
            (first.clone(), loaders.clone()),
            (second.clone(), extractors.clone()),
        ]),
        ..Routes::default()
    };
    assert_eq!(
        HardPolicy::compile(graph(), routes.clone()).unwrap_err(),
        PolicyError::AmbiguousRoute {
            task: "pipeline.load".into(),
            first: first.clone(),
            second,
        }
    );

    let mut worker = WorkerFacts {
        pools: names(["extractors"]),
        supported: BTreeSet::from([
            revision("pipeline.extract", "r1"),
            revision("pipeline.load", "r1"),
        ]),
        ..WorkerFacts::default()
    };
    let mut same = routes.clone();
    same.by_group.insert(first, extractors);
    let policy = HardPolicy::compile(graph(), same).unwrap();
    assert_eq!(
        policy
            .for_worker(&worker)
            .unwrap()
            .reasons(&task("pipeline.load")),
        []
    );

    routes.by_task.insert("pipeline.load".into(), loaders);
    let policy = HardPolicy::compile(graph(), routes).unwrap();
    let view = policy.for_worker(&worker).unwrap();
    assert_eq!(view.reasons(&task("pipeline.extract")), []);
    assert_eq!(
        view.reasons(&task("pipeline.load")),
        [Ineligible::PoolMismatch]
    );
    worker.pools = names(["loaders"]);
    assert_eq!(
        policy
            .for_worker(&worker)
            .unwrap()
            .reasons(&task("pipeline.load")),
        []
    );
}

#[test]
fn strict_routes_do_not_confuse_an_explicit_shared_route_with_a_missing_one() {
    let groups = || TaskGroups::new(names(["task"]), BTreeMap::new()).unwrap();
    assert_eq!(
        HardPolicy::compile(
            groups(),
            Routes {
                require_explicit: true,
                ..Routes::default()
            }
        )
        .unwrap_err(),
        PolicyError::MissingRoute {
            task: "task".into()
        }
    );
    let policy = HardPolicy::compile(
        groups(),
        Routes {
            by_task: BTreeMap::from([("task".into(), Route::default())]),
            require_explicit: true,
            ..Routes::default()
        },
    )
    .unwrap();
    let worker = WorkerFacts {
        supported: BTreeSet::from([revision("task", "r1")]),
        ..WorkerFacts::default()
    };
    assert_eq!(
        policy.for_worker(&worker).unwrap().reasons(&task("task")),
        []
    );
}

#[test]
fn membership_edit_changes_eligibility_without_editing_worker_or_pinned_definition() {
    let make_policy = |members| {
        HardPolicy::compile(
            TaskGroups::new(
                names(["pipeline.extract", "pipeline.load"]),
                BTreeMap::from([(
                    "etl".into(),
                    TaskGroup {
                        tasks: members,
                        ..TaskGroup::default()
                    },
                )]),
            )
            .unwrap(),
            Routes::default(),
        )
        .unwrap()
    };
    let worker = WorkerFacts {
        supported: BTreeSet::from([revision("pipeline.load", "r1")]),
        allow: Some(TaskSelection {
            groups: BTreeSet::from([select("etl", GroupScope::Direct)]),
            ..TaskSelection::default()
        }),
        ..WorkerFacts::default()
    };
    let load = task("pipeline.load");
    let first = make_policy(names(["pipeline.extract"]));
    let next = make_policy(names(["pipeline.extract", "pipeline.load"]));
    assert_eq!(
        first.for_worker(&worker).unwrap().reasons(&load),
        [Ineligible::OutsideAllowList]
    );
    assert_eq!(next.for_worker(&worker).unwrap().reasons(&load), []);
    assert_eq!(
        next.for_worker(&worker)
            .unwrap()
            .reasons(&TaskRequirements {
                definition: revision("pipeline.load", "r2"),
                ..load
            }),
        [Ineligible::UnsupportedRevision]
    );
}
