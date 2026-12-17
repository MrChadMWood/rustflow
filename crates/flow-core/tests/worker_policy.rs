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
fn retained_offline_support_can_be_partial_but_cannot_cross_graphs() {
    use flow_core::worker_policy::prebound::{CompatibilityReason, PolicySnapshot, TaskPlacement};
    use flow_model::identity::blob_digest;

    let pin = blob_digest(b"configured graph");
    let mut policy = PolicySnapshot {
        tasks: names(["extract", "load"]),
        offline_profiles: BTreeMap::from([(
            "reader".into(),
            WorkerFacts {
                slot: "reader".into(),
                supported: BTreeSet::from([revision("extract", &pin)]),
                ..WorkerFacts::default()
            },
        )]),
        ..PolicySnapshot::default()
    };
    let retained = policy.encode_for_activation().unwrap();
    let decoded = PolicySnapshot::decode_retained(&retained).unwrap();
    for (task, expected) in [("extract", true), ("load", false)] {
        let binding = TaskPlacement {
            runtime: None,
            task: task.into(),
            capabilities: BTreeSet::new(),
        }
        .encode_for_submit()
        .unwrap();
        let report = decoded
            .discover_task(task, &pin, Some(&binding), &BTreeMap::new())
            .unwrap();
        assert!(report.compatible_registered_workers.is_empty());
        let [reader] = report.offline_profiles.as_slice() else {
            panic!("expected one offline declaration");
        };
        assert_eq!(reader.compatible, expected);
        if expected {
            assert!(reader.reasons.is_empty());
        } else {
            assert_eq!(reader.reasons, [CompatibilityReason::UnsupportedRevision]);
        }
    }
    let reader = policy.offline_profiles.get_mut("reader").unwrap();
    reader.supported = BTreeSet::from([revision("extract", &blob_digest(b"older graph"))]);
    assert!(policy.verify_offline_definitions(&pin).is_err());
    policy.offline_profiles.get_mut("reader").unwrap().supported =
        BTreeSet::from([revision("unknown", &pin)]);
    assert!(policy.verify_offline_definitions(&pin).is_err());
}

#[test]
fn retained_task_discovery_explains_every_registered_worker() {
    use flow_core::worker_policy::prebound::{
        CompatibilityReason, PolicySnapshot, RegisteredWorkerCompatibility, TaskPlacement,
    };
    use flow_model::identity::blob_digest;

    let pin = blob_digest(b"configured graph");
    let worker = |slot: &str, tasks: &[&str], capabilities: &[&str]| WorkerFacts {
        slot: slot.into(),
        supported: tasks.iter().map(|task| revision(task, &pin)).collect(),
        capabilities: capabilities.iter().map(|label| (*label).into()).collect(),
        ..WorkerFacts::default()
    };
    let policy = PolicySnapshot {
        tasks: names(["extract", "load"]),
        task_routes: BTreeMap::from([(
            "load".into(),
            Route {
                slots: Some(names(["loader", "standby"])),
                ..Route::default()
            },
        )]),
        workers: BTreeMap::from([
            (
                "w-extract".into(),
                worker("extractor", &["extract", "load"], &["warehouse"]),
            ),
            (
                "w-load".into(),
                worker("loader", &["extract", "load"], &["warehouse"]),
            ),
            ("w-standby".into(), worker("standby", &["extract"], &[])),
        ]),
        ..PolicySnapshot::default()
    };
    let decoded =
        PolicySnapshot::decode_retained(&policy.encode_for_activation().unwrap()).unwrap();
    let binding = TaskPlacement {
        runtime: None,
        task: "load".into(),
        capabilities: names(["warehouse"]),
    }
    .encode_for_submit()
    .unwrap();
    let report = decoded
        .discover_task("load", &pin, Some(&binding), &BTreeMap::new())
        .unwrap();
    assert_eq!(report.compatible_registered_workers, ["w-load"]);
    let explained =
        |worker: &str, reasons: Vec<CompatibilityReason>| RegisteredWorkerCompatibility {
            runtime: None,
            worker_incarnation: worker.into(),
            compatible: reasons.is_empty(),
            reasons,
        };
    assert_eq!(
        report.registered_workers,
        [
            explained("w-extract", vec![CompatibilityReason::SlotMismatch]),
            explained("w-load", vec![]),
            explained(
                "w-standby",
                vec![
                    CompatibilityReason::UnsupportedRevision,
                    CompatibilityReason::MissingCapability {
                        capability: "warehouse".into()
                    },
                ]
            ),
        ]
    );
}

#[test]
fn runtime_pins_explain_both_directions_and_refuse_claims() {
    use flow_core::worker_policy::prebound::{
        CompatibilityReason, PlacementCheckError, PlacementDenial, PolicySnapshot, TaskPlacement,
        check_accepted, check_claim_accepted,
    };
    use flow_core::worker_policy::{RuntimeMismatch, RuntimeObservation, RuntimeRequirement};
    use flow_model::identity::blob_digest;

    let pin = blob_digest(b"runtime graph");
    let worker = |slot: &str| WorkerFacts {
        slot: slot.into(),
        supported: [revision("extract", &pin), revision("load", &pin)].into(),
        ..WorkerFacts::default()
    };
    let policy = PolicySnapshot {
        tasks: names(["extract", "load"]),
        workers: BTreeMap::from([
            ("w-313".into(), worker("py313")),
            ("w-314".into(), worker("py314")),
            ("w-blind".into(), worker("blind")),
        ]),
        ..PolicySnapshot::default()
    };
    let bytes = policy.encode_for_activation().unwrap();
    let decoded = PolicySnapshot::decode_retained(&bytes).unwrap();
    let observed = |python: &str| RuntimeObservation {
        implementation: "CPython".into(),
        python: python.into(),
        system: "Linux".into(),
        machine: "x86_64".into(),
        sdk: "0.1.0".into(),
    };
    let runtimes = BTreeMap::from([
        ("w-313".to_owned(), observed("3.13.15")),
        ("w-314".to_owned(), observed("3.14.7")),
    ]);
    let binding = |task: &str, runtime| {
        TaskPlacement {
            runtime,
            task: task.into(),
            capabilities: BTreeSet::new(),
        }
        .encode_for_submit()
        .unwrap()
    };
    let pinned = binding(
        "load",
        Some(RuntimeRequirement {
            python: Some("3.14".into()),
            ..RuntimeRequirement::default()
        }),
    );
    // An absent requirement keeps the existing canonical bytes.
    assert_eq!(
        binding("extract", None),
        br#"{"task":"extract","capabilities":[]}"#
    );
    let report = decoded
        .discover_task("load", &pin, Some(&pinned), &runtimes)
        .unwrap();
    assert_eq!(report.compatible_registered_workers, ["w-314"]);
    let by_worker = report
        .registered_workers
        .iter()
        .map(|entry| (entry.worker_incarnation.as_str(), entry))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(
        by_worker["w-blind"].reasons,
        [CompatibilityReason::RuntimeUnobserved]
    );
    assert_eq!(by_worker["w-blind"].runtime, None);
    assert_eq!(
        by_worker["w-313"].reasons,
        [CompatibilityReason::InterpreterMismatch {
            required: "3.14".into(),
            observed: "3.13.15".into()
        }]
    );
    assert_eq!(
        by_worker["w-313"].runtime.as_ref(),
        Some(&runtimes["w-313"])
    );
    assert!(by_worker["w-314"].compatible);
    // The unpinned task is compatible everywhere, observed or not.
    let unpinned = decoded
        .discover_task("extract", &pin, Some(&binding("extract", None)), &runtimes)
        .unwrap();
    assert_eq!(unpinned.compatible_registered_workers.len(), 3);

    // Declarations alone accept the pair; the claim predicate refuses it.
    let encoded = runtimes["w-313"].encode().unwrap();
    assert!(check_accepted(&bytes, Some(&pinned), &pin, "w-313", "py313").is_ok());
    assert!(matches!(
        check_claim_accepted(&bytes, Some(&pinned), &pin, "w-313", "py313", Some(&encoded)),
        Err(PlacementCheckError::Denied(PlacementDenial::Incompatible(reasons)))
            if reasons == [Ineligible::Runtime(RuntimeMismatch::Interpreter {
                required: "3.14".into(),
                observed: "3.13.15".into(),
            })]
    ));
    assert!(matches!(
        check_claim_accepted(&bytes, Some(&pinned), &pin, "w-blind", "blind", None),
        Err(PlacementCheckError::Denied(PlacementDenial::Incompatible(reasons)))
            if reasons == [Ineligible::Runtime(RuntimeMismatch::Unobserved)]
    ));
    let matching = runtimes["w-314"].encode().unwrap();
    assert!(
        check_claim_accepted(
            &bytes,
            Some(&pinned),
            &pin,
            "w-314",
            "py314",
            Some(&matching)
        )
        .is_ok()
    );
    // Declaration reasons come first and runtime reasons are appended.
    let other = binding(
        "load",
        Some(RuntimeRequirement {
            sdk: Some("9.9".into()),
            ..RuntimeRequirement::default()
        }),
    );
    let foreign = blob_digest(b"other graph");
    assert!(matches!(
        check_claim_accepted(&bytes, Some(&other), &foreign, "w-314", "py314", Some(&matching)),
        Err(PlacementCheckError::Denied(PlacementDenial::Incompatible(reasons)))
            if reasons == [
                Ineligible::UnsupportedRevision,
                Ineligible::Runtime(RuntimeMismatch::Sdk {
                    required: "9.9".into(),
                    observed: "0.1.0".into(),
                }),
            ]
    ));
    // Malformed retained observations are invalid data, not a mismatch.
    assert!(matches!(
        check_claim_accepted(&bytes, Some(&pinned), &pin, "w-314", "py314", Some("{}")),
        Err(PlacementCheckError::InvalidStoredFacts)
    ));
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

fn pipeline_domain() -> TaskSelection {
    TaskSelection {
        groups: BTreeSet::from([
            select("pipeline", GroupScope::Recursive),
            select("loading", GroupScope::Direct),
        ]),
        ..TaskSelection::default()
    }
}

fn strict_routes() -> Routes {
    Routes {
        by_group: BTreeMap::from([
            (
                select("pipeline", GroupScope::Recursive),
                Route {
                    queues: Some(names(["etl"])),
                    ..Route::default()
                },
            ),
            (select("ops", GroupScope::Direct), Route::default()),
        ]),
        require_explicit: true,
        ..Routes::default()
    }
}

#[test]
fn domain_coverage_needs_one_common_profile_not_a_union_of_live_workers() {
    let domain = pipeline_domain();
    let mut load = task("pipeline.load");
    load.capabilities = names(["store:write"]);
    let pins = [task("pipeline.extract"), load, task("pipeline.audit")];
    let full = WorkerFacts {
        supported: pins.iter().map(|pin| pin.definition.clone()).collect(),
        queues: names(["etl"]),
        capabilities: names(["store:write"]),
        allow: Some(domain.clone()),
        ..WorkerFacts::default()
    };
    let reader = WorkerFacts {
        slot: "reader".into(),
        // An older revision does not cover the exact pinned load.
        supported: BTreeSet::from([
            pins[0].definition.clone(),
            revision("pipeline.load", "r0"),
            pins[2].definition.clone(),
        ]),
        capabilities: BTreeSet::new(),
        ..full.clone()
    };
    let writer = WorkerFacts {
        slot: "writer".into(),
        exclude: TaskSelection {
            groups: BTreeSet::from([select("audit", GroupScope::Direct)]),
            ..TaskSelection::default()
        },
        ..full.clone()
    };
    let full = WorkerFacts {
        slot: "full".into(),
        ..full
    };
    let mut profiles = BTreeMap::from([
        (
            "reader".into(),
            CoverageProfile {
                facts: &reader,
                online: true,
            },
        ),
        (
            "writer".into(),
            CoverageProfile {
                facts: &writer,
                online: true,
            },
        ),
    ]);
    let explain = |profiles: &BTreeMap<String, CoverageProfile<'_>>| {
        explain_domain_coverage(graph(), strict_routes(), &domain, &pins, profiles)
    };
    let impossible = explain(&profiles).unwrap();
    assert_eq!(impossible.status, DomainCoverageStatus::Impossible);
    assert!(impossible.common_profiles.is_empty());
    assert_eq!(impossible.tasks.len(), 3);
    assert!(
        impossible
            .tasks
            .iter()
            .all(|task| task.reasons.values().any(Vec::is_empty)),
        "every task is covered individually"
    );
    assert_eq!(impossible.tasks[1].pin, pins[1]);
    assert_eq!(
        impossible.tasks[1].reasons["reader"],
        [
            Ineligible::UnsupportedRevision,
            Ineligible::MissingCapability("store:write".into()),
        ]
    );
    assert_eq!(
        impossible.tasks[2].reasons["writer"],
        [Ineligible::ExplicitlyExcluded]
    );

    profiles.insert(
        "full".into(),
        CoverageProfile {
            facts: &full,
            online: false,
        },
    );
    let offline = explain(&profiles).unwrap();
    assert_eq!(offline.status, DomainCoverageStatus::QualifiedOffline);
    assert_eq!(
        offline.common_profiles,
        BTreeMap::from([("full".into(), false)])
    );
    profiles.get_mut("full").unwrap().online = true;
    let online = explain(&profiles).unwrap();
    assert_eq!(online.status, DomainCoverageStatus::QualifiedOnline);
    assert_eq!(
        online.common_profiles,
        BTreeMap::from([("full".into(), true)])
    );
    assert_eq!(
        online.tasks, offline.tasks,
        "availability cannot change hard eligibility"
    );

    let mut routes = strict_routes();
    routes.by_task.insert(
        "pipeline.load".into(),
        Route {
            slots: Some(names(["writer"])),
            ..Route::default()
        },
    );
    let hard_pin = explain_domain_coverage(graph(), routes, &domain, &pins, &profiles).unwrap();
    assert_eq!(hard_pin.status, DomainCoverageStatus::Impossible);
    assert_eq!(
        hard_pin.tasks[1].reasons["full"],
        [Ineligible::SlotMismatch],
        "a fully equipped online profile still cannot bypass the hard route"
    );

    let mut extra_revision = pins[1].clone();
    extra_revision.definition.revision = "r2".into();
    let mut all_pins = pins.to_vec();
    all_pins.push(extra_revision);
    let multi =
        explain_domain_coverage(graph(), strict_routes(), &domain, &all_pins, &profiles).unwrap();
    assert_eq!(multi.status, DomainCoverageStatus::Impossible);
    assert_eq!(multi.tasks[3].pin, all_pins[3]);
    assert_eq!(
        multi.tasks[3].reasons["full"],
        [Ineligible::UnsupportedRevision],
        "a second pin for the same task must also be covered"
    );
}

#[test]
fn domain_coverage_explains_missing_strict_coverage_and_contradictory_routes() {
    let domain = pipeline_domain();
    let pins = [
        task("pipeline.extract"),
        task("pipeline.load"),
        task("pipeline.audit"),
    ];
    let mut routes = strict_routes();
    let ops = select("ops", GroupScope::Direct);
    routes.by_group.remove(&ops);
    assert_eq!(
        explain_domain_coverage(graph(), routes.clone(), &domain, &pins, &BTreeMap::new()),
        Err(DomainCoverageError::Policy(PolicyError::MissingRoute {
            task: "ops.recover".into()
        }))
    );
    routes.by_group.insert(ops, Route::default());
    let loading = select("loading", GroupScope::Direct);
    let pipeline = select("pipeline", GroupScope::Recursive);
    routes.by_group.insert(loading.clone(), Route::default());
    assert_eq!(
        explain_domain_coverage(graph(), routes.clone(), &domain, &pins, &BTreeMap::new()),
        Err(DomainCoverageError::Policy(PolicyError::AmbiguousRoute {
            task: "pipeline.load".into(),
            first: loading,
            second: pipeline,
        }))
    );
    routes
        .by_task
        .insert("pipeline.load".into(), Route::default());
    let report =
        explain_domain_coverage(graph(), routes, &domain, &pins, &BTreeMap::new()).unwrap();
    assert_eq!(
        report.status,
        DomainCoverageStatus::Impossible,
        "valid policy, no configured capacity"
    );
}

#[test]
fn domain_coverage_rejects_missing_or_out_of_domain_pins_and_empty_selection() {
    let domain = pipeline_domain();
    let pins = [task("pipeline.extract"), task("pipeline.load")];
    let explain = |domain: &TaskSelection, pins: &[TaskRequirements]| {
        explain_domain_coverage(graph(), strict_routes(), domain, pins, &BTreeMap::new())
    };
    assert_eq!(
        explain(&domain, &pins),
        Err(DomainCoverageError::MissingPin("pipeline.audit".into()))
    );
    let outside = task("ops.recover");
    assert_eq!(
        explain(&domain, std::slice::from_ref(&outside)),
        Err(DomainCoverageError::OutsideDomain(outside.definition))
    );
    assert_eq!(
        explain(&TaskSelection::default(), &[]),
        Err(DomainCoverageError::EmptyDomain)
    );
}
