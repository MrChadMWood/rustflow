//! Differential proof of the admission table: it refuses exactly the plans
//! the ordered checks it replaced refused, with the same error. The
//! `legacy` module is a frozen copy of those checks as they were when the
//! table replaced them (235a4a33c, `wire.rs` `read_inner` and its
//! validators, `runner.rs` run and resume matrix); delete it with this
//! differential.

#![allow(clippy::nonminimal_bool, clippy::too_many_lines)]

use super::super::Error;
use super::*;

mod legacy {
    use super::super::super::Error;
    use super::super::*;
    use flow_model::native_task::MAX_PREDECESSORS;
    use flow_store::native_task::keyed_children::MAX_KEYED_CHILD_BYTES;

    type Result<T> = std::result::Result<T, Error>;

    #[allow(clippy::fn_params_excessive_bools)]
    pub(super) fn read(
        plan: &Plan,
        limit: usize,
        materialization: bool,
        allow_object_repair: bool,
        ordinary_execution: Option<OrdinaryExecution>,
        allow_linked_named: bool,
        scheduled_root: bool,
    ) -> Result<()> {
        size(plan, limit, materialization)?;
        if plan.monthly_window.is_some()
            && !matches!(ordinary_execution, Some(OrdinaryExecution::Sqlite))
        {
            return Err(Error::Contract);
        }
        deferral(plan, ordinary_execution)?;
        once(
            plan,
            ordinary_execution,
            allow_object_repair,
            scheduled_root,
        )?;
        if let Some(template) = &plan.keyed_child {
            let [producer] = plan.tasks.as_slice() else {
                return Err(Error::Contract);
            };
            if !identifier(template.task())
                || template.task() == producer.name
                || !template.inputs().iter().all(|name| identifier(name))
                || template.inputs().len() > MAX_PREDECESSORS
                || !template.inputs().windows(2).all(|pair| pair[0] < pair[1])
                || plan.monthly_window.is_some()
                || plan.repair_source.is_some()
                || !producer.inputs.is_empty()
                || !producer.resources.is_empty()
                || !producer.after.is_empty()
                || producer.retry.is_some()
                || producer.output_codec.as_ref().is_none_or(|codec| {
                    codec.id != CodecId::Json || codec.max_bytes > MAX_KEYED_CHILD_BYTES as u64
                })
            {
                return Err(Error::Contract);
            }
        }
        recorded_assets(plan, ordinary_execution, materialization)?;
        if plan.has_named() {
            if (ordinary_execution.is_none() && !allow_linked_named)
                || !plan.artifacts
                || plan.repair_source.is_some()
                || plan.has_objects()
                || plan.tasks.iter().any(|task| {
                    task.retry.is_some()
                        || task.deadline_at_ms.is_some()
                        || task.loss_policy.is_some()
                        || task.trigger_rule.is_some()
                        || task.deferral.is_some()
                        || !task.after.is_empty()
                        || task.subsettable
                        || !task.assets.is_empty()
                })
                || plan.requested_asset.is_some()
                || plan.requested_assets.is_some()
                || plan.completed_empty
                || plan.empty_asset.is_some()
            {
                return Err(Error::Contract);
            }
            let (producer, consumers) = plan.named_graph()?;
            if (allow_linked_named && consumers.len() != 2)
                || (allow_linked_named
                    || !matches!(ordinary_execution, Some(OrdinaryExecution::Sqlite)))
                    && producer
                        .named_outputs
                        .values()
                        .any(|codec| codec.id != CodecId::Json)
            {
                return Err(Error::Contract);
            }
        }
        if !materialization && plan.tasks.iter().any(|task| task.semantic_yield.is_some()) {
            return Err(Error::Contract);
        }
        if plan.version != 1
            || !plan.valid_codec_origins(ordinary_execution)
            || plan.source.is_empty()
            || plan.source.len() > MAX_PLAN_SOURCE_BYTES
            || plan.source.contains('\0')
            || plan.repair_source.as_ref().is_some_and(|source| {
                source.is_empty() || source.len() > MAX_PLAN_SOURCE_BYTES || source.contains('\0')
            })
            || plan.tasks.is_empty()
            || (plan.requested_asset.is_some() && plan.requested_assets.is_some())
            || (plan.tasks.iter().any(|task| task.loss_policy.is_some())
                && !plan.checkpoint_reentry(ordinary_execution)
                && (ordinary_execution.is_none()
                    || plan.artifacts
                    || plan.repair_source.is_some()
                    || plan.has_all_done()
                    || plan.has_objects()
                    || plan.tasks.iter().any(|task| {
                        !task.assets.is_empty()
                            || (task.loss_policy.is_some()
                                && (task.retry.is_some() || task.deadline_at_ms.is_some()))
                    })))
            || (plan.has_objects()
                && (!plan.artifacts
                    || materialization
                    || ((plan.has_all_done() || plan.has_deadlines())
                        && !plan.is_scheduled_object_plan(ordinary_execution))
                    || (plan.repair_source.is_some() && !allow_object_repair)
                    || plan
                        .tasks
                        .iter()
                        .any(|task| !task.assets.is_empty() && !task.record_assets)))
            || (plan.has_deadlines()
                && (materialization
                    || (plan.artifacts && !plan.has_objects())
                    || (plan.has_all_done() && !plan.is_scheduled_object_plan(ordinary_execution))
                    || (matches!(ordinary_execution, Some(OrdinaryExecution::Postgres))
                        && plan
                            .tasks
                            .iter()
                            .any(|task| task.deadline_at_ms.is_some() && task.retry.is_some()))
                    || plan.tasks.iter().any(|task| !task.assets.is_empty())))
            || (!materialization
                && (plan.completed_empty
                    || plan.empty_asset.is_some()
                    || plan.requested_asset.is_some()
                    || plan.requested_assets.is_some()
                    || plan
                        .tasks
                        .iter()
                        .any(|task| task.subsettable && !task.record_assets)))
            || plan.tasks.iter().any(|task| {
                !identifier(&task.name)
                    || task.resources.len() > 16
                    || task.resources.iter().any(|(parameter, factory)| {
                        !identifier(parameter)
                            || !identifier(factory)
                            || task.inputs.contains_key(parameter)
                    })
                    || (task.trigger_rule.is_some_and(|rule| {
                        rule.is_hook() && plan.tasks.iter().any(|t| !t.assets.is_empty())
                    }))
                    || (task.trigger_rule.is_some()
                        && (materialization
                            || task.after.is_empty()
                            || !task.inputs.is_empty()
                            || task.retry.is_some()
                            || !task.assets.is_empty()
                            || task.subsettable))
                    // The PreviewStore routes' bounds: the policy a frozen reader decoded.
                    || task.retry.as_ref().is_some_and(|retry| retry.legacy().is_none())
                    || task
                        .inputs
                        .iter()
                        .any(|(key, value)| !identifier(key) || !identifier(value))
            })
        {
            return Err(Error::Contract);
        }
        for task in &plan.tasks {
            if task.assets.len() > 16 || task.assets.iter().any(|key| !valid_preview_asset_key(key))
            {
                return Err(Error::Contract);
            }
        }
        plan.asset_producers()?;
        plan.asset_producers()?;
        Ok(())
    }

    fn recorded_assets(
        plan: &Plan,
        ordinary: Option<OrdinaryExecution>,
        materialization: bool,
    ) -> Result<()> {
        if plan.tasks.iter().any(|task| {
            !task.checks.is_empty() && !task.record_assets
                || task.record_assets && task.assets.is_empty()
        }) {
            return Err(Error::Contract);
        }
        if !plan.has_recorded_assets() {
            return Ok(());
        }
        let recorded = |name: &String| {
            plan.tasks
                .iter()
                .any(|task| task.record_assets && &task.name == name)
        };
        if ordinary.is_none()
            || materialization
            || !plan.artifacts
            || plan.repair_source.is_some()
            || plan.keyed_child.is_some()
            || plan.monthly_window.is_some()
            || plan.has_named()
            || plan.has_deferral()
            || plan.has_all_done()
            || plan.has_deadlines()
            || plan.has_once()
            || plan.requested_asset.is_some()
            || plan.requested_assets.is_some()
            || plan.completed_empty
            || plan.empty_asset.is_some()
            || plan.tasks.iter().any(|task| {
                (task.subsettable && !task.record_assets)
                    || (!task.assets.is_empty() && !task.record_assets)
                    || task.inputs.values().any(recorded)
                    || task.input_slots.values().any(recorded)
                    || (task.record_assets
                        && (task.assets.len() > MAX_RECORDED_ASSETS
                            || (task.subsettable && task.assets.len() < 2)
                            || task.checks.len() > MAX_ASSET_CHECKS
                            || task.checks.iter().any(|(name, check)| {
                                !identifier(name) || !task.assets.contains(&check.asset)
                            })
                            || task.retry.is_some()
                            || task.loss_policy.is_some()
                            || task.output_codec.is_some()
                            || task.deadline_at_ms.is_some()
                            || task.trigger_rule.is_some()
                            || task.semantic_yield.is_some()
                            || task.once.is_some()
                            || !task.named_outputs.is_empty()))
            })
        {
            return Err(Error::Contract);
        }
        Ok(())
    }

    fn deferral(plan: &Plan, ordinary: Option<OrdinaryExecution>) -> Result<()> {
        let mut opted_in = plan.tasks.iter().filter(|task| task.deferral.is_some());
        let Some(root) = opted_in.next() else {
            return Ok(());
        };
        let supported = match ordinary {
            Some(OrdinaryExecution::Sqlite) => {
                flow_store::native_task::SqliteTaskStore::SUPPORTS_ORDINARY_DEFERRAL
            }
            Some(OrdinaryExecution::Postgres) => plan.tasks.iter().all(|task| task.retry.is_none()),
            None => false,
        };
        if !supported
            || !root.inputs.is_empty()
            || plan.has_objects()
            || plan.artifacts
            || !root.after.is_empty()
            || opted_in.next().is_some()
            || plan.has_all_done()
            || plan.repair_source.is_some()
            || plan.tasks.iter().any(|task| {
                !task.assets.is_empty()
                    || (task.loss_policy.is_some() && !plan.checkpoint_reentry(ordinary))
            })
        {
            return Err(Error::Contract);
        }
        Ok(())
    }

    fn size(plan: &Plan, limit: usize, materialization: bool) -> Result<()> {
        if plan.tasks.len() > limit {
            return Err(Error::PlanTooLarge(limit));
        }
        if plan.tasks.len() > ROUTE_TASKS as usize && plan.specialized_route(materialization) {
            return Err(Error::RouteTooLarge);
        }
        if let Some(budgets) = plan.budgets {
            if !budgets.is_valid() {
                return Err(Error::BudgetsInvalid);
            }
            // Budgets apply where the renewable supervisor runs.
            if plan.specialized_route(materialization) || (plan.artifacts && !plan.has_objects()) {
                return Err(Error::BudgetsUnsupported);
            }
        }
        Ok(())
    }

    fn once(
        plan: &Plan,
        ordinary: Option<OrdinaryExecution>,
        linked: bool,
        scheduled_root: bool,
    ) -> Result<()> {
        if !plan.has_once() {
            return Ok(());
        }
        let declared = || {
            plan.tasks
                .iter()
                .filter_map(|task| task.once.as_ref())
                .flatten()
        };
        if declared().any(|scope| {
            scope.asset.contains(ONCE_OCCURRENCE_TOKEN)
                || (!scheduled_root
                    && scope
                        .partition
                        .as_deref()
                        .is_some_and(|partition| partition.contains(ONCE_OCCURRENCE_TOKEN)))
        }) {
            return Err(Error::Contract);
        }
        let route = ordinary.is_some() || linked || scheduled_root;
        let mut seen: Vec<&OnceScope> = Vec::new();
        for scope in plan
            .tasks
            .iter()
            .filter_map(|task| task.once.as_ref())
            .flatten()
        {
            if seen.iter().any(|other| {
                other.asset == scope.asset
                    && (other.partition.is_none()
                        || scope.partition.is_none()
                        || other.partition == scope.partition)
            }) {
                return Err(Error::Contract);
            }
            seen.push(scope);
        }
        if !route
            || plan.artifacts
            || plan.repair_source.is_some()
            || plan.keyed_child.is_some()
            || plan.monthly_window.is_some()
            || plan.has_all_done()
            || plan.has_objects()
            || plan.has_named()
            || plan.has_deadlines()
            || plan.has_deferral()
            || plan.has_extended_retry()
            || plan.requested_asset.is_some()
            || plan.requested_assets.is_some()
            || plan.completed_empty
            || plan.empty_asset.is_some()
            || plan.tasks.iter().any(|task| {
                task.loss_policy.is_some()
                    || !task.assets.is_empty()
                    || task.subsettable
                    || task.semantic_yield.is_some()
            })
        {
            return Err(Error::Contract);
        }
        Ok(())
    }
    pub(super) fn admit(plan: &Plan, r: &rules::Request) -> Result<()> {
        use rules::Command;
        if r.object_store
            && (!matches!(r.command, Command::Run | Command::Resume)
                || !plan.artifacts
                || !plan.has_objects()
                || plan.has_named()
                || plan.has_deferral()
                || plan.keyed_child.is_some()
                || plan.monthly_window.is_some()
                || r.expected_incarnation)
        {
            return Err(Error::ObjectStoreUnsupported);
        }
        // Either a private local CAS root or a configured S3 store holds
        // the managed objects of this graph.
        let has_storage = r.artifact_root || r.object_store;
        let pg_local_json = r.postgres && plan.has_objects();
        if r.expected_incarnation && (!pg_local_json || !plan.artifacts) {
            return Err(Error::Contract);
        }
        if ((plan.has_objects() || plan.has_named()) && !has_storage)
            || (r.max_attempts
                && (!(plan.has_objects() || plan.has_named() || plan.monthly_window.is_some())
                    || r.workers != 1))
            || (pg_local_json
                && (!matches!(r.command, Command::Run | Command::Resume)
                // Built-in JSON, trusted pickle or a pinned custom
                // codec, configured or unconfigured.
                || !(plan.is_json_object_plan() || plan.is_local_object_plan())
                // The pre-provisioned launch installs no terminal
                // rules or cutoffs: refuse rather than drop them.
                || (r.expected_incarnation
                    && (plan.has_all_done() || plan.has_deadlines()))))
        {
            return Err(Error::Contract);
        }
        // An unconfigured object graph keeps its managed storage (local
        // CAS or a configured versioned bucket) with joins and cutoffs,
        // on run, bounded run and exact resume; wire validation pinned
        // that route.
        let scheduled_objects = plan.has_objects() && has_storage;
        if (plan.has_all_done()
        && (((plan.artifacts || r.artifact_root) && !scheduled_objects)
            || (r.postgres
                && plan.tasks.iter().any(|task| !task.assets.is_empty()))))
        // An extended scalar budget runs on the unconfigured route of
        // either local store; objects keep their own retry checks.
        || (plan.has_extended_retry()
            && !plan.has_objects()
            && (plan.artifacts || r.artifact_root))
        {
            return Err(Error::Contract);
        }
        if plan.has_deadlines() && has_storage && !scheduled_objects {
            return Err(Error::Contract);
        }
        if r.environment && (plan.has_named() || plan.keyed_child.is_some()) {
            return Err(Error::Usage);
        }
        if plan.repair_source.is_some() {
            return Err(Error::RepairMismatch);
        }
        Ok(())
    }
}

use serde_json::{Value, json};

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn one_in(&mut self, n: u64) -> bool {
        self.next().is_multiple_of(n)
    }
    fn pick<T: Clone>(&mut self, values: &[T]) -> T {
        values[(self.next() % values.len() as u64) as usize].clone()
    }
}

fn codec(id: &str) -> Value {
    match id {
        "custom" => json!({"id": "custom", "module": "pkg.codec", "version": 1, "max_bytes": 64}),
        id => json!({"id": id, "version": 1, "max_bytes": 1024}),
    }
}

/// One random plan frame over every facet the table reads.
fn random_plan(rng: &mut Rng) -> Value {
    let count = 1 + (rng.next() % 3) as usize;
    let mut tasks: Vec<Value> = [
        json!({"name": "a", "inputs": {}}),
        json!({"name": "b", "inputs": {"x": "a"}}),
        json!({"name": "c", "inputs": {}, "after": ["a", "b"]}),
    ]
    .into_iter()
    .take(count)
    .collect();
    if count == 2 && rng.one_in(2) {
        tasks[1] = json!({"name": "b", "inputs": {}, "after": ["a"]});
    }
    if count == 3 && rng.one_in(3) {
        tasks[2]["after"] = json!(["a"]);
    }
    let named = count >= 2 && rng.one_in(8);
    if named {
        let right = rng.pick(&["json", "pickle", "custom"]);
        tasks[0]["named_outputs"] = json!({"left": codec("json"), "right": codec(right)});
        tasks[1] = json!({"name": "b", "inputs": {"x": "a"}, "input_slots": {"x": "left"}});
        if count == 3 {
            let slot = rng.pick(&["left", "right"]);
            tasks[2] = json!({"name": "c", "inputs": {"y": "a"}, "input_slots": {"y": slot}});
        }
    }
    for task in &mut tasks {
        let name = task["name"].as_str().unwrap().to_owned();
        if rng.one_in(6) {
            task["retry"] = rng.pick(&[
                json!({"delay_ms": 10}),
                json!({"delay_ms": 10, "max_retries": 2}),
                json!({"delay_ms": 10, "backoff": "exponential"}),
                json!({"delay_ms": 0}),
                // The engine's range, which the PreviewStore route refuses.
                json!({"delay_ms": 7_200_000, "max_retries": 10_000, "max_delay_ms": 10_800_000, "jitter": 0.25}),
                json!({"delay_ms": 10, "max_retries": 10_001}),
                json!({"delay_ms": 2_592_000_001_u64}),
                json!({"delay_ms": 10, "max_delay_ms": 0}),
                json!({"delay_ms": 10, "jitter": 0.0005}),
            ]);
        }
        if rng.one_in(8) {
            task["deadline_at_ms"] = json!(1_000);
        }
        if rng.one_in(8) {
            task["loss_policy"] = json!("retry_safe");
        }
        if rng.one_in(5) {
            task["trigger_rule"] = json!(rng.pick(&["all_done", "on_success", "on_failure"]));
        }
        if rng.one_in(4) {
            task["output_codec"] = codec(rng.pick(&["json", "json", "pickle", "custom"]));
        }
        if rng.one_in(8) {
            task["deferral"] = json!("checkpoint_v1");
        }
        if rng.one_in(6) {
            task["assets"] = json!([format!("s:{name}")]);
            if rng.one_in(2) {
                task["record_assets"] = json!(true);
            }
            if rng.one_in(4) {
                task["subsettable"] = json!(true);
            }
            if rng.one_in(4) {
                task["checks"] = json!({"c": {"asset": format!("s:{name}")}});
            }
        }
        if rng.one_in(8) {
            task["once"] = rng.pick(&[
                json!([{"asset": "o:a"}]),
                json!([{"asset": format!("o:{name}"), "partition": "p"}]),
                json!([{"asset": "o:a", "partition": "occurrence.period"}]),
            ]);
        }
        if rng.one_in(12) {
            task["semantic_yield"] = json!("bytes_v1");
        }
        if rng.one_in(12) {
            task["resources"] = rng.pick(&[json!({"r": "factory"}), json!({"x": "factory"})]);
        }
        if rng.one_in(40) {
            task["name"] = json!("1bad");
        }
        if rng.one_in(30) {
            task["assets"] = json!(["bad key"]);
        }
    }
    if rng.one_in(60) {
        tasks.clear();
    }
    let mut plan = json!({"version": 1, "source": "...", "tasks": tasks});
    if rng.one_in(50) {
        plan["version"] = json!(2);
    }
    if rng.one_in(50) {
        plan["source"] = json!("");
    }
    if rng.one_in(2) {
        plan["artifacts"] = json!(true);
    }
    if rng.one_in(10) {
        plan["repair_source"] = json!(rng.pick(&["...", ""]));
    }
    if rng.one_in(8) {
        plan["keyed_child"] = rng.pick(&[
            json!({"task": "leaf", "inputs": ["row"]}),
            json!({"task": "a", "inputs": ["row"]}),
        ]);
    }
    if rng.one_in(15) {
        plan["requested_asset"] = json!("s:a");
    }
    if rng.one_in(20) {
        plan["requested_assets"] = json!(["s:a", "s:b"]);
    }
    if rng.one_in(20) {
        plan["completed_empty"] = json!(true);
    }
    if rng.one_in(20) {
        plan["empty_asset"] = json!("s:a");
    }
    if rng.one_in(10) {
        plan["budgets"] = rng.pick(&[
            json!({"task_ms": 2000, "exchange_ms": 1000, "staging_ms": 6000}),
            json!({"task_ms": 999, "exchange_ms": 1000, "staging_ms": 10}),
        ]);
    }
    let custom = plan["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .any(|task| task.to_string().contains("pkg.codec"));
    if (custom && !rng.one_in(4)) || rng.one_in(30) {
        plan["codec_origins"] = json!([["pkg.codec", flow_model::identity::blob_digest(b"o")]]);
    }
    plan
}

fn outcome(result: &std::result::Result<(), Error>) -> String {
    match result {
        Ok(()) => "admitted".into(),
        Err(Error::Plan(_) | Error::Contract) => "Contract".into(),
        Err(error) => format!("{error:?}"),
    }
}

fn reads() -> [(&'static str, rules::Read); 6] {
    let flags =
        |materialization, allow_object_repair, ordinary, allow_linked_named, scheduled_root| {
            rules::Read {
                materialization,
                allow_object_repair,
                ordinary,
                allow_linked_named,
                scheduled_root,
                engine: false,
            }
        };
    [
        ("read", flags(false, false, None, false, false)),
        ("scheduled_root", flags(false, false, None, false, true)),
        (
            "ordinary_sqlite",
            flags(false, false, Some(OrdinaryExecution::Sqlite), false, false),
        ),
        (
            "ordinary_postgres",
            flags(
                false,
                false,
                Some(OrdinaryExecution::Postgres),
                false,
                false,
            ),
        ),
        ("linked", flags(false, true, None, true, false)),
        ("materialization", flags(true, false, None, false, false)),
    ]
}

fn new_read(plan: &Plan, read: rules::Read, limit: usize) -> std::result::Result<(), Error> {
    let input = rules::Input {
        plan,
        read,
        task_limit: Some(limit),
        request: None,
        window_sink: None,
    };
    refuse_at(rules::check(rules::Phase::Wire, &input), Some(limit))
}

fn legacy_read(plan: &Plan, read: rules::Read, limit: usize) -> std::result::Result<(), Error> {
    legacy::read(
        plan,
        limit,
        read.materialization,
        read.allow_object_repair,
        read.ordinary,
        read.allow_linked_named,
        read.scheduled_root,
    )
}

fn corpus(seed: u64, plans: usize) -> Vec<(Value, Plan)> {
    let mut rng = Rng(seed);
    (0..plans)
        .filter_map(|_| {
            let frame = random_plan(&mut rng);
            Plan::parse(frame.to_string().as_bytes())
                .ok()
                .map(|plan| (frame, plan))
        })
        .collect()
}

#[test]
fn wire_table_refuses_exactly_what_the_ordered_reader_refused() {
    let plans = corpus(0x5eed_0001, 40_000);
    assert!(
        plans.len() > 20_000,
        "too few decodable plans: {}",
        plans.len()
    );
    let mut fired = std::collections::BTreeSet::new();
    let (mut admitted, mut refused) = (0, 0);
    for (frame, plan) in &plans {
        for limit in [2, 10_000] {
            for (mode, read) in reads() {
                let new = new_read(plan, read, limit);
                let old = legacy_read(plan, read, limit);
                assert_eq!(
                    outcome(&new),
                    outcome(&old),
                    "{mode} limit {limit}: {frame}"
                );
                if new.is_ok() {
                    admitted += 1;
                } else {
                    refused += 1;
                }
                let input = rules::Input {
                    plan,
                    read,
                    task_limit: Some(limit),
                    request: None,
                    window_sink: None,
                };
                fired.extend(
                    rules::check(rules::Phase::Wire, &input)
                        .into_iter()
                        .map(|diagnostic| diagnostic.code),
                );
            }
        }
    }
    assert!(
        admitted > 5_000 && refused > 5_000,
        "{admitted} admitted, {refused} refused"
    );
    let unexercised: Vec<_> = rules::RULES
        .iter()
        .filter(|rule| rule.phase == rules::Phase::Wire && !fired.contains(rule.code))
        .map(|rule| rule.code)
        .collect();
    // The random corpus does not build plans past 64 tasks or 64 assets
    // (`large_plans_keep_their_size_refusals` compares those), mapping
    // envelopes (covered by the mapped-window tests) or an
    // invalid configured limit (the configured-limit tests). It reads only
    // PreviewStore frames, so the rows added with the engine dispatcher and
    // the engine's code references are covered by `engine::tests` instead.
    // Ordered tasks are covered by `order_and_gate_are_admitted_only_on_the_engine`,
    // and predecessors past 64 by `predecessor_bounds_follow_the_route`.
    // The corpus writes no retry `on` list: `engine::tests` covers it.
    assert_eq!(
        unexercised,
        [
            "PLAN_LIMIT_INVALID",
            "PLAN_TOO_LARGE_FOR_ROUTE",
            "MAPPING_REQUIRES_SQLITE_RUN",
            "ORDER_NOT_ADMITTED",
            "TASK_PREDECESSORS_LIMIT",
            "OPTIONAL_INPUT_UNBOUND",
            "ENGINE_TRIGGER_RULE_ON_OLD_ROUTE",
            "STRUCTURE_ROUTE_SCOPE",
            "MODULE_CODE_UNSUPPORTED_HERE",
            "REQUIRED_INPUT_FROM_TOLERATED_FAILURE",
            "RETRY_ON_NAME",
            "ASSET_PRODUCERS",
        ],
        "differential coverage changed"
    );
}

#[test]
fn large_plans_keep_their_size_refusals() {
    let chain = |count: usize, extra: Value| {
        let tasks: Vec<Value> = (0..count)
            .map(|index| {
                let mut task = json!({"name": format!("t{index}"), "inputs": {}});
                if let Some(assets) = extra.get("assets_per_task").and_then(Value::as_u64) {
                    task["assets"] = json!(
                        (0..assets)
                            .map(|key| format!("s:{index}_{key}"))
                            .collect::<Vec<_>>()
                    );
                }
                task
            })
            .collect();
        let mut plan = json!({"version": 1, "source": "...", "tasks": tasks});
        if extra.get("repair").is_some() {
            plan["repair_source"] = json!("...");
        }
        Plan::parse(plan.to_string().as_bytes()).unwrap()
    };
    let cases = [
        (
            chain(65, json!({"repair": true})),
            Some("PLAN_TOO_LARGE_FOR_ROUTE"),
        ),
        (chain(65, json!({})), None),
        (
            chain(5, json!({"assets_per_task": 16})),
            Some("ASSET_PRODUCERS"),
        ),
        (chain(4, json!({"assets_per_task": 16})), None),
    ];
    for (plan, code) in &cases {
        for (mode, read) in reads() {
            let new = new_read(plan, read, 10_000);
            let old = legacy_read(plan, read, 10_000);
            assert_eq!(outcome(&new), outcome(&old), "{mode}");
            let input = rules::Input {
                plan,
                read,
                task_limit: Some(10_000),
                request: None,
                window_sink: None,
            };
            let fired: Vec<_> = rules::check(rules::Phase::Wire, &input)
                .into_iter()
                .map(|diagnostic| diagnostic.code)
                .collect();
            match code {
                Some(code) => assert!(fired.contains(code), "{mode}: {fired:?}"),
                // Materialization is itself a specialized route.
                None if mode == "materialization" => {}
                None => assert!(
                    !fired.contains(&"PLAN_TOO_LARGE_FOR_ROUTE")
                        && !fired.contains(&"ASSET_PRODUCERS"),
                    "{mode}: {fired:?}"
                ),
            }
        }
    }
}

fn requests() -> Vec<rules::Request> {
    let mut out = Vec::new();
    for bits in 0..256u32 {
        let bit = |n: u32| bits & (1 << n) != 0;
        out.push(rules::Request {
            command: if bit(0) {
                rules::Command::Resume
            } else {
                rules::Command::Run
            },
            postgres: bit(1),
            artifact_root: bit(2),
            object_store: bit(3),
            workers: if bit(4) { 2 } else { 1 },
            max_attempts: bit(5),
            expected_incarnation: bit(6),
            environment: bit(7),
            yaml: false,
            config: false,
            asset_seeds: false,
            repair_tasks: 0,
        });
    }
    out
}

#[test]
fn admission_table_refuses_exactly_what_the_run_matrix_refused() {
    let plans = corpus(0x5eed_0002, 20_000);
    let requests = requests();
    let (mut compared, mut refused) = (0, 0);
    let mut fired = std::collections::BTreeSet::new();
    for (frame, plan) in &plans {
        for postgres in [false, true] {
            if new_read(plan, Plan::ordinary_read(postgres), 10_000).is_err() {
                continue;
            }
            for request in requests
                .iter()
                .filter(|request| request.postgres == postgres)
            {
                let new = super::super::admit(plan, request, None, rules::Phase::Admission);
                let old = legacy::admit(plan, request);
                assert_eq!(outcome(&new), outcome(&old), "{request:?}: {frame}");
                compared += 1;
                refused += usize::from(new.is_err());
                fired.extend(
                    plan.diagnose(
                        Plan::ordinary_read(postgres),
                        Some(request),
                        None,
                        rules::Phase::Admission,
                    )
                    .into_iter()
                    .map(|diagnostic| diagnostic.code),
                );
            }
        }
    }
    assert!(
        compared > 50_000 && refused > 10_000,
        "{compared} compared, {refused} refused"
    );
    let unexercised: Vec<_> = rules::RULES
        .iter()
        .filter(|rule| rule.phase == rules::Phase::Admission && !fired.contains(rule.code))
        .map(|rule| rule.code)
        .collect();
    assert!(unexercised.is_empty(), "{unexercised:?}");
}

#[test]
fn window_rows_keep_their_in_place_refusals() {
    let plan =
        Plan::parse(&br#"{"version":1,"source":"...","tasks":[{"name":"a","inputs":{}}]}"#[..])
            .unwrap();
    let mut request = requests()[0];
    request.workers = 2;
    request.artifact_root = true;
    // Without a window envelope the phase refuses nothing.
    {
        let phase = rules::Phase::Window;
        for sink in [None, Some(true), Some(false)] {
            assert!(
                plan.diagnose(Plan::ordinary_read(false), Some(&request), sink, phase)
                    .is_empty()
            );
        }
    }
}

/// A committed copy of `text` under the checkout; with
/// `RUSTFLOW_WRITE_GENERATED=1`, first rewrite it.
fn generated_reference(root: &std::path::Path, relative: &str, text: &str) -> String {
    let path = root.join(relative);
    if std::env::var_os("RUSTFLOW_WRITE_GENERATED").is_some_and(|value| value == "1") {
        std::fs::write(&path, text).unwrap();
    }
    std::fs::read_to_string(path).unwrap()
}

#[test]
fn refusal_ledger_and_sdk_limits_are_generated_from_the_table() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let ledger = generated_reference(
        &root,
        "docs/reference/refusals.tsv",
        &rules::ledger_with(false),
    );
    assert!(
        ledger == rules::ledger_with(false),
        "docs/reference/refusals.tsv is stale: rerun this test with RUSTFLOW_WRITE_GENERATED=1"
    );
    let sdk = std::fs::read_to_string(root.join("python/rflow/local.py")).unwrap();
    let start = sdk
        .find("# BEGIN native limits")
        .expect("native limits block");
    let end = sdk
        .find("# END native limits\n")
        .expect("native limits block end")
        + "# END native limits\n".len();
    assert!(
        sdk[start..end] == rules::python_limits(),
        "the native limits block of python/rflow/local.py is stale; expected:\n{}",
        rules::python_limits()
    );
}

#[test]
fn every_code_is_unique_and_every_row_names_its_exit() {
    let mut codes = std::collections::BTreeSet::new();
    for rule in rules::RULES {
        assert!(codes.insert(rule.code), "duplicate {}", rule.code);
        assert!(
            rule.code
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_'),
            "{}",
            rule.code
        );
        assert!(
            !rule.message.is_empty() && !rule.hint.is_empty(),
            "{}",
            rule.code
        );
        assert!(!rule.message.contains('\t') && !rule.message.contains('\n'));
        match rule.lift {
            rules::Lift::OldRouteOnly => {}
            rules::Lift::When(behaviour) | rules::Lift::Semantic(behaviour) => assert!(
                !behaviour.is_empty() && !behaviour.contains('\t'),
                "{}",
                rule.code
            ),
        }
    }
}

/// Every refusal site of the replaced checks maps to ledger rows: the ordered
/// checks of `Plan::read_inner` and its validators, the run/resume matrix,
/// and the SDK request matrix of `_execution_request` and `_run_request`.
const OLD_SITES: &[(&str, &[&str])] = &[
    // The decoder's bound of `after` and `inputs`, now a named row.
    (
        "wire.rs unique_after unique_inputs MAX_PREDECESSORS",
        &["TASK_PREDECESSORS_LIMIT"],
    ),
    ("wire.rs check_size_with PlanTooLarge", &["PLAN_TOO_LARGE"]),
    (
        "wire.rs configured_task_limit PlanLimitConfig",
        &["PLAN_LIMIT_INVALID"],
    ),
    (
        "wire.rs check_size_with RouteTooLarge",
        &["PLAN_TOO_LARGE_FOR_ROUTE"],
    ),
    (
        "wire.rs check_size_with BudgetsInvalid",
        &["BUDGETS_INVALID"],
    ),
    (
        "wire.rs check_size_with BudgetsUnsupported",
        &["BUDGETS_UNSUPPORTED"],
    ),
    (
        "wire.rs read_inner monthly window",
        &["MAPPING_REQUIRES_SQLITE_RUN"],
    ),
    (
        "wire.rs validate_deferral",
        &[
            "DEFERRAL_ROUTE",
            "DEFERRAL_WITH_INPUTS_OR_OBJECTS",
            "DEFERRAL_ROOT_AFTER",
            "DEFERRAL_MULTIPLE",
            "DEFERRAL_WITH_TRIGGER_RULE",
            "DEFERRAL_WITH_REPAIR",
            "DEFERRAL_WITH_ASSETS",
            "DEFERRAL_WITH_LOSS_POLICY",
        ],
    ),
    (
        "wire.rs validate_once occurrence token",
        &["ONCE_OCCURRENCE_OUTSIDE_SCHEDULE"],
    ),
    ("wire.rs validate_once overlap", &["ONCE_SCOPES_OVERLAP"]),
    (
        "wire.rs validate_once route",
        &["ONCE_ROUTE", "ONCE_WITH_LOSS_POLICY", "ONCE_WITH_FACET"],
    ),
    (
        "wire.rs read_inner keyed producer slice",
        &["KEYED_CHILD_SHAPE"],
    ),
    (
        "wire.rs read_inner keyed template",
        &[
            "KEYED_CHILD_SHAPE",
            "KEYED_CHILD_ROUTE",
            "KEYED_CHILD_PRODUCER",
        ],
    ),
    (
        "wire.rs validate_recorded_assets checks",
        &["CHECKS_WITHOUT_RECORDED_ASSETS"],
    ),
    (
        "wire.rs validate_recorded_assets route",
        &["RECORDED_ASSETS_ROUTE", "RECORDED_ASSETS_TASK"],
    ),
    (
        "wire.rs read_inner named route",
        &["NAMED_ROUTE", "NAMED_WITH_FACET"],
    ),
    ("wire.rs read_inner named_graph", &["NAMED_GRAPH_SHAPE"]),
    ("wire.rs read_inner named codecs", &["NAMED_CODEC_ROUTE"]),
    (
        "wire.rs read_inner semantic_yield",
        &["SEMANTIC_YIELD_OUTSIDE_MATERIALIZATION"],
    ),
    (
        "wire.rs read_inner plan envelope",
        &[
            "PLAN_VERSION",
            "CODEC_ORIGINS",
            "PLAN_SOURCE",
            "PLAN_EMPTY",
            "REQUESTED_ASSET_AND_ASSETS",
        ],
    ),
    ("wire.rs read_inner loss_policy", &["LOSS_POLICY_ROUTE"]),
    (
        "wire.rs read_inner objects",
        &[
            "OBJECTS_WITHOUT_ARTIFACTS",
            "OBJECTS_IN_MATERIALIZATION",
            "OBJECTS_WITH_TRIGGER_RULE_OR_DEADLINE",
            "OBJECTS_WITH_REPAIR",
            "OBJECTS_WITH_UNRECORDED_ASSETS",
        ],
    ),
    (
        "wire.rs read_inner deadlines",
        &[
            "DEADLINE_IN_MATERIALIZATION",
            "DEADLINE_WITH_BYTE_ARTIFACTS",
            "DEADLINE_WITH_TRIGGER_RULE",
            "POSTGRES_DEADLINE_RETRY_TASK",
            "DEADLINE_WITH_ASSETS",
        ],
    ),
    (
        "wire.rs read_inner asset selections",
        &["ASSET_SELECTION_OUTSIDE_MATERIALIZATION"],
    ),
    (
        "wire.rs read_inner per-task",
        &[
            "TASK_NAME",
            "RESOURCES_INVALID",
            "HOOK_WITH_ASSETS",
            "TRIGGER_RULE_WITHOUT_AFTER",
            "TRIGGER_RULE_WITH_INPUTS",
            "TRIGGER_RULE_WITH_RETRY",
            "TRIGGER_RULE_WITH_ASSETS",
            "RETRY_MAX_RETRIES_RANGE",
            "RETRY_DELAY_RANGE",
            "RETRY_MAX_DELAY_RANGE",
            "RETRY_JITTER_RANGE",
            "RETRY_ROUTE_RANGE",
        ],
    ),
    ("wire.rs read_inner asset keys", &["ASSETS_PER_TASK"]),
    (
        "wire.rs asset_producers",
        &["ASSET_PRODUCERS", "OVERLAPPING_PRODUCERS"],
    ),
    (
        "runner.rs monthly window workers",
        &["MONTHLY_WINDOW_WORKERS"],
    ),
    (
        "runner.rs monthly window artifact root",
        &["MONTHLY_WINDOW_ARTIFACT_ROOT"],
    ),
    ("runner.rs ObjectStoreUnsupported", &["OBJECT_STORE_SCOPE"]),
    (
        "runner.rs expected incarnation",
        &["EXPECTED_INCARNATION_SCOPE"],
    ),
    (
        "runner.rs storage/attempts/PostgreSQL objects",
        &[
            "OBJECTS_WITHOUT_STORAGE",
            "MAX_ATTEMPTS_SCOPE",
            "POSTGRES_OBJECTS_SCOPE",
        ],
    ),
    (
        "runner.rs all_done/extended retry",
        &["TRIGGER_RULE_SCOPE", "EXTENDED_RETRY_SCOPE"],
    ),
    (
        "runner.rs deadlines with storage",
        &["DEADLINE_STORAGE_SCOPE"],
    ),
    ("runner.rs environment Usage", &["ENVIRONMENT_SCOPE"]),
    ("runner.rs RepairMismatch", &["REPAIR_ON_RUN"]),
    (
        "local.py _run_request _OBJECT_STORE_SCOPE_ERROR",
        &["OBJECT_STORE_REQUEST_SCOPE"],
    ),
    (
        "local.py _run_request keyed_child",
        &["KEYED_CHILD_REQUEST_SCOPE"],
    ),
    (
        "local.py _run_request expected_incarnation",
        &["EXPECTED_INCARNATION_REQUEST_SCOPE"],
    ),
    (
        "local.py _execution_request _CONFIG_SCOPE_ERROR",
        &["CONFIG_REQUEST_SCOPE"],
    ),
    (
        "local.py _execution_request YAML repair",
        &["YAML_WITH_REPAIR"],
    ),
    (
        "local.py _execution_request allow_deferral",
        &["DEFERRAL_REQUEST_SCOPE"],
    ),
    (
        "local.py _execution_request PostgreSQL deferral retry",
        &["POSTGRES_DEFERRAL_WITH_RETRY"],
    ),
    (
        "local.py _execution_request YAML outside run",
        &["YAML_TRIGGER_RULE_OUTSIDE_RUN", "YAML_RETRY_OUTSIDE_RUN"],
    ),
    (
        "local.py _execution_request named outputs",
        &["NAMED_REQUEST_JSON_SLOTS", "NAMED_REQUEST_SCOPE"],
    ),
    (
        "local.py _execution_request YAML artifact root",
        &["YAML_STORAGE_MISMATCH"],
    ),
    (
        "local.py _execution_request record_assets",
        &["RECORD_ASSETS_REQUEST_SCOPE"],
    ),
    (
        "local.py _execution_request _LINKED_OBJECT_SCOPE_ERROR",
        &["LINKED_OBJECTS_REQUEST_SCOPE"],
    ),
    (
        "local.py _execution_request _OBJECT_SCOPE_ERROR",
        &["OBJECTS_REQUEST_SCOPE"],
    ),
    (
        "local.py _execution_request max_attempts",
        &["MAX_ATTEMPTS_REQUEST_SCOPE"],
    ),
    (
        "local.py _execution_request _CHECKPOINT_REENTRY_SCOPE_ERROR",
        &["CHECKPOINT_REENTRY_REQUEST_SCOPE"],
    ),
    (
        "local.py _execution_request _reject_loss_policy",
        &["LOSS_POLICY_REQUEST_SCOPE"],
    ),
    (
        "local.py _execution_request _reject_once",
        &["ONCE_REQUEST_SCOPE"],
    ),
    (
        "local.py _execution_request _check_restricted_execution_tasks",
        &[
            "POSTGRES_DEADLINE_WITH_RETRY",
            "DEADLINE_REQUEST_SCOPE",
            "TRIGGER_RULE_REQUEST_SCOPE",
            "EXTENDED_RETRY_REQUEST_SCOPE",
        ],
    ),
    (
        "local.py _execution_request _reject_subsettable",
        &["ASSET_SELECTION_OUTSIDE_MATERIALIZATION"],
    ),
];

/// Rows the engine dispatcher and the engine's code references added; no
/// old refusal site precedes them. `ORDER_NOT_ADMITTED` (ordered tasks on the
/// PreviewStore route) and `RETRY_ON_NAME` (a retry's `on` list, new with the
/// engine) have none either.
const DISPATCHER_ROWS: &[&str] = &[
    "ORDER_NOT_ADMITTED",
    "ENGINE_RUN_REQUIRED",
    "ENGINE_RUNS_UNFINISHED",
    "OPTIONAL_INPUT_UNBOUND",
    "ENGINE_TRIGGER_RULE_ON_OLD_ROUTE",
    "STRUCTURE_ROUTE_SCOPE",
    "MODULE_CODE_UNSUPPORTED_HERE",
    "REQUIRED_INPUT_FROM_TOLERATED_FAILURE",
    "RETRY_ON_NAME",
];

#[test]
fn every_old_refusal_site_maps_to_a_ledger_row_and_every_row_to_a_site() {
    let ledger = rules::ledger_with(false);
    let mut mapped = std::collections::BTreeSet::new();
    for (site, codes) in OLD_SITES {
        assert!(!codes.is_empty(), "{site}");
        for code in *codes {
            assert!(
                rules::rule(code).is_some(),
                "{site}: {code} is not a table row"
            );
            // A row lifted on the engine leaves the ledger; it still
            // guards the PreviewStore routes of plans the dispatcher keeps there.
            assert_eq!(
                ledger
                    .lines()
                    .any(|line| line.split('\t').next() == Some(*code)),
                !rules::rule(code).unwrap().lift.lifted(),
                "{site}: {code} ledger presence"
            );
            mapped.insert(*code);
        }
    }
    let unmapped: Vec<_> = rules::RULES
        .iter()
        .map(|rule| rule.code)
        .filter(|code| !mapped.contains(code) && !DISPATCHER_ROWS.contains(code))
        .collect();
    assert!(
        unmapped.is_empty(),
        "rows without an old site: {unmapped:?}"
    );
}

#[test]
fn plan_check_reports_code_task_and_path_for_one_request() {
    let frame = br#"{"version":1,"source":"...","artifacts":true,"tasks":[
        {"name":"a","inputs":{},"output_codec":{"id":"json","version":1,"max_bytes":64}},
        {"name":"b","inputs":{},"after":["a"],"trigger_rule":"all_done","retry":{"delay_ms":5}}]}"#;
    let mut request = requests()[0];
    request.artifact_root = true;
    let diagnostics = Plan::check_request(&frame[..], &request, |_| None, |_| false);
    let rendered = serde_json::to_value(&diagnostics).unwrap();
    assert_eq!(
        rendered,
        json!([{
            "code": "TRIGGER_RULE_WITH_RETRY", "task": "b", "path": "/tasks/1/retry",
            "message": rules::rule("TRIGGER_RULE_WITH_RETRY").unwrap().message,
            "hint": rules::rule("TRIGGER_RULE_WITH_RETRY").unwrap().hint,
        }])
    );
    assert_eq!(
        Plan::check_request(&b"{"[..], &request, |_| None, |_| false)[0].code,
        "PLAN_MALFORMED"
    );
    let error = Plan::read_ordinary_sqlite(&frame[..]).err().unwrap();
    assert!(
        error.message().starts_with(
            "TRIGGER_RULE_WITH_RETRY: a task with a trigger rule declares no retry (task b)"
        ),
        "{}",
        error.message()
    );
}

/// Roles run only where the engine delivers them: a structured plan that a
/// legacy facet keeps on the PreviewStore route is refused by the dispatcher row.
#[test]
fn structure_on_an_old_route_is_refused() {
    let frame = br#"{"version":1,"source":"...","artifacts":true,
        "assets":{"dw:customer":{"roles":{"key":["customer_id"]}}},
        "tasks":[{"name":"load","inputs":{},
            "bind":{"target":{"asset":"dw:customer","uses_origin":"none"}}}]}"#;
    let mut request = requests()[0];
    request.artifact_root = true;
    let codes: Vec<_> = Plan::check_request(&frame[..], &request, |_| None, |_| false)
        .iter()
        .map(|diagnostic| diagnostic.code)
        .collect();
    assert_eq!(codes, ["STRUCTURE_ROUTE_SCOPE"]);
}

/// Budgets beside an artifact root without objects, or beside a specialized
/// route, are refused only on the PreviewStore route: the engine lowers them.
#[test]
fn budgets_are_route_limited_only_off_the_engine() {
    let codes = |extra: &str, engine: bool| -> Vec<&str> {
        let frame = format!(
            r#"{{"version":1,"source":"...","artifacts":true,"budgets":{{"task_ms":2000,"exchange_ms":1000,"staging_ms":10}},"tasks":[{{"name":"a","inputs":{{}}{extra}}}]}}"#
        );
        let mut request = requests()[0];
        request.artifact_root = true;
        Plan::check_request(frame.as_bytes(), &request, |_| None, |_| engine)
            .iter()
            .map(|diagnostic| diagnostic.code)
            .collect()
    };
    assert_eq!(codes("", false), ["BUDGETS_UNSUPPORTED"]);
    assert!(codes("", true).is_empty());
    let named = r#","named_outputs":{"l":{"id":"json","version":1,"max_bytes":64}}"#;
    assert!(codes(named, false).contains(&"BUDGETS_UNSUPPORTED"));
    assert!(codes(named, true).is_empty());
}

/// A hook beside an asset task is refused only on the PreviewStore route: on the
/// engine a hook is a follow-up task.
#[test]
fn hooks_beside_assets_are_refused_only_off_the_engine() {
    let codes = |engine: bool| -> Vec<&str> {
        let frame = r#"{"version":1,"source":"...","tasks":[{"name":"a","inputs":{},"assets":["s:a"]},{"name":"h","inputs":{},"after":["a"],"trigger_rule":"on_success"}]}"#;
        Plan::check_request(frame.as_bytes(), &requests()[0], |_| None, |_| engine)
            .iter()
            .map(|diagnostic| diagnostic.code)
            .collect()
    };
    assert!(codes(false).contains(&"HOOK_WITH_ASSETS"));
    assert!(
        !codes(true).contains(&"HOOK_WITH_ASSETS"),
        "{:?}",
        codes(true)
    );
}

/// Checkpoint deferral on any task: a deferring task with a data input, a
/// control predecessor, a trigger rule, an asset, classified retry, a loss
/// policy and a second deferring task is admitted for the engine on both
/// backends, and still refused on the PreviewStore route.
#[test]
fn deferral_anywhere_is_refused_only_off_the_engine() {
    let frame = r#"{"version":1,"source":"...","tasks":[
        {"name":"a","inputs":{}},
        {"name":"b","inputs":{"value":"a"},"deferral":"checkpoint_v1","loss_policy":"retry_safe",
         "retry":{"delay_ms":5}},
        {"name":"c","inputs":{},"after":["b"],"deferral":"checkpoint_v1","assets":["s:c"]},
        {"name":"d","inputs":{},"after":["c"],"trigger_rule":"all_done","loss_policy":"retry_safe"}]}"#;
    let codes = |postgres: bool, engine: bool| -> Vec<&str> {
        let mut request = requests()[0];
        request.postgres = postgres;
        Plan::check_request(frame.as_bytes(), &request, |_| None, |_| engine)
            .iter()
            .map(|diagnostic| diagnostic.code)
            .collect()
    };
    for postgres in [false, true] {
        assert!(
            codes(postgres, true).is_empty(),
            "{:?}",
            codes(postgres, true)
        );
        let old = codes(postgres, false);
        assert!(
            old.iter().any(|code| code.starts_with("DEFERRAL_")),
            "{old:?}"
        );
    }
}

/// A task's `order` or `gate` is carried by the wire plan but admitted by no
/// route until claim guard 9 evaluates it.
#[test]
fn order_and_gate_are_admitted_only_on_the_engine() {
    let codes = |task: &str, engine: bool| -> Vec<&str> {
        let frame = format!(
            r#"{{"version":1,"source":"...","tasks":[{{"name":"a","inputs":{{}}}},{task}]}}"#
        );
        Plan::check_request(frame.as_bytes(), &requests()[0], |_| None, |_| engine)
            .iter()
            .map(|diagnostic| diagnostic.code)
            .collect()
    };
    let ordered = r#"{"name":"b","inputs":{},"order":{"after":"previous","by":"interval",
        "otherwise":"wait","requires":"succeeded","unit":"strict"}}"#;
    let gated = r#"{"name":"b","inputs":{},"after":["a"],
        "gate":{"task":"a","is":"checked","otherwise":"wait"}}"#;
    assert_eq!(codes(ordered, false), ["ORDER_NOT_ADMITTED"]);
    assert_eq!(codes(gated, false), ["ORDER_NOT_ADMITTED"]);
    assert!(codes(ordered, true).is_empty());
    assert!(codes(gated, true).is_empty());
    assert!(codes(r#"{"name":"b","inputs":{}}"#, false).is_empty());
}

/// `after` and data inputs reach the engine's edge bound on an engine plan
/// and keep the old bound on the PreviewStore route. Each refusal names
/// the task, its count and the bound, and the decoder no longer refuses a
/// long list first.
#[test]
fn predecessor_bounds_follow_the_route() {
    let frame_with = |after: usize, inputs: &[(&str, usize)]| {
        let producers = inputs.iter().map(|(_, at)| at + 1).max().unwrap_or(0);
        let mut tasks: Vec<Value> = (0..after.max(producers))
            .map(|at| json!({"name": format!("p{at}"), "inputs": {}}))
            .collect();
        let input_map: serde_json::Map<String, Value> = inputs
            .iter()
            .map(|(parameter, at)| ((*parameter).to_owned(), json!(format!("p{at}"))))
            .collect();
        let after: Vec<String> = (0..after).map(|at| format!("p{at}")).collect();
        tasks.push(json!({"name": "finish", "inputs": input_map, "after": after}));
        serde_json::to_vec(&json!({"version": 1, "source": "...", "tasks": tasks})).unwrap()
    };
    let frame = |after: usize, inputs: usize| {
        let names: Vec<String> = (0..inputs).map(|at| format!("x{at}")).collect();
        let bound: Vec<(&str, usize)> = names
            .iter()
            .enumerate()
            .map(|(at, name)| (name.as_str(), at))
            .collect();
        frame_with(after, &bound)
    };
    let refused = |frame: &[u8], engine: bool| -> Vec<String> {
        Plan::check_request(frame, &requests()[0], |_| None, |_| engine)
            .iter()
            .filter(|diagnostic| diagnostic.code == "TASK_PREDECESSORS_LIMIT")
            .map(|diagnostic| {
                assert_eq!(diagnostic.task.as_deref(), Some("finish"));
                diagnostic.message.to_string()
            })
            .collect()
    };
    let edges = rules::TASK_PREDECESSORS;
    assert_eq!(edges, flow_engine::Limits::default().max_edges_per_task);
    for (after, inputs) in [(64, 0), (65, 0), (636, 0), (edges, 0), (edges, 64)] {
        assert!(
            refused(&frame(after, inputs), true).is_empty(),
            "{after} {inputs}"
        );
    }
    assert_eq!(
        refused(&frame(edges + 1, 0), true),
        [format!(
            "task finish declares {} predecessors; at most {edges}",
            edges + 1
        )]
    );
    // An input names its producer's `after` entry: one edge, not two.
    let extra = frame_with(edges, &[("x", 0), ("y", 0)]);
    assert_eq!(
        refused(&extra, true),
        [format!(
            "task finish declares {} predecessors; at most {edges}",
            edges + 1
        )]
    );
    assert!(refused(&frame(64, 0), false).is_empty());
    assert_eq!(
        refused(&frame(65, 0), false),
        ["task finish declares 65 predecessors; at most 64 outside the execution engine"]
    );
    // Data inputs: the engine's edge bound (each data input is also a predecessor edge), 64 on the PreviewStore route.
    for inputs in [64, 65, 1000, edges] {
        assert!(refused(&frame(0, inputs), true).is_empty(), "{inputs}");
    }
    assert_eq!(
        refused(&frame(0, edges + 1), true),
        [format!(
            "task finish declares {} data inputs; at most {edges}",
            edges + 1
        )]
    );
    assert!(refused(&frame(0, 64), false).is_empty());
    assert_eq!(
        refused(&frame(0, 65), false),
        ["task finish declares 65 data inputs; at most 64 outside the execution engine"]
    );
    // The command refuses with the same line.
    let error = Plan::read_ordinary_sqlite(&frame(edges + 1, 0)[..])
        .err()
        .unwrap();
    assert_eq!(
        error.message(),
        format!(
            "TASK_PREDECESSORS_LIMIT: task finish declares {} predecessors; at most 64 outside the execution engine (task finish)",
            edges + 1
        )
    );
}

/// A frame the decoder refuses names the task declaration and the reason.
#[test]
fn malformed_frames_say_what_and_where() {
    let check = |frame: &str| {
        let diagnostics = Plan::check_request(frame.as_bytes(), &requests()[0], |_| None, |_| true);
        assert_eq!(diagnostics.len(), 1, "{frame}");
        let diagnostic = &diagnostics[0];
        assert_eq!(diagnostic.code, "PLAN_MALFORMED");
        (
            diagnostic.task.clone(),
            diagnostic.path.clone(),
            diagnostic.message.to_string(),
        )
    };
    let (task, path, message) = check(
        r#"{"version":1,"source":"...","tasks":[{"name":"a","inputs":{}},
            {"name":"b","inputs":{},"after":["a","a"]}]}"#,
    );
    assert_eq!((task.as_deref(), path.as_str()), (Some("b"), "/tasks/1"));
    assert_eq!(
        message,
        "task declaration 1 is not valid: after: a name is repeated"
    );
    let (task, _, message) =
        check(r#"{"version":1,"source":"...","tasks":[{"name":"a","inputs":{},"colour":1}]}"#);
    assert_eq!(task.as_deref(), Some("a"));
    assert!(
        message.starts_with("task declaration 0 is not valid: unknown field `colour`"),
        "{message}"
    );
    let (task, path, message) = check("{");
    assert_eq!((task, path.as_str()), (None, ""));
    assert!(
        message.starts_with("the request is not one bounded version-1 plan object: EOF"),
        "{message}"
    );
    let error = Plan::read_ordinary_sqlite(&b"{"[..]).err().unwrap();
    assert!(
        error
            .message()
            .starts_with("PLAN_MALFORMED: the request is not one bounded"),
        "{}",
        error.message()
    );
}

/// The SDK request corpus (`tools/tests/fixtures/plan_request_corpus.json`,
/// generated and kept current by `test_local_plan_request_rules`): each entry
/// is a request the current SDK builds, with the verdict of the frozen
/// base-commit Python request rules. The table refuses exactly what the older
/// SDK or the old engine refused: an older refusal is still refused, and a
/// request row fires only where the older SDK refused or a wire or admission
/// row (the old engine's own refusal) fires too.
#[test]
fn sdk_request_corpus_keeps_every_admission_decision() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let corpus: Value = serde_json::from_slice(
        &std::fs::read(root.join("tools/tests/fixtures/plan_request_corpus.json")).unwrap(),
    )
    .unwrap();
    let frames = corpus["frames"].as_object().unwrap();
    let (mut checked, mut legacy_refused, mut by_request_rows, mut withdrawn) = (0, 0, 0, 0);
    for entry in corpus["entries"].as_array().unwrap() {
        if entry["sdk"] != "built" {
            assert_eq!(entry["legacy"], "refused", "{entry}");
            continue;
        }
        let args = entry["args"]
            .as_array()
            .unwrap()
            .iter()
            .map(|arg| std::ffi::OsString::from(arg.as_str().unwrap()));
        let frame = frames[entry["frame"].as_str().unwrap()].as_str().unwrap();
        let diagnostics = super::super::plan_check(args, frame.as_bytes()).unwrap();
        let request_rows = diagnostics
            .iter()
            .filter(|diagnostic| {
                rules::rule(diagnostic.code).unwrap().phase == rules::Phase::Request
            })
            .count();
        let refused = entry["legacy"] == "refused";
        // The dispatcher sends every run/resume of a plan without legacy facets to
        // the execution engine, which withdrew the old scalar route's pins
        // (workers 1 or 2, max_attempts 1, retry x deadline x trigger rule).
        let engine = diagnostics.is_empty()
            && super::super::engine::routes_to_engine(
                entry["args"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|arg| arg.as_str().unwrap()),
                frame.as_bytes(),
            );
        assert!(
            !refused || !diagnostics.is_empty() || engine,
            "legacy refusal admitted: {entry}"
        );
        withdrawn += usize::from(refused && engine);
        assert!(
            request_rows == 0 || refused || diagnostics.len() > request_rows,
            "request rows refuse what the legacy SDK and engine admitted: {entry}"
        );
        checked += 1;
        legacy_refused += usize::from(refused);
        by_request_rows += usize::from(request_rows > 0);
    }
    assert!(
        checked > 900 && legacy_refused > 300 && by_request_rows > 250,
        "{checked} checked, {legacy_refused} legacy refusals, {by_request_rows} by request rows"
    );
    assert!(
        withdrawn > 0 && withdrawn < legacy_refused,
        "{withdrawn} withdrawn"
    );
}
